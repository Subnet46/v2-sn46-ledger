//! Customers, keys, deposits, reads, the relay import, and the account API over HTTP.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]
#![allow(clippy::too_many_lines)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::LedgerError;
use sn46_ledger::account::{
    Billing, Deposit, DepositKind, Deposited, NewCustomer, RelayKeys, key_hash,
};
use sn46_types::ids::{CustomerId, UnixMillis};
use sn46_types::record::Seq;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const USD: i64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

fn new(billing: Billing) -> NewCustomer {
    NewCustomer { billing, label: None, ceiling_per_day: None, now: UnixMillis::new(NOW) }
}

fn deposit(customer: CustomerId, kind: DepositKind, amount: i64, reference: &str) -> Deposit {
    Deposit { customer, kind, amount, reference: reference.into(), at: UnixMillis::new(NOW) }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deposit_counts_once_per_reference_and_a_reversal_cannot_take_leased_money() {
    let Some(db) = TestDb::new("account_deposit").await else { return };
    let (c, label) = db.ledger.create_customer(new(Billing::Prepaid)).await.unwrap();
    assert_eq!(label, 1);
    assert_eq!(
        db.ledger.deposit(deposit(c, DepositKind::Topup, 5 * USD, "stripe-1")).await.unwrap(),
        Deposited::Recorded
    );
    assert_eq!(
        db.ledger.deposit(deposit(c, DepositKind::Topup, 5 * USD, "stripe-1")).await.unwrap(),
        Deposited::Repeated
    );
    assert!(matches!(
        db.ledger.deposit(deposit(c, DepositKind::Topup, 6 * USD, "stripe-1")).await,
        Err(LedgerError::NotYours(_))
    ));
    assert!(matches!(
        db.ledger.deposit(deposit(c, DepositKind::Topup, -USD, "neg")).await,
        Err(LedgerError::Range(_))
    ));
    assert!(matches!(
        db.ledger.deposit(deposit(c, DepositKind::Topup, USD, "bad ref")).await,
        Err(LedgerError::Range(_))
    ));
    db.sql(&format!("UPDATE ledger.wallets SET leased = {}", 4 * USD)).await.unwrap();
    assert!(matches!(
        db.ledger.deposit(deposit(c, DepositKind::Reversal, -2 * USD, "rev-1")).await,
        Err(LedgerError::Insufficient)
    ));
    assert_eq!(
        db.ledger.deposit(deposit(c, DepositKind::Reversal, -USD, "rev-2")).await.unwrap(),
        Deposited::Recorded
    );
    let pots = db.ledger.pots(c, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!((pots[0].cash, pots[0].free), (4 * USD, 0));
    // A promo deposit opens the promo pot.
    db.ledger.deposit(deposit(c, DepositKind::Promo, USD, "promo-1")).await.unwrap();
    assert_eq!(db.ledger.pots(c, UnixMillis::new(NOW)).await.unwrap().len(), 2);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_credit_counts_once_per_reference_and_a_non_positive_one_is_refused() {
    let Some(db) = TestDb::new("account_credit").await else { return };
    let (c, _) = db.ledger.create_customer(new(Billing::Prepaid)).await.unwrap();
    assert_eq!(DepositKind::parse("credit"), Some(DepositKind::Credit));
    assert_eq!(DepositKind::Credit.as_str(), "credit");
    assert_eq!(
        db.ledger.deposit(deposit(c, DepositKind::Credit, 3 * USD, "goodwill-1")).await.unwrap(),
        Deposited::Recorded
    );
    assert_eq!(
        db.ledger.deposit(deposit(c, DepositKind::Credit, 3 * USD, "goodwill-1")).await.unwrap(),
        Deposited::Repeated
    );
    // The same reference with another amount, or as another kind, is not a repeat.
    for other in [
        deposit(c, DepositKind::Credit, 4 * USD, "goodwill-1"),
        deposit(c, DepositKind::Topup, 3 * USD, "goodwill-1"),
    ] {
        assert!(matches!(db.ledger.deposit(other).await, Err(LedgerError::NotYours(_))));
    }
    for amount in [0, -USD] {
        assert!(matches!(
            db.ledger.deposit(deposit(c, DepositKind::Credit, amount, "goodwill-2")).await,
            Err(LedgerError::Range(_))
        ));
    }
    // It is cash: one pot, holding the credit once.
    let pots = db.ledger.pots(c, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(pots.len(), 1);
    assert_eq!(
        (pots[0].funding, pots[0].cash, pots[0].free),
        (sn46_types::money::Funding::Cash, 3 * USD, 3 * USD)
    );
    assert_eq!(
        db.value("SELECT count(*) AS v FROM ledger.deposits WHERE kind = 'credit'").await,
        1
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_label_above_32767_is_kept() {
    // Codex pass 3, 6: a label is any u16 above 0.
    let Some(db) = TestDb::new("account_label").await else { return };
    let (_, label) = db
        .ledger
        .create_customer(NewCustomer { label: Some(40_000), ..new(Billing::Prepaid) })
        .await
        .unwrap();
    assert_eq!(label, 40_000);
    let (_, next) = db.ledger.create_customer(new(Billing::Prepaid)).await.unwrap();
    assert_eq!(next, 40_001);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_key_no_longer_finds_its_customer() {
    let Some(db) = TestDb::new("account_keys").await else { return };
    let (c, _) = db.ledger.create_customer(new(Billing::Prepaid)).await.unwrap();
    let (key_id, secret) = db.ledger.issue_key(c, UnixMillis::new(NOW)).await.unwrap();
    assert!(secret.starts_with("sn46_") && secret.len() == 5 + 64);
    assert_eq!(
        db.ledger.customer_by_key_hash(&key_hash(&secret)).await.unwrap(),
        Some((c, key_id))
    );
    db.ledger.revoke_key(c, key_id, UnixMillis::new(NOW + 1)).await.unwrap();
    assert_eq!(db.ledger.customer_by_key_hash(&key_hash(&secret)).await.unwrap(), None);
    let other = CustomerId::new(99);
    assert!(matches!(
        db.ledger.revoke_key(other, key_id, UnixMillis::new(NOW)).await,
        Err(LedgerError::NotFound(_))
    ));
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.keys WHERE key_hash IS NULL").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn usage_is_summed_per_day_and_the_relay_import_makes_three_customers() {
    let Some(db) = TestDb::new("account_usage").await else { return };
    let keys = RelayKeys {
        routerplus: "relay-routerplus-secret".into(),
        internal: "relay-internal-secret".into(),
        ceiling_per_day: 100 * 10_000_000_000,
    };
    // The canary's secret is made, and kept, before the import commits (Codex pass 2, 5).
    let canary = sn46_ledger::account::key_secret().unwrap();
    db.ledger.import_relay(&keys, &canary, UnixMillis::new(NOW)).await.unwrap();
    let (plus, _) = db
        .ledger
        .customer_by_key_hash(&key_hash("relay-routerplus-secret"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        db.value("SELECT label::BIGINT AS v FROM ledger.customers WHERE billing = 'invoiced'")
            .await,
        1
    );
    assert!(db.ledger.customer_by_key_hash(&key_hash(&canary)).await.unwrap().is_some());
    assert!(
        db.ledger.import_relay(&keys, &canary, UnixMillis::new(NOW)).await.is_err(),
        "once only"
    );
    // Codex 7: the canary pot is funded by a canary deposit (on us).
    let (canary_id, _) = db.ledger.customer_by_key_hash(&key_hash(&canary)).await.unwrap().unwrap();
    let fund = Deposit {
        customer: canary_id,
        kind: DepositKind::Canary,
        amount: USD,
        reference: "canary-1".into(),
        at: UnixMillis::new(NOW),
    };
    db.ledger.deposit(fund).await.unwrap();
    let pots = db.ledger.pots(canary_id, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(
        (pots.len(), pots[0].funding, pots[0].cash),
        (1, sn46_types::money::Funding::Canary, USD)
    );
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.customers").await, 3);
    // Two settlements today, one tomorrow, for RouterPlus.
    let day = NOW / 86_400_000;
    let rec = |request, at| {
        let mut r = Rec { request, customer: plus.get(), held: 100, priced: 100, ..Rec::default() }
            .build()
            .fields()
            .to_owned();
        r.at = UnixMillis::new(at);
        sn46_types::record::SettlementRecord::new(r).unwrap()
    };
    let batch = [
        (Seq::new(1), rec(1, NOW)),
        (Seq::new(2), rec(2, NOW + 1)),
        (Seq::new(3), rec(3, NOW + 86_400_000)),
    ];
    // Codex pass 4, 3: a hedged request (winner and loser rows) counts once.
    let loser = {
        let mut r = Rec {
            request: 1,
            attempt: 2,
            customer: plus.get(),
            owed: 1,
            hedge: sn46_types::record::HedgeRole::Loser,
            ..Rec::default()
        }
        .build()
        .fields()
        .to_owned();
        r.at = UnixMillis::new(NOW);
        sn46_types::record::SettlementRecord::new(r).unwrap()
    };
    db.ledger.settle_batch(&[(Seq::new(4), loser)], UnixMillis::new(NOW)).await.unwrap();
    db.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    let usage = db.ledger.usage(plus, i64::try_from(day).unwrap(), 2).await.unwrap();
    assert_eq!(usage.len(), 2);
    assert_eq!((usage[0].requests, usage[0].charged), (2, 200));
    assert_eq!((usage[1].requests, usage[1].charged), (1, 100));
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoiced_customers_credit_shows_as_credited_on_its_day_and_leaves_charged_untouched() {
    let Some(db) = TestDb::new("account_credited").await else { return };
    const DAY: u64 = 86_400_000;
    let invoiced =
        NewCustomer { ceiling_per_day: Some(100 * 10_000_000_000), ..new(Billing::Invoiced) };
    let (c, _) = db.ledger.create_customer(invoiced).await.unwrap();
    let (other, _) = db.ledger.create_customer(new(Billing::Prepaid)).await.unwrap();
    let rec = |request, at| {
        let mut r = Rec { request, customer: c.get(), held: 100, priced: 100, ..Rec::default() }
            .build()
            .fields()
            .to_owned();
        r.at = UnixMillis::new(at);
        sn46_types::record::SettlementRecord::new(r).unwrap()
    };
    let batch = [(Seq::new(1), rec(1, NOW)), (Seq::new(2), rec(2, NOW + 1))];
    db.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    let at = |customer, kind, amount, reference: &str, at| Deposit {
        at: UnixMillis::new(at),
        ..deposit(customer, kind, amount, reference)
    };
    for d in [
        at(c, DepositKind::Credit, 30, "goodwill-1", NOW + 5),
        at(c, DepositKind::Credit, 12, "goodwill-2", NOW + 6),
        // Two days on, a day without a settlement.
        at(c, DepositKind::Credit, 50, "goodwill-3", NOW + 2 * DAY),
        // Not credits, or not this customer's: never in `credited`.
        at(c, DepositKind::Topup, 1_000, "stripe-1", NOW),
        at(c, DepositKind::Promo, 1_000, "promo-1", NOW),
        at(other, DepositKind::Credit, 70, "goodwill-4", NOW),
    ] {
        assert_eq!(db.ledger.deposit(d).await.unwrap(), Deposited::Recorded);
    }
    let day = i64::try_from(NOW / DAY).unwrap();
    let usage = db.ledger.usage(c, day, 3).await.unwrap();
    let rows: Vec<_> =
        usage.iter().map(|d| (d.day, d.requests, d.charged, d.collected, d.credited)).collect();
    assert_eq!(rows, [(day, 2, 200, 200, 42), (day + 2, 0, 0, 0, 50)]);
    // The window bounds the credits as it does the settlements.
    let first = db.ledger.usage(c, day, 2).await.unwrap();
    assert_eq!((first.len(), first[0].credited), (1, 42));
    assert!(db.ledger.usage(c, day + 3, 5).await.unwrap().is_empty());
    let theirs = db.ledger.usage(other, day, 1).await.unwrap();
    assert_eq!((theirs.len(), theirs[0].requests, theirs[0].credited), (1, 0, 70));
    db.finish().await;
}

async fn http(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: &str,
) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let status = out[9..12].parse().unwrap();
    let body = out.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_account_api_creates_credits_once_and_refuses_a_wrong_token() {
    let Some(db) = TestDb::new("account_http").await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = "t".repeat(40);
    let server = tokio::spawn(sn46_ledger::api::serve(db.ledger.clone(), listener, "t".repeat(40)));
    assert_eq!(http(addr, "POST", "/account/v1/customers", "wrong", "{}").await.0, 401);
    let (status, body) =
        http(addr, "POST", "/account/v1/customers", &token, r#"{"billing":"prepaid"}"#).await;
    assert_eq!(status, 201, "{body}");
    let id: serde_json::Value = serde_json::from_str(&body).unwrap();
    let id = id["customer_id"].as_str().unwrap().to_string();
    let credit = r#"{"kind":"topup","amount_units":"50000000000","reference":"web-1"}"#;
    assert_eq!(
        http(addr, "POST", &format!("/account/v1/customers/{id}/credit"), &token, credit).await.0,
        201
    );
    let (again, body) =
        http(addr, "POST", &format!("/account/v1/customers/{id}/credit"), &token, credit).await;
    assert_eq!((again, body.as_str()), (200, r#"{"repeated":true}"#));
    let (status, body) =
        http(addr, "GET", &format!("/account/v1/customers/{id}"), &token, "").await;
    assert_eq!(status, 200);
    assert!(body.contains(r#""cash_units":"50000000000""#), "{body}");
    let goodwill = r#"{"kind":"credit","amount_units":"10000000000","reference":"goodwill-1"}"#;
    let path = format!("/account/v1/customers/{id}/credit");
    assert_eq!(http(addr, "POST", &path, &token, goodwill).await.0, 201);
    assert_eq!(http(addr, "POST", &path, &token, goodwill).await.0, 200);
    let (_, body) = http(addr, "GET", &format!("/account/v1/customers/{id}"), &token, "").await;
    assert!(body.contains(r#""cash_units":"60000000000""#), "{body}");
    let refused = r#"{"kind":"credit","amount_units":"-1","reference":"goodwill-2"}"#;
    assert_eq!(http(addr, "POST", &path, &token, refused).await.0, 422);
    // The usage read shows the credit on its day (the API stamps it now), beside the charges.
    let today =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            / 86_400_000;
    let usage = format!("/account/v1/customers/{id}/usage?from_day={}&days=3", today - 1);
    let (status, body) = http(addr, "GET", &usage, &token, "").await;
    assert_eq!(status, 200, "{body}");
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    let days = body["days"].as_array().unwrap();
    assert_eq!(days.len(), 1, "{body}");
    assert_eq!(
        (&days[0]["credited_units"], &days[0]["charged_units"], &days[0]["requests"]),
        (&serde_json::json!("10000000000"), &serde_json::json!("0"), &serde_json::json!(0))
    );
    let (status, body) =
        http(addr, "POST", &format!("/account/v1/customers/{id}/keys"), &token, "").await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(http(addr, "GET", "/account/v1/customers/12345", &token, "").await.0, 404);
    assert_eq!(
        http(addr, "POST", "/account/v1/customers", &token, r#"{"billing":"gold"}"#).await.0,
        422
    );
    let huge = format!(r#"{{"billing":"{}"}}"#, "x".repeat(70_000));
    assert_eq!(http(addr, "POST", "/account/v1/customers", &token, &huge).await.0, 413);
    server.abort();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_credit_command_records_once_as_the_api_role_and_refuses_what_it_cannot_apply() {
    let Some(db) = TestDb::new("account_credit_command").await else { return };
    let (c, _) = db.ledger.create_customer(new(Billing::Prepaid)).await.unwrap();
    // An operator's URL for a login in `sn46_api`: here the admin's, with that role set.
    let url = format!("{}?options=-c%20role%3Dsn46_api", db.url);
    let run = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_sn46-ledger"))
            .args(args)
            .env("SN46_LEDGER_URL", &url)
            .output()
            .unwrap();
        (
            out.status.code(),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    };
    let id = c.get().to_string();
    let (code, out, err) = run(&["credit", &id, "30000000000", "goodwill-1"]);
    assert_eq!((code, out.as_str()), (Some(0), "recorded\n"), "{err}");
    let (code, out, err) = run(&["credit", &id, "30000000000", "goodwill-1"]);
    assert_eq!((code, out.as_str()), (Some(0), "repeated\n"), "{err}");
    let (code, _, err) = run(&["credit", &id, "40000000000", "goodwill-1"]);
    assert_eq!(code, Some(1), "another amount under the same reference: {err}");
    for amount in ["0", "-5"] {
        let (code, out, _) = run(&["credit", &id, amount, "goodwill-2"]);
        assert_eq!((code, out.as_str()), (Some(1), ""), "{amount}");
    }
    let (code, _, err) = run(&["credit", "999", "5", "goodwill-3"]);
    assert_eq!(code, Some(1));
    assert!(err.contains("customer"), "{err}");
    for bad in [&["credit", &id, "ten", "goodwill-4"][..], &["credit", &id, "5"][..]] {
        let (code, _, err) = run(bad);
        assert_eq!(code, Some(2), "{bad:?}");
        assert!(err.contains("credit <customer id> <amount units> <reference>"), "{err}");
    }
    let pots = db.ledger.pots(c, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!((pots.len(), pots[0].cash), (1, 3 * USD));
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.deposits").await, 1);
    assert_eq!(
        db.value("SELECT count(*) AS v FROM ledger.deposits WHERE kind = 'credit'").await,
        1
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_never_finishes_its_headers_is_closed() {
    // Codex pass 2, 6: idle half-requests must not hold the connection budget forever.
    let Some(db) = TestDb::new("account_slowloris").await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let limits = sn46_ledger::api::Limits {
        header_timeout: std::time::Duration::from_millis(300),
        ..sn46_ledger::api::Limits::DEFAULT
    };
    let server = tokio::spawn(sn46_ledger::api::serve_with(
        db.ledger.clone(),
        listener,
        "t".repeat(40),
        limits,
    ));
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /account/v1/customers/1 HTTP/1.1\r\nHost: x\r\n").await.unwrap();
    let mut buf = Vec::new();
    let closed =
        tokio::time::timeout(std::time::Duration::from_secs(3), s.read_to_end(&mut buf)).await;
    assert!(closed.is_ok(), "the server kept a half-sent request open");
    server.abort();
    db.finish().await;
}

//! The account API's lists (keys, requests, credit history), over
//! HTTP against a migrated database.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]
#![allow(clippy::too_many_lines)]

mod common;

use common::{Rec, TestDb};
use serde_json::Value;
use sn46_ledger::account::{Billing, Deposit, DepositKind, NewCustomer, key_hash};
use sn46_types::ids::{CustomerId, UnixMillis};
use sn46_types::record::{HedgeRole, Seq, SettlementRecord};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const USD: i64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;
const TOKEN: &str = "tttttttttttttttttttttttttttttttttttttttt";

async fn http(addr: std::net::SocketAddr, method: &str, path: &str, token: &str) -> (u16, Value) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth =
        if token.is_empty() { String::new() } else { format!("Authorization: Bearer {token}\r\n") };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\n{auth}Content-Length: 0\r\nConnection: close\r\n\r\n"
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let status = out[9..12].parse().unwrap();
    let body = out.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

async fn serve(
    db: &TestDb,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<std::io::Result<()>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (addr, tokio::spawn(sn46_ledger::api::serve(db.ledger.clone(), listener, TOKEN.into())))
}

async fn prepaid(db: &TestDb, cash: i64) -> CustomerId {
    let new = NewCustomer {
        billing: Billing::Prepaid,
        label: None,
        ceiling_per_day: None,
        now: UnixMillis::new(NOW),
    };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let reference = format!("seed-{}", c.get());
    let d = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: cash,
        reference,
        at: UnixMillis::new(NOW),
    };
    db.ledger.deposit(d).await.unwrap();
    c
}

/// A settled attempt of `customer` at `at`, charged 100, paid to uid 5 unless `uid` is `None`.
fn rec(request: u128, customer: CustomerId, at: u64, uid: Option<u16>) -> SettlementRecord {
    let mut f = Rec {
        request,
        customer: customer.get(),
        held: 100,
        priced: 100,
        owed: if uid.is_some() { 90 } else { 0 },
        uid,
        ..Rec::default()
    }
    .build()
    .fields()
    .to_owned();
    f.at = UnixMillis::new(at);
    SettlementRecord::new(f).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn keys_are_listed_with_a_fingerprint_and_never_the_secret_or_its_hash() {
    let Some(db) = TestDb::new("reads_keys").await else { return };
    let (addr, server) = serve(&db).await;
    let c = prepaid(&db, USD).await;
    let (first, secret) = db.ledger.issue_key(c, UnixMillis::new(NOW)).await.unwrap();
    db.ledger.issue_key(c, UnixMillis::new(NOW + 1)).await.unwrap();
    db.ledger.revoke_key(c, first, UnixMillis::new(NOW + 5)).await.unwrap();
    let path = format!("/account/v1/customers/{}/keys", c.get());
    let (status, body) = http(addr, "GET", &path, TOKEN).await;
    assert_eq!(status, 200, "{body}");
    let keys = body["keys"].as_array().unwrap();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0]["key_id"], first.get().to_string());
    assert_eq!(keys[0]["created_at_ms"], NOW);
    assert_eq!(keys[0]["revoked_at_ms"], NOW + 5);
    assert_eq!(keys[1]["revoked_at_ms"], Value::Null);
    // The site recomputes the fingerprint from the secret it holds.
    let want = sn46_ledger::reads::fingerprint(&key_hash(&secret));
    assert_eq!(keys[0]["fingerprint"], want);
    assert_eq!(want.len(), 12);
    let text = body.to_string();
    let hash_hex: String = key_hash(&secret).iter().map(|b| format!("{b:02x}")).collect();
    assert!(!text.contains(&secret[5..]), "the secret leaked");
    assert!(!text.contains(&hash_hex[..12]), "the key hash leaked");
    // Auth, an unknown customer, a bad id, a wrong method.
    assert_eq!(http(addr, "GET", &path, "").await.0, 401);
    assert_eq!(http(addr, "GET", &path, "wrong").await.0, 401);
    assert_eq!(http(addr, "GET", "/account/v1/customers/999/keys", TOKEN).await.0, 404);
    assert_eq!(http(addr, "GET", "/account/v1/customers/x/keys", TOKEN).await.0, 404);
    assert_eq!(http(addr, "PUT", &path, TOKEN).await.0, 404);
    // A customer with no keys has an empty list.
    let other = prepaid(&db, USD).await;
    let (status, body) =
        http(addr, "GET", &format!("/account/v1/customers/{}/keys", other.get()), TOKEN).await;
    assert_eq!((status, body["keys"].as_array().unwrap().len()), (200, 0));
    server.abort();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_page_newest_first_with_tokens_refunds_and_no_hedge_losers() {
    let Some(db) = TestDb::new("reads_requests").await else { return };
    let (addr, server) = serve(&db).await;
    let c = prepaid(&db, USD).await;
    let other = prepaid(&db, USD).await;
    let mut batch: Vec<(Seq, SettlementRecord)> =
        (1..=5).map(|i| (Seq::new(i), rec(u128::from(i), c, NOW + i * 1000, Some(5)))).collect();
    // Two attempts settled in the same millisecond: the sequence orders them.
    batch.push((Seq::new(6), rec(6, c, NOW + 5000, None)));
    batch.push((Seq::new(7), rec(7, other, NOW + 9000, Some(5))));
    db.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    let mut loser = Rec {
        request: 1,
        attempt: 2,
        customer: c.get(),
        owed: 1,
        hedge: HedgeRole::Loser,
        ..Rec::default()
    }
    .build()
    .fields()
    .to_owned();
    loser.at = UnixMillis::new(NOW + 9000);
    db.ledger
        .settle_batch(&[(Seq::new(8), SettlementRecord::new(loser).unwrap())], UnixMillis::new(NOW))
        .await
        .unwrap();
    // Request 3's end never reached the customer: refunded.
    db.sql(&format!(
        "INSERT INTO ledger.refunds SELECT request, attempt, router, customer, pot, collected, \
         charged_day, at_ms, {NOW} FROM ledger.settlements WHERE request = decode('{:032x}', 'hex')",
        3
    ))
    .await
    .unwrap();
    let base = format!("/account/v1/customers/{}/requests", c.get());
    let (status, body) = http(addr, "GET", &format!("{base}?limit=4"), TOKEN).await;
    assert_eq!(status, 200, "{body}");
    let page = body["requests"].as_array().unwrap();
    let ids: Vec<&str> = page.iter().map(|r| r["request_id"].as_str().unwrap()).collect();
    assert_eq!(
        ids,
        [
            format!("req_{:032x}", 6),
            format!("req_{:032x}", 5),
            format!("req_{:032x}", 4),
            format!("req_{:032x}", 3)
        ]
    );
    let r = &page[3];
    assert_eq!(r["at_ms"], NOW + 3000);
    assert_eq!(r["attempt"], 1);
    assert_eq!(r["key_id"], "1");
    assert_eq!(r["provider"], "deepinfra");
    assert_eq!((r["prompt_tokens"].as_u64(), r["cached_tokens"].as_u64()), (Some(100), Some(0)));
    assert_eq!(r["completion_tokens"], 10);
    assert_eq!(r["status"], "completed");
    assert_eq!(
        (r["charged_units"].as_str(), r["refunded_units"].as_str()),
        (Some("100"), Some("100"))
    );
    assert_eq!(page[2]["refunded_units"], "0");
    let next = body["next"].as_str().unwrap().to_string();
    let (_, body) = http(addr, "GET", &format!("{base}?limit=4&before={next}"), TOKEN).await;
    let rest: Vec<&str> = body["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["request_id"].as_str().unwrap())
        .collect();
    assert_eq!(rest, [format!("req_{:032x}", 2), format!("req_{:032x}", 1)]);
    assert_eq!(body["next"], Value::Null, "a short page is the last");
    // from_ms bounds the oldest.
    let (_, body) = http(addr, "GET", &format!("{base}?from_ms={}", NOW + 4000), TOKEN).await;
    assert_eq!(body["requests"].as_array().unwrap().len(), 3);
    // Bad input, auth, an unknown customer.
    for q in ["limit=0", "limit=201", "limit=x", "from_ms=x", "before=12", "before=a.b", "limit=-1"]
    {
        assert_eq!(http(addr, "GET", &format!("{base}?{q}"), TOKEN).await.0, 422, "{q}");
    }
    let long = format!("{base}?from_ms={}", "1".repeat(600));
    assert_eq!(http(addr, "GET", &long, TOKEN).await.0, 422);
    assert_eq!(http(addr, "GET", &base, "").await.0, 401);
    assert_eq!(http(addr, "GET", "/account/v1/customers/999/requests", TOKEN).await.0, 404);
    server.abort();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn credit_history_pages_newest_first() {
    let Some(db) = TestDb::new("reads_credits").await else { return };
    let (addr, server) = serve(&db).await;
    let c = prepaid(&db, USD).await;
    for (kind, amount, reference) in [
        (DepositKind::Topup, 2 * USD, "stripe-a"),
        (DepositKind::Promo, USD, "promo-a"),
        (DepositKind::Reversal, -USD, "rev-a"),
    ] {
        let d = Deposit {
            customer: c,
            kind,
            amount,
            reference: reference.into(),
            at: UnixMillis::new(NOW + 7),
        };
        db.ledger.deposit(d).await.unwrap();
    }
    let base = format!("/account/v1/customers/{}/credit/history", c.get());
    let (status, body) = http(addr, "GET", &format!("{base}?limit=2"), TOKEN).await;
    assert_eq!(status, 200, "{body}");
    let page = body["credits"].as_array().unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0]["kind"], "reversal");
    assert_eq!(page[0]["amount_units"], (-USD).to_string());
    assert_eq!(page[0]["reference"], "rev-a");
    assert_eq!(page[0]["at_ms"], NOW + 7);
    assert_eq!(page[1]["pot"], "promo");
    let next = body["next"].as_str().unwrap().to_string();
    let (_, body) = http(addr, "GET", &format!("{base}?limit=2&before={next}"), TOKEN).await;
    let rest = body["credits"].as_array().unwrap();
    assert_eq!(rest.len(), 2, "the topup and the seed deposit");
    assert_eq!(rest[0]["reference"], "stripe-a");
    assert_eq!(rest[1]["pot"], "cash");
    assert_eq!(body["next"], "1");
    let (_, body) = http(addr, "GET", &format!("{base}?before=1"), TOKEN).await;
    assert_eq!((body["credits"].as_array().unwrap().len(), &body["next"]), (0, &Value::Null));
    for q in ["limit=0", "limit=201", "limit=x", "before=x"] {
        assert_eq!(http(addr, "GET", &format!("{base}?{q}"), TOKEN).await.0, 422, "{q}");
    }
    assert_eq!(http(addr, "GET", &base, "wrong").await.0, 401);
    assert_eq!(http(addr, "GET", "/account/v1/customers/999/credit/history", TOKEN).await.0, 404);
    server.abort();
    db.finish().await;
}

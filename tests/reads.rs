//! The account API's lists (keys, requests, credit history) and the public miners page, over
//! HTTP against a migrated database.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]
#![allow(clippy::too_many_lines)]

mod common;

use common::{Rec, TestDb};
use serde_json::Value;
use sn46_ledger::account::{Billing, Deposit, DepositKind, NewCustomer, key_hash};
use sn46_ledger::miners::{GAP_WAIT_MILLIS, MinerBook};
use sn46_types::ids::{CustomerId, Hotkey, UnixMillis};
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

#[tokio::test(flavor = "multi_thread")]
async fn the_credit_history_shows_a_credit_by_its_kind() {
    let Some(db) = TestDb::new("reads_credit_kind").await else { return };
    let c = prepaid(&db, USD).await;
    let d = Deposit {
        customer: c,
        kind: DepositKind::Credit,
        amount: 2 * USD,
        reference: "goodwill-1".into(),
        at: UnixMillis::new(NOW + 9),
    };
    db.ledger.deposit(d).await.unwrap();
    let page = db.ledger.credits(c, None, 10).await.unwrap();
    assert_eq!(page.len(), 2, "the credit and the seed deposit");
    assert_eq!(
        (page[0].kind.as_str(), page[0].amount, page[0].reference.as_str(), page[0].at_ms),
        ("credit", 2 * USD, "goodwill-1", i64::try_from(NOW + 9).unwrap())
    );
    assert_eq!(page[0].pot, page[1].pot, "a credit is cash, like the topup");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_public_miners_page_needs_no_token_and_shows_only_miner_totals() {
    let Some(db) = TestDb::new("reads_miners").await else { return };
    let (addr, server) = serve(&db).await;
    let c = prepaid(&db, USD).await;
    let now = sn46_types::ids::UnixMillis::new(
        u64::try_from(
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis(),
        )
        .unwrap(),
    );
    let at = now.get();
    let batch = [
        (Seq::new(1), rec(1, c, at - 1000, Some(5))),
        (Seq::new(2), rec(2, c, at - 2000, Some(5))),
        // Two days ago: all time only.
        (Seq::new(3), rec(3, c, at - 2 * 86_400_000, Some(5))),
        // The house is no miner.
        (Seq::new(4), rec(4, c, at - 1000, None)),
    ];
    db.ledger.settle_batch(&batch, now).await.unwrap();
    let hotkey = "\\x".to_string() + &"07".repeat(32);
    db.sql(&format!(
        "INSERT INTO validator.epoch_watermarks VALUES (1, 4, {})",
        at - 3 * 86_400_000
    ))
    .await
    .unwrap();
    db.sql(&format!("INSERT INTO validator.epoch_watermarks VALUES (2, 4, {})", at - 60_000))
        .await
        .unwrap();
    let ours = "\\x".to_string() + &"0a".repeat(32);
    let other = "\\x".to_string() + &"0b".repeat(32);
    db.sql(&format!("INSERT INTO validator.reference (hotkey) VALUES ('{ours}')")).await.unwrap();
    // Our validator's lines count; another validator's lines for the same epochs never do.
    for (validator, epoch, credited) in [(&ours, 1, 40), (&ours, 2, 50), (&other, 2, 999)] {
        db.sql(&format!(
            "INSERT INTO validator.epoch_payouts VALUES ('{validator}', {epoch}, 5, '{hotkey}', \
             0, {credited}, 0, 0, 0, '{}')",
            "\\x".to_string() + &"00".repeat(32)
        ))
        .await
        .unwrap();
    }
    let (status, body) = http(addr, "GET", "/public/v1/miners", "").await;
    assert_eq!(status, 200, "{body}");
    let miners = body["miners"].as_array().unwrap();
    assert_eq!(miners.len(), 1, "{body}");
    let m = &miners[0];
    assert_eq!(m["hotkey"], Hotkey::from_public_key([7; 32]).to_string());
    assert_eq!(m["uid"], 5);
    assert_eq!(m["last_24h"]["requests"], 2);
    assert_eq!(m["last_24h"]["prompt_tokens"], 200);
    assert_eq!(m["last_24h"]["completion_tokens"], 20);
    assert_eq!(m["last_24h"]["owed_units"], "180");
    assert_eq!(m["last_24h"]["credited_units"], "50");
    assert_eq!(m["all_time"]["requests"], 3);
    assert_eq!(m["all_time"]["owed_units"], "270");
    assert_eq!(m["all_time"]["credited_units"], "90");
    assert_eq!(body["caught_up"], true);
    let text = body.to_string();
    assert!(!text.contains("customer") && !text.contains("charged"), "{text}");
    // A wrong method; a token is not needed but does no harm.
    assert_eq!(http(addr, "POST", "/public/v1/miners", "").await.0, 405);
    assert_eq!(http(addr, "GET", "/public/v1/miners", TOKEN).await.0, 200);
    // Nothing else is public.
    assert_eq!(http(addr, "GET", "/public/v1/other", "").await.0, 401);
    assert_eq!(http(addr, "GET", &format!("/account/v1/customers/{}", c.get()), "").await.0, 401);
    server.abort();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_miner_book_counts_a_late_commit_once_and_gives_a_gap_up_after_the_wait() {
    let Some(db) = TestDb::new("reads_miner_gaps").await else { return };
    let c = prepaid(&db, USD).await;
    let t: i64 = 1_800_000_000_000;
    let at = u64::try_from(t).unwrap();
    let settle = |seq: u64, request: u128| (Seq::new(seq), rec(request, c, at, Some(5)));
    db.ledger.settle_batch(&[settle(1, 1)], UnixMillis::new(at)).await.unwrap();
    // Sequence numbers 2..=9 are taken and not yet committed: the next row is 10.
    db.sql("SELECT setval('ledger.settlements_ledger_seq_seq', 9)").await.unwrap();
    db.ledger.settle_batch(&[settle(2, 2)], UnixMillis::new(at)).await.unwrap();
    let mut book = MinerBook::new();
    let requests = |book: &MinerBook| book.json(t)["miners"][0]["all_time"]["requests"].as_u64();
    book.refresh(&db.ledger, t).await.unwrap();
    assert_eq!(requests(&book), Some(2));
    // Number 5 commits late, inside the wait: counted once.
    db.sql("SELECT setval('ledger.settlements_ledger_seq_seq', 4)").await.unwrap();
    db.ledger.settle_batch(&[settle(3, 3)], UnixMillis::new(at)).await.unwrap();
    book.refresh(&db.ledger, t + 1_000).await.unwrap();
    book.refresh(&db.ledger, t + 2_000).await.unwrap();
    assert_eq!(requests(&book), Some(3));
    // After the wait the gaps are given up, one wait each; a number committed after that is not
    // counted (no settle transaction runs that long).
    let mut clock = t + 2_000;
    for _ in 0..10 {
        clock += GAP_WAIT_MILLIS;
        book.refresh(&db.ledger, clock).await.unwrap();
    }
    db.sql("SELECT setval('ledger.settlements_ledger_seq_seq', 2)").await.unwrap();
    db.ledger.settle_batch(&[settle(4, 4)], UnixMillis::new(at)).await.unwrap();
    db.sql("SELECT setval('ledger.settlements_ledger_seq_seq', 20)").await.unwrap();
    db.ledger.settle_batch(&[settle(5, 5)], UnixMillis::new(at)).await.unwrap();
    book.refresh(&db.ledger, clock + 1).await.unwrap();
    assert_eq!(
        requests(&book),
        Some(4),
        "the row after the given-up gap is not counted twice or late"
    );
    db.finish().await;
}

/// What control reads for a miner's own earnings page, through functions that answer for one
/// hotkey: owed per day, provider and model, the balance (paid, written off, queued, pending) and
/// the payout lines; control's role reads no payout table and no other miner's rows.
/// When control names another reference validator, the book counts its payout lines alone,
/// never on top of the previous one's.
#[tokio::test(flavor = "multi_thread")]
async fn the_miner_book_starts_over_when_the_reference_changes() {
    let Some(db) = TestDb::new("reads_miner_reference").await else { return };
    let c = prepaid(&db, USD).await;
    let t: i64 = 1_800_000_000_000;
    let at = u64::try_from(t).unwrap();
    db.ledger
        .settle_batch(&[(Seq::new(1), rec(1, c, at, Some(5)))], UnixMillis::new(at))
        .await
        .unwrap();
    db.sql(&format!("INSERT INTO validator.epoch_watermarks VALUES (1, 1, {t})")).await.unwrap();
    let key = |b: &str| "\\x".to_string() + &b.repeat(32);
    let (a, b) = (key("0a"), key("0b"));
    for (validator, credited) in [(&a, 40), (&b, 7)] {
        db.sql(&format!(
            "INSERT INTO validator.epoch_payouts VALUES ('{validator}', 1, 5, '{}', 0, {credited}, \
             0, 0, 0, '{}')",
            key("07"),
            key("00")
        ))
        .await
        .unwrap();
    }
    db.sql(&format!("INSERT INTO validator.reference (hotkey) VALUES ('{a}')")).await.unwrap();
    let mut book = MinerBook::new();
    let all = |book: &MinerBook, field: &str| book.json(t)["miners"][0]["all_time"][field].clone();
    book.refresh(&db.ledger, t).await.unwrap();
    assert_eq!(all(&book, "credited_units"), "40");
    db.sql(&format!("UPDATE validator.reference SET hotkey = '{b}'")).await.unwrap();
    book.refresh(&db.ledger, t + 1_000).await.unwrap();
    assert_eq!(book.json(t)["caught_up"], false, "it starts over");
    book.refresh(&db.ledger, t + 2_000).await.unwrap();
    assert_eq!(all(&book, "credited_units"), "7");
    assert_eq!(all(&book, "requests"), 1, "settlements counted once");
    assert_eq!(book.json(t)["caught_up"], true);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_miners_earnings_are_its_own_and_add_up() {
    let Some(db) = TestDb::new("reads_miner_earnings").await else { return };
    let c = prepaid(&db, USD).await;
    let at = NOW;
    let loser = {
        let mut f = Rec {
            request: 4,
            attempt: 2,
            customer: c.get(),
            owed: 90,
            hedge: HedgeRole::Loser,
            uid: Some(5),
            ..Rec::default()
        }
        .build()
        .fields()
        .to_owned();
        f.at = UnixMillis::new(at - 1000);
        SettlementRecord::new(f).unwrap()
    };
    let batch = [
        (Seq::new(1), rec(1, c, at - 1000, Some(5))),
        (Seq::new(2), rec(2, c, at - 2000, Some(5))),
        (Seq::new(3), rec(3, c, at - 2 * 86_400_000, Some(5))),
        (Seq::new(4), loser),
        (Seq::new(5), rec(5, c, at - 1000, Some(5))),
    ];
    db.ledger.settle_batch(&batch, UnixMillis::new(at)).await.unwrap();
    let (mine, other) = ("07".repeat(32), "08".repeat(32));
    // The last row belongs to another miner.
    db.sql(&format!(
        "UPDATE ledger.settlements SET payee_hotkey = decode('{other}', 'hex') WHERE ledger_seq = \
         (SELECT max(ledger_seq) FROM ledger.settlements)"
    ))
    .await
    .unwrap();
    // Three settled epochs close after the first, second and third settlement (90 owed each):
    // 1 claims 90, is credited 30 and carries 60; 2 claims 150, is credited 170, 20 beyond its
    // claim (the miner keeps it; it pays nothing down) and carries nothing; 3 claims 90, is
    // credited nothing, writes off 5 as dust and carries 85. The hedge's loser is not settled.
    let lines = [(1, 90, 30, 60, 0), (2, 150, 170, 0, 0), (3, 90, 0, 85, 5)];
    // The lines are our own validator's: the reference.
    let ours = "0a".repeat(32);
    db.sql(&format!("INSERT INTO validator.reference (hotkey) VALUES (decode('{ours}', 'hex'))"))
        .await
        .unwrap();
    for (epoch, claim, credited, carried, dust) in lines {
        db.sql(&format!(
            "INSERT INTO validator.epoch_watermarks SELECT {epoch}, ledger_seq, 0 FROM \
             ledger.settlements ORDER BY ledger_seq OFFSET {} LIMIT 1",
            epoch - 1
        ))
        .await
        .unwrap();
        db.sql(&format!(
            "INSERT INTO validator.epoch_payouts VALUES (decode('{ours}', 'hex'), {epoch}, 5, \
             decode('{mine}', 'hex'), {claim}, {credited}, {carried}, {dust}, 0, \
             decode(repeat('00', 32), 'hex'))"
        ))
        .await
        .unwrap();
    }
    let balance = |hotkey: &str, column: &str| {
        format!("SELECT {column}::BIGINT AS v FROM ledger.miner_balance(decode('{hotkey}', 'hex'))")
    };
    assert_eq!(db.value(&balance(&mine, "owed")).await, 360, "the hedge's loser is owed too");
    assert_eq!(db.value(&balance(&mine, "paid")).await, 200);
    assert_eq!(db.value(&balance(&mine, "excess")).await, 20);
    assert_eq!(db.value(&balance(&mine, "written_off")).await, 5);
    assert_eq!(db.value(&balance(&mine, "queued")).await, 85, "the last line's carry");
    assert_eq!(db.value(&balance(&mine, "pending")).await, 90, "after the settled watermark");
    // owed = paid - excess + written off + queued + pending.
    assert_eq!(200 - 20 + 5 + 85 + 90, 360);
    assert_eq!(db.value(&balance(&other, "owed")).await, 90, "only its own row");
    assert_eq!(db.value(&balance(&other, "paid")).await, 0);
    let owed = |since: u64, column: &str| {
        format!(
            "SELECT sum({column})::BIGINT AS v FROM ledger.miner_owed(decode('{mine}', 'hex'), \
             {since}::BIGINT)"
        )
    };
    assert_eq!(db.value(&owed(0, "requests")).await, 3, "a hedge's loser is no request");
    assert_eq!(db.value(&owed(0, "hedge_lost")).await, 1);
    assert_eq!(db.value(&owed(0, "owed")).await, 360);
    assert_eq!(db.value(&owed(at - 86_400_000, "requests")).await, 2);
    assert_eq!(db.value(&owed(at - 86_400_000, "owed")).await, 270);
    let lines = format!(
        "SELECT count(*)::BIGINT AS v FROM ledger.miner_payouts(decode('{mine}', 'hex'), 200)"
    );
    let newest = format!("SELECT epoch AS v FROM ledger.miner_payouts(decode('{mine}', 'hex'), 1)");
    assert_eq!(db.value(&newest).await, 3, "newest first");
    assert_eq!(db.value(&lines).await, 3);
    let call = format!("SELECT * FROM ledger.miner_balance(decode('{mine}', 'hex'))");
    assert!(db.as_role("sn46_control", &call).await.is_ok());
    let call = format!("SELECT * FROM ledger.miner_owed(decode('{mine}', 'hex'), 0::BIGINT)");
    assert!(db.as_role("sn46_control", &call).await.is_ok());
    let call = format!("SELECT * FROM ledger.miner_payouts(decode('{mine}', 'hex'), 5)");
    assert!(db.as_role("sn46_control", &call).await.is_ok());
    assert!(db.as_role("sn46_control", "SELECT * FROM validator.epoch_payouts").await.is_err());
    assert!(db.as_role("sn46_control", "SELECT owed FROM ledger.settlements").await.is_err());
    db.finish().await;
}

//! Gamma crediting, balances, nonces and grants (ADR 0030), on a fresh database per test.
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::arithmetic_side_effects)]

mod common;

use common::TestDb;
use sn46_ledger::LedgerError;
use sn46_ledger::gamma::{GammaBalance, GammaPage};
use sn46_types::ids::{Block, Hotkey, Netuid, UnixMillis};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const NETUID: Netuid = Netuid::new(46);
const GAMMA: u64 = 1_000_000_000;
/// Ledger units per gamma (1 gamma = 1 USD = 10^10 units).
const USD: i64 = 10_000_000_000;

fn hot(n: u8) -> Hotkey {
    Hotkey::from_public_key([n; 32])
}

fn page(counter: u64, block: u64, totals: &[(Hotkey, u64)], last: bool) -> GammaPage {
    GammaPage {
        netuid: NETUID,
        service: hot(1),
        counter,
        block: Block::new(block),
        totals: totals.to_vec(),
        last,
        at: UnixMillis::new(1_000 + block),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn growth_is_credited_once_to_an_unlabelled_account_made_on_the_first_spend() {
    let Some(db) = TestDb::new("gamma_credit").await else { return };
    let (a, b) = (hot(10), hot(11));
    assert_eq!(db.ledger.gamma_balance(&a).await.unwrap(), GammaBalance::default());
    assert_eq!(db.ledger.customer_by_hotkey(&a).await.unwrap(), None);

    let first = db.ledger.credit_gamma(&page(0, 100, &[(a, GAMMA), (b, 5 * GAMMA)], true)).await;
    let first = first.unwrap();
    assert_eq!((first.hotkeys, first.units), (2, 6 * USD));
    let customer = db.ledger.customer_by_hotkey(&a).await.unwrap().unwrap();
    assert_eq!(db.ledger.profile(customer).await.unwrap().unwrap().0, None, "no label");
    let balance = db.ledger.gamma_balance(&a).await.unwrap();
    assert_eq!(balance, GammaBalance { credited: USD, used: 0, remaining: USD });

    // The same totals again, from the same or a later block: nothing more.
    let again = db.ledger.credit_gamma(&page(0, 100, &[(a, GAMMA), (b, 5 * GAMMA)], true)).await;
    assert_eq!(again.unwrap().units, 0);
    let later = db.ledger.credit_gamma(&page(0, 105, &[(a, GAMMA)], true)).await.unwrap();
    assert_eq!(later.units, 0);
    // Growth only.
    let grown = db.ledger.credit_gamma(&page(0, 110, &[(a, 3 * GAMMA / 2)], true)).await;
    assert_eq!(grown.unwrap().units, USD / 2);
    assert_eq!(db.ledger.gamma_balance(&a).await.unwrap().credited, 3 * USD / 2);
    assert_eq!(db.value("SELECT count(*)::BIGINT AS v FROM ledger.deposits").await, 3);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scan_that_goes_back_is_refused_and_a_grown_counter_starts_totals_again() {
    let Some(db) = TestDb::new("gamma_order").await else { return };
    let a = hot(10);
    db.ledger.credit_gamma(&page(0, 100, &[(a, 4 * GAMMA)], true)).await.unwrap();
    for stale in [page(0, 99, &[(a, 5 * GAMMA)], true), page(0, 101, &[(a, 3 * GAMMA)], true)] {
        assert!(matches!(db.ledger.credit_gamma(&stale).await, Err(LedgerError::Range(_))));
    }
    // Dissolved and registered again: the chain's total restarted at 2.
    let reset = db.ledger.credit_gamma(&page(1, 200, &[(a, 2 * GAMMA)], true)).await.unwrap();
    assert_eq!(reset.units, 2 * USD);
    assert_eq!(db.ledger.gamma_balance(&a).await.unwrap().credited, 6 * USD);
    // And the old counter is refused from now on.
    let old = db.ledger.credit_gamma(&page(0, 300, &[(a, 9 * GAMMA)], true)).await;
    assert!(matches!(old, Err(LedgerError::Range(_))));
    // A page that names a hotkey twice, or is too long, changes nothing.
    let twice = page(1, 300, &[(a, 3 * GAMMA), (a, 4 * GAMMA)], true);
    assert!(db.ledger.credit_gamma(&twice).await.is_err());
    let long: Vec<_> = (0..=200_u16).map(|i| (hot((i % 200) as u8), GAMMA)).collect();
    assert!(db.ledger.credit_gamma(&page(1, 300, &long, true)).await.is_err());
    assert_eq!(db.ledger.gamma_balance(&a).await.unwrap().credited, 6 * USD);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_crediters_at_once_credit_each_total_once() {
    let Some(db) = TestDb::new("gamma_race").await else { return };
    let totals: Vec<_> = (10..60).map(|n| (hot(n), u64::from(n) * GAMMA)).collect();
    let expected: i64 = (10..60).map(|n| i64::from(n) * USD).sum();
    let runs = (0..8).map(|_| {
        let (ledger, p) = (db.ledger.clone(), page(0, 100, &totals, true));
        tokio::spawn(async move { ledger.credit_gamma(&p).await })
    });
    let mut credited = 0;
    for run in futures_util::future::join_all(runs).await {
        credited += run.unwrap().unwrap().units;
    }
    assert_eq!(credited, expected);
    let deposits = db.value("SELECT sum(amount)::BIGINT AS v FROM ledger.deposits").await;
    assert_eq!(deposits, expected);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_moves_on_the_last_page_of_a_scan_even_an_empty_one() {
    let Some(db) = TestDb::new("gamma_progress").await else { return };
    assert_eq!(db.ledger.gamma_scanned_ms(NETUID, &hot(1)).await.unwrap(), None);
    db.ledger.credit_gamma(&page(0, 100, &[(hot(10), GAMMA)], false)).await.unwrap();
    assert_eq!(db.ledger.gamma_scanned_ms(NETUID, &hot(1)).await.unwrap(), Some(0));
    db.ledger.credit_gamma(&page(0, 100, &[], true)).await.unwrap();
    assert_eq!(db.ledger.gamma_scanned_ms(NETUID, &hot(1)).await.unwrap(), Some(1_100));
    db.ledger.credit_gamma(&page(0, 140, &[], true)).await.unwrap();
    assert_eq!(db.ledger.gamma_scanned_ms(NETUID, &hot(1)).await.unwrap(), Some(1_140));
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_balance_counts_settled_use_refunds_and_direct_holds() {
    let Some(db) = TestDb::new("gamma_balance").await else { return };
    let a = hot(10);
    db.ledger.credit_gamma(&page(0, 100, &[(a, 2 * GAMMA)], true)).await.unwrap();
    let customer = db.ledger.customer_by_hotkey(&a).await.unwrap().unwrap().get();
    // A settled request took 0.5 USD; another request holds 0.25 USD directly.
    db.sql(&format!(
        "UPDATE ledger.wallets SET cash = cash - {}, held_direct = {} WHERE customer = {customer}",
        USD / 2,
        USD / 4
    ))
    .await
    .unwrap();
    let balance = db.ledger.gamma_balance(&a).await.unwrap();
    assert_eq!(balance, GammaBalance { credited: 2 * USD, used: USD / 2, remaining: 5 * USD / 4 });
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nonce_is_accepted_once_and_pruned_after_its_window() {
    let Some(db) = TestDb::new("gamma_nonce").await else { return };
    let (a, b) = (hot(10), hot(11));
    let at = |ms| UnixMillis::new(ms);
    assert!(db.ledger.seen_nonce(&a, 7, at(1_000)).await.unwrap());
    assert!(!db.ledger.seen_nonce(&a, 7, at(1_001)).await.unwrap(), "a replay");
    assert!(db.ledger.seen_nonce(&b, 7, at(1_002)).await.unwrap(), "another hotkey's nonce");
    assert_eq!(db.ledger.prune_nonces(at(1_002)).await.unwrap(), 1);
    assert!(db.ledger.seen_nonce(&a, 7, at(70_000)).await.unwrap());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_role_has_what_gamma_needs_and_no_more() {
    let Some(db) = TestDb::new("gamma_roles").await else { return };
    db.ledger.credit_gamma(&page(0, 100, &[(hot(10), GAMMA)], true)).await.unwrap();
    let router = [
        "SELECT customer FROM ledger.hotkeys",
        "SELECT scanned_ms FROM ledger.gamma_progress",
        "SELECT sum(amount) FROM ledger.deposits",
        "INSERT INTO ledger.btauth_nonces VALUES ('x', 1, 1)",
        "DELETE FROM ledger.btauth_nonces WHERE seen_ms < 5",
    ];
    for statement in router {
        assert!(db.as_role("sn46_router", statement).await.is_ok(), "{statement}");
    }
    let not_router = [
        "INSERT INTO ledger.hotkeys VALUES ('y', 1, 1)",
        "UPDATE ledger.gamma_progress SET scanned_ms = 9",
        "SELECT total FROM ledger.gamma_marks",
        "INSERT INTO ledger.deposits (reference, customer, pot, amount, kind, at_ms) \
         VALUES ('r', 1, 1, 1, 'gamma', 1)",
    ];
    for statement in not_router {
        assert!(db.as_role("sn46_router", statement).await.is_err(), "{statement}");
    }
    let api =
        ["SELECT total FROM ledger.gamma_marks", "UPDATE ledger.gamma_progress SET scanned_ms = 9"];
    for statement in api {
        assert!(db.as_role("sn46_api", statement).await.is_ok(), "{statement}");
    }
    assert!(db.as_role("sn46_control", "SELECT * FROM ledger.hotkeys").await.is_err());
    db.finish().await;
}

async fn http(addr: std::net::SocketAddr, path: &str, token: &str, body: &str) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
async fn the_crediter_route_takes_its_own_token_netuid_and_service_only() {
    let Some(db) = TestDb::new("gamma_http").await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (admin, crediter) = ("a".repeat(40), "g".repeat(40));
    let access =
        sn46_ledger::api::GammaAccess { token: crediter.clone(), netuid: NETUID, service: hot(1) };
    let server = tokio::spawn(sn46_ledger::api::serve_all(
        db.ledger.clone(),
        listener,
        admin.clone(),
        sn46_ledger::api::Limits::DEFAULT,
        Some(access),
    ));
    let route = "/account/v1/gamma/credit";
    let body = |netuid: u16, service: &Hotkey| {
        format!(
            r#"{{"netuid":{netuid},"service":"{service}","counter":"0","block":"100","last":true,"totals":[["{}","{GAMMA}"]]}}"#,
            hot(10)
        )
    };
    assert_eq!(http(addr, route, &admin, &body(46, &hot(1))).await.0, 401, "the admin token");
    assert_eq!(http(addr, route, &crediter, &body(47, &hot(1))).await.0, 403);
    assert_eq!(http(addr, route, &crediter, &body(46, &hot(2))).await.0, 403);
    assert_eq!(http(addr, route, &crediter, "{}").await.0, 422);
    let (status, reply) = http(addr, route, &crediter, &body(46, &hot(1))).await;
    assert_eq!(
        (status, reply.as_str()),
        (200, r#"{"credited_hotkeys":1,"credited_units":"10000000000"}"#)
    );
    // The crediter's token opens nothing else; the admin cannot deposit gamma by hand.
    assert_eq!(http(addr, "/account/v1/customers", &crediter, "{}").await.0, 401);
    let customer = db.ledger.customer_by_hotkey(&hot(10)).await.unwrap().unwrap().get();
    let manual = r#"{"kind":"gamma","amount_units":"1","reference":"by-hand"}"#;
    let path = format!("/account/v1/customers/{customer}/credit");
    assert_eq!(http(addr, &path, &admin, manual).await.0, 422);
    server.abort();
    db.finish().await;
}

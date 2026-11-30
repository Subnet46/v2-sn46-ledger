//! Lease operations: slices, the floor and the ceiling, idempotent calls and returns.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]

mod common;

use common::TestDb;
use sn46_ledger::lease::{LEASE_CEILING, LEASE_FLOOR};
use sn46_ledger::{LeaseAnswer, LeaseAsk, LedgerError, ReturnAnswer, ReturnOf};
use sn46_types::ids::{CustomerId, RouterInstance, UnixMillis};
use sn46_types::money::{Funding, Lease};
use sn46_types::units::{Charge, Units};

const USD: u64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

fn ask(router: u16, customer: u64, want: u64, call_id: u64) -> LeaseAsk {
    LeaseAsk {
        router: RouterInstance::new(router),
        customer: CustomerId::new(customer),
        funding: Funding::Cash,
        want: Charge::new(Units::new(want)),
        call_id,
        now: UnixMillis::new(NOW),
    }
}

fn granted(answer: LeaseAnswer) -> Lease {
    match answer {
        LeaseAnswer::Granted(lease) => lease,
        LeaseAnswer::BelowFloor => panic!("below floor"),
    }
}

async fn live(db: &TestDb, routers: u16) {
    for r in 1..=routers {
        db.ledger.router_heartbeat(RouterInstance::new(r), UnixMillis::new(NOW)).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_is_the_want_or_half_the_free_balance_per_live_router_or_fifty_dollars() {
    let Some(db) = TestDb::new("lease_slice").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    live(&db, 1).await;
    assert_eq!(
        granted(db.ledger.lease_take(ask(1, 1, USD, 1)).await.unwrap()).amount.units().get(),
        USD
    );
    // 9 free, one live router: at most 4.5.
    let big = granted(db.ledger.lease_take(ask(1, 1, 100 * USD, 2)).await.unwrap());
    assert_eq!(big.amount.units().get(), 9 * USD / 2);
    live(&db, 2).await;
    // 4.5 free, two live routers: at most 1.125.
    let shared = granted(db.ledger.lease_take(ask(2, 1, 100 * USD, 1)).await.unwrap());
    assert_eq!(shared.amount.units().get(), 9 * USD / 2 / 4);
    assert!(big.token > 0 && shared.token > big.token, "tokens only grow");
    db.customer(2, "prepaid", 1, 1_000 * USD, None).await;
    let capped = granted(db.ledger.lease_take(ask(1, 2, 400 * USD, 3)).await.unwrap());
    assert_eq!(capped.amount.units(), LEASE_CEILING);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nearly_empty_wallet_is_below_the_floor() {
    let Some(db) = TestDb::new("lease_floor").await else { return };
    // Three cents, two live routers: 0.75 cents a slice, under the one-cent floor.
    db.customer(1, "prepaid", 1, 3 * LEASE_FLOOR.get(), None).await;
    live(&db, 2).await;
    assert_eq!(db.ledger.lease_take(ask(1, 1, USD, 1)).await.unwrap(), LeaseAnswer::BelowFloor);
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn asking_again_with_a_call_id_returns_the_first_grant() {
    let Some(db) = TestDb::new("lease_repeat").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    live(&db, 1).await;
    let first = granted(db.ledger.lease_take(ask(1, 1, USD, 7)).await.unwrap());
    let again = granted(db.ledger.lease_take(ask(1, 1, 2 * USD, 7)).await.unwrap());
    assert_eq!(first, again);
    assert_eq!(
        db.value("SELECT leased AS v FROM ledger.wallets").await,
        i64::try_from(USD).unwrap()
    );
    // Another router's call 7 is another call.
    let other = granted(db.ledger.lease_take(ask(2, 1, USD, 7)).await.unwrap());
    assert_ne!(other.token, first.token);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_return_counts_once_and_the_last_one_frees_the_rest_and_closes_the_lease() {
    let Some(db) = TestDb::new("lease_return").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    live(&db, 1).await;
    let lease = granted(db.ledger.lease_take(ask(1, 1, 4 * USD, 1)).await.unwrap());
    let back = |seq, amount, last| ReturnOf {
        router: RouterInstance::new(1),
        epoch: 1,
        seq,
        customer: CustomerId::new(1),
        token: lease.token,
        amount: Charge::new(Units::new(amount)),
        last,
        at: UnixMillis::new(NOW),
    };
    assert_eq!(
        db.ledger.lease_return(back(5, USD, false)).await.unwrap(),
        ReturnAnswer::Freed(Units::new(USD))
    );
    assert_eq!(db.ledger.lease_return(back(5, USD, false)).await.unwrap(), ReturnAnswer::Duplicate);
    assert_eq!(
        db.value("SELECT leased AS v FROM ledger.wallets").await,
        i64::try_from(3 * USD).unwrap()
    );
    assert_eq!(
        db.ledger.lease_return(back(6, 0, true)).await.unwrap(),
        ReturnAnswer::Freed(Units::new(3 * USD))
    );
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets").await, 0);
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.leases WHERE closed").await, 1);
    // A late return after the last frees nothing and keeps the lease closed.
    assert_eq!(
        db.ledger.lease_return(back(7, USD, false)).await.unwrap(),
        ReturnAnswer::Freed(Units::ZERO)
    );
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.leases WHERE closed").await, 1);
    let foreign = ReturnOf { router: RouterInstance::new(2), ..back(8, USD, false) };
    assert!(matches!(db.ledger.lease_return(foreign).await, Err(LedgerError::NotYours(_))));
    // Codex 4: a router that started with an empty spool numbers from 1 again, in a new epoch.
    let fresh = granted(db.ledger.lease_take(ask(1, 1, 2 * USD, 2)).await.unwrap());
    let again = ReturnOf { epoch: 2, token: fresh.token, ..back(5, USD, false) };
    assert_eq!(db.ledger.lease_return(again).await.unwrap(), ReturnAnswer::Freed(Units::new(USD)));
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoiced_pot_leases_against_what_is_left_of_todays_ceiling() {
    let Some(db) = TestDb::new("lease_invoiced").await else { return };
    db.customer(1, "invoiced", 1, 0, Some(20 * USD)).await;
    live(&db, 1).await;
    db.sql(&format!(
        "UPDATE ledger.wallets SET ceiling_used = {}, ceiling_day = {}",
        16 * USD,
        NOW / 86_400_000
    ))
    .await
    .unwrap();
    // 4 left today, one live router: 2.
    assert_eq!(
        granted(db.ledger.lease_take(ask(1, 1, 10 * USD, 1)).await.unwrap()).amount.units().get(),
        2 * USD
    );
    // Tomorrow the ceiling starts afresh: (20 - 2 leased) / 2.
    let tomorrow = LeaseAsk { now: UnixMillis::new(NOW + 86_400_000), ..ask(1, 1, 100 * USD, 2) };
    assert_eq!(
        granted(db.ledger.lease_take(tomorrow).await.unwrap()).amount.units().get(),
        9 * USD
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_takes_never_lease_more_than_the_cash() {
    let Some(db) = TestDb::new("lease_race").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    live(&db, 3).await;
    let mut tasks = Vec::new();
    for i in 0..60u64 {
        let ledger = db.ledger.clone();
        let router = u16::try_from(i % 3 + 1).unwrap();
        tasks.push(tokio::spawn(async move { ledger.lease_take(ask(router, 1, USD, i)).await }));
    }
    let mut total = 0;
    for t in tasks {
        if let LeaseAnswer::Granted(lease) = t.await.unwrap().unwrap() {
            total += lease.amount.units().get();
        }
    }
    let leased = u64::try_from(db.value("SELECT leased AS v FROM ledger.wallets").await).unwrap();
    assert_eq!(leased, total);
    assert!(leased <= 10 * USD);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_heartbeat_never_goes_back_and_a_replay_needs_a_known_router() {
    let Some(db) = TestDb::new("heartbeat").await else { return };
    let r = RouterInstance::new(4);
    db.ledger.router_heartbeat(r, UnixMillis::new(NOW)).await.unwrap();
    db.ledger.router_heartbeat(r, UnixMillis::new(NOW - 5_000)).await.unwrap();
    assert_eq!(
        db.value("SELECT last_heartbeat_ms AS v FROM ledger.routers").await,
        i64::try_from(NOW).unwrap()
    );
    assert!(matches!(
        db.ledger.mark_spool_replayed(RouterInstance::new(9), UnixMillis::new(NOW)).await,
        Err(LedgerError::NotFound(_))
    ));
    db.ledger.mark_spool_replayed(r, UnixMillis::new(NOW)).await.unwrap();
    db.finish().await;
}

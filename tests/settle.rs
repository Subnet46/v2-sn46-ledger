//! Settling: dedup per attempt, lease and free-balance draws, the direct path, the watermark.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::{DirectAsk, DirectHold, LeaseAnswer, LeaseAsk, LedgerError, Settled};
use sn46_types::ids::{CustomerId, RequestId, RouterInstance, UnixMillis};
use sn46_types::money::Funding;
use sn46_types::record::{HedgeRole, Seq};
use sn46_types::units::{Charge, Units};

const USD: u64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

async fn lease(db: &TestDb, want: u64, call_id: u64) -> u64 {
    db.ledger.router_heartbeat(RouterInstance::new(1), UnixMillis::new(NOW)).await.unwrap();
    let ask = LeaseAsk {
        router: RouterInstance::new(1),
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        want: Charge::new(Units::new(want)),
        call_id,
        now: UnixMillis::new(NOW),
    };
    match db.ledger.lease_take(ask).await.unwrap() {
        LeaseAnswer::Granted(l) => l.token,
        LeaseAnswer::BelowFloor => panic!("below floor"),
    }
}

async fn wallet(db: &TestDb) -> (i64, i64) {
    (
        db.value("SELECT cash AS v FROM ledger.wallets").await,
        db.value("SELECT leased AS v FROM ledger.wallets").await,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_settles_once_per_attempt_and_a_hedges_two_rows_both_land() {
    let Some(db) = TestDb::new("settle_dedup").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    let token = lease(&db, 4 * USD, 1).await;
    let paid = Rec {
        held: USD,
        priced: USD / 2,
        owed: USD / 4,
        parts: [(token, USD / 2), (0, 0)],
        hedge: HedgeRole::Winner,
        ..Rec::default()
    };
    let loser = Rec {
        attempt: 2,
        held: 0,
        priced: 0,
        owed: USD / 100,
        hedge: HedgeRole::Loser,
        ..Rec::default()
    };
    let batch =
        [(Seq::new(1), paid.build()), (Seq::new(2), loser.build()), (Seq::new(3), paid.build())];
    let first = db.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!((first.inserted, first.duplicates), (2, 1));
    let again = db.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(again, Settled { inserted: 0, duplicates: 3, uncollected: Units::ZERO });
    assert_eq!(
        wallet(&db).await,
        (i64::try_from(10 * USD - USD / 2).unwrap(), i64::try_from(4 * USD - USD / 2).unwrap())
    );
    assert_eq!(
        db.value("SELECT remaining AS v FROM ledger.leases").await,
        i64::try_from(4 * USD - USD / 2).unwrap()
    );
    assert_eq!(
        db.value("SELECT sum(owed)::BIGINT AS v FROM ledger.settlements").await,
        i64::try_from(USD / 4 + USD / 100).unwrap()
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_charge_no_lease_carried_comes_from_the_free_balance_and_never_below_zero() {
    let Some(db) = TestDb::new("settle_free").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let small = Rec { held: USD / 2, priced: USD / 2, ..Rec::default() };
    let big = Rec { request: 2, held: USD, priced: USD, ..Rec::default() };
    let out = db
        .ledger
        .settle_batch(
            &[(Seq::new(1), small.build()), (Seq::new(2), big.build())],
            UnixMillis::new(NOW),
        )
        .await
        .unwrap();
    assert_eq!(out.inserted, 2);
    assert_eq!(out.uncollected, Units::new(USD / 2), "the second charge found only half a dollar");
    assert_eq!(wallet(&db).await, (0, 0));
    assert_eq!(
        db.value("SELECT sum(collected)::BIGINT AS v FROM ledger.settlements").await,
        i64::try_from(USD).unwrap()
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_hold_is_held_once_and_its_settlement_releases_it() {
    let Some(db) = TestDb::new("settle_direct").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(9),
        amount: Charge::new(Units::new(USD / 2)),
        now: UnixMillis::new(NOW),
    };
    assert_eq!(db.ledger.hold_direct(hold).await.unwrap(), DirectHold::Held);
    assert_eq!(db.ledger.hold_direct(hold).await.unwrap(), DirectHold::Again);
    let too_much = DirectAsk {
        request: RequestId::from_random(10),
        amount: Charge::new(Units::new(USD)),
        ..hold
    };
    assert!(matches!(db.ledger.hold_direct(too_much).await, Err(LedgerError::Insufficient)));
    let record = Rec { request: 9, held: USD / 2, priced: USD / 5, ..Rec::default() }.build();
    let done = db.ledger.settle_direct(Seq::new(1), &record, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(done.inserted, 1);
    assert_eq!(
        db.ledger
            .settle_direct(Seq::new(1), &record, UnixMillis::new(NOW))
            .await
            .unwrap()
            .duplicates,
        1
    );
    assert_eq!(db.value("SELECT held_direct AS v FROM ledger.wallets").await, 0);
    assert_eq!(
        db.value("SELECT cash AS v FROM ledger.wallets").await,
        i64::try_from(USD - USD / 5).unwrap()
    );
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.direct_holds").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_settling_a_directly_held_request_consumes_its_hold() {
    // Codex 1: a router died after spooling a direct-held request; replay settles it by batch.
    let Some(db) = TestDb::new("settle_batch_direct").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(5),
        amount: Charge::new(Units::new(USD)),
        now: UnixMillis::new(NOW),
    };
    db.ledger.hold_direct(hold).await.unwrap();
    let record = Rec { request: 5, held: USD, priced: USD / 2, ..Rec::default() }.build();
    let out = db.ledger.settle_batch(&[(Seq::new(1), record)], UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(out.uncollected, Units::ZERO, "the hold reserved the charge");
    assert_eq!(db.value("SELECT held_direct AS v FROM ledger.wallets").await, 0);
    assert_eq!(
        db.value("SELECT cash AS v FROM ledger.wallets").await,
        i64::try_from(USD / 2).unwrap()
    );
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.direct_holds").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_of_the_largest_size_settles() {
    // Codex 3: 4,096 rows x 16 columns is past Postgres's 65,535 bind parameters in one INSERT.
    let Some(db) = TestDb::new("settle_batch_max").await else { return };
    db.customer(1, "prepaid", 1, 1_000 * USD, None).await;
    let batch: Vec<_> = (0..sn46_ledger::settle::BATCH_MAX as u64)
        .map(|i| {
            (
                Seq::new(i + 1),
                Rec { request: u128::from(i) + 1, held: 10, priced: 10, ..Rec::default() }.build(),
            )
        })
        .collect();
    let out = db.ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(out.inserted as usize, sn46_ledger::settle::BATCH_MAX);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoiced_direct_hold_on_a_new_day_starts_the_ceiling_afresh() {
    // Codex 5: yesterday's ceiling was used up; today a hold fits.
    let Some(db) = TestDb::new("settle_direct_day").await else { return };
    db.customer(1, "invoiced", 1, 0, Some(USD)).await;
    db.sql(&format!(
        "UPDATE ledger.wallets SET ceiling_used = {USD}, ceiling_day = {}",
        NOW / 86_400_000 - 1
    ))
    .await
    .unwrap();
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(6),
        amount: Charge::new(Units::new(USD / 2)),
        now: UnixMillis::new(NOW),
    };
    assert_eq!(db.ledger.hold_direct(hold).await.unwrap(), DirectHold::Held);
    assert_eq!(db.value("SELECT ceiling_used AS v FROM ledger.wallets").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_naming_another_customers_lease_takes_nothing_from_it() {
    // Codex 6: the lease belongs to customer 2; the record is customer 1's.
    let Some(db) = TestDb::new("settle_foreign_lease").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    db.customer(2, "prepaid", 1, 10 * USD, None).await;
    db.ledger.router_heartbeat(RouterInstance::new(1), UnixMillis::new(NOW)).await.unwrap();
    let ask = LeaseAsk {
        router: RouterInstance::new(1),
        customer: CustomerId::new(2),
        funding: Funding::Cash,
        want: Charge::new(Units::new(USD)),
        call_id: 1,
        now: UnixMillis::new(NOW),
    };
    let LeaseAnswer::Granted(foreign) = db.ledger.lease_take(ask).await.unwrap() else { panic!() };
    let record = Rec {
        customer: 1,
        held: USD,
        priced: USD / 2,
        parts: [(foreign.token, USD / 2), (0, 0)],
        ..Rec::default()
    }
    .build();
    db.ledger.settle_batch(&[(Seq::new(1), record)], UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(
        db.value("SELECT remaining AS v FROM ledger.leases").await,
        i64::try_from(USD).unwrap()
    );
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets WHERE customer = 1").await, 0);
    assert_eq!(
        db.value("SELECT leased AS v FROM ledger.wallets WHERE customer = 2").await,
        i64::try_from(USD).unwrap()
    );
    assert_eq!(
        db.value("SELECT cash AS v FROM ledger.wallets WHERE customer = 1").await,
        i64::try_from(10 * USD - USD / 2).unwrap()
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hedge_losers_settlement_keeps_the_winners_direct_hold() {
    // Codex pass 2, 1: the loser settles first, while the winner still runs on the hold.
    let Some(db) = TestDb::new("settle_loser_hold").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(8),
        amount: Charge::new(Units::new(USD)),
        now: UnixMillis::new(NOW),
    };
    db.ledger.hold_direct(hold).await.unwrap();
    let loser =
        Rec { request: 8, attempt: 2, owed: USD / 100, hedge: HedgeRole::Loser, ..Rec::default() }
            .build();
    db.ledger.settle_batch(&[(Seq::new(1), loser)], UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(
        db.value("SELECT held_direct AS v FROM ledger.wallets").await,
        i64::try_from(USD).unwrap()
    );
    let loser3 =
        Rec { request: 8, attempt: 3, owed: USD / 100, hedge: HedgeRole::Loser, ..Rec::default() }
            .build();
    db.ledger.settle_direct(Seq::new(2), &loser3, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(
        db.value("SELECT held_direct AS v FROM ledger.wallets").await,
        i64::try_from(USD).unwrap()
    );
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.direct_holds").await, 1);
    // The winner then consumes its hold.
    let winner = Rec {
        request: 8,
        attempt: 1,
        held: USD,
        priced: USD / 2,
        hedge: HedgeRole::Winner,
        ..Rec::default()
    }
    .build();
    db.ledger.settle_direct(Seq::new(3), &winner, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(db.value("SELECT held_direct AS v FROM ledger.wallets").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoiced_ceiling_day_never_goes_back() {
    // Codex pass 3, 1: the wallet already counts tomorrow's usage; a late operation stamped
    // today must not reset it.
    let Some(db) = TestDb::new("settle_day_back").await else { return };
    db.customer(1, "invoiced", 1, 0, Some(USD)).await;
    let tomorrow = NOW / 86_400_000 + 1;
    db.sql(&format!("UPDATE ledger.wallets SET ceiling_used = {USD}, ceiling_day = {tomorrow}"))
        .await
        .unwrap();
    db.ledger.router_heartbeat(RouterInstance::new(1), UnixMillis::new(NOW)).await.unwrap();
    let ask = LeaseAsk {
        router: RouterInstance::new(1),
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        want: Charge::new(Units::new(USD)),
        call_id: 1,
        now: UnixMillis::new(NOW),
    };
    assert_eq!(db.ledger.lease_take(ask).await.unwrap(), LeaseAnswer::BelowFloor);
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(4),
        amount: Charge::new(Units::new(USD / 2)),
        now: UnixMillis::new(NOW),
    };
    assert!(matches!(db.ledger.hold_direct(hold).await, Err(LedgerError::Insufficient)));
    let late = Rec { request: 4, held: USD / 2, priced: USD / 2, ..Rec::default() }.build();
    db.ledger.settle_batch(&[(Seq::new(1), late)], UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(
        db.value("SELECT ceiling_day::BIGINT AS v FROM ledger.wallets").await,
        i64::try_from(tomorrow).unwrap()
    );
    assert_eq!(
        db.value("SELECT ceiling_used AS v FROM ledger.wallets").await,
        i64::try_from(USD).unwrap()
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn epoch_close_is_not_starved_by_steady_settlement_writers() {
    // Codex pass 3, 3: with writers always overlapping, a try-lock never finds the lock free.
    let Some(db) = TestDb::new("settle_starve").await else { return };
    db.customer(1, "prepaid", 1, 100_000 * USD, None).await;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..12u128 {
        let ledger = sn46_ledger::Ledger::connect(&db.url, 2).unwrap();
        let stop = stop.clone();
        writers.push(tokio::spawn(async move {
            let mut b = 0u128;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let batch: Vec<_> = (0..200u128)
                    .map(|i| {
                        (
                            Seq::new(1),
                            Rec {
                                request: (1 << 100) | (w << 40) | (b << 12) | i,
                                held: 10,
                                priced: 10,
                                ..Rec::default()
                            }
                            .build(),
                        )
                    })
                    .collect();
                ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
                b += 1;
            }
        }));
    }
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    for _ in 0..5 {
        let started = std::time::Instant::now();
        let mark = db.ledger.epoch_watermark().await;
        assert!(mark.is_ok(), "epoch close starved: {mark:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "took {:?}",
            started.elapsed()
        );
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for w in writers {
        w.await.unwrap();
    }
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_router_instance_above_32767_settles_and_returns() {
    // Codex pass 3, 6: a RouterInstance is any u16.
    let Some(db) = TestDb::new("settle_u16").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    let r = RouterInstance::new(40_000);
    db.ledger.router_heartbeat(r, UnixMillis::new(NOW)).await.unwrap();
    let ask = LeaseAsk {
        router: r,
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        want: Charge::new(Units::new(USD)),
        call_id: 1,
        now: UnixMillis::new(NOW),
    };
    let LeaseAnswer::Granted(lease) = db.ledger.lease_take(ask).await.unwrap() else { panic!() };
    let rec = Rec {
        router: 40_000,
        held: USD,
        priced: USD / 2,
        parts: [(lease.token, USD / 2), (0, 0)],
        ..Rec::default()
    }
    .build();
    assert_eq!(
        db.ledger.settle_batch(&[(Seq::new(1), rec)], UnixMillis::new(NOW)).await.unwrap().inserted,
        1
    );
    let back = sn46_ledger::ReturnOf {
        router: r,
        epoch: 1,
        seq: 2,
        customer: CustomerId::new(1),
        token: lease.token,
        amount: Charge::new(Units::new(USD / 2)),
        last: true,
        at: UnixMillis::new(NOW),
    };
    db.ledger.lease_return(back).await.unwrap();
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets").await, 0);
    db.ledger.mark_spool_replayed(r, UnixMillis::new(NOW)).await.unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_hold_after_the_settlement_reserves_nothing() {
    // Codex pass 4, 2: a retried hold_direct arrives after its request settled.
    let Some(db) = TestDb::new("settle_late_hold").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(12),
        amount: Charge::new(Units::new(USD / 2)),
        now: UnixMillis::new(NOW),
    };
    db.ledger.hold_direct(hold).await.unwrap();
    let done = Rec { request: 12, held: USD / 2, priced: USD / 4, ..Rec::default() }.build();
    db.ledger.settle_direct(Seq::new(1), &done, UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(db.ledger.hold_direct(hold).await.unwrap(), DirectHold::Settled);
    assert_eq!(db.value("SELECT held_direct AS v FROM ledger.wallets").await, 0);
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.direct_holds").await, 0);
    // A hedge loser's row alone is not terminal: the winner may still need its hold.
    let held = DirectAsk { request: RequestId::from_random(13), ..hold };
    let loser =
        Rec { request: 13, attempt: 2, owed: 1, hedge: HedgeRole::Loser, ..Rec::default() }.build();
    db.ledger.settle_batch(&[(Seq::new(2), loser)], UnixMillis::new(NOW)).await.unwrap();
    assert_eq!(db.ledger.hold_direct(held).await.unwrap(), DirectHold::Held);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_with_spool_sequence_zero_is_refused_and_nothing_is_settled() {
    let Some(db) = TestDb::new("settle_seq0").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let rec = Rec { held: 10, priced: 10, ..Rec::default() }.build();
    assert!(matches!(
        db.ledger.settle_batch(&[(Seq::NONE, rec)], UnixMillis::new(NOW)).await,
        Err(LedgerError::Range(_))
    ));
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.settlements").await, 0);
    assert_eq!(db.value("SELECT cash AS v FROM ledger.wallets").await, i64::try_from(USD).unwrap());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_row_at_or_below_a_watermark_is_committed_under_concurrent_batches() {
    let Some(db) = TestDb::new("settle_watermark").await else { return };
    db.customer(1, "prepaid", 1, 1_000 * USD, None).await;
    let mut writers = Vec::new();
    for w in 0..8u128 {
        let ledger = db.ledger.clone();
        writers.push(tokio::spawn(async move {
            for b in 0..20u128 {
                let batch: Vec<_> = (0..10u128)
                    .map(|i| {
                        let request = (w << 32) | (b << 8) | i | (1 << 100);
                        (
                            Seq::new(1),
                            Rec { request, held: 1_000, priced: 1_000, ..Rec::default() }.build(),
                        )
                    })
                    .collect();
                ledger.settle_batch(&batch, UnixMillis::new(NOW)).await.unwrap();
            }
        }));
    }
    let mut marks = Vec::new();
    for _ in 0..30 {
        let mark = db.ledger.epoch_watermark().await.unwrap();
        // Right after the watermark, the rows at or below it are all there...
        let now = db
            .value(&format!(
                "SELECT count(*) AS v FROM ledger.settlements WHERE ledger_seq <= {mark}"
            ))
            .await;
        marks.push((mark, now));
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    for w in writers {
        w.await.unwrap();
    }
    // ...and none appears below it later.
    for (mark, then) in marks {
        let later = db
            .value(&format!(
                "SELECT count(*) AS v FROM ledger.settlements WHERE ledger_seq <= {mark}"
            ))
            .await;
        assert_eq!(then, later, "a row committed below watermark {mark} after it was taken");
    }
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.settlements").await, 8 * 20 * 10);
    assert_eq!(
        db.value("SELECT cash AS v FROM ledger.wallets").await,
        i64::try_from(1_000 * USD - 1_600 * 1_000).unwrap()
    );
    db.finish().await;
}

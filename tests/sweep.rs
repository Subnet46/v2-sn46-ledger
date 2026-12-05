//! The sweeper (dead routers only, after replay) and spool replay.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::sweep::DIRECT_HOLD_MAX_MILLIS;
use sn46_ledger::{DirectAsk, LeaseAnswer, LeaseAsk};
use sn46_log::events::LedgerEvent;
use sn46_types::ids::{CustomerId, RequestId, RouterInstance, UnixMillis};
use sn46_types::money::Funding;
use sn46_types::record::{Body, LeaseReturn, LeaseReturnFields, Seq, SpoolRecord};
use sn46_types::units::{Charge, Units};
use sn46_wallet::spool::SegmentHeader;

const USD: u64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

async fn lease_on(db: &TestDb, router: u16, want: u64, call_id: u64, at: u64) -> u64 {
    db.ledger.router_heartbeat(RouterInstance::new(router), UnixMillis::new(at)).await.unwrap();
    let ask = LeaseAsk {
        router: RouterInstance::new(router),
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        want: Charge::new(Units::new(want)),
        call_id,
        now: UnixMillis::new(at),
    };
    match db.ledger.lease_take(ask).await.unwrap() {
        LeaseAnswer::Granted(l) => l.token,
        LeaseAnswer::BelowFloor => panic!("below floor"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_routers_expired_lease_is_never_reclaimed() {
    let Some(db) = TestDb::new("sweep_live").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    lease_on(&db, 1, USD, 1, NOW).await;
    // An hour later the lease is long expired, but the router still beats.
    let later = NOW + 3_600_000;
    db.ledger.router_heartbeat(RouterInstance::new(1), UnixMillis::new(later)).await.unwrap();
    let swept = db.ledger.sweep(UnixMillis::new(later)).await.unwrap();
    assert_eq!((swept.reclaimed_leases, swept.stranded_leases), (0, 0));
    assert_eq!(
        db.value("SELECT leased AS v FROM ledger.wallets").await,
        i64::try_from(USD).unwrap()
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_routers_lease_is_stranded_until_its_spool_is_replayed_then_reclaimed() {
    let Some(db) = TestDb::new("sweep_dead").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    let token = lease_on(&db, 1, 2 * USD, 1, NOW).await;
    let later = UnixMillis::new(NOW + 60_000);
    let swept = db.ledger.sweep(later).await.unwrap();
    assert_eq!(swept.stranded_leases, 1);
    assert!(matches!(swept.events[0], LedgerEvent::LeaseStranded { .. }));
    assert_eq!(
        db.value("SELECT leased AS v FROM ledger.wallets").await,
        i64::try_from(2 * USD).unwrap()
    );
    // The spool: one settle against the lease, then a non-last return.
    let dir = std::env::temp_dir().join(format!("sn46-ledger-spool-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let settle =
        Rec { held: USD, priced: USD / 2, parts: [(token, USD / 2), (0, 0)], ..Rec::default() }
            .build();
    let back = LeaseReturn::new(LeaseReturnFields {
        customer: CustomerId::new(1),
        router: RouterInstance::new(1),
        token,
        amount: Charge::new(Units::new(USD / 2)),
        last: false,
        at: UnixMillis::new(NOW),
    })
    .unwrap();
    let mut bytes = SegmentHeader { epoch: 7, first_seq: Seq::new(1) }.to_bytes().to_vec();
    bytes.extend(SpoolRecord { seq: Seq::new(1), body: Body::Settle(settle) }.to_bytes());
    bytes.extend(SpoolRecord { seq: Seq::new(2), body: Body::Return(back) }.to_bytes());
    std::fs::write(dir.join("seg-1"), &bytes).unwrap();
    let replayed = db.ledger.replay(&dir, RouterInstance::new(1), later).await.unwrap();
    assert_eq!((replayed.settled, replayed.returns), (1, 1));
    let again = db.ledger.replay(&dir, RouterInstance::new(1), later).await.unwrap();
    assert_eq!((again.settled, again.settled_before, again.returns_before), (0, 1, 1));
    let swept = db.ledger.sweep(UnixMillis::new(NOW + 61_000)).await.unwrap();
    assert_eq!(swept.reclaimed_leases, 1);
    assert_eq!(
        swept.reclaimed,
        Units::new(USD),
        "2 leased, 0.5 charged, 0.5 returned, 1 reclaimed"
    );
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets").await, 0);
    assert_eq!(
        db.value("SELECT cash AS v FROM ledger.wallets").await,
        i64::try_from(10 * USD - USD / 2).unwrap()
    );
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.leases WHERE closed").await, 1);
    std::fs::remove_dir_all(&dir).unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spool_with_a_segment_replay_cannot_read_is_not_marked_replayed() {
    // Codex pass 2, 2: an unreadable or newer-format segment may hold settlements.
    let Some(db) = TestDb::new("sweep_unreadable").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    lease_on(&db, 1, 2 * USD, 1, NOW).await;
    let dir = std::env::temp_dir().join(format!("sn46-ledger-unreadable-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut header = SegmentHeader { epoch: 7, first_seq: Seq::new(1) }.to_bytes().to_vec();
    header[0] ^= 0xff; // not a segment this code can read
    header.extend([1u8; 256]);
    std::fs::write(dir.join("seg-1"), &header).unwrap();
    let replayed = db
        .ledger
        .replay(&dir, RouterInstance::new(1), UnixMillis::new(NOW + 60_000))
        .await
        .unwrap();
    assert_eq!(replayed.unreadable, 1);
    assert!(!replayed.complete, "not marked replayed");
    assert_eq!(
        db.value("SELECT count(*) AS v FROM ledger.routers WHERE spool_replayed_ms IS NOT NULL")
            .await,
        0
    );
    let swept = db.ledger.sweep(UnixMillis::new(NOW + 61_000)).await.unwrap();
    assert_eq!((swept.reclaimed_leases, swept.stranded_leases), (0, 1));
    std::fs::remove_dir_all(&dir).unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spool_damaged_in_the_middle_is_not_marked_replayed() {
    // Codex pass 3, 2: a damaged record followed by valid ones may be a missing settlement.
    let Some(db) = TestDb::new("sweep_damaged_middle").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    let token = lease_on(&db, 1, 2 * USD, 1, NOW).await;
    let dir = std::env::temp_dir().join(format!("sn46-ledger-damaged-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let settle = |request| {
        Rec { request, held: 10, priced: 10, parts: [(token, 10), (0, 0)], ..Rec::default() }
            .build()
    };
    let mut bytes = SegmentHeader { epoch: 7, first_seq: Seq::new(1) }.to_bytes().to_vec();
    let mut damaged = SpoolRecord { seq: Seq::new(1), body: Body::Settle(settle(1)) }.to_bytes();
    damaged[100] ^= 0xff;
    bytes.extend(damaged);
    bytes.extend(SpoolRecord { seq: Seq::new(2), body: Body::Settle(settle(2)) }.to_bytes());
    std::fs::write(dir.join("seg-1"), &bytes).unwrap();
    let replayed = db
        .ledger
        .replay(&dir, RouterInstance::new(1), UnixMillis::new(NOW + 60_000))
        .await
        .unwrap();
    assert_eq!(
        (replayed.damaged_middle, replayed.settled),
        (1, 1),
        "the valid record is still settled"
    );
    assert!(!replayed.complete);
    assert_eq!(
        db.value("SELECT count(*) AS v FROM ledger.routers WHERE spool_replayed_ms IS NOT NULL")
            .await,
        0
    );
    std::fs::remove_dir_all(&dir).unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spool_of_another_router_is_refused_whole() {
    // Codex pass 4, 1: router 2's spool replayed as router 1 must neither apply nor mark.
    let Some(db) = TestDb::new("sweep_foreign_spool").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    lease_on(&db, 1, 2 * USD, 1, NOW).await;
    let dir = std::env::temp_dir().join(format!("sn46-ledger-foreign-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut bytes = SegmentHeader { epoch: 7, first_seq: Seq::new(1) }.to_bytes().to_vec();
    let other = Rec { router: 2, held: 10, priced: 10, ..Rec::default() }.build();
    bytes.extend(SpoolRecord { seq: Seq::new(1), body: Body::Settle(other) }.to_bytes());
    std::fs::write(dir.join("seg-1"), &bytes).unwrap();
    let refused =
        db.ledger.replay(&dir, RouterInstance::new(1), UnixMillis::new(NOW + 60_000)).await;
    assert!(matches!(refused, Err(sn46_ledger::LedgerError::NotYours(_))), "{refused:?}");
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.settlements").await, 0);
    assert_eq!(
        db.value("SELECT count(*) AS v FROM ledger.routers WHERE spool_replayed_ms IS NOT NULL")
            .await,
        0
    );
    std::fs::remove_dir_all(&dir).unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_direct_hold_is_released() {
    let Some(db) = TestDb::new("sweep_holds").await else { return };
    db.customer(1, "prepaid", 1, USD, None).await;
    let hold = DirectAsk {
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        request: RequestId::from_random(3),
        amount: Charge::new(Units::new(USD / 2)),
        now: UnixMillis::new(NOW),
    };
    db.ledger.hold_direct(hold).await.unwrap();
    assert_eq!(
        db.ledger.sweep(UnixMillis::new(NOW + DIRECT_HOLD_MAX_MILLIS)).await.unwrap().holds_expired,
        0
    );
    assert_eq!(
        db.ledger
            .sweep(UnixMillis::new(NOW + DIRECT_HOLD_MAX_MILLIS + 1))
            .await
            .unwrap()
            .holds_expired,
        1
    );
    assert_eq!(db.value("SELECT held_direct AS v FROM ledger.wallets").await, 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_router_takes_back_its_earlier_leases_after_replay_though_it_beats_again() {
    let Some(db) = TestDb::new("sweep_reclaim_own").await else { return };
    db.customer(1, "prepaid", 1, 10 * USD, None).await;
    lease_on(&db, 1, 2 * USD, 1, NOW).await;
    // The router restarts at once and beats: the sweeper never sees it dead.
    let back = UnixMillis::new(NOW + 5_000);
    db.ledger.router_heartbeat(RouterInstance::new(1), back).await.unwrap();
    let refused = db.ledger.reclaim_own(RouterInstance::new(1), back).await;
    assert!(refused.is_err(), "not before its spool is replayed");
    let dir = std::env::temp_dir().join(format!("sn46-ledger-empty-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    assert!(db.ledger.replay(&dir, RouterInstance::new(1), back).await.unwrap().complete);
    let swept = db.ledger.sweep(UnixMillis::new(NOW + 6_000)).await.unwrap();
    assert_eq!(swept.reclaimed_leases, 0, "a live router: the sweeper leaves it");
    let own = db.ledger.reclaim_own(RouterInstance::new(1), back).await.unwrap();
    assert_eq!((own.reclaimed_leases, own.reclaimed), (1, Units::new(2 * USD)));
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets").await, 0);
    let again = db.ledger.reclaim_own(RouterInstance::new(1), back).await.unwrap();
    assert_eq!(again.reclaimed_leases, 0, "closed leases are not taken twice");
    // A second restart: the earlier replay marker does not authorise it.
    let twice = UnixMillis::new(NOW + 9_000);
    db.ledger.router_heartbeat(RouterInstance::new(1), twice).await.unwrap();
    assert!(db.ledger.reclaim_own(RouterInstance::new(1), twice).await.is_err());
    std::fs::remove_dir_all(&dir).unwrap();
    db.finish().await;
}

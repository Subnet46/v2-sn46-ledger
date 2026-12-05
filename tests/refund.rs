//! Unended refunds (ADR 0025 addendum): a charge settled for an answer whose end was never sent
//! goes back to the customer once, the miner stays owed, and reconciliation stays clean.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::{LeaseAnswer, LeaseAsk};
use sn46_types::ids::{AttemptNo, CustomerId, RequestId, RouterInstance, UnixMillis};
use sn46_types::money::Funding;
use sn46_types::record::{HedgeRole, Seq};
use sn46_types::units::{Charge, Units};

const USD: u64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

fn first() -> AttemptNo {
    AttemptNo::from_wire(1).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unended_charge_is_refunded_once_and_the_miner_stays_owed() {
    let Some(db) = TestDb::new("refund_once").await else { return };
    let at = UnixMillis::new(NOW);
    db.customer(1, "prepaid", 1, 100 * USD, None).await;
    let deposit = format!(
        "INSERT INTO ledger.deposits (reference, customer, pot, amount, kind, at_ms) VALUES ('t', 1, 1, {}, 'topup', 0)",
        100 * USD
    );
    db.sql(&deposit).await.unwrap();
    db.ledger.router_heartbeat(RouterInstance::new(1), at).await.unwrap();
    let ask = LeaseAsk {
        router: RouterInstance::new(1),
        customer: CustomerId::new(1),
        funding: Funding::Cash,
        want: Charge::new(Units::new(10 * USD)),
        call_id: 1,
        now: at,
    };
    let LeaseAnswer::Granted(lease) = db.ledger.lease_take(ask).await.unwrap() else { panic!() };
    let leased = Rec {
        held: 3 * USD,
        priced: 2 * USD,
        owed: USD,
        parts: [(lease.token, 2 * USD), (0, 0)],
        ..Rec::default()
    };
    let free = Rec { request: 2, held: USD, priced: USD, owed: USD / 2, ..Rec::default() };
    let loser = Rec { request: 2, attempt: 2, hedge: HedgeRole::Loser, owed: 7, ..Rec::default() };
    db.ledger
        .settle_batch(
            &[
                (Seq::new(1), leased.build()),
                (Seq::new(2), free.build()),
                (Seq::new(3), loser.build()),
            ],
            at,
        )
        .await
        .unwrap();
    let cash = db.value("SELECT cash AS v FROM ledger.wallets").await;
    assert_eq!(cash, i64::try_from(97 * USD).unwrap());

    // The router reads back its last charges: newest first, losers and free rows left out.
    let recent = db.ledger.recent_charges(RouterInstance::new(1), 60_000, 100).await.unwrap();
    assert_eq!(recent.len(), 2);
    assert!(recent.iter().all(|c| c.attempt == first()));

    let one = [(RequestId::from_random(1), first())];
    let done = db.ledger.refund_unended(RouterInstance::new(1), &one, at).await.unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].amount.units().get(), 2 * USD);
    assert_eq!(done[0].customer, CustomerId::new(1));
    // Asking again (a second boot, a resend) refunds nothing more.
    let again = db.ledger.refund_unended(RouterInstance::new(1), &one, at).await.unwrap();
    assert!(again.is_empty());
    let cash = db.value("SELECT cash AS v FROM ledger.wallets").await;
    assert_eq!(cash, i64::try_from(99 * USD).unwrap());
    // The miner is owed as before; the settlement rows are untouched.
    let owed = db.value("SELECT sum(owed)::BIGINT AS v FROM ledger.settlements").await;
    assert_eq!(owed, i64::try_from(USD + USD / 2 + 7).unwrap());
    // A refunded charge is not offered again.
    let recent = db.ledger.recent_charges(RouterInstance::new(1), 60_000, 100).await.unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].request, RequestId::from_random(2));
    // Another router's settlement is not this router's to refund.
    let theirs = [(RequestId::from_random(2), first())];
    assert!(
        db.ledger.refund_unended(RouterInstance::new(2), &theirs, at).await.unwrap().is_empty()
    );

    let found = db.ledger.reconcile().await.unwrap();
    assert!(found.clean(), "{:?}", found.mismatches);
    db.as_role("sn46_router", "DELETE FROM ledger.refunds").await.unwrap_err();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoiced_refund_gives_back_todays_ceiling_and_reconciles() {
    let Some(db) = TestDb::new("refund_invoiced").await else { return };
    let at = UnixMillis::new(NOW);
    db.customer(1, "invoiced", 1, 0, Some(100 * USD)).await;
    let charge = Rec { held: 4 * USD, priced: 4 * USD, owed: USD, ..Rec::default() };
    db.ledger.settle_batch(&[(Seq::new(1), charge.build())], at).await.unwrap();
    assert_eq!(db.value("SELECT ceiling_used AS v FROM ledger.wallets").await, 4 * 10_000_000_000);
    let one = [(RequestId::from_random(1), first())];
    let done = db.ledger.refund_unended(RouterInstance::new(1), &one, at).await.unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(db.value("SELECT ceiling_used AS v FROM ledger.wallets").await, 0);
    // The invoice nets the refund on the settlement's day; the request still counts.
    let day = i64::try_from(NOW / 86_400_000).unwrap();
    let usage = db.ledger.usage(CustomerId::new(1), day, 1).await.unwrap();
    assert_eq!((usage[0].requests, usage[0].charged, usage[0].collected), (1, 0, 0));
    let found = db.ledger.reconcile().await.unwrap();
    assert!(found.clean(), "{:?}", found.mismatches);
    // A tampered refund is found by reconciliation.
    db.sql("UPDATE ledger.wallets SET ceiling_used = 1").await.unwrap();
    assert_eq!(db.ledger.reconcile().await.unwrap().mismatches.len(), 1);
    db.finish().await;
}

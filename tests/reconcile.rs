//! Reconciliation: clean after real traffic, and every tampered number is found.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]
#![allow(clippy::too_many_lines)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::account::{Billing, Deposit, DepositKind, NewCustomer};
use sn46_ledger::{DirectAsk, LeaseAnswer, LeaseAsk, ReturnOf};
use sn46_types::ids::{RequestId, RouterInstance, UnixMillis};
use sn46_types::money::Funding;
use sn46_types::record::Seq;
use sn46_types::units::{Charge, Units};

const USD: u64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn reconcile_is_clean_after_traffic_and_finds_every_tampered_number() {
    let Some(db) = TestDb::new("reconcile").await else { return };
    let at = UnixMillis::new(NOW);
    let new =
        NewCustomer { billing: Billing::Prepaid, label: None, ceiling_per_day: None, now: at };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let deposit = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: i64::try_from(1_000 * USD).unwrap(),
        reference: "t-1".into(),
        at,
    };
    db.ledger.deposit(deposit).await.unwrap();
    db.ledger.router_heartbeat(RouterInstance::new(1), at).await.unwrap();
    let ask = LeaseAsk {
        router: RouterInstance::new(1),
        customer: c,
        funding: Funding::Cash,
        want: Charge::new(Units::new(20 * USD)),
        call_id: 1,
        now: at,
    };
    let LeaseAnswer::Granted(lease) = db.ledger.lease_take(ask).await.unwrap() else { panic!() };
    let leased = Rec {
        customer: c.get(),
        held: 3 * USD,
        priced: 2 * USD,
        owed: USD,
        parts: [(lease.token, 2 * USD), (0, 0)],
        ..Rec::default()
    };
    let free = Rec {
        request: 2,
        customer: c.get(),
        held: USD,
        priced: USD,
        owed: USD / 2,
        ..Rec::default()
    };
    db.ledger
        .settle_batch(&[(Seq::new(1), leased.build()), (Seq::new(2), free.build())], at)
        .await
        .unwrap();
    let back = ReturnOf {
        router: RouterInstance::new(1),
        epoch: 1,
        seq: 3,
        customer: c,
        token: lease.token,
        amount: Charge::new(Units::new(5 * USD)),
        last: false,
        at,
    };
    db.ledger.lease_return(back).await.unwrap();
    let hold = DirectAsk {
        customer: c,
        funding: Funding::Cash,
        request: RequestId::from_random(77),
        amount: Charge::new(Units::new(USD)),
        now: at,
    };
    db.ledger.hold_direct(hold).await.unwrap();
    let found = db.ledger.reconcile().await.unwrap();
    assert!(found.clean(), "{:?}", found.mismatches);
    assert_eq!(found.wallets, 1);
    for (tamper, undo, what) in [
        (
            "UPDATE ledger.wallets SET cash = cash + 1",
            "UPDATE ledger.wallets SET cash = cash - 1",
            "cash",
        ),
        (
            "UPDATE ledger.wallets SET leased = leased - 1",
            "UPDATE ledger.wallets SET leased = leased + 1",
            "leased",
        ),
        (
            "UPDATE ledger.wallets SET held_direct = held_direct - 1",
            "UPDATE ledger.wallets SET held_direct = held_direct + 1",
            "held",
        ),
    ] {
        db.sql(tamper).await.unwrap();
        let found = db.ledger.reconcile().await.unwrap();
        assert_eq!(found.mismatches.len(), 1, "{tamper}");
        assert_eq!(found.mismatches[0].what, what);
        assert_eq!(found.events.len(), 1);
        db.sql(undo).await.unwrap();
        assert!(db.ledger.reconcile().await.unwrap().clean(), "{undo}");
    }
    // Codex pass 3, 7: an invoiced wallet's usage is checked against the journal too.
    let new_inv = NewCustomer {
        billing: Billing::Invoiced,
        label: None,
        ceiling_per_day: Some(100 * USD),
        now: at,
    };
    let (inv, _) = db.ledger.create_customer(new_inv).await.unwrap();
    let charge = Rec { request: 50, customer: inv.get(), held: USD, priced: USD, ..Rec::default() };
    db.ledger.settle_batch(&[(Seq::new(9), charge.build())], at).await.unwrap();
    assert!(db.ledger.reconcile().await.unwrap().clean());
    db.sql(&format!("UPDATE ledger.wallets SET ceiling_used = 0 WHERE customer = {}", inv.get()))
        .await
        .unwrap();
    let found = db.ledger.reconcile().await.unwrap();
    assert_eq!(found.mismatches.len(), 1);
    assert_eq!(found.mismatches[0].what, "ceiling_used");
    db.sql(&format!(
        "UPDATE ledger.wallets SET ceiling_used = {USD} WHERE customer = {}",
        inv.get()
    ))
    .await
    .unwrap();
    // Miners by hotkey (Codex pass 2, 4): hotkey 7.. is owed 1.5 (earned as uid 5). Paid 1.5 after
    // it moved to uid 6 is not an overpayment; 0.1 more is.
    let payout = |epoch: u64, uid: u16, credited: u64| {
        format!(
            "INSERT INTO validator.epoch_payouts VALUES ({epoch}, {uid}, decode(repeat('07', 32), 'hex'), {credited}, {credited}, 0, 0, decode(repeat('00', 32), 'hex'))"
        )
    };
    db.sql(&payout(1, 6, 3 * USD / 2)).await.unwrap();
    assert!(db.ledger.reconcile().await.unwrap().clean(), "a UID change is not an overpayment");
    db.sql(&payout(2, 6, USD / 10)).await.unwrap();
    assert_eq!(db.ledger.reconcile().await.unwrap().miners_overpaid, vec![[7u8; 32]]);
    db.finish().await;
}

/// Cost-plus (ADR 0003 addendum): a miner is owed its provider's cost plus a speed bonus, which
/// may exceed what the customer was priced. Such settlements are stored as written and reconcile
/// clean, and the miner's earnings are their sum.
#[tokio::test(flavor = "multi_thread")]
async fn reconcile_is_clean_when_miners_are_owed_cost_plus_bonus() {
    use sn46_types::ids::{Model, Provider, RateVersion};
    use sn46_types::routing::SpeedStep;
    use sn46_types::units::{PerToken, Rate, RateCard, TokenCounts, Tokens};
    let Some(db) = TestDb::new("reconcile_cost_plus").await else { return };
    let at = UnixMillis::new(NOW);
    let new =
        NewCustomer { billing: Billing::Prepaid, label: None, ceiling_per_day: None, now: at };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let deposit = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: i64::try_from(USD).unwrap(),
        reference: "t-cp".into(),
        at,
    };
    db.ledger.deposit(deposit).await.unwrap();
    // A dear provider: cost at the customer price, so any bonus owes more than was priced.
    let price = Rate::new(PerToken { prompt: 3_000, cached: 54, completion: 12_000 }).unwrap();
    let cost = Rate::new(PerToken { prompt: 3_000, cached: 60, completion: 12_000 }).unwrap();
    let card = RateCard::cost_plus(
        RateVersion::new(2),
        Model::DeepSeekV41Flash,
        price,
        &[(Provider::DeepInfra, cost)],
    )
    .unwrap();
    // The tokens every `Rec` carries.
    let tokens =
        Tokens::new(TokenCounts { prompt: 100, cached: 0, completion: 10, reasoning: 0 }).unwrap();
    let priced = price.priced(tokens).units().get();
    let mut want = 0;
    let mut batch = Vec::new();
    for (n, speed) in
        [None, Some(SpeedStep::One), Some(SpeedStep::OneAndAHalf)].into_iter().enumerate()
    {
        let owed = card.owed(Provider::DeepInfra, speed, tokens).units().get();
        let cost = cost.priced(tokens).units().get();
        assert_eq!(owed, cost * [11_000, 11_500, 12_000][n] / 10_000);
        assert!(owed > priced, "owed may exceed the price");
        want += owed;
        let rec = Rec {
            request: 300 + n as u128,
            customer: c.get(),
            held: priced,
            priced,
            owed,
            speed,
            ..Rec::default()
        };
        batch.push((Seq::new(n as u64 + 1), rec.build()));
    }
    db.ledger.settle_batch(&batch, at).await.unwrap();
    let found = db.ledger.reconcile().await.unwrap();
    assert!(found.clean(), "{:?} {:?}", found.mismatches, found.miners_overpaid);
    assert_eq!(
        db.value("SELECT SUM(owed)::BIGINT AS v FROM ledger.settlements").await,
        want as i64
    );
    db.finish().await;
}

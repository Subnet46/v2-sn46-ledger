//! Reconciliation: clean after real traffic, and every tampered number is found.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]
#![allow(clippy::too_many_lines)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::account::{Billing, Deposit, DepositKind, NewCustomer};
use sn46_ledger::{DirectAsk, LeaseAnswer, LeaseAsk, ReturnOf};
use sn46_types::ids::{Model, RequestId, RouterInstance, UnixMillis};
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
    let payout = |validator: &str, epoch: u64, uid: u16, credited: u64| {
        format!(
            "INSERT INTO validator.epoch_payouts VALUES (decode(repeat('{validator}', 32), 'hex'), {epoch}, {uid}, decode(repeat('07', 32), 'hex'), {credited}, {credited}, 0, 0, 0, decode(repeat('00', 32), 'hex'))"
        )
    };
    db.sql(&payout("0a", 1, 6, 3 * USD / 2)).await.unwrap();
    assert!(db.ledger.reconcile().await.unwrap().clean(), "a UID change is not an overpayment");
    // A second validator paying the same work is its own payout, not more of ours.
    db.sql(&payout("0b", 1, 6, 3 * USD / 2)).await.unwrap();
    assert!(db.ledger.reconcile().await.unwrap().clean(), "validators are checked one by one");
    db.sql(&payout("0a", 2, 6, USD / 10)).await.unwrap();
    assert_eq!(db.ledger.reconcile().await.unwrap().miners_overpaid, vec![[7u8; 32]]);
    db.sql(&payout("0b", 2, 6, USD / 10)).await.unwrap();
    assert_eq!(db.ledger.reconcile().await.unwrap().miners_overpaid, vec![[7u8; 32]], "named once");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prepaid_customers_credit_raises_their_free_balance_and_reconcile_stays_clean() {
    let Some(db) = TestDb::new("reconcile_credit_prepaid").await else { return };
    let at = UnixMillis::new(NOW);
    let new =
        NewCustomer { billing: Billing::Prepaid, label: None, ceiling_per_day: None, now: at };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let deposit = |kind, usd: u64, reference: &str| Deposit {
        customer: c,
        kind,
        amount: i64::try_from(usd * USD).unwrap(),
        reference: reference.into(),
        at,
    };
    db.ledger.deposit(deposit(DepositKind::Topup, 10, "t-1")).await.unwrap();
    let spent = Rec { customer: c.get(), held: USD, priced: USD, owed: USD / 2, ..Rec::default() };
    db.ledger.settle_batch(&[(Seq::new(1), spent.build())], at).await.unwrap();
    let free = async || db.ledger.free_balance(c, Funding::Cash, at).await.unwrap().get();
    assert_eq!(free().await, 9 * USD);
    db.ledger.deposit(deposit(DepositKind::Credit, 3, "goodwill-1")).await.unwrap();
    assert_eq!(free().await, 12 * USD);
    let found = db.ledger.reconcile().await.unwrap();
    assert!(found.clean(), "{:?}", found.mismatches);
    // The credit is in the journal the cash is recomputed from: without its row, cash is off.
    db.ledger.deposit(deposit(DepositKind::Credit, 3, "goodwill-1")).await.unwrap();
    assert_eq!(free().await, 12 * USD, "a repeat adds nothing");
    assert!(db.ledger.reconcile().await.unwrap().clean());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoiced_customers_credit_leaves_the_ceiling_and_free_untouched_and_reconciles() {
    let Some(db) = TestDb::new("reconcile_credit_invoiced").await else { return };
    let at = UnixMillis::new(NOW);
    let new = NewCustomer {
        billing: Billing::Invoiced,
        label: None,
        ceiling_per_day: Some(100 * USD),
        now: at,
    };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let charge =
        |request| Rec { request, customer: c.get(), held: USD, priced: USD, ..Rec::default() };
    db.ledger.settle_batch(&[(Seq::new(1), charge(1).build())], at).await.unwrap();
    let used = format!("SELECT ceiling_used AS v FROM ledger.wallets WHERE customer = {}", c.get());
    let free = async || db.ledger.free_balance(c, Funding::Cash, at).await.unwrap().get();
    assert_eq!((db.value(&used).await, free().await), (i64::try_from(USD).unwrap(), 99 * USD));
    let credit = Deposit {
        customer: c,
        kind: DepositKind::Credit,
        amount: i64::try_from(5 * USD).unwrap(),
        reference: "goodwill-1".into(),
        at,
    };
    db.ledger.deposit(credit).await.unwrap();
    assert_eq!((db.value(&used).await, free().await), (i64::try_from(USD).unwrap(), 99 * USD));
    assert!(db.ledger.reconcile().await.unwrap().clean());
    // The next charge counts against the ceiling as before; the credit's cash is not spent.
    db.ledger.settle_batch(&[(Seq::new(2), charge(2).build())], at).await.unwrap();
    assert_eq!((db.value(&used).await, free().await), (i64::try_from(2 * USD).unwrap(), 98 * USD));
    let pots = db.ledger.pots(c, at).await.unwrap();
    assert_eq!((pots.len(), pots[0].cash), (1, i64::try_from(5 * USD).unwrap()));
    let found = db.ledger.reconcile().await.unwrap();
    assert!(found.clean(), "{:?}", found.mismatches);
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
        let owed = card.owed(Provider::DeepInfra, speed, tokens, 0).units().get();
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

/// Control prices the reference card's gate and suggestion on the traffic mix (ADR 0027), read
/// through `ledger.traffic_mix`: sums of cash-paid miner settlements per provider, the expected
/// cached count from version 3 records only, never a record itself.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn control_reads_the_traffic_mix_and_no_record() {
    let Some(db) = TestDb::new("traffic_mix").await else { return };
    let at = UnixMillis::new(NOW);
    let new =
        NewCustomer { billing: Billing::Prepaid, label: None, ceiling_per_day: None, now: at };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let deposit = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: i64::try_from(USD).unwrap(),
        reference: "t-mix".into(),
        at,
    };
    db.ledger.deposit(deposit).await.unwrap();
    let (broke, _) =
        db.ledger.create_customer(NewCustomer { label: None, ..new.clone() }).await.unwrap();
    let rec = |request, expected_cached, funding| Rec {
        request,
        customer: c.get(),
        held: 1_000,
        priced: 1_000,
        owed: 500,
        expected_cached,
        funding,
        ..Rec::default()
    };
    let batch = vec![
        (Seq::new(1), rec(400, 60, sn46_types::money::Funding::Cash).build()),
        (Seq::new(2), rec(401, 0, sn46_types::money::Funding::Cash).build()),
        (
            Seq::new(3),
            Rec {
                held: 0,
                priced: 0,
                attempt: 2,
                hedge: sn46_types::record::HedgeRole::Loser,
                ..rec(402, 0, sn46_types::money::Funding::Cash)
            }
            .build(),
        ),
        // Charged nothing (a cancelled or recovered answer reads so): not traffic bought.
        (
            Seq::new(4),
            Rec { held: 0, priced: 0, ..rec(403, 0, sn46_types::money::Funding::Cash) }.build(),
        ),
        // The router expected more cache than the provider billed prompt: clamped, as owed is.
        (Seq::new(5), rec(404, 150, sn46_types::money::Funding::Cash).build()),
        // Charged to an empty wallet: collected nothing, the house's loss (ADR 0007).
        (
            Seq::new(6),
            Rec { customer: broke.get(), ..rec(405, 0, sn46_types::money::Funding::Cash) }.build(),
        ),
        // Refunded below: given back, not bought.
        (Seq::new(7), rec(406, 0, sn46_types::money::Funding::Cash).build()),
    ];
    db.ledger.settle_batch(&batch, at).await.unwrap();
    let collected = |request: u128| {
        let (le, be) = (hex(&request.to_le_bytes()), hex(&request.to_be_bytes()));
        format!(
            "SELECT collected AS v FROM ledger.settlements WHERE request IN (decode('{le}', \
             'hex'), decode('{be}', 'hex'))"
        )
    };
    assert_eq!(db.value(&collected(405)).await, 0, "the empty wallet paid nothing");
    let charged = collected(405).replace("collected AS", "charged AS");
    assert_eq!(db.value(&charged).await, 1_000, "though charged");
    let (le, be) = (hex(&406u128.to_le_bytes()), hex(&406u128.to_be_bytes()));
    db.sql(&format!(
        "INSERT INTO ledger.refunds SELECT request, attempt, router, customer, pot, collected, \
         charged_day, at_ms, at_ms FROM ledger.settlements WHERE request IN (decode('{le}', \
         'hex'), decode('{be}', 'hex'))"
    ))
    .await
    .unwrap();
    let sum = |column: &str| {
        format!(
            "SELECT {column}::BIGINT AS v FROM ledger.traffic_mix(0::BIGINT) WHERE provider = 1"
        )
    };
    // Three paid cash records of 100 prompt and 10 output each; a hedge's loser, an uncharged
    // answer, an uncollected charge and a refunded one are not the mix.
    assert_eq!(db.value(&sum("requests")).await, 3);
    assert_eq!(db.value(&sum("prompt")).await, 300);
    assert_eq!(db.value(&sum("cached")).await, 0, "what the provider reported");
    assert_eq!(db.value(&sum("expected_cached")).await, 160, "60 + 0 + 150 clamped to 100");
    assert_eq!(db.value(&sum("completion")).await, 30);
    assert!(
        db.as_role("sn46_control", "SELECT * FROM ledger.traffic_mix(0::BIGINT)").await.is_ok()
    );
    assert!(db.as_role("sn46_control", "SELECT record FROM ledger.settlements").await.is_err());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_model_has_its_own_traffic_mix() {
    let Some(db) = TestDb::new("traffic_mix_of").await else { return };
    let at = UnixMillis::new(NOW);
    let new =
        NewCustomer { billing: Billing::Prepaid, label: None, ceiling_per_day: None, now: at };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let deposit = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: i64::try_from(USD).unwrap(),
        reference: "t-mix-model".into(),
        at,
    };
    db.ledger.deposit(deposit).await.unwrap();
    let rec = |request, model| {
        Rec {
            request,
            customer: c.get(),
            held: 1_000,
            priced: 1_000,
            owed: 500,
            model,
            ..Rec::default()
        }
        .build()
    };
    let batch = vec![
        (Seq::new(1), rec(500, Model::DeepSeekV41Flash)),
        (Seq::new(2), rec(501, Model::KimiK31Pro)),
        (Seq::new(3), rec(502, Model::KimiK31Pro)),
    ];
    db.ledger.settle_batch(&batch, at).await.unwrap();
    let requests = |model: Model| {
        format!(
            "SELECT coalesce(sum(requests), 0)::BIGINT AS v FROM ledger.traffic_mix_of({}::SMALLINT, 0::BIGINT)",
            model.code()
        )
    };
    assert_eq!(db.value(&requests(Model::DeepSeekV41Flash)).await, 1);
    assert_eq!(db.value(&requests(Model::KimiK31Pro)).await, 2);
    assert_eq!(db.value(&requests(Model::Qwen38_27b)).await, 0);
    let column = "SELECT count(*)::BIGINT AS v FROM ledger.settlements WHERE model = 3";
    assert_eq!(db.value(column).await, 2, "the model column is the record's code");
    let all = "SELECT sum(requests)::BIGINT AS v FROM ledger.traffic_mix(0::BIGINT)";
    assert_eq!(db.value(all).await, 3, "the old function still sums every model");
    let query = "SELECT * FROM ledger.traffic_mix_of(3::SMALLINT, 0::BIGINT)";
    assert!(db.as_role("sn46_control", query).await.is_ok());
    db.finish().await;
}

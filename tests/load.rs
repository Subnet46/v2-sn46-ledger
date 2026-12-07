//! Concurrency and conservation under load (PRD P2 checks): no deadlock with 3 routers and 1,500
//! requests in flight on one wallet; a nearly empty wallet is spent to the last hold.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]

mod common;

use common::{Rec, TestDb};
use sn46_ledger::account::{Billing, Deposit, DepositKind, Label, NewCustomer};
use sn46_ledger::{DirectAsk, LeaseAnswer, LeaseAsk, Ledger, LedgerError};
use sn46_types::ids::{CustomerId, RequestId, RouterInstance, UnixMillis};
use sn46_types::money::Funding;
use sn46_types::record::Seq;
use sn46_types::units::{Charge, Units};

const USD: u64 = 10_000_000_000;
const NOW: u64 = 1_800_000_000_000;

async fn funded(db: &TestDb, amount: u64) -> CustomerId {
    let at = UnixMillis::new(NOW);
    let (c, _) = db
        .ledger
        .create_customer(NewCustomer {
            billing: Billing::Prepaid,
            label: Label::Next,
            ceiling_per_day: None,
            now: at,
        })
        .await
        .unwrap();
    let d = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: i64::try_from(amount).unwrap(),
        reference: "fund".into(),
        at,
    };
    db.ledger.deposit(d).await.unwrap();
    c
}

/// One request on `router`: take a lease for it (or reuse none), settle it against the lease, give
/// the rest back. Each its own transactions, so 1,500 of them interleave on one wallet.
async fn request(
    ledger: Ledger,
    router: u16,
    customer: CustomerId,
    n: u64,
) -> Result<(), LedgerError> {
    let at = UnixMillis::new(NOW);
    let ask = LeaseAsk {
        router: RouterInstance::new(router),
        customer,
        funding: Funding::Cash,
        want: Charge::new(Units::new(1_000_000)),
        call_id: n,
        now: at,
    };
    let LeaseAnswer::Granted(lease) = ledger.lease_take(ask).await? else { return Ok(()) };
    let rec = Rec {
        request: (u128::from(router) << 64) | u128::from(n),
        router,
        customer: customer.get(),
        held: 1_000_000,
        priced: 600_000,
        owed: 300_000,
        parts: [(lease.token, 600_000), (0, 0)],
        ..Rec::default()
    };
    ledger.settle_batch(&[(Seq::new(n + 1), rec.build())], at).await?;
    let back = sn46_ledger::ReturnOf {
        router: RouterInstance::new(router),
        epoch: 1,
        seq: n + 1_000_000,
        customer,
        token: lease.token,
        amount: Charge::new(Units::new(400_000)),
        last: true,
        at,
    };
    ledger.lease_return(back).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn three_routers_with_1500_requests_in_flight_on_one_wallet_never_deadlock() {
    let Some(db) = TestDb::new("load_deadlock").await else { return };
    let customer = funded(&db, 1_000 * USD).await;
    let routers: Vec<Ledger> = (0..3).map(|_| Ledger::connect(&db.url, 16).unwrap()).collect();
    for r in 1..=3u16 {
        db.ledger.router_heartbeat(RouterInstance::new(r), UnixMillis::new(NOW)).await.unwrap();
    }
    let mut tasks = Vec::new();
    for n in 0..1_500u64 {
        let router = u16::try_from(n % 3 + 1).unwrap();
        tasks.push(tokio::spawn(request(
            routers[usize::from(router - 1)].clone(),
            router,
            customer,
            n,
        )));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert_eq!(db.value("SELECT count(*) AS v FROM ledger.settlements").await, 1_500);
    assert_eq!(db.value("SELECT leased AS v FROM ledger.wallets").await, 0);
    assert_eq!(
        db.value("SELECT cash AS v FROM ledger.wallets").await,
        i64::try_from(1_000 * USD - 1_500 * 600_000).unwrap()
    );
    assert!(db.ledger.reconcile().await.unwrap().clean());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wallet_worth_two_holds_is_spent_to_99_percent_before_the_first_refusal() {
    let Some(db) = TestDb::new("load_near_empty").await else { return };
    let hold = 50_000_000u64; // half a cent
    let customer = funded(&db, 2 * hold).await;
    for r in 1..=3u16 {
        db.ledger.router_heartbeat(RouterInstance::new(r), UnixMillis::new(NOW)).await.unwrap();
    }
    // Every router first asks for a lease: the wallet is below the floor for all three.
    for r in 1..=3u16 {
        let ask = LeaseAsk {
            router: RouterInstance::new(r),
            customer,
            funding: Funding::Cash,
            want: Charge::new(Units::new(hold)),
            call_id: 1,
            now: UnixMillis::new(NOW),
        };
        assert_eq!(db.ledger.lease_take(ask).await.unwrap(), LeaseAnswer::BelowFloor);
    }
    // So all three hold directly, concurrently, until refused.
    let mut tasks = Vec::new();
    for n in 0..30u64 {
        let ledger = db.ledger.clone();
        tasks.push(tokio::spawn(async move {
            let ask = DirectAsk {
                customer,
                funding: Funding::Cash,
                request: RequestId::from_random(u128::from(n) + 1),
                amount: Charge::new(Units::new(hold)),
                now: UnixMillis::new(NOW),
            };
            match ledger.hold_direct(ask).await {
                Ok(_) => {
                    let rec = Rec {
                        request: u128::from(n) + 1,
                        customer: customer.get(),
                        held: hold,
                        priced: hold,
                        owed: hold / 2,
                        ..Rec::default()
                    };
                    ledger
                        .settle_direct(Seq::new(n + 1), &rec.build(), UnixMillis::new(NOW))
                        .await
                        .unwrap();
                    true
                }
                Err(LedgerError::Insufficient) => false,
                Err(e) => panic!("{e}"),
            }
        }));
    }
    let mut served = 0;
    for t in tasks {
        served += u64::from(t.await.unwrap());
    }
    let spent =
        u64::try_from(db.value("SELECT sum(collected)::BIGINT AS v FROM ledger.settlements").await)
            .unwrap();
    assert_eq!(served, 2);
    assert!(spent * 100 >= 99 * 2 * hold, "spent {spent} of {}", 2 * hold);
    assert!(db.ledger.reconcile().await.unwrap().clean());
    db.finish().await;
}

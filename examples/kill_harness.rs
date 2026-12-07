//! The ledger's kill and conservation harness (PRD P2, as in experiment G). Not shipped.
//!
//!   kill_harness setup                        a funded customer; prints its id
//!   kill_harness router <instance> <dir> <customer> <requests>
//!       a router: leases, writes each settlement to its spool (fsynced) BEFORE settling it,
//! settles       in batches of 50, returns what is left; retries through a dead Postgres
//!   kill_harness check <customer> <instance>:<dir>...
//!       replays every spool, sweeps the dead routers, reconciles, and compares the journal with
//!       the spools: every spooled settlement in the ledger once, nothing else; prints one JSON
//! line   kill_harness bench <customer>             settle rows per second and lease p99
//! Reads SN46_LEDGER_URL.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::arithmetic_side_effects)]
#![allow(clippy::indexing_slicing, clippy::cast_possible_truncation, clippy::too_many_lines)]
#![allow(clippy::too_many_arguments, clippy::cast_possible_wrap, clippy::cast_sign_loss)]

use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use sn46_ledger::account::{Billing, Deposit, DepositKind, Label, NewCustomer};
use sn46_ledger::{LeaseAnswer, LeaseAsk, Ledger, ReturnOf};
use sn46_types::ids::{
    AttemptNo, CustomerId, Hotkey, KeyId, Model, Payee, Provider, RateVersion, RequestId,
    RouterInstance, SlotId, SlotNo, Uid, UnixMillis,
};
use sn46_types::money::Funding;
use sn46_types::outcome::Served;
use sn46_types::record::{
    Body, HedgeRole, LeasePart, LeaseReturn, LeaseReturnFields, Seq, SettlementFields,
    SettlementRecord, SpoolRecord,
};
use sn46_types::request::Caller;
use sn46_types::units::{Amount, Charge, TokenCounts, Tokens, Units};
use sn46_wallet::spool::{Mode, SegmentHeader, scan};

const PRICE: u64 = 1_000_000;
const BATCH: u64 = 50;
const RETRIES: u32 = 1_200;

fn now() -> UnixMillis {
    UnixMillis::new(
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as u64,
    )
}

fn out(line: &str) {
    let _ = writeln!(std::io::stdout(), "{line}");
}

/// Retries `op` every 100 ms for up to two minutes: Postgres may be dead and restarting.
async fn retry<T, F: AsyncFnMut() -> Result<T, sn46_ledger::LedgerError>>(mut op: F) -> T {
    for _ in 0..RETRIES {
        match op().await {
            Ok(v) => return v,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    panic!("the ledger did not come back");
}

fn settlement(instance: u16, n: u64, customer: CustomerId, token: u64) -> SettlementRecord {
    let charge = |u| Amount::new(Units::new(u));
    SettlementRecord::new(SettlementFields {
        expected_cached: 0,
        request: RequestId::from_random((u128::from(instance) << 64) | u128::from(n)),
        caller: Caller { customer, key: KeyId::new(1) },
        held: charge(PRICE),
        priced: charge(PRICE),
        charged: charge(PRICE),
        shortfall: charge(0),
        owed: Amount::new(Units::new(PRICE / 2)),
        parts: [LeasePart { token, amount: charge(PRICE) }, LeasePart::NONE],
        served: Served::Completed {
            provider: Tokens::new(TokenCounts {
                prompt: 100,
                cached: 0,
                completion: 10,
                reasoning: 0,
            })
            .unwrap(),
            ours: None,
        },
        funding: Funding::Cash,
        attempt: AttemptNo::FIRST,
        router: RouterInstance::new(instance),
        payee: Payee::Uid(Uid::new(5)),
        slot: Some(SlotId {
            hotkey: Hotkey::from_public_key([7; 32]),
            no: SlotNo::new(1).unwrap(),
        }),
        group: 0,
        provider: Provider::DeepInfra,
        model: Model::DeepSeekV41Flash,
        rate_version: RateVersion::new(1),
        ttft_ms: 300,
        speed: None,
        tokens_per_sec: 80,
        hedge: HedgeRole::None,
        recovered: false,
        at: now(),
    })
    .unwrap()
}

struct Spool {
    file: std::fs::File,
    next: Seq,
}

impl Spool {
    fn create(dir: &Path, epoch: u64) -> Self {
        std::fs::create_dir_all(dir).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(dir.join("seg-000001"))
            .unwrap();
        file.write_all(&SegmentHeader { epoch, first_seq: Seq::FIRST }.to_bytes()).unwrap();
        file.sync_all().unwrap();
        Self { file, next: Seq::FIRST }
    }
    /// Appends and fsyncs: once this returns, the records survive a kill.
    fn append(&mut self, bodies: &[Body]) -> Vec<SpoolRecord> {
        let mut records = Vec::new();
        let mut bytes = Vec::new();
        for body in bodies {
            let record = SpoolRecord { seq: self.next, body: *body };
            bytes.extend(record.to_bytes());
            records.push(record);
            self.next = self.next.next().unwrap();
        }
        self.file.write_all(&bytes).unwrap();
        self.file.sync_all().unwrap();
        records
    }
}

async fn router(url: &str, instance: u16, dir: &Path, customer: CustomerId, requests: u64) {
    let ledger = Ledger::connect(url, 4).unwrap();
    let me = RouterInstance::new(instance);
    let mut spool = Spool::create(dir, u64::from(instance));
    let (mut n, mut call_id) = (0u64, 1u64);
    let mut lease: Option<(u64, u64)> = None; // (token, remaining)
    while n < requests {
        retry(async || ledger.router_heartbeat(me, now()).await).await;
        let (token, remaining) = match lease {
            Some(l) if l.1 >= PRICE => l,
            old => {
                if let Some((token, left)) = old {
                    give_back(&ledger, &mut spool, me, customer, token, left).await;
                }
                let ask = LeaseAsk {
                    router: me,
                    customer,
                    funding: Funding::Cash,
                    want: Charge::new(Units::new(200 * PRICE)),
                    call_id,
                    now: now(),
                };
                call_id += 1;
                match retry(async || ledger.lease_take(ask).await).await {
                    LeaseAnswer::Granted(l) => (l.token, l.amount.units().get()),
                    LeaseAnswer::BelowFloor => panic!("the harness customer ran dry"),
                }
            }
        };
        let count = BATCH.min(remaining / PRICE).min(requests - n);
        let bodies: Vec<Body> = (0..count)
            .map(|i| Body::Settle(settlement(instance, n + i, customer, token)))
            .collect();
        let records = spool.append(&bodies);
        let batch = sn46_ledger::settle::settles(&records);
        retry(async || ledger.settle_batch(&batch, now()).await).await;
        n += count;
        lease = Some((token, remaining - count * PRICE));
        out(&format!("router {instance} settled {n}"));
    }
    if let Some((token, left)) = lease {
        give_back(&ledger, &mut spool, me, customer, token, left).await;
    }
    out(&format!("router {instance} done {n}"));
}

async fn give_back(
    ledger: &Ledger,
    spool: &mut Spool,
    me: RouterInstance,
    customer: CustomerId,
    token: u64,
    left: u64,
) {
    let fields = LeaseReturnFields {
        customer,
        router: me,
        token,
        amount: Charge::new(Units::new(left)),
        last: true,
        at: now(),
    };
    let record = spool.append(&[Body::Return(LeaseReturn::new(fields).unwrap())])[0];
    let back = ReturnOf {
        router: me,
        // The spool's epoch is its router instance (`Spool::create`).
        epoch: u64::from(me.get()),
        seq: record.seq.get(),
        customer,
        token,
        amount: fields.amount,
        last: true,
        at: fields.at,
    };
    retry(async || ledger.lease_return(back).await).await;
}

async fn check(url: &str, customer: CustomerId, spools: &[(u16, String)]) {
    let ledger = Ledger::connect(url, 4).unwrap();
    let mut spooled = 0u64;
    let mut replayed = Vec::new();
    for (instance, dir) in spools {
        for entry in std::fs::read_dir(dir).unwrap() {
            let bytes = std::fs::read(entry.unwrap().path()).unwrap();
            scan(&bytes, Mode::Salvage, |r| {
                spooled += u64::from(matches!(r.body, Body::Settle(_)))
            });
        }
        replayed.push(
            ledger.replay(Path::new(dir), RouterInstance::new(*instance), now()).await.unwrap(),
        );
    }
    // Every harness router is dead now: a sweep 31 s ahead reclaims what replay did not return.
    let swept = ledger.sweep(UnixMillis::new(now().get() + 31_000)).await.unwrap();
    let found = ledger.reconcile().await.unwrap();
    let pots = ledger.pots(customer, now()).await.unwrap();
    let rows = ledger
        .usage(customer, (now().get() / 86_400_000) as i64 - 1, 3)
        .await
        .unwrap()
        .iter()
        .map(|d| d.requests)
        .sum::<i64>();
    let replayed_settled: u32 = replayed.iter().map(|r| r.settled).sum();
    let ok =
        found.clean() && rows as u64 == spooled && pots[0].leased == 0 && pots[0].held_direct == 0;
    out(&format!(
        "{{\"ok\":{ok},\"spooled_settlements\":{spooled},\"ledger_settlements\":{rows},\"settled_by_replay\":{replayed_settled},\"reclaimed_leases\":{},\"reconcile_clean\":{},\"cash\":{},\"leased\":{}}}",
        swept.reclaimed_leases,
        found.clean(),
        pots[0].cash,
        pots[0].leased
    ));
    if !ok {
        std::process::exit(1);
    }
}

async fn bench(url: &str, customer: CustomerId) {
    let ledger = Ledger::connect(url, 4).unwrap();
    let me = RouterInstance::new(900);
    ledger.router_heartbeat(me, now()).await.unwrap();
    let mut lat = Vec::new();
    for call in 0..1_000u64 {
        let t = Instant::now();
        let ask = LeaseAsk {
            router: me,
            customer,
            funding: Funding::Cash,
            want: Charge::new(Units::new(PRICE)),
            call_id: 1_000_000 + call,
            now: now(),
        };
        let LeaseAnswer::Granted(l) = ledger.lease_take(ask).await.unwrap() else { panic!() };
        lat.push(t.elapsed());
        let back = ReturnOf {
            router: me,
            epoch: 900,
            seq: 1_000_000 + call,
            customer,
            token: l.token,
            amount: l.amount,
            last: true,
            at: now(),
        };
        ledger.lease_return(back).await.unwrap();
    }
    lat.sort();
    let ask = LeaseAsk {
        router: me,
        customer,
        funding: Funding::Cash,
        want: Charge::new(Units::new(10_000 * PRICE)),
        call_id: 9_999_999,
        now: now(),
    };
    let LeaseAnswer::Granted(big) = ledger.lease_take(ask).await.unwrap() else { panic!() };
    let t = Instant::now();
    for b in 0..20u64 {
        let batch: Vec<_> = (0..500u64)
            .map(|i| {
                (
                    Seq::new(b * 500 + i + 1),
                    settlement(900, 10_000_000 + b * 500 + i, customer, big.token),
                )
            })
            .collect();
        ledger.settle_batch(&batch, now()).await.unwrap();
    }
    let rate = 10_000.0 / t.elapsed().as_secs_f64();
    out(&format!(
        "{{\"lease_p50_ms\":{:.2},\"lease_p99_ms\":{:.2},\"settle_rows_per_sec\":{rate:.0},\"settle_batch\":500}}",
        lat[500].as_secs_f64() * 1e3,
        lat[990].as_secs_f64() * 1e3
    ));
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let url = std::env::var("SN46_LEDGER_URL").expect("SN46_LEDGER_URL");
    let args: Vec<String> = std::env::args().skip(1).collect();
    let customer = |s: &String| CustomerId::new(s.parse().unwrap());
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["setup"] => {
            let ledger = Ledger::connect(&url, 2).unwrap();
            sn46_ledger::db::migrate(&url).await.unwrap();
            let (c, _) = ledger
                .create_customer(NewCustomer {
                    billing: Billing::Prepaid,
                    label: Label::Next,
                    ceiling_per_day: None,
                    now: now(),
                })
                .await
                .unwrap();
            let d = Deposit {
                customer: c,
                kind: DepositKind::Topup,
                amount: 1_000_000 * 10_000_000_000,
                reference: format!("harness-{}", c.get()),
                at: now(),
            };
            ledger.deposit(d).await.unwrap();
            out(&c.get().to_string());
        }
        ["router", instance, dir, c, n] => {
            router(
                &url,
                instance.parse().unwrap(),
                Path::new(dir),
                customer(&c.to_string()),
                n.parse().unwrap(),
            )
            .await
        }
        ["check", c, rest @ ..] => {
            let spools: Vec<(u16, String)> = rest
                .iter()
                .map(|s| {
                    let (i, d) = s.split_once(':').unwrap();
                    (i.parse().unwrap(), d.to_string())
                })
                .collect();
            check(&url, customer(&c.to_string()), &spools).await;
        }
        ["bench", c] => bench(&url, customer(&c.to_string())).await,
        _ => panic!("see the module doc"),
    }
}

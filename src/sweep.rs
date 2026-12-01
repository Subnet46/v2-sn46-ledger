//! The sweeper and spool replay (PRD P2, C7). The sweeper never touches a live router's leases:
//! an expired lease only stops its router admitting, and the money comes back through that
//! router's own `LeaseReturn`. A dead router's leases are reclaimed only after its spool was
//! replayed, so nothing it settled before dying is lost; until then they are reported stranded.

use std::collections::BTreeMap;
use std::path::Path;

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_log::events::LedgerEvent;
use sn46_types::ids::{CustomerId, RouterInstance, UnixMillis};
use sn46_types::record::{Body, SpoolRecord};
use sn46_types::units::{Charge, Units};
use sn46_wallet::spool::{HeaderError, Mode, Verdict, scan};

use crate::lease::{LIVE_WINDOW_MILLIS, lock_wallet, millis};
use crate::schema::ledger::{direct_holds, leases, routers, wallets};
use crate::settle::{BATCH_MAX, settles};
use crate::{Ledger, LedgerError, ReturnAnswer, ReturnOf, from_db};

/// A direct hold older than the longest stream plus the drain is released (PRD P2).
pub const DIRECT_HOLD_MAX_MILLIS: u64 = 30 * 60_000;
/// Most segment files one replay reads.
pub const SEGMENTS_MAX: usize = 4_096;
/// Most bytes in one segment file read by replay.
pub const SEGMENT_BYTES_MAX: u64 = 1 << 30;

/// What one sweep did, with the events to log.
#[derive(Debug, Default)]
pub struct Swept {
    pub reclaimed_leases: u32,
    pub reclaimed: Units,
    pub stranded_leases: u32,
    pub stranded: Units,
    pub holds_expired: u32,
    pub events: Vec<LedgerEvent>,
}

/// What one replay did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Replay {
    pub segments: u32,
    pub settled: u32,
    pub settled_before: u32,
    pub returns: u32,
    pub returns_before: u32,
    /// Returns naming a lease the ledger does not have for this router: reported, not applied.
    pub returns_unknown: u32,
    /// Segments with damage followed by valid records: a human must look.
    pub damaged_middle: u32,
    /// Segments this code cannot read (a bad header, records written by newer code): they may
    /// hold settlements, so the spool is not marked replayed (Codex pass 2, 2).
    pub unreadable: u32,
    /// Whether the router was marked replayed, so the sweeper may reclaim its leases.
    pub complete: bool,
}

#[derive(Queryable, Debug, Clone, Copy)]
struct OpenLease {
    id: i64,
    router: i32,
    customer: i64,
    pot: i16,
    remaining: i64,
    returned: i64,
}

impl Ledger {
    /// One pass: dead routers' leases reclaimed after replay (or reported stranded), and stale
    /// direct holds released.
    pub async fn sweep(&self, now: UnixMillis) -> Result<Swept, LedgerError> {
        let mut conn = self.conn().await?;
        let mut out = conn.transaction(async |conn| reclaim(conn, now).await).await?;
        out.holds_expired = conn.transaction(async |conn| expire_holds(conn, now).await).await?;
        Ok(out)
    }

    /// A restarting router's own leases from its earlier boots, closed once its spool is replayed
    /// (it has taken none in this boot yet): their remaining money goes back to the wallets, as
    /// the sweeper would do for a dead router, so a router that comes back before the sweeper
    /// sees it dead strands nothing. Refused while the spool is not marked replayed.
    pub async fn reclaim_own(
        &self,
        router: RouterInstance,
        now: UnixMillis,
    ) -> Result<Swept, LedgerError> {
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| reclaim_router(conn, router, now).await).await
    }

    /// Replays a dead router's spool directory, record by record in order (settles in batches,
    /// returns one by one), then marks the router replayed. Idempotent: run it twice and the second
    /// run settles nothing.
    pub async fn replay(
        &self,
        dir: &Path,
        router: RouterInstance,
        now: UnixMillis,
    ) -> Result<Replay, LedgerError> {
        let (records, mut out) = read_spool(dir)?;
        // Every record must be this router's before anything is applied or marked: another
        // router's spool under this instance would mark this one replayed while its own records
        // stay unread (Codex pass 4, 1).
        let foreign = records.iter().any(|(_, r)| match r.body {
            Body::Settle(s) => s.fields().router != router,
            Body::Return(b) => b.fields().router != router,
        });
        if foreign {
            return Err(LedgerError::NotYours("spool of another router"));
        }
        let mut run: Vec<SpoolRecord> = Vec::new();
        for (epoch, record) in records {
            match record.body {
                Body::Settle(_) => run.push(record),
                Body::Return(back) => {
                    self.replay_settles(&mut run, &mut out, now).await?;
                    self.replay_return((epoch, record.seq.get()), back.fields(), &mut out).await?;
                }
            }
            if run.len() >= BATCH_MAX {
                self.replay_settles(&mut run, &mut out, now).await?;
            }
        }
        self.replay_settles(&mut run, &mut out, now).await?;
        // Records this code could not read (an unreadable segment, or damage with valid records
        // after it) may be settlements: their router's leases stay stranded until a human looks
        // (Codex pass 2, 2 and pass 3, 2).
        if out.unreadable == 0 && out.damaged_middle == 0 {
            self.mark_spool_replayed(router, now).await?;
            out.complete = true;
        }
        Ok(out)
    }

    async fn replay_settles(
        &self,
        run: &mut Vec<SpoolRecord>,
        out: &mut Replay,
        now: UnixMillis,
    ) -> Result<(), LedgerError> {
        if run.is_empty() {
            return Ok(());
        }
        let done = self.settle_batch(&settles(run), now).await?;
        out.settled = out.settled.saturating_add(done.inserted);
        out.settled_before = out.settled_before.saturating_add(done.duplicates);
        run.clear();
        Ok(())
    }

    async fn replay_return(
        &self,
        (epoch, seq): (u64, u64),
        back: &sn46_types::record::LeaseReturnFields,
        out: &mut Replay,
    ) -> Result<(), LedgerError> {
        let of = ReturnOf {
            router: back.router,
            epoch,
            seq,
            customer: back.customer,
            token: back.token,
            amount: back.amount,
            last: back.last,
            at: back.at,
        };
        match self.lease_return(of).await {
            Ok(ReturnAnswer::Freed(_)) => out.returns = out.returns.saturating_add(1),
            Ok(ReturnAnswer::Duplicate) => {
                out.returns_before = out.returns_before.saturating_add(1)
            }
            Err(LedgerError::NotFound(_) | LedgerError::NotYours(_)) => {
                out.returns_unknown = out.returns_unknown.saturating_add(1);
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
}

/// Every record of every segment in `dir`, segments by their first sequence number, damaged
/// segments salvaged (the ledger is idempotent, so a record replayed twice costs nothing).
fn read_spool(dir: &Path) -> Result<(Vec<(u64, SpoolRecord)>, Replay), LedgerError> {
    let io = |_| LedgerError::NotFound("spool directory");
    let mut segments: Vec<(u64, u64, Vec<SpoolRecord>, Verdict)> = Vec::new();
    let mut unreadable = 0u32;
    for entry in std::fs::read_dir(dir).map_err(io)? {
        let path = entry.map_err(io)?.path();
        if !path.is_file() {
            continue;
        }
        if segments.len() >= SEGMENTS_MAX {
            return Err(LedgerError::Range("segments"));
        }
        let size = std::fs::metadata(&path).map_err(io)?.len();
        if size > SEGMENT_BYTES_MAX {
            return Err(LedgerError::Range("segment size"));
        }
        let bytes = std::fs::read(&path).map_err(io)?;
        let mut records = Vec::new();
        let found = scan(&bytes, Mode::Salvage, |r| records.push(*r));
        let header = match found.header {
            Ok(header) => header,
            // Created and not yet written when the router died: no record in it.
            Err(HeaderError::Empty | HeaderError::Torn) => continue,
            Err(_) => {
                unreadable = unreadable.saturating_add(1);
                continue;
            }
        };
        if found.verdict() == Verdict::NewerFormat {
            unreadable = unreadable.saturating_add(1);
        }
        segments.push((header.epoch, header.first_seq.get(), records, found.verdict()));
    }
    // By epoch, then position: a new epoch is a new spool after the old one.
    segments.sort_by_key(|(epoch, first, _, _)| (*epoch, *first));
    let mut out = Replay { unreadable, ..Replay::default() };
    let mut all = Vec::new();
    for (epoch, _, records, verdict) in segments {
        out.segments = out.segments.saturating_add(1);
        if verdict == Verdict::DamagedMiddle {
            out.damaged_middle = out.damaged_middle.saturating_add(1);
        }
        all.extend(records.into_iter().map(|r| (epoch, r)));
    }
    Ok((all, out))
}

async fn reclaim(conn: &mut AsyncPgConnection, now: UnixMillis) -> Result<Swept, LedgerError> {
    let since = millis(now)?.saturating_sub(i64::try_from(LIVE_WINDOW_MILLIS).unwrap_or(i64::MAX));
    // The dead routers' rows locked first (routers, then leases, then wallets: the order every
    // operation takes). A heartbeat or a `lease_take` of one of them waits for this sweep, and
    // a heartbeat that committed before the lock takes the router out of the WHERE (Postgres
    // re-checks it after the wait). So no lease granted to a router that came back is closed
    // here (Codex pass 2, 3).
    let dead: BTreeMap<i32, bool> = routers::table
        .filter(routers::last_heartbeat_ms.lt(since))
        .order(routers::instance)
        .select((routers::instance, routers::last_heartbeat_ms, routers::spool_replayed_ms))
        .for_update()
        .load::<(i32, i64, Option<i64>)>(conn)
        .await?
        .into_iter()
        .map(|(instance, beat, replayed)| (instance, replayed.is_some_and(|r| r > beat)))
        .collect();
    let open: Vec<OpenLease> = leases::table
        .filter(
            leases::closed
                .eq(false)
                .and(leases::router.eq_any(dead.keys().copied().collect::<Vec<_>>())),
        )
        .order(leases::id)
        .select((
            leases::id,
            leases::router,
            leases::customer,
            leases::pot,
            leases::remaining,
            leases::returned,
        ))
        .for_update()
        .load(conn)
        .await?;
    let mut out = Swept::default();
    let mut freed: BTreeMap<(i64, i16), i64> = BTreeMap::new();
    let mut per_router: BTreeMap<i32, (u32, i64)> = BTreeMap::new();
    for lease in &open {
        if dead.get(&lease.router).copied().unwrap_or(false) {
            close(conn, lease).await?;
            let slot = freed.entry((lease.customer, lease.pot)).or_default();
            *slot = slot.saturating_add(lease.remaining);
            let r = per_router.entry(lease.router).or_default();
            *r = (r.0.saturating_add(1), r.1.saturating_add(lease.remaining));
        } else if lease.remaining > 0 {
            stranded(&mut out, lease)?;
        }
    }
    for ((customer, pot), amount) in &freed {
        let wallet = lock_wallet(conn, *customer, *pot).await?;
        let leased = wallet.leased.saturating_sub(*amount);
        diesel::update(wallets::table.find((customer, pot)))
            .set(wallets::leased.eq(leased))
            .execute(conn)
            .await?;
    }
    for (router, (count, amount)) in per_router {
        out.reclaimed_leases = out.reclaimed_leases.saturating_add(count);
        out.reclaimed = Units::new(out.reclaimed.get().saturating_add(from_db(amount)?.get()));
        out.events.push(LedgerEvent::SweepReclaimed {
            router: router_id(router)?,
            leases: count,
            amount: Charge::new(from_db(amount)?),
        });
    }
    Ok(out)
}

async fn reclaim_router(
    conn: &mut AsyncPgConnection,
    router: RouterInstance,
    now: UnixMillis,
) -> Result<Swept, LedgerError> {
    let instance = i32::from(router.get());
    debug_assert!(millis(now).is_ok());
    // Replayed in this restart: the marker is no older than the boot heartbeat (as the sweeper
    // judges it), so a marker from an earlier boot does not count.
    let (beat, replayed): (i64, Option<i64>) = routers::table
        .find(instance)
        .select((routers::last_heartbeat_ms, routers::spool_replayed_ms))
        .for_update()
        .first(conn)
        .await?;
    if !replayed.is_some_and(|r| r >= beat) {
        return Err(LedgerError::NotYours("the spool is not replayed since the last heartbeat"));
    }
    let open: Vec<OpenLease> = leases::table
        .filter(leases::closed.eq(false).and(leases::router.eq(instance)))
        .order(leases::id)
        .select((
            leases::id,
            leases::router,
            leases::customer,
            leases::pot,
            leases::remaining,
            leases::returned,
        ))
        .for_update()
        .load(conn)
        .await?;
    let mut out = Swept::default();
    let mut freed: BTreeMap<(i64, i16), i64> = BTreeMap::new();
    let mut total = 0i64;
    for lease in &open {
        close(conn, lease).await?;
        let slot = freed.entry((lease.customer, lease.pot)).or_default();
        *slot = slot.saturating_add(lease.remaining);
        total = total.saturating_add(lease.remaining);
    }
    for ((customer, pot), amount) in &freed {
        let wallet = lock_wallet(conn, *customer, *pot).await?;
        let leased = wallet.leased.saturating_sub(*amount);
        diesel::update(wallets::table.find((customer, pot)))
            .set(wallets::leased.eq(leased))
            .execute(conn)
            .await?;
    }
    if !open.is_empty() {
        let count = u32::try_from(open.len()).unwrap_or(u32::MAX);
        out.reclaimed_leases = count;
        out.reclaimed = from_db(total)?;
        out.events.push(LedgerEvent::SweepReclaimed {
            router,
            leases: count,
            amount: Charge::new(from_db(total)?),
        });
    }
    Ok(out)
}

/// Closes a dead router's lease: what is left of it counts as returned.
async fn close(conn: &mut AsyncPgConnection, lease: &OpenLease) -> Result<(), LedgerError> {
    let returned =
        lease.returned.checked_add(lease.remaining).ok_or(LedgerError::Range("returned"))?;
    diesel::update(leases::table.find(lease.id))
        .set((leases::returned.eq(returned), leases::remaining.eq(0), leases::closed.eq(true)))
        .execute(conn)
        .await?;
    Ok(())
}

fn stranded(out: &mut Swept, lease: &OpenLease) -> Result<(), LedgerError> {
    let amount = from_db(lease.remaining)?;
    out.stranded_leases = out.stranded_leases.saturating_add(1);
    out.stranded = Units::new(out.stranded.get().saturating_add(amount.get()));
    let customer =
        CustomerId::new(u64::try_from(lease.customer).map_err(|_| LedgerError::Range("customer"))?);
    out.events.push(LedgerEvent::LeaseStranded {
        router: router_id(lease.router)?,
        customer,
        amount: Charge::new(amount),
    });
    Ok(())
}

fn router_id(instance: i32) -> Result<RouterInstance, LedgerError> {
    u16::try_from(instance).map(RouterInstance::new).map_err(|_| LedgerError::Range("router"))
}

async fn expire_holds(conn: &mut AsyncPgConnection, now: UnixMillis) -> Result<u32, LedgerError> {
    let before =
        millis(now)?.saturating_sub(i64::try_from(DIRECT_HOLD_MAX_MILLIS).unwrap_or(i64::MAX));
    let stale: Vec<(Vec<u8>, i64, i16, i64)> = direct_holds::table
        .filter(direct_holds::held_ms.lt(before))
        .order((direct_holds::customer, direct_holds::pot))
        .select((
            direct_holds::request,
            direct_holds::customer,
            direct_holds::pot,
            direct_holds::amount,
        ))
        .load(conn)
        .await?;
    let mut expired = 0u32;
    for (request, customer, pot, _) in &stale {
        // The wallet first, then the hold as it is NOW: a `settle_direct` may have consumed it
        // since the scan above, and only what this delete removed comes back (Codex 2).
        let wallet = lock_wallet(conn, *customer, *pot).await?;
        let gone: Option<i64> = diesel::delete(direct_holds::table.find(request))
            .returning(direct_holds::amount)
            .get_result(conn)
            .await
            .optional()?;
        let Some(amount) = gone else { continue };
        let held = wallet.held_direct.saturating_sub(amount);
        diesel::update(wallets::table.find((customer, pot)))
            .set(wallets::held_direct.eq(held))
            .execute(conn)
            .await?;
        expired = expired.saturating_add(1);
    }
    Ok(expired)
}

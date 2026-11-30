//! Settling (PRD P2, P0 §4-5): the journal of settlements, the leases and wallets they draw on, the
//! tiny-wallet path of direct holds, and the epoch watermark.
//!
//! Every write takes the shared epoch-close advisory lock first; `epoch_watermark` takes it
//! exclusively for the instant it reads `max(ledger_seq)`, so every sequence number at or below a
//! watermark belongs to a committed row (C2). Locks: the leases a batch names (by id), then its
//! wallets (by key), so concurrent batches never deadlock. A batch carrying a record already
//! settled must lock the same wallet, so once the locks are held "already settled" is exact.

use std::collections::{BTreeMap, BTreeSet};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_types::ids::{Payee, UnixMillis};
use sn46_types::record::{Body, HedgeRole, Seq, SettlementRecord, SpoolRecord};
use sn46_types::units::Units;

use crate::lease::{WalletRow, customer_db, day_of, lock_wallet, millis, pot_db};
use crate::schema::ledger::{direct_holds, leases, settlements, wallets};
use crate::{Ledger, LedgerError, to_db};

/// The advisory lock key of epoch close ("sn46" in ASCII, then "epoc").
pub const EPOCH_LOCK: i64 = 0x736e_3436_6570_6f63;
/// Most records in one batch (the wallet's batcher sends far fewer).
pub const BATCH_MAX: usize = 4_096;
/// How long any lock wait in a ledger transaction may last (Postgres `lock_timeout`).
const LOCK_WAIT: &str = "10s";

// The queued (blocking) advisory locks return `void`, which diesel cannot type: they are called
// as `pg_advisory_xact_lock(k) IS NULL`, a boolean Postgres evaluates only after the lock is
// granted. `set_config('lock_timeout', ..., true)` bounds the wait for this transaction.
use diesel::sql_types::{BigInt, Bool, Nullable, Text};

diesel::define_sql_function! {
    fn pg_advisory_xact_lock(key: BigInt) -> Nullable<Text>;
}
diesel::define_sql_function! {
    fn pg_advisory_xact_lock_shared(key: BigInt) -> Nullable<Text>;
}
diesel::define_sql_function! {
    fn set_config(name: Text, value: Text, local: Bool) -> Text;
}

/// Bounds every lock wait in this transaction (advisory and row locks alike).
async fn lock_timeout(conn: &mut AsyncPgConnection) -> Result<(), LedgerError> {
    let _: String =
        diesel::select(set_config("lock_timeout", LOCK_WAIT, true)).get_result(conn).await?;
    Ok(())
}

/// A lock wait that ran out (SQLSTATE 55P03) as `Busy`; anything else as it is.
fn busy(error: diesel::result::Error, what: &'static str) -> LedgerError {
    match &error {
        diesel::result::Error::DatabaseError(_, info)
            if info.message().contains("lock timeout") =>
        {
            LedgerError::Busy(what)
        }
        _ => LedgerError::Db(error),
    }
}

/// Takes the exclusive transaction-scoped advisory lock `key`, queued: it waits its turn, and
/// requests after it wait behind it, so steady shared holders cannot starve it (Codex pass 3, 3).
pub(crate) async fn exclusive(
    conn: &mut AsyncPgConnection,
    key: i64,
    what: &'static str,
) -> Result<(), LedgerError> {
    lock_timeout(conn).await?;
    let _: bool = diesel::select(pg_advisory_xact_lock(key).is_null())
        .get_result(conn)
        .await
        .map_err(|e| busy(e, what))?;
    Ok(())
}

/// What a batch did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Settled {
    pub inserted: u32,
    /// Already in the journal: a replay, or a resend after a lost acknowledgement.
    pub duplicates: u32,
    /// Charges no lease carried and the wallet could not cover: ours (ADR 0007).
    pub uncollected: Units,
}

/// A direct hold's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectHold {
    Held,
    /// A hold for this request already exists; nothing more was held.
    Again,
    /// The request already has its terminal settlement (a delayed retry): nothing was held
    /// (Codex pass 4, 2).
    Settled,
}

#[derive(Insertable, Debug)]
#[diesel(table_name = settlements)]
struct NewSettlement {
    request: Vec<u8>,
    attempt: i16,
    router: i32,
    customer: i64,
    pot: i16,
    held: i64,
    charged: i64,
    collected: i64,
    charged_day: i32,
    hedge_loser: bool,
    owed: i64,
    payee_uid: Option<i32>,
    payee_hotkey: Option<Vec<u8>>,
    provider: i16,
    rate_version: i32,
    ttft_ms: i32,
    tokens_per_sec: i32,
    at_ms: i64,
    record: Vec<u8>,
}

fn row(
    seq: Seq,
    record: &SettlementRecord,
    collected: i64,
    charged_day: i32,
) -> Result<NewSettlement, LedgerError> {
    // A spool's numbers start at 1; 0 means "nothing yet" and is never a record's.
    if seq == Seq::NONE {
        return Err(LedgerError::Range("spool sequence 0"));
    }
    let f = record.fields();
    let bytes = SpoolRecord { seq, body: Body::Settle(*record) }.to_bytes();
    let int = |v: u32, what| i32::try_from(v).map_err(|_| LedgerError::Range(what));
    Ok(NewSettlement {
        request: f.request.to_bytes().to_vec(),
        attempt: i16::from(f.attempt.get()),
        router: i32::from(f.router.get()),
        customer: customer_db(f.caller.customer)?,
        pot: pot_db(f.funding),
        held: to_db(f.held.units())?,
        charged: to_db(f.charged.units())?,
        collected,
        charged_day,
        hedge_loser: f.hedge == HedgeRole::Loser,
        owed: to_db(f.owed.units())?,
        payee_uid: match f.payee {
            Payee::Uid(uid) => Some(i32::from(uid.get())),
            Payee::House => None,
        },
        payee_hotkey: f.slot.map(|slot| slot.hotkey.public_key().to_vec()),
        provider: i16::from(f.provider.code()),
        rate_version: int(f.rate_version.get(), "rate version")?,
        ttft_ms: int(f.ttft_ms, "ttft")?,
        tokens_per_sec: int(f.tokens_per_sec, "speed")?,
        at_ms: millis(f.at)?,
        record: bytes.to_vec(),
    })
}

/// Takes the shared epoch-close lock for this transaction.
async fn epoch_shared(conn: &mut AsyncPgConnection) -> Result<(), LedgerError> {
    lock_timeout(conn).await?;
    let _: bool = diesel::select(pg_advisory_xact_lock_shared(EPOCH_LOCK).is_null())
        .get_result(conn)
        .await
        .map_err(|e| busy(e, "epoch close"))?;
    Ok(())
}

/// A wallet in memory while a batch applies to it.
#[derive(Debug, Clone, Copy)]
struct Pocket {
    row: WalletRow,
    today: i32,
}

impl Pocket {
    /// Takes `amount` that a lease carried: out of `leased`, into the cash spent or the ceiling
    /// used.
    fn take_leased(&mut self, amount: i64) {
        self.row.leased = self.row.leased.saturating_sub(amount);
        self.spend(amount);
    }
    /// Takes what the free balance allows of `amount`; returns how much.
    fn take_free(&mut self, amount: i64) -> i64 {
        let take = amount.min(self.row.free(self.today));
        self.spend(take);
        take
    }
    /// The day this pot's charges count on now: the ceiling's day for an invoiced pot (never
    /// back), today otherwise.
    const fn day(&self) -> i32 {
        if self.row.ceiling_per_day.is_some() {
            self.row.day_and_used(self.today).0
        } else {
            self.today
        }
    }

    fn spend(&mut self, amount: i64) {
        if self.row.ceiling_per_day.is_some() {
            let (day, used) = self.row.day_and_used(self.today);
            self.row.ceiling_day = day;
            self.row.ceiling_used = used.saturating_add(amount);
        } else {
            self.row.cash = self.row.cash.saturating_sub(amount);
        }
    }
}

impl Ledger {
    /// Settles a batch in one transaction: every record not yet in the journal is inserted and its
    /// charge taken from its leases (or, when no lease carried it, from the free balance).
    pub async fn settle_batch(
        &self,
        batch: &[(Seq, SettlementRecord)],
        now: UnixMillis,
    ) -> Result<Settled, LedgerError> {
        if batch.len() > BATCH_MAX {
            return Err(LedgerError::Range("batch size"));
        }
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| settle(conn, batch, now).await).await
    }

    /// Which of these attempts the journal already holds, in the same order (a router's
    /// completion recovery asks before it offers anything, so only the missing are recovered).
    pub async fn settled(
        &self,
        attempts: &[(sn46_types::ids::RequestId, sn46_types::ids::AttemptNo)],
    ) -> Result<Vec<bool>, LedgerError> {
        if attempts.len() > BATCH_MAX {
            return Err(LedgerError::Range("attempts"));
        }
        let requests: Vec<Vec<u8>> = attempts.iter().map(|(r, _)| r.to_bytes().to_vec()).collect();
        let mut conn = self.conn().await?;
        let present: BTreeSet<(Vec<u8>, i16)> = settlements::table
            .filter(settlements::request.eq_any(&requests))
            .select((settlements::request, settlements::attempt))
            .load::<(Vec<u8>, i16)>(&mut conn)
            .await?
            .into_iter()
            .collect();
        Ok(attempts
            .iter()
            .map(|(r, a)| present.contains(&(r.to_bytes().to_vec(), i16::from(a.get()))))
            .collect())
    }

    /// The highest sequence number below which every settlement is committed. Waits, for an
    /// instant, until no settling transaction is in flight.
    pub async fn epoch_watermark(&self) -> Result<u64, LedgerError> {
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| watermark(conn).await).await
    }

    /// Holds `amount` for `request` directly against the wallet (the tiny-wallet path).
    pub async fn hold_direct(&self, hold: DirectAsk) -> Result<DirectHold, LedgerError> {
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| hold_direct(conn, hold).await).await
    }

    /// Settles a request held directly: the hold is released and the charge taken from cash.
    pub async fn settle_direct(
        &self,
        seq: Seq,
        record: &SettlementRecord,
        now: UnixMillis,
    ) -> Result<Settled, LedgerError> {
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| settle_direct(conn, seq, record, now).await).await
    }
}

/// A direct hold to place.
#[derive(Debug, Clone, Copy)]
pub struct DirectAsk {
    pub customer: sn46_types::ids::CustomerId,
    pub funding: sn46_types::money::Funding,
    pub request: sn46_types::ids::RequestId,
    pub amount: sn46_types::units::Charge,
    pub now: UnixMillis,
}

async fn watermark(conn: &mut AsyncPgConnection) -> Result<u64, LedgerError> {
    exclusive(conn, EPOCH_LOCK, "settlements in flight").await?;
    let top: Option<i64> =
        settlements::table.select(diesel::dsl::max(settlements::ledger_seq)).first(conn).await?;
    u64::try_from(top.unwrap_or(0)).map_err(|_| LedgerError::Range("ledger seq"))
}

/// One INSERT carries at most this many rows: 16 bound columns each, under Postgres's 65,535
/// parameters (Codex 3).
const INSERT_ROWS_MAX: usize = 2_048;

/// A lease a batch draws on, as locked: what is left, what was charged, and whose it is.
#[derive(Debug, Clone, Copy)]
struct LeaseLeft {
    remaining: i64,
    charged: i64,
    owner: (i64, i16),
    router: i32,
}

async fn settle(
    conn: &mut AsyncPgConnection,
    batch: &[(Seq, SettlementRecord)],
    now: UnixMillis,
) -> Result<Settled, LedgerError> {
    epoch_shared(conn).await?;
    let mut lease_left = lock_leases(conn, batch).await?;
    let mut pockets = lock_pockets(conn, batch, day_of(now)?).await?;
    let fresh = unsettled(conn, batch).await?;
    release_holds(conn, batch, &fresh, &mut pockets).await?;
    let mut out = Settled {
        duplicates: u32::try_from(batch.len().saturating_sub(fresh.len())).unwrap_or(u32::MAX),
        ..Settled::default()
    };
    let mut rows = Vec::with_capacity(fresh.len());
    for &index in &fresh {
        let Some((seq, record)) = batch.get(index) else { continue };
        let (collected, day) = draw(record, &mut lease_left, &mut pockets)?;
        let charged = to_db(record.fields().charged.units())?;
        let short = u64::try_from(charged.saturating_sub(collected)).unwrap_or(0);
        out.uncollected = Units::new(out.uncollected.get().saturating_add(short));
        rows.push(row(*seq, record, collected, day)?);
    }
    let mut inserted = 0usize;
    for chunk in rows.chunks(INSERT_ROWS_MAX) {
        let done = diesel::insert_into(settlements::table)
            .values(chunk)
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
        inserted = inserted.saturating_add(done);
    }
    debug_assert_eq!(inserted, rows.len(), "the locks make the duplicate check exact");
    out.inserted = u32::try_from(inserted).map_err(|_| LedgerError::Range("inserted"))?;
    write_back(conn, &lease_left, &pockets).await?;
    Ok(out)
}

/// Every lease the batch names, locked by id, with its owner (Codex 6).
async fn lock_leases(
    conn: &mut AsyncPgConnection,
    batch: &[(Seq, SettlementRecord)],
) -> Result<BTreeMap<i64, LeaseLeft>, LedgerError> {
    let mut tokens: BTreeSet<i64> = BTreeSet::new();
    for (_, record) in batch {
        for part in record.fields().parts.iter().filter(|p| p.token != 0) {
            tokens.insert(i64::try_from(part.token).map_err(|_| LedgerError::Range("token"))?);
        }
    }
    let rows: Vec<(i64, i64, i64, i64, i16, i32)> = leases::table
        .filter(leases::id.eq_any(&tokens))
        .order(leases::id)
        .select((
            leases::id,
            leases::remaining,
            leases::charged,
            leases::customer,
            leases::pot,
            leases::router,
        ))
        .for_update()
        .load(conn)
        .await?;
    Ok(rows
        .into_iter()
        .map(|(id, remaining, charged, customer, pot, router)| {
            (id, LeaseLeft { remaining, charged, owner: (customer, pot), router })
        })
        .collect())
}

/// Every wallet the batch charges, locked by key, after its leases.
async fn lock_pockets(
    conn: &mut AsyncPgConnection,
    batch: &[(Seq, SettlementRecord)],
    today: i32,
) -> Result<BTreeMap<(i64, i16), Pocket>, LedgerError> {
    let mut keys: BTreeSet<(i64, i16)> = BTreeSet::new();
    for (_, record) in batch {
        let f = record.fields();
        keys.insert((customer_db(f.caller.customer)?, pot_db(f.funding)));
    }
    let mut pockets = BTreeMap::new();
    for key in keys {
        pockets.insert(key, Pocket { row: lock_wallet(conn, key.0, key.1).await?, today });
    }
    Ok(pockets)
}

/// A fresh settlement of a request held directly consumes its hold: the reservation goes back to
/// the wallet, and the charge is then taken from it (Codex 1: a replayed direct-held record).
/// Holds change only under their wallet's lock, which this transaction holds.
async fn release_holds(
    conn: &mut AsyncPgConnection,
    batch: &[(Seq, SettlementRecord)],
    fresh: &[usize],
    pockets: &mut BTreeMap<(i64, i16), Pocket>,
) -> Result<(), LedgerError> {
    // A hedge's loser never consumes the hold: its winner may still be running on it (Codex
    // pass 2, 1).
    let requests: Vec<Vec<u8>> = fresh
        .iter()
        .filter_map(|&i| batch.get(i))
        .filter(|(_, r)| r.fields().hedge != HedgeRole::Loser)
        .map(|(_, r)| r.fields().request.to_bytes().to_vec())
        .collect();
    let held: Vec<(Vec<u8>, i64, i16, i64)> = direct_holds::table
        .filter(direct_holds::request.eq_any(&requests))
        .select((
            direct_holds::request,
            direct_holds::customer,
            direct_holds::pot,
            direct_holds::amount,
        ))
        .load(conn)
        .await?;
    for (request, customer, pot, amount) in held {
        let Some(pocket) = pockets.get_mut(&(customer, pot)) else { continue };
        pocket.row.held_direct = pocket.row.held_direct.saturating_sub(amount);
        diesel::delete(direct_holds::table.find(&request)).execute(conn).await?;
    }
    Ok(())
}

/// The batch positions not yet in the journal, without repeats inside the batch.
async fn unsettled(
    conn: &mut AsyncPgConnection,
    batch: &[(Seq, SettlementRecord)],
) -> Result<Vec<usize>, LedgerError> {
    let requests: Vec<Vec<u8>> =
        batch.iter().map(|(_, r)| r.fields().request.to_bytes().to_vec()).collect();
    let present: BTreeSet<(Vec<u8>, i16)> = settlements::table
        .filter(settlements::request.eq_any(&requests))
        .select((settlements::request, settlements::attempt))
        .load::<(Vec<u8>, i16)>(conn)
        .await?
        .into_iter()
        .collect();
    let mut seen = BTreeSet::new();
    let mut fresh = Vec::new();
    for (index, (_, record)) in batch.iter().enumerate() {
        let f = record.fields();
        let key = (f.request.to_bytes().to_vec(), i16::from(f.attempt.get()));
        if !present.contains(&key) && seen.insert(key) {
            fresh.push(index);
        }
    }
    Ok(fresh)
}

/// Takes one record's charge: each part from its lease while the lease has it (rule R7 puts every
/// charge before the lease's last return), the rest from the free balance. Returns what was taken.
fn draw(
    record: &SettlementRecord,
    lease_left: &mut BTreeMap<i64, LeaseLeft>,
    pockets: &mut BTreeMap<(i64, i16), Pocket>,
) -> Result<(i64, i32), LedgerError> {
    let f = record.fields();
    let key = (customer_db(f.caller.customer)?, pot_db(f.funding));
    let router = i32::from(f.router.get());
    let pocket = pockets.get_mut(&key).ok_or(LedgerError::NotFound("wallet"))?;
    let charged = to_db(f.charged.units())?;
    let mut owing = charged;
    for part in f.parts.iter().filter(|p| p.token != 0) {
        let token = i64::try_from(part.token).map_err(|_| LedgerError::Range("token"))?;
        // Only a lease of this wallet on this router carries the charge (Codex 6); a part naming
        // any other is treated as no lease, and the charge comes from the free balance.
        let Some(lease) =
            lease_left.get_mut(&token).filter(|l| l.owner == key && l.router == router)
        else {
            continue;
        };
        let take = to_db(part.amount.units())?.min(lease.remaining).min(owing);
        lease.remaining = lease.remaining.saturating_sub(take);
        lease.charged = lease.charged.saturating_add(take);
        pocket.take_leased(take);
        owing = owing.saturating_sub(take);
    }
    let from_free = pocket.take_free(owing);
    let collected = charged.saturating_sub(owing).saturating_add(from_free);
    debug_assert!(collected >= 0 && collected <= charged);
    Ok((collected, pocket.day()))
}

async fn write_back(
    conn: &mut AsyncPgConnection,
    lease_left: &BTreeMap<i64, LeaseLeft>,
    pockets: &BTreeMap<(i64, i16), Pocket>,
) -> Result<(), LedgerError> {
    for (id, lease) in lease_left {
        diesel::update(leases::table.find(id))
            .set((leases::remaining.eq(lease.remaining), leases::charged.eq(lease.charged)))
            .execute(conn)
            .await?;
    }
    for ((customer, pot), pocket) in pockets {
        let w = pocket.row;
        diesel::update(wallets::table.find((customer, pot)))
            .set((
                wallets::cash.eq(w.cash),
                wallets::leased.eq(w.leased),
                wallets::held_direct.eq(w.held_direct),
                wallets::ceiling_used.eq(w.ceiling_used),
                wallets::ceiling_day.eq(w.ceiling_day),
            ))
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn hold_direct(
    conn: &mut AsyncPgConnection,
    hold: DirectAsk,
) -> Result<DirectHold, LedgerError> {
    let customer = customer_db(hold.customer)?;
    let pot = pot_db(hold.funding);
    let request = hold.request.to_bytes().to_vec();
    let wallet = lock_wallet(conn, customer, pot).await?;
    let held: Option<i64> = direct_holds::table
        .find(&request)
        .select(direct_holds::amount)
        .first(conn)
        .await
        .optional()?;
    if held.is_some() {
        return Ok(DirectHold::Again);
    }
    // Under the wallet lock, which every settlement of this wallet takes too: a settlement that
    // is not a hedge's loser ends the request, and its hold must not come back.
    let settled: i64 = settlements::table
        .filter(settlements::request.eq(&request).and(settlements::hedge_loser.eq(false)))
        .count()
        .get_result(conn)
        .await?;
    if settled > 0 {
        return Ok(DirectHold::Settled);
    }
    let amount = to_db(hold.amount.units())?;
    if wallet.free(day_of(hold.now)?) < amount {
        return Err(LedgerError::Insufficient);
    }
    diesel::insert_into(direct_holds::table)
        .values((
            direct_holds::request.eq(&request),
            direct_holds::customer.eq(customer),
            direct_holds::pot.eq(pot),
            direct_holds::amount.eq(amount),
            direct_holds::held_ms.eq(millis(hold.now)?),
        ))
        .execute(conn)
        .await?;
    let total = wallet.held_direct.checked_add(amount).ok_or(LedgerError::Range("held"))?;
    // A new day starts the ceiling afresh, as a lease does (Codex 5); the day never goes back
    // (Codex pass 3, 1).
    let (day, used) = wallet.day_and_used(day_of(hold.now)?);
    diesel::update(wallets::table.find((customer, pot)))
        .set((
            wallets::held_direct.eq(total),
            wallets::ceiling_used.eq(used),
            wallets::ceiling_day.eq(day),
        ))
        .execute(conn)
        .await?;
    Ok(DirectHold::Held)
}

async fn settle_direct(
    conn: &mut AsyncPgConnection,
    seq: Seq,
    record: &SettlementRecord,
    now: UnixMillis,
) -> Result<Settled, LedgerError> {
    epoch_shared(conn).await?;
    let f = record.fields();
    let key = (customer_db(f.caller.customer)?, pot_db(f.funding));
    let mut pocket = Pocket { row: lock_wallet(conn, key.0, key.1).await?, today: day_of(now)? };
    if unsettled(conn, &[(seq, *record)]).await?.is_empty() {
        return Ok(Settled { duplicates: 1, ..Settled::default() });
    }
    let request = f.request.to_bytes().to_vec();
    let held: Option<i64> = direct_holds::table
        .find(&request)
        .select(direct_holds::amount)
        .first(conn)
        .await
        .optional()?;
    // A hedge's loser leaves the hold to its winner (Codex pass 2, 1).
    if let Some(held) = held.filter(|_| f.hedge != HedgeRole::Loser) {
        pocket.row.held_direct = pocket.row.held_direct.saturating_sub(held);
        diesel::delete(direct_holds::table.find(&request)).execute(conn).await?;
    }
    let charged = to_db(f.charged.units())?;
    let collected = pocket.take_free(charged);
    diesel::insert_into(settlements::table)
        .values(&row(seq, record, collected, pocket.day())?)
        .execute(conn)
        .await?;
    write_back(conn, &BTreeMap::new(), &BTreeMap::from([(key, pocket)])).await?;
    let uncollected = u64::try_from(charged.saturating_sub(collected)).unwrap_or(0);
    Ok(Settled { inserted: 1, duplicates: 0, uncollected: Units::new(uncollected) })
}

/// The settle records of a spool slice, in order, for the batch writer and replay.
pub fn settles(records: &[SpoolRecord]) -> Vec<(Seq, SettlementRecord)> {
    records
        .iter()
        .filter_map(|r| match r.body {
            Body::Settle(record) => Some((r.seq, record)),
            Body::Return(_) => None,
        })
        .collect()
}

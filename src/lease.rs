//! Leases (PRD P2, GRILL Q2): a router takes a slice of a wallet, admits against it in memory, and
//! gives back what it did not use through `lease_return`. Idempotent both ways: a repeated call id
//! returns the first grant (O4), a replayed return counts once (C6).

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_types::ids::{CustomerId, RouterInstance, UnixMillis};
use sn46_types::money::{Funding, Lease};
use sn46_types::units::{Charge, Units};

use crate::schema::ledger::{lease_returns, leases, routers, wallets};
use crate::{Ledger, LedgerError, from_db, to_db};

/// No lease below one cent per live router: the customer goes to direct holds (GRILL Q2).
pub const LEASE_FLOOR: Units = Units::new(100_000_000);
/// The largest lease, whatever the balance (GRILL Q2).
pub const LEASE_CEILING: Units = Units::new(500_000_000_000);
/// How long a router may admit against a lease, from its arrival (O3).
pub const LEASE_LIFETIME_MILLIS: u32 = 60_000;
/// A router is live while its last heartbeat is this recent.
pub const LIVE_WINDOW_MILLIS: u64 = 30_000;
const DAY_MILLIS: u64 = 86_400_000;

diesel::define_sql_function! {
    /// Postgres `GREATEST` of two BIGINTs.
    fn greatest(
        a: diesel::sql_types::BigInt,
        b: diesel::sql_types::BigInt,
    ) -> diesel::sql_types::BigInt;
}

/// A router asking for a slice of a customer's pot.
#[derive(Debug, Clone, Copy)]
pub struct LeaseAsk {
    pub router: RouterInstance,
    pub customer: CustomerId,
    pub funding: Funding,
    pub want: Charge,
    pub call_id: u64,
    pub now: UnixMillis,
}

/// What `lease_take` answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseAnswer {
    Granted(Lease),
    /// Less than one floor per live router is free: hold directly against the wallet.
    BelowFloor,
}

/// Unused lease money coming back, as the router's spool record says it.
#[derive(Debug, Clone, Copy)]
pub struct ReturnOf {
    pub router: RouterInstance,
    /// The spool's epoch (its segment header): sequence numbers restart in a new epoch.
    pub epoch: u64,
    /// The spool record's sequence number: with the router, the return's identity.
    pub seq: u64,
    pub customer: CustomerId,
    pub token: u64,
    pub amount: Charge,
    pub last: bool,
    pub at: UnixMillis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReturnAnswer {
    /// Applied now; this much went back to the wallet's free balance.
    Freed(Units),
    /// The same return was applied before.
    Duplicate,
}

#[derive(Queryable, Debug, Clone, Copy)]
pub(crate) struct WalletRow {
    pub cash: i64,
    pub leased: i64,
    pub held_direct: i64,
    pub ceiling_per_day: Option<i64>,
    pub ceiling_used: i64,
    pub ceiling_day: i32,
}

pub(crate) const WALLET_COLUMNS: (
    wallets::cash,
    wallets::leased,
    wallets::held_direct,
    wallets::ceiling_per_day,
    wallets::ceiling_used,
    wallets::ceiling_day,
) = (
    wallets::cash,
    wallets::leased,
    wallets::held_direct,
    wallets::ceiling_per_day,
    wallets::ceiling_used,
    wallets::ceiling_day,
);

impl WalletRow {
    /// What the pot can still promise: cash, or for an invoiced pot what is left of today's
    /// ceiling, less what is leased and held directly. A new day starts the ceiling afresh.
    /// The ceiling's day and its usage for an operation stamped `today`. The day never goes back
    /// (Codex pass 3, 1): an operation stamped before the stored day counts on the stored day,
    /// so a late one can neither erase the new day's usage nor spend past its ceiling.
    pub(crate) const fn day_and_used(&self, today: i32) -> (i32, i64) {
        if today > self.ceiling_day { (today, 0) } else { (self.ceiling_day, self.ceiling_used) }
    }

    pub(crate) fn free(&self, today: i32) -> i64 {
        let (_, used) = self.day_and_used(today);
        let room = match self.ceiling_per_day {
            Some(ceiling) => ceiling.saturating_sub(used),
            None => self.cash,
        };
        room.saturating_sub(self.leased).saturating_sub(self.held_direct).max(0)
    }
}

pub(crate) fn day_of(now: UnixMillis) -> Result<i32, LedgerError> {
    i32::try_from(now.get() / DAY_MILLIS).map_err(|_| LedgerError::Range("day"))
}

pub(crate) fn millis(at: UnixMillis) -> Result<i64, LedgerError> {
    i64::try_from(at.get()).map_err(|_| LedgerError::Range("time"))
}

pub(crate) async fn lock_wallet(
    conn: &mut AsyncPgConnection,
    customer: i64,
    pot: i16,
) -> Result<WalletRow, LedgerError> {
    wallets::table
        .find((customer, pot))
        .select(WALLET_COLUMNS)
        .for_update()
        .first::<WalletRow>(conn)
        .await
        .optional()?
        .ok_or(LedgerError::NotFound("wallet"))
}

#[derive(Queryable, Debug, Clone, Copy)]
struct LeaseRow {
    id: i64,
    router: i32,
    call_id: i64,
    customer: i64,
    pot: i16,
    amount: i64,
    remaining: i64,
    returned: i64,
    lifetime_millis: i32,
}

const LEASE_COLUMNS: (
    leases::id,
    leases::router,
    leases::call_id,
    leases::customer,
    leases::pot,
    leases::amount,
    leases::remaining,
    leases::returned,
    leases::lifetime_millis,
) = (
    leases::id,
    leases::router,
    leases::call_id,
    leases::customer,
    leases::pot,
    leases::amount,
    leases::remaining,
    leases::returned,
    leases::lifetime_millis,
);

impl LeaseRow {
    fn into_lease(self) -> Result<Lease, LedgerError> {
        let funding =
            Funding::from_code(u8::try_from(self.pot).map_err(|_| LedgerError::Range("pot"))?)
                .ok_or(LedgerError::Range("pot"))?;
        Ok(Lease {
            customer: CustomerId::new(
                u64::try_from(self.customer).map_err(|_| LedgerError::Range("customer"))?,
            ),
            funding,
            amount: Charge::new(from_db(self.amount)?),
            lifetime_millis: u32::try_from(self.lifetime_millis)
                .map_err(|_| LedgerError::Range("lifetime"))?,
            token: u64::try_from(self.id).map_err(|_| LedgerError::Range("token"))?,
            call_id: u64::try_from(self.call_id).map_err(|_| LedgerError::Range("call id"))?,
        })
    }
}

pub(crate) fn customer_db(customer: CustomerId) -> Result<i64, LedgerError> {
    i64::try_from(customer.get()).map_err(|_| LedgerError::Range("customer"))
}

pub(crate) const fn pot_db(funding: Funding) -> i16 {
    // Funding codes are 1..=3.
    funding.code() as i16
}

impl Ledger {
    /// A slice of `customer`'s pot for `router`: `min(want, free / (2 x live routers), $50)`, or
    /// `BelowFloor`. Asking again with the same call id returns the first grant.
    pub async fn lease_take(&self, ask: LeaseAsk) -> Result<LeaseAnswer, LedgerError> {
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| take(conn, ask).await).await
    }

    /// Applies a return once: frees its amount (all that is left of the lease when it is the
    /// last), and closes the lease after its last return.
    pub async fn lease_return(&self, back: ReturnOf) -> Result<ReturnAnswer, LedgerError> {
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| give_back(conn, back).await).await
    }

    /// The router is alive at `now` (a heartbeat never goes back in time).
    pub async fn router_heartbeat(
        &self,
        router: RouterInstance,
        now: UnixMillis,
    ) -> Result<(), LedgerError> {
        let mut conn = self.conn().await?;
        let instance = i32::from(router.get());
        let at = millis(now)?;
        diesel::insert_into(routers::table)
            .values((routers::instance.eq(instance), routers::last_heartbeat_ms.eq(at)))
            .on_conflict(routers::instance)
            .do_update()
            .set(routers::last_heartbeat_ms.eq(greatest(
                routers::last_heartbeat_ms,
                diesel::upsert::excluded(routers::last_heartbeat_ms),
            )))
            .execute(&mut conn)
            .await?;
        Ok(())
    }

    /// A dead router's spool was replayed at `now`: the sweeper may reclaim its leases.
    pub async fn mark_spool_replayed(
        &self,
        router: RouterInstance,
        now: UnixMillis,
    ) -> Result<(), LedgerError> {
        let mut conn = self.conn().await?;
        let instance = i32::from(router.get());
        let done = diesel::update(routers::table.find(instance))
            .set(routers::spool_replayed_ms.eq(millis(now)?))
            .execute(&mut conn)
            .await?;
        if done == 0 {
            return Err(LedgerError::NotFound("router"));
        }
        Ok(())
    }

    /// What the pot can still promise now.
    pub async fn free_balance(
        &self,
        customer: CustomerId,
        funding: Funding,
        now: UnixMillis,
    ) -> Result<Units, LedgerError> {
        let mut conn = self.conn().await?;
        let row = wallets::table
            .find((customer_db(customer)?, pot_db(funding)))
            .select(WALLET_COLUMNS)
            .first::<WalletRow>(&mut conn)
            .await
            .optional()?
            .ok_or(LedgerError::NotFound("wallet"))?;
        from_db(row.free(day_of(now)?))
    }
}

async fn take(conn: &mut AsyncPgConnection, ask: LeaseAsk) -> Result<LeaseAnswer, LedgerError> {
    let customer = customer_db(ask.customer)?;
    let pot = pot_db(ask.funding);
    let router = i32::from(ask.router.get());
    let call_id = i64::try_from(ask.call_id).map_err(|_| LedgerError::Range("call id"))?;
    let today = day_of(ask.now)?;
    // The router's own row first (routers, then leases, then wallets): a sweep reclaiming this
    // router's leases holds it, so no lease is granted while it decides (Codex pass 2, 3).
    let _: Option<i32> = routers::table
        .find(router)
        .select(routers::instance)
        .for_share()
        .first(conn)
        .await
        .optional()?;
    // Then the wallet: two asks with one call id queue here, and the second sees the first.
    let wallet = lock_wallet(conn, customer, pot).await?;
    let first = leases::table
        .filter(leases::router.eq(router).and(leases::call_id.eq(call_id)))
        .select(LEASE_COLUMNS)
        .first::<LeaseRow>(conn)
        .await
        .optional()?;
    if let Some(first) = first {
        if first.customer != customer || first.pot != pot {
            return Err(LedgerError::NotYours("call id"));
        }
        return Ok(LeaseAnswer::Granted(first.into_lease()?));
    }
    let since =
        millis(ask.now)?.saturating_sub(i64::try_from(LIVE_WINDOW_MILLIS).unwrap_or(i64::MAX));
    let live: i64 = routers::table
        .filter(routers::last_heartbeat_ms.ge(since))
        .count()
        .get_result(conn)
        .await?;
    let slice = wallet.free(today).checked_div(live.max(1).saturating_mul(2)).unwrap_or(0);
    if slice < to_db(LEASE_FLOOR)? {
        return Ok(LeaseAnswer::BelowFloor);
    }
    let amount = to_db(ask.want.units())?.min(slice).min(to_db(LEASE_CEILING)?);
    if amount <= 0 {
        return Ok(LeaseAnswer::BelowFloor);
    }
    let row: LeaseRow = diesel::insert_into(leases::table)
        .values((
            leases::router.eq(router),
            leases::call_id.eq(call_id),
            leases::customer.eq(customer),
            leases::pot.eq(pot),
            leases::amount.eq(amount),
            leases::remaining.eq(amount),
            leases::granted_ms.eq(millis(ask.now)?),
            leases::lifetime_millis.eq(i32::try_from(LEASE_LIFETIME_MILLIS).unwrap_or(i32::MAX)),
        ))
        .returning(LEASE_COLUMNS)
        .get_result(conn)
        .await?;
    reserve(conn, (customer, pot), &wallet, today, amount).await?;
    debug_assert!(row.amount == amount && row.remaining == amount);
    Ok(LeaseAnswer::Granted(row.into_lease()?))
}

/// Adds `amount` to what the wallet has leased, starting the ceiling's day afresh when needed.
async fn reserve(
    conn: &mut AsyncPgConnection,
    key: (i64, i16),
    wallet: &WalletRow,
    today: i32,
    amount: i64,
) -> Result<(), LedgerError> {
    let leased = wallet.leased.checked_add(amount).ok_or(LedgerError::Range("leased"))?;
    let (day, used) = wallet.day_and_used(today);
    diesel::update(wallets::table.find(key))
        .set((
            wallets::leased.eq(leased),
            wallets::ceiling_used.eq(used),
            wallets::ceiling_day.eq(day),
        ))
        .execute(conn)
        .await?;
    Ok(())
}

async fn give_back(
    conn: &mut AsyncPgConnection,
    back: ReturnOf,
) -> Result<ReturnAnswer, LedgerError> {
    let token = i64::try_from(back.token).map_err(|_| LedgerError::Range("token"))?;
    let router = i32::from(back.router.get());
    let seq = i64::try_from(back.seq).map_err(|_| LedgerError::Range("seq"))?;
    // Stored as the same 64 bits: the epoch is an identity, never a number to compare.
    let epoch = i64::from_ne_bytes(back.epoch.to_ne_bytes());
    // The lease first, then the wallet: the order every operation takes.
    let lease = leases::table
        .find(token)
        .select(LEASE_COLUMNS)
        .for_update()
        .first::<LeaseRow>(conn)
        .await
        .optional()?
        .ok_or(LedgerError::NotFound("lease"))?;
    if lease.router != router || lease.customer != customer_db(back.customer)? {
        return Err(LedgerError::NotYours("lease"));
    }
    let asked = to_db(back.amount.units())?;
    let freed = if back.last { lease.remaining } else { asked.min(lease.remaining) };
    let inserted = diesel::insert_into(lease_returns::table)
        .values((
            lease_returns::router.eq(router),
            lease_returns::epoch.eq(epoch),
            lease_returns::seq.eq(seq),
            lease_returns::lease_id.eq(token),
            lease_returns::amount.eq(asked),
            lease_returns::freed.eq(freed),
            lease_returns::last.eq(back.last),
            lease_returns::at_ms.eq(millis(back.at)?),
        ))
        .on_conflict_do_nothing()
        .execute(conn)
        .await?;
    if inserted == 0 {
        return Ok(ReturnAnswer::Duplicate);
    }
    let wallet = lock_wallet(conn, lease.customer, lease.pot).await?;
    diesel::update(leases::table.find(token))
        .set((
            leases::remaining
                .eq(lease.remaining.checked_sub(freed).ok_or(LedgerError::Range("remaining"))?),
            leases::returned
                .eq(lease.returned.checked_add(freed).ok_or(LedgerError::Range("returned"))?),
            leases::closed.eq(leases::closed.or(back.last.into_sql::<diesel::sql_types::Bool>())),
        ))
        .execute(conn)
        .await?;
    let leased = wallet.leased.checked_sub(freed).ok_or(LedgerError::Range("leased"))?;
    diesel::update(wallets::table.find((lease.customer, lease.pot)))
        .set(wallets::leased.eq(leased))
        .execute(conn)
        .await?;
    Ok(ReturnAnswer::Freed(from_db(freed)?))
}

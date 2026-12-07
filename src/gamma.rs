//! Gamma (ADR 0030): the hotkey is the account. Control reads `GammaSpent[netuid, service, *]` at a
//! finalized block and posts the running totals here, a page at a time; each total's growth since
//! the last one credited becomes a `gamma` deposit to the hotkey's prepaid customer, created on its
//! first spend. Routers read balances and progress and record `btauth/1` nonces.
//!
//! Exactly once: a page is one transaction that locks the service's progress row first (so two
//! crediters take turns), refuses a block or subnet counter that goes back, and locks each mark
//! before reading it. A repeated page credits nothing: its totals equal the marks.

use diesel::data_types::PgNumeric;
use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_types::ids::{Block, CustomerId, Hotkey, Netuid, UnixMillis};
use sn46_types::money::Funding;

use crate::account::{Billing, Deposit, DepositKind, Label, NewCustomer, create, deposit};
use crate::lease::{customer_db, millis, pot_db};
use crate::schema::ledger::{
    btauth_nonces, deposits, gamma_marks, gamma_progress, hotkeys, wallets,
};
use crate::{Ledger, LedgerError};

/// Most totals in one page: a page is one transaction, and fits the account API's body limit.
pub const GAMMA_PAGE_MAX: usize = 200;
/// Ledger units (10^-10 USD) per 10^-9 gamma: 1 gamma = 1 USD.
pub const UNITS_PER_NANO_GAMMA: i64 = 10;

/// One page of a scan: running totals of `GammaSpent[netuid, service, hotkey]` at `block`, read
/// under the subnet's `RegisteredSubnetCounter`. The scan's `last` page also records progress
/// (an empty scan is one empty last page, so a quiet chain still shows crediting is alive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GammaPage {
    pub netuid: Netuid,
    pub service: Hotkey,
    pub counter: u64,
    pub block: Block,
    /// Each hotkey at most once, in 10^-9 gamma.
    pub totals: Vec<(Hotkey, u64)>,
    pub last: bool,
    pub at: UnixMillis,
}

/// What a page credited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GammaCredited {
    /// Hotkeys whose total grew.
    pub hotkeys: u32,
    /// Units deposited, all hotkeys together.
    pub units: i64,
}

/// A hotkey's account as the balance endpoint shows it, in units. Zeros for an unknown hotkey.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GammaBalance {
    /// Every deposit to the account's cash pot, gamma or not.
    pub credited: i64,
    /// What settled requests took, net of refunds: credited minus cash.
    pub used: i64,
    /// Cash minus direct holds: as of the last settled request.
    pub remaining: i64,
}

fn netuid_db(n: Netuid) -> i32 {
    i32::from(n.get())
}

fn big(value: u64, what: &'static str) -> Result<i64, LedgerError> {
    i64::try_from(value).map_err(|_| LedgerError::Range(what))
}

/// The deposit reference of one credited total: unique per (netuid, counter, service, hotkey,
/// total), 128 bytes at most (the service as the first 8 bytes of its key in hex).
fn reference(page: &GammaPage, hotkey: &Hotkey, total: u64) -> String {
    let service: String =
        page.service.public_key().iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("gamma:{}:{}:{service}:{hotkey}:{total}", page.netuid.get(), page.counter)
}

impl Ledger {
    /// Credits one page of a scan (module docs). Refused whole, changing nothing, when it is
    /// malformed or goes back in block or counter.
    pub async fn credit_gamma(&self, page: &GammaPage) -> Result<GammaCredited, LedgerError> {
        if page.totals.len() > GAMMA_PAGE_MAX {
            return Err(LedgerError::Range("gamma page"));
        }
        let mut seen = std::collections::BTreeSet::new();
        if !page.totals.iter().all(|(hotkey, _)| seen.insert(*hotkey)) {
            return Err(LedgerError::Range("gamma page repeats a hotkey"));
        }
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| credit_page(conn, page).await).await
    }

    /// The customer a hotkey's spends created, if any.
    pub async fn customer_by_hotkey(
        &self,
        hotkey: &Hotkey,
    ) -> Result<Option<CustomerId>, LedgerError> {
        let mut conn = self.conn().await?;
        let found: Option<i64> = hotkeys::table
            .find(hotkey.to_string())
            .select(hotkeys::customer)
            .first(&mut conn)
            .await
            .optional()?;
        found
            .map(|c| u64::try_from(c).map(CustomerId::new))
            .transpose()
            .map_err(|_| LedgerError::Range("customer"))
    }

    /// A hotkey's balance (module docs); zeros for an unknown hotkey.
    pub async fn gamma_balance(&self, hotkey: &Hotkey) -> Result<GammaBalance, LedgerError> {
        let Some(customer) = self.customer_by_hotkey(hotkey).await? else {
            return Ok(GammaBalance::default());
        };
        let (customer, pot) = (customer_db(customer)?, pot_db(Funding::Cash));
        let mut conn = self.conn().await?;
        // One snapshot: a credit committing between the two reads must not mix their states.
        let (credited, wallet) = conn
            .build_transaction()
            .repeatable_read()
            .read_only()
            .run(async |conn| {
                let credited: Option<PgNumeric> = deposits::table
                    .filter(deposits::customer.eq(customer).and(deposits::pot.eq(pot)))
                    .select(diesel::dsl::sum(deposits::amount))
                    .first(conn)
                    .await?;
                let wallet: Option<(i64, i64)> = wallets::table
                    .find((customer, pot))
                    .select((wallets::cash, wallets::held_direct))
                    .first(conn)
                    .await
                    .optional()?;
                Ok::<_, LedgerError>((credited, wallet))
            })
            .await?;
        let credited = crate::reconcile::numeric(credited)?;
        let (cash, held) = wallet.unwrap_or((0, 0));
        Ok(GammaBalance {
            credited,
            used: credited.saturating_sub(cash).max(0),
            remaining: cash.saturating_sub(held).max(0),
        })
    }

    /// When crediting last completed a scan for `service`, if ever.
    pub async fn gamma_scanned_ms(
        &self,
        netuid: Netuid,
        service: &Hotkey,
    ) -> Result<Option<i64>, LedgerError> {
        let mut conn = self.conn().await?;
        Ok(gamma_progress::table
            .find((netuid_db(netuid), service.to_string()))
            .select(gamma_progress::scanned_ms)
            .first(&mut conn)
            .await
            .optional()?)
    }

    /// Records a `btauth/1` nonce of `hotkey`: `true` the first time, `false` for a replay.
    pub async fn seen_nonce(
        &self,
        hotkey: &Hotkey,
        nonce: u64,
        now: UnixMillis,
    ) -> Result<bool, LedgerError> {
        let mut conn = self.conn().await?;
        let added = diesel::insert_into(btauth_nonces::table)
            .values((
                btauth_nonces::hotkey.eq(hotkey.to_string()),
                btauth_nonces::nonce.eq(big(nonce, "nonce")?),
                btauth_nonces::seen_ms.eq(millis(now)?),
            ))
            .on_conflict_do_nothing()
            .execute(&mut conn)
            .await?;
        Ok(added == 1)
    }

    /// Forgets nonces recorded before `before`: older ones are refused as stale anyway.
    pub async fn prune_nonces(&self, before: UnixMillis) -> Result<usize, LedgerError> {
        let mut conn = self.conn().await?;
        Ok(diesel::delete(btauth_nonces::table.filter(btauth_nonces::seen_ms.lt(millis(before)?)))
            .execute(&mut conn)
            .await?)
    }
}

async fn credit_page(
    conn: &mut AsyncPgConnection,
    page: &GammaPage,
) -> Result<GammaCredited, LedgerError> {
    let (netuid, service) = (netuid_db(page.netuid), page.service.to_string());
    let (counter, block) = (big(page.counter, "counter")?, big(page.block.get(), "block")?);
    // The progress row first and locked: concurrent crediters of one service take turns.
    diesel::insert_into(gamma_progress::table)
        .values((
            gamma_progress::netuid.eq(netuid),
            gamma_progress::service.eq(&service),
            gamma_progress::subnet_counter.eq(counter),
            gamma_progress::scanned_block.eq(0_i64),
            gamma_progress::scanned_ms.eq(0_i64),
        ))
        .on_conflict_do_nothing()
        .execute(conn)
        .await?;
    let (was_counter, was_block): (i64, i64) = gamma_progress::table
        .find((netuid, &service))
        .select((gamma_progress::subnet_counter, gamma_progress::scanned_block))
        .for_update()
        .first(conn)
        .await?;
    if counter < was_counter || block < was_block {
        return Err(LedgerError::Range("gamma scan behind the last one"));
    }
    // The growth and its customer first, then the deposits in customer order: a deposit locks the
    // wallet until the page commits, and settlements lock wallets in that order too.
    let mut due = Vec::with_capacity(page.totals.len());
    for (hotkey, total) in &page.totals {
        let grown = growth(conn, page, hotkey, *total).await?;
        if grown > 0 {
            let customer = account_of(conn, &hotkey.to_string(), page.at).await?;
            due.push(Due { customer, hotkey, total: *total, grown });
        }
    }
    due.sort_unstable_by_key(|d| d.customer.get());
    let mut credited = GammaCredited::default();
    for d in &due {
        let units = credit_one(conn, page, d).await?;
        credited.hotkeys = credited.hotkeys.saturating_add(1);
        credited.units = credited.units.checked_add(units).ok_or(LedgerError::Range("sum"))?;
    }
    if page.last {
        diesel::update(gamma_progress::table.find((netuid, &service)))
            .set((
                gamma_progress::subnet_counter.eq(counter),
                gamma_progress::scanned_block.eq(block),
                gamma_progress::scanned_ms.eq(millis(page.at)?),
            ))
            .execute(conn)
            .await?;
    }
    Ok(credited)
}

/// How far one hotkey's total grew past its mark (locked until the page commits): 0 when not.
async fn growth(
    conn: &mut AsyncPgConnection,
    page: &GammaPage,
    hotkey: &Hotkey,
    total: u64,
) -> Result<i64, LedgerError> {
    let (netuid, service, key) =
        (netuid_db(page.netuid), page.service.to_string(), hotkey.to_string());
    let (counter, total_db) = (big(page.counter, "counter")?, big(total, "total")?);
    let mark: Option<(i64, i64)> = gamma_marks::table
        .find((netuid, &service, &key))
        .select((gamma_marks::subnet_counter, gamma_marks::total))
        .for_update()
        .first(conn)
        .await
        .optional()?;
    let before = match mark {
        // Dissolved and registered again: every total started from zero.
        Some((was, _)) if was < counter => 0,
        Some((was, _)) if was > counter => {
            return Err(LedgerError::Range("gamma counter went back"));
        }
        Some((_, before)) => before,
        None => 0,
    };
    let grown = total_db.checked_sub(before).ok_or(LedgerError::Range("gamma"))?;
    if grown < 0 {
        return Err(LedgerError::Range("gamma total went down"));
    }
    Ok(grown)
}

/// One hotkey of a page whose total grew, with the customer it credits.
#[derive(Clone, Copy)]
struct Due<'p> {
    customer: CustomerId,
    hotkey: &'p Hotkey,
    total: u64,
    grown: i64,
}

/// Deposits one hotkey's growth to its customer and moves its mark; the units deposited.
async fn credit_one(
    conn: &mut AsyncPgConnection,
    page: &GammaPage,
    due: &Due<'_>,
) -> Result<i64, LedgerError> {
    let Due { customer, hotkey, total, grown } = *due;
    let (netuid, service, key) =
        (netuid_db(page.netuid), page.service.to_string(), hotkey.to_string());
    let (counter, total_db) = (big(page.counter, "counter")?, big(total, "total")?);
    let units = grown.checked_mul(UNITS_PER_NANO_GAMMA).ok_or(LedgerError::Range("gamma"))?;
    let d = Deposit {
        customer,
        kind: DepositKind::Gamma,
        amount: units,
        reference: reference(page, hotkey, total),
        at: page.at,
    };
    deposit(conn, &d).await?;
    diesel::insert_into(gamma_marks::table)
        .values((
            gamma_marks::netuid.eq(netuid),
            gamma_marks::service.eq(&service),
            gamma_marks::hotkey.eq(&key),
            gamma_marks::subnet_counter.eq(counter),
            gamma_marks::total.eq(total_db),
            gamma_marks::block.eq(big(page.block.get(), "block")?),
        ))
        .on_conflict((gamma_marks::netuid, gamma_marks::service, gamma_marks::hotkey))
        .do_update()
        .set((
            gamma_marks::subnet_counter.eq(counter),
            gamma_marks::total.eq(total_db),
            gamma_marks::block.eq(big(page.block.get(), "block")?),
        ))
        .execute(conn)
        .await?;
    Ok(units)
}

/// The hotkey's customer, created (prepaid, no label) on its first credited spend.
async fn account_of(
    conn: &mut AsyncPgConnection,
    hotkey: &str,
    at: UnixMillis,
) -> Result<CustomerId, LedgerError> {
    let found: Option<i64> =
        hotkeys::table.find(hotkey).select(hotkeys::customer).first(conn).await.optional()?;
    if let Some(customer) = found {
        return u64::try_from(customer)
            .map(CustomerId::new)
            .map_err(|_| LedgerError::Range("customer"));
    }
    let new = NewCustomer {
        billing: Billing::Prepaid,
        label: Label::Unlabelled,
        ceiling_per_day: None,
        now: at,
    };
    let (customer, _) = create(conn, new).await?;
    diesel::insert_into(hotkeys::table)
        .values((
            hotkeys::hotkey.eq(hotkey),
            hotkeys::customer.eq(customer_db(customer)?),
            hotkeys::created_ms.eq(millis(at)?),
        ))
        .execute(conn)
        .await?;
    Ok(customer)
}

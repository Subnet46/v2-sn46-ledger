//! Nightly reconciliation (PRD P2, GRILL Q3): every wallet recomputed from its journal, every
//! miner's earnings from the settlements and the epoch payouts. Any difference is an alert; the
//! ledger never corrects itself.

use std::collections::BTreeMap;

use diesel::data_types::PgNumeric;
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use sn46_log::events::LedgerEvent;
use sn46_types::ids::CustomerId;

use crate::schema::ledger::{deposits, direct_holds, leases, refunds, settlements, wallets};
use crate::schema::validator::epoch_payouts;
use crate::{Ledger, LedgerError};

/// One wallet whose stored numbers differ from its journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mismatch {
    pub customer: i64,
    pub pot: i16,
    pub what: &'static str,
    pub stored: i64,
    pub computed: i64,
}

/// What a reconciliation found, with the events to log.
#[derive(Debug, Default)]
pub struct Reconciled {
    pub wallets: u32,
    pub mismatches: Vec<Mismatch>,
    /// Miners (by hotkey) credited or written off more than their settlements owe them.
    pub miners_overpaid: Vec<[u8; 32]>,
    pub events: Vec<LedgerEvent>,
}

impl Reconciled {
    pub fn clean(&self) -> bool {
        self.mismatches.is_empty() && self.miners_overpaid.is_empty()
    }
}

/// A SUM of BIGINTs (NUMERIC in Postgres) back as i64: base-10,000 digits, the first at
/// 10,000^weight, no fraction for a sum of integers.
pub(crate) fn numeric(sum: Option<PgNumeric>) -> Result<i64, LedgerError> {
    let range = || LedgerError::Range("sum");
    let Some(sum) = sum else { return Ok(0) };
    let (negative, weight, digits) = match sum {
        PgNumeric::Positive { weight, digits, .. } => (false, weight, digits),
        PgNumeric::Negative { weight, digits, .. } => (true, weight, digits),
        PgNumeric::NaN => return Err(range()),
    };
    let mut value: i64 = 0;
    for (i, d) in digits.iter().enumerate() {
        let power = i64::from(weight)
            .checked_sub(i64::try_from(i).map_err(|_| range())?)
            .ok_or_else(range)?;
        if power < 0 {
            break;
        }
        let place =
            10_000i64.checked_pow(u32::try_from(power).map_err(|_| range())?).ok_or_else(range)?;
        value = value
            .checked_add(i64::from(*d).checked_mul(place).ok_or_else(range)?)
            .ok_or_else(range)?;
    }
    if negative { value.checked_neg().ok_or_else(range) } else { Ok(value) }
}

type Sums = BTreeMap<(i64, i16), i64>;
/// customer, pot, cash, leased, held directly, ceiling per day, ceiling used, ceiling day.
type StoredWallet = (i64, i16, i64, i64, i64, Option<i64>, i64, i32);
/// What settlements collected per wallet and ceiling day.
type DaySums = BTreeMap<(i64, i16, i32), i64>;

/// Per wallet and day, what was collected less what was refunded: an invoiced pot's usage on its
/// ceiling's day must equal it (Codex pass 3, 7; ADR 0025 addendum).
async fn day_sums(conn: &mut diesel_async::AsyncPgConnection) -> Result<DaySums, LedgerError> {
    let mut sums: DaySums = settlements::table
        .group_by((settlements::customer, settlements::pot, settlements::charged_day))
        .select((
            settlements::customer,
            settlements::pot,
            settlements::charged_day,
            diesel::dsl::sum(settlements::collected),
        ))
        .load::<(i64, i16, i32, Option<PgNumeric>)>(conn)
        .await?
        .into_iter()
        .map(|(c, p, d, s)| Ok(((c, p, d), numeric(s)?)))
        .collect::<Result<_, LedgerError>>()?;
    let refunded: Vec<(i64, i16, i32, Option<PgNumeric>)> = refunds::table
        .group_by((refunds::customer, refunds::pot, refunds::charged_day))
        .select((
            refunds::customer,
            refunds::pot,
            refunds::charged_day,
            diesel::dsl::sum(refunds::amount),
        ))
        .load(conn)
        .await?;
    for (c, p, d, s) in refunded {
        let entry = sums.entry((c, p, d)).or_insert(0);
        *entry = entry.saturating_sub(numeric(s)?);
    }
    Ok(sums)
}

async fn stored_wallets(
    conn: &mut diesel_async::AsyncPgConnection,
) -> Result<Vec<StoredWallet>, LedgerError> {
    Ok(wallets::table
        .select((
            wallets::customer,
            wallets::pot,
            wallets::cash,
            wallets::leased,
            wallets::held_direct,
            wallets::ceiling_per_day,
            wallets::ceiling_used,
            wallets::ceiling_day,
        ))
        .load(conn)
        .await?)
}

/// Per wallet: deposited, collected by settlements less refunded, left on open leases, held
/// directly.
async fn journal_sums(
    conn: &mut diesel_async::AsyncPgConnection,
) -> Result<[Sums; 4], LedgerError> {
    let sum = |rows: Vec<(i64, i16, Option<PgNumeric>)>| -> Result<Sums, LedgerError> {
        rows.into_iter().map(|(c, p, s)| Ok(((c, p), numeric(s)?))).collect()
    };
    let deposited = sum(deposits::table
        .group_by((deposits::customer, deposits::pot))
        .select((deposits::customer, deposits::pot, diesel::dsl::sum(deposits::amount)))
        .load(conn)
        .await?)?;
    let mut collected = sum(settlements::table
        .group_by((settlements::customer, settlements::pot))
        .select((settlements::customer, settlements::pot, diesel::dsl::sum(settlements::collected)))
        .load(conn)
        .await?)?;
    let refunded = sum(refunds::table
        .group_by((refunds::customer, refunds::pot))
        .select((refunds::customer, refunds::pot, diesel::dsl::sum(refunds::amount)))
        .load(conn)
        .await?)?;
    for (key, back) in refunded {
        let entry = collected.entry(key).or_insert(0);
        *entry = entry.saturating_sub(back);
    }
    let leased = sum(leases::table
        .group_by((leases::customer, leases::pot))
        .select((leases::customer, leases::pot, diesel::dsl::sum(leases::remaining)))
        .load(conn)
        .await?)?;
    let held = sum(direct_holds::table
        .group_by((direct_holds::customer, direct_holds::pot))
        .select((direct_holds::customer, direct_holds::pot, diesel::dsl::sum(direct_holds::amount)))
        .load(conn)
        .await?)?;
    Ok([deposited, collected, leased, held])
}

impl Ledger {
    /// Recomputes every wallet: cash (for a pot without a ceiling) from deposits less what was
    /// collected, leased from its open leases, held from its direct holds; and checks that no
    /// miner was paid more than it is owed.
    pub async fn reconcile(&self) -> Result<Reconciled, LedgerError> {
        let mut conn = self.conn().await?;
        // Every read in one snapshot: a deposit or settlement committing meanwhile must not make
        // a correct wallet look wrong (Codex 8).
        let (sums, stored, overpaid) = conn
            .build_transaction()
            .repeatable_read()
            .read_only()
            .run(async |conn| {
                let sums = journal_sums(conn).await?;
                let days = day_sums(conn).await?;
                let stored = stored_wallets(conn).await?;
                let overpaid = miners_overpaid(conn).await?;
                Ok::<_, LedgerError>(((sums, days), stored, overpaid))
            })
            .await?;
        let ([deposited, collected, leased, held], days) = sums;
        let mut out = Reconciled {
            wallets: u32::try_from(stored.len()).unwrap_or(u32::MAX),
            miners_overpaid: overpaid,
            ..Reconciled::default()
        };
        for (customer, pot, cash, leased_now, held_now, ceiling, used, day) in stored {
            let key = (customer, pot);
            let get = |m: &Sums| m.get(&key).copied().unwrap_or(0);
            let mut check = |what, stored, computed| {
                if stored != computed {
                    out.mismatches.push(Mismatch { customer, pot, what, stored, computed });
                }
            };
            match ceiling {
                None => check("cash", cash, get(&deposited).saturating_sub(get(&collected))),
                Some(_) => check(
                    "ceiling_used",
                    used,
                    days.get(&(customer, pot, day)).copied().unwrap_or(0),
                ),
            }
            check("leased", leased_now, get(&leased));
            check("held", held_now, get(&held));
        }
        for m in &out.mismatches {
            let customer = CustomerId::new(u64::try_from(m.customer).unwrap_or(0));
            let as_u64 = |v: i64| u64::try_from(v).unwrap_or(0);
            out.events.push(LedgerEvent::ReconcileMismatch {
                customer,
                stored: as_u64(m.stored),
                computed: as_u64(m.computed),
            });
        }
        Ok(out)
    }
}

/// Miners paid past their settlements, by hotkey: a miner keeps its hotkey across a UID change,
/// and a reused UID is another miner (Codex pass 2, 4).
async fn miners_overpaid(
    conn: &mut diesel_async::AsyncPgConnection,
) -> Result<Vec<[u8; 32]>, LedgerError> {
    let owed: BTreeMap<Vec<u8>, i64> = settlements::table
        .filter(settlements::payee_hotkey.is_not_null())
        .group_by(settlements::payee_hotkey)
        .select((settlements::payee_hotkey, diesel::dsl::sum(settlements::owed)))
        .load::<(Option<Vec<u8>>, Option<PgNumeric>)>(conn)
        .await?
        .into_iter()
        .filter_map(|(hotkey, s)| Some((hotkey?, numeric(s).ok()?)))
        .collect();
    // Each validator pays from the same settlements, so each is checked on its own: one paying
    // past them overpays, however the others did.
    let paid: Vec<(Vec<u8>, Option<PgNumeric>, Option<PgNumeric>)> = epoch_payouts::table
        .group_by((epoch_payouts::validator, epoch_payouts::hotkey))
        .select((
            epoch_payouts::hotkey,
            diesel::dsl::sum(epoch_payouts::credited),
            diesel::dsl::sum(epoch_payouts::dust_written_off),
        ))
        .load(conn)
        .await?;
    let mut over = Vec::new();
    for (hotkey, credited, dust) in paid {
        let out = numeric(credited)?.saturating_add(numeric(dust)?);
        if out > owed.get(&hotkey).copied().unwrap_or(0) {
            over.push(
                <[u8; 32]>::try_from(hotkey.as_slice())
                    .map_err(|_| LedgerError::Range("hotkey"))?,
            );
        }
    }
    // One entry for a hotkey two validators overpaid.
    over.sort_unstable();
    over.dedup();
    Ok(over)
}

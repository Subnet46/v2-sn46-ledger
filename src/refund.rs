//! Unended refunds (ADR 0025 addendum). A router writes a settlement durably, then the access line,
//! then the answer's end; one killed between the first two leaves a charge for a customer whose
//! stream was cut. At boot it finds its last charges here, keeps those without an access line, and
//! refunds them: the customer's charge goes back to the wallet, the settlement row and the miner's
//! owed stay as they are (the refund is ours, ADR 0007). Once per (request, attempt).

use std::collections::{BTreeMap, BTreeSet};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_types::ids::{AttemptNo, CustomerId, RequestId, RouterInstance, UnixMillis};
use sn46_types::units::{Charge, Units};

use crate::lease::{lock_wallet, millis};
use crate::schema::ledger::{refunds, settlements, wallets};
use crate::{Ledger, LedgerError, from_db};

/// Most charges read back or refunded in one call.
pub const REFUNDS_MAX: usize = 100_000;

/// One of a router's recent customer charges not yet refunded, newest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecentCharge {
    pub request: RequestId,
    pub attempt: AttemptNo,
    pub collected: Units,
    pub at: UnixMillis,
}

/// A refund this call made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refunded {
    pub request: RequestId,
    pub attempt: AttemptNo,
    pub customer: CustomerId,
    pub amount: Charge,
}

/// request, attempt, customer, pot, collected, charged day, settled at.
type ChargeRow = (Vec<u8>, i16, i64, i16, i64, i32, i64);

fn request_of(bytes: &[u8]) -> Result<RequestId, LedgerError> {
    <[u8; 16]>::try_from(bytes)
        .map(RequestId::from_bytes)
        .map_err(|_| LedgerError::Range("request"))
}

fn attempt_of(attempt: i16) -> Result<AttemptNo, LedgerError> {
    u8::try_from(attempt).ok().and_then(AttemptNo::from_wire).ok_or(LedgerError::Range("attempt"))
}

impl Ledger {
    /// `router`'s customer charges (collected, not a hedge's loser, not refunded) settled within
    /// `tail_ms` of its latest one, newest first, at most `limit`.
    pub async fn recent_charges(
        &self,
        router: RouterInstance,
        tail_ms: u64,
        limit: usize,
    ) -> Result<Vec<RecentCharge>, LedgerError> {
        if limit > REFUNDS_MAX {
            return Err(LedgerError::Range("limit"));
        }
        let router = i32::from(router.get());
        let mut conn = self.conn().await?;
        let last: Option<i64> = settlements::table
            .filter(settlements::router.eq(router))
            .select(diesel::dsl::max(settlements::at_ms))
            .first(&mut conn)
            .await?;
        let Some(last) = last else { return Ok(Vec::new()) };
        let tail = i64::try_from(tail_ms).map_err(|_| LedgerError::Range("tail"))?;
        let refunded = refunds::table
            .filter(refunds::router.eq(router))
            .select((refunds::request, refunds::attempt));
        let rows: Vec<(Vec<u8>, i16, i64, i64)> = settlements::table
            .filter(settlements::router.eq(router))
            .filter(settlements::at_ms.ge(last.saturating_sub(tail)))
            .filter(settlements::collected.gt(0))
            .filter(settlements::hedge_loser.eq(false))
            .filter(diesel::dsl::not(diesel::dsl::exists(
                refunded
                    .filter(refunds::request.eq(settlements::request))
                    .filter(refunds::attempt.eq(settlements::attempt)),
            )))
            .order((settlements::at_ms.desc(), settlements::ledger_seq.desc()))
            .limit(i64::try_from(limit).map_err(|_| LedgerError::Range("limit"))?)
            .select((
                settlements::request,
                settlements::attempt,
                settlements::collected,
                settlements::at_ms,
            ))
            .load(&mut conn)
            .await?;
        rows.into_iter()
            .map(|(request, attempt, collected, at)| {
                Ok(RecentCharge {
                    request: request_of(&request)?,
                    attempt: attempt_of(attempt)?,
                    collected: from_db(collected)?,
                    at: UnixMillis::new(u64::try_from(at).map_err(|_| LedgerError::Range("at"))?),
                })
            })
            .collect()
    }

    /// Refunds the customer charge of each of `router`'s settled `attempts`, once: attempts of
    /// another router, uncollected or already refunded are left alone. Returns what this call
    /// refunded.
    pub async fn refund_unended(
        &self,
        router: RouterInstance,
        attempts: &[(RequestId, AttemptNo)],
        now: UnixMillis,
    ) -> Result<Vec<Refunded>, LedgerError> {
        if attempts.len() > REFUNDS_MAX {
            return Err(LedgerError::Range("attempts"));
        }
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| refund(conn, router, attempts, now).await).await
    }
}

/// The settled, collected charges of `router` among `attempts`.
async fn charges_of(
    conn: &mut AsyncPgConnection,
    router: i32,
    attempts: &[(RequestId, AttemptNo)],
) -> Result<Vec<ChargeRow>, LedgerError> {
    let wanted: BTreeSet<(Vec<u8>, i16)> =
        attempts.iter().map(|(r, a)| (r.to_bytes().to_vec(), i16::from(a.get()))).collect();
    let requests: Vec<Vec<u8>> = wanted.iter().map(|(r, _)| r.clone()).collect();
    let rows: Vec<ChargeRow> = settlements::table
        .filter(settlements::request.eq_any(&requests))
        .filter(settlements::router.eq(router))
        .filter(settlements::collected.gt(0))
        .select((
            settlements::request,
            settlements::attempt,
            settlements::customer,
            settlements::pot,
            settlements::collected,
            settlements::charged_day,
            settlements::at_ms,
        ))
        .load(conn)
        .await?;
    Ok(rows.into_iter().filter(|r| wanted.contains(&(r.0.clone(), r.1))).collect())
}

async fn refund(
    conn: &mut AsyncPgConnection,
    router: RouterInstance,
    attempts: &[(RequestId, AttemptNo)],
    now: UnixMillis,
) -> Result<Vec<Refunded>, LedgerError> {
    let router = i32::from(router.get());
    let rows = charges_of(conn, router, attempts).await?;
    // Wallets locked in key order, as every settling transaction does.
    let keys: BTreeSet<(i64, i16)> = rows.iter().map(|r| (r.2, r.3)).collect();
    let mut pockets = BTreeMap::new();
    for (customer, pot) in keys {
        pockets.insert((customer, pot), lock_wallet(conn, customer, pot).await?);
    }
    let at = millis(now)?;
    let mut out = Vec::new();
    for (request, attempt, customer, pot, amount, day, settled) in rows {
        let inserted = diesel::insert_into(refunds::table)
            .values((
                refunds::request.eq(&request),
                refunds::attempt.eq(attempt),
                refunds::router.eq(router),
                refunds::customer.eq(customer),
                refunds::pot.eq(pot),
                refunds::amount.eq(amount),
                refunds::charged_day.eq(day),
                refunds::settled_ms.eq(settled),
                refunds::at_ms.eq(at),
            ))
            .on_conflict_do_nothing()
            .execute(conn)
            .await?;
        if inserted == 0 {
            continue;
        }
        let wallet = pockets.get_mut(&(customer, pot)).ok_or(LedgerError::NotFound("wallet"))?;
        match wallet.ceiling_per_day {
            None => {
                wallet.cash = wallet.cash.checked_add(amount).ok_or(LedgerError::Range("cash"))?;
            }
            // A past day's ceiling is spent and gone; only the day still counting gets it back.
            Some(_) if wallet.ceiling_day == day => {
                wallet.ceiling_used = wallet.ceiling_used.saturating_sub(amount).max(0);
            }
            Some(_) => {}
        }
        out.push(Refunded {
            request: request_of(&request)?,
            attempt: attempt_of(attempt)?,
            customer: CustomerId::new(
                u64::try_from(customer).map_err(|_| LedgerError::Range("customer"))?,
            ),
            amount: Charge::new(from_db(amount)?),
        });
    }
    for ((customer, pot), w) in &pockets {
        diesel::update(wallets::table.find((customer, pot)))
            .set((wallets::cash.eq(w.cash), wallets::ceiling_used.eq(w.ceiling_used)))
            .execute(conn)
            .await?;
    }
    Ok(out)
}

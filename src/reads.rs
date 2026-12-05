//! The account API's lists for sn46-web: a customer's keys, its requests one by one, and its credit
//! history. Each read is bounded by a named limit and pages newest first.

use aws_lc_rs::digest::{SHA256, digest};
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use sn46_types::ids::{CustomerId, KeyId, Provider, RequestId};
use sn46_types::outcome::Served;
use sn46_types::record::{Body, SpoolRecord};
use sn46_types::units::Tokens;

use crate::lease::customer_db;
use crate::schema::ledger::{customers, deposits, keys, refunds, settlements};
use crate::{Ledger, LedgerError};

/// Most keys one list returns.
pub const KEYS_LIST_MAX: i64 = 1_000;
/// Most requests one page returns.
pub const REQUESTS_PAGE_MAX: u32 = 200;
/// Most credit entries one page returns.
pub const CREDITS_PAGE_MAX: u32 = 200;
/// Hex characters of a key's fingerprint.
const FINGERPRINT_HEX: usize = 12;

/// One key as the site lists it: never the secret, never its hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyView {
    pub key: KeyId,
    pub created_ms: i64,
    pub revoked_ms: Option<i64>,
    /// The first 12 hex characters of SHA-256 over the key's SHA-256: the site, which holds the
    /// secret, finds the key by it; nothing about the secret or its stored hash can be read back.
    pub fingerprint: String,
}

/// Where a page of requests starts: the last row of the page before (newest first).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestCursor {
    pub at_ms: i64,
    pub ledger_seq: i64,
}

/// One settled attempt of a customer's request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestView {
    pub cursor: RequestCursor,
    pub request: RequestId,
    pub attempt: i16,
    pub key: KeyId,
    pub provider: Option<Provider>,
    /// The counts the charge was computed from.
    pub tokens: Tokens,
    pub status: &'static str,
    pub charged: i64,
    /// Given back because the answer's end never reached the customer (ADR 0025 addendum).
    pub refunded: i64,
}

/// One deposit of a customer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreditView {
    pub id: i64,
    pub kind: String,
    pub pot: i16,
    pub amount: i64,
    pub reference: String,
    pub at_ms: i64,
}

/// The fingerprint of a stored key hash (see [`KeyView::fingerprint`]).
pub fn fingerprint(key_hash: &[u8]) -> String {
    let twice = digest(&SHA256, key_hash);
    let hex: String = twice.as_ref().iter().map(|b| format!("{b:02x}")).collect();
    debug_assert!(hex.len() >= FINGERPRINT_HEX, "a SHA-256 has 64 hex characters");
    hex.get(..FINGERPRINT_HEX).unwrap_or_default().to_string()
}

fn status(served: &Served) -> &'static str {
    match served {
        Served::Completed { .. } | Served::CompletedUncounted { .. } => "completed",
        Served::Cancelled { .. } => "cancelled",
        Served::Interrupted { .. } => "interrupted",
    }
}

type SettledRow = (i64, i64, Vec<u8>, i16, i64, i16, Vec<u8>);

fn request_view(row: SettledRow) -> Result<RequestView, LedgerError> {
    let (ledger_seq, at_ms, request, attempt, charged, provider, record) = row;
    let Ok(SpoolRecord { body: Body::Settle(record), .. }) = SpoolRecord::from_bytes(&record)
    else {
        return Err(LedgerError::Range("stored settlement record"));
    };
    let f = record.fields();
    let request: [u8; 16] =
        request.try_into().map_err(|_| LedgerError::Range("stored request id"))?;
    debug_assert!(f.request == RequestId::from_bytes(request), "the row is its record's");
    Ok(RequestView {
        cursor: RequestCursor { at_ms, ledger_seq },
        request: RequestId::from_bytes(request),
        attempt,
        key: f.caller.key,
        provider: u8::try_from(provider).ok().and_then(Provider::from_code),
        tokens: f.served.billed().0,
        status: status(&f.served),
        charged,
        refunded: 0,
    })
}

impl Ledger {
    /// Whether `customer` exists: a list of an unknown customer is a 404, not an empty list.
    pub async fn customer_exists(&self, customer: CustomerId) -> Result<bool, LedgerError> {
        let mut conn = self.conn().await?;
        let found: i64 = customers::table
            .filter(customers::id.eq(customer_db(customer)?))
            .count()
            .get_result(&mut conn)
            .await?;
        Ok(found > 0)
    }

    /// The customer's keys, oldest first, at most [`KEYS_LIST_MAX`].
    pub async fn keys(&self, customer: CustomerId) -> Result<Vec<KeyView>, LedgerError> {
        let mut conn = self.conn().await?;
        let rows: Vec<(i64, i64, Option<i64>, Vec<u8>)> = keys::table
            .filter(keys::customer.eq(customer_db(customer)?))
            .order(keys::id)
            .limit(KEYS_LIST_MAX)
            .select((keys::id, keys::created_ms, keys::revoked_ms, keys::key_hash))
            .load(&mut conn)
            .await?;
        rows.into_iter()
            .map(|(id, created_ms, revoked_ms, hash)| {
                Ok(KeyView {
                    key: KeyId::new(u64::try_from(id).map_err(|_| LedgerError::Range("key id"))?),
                    created_ms,
                    revoked_ms,
                    fingerprint: fingerprint(&hash),
                })
            })
            .collect()
    }

    /// One page of the customer's settled attempts, newest first: those at or after `from_ms`
    /// and, given a cursor, strictly before it. A hedge's losing attempt is ours, never listed.
    pub async fn requests(
        &self,
        customer: CustomerId,
        from_ms: i64,
        before: Option<RequestCursor>,
        limit: u32,
    ) -> Result<Vec<RequestView>, LedgerError> {
        if limit == 0 || limit > REQUESTS_PAGE_MAX {
            return Err(LedgerError::Range("limit"));
        }
        let customer = customer_db(customer)?;
        let mut conn = self.conn().await?;
        let mut query = settlements::table
            .filter(settlements::customer.eq(customer))
            .filter(settlements::at_ms.ge(from_ms))
            .filter(settlements::hedge_loser.eq(false))
            .into_boxed();
        if let Some(c) = before {
            query =
                query.filter(settlements::at_ms.lt(c.at_ms).or(
                    settlements::at_ms.eq(c.at_ms).and(settlements::ledger_seq.lt(c.ledger_seq)),
                ));
        }
        let rows: Vec<SettledRow> = query
            .order((settlements::at_ms.desc(), settlements::ledger_seq.desc()))
            .limit(i64::from(limit))
            .select((
                settlements::ledger_seq,
                settlements::at_ms,
                settlements::request,
                settlements::attempt,
                settlements::charged,
                settlements::provider,
                settlements::record,
            ))
            .load(&mut conn)
            .await?;
        let mut page = rows.into_iter().map(request_view).collect::<Result<Vec<_>, _>>()?;
        let (Some(newest), Some(oldest)) = (page.first(), page.last()) else { return Ok(page) };
        // A refund carries its settlement's time: one ranged read covers the page.
        let back: Vec<(Vec<u8>, i16, i64)> = refunds::table
            .filter(refunds::customer.eq(customer))
            .filter(refunds::settled_ms.ge(oldest.cursor.at_ms))
            .filter(refunds::settled_ms.le(newest.cursor.at_ms))
            .select((refunds::request, refunds::attempt, refunds::amount))
            .load(&mut conn)
            .await?;
        for (request, attempt, amount) in back {
            let row = page.iter_mut().find(|r| {
                r.request.to_bytes().as_slice() == request.as_slice() && r.attempt == attempt
            });
            if let Some(row) = row {
                row.refunded = amount;
            }
        }
        Ok(page)
    }

    /// One page of the customer's deposits, newest first, strictly before the deposit
    /// `before_id` when given.
    pub async fn credits(
        &self,
        customer: CustomerId,
        before_id: Option<i64>,
        limit: u32,
    ) -> Result<Vec<CreditView>, LedgerError> {
        if limit == 0 || limit > CREDITS_PAGE_MAX {
            return Err(LedgerError::Range("limit"));
        }
        let mut conn = self.conn().await?;
        let mut query =
            deposits::table.filter(deposits::customer.eq(customer_db(customer)?)).into_boxed();
        if let Some(before) = before_id {
            query = query.filter(deposits::id.lt(before));
        }
        let rows: Vec<(i64, String, i16, i64, String, i64)> = query
            .order(deposits::id.desc())
            .limit(i64::from(limit))
            .select((
                deposits::id,
                deposits::kind,
                deposits::pot,
                deposits::amount,
                deposits::reference,
                deposits::at_ms,
            ))
            .load(&mut conn)
            .await?;
        Ok(rows
            .into_iter()
            .map(|(id, kind, pot, amount, reference, at_ms)| CreditView {
                id,
                kind,
                pot,
                amount,
                reference,
                at_ms,
            })
            .collect())
    }
}

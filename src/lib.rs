//! The durable ledger (PRD P2, ADR 0015): customer money and miner earnings in Postgres, through
//! diesel and diesel-async. Routers lease slices of a wallet and settle in batches through the
//! operations here; every operation is one transaction that locks leases before wallets, so
//! concurrent routers never deadlock on one customer.
//!
//! Money is `sn46_types::units::Units` (10^-10 USD), stored as non-negative BIGINT. Times are
//! Unix milliseconds passed in by the caller (TigerStyle: no clock reads in the logic).
#![forbid(unsafe_code)]

pub mod account;
pub mod api;
pub mod db;
pub mod error;
pub mod gamma;
pub mod lease;
pub mod miners;
pub mod reads;
pub mod reconcile;
pub mod refund;
pub mod schema;
pub mod settle;
pub mod sweep;

pub use db::Ledger;
pub use error::LedgerError;
pub use lease::{LeaseAnswer, LeaseAsk, ReturnAnswer, ReturnOf};
pub use refund::{RecentCharge, Refunded};
pub use settle::{DirectAsk, DirectHold, Settled};
pub use sweep::{Replay, Swept};

use sn46_types::units::Units;

/// Units as stored: a BIGINT. Every amount the ledger keeps fits (9.2 * 10^8 USD).
pub(crate) fn to_db(units: Units) -> Result<i64, LedgerError> {
    i64::try_from(units.get()).map_err(|_| LedgerError::Range("amount"))
}

/// A stored amount back as units. The schema's CHECKs keep it non-negative.
pub(crate) fn from_db(value: i64) -> Result<Units, LedgerError> {
    u64::try_from(value).map(Units::new).map_err(|_| LedgerError::Range("stored amount"))
}

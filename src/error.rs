//! The ledger's errors. Customer text never appears in them (STYLE.md).

/// Why a ledger operation did not happen.
#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("database: {0}")]
    Db(#[from] diesel::result::Error),
    #[error("connection pool: {0}")]
    Pool(String),
    #[error("migration: {0}")]
    Migrate(String),
    /// A value outside what the schema stores (an amount past i64, a negative stored amount).
    #[error("value out of range: {0}")]
    Range(&'static str),
    /// The row an operation names does not exist (a wallet, a lease, a router).
    #[error("not found: {0}")]
    NotFound(&'static str),
    /// The row exists but does not belong to the caller (a lease of another router or customer).
    #[error("not yours: {0}")]
    NotYours(&'static str),
    /// A lock another transaction holds did not come free in time.
    #[error("busy: {0}")]
    Busy(&'static str),
    /// The wallet cannot cover the hold.
    #[error("insufficient balance")]
    Insufficient,
}

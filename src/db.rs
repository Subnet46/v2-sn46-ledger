//! The pool, the embedded migrations and the roles they grant to.

use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::{Object, Pool};
use diesel_async::{AsyncMigrationHarness, AsyncPgConnection, RunQueryDsl};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};

use sn46_types::epoch::EpochSummary;
use sn46_types::ids::Hotkey;

use crate::LedgerError;

/// The migrations, compiled in: the binary carries its schema.
pub const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

/// Connections per process (PRD: 16 per router process).
pub const POOL_MAX: usize = 16;

/// The NOLOGIN group roles the migration grants to. Logins are an operator's: each service's
/// login role is made a member of one of these. `sn46_feed` is control's ledger endpoint for
/// validators (ADR 0026); `sn46_validator` and `sn46_audit` hold no grant since validators read
/// through it, and stay only as names.
pub const ROLES: [&str; 6] =
    ["sn46_router", "sn46_api", "sn46_validator", "sn46_audit", "sn46_control", "sn46_feed"];

/// The session setting through which the migration that keys the validator tables per validator
/// learns whose the rows written so far are (64 hex digits of the hotkey's public key).
const REFERENCE_SETTING: &str = "sn46.reference_validator";

/// The session setting through which that migration learns which of the summaries written so far
/// read as canonical summaries (`EpochSummary::parse`, as every signer reads them): their hashes,
/// hex, space-separated. It refuses to seed one that is not among them.
const PARSED_SETTING: &str = "sn46.legacy_summaries_parsed";

diesel::table! {
    pg_catalog.pg_roles (rolname) {
        rolname -> Text,
    }
}

diesel::define_sql_function! {
    /// Postgres's `set_config`: a setting for the session (`local` false).
    fn set_config(name: diesel::sql_types::Text, value: diesel::sql_types::Text,
                  local: diesel::sql_types::Bool) -> diesel::sql_types::Text;
}

/// One process's handle on the ledger.
#[derive(Clone)]
pub struct Ledger {
    pool: Pool<AsyncPgConnection>,
}

impl std::fmt::Debug for Ledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger").field("pool_max", &self.pool.status().max_size).finish()
    }
}

impl Ledger {
    /// A pool of at most `max` connections to `url`. Connects lazily.
    pub fn connect(url: &str, max: usize) -> Result<Self, LedgerError> {
        debug_assert!((1..=256).contains(&max), "a pool between 1 and 256 connections");
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
        let pool = Pool::builder(manager)
            .max_size(max)
            .build()
            .map_err(|e| LedgerError::Pool(e.to_string()))?;
        Ok(Self { pool })
    }

    pub(crate) async fn conn(&self) -> Result<Object<AsyncPgConnection>, LedgerError> {
        self.pool.get().await.map_err(|e| LedgerError::Pool(e.to_string()))
    }
}

/// Creates the group roles that are missing (roles are per cluster, so this is not a migration),
/// then runs every pending migration. Needs a superuser or a role with CREATEROLE. A ledger that
/// holds validator rows from before they were keyed per validator is refused: those need
/// `migrate_seeding`.
pub async fn migrate(url: &str) -> Result<usize, LedgerError> {
    migrate_as(url, None).await
}

/// `migrate` for the ledger our own validator has written to: the summaries, verdicts and payout
/// lines stored so far become those of `reference`, the reference validator, byte for byte.
/// Refused, with nothing changed, while the two latest summaries are unsettled, an unsettled
/// latest one is not audited ok, or payout lines are not the settlement of their summary (README).
pub async fn migrate_seeding(url: &str, reference: &Hotkey) -> Result<usize, LedgerError> {
    migrate_as(url, Some(reference)).await
}

async fn migrate_as(url: &str, reference: Option<&Hotkey>) -> Result<usize, LedgerError> {
    use diesel_async::AsyncConnection;
    let mut conn =
        AsyncPgConnection::establish(url).await.map_err(|e| LedgerError::Pool(e.to_string()))?;
    ensure_roles(&mut conn).await?;
    if let Some(reference) = reference {
        let hex: String = reference.public_key().iter().map(|b| format!("{b:02x}")).collect();
        debug_assert_eq!(hex.len(), 64);
        // For this session only: the migrations run on this connection.
        diesel::select(set_config(REFERENCE_SETTING, hex, false)).execute(&mut conn).await?;
    }
    let parsed = parsed_summaries(&mut conn).await;
    diesel::select(set_config(PARSED_SETTING, parsed, false)).execute(&mut conn).await?;
    let mut harness = AsyncMigrationHarness::new(conn);
    let ran = tokio::task::block_in_place(|| harness.run_pending_migrations(MIGRATIONS))
        .map_err(|e| LedgerError::Migrate(e.to_string()))?;
    Ok(ran.len())
}

/// The hashes (hex, space-separated) of the two latest summaries written so far that read as
/// canonical summaries. Only what the migration then checks is read, so the tables are those of
/// before it (the columns read are in both). Whatever cannot be read here is left out, and the
/// migration refuses it: an error can only refuse, never let a summary through.
async fn parsed_summaries(conn: &mut AsyncPgConnection) -> String {
    use crate::schema::validator::summaries;
    let latest: Vec<(Vec<u8>, Vec<u8>)> = summaries::table
        .order(summaries::epoch.desc())
        .select((summaries::hash, summaries::bytes))
        .limit(2)
        .load(conn)
        .await
        .unwrap_or_default();
    let readable = latest.iter().filter(|(_, bytes)| EpochSummary::parse(bytes).is_ok());
    let hashes = readable.map(|(hash, _)| hash.iter().map(|b| format!("{b:02x}")).collect());
    hashes.collect::<Vec<String>>().join(" ")
}

async fn ensure_roles(conn: &mut AsyncPgConnection) -> Result<(), LedgerError> {
    let present: Vec<String> = pg_roles::table
        .select(pg_roles::rolname)
        .filter(pg_roles::rolname.eq_any(ROLES))
        .load(conn)
        .await?;
    for role in ROLES.into_iter().filter(|r| !present.iter().any(|p| p == r)) {
        // DDL, like a migration: the names are the constants above, never input.
        let created = diesel::sql_query(format!("CREATE ROLE {role} NOLOGIN")).execute(conn).await;
        if let Err(e) = created {
            // Another migrator may have created it since the read: Postgres then answers
            // `duplicate_object` (42710), which diesel does not name. Whatever the error, the
            // role existing now is success (Codex pass 3, 5).
            let now: i64 =
                pg_roles::table.filter(pg_roles::rolname.eq(role)).count().get_result(conn).await?;
            if now == 0 {
                return Err(e.into());
            }
        }
    }
    Ok(())
}

//! The pool, the embedded migrations and the roles they grant to.

use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::{Object, Pool};
use diesel_async::{AsyncMigrationHarness, AsyncPgConnection, RunQueryDsl};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};

use crate::LedgerError;

/// The migrations, compiled in: the binary carries its schema.
pub const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

/// Connections per process (PRD: 16 per router process).
pub const POOL_MAX: usize = 16;

/// The NOLOGIN group roles the migration grants to. Logins are an operator's: each service's
/// login role is made a member of one of these.
pub const ROLES: [&str; 5] =
    ["sn46_router", "sn46_api", "sn46_validator", "sn46_audit", "sn46_control"];

diesel::table! {
    pg_catalog.pg_roles (rolname) {
        rolname -> Text,
    }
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
/// then runs every pending migration. Needs a superuser or a role with CREATEROLE.
pub async fn migrate(url: &str) -> Result<usize, LedgerError> {
    use diesel_async::AsyncConnection;
    let mut conn =
        AsyncPgConnection::establish(url).await.map_err(|e| LedgerError::Pool(e.to_string()))?;
    ensure_roles(&mut conn).await?;
    let mut harness = AsyncMigrationHarness::new(conn);
    let ran = tokio::task::block_in_place(|| harness.run_pending_migrations(MIGRATIONS))
        .map_err(|e| LedgerError::Migrate(e.to_string()))?;
    Ok(ran.len())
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

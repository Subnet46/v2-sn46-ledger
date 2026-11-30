//! A fresh, migrated database per test on the throwaway Postgres of `scripts/test-pg.sh`.
//! Without `SN46_LEDGER_TEST_URL` (an admin URL) every database test prints SKIPPED and passes.
#![allow(
    dead_code,
    clippy::too_many_arguments,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]
#![allow(clippy::unwrap_used, clippy::disallowed_macros)]

use std::sync::atomic::{AtomicU32, Ordering};

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_ledger::Ledger;

static NEXT: AtomicU32 = AtomicU32::new(0);

pub struct TestDb {
    pub ledger: Ledger,
    pub url: String,
    admin: String,
    name: String,
}

impl TestDb {
    /// `None` (and SKIPPED on stderr) when no test database is configured.
    pub async fn new(test: &str) -> Option<Self> {
        let Ok(admin) = std::env::var("SN46_LEDGER_TEST_URL") else {
            eprintln!("SKIPPED {test}: SN46_LEDGER_TEST_URL is not set");
            return None;
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let name =
            format!("t_{}_{}_{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed), nanos);
        let mut conn = AsyncPgConnection::establish(&admin).await.unwrap();
        diesel::sql_query(format!("CREATE DATABASE {name}")).execute(&mut conn).await.unwrap();
        let (base, _) = admin.rsplit_once('/').unwrap();
        let url = format!("{base}/{name}");
        sn46_ledger::db::migrate(&url).await.unwrap();
        let ledger = Ledger::connect(&url, 32).unwrap();
        Some(Self { ledger, url, admin, name })
    }

    /// A raw connection for checks the library does not offer.
    pub async fn raw(&self) -> AsyncPgConnection {
        AsyncPgConnection::establish(&self.url).await.unwrap()
    }

    pub async fn sql(&self, statement: &str) -> Result<usize, diesel::result::Error> {
        let mut conn = self.raw().await;
        diesel::sql_query(statement).execute(&mut conn).await
    }

    /// Runs `statement` as `role` (a group role of the migration), on its own connection.
    pub async fn as_role(
        &self,
        role: &str,
        statement: &str,
    ) -> Result<usize, diesel::result::Error> {
        let mut conn = self.raw().await;
        diesel::sql_query(format!("SET ROLE {role}")).execute(&mut conn).await?;
        diesel::sql_query(statement).execute(&mut conn).await
    }

    /// A customer with one wallet: `cash` units, or a daily `ceiling` for an invoiced one.
    pub async fn customer(&self, id: u64, billing: &str, pot: u8, cash: u64, ceiling: Option<u64>) {
        let _ = self
            .sql(&format!("INSERT INTO ledger.customers VALUES ({id}, {id}, '{billing}', 0) ON CONFLICT DO NOTHING"))
            .await;
        let ceiling = ceiling.map_or("NULL".to_string(), |c| c.to_string());
        self.sql(&format!(
            "INSERT INTO ledger.wallets (customer, pot, cash, ceiling_per_day) VALUES ({id}, {pot}, {cash}, {ceiling})"
        ))
        .await
        .unwrap();
    }

    /// One BIGINT from a query returning one row with one column named `v`.
    pub async fn value(&self, query: &str) -> i64 {
        #[derive(diesel::QueryableByName)]
        struct V {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            v: i64,
        }
        let mut conn = self.raw().await;
        let rows: Vec<V> = diesel::sql_query(query).load(&mut conn).await.unwrap();
        rows[0].v
    }

    /// Drops the database. Call at the end of a test; a failed test leaves it for inspection.
    pub async fn finish(self) {
        drop(self.ledger);
        let mut conn = AsyncPgConnection::establish(&self.admin).await.unwrap();
        let _ = diesel::sql_query(format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .execute(&mut conn)
            .await;
    }
}

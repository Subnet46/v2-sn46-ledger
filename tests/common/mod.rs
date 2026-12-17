//! A fresh, migrated database per test on the throwaway Postgres that `scripts/test-pg.sh start`
//! starts; the script lives in the router repo (`Subnet46/v2-sn46-router`), not in this one.
//! Without `SN46_LEDGER_TEST_URL` (an admin URL) every database test prints SKIPPED and passes.
#![allow(
    dead_code,
    clippy::too_many_arguments,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]
#![allow(clippy::unwrap_used, clippy::disallowed_macros)]

use std::sync::atomic::{AtomicU32, Ordering};

use diesel_async::{AsyncConnection, AsyncMigrationHarness, AsyncPgConnection, RunQueryDsl};
use diesel_migrations::MigrationHarness;
use sn46_ledger::db::MIGRATIONS;
use sn46_ledger::{Ledger, LedgerError};

/// The migration that keys the validator tables per validator, by its name.
const FEED: &str = "validator_feed";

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
        let db = Self::empty(test).await?;
        sn46_ledger::db::migrate(&db.url).await.unwrap();
        Some(db)
    }

    /// A database with today's validator tables: every migration before the one that keys them
    /// per validator (`FEED`).
    pub async fn before_feed(test: &str) -> Option<Self> {
        let db = Self::empty(test).await?;
        for role in sn46_ledger::db::ROLES {
            // Roles are the cluster's: all but the newest exist after any earlier test.
            let _ = db.sql(&format!("CREATE ROLE {role} NOLOGIN")).await;
        }
        let mut harness = AsyncMigrationHarness::new(db.raw().await);
        tokio::task::block_in_place(|| {
            let pending = harness.pending_migrations(MIGRATIONS).unwrap();
            for migration in pending.iter().take_while(|m| !m.name().to_string().contains(FEED)) {
                harness.run_migration(migration).unwrap();
            }
        });
        Some(db)
    }

    /// Runs the pending migrations, with `reference` as the reference validator's public key.
    pub async fn up(&self, reference: Option<[u8; 32]>) -> Result<usize, LedgerError> {
        match reference {
            Some(key) => {
                sn46_ledger::db::migrate_seeding(&self.url, &Hotkey::from_public_key(key)).await
            }
            None => sn46_ledger::db::migrate(&self.url).await,
        }
    }

    /// Reverts the feed migration, the newest applied.
    pub async fn down(&self) -> Result<(), String> {
        let mut harness = AsyncMigrationHarness::new(self.raw().await);
        tokio::task::block_in_place(|| {
            let applied = harness.applied_migrations().unwrap();
            let newest = applied.iter().map(ToString::to_string).max().unwrap();
            assert!(newest.starts_with("20261214"), "the feed migration is applied: {newest}");
            harness.revert_last_migration(MIGRATIONS).map(|_| ()).map_err(|e| e.to_string())
        })
    }

    async fn empty(test: &str) -> Option<Self> {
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

    /// The rows of a query returning one TEXT column named `v`, in its order.
    pub async fn lines(&self, query: &str) -> Vec<String> {
        #[derive(diesel::QueryableByName)]
        struct V {
            #[diesel(sql_type = diesel::sql_types::Text)]
            v: String,
        }
        let mut conn = self.raw().await;
        let rows: Vec<V> = diesel::sql_query(query).load(&mut conn).await.unwrap();
        rows.into_iter().map(|row| row.v).collect()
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

use sn46_types::ids::{
    AttemptNo, CustomerId, Hotkey, KeyId, Model, Payee, Provider, RateVersion, RequestId,
    RouterInstance, SlotId, SlotNo, Uid, UnixMillis,
};
use sn46_types::money::Funding;
use sn46_types::outcome::Served;
use sn46_types::record::{HedgeRole, LeasePart, SettlementFields, SettlementRecord};
use sn46_types::request::Caller;
use sn46_types::units::{Amount, TokenCounts, Tokens, Units};

/// A settlement to build for a test: a miner's completed answer by default.
#[derive(Debug, Clone, Copy)]
pub struct Rec {
    pub request: u128,
    pub attempt: u8,
    pub router: u16,
    pub customer: u64,
    pub funding: Funding,
    pub held: u64,
    pub priced: u64,
    pub owed: u64,
    /// (token, amount) per lease part; the amounts add up to the charge, or none at all.
    pub parts: [(u64, u64); 2],
    pub uid: Option<u16>,
    pub hedge: HedgeRole,
    /// The speed step the bonus was priced at (cost-plus).
    pub speed: Option<sn46_types::routing::SpeedStep>,
    /// The router's expected cached tokens (reference cards, ADR 0027).
    pub expected_cached: u64,
    pub model: Model,
    /// The miner's hotkey, as its public key.
    pub hotkey: [u8; 32],
}

impl Default for Rec {
    fn default() -> Self {
        Self {
            request: 1,
            attempt: 1,
            router: 1,
            customer: 1,
            funding: Funding::Cash,
            held: 0,
            priced: 0,
            owed: 0,
            parts: [(0, 0), (0, 0)],
            uid: Some(5),
            hedge: HedgeRole::None,
            speed: None,
            expected_cached: 0,
            model: Model::DeepSeekV41Flash,
            hotkey: [7; 32],
        }
    }
}

impl Rec {
    pub fn build(self) -> SettlementRecord {
        let charge = |u| Amount::new(Units::new(u));
        let charged = self.priced.min(self.held);
        let (payee, slot) = match self.uid {
            Some(uid) => (
                Payee::Uid(Uid::new(uid)),
                Some(SlotId {
                    hotkey: Hotkey::from_public_key(self.hotkey),
                    no: SlotNo::new(1).unwrap(),
                }),
            ),
            None => (Payee::House, None),
        };
        let part = |(token, amount): (u64, u64)| LeasePart { token, amount: charge(amount) };
        let tokens =
            Tokens::new(TokenCounts { prompt: 100, cached: 0, completion: 10, reasoning: 0 })
                .unwrap();
        SettlementRecord::new(SettlementFields {
            expected_cached: self.expected_cached,
            request: RequestId::from_random(self.request),
            caller: Caller { customer: CustomerId::new(self.customer), key: KeyId::new(1) },
            held: charge(self.held),
            priced: charge(self.priced),
            charged: charge(charged),
            shortfall: charge(self.priced - charged),
            owed: Amount::new(Units::new(self.owed)),
            parts: [part(self.parts[0]), part(self.parts[1])],
            // A hedge's loser was cut by the router when the winner's first token came: paid by
            // us, never charged to the customer (ADR 0014).
            served: if self.hedge == HedgeRole::Loser {
                Served::Interrupted {
                    side: sn46_types::outcome::FaultSide::Router,
                    delivered: tokens,
                }
            } else {
                Served::Completed { provider: tokens, ours: None }
            },
            funding: self.funding,
            attempt: AttemptNo::from_wire(self.attempt).unwrap(),
            router: RouterInstance::new(self.router),
            payee,
            slot,
            group: 0,
            provider: Provider::DeepInfra,
            model: self.model,
            rate_version: RateVersion::new(1),
            ttft_ms: 300,
            tokens_per_sec: 80,
            hedge: self.hedge,
            speed: self.speed,
            recovered: false,
            at: UnixMillis::new(1_800_000_000_000),
        })
        .unwrap()
    }
}

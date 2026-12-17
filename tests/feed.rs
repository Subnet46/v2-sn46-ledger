//! The migration that keys the validator tables per validator (ADR 0026): what one validator
//! wrote before it is kept byte for byte under the reference validator, `down` gives the old
//! tables back and loses nothing, and miners are shown the same earnings before and after.
//!
//! The rows of before are written as today's binaries write them: settlements through
//! `settle_batch`, summaries as `EpochSummary::to_bytes` chained by SHA-256, and the validator
//! tables with the statements the epoch store issues (its diesel tables are the ones this
//! migration replaces, so they are spelled out here).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::arithmetic_side_effects, clippy::indexing_slicing)]
#![allow(clippy::too_many_lines)]

mod common;

use aws_lc_rs::digest::{SHA256, digest};
use common::{Rec, TestDb};
use diesel_async::{AsyncMigrationHarness, RunQueryDsl};
use diesel_migrations::MigrationHarness;
use sn46_ledger::account::{Billing, Deposit, DepositKind, NewCustomer};
use sn46_ledger::db::MIGRATIONS;
use sn46_types::epoch::{
    ConsensusMode, EpochSummary, MinerLine, ModelLine, Pool, PoolInputs, Standing, Watermarks,
};
use sn46_types::ids::{
    Block, EpochId, Hotkey, Model, Netuid, Network, RateVersion, Uid, UnixMillis,
};
use sn46_types::record::Seq;
use sn46_types::units::{Owed, TokenCounts, Tokens, Units};

const NOW: u64 = 1_800_000_000_000;
/// Our validator, another validator, and three miners: A is paid and carries a balance for an
/// epoch, B is owed dust that is written off, C is paid in full and then earns nothing.
const OURS: [u8; 32] = [0x01; 32];
const OTHER: [u8; 32] = [0x02; 32];
const A: [u8; 32] = [0x0a; 32];
const B: [u8; 32] = [0x0b; 32];
const C: [u8; 32] = [0x0c; 32];
/// A hotkey that never served.
const NOBODY: [u8; 32] = [0x0d; 32];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A BYTEA literal.
fn bytea(bytes: &[u8]) -> String {
    format!("decode('{}', 'hex')", hex(bytes))
}

/// The `n`th epoch of 360 blocks, and its key in the validator tables: its last block.
fn epoch(n: u64) -> EpochId {
    let (start, end) = (Block::new(n * 360), Block::new(n * 360 + 359));
    EpochId::new(Network::Local, Netuid::new(46), start, end).unwrap()
}

fn key(n: u64) -> u64 {
    n * 360 + 359
}

/// One settlement of `owed` to the miner `hotkey` under `uid`.
async fn settle(db: &TestDb, customer: u64, seq: u64, miner: ([u8; 32], u16), owed: u64) {
    let record = Rec {
        request: u128::from(seq),
        customer,
        held: 100,
        priced: 100,
        owed,
        uid: Some(miner.1),
        hotkey: miner.0,
        ..Rec::default()
    }
    .build();
    db.ledger.settle_batch(&[(Seq::new(seq), record)], UnixMillis::new(NOW)).await.unwrap();
}

/// A payout line: hotkey, uid, claim, credited, carried, dust written off.
type Line = ([u8; 32], u16, u64, u64, u64, u64);

/// The summary of epoch `n` over `(from_seq, to_seq]` with a line per payout line.
fn summary(n: u64, previous: [u8; 32], seqs: (u64, u64), lines: &[Line]) -> EpochSummary {
    let owed = |units: u64| Owed::new(Units::new(units));
    let tokens = TokenCounts { prompt: 100, cached: 0, completion: 10, reasoning: 0 };
    let miners = lines
        .iter()
        .map(|&(hotkey, uid, claim, ..)| MinerLine {
            hotkey: Hotkey::from_public_key(hotkey),
            uid: Uid::new(uid),
            standing: Standing::Payable,
            balance_before: Owed::ZERO,
            owed: owed(claim),
            claim: owed(claim),
            weight: 100,
            models: vec![ModelLine {
                model: Model::DeepSeekV41Flash,
                rate: RateVersion::new(1),
                requests: 1,
                tokens: Tokens::new(tokens).unwrap(),
                owed: owed(claim),
            }],
        })
        .collect();
    EpochSummary {
        claim_epoch: epoch(n),
        pay_epoch: epoch(n + 1),
        mode: ConsensusMode::Yuma,
        previous,
        watermarks: Watermarks::new(seqs.0, seqs.1).unwrap(),
        work: None,
        pool: Pool::new(PoolInputs { alpha_rao: 147_600_000_000, units_per_alpha: 4_544_000_000 }),
        burn_uid: Uid::new(0),
        burn_weight: 65_535,
        top_ups: Vec::new(),
        miners,
    }
}

fn hash_of(summary: &EpochSummary) -> [u8; 32] {
    let bytes = summary.to_bytes();
    assert_eq!(EpochSummary::parse(&bytes).as_ref(), Ok(summary), "a summary as the signer stores");
    digest(&SHA256, &bytes).as_ref().try_into().unwrap()
}

/// Closes epoch `n` at the journal's top as today's signer does: its watermark, its summary
/// chained to `previous`, and the auditor's verdict. Returns the summary's hash.
async fn close_legacy(
    db: &TestDb,
    n: u64,
    previous: Option<([u8; 32], u64)>,
    lines: &[Line],
) -> [u8; 32] {
    let to_seq = db.ledger.epoch_watermark().await.unwrap();
    let key = key(n);
    db.sql(&format!(
        "INSERT INTO validator.epoch_watermarks (epoch, to_seq, recorded_ms) VALUES ({key}, \
         {to_seq}, {}) ON CONFLICT DO NOTHING",
        NOW + n
    ))
    .await
    .unwrap();
    let (before, from_seq) = previous.unwrap_or(([0; 32], 0));
    let summary = summary(n, before, (from_seq, to_seq), lines);
    let hash = hash_of(&summary);
    db.sql(&format!(
        "INSERT INTO validator.summaries (epoch, hash, previous, bytes, signer_sig) VALUES \
         ({key}, {}, {}, {}, {}) ON CONFLICT DO NOTHING",
        bytea(&hash),
        previous.map_or("NULL".to_string(), |(p, _)| bytea(&p)),
        bytea(&summary.to_bytes()),
        bytea(&[u8::try_from(n).unwrap() ^ 0x5a; 64]),
    ))
    .await
    .unwrap();
    db.sql(&format!(
        "INSERT INTO validator.audit_verdicts (epoch, hash, ok, reason, auditor_sig, at_ms) \
         VALUES ({key}, {}, true, 'ok', {}, {})",
        bytea(&hash),
        bytea(&[u8::try_from(n).unwrap() ^ 0xa5; 64]),
        NOW + n + 1
    ))
    .await
    .unwrap();
    hash
}

/// Settles epoch `n` as today's signer does: its payout lines.
async fn pay_legacy(db: &TestDb, n: u64, hash: [u8; 32], lines: &[Line]) {
    for &(hotkey, uid, claim, credited, carried, dust) in lines {
        db.sql(&format!(
            "INSERT INTO validator.epoch_payouts (epoch, uid, hotkey, claim, credited, carried, \
             dust_written_off, summary_hash) VALUES ({}, {uid}, {}, {claim}, {credited}, \
             {carried}, {dust}, {}) ON CONFLICT DO NOTHING",
            key(n),
            bytea(&hotkey),
            bytea(&hash)
        ))
        .await
        .unwrap();
    }
}

async fn customer(db: &TestDb) -> u64 {
    let new = NewCustomer {
        billing: Billing::Prepaid,
        label: None,
        ceiling_per_day: None,
        now: UnixMillis::new(NOW),
    };
    let (c, _) = db.ledger.create_customer(new).await.unwrap();
    let d = Deposit {
        customer: c,
        kind: DepositKind::Topup,
        amount: 10_000_000_000,
        reference: "seed".into(),
        at: UnixMillis::new(NOW),
    };
    db.ledger.deposit(d).await.unwrap();
    c.get()
}

/// What our validator wrote before the migration: three chained, audited, settled epochs (keys
/// 719, 1079, 1439) and two settlements no epoch has closed over yet. Returns the customer and
/// the last summary's hash.
///
/// Epoch 1 (settlements 1 to 3): A claims 900, is credited 600 and carries 300; B claims 3,
/// below a weight step, and carries it; C claims 500 and is credited it. Epoch 2 (4, 5): A
/// claims 400 and its 300 and is credited 700; B still carries 3; C's one settlement owes 0, so
/// it has no line. Epoch 3 (6): A claims 100 and is credited 120; B's 3 are written off as dust.
async fn three_settled_epochs(db: &TestDb) -> (u64, [u8; 32]) {
    let c = customer(db).await;
    let (a, b, c_miner) = ((A, 5), (B, 6), (C, 7));
    for (seq, miner, owed) in [(1, a, 900), (2, b, 3), (3, c_miner, 500)] {
        settle(db, c, seq, miner, owed).await;
    }
    let lines = [(A, 5, 900, 600, 300, 0), (B, 6, 3, 0, 3, 0), (C, 7, 500, 500, 0, 0)];
    let first = close_legacy(db, 1, None, &lines).await;
    pay_legacy(db, 1, first, &lines).await;
    for (seq, miner, owed) in [(4, a, 400), (5, c_miner, 0)] {
        settle(db, c, seq, miner, owed).await;
    }
    let lines = [(A, 5, 700, 700, 0, 0), (B, 6, 3, 0, 3, 0)];
    let second = close_legacy(db, 2, Some((first, 3)), &lines).await;
    pay_legacy(db, 2, second, &lines).await;
    settle(db, c, 6, a, 100).await;
    let lines = [(A, 5, 100, 120, 0, 0), (B, 6, 3, 0, 0, 3)];
    let third = close_legacy(db, 3, Some((second, 5)), &lines).await;
    pay_legacy(db, 3, third, &lines).await;
    settle(db, c, 7, a, 50).await;
    settle(db, c, 8, b, 2).await;
    (c, third)
}

/// Every row of the validator tables as one validator wrote them, as text, in `schema`; with
/// `validator`, the rows of that validator in the per-validator tables, less the new columns.
async fn validator_rows(db: &TestDb, schema: &str, validator: Option<[u8; 32]>) -> Vec<String> {
    let of = validator.map_or(String::new(), |v| format!("WHERE validator = {}", bytea(&v)));
    let tables = [
        ("summaries", "epoch, hash, previous, bytes, signer_sig", "epoch"),
        (
            "epoch_payouts",
            "epoch, uid, hotkey, claim, credited, carried, dust_written_off, summary_hash",
            "epoch, hotkey",
        ),
        ("audit_verdicts", "id, epoch, hash, ok, reason, auditor_sig, at_ms", "id"),
    ];
    let mut out = Vec::new();
    for (table, columns, order) in tables {
        let query = format!(
            "SELECT '{table} ' || t::text AS v FROM (SELECT {columns} FROM {schema}.{table} {of} \
             ORDER BY {order}) t"
        );
        out.extend(db.lines(&query).await);
    }
    out
}

async fn rows(db: &TestDb, table: &str, order: &str) -> Vec<String> {
    db.lines(&format!("SELECT t::text AS v FROM {table} t ORDER BY {order}")).await
}

/// What a miner is shown: `ledger.miner_owed`, `miner_balance` and `miner_payouts`, as text.
async fn earnings(db: &TestDb, hotkey: [u8; 32]) -> Vec<String> {
    let key = bytea(&hotkey);
    let mut out = Vec::new();
    for call in [
        format!("ledger.miner_owed({key}, 0::BIGINT) t ORDER BY t.day, t.provider, t.model"),
        format!("ledger.miner_balance({key}) t"),
        format!("ledger.miner_payouts({key}, 1000) t ORDER BY t.epoch DESC"),
    ] {
        let name = call.split('(').next().unwrap().to_string();
        let lines = db.lines(&format!("SELECT t::text AS v FROM {call}")).await;
        out.extend(lines.into_iter().map(|line| format!("{name} {line}")));
    }
    out
}

/// The tables, columns, constraints, indexes, triggers, functions and every grant of the
/// `ledger` and `validator` schemas, as sorted text.
async fn schema_of(db: &TestDb) -> Vec<String> {
    let within = "n.nspname IN ('ledger', 'validator')";
    let parts = [
        format!(
            "SELECT format('relation %s.%s %s', n.nspname, c.relname, c.relkind) FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace WHERE {within}"
        ),
        "SELECT format('column %s.%s %s %s %s %s null=%s default=%s', table_schema, table_name, \
         ordinal_position, column_name, data_type, generation_expression, is_nullable, \
         column_default) FROM information_schema.columns \
         WHERE table_schema IN ('ledger', 'validator')"
            .to_string(),
        format!(
            "SELECT format('constraint %s.%s on %s: %s', n.nspname, c.conname, \
             c.conrelid::regclass, pg_get_constraintdef(c.oid)) FROM pg_constraint c \
             JOIN pg_namespace n ON n.oid = c.connamespace WHERE {within}"
        ),
        "SELECT format('index %s', indexdef) FROM pg_indexes \
         WHERE schemaname IN ('ledger', 'validator')"
            .to_string(),
        format!(
            "SELECT format('trigger %s on %s.%s', t.tgname, n.nspname, c.relname) \
             FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace WHERE NOT t.tgisinternal AND {within}"
        ),
        format!(
            "SELECT format('function %s', pg_get_functiondef(p.oid)) FROM pg_proc p \
             JOIN pg_namespace n ON n.oid = p.pronamespace WHERE {within}"
        ),
        format!(
            "SELECT format('grant on function %s.%s to %s: %s', n.nspname, p.proname, \
             pg_get_userbyid(a.grantee), a.privilege_type) FROM pg_proc p \
             JOIN pg_namespace n ON n.oid = p.pronamespace, aclexplode(p.proacl) a WHERE {within}"
        ),
        format!(
            "SELECT format('grant on %s.%s to %s: %s', n.nspname, c.relname, \
             pg_get_userbyid(a.grantee), a.privilege_type) FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(c.relacl) a WHERE {within}"
        ),
        format!(
            "SELECT format('grant on %s.%s (%s) to %s: %s', n.nspname, c.relname, at.attname, \
             pg_get_userbyid(a.grantee), a.privilege_type) FROM pg_attribute at \
             JOIN pg_class c ON c.oid = at.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace, \
             aclexplode(at.attacl) a WHERE {within}"
        ),
        format!(
            "SELECT format('grant on schema %s to %s: %s', n.nspname, pg_get_userbyid(a.grantee), \
             a.privilege_type) FROM pg_namespace n, aclexplode(n.nspacl) a WHERE {within}"
        ),
    ];
    db.lines(&format!("SELECT v FROM ({}) x (v) ORDER BY v", parts.join(" UNION ALL "))).await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_migration_keeps_every_legacy_row_byte_for_byte() {
    let Some(db) = TestDb::before_feed("feed_keeps").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let validator = validator_rows(&db, "validator", None).await;
    assert_eq!(validator.len(), 3 + 7 + 3, "summaries, payout lines, verdicts: {validator:#?}");
    let watermarks = rows(&db, "validator.epoch_watermarks", "epoch").await;
    let settlements = rows(&db, "ledger.settlements", "ledger_seq").await;
    assert_eq!((watermarks.len(), settlements.len()), (3, 8));

    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);

    // Under our hotkey, the same bytes: summaries with their hashes, chain and signatures,
    // payout lines, verdicts with their ids, times and signatures.
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await, validator);
    for table in ["summaries", "epoch_payouts", "audit_verdicts"] {
        let others = format!(
            "SELECT count(*) AS v FROM validator.{table} WHERE validator <> {}",
            bytea(&OURS)
        );
        assert_eq!(db.value(&others).await, 0, "{table}: no row is anybody else's");
    }
    // And untouched where `down` takes them from.
    assert_eq!(validator_rows(&db, "validator_legacy", None).await, validator);
    assert_eq!(rows(&db, "validator.epoch_watermarks", "epoch").await, watermarks);
    assert_eq!(rows(&db, "ledger.settlements", "ledger_seq").await, settlements);
    assert_eq!(
        db.lines("SELECT encode(hotkey, 'hex') AS v FROM validator.reference").await,
        vec![hex(&OURS)]
    );
    // Each summary names the one it continues in full; the first continues none.
    let chain = db
        .lines(
            "SELECT format('%s <- %s %s', epoch, encode(previous_validator, 'hex'), \
             previous_epoch) AS v FROM validator.summaries ORDER BY epoch",
        )
        .await;
    let ours = hex(&OURS);
    assert_eq!(
        chain,
        vec!["719 <-  ".to_string(), format!("1079 <- {ours} 719"), format!("1439 <- {ours} 1079")]
    );
    // The stored bytes still are the summaries, and the next one chains to the last hash.
    let stored = db
        .lines("SELECT encode(bytes, 'hex') AS v FROM validator.summaries ORDER BY epoch DESC")
        .await;
    let bytes: Vec<u8> = (0..stored[0].len() / 2)
        .map(|i| u8::from_str_radix(&stored[0][2 * i..2 * i + 2], 16).unwrap())
        .collect();
    assert_eq!(digest(&SHA256, &bytes).as_ref(), third);
    assert_eq!(EpochSummary::parse(&bytes).unwrap().claim_epoch, epoch(3));
    // A legacy line has no idle count; new verdicts number on from the old.
    let counted = "SELECT count(*) AS v FROM validator.epoch_payouts WHERE idle_epochs IS NOT NULL";
    assert_eq!(db.value(counted).await, 0);
    let verdict = format!(
        "INSERT INTO validator.audit_verdicts (validator, epoch, hash, ok, reason, auditor_sig, \
         at_ms) VALUES ({}, 1799, {}, true, 'ok', '', 0)",
        bytea(&OURS),
        bytea(&[9; 32])
    );
    db.as_role("sn46_feed", &verdict).await.unwrap();
    assert_eq!(db.value("SELECT max(id) AS v FROM validator.audit_verdicts").await, 4);
    db.finish().await;
}

/// Epoch 4's lines: closed after the three settled epochs over settlements 7 and 8.
const FOURTH: [Line; 2] = [(A, 5, 50, 50, 0, 0), (B, 6, 2, 0, 2, 0)];

/// The migration refused: by `reason`, changing nothing.
async fn assert_refused(db: &TestDb, reason: &str, schema: &[String], rows: &[String]) {
    let refused = db.up(Some(OURS)).await.unwrap_err().to_string();
    assert!(refused.contains(reason), "{refused}");
    assert_eq!(schema_of(db).await, schema, "a refusal changes nothing");
    assert_eq!(validator_rows(db, "validator", None).await, rows);
    let namespaces = "SELECT count(*) AS v FROM pg_namespace WHERE nspname = 'validator_legacy'";
    assert_eq!(db.value(namespaces).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_accepts_one_unsettled_latest_summary() {
    // The old signer settles epoch 3 and closes epoch 4 in one tick: it is stopped while epoch
    // 4 is audited ok and waits for the boundary that pays it.
    let Some(db) = TestDb::before_feed("feed_unsettled").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    let before = validator_rows(&db, "validator", None).await;

    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);
    // Seeded as it is, with its verdict and no payout line: the endpoint signer settles it.
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await, before);
    let last = "SELECT encode(hash, 'hex') AS v FROM validator.summaries ORDER BY epoch DESC";
    assert_eq!(db.lines(last).await[0], hex(&fourth));
    let lines = "SELECT count(*) AS v FROM validator.epoch_payouts WHERE epoch = 1799";
    assert_eq!(db.value(lines).await, 0);
    let ok = "SELECT count(*) AS v FROM validator.audit_verdicts WHERE epoch = 1799 AND ok";
    assert_eq!(db.value(ok).await, 1);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_refuses_two_unsettled_summaries() {
    let Some(db) = TestDb::before_feed("feed_two_unsettled").await else { return };
    let (c, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    settle(&db, c, 9, (A, 5), 30).await;
    let fifth = [(A, 5, 30, 0, 30, 0)];
    close_legacy(&db, 5, Some((fourth, 8)), &fifth).await;
    let schema = schema_of(&db).await;
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_summary_unsettled", &schema, &before).await;
    let refused = db.up(Some(OURS)).await.unwrap_err().to_string();
    assert!(refused.contains("epochs 1799 and 2159 are both not settled"), "{refused}");

    // Codex pass 2: one line of two stored (a signer stopped half way) is not settled either,
    // in the latest summary or the one before; B's balance would be left out of the next close.
    pay_legacy(&db, 4, fourth, &FOURTH[..1]).await;
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_payouts_incomplete", &schema, &before).await;
    let refused = db.up(Some(OURS)).await.unwrap_err().to_string();
    assert!(refused.contains("epoch 1799 has 2 lines and 1 payout lines"), "{refused}");
    // Its predecessor settled whole, the latest migrates unsettled.
    pay_legacy(&db, 4, fourth, &FOURTH).await;
    let settled = validator_rows(&db, "validator", None).await;
    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await, settled);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_refuses_a_latest_summary_settled_in_part() {
    let Some(db) = TestDb::before_feed("feed_part").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    pay_legacy(&db, 4, fourth, &FOURTH[1..]).await;
    let schema = schema_of(&db).await;
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_payouts_incomplete", &schema, &before).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_checks_the_summary_before_a_settled_latest_one() {
    // Codex pass 4: the check stopped at a settled latest summary, and the one before it, which
    // the next close starts from too, was copied as it was.
    let Some(db) = TestDb::before_feed("feed_predecessor").await else { return };
    three_settled_epochs(&db).await;
    let schema = schema_of(&db).await;
    let another = format!(
        "UPDATE validator.epoch_payouts SET hotkey = {} WHERE epoch = 1079 AND hotkey = {}",
        bytea(&NOBODY),
        bytea(&A)
    );
    db.sql(&another).await.unwrap();
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_payouts_incomplete", &schema, &before).await;
    let refused = db.up(Some(OURS)).await.unwrap_err().to_string();
    assert!(refused.contains("epoch 1079 has 2 lines and 1 payout lines"), "{refused}");
    // With none of its lines it is unsettled, and only the latest may be.
    db.sql("DELETE FROM validator.epoch_payouts WHERE epoch = 1079").await.unwrap();
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_summary_unsettled", &schema, &before).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_migration_goes_up_again_on_the_session_it_went_down_on() {
    // Codex pass 4: its temporary function outlived the migration on its session, and a second
    // `up` there failed to create it again.
    let Some(db) = TestDb::before_feed("feed_up_down_up").await else { return };
    let mut harness = AsyncMigrationHarness::new(db.raw().await);
    tokio::task::block_in_place(|| {
        assert_eq!(harness.run_pending_migrations(MIGRATIONS).unwrap().len(), 1);
        harness.revert_last_migration(MIGRATIONS).unwrap();
        assert_eq!(harness.run_pending_migrations(MIGRATIONS).unwrap().len(), 1);
    });
    drop(harness);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_refuses_payout_lines_that_are_not_the_settlement_of_the_summary() {
    // Codex pass 3: lines were matched by UID and claim under the summary's hash only, yet
    // every line of the epoch was copied. Each case below is refused, and with the right lines
    // the same ledger migrates.
    let Some(db) = TestDb::before_feed("feed_not_the_settlement").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    let schema = schema_of(&db).await;
    let refused = async |lines: &[Line], hash: [u8; 32]| {
        pay_legacy(&db, 4, hash, lines).await;
        let before = validator_rows(&db, "validator", None).await;
        assert_refused(&db, "legacy_payouts_incomplete", &schema, &before).await;
        db.sql("DELETE FROM validator.epoch_payouts WHERE epoch = 1799").await.unwrap();
    };
    // Lines under another hash only: the summary looked unsettled, and was seeded with them.
    refused(&FOURTH, [0x44; 32]).await;
    // B's UID under another hotkey, with B's claim.
    refused(&[FOURTH[0], (NOBODY, 6, 2, 0, 2, 0)], fourth).await;
    // B's balance split between carry and write-off: the payout core writes off all or none.
    refused(&[FOURTH[0], (B, 6, 2, 0, 1, 1)], fourth).await;
    // Amounts that do not add up to the claim.
    refused(&[FOURTH[0], (B, 6, 2, 0, 1, 0)], fourth).await;
    // No line left: epoch 1799 is unsettled and audited ok.
    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_refuses_a_latest_summary_that_does_not_read_as_one() {
    // Codex pass 3: `{}` has no `miners`, and the shape check read NULL as passing: seeded as a
    // summary with no lines, which the endpoint signer cannot parse.
    let Some(db) = TestDb::before_feed("feed_shapeless").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    let schema = schema_of(&db).await;
    let stored = format!(
        "SELECT convert_from(bytes, 'UTF8') AS v FROM validator.summaries WHERE hash = {}",
        bytea(&fourth)
    );
    let full = db.lines(&stored).await.remove(0);
    let no_claim = full.replacen("\"claim\":", "\"claimed\":", 1);
    assert_ne!(no_claim, full);
    // Codex pass 4: a leading `1` is a zero byte base58 drops, so SQL read the same key from an
    // address the signer's parser refuses; nor did it check the checksum.
    let address = full.split("\"hotkey\":\"").nth(1).unwrap().split('"').next().unwrap();
    let padded = full.replacen(address, &format!("1{address}"), 1);
    let last = address.chars().last().unwrap();
    let other = if last == '2' { '3' } else { '2' };
    let summed = full.replacen(address, &format!("{}{other}", &address[..address.len() - 1]), 1);
    let cases = ["{}".to_string(), "{\"miners\":{}}".to_string(), no_claim, padded, summed];
    for bytes in cases {
        let stored = format!(
            "UPDATE validator.summaries SET bytes = convert_to('{}', 'UTF8') WHERE epoch = 1799",
            bytes.replace('\'', "''")
        );
        db.sql(&stored).await.unwrap();
        let before = validator_rows(&db, "validator", None).await;
        assert_refused(&db, "legacy_summary_unreadable", &schema, &before).await;
    }
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unaudited_legacy_summary_is_refused_by_the_migration() {
    let Some(db) = TestDb::before_feed("feed_unaudited").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    let schema = schema_of(&db).await;
    let verdict = |ok: bool, at: u64| {
        format!(
            "INSERT INTO validator.audit_verdicts (epoch, hash, ok, reason, auditor_sig, at_ms) \
             VALUES (1799, {}, {ok}, 'audit', '\\x00', {at})",
            bytea(&fourth)
        )
    };
    // A later verdict failed it: its row is not sent.
    db.sql(&verdict(false, NOW + 9)).await.unwrap();
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_summary_unaudited", &schema, &before).await;
    let refused = db.up(Some(OURS)).await.unwrap_err().to_string();
    assert!(refused.contains("the summary of epoch 1799 is not settled"), "{refused}");
    // Not audited yet: the operator waits for the auditor.
    db.sql("DELETE FROM validator.audit_verdicts WHERE epoch = 1799").await.unwrap();
    let before = validator_rows(&db, "validator", None).await;
    assert_refused(&db, "legacy_summary_unaudited", &schema, &before).await;
    // Passed by a later audit, it migrates.
    db.sql(&verdict(true, NOW + 10)).await.unwrap();
    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_migration_refuses_legacy_rows_without_their_validator() {
    let Some(db) = TestDb::before_feed("feed_nameless").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let refused = db.up(None).await.unwrap_err().to_string();
    assert!(refused.contains("name the validator they belong to"), "{refused}");
    assert_eq!(validator_rows(&db, "validator", None).await.len(), 13, "nothing changed");
    // A latest summary with no lines stores no payout lines: it is settled as it is.
    let empty = close_legacy(&db, 4, Some((third, 6)), &[]).await;
    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);
    let last = "SELECT encode(hash, 'hex') AS v FROM validator.summaries ORDER BY epoch DESC";
    assert_eq!(db.lines(last).await[0], hex(&empty));
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ledger_no_validator_wrote_to_needs_no_reference() {
    let Some(db) = TestDb::new("feed_fresh").await else { return };
    assert_eq!(db.value("SELECT count(*) AS v FROM validator.reference").await, 0);
    // Control names it later, with the endpoint's role.
    let name = format!("INSERT INTO validator.reference (hotkey) VALUES ({})", bytea(&OURS));
    db.as_role("sn46_feed", &name).await.unwrap();
    assert!(db.as_role("sn46_feed", &name).await.is_err(), "one reference");
    // Codex pass 3: another validator's first summary while the reference has none left a
    // ledger whose reference could not be named again (control names it at every start).
    let refused = feed(&db, first_summary(OTHER, [9; 32])).await.unwrap_err().to_string();
    assert!(refused.contains("reference_has_no_checkpoint"), "{refused}");
    feed(&db, first_summary(OURS, [4; 32])).await.unwrap();
    feed(&db, first_summary(OTHER, [9; 32])).await.unwrap();
    let again = format!(
        "INSERT INTO validator.reference (hotkey) VALUES ({}) ON CONFLICT (one) DO UPDATE SET \
         hotkey = EXCLUDED.hotkey WHERE reference.hotkey <> EXCLUDED.hotkey",
        bytea(&OURS)
    );
    assert_eq!(feed(&db, again).await.unwrap(), 0, "named again at a restart");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_summary_waits_for_a_reference_named_meanwhile() {
    // The first-summary check and the naming of a reference go one at a time: while a reference
    // is being named, another validator's first summary waits for it, then sees it and is
    // refused (it went in unchecked before).
    let Some(db) = TestDb::new("feed_first_race").await else { return };
    let mut naming = db.raw().await;
    let name = format!("INSERT INTO validator.reference (hotkey) VALUES ({})", bytea(&OURS));
    for statement in ["BEGIN".to_string(), "SET LOCAL ROLE sn46_feed".to_string(), name] {
        diesel::sql_query(statement).execute(&mut naming).await.unwrap();
    }
    let storing = tokio::spawn({
        let mut other = db.raw().await;
        async move {
            diesel::sql_query("SET ROLE sn46_feed").execute(&mut other).await.unwrap();
            let first = first_summary(OTHER, [9; 32]);
            diesel::sql_query(first).execute(&mut other).await.map_err(|e| e.to_string())
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!storing.is_finished(), "the first summary waits for the naming");
    diesel::sql_query("COMMIT").execute(&mut naming).await.unwrap();
    let refused = storing.await.unwrap().unwrap_err();
    assert!(refused.contains("reference_has_no_checkpoint"), "{refused}");
    db.finish().await;
}

/// A statement as the endpoint's role runs it.
async fn feed(db: &TestDb, statement: String) -> Result<usize, diesel::result::Error> {
    db.as_role("sn46_feed", &statement).await
}

/// Control records epoch `n` at a boundary: its watermark (taken at the journal's top, under
/// the epoch lock) and the work set that ends there. Returns the rows each insert wrote.
async fn record(db: &TestDb, n: u64, from_seq: u64, to_seq: u64, at: u64) -> (usize, usize) {
    let rows = to_seq - from_seq;
    let (key, sha) = (key(n), bytea(&[u8::try_from(n).unwrap(); 32]));
    let mark = format!(
        "INSERT INTO validator.epoch_watermarks VALUES ({key}, {to_seq}, {at}) \
         ON CONFLICT DO NOTHING"
    );
    let work = format!(
        "INSERT INTO validator.epoch_work VALUES ({key}, {from_seq}, {to_seq}, {rows}, \
         '\\x00', {sha}, {at}) ON CONFLICT DO NOTHING"
    );
    (feed(db, mark).await.unwrap(), feed(db, work).await.unwrap())
}

/// The auditor's verdict on `validator`'s summary of epoch 4, as the endpoint stores it.
fn verdict(validator: [u8; 32], hash: [u8; 32], ok: bool) -> String {
    format!(
        "INSERT INTO validator.audit_verdicts (validator, epoch, hash, ok, reason, auditor_sig, \
         at_ms) VALUES ({}, 1799, {}, {ok}, '', '\\x00', 9)",
        bytea(&validator),
        bytea(&hash)
    )
}

/// A validator's first summary, of epoch 4, as the endpoint stores it: it continues none.
fn first_summary(validator: [u8; 32], hash: [u8; 32]) -> String {
    format!(
        "INSERT INTO validator.summaries (validator, epoch, hash, bytes, signer_sig) VALUES \
         ({}, 1799, {}, '\\x7b7d', '\\x00')",
        bytea(&validator),
        bytea(&hash)
    )
}

/// The summary of epoch 4 as the endpoint stores it for `validator`, continuing `previous`.
fn new_summary(validator: [u8; 32], hash: [u8; 32], previous: ([u8; 32], u64, [u8; 32])) -> String {
    format!(
        "INSERT INTO validator.summaries (validator, epoch, hash, previous, bytes, signer_sig, \
         previous_validator, previous_epoch) VALUES ({}, 1799, {}, {}, '\\x7b7d', '\\x00', {}, {})",
        bytea(&validator),
        bytea(&hash),
        bytea(&previous.2),
        bytea(&previous.0),
        previous.1
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn down_restores_the_legacy_schema_and_keeps_later_settlements() {
    let Some(db) = TestDb::before_feed("feed_down").await else { return };
    let (c, third) = three_settled_epochs(&db).await;
    let schema = schema_of(&db).await;
    for line in [
        "grant on ledger.settlements to sn46_audit: SELECT",
        "grant on validator.summaries to sn46_validator: INSERT",
        "relation validator.audit_verdicts_id_seq S",
    ] {
        assert!(schema.iter().any(|l| l == line), "the schema read sees {line}: {schema:#?}");
    }
    let validator = validator_rows(&db, "validator", None).await;
    let settlements = rows(&db, "ledger.settlements", "ledger_seq").await;
    let pending = format!("SELECT pending::BIGINT AS v FROM ledger.miner_balance({})", bytea(&A));
    assert_eq!(db.value(&pending).await, 50);
    db.up(Some(OURS)).await.unwrap();

    // After the cutover: a settlement lands, control records epoch 4 with its work set, both
    // validators close it (the other starts from ours), the other's is settled (ours is not:
    // a paid epoch of ours would refuse the way back), and keys are bound.
    settle(&db, c, 9, (A, 5), 70).await;
    feed(&db, "INSERT INTO validator.epoch_watermarks VALUES (1799, 9, 5)".into()).await.unwrap();
    let work = format!(
        "INSERT INTO validator.epoch_work VALUES (1799, 6, 9, 3, '\\x01', {}, 5)",
        bytea(&[3; 32])
    );
    feed(&db, work).await.unwrap();
    feed(&db, new_summary(OURS, [4; 32], (OURS, 1439, third))).await.unwrap();
    feed(&db, new_summary(OTHER, [5; 32], (OURS, 1439, third))).await.unwrap();
    // The auditor refused ours, so its row was never sent; the other's passed and paid.
    feed(&db, verdict(OURS, [4; 32], false)).await.unwrap();
    feed(&db, verdict(OTHER, [5; 32], true)).await.unwrap();
    let line = format!(
        "INSERT INTO validator.epoch_payouts VALUES ({}, 1799, 5, {}, 120, 120, 0, 0, 2, {})",
        bytea(&OTHER),
        bytea(&A),
        bytea(&[5; 32])
    );
    feed(&db, line).await.unwrap();
    let key = |k: u8| bytea(&[k; 32]);
    let binding =
        format!("INSERT INTO validator.bindings VALUES ({}, {}, {}, 1, 5)", key(1), key(6), key(7));
    feed(&db, binding).await.unwrap();
    let commit =
        format!("INSERT INTO validator.commits VALUES ({}, 1799, {}, 7, NULL)", key(1), key(8));
    feed(&db, commit).await.unwrap();

    db.down().await.unwrap();

    // Today's schema to the last grant, with every row of before as it was.
    assert_eq!(schema_of(&db).await, schema);
    assert_eq!(validator_rows(&db, "validator", None).await, validator);
    // No settlement is touched, and the one appended after `up` is there and payable: it lies
    // after the last summary's watermark, where the old signer's next close starts.
    let after = rows(&db, "ledger.settlements", "ledger_seq").await;
    assert_eq!(after[..8], settlements[..]);
    assert_eq!(after.len(), 9);
    let unpaid = "SELECT count(*) AS v FROM ledger.settlements WHERE owed = 70 AND ledger_seq > \
                  (SELECT w.to_seq FROM validator.epoch_watermarks w WHERE w.epoch = \
                  (SELECT max(s.epoch) FROM validator.summaries s))";
    assert_eq!(db.value(unpaid).await, 1);
    assert_eq!(db.value(&pending).await, 50 + 70, "the miner is shown it as pending");
    // What the endpoint wrote is set aside whole, never dropped.
    let kept = |table: &str| format!("SELECT count(*) AS v FROM validator_feed_kept.{table}");
    assert_eq!(db.value(&kept("summaries")).await, 3 + 2, "ours of before and the two new");
    assert_eq!(db.value(&kept("epoch_payouts")).await, 7 + 1);
    assert_eq!(db.value(&kept("audit_verdicts")).await, 3 + 2);
    for table in ["epoch_work", "bindings", "commits", "reference"] {
        assert_eq!(db.value(&kept(table)).await, 1, "{table}");
    }
    let idle = "SELECT idle_epochs AS v FROM validator_feed_kept.epoch_payouts WHERE epoch = 1799";
    assert_eq!(db.value(idle).await, 2);
    assert_eq!(
        db.value("SELECT to_seq AS v FROM validator.epoch_watermarks WHERE epoch = 1799").await,
        9
    );
    for role in sn46_ledger::db::ROLES {
        let read = db.as_role(role, "SELECT 1 FROM validator_feed_kept.summaries").await;
        assert!(read.is_err(), "{role} reads what was set aside");
    }
    // The old signer goes on: it closes epoch 4 on the watermark recorded for it.
    let lines = [(A, 5, 120, 120, 0, 0)];
    let fourth = close_legacy(&db, 4, Some((third, 6)), &lines).await;
    pay_legacy(&db, 4, fourth, &lines).await;
    assert_eq!(db.value(&pending).await, 0);
    // And the way forward stays open: what was set aside has to be moved away first.
    assert_eq!(db.up(Some(OURS)).await.unwrap(), 1);
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await.len(), 13 + 3);
    let refused = db.down().await.unwrap_err();
    assert!(refused.contains("validator_feed_kept"), "{refused}");
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await.len(), 13 + 3, "still up");
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn down_refuses_once_a_new_format_epoch_has_paid() {
    let Some(db) = TestDb::before_feed("feed_down_paid").await else { return };
    let (c, third) = three_settled_epochs(&db).await;
    db.up(Some(OURS)).await.unwrap();
    // Our validator closes epoch 4 through the endpoint and stores its payout lines.
    settle(&db, c, 9, (A, 5), 70).await;
    feed(&db, "INSERT INTO validator.epoch_watermarks VALUES (1799, 9, 5)".into()).await.unwrap();
    feed(&db, new_summary(OURS, [4; 32], (OURS, 1439, third))).await.unwrap();
    let line = format!(
        "INSERT INTO validator.epoch_payouts VALUES ({}, 1799, 5, {}, 120, 120, 0, 0, 2, {})",
        bytea(&OURS),
        bytea(&A),
        bytea(&[4; 32])
    );
    feed(&db, line).await.unwrap();
    let schema = schema_of(&db).await;
    let ours = validator_rows(&db, "validator", Some(OURS)).await;

    // The old signer would start after epoch 3's watermark and claim epoch 4's work again.
    let refused = db.down().await.unwrap_err();
    assert!(refused.contains("epoch 1799 may have paid"), "{refused}");
    assert!(refused.contains("Keep the endpoint signer and fix forward"), "{refused}");
    assert_eq!(schema_of(&db).await, schema, "a refusal changes nothing");
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await, ours);
    assert_eq!(validator_rows(&db, "validator_legacy", None).await.len(), 13);
    let kept = "SELECT count(*) AS v FROM pg_namespace WHERE nspname = 'validator_feed_kept'";
    assert_eq!(db.value(kept).await, 0);
    db.finish().await;
}

/// After the cutover our validator closes epoch 4 through the endpoint. Returns the statement
/// that stores its payout line.
async fn ours_closes_the_fourth(db: &TestDb) -> String {
    let (c, third) = three_settled_epochs(db).await;
    db.up(Some(OURS)).await.unwrap();
    settle(db, c, 9, (A, 5), 70).await;
    feed(db, "INSERT INTO validator.epoch_watermarks VALUES (1799, 9, 5)".into()).await.unwrap();
    feed(db, new_summary(OURS, [4; 32], (OURS, 1439, third))).await.unwrap();
    format!(
        "INSERT INTO validator.epoch_payouts VALUES ({}, 1799, 5, {}, 120, 120, 0, 0, 2, {})",
        bytea(&OURS),
        bytea(&A),
        bytea(&[4; 32])
    )
}

/// `down` refused and changed nothing: the per-validator tables stand, nothing was set aside.
async fn assert_still_up(db: &TestDb, refused: Result<(), String>, rows: &[String]) {
    let refused = refused.unwrap_err();
    assert!(refused.contains("epoch 1799 may have paid"), "{refused}");
    assert_eq!(validator_rows(db, "validator", Some(OURS)).await, rows);
    assert_eq!(validator_rows(db, "validator_legacy", None).await.len(), 13);
    let kept = "SELECT count(*) AS v FROM pg_namespace WHERE nspname = 'validator_feed_kept'";
    assert_eq!(db.value(kept).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn down_refuses_a_paid_epoch_of_ours_whoever_the_reference_is_now() {
    // Codex review: the guard looked only at the reference of the moment. Control names another
    // reference after ours paid epoch 4; the old signer is still ours, and would still start
    // after epoch 3 and claim epoch 4's work again.
    let Some(db) = TestDb::before_feed("feed_down_reference").await else { return };
    let line = ours_closes_the_fourth(&db).await;
    feed(&db, line).await.unwrap();
    feed(&db, first_summary(OTHER, [9; 32])).await.unwrap();
    let other = format!("UPDATE validator.reference SET hotkey = {}", bytea(&OTHER));
    assert_eq!(feed(&db, other).await.unwrap(), 1);
    let ours = validator_rows(&db, "validator", Some(OURS)).await;
    assert_still_up(&db, db.down().await, &ours).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn down_knows_whose_the_old_signer_is_with_no_summary_of_before() {
    // Codex pass 2: a ledger with no summary yet is migrated for our validator, which pays its
    // first epoch; control then names another reference. Nothing of before names ours, yet the
    // old signer is ours and would start from the journal's first settlement.
    let refused = |down: Result<(), String>| {
        let refused = down.unwrap_err();
        assert!(refused.contains("epoch 1799 may have paid"), "{refused}");
    };
    let other = format!("UPDATE validator.reference SET hotkey = {}", bytea(&OTHER));
    let Some(db) = TestDb::before_feed("feed_down_owner").await else { return };
    db.up(Some(OURS)).await.unwrap();
    feed(&db, first_summary(OURS, [4; 32])).await.unwrap();
    feed(&db, verdict(OURS, [4; 32], true)).await.unwrap();
    feed(&db, first_summary(OTHER, [9; 32])).await.unwrap();
    assert_eq!(feed(&db, other.clone()).await.unwrap(), 1);
    refused(db.down().await);
    assert_eq!(db.value("SELECT count(*) AS v FROM validator.summaries").await, 2, "still up");
    db.finish().await;
    // Migrated with no validator named, the old signer could be anybody's: any counts.
    let Some(db) = TestDb::before_feed("feed_down_nameless").await else { return };
    db.up(None).await.unwrap();
    feed(&db, first_summary(OURS, [4; 32])).await.unwrap();
    feed(&db, verdict(OURS, [4; 32], true)).await.unwrap();
    feed(&db, first_summary(OTHER, [9; 32])).await.unwrap();
    let name = format!("INSERT INTO validator.reference (hotkey) VALUES ({})", bytea(&OTHER));
    feed(&db, name).await.unwrap();
    refused(db.down().await);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn down_refuses_an_audited_epoch_whose_payout_lines_are_not_stored_yet() {
    // Codex review: no payout lines is not "never paid". The signer sends the row once the
    // auditor's verdict is ok, the chain pays it at the boundary, and the lines are stored only
    // after that: a signer stopped in between has paid and stored none.
    let Some(db) = TestDb::before_feed("feed_down_audited").await else { return };
    ours_closes_the_fourth(&db).await;
    feed(&db, verdict(OURS, [4; 32], true)).await.unwrap();
    let ours = validator_rows(&db, "validator", Some(OURS)).await;
    assert_still_up(&db, db.down().await, &ours).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn down_refuses_once_the_endpoint_settled_a_seeded_summary() {
    // Epoch 4 was seeded unsettled. Before the endpoint signer settles it the way back is open,
    // and the old signer settles it as it would have.
    let Some(db) = TestDb::before_feed("feed_down_seeded").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    let fourth = close_legacy(&db, 4, Some((third, 6)), &FOURTH).await;
    let before = validator_rows(&db, "validator", None).await;
    db.up(Some(OURS)).await.unwrap();
    db.down().await.unwrap();
    assert_eq!(validator_rows(&db, "validator", None).await, before);
    db.sql("DROP SCHEMA validator_feed_kept CASCADE").await.unwrap();
    // Up again, and the endpoint signer stores epoch 4's payout lines: the old signer would
    // settle it a second time, so the way back is refused.
    db.up(Some(OURS)).await.unwrap();
    for (hotkey, uid, claim, credited, carried, idle) in [(A, 5, 50, 50, 0, 0), (B, 6, 2, 0, 2, 1)]
    {
        let line = format!(
            "INSERT INTO validator.epoch_payouts VALUES ({}, 1799, {uid}, {}, {claim}, \
             {credited}, {carried}, 0, {idle}, {})",
            bytea(&OURS),
            bytea(&hotkey),
            bytea(&fourth)
        );
        feed(&db, line).await.unwrap();
    }
    let ours = validator_rows(&db, "validator", Some(OURS)).await;
    let refused = db.down().await.unwrap_err();
    assert!(refused.contains("epoch 1799 may have paid"), "{refused}");
    assert_eq!(validator_rows(&db, "validator", Some(OURS)).await, ours);
    assert_eq!(validator_rows(&db, "validator_legacy", None).await, before);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn down_waits_for_a_payout_line_being_written_and_then_sees_it() {
    // Codex review: a payout line not yet committed when `down` looked, committed while it
    // waited for the table, went aside with the rest and the old signer claimed the work again.
    let Some(db) = TestDb::before_feed("feed_down_race").await else { return };
    let line = ours_closes_the_fourth(&db).await;
    let ours = validator_rows(&db, "validator", Some(OURS)).await;
    let mut writer = db.raw().await;
    diesel::sql_query("BEGIN").execute(&mut writer).await.unwrap();
    diesel::sql_query(line).execute(&mut writer).await.unwrap();
    let db = std::sync::Arc::new(db);
    let down = tokio::spawn({
        let db = std::sync::Arc::clone(&db);
        async move { db.down().await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
    assert!(!down.is_finished(), "it waits for the writer");
    diesel::sql_query("COMMIT").execute(&mut writer).await.unwrap();
    let refused = down.await.unwrap();
    let db = std::sync::Arc::try_unwrap(db).ok().unwrap();
    let with_line = validator_rows(&db, "validator", Some(OURS)).await;
    assert_eq!(with_line.len(), ours.len() + 1, "the line is stored, not set aside");
    assert_still_up(&db, refused, &with_line).await;
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn earnings_are_the_same_before_and_after() {
    let Some(db) = TestDb::before_feed("feed_earnings").await else { return };
    three_settled_epochs(&db).await;
    let mut before = Vec::new();
    for miner in [A, B, C, NOBODY] {
        before.push(earnings(&db, miner).await);
    }
    // The fixture says something: A's excess and pending, B's dust, C paid in full.
    let balance = |hotkey: [u8; 32], column: &'static str| {
        format!("SELECT {column}::BIGINT AS v FROM ledger.miner_balance({})", bytea(&hotkey))
    };
    for (miner, column, value) in [
        (A, "owed", 1450),
        (A, "paid", 1420),
        (A, "excess", 20),
        (A, "queued", 0),
        (A, "pending", 50),
        (B, "owed", 5),
        (B, "paid", 0),
        (B, "written_off", 3),
        (B, "pending", 2),
        (C, "paid", 500),
        (C, "pending", 0),
        (NOBODY, "owed", 0),
    ] {
        assert_eq!(db.value(&balance(miner, column)).await, value, "{column}");
    }
    assert_eq!(before[0].len(), 1 + 1 + 3, "A: a day of work, a balance, three lines");
    assert_eq!(before[1].len(), 1 + 1 + 3);
    assert_eq!(before[2].len(), 1 + 1 + 1);

    db.up(Some(OURS)).await.unwrap();

    for (miner, was) in [A, B, C, NOBODY].into_iter().zip(&before) {
        assert_eq!(&earnings(&db, miner).await, was);
    }
    // Control still may call them, and still reads no payout line itself.
    for call in ["miner_owed($1, 0::BIGINT)", "miner_balance($1)", "miner_payouts($1, 5)"] {
        let call = format!("SELECT * FROM ledger.{}", call.replace("$1", &bytea(&A)));
        db.as_role("sn46_control", &call).await.unwrap();
    }
    assert!(db.as_role("sn46_control", "SELECT 1 FROM validator.epoch_payouts").await.is_err());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_validator_settled_further_does_not_move_our_miners_balance() {
    let Some(db) = TestDb::before_feed("feed_second").await else { return };
    let (c, _) = three_settled_epochs(&db).await;
    db.up(Some(OURS)).await.unwrap();
    let ours = [earnings(&db, A).await, earnings(&db, B).await, earnings(&db, C).await];

    // Another validator holds lines for the epochs we settled, credited otherwise, and has
    // settled epoch 4 (watermark 8), which we have not.
    db.sql("INSERT INTO validator.epoch_watermarks VALUES (1799, 8, 5)").await.unwrap();
    let line = |validator: [u8; 32], n: u64, miner: ([u8; 32], u16), amounts: (u64, u64)| {
        format!(
            "INSERT INTO validator.epoch_payouts VALUES ({}, {}, {}, {}, {}, {}, 0, 0, 0, {})",
            bytea(&validator),
            key(n),
            miner.1,
            bytea(&miner.0),
            amounts.0,
            amounts.1,
            bytea(&[0; 32])
        )
    };
    for (n, miner, amounts) in [
        (1, (A, 5), (900, 900)),
        (3, (C, 7), (500, 777)),
        (4, (A, 5), (50, 50)),
        (4, (B, 6), (5, 5)),
    ] {
        db.as_role("sn46_feed", &line(OTHER, n, miner, amounts)).await.unwrap();
    }
    for (miner, was) in [A, B, C].into_iter().zip(&ours) {
        assert_eq!(&earnings(&db, miner).await, was, "another validator's lines are not ours");
    }
    // The same fixture through the public page: it counts our lines.
    let mut book = sn46_ledger::miners::MinerBook::new();
    let now = i64::try_from(NOW).unwrap();
    book.refresh(&db.ledger, now).await.unwrap();
    let page = book.json(now);
    let credited = |uid: u64| {
        let miners = page["miners"].as_array().unwrap();
        let miner = miners.iter().find(|m| m["uid"] == uid).unwrap();
        miner["all_time"]["credited_units"].clone()
    };
    assert_eq!((credited(5), credited(6), credited(7)), ("1420".into(), "0".into(), "500".into()));

    // And through reconcile: paying within the settlements is no overpayment because another
    // validator also paid.
    let found = db.ledger.reconcile().await.unwrap();
    assert_eq!(found.miners_overpaid, vec![C], "777 of 500, by the other validator alone");

    // When ours settles epoch 4, the balance moves: by our line, at our watermark.
    settle(&db, c, 9, (A, 5), 70).await;
    db.as_role("sn46_feed", &line(OURS, 4, (A, 5), (50, 40))).await.unwrap();
    let balance = |column: &'static str| {
        format!("SELECT {column}::BIGINT AS v FROM ledger.miner_balance({})", bytea(&A))
    };
    assert_eq!(db.value(&balance("paid")).await, 1420 + 40);
    assert_eq!(db.value(&balance("pending")).await, 70, "after watermark 8");
    let newest = format!("SELECT credited AS v FROM ledger.miner_payouts({}, 1)", bytea(&A));
    assert_eq!(db.value(&newest).await, 40);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_watermark_is_recorded_for_each_missed_boundary() {
    let Some(db) = TestDb::new("feed_late").await else { return };
    let c = customer(&db).await;
    settle(&db, c, 1, (A, 5), 10).await;
    let top = db.ledger.epoch_watermark().await.unwrap();
    assert_eq!(record(&db, 10, 0, top, 100).await, (1, 1));

    // Control is away over the boundaries of epochs 11 and 12 while settlements land, and back
    // at 13's: each missed boundary gets its watermark, oldest first, at the sequence of now.
    settle(&db, c, 2, (A, 5), 10).await;
    settle(&db, c, 3, (B, 6), 0).await;
    let top = db.ledger.epoch_watermark().await.unwrap();
    assert_eq!(top, 3);
    assert_eq!(record(&db, 11, 1, top, 400).await, (1, 1), "the backlog");
    assert_eq!(record(&db, 12, top, top, 400).await, (1, 1), "empty");
    assert_eq!(record(&db, 13, top, top, 400).await, (1, 1), "the boundary it came back at");
    // Recorded once: a second control, or a retry, changes nothing.
    assert_eq!(record(&db, 11, 1, 2, 500).await, (0, 0));
    let recorded = db
        .lines(
            "SELECT format('%s (%s, %s] %s rows at %s', w.epoch, k.from_seq, w.to_seq, \
             k.rows_count, w.recorded_ms) AS v FROM validator.epoch_watermarks w \
             JOIN validator.epoch_work k USING (epoch) ORDER BY w.epoch",
        )
        .await;
    assert_eq!(
        recorded,
        vec![
            "3959 (0, 1] 1 rows at 100",
            "4319 (1, 3] 2 rows at 400",
            "4679 (3, 3] 0 rows at 400",
            "5039 (3, 3] 0 rows at 400"
        ]
    );
    // One contiguous sequence: every settlement in exactly one epoch's range.
    let claimed = "SELECT count(*) AS v FROM ledger.settlements s JOIN validator.epoch_work k \
                   ON s.ledger_seq > k.from_seq AND s.ledger_seq <= k.to_seq";
    assert_eq!(db.value(claimed).await, 3);

    // A boundary skipped and remembered after a later one was recorded cannot take settlements
    // the later epoch does not end after, nor may any watermark run backwards.
    assert_eq!(record(&db, 15, top, top, 600).await, (1, 1));
    settle(&db, c, 4, (A, 5), 10).await;
    let late = format!("INSERT INTO validator.epoch_watermarks VALUES ({}, 4, 700)", key(14));
    assert!(feed(&db, late).await.unwrap_err().to_string().contains("out of order"));
    let backwards = format!("INSERT INTO validator.epoch_watermarks VALUES ({}, 2, 700)", key(16));
    assert!(feed(&db, backwards).await.unwrap_err().to_string().contains("out of order"));
    assert_eq!(record(&db, 14, top, top, 700).await, (1, 1), "empty, between its neighbours");
    assert_eq!(record(&db, 16, top, 4, 700).await, (1, 1), "the next takes the settlement");
    // A work set starts at the watermark before its epoch's (Codex review): epoch 16's, at 3.
    let early = format!(
        "INSERT INTO validator.epoch_work VALUES ({}, 1, 4, 3, '\\x00', {}, 700)",
        key(18),
        bytea(&[0; 32])
    );
    feed(&db, format!("INSERT INTO validator.epoch_watermarks VALUES ({}, 4, 700)", key(18)))
        .await
        .unwrap();
    let refused = feed(&db, early).await.unwrap_err().to_string();
    assert!(refused.contains("not at the watermark before it (4)"), "{refused}");
    // A work set ends at its epoch's watermark, and nowhere else.
    feed(&db, format!("INSERT INTO validator.epoch_watermarks VALUES ({}, 4, 800)", key(17)))
        .await
        .unwrap();
    let short = format!(
        "INSERT INTO validator.epoch_work VALUES ({}, 3, 3, 0, '\\x00', {}, 800)",
        key(17),
        bytea(&[0; 32])
    );
    assert!(feed(&db, short).await.is_err());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_watermark_cannot_reach_into_a_later_epochs_work_set() {
    // Codex review: with epoch 10 at 1 and epoch 12 holding (1, 3], a watermark for epoch 11 at
    // 3 was in order, and its work set (1, 3] held the settlements epoch 12's already did.
    let Some(db) = TestDb::new("feed_late_overlap").await else { return };
    let c = customer(&db).await;
    settle(&db, c, 1, (A, 5), 10).await;
    assert_eq!(record(&db, 10, 0, 1, 100).await, (1, 1));
    settle(&db, c, 2, (A, 5), 10).await;
    settle(&db, c, 3, (B, 6), 10).await;
    assert_eq!(record(&db, 12, 1, 3, 300).await, (1, 1), "epoch 11's boundary was missed");
    let mark = |n: u64, to: u64| {
        format!("INSERT INTO validator.epoch_watermarks VALUES ({}, {to}, 400)", key(n))
    };
    for beyond in [2, 3] {
        let refused = feed(&db, mark(11, beyond)).await.unwrap_err().to_string();
        assert!(refused.contains("a later work set starts before it"), "{refused}");
    }
    // At the start of epoch 12's set it takes nothing, and 12's set still starts where 11 ends.
    assert_eq!(record(&db, 11, 1, 1, 400).await, (1, 1));
    // The other order: epoch 14's watermark is recorded, 13's slips in beneath it, and only
    // then is 14's work set built, from where 12 ended: it must start where 13 ends.
    settle(&db, c, 4, (A, 5), 10).await;
    feed(&db, mark(14, 4)).await.unwrap();
    feed(&db, mark(13, 4)).await.unwrap();
    let work = |n: u64, from: u64, to: u64| {
        format!(
            "INSERT INTO validator.epoch_work VALUES ({}, {from}, {to}, 0, '\\x00', {}, 500)",
            key(n),
            bytea(&[0; 32])
        )
    };
    let refused = feed(&db, work(14, 3, 4)).await.unwrap_err().to_string();
    assert!(refused.contains("not at the watermark before it (4)"), "{refused}");
    feed(&db, work(13, 3, 4)).await.unwrap();
    feed(&db, work(14, 4, 4)).await.unwrap();
    let twice = "SELECT count(*) AS v FROM (SELECT s.ledger_seq FROM ledger.settlements s \
                 JOIN validator.epoch_work k ON s.ledger_seq > k.from_seq \
                 AND s.ledger_seq <= k.to_seq GROUP BY s.ledger_seq HAVING count(*) <> 1) x";
    assert_eq!(db.value(twice).await, 0, "every settlement in exactly one work set");
    assert_eq!(db.value("SELECT count(*) AS v FROM validator.epoch_work").await, 5);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_reference_is_a_validator_whose_whole_chain_is_its_own() {
    // Codex review: a validator that started from another's checkpoint has no payout lines for
    // the epochs before it; as the reference it would show miners as never paid for them.
    let Some(db) = TestDb::before_feed("feed_reference_own").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    db.up(Some(OURS)).await.unwrap();
    let name = |who: [u8; 32]| format!("UPDATE validator.reference SET hotkey = {}", bytea(&who));
    let whose = "SELECT encode(hotkey, 'hex') AS v FROM validator.reference";
    let paid = format!("SELECT paid::BIGINT AS v FROM ledger.miner_balance({})", bytea(&A));
    feed(&db, new_summary(OTHER, [5; 32], (OURS, 1439, third))).await.unwrap();
    let refused = feed(&db, name(OTHER)).await.unwrap_err().to_string();
    assert!(refused.contains("reference_chain_not_its_own"), "{refused}");
    assert!(refused.contains("epoch 1799 continues another validator's"), "{refused}");
    assert_eq!(db.lines(whose).await, vec![hex(&OURS)]);
    assert_eq!(db.value(&paid).await, 1420, "the history is still shown");
    // A validator with a chain of its own may be named, and may then not leave it.
    let alone = [3; 32];
    // Codex pass 2: not before it has a summary to go on from. With none it would close from
    // the journal's start, over the work the summaries of before paid.
    let refused = feed(&db, name(alone)).await.unwrap_err().to_string();
    assert!(refused.contains("reference_has_no_checkpoint"), "{refused}");
    feed(&db, first_summary(alone, [6; 32])).await.unwrap();
    assert_eq!(feed(&db, name(alone)).await.unwrap(), 1);
    let leaves = new_summary(alone, [7; 32], (OURS, 1439, third)).replace("1799, ", "2159, ");
    let refused = feed(&db, leaves).await.unwrap_err().to_string();
    assert!(refused.contains("the reference continues its own summaries only"), "{refused}");
    let stays = new_summary(alone, [7; 32], (alone, 1799, [6; 32])).replace("1799, ", "2159, ");
    feed(&db, stays).await.unwrap();
    // Ours, with every summary of before under it, may be named again.
    assert_eq!(feed(&db, name(OURS)).await.unwrap(), 1);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_with_a_stale_snapshot_cannot_record_a_boundary() {
    // Codex pass 2: two REPEATABLE READ transactions took their snapshots with epoch 10 at 1.
    // One recorded epoch 11 as (1, 2] and committed; the other, still seeing 10 as the epoch
    // before, recorded 12 as (1, 3]: settlement 2 in two work sets.
    let Some(db) = TestDb::new("feed_stale").await else { return };
    let c = customer(&db).await;
    settle(&db, c, 1, (A, 5), 10).await;
    assert_eq!(record(&db, 10, 0, 1, 100).await, (1, 1));
    settle(&db, c, 2, (A, 5), 10).await;
    settle(&db, c, 3, (B, 6), 10).await;
    let (mut first, mut second) = (db.raw().await, db.raw().await);
    let mark = |n: u64, to: u64| {
        format!("INSERT INTO validator.epoch_watermarks VALUES ({}, {to}, 400)", key(n))
    };
    let work = |n: u64, from: u64, to: u64| {
        format!(
            "INSERT INTO validator.epoch_work VALUES ({}, {from}, {to}, 0, '\\x00', {}, 500)",
            key(n),
            bytea(&[0; 32])
        )
    };
    for conn in [&mut first, &mut second] {
        for begin in [
            "BEGIN ISOLATION LEVEL REPEATABLE READ",
            "SET LOCAL ROLE sn46_feed",
            "SELECT 1 FROM validator.epoch_watermarks",
        ] {
            diesel::sql_query(begin).execute(conn).await.unwrap();
        }
    }
    for statement in [mark(11, 2), work(11, 1, 2), "COMMIT".to_string()] {
        diesel::sql_query(statement).execute(&mut first).await.unwrap();
    }
    let refused = diesel::sql_query(mark(12, 3)).execute(&mut second).await.unwrap_err();
    assert!(refused.to_string().contains("could not serialize access"), "{refused}");
    diesel::sql_query("ROLLBACK").execute(&mut second).await.unwrap();
    // Tried again it sees epoch 11, and its work set starts where that one ends.
    diesel::sql_query("BEGIN ISOLATION LEVEL REPEATABLE READ").execute(&mut second).await.unwrap();
    diesel::sql_query(mark(12, 3)).execute(&mut second).await.unwrap();
    let stale = diesel::sql_query(work(12, 1, 3)).execute(&mut second).await.unwrap_err();
    assert!(stale.to_string().contains("not at the watermark before it (2)"), "{stale}");
    diesel::sql_query("ROLLBACK").execute(&mut second).await.unwrap();
    // And were every check passed by, the table itself holds no settlement twice.
    diesel::sql_query("SET session_replication_role = replica").execute(&mut second).await.unwrap();
    let twice = diesel::sql_query(work(12, 1, 3)).execute(&mut second).await.unwrap_err();
    assert!(twice.to_string().contains("epoch_work_disjoint"), "{twice}");
    diesel::sql_query(work(12, 2, 3)).execute(&mut second).await.unwrap();
    diesel::sql_query(work(13, 3, 3)).execute(&mut second).await.unwrap();
    diesel::sql_query(work(14, 3, 3)).execute(&mut second).await.unwrap();
    // A miner's lines under one validator are read through one index.
    let index = "SELECT count(*) AS v FROM pg_indexes WHERE schemaname = 'validator' \
                 AND indexdef LIKE '%(validator, hotkey, epoch)'";
    assert_eq!(db.value(index).await, 1);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_summary_names_the_summary_it_continues_in_full() {
    let Some(db) = TestDb::before_feed("feed_previous").await else { return };
    let (_, third) = three_settled_epochs(&db).await;
    db.up(Some(OURS)).await.unwrap();
    // A lagging validator starts from the reference's latest settled summary; so does ours.
    feed(&db, new_summary(OTHER, [5; 32], (OURS, 1439, third))).await.unwrap();
    feed(&db, new_summary(OURS, [5; 32], (OURS, 1439, third))).await.unwrap();
    // Equal bytes and hash under two validators are two summaries: the next one says whose it
    // continues, and its credits are that validator's.
    let next = |previous: [u8; 32]| {
        new_summary(OTHER, [6; 32], (previous, 1799, [5; 32])).replace("1799, ", "2159, ")
    };
    // (The epoch of the row is the first `1799, `; the predecessor's stays.)
    assert!(next(OTHER).contains(&format!("{}, 1799)", bytea(&OTHER))));
    feed(&db, next(OTHER)).await.unwrap();
    let whose = "SELECT encode(previous_validator, 'hex') AS v FROM validator.summaries \
                 WHERE epoch = 2159";
    assert_eq!(db.lines(whose).await, vec![hex(&OTHER)]);
    // A summary nobody stored, a hash that is not that summary's, and half a name are refused.
    let third_validator = [3; 32];
    for refused in [
        new_summary(third_validator, [7; 32], (NOBODY, 1439, third)),
        new_summary(third_validator, [7; 32], (OURS, 1439, [8; 32])),
        new_summary(third_validator, [7; 32], (OURS, 1439, third))
            .replace(&format!("{}, 1439)", bytea(&OURS)), "NULL, 1439)"),
        new_summary(third_validator, [7; 32], (OURS, 1799, [5; 32])),
    ] {
        assert!(feed(&db, refused.clone()).await.is_err(), "{refused}");
    }
    db.finish().await;
}

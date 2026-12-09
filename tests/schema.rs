//! The schema, its roles and their grants.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::disallowed_macros, clippy::print_stdout, clippy::print_stderr)]

mod common;

use common::TestDb;

#[tokio::test(flavor = "multi_thread")]
async fn migrating_twice_applies_nothing_the_second_time() {
    let Some(db) = TestDb::new("migrating_twice").await else { return };
    assert_eq!(sn46_ledger::db::migrate(&db.url).await.unwrap(), 0);
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_role_may_update_or_delete_an_append_only_table() {
    let Some(db) = TestDb::new("append_only").await else { return };
    let tables = [
        "ledger.settlements",
        "ledger.deposits",
        "ledger.lease_returns",
        "ledger.rate_cards",
        "validator.epoch_payouts",
        "validator.epoch_watermarks",
        "validator.summaries",
        "validator.audit_verdicts",
    ];
    for role in sn46_ledger::db::ROLES {
        for table in tables {
            for statement in [
                format!("UPDATE {table} SET {} = {} WHERE false", col(table), col(table)),
                format!("DELETE FROM {table} WHERE false"),
            ] {
                let got = db.as_role(role, &statement).await;
                assert!(got.is_err(), "{role} may run {statement}");
            }
        }
    }
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_router_role_cannot_touch_customers_keys_or_deposits() {
    let Some(db) = TestDb::new("router_role").await else { return };
    for statement in [
        "INSERT INTO ledger.customers VALUES (9, 9, 'prepaid', 0)",
        "UPDATE ledger.keys SET revoked_ms = 0 WHERE false",
        "INSERT INTO ledger.deposits (reference, customer, pot, amount, kind, at_ms) VALUES ('x', 1, 1, 1, 'topup', 0)",
        "SELECT * FROM validator.summaries",
    ] {
        assert!(db.as_role("sn46_router", statement).await.is_err(), "{statement}");
    }
    // The controls: what each role must be able to do works, so the refusals above are grants.
    db.as_role("sn46_router", "SELECT 1 FROM ledger.customers").await.unwrap();
    db.as_role("sn46_router", "UPDATE ledger.wallets SET leased = leased WHERE false")
        .await
        .unwrap();
    db.as_role("sn46_validator", "INSERT INTO validator.epoch_watermarks VALUES (1, 0, 0)")
        .await
        .unwrap();
    db.as_role("sn46_audit", "INSERT INTO validator.audit_verdicts (epoch, hash, ok, reason, auditor_sig, at_ms) VALUES (1, decode(repeat('00', 32), 'hex'), true, '', '', 0)")
        .await
        .unwrap();
    db.as_role("sn46_api", "INSERT INTO ledger.customers VALUES (9, 9, 'prepaid', 0)")
        .await
        .unwrap();
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_api_role_reads_payout_lines_and_nothing_else_of_the_validator() {
    // The public miners page sums credited payouts by the epoch's close time.
    let Some(db) = TestDb::new("api_role_reads").await else { return };
    for table in ["validator.epoch_payouts", "validator.epoch_watermarks", "ledger.refunds"] {
        db.as_role("sn46_api", &format!("SELECT 1 FROM {table}")).await.unwrap();
    }
    for statement in [
        "SELECT 1 FROM validator.summaries",
        "SELECT 1 FROM validator.audit_verdicts",
        "INSERT INTO validator.epoch_watermarks VALUES (1, 0, 0)",
        "SELECT 1 FROM ledger.leases",
    ] {
        assert!(db.as_role("sn46_api", statement).await.is_err(), "{statement}");
    }
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_api_role_records_a_credit_and_an_unknown_kind_is_refused() {
    let Some(db) = TestDb::new("credit_kind").await else { return };
    db.customer(1, "prepaid", 1, 0, None).await;
    let insert = |kind: &str| {
        format!(
            "INSERT INTO ledger.deposits (reference, customer, pot, amount, kind, at_ms) \
             VALUES ('ref-{kind}', 1, 1, 1, '{kind}', 0)"
        )
    };
    for kind in ["topup", "promo", "reversal", "migration", "canary", "credit"] {
        db.as_role("sn46_api", &insert(kind)).await.unwrap();
    }
    assert!(db.sql(&insert("gift")).await.is_err());
    // The whole deposit as the API's role, which is what `sn46-ledger credit` runs as.
    let as_api = format!("{}?options=-c%20role%3Dsn46_api", db.url);
    let ledger = sn46_ledger::Ledger::connect(&as_api, 2).unwrap();
    let credit = sn46_ledger::account::Deposit {
        customer: sn46_types::ids::CustomerId::new(1),
        kind: sn46_ledger::account::DepositKind::Credit,
        amount: 7,
        reference: "goodwill-1".into(),
        at: sn46_types::ids::UnixMillis::new(1),
    };
    assert_eq!(ledger.deposit(credit).await.unwrap(), sn46_ledger::account::Deposited::Recorded);
    assert_eq!(db.value("SELECT cash AS v FROM ledger.wallets WHERE customer = 1").await, 7);
    assert!(
        ledger.reconcile().await.is_err(),
        "the control: this pool is the API's role, which may not read the leases"
    );
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wallet_cannot_lease_more_than_its_cash() {
    let Some(db) = TestDb::new("wallet_check").await else { return };
    db.sql("INSERT INTO ledger.customers VALUES (1, 1, 'prepaid', 0)").await.unwrap();
    db.sql("INSERT INTO ledger.wallets (customer, pot, cash) VALUES (1, 1, 100)").await.unwrap();
    assert!(db.sql("UPDATE ledger.wallets SET leased = 101").await.is_err());
    assert!(db.sql("UPDATE ledger.wallets SET leased = 60, held_direct = 41").await.is_err());
    assert!(db.sql("UPDATE ledger.wallets SET cash = -1").await.is_err());
    db.sql("UPDATE ledger.wallets SET leased = 60, held_direct = 40").await.unwrap();
    db.finish().await;
}

/// A column of each table, for a no-op UPDATE.
fn col(table: &str) -> &'static str {
    match table {
        "ledger.settlements" | "ledger.deposits" | "ledger.lease_returns" => "at_ms",
        "ledger.rate_cards" => "loaded_ms",
        "validator.epoch_watermarks" => "recorded_ms",
        "validator.audit_verdicts" => "at_ms",
        "validator.summaries" | "validator.epoch_payouts" => "epoch",
        _ => unreachable!(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn control_reads_the_settlements_timings_and_payee_hotkey_only() {
    let Some(db) = TestDb::new("control_role").await else { return };
    // The speed job attributes samples by the payee's hotkey, not its uid (Codex pass 1).
    db.as_role(
        "sn46_control",
        "SELECT at_ms, provider, ttft_ms, tokens_per_sec, payee_uid, payee_hotkey \
         FROM ledger.settlements",
    )
    .await
    .unwrap();
    assert!(db.as_role("sn46_control", "SELECT * FROM ledger.settlements").await.is_err());
    db.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_validator_reads_rate_cards_and_one_uid_may_carry_two_hotkeys_payout_lines() {
    let Some(db) = TestDb::new("the_validator_reads_rate_cards").await else { return };
    // The signer's close prices lines against the rate cards (signer Codex pass 1).
    db.as_role("sn46_validator", "SELECT version FROM ledger.rate_cards").await.unwrap();
    // A deregistered miner keeping a balance and the new holder of its UID: both lines land.
    for key in ["07", "08"] {
        db.as_role(
            "sn46_validator",
            &format!(
                "INSERT INTO validator.epoch_payouts VALUES (1, 5, decode(repeat('{key}', 32), 'hex'), 1, 0, 1, 0, decode(repeat('00', 32), 'hex'))"
            ),
        )
        .await
        .unwrap();
    }
    db.finish().await;
}

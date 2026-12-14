//! `sn46-ledger`: the ledger's binary (PRD P2). Every subcommand reads `SN46_LEDGER_URL`.
//!
//! ```text
//! migrate [<reference validator hotkey>]
//!                          create the roles and run the embedded migrations. The hotkey (SS58)
//!                          is our own validator's: needed once, on a ledger that holds its
//!                          summaries and payout lines from before validators were keyed by
//!                          hotkey; they become that validator's, byte for byte
//! sweep                    one sweeper pass (a systemd timer runs it every minute)
//! replay <dir> <router>    replay a dead router's spool, then mark it replayed
//! reconcile                recompute every wallet and miner balance; exit 1 on any difference
//! api                      serve /account/v1 on SN46_LEDGER_API_ADDR (default 127.0.0.1:8146),
//!                          with the bearer token in the file SN46_LEDGER_API_TOKEN_FILE
//! import-relay <routerplus key file> <internal key file> <ceiling units> <canary key out>
//!                          once: RouterPlus (invoiced, label 1), the internal test customer
//!                          (label 2) and the canary customer (label 3), keys hashed; the
//!                          canary's new key is written to <canary key out> (mode 600),
//!                          never printed
//! credit <customer id> <amount units> <reference>
//!                          a goodwill credit (deposit kind `credit`), applied once per
//!                          reference; prints `recorded` or `repeated`. The URL is that of a
//!                          login in the role `sn46_api` (the one `api` runs with), or the
//!                          database owner's
//! ```
#![forbid(unsafe_code)]

use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use sn46_ledger::account::{Deposit, DepositKind, Deposited};
use sn46_ledger::{Ledger, LedgerError};
use sn46_log::Level;
use sn46_log::sink::Logger;
use sn46_types::ids::{CustomerId, Hotkey, RouterInstance, UnixMillis};

const USAGE: &str = "usage: sn46-ledger migrate [<reference validator hotkey>] | sweep \
    | replay <spool dir> <router> \
    | reconcile | api \
    | import-relay <routerplus key file> <internal key file> <ceiling units> <canary key out> \
    | credit <customer id> <amount units> <reference>";

fn now() -> UnixMillis {
    let since =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    UnixMillis::new(u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
}

fn say(line: &str) {
    let _ = writeln!(std::io::stdout(), "{line}");
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Ok(url) = std::env::var("SN46_LEDGER_URL") else {
        let _ = writeln!(std::io::stderr(), "SN46_LEDGER_URL is not set\n{USAGE}");
        return ExitCode::from(2);
    };
    let Ok((log, writer)) = Logger::start(std::io::stdout(), Level::Info, 10_000) else {
        return ExitCode::FAILURE;
    };
    let done = run(&url, &args, &log).await;
    drop(log);
    let _ = writer.join();
    match done {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => {
            let _ = writeln!(std::io::stderr(), "{USAGE}");
            ExitCode::from(2)
        }
        Err(e) => {
            let _ = writeln!(std::io::stderr(), "sn46-ledger: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Runs one subcommand. `Ok(false)` for a usage error.
async fn run(url: &str, args: &[String], log: &Arc<Logger>) -> Result<bool, LedgerError> {
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["migrate"] => {
            let ran = sn46_ledger::db::migrate(url).await?;
            say(&format!("migrations applied: {ran}"));
        }
        ["migrate", reference] => {
            let Ok(reference) = reference.parse::<Hotkey>() else { return Ok(false) };
            let ran = sn46_ledger::db::migrate_seeding(url, &reference).await?;
            say(&format!("migrations applied: {ran}"));
        }
        ["sweep"] => {
            let at = now();
            let swept = Ledger::connect(url, 2)?.sweep(at).await?;
            for event in &swept.events {
                log.log(at, event);
            }
            say(&format!(
                "reclaimed {} leases, {} stranded, {} direct holds expired",
                swept.reclaimed_leases, swept.stranded_leases, swept.holds_expired
            ));
        }
        ["replay", dir, router] => {
            let Ok(router) = router.parse::<u16>() else { return Ok(false) };
            let done = Ledger::connect(url, 2)?
                .replay(Path::new(dir), RouterInstance::new(router), now())
                .await?;
            say(&format!("{done:?}"));
        }
        ["reconcile"] => {
            let at = now();
            let found = Ledger::connect(url, 2)?.reconcile().await?;
            for event in &found.events {
                log.log(at, event);
            }
            say(&format!(
                "{} wallets, {} mismatches, {} miners overpaid",
                found.wallets,
                found.mismatches.len(),
                found.miners_overpaid.len()
            ));
            if !found.clean() {
                return Err(LedgerError::Range("reconcile found differences"));
            }
        }
        ["api"] => api(url).await?,
        ["import-relay", routerplus, internal, ceiling, canary_out] => {
            let Ok(ceiling) = ceiling.parse::<u64>() else { return Ok(false) };
            import_relay(url, [routerplus, internal, canary_out], ceiling).await?;
        }
        ["credit", customer, amount, reference] => {
            let (Ok(customer), Ok(amount)) = (customer.parse::<u64>(), amount.parse::<i64>())
            else {
                return Ok(false);
            };
            credit(url, CustomerId::new(customer), amount, reference).await?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Gives `customer` a goodwill credit of `amount` units, once per `reference`.
async fn credit(
    url: &str,
    customer: CustomerId,
    amount: i64,
    reference: &str,
) -> Result<(), LedgerError> {
    let ledger = Ledger::connect(url, 2)?;
    // Asked first: a deposit for an unknown customer would fail on the wallet's foreign key.
    if !ledger.customer_exists(customer).await? {
        return Err(LedgerError::NotFound("customer"));
    }
    let kind = DepositKind::Credit;
    let deposit = Deposit { customer, kind, amount, reference: reference.to_string(), at: now() };
    say(match ledger.deposit(deposit).await? {
        Deposited::Recorded => "recorded",
        Deposited::Repeated => "repeated",
    });
    Ok(())
}

/// Serves the account API until the process is stopped.
async fn api(url: &str) -> Result<(), LedgerError> {
    let addr = std::env::var("SN46_LEDGER_API_ADDR").unwrap_or_else(|_| "127.0.0.1:8146".into());
    let token = std::env::var("SN46_LEDGER_API_TOKEN_FILE")
        .ok()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .map(|t| t.trim().to_string())
        .filter(|t| t.len() >= 32)
        .ok_or(LedgerError::Range("SN46_LEDGER_API_TOKEN_FILE (a token of 32+ characters)"))?;
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .map_err(|_| LedgerError::Range("SN46_LEDGER_API_ADDR"))?;
    say(&format!("account api on {addr}"));
    let ledger = Ledger::connect(url, sn46_ledger::db::POOL_MAX)?;
    sn46_ledger::api::serve(ledger, listener, token)
        .await
        .map_err(|_| LedgerError::Pool("listener".into()))
}

/// The one-off relay import: key secrets read from files, the canary's written to one.
async fn import_relay(
    url: &str,
    [routerplus, internal, canary_out]: [&str; 3],
    ceiling: u64,
) -> Result<(), LedgerError> {
    let read = |path: &str| {
        std::fs::read_to_string(path)
            .map(|k| k.trim().to_string())
            .map_err(|_| LedgerError::NotFound("key file"))
    };
    let keys = sn46_ledger::account::RelayKeys {
        routerplus: read(routerplus)?,
        internal: read(internal)?,
        ceiling_per_day: ceiling,
    };
    // The secret is on disk before the import commits: a failure after it cannot lose the key
    // (Codex pass 2, 5). The file goes only when the ledger shows the import rolled back
    // (Codex pass 3, 4): an unknown outcome keeps it.
    let canary = sn46_ledger::account::key_secret()?;
    write_secret(canary_out, &canary)?;
    let ledger = Ledger::connect(url, 2)?;
    if let Err(e) = ledger.import_relay(&keys, &canary, now()).await {
        match ledger.canary_imported(&canary).await {
            Ok(true) => {}
            Ok(false) => {
                let _ = std::fs::remove_file(canary_out);
                return Err(e);
            }
            Err(_) => return Err(e),
        }
    }
    say("imported RouterPlus (label 1), internal (label 2), canary (label 3)");
    Ok(())
}

/// Writes a secret to a new file only its owner can read.
fn write_secret(path: &str, secret: &str) -> Result<(), LedgerError> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| LedgerError::Range("canary key out: an absent path"))?;
    file.write_all(secret.as_bytes()).map_err(|_| LedgerError::Range("canary key out"))?;
    file.sync_all().map_err(|_| LedgerError::Range("canary key out"))
}

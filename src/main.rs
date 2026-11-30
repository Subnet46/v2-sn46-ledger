//! `sn46-ledger`: the ledger's binary (PRD P2). Every subcommand reads `SN46_LEDGER_URL`.
//!
//!   migrate                  create the roles and run the embedded migrations
//!   sweep                    one sweeper pass (a systemd timer runs it every minute)
//!   replay <dir> <router>    replay a dead router's spool, then mark it replayed
//!   api                      serve /account/v1 on SN46_LEDGER_API_ADDR (default 127.0.0.1:8146),
//!                            with the bearer token in the file SN46_LEDGER_API_TOKEN_FILE
//!   import-relay <routerplus key file> <internal key file> <ceiling units> <canary key out>
//!                            once: RouterPlus (invoiced, label 1), the internal test customer
//!                            (label 2) and the canary customer (label 3), keys hashed; the
//! canary's                            new key is written to <canary key out> (mode 600), never
//! printed
#![forbid(unsafe_code)]

use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use sn46_ledger::{Ledger, LedgerError};
use sn46_log::Level;
use sn46_log::sink::Logger;
use sn46_types::ids::{RouterInstance, UnixMillis};

const USAGE: &str = "usage: sn46-ledger migrate | sweep | replay <spool dir> <router> | api | import-relay <routerplus key file> <internal key file> <ceiling units> <canary key out>";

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
        ["api"] => {
            let addr =
                std::env::var("SN46_LEDGER_API_ADDR").unwrap_or_else(|_| "127.0.0.1:8146".into());
            let token = std::env::var("SN46_LEDGER_API_TOKEN_FILE")
                .ok()
                .and_then(|path| std::fs::read_to_string(path).ok())
                .map(|t| t.trim().to_string())
                .filter(|t| t.len() >= 32)
                .ok_or(LedgerError::Range(
                    "SN46_LEDGER_API_TOKEN_FILE (a token of 32+ characters)",
                ))?;
            let listener = tokio::net::TcpListener::bind(&addr)
                .await
                .map_err(|_| LedgerError::Range("SN46_LEDGER_API_ADDR"))?;
            say(&format!("account api on {addr}"));
            let ledger = Ledger::connect(url, sn46_ledger::db::POOL_MAX)?;
            sn46_ledger::api::serve(ledger, listener, token)
                .await
                .map_err(|_| LedgerError::Pool("listener".into()))?;
        }
        ["import-relay", routerplus, internal, ceiling, canary_out] => {
            let read = |path: &str| {
                std::fs::read_to_string(path)
                    .map(|k| k.trim().to_string())
                    .map_err(|_| LedgerError::NotFound("key file"))
            };
            let Ok(ceiling) = ceiling.parse::<u64>() else { return Ok(false) };
            let keys = sn46_ledger::account::RelayKeys {
                routerplus: read(routerplus)?,
                internal: read(internal)?,
                ceiling_per_day: ceiling,
            };
            // The secret is on disk before the import commits (Codex pass 2, 5).
            let canary = sn46_ledger::account::key_secret()?;
            write_secret(canary_out, &canary)?;
            let ledger = Ledger::connect(url, 2)?;
            if let Err(e) = ledger.import_relay(&keys, &canary, now()).await {
                // An error does not prove a rollback: keep the secret unless the ledger says so.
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
        }
        _ => return Ok(false),
    }
    Ok(true)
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
    file.write_all(secret.as_bytes()).map_err(|_| LedgerError::Range("canary key out"))
}

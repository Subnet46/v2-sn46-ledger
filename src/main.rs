//! `sn46-ledger`: the ledger's binary (PRD P2). Every subcommand reads `SN46_LEDGER_URL`.
//!
//!   migrate                  create the roles and run the embedded migrations
//!   sweep                    one sweeper pass (a systemd timer runs it every minute)
//!   replay <dir> <router>    replay a dead router's spool, then mark it replayed
#![forbid(unsafe_code)]

use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use sn46_ledger::{Ledger, LedgerError};
use sn46_log::Level;
use sn46_log::sink::Logger;
use sn46_types::ids::{RouterInstance, UnixMillis};

const USAGE: &str = "usage: sn46-ledger migrate | sweep | replay <spool dir> <router instance>";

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
        _ => return Ok(false),
    }
    Ok(true)
}

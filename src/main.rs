//! `sn46-ledger`: the ledger's binary. Subcommands are added with the operations they run.
#![forbid(unsafe_code)]

use std::io::Write;
use std::process::ExitCode;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut err = std::io::stderr();
    match args.first().map(String::as_str) {
        Some("migrate") => {
            let Ok(url) = std::env::var("SN46_LEDGER_URL") else {
                let _ = writeln!(err, "SN46_LEDGER_URL is not set");
                return ExitCode::from(2);
            };
            match sn46_ledger::db::migrate(&url).await {
                Ok(ran) => {
                    let _ = writeln!(std::io::stdout(), "migrations applied: {ran}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    let _ = writeln!(err, "migrate: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        _ => {
            let _ = writeln!(err, "usage: sn46-ledger migrate");
            ExitCode::from(2)
        }
    }
}

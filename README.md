# sn46-ledger

The durable ledger: customer money and miner earnings in Postgres (P2, ADR 0015)

Split out of `sn46-router` with its history (ADR 0023); the services pin it by git revision.

Checks: `../../scripts/check-rust-quality.py --root <this clone>` from the v2 workspace (fmt, house rules, clippy, tests, canary build, nested builds). House style: sn46-shared's `STYLE.md`.

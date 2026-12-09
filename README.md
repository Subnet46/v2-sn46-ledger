# sn46-ledger

The ledger: customer balances and miner earnings in Postgres (diesel, diesel-async). Routers lease
slices of a customer's balance from it and write settlements to it in batches from their spools.

Library (`Ledger`, `LedgerError`): every operation is one transaction that locks leases before
wallets, so concurrent routers never deadlock on one customer.

- `lease`: grant and return leases (`LeaseAsk`, `LeaseAnswer`, `ReturnOf`).
- `settle`: the settlement journal, batched and idempotent by request id; direct holds for tiny
  wallets (`DirectAsk`); the epoch watermark.
- `sweep`: replay a dead router's spool, then reclaim its leases (`Replay`, `Swept`).
- `reconcile`: recompute every wallet and miner balance from the journal; a difference is an alert.
- `refund`: refunds of charges whose stream was cut before its access line.
- `account`, `reads`, `api`: customers, hashed keys, deposits, usage per day and per request, the
  credit history, and the `/account/v1` HTTP API. A deposit of kind `credit` is goodwill an
  operator gives a customer: cash, shown per day as `credited` in the usage read.
- `miners`: the public per-miner totals (`GET /public/v1/miners`, no token), read forward from the
  journal and the payout lines.
- `migrations/`: the schema, embedded and run by `sn46-ledger migrate`.

## Binary

`sn46-ledger <command>`, with the database URL in `SN46_LEDGER_URL`: `migrate`, `sweep` (one pass;
run it every minute), `replay <spool dir> <router>`, `reconcile` (exit 1 on any difference), `api`
(listens on `SN46_LEDGER_API_ADDR`, default `127.0.0.1:8146`, bearer token from the file named by
`SN46_LEDGER_API_TOKEN_FILE`), `import-relay` (one-time customer import), `credit <customer id>
<amount units> <reference>` (a goodwill credit, once per reference; with the URL of a login in the
role `sn46_api`).

## Build and test

```sh
cargo test
SN46_LEDGER_TEST_URL=<postgres admin url> cargo test   # with the database tests
```

Database tests need a Postgres admin URL (each test creates its own database); without it they
print SKIPPED and pass. `scripts/test-pg.sh start` in `v2-sn46-router` starts a throwaway one.
`examples/kill_harness.rs` is the kill and conservation harness (reads `SN46_LEDGER_URL`). Full
house checks: `scripts/check-rust-quality.py --root <this clone>` from the v2 workspace.

Used by `sn46-router`, `v2-sn46-epoch` and the validator's signer and auditor; builds on
`v2-sn46-wallet`. Decisions: ADR 0006 (leases and
spool), 0015 (Postgres via diesel), 0025 (settlement durable before the end marker).

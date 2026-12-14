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

Validators never log in to the database (ADR 0026): control's ledger endpoint reads and writes for
them with the role `sn46_feed`. Summaries, verdicts, payout lines and the mode A commit journal are
keyed by the validator's hotkey; the watermark and the work set are one per epoch, recorded by
control; `validator.reference` names our own validator, whose payout lines the miners' earnings
and the public page show. `sn46_validator` and `sn46_audit` hold no grant.

The migration that made it so (`2026-12-14-000001_validator_feed`) keeps what our validator wrote
before: run once as `sn46-ledger migrate <our validator's hotkey>`, with the signer stopped once its
latest summary is audited ok (the old signer settles one epoch and closes the next in the same tick,
so it never rests with its latest settled), and the auditor stopped after it. The latest summary
may be unsettled if the one before it is settled and our auditor's latest verdict on it is ok: it
is seeded as it is, and the endpoint signer settles it from its stored bytes, only if they are
signed with its own key, so keep the old signer's and auditor's key files for the new validator.
It refuses, changing nothing: validator rows without the hotkey; the two latest summaries both
unsettled, or the one before the latest unsettled (`legacy_summary_unsettled`); an unsettled
latest summary not audited ok (`legacy_summary_unaudited`, wait for the auditor); payout lines of either that are not its
settlement, one per line of the summary by hotkey, UID and claim, under its hash, each carrying or
writing off what the credit left, never both (`legacy_payouts_incomplete`); a summary that does not
read as one with the signer's own parser, addresses and their checksums included
(`legacy_summary_unreadable`). The old tables stay untouched in the schema `validator_legacy`
and their rows are copied under that hotkey, byte for byte; a payout line from before has no idle
count and counts from zero. Its `down` puts the old tables back and moves everything the endpoint
wrote, whole, into the schema `validator_feed_kept`; settlements and watermarks are never touched.
After a `down` the old signer continues from its last summary of before, so `down` refuses once a
later summary of our validator may have paid: the auditor passed it (the signer sends its row
then) or it has payout lines. Its work would be claimed again, so from then on the way is forward,
with the endpoint signer. Our validator there is the one the migration was given (it is written
down in `validator_legacy.owner`), whoever the reference is by then; migrated with no hotkey, any
validator's summary counts. The reference is a validator whose whole chain is its own: one that
holds a summary continuing another validator's is refused as the reference
(`reference_chain_not_its_own`), and the reference cannot store one, because the miners' earnings
read its payout lines alone; and once any validator has a summary the reference must have one
(`reference_has_no_checkpoint`). A work set starts at the watermark before its epoch's and ends at its
own, and a late watermark may not reach into a later epoch's stored set; the ledger refuses a
write that would put a settlement in two. These checks hold at any isolation level: the writers
of watermarks, work sets and the reference go one at a time through the one row of
`validator.write_order`, and one whose snapshot is older than the last such write fails with a
serialization error (retry it); no two stored work sets overlap (`epoch_work_disjoint`).

## Binary

`sn46-ledger <command>`, with the database URL in `SN46_LEDGER_URL`: `migrate [<reference
validator hotkey>]`, `sweep` (one pass; run it every minute), `replay <spool dir> <router>`, `reconcile` (exit 1 on any difference), `api`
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

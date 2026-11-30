-- The ledger's schema (PRD P2). Money is in units of 10^-10 USD (sn46-types `Units`), stored as
-- BIGINT and never negative; times are Unix milliseconds passed in by the caller. State tables
-- carry CHECKs; append-only tables are INSERT-only for every role.
CREATE SCHEMA ledger;
CREATE SCHEMA validator;
-- The control plane owns its own tables in this schema (X15); the ledger only creates it.
CREATE SCHEMA control;

CREATE TABLE ledger.customers (
    id BIGINT PRIMARY KEY CHECK (id > 0),
    -- The access line's `k=`: stable across the relay import.
    -- Any u16 above 0 (Codex pass 3, 6): INTEGER, as SMALLINT stops at 32,767.
    label INTEGER NOT NULL UNIQUE CHECK (label BETWEEN 1 AND 65535),
    billing TEXT NOT NULL CHECK (billing IN ('prepaid', 'invoiced', 'promo', 'canary')),
    created_ms BIGINT NOT NULL CHECK (created_ms >= 0)
);

CREATE TABLE ledger.keys (
    id BIGSERIAL PRIMARY KEY,
    customer BIGINT NOT NULL REFERENCES ledger.customers (id),
    -- SHA-256 of the secret; the secret itself is never stored.
    key_hash BYTEA NOT NULL UNIQUE CHECK (octet_length(key_hash) = 32),
    created_ms BIGINT NOT NULL CHECK (created_ms >= 0),
    revoked_ms BIGINT CHECK (revoked_ms IS NULL OR revoked_ms >= created_ms)
);

-- Live state per (customer, pot). Prepaid and promo pots hold against cash; an invoiced pot holds
-- against what is left of its daily ceiling (GRILL Q1).
CREATE TABLE ledger.wallets (
    customer BIGINT NOT NULL REFERENCES ledger.customers (id),
    pot SMALLINT NOT NULL CHECK (pot IN (1, 2, 3)),
    cash BIGINT NOT NULL DEFAULT 0 CHECK (cash >= 0),
    leased BIGINT NOT NULL DEFAULT 0 CHECK (leased >= 0),
    held_direct BIGINT NOT NULL DEFAULT 0 CHECK (held_direct >= 0),
    ceiling_per_day BIGINT CHECK (ceiling_per_day IS NULL OR ceiling_per_day >= 0),
    ceiling_used BIGINT NOT NULL DEFAULT 0 CHECK (ceiling_used >= 0),
    -- Days since the Unix epoch that `ceiling_used` counts.
    ceiling_day INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (customer, pot),
    CHECK (
        (ceiling_per_day IS NULL AND leased + held_direct <= cash)
        OR (ceiling_per_day IS NOT NULL AND leased + held_direct + ceiling_used <= ceiling_per_day)
    )
);

-- A lease's id is its token on the wire: it only grows.
CREATE TABLE ledger.leases (
    id BIGSERIAL PRIMARY KEY,
    router INTEGER NOT NULL CHECK (router BETWEEN 0 AND 65535),
    call_id BIGINT NOT NULL,
    customer BIGINT NOT NULL,
    pot SMALLINT NOT NULL,
    amount BIGINT NOT NULL CHECK (amount > 0),
    remaining BIGINT NOT NULL CHECK (remaining >= 0),
    charged BIGINT NOT NULL DEFAULT 0 CHECK (charged >= 0),
    returned BIGINT NOT NULL DEFAULT 0 CHECK (returned >= 0),
    granted_ms BIGINT NOT NULL CHECK (granted_ms >= 0),
    lifetime_millis INTEGER NOT NULL CHECK (lifetime_millis > 0),
    closed BOOLEAN NOT NULL DEFAULT FALSE,
    -- A router's call ids are its own; asking again with one returns the first grant (O4).
    UNIQUE (router, call_id),
    FOREIGN KEY (customer, pot) REFERENCES ledger.wallets (customer, pot),
    CHECK (remaining + charged + returned = amount),
    CHECK (NOT closed OR remaining = 0)
);
CREATE INDEX leases_open_by_router ON ledger.leases (router) WHERE NOT closed;

CREATE TABLE ledger.routers (
    instance INTEGER PRIMARY KEY CHECK (instance BETWEEN 0 AND 65535),
    last_heartbeat_ms BIGINT NOT NULL CHECK (last_heartbeat_ms >= 0),
    spool_replayed_ms BIGINT CHECK (spool_replayed_ms IS NULL OR spool_replayed_ms >= 0)
);

-- The tiny-wallet path: one hold per request, against the wallet directly.
CREATE TABLE ledger.direct_holds (
    request BYTEA PRIMARY KEY CHECK (octet_length(request) = 16),
    customer BIGINT NOT NULL,
    pot SMALLINT NOT NULL,
    amount BIGINT NOT NULL CHECK (amount >= 0),
    held_ms BIGINT NOT NULL CHECK (held_ms >= 0),
    FOREIGN KEY (customer, pot) REFERENCES ledger.wallets (customer, pot)
);

-- Append-only from here.
CREATE TABLE ledger.deposits (
    id BIGSERIAL PRIMARY KEY,
    -- Applied once per reference (GRILL Q1).
    reference TEXT NOT NULL UNIQUE CHECK (length(reference) BETWEEN 1 AND 128),
    customer BIGINT NOT NULL,
    pot SMALLINT NOT NULL,
    -- Signed: a reversal is a negative row, never an edit.
    amount BIGINT NOT NULL CHECK (amount <> 0),
    kind TEXT NOT NULL CHECK (kind IN ('topup', 'promo', 'reversal', 'migration', 'canary')),
    at_ms BIGINT NOT NULL CHECK (at_ms >= 0),
    FOREIGN KEY (customer, pot) REFERENCES ledger.wallets (customer, pot)
);

-- The journal (GRILL Q3). Unique per attempt, so a hedge's winner and loser both land (C1).
CREATE TABLE ledger.settlements (
    ledger_seq BIGSERIAL PRIMARY KEY,
    request BYTEA NOT NULL CHECK (octet_length(request) = 16),
    attempt SMALLINT NOT NULL CHECK (attempt > 0),
    router INTEGER NOT NULL CHECK (router BETWEEN 0 AND 65535),
    customer BIGINT NOT NULL,
    pot SMALLINT NOT NULL,
    held BIGINT NOT NULL CHECK (held >= 0),
    charged BIGINT NOT NULL CHECK (charged >= 0),
    -- What the ledger actually took: `charged`, unless the wallet could not cover a charge that
    -- no lease carried; the difference is ours (ADR 0007).
    collected BIGINT NOT NULL CHECK (collected >= 0 AND collected <= charged),
    -- The day (since the Unix epoch) whose ceiling the charge counted on, for an invoiced pot's
    -- reconciliation (Codex pass 3, 7).
    charged_day INTEGER NOT NULL,
    -- A hedge's losing attempt: never the request's terminal settlement (Codex pass 4, 2).
    hedge_loser BOOLEAN NOT NULL,
    owed BIGINT NOT NULL CHECK (owed >= 0),
    -- NULL for the house, which is owed nothing.
    payee_uid INTEGER CHECK (payee_uid IS NULL OR payee_uid BETWEEN 0 AND 65535),
    -- The miner's hotkey (its public key): the stable identity across a UID change. NULL for the
    -- house.
    payee_hotkey BYTEA CHECK (payee_hotkey IS NULL OR octet_length(payee_hotkey) = 32),
    provider SMALLINT NOT NULL,
    rate_version INTEGER NOT NULL,
    ttft_ms INTEGER NOT NULL,
    tokens_per_sec INTEGER NOT NULL,
    at_ms BIGINT NOT NULL CHECK (at_ms >= 0),
    -- The whole 256-byte spool record: nothing the router knew is lost.
    record BYTEA NOT NULL CHECK (octet_length(record) = 256),
    UNIQUE (request, attempt)
);
CREATE INDEX settlements_by_payee ON ledger.settlements (payee_uid, ledger_seq);

-- A replayed return counts once: its id is the router, the spool's epoch (a router that starts
-- with an empty spool numbers from 1 again in a new epoch) and the record's sequence (C6).
CREATE TABLE ledger.lease_returns (
    router INTEGER NOT NULL CHECK (router BETWEEN 0 AND 65535),
    epoch BIGINT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq >= 0),
    lease_id BIGINT NOT NULL REFERENCES ledger.leases (id),
    amount BIGINT NOT NULL CHECK (amount >= 0),
    -- What the ledger freed: the amount, plus the rest of the lease when it was the last.
    freed BIGINT NOT NULL CHECK (freed >= 0),
    last BOOLEAN NOT NULL,
    at_ms BIGINT NOT NULL CHECK (at_ms >= 0),
    PRIMARY KEY (router, epoch, seq)
);

CREATE TABLE ledger.rate_cards (
    version INTEGER PRIMARY KEY CHECK (version > 0),
    body BYTEA NOT NULL,
    loaded_ms BIGINT NOT NULL CHECK (loaded_ms >= 0)
);

CREATE TABLE validator.epoch_watermarks (
    epoch BIGINT PRIMARY KEY CHECK (epoch >= 0),
    to_seq BIGINT NOT NULL CHECK (to_seq >= 0),
    recorded_ms BIGINT NOT NULL CHECK (recorded_ms >= 0)
);

CREATE TABLE validator.epoch_payouts (
    epoch BIGINT NOT NULL CHECK (epoch >= 0),
    uid INTEGER NOT NULL CHECK (uid BETWEEN 0 AND 65535),
    -- The hotkey's public key, as in `settlements.payee_hotkey`.
    hotkey BYTEA NOT NULL CHECK (octet_length(hotkey) = 32),
    claim BIGINT NOT NULL CHECK (claim >= 0),
    credited BIGINT NOT NULL CHECK (credited >= 0),
    carried BIGINT NOT NULL CHECK (carried >= 0),
    dust_written_off BIGINT NOT NULL CHECK (dust_written_off >= 0),
    summary_hash BYTEA NOT NULL CHECK (octet_length(summary_hash) = 32),
    PRIMARY KEY (epoch, uid)
);

CREATE TABLE validator.summaries (
    epoch BIGINT PRIMARY KEY CHECK (epoch >= 0),
    hash BYTEA NOT NULL CHECK (octet_length(hash) = 32),
    previous BYTEA CHECK (previous IS NULL OR octet_length(previous) = 32),
    bytes BYTEA NOT NULL,
    signer_sig BYTEA NOT NULL
);

CREATE TABLE validator.audit_verdicts (
    id BIGSERIAL PRIMARY KEY,
    epoch BIGINT NOT NULL CHECK (epoch >= 0),
    hash BYTEA NOT NULL CHECK (octet_length(hash) = 32),
    ok BOOLEAN NOT NULL,
    reason TEXT NOT NULL,
    auditor_sig BYTEA NOT NULL,
    at_ms BIGINT NOT NULL CHECK (at_ms >= 0)
);

-- Roles (created beforehand by `sn46-ledger migrate`, NOLOGIN group roles): each gets only what
-- its operations need. Append-only tables get INSERT and SELECT, never UPDATE or DELETE.
GRANT USAGE ON SCHEMA ledger TO sn46_router, sn46_api, sn46_validator, sn46_audit, sn46_control;
GRANT USAGE ON SCHEMA validator TO sn46_validator, sn46_audit;
GRANT USAGE, CREATE ON SCHEMA control TO sn46_control;

GRANT SELECT ON ledger.customers, ledger.keys TO sn46_router;
GRANT SELECT, UPDATE ON ledger.wallets, ledger.leases, ledger.routers TO sn46_router;
GRANT INSERT ON ledger.leases, ledger.routers TO sn46_router;
GRANT SELECT, INSERT, DELETE ON ledger.direct_holds TO sn46_router;
GRANT SELECT, INSERT ON ledger.settlements, ledger.lease_returns TO sn46_router;
GRANT USAGE ON SEQUENCE ledger.leases_id_seq, ledger.settlements_ledger_seq_seq TO sn46_router;

GRANT SELECT, INSERT, UPDATE ON ledger.customers, ledger.keys, ledger.wallets TO sn46_api;
GRANT SELECT, INSERT ON ledger.deposits TO sn46_api;
GRANT SELECT ON ledger.settlements TO sn46_api;
GRANT USAGE ON SEQUENCE ledger.keys_id_seq, ledger.deposits_id_seq TO sn46_api;

GRANT SELECT ON ledger.settlements TO sn46_validator;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA validator TO sn46_validator;
REVOKE INSERT ON validator.audit_verdicts FROM sn46_validator;

GRANT SELECT ON ALL TABLES IN SCHEMA ledger, validator TO sn46_audit;
GRANT INSERT ON validator.audit_verdicts TO sn46_audit;
GRANT USAGE ON SEQUENCE validator.audit_verdicts_id_seq TO sn46_audit;

GRANT INSERT, SELECT ON ledger.rate_cards TO sn46_control;
GRANT SELECT (at_ms, provider, ttft_ms, tokens_per_sec, payee_uid) ON ledger.settlements TO sn46_control;

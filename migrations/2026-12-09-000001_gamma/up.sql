-- Gamma (ADR 0030): a hotkey is the account. Credits come from GammaSpent on chain, read by
-- control and posted through the account API; routers verify btauth/1 requests.

-- A hotkey customer has no access-line label, so the 1..65535 label space cannot run out.
ALTER TABLE ledger.customers ALTER COLUMN label DROP NOT NULL;

ALTER TABLE ledger.deposits DROP CONSTRAINT deposits_kind_check;
ALTER TABLE ledger.deposits ADD CONSTRAINT deposits_kind_check
    CHECK (kind IN ('topup', 'promo', 'reversal', 'migration', 'canary', 'gamma'));

-- The account of each hotkey that has spent gamma at our service (ss58 text).
CREATE TABLE ledger.hotkeys (
    hotkey TEXT PRIMARY KEY CHECK (length(hotkey) BETWEEN 46 AND 48),
    customer BIGINT NOT NULL UNIQUE REFERENCES ledger.customers (id),
    created_ms BIGINT NOT NULL CHECK (created_ms >= 0)
);

-- The last GammaSpent total credited per (netuid, service, hotkey), in 1e-9 gamma, with the
-- subnet's RegisteredSubnetCounter it was read under (a grown counter starts totals again).
CREATE TABLE ledger.gamma_marks (
    netuid INTEGER NOT NULL CHECK (netuid BETWEEN 0 AND 65535),
    service TEXT NOT NULL,
    hotkey TEXT NOT NULL REFERENCES ledger.hotkeys (hotkey),
    subnet_counter BIGINT NOT NULL CHECK (subnet_counter >= 0),
    total BIGINT NOT NULL CHECK (total >= 0),
    block BIGINT NOT NULL CHECK (block >= 0),
    PRIMARY KEY (netuid, service, hotkey)
);

-- Where crediting is: the finalized block of the last complete scan, and when it finished. The
-- routers pause gamma requests while scanned_ms is old.
CREATE TABLE ledger.gamma_progress (
    netuid INTEGER NOT NULL CHECK (netuid BETWEEN 0 AND 65535),
    service TEXT NOT NULL,
    subnet_counter BIGINT NOT NULL CHECK (subnet_counter >= 0),
    scanned_block BIGINT NOT NULL CHECK (scanned_block >= 0),
    scanned_ms BIGINT NOT NULL CHECK (scanned_ms >= 0),
    PRIMARY KEY (netuid, service)
);

-- btauth/1 nonces seen (unix nanoseconds), shared by every router: a signed request is served
-- once. Rows older than the freshness window are pruned by the routers.
CREATE TABLE ledger.btauth_nonces (
    hotkey TEXT NOT NULL,
    nonce BIGINT NOT NULL CHECK (nonce >= 0),
    seen_ms BIGINT NOT NULL CHECK (seen_ms >= 0),
    PRIMARY KEY (hotkey, nonce)
);
CREATE INDEX btauth_nonces_seen ON ledger.btauth_nonces (seen_ms);

GRANT SELECT, INSERT ON ledger.hotkeys TO sn46_api;
GRANT SELECT, INSERT, UPDATE ON ledger.gamma_marks, ledger.gamma_progress TO sn46_api;
GRANT SELECT ON ledger.hotkeys, ledger.gamma_progress, ledger.deposits TO sn46_router;
GRANT SELECT, INSERT, DELETE ON ledger.btauth_nonces TO sn46_router;

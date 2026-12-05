-- Unended refunds (ADR 0025 addendum): a charge settled for an answer whose end was never sent
-- (the router died between the settlement's fsync and the access line) goes back to the customer.
-- Append-only, one per settled attempt; the settlement row and the miner's owed stay as they are.
CREATE TABLE ledger.refunds (
    request BYTEA NOT NULL CHECK (octet_length(request) = 16),
    attempt SMALLINT NOT NULL CHECK (attempt > 0),
    router INTEGER NOT NULL CHECK (router BETWEEN 0 AND 65535),
    customer BIGINT NOT NULL,
    pot SMALLINT NOT NULL,
    -- The settlement's `collected`: what the wallet gets back.
    amount BIGINT NOT NULL CHECK (amount > 0),
    -- The settlement's `charged_day` and `at_ms`, so reconciliation and usage net it on its day.
    charged_day INTEGER NOT NULL,
    settled_ms BIGINT NOT NULL CHECK (settled_ms >= 0),
    at_ms BIGINT NOT NULL CHECK (at_ms >= 0),
    PRIMARY KEY (request, attempt),
    FOREIGN KEY (request, attempt) REFERENCES ledger.settlements (request, attempt),
    FOREIGN KEY (customer, pot) REFERENCES ledger.wallets (customer, pot)
);
CREATE INDEX refunds_by_customer ON ledger.refunds (customer, settled_ms);
-- A booting router reads its own last charges.
CREATE INDEX settlements_by_router ON ledger.settlements (router, at_ms);

GRANT SELECT, INSERT ON ledger.refunds TO sn46_router;
GRANT SELECT ON ledger.refunds TO sn46_api, sn46_audit;

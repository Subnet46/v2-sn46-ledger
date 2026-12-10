-- Fails while a `credit` deposit exists: deposits are append-only, so a database that recorded one
-- cannot go back to the old list.
ALTER TABLE ledger.deposits DROP CONSTRAINT deposits_kind_check;
ALTER TABLE ledger.deposits ADD CONSTRAINT deposits_kind_check
    CHECK (kind IN ('topup', 'promo', 'reversal', 'migration', 'canary'));

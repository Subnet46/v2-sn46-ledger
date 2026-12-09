-- A goodwill credit an operator gives a customer joins the deposit kinds. The init migration's
-- column CHECK was unnamed, so Postgres named it `deposits_kind_check`; it is replaced by one of
-- the same name, written out. The grants stay as they are: `sn46_api` inserts deposits.
ALTER TABLE ledger.deposits DROP CONSTRAINT deposits_kind_check;
ALTER TABLE ledger.deposits ADD CONSTRAINT deposits_kind_check
    CHECK (kind IN ('topup', 'promo', 'reversal', 'migration', 'canary', 'credit'));

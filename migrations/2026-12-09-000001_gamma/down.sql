DROP TABLE ledger.btauth_nonces;
DROP TABLE ledger.gamma_progress;
DROP TABLE ledger.gamma_marks;
DROP TABLE ledger.hotkeys;
REVOKE SELECT ON ledger.deposits FROM sn46_router;
DELETE FROM ledger.deposits WHERE kind = 'gamma';
ALTER TABLE ledger.deposits DROP CONSTRAINT deposits_kind_check;
ALTER TABLE ledger.deposits ADD CONSTRAINT deposits_kind_check
    CHECK (kind IN ('topup', 'promo', 'reversal', 'migration', 'canary'));
ALTER TABLE ledger.customers ALTER COLUMN label SET NOT NULL;

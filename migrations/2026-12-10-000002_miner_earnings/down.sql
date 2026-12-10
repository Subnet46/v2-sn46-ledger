DROP FUNCTION ledger.miner_payouts(BYTEA, INTEGER);
DROP FUNCTION ledger.miner_balance(BYTEA);
DROP FUNCTION ledger.miner_owed(BYTEA, BIGINT);
DROP INDEX ledger.settlements_by_payee_hotkey;
DROP INDEX validator.epoch_payouts_by_hotkey;

REVOKE SELECT (model) ON ledger.settlements FROM sn46_control;
DROP INDEX ledger.settlements_model_at;
ALTER TABLE ledger.settlements DROP COLUMN model;
DROP FUNCTION ledger.traffic_mix_of(SMALLINT, BIGINT);

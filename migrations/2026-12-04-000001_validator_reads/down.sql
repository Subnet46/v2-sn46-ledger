ALTER TABLE validator.epoch_payouts DROP CONSTRAINT epoch_payouts_pkey;
ALTER TABLE validator.epoch_payouts ADD PRIMARY KEY (epoch, uid);
REVOKE SELECT ON ledger.rate_cards FROM sn46_validator;

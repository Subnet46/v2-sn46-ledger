-- The signer's close reads the rate cards its summary prices lines against (the validator role
-- had SELECT on settlements only, so every close failed with it; signer Codex pass 1).
GRANT SELECT ON ledger.rate_cards TO sn46_validator;

-- Payout lines are keyed by hotkey: a deregistered miner keeping a balance and the new holder
-- of its old UID both have a line in one epoch, and a (epoch, uid) key dropped one of them.
ALTER TABLE validator.epoch_payouts DROP CONSTRAINT epoch_payouts_pkey;
ALTER TABLE validator.epoch_payouts ADD PRIMARY KEY (epoch, hotkey);

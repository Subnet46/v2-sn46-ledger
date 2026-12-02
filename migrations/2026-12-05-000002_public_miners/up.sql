-- The public miners page sums what the validator credited, by the close time of each epoch.
GRANT USAGE ON SCHEMA validator TO sn46_api;
GRANT SELECT ON validator.epoch_payouts, validator.epoch_watermarks TO sn46_api;

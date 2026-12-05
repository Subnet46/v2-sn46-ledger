-- The account API's lists for sn46-web: a customer's requests newest first and its credit history.
CREATE INDEX settlements_by_customer ON ledger.settlements (customer, at_ms, ledger_seq);
CREATE INDEX deposits_by_customer ON ledger.deposits (customer, id);

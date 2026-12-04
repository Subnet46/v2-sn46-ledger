-- The model as a column (plan decision 7): control reads each model's settlement timings for its
-- speed factors (one median per model) without being granted the record.
ALTER TABLE ledger.settlements
    ADD COLUMN model SMALLINT GENERATED ALWAYS AS (get_byte(record, 227)) STORED;
CREATE INDEX settlements_model_at ON ledger.settlements (model, at_ms);
GRANT SELECT (model) ON ledger.settlements TO sn46_control;

-- The traffic mix of one model (ADR 0028): `ledger.traffic_mix` over the settlements whose record
-- names that model (its code at byte 227 of sn46-types' record layout). Control prices each
-- model's reference card on its own traffic. `ledger.traffic_mix` stays for a control built
-- before this, which reads one model.
CREATE FUNCTION ledger.traffic_mix_of(model SMALLINT, since_ms BIGINT)
RETURNS TABLE (provider SMALLINT, requests BIGINT, prompt NUMERIC, cached NUMERIC,
               expected_cached NUMERIC, completion NUMERIC)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ledger AS $$
    SELECT s.provider,
           count(*),
           sum(ledger.le_uint(s.record, 128, 8)),
           sum(ledger.le_uint(s.record, 136, 8)),
           sum(LEAST(ledger.le_uint(s.record, 128, 8),
                     CASE WHEN get_byte(s.record, 4) = 3 THEN ledger.le_uint(s.record, 188, 4)
                          ELSE 0 END)),
           sum(ledger.le_uint(s.record, 144, 8))
    FROM ledger.settlements s
    WHERE s.at_ms >= since_ms
      AND s.model = $1  -- `$1`: the column `model` would hide a parameter of that name
      AND s.payee_hotkey IS NOT NULL
      AND s.collected > 0
      AND s.owed > 0
      AND NOT EXISTS (SELECT 1 FROM ledger.refunds r
                      WHERE r.request = s.request AND r.attempt = s.attempt)
      AND get_byte(s.record, 5) = 1
      AND get_byte(s.record, 247) = 1
      AND (get_byte(s.record, 7) >> 4) & 3 <> 2
    GROUP BY s.provider
$$;

REVOKE ALL ON FUNCTION ledger.traffic_mix_of(SMALLINT, BIGINT) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ledger.traffic_mix_of(SMALLINT, BIGINT) TO sn46_control;

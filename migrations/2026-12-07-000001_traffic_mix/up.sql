-- The traffic mix control prices a reference card's gate and suggestion on (ADR 0027): per provider,
-- the billed prompt and cached, the router's expected cached and the completion tokens of cash-paid miner
-- settlements since a time: a cash customer paid and a miner was paid (an interrupted stream, a
-- recovered completion or a hedge's loser charged nobody, a charge the wallet could not cover
-- collected nothing, and a refunded settlement was given back: not traffic anyone bought). The
-- expected cached count is clamped to the billed prompt per record, as owed clamps it. Control
-- reads no settlement record itself (its grants are five columns), so this function decodes the
-- records it needs and returns only sums.
-- Offsets are sn46-types' record layout: version at 4, kind at 5, flags at 7 (hedge in bits 4-5),
-- billed tokens at 128 (prompt, cached, completion as little-endian u64), the expected cached
-- count as a little-endian u32 at 188 in version 3 only, funding at 247 (1 = cash).
CREATE FUNCTION ledger.le_uint(b BYTEA, at INTEGER, len INTEGER) RETURNS NUMERIC
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT COALESCE(sum(get_byte(b, at + i)::NUMERIC * (256::NUMERIC ^ i)), 0)
    FROM generate_series(0, len - 1) AS i
$$;

CREATE FUNCTION ledger.traffic_mix(since_ms BIGINT)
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

REVOKE ALL ON FUNCTION ledger.traffic_mix(BIGINT) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ledger.traffic_mix(BIGINT) TO sn46_control;

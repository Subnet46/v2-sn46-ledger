-- A miner's own earnings, for the page a miner reads after signing in with its hotkey (control
-- serves it). Control is granted no settlement column beyond its timing ones and nothing in the
-- validator schema, so these functions answer for one hotkey and return only its sums.
-- On a large journal, build the indexes by hand first with CREATE INDEX CONCURRENTLY under these
-- names. The settlements index covers every column the functions read, so a miner's sums are an
-- index-only scan of its own rows.
CREATE INDEX IF NOT EXISTS settlements_by_payee_hotkey
    ON ledger.settlements (payee_hotkey, ledger_seq)
    INCLUDE (at_ms, owed, provider, model, hedge_loser);
CREATE INDEX IF NOT EXISTS epoch_payouts_by_hotkey
    ON validator.epoch_payouts (hotkey, epoch);

-- What a hotkey was owed per day (since the Unix epoch), provider and model since a time. A
-- hedge's losing attempt is counted apart: the customer paid for one answer.
CREATE FUNCTION ledger.miner_owed(hotkey BYTEA, since_ms BIGINT)
RETURNS TABLE (day BIGINT, provider SMALLINT, model SMALLINT, requests BIGINT,
               hedge_lost BIGINT, owed NUMERIC)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ledger AS $$
    SELECT s.at_ms / 86400000, s.provider, s.model,
           count(*) FILTER (WHERE NOT s.hedge_loser),
           count(*) FILTER (WHERE s.hedge_loser),
           sum(s.owed)
    FROM ledger.settlements s
    WHERE s.payee_hotkey = $1 AND s.at_ms >= since_ms
    GROUP BY 1, 2, 3
$$;

-- A hotkey's balance: all it was owed; what the validator credited (the emission's value at each
-- summary's alpha price) and, of that, what went beyond the claim (it stays the miner's and pays
-- nothing down); what it wrote off as dust; what the hotkey carries after its last payout line;
-- and what it was owed after the last settled epoch's watermark (closed or not, not settled yet).
-- owed = paid - excess + written_off + queued + pending.
CREATE FUNCTION ledger.miner_balance(hotkey BYTEA)
RETURNS TABLE (owed NUMERIC, paid NUMERIC, excess NUMERIC, written_off NUMERIC, queued BIGINT,
               pending NUMERIC)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ledger, validator AS $$
    WITH settled AS (
        SELECT w.to_seq FROM validator.epoch_watermarks w
        WHERE w.epoch = (SELECT max(p.epoch) FROM validator.epoch_payouts p)
    ), mine AS (
        SELECT * FROM validator.epoch_payouts p WHERE p.hotkey = $1
    )
    SELECT (SELECT COALESCE(sum(s.owed), 0) FROM ledger.settlements s
            WHERE s.payee_hotkey = $1),
           (SELECT COALESCE(sum(m.credited), 0) FROM mine m),
           (SELECT COALESCE(sum(GREATEST(m.credited - m.claim, 0)), 0) FROM mine m),
           (SELECT COALESCE(sum(m.dust_written_off), 0) FROM mine m),
           COALESCE((SELECT m.carried FROM mine m ORDER BY m.epoch DESC LIMIT 1), 0),
           (SELECT COALESCE(sum(s.owed), 0) FROM ledger.settlements s
            WHERE s.payee_hotkey = $1
              AND s.ledger_seq > COALESCE((SELECT to_seq FROM settled), 0))
$$;

-- A hotkey's payout lines, newest first.
CREATE FUNCTION ledger.miner_payouts(hotkey BYTEA, max_rows INTEGER)
RETURNS TABLE (epoch BIGINT, claim BIGINT, credited BIGINT, carried BIGINT, written_off BIGINT)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, validator AS $$
    SELECT p.epoch, p.claim, p.credited, p.carried, p.dust_written_off
    FROM validator.epoch_payouts p
    WHERE p.hotkey = $1
    ORDER BY p.epoch DESC
    LIMIT LEAST(GREATEST(max_rows, 0), 1000)
$$;

REVOKE ALL ON FUNCTION ledger.miner_owed(BYTEA, BIGINT) FROM PUBLIC;
REVOKE ALL ON FUNCTION ledger.miner_balance(BYTEA) FROM PUBLIC;
REVOKE ALL ON FUNCTION ledger.miner_payouts(BYTEA, INTEGER) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ledger.miner_owed(BYTEA, BIGINT) TO sn46_control;
GRANT EXECUTE ON FUNCTION ledger.miner_balance(BYTEA) TO sn46_control;
GRANT EXECUTE ON FUNCTION ledger.miner_payouts(BYTEA, INTEGER) TO sn46_control;

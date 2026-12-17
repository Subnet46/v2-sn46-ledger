-- Back to one validator's tables, losing nothing. The summaries, verdicts and payout lines from
-- before come back out of `validator_legacy` exactly as they went in. Everything the endpoint
-- wrote cannot go back into them (a summary with a work hash is not one the old binaries read; a
-- second validator's rows have no place): the per-validator tables, the work sets, the bindings,
-- the commit journal and the reference move whole into `validator_feed_kept`, which nobody is
-- granted and nothing reads. It fails, changing nothing, while a `validator_feed_kept` from an
-- earlier rollback is still there: move that one away first.
-- The settlements are not touched, and neither are the watermarks: those recorded since stay,
-- and the old signer reuses one recorded for an epoch it closes.
-- The old signer continues from the last summary of before, so work that a later summary of
-- its validator may have been paid for would be claimed again: then it refuses, and nothing
-- changes.
-- * Its validator is the one `up` was given and wrote down (`validator_legacy.owner`), whoever
--   the reference is by now. When `up` was given none the old signer could be anybody's, and
--   any validator's summary counts.
-- * A summary may have paid once the auditor's verdict on it is ok, which is when the signer
--   sends its row; the payout lines are stored only after the chain paid, and a signer that
--   stopped in between has stored none. Whether the row went and paid is the chain's to say,
--   not this database's: an ok verdict refuses, as payout lines do.
-- * A summary of before counts by what the endpoint added to it: `up` may seed the latest one
--   unsettled, and once the endpoint signer stored its payout lines (or a verdict passed it that
--   had not before) the old signer would settle it again over another start. What `up` copied
--   counts for nothing: the old signer wrote it.
-- A later summary no verdict passed, and another validator's when ours is known, is set aside.
-- The endpoint's writes wait from here to the end, so none lands between the check and the
-- move, and one committed just before is seen.
LOCK TABLE validator.reference, validator.summaries, validator.audit_verdicts,
    validator.epoch_payouts IN ACCESS EXCLUSIVE MODE;
DO $$
DECLARE
    ours BYTEA := (SELECT o.hotkey FROM validator_legacy.owner o);
    paid BIGINT;
BEGIN
    SELECT min(s.epoch) INTO paid
    FROM validator.summaries s
    WHERE (ours IS NULL OR s.validator = ours)
      AND ((EXISTS (SELECT 1 FROM validator.epoch_payouts p
                    WHERE p.validator = s.validator AND p.epoch = s.epoch
                      AND p.summary_hash = s.hash)
            AND NOT EXISTS (SELECT 1 FROM validator_legacy.epoch_payouts l
                            WHERE l.epoch = s.epoch AND l.summary_hash = s.hash))
           OR (EXISTS (SELECT 1 FROM validator.audit_verdicts v
                       WHERE v.validator = s.validator AND v.epoch = s.epoch
                         AND v.hash = s.hash AND v.ok)
               AND NOT EXISTS (SELECT 1 FROM validator_legacy.audit_verdicts l
                               WHERE l.epoch = s.epoch AND l.hash = s.hash AND l.ok)));
    IF paid IS NOT NULL THEN
        RAISE EXCEPTION
            'epoch % may have paid (an ok verdict or payout lines of the old signer''s validator): %',
            paid,
            'the old signer would claim its work again. Keep the endpoint signer and fix forward';
    END IF;
END $$;
DROP TRIGGER reference_chain_is_its_own ON validator.reference;
DROP FUNCTION validator.reference_chain_is_its_own();
DROP TRIGGER reference_continues_itself ON validator.summaries;
DROP FUNCTION validator.reference_continues_itself();
DROP TABLE validator.write_order;
DROP TRIGGER watermarks_in_order ON validator.epoch_watermarks;
DROP FUNCTION validator.watermark_in_order();
DROP TRIGGER work_starts_at_the_watermark_before ON validator.epoch_work;
DROP FUNCTION validator.work_starts_at_the_watermark_before();
ALTER TABLE validator.epoch_work DROP CONSTRAINT epoch_work_watermark;
ALTER TABLE validator.epoch_watermarks DROP CONSTRAINT epoch_watermarks_to_seq;

REVOKE ALL ON ALL TABLES IN SCHEMA validator FROM sn46_feed;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA validator FROM sn46_feed;
REVOKE ALL ON ledger.settlements, ledger.rate_cards FROM sn46_feed;
REVOKE ALL ON SCHEMA ledger, validator FROM sn46_feed;
REVOKE ALL ON validator.epoch_payouts, validator.reference FROM sn46_api;

CREATE SCHEMA validator_feed_kept;
ALTER TABLE validator.summaries SET SCHEMA validator_feed_kept;
ALTER TABLE validator.epoch_payouts SET SCHEMA validator_feed_kept;
ALTER TABLE validator.audit_verdicts SET SCHEMA validator_feed_kept;
ALTER TABLE validator.epoch_work SET SCHEMA validator_feed_kept;
ALTER TABLE validator.bindings SET SCHEMA validator_feed_kept;
ALTER TABLE validator.commits SET SCHEMA validator_feed_kept;
ALTER TABLE validator.reference SET SCHEMA validator_feed_kept;

ALTER TABLE validator_legacy.summaries SET SCHEMA validator;
ALTER TABLE validator_legacy.epoch_payouts SET SCHEMA validator;
ALTER TABLE validator_legacy.audit_verdicts SET SCHEMA validator;
DROP TABLE validator_legacy.owner;
DROP SCHEMA validator_legacy;

CREATE OR REPLACE FUNCTION ledger.miner_balance(hotkey BYTEA)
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

CREATE OR REPLACE FUNCTION ledger.miner_payouts(hotkey BYTEA, max_rows INTEGER)
RETURNS TABLE (epoch BIGINT, claim BIGINT, credited BIGINT, carried BIGINT, written_off BIGINT)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, validator AS $$
    SELECT p.epoch, p.claim, p.credited, p.carried, p.dust_written_off
    FROM validator.epoch_payouts p
    WHERE p.hotkey = $1
    ORDER BY p.epoch DESC
    LIMIT LEAST(GREATEST(max_rows, 0), 1000)
$$;

-- The old roles as they were: the schemas, the three tables that came back and their sequence.
GRANT USAGE ON SCHEMA ledger, validator TO sn46_validator, sn46_audit;
GRANT SELECT, INSERT ON validator.summaries, validator.epoch_payouts TO sn46_validator;
GRANT SELECT ON validator.audit_verdicts TO sn46_validator;
GRANT SELECT ON validator.summaries, validator.epoch_payouts, validator.audit_verdicts
    TO sn46_audit;
GRANT INSERT ON validator.audit_verdicts TO sn46_audit;
GRANT USAGE ON SEQUENCE validator.audit_verdicts_id_seq TO sn46_audit;
GRANT SELECT ON validator.epoch_payouts TO sn46_api;
GRANT SELECT, INSERT ON validator.epoch_watermarks TO sn46_validator;
GRANT SELECT ON validator.epoch_watermarks TO sn46_audit;
GRANT SELECT ON ledger.settlements, ledger.rate_cards TO sn46_validator;
GRANT SELECT ON ledger.customers, ledger.keys, ledger.wallets, ledger.leases, ledger.routers,
    ledger.direct_holds, ledger.deposits, ledger.settlements, ledger.lease_returns,
    ledger.rate_cards, ledger.refunds TO sn46_audit;

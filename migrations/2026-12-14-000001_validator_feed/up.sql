-- Validators reach the ledger through control's ledger endpoint, never by a Postgres login
-- (ADR 0026). Control serves it with `sn46_feed`; the validator and audit roles lose every grant.
-- Several validators share one ledger, so summaries, verdicts, payout lines and the mode A commit
-- journal are keyed by the validator's hotkey: each keeps its own hash chain. The watermark stays
-- one per epoch, recorded by control and read by all, so every validator closes over the same
-- settlements.
--
-- History is kept. The summaries, verdicts and payout lines written so far are our own
-- validator's: they step aside untouched into `validator_legacy` (what `down` puts back) and are
-- copied, byte for byte, into the new tables under the reference validator's hotkey. That hotkey
-- is a deployment value: `sn46-ledger migrate <hotkey>` passes it as the session setting
-- `sn46.reference_validator` (64 hex digits). A database with validator rows is not migrated
-- without it, nor while more than its latest summary is unsettled, nor while that one is not
-- audited ok. Each refusal raises, so nothing changes.
CREATE SCHEMA validator_legacy;
ALTER TABLE validator.summaries SET SCHEMA validator_legacy;
ALTER TABLE validator.epoch_payouts SET SCHEMA validator_legacy;
ALTER TABLE validator.audit_verdicts SET SCHEMA validator_legacy;

-- Our own validator: its payout lines are what miners and the public page are shown, and its
-- latest settled summary is where a new or lagging validator starts its chain. One row.
CREATE TABLE validator.reference (
    one BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one),
    hotkey BYTEA NOT NULL CHECK (octet_length(hotkey) = 32)
);

-- The summary a chain continues from is named in full, by validator, epoch and hash: a validator
-- that starts from the reference continues another validator's summary, and two validators may
-- hold summaries of equal bytes that the chain credited differently. All three or none (the first
-- of a chain).
CREATE TABLE validator.summaries (
    validator BYTEA NOT NULL CHECK (octet_length(validator) = 32),
    epoch BIGINT NOT NULL CHECK (epoch >= 0),
    hash BYTEA NOT NULL CHECK (octet_length(hash) = 32),
    previous BYTEA CHECK (previous IS NULL OR octet_length(previous) = 32),
    bytes BYTEA NOT NULL,
    signer_sig BYTEA NOT NULL,
    previous_validator BYTEA,
    previous_epoch BIGINT,
    PRIMARY KEY (validator, epoch),
    CONSTRAINT summaries_hash UNIQUE (validator, epoch, hash),
    CONSTRAINT summaries_previous_whole CHECK (
        (previous IS NULL) = (previous_validator IS NULL)
        AND (previous IS NULL) = (previous_epoch IS NULL)
    ),
    CONSTRAINT summaries_previous_earlier CHECK (previous_epoch < epoch),
    CONSTRAINT summaries_previous FOREIGN KEY (previous_validator, previous_epoch, previous)
        REFERENCES validator.summaries (validator, epoch, hash)
);

CREATE TABLE validator.epoch_payouts (
    validator BYTEA NOT NULL CHECK (octet_length(validator) = 32),
    epoch BIGINT NOT NULL CHECK (epoch >= 0),
    uid INTEGER NOT NULL CHECK (uid BETWEEN 0 AND 65535),
    hotkey BYTEA NOT NULL CHECK (octet_length(hotkey) = 32),
    claim BIGINT NOT NULL CHECK (claim >= 0),
    credited BIGINT NOT NULL CHECK (credited >= 0),
    carried BIGINT NOT NULL CHECK (carried >= 0),
    dust_written_off BIGINT NOT NULL CHECK (dust_written_off >= 0),
    -- Epochs in a row the hotkey was owed nothing: the dust rule's count, stored so a restarted
    -- signer settles the next epoch as one that never stopped. NULL only on a line from before
    -- the counts were stored: the signer kept them in memory and lost them at every restart, so
    -- there is nothing to rebuild them from, and such a line counts from zero (a write-off comes
    -- later, never sooner).
    idle_epochs BIGINT CHECK (idle_epochs >= 0),
    summary_hash BYTEA NOT NULL CHECK (octet_length(summary_hash) = 32),
    PRIMARY KEY (validator, epoch, hotkey)
);
-- A miner's lines under one validator, newest first: what its balance and its payout page read.
CREATE INDEX epoch_payouts_by_miner ON validator.epoch_payouts (validator, hotkey, epoch);

CREATE TABLE validator.audit_verdicts (
    id BIGSERIAL PRIMARY KEY,
    validator BYTEA NOT NULL CHECK (octet_length(validator) = 32),
    epoch BIGINT NOT NULL CHECK (epoch >= 0),
    hash BYTEA NOT NULL CHECK (octet_length(hash) = 32),
    ok BOOLEAN NOT NULL,
    reason TEXT NOT NULL,
    auditor_sig BYTEA NOT NULL,
    at_ms BIGINT NOT NULL CHECK (at_ms >= 0)
);
CREATE INDEX audit_verdicts_by_summary ON validator.audit_verdicts (validator, epoch, hash);

-- The public key in an SS58 address (how a summary names a hotkey): the 32 bytes before its two
-- checksum bytes, whatever its network prefix. Only for the check below, and dropped after it.
-- It checks no checksum and no spelling: that a summary reads as one, its addresses included,
-- is the Rust parser's to say (below).
CREATE FUNCTION pg_temp.ss58_key(address TEXT) RETURNS BYTEA LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    alphabet CONSTANT TEXT := '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
    n NUMERIC := 0;
    digit INT;
    key BYTEA := '';
BEGIN
    IF length(address) NOT BETWEEN 40 AND 60 THEN
        RAISE EXCEPTION 'not an SS58 address';
    END IF;
    FOR i IN 1 .. length(address) LOOP
        digit := strpos(alphabet, substr(address, i, 1)) - 1;
        IF digit < 0 THEN
            RAISE EXCEPTION 'not an SS58 address';
        END IF;
        n := n * 58 + digit;
    END LOOP;
    n := div(n, 65536);
    FOR i IN 1 .. 32 LOOP
        key := set_byte('\x00'::BYTEA, 0, mod(n, 256)::INT) || key;
        n := div(n, 256);
    END LOOP;
    RETURN key;
END $$;

DO $$
DECLARE
    given TEXT := NULLIF(current_setting('sn46.reference_validator', true), '');
    -- The hashes (hex, space-separated) of the summaries `sn46-ledger migrate` read as canonical
    -- summaries with the parser every signer uses (`EpochSummary::parse`): it checks what SQL
    -- cannot (an address's checksum and its one spelling), and it read them on this session
    -- before the migration began.
    parsed TEXT := COALESCE(current_setting('sn46.legacy_summaries_parsed', true), '');
    ours BYTEA;
    summary RECORD;
    unsettled BIGINT;
    claimed TEXT[];
    settled TEXT[];
BEGIN
    -- Every chain goes on from the latest summary, and a close starts from the settlement of the
    -- one before it, so the two latest are checked. A summary is settled whole: each payout line
    -- of its epoch, whatever hash it names, is one of its lines (hotkey, UID and claim) under its
    -- hash, and accounts for its claim as the payout core settles one (the credit pays the claim
    -- up to the claim, the rest is carried or written off whole, never split), one line for each
    -- of its lines (one with no lines stores none): the epoch crate's `settles`. One line short
    -- (a signer stopped half way, or a line the old (epoch, uid) key dropped), one under another
    -- hash or another hotkey, would leave a miner's balance out of the next close or carry the
    -- wrong one, so it is refused by name, never guessed at; so is a summary that does not read
    -- as one.
    -- The latest may be unsettled: the old signer settles N and closes N+1 in one tick, so it
    -- is never stopped with its latest settled. It is seeded as it is, and the endpoint signer
    -- settles it from its stored bytes once its row paid. That needs its predecessor settled
    -- (two unsettled are refused) and its row audited ok by our auditor (its latest verdict):
    -- the row was sent or is about to be, and nothing rebuilds it to audit it again. Each of the
    -- two is checked on its own: a settled latest summary does not vouch for the one before.
    FOR summary IN SELECT l.epoch, l.hash, l.bytes FROM validator_legacy.summaries l
             ORDER BY l.epoch DESC LIMIT 2 LOOP
        BEGIN
            claimed := ARRAY(
                SELECT encode(pg_temp.ss58_key(m ->> 'hotkey'), 'hex') || ' uid '
                       || (m ->> 'uid') || ' claims ' || (m ->> 'claim')
                FROM jsonb_array_elements(
                    convert_from(summary.bytes, 'UTF8')::jsonb -> 'miners') m
                ORDER BY 1);
            IF jsonb_typeof(convert_from(summary.bytes, 'UTF8')::jsonb -> 'miners')
                    IS DISTINCT FROM 'array'
                OR array_position(claimed, NULL) IS NOT NULL
                OR NOT (encode(summary.hash, 'hex') = ANY (string_to_array(parsed, ' '))) THEN
                claimed := NULL;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            claimed := NULL;
        END;
        IF claimed IS NULL THEN
            RAISE EXCEPTION
                'legacy_summary_unreadable: the summary of epoch % does not read as a summary',
                summary.epoch;
        END IF;
        settled := ARRAY(
            SELECT encode(p.hotkey, 'hex') || ' uid ' || p.uid || ' claims ' || p.claim
                   || CASE WHEN p.summary_hash = summary.hash
                            AND p.carried + p.dust_written_off = p.claim - least(p.credited, p.claim)
                            AND (p.carried = 0 OR p.dust_written_off = 0)
                       THEN '' ELSE ' (not a line of this settlement)' END
            FROM validator_legacy.epoch_payouts p
            WHERE p.epoch = summary.epoch ORDER BY 1);
        CONTINUE WHEN settled = claimed;
        IF cardinality(settled) > 0 THEN
            RAISE EXCEPTION 'legacy_payouts_incomplete: %',
                format('the summary of epoch %s has %s lines and %s payout lines that match them '
                       'among %s', summary.epoch, cardinality(claimed),
                       (SELECT count(*) FROM unnest(settled) line WHERE line = ANY (claimed)),
                       cardinality(settled));
        END IF;
        IF unsettled IS NOT NULL THEN
            RAISE EXCEPTION 'legacy_summary_unsettled: %',
                format('the summaries of epochs %s and %s are both not settled: the signer that '
                       'closed them settles the earlier first', summary.epoch, unsettled);
        END IF;
        IF summary.epoch < (SELECT max(l.epoch) FROM validator_legacy.summaries l) THEN
            RAISE EXCEPTION 'legacy_summary_unsettled: %',
                format('the summary of epoch %s is not settled, and only the latest may wait '
                       'for its settlement', summary.epoch);
        END IF;
        IF NOT COALESCE((SELECT v.ok FROM validator_legacy.audit_verdicts v
                         WHERE v.epoch = summary.epoch AND v.hash = summary.hash
                         ORDER BY v.id DESC LIMIT 1), false) THEN
            RAISE EXCEPTION 'legacy_summary_unaudited: %',
                format('the summary of epoch %s is not settled and not audited ok: stop the '
                       'signer once its auditor passed it', summary.epoch);
        END IF;
        unsettled := summary.epoch;
    END LOOP;
    IF given IS NOT NULL THEN
        IF given !~ '^[0-9a-f]{64}$' THEN
            RAISE EXCEPTION 'sn46.reference_validator is not a public key in 64 hex digits';
        END IF;
        ours := decode(given, 'hex');
        INSERT INTO validator.reference (hotkey) VALUES (ours);
    ELSIF EXISTS (SELECT 1 FROM validator_legacy.summaries)
        OR EXISTS (SELECT 1 FROM validator_legacy.epoch_payouts)
        OR EXISTS (SELECT 1 FROM validator_legacy.audit_verdicts) THEN
        RAISE EXCEPTION 'this ledger holds validator rows: name the validator they belong to %',
            '(sn46-ledger migrate <reference validator hotkey>)';
    END IF;
    -- Whose the tables of before are, for `down`: the old signer is this validator's whoever the
    -- reference is by then, and with no hotkey given nobody knows whose it would be. Kept where
    -- no role reaches, so nothing the endpoint writes can change it.
    CREATE TABLE validator_legacy.owner (
        one BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one),
        hotkey BYTEA CHECK (hotkey IS NULL OR octet_length(hotkey) = 32)
    );
    INSERT INTO validator_legacy.owner (hotkey) VALUES (ours);
    -- Ascending, so each summary's predecessor is there before it. A `previous` no stored
    -- summary has fails the all-or-none check: such a chain is not migrated blind.
    INSERT INTO validator.summaries
    SELECT ours, s.epoch, s.hash, s.previous, s.bytes, s.signer_sig,
           CASE WHEN e.epoch IS NOT NULL THEN ours END, e.epoch
    FROM validator_legacy.summaries s
    LEFT JOIN LATERAL (SELECT max(b.epoch) AS epoch FROM validator_legacy.summaries b
                       WHERE b.hash = s.previous AND b.epoch < s.epoch) e ON TRUE
    ORDER BY s.epoch;
    INSERT INTO validator.epoch_payouts
    SELECT ours, p.epoch, p.uid, p.hotkey, p.claim, p.credited, p.carried, p.dust_written_off,
           NULL, p.summary_hash
    FROM validator_legacy.epoch_payouts p;
    INSERT INTO validator.audit_verdicts
    SELECT v.id, ours, v.epoch, v.hash, v.ok, v.reason, v.auditor_sig, v.at_ms
    FROM validator_legacy.audit_verdicts v;
    -- New verdicts number on from the old ones.
    PERFORM setval('validator.audit_verdicts_id_seq', max(v.id))
    FROM validator_legacy.audit_verdicts v HAVING max(v.id) IS NOT NULL;
END $$;
-- A temporary function outlives the transaction on its session: a `down` and an `up` on the same
-- connection would find it there.
DROP FUNCTION pg_temp.ss58_key(TEXT);

-- The miners' balances, their payout lines, the public page and reconcile read the payout lines
-- the reference validator wrote. A validator that started from another's settled summary wrote
-- none for the epochs before it, so with it as the reference a miner would be shown as never
-- paid for them. The reference is therefore a validator whose whole chain is its own: one that
-- holds a summary continuing another validator's cannot be named, and the reference cannot store
-- such a summary. (Accounting along the chain instead is a design of its own.) And once any
-- validator has a summary, the reference is one that has: with none it would close from the
-- journal's start, over work the summaries of before already paid.
--
-- These checks, and those on watermarks and work sets below, each read what other writers
-- wrote. So each first updates the one row of `validator.write_order`: writers go one at a time,
-- under READ COMMITTED the check then reads what the one before committed, and a transaction
-- whose snapshot is older than that (REPEATABLE READ, SERIALIZABLE) fails with a serialization
-- error instead of passing on what it cannot see.
CREATE TABLE validator.write_order (
    one BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one),
    writes BIGINT NOT NULL DEFAULT 0
);
INSERT INTO validator.write_order DEFAULT VALUES;
CREATE FUNCTION validator.reference_chain_is_its_own() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    inherited BIGINT;
BEGIN
    UPDATE validator.write_order SET writes = writes + 1;
    SELECT min(s.epoch) INTO inherited FROM validator.summaries s
    WHERE s.validator = NEW.hotkey AND s.previous_validator <> NEW.hotkey;
    IF inherited IS NOT NULL THEN
        RAISE EXCEPTION
            'reference_chain_not_its_own: its summary of epoch % continues another validator''s',
            inherited
            USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (SELECT 1 FROM validator.summaries)
        AND NOT EXISTS (SELECT 1 FROM validator.summaries s WHERE s.validator = NEW.hotkey) THEN
        RAISE EXCEPTION
            'reference_has_no_checkpoint: it has no summary to go on from, and others have'
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reference_chain_is_its_own BEFORE INSERT OR UPDATE ON validator.reference
    FOR EACH ROW EXECUTE FUNCTION validator.reference_chain_is_its_own();
CREATE FUNCTION validator.reference_continues_itself() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.previous_validator IS DISTINCT FROM NEW.validator THEN
        UPDATE validator.write_order SET writes = writes + 1;
        IF NEW.previous_validator IS NOT NULL
            AND EXISTS (SELECT 1 FROM validator.reference r WHERE r.hotkey = NEW.validator) THEN
            RAISE EXCEPTION
                'reference_chain_not_its_own: the reference continues its own summaries only'
                USING ERRCODE = 'check_violation';
        END IF;
        -- A first summary of another validator while the reference has none: the reference
        -- could then never be named again (above), so it stores the first summary.
        IF NEW.previous_validator IS NULL
            AND EXISTS (SELECT 1 FROM validator.reference r
                        WHERE r.hotkey <> NEW.validator
                          AND NOT EXISTS (SELECT 1 FROM validator.summaries s
                                          WHERE s.validator = r.hotkey)) THEN
            RAISE EXCEPTION
                'reference_has_no_checkpoint: the reference validator stores the first summary'
                USING ERRCODE = 'check_violation';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reference_continues_itself BEFORE INSERT ON validator.summaries
    FOR EACH ROW EXECUTE FUNCTION validator.reference_continues_itself();

-- A watermark is recorded once per epoch, in epoch order. When control was away over one or more
-- boundaries it records, on its return, a watermark for each boundary it missed, oldest first, at
-- the ledger sequence of that moment: the first carries the backlog, the others are empty. So a
-- watermark never lies below an earlier epoch's or above a later one's: the ranges between them
-- neither overlap nor skip a settlement.
-- A work set (below) is stored once and starts at the watermark before its epoch's, so a
-- watermark recorded late, for an epoch below one whose work set is stored, may not lie beyond
-- that set's start: the two would hold the same settlements. It may lie at it, and is empty.
-- Both checks, and the work set's, go through `validator.write_order` (above).
ALTER TABLE validator.epoch_watermarks
    ADD CONSTRAINT epoch_watermarks_to_seq UNIQUE (epoch, to_seq);
CREATE FUNCTION validator.watermark_in_order() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE validator.write_order SET writes = writes + 1;
    IF EXISTS (SELECT 1 FROM validator.epoch_watermarks w
               WHERE (w.epoch < NEW.epoch AND w.to_seq > NEW.to_seq)
                  OR (w.epoch > NEW.epoch AND w.to_seq < NEW.to_seq)) THEN
        RAISE EXCEPTION 'the watermark of epoch % at % is out of order', NEW.epoch, NEW.to_seq
            USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (SELECT 1 FROM validator.epoch_work k
               WHERE k.epoch > NEW.epoch AND k.from_seq < NEW.to_seq) THEN
        RAISE EXCEPTION
            'the watermark of epoch % at % is out of order: a later work set starts before it',
            NEW.epoch, NEW.to_seq
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER watermarks_in_order BEFORE INSERT ON validator.epoch_watermarks
    FOR EACH ROW EXECUTE FUNCTION validator.watermark_in_order();

-- An epoch's work set: the miner settlements in `(from_seq, to_seq]`, those owing nothing
-- included, stripped of customers and keys, built once by control when it records the watermark
-- (late for a missed boundary) and served to every validator from here. The blob's layout is the
-- epoch crate's: the ledger stores the bytes and their SHA-256, which the summary carries.
CREATE TABLE validator.epoch_work (
    epoch BIGINT PRIMARY KEY,
    from_seq BIGINT NOT NULL CHECK (from_seq >= 0),
    to_seq BIGINT NOT NULL CHECK (to_seq >= from_seq),
    rows_count BIGINT NOT NULL CHECK (rows_count >= 0),
    blob BYTEA NOT NULL,
    sha256 BYTEA NOT NULL CHECK (octet_length(sha256) = 32),
    built_ms BIGINT NOT NULL CHECK (built_ms >= 0),
    -- The work set ends at its epoch's watermark.
    CONSTRAINT epoch_work_watermark FOREIGN KEY (epoch, to_seq)
        REFERENCES validator.epoch_watermarks (epoch, to_seq),
    -- No settlement is in two work sets, whatever the writer saw when it built its own: the
    -- database checks this against every committed set (an empty set overlaps none).
    CONSTRAINT epoch_work_disjoint
        EXCLUDE USING gist (int8range(from_seq, to_seq, '(]') WITH &&)
);
-- And it starts at the watermark of the epoch recorded before it (at 0, the journal's start,
-- when there is none): with the check on a late watermark, the work sets tile the journal, so
-- no settlement is in two of them.
CREATE FUNCTION validator.work_starts_at_the_watermark_before() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    before BIGINT;
BEGIN
    UPDATE validator.write_order SET writes = writes + 1;
    SELECT w.to_seq INTO before FROM validator.epoch_watermarks w
    WHERE w.epoch < NEW.epoch ORDER BY w.epoch DESC LIMIT 1;
    IF NEW.from_seq <> COALESCE(before, 0) THEN
        RAISE EXCEPTION 'the work set of epoch % starts at %, not at the watermark before it (%)',
            NEW.epoch, NEW.from_seq, COALESCE(before, 0)
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER work_starts_at_the_watermark_before BEFORE INSERT ON validator.epoch_work
    FOR EACH ROW EXECUTE FUNCTION validator.work_starts_at_the_watermark_before();

-- Which ed25519 keys sign for a validator hotkey: bound by the hotkey's own signature. The
-- generation only rises, so an old binding is never replayed over a newer one.
CREATE TABLE validator.bindings (
    hotkey BYTEA PRIMARY KEY CHECK (octet_length(hotkey) = 32),
    signer_key BYTEA NOT NULL CHECK (octet_length(signer_key) = 32),
    auditor_key BYTEA NOT NULL CHECK (octet_length(auditor_key) = 32),
    generation BIGINT NOT NULL CHECK (generation >= 0),
    bound_ms BIGINT NOT NULL CHECK (bound_ms >= 0)
);

-- Mode A: a row committed for a claim epoch, before the commit goes (commit_block NULL) and after
-- it landed. A restart keeps the row only when the chain shows that commit.
CREATE TABLE validator.commits (
    validator BYTEA NOT NULL CHECK (octet_length(validator) = 32),
    epoch BIGINT NOT NULL CHECK (epoch >= 0),
    row_hash BYTEA NOT NULL CHECK (octet_length(row_hash) = 32),
    reveal_round BIGINT NOT NULL CHECK (reveal_round >= 0),
    commit_block BIGINT CHECK (commit_block IS NULL OR commit_block >= 0),
    PRIMARY KEY (validator, epoch)
);

-- A miner's balance and payout lines are our own validator's: its latest settled epoch, that
-- epoch's watermark and its lines for the hotkey, whatever another validator settled. What the
-- hotkey was owed (`ledger.miner_owed`, and the owed and pending sums here) comes from the
-- settlements and is nobody's in particular.
CREATE OR REPLACE FUNCTION ledger.miner_balance(hotkey BYTEA)
RETURNS TABLE (owed NUMERIC, paid NUMERIC, excess NUMERIC, written_off NUMERIC, queued BIGINT,
               pending NUMERIC)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ledger, validator AS $$
    WITH settled AS (
        SELECT w.to_seq FROM validator.epoch_watermarks w
        WHERE w.epoch = (SELECT max(p.epoch) FROM validator.epoch_payouts p
                         WHERE p.validator = (SELECT r.hotkey FROM validator.reference r))
    ), mine AS (
        SELECT * FROM validator.epoch_payouts p
        WHERE p.validator = (SELECT r.hotkey FROM validator.reference r) AND p.hotkey = $1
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
    WHERE p.validator = (SELECT r.hotkey FROM validator.reference r) AND p.hotkey = $1
    ORDER BY p.epoch DESC
    LIMIT LEAST(GREATEST(max_rows, 0), 1000)
$$;

-- The old roles keep their names and nothing else: no table, and no schema either. Nobody is
-- granted `validator_legacy`, and the grants its tables and their sequence brought with them
-- (a table keeps its grants when it changes schema) go too; `down` gives all of them back.
REVOKE ALL ON validator.epoch_watermarks FROM sn46_validator, sn46_audit;
REVOKE ALL ON ledger.settlements, ledger.rate_cards FROM sn46_validator;
REVOKE ALL ON ALL TABLES IN SCHEMA ledger FROM sn46_audit;
REVOKE ALL ON SCHEMA ledger, validator FROM sn46_validator, sn46_audit;
REVOKE ALL ON ALL TABLES IN SCHEMA validator_legacy FROM sn46_validator, sn46_audit, sn46_api;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA validator_legacy FROM sn46_validator, sn46_audit;

-- The endpoint's role reads the miner side of the journal (the record names the customer, which
-- control strips; the customer tables stay closed to it) and the rate cards, and writes validator
-- rows once: no UPDATE or DELETE but a rebinding, the reference and a commit's landing block.
GRANT USAGE ON SCHEMA ledger, validator TO sn46_feed;
GRANT SELECT (ledger_seq, record, payee_hotkey) ON ledger.settlements TO sn46_feed;
GRANT SELECT ON ledger.rate_cards TO sn46_feed;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA validator TO sn46_feed;
GRANT UPDATE (signer_key, auditor_key, generation, bound_ms) ON validator.bindings TO sn46_feed;
GRANT UPDATE (hotkey) ON validator.reference TO sn46_feed;
GRANT UPDATE (commit_block) ON validator.commits TO sn46_feed;
GRANT UPDATE (writes) ON validator.write_order TO sn46_feed;
GRANT USAGE ON SEQUENCE validator.audit_verdicts_id_seq TO sn46_feed;

-- The public miners page counts the reference validator's payout lines.
GRANT SELECT ON validator.epoch_payouts, validator.reference TO sn46_api;

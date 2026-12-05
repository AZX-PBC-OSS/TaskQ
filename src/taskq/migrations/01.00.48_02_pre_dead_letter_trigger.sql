-- Formal dead-letter queue capture and reopen triggers. Forward-only; there
-- is no down migration. To revert, restore from backup. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY TRIGGERS
-- ------------
-- Every terminal writer in the codebase (the consumer's mark_failed, the
-- crash/deadline sweeps, the heartbeat isolation arm, mark_interrupted's
-- deadline arm, the workflow finalize statements) and every rolling-deploy
-- binary still running the previous release writes "{schema}".jobs directly.
-- Capturing at the table is the only seam that sees all of them without
-- touching any of them, and it keeps the capture atomic with the status
-- change it describes.
--
-- LOCK SCOPE
-- ----------
-- CREATE OR REPLACE FUNCTION and CREATE TRIGGER are catalog writes. The
-- whole file runs in the migration runner's single transaction. No backfill,
-- index build, validation scan, or destructive statement exists. The trigger
-- installs are LAST.
--
-- SEARCH_PATH SAFETY
-- ------------------
-- Both functions run with invoker rights, so a caller's search_path can
-- shadow an unqualified operator or built-in. Every operator is written
-- OPERATOR(pg_catalog.<op>), every built-in is pg_catalog-qualified, and the
-- DLQ table is schema-qualified. A decoy schema that defines @>, ?, ->>, =,
-- <>, >= and friends must never be reached by this trigger; the regression
-- pin lives beside the existing decoy-search_path proof.
--
-- The WHEN clauses are part of the same contract: an unqualified comparison
-- there would resolve through the caller's search_path before the function
-- is ever entered.
--
-- CAPTURE SHAPE
-- -------------
-- * Only a transition INTO failed/crashed creates an entry, and only for a
--   non-root row (NEW.step_key is NULL or not '__flow__'). A widget that was
--   already failed/crashed does not open a second episode; the partial unique
--   index dead_letter_entries_open_source_uniq enforces one open row per
--   source, and ON CONFLICT ... DO NOTHING makes the duplicate a no-op
--   instead of an error that would abort the operator's UPDATE.
-- * The reason ladder is structural and ordered; both backends evaluate the
--   same ladder (the in-memory mirror keeps it in taskq/dlq.py). A payload
--   that cannot be decoded outranks a deadline, which outranks a crash.
-- * flow_id and has_batch_id read metadata WITHOUT copying it: ->> and ?
--   are scalar reads, no TOAST detoast of the payload column, no JSON copy.
--
-- REOPEN SHAPE
-- ------------
-- A source that leaves failed/crashed (retry_job, a workflow re-pend, any
-- future writer) closes its open entry automatically. That reconciliation is
-- what keeps "open in the DLQ" and "terminal in jobs" from disagreeing, and
-- it means legacy retry paths need no DLQ awareness.

CREATE OR REPLACE FUNCTION "{schema}".capture_dead_letter_entry()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $capture$
DECLARE
    v_reason text;
    v_owner_kind text;
BEGIN
    IF NEW.step_key IS NULL THEN
        v_owner_kind := 'vanilla';
    ELSE
        v_owner_kind := 'workflow_node';
    END IF;

    IF NEW.error_class OPERATOR(pg_catalog.=) 'CorruptJobDataError'
       OR NEW.error_class OPERATOR(pg_catalog.=) 'PayloadValidationError'
       OR NEW.error_class OPERATOR(pg_catalog.=) 'ResultTooLarge'
       OR NEW.error_class OPERATOR(pg_catalog.=) 'UnencodableValue' THEN
        v_reason := 'poison';
    ELSIF NEW.error_class OPERATOR(pg_catalog.=) 'DeadlineExceeded' THEN
        v_reason := 'deadline_exceeded';
    ELSIF NEW.status OPERATOR(pg_catalog.=) 'crashed' THEN
        v_reason := 'crashed';
    ELSIF NEW.retry_kind OPERATOR(pg_catalog.=) 'non_retryable' THEN
        v_reason := 'non_retryable';
    ELSIF NEW.attempt OPERATOR(pg_catalog.>=) NEW.max_attempts THEN
        v_reason := 'retries_exhausted';
    ELSE
        v_reason := 'failed';
    END IF;

    INSERT INTO "{schema}".dead_letter_entries (
        source_job_id,
        source_attempt,
        source_finished_at,
        actor,
        queue,
        error_class,
        original_status,
        dlq_reason,
        owner_kind,
        flow_id,
        step_key,
        has_batch_id
    )
    VALUES (
        NEW.id,
        NEW.attempt,
        NEW.finished_at,
        NEW.actor,
        NEW.queue,
        NEW.error_class,
        NEW.status,
        v_reason,
        v_owner_kind,
        (NEW.metadata OPERATOR(pg_catalog.->>) 'flow_id'),
        NEW.step_key,
        (NEW.metadata OPERATOR(pg_catalog.?) 'batch_id')
    )
    ON CONFLICT (source_job_id) WHERE state OPERATOR(pg_catalog.=) 'open' DO NOTHING;

    RETURN NULL;
END;
$capture$;

CREATE OR REPLACE FUNCTION "{schema}".reopen_dead_letter_source()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $reopen$
BEGIN
    UPDATE "{schema}".dead_letter_entries
       SET state = 'source_reopened',
           closed_at = pg_catalog.clock_timestamp(),
           close_reason = 'source_reopened'
     WHERE source_job_id OPERATOR(pg_catalog.=) NEW.id
       AND state OPERATOR(pg_catalog.=) 'open';
    RETURN NULL;
END;
$reopen$;

DROP TRIGGER IF EXISTS dead_letter_entry_capture ON "{schema}".jobs;

CREATE TRIGGER dead_letter_entry_capture
AFTER UPDATE OF status ON "{schema}".jobs
FOR EACH ROW
WHEN (
    OLD.status OPERATOR(pg_catalog.<>) NEW.status
    AND (
        NEW.status OPERATOR(pg_catalog.=) 'failed'
        OR NEW.status OPERATOR(pg_catalog.=) 'crashed'
    )
    AND (NEW.step_key IS NULL OR NEW.step_key OPERATOR(pg_catalog.<>) '__flow__')
)
EXECUTE FUNCTION "{schema}".capture_dead_letter_entry();

DROP TRIGGER IF EXISTS dead_letter_source_reopen ON "{schema}".jobs;

CREATE TRIGGER dead_letter_source_reopen
AFTER UPDATE OF status ON "{schema}".jobs
FOR EACH ROW
WHEN (
    (
        OLD.status OPERATOR(pg_catalog.=) 'failed'
        OR OLD.status OPERATOR(pg_catalog.=) 'crashed'
    )
    AND NEW.status OPERATOR(pg_catalog.<>) 'failed'
    AND NEW.status OPERATOR(pg_catalog.<>) 'crashed'
    AND (NEW.step_key IS NULL OR NEW.step_key OPERATOR(pg_catalog.<>) '__flow__')
)
EXECUTE FUNCTION "{schema}".reopen_dead_letter_source();

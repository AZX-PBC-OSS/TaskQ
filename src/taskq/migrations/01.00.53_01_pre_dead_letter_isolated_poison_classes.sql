-- Extend the dead-letter capture trigger's poison classification with the
-- process-isolated sync-actor boundary errors (`IsolatedPayloadTooLargeError`
-- and `IsolatedResultValidationError`), keeping PostgreSQL and the in-memory
-- mirror (`taskq/dlq.py`) identical. Forward-only; there is no down migration.
-- To revert, restore from backup (or replace `capture_dead_letter_entry()`
-- with its 01.00.48_02 body). The literal "{schema}" token is substituted at
-- apply time by the migration runner.
--
-- LOCK SCOPE
-- ----------
-- Catalog-only `CREATE OR REPLACE FUNCTION`; no table lock, no backfill, and
-- no index build. The trigger definition installed by 01.00.48_02 already
-- invokes "{schema}".capture_dead_letter_entry() and stays untouched.
--
-- SEARCH_PATH SAFETY
-- ------------------
-- Matches 01.00.48_02: every operator uses OPERATOR(pg_catalog.<op>) and the
-- DLQ table is schema-qualified so a caller's search_path can never shadow
-- built-in operators inside the invoker-rights trigger function.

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
       OR NEW.error_class OPERATOR(pg_catalog.=) 'UnencodableValue'
       OR NEW.error_class OPERATOR(pg_catalog.=) 'IsolatedPayloadTooLargeError'
       OR NEW.error_class OPERATOR(pg_catalog.=) 'IsolatedResultValidationError' THEN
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

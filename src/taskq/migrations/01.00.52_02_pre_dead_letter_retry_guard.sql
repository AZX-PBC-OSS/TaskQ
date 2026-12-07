-- Mutual exclusion between DLQ redrive and the source job's operator retry.
-- Forward-only; there is no down migration. To revert, drop the trigger and
-- its function. The literal "{schema}" token is substituted at apply time by
-- the migration runner.
--
-- WHY. Redrive creates a pending clone of a terminal source and closes the
-- episode as 'redriven', while the source job stays failed/crashed.
-- retry_job had no redriven-episode guard, so a redrive followed by (or
-- raced with) a retry re-pended the source too, and the same
-- non-idempotent work ran twice. Arbitrating at the table sees every
-- writer, every legacy 'redriven' row, and every rolling-deploy binary
-- without touching application code.
--
-- GUARD SHAPE. A BEFORE UPDATE OF status trigger on every terminal-state
-- exit retry_job supports. Failed/crashed is the normal redriven shape; the
-- other terminal states are reachable in a legacy estate whose pre-guard
-- retry already re-pended a redriven source. The trigger examines the row's
-- 'open'/'redriven' episodes in dead_letter_id order, locking each examined
-- row, and suppresses the UPDATE (RETURN NULL) when a 'redriven' one exists.
-- Under READ COMMITTED a waiter blocked on a redrive's 'open' row
-- re-evaluates the predicate after the redrive commits, still matches
-- because 'redriven' is in the predicate, and is suppressed; when the retry
-- locks first it proceeds, and a redrive that wakes later sees
-- 'source_reopened' and creates nothing. A retry takes the source row before
-- the episode; redrive holds only the episode row and inserts a new job
-- rather than locking the source, so there is no reverse row-lock edge and
-- the trigger's own row order is deterministic: deadlock free.
--
-- LOCK SCOPE. CREATE OR REPLACE FUNCTION and CREATE TRIGGER are catalog
-- writes in the runner's single transaction. No backfill, index build,
-- validation scan, or destructive statement. Installing the trigger takes a
-- brief lock on jobs that neither scans nor rewrites it. The trigger install
-- is LAST.
--
-- SEARCH_PATH SAFETY. The function runs with invoker rights, so every
-- operator is OPERATOR(pg_catalog.<op>), every built-in is pg_catalog
-- qualified, and both relations are schema qualified; a caller's decoy
-- schema must never be reached. The WHEN clause is part of the same
-- contract.
--
-- RETURN CONTRACT. RETURN NULL makes retry_job's guarded UPDATE match no
-- row, which its existing rec-is-None diagnostic path reports as False; no
-- wake notification is sent and no batch is reopened.

CREATE OR REPLACE FUNCTION "{schema}".guard_redriven_source_retry()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $guard$
DECLARE
    v_state text;
BEGIN
    FOR v_state IN
        SELECT dle.state
        FROM "{schema}".dead_letter_entries AS dle
        WHERE dle.source_job_id OPERATOR(pg_catalog.=) NEW.id
          AND (
              dle.state OPERATOR(pg_catalog.=) 'open'
              OR dle.state OPERATOR(pg_catalog.=) 'redriven'
          )
        ORDER BY dle.dead_letter_id
        FOR UPDATE
    LOOP
        IF v_state OPERATOR(pg_catalog.=) 'redriven' THEN
            RETURN NULL;
        END IF;
    END LOOP;
    RETURN NEW;
END;
$guard$;

DROP TRIGGER IF EXISTS dead_letter_source_retry_guard ON "{schema}".jobs;

CREATE TRIGGER dead_letter_source_retry_guard
BEFORE UPDATE OF status ON "{schema}".jobs
FOR EACH ROW
WHEN (
    (
        OLD.status OPERATOR(pg_catalog.=) 'failed'
        OR OLD.status OPERATOR(pg_catalog.=) 'crashed'
        OR OLD.status OPERATOR(pg_catalog.=) 'succeeded'
        OR OLD.status OPERATOR(pg_catalog.=) 'cancelled'
        OR OLD.status OPERATOR(pg_catalog.=) 'abandoned'
    )
    AND NEW.status OPERATOR(pg_catalog.<>) 'failed'
    AND NEW.status OPERATOR(pg_catalog.<>) 'crashed'
    AND (NEW.step_key IS NULL OR NEW.step_key OPERATOR(pg_catalog.<>) '__flow__')
)
EXECUTE FUNCTION "{schema}".guard_redriven_source_retry();

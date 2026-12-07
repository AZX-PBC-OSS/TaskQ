-- Mutual exclusion between DLQ redrive and the source job's operator retry:
-- the source must not be re-pended, and the episode that says so must not be
-- deleted while the source row is still in hot jobs. Both halves ship in this
-- one file. Forward-only; there is no down migration. To revert, drop both
-- triggers and their functions. The literal "{schema}" token is substituted
-- at apply time by the migration runner.
--
-- WHY. Redrive creates a pending clone of a terminal source and closes the
-- episode as 'redriven', while the source job stays failed/crashed. retry_job
-- had no redriven-episode guard, so a redrive followed by (or raced with) a
-- retry re-pended the source too, and the same non-idempotent work ran twice.
-- Arbitrating at the table sees every writer, every legacy 'redriven' row, and
-- every rolling-deploy binary without touching application code.
--
-- WHY ONE FILE. Neither guard is safe alone: a retry refusal whose episode the
-- retention prune may delete re-opens the duplicate execution the moment the
-- episode ages out. Migration files commit independently, and the upgrade
-- guide supports pausing the pre phase at 01.00.52_03 to pre-build an index out
-- of band, so an old leader's unchanged 01.00.48 prune runs against that
-- paused schema for as long as the operator's index build takes. The pair
-- therefore has to become visible in one transaction.
--
-- ── dead_letter_source_retry_guard ──
-- A BEFORE UPDATE OF status trigger on every terminal-state exit retry_job
-- supports. Failed/crashed is the normal redriven shape; the other terminal
-- states are reachable in a legacy estate whose pre-guard retry already
-- re-pended a redriven source. The trigger examines the row's 'open'/
-- 'redriven' episodes in dead_letter_id order, locking each examined row, and
-- suppresses the UPDATE (RETURN NULL) when a 'redriven' one exists. Under
-- READ COMMITTED a waiter blocked on a redrive's 'open' row re-evaluates the
-- predicate after the redrive commits, still matches because 'redriven' is in
-- the predicate, and is suppressed; when the retry locks first it proceeds,
-- and a redrive that wakes later sees 'source_reopened' and creates nothing.
--
-- ── dead_letter_redriven_hot_delete_guard ──
-- A BEFORE DELETE trigger on dead_letter_entries that suppresses the DELETE
-- (RETURN NULL) while this episode's source row is still in the hot jobs
-- table. That covers every delete writer: the new prune, a raw operator
-- DELETE, and a pre-01.00.52 leader still running the 01.00.48 prune
-- statement, which deletes any aged closed episode, 'redriven' included.
--
-- It asks the authoritative question at delete time - one primary-key EXISTS
-- lookup per 'redriven' row offered for deletion - and its WHEN clause fires
-- for no other state, so 'discarded', 'source_reopened', and 'open' rows pay
-- nothing. Once 01.00.52_03's verdict column exists, 01.00.52_05 narrows the
-- WHEN clause to OLD.source_in_hot_jobs IS DISTINCT FROM FALSE so the prune
-- skips even the lookup for rows it has already verified prune-ready; this
-- file's wider clause is what protects the span before that column exists.
--
-- LOCK ORDER. The retry guard runs with the source row's UPDATE lock already
-- held and takes that source's episodes in dead_letter_id order; the delete
-- guard runs holding the episode row's DELETE lock and reads jobs with a plain
-- SELECT that acquires no job lock. Nothing takes a job lock after an episode
-- lock, so no reverse edge exists and no cycle can form.
--
-- SEARCH_PATH SAFETY. Both functions run with invoker rights, so every
-- operator is OPERATOR(pg_catalog.<op>), every built-in is pg_catalog
-- qualified, and both relations are schema qualified; a caller's decoy
-- schema must never be reached. The WHEN clauses are part of the same
-- contract.
--
-- LOCK SCOPE. CREATE OR REPLACE FUNCTION and CREATE TRIGGER are catalog
-- writes in the runner's single transaction. No backfill, index build,
-- validation scan, or destructive statement. Installing the retry guard takes
-- a brief lock on jobs, the delete guard a brief lock on dead_letter_entries;
-- neither table is scanned or rewritten.
--
-- RETURN CONTRACT. RETURN NULL makes a statement match no row: retry_job's
-- guarded UPDATE reports its existing False with no wake notification, and a
-- refused DELETE simply removes nothing.
--
-- Revert DDL:
--   DROP TRIGGER IF EXISTS dead_letter_source_retry_guard ON "{schema}".jobs;
--   DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;
--   DROP FUNCTION IF EXISTS "{schema}".guard_redriven_source_retry();
--   DROP FUNCTION IF EXISTS "{schema}".guard_redriven_hot_delete();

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

CREATE OR REPLACE FUNCTION "{schema}".guard_redriven_hot_delete()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $guard$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM "{schema}".jobs AS j
        WHERE j.id OPERATOR(pg_catalog.=) OLD.source_job_id
    ) THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END;
$guard$;

DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;

CREATE TRIGGER dead_letter_redriven_hot_delete_guard
BEFORE DELETE ON "{schema}".dead_letter_entries
FOR EACH ROW
WHEN (OLD.state OPERATOR(pg_catalog.=) 'redriven')
EXECUTE FUNCTION "{schema}".guard_redriven_hot_delete();

-- Database-owned prune readiness for closed dead-letter episodes.
-- Forward-only; there is no down migration. To revert, drop the two triggers
-- and functions this file installs and restore the delete guard's wider WHEN
-- clause. The literal "{schema}" token is substituted at apply time by the
-- migration runner.
--
-- WHY. 01.00.52_03 records, per closed episode, whether its source job is
-- still in the hot jobs table, and 01.00.52_04's prune indexes read that
-- verdict. The verdict has to be maintained where every writer meets it: the
-- jobs table (any row DELETE, including an archive move and an operator's
-- raw SQL) and the episode table (any redrive, old binary or new). Keeping
-- it in application code would leave the other writers, and every
-- rolling-deploy binary, able to break it.
--
-- THE TWO WRITERS
-- ----------------
-- 1. dead_letter_redriven_hot_source_stamp (BEFORE INSERT OR UPDATE OF state
--    ON dead_letter_entries): the moment an episode becomes 'redriven',
--    stamp TRUE when its source row is in jobs, else FALSE. This is what
--    makes redrive_dead_letter's existing UPDATE the only change needed - no
--    clone path, old or new, has to know the column exists. A verdict already
--    on the row is preserved: an episode whose source left jobs (FALSE) can
--    only be redriven out of jobs_archive, and an archived row is never also
--    in the hot table, so re-probing could only reproduce FALSE.
-- 2. dead_letter_source_deleted_unblock (AFTER DELETE ON jobs): when a
--    terminal source row leaves the hot table - an archive move or a plain
--    delete - flip its 'open'/'redriven' episodes to FALSE. Failed/crashed
--    is the normal shape; succeeded/cancelled/abandoned are reachable in a
--    legacy estate whose pre-guard retry re-pended an already-redriven
--    source. Active rows are not archived and need no terminal-episode work.
--
-- THE NARROWED GUARD
-- -----------------
-- dead_letter_redriven_hot_delete_guard is 01.00.52_02's, installed there as a
-- state-only check against jobs: it fails closed on any attempt to delete a
-- 'redriven' episode whose source row is still hot, which is what protects the
-- window before this file applies. Here only its WHEN clause narrows, to
-- OLD.source_in_hot_jobs IS DISTINCT FROM FALSE. A verified-TRUE row is still
-- refused (the function re-reads jobs and finds the source in place; the prune
-- never offers such a row), a legacy-NULL row is still checked once, and a
-- verified-FALSE row - exactly what the new prune's ready arm deletes - no
-- longer calls the guard at all, so the ready window reads no jobs.
--
-- The function itself stays defined once, in 01.00.52_02: that is what lets
-- this file be reverted on its own, by restoring the wider WHEN clause, back
-- to the guard that shipped beside the retry guard rather than leaving the
-- retry guard unaccompanied.
--
-- LOCK ORDER. The jobs-delete trigger locks the episodes it flips in
-- dead_letter_id order, the same order the redriven-source retry guard takes
-- them: both run with the source row's lock already held (the DELETE's, the
-- retry's UPDATE's), so the global order is source row then episodes in
-- dead_letter_id order and no reverse edge exists. The prune takes only
-- episode row locks, and the delete guard reads jobs with a plain SELECT that
-- acquires no job lock, so nothing can build a cycle.
--
-- SEARCH_PATH SAFETY. Every function runs with invoker rights, so every
-- operator is OPERATOR(pg_catalog.<op>), every built-in is pg_catalog
-- qualified, and both relations are schema qualified, in the function bodies
-- and the WHEN clauses alike. IS NULL / IS DISTINCT FROM are syntax, not
-- lookups, so they cannot be shadowed.
--
-- LOCK SCOPE. CREATE OR REPLACE FUNCTION and CREATE TRIGGER are catalog
-- writes in the runner's single transaction. No backfill, index build,
-- validation scan, or destructive statement. Installing the two
-- dead_letter_entries triggers takes a brief lock on that table, the jobs
-- trigger on jobs; neither scans nor rewrites either.
--
-- Revert DDL (the guard's function and trigger stay with 01.00.52_02; this
-- file only restores their wider WHEN clause):
--   DROP TRIGGER IF EXISTS dead_letter_redriven_hot_source_stamp ON "{schema}".dead_letter_entries;
--   DROP TRIGGER IF EXISTS dead_letter_source_deleted_unblock ON "{schema}".jobs;
--   DROP FUNCTION IF EXISTS "{schema}".stamp_redriven_source_hot();
--   DROP FUNCTION IF EXISTS "{schema}".unblock_dead_letter_source_delete();
--   DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;
--   CREATE TRIGGER dead_letter_redriven_hot_delete_guard
--       BEFORE DELETE ON "{schema}".dead_letter_entries
--       FOR EACH ROW
--       WHEN (OLD.state OPERATOR(pg_catalog.=) 'redriven')
--       EXECUTE FUNCTION "{schema}".guard_redriven_hot_delete();

CREATE OR REPLACE FUNCTION "{schema}".stamp_redriven_source_hot()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $stamp$
BEGIN
    NEW.source_in_hot_jobs := EXISTS (
        SELECT 1
        FROM "{schema}".jobs AS j
        WHERE j.id OPERATOR(pg_catalog.=) NEW.source_job_id
    );
    RETURN NEW;
END;
$stamp$;

CREATE OR REPLACE FUNCTION "{schema}".unblock_dead_letter_source_delete()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $unblock$
BEGIN
    -- One statement, not a locking probe followed by an UPDATE: the ordered
    -- episode lock and the FALSE stamp share one snapshot (a row that turns
    -- 'redriven' while this waits is stamped by the EvalPlanQual re-check,
    -- never outside dead_letter_id order), and a deleted terminal row with
    -- no episode - the archive/prune majority - pays one index probe, not
    -- two. An empty locked CTE skips the inner primary-key lookups entirely.
    WITH locked AS (
        SELECT dle.dead_letter_id
        FROM "{schema}".dead_letter_entries AS dle
        WHERE dle.source_job_id OPERATOR(pg_catalog.=) OLD.id
          AND (
              dle.state OPERATOR(pg_catalog.=) 'open'
              OR dle.state OPERATOR(pg_catalog.=) 'redriven'
          )
          AND dle.source_in_hot_jobs IS DISTINCT FROM FALSE
        ORDER BY dle.dead_letter_id
        FOR UPDATE
    )
    UPDATE "{schema}".dead_letter_entries AS dle
    SET source_in_hot_jobs = FALSE
    FROM locked
    WHERE dle.dead_letter_id OPERATOR(pg_catalog.=) locked.dead_letter_id
      AND (
          dle.state OPERATOR(pg_catalog.=) 'open'
          OR dle.state OPERATOR(pg_catalog.=) 'redriven'
      )
      AND dle.source_in_hot_jobs IS DISTINCT FROM FALSE;
    RETURN NULL;
END;
$unblock$;

DROP TRIGGER IF EXISTS dead_letter_redriven_hot_source_stamp ON "{schema}".dead_letter_entries;

CREATE TRIGGER dead_letter_redriven_hot_source_stamp
BEFORE INSERT OR UPDATE OF state ON "{schema}".dead_letter_entries
FOR EACH ROW
WHEN (
    NEW.state OPERATOR(pg_catalog.=) 'redriven'
    AND NEW.source_in_hot_jobs IS NULL
)
EXECUTE FUNCTION "{schema}".stamp_redriven_source_hot();

DROP TRIGGER IF EXISTS dead_letter_source_deleted_unblock ON "{schema}".jobs;

CREATE TRIGGER dead_letter_source_deleted_unblock
AFTER DELETE ON "{schema}".jobs
FOR EACH ROW
WHEN (
    OLD.status OPERATOR(pg_catalog.=) 'failed'
    OR OLD.status OPERATOR(pg_catalog.=) 'crashed'
    OR OLD.status OPERATOR(pg_catalog.=) 'succeeded'
    OR OLD.status OPERATOR(pg_catalog.=) 'cancelled'
    OR OLD.status OPERATOR(pg_catalog.=) 'abandoned'
)
EXECUTE FUNCTION "{schema}".unblock_dead_letter_source_delete();

-- 01.00.52_02's delete guard, narrowed now that the verdict column exists: a
-- verified-FALSE row is prune-ready and never reaches the function.
DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;

CREATE TRIGGER dead_letter_redriven_hot_delete_guard
BEFORE DELETE ON "{schema}".dead_letter_entries
FOR EACH ROW
WHEN (
    OLD.state OPERATOR(pg_catalog.=) 'redriven'
    AND OLD.source_in_hot_jobs IS DISTINCT FROM FALSE
)
EXECUTE FUNCTION "{schema}".guard_redriven_hot_delete();

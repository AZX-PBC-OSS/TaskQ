-- Database-owned prune readiness for closed dead-letter episodes.
-- Forward-only; there is no down migration. To revert, drop the three
-- triggers and their functions. The literal "{schema}" token is substituted
-- at apply time by the migration runner.
--
-- WHY. 01.00.52_03 records, per closed episode, whether its source job is
-- still in the hot jobs table, and 01.00.52_04's prune indexes read that
-- verdict. The verdict has to be maintained where every writer meets it: the
-- jobs table (any delete, including an archive move and an operator's raw
-- SQL) and the episode table (any redrive, old binary or new). Keeping it in
-- application code would leave the other writers, and every rolling-deploy
-- binary, able to break it.
--
-- THE THREE WRITERS
-- -----------------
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
-- 3. dead_letter_redriven_hot_delete_guard (BEFORE DELETE ON
--    dead_letter_entries): fail closed on any attempt to delete a 'redriven'
--    episode that is not verified absent from jobs. During the --phase pre
--    rollout window an old leader still runs the 01.00.48 prune statement,
--    and a raw operator DELETE exists in every deployment; both must be able
--    to lose a race with a redrive without dropping the guard. TRUE is
--    refused without a lookup; a legacy NULL is checked once and refused when
--    its source is present. It never fires for 'discarded',
--    'source_reopened', 'open', or a verified-FALSE 'redriven' row, so the
--    new prune deletes its ready window with no jobs read at all.
--
-- LOCK ORDER. The jobs-delete trigger locks the episodes it flips in
-- dead_letter_id order, the same order the redriven-source retry guard takes
-- them: both run with the source row's lock already held (the DELETE's, the
-- retry's UPDATE's), so the global order is source row then episodes in
-- dead_letter_id order and no reverse edge exists. The prune takes only
-- episode row locks, and the two guard triggers read jobs with plain
-- SELECTs that acquire no job lock, so nothing can build a cycle.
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
-- Revert DDL:
--   DROP TRIGGER IF EXISTS dead_letter_redriven_hot_source_stamp ON "{schema}".dead_letter_entries;
--   DROP TRIGGER IF EXISTS dead_letter_source_deleted_unblock ON "{schema}".jobs;
--   DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;
--   DROP FUNCTION IF EXISTS "{schema}".stamp_redriven_source_hot();
--   DROP FUNCTION IF EXISTS "{schema}".unblock_dead_letter_source_delete();
--   DROP FUNCTION IF EXISTS "{schema}".guard_redriven_hot_delete();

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
    PERFORM dle.dead_letter_id
    FROM "{schema}".dead_letter_entries AS dle
    WHERE dle.source_job_id OPERATOR(pg_catalog.=) OLD.id
      AND (
          dle.state OPERATOR(pg_catalog.=) 'open'
          OR dle.state OPERATOR(pg_catalog.=) 'redriven'
      )
      AND dle.source_in_hot_jobs IS DISTINCT FROM FALSE
    ORDER BY dle.dead_letter_id
    FOR UPDATE;

    UPDATE "{schema}".dead_letter_entries AS dle
    SET source_in_hot_jobs = FALSE
    WHERE dle.source_job_id OPERATOR(pg_catalog.=) OLD.id
      AND (
          dle.state OPERATOR(pg_catalog.=) 'open'
          OR dle.state OPERATOR(pg_catalog.=) 'redriven'
      )
      AND dle.source_in_hot_jobs IS DISTINCT FROM FALSE;
    RETURN NULL;
END;
$unblock$;

CREATE OR REPLACE FUNCTION "{schema}".guard_redriven_hot_delete()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $guard$
BEGIN
    IF OLD.source_in_hot_jobs IS TRUE THEN
        RETURN NULL;
    END IF;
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

DROP TRIGGER IF EXISTS dead_letter_redriven_hot_delete_guard ON "{schema}".dead_letter_entries;

CREATE TRIGGER dead_letter_redriven_hot_delete_guard
BEFORE DELETE ON "{schema}".dead_letter_entries
FOR EACH ROW
WHEN (
    OLD.state OPERATOR(pg_catalog.=) 'redriven'
    AND OLD.source_in_hot_jobs IS DISTINCT FROM FALSE
)
EXECUTE FUNCTION "{schema}".guard_redriven_hot_delete();

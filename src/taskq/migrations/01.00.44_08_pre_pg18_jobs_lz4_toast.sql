-- LZ4 TOAST compression for the queue's five large columns. Forward-only;
-- there is no down migration. To revert, ALTER TABLE "{schema}".jobs ALTER
-- COLUMN ... SET COMPRESSION pglz (or DEFAULT) for each column below. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY `jobs` IS ALONE IN ITS OWN SINGLE-TABLE FILE. Every live runtime
-- transaction locks `jobs` FIRST and a child/workflow table SECOND. A file
-- that held ACCESS EXCLUSIVE on a child/workflow table while queuing for
-- `jobs`' ACCESS EXCLUSIVE is the 40P01 inversion: the worker holds `jobs`
-- and waits for the child, the migration holds the child and waits for
-- `jobs`, and PostgreSQL picks a victim nondeterministically - a worker's
-- job dies when it picks the worker. 01.00.44_07 owns the child/workflow
-- tables; this file owns the queue, so the queue's ACCESS EXCLUSIVE is
-- acquired with nothing else locked in this transaction (the file is also
-- one table, so the lock window is as small as the DDL allows).
--
-- WHY THESE COLUMNS. They are the queue's payload-sized values: `payload`
-- (the work item), `result` (the outcome envelope), `progress_state` (the
-- in-flight progress document), `error_traceback` (the failure record) and
-- `metadata` (the workflow/journal annotations). pglz is the server default;
-- lz4 at PG 18's default level cuts the CPU spent on every TOAST of these
-- values with a marginally lower ratio, and every one of them is written and
-- re-read on the hot path (dispatch packs the row, heartbeat and finalize
-- rewrite it, the API reads it back). Compression is per column and applies
-- to values written from now on: existing rows keep their representation
-- until their next UPDATE, which every one of these columns gets constantly.
-- No table rewrite, no index rebuild, no scan.
--
-- WHY THE GUARD. LZ4 support is a build option. The probe reads
-- pg_settings.enumvals instead of asking with ``SET default_toast_compression
-- = 'lz4'`` (which answers 22023 and aborts the migration on a build without
-- lz4); the ALTERs keep a ``feature_not_supported`` (0A000) net for a column
-- whose type cannot take the method. On a server without lz4 this file
-- applies nothing and says so.

DO $lz4$
DECLARE
    target_column text;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_settings
        WHERE name = 'default_toast_compression'
          AND 'lz4' = ANY (enumvals)
    ) THEN
        RAISE NOTICE '01.00.44_08: lz4 is not available in this server build; jobs TOAST compression left unchanged';
        RETURN;
    END IF;

    FOREACH target_column IN ARRAY ARRAY[
        'payload', 'result', 'progress_state', 'error_traceback', 'metadata'
    ]
    LOOP
        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.%I ALTER COLUMN %I SET COMPRESSION lz4',
                '{schema}', 'jobs', target_column
            );
        EXCEPTION WHEN feature_not_supported THEN
            RAISE NOTICE '01.00.44_08: jobs.% left on its current compression method',
                target_column;
        END;
    END LOOP;
END
$lz4$;

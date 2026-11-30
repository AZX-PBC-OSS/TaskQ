-- LZ4 TOAST compression for the TimescaleDB hypertables' large columns.
-- Forward-only; there is no down migration. To revert, ALTER TABLE ...
-- ALTER COLUMN ... SET COMPRESSION pglz (or DEFAULT) for each column below.
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY ITS OWN FILE. job_events, jobs_archive and job_attempts_archive may be
-- TimescaleDB hypertables (TASKQ_TIMESCALEDB_HYPERTABLES converts them on the
-- retention tables' own deploy step), and TimescaleDB propagates a column's
-- compression setting to every chunk: the ALTER walks the chunk set and takes
-- a lock on each chunk. That walk under ACCESS EXCLUSIVE must not happen in a
-- transaction that also holds the live tables' locks (01.00.44_07) or the
-- queue's (01.00.44_08), or a writer queues behind a chunk walk of a table it
-- never touches. Here the walk's lock window belongs to the hypertables
-- alone. Application transactions do take locks on `jobs` and on these
-- archive tables, so the guarantee is not their absence: the archive and
-- prune sweeps acquire the live-queue locks before the archive tables' - the
-- same order this file holds - and wait in bounded batches, so no lock cycle
-- can form against this walk.
--
-- STATEMENT ORDER. The archive writer takes RowExclusive on jobs_archive
-- and job_attempts_archive before its live-row delete cascades to
-- job_events. These ALTERs follow that same order: holding job_events'
-- ACCESS EXCLUSIVE while requesting an archive table would otherwise close
-- a 40P01 cycle with the prune's archive -> event direction.
--
-- WHY THESE COLUMNS. `job_events.detail` is the state_change/audit document,
-- `jobs_archive`'s large columns are the archived copy of the queue's
-- payload-sized values, and `job_attempts_archive`'s are the archived copy of
-- the attempt record 01.00.44_07 compresses on the live table - the tables
-- where pglz's CPU cost is paid most often per byte (one document per event,
-- one row per archived job/attempt, and archived tracebacks are the largest
-- values in the estate). Compression is per column and applies to values
-- written from now on; archive rows are written once and never updated, so
-- the effect starts with the next archive wave.
--
-- WHY THE GUARD, TWICE. The lz4 availability probe reads
-- pg_settings.enumvals (``SET default_toast_compression = 'lz4'`` on a build
-- without lz4 answers 22023 and aborts the migration), and each ALTER keeps
-- a ``feature_not_supported`` (0A000) net because a compressed TimescaleDB
-- columnstore chunk may refuse the setting. The settings are an optimisation,
-- never a correctness requirement: the file applies what the deployment shape
-- accepts and says what it skipped.

DO $lz4$
DECLARE
    target record;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_settings
        WHERE name = 'default_toast_compression'
          AND 'lz4' = ANY (enumvals)
    ) THEN
        RAISE NOTICE '01.00.44_09: lz4 is not available in this server build; hypertable TOAST compression left unchanged';
        RETURN;
    END IF;

    FOR target IN
        SELECT *
        FROM (VALUES
            ('jobs_archive', 'payload'),
            ('jobs_archive', 'result'),
            ('jobs_archive', 'progress_state'),
            ('jobs_archive', 'error_traceback'),
            ('jobs_archive', 'metadata'),
            ('job_attempts_archive', 'error_traceback'),
            ('job_attempts_archive', 'error_message'),
            ('job_attempts_archive', 'metadata'),
            ('job_events', 'detail')
        ) AS columns_of(table_name, column_name)
    LOOP
        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.%I ALTER COLUMN %I SET COMPRESSION lz4',
                '{schema}', target.table_name, target.column_name
            );
        EXCEPTION WHEN feature_not_supported THEN
            RAISE NOTICE '01.00.44_09: %.% left on its current compression method',
                target.table_name, target.column_name;
        END;
    END LOOP;
END
$lz4$;

-- LZ4 TOAST compression for the workflow bookkeeping tables and job_attempts.
-- Forward-only; there is no down migration. To revert, ALTER TABLE ...
-- ALTER COLUMN ... SET COMPRESSION pglz (or DEFAULT) for each column below.
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY LZ4. pglz is the server default: it compresses TOASTable values by
-- roughly 2:1 at a much higher CPU cost than lz4, which PG 18 still ships as
-- a build-time-available method and which the estate's migration round
-- selects wherever the value is large and written repeatedly (error
-- tracebacks, results, signal payloads, cached envelopes). Compression is
-- per COLUMN and applies to values written from now on: existing rows keep
-- their current representation and are re-compressed by the next UPDATE of
-- the row (each of these tables rewrites its rows in place constantly, so
-- the estate converts itself). No table rewrite, no index rebuild, no scan.
--
-- WHY IT IS ITS OWN FILE. `SET COMPRESSION` takes ACCESS EXCLUSIVE on its
-- table, held until COMMIT - a different lock class from 01.00.44_05's
-- ShareUpdateExclusive reloptions, so the two never share a transaction and
-- one queue never mixes the two waits. `jobs` is deliberately absent: it is
-- the queue every runtime transaction locks FIRST, and it takes its own
-- single-table file (01.00.44_08) so this file never holds a child/workflow
-- lock while queuing for the queue's ACCESS EXCLUSIVE (the 40P01 inversion).
-- The hypertables (job_events, jobs_archive) are absent too: a TimescaleDB
-- chunk walk under ACCESS EXCLUSIVE gets its own file (01.00.44_09).
--
-- STATEMENT ORDER. The statements follow the runtime's own child-table lock
-- direction: TERMINAL_MARK_SQL writes job_attempts before _run_tx1 updates
-- wf_step_ledger, a terminal effect then writes wf_outbox, and a join fire
-- takes wf_join_fire before its outbox rows. Every lock below is held to
-- COMMIT, so job_attempts must come FIRST here, not last: taking the ledger
-- while an attempt writer is ahead of it is itself a 40P01 cycle even with
-- `jobs` in another file. The remaining workflow tables follow the same
-- runtime direction so a reader can check the claim against the writing code.
--
-- WHY THE GUARD. LZ4 support is a build option (`default_toast_compression`'s
-- enumvals carry it), but the availability probe must not raise: asking the
-- server by ``SET default_toast_compression = 'lz4'`` on a build without lz4
-- answers with 22023 and aborts the migration. The probe reads
-- pg_settings.enumvals instead, and the ALTER statements keep their own
-- ``feature_not_supported`` (0A000) net for a table whose column type cannot
-- take the method. On a server without lz4 the file applies nothing and says
-- so; it never blocks the migrations behind it.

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
        RAISE NOTICE '01.00.44_07: lz4 is not available in this server build; TOAST compression left unchanged';
        RETURN;
    END IF;

    FOR target IN
        SELECT *
        FROM (VALUES
            ('job_attempts', 'error_traceback'),
            ('job_attempts', 'error_message'),
            ('job_attempts', 'metadata'),
            ('wf_step_ledger', 'result'),
            ('wf_step_ledger', 'capture'),
            ('wf_step_ledger', 'error_message'),
            ('wf_signals', 'payload'),
            ('wf_signals', 'payload_schema'),
            ('wf_outbox', 'bindings'),
            ('wf_node_stream', 'payload'),
            ('wf_step_cache', 'result')
        ) AS columns_of(table_name, column_name)
    LOOP
        BEGIN
            EXECUTE format(
                'ALTER TABLE %I.%I ALTER COLUMN %I SET COMPRESSION lz4',
                '{schema}', target.table_name, target.column_name
            );
        EXCEPTION WHEN feature_not_supported THEN
            RAISE NOTICE '01.00.44_07: %.% left on its current compression method',
                target.table_name, target.column_name;
        END;
    END LOOP;
END
$lz4$;

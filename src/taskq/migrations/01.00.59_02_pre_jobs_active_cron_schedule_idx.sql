-- The cron overlap suppression preflight's active-job access path.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. A schedule with overlap_policy='skip' must suppress a due fire while a
-- job stamped with metadata->>'cron_schedule_id' = schedule.id is still
-- pending, scheduled, or running. Without a dedicated partial expression
-- index that probe walks terminal job history or the whole live backlog,
-- which is bounded only by the estate rather than the blocked schedule.
-- This partial B-tree keys exactly the active rows carrying a cron schedule
-- stamp, and orders each schedule's rows by id so the preflight's
-- LATERAL ... ORDER BY id LIMIT 1 stops at the oldest active blocker with no
-- sort or full backlog scan.
--
-- WHY THE EXPRESSION IS PLAIN TEXT WITH A BYTE-LENGTH GUARD. The index
-- extracts (metadata->>'cron_schedule_id') without a ::uuid cast, so an
-- unparseable legacy value cannot fail the build (or the read). A B-tree
-- entry larger than 2704 bytes would make CREATE INDEX CONCURRENTLY fail for
-- every retry, and real schedule ids are always 36-character UUID text, so
-- the predicate indexes only that byte length; oversized strings stay out of
-- the index and can never block the build. The query spells the identical
-- extraction and byte length so the planner matches the index expression
-- byte-for-byte; a change to either side must change both.
--
-- WHY THE PREDICATE IS REPEATED IN THE QUERY. A partial index serves a query
-- only when the planner can prove the query's quals imply its predicate, so
-- CRON_OVERLAP_PREFLIGHT_SQL_TEMPLATE in src/taskq/worker/cron_loop.py
-- repeats all three conjuncts (the key existence check, the byte length, and
-- the same active-status list). The byte-length conjunct is redundant for the
-- read's result and exists so the planner can prove the partial index applies.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive on
-- "jobs": reads and writes proceed while the index builds. The no-transaction
-- directive is required for the concurrent form; the file is a single
-- statement, so a failure leaves only an INVALID index, which the runner's
-- name-keyed preflight drops and rebuilds on the next run. TimescaleDB
-- hypertables and native partitioned tables reject CONCURRENTLY, so the
-- blocking fallback opts them into a lock-bounded transactional build.
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_active_cron_schedule_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_active_cron_schedule_idx
    ON "{schema}".jobs ((metadata->>'cron_schedule_id'), id)
    WHERE status IN ('pending', 'scheduled', 'running')
      AND metadata ? 'cron_schedule_id'
      AND octet_length(metadata->>'cron_schedule_id') = 36;

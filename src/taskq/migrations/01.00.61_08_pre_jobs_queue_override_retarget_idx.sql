-- Override retarget/retirement access path.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. Operator retargeting and retirement status reads select every row by
-- its current queue_override (all statuses: pending, scheduled, running, and
-- terminal retryable rows), ordered by id for bounded batches. Without an
-- index on queue_override those reads sequentially scan the whole jobs table.
-- The (queue_override, id) key with queue_override IS NOT NULL serves both the
-- equality lookup and the id-ordered bounded batch, and keeps NULL rows (the
-- common overrideless population) out of the index entirely.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive on
-- "{schema}".jobs: reads and writes proceed while the index builds. The
-- no-transaction directive is required for the concurrent form; the file is a
-- single statement, so a failed build leaves only an INVALID index the runner's
-- preflight drops and rebuilds. TimescaleDB hypertables and partitioned tables
-- reject CONCURRENTLY, so the blocking fallback opts a converted table into a
-- lock-bounded transactional build.
--
-- Revert DDL (vanilla PostgreSQL):
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_queue_override_retarget_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_queue_override_retarget_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_queue_override_retarget_idx
    ON "{schema}".jobs (queue_override, id)
    WHERE queue_override IS NOT NULL;

-- Queue-keyed access path for running rows.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The admin queue-detail listing resolves live statuses (pending,
-- scheduled, running) through their effective routing queue. The pending and
-- scheduled tabs ride jobs_queue_active_idx; running rows sit outside that
-- partial index's predicate, so the running tab's queue equality had no
-- index to seek and every page fetch walked the table. This index completes
-- the queue-keyed coverage over the live population: (queue, id) over
-- running rows only, mirroring jobs_queue_active_idx's shape. The running
-- population is bounded by the fleet's total concurrency, so the index stays
-- small and its maintenance is one claim and one terminal write.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_queue_running_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_queue_running_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_queue_running_idx
    ON "{schema}".jobs (queue, id)
    WHERE status = 'running';

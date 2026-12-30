-- Queue-and-provenance access for unpinned pending/scheduled rows.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. Retirement-status and live-depth reads split unpinned rows into
-- producer-placed and assignment-routed arms so each category can stop at its
-- cap. jobs_queue_active_idx leads with queue alone: when one arm is empty,
-- PostgreSQL walks the other arm's whole backlog and discards it. The second
-- key makes the routing kind an index equality condition for both arms, while
-- the queue_override predicate keeps pinned rows out of this access path.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_unpinned_queue_backlog_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_unpinned_queue_backlog_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_unpinned_queue_backlog_idx
    ON "{schema}".jobs (queue, assignment_routed, id)
    WHERE status IN ('pending', 'scheduled')
      AND queue_override IS NULL;

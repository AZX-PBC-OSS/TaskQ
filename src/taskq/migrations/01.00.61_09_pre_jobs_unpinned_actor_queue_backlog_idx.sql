-- Move-backlog unpinned drain access path.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. An actor queue move drains only unpinned rows still carrying the old
-- queue label (pending and scheduled, queue_override IS NULL); override rows
-- stay pinned and are reported separately. The (actor, queue, id) key matches
-- the drain's two equality predicates with an id-ordered tail, so each bounded
-- batch is an ordered scan stopping at its LIMIT and non-NULL overrides are
-- absent from the index.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_unpinned_actor_queue_backlog_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_unpinned_actor_queue_backlog_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_unpinned_actor_queue_backlog_idx
    ON "{schema}".jobs (actor, queue, id)
    WHERE status IN ('pending', 'scheduled')
      AND queue_override IS NULL;

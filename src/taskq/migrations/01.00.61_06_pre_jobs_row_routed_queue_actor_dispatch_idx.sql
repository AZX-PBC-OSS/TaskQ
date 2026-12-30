-- Row-routed (effective queue, actor) walk index for override-aware routing.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The strict-FIFO keys walk enumerates the round's (effective queue,
-- actor) pairs over the row-routed population: durable override rows plus
-- producer-placed rows, routed by COALESCE(queue_override, queue). Leading
-- with the effective queue keeps the walk's queue predicate an index range
-- and its row-compare an Index Cond, so the skip-scan emulation seeks each
-- pair without visiting assignment-routed unpinned rows.
--
-- The expression and partial predicate must stay verbatim-identical to the
-- dispatch SQL, or the planner cannot prove the index applies.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_row_routed_queue_actor_dispatch_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_row_routed_queue_actor_dispatch_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_row_routed_queue_actor_dispatch_idx
    ON "{schema}".jobs (COALESCE(queue_override, queue), actor)
    WHERE status = 'pending'
      AND (queue_override IS NOT NULL OR NOT assignment_routed);

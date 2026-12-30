-- Row-routed actor dispatch access path for override-aware routing.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The row-routed dispatch arm now admits both durable override rows and
-- producer-placed rows, routed by COALESCE(queue_override, queue). This partial
-- index keys exactly that population and effective label so each per-(actor,
-- effective queue) probe is an ordered index walk stopping at its LIMIT,
-- without walking assignment-routed unpinned rows.
--
-- The COALESCE(queue_override, queue) expression and the
-- (queue_override IS NOT NULL OR NOT assignment_routed) predicate must stay
-- verbatim-identical to the dispatch SQL, or the planner cannot prove the
-- partial index applies.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_row_routed_actor_dispatch_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_row_routed_actor_dispatch_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_row_routed_actor_dispatch_idx
    ON "{schema}".jobs (actor, COALESCE(queue_override, queue),
                        priority DESC, scheduled_at, id)
    WHERE status = 'pending'
      AND (queue_override IS NOT NULL OR NOT assignment_routed);

-- Row-routed round-robin cohort probe access path for override-aware routing.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The round-robin candidate probe of the row-routed arm (override rows
-- plus producer-placed rows) filters by actor and effective queue
-- COALESCE(queue_override, queue), partitions by
-- COALESCE(fairness_key, '__null__'), and orders by priority, scheduled_at,
-- id. This partial index carries that exact key order over the row-routed
-- population so the probe is an ordered walk stopping at its LIMIT.
--
-- Both COALESCE expressions and the partial predicate must stay
-- verbatim-identical to the dispatch SQL, or the planner cannot prove the
-- expression index applies.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_row_routed_round_robin_probe_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_row_routed_round_robin_probe_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_row_routed_round_robin_probe_idx
    ON "{schema}".jobs (actor, COALESCE(queue_override, queue),
                        COALESCE(fairness_key, '__null__'),
                        priority DESC, scheduled_at, id)
    WHERE status = 'pending'
      AND (queue_override IS NOT NULL OR NOT assignment_routed);

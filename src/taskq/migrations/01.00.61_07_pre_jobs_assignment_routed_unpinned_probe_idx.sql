-- Assignment-routed unpinned probe access path for override-aware routing.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The assignment-routed dispatch arm serves only unpinned re-pended rows:
-- assignment_routed AND queue_override IS NULL. Durable override rows leave
-- this arm and move to the row-routed arm, so the probe's partial predicate
-- narrows to the unpinned population. The key keeps the cohort expression
-- verbatim and the ordered priority/scheduled_at/id tail, so the probe remains
-- an ordered walk stopping at its LIMIT.
--
-- The partial predicate and COALESCE(fairness_key, '__null__') expression must
-- stay verbatim-identical to the dispatch SQL, or the planner cannot prove the
-- index applies.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_assignment_routed_unpinned_probe_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_assignment_routed_unpinned_probe_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_assignment_routed_unpinned_probe_idx
    ON "{schema}".jobs (actor, COALESCE(fairness_key, '__null__'),
                        priority DESC, scheduled_at, id)
    WHERE status = 'pending'
      AND assignment_routed
      AND queue_override IS NULL;

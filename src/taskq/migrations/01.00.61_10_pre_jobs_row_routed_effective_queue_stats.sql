-- Expression statistics for the row-routed dispatch effective-queue
-- expression. Forward-only; there is no down migration. To revert, drop the
-- statistics object by hand:
--
--   DROP STATISTICS "{schema}".jobs_row_routed_effective_queue_stats;
--
-- WHY. The 01.00.61 row-routed dispatch partial indexes key their effective
-- queue as COALESCE(queue_override, queue), and the strict-FIFO, round-robin
-- and keys-walk probes constrain it with an equality against the round's
-- queue. Without statistics for the expression the planner prices that
-- equality at the default eqsel (0.005), estimates a deep backlog range as a
-- handful of rows below the probe LIMIT, and chooses the narrower
-- (queue, actor) index plus a sort of the whole range over the ordered
-- (actor, effective queue, priority, scheduled_at, id) walk. At a 1k-row
-- backlog the plan scans all 1k rows to claim the top 20. The statistics
-- object makes the estimate honest so the ordered walk stops at its LIMIT,
-- matching the expression-statistics treatment migration 01.00.22_01 gives
-- the fairness-cohort expression.
--
-- WHY ANALYZE RUNS HERE. A statistics object is inert until its sample is
-- collected; the migration collects it so the pre-phase rollout lands with
-- the plan priced honestly instead of waiting for autovacuum. ANALYZE takes
-- ShareUpdateExclusiveLock on jobs (blocks other maintenance, never reads or
-- writes) and is sampling-bounded; its lock acquisition is bounded by the
-- runner's ddl_lock_timeout like every sibling migration.

CREATE STATISTICS IF NOT EXISTS "{schema}".jobs_row_routed_effective_queue_stats
    ON (COALESCE(queue_override, queue))
    FROM "{schema}".jobs;

ANALYZE "{schema}".jobs;

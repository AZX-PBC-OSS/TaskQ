-- Queue-and-provenance access for unpinned running rows.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The retirement-status read's running arms (producer-placed and
-- assignment-routed) cap their probes at cap + 1 rows, but running rows sat
-- outside jobs_unpinned_queue_backlog_idx's pending/scheduled predicate
-- (01.00.61_14), so those arms had no queue-scoped access path covering
-- their full filter set: with the queue equality arriving as a runtime
-- parameter, the planner's averaged selectivity estimates make a walk of the
-- global running population (via jobs_queue_running_idx, jobs_pkey, or
-- jobs_actor_running_idx) look cheapest exactly when the retiring queue
-- holds none, discarding every other queue's running rows past the cap.
-- This mirror of 61_14 over running rows gives both arms a queue-and-
-- provenance range whose predicate implies their status and override
-- filters, so the probe reads only its own queue's population. The INCLUDE
-- carries the actor column the orphan arm's anti-join probe needs, keeping
-- that scan index-only: with heap fetches, the planner's parameter-averaged
-- selectivity estimates can make a walk of the whole running population
-- look cheaper than the queue-scoped range exactly when the retiring queue
-- holds no running rows.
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
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_unpinned_queue_running_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_unpinned_queue_running_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_unpinned_queue_running_idx
    ON "{schema}".jobs (queue, assignment_routed, id) INCLUDE (actor)
    WHERE status = 'running'
      AND queue_override IS NULL;

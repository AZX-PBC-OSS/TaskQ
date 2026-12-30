-- Status-keyed override access path for the bounded retirement-status read.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The queue retirement status read counts four override categories
-- (pending/scheduled, running, terminal-retryable, and the active-routing
-- total) per queue, each capped at cap + 1 rows. jobs_queue_override_retarget_idx
-- (01.00.61_08) keys (queue_override, id) with no status column: a status-
-- filtered probe either walks it rejecting rows of every other status, or
-- the planner falls back to jobs_pkey and rejects tens of thousands of
-- rows past the cap. This partial index serves every status-filtered
-- override probe as an index-only scan that stops at the cap with zero
-- filter discards. The trailing id key exists for the probes' ORDER BY
-- (queue_override, status, id): the queue and status keys are bound
-- constants per probe, so only the residual id order makes that ORDER BY
-- non-vacuous — without it, a single-status probe's order folds away and
-- the planner may pick a cheap scan of the wider population (for example
-- the global running rows) that filters past the cap. 61_08 keeps serving
-- retarget_queue_overrides' all-status keyset batches; its (queue_override,
-- id) key already provides the id order retarget needs.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive on
-- "{schema}".jobs: reads and writes proceed while the index builds. The
-- no-transaction directive is required for the concurrent form; the file
-- is a single statement, so a failed build leaves only an INVALID index
-- the runner's preflight drops and rebuilds. TimescaleDB hypertables and
-- partitioned tables reject CONCURRENTLY, so the blocking fallback opts a
-- converted table into a lock-bounded transactional build.
--
-- Revert DDL (vanilla PostgreSQL):
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_queue_override_status_idx;
-- Revert DDL (converted TimescaleDB hypertable):
--   DROP INDEX IF EXISTS "{schema}".jobs_queue_override_status_idx;
-- taskq:no-transaction
-- taskq:hypertable-fallback=blocking

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_queue_override_status_idx
    ON "{schema}".jobs (queue_override, status, id)
    WHERE queue_override IS NOT NULL;

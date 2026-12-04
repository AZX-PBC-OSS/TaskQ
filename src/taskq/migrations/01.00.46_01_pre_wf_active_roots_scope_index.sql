-- The active-run count's access path (bounded workflow admission). Forward-only
-- index-only file; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. `FlowRunner.create_flow` serializes one workflow's active-run window
-- behind an advisory lock, then counts the workflow's live roots by the
-- immutable `idempotency_scope` (`workflow-run:<flow>`). That count is the
-- admission decision for every fresh run, so it runs on the producer's hot path
-- while the lock is held. Keyed on `(idempotency_scope)` alone: the count
-- projects no other column, so the partial predicate makes the scan an
-- index-only walk of exactly the live-root population — no heap fetch per run
-- and no walk of the step-node or vanilla population.
--
-- The predicate repeats `FLOW_ACTIVE_RUN_COUNT_SQL`'s own clauses verbatim
-- (`step_key = '__flow__'` and the active status set), which is what lets the
-- planner prove the partial index applies. `'pending'` is included because a
-- nodeless root committed by a crashed create is still an admission consumer
-- until its retry completes it or the reaper takes it.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction: the
-- build takes a SHARE lock on "jobs" (reads proceed, writes queue for the
-- build's duration) held to COMMIT. One build per file, so no other table's
-- work waits behind it. No ALTER TABLE: a pure addition over existing columns,
-- so no row is rewritten and no column or constraint changes. Re-running the
-- file is idempotent (IF NOT EXISTS). On a very large jobs table, pre-build the
-- same definition with CREATE INDEX CONCURRENTLY out of band and this file's
-- IF NOT EXISTS becomes a no-op.

CREATE INDEX IF NOT EXISTS jobs_wf_active_roots_scope_idx
    ON "{schema}".jobs (idempotency_scope)
    WHERE step_key = '__flow__'
      AND status IN ('pending', 'scheduled', 'running');

-- The unsettled terminal-hook population, keyed by terminal status. Forward-only
-- index-only file; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The backlog sampler (worker/_leader_sweeps.py,
-- _QUERY_TERMINAL_HOOKS_BACKLOG_SQL_TEMPLATE) reads one oldest-first slice per
-- terminal status every queue_depth_interval, on every worker, and each slice
-- is a LIMIT over exactly the population 01.00.46_03_pre's
-- jobs_wf_on_terminal_pending_idx holds. That index keys (finished_at, id)
-- because its own consumers drain the backlog in global due order; a status
-- equality is not its leading column, so a per-status slice cannot ride it.
-- What the planner chose instead was a status-keyed scan of the whole terminal
-- history (jobs_identity_status_idx, or the root-retention index once the
-- limit convinced it), reading and rejecting every settled root of that
-- status: with 5,000 settled failed roots and an EMPTY hook backlog, one tick
-- visited 5,000 rows per worker. The LIMIT caps rows returned, not rows
-- visited.
--
-- This index is that population keyed the way the slices read it: status
-- equality, then (finished_at, id) in the sample's own order, so each slice is
-- an ordered index walk that stops at the cap having visited only unsettled
-- roots. Its partial predicate repeats the query's clause verbatim
-- (containment, not an `->>` comparison) so the planner proves the predicate
-- instead of re-checking it on the heap.
--
-- Two indexes over one population is deliberate: the settlement backstop and
-- the retention hold-back need the global (finished_at, id) order this one
-- cannot give them, and the sampler needs the per-status order they cannot.
-- Both are empty in steady state, and a settled root leaves both in the same
-- write that strips the marker.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction: the
-- build takes a SHARE lock on "jobs" held to COMMIT, one build per file. No
-- ALTER TABLE. Re-running the file is idempotent (IF NOT EXISTS). On a very
-- large jobs table, pre-build the same definition with CREATE INDEX
-- CONCURRENTLY out of band and this file's IF NOT EXISTS becomes a no-op.

CREATE INDEX IF NOT EXISTS jobs_wf_on_terminal_pending_status_idx
    ON "{schema}".jobs (status, finished_at, id)
    WHERE step_key = '__flow__'
      AND status IN ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned')
      AND metadata @> '{{"wf_on_terminal_pending":true}}'::jsonb;

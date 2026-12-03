-- The armed chain barrier's probe access path. Forward-only index-only file;
-- there is no down migration. To revert, drop the index. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. A chain barrier arms on a pending row that waits for its streaming
-- source to finish emitting. jobs_wf_chain_barrier_idx finds a run's ARMED
-- barriers from the jobs side: the reactive probe after a chain branch
-- finalizes. The population is one pending row per run that declares a
-- barrier, so the scan is O(armed barriers), never O(live workflow rows). The
-- metadata containment predicate is the same one the create stamps
-- (blocking_reason = 'chain_barrier'), so the planner proves the partial
-- predicate from the probe's own clause and the index is the only path.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs" (reads proceed, writes queue for the
-- build's duration) held to COMMIT. One build per file, so no other table's
-- work waits behind it. No ALTER TABLE: a pure addition over existing columns,
-- so no row is rewritten and no column or constraint changes. Re-running the
-- file is idempotent (IF NOT EXISTS).

CREATE INDEX IF NOT EXISTS jobs_wf_chain_barrier_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), id)
    WHERE status = 'pending'
      AND deps_pending > 0
      AND metadata @> '{{"blocking_reason": "chain_barrier"}}'::jsonb;

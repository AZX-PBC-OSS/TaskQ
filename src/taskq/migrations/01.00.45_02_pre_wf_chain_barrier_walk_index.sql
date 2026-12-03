-- The crash healer's armed-barrier walk. Forward-only index-only file; there
-- is no down migration. To revert, drop the index. The literal "{schema}"
-- token is substituted at apply time by the migration runner.
--
-- WHY. jobs_wf_chain_barrier_walk_idx is the armed-barrier population in id
-- order, for the crash healer's estate-wide walk. The walk seeks strictly past
-- a persisted cursor, so id must be the index's leading (and only) key: an
-- index led by the flow uuid cannot answer a global ORDER BY id without
-- sorting the whole armed population, which is precisely the unbounded
-- per-pass read the cursor exists to avoid. INCLUDE created_at also serves the
-- sampler's exact count and MIN(created_at) without heap fetches; UUID order
-- is not an age ordering across independently clocked workers.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs" (reads proceed, writes queue for the
-- build's duration) held to COMMIT. One build per file, so no other table's
-- work waits behind it. No ALTER TABLE. Re-running the file is idempotent
-- (IF NOT EXISTS).

CREATE INDEX IF NOT EXISTS jobs_wf_chain_barrier_walk_idx
    ON "{schema}".jobs (id) INCLUDE (created_at)
    WHERE status = 'pending'
      AND deps_pending > 0
      AND metadata @> '{{"blocking_reason": "chain_barrier"}}'::jsonb;

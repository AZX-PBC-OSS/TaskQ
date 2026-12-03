-- The barrier's static-node/cursor probe access path. Forward-only index-only
-- file; there is no down migration. To revert, drop the index. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. jobs_wf_static_step_idx resolves a STATIC workflow node from its run and
-- step key: the barrier's chain source (the streaming gate, whose terminal
-- verdict the settle reads) and the summary body's cursor row. Neither is
-- live-status bounded — the interesting source has SUCCEEDED, which
-- jobs_wf_active_step_idx excludes — and jobs_wf_flow_nodes_idx
-- ((flow uuid, status)) cannot order by id. Without this index the backward
-- ORDER BY id DESC LIMIT 1 falls to a backward walk of jobs_pkey, discarding
-- every newer estate row per candidate barrier. The map_index IS NULL clause is
-- an index-only access path, never a size claim: a chain_source is always a
-- static graph node, so emitted chain and map children (map_index NOT NULL) are
-- excluded by construction — but every retained static workflow node of every
-- run (roots, ordinary steps, barriers) is in the index, so it grows with run
-- history like the rest of the estate.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs" (reads proceed, writes queue for the
-- build's duration) held to COMMIT. One build per file, so no other table's
-- work waits behind it. No ALTER TABLE. Re-running the file is idempotent
-- (IF NOT EXISTS).

CREATE INDEX IF NOT EXISTS jobs_wf_static_step_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), step_key, id)
    WHERE map_index IS NULL
      AND step_key IS NOT NULL
      AND metadata ? 'flow_id';

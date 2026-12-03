-- The barrier's live-chain probe access path. Forward-only index-only file;
-- there is no down migration. To revert, drop the index. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. jobs_wf_active_step_idx answers "does this run still have a live row for
-- any of these chain step keys?" during the barrier's drain tail. The key is
-- (flow uuid, step_key, id) so a probe over a set of step keys is one index
-- seek per key, and the id column lets the backward ORDER BY id DESC LIMIT 1
-- scan start at the newest row instead of walking past the run's terminal
-- (dead) history. The partial predicate names the live statuses and requires
-- the step key and flow link the probe filters on, so terminal rows are never
-- in the index at all.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs" (reads proceed, writes queue for the
-- build's duration) held to COMMIT. One build per file, so no other table's
-- work waits behind it. No ALTER TABLE. Re-running the file is idempotent
-- (IF NOT EXISTS).

CREATE INDEX IF NOT EXISTS jobs_wf_active_step_idx
    ON "{schema}".jobs (((metadata->>'flow_id')::uuid), step_key, id)
    WHERE status IN ('pending', 'scheduled', 'running')
      AND step_key IS NOT NULL
      AND metadata ? 'flow_id';

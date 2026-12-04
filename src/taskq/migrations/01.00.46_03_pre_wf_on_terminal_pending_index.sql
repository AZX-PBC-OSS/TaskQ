-- The unsettled terminal-hook root probe's access path. Forward-only
-- index-only file; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. A run whose root reached a terminal status while an application-owned
-- terminal hook is still unsettled carries `metadata->'wf_on_terminal_pending'
-- = true`. The settlement backstop and the retention hold-back both need that
-- population as its own tiny window, in the order the backstop drains it:
-- `(finished_at, id)` forwarded over terminal roots only. The metadata
-- containment predicate is the same marker the settlement strips, so a settled
-- root leaves the index immediately and the steady-state population is zero
-- pages. Kept off `jobs_wf_root_retention_idx` (01.00.43_01) deliberately: that
-- index serves the retention candidate window and must stay a plain
-- (status, finished_at) key set; predicating on metadata at its scan site would
-- defeat its index-only property.
--
-- 01.00.46_04_pre keys this same population (status, finished_at, id) for the
-- backlog gauges' per-status slices; this index stays the global due-order walk.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction: the
-- build takes a SHARE lock on "jobs" held to COMMIT, one build per file. No
-- ALTER TABLE. Re-running the file is idempotent (IF NOT EXISTS). On a very
-- large jobs table, pre-build the same definition with CREATE INDEX
-- CONCURRENTLY out of band and this file's IF NOT EXISTS becomes a no-op.

CREATE INDEX IF NOT EXISTS jobs_wf_on_terminal_pending_idx
    ON "{schema}".jobs (finished_at, id)
    WHERE step_key = '__flow__'
      AND status IN ('succeeded', 'failed', 'cancelled', 'crashed', 'abandoned')
      AND metadata @> '{{"wf_on_terminal_pending":true}}'::jsonb;

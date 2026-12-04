-- The windowed-dedupe preflight's access path. Forward-only index-only file;
-- there is no down migration. To revert, drop the index. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. A workflow run's `unique_for` preflight asks for the newest root of one
-- identity inside a time window: `(idempotency_scope, identity_key)` equality,
-- `created_at > statement_timestamp() - $window`, newest first, one row. The
-- columns mirror that read exactly — the equality pair leads, `created_at DESC`
-- makes the window a range condition on the B-tree, `id` is the deterministic
-- tiebreak — so the bound is pushed into the Index Cond instead of filtering
-- after a scan. `status` and `required_worker_schema` ride INCLUDE so the hit
-- answers the claim without a heap fetch.
--
-- The partial predicate is root-only and identity-keyed: vanilla jobs and
-- workflow step nodes are excluded even when they carry an `identity_key`, so
-- this index costs those writers nothing. It is a separate index from
-- `jobs_identity_status_idx` (01.00.15_01) on purpose: the vanilla preflight
-- scopes by actor over every status, while this one scopes by the workflow's
-- immutable idempotency_scope over roots only.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction: the
-- build takes a SHARE lock on "jobs" held to COMMIT, one build per file. No
-- ALTER TABLE. Re-running the file is idempotent (IF NOT EXISTS). On a very
-- large jobs table, pre-build the same definition with CREATE INDEX
-- CONCURRENTLY out of band and this file's IF NOT EXISTS becomes a no-op.

CREATE INDEX IF NOT EXISTS jobs_wf_root_identity_idx
    ON "{schema}".jobs (idempotency_scope, identity_key, created_at DESC, id)
    INCLUDE (status, required_worker_schema)
    WHERE step_key = '__flow__'
      AND identity_key IS NOT NULL;

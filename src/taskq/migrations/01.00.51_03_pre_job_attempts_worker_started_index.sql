-- The worker detail page's recent-attempts access path. Forward-only; there
-- is no down migration. To revert, drop the index. The literal "{schema}"
-- token is substituted at apply time by the migration runner.
--
-- WHY. A worker's recent attempts are read as
-- `WHERE worker_id = $1 ORDER BY started_at DESC LIMIT 50`. The single-column
-- job_attempts_worker_id_idx (01.00.06_01) serves the equality but not the
-- ordering, so the page sorts every attempt the worker ever made. Keyed on
-- `(worker_id, started_at DESC)` the equality is the index cond and the range
-- walks in page order, stopping at the LIMIT. The leading worker_id key and
-- the identical `worker_id IS NOT NULL` partial predicate also keep the
-- job_attempts_worker_id_fkey RI trigger's `worker_id = $1 FOR KEY SHARE`
-- probe index-served (the reason 01.00.06_01 added the single-column key), so
-- this file is built before 01.00.51_04 drops it.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "job_attempts" (reads proceed, attempt
-- writes queue for the build's duration) held to COMMIT. One build per file.
-- No ALTER TABLE and no row rewrite. Re-running the file is idempotent
-- (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large attempt history, pre-build the same
-- definition with CREATE INDEX CONCURRENTLY out of band and this file's
-- IF NOT EXISTS becomes a no-op. The bundled file stays transactional: a
-- bundled CREATE INDEX CONCURRENTLY deadlocks with the migration advisory
-- lock's waiter (01.00.06_01 and 01.00.35_01 carry the derivation).
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".job_attempts_worker_started_idx;

CREATE INDEX IF NOT EXISTS job_attempts_worker_started_idx
    ON "{schema}".job_attempts (worker_id, started_at DESC)
    WHERE worker_id IS NOT NULL;

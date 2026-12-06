-- The live jobs tab's exact-match error_class access path. Forward-only;
-- there is no down migration. To revert, drop the index. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. The admin live tab accepts an exact `error_class` filter
-- (taskq.web.admin.jobs._build_where) and orders its page by the requested
-- sort, default `created_at DESC` with `id DESC` as the keyset tiebreak
-- (_SORTABLE_LIVE). No shipped index leads on error_class, so every filtered
-- page walks the whole jobs table and top-N sorts it. Keyed on
-- `(error_class, created_at DESC, id DESC)` the equality is the index cond and
-- the trailing keys are the page's ordering, so a page seeks straight to its
-- 50 rows. The partial predicate keeps the non-failure population (where
-- error_class is NULL) out of the key range and out of index maintenance;
-- an equality against a non-null filter value implies the predicate, so the
-- planner proves it applies.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs" (reads proceed, writes queue for the
-- build's duration) held to COMMIT. One build per file, so no other table's
-- work waits behind it. No ALTER TABLE: a pure addition over an existing
-- column, so no row is rewritten. Re-running the file is idempotent
-- (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large live jobs table, pre-build the same
-- definition with CREATE INDEX CONCURRENTLY out of band and this file's
-- IF NOT EXISTS becomes a no-op. Do not put CREATE INDEX CONCURRENTLY in the
-- bundled file itself: the runner serializes migrators on pg_advisory_lock and
-- the waiting applier's open transaction makes a concurrent build wait on an
-- older snapshot, a structural deadlock (01.00.06_01 and 01.00.35_01 carry
-- the derivation). A concurrent DROP does not carry that cycle and is used
-- for retirement instead (01.00.51_04).
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_error_class_created_idx;

CREATE INDEX IF NOT EXISTS jobs_error_class_created_idx
    ON "{schema}".jobs (error_class, created_at DESC, id DESC)
    WHERE error_class IS NOT NULL;

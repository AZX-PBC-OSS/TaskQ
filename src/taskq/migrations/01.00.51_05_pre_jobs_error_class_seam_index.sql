-- The /history error_class walk's live-branch seam access path.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. /history's UNION ALL filters each branch by an exact error_class and
-- orders it by the seam tuple
-- (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz), created_at, id)
-- DESC (ASC on backward pages). No shipped index serves that shape:
-- 01.00.20_01's seam indexes have no leading error_class, and 01.00.51_01's
-- (error_class, created_at DESC, id DESC) matches the live tab's ordering,
-- not the walk's COALESCE-leading one. A filtered history page therefore
-- either walked a seam index discarding non-matching rows (proportional to
-- archive depth for a sparse class) or fell back to a Bitmap Heap Scan with
-- a per-branch Sort. Keyed on the walk's own tuple with error_class
-- leading, the equality is the index cond and the trailing keys are the
-- page's ordering, on first and cursor pages alike.
--
-- WHY THE EXPRESSION MUST MATCH BYTE-FOR-BYTE. The planner matches an index
-- to the query's ORDER BY only when the indexed expression and the query's
-- expression are the same constant fold. taskq/web/admin/history.py's
-- _HISTORY_SEAM_PREDICATE and _HISTORY_ORDER_BY spell the same literal
-- ('9999-12-31 23:59:59+00'::timestamptz) this file spells, as does
-- 01.00.20_01; a future change to any side must change all of them
-- together, and the history seam tests fail closed if they disagree.
--
-- WRITE COST. jobs now carries three ordering indexes over
-- terminal/error-classified rows (jobs_seam_idx, jobs_error_class_created_idx,
-- jobs_error_class_seam_idx): additional index entries, maintenance, and WAL
-- per error-classified write. No dispatch statement orders by this tuple, so
-- the hot path pays nothing but that entry.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs" (reads proceed, writes queue for
-- the build's duration) held to COMMIT. One build per file, so no other
-- table's work waits behind it. No ALTER TABLE and no row rewrite.
-- Re-running the file is idempotent (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large live jobs table, pre-build the same
-- definition with CREATE INDEX CONCURRENTLY out of band and this file's
-- IF NOT EXISTS becomes a no-op (jobs is never a TimescaleDB hypertable,
-- so the concurrent pre-build is available on every deployment shape). A
-- build longer than dispatcher_command_timeout (5.0 s by default) is worse
-- than a latency stall - dispatch iterations error rather than queue - so
-- schedule a large hot table's upgrade inside a maintenance window;
-- docs/guides/upgrading.md's "Admin triage indexes (01.00.51)" section
-- carries the pre-build, verification, and revert DDL for the whole set.
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".jobs_error_class_seam_idx;

CREATE INDEX IF NOT EXISTS jobs_error_class_seam_idx
    ON "{schema}".jobs (
        error_class,
        (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC,
        created_at DESC,
        id DESC
    )
    WHERE error_class IS NOT NULL;

-- The /history error_class walk's archive-branch seam access path.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The archive branch of /history's UNION ALL filters by an exact
-- error_class and orders by the seam tuple
-- (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz), created_at, id)
-- DESC (ASC on backward pages). 01.00.20_01's jobs_archive_seam_idx has no
-- leading error_class, and 01.00.51_02's
-- (error_class, finished_at DESC NULLS LAST, id DESC) matches the archive
-- tab's ordering, not the walk's COALESCE-leading one; a sparse/deep class
-- page therefore scanned and sorted per branch instead of seeking. Keyed on
-- the walk's own tuple with error_class leading, the equality is the index
-- cond and the trailing keys are the page's ordering, on first and cursor
-- pages alike.
--
-- WHY THE EXPRESSION MUST MATCH BYTE-FOR-BYTE. The planner matches an index
-- to the query's ORDER BY only when the indexed expression and the query's
-- expression are the same constant fold. taskq/web/admin/history.py's
-- _HISTORY_SEAM_PREDICATE and _HISTORY_ORDER_BY spell the same literal
-- ('9999-12-31 23:59:59+00'::timestamptz) this file spells, as does
-- 01.00.20_01; a future change to any side must change all of them
-- together, and the history seam tests fail closed if they disagree.
--
-- WRITE COST. jobs_archive now carries two error_class-leading ordering
-- indexes (jobs_archive_error_class_finished_idx,
-- jobs_archive_error_class_seam_idx) beside the seam walk's
-- jobs_archive_seam_idx: additional index entries, maintenance, and WAL per
-- archived error-classified row. Archived rows arrive via the archive sweep, never
-- the dispatch path, so the maintenance is off the hot path entirely.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs_archive" (reads proceed, archive
-- writes queue for the build's duration) held to COMMIT. One build per
-- file. Plain rather than CONCURRENTLY because jobs_archive is converted to
-- a TimescaleDB hypertable when TASKQ_TIMESCALEDB_HYPERTABLES=true, and
-- TimescaleDB rejects CREATE INDEX CONCURRENTLY on a hypertable; the plain
-- form builds the parent + every chunk (already-compressed chunks included)
-- atomically and is what the shipped archive index files (01.00.20_01,
-- 01.00.21_01, 01.00.51_02) already use. Re-running the file is idempotent
-- (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large vanilla archive, pre-build the same
-- definition with CREATE INDEX CONCURRENTLY out of band and this file's IF
-- NOT EXISTS becomes a no-op; on TimescaleDB the concurrent pre-build is
-- rejected on the hypertable, so schedule the bundled build inside a
-- maintenance window instead. docs/guides/upgrading.md's "Admin triage
-- indexes (01.00.51)" section carries the pre-build, verification, and
-- revert DDL for the whole set.
--
-- Revert DDL (plain: jobs_archive may be a hypertable, where a concurrent
-- drop is rejected):
--   DROP INDEX IF EXISTS "{schema}".jobs_archive_error_class_seam_idx;

CREATE INDEX IF NOT EXISTS jobs_archive_error_class_seam_idx
    ON "{schema}".jobs_archive (
        error_class,
        (COALESCE(finished_at, '9999-12-31 23:59:59+00'::timestamptz)) DESC,
        created_at DESC,
        id DESC
    )
    WHERE error_class IS NOT NULL;

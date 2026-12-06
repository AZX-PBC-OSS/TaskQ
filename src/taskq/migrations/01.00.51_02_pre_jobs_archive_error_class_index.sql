-- The archived jobs tab's exact-match error_class access path. Forward-only;
-- there is no down migration. To revert, drop the index. The literal
-- "{schema}" token is substituted at apply time by the migration runner.
--
-- WHY. The archive tab accepts the same exact `error_class` filter and orders
-- its page by `finished_at DESC NULLS LAST, id DESC` (_SORTABLE_ARCHIVE marks
-- finished_at nullable, so the ordering puts NULLs last and the keyset cursor
-- compares the same tuple). Keyed on
-- `(error_class, finished_at DESC NULLS LAST, id DESC)` the equality is the
-- index cond and the trailing keys are the page's own ordering, so no Sort
-- node is needed. NULLS LAST is spelled out on purpose: bare `DESC` means
-- NULLS FIRST in PostgreSQL (the same defect 01.00.21_01 fixed for the
-- unfiltered archive page), and an index that ordered NULLs first could not
-- satisfy the query without sorting. The partial predicate keeps rows with
-- no error class out of the key range; error_class equality implies it.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on "jobs_archive" (reads proceed, archive
-- writes queue for the build's duration) held to COMMIT. One build per file.
-- Plain rather than CONCURRENTLY because jobs_archive is converted to a
-- TimescaleDB hypertable when TASKQ_TIMESCALEDB_HYPERTABLES=true, and
-- TimescaleDB rejects CREATE INDEX CONCURRENTLY on a hypertable; the plain
-- form builds the parent + every chunk atomically and is what the shipped
-- archive index files (01.00.20_01, 01.00.21_01) already use. Re-running the
-- file is idempotent (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large vanilla archive, pre-build the same
-- definition with CREATE INDEX CONCURRENTLY out of band and this file's
-- IF NOT EXISTS becomes a no-op.
--
-- Revert DDL (plain: jobs_archive may be a hypertable, where a concurrent
-- drop is rejected):
--   DROP INDEX IF EXISTS "{schema}".jobs_archive_error_class_finished_idx;

CREATE INDEX IF NOT EXISTS jobs_archive_error_class_finished_idx
    ON "{schema}".jobs_archive (error_class, finished_at DESC NULLS LAST, id DESC)
    WHERE error_class IS NOT NULL;

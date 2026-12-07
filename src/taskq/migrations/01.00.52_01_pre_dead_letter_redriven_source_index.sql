-- The redriven-episode arm of the DLQ redrive / retry mutual-exclusion
-- guard. Forward-only; there is no down migration. To revert, drop the
-- index. The literal "{schema}" token is substituted at apply time by the
-- migration runner.
--
-- WHY. dead_letter_entries_open_source_uniq serves the guard's 'open' arm;
-- the 'redriven' arm had no index, so that branch would walk the closed
-- episode history, which the operator discard and the retention prune let
-- grow without bound. Keyed (source_job_id) partial on state = 'redriven',
-- the arm reads only the handful of entries a job can carry, so the guard's
-- two-branch lookup is served by two tiny partial indexes (BitmapOr) and
-- never touches the closed population. The predicate must stay identical to
-- the guard's own 'redriven' arm or the planner cannot prove it applies.
--
-- LOCK SCOPE. Plain CREATE INDEX inside the runner's per-file transaction:
-- the build takes a SHARE lock on dead_letter_entries (reads proceed,
-- writes queue for the build's duration) held to COMMIT. This file builds
-- one index, so no other relation's work waits behind it. No ALTER TABLE:
-- a pure addition, so no row is rewritten. Re-running is idempotent
-- (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large live dead_letter_entries table, pre-build
-- the same definition with CREATE INDEX CONCURRENTLY out of band and this
-- file's IF NOT EXISTS becomes a no-op (the table is never a TimescaleDB
-- hypertable, so the concurrent pre-build is available on every deployment
-- shape). Do not put CREATE INDEX CONCURRENTLY in the bundled file itself:
-- the runner serializes migrators on pg_advisory_lock and the waiting
-- applier's open transaction makes a concurrent build wait on an older
-- snapshot, a structural deadlock (01.00.06_01 and 01.00.35_01 carry the
-- derivation).
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".dead_letter_entries_redriven_source_idx;

CREATE INDEX IF NOT EXISTS dead_letter_entries_redriven_source_idx
    ON "{schema}".dead_letter_entries (source_job_id)
    WHERE state = 'redriven';

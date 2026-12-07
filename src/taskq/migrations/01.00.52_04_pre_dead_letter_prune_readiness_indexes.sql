-- The closed-episode prune's two candidate indexes. Forward-only; there is no
-- down migration. To revert, drop both indexes. The literal "{schema}" token
-- is substituted at apply time by the migration runner.
--
-- WHY TWO INDEXES. The prune deletes only rows it may delete, so the
-- "ready" rows must be one contiguous key order: 'discarded' and
-- 'source_reopened' episodes always are, and a 'redriven' episode is once
-- 01.00.52_03's source_in_hot_jobs says its source left the hot table. Rows
-- that are not ready (an aged 'redriven' episode whose source is still in
-- jobs) are not candidates at all, so no amount of them can occupy the
-- batch window and starve the rows behind them - the failure mode an inline
-- jobs lookup has no way to avoid.
--
-- The second index holds only episodes whose verdict is still NULL: rows
-- closed before 01.00.52_03 existed. It is zero bytes in steady state and
-- lets the prune resolve that legacy remainder a bounded batch at a time.
-- A TRUE verdict leaves both indexes; FALSE moves the row into the ready
-- index until its bounded delete. Neither index grows with retained rows.
--
-- The predicates below are repeated verbatim by src/taskq/backend/_dlq.py
-- (the ready arm and the unverified arm). A partial index serves a query only
-- when the planner can prove the query's quals imply its predicate, so the
-- two must stay the same population, character for character.
--
-- LOCK SCOPE. Two plain CREATE INDEX statements in the runner's per-file
-- transaction: each takes a SHARE lock on "{schema}".dead_letter_entries
-- (reads proceed, writes queue) held to COMMIT, and because both builds share
-- this file's transaction the write-block window is the two builds summed,
-- draining only at the file boundary. dead_letter_entries is operator-worked
-- state, not a hot write path. On an estate with legacy redriven rows the
-- second build covers exactly that remainder; bounded self-healing then
-- empties it. No ALTER TABLE: a pure addition, so no row is rewritten.
-- Re-running is idempotent (IF NOT EXISTS).
--
-- OPS NOTE (locks): on a very large live dead_letter_entries table, pre-build
-- both definitions out of band with CREATE INDEX CONCURRENTLY and these
-- statements become no-ops (the table is never a TimescaleDB hypertable, so
-- the concurrent pre-build is available on every deployment shape). Do not
-- put CREATE INDEX CONCURRENTLY in the bundled file itself: the runner
-- serializes migrators on pg_advisory_lock and the waiting applier's open
-- transaction makes a concurrent build wait on an older snapshot, a
-- structural deadlock (01.00.06_01 and 01.00.35_01 carry the derivation).
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".dead_letter_entries_closed_ready_prune_idx;
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".dead_letter_entries_redriven_unverified_prune_idx;

CREATE INDEX IF NOT EXISTS dead_letter_entries_closed_ready_prune_idx
    ON "{schema}".dead_letter_entries (closed_at)
    WHERE state IN ('discarded', 'source_reopened')
       OR (state = 'redriven' AND source_in_hot_jobs IS FALSE);

CREATE INDEX IF NOT EXISTS dead_letter_entries_redriven_unverified_prune_idx
    ON "{schema}".dead_letter_entries (closed_at)
    WHERE state = 'redriven' AND source_in_hot_jobs IS NULL;

-- Partial covering index for completed-batch retention pruning.
-- Forward-only; there is no down migration. The literal "{schema}" token is
-- substituted at apply time by the migration runner.
--
-- Keying completed_at with WHERE completed_at IS NOT NULL excludes active rows
-- so retention pruning stops at the cutoff boundary. Including id lets the
-- candidate scan stay index-only once vacuum updates the visibility map.
-- PostgreSQL derives completed_at IS NOT NULL from a strict range comparison
-- such as completed_at < $1; the prune query must keep a sargable
-- null-rejecting comparison that implies this index predicate, and this
-- predicate must remain implied by the query.
--
-- CREATE INDEX CONCURRENTLY takes ShareUpdateExclusive (reads and writes
-- proceed; ddl_lock_timeout bounds the wait) and requires no-transaction. A
-- failed single-statement build leaves only an INVALID index, which the runner
-- drops and rebuilds on the next run. batches is never a hypertable or
-- partitioned table, so no blocking fallback is declared.
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".batches_completed_at_idx;
-- taskq:no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS batches_completed_at_idx
    ON "{schema}".batches (completed_at) INCLUDE (id)
    WHERE completed_at IS NOT NULL;

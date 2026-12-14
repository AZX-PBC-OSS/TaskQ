-- The partition-headroom access path: held slot rows of a queue partition.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. Claim-time admission asks, per candidate partition of a round-robin
-- queue, how many slots that partition currently holds inside its budget
-- (queues.max_concurrent_per_key). The question is answered from
-- reservation_slots, filtered to the rows that are currently held by a worker
-- (keyed, job_id and held_by_worker_id non-NULL) inside the reserved
-- partition namespace. Neither shipped index answers it: the primary key leads
-- with bucket_name, so it can seek one bucket but cannot range over the
-- namespace, and the lease-expiry and last-used indexes key columns this read
-- never filters on. This partial B-tree leads with the partition segment of
-- the bucket name, then the bucket itself, then the slot index, so the count
-- for one queue's partitions is an index-ordered range read whose depth
-- depends on the partitions actually holding work, never on the table size.
--
-- WHY THE INCLUDED COLUMNS. job_id and lease_expires_at are the two columns
-- the headroom count and its live-lease filter read once the index rows are
-- located. Including them lets the read stay inside the index.
--
-- WHY THE PREDICATE IS REPEATED IN THE QUERY. A partial index serves a query
-- only when the planner can prove the query's quals imply its predicate, so
-- every reader repeats all four conjuncts verbatim - the same 23-character
-- reserved prefix, the keyed mark, and the two non-NULL holder columns. A
-- change to either side must change both.
--
-- The index is created in the caller's schema, so a second TaskQ schema in
-- the same database keeps its own copy over its own rows; one schema's
-- partitions can never satisfy another's headroom count.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive on
-- "{schema}".reservation_slots: reads, writes, and in-flight acquires and
-- releases proceed while the index builds. The no-transaction directive is
-- required for the concurrent form; the file is a single statement, so a
-- failure leaves only an INVALID index, which the runner's name-keyed
-- preflight drops and rebuilds on the next run. reservation_slots is never a
-- TimescaleDB hypertable or a native partitioned table in this schema, so
-- there is no blocking-fallback downgrade: a concurrent build is always
-- possible here and opting into the fallback would only invite a lock-bounded
-- scan this table never needs.
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".reservation_slots_partition_held_idx;
-- taskq:no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS reservation_slots_partition_held_idx
    ON "{schema}".reservation_slots ((split_part(bucket_name, ':', 4)), bucket_name, slot_index)
    INCLUDE (job_id, lease_expires_at)
    WHERE keyed
      AND job_id IS NOT NULL
      AND held_by_worker_id IS NOT NULL
      AND left(bucket_name, 23) = 'taskq:global:partition:';

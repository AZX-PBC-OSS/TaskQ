-- The declared-reservation access path for the operator reservations page.
-- Forward-only; there is no down migration. To revert, drop the index. The
-- literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY. The generic reservations page renders configured and operator-declared
-- reservation buckets with their held and free slot counts, and it must keep
-- the dynamic per-tenant partition namespace out of that listing. The
-- exclusion is a complement predicate ("every bucket that is not a
-- partition"), so reservation_slots_partition_held_idx, which contains only
-- partition rows, cannot serve it. Without this index the read walks the
-- ordered key space of reservation_slots and discards every partition row as
-- a post-scan filter, so a page that renders at most 200 buckets pays for the
-- whole tenant population on every view. This partial B-tree keys exactly the
-- surviving rows, so both the admin reservations listing (capped by its page
-- LIMIT) and the 15-second leader reservation-slots sampler stay O(declared
-- rows) instead of walking the partition namespace. The trade-off is maintaining
-- one additional partial B-tree index on non-partition reservation_slots writes;
-- partition-bucket writes do not match the predicate and pay no index
-- maintenance. It is filed with the partition namespace's own version because
-- it exists only for the population that version introduces.
--
-- WHY THE INCLUDED COLUMNS. job_id and draining are the two columns the
-- summary's held and free counts read once the index entries are located, so
-- including them keeps the aggregate inside the index.
--
-- WHY THE PREDICATE IS REPEATED IN THE QUERY. A partial index serves a query
-- only when the planner can prove the query's quals imply its predicate, so
-- _not_a_partition_bucket in src/taskq/web/admin/ops.py and
-- _NON_PARTITION_BUCKET_PREFIX_EXPR in src/taskq/worker/_leader_shared.py
-- repeat the reserved prefix and its length. A change to any site must change
-- all of them.
--
-- LOCK SCOPE. CREATE INDEX CONCURRENTLY takes only ShareUpdateExclusive on
-- "{schema}".reservation_slots, so reads, dispatches, and slot acquisitions
-- proceed while the index builds. The no-transaction directive is required
-- for the concurrent form; the file is a single statement, so a failure
-- leaves only an INVALID index, which the runner's name-keyed preflight drops
-- and rebuilds on the next run. reservation_slots is never a TimescaleDB
-- hypertable or a native partitioned table in this schema, so there is no
-- blocking fallback to opt into.
--
-- Revert DDL:
--   DROP INDEX CONCURRENTLY IF EXISTS "{schema}".reservation_slots_non_partition_idx;
-- taskq:no-transaction

CREATE INDEX CONCURRENTLY IF NOT EXISTS reservation_slots_non_partition_idx
    ON "{schema}".reservation_slots (bucket_name, slot_index)
    INCLUDE (job_id, draining)
    WHERE left(bucket_name, 23) <> 'taskq:global:partition:';

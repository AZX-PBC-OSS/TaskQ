-- Storage/autovacuum reloptions for the append-only event table. Forward-only;
-- there is no down migration. To revert, ALTER TABLE ... RESET (...) the
-- parameters below. The literal "{schema}" token is substituted at apply time
-- by the migration runner.
--
-- WHY IT IS ITS OWN FILE. job_events may be a TimescaleDB hypertable
-- (TASKQ_TIMESCALEDB_HYPERTABLES converts it on the retention tables' own
-- deploy step), and TimescaleDB propagates a hypertable's reloptions to its
-- chunks: the ALTER walks every existing chunk and takes a lock on each. In
-- one transaction with the other hot tables' tuning that walk would hold the
-- whole set's locks while it runs, extending the window in which a concurrent
-- writer queues behind a table it does not touch. Isolating it here keeps each
-- table's metadata lock window its own.
--
-- WHY THE PARAMETERS. job_events is append-only (an event row is written once
-- and never updated), so fillfactor stays at the default and the autovacuum arm
-- that matters is the INSERT-driven one:
-- `autovacuum_vacuum_insert_scale_factor` 0.05 vacuums after 5% of the table
-- has been inserted since the last pass, which is the only way the visibility
-- map keeps up with a stream that never deletes; the dead-tuple arm is capped
-- at 500k (`autovacuum_vacuum_max_threshold`, PG 18's ceiling on the
-- scale-factor arm).
--
-- `vacuum_truncate = false`: the tail of a hot table is transient, and the
-- truncation's ACCESS EXCLUSIVE lock stalls the whole queue for pages the next
-- write wave re-allocates anyway.
--
-- Applied to an existing table these settings take a ShareUpdateExclusive lock
-- for the duration of the ALTER (they only rewrite pg_class; no table or index
-- is rebuilt, so the window is metadata-sized, not table-sized). The same
-- statement is idempotent: re-running it sets the same values.
--
-- TimescaleDB propagates the settings whether the conversion ran before this
-- migration (existing chunks are updated) or after it (chunks created by
-- create_hypertable inherit them); measured both ways on timescaledb
-- 2.32.1-pg18.

ALTER TABLE "{schema}".job_events SET (
    autovacuum_vacuum_insert_scale_factor = 0.05,
    autovacuum_vacuum_max_threshold = 500000,
    vacuum_truncate = false
);

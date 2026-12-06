-- Reservation-slot drain marking: one boolean on the reservation_slots table.
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration runner.

-- LOCK SCOPE
-- ----------
-- ADD COLUMN ... boolean with a constant default is metadata-only on
-- PostgreSQL 11+ (the default lives in pg_attribute.attmissingval, so no
-- existing row is rewritten and no index is touched). It takes
-- ACCESS EXCLUSIVE on "{schema}".reservation_slots for the catalog update
-- only (sub-millisecond). Dispatch and release statements probe this table
-- on short PK/partial-index seeks, so the brief exclusive window makes
-- in-flight rounds wait rather than fail; no index is built here and no
-- other lock class is mixed into this file.
--
-- What is worth watching on a busy fleet is the WAIT TO ACQUIRE, not the
-- window: reservation_slots is hot (every dispatch round scans it for held
-- slots before folding cap headroom, every acquire and release writes it,
-- and a holding worker's heartbeat extends its leases), so the request
-- queues behind in-flight holders and every new arrival queues behind IT
-- until the lock is granted or the runner's ddl_lock_timeout gives up —
-- loudly, transaction rolled back, nothing applied, so the run is retried.
--
-- ROLLBACK ORDER: this column is the expand phase of a live cap change —
-- application binaries that read or write "draining" ship after it. To
-- roll back, revert the application binaries FIRST, then remove the
-- column (or restore from backup); dropping the column first would break
-- the new binaries whose statements name it.

-- FALSE means the slot is owned by the cap and may be acquired; TRUE means
-- the slot is marked non-reacquirable because the queue's max_concurrent
-- shrank below its slot index (or the cap was cleared). Marking is durable
-- so stale unrefreshed workers see the same truth the leader wrote: a
-- draining slot is never re-acquired, never hinted as retry-after, and
-- expires to deletion rather than reacquisition.
ALTER TABLE "{schema}".reservation_slots
    ADD COLUMN IF NOT EXISTS draining boolean NOT NULL DEFAULT false;

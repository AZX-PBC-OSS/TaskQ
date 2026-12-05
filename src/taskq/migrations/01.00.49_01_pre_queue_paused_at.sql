-- Queue pause state: one nullable timestamp on the queues table.
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration runner.

-- LOCK SCOPE
-- ----------
-- ADD COLUMN ... timestamptz (nullable, no default) is metadata-only: no
-- table rewrite. It takes ACCESS EXCLUSIVE on "{schema}".queues for the
-- catalog update only (sub-millisecond). "queues" is one row per declared
-- queue and is never part of a hot path's write set, so no maintenance
-- window is warranted and no index is built here (the dispatch gate reads
-- the PK rows it already seeks, and the table is tiny).
--
-- READS ARE A DIFFERENT STORY SINCE THIS RELEASE: the dispatch statement
-- now probes "{schema}".queues on its admission path, so an ACCESS
-- EXCLUSIVE held here makes in-flight dispatch rounds wait: claims queue
-- behind the lock for its duration rather than failing. The SHARE ROW
-- EXCLUSIVE that 01.00.49_02's CREATE TRIGGER takes does NOT block those
-- ordinary ACCESS SHARE reads; it blocks queue-configuration writes. The
-- catalog update itself is brief, but lock QUEUING is the reason this pair
-- is worth watching on a busy fleet. See docs/guides/upgrading.md §01.00.49.

-- NULL means running; non-NULL is the instant the queue was paused. A
-- timestamp rather than a boolean because the operator needs the age of a
-- forgotten pause: "paused for eleven days" is the signal, "paused" alone
-- is not. The write path preserves the original instant across repeated
-- pauses (taskq.worker.queue_ops.set_queue_paused), so the age never resets
-- under a controller that re-asserts the state.
ALTER TABLE "{schema}".queues ADD COLUMN IF NOT EXISTS paused_at timestamptz;

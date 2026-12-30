-- Queue retirement state: one nullable timestamp on the queues table.
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHAT. retiring_at timestamptz NULL. NULL is the running state; a non-NULL
-- value is the instant retirement was announced, and the placement fence
-- trigger installed by 01.00.61_03 refuses any job placement targeting a queue
-- whose retiring_at is set. Dispatch remains open for rows already placed.
--
-- WHY NULLABLE WITH NO DEFAULT. Every existing queue row (and any queue with no
-- row at all) must read running, and a pre-retirement writer must not have to
-- know the column exists. A timestamp not a boolean: the operator needs the age
-- of a retirement just as the pause age matters, and the write path preserves
-- the first instant across repeated retirement calls.
--
-- LOCK SCOPE. ADD COLUMN ... timestamptz (nullable, no default) is metadata-only:
-- no table rewrite, no index. The ACCESS EXCLUSIVE lock on queues is held for
-- the catalog update only; queues holds one row per declared queue.
--
-- Revert DDL:
--   ALTER TABLE "{schema}".queues DROP COLUMN IF EXISTS retiring_at;

ALTER TABLE "{schema}".queues
    ADD COLUMN IF NOT EXISTS retiring_at timestamptz;

COMMENT ON COLUMN "{schema}".queues.retiring_at IS
    'Instant retirement was announced; NULL means the queue accepts new job '
    'placements. Non-NULL fences new placements via the jobs trigger '
    'jobs_queue_not_retiring while existing rows drain.';

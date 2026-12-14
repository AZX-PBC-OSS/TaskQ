-- Per-partition concurrency budget on the queues table.
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration runner.
--
-- WHAT. One nullable integer column, the maximum number of leased slots a
-- round-robin queue may hand to a single fairness-key partition (tenant).
-- NULL is the uncapped state and is what every existing queue keeps, so the
-- column add is behaviour-preserving for a deployed fleet. The value is read
-- by admission (claim-time headroom and the partition reservation sync), never
-- by a per-job write, so it lives on the queue row and nowhere else.
--
-- WHY TWO CONSTRAINTS.
--   * queues_partition_cap_positive pins the floor. A per-partition budget of
--     zero or a negative number is not a "drain" state; clearing the cap (NULL)
--     and pausing the queue are, so the storage boundary refuses the values the
--     operator seam (taskq.backend._dispatch.set_queue_max_concurrent_per_key)
--     already refuses in Python.
--   * queues_partition_cap_requires_round_robin pins the coupling the whole
--     feature depends on: a partition is only a unit of admission under
--     round_robin dispatch. A strict-FIFO queue carrying a cap would be a
--     stored setting that can never bind, so the constraint makes that state
--     unrepresentable rather than leaving every reader to re-check it. The
--     operator seam translates a conflict into a ValueError that names the
--     fix; this constraint is the backstop for every other writer, including
--     hand-written SQL.
--
-- LOCK SCOPE. ADD COLUMN ... integer (nullable, no default) is metadata-only:
-- no table rewrite. The runner bounds lock acquisition with ddl_lock_timeout.
-- ADD COLUMN and ADD CONSTRAINT take ACCESS EXCLUSIVE on "{schema}".queues;
-- because this file is transactional, that lock is held until COMMIT, including
-- both VALIDATE scans. VALIDATE itself takes only SHARE UPDATE EXCLUSIVE, but
-- does not downgrade the earlier lock. "queues" has one row per declared queue,
-- so the scan is short, but concurrent dispatch reads wait for the commit.
--
-- NOT VALID applies each constraint to new writes immediately. Postgres has no
-- ADD CONSTRAINT IF NOT EXISTS, so the ADD is wrapped to stay idempotent on a
-- partial re-apply, and the VALIDATE runs only while the constraint is still
-- unvalidated.
--
-- NO NEW JOBS INDEX. Partition admission reads reservation_slots, not jobs:
-- the existing producer-placed and assignment-routed dispatch indexes already
-- serve the candidate arms. Partition admission's new access path ships in
-- 01.00.55_02_pre_partition_reservation_held_index.sql; the operator
-- reservations page's declared-row access path follows in 01.00.55_03.
--
-- ROLLING DEPLOY: pre-phase is safe for both code generations. The previous
-- release never reads or writes this column (it is nullable and defaults to
-- NULL), so an old worker keeps dispatching exactly as it did; the new code
-- requires it, which is why the column ships before the code rollout.
--
-- Revert DDL:
--   ALTER TABLE "{schema}".queues
--       DROP CONSTRAINT IF EXISTS queues_partition_cap_requires_round_robin;
--   ALTER TABLE "{schema}".queues
--       DROP CONSTRAINT IF EXISTS queues_partition_cap_positive;
--   ALTER TABLE "{schema}".queues DROP COLUMN IF EXISTS max_concurrent_per_key;

ALTER TABLE "{schema}".queues
    ADD COLUMN IF NOT EXISTS max_concurrent_per_key integer;

DO $$
BEGIN
    ALTER TABLE "{schema}".queues
        ADD CONSTRAINT queues_partition_cap_positive
        CHECK (max_concurrent_per_key >= 1) NOT VALID;
EXCEPTION
    WHEN duplicate_object THEN NULL;  -- constraint already present; idempotent re-apply
END
$$;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'queues_partition_cap_positive'
          AND conrelid = '"{schema}".queues'::regclass
          AND NOT convalidated
    ) THEN
        ALTER TABLE "{schema}".queues VALIDATE CONSTRAINT queues_partition_cap_positive;
    END IF;
END
$$;

DO $$
BEGIN
    ALTER TABLE "{schema}".queues
        ADD CONSTRAINT queues_partition_cap_requires_round_robin
        CHECK (max_concurrent_per_key IS NULL OR mode = 'round_robin') NOT VALID;
EXCEPTION
    WHEN duplicate_object THEN NULL;  -- constraint already present; idempotent re-apply
END
$$;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'queues_partition_cap_requires_round_robin'
          AND conrelid = '"{schema}".queues'::regclass
          AND NOT convalidated
    ) THEN
        ALTER TABLE "{schema}".queues
            VALIDATE CONSTRAINT queues_partition_cap_requires_round_robin;
    END IF;
END
$$;

COMMENT ON COLUMN "{schema}".queues.max_concurrent_per_key IS
    'Maximum leased slots one fairness-key partition of this round-robin queue may hold at '
    'once; NULL means the partition is bounded only by the queue cap. Round-robin queues '
    'only: a partition is a unit of admission only under round_robin dispatch.';

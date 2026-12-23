-- Per-schedule overlap suppression mode on cron_schedules.
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHAT. Adds "{schema}".cron_schedules.overlap_policy text NOT NULL DEFAULT
-- 'allow' with a CHECK constraint limited to 'allow' and 'skip', plus a
-- column comment describing the runtime contract.
--
-- WHY DEFAULT 'allow'. Existing schedules keep the current behaviour (every
-- due fire enqueues). Every row written before this migration reads 'allow'
-- through the catalog default, and a previous-release writer whose INSERT
-- omits the column also lands on 'allow'. An old writer's ON CONFLICT DO
-- UPDATE does not mention overlap_policy, so a value written by upgraded
-- code is preserved across a mixed-version deploy.
--
-- STORAGE DISCIPLINE. The mode lives in its own column, never in
-- cron_schedules.metadata: update_schedule(metadata=...) replaces that map
-- outright, which would silently erase a setting stored there.
--
-- LOCK SCOPE. ADD COLUMN with a constant default is metadata-only
-- (PostgreSQL 11+): catalog writes only, no table rewrite, and existing row
-- versions stay untouched. The CHECK is added NOT VALID and then VALIDATED so
-- existing rows are proven without a rewrite. ALTER TABLE takes ACCESS
-- EXCLUSIVE on "{schema}".cron_schedules for the transaction; the runner
-- bounds lock acquisition with ddl_lock_timeout. The table holds one row per
-- schedule, so the validate scan is short.
--
-- IDEMPOTENCY. ADD COLUMN IF NOT EXISTS, the pg_constraint guard around the
-- CHECK, and the unconditional COMMENT/VALIDATE make a re-apply with its
-- ledger row removed converge without error.
--
-- Revert DDL:
--   ALTER TABLE "{schema}".cron_schedules
--       DROP CONSTRAINT IF EXISTS cron_schedules_overlap_policy_check;
--   ALTER TABLE "{schema}".cron_schedules
--       DROP COLUMN IF EXISTS overlap_policy;

ALTER TABLE "{schema}".cron_schedules
    ADD COLUMN IF NOT EXISTS overlap_policy text NOT NULL DEFAULT 'allow';

COMMENT ON COLUMN "{schema}".cron_schedules.overlap_policy IS
    'Cron fire overlap mode: allow enqueues every due fire; skip suppresses a '
    'due fire while a job from the same schedule is pending, scheduled, or '
    'running.';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = '{schema}'
          AND t.relname = 'cron_schedules'
          AND c.conname = 'cron_schedules_overlap_policy_check'
    ) THEN
        ALTER TABLE "{schema}".cron_schedules
            ADD CONSTRAINT cron_schedules_overlap_policy_check
            CHECK (overlap_policy IN ('allow', 'skip')) NOT VALID;
    END IF;
END
$$;

ALTER TABLE "{schema}".cron_schedules
    VALIDATE CONSTRAINT cron_schedules_overlap_policy_check;

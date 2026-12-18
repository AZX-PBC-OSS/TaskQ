-- Actor-declared defaults on the cached actor config.
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHAT. Two nullable columns on "{schema}".actor_config:
--   * default_priority smallint - the priority an enqueue gets when its caller
--     passes none for this actor.
--   * actor_tags text[] - the tags every job enqueued for this actor carries.
--
-- WHY NULLABLE WITH NO DEFAULT. NULL is the honest "not synced yet" state: it
-- is what every row written before this file reads, and what a writer with no
-- actor declaration to record writes on every boot. It must stay
-- distinguishable from an authoritative default_priority of 0 or an
-- authoritative empty tag list, so neither column can carry a DEFAULT: a
-- stored default would make every pre-existing row read as if its actor had
-- declared one.
--
-- WHY ONLY A SHAPE CONSTRAINT. The actor_config_actor_tags_1d_no_nulls
-- constraint pins the storage shape every writer and reader depends on: a
-- one-dimensional array whose elements are never SQL NULL (a NULL element
-- reaches application code as a null entry among strings). Tag grammar - length
-- and character rules - is the application's concern and is deliberately not
-- duplicated here. default_priority gets no CHECK: smallint already refuses
-- anything outside its own range.
--
-- LOCK SCOPE. ADD COLUMN of a nullable column with no default is metadata-only:
-- catalog writes, no table rewrite, independent of row count. ALTER TABLE takes
-- ACCESS EXCLUSIVE on "{schema}".actor_config; because this file is
-- transactional, that lock is held until COMMIT, including the VALIDATE scan
-- below. "actor_config" holds one row per declared actor rather than job
-- volume, so the scan is short, but concurrent dispatch reads of actor caps
-- wait for the commit. The runner bounds lock acquisition with ddl_lock_timeout.
--
-- NOT VALID applies the constraint to new writes immediately, and the VALIDATE
-- then proves it for existing rows. PostgreSQL has no ADD CONSTRAINT IF NOT
-- EXISTS, so the ADD is guarded on pg_constraint and stays a no-op when the
-- constraint already exists (a schema whose DDL landed without a ledger row).
--
-- ROLLING DEPLOY: pre-phase is safe for both code generations. The previous
-- release's INSERT omits both columns so newly inserted rows land as NULL
-- (unsynced) like pre-migration rows, and its ON CONFLICT DO UPDATE omits both
-- columns so existing values written by upgraded workers are preserved. The new
-- code requires the columns, which is why they ship before the code rollout.
--
-- Revert DDL:
--   ALTER TABLE "{schema}".actor_config
--       DROP CONSTRAINT IF EXISTS actor_config_actor_tags_1d_no_nulls;
--   ALTER TABLE "{schema}".actor_config
--       DROP COLUMN IF EXISTS default_priority,
--       DROP COLUMN IF EXISTS actor_tags;

ALTER TABLE "{schema}".actor_config
    ADD COLUMN IF NOT EXISTS default_priority smallint,
    ADD COLUMN IF NOT EXISTS actor_tags text[];

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = '{schema}'
          AND t.relname = 'actor_config'
          AND c.conname = 'actor_config_actor_tags_1d_no_nulls'
    ) THEN
        ALTER TABLE "{schema}".actor_config
            ADD CONSTRAINT actor_config_actor_tags_1d_no_nulls
            CHECK (
                actor_tags IS NULL
                OR (
                    -- An empty array reports NULL dimensions, so it is one
                    -- dimension by construction.
                    COALESCE(array_ndims(actor_tags), 1) = 1
                    AND array_position(actor_tags, NULL) IS NULL
                )
            ) NOT VALID;
    END IF;
END
$$;

ALTER TABLE "{schema}".actor_config
    VALIDATE CONSTRAINT actor_config_actor_tags_1d_no_nulls;

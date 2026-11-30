-- Server-side uuid7 defaults for the tables whose ids are plain `uuid`.
-- Forward-only; there is no down migration. To revert, ALTER COLUMN ... DROP
-- DEFAULT on each column below. The literal "{schema}" token is substituted
-- at apply time by the migration runner.
--
-- WHY. UUIDv7 is native in PostgreSQL 18 (`uuidv7()`), so a column can carry
-- the same time-ordered id the application mints as its own default. Two
-- classes of writer get it:
--
-- * server-internal rows whose id carries no meaning before the row exists -
--   the sweep's wf_join_fire fire row is the one this round stops minting in
--   Python (it now omits the column and takes this default);
-- * SQL written outside the application - an operator's repair INSERT, a
--   backfill, a psql row for debugging - no longer has to hand-supply a
--   primary key; an omitted key takes the time-ordered form the application
--   uses (the TID251 discipline's reason: a v4 key scatters inserts across
--   the B-tree).
--
-- WHAT DOES NOT CHANGE. `jobs.id` keeps its APP-SIDE mint through
-- `taskq._ids.new_job_id()` (a producer knows a job's id before the row
-- exists: idempotency keys, batch and parent wiring, the client's handle).
-- `wf_edge` has no id column at all. The defaults here are additive: every
-- path that binds an explicit id keeps binding it (the column default only
-- applies to an INSERT that omits the column).
--
-- admin_audit IS DELIBERATELY ABSENT. Its `id` is `bigserial` (a bigint
-- identity sequence), not uuid: `DEFAULT uuidv7()` on it is a type error,
-- and it already has a server-side default. Converting that primary-key type
-- is a separate, lock-sensitive, persisted-state change.
--
-- LOCK SCOPE (one transaction; measured on PostgreSQL 18.7). Each
-- ALTER COLUMN ... SET DEFAULT is a catalog-only write to pg_attrdef (no
-- table rewrite, no scan) that takes ACCESS EXCLUSIVE on its table (measured:
-- the only lock recorded for the statement) and holds it until COMMIT. Every
-- table's lock is therefore held from its own statement to the end of the
-- file, so the file holds ACCESS EXCLUSIVE on every CHILD/workflow table at
-- once for a catalog-sized window.
--
-- `jobs` IS DELIBERATELY NOT IN THIS FILE. Every live runtime transaction
-- locks `jobs` FIRST and a child/workflow table SECOND, so a file that held
-- these child locks while queuing for `jobs`' ACCESS EXCLUSIVE is the
-- classic 40P01 inversion: a worker holding `jobs` and waiting for
-- `wf_step_ledger` deadlocks with this file holding `wf_step_ledger` and
-- waiting for `jobs`, and PostgreSQL picks a victim nondeterministically (if
-- it picks the migration, the file rolls back with no schema_migrations row
-- and re-runs; if it picks the worker, a live job dies). The jobs default
-- lives in its own single-table file,
-- 01.00.44_12_pre_pg18_jobs_uuidv7_default.sql, where nothing else is locked
-- when the queue's ACCESS EXCLUSIVE is acquired.
--
-- The statement order also follows the runtime's CHILD-table direction.
-- Jobs-first alone would not prevent a child-to-child cycle: a winning
-- finalize writes wf_step_ledger and can then insert wf_outbox in the same
-- transaction, while a join fire writes wf_join_fire before its outbox rows.
-- This file therefore takes ledger/signals before join-fire/outbox, never
-- outbox while a ledger writer is still ahead of it.
--
-- The whole file is catalog metadata on six tables, so the transaction is
-- milliseconds; while it runs, in-flight statements on those tables finish
-- first and new ones queue behind it.
-- Measured: applying this file over a schema holding 20k jobs takes 20 ms
-- end to end (catalog edits only), and a writer INSERT queued behind it
-- completes immediately after COMMIT.
--
-- The statements are idempotent: re-running sets the same default. A bearer
-- of an explicit id is unaffected, so a mixed fleet (old binaries binding
-- ids, new binaries omitting them for the internal rows) is safe.

ALTER TABLE "{schema}".wf_step_ledger ALTER COLUMN id SET DEFAULT pg_catalog.uuidv7();

ALTER TABLE "{schema}".wf_signals ALTER COLUMN id SET DEFAULT pg_catalog.uuidv7();

ALTER TABLE "{schema}".wf_join_fire ALTER COLUMN id SET DEFAULT pg_catalog.uuidv7();

ALTER TABLE "{schema}".wf_outbox ALTER COLUMN id SET DEFAULT pg_catalog.uuidv7();

ALTER TABLE "{schema}".cron_schedules ALTER COLUMN id SET DEFAULT pg_catalog.uuidv7();

ALTER TABLE "{schema}".batches ALTER COLUMN id SET DEFAULT pg_catalog.uuidv7();

-- `jobs` is in its own file: see LOCK SCOPE above.

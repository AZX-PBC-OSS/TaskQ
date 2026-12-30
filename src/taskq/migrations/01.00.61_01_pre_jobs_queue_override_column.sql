-- Durable per-job queue override (and its jobs_archive mirror).
-- Forward-only; there is no down migration. To revert, restore from backup.
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHAT. One nullable text column on both jobs and jobs_archive. NULL keeps
-- today's two-way routing behavior: a producer-placed row routes by its queue
-- label, a re-pended assignment_routed row by its actor's stored assignment.
-- A non-NULL value is the job's durable routing target, taking precedence over
-- both for the life of the job.
--
-- WHY NULLABLE WITH NO DEFAULT AND NO BACKFILL. NULL is the honest pre-existing
-- state: every row written before this migration reads NULL and keeps its
-- current routing behavior, and an old-release writer whose explicit column
-- list omits the column lands on NULL. A DEFAULT cannot carry the producer's
-- explicit queue label, so a column default would fabricate an override every
-- existing row never had. There is no backfill for the same reason: pre-upgrade
-- explicit enqueues remain first-placement-only at this one-time boundary.
--
-- LOCK SCOPE. ADD COLUMN ... text (nullable, no default) is metadata-only: no
-- table rewrite and no index build. The ACCESS EXCLUSIVE lock on jobs and
-- jobs_archive is held for the catalog update only.
--
-- ROLLING DEPLOY. pre-phase is safe for both code generations: the previous
-- release never names the column and its INSERT/COPY column lists leave it
-- NULL, while the new code requires it, which is why the column ships before
-- the code rollout.
--
-- Revert DDL:
--   ALTER TABLE "{schema}".jobs DROP COLUMN IF EXISTS queue_override;
--   ALTER TABLE "{schema}".jobs_archive DROP COLUMN IF EXISTS queue_override;

ALTER TABLE "{schema}".jobs
    ADD COLUMN IF NOT EXISTS queue_override text;

ALTER TABLE "{schema}".jobs_archive
    ADD COLUMN IF NOT EXISTS queue_override text;

COMMENT ON COLUMN "{schema}".jobs.queue_override IS
    'Durable routing target for this job; NULL means today''s two-way routing '
    '(producer queue label when assignment_routed is false, actor assignment '
    'when true). Retargeting rewrites only this column.';
COMMENT ON COLUMN "{schema}".jobs_archive.queue_override IS
    'Archived mirror of jobs.queue_override. Preserved so archived reads and '
    'DLQ redrive still resolve and lock the durable routing target; live '
    'dispatch never reads it.';

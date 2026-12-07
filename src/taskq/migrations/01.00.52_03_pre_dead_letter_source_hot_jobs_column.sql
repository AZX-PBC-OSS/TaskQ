-- Prune readiness for closed dead-letter episodes: one tri-state column on
-- "{schema}".dead_letter_entries. Forward-only; there is no down migration.
-- To revert, first remove 01.00.52_05's triggers and 01.00.52_04's indexes,
-- then drop the column. The literal "{schema}" token is substituted at apply
-- time by the migration runner.
--
-- WHY. The closed-episode prune must retain a 'redriven' episode while its
-- source job is still in the hot jobs table: that episode is the record the
-- redriven-source retry guard reads, and pruning it would let retry_job
-- re-pend a source whose clone already runs. Probing jobs per prune candidate
-- (an inline EXISTS) cannot be starvation-free and bounded at once: filtering
-- after the batch LIMIT lets retained rows fill every candidate window, and
-- filtering before it walks the whole retained backlog on every tick.
-- Verifying the fact once, on the row, lets the prune read a pre-classified
-- index instead and spend its batch only on rows it may delete.
--
-- TRI-STATE CONTRACT. NULL is "not verified" - every episode closed before
-- this column existed, plus every episode whose verdict the triggers in
-- 01.00.52_05 have not yet stamped. TRUE is "the source row is in the hot
-- jobs table, so this episode is retained however old it is". FALSE is "the
-- source row has left the hot table, so the episode is prune-eligible once
-- aged". 01.00.52_05's stamp trigger writes TRUE/FALSE at redrive time and
-- its jobs-delete trigger flips TRUE to FALSE as the source leaves, so a
-- steady-state deployment never reads jobs during a prune; the unverified
-- remainder is resolved in bounded batches.
--
-- LOCK SCOPE. Adding a nullable column with no default is a catalog-only
-- write: PostgreSQL records the column and the missing value as NULL. No row
-- is rewritten, no index is built, no table is scanned. The ACCESS EXCLUSIVE
-- lock on "{schema}".dead_letter_entries is held for the catalog update only.
ALTER TABLE "{schema}".dead_letter_entries
    ADD COLUMN IF NOT EXISTS source_in_hot_jobs boolean;

COMMENT ON COLUMN "{schema}".dead_letter_entries.source_in_hot_jobs IS
    'Prune readiness of a closed episode: NULL = not verified (closed before the column existed), TRUE = the source row is still in jobs so the episode is retained as the redriven-source retry guard, FALSE = the source row has left jobs so the episode becomes prune-eligible once aged.';

-- Storage/autovacuum reloptions for the two ARCHIVE tables. Forward-only;
-- there is no down migration. To revert, ALTER TABLE ... RESET (...) the
-- parameters below. The literal "{schema}" token is substituted at apply
-- time by the migration runner.
--
-- WHY IT IS ITS OWN FILE. jobs_archive and job_attempts_archive may be
-- TimescaleDB hypertables (TASKQ_TIMESCALEDB_HYPERTABLES converts them on
-- the retention tables' own deploy step). TimescaleDB propagates a
-- hypertable's reloptions to every chunk, so each ALTER walks the chunk set
-- and locks each chunk: in one transaction with the live tables' tuning
-- (01.00.44_05) that walk would hold the live tables' locks while it ran,
-- extending the window in which a concurrent writer queues behind a table it
-- does not touch. Isolated here, the walk's lock window belongs to the
-- archive tables alone - and no runtime transaction locks an archive table
-- and `jobs` together in the opposite order, so it cannot invert.
--
-- WHY THE PARAMETERS. Both tables are append-only: an archived job (or
-- attempt) row is inserted once by the prune/archive sweep and deleted whole
-- by the archive-expiry sweep, never updated. fillfactor therefore stays at
-- the server default, and the autovacuum arm that matters is the
-- INSERT-driven one: `autovacuum_vacuum_insert_scale_factor` 0.05 vacuums
-- after 5% of the table has been inserted since the last pass, the only way
-- the visibility map keeps up with a stream that never updates. The
-- dead-tuple arm is capped at 200000 (`autovacuum_vacuum_max_threshold`,
-- PG 18's ceiling on the scale-factor arm): an archive table does accumulate
-- expired rows between expiry ticks, but the cap keeps one pass bounded.
--
-- `vacuum_truncate = false`: an archive tail is transient too - the expiry
-- sweep empties it and the next archive wave re-allocates it - so the
-- truncation's ACCESS EXCLUSIVE lock buys nothing.
--
-- THE GUARD. A compressed TimescaleDB columnstore chunk may refuse the
-- reloption propagation (`feature_not_supported`, 0A000). The settings are
-- an optimisation, never a correctness requirement, so the file applies what
-- the deployment shape accepts and says so, instead of failing the migration
-- on a database whose chunks are already compressed Why not a plain
-- statement: one unsupported chunk would otherwise roll the whole file back
-- and block every later migration behind it.
--
-- Applied to an existing table these settings take a ShareUpdateExclusive
-- lock for the duration of the ALTER (plus the chunk walk's own locks on a
-- hypertable). The same statements are idempotent: re-running sets the same
-- values.

DO $tuning$
BEGIN
    BEGIN
        ALTER TABLE "{schema}".jobs_archive SET (
            autovacuum_vacuum_insert_scale_factor = 0.05,
            autovacuum_vacuum_threshold = 500,
            autovacuum_vacuum_max_threshold = 200000,
            vacuum_truncate = false
        );
    EXCEPTION WHEN feature_not_supported THEN
        RAISE NOTICE '01.00.44_06: jobs_archive reloptions not applied (compressed chunks refuse propagation)';
    END;

    BEGIN
        ALTER TABLE "{schema}".job_attempts_archive SET (
            autovacuum_vacuum_insert_scale_factor = 0.05,
            autovacuum_vacuum_threshold = 500,
            autovacuum_vacuum_max_threshold = 200000,
            vacuum_truncate = false
        );
    EXCEPTION WHEN feature_not_supported THEN
        RAISE NOTICE '01.00.44_06: job_attempts_archive reloptions not applied (compressed chunks refuse propagation)';
    END;
END
$tuning$;

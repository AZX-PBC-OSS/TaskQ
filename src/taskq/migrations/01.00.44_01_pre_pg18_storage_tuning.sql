-- Storage/autovacuum reloptions for the five high-churn in-place tables.
-- Forward-only; there is no down migration. To revert, ALTER TABLE ... RESET
-- (...) the parameters below. The literal "{schema}" token is substituted at
-- apply time by the migration runner. The append-only event table is tuned by
-- 01.00.44_04, separately (its TimescaleDB chunk walk must not lengthen this
-- file's lock window).
--
-- WHY. Every hot table shipped with the server defaults: fillfactor 100
-- (no room for a HOT update, so every in-place rewrite of a live row also
-- rewrites every index entry pointing at it), autovacuum's 20%-of-table
-- scale factor (a table that grows faster than it is vacuumed is never
-- vacuumed at the scale-factor arm, and the threshold arm only advances in
-- fixed row counts - the backlog grows superlinearly with table size), and
-- vacuum_truncate on (a vacuum that empties the tail of a busy table takes
-- an ACCESS EXCLUSIVE lock to hand the pages back, stalling the queue for
-- a reclaim that the next insert wave immediately re-allocates).
--
-- THE PARAMETERS, per population:
--
-- * jobs - the queue itself: enqueue inserts, claim/dispatch/finish
--   rewrite status, scheduled_at and progress in place. fillfactor 80
--   leaves a fifth of every page for those HOT updates; the autovacuum
--   arms vacuum at 2% + 500 dead tuples, capped at 200k (`autovacuum_
--   vacuum_max_threshold`, PG 18's ceiling on the scale-factor arm - the
--   number above which "2% of the table" stops being a sensible batch),
--   and analyze at 1% + 500 so the dispatch planner's statistics follow
--   the live population rather than a day-old snapshot.
-- * rate_limit_buckets / reservation_slots - small, extremely mutable
--   counter rows (a token bucket or a slot lease is rewritten on every
--   acquire/release). fillfactor 70 because there is no append-only tail
--   worth preserving - the rows are updated far more often than inserted;
--   vacuum at 1% + 50 (a 50-row arm is already a large fraction of these
--   tables, so the threshold arm carries the work); analyze stays at the
--   server defaults.
-- * wf_step_ledger / wf_signals - workflow bookkeeping whose rows move
--   through a handful of in-place transitions (claim, complete, signal
--   delivery). fillfactor 85 and vacuum at 2% capped at 200k.
-- * job_events - append-only, so its INSERT-driven vacuum arm lives in
--   01.00.44_04: a TimescaleDB chunk walk (the hypertable's reloptions
--   propagate to every chunk) must not hold this file's tables' locks while it
--   runs.
--
-- `vacuum_truncate = false` everywhere: the tail of a hot table is
-- transient, and the truncation's ACCESS EXCLUSIVE lock stalls the whole
-- queue for pages the next write wave re-allocates anyway.
--
-- Applied to an existing table these settings take a ShareUpdateExclusive
-- lock for the duration of the ALTER (they only rewrite pg_class; no table
-- or index is rebuilt, so the window is metadata-sized, not table-sized).
-- The same statement is idempotent: re-running it sets the same values.

ALTER TABLE "{schema}".jobs SET (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    autovacuum_analyze_scale_factor = 0.01,
    autovacuum_analyze_threshold = 500,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".rate_limit_buckets SET (
    fillfactor = 70,
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 50,
    autovacuum_vacuum_max_threshold = 50000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".reservation_slots SET (
    fillfactor = 70,
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 50,
    autovacuum_vacuum_max_threshold = 50000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_step_ledger SET (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_signals SET (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

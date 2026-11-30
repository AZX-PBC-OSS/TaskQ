-- Storage/autovacuum reloptions for the remaining high-churn tables that
-- 01.00.44_01 (in-place tables) and 01.00.44_04 (the append-only event
-- table) did not reach. Forward-only; there is no down migration. To revert,
-- ALTER TABLE ... RESET (...) the parameters below. The literal "{schema}"
-- token is substituted at apply time by the migration runner.
--
-- WHY A SEPARATE FILE FROM 01.00.44_01. Same reason 01.00.44_04 is separate:
-- each table's reloptions take a ShareUpdateExclusive lock held to COMMIT,
-- and the tables here are LOCKED BY EVERY RUNNING TRANSACTION (a finalize
-- writes wf_step_ledger then a node, a fire writes wf_join_fire then
-- wf_outbox, the heartbeat writes a node then job_attempts). Holding a batch
-- of those locks at once in a file that also touched `jobs` would be the
-- 40P01 inversion the pg18 round removes everywhere else; holding them here,
-- with no `jobs` lock in the transaction, leaves every guarded queue writer
-- waiting on metadata only.
--
-- WHY IT MUST NOT MIX LOCK CLASSES. Every statement below is a reloption
-- SET (ShareUpdateExclusive). No ACCESS EXCLUSIVE DDL shares this
-- transaction: `SET COMPRESSION`, column defaults, and index drops each live
-- in their own file, so a lock queue never mixes a ShareUpdateExclusive wait
-- with an ACCESS EXCLUSIVE hold on the same table.
--
-- WHY THE PARAMETERS, per population:
--
-- * wf_node_progress - the progress STATE channel: one row per
--   (node_id, channel), upserted latest-wins on every emission. Row count is
--   constant under any emission rate (nodes x channels), and every emission
--   is an in-place rewrite, so fillfactor 80 leaves HOT room; vacuum at
--   2% + 100 keeps up with a table that is small but never stops changing.
-- * wf_emit_capacity - the bounded run's wake/handled generations: a handful
--   of rows per bounded run, bumped on every promotion intent, i.e. the
--   hottest rows in the workflow estate. fillfactor 70 (rewritten far more
--   often than inserted), vacuum at 1% + 50 with the scale arm capped at
--   50000, and `vacuum_max_eager_freeze_failure_rate = 0` (PG 18): a zero
--   rate disables eager freezing outright, so VACUUM never retries the
--   just-failed pages of a table whose live rows are rewritten every tick;
--   the ordinary freeze pass on a later run picks them up with fresher pages.
-- * rate_limit_buckets / reservation_slots - re-stated only for the PG 18
--   eager-freeze knob, which is disabled for the same ultra-churn reason as
--   wf_emit_capacity. A
--   reloption SET is additive: `_01`'s fillfactor and vacuum arms stand.
-- * wf_outbox - one row per fired join, flipped to delivered once. fillfactor
--   90 (one update per row), vacuum at 5% + 500 so the delivered survivorship
--   is reclaimed behind the append wave.
-- * wf_edge / wf_join_fire - append-only ledgers (insert once, deleted whole
--   by the retention arm): no fillfactor (nothing is updated), the
--   INSERT-driven vacuum arm at 5% + 500, capped at 200000.
-- * wf_node_stream - the progress STREAM ring: bulk inserts, ring prune
--   deletes. Append-only, so the insert arm is the one that keeps the
--   visibility map current; `autovacuum_vacuum_max_threshold` caps the dead
--   arm at 200000.
-- * wf_step_cache - the cross-run result cache: insert on a cache miss,
--   deleted by TTL. fillfactor 90, vacuum at 5% + 500 (a small table, the
--   threshold arm carries it).
-- * job_attempts - one row per execution attempt, updated once at finish
--   (outcome, error, duration). fillfactor 85 and vacuum at 2% + 500.
-- * rate_limit_window_entries - the sliding-window log: insert per request,
--   delete by window. Append/delete only, so no fillfactor and the same
--   insert-arm + capped dead arm as the other append-only tables.
--
-- `vacuum_truncate = false` everywhere: the tail of a hot or append-only
-- table is transient, and the truncation's ACCESS EXCLUSIVE lock stalls the
-- writers that share the queue for pages the next write wave re-allocates.
--
-- Applied to an existing table these settings take a ShareUpdateExclusive
-- lock for the duration of the ALTER (they only rewrite pg_class; no table
-- or index is rebuilt, so the window is metadata-sized). The same statement
-- is idempotent: re-running it sets the same values.

ALTER TABLE "{schema}".wf_node_progress SET (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 100,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_emit_capacity SET (
    fillfactor = 70,
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 50,
    autovacuum_vacuum_max_threshold = 50000,
    vacuum_max_eager_freeze_failure_rate = 0.0,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".rate_limit_buckets SET (
    vacuum_max_eager_freeze_failure_rate = 0.0
);

ALTER TABLE "{schema}".reservation_slots SET (
    vacuum_max_eager_freeze_failure_rate = 0.0
);

ALTER TABLE "{schema}".wf_outbox SET (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_edge SET (
    autovacuum_vacuum_insert_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_join_fire SET (
    autovacuum_vacuum_insert_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_node_stream SET (
    autovacuum_vacuum_insert_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".wf_step_cache SET (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".job_attempts SET (
    fillfactor = 85,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

ALTER TABLE "{schema}".rate_limit_window_entries SET (
    autovacuum_vacuum_insert_scale_factor = 0.05,
    autovacuum_vacuum_threshold = 500,
    autovacuum_vacuum_max_threshold = 200000,
    vacuum_truncate = false
);

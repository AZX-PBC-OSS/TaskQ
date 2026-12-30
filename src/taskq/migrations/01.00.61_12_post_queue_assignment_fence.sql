-- Committed-assignment marker table: mirror "at least one actor_config row
-- assigns an actor to this queue" so retire_queue's guard can prove it
-- against committed rows even when the operator's transaction runs under
-- REPEATABLE READ or SERIALIZABLE and its snapshot predates the
-- assignment's commit.
-- Forward-only; there is no down migration. To revert, drop the trigger,
-- function, and marker table:
--
--   DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync ON "{schema}".actor_config;
--   DROP FUNCTION IF EXISTS "{schema}".sync_queue_assignment_fence();
--   DROP TABLE IF EXISTS "{schema}".queue_assignment_fences;
--
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY --phase post, NOT pre. This file's trigger makes every actor_config
-- write acquire the queue lifecycle advisory lock AFTER its row locks. The
-- release being replaced here splits its boot sync across several upsert
-- statements inside one transaction (one per capacity-owner face), so during
-- a rolling deploy its FIRST statement can hold the inserted actor's queue
-- lock (shared, held to commit) while a LATER statement waits on an
-- actor_config row lock a concurrent deregistration already holds - and that
-- deregistration's own fence trigger waits on the same queue's EXCLUSIVE
-- lifecycle lock: a deadlock cycle the old binary cannot shed, turned loose
-- by nothing more than a worker restart racing an operator verb. The pre
-- phase therefore ships only what both releases tolerate (the additive
-- columns, the concurrent index builds, and 01.00.61_03's jobs fence); this
-- trigger installs in the post phase, after every old worker is gone. The
-- current release's boot is one statement for the whole boot
-- (worker/startup.py), so once this trigger is active every writer takes its
-- row locks before any advisory lock. Until the post phase applies,
-- retire_queue refuses with QueueRetirementSchemaError rather than prove on
-- a visible count: the previous release's boot takes no lifecycle lock, so
-- its uncommitted assignment INSERT is invisible to any count the pre-fence
-- schema can offer and neither writer waits for the other.
--
-- WHY A SECOND MARKER TABLE. retire_queue's actor-assignment proof is a
-- SELECT count under the queue-lifecycle advisory lock: the lock serializes
-- the writers, but a snapshot-isolated caller still reads its own
-- transaction snapshot, so an assignment committed after that snapshot is
-- invisible and retirement would close a queue an actor is still assigned
-- to. A unique-index conflict is checked against committed index entries
-- rather than the caller's MVCC snapshot (the queue_retirement_fences
-- doctrine of 01.00.61_03), so one marker row per assigned queue gives the
-- guard a committed-state probe with the same shape the jobs placement
-- fence already uses.
--
-- MAINTENANCE. sync_queue_assignment_fence() maintains the marker in the
-- same transaction as every actor_config write that creates, moves, or
-- removes an assignment, including raw SQL writes. The trigger is
-- AFTER INSERT OR UPDATE OF queue OR DELETE: the startup upsert's
-- conflict arm never lists queue in its DO UPDATE SET, so an existing
-- row's assignment does not touch the marker, and a capacity UPDATE that
-- does not name queue does not fire the trigger at all.
--
-- PLACEMENT/REMOVAL LOCK PROTOCOL. An assignment is a placement of an
-- actor onto a queue, so the add arm takes the queue's SHARED lifecycle
-- lock (the jobs fence's own level) before inserting the marker:
-- concurrent assignments do not serialize with each other, and a
-- concurrent removal decision (exclusive) cannot miss this row. A removal
-- (a DELETE, or an UPDATE that moves the assignment away) takes the
-- queue's EXCLUSIVE lock and deletes the marker only when no other
-- actor_config row still assigns the queue. That lock serializes the
-- decision against every other removal and every concurrent add, so two
-- operators deregistering the last two actors of a queue cannot both keep
-- the marker (each decision re-reads with a fresh READ COMMITTED
-- statement after waiting). A snapshot-isolated removal can still see a
-- stale row set: under REPEATABLE READ or SERIALIZABLE it SKIPS the
-- queue-keyed marker DELETE unconditionally (the NOT EXISTS probe would
-- read its fixed snapshot, miss an assignment committed onto the queue
-- after that snapshot began, and erase a still-valid marker), which fails
-- closed for snapshot-isolated retirement - a READ COMMITTED retire_queue
-- self-heals the stale marker under the same exclusive lock once its
-- count proves the queue truly unassigned.
--
-- LOCK ORDER. The move arm takes both queues' locks in advisory-key order
-- so opposite moves through raw SQL cannot lock the two marker queues in
-- inverse order. The operator verbs (move_actor_queue's flip and
-- sync_actor_config) pre-acquire the same locks in the same key order,
-- making every trigger request inside their statements re-entrant.
--
-- LOCK SCOPE. CREATE TABLE, CREATE OR REPLACE FUNCTION, and CREATE TRIGGER
-- are catalog and small-table writes in the runner's single transaction.
-- Installing the actor_config trigger takes a brief table lock on
-- "{schema}".actor_config (DROP TRIGGER's ACCESS EXCLUSIVE arm, then
-- CREATE TRIGGER's SHARE ROW EXCLUSIVE one); the trigger is installed
-- before the seed so its transaction-held table lock excludes every
-- writer between the seed snapshot and trigger activation. No
-- actor_config backfill, scan, or rewrite beyond the one seed read.
--
-- SEARCH_PATH SAFETY. Every function runs with invoker rights, so every
-- operator is OPERATOR(pg_catalog.<op>), every built-in is
-- pg_catalog-qualified, and every relation is schema-qualified, matching
-- 01.00.61_03's discipline. A caller's decoy schema must never be reached.

CREATE TABLE IF NOT EXISTS "{schema}".queue_assignment_fences (
    queue pg_catalog.text PRIMARY KEY
);

COMMENT ON TABLE "{schema}".queue_assignment_fences IS
    'Marker rows mirroring the queues that at least one actor_config row '
    'still assigns an actor to, for a snapshot-isolation-safe retirement '
    'guard. Maintained by the actor_config trigger '
    'actor_config_assignment_fence_sync.';

CREATE OR REPLACE FUNCTION "{schema}".sync_queue_assignment_fence()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qafence$
DECLARE
    v_old_key pg_catalog.int8;
    v_new_key pg_catalog.int8;
    v_isolation pg_catalog.text := pg_catalog.current_setting('transaction_isolation');
BEGIN
    IF TG_OP OPERATOR(pg_catalog.=) 'INSERT' THEN
        PERFORM pg_catalog.pg_advisory_xact_lock_shared(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', NEW.queue),
                0
            )
        );
        INSERT INTO "{schema}".queue_assignment_fences (queue)
        VALUES (NEW.queue)
        ON CONFLICT (queue) DO NOTHING;
        RETURN NULL;
    END IF;

    IF TG_OP OPERATOR(pg_catalog.=) 'UPDATE' THEN
        IF OLD.queue OPERATOR(pg_catalog.=) NEW.queue THEN
            RETURN NULL;
        END IF;
        v_old_key := pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', OLD.queue), 0);
        v_new_key := pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', NEW.queue), 0);
        -- Key order (any total order serves) keeps opposite raw-SQL moves
        -- from locking the two marker queues in inverse order.
        IF v_old_key OPERATOR(pg_catalog.<) v_new_key THEN
            PERFORM pg_catalog.pg_advisory_xact_lock(v_old_key);
            PERFORM pg_catalog.pg_advisory_xact_lock_shared(v_new_key);
        ELSE
            PERFORM pg_catalog.pg_advisory_xact_lock_shared(v_new_key);
            PERFORM pg_catalog.pg_advisory_xact_lock(v_old_key);
        END IF;
        INSERT INTO "{schema}".queue_assignment_fences (queue)
        VALUES (NEW.queue)
        ON CONFLICT (queue) DO NOTHING;
        IF v_isolation OPERATOR(pg_catalog.<>) 'repeatable read'
           AND v_isolation OPERATOR(pg_catalog.<>) 'serializable'
           AND NOT EXISTS (
            SELECT 1
              FROM "{schema}".actor_config AS ac
             WHERE ac.queue OPERATOR(pg_catalog.=) OLD.queue
        ) THEN
            -- READ COMMITTED only: under a fixed snapshot the NOT EXISTS
            -- probe cannot see an assignment committed after the snapshot
            -- began, so the DELETE is skipped (fail closed) and a READ
            -- COMMITTED retire_queue self-heals the stale marker.
            DELETE FROM "{schema}".queue_assignment_fences AS f
             WHERE f.queue OPERATOR(pg_catalog.=) OLD.queue;
        END IF;
        RETURN NULL;
    END IF;

    -- DELETE: the removal arm.
    PERFORM pg_catalog.pg_advisory_xact_lock(
        pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', OLD.queue),
            0
        )
    );
    IF v_isolation OPERATOR(pg_catalog.<>) 'repeatable read'
       AND v_isolation OPERATOR(pg_catalog.<>) 'serializable'
       AND NOT EXISTS (
        SELECT 1
          FROM "{schema}".actor_config AS ac
         WHERE ac.queue OPERATOR(pg_catalog.=) OLD.queue
    ) THEN
        -- READ COMMITTED only, for the same snapshot-safety reason the
        -- UPDATE arm documents: a snapshot-isolated removal keeps the
        -- marker (fail closed for retirement) instead of erasing one an
        -- invisible newer assignment still justifies.
        DELETE FROM "{schema}".queue_assignment_fences AS f
         WHERE f.queue OPERATOR(pg_catalog.=) OLD.queue;
    END IF;

    RETURN NULL;
END;
$qafence$;

DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync ON "{schema}".actor_config;

CREATE TRIGGER actor_config_assignment_fence_sync
AFTER INSERT OR UPDATE OF queue OR DELETE ON "{schema}".actor_config
FOR EACH ROW
EXECUTE FUNCTION "{schema}".sync_queue_assignment_fence();

-- The CREATE TRIGGER lock is held through this transaction, so no
-- actor_config writer can commit between this seed and the trigger
-- becoming active.
INSERT INTO "{schema}".queue_assignment_fences (queue)
SELECT DISTINCT ac.queue
  FROM "{schema}".actor_config AS ac
ON CONFLICT (queue) DO NOTHING;

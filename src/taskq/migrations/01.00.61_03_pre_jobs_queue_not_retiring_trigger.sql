-- Database-authoritative placement fence: refuse new job placements into a
-- retiring queue (queues.retiring_at IS NOT NULL).
-- Forward-only; there is no down migration. To revert, first restore the
-- 01.00.47_01 body of notify_job_insert() (whose payload is NEW.queue), then
-- drop the triggers, functions, and marker table. Restoring that body before
-- dropping queue_override keeps the insert-wake trigger valid after the column
-- goes away:
--
--   DROP TRIGGER IF EXISTS jobs_queue_not_retiring ON "{schema}".jobs;
--   DROP FUNCTION IF EXISTS "{schema}".guard_jobs_queue_not_retiring();
--   DROP TRIGGER IF EXISTS queues_retirement_fence_sync ON "{schema}".queues;
--   DROP FUNCTION IF EXISTS "{schema}".sync_queue_retirement_fence();
--   DROP TABLE IF EXISTS "{schema}".queue_retirement_fences;
--
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY A TRIGGER. Placement targets arrive from many writers: the backend
-- enqueue paths (single, batch, COPY, atomic), workflow and cron inserts, DLQ
-- redrive clones, and raw SQL. Only the jobs table sees all of them, including
-- rolling-deploy binaries, so the fence lives here. It fires on INSERT or an
-- UPDATE that names queue or queue_override. Re-pend updates do not name either
-- column, so rows already placed drain freely while retirement is in force.
--
-- EFFECTIVE TARGET. Inserts and queue updates resolve
-- COALESCE(NEW.queue_override, NEW.queue). Clearing queue_override on an
-- assignment_routed row (OLD.queue_override non-NULL, NEW.queue_override NULL)
-- resolves through the actor's current actor_config.queue, falling back to
-- NEW.queue, because that is the queue dispatch will route the row through
-- once the durable pin is gone.
--
-- ERROR CONTRACT. SQLSTATE 23514 (check_violation) with constraint name
-- jobs_queue_not_retiring and a bounded message naming the queue and remedy.
-- The backend maps it to QueueRetiringError strictly by constraint_name, never
-- by message text.
--
-- SNAPSHOT-ISOLATED CALLERS AND THE MARKER TABLE. A SELECT of
-- queues.retiring_at inside the trigger reads the caller transaction's MVCC
-- snapshot. Under READ COMMITTED each trigger statement takes a fresh snapshot
-- after the advisory lock, so the committed column is authoritative. Under
-- REPEATABLE READ or SERIALIZABLE the transaction snapshot is fixed when the
-- transaction starts: it can predate a committed retirement, and no locking
-- read can make a queue row created by the retirement UPSERT visible.
--
-- queue_retirement_fences mirrors the retired queue names and is maintained in
-- the same transaction as queues.retiring_at by the queue trigger below, so it
-- follows every writer including raw SQL. A unique-index conflict is checked
-- against committed index entries rather than the caller's MVCC snapshot.
-- Under REPEATABLE READ or SERIALIZABLE, after the advisory lock, the jobs
-- trigger attempts to insert the target queue into this table inside a
-- subtransaction regardless of the snapshot-visible queue value. The committed
-- marker is the sole authority at these isolation levels: a marker raises
-- unique_violation and is refused with the same 23514 contract; with no marker
-- the probe row is rolled back with the subtransaction and never persists.
-- This resolves both a stale snapshot that predates retirement and one that
-- still shows a queue after it has reopened. Concurrent probes of an absent
-- queue roll back immediately and do not serialize producers.
--
-- LOCK SCOPE. CREATE TABLE, CREATE OR REPLACE FUNCTION, CREATE TRIGGER, and
-- seeding the marker table from queues are catalog and small-table writes in
-- the runner's single transaction. Each DROP TRIGGER takes a brief ACCESS
-- EXCLUSIVE lock on its table; each CREATE TRIGGER takes a brief SHARE ROW
-- EXCLUSIVE one. The queue trigger is dropped and re-created before the seed,
-- so its transaction-held table locks exclude every writer between the seed
-- snapshot and trigger activation. No jobs backfill, scan, or rewrite.
--
-- SEARCH_PATH SAFETY. Every function runs with invoker rights, so every
-- operator is OPERATOR(pg_catalog.<op>), every built-in is pg_catalog-qualified,
-- every type name is pg_catalog-qualified, and every relation is
-- schema-qualified. A caller's decoy schema must never be reached.
--
-- PLACEMENT/RETIREMENT SERIALIZATION. The jobs trigger takes a shared
-- transaction-scoped advisory lock on the same schema/queue key that the
-- retirement writer locks exclusively. The queue sync trigger takes that
-- exclusive lock whenever retiring_at is non-NULL, so raw SQL retirement
-- writers serialize the same way the operator verbs do. A transactional
-- enqueue therefore holds its accepted placement open against retirement until
-- it commits or rolls back; a retirement that wins first makes the trigger wait
-- and then observe the committed fence, through the queue read under READ
-- COMMITTED or through the committed marker probe under snapshot isolation.
-- Shared locks let concurrent producers keep placing work without serializing
-- against one another, and the advisory key also covers a queue with no queues
-- row yet, where a row lock cannot exist.
--
-- WAKE ROUTING. The insert-wake function below resolves the same effective
-- target as dispatch: the durable override first, then the current actor
-- assignment for an assignment-routed unpinned row, then the placement label.
-- Notifying only NEW.queue would wake workers on the placement label while the
-- durable override's consumers stayed asleep until their fallback poll.

CREATE TABLE IF NOT EXISTS "{schema}".queue_retirement_fences (
    queue pg_catalog.text PRIMARY KEY
);

COMMENT ON TABLE "{schema}".queue_retirement_fences IS
    'Marker rows mirroring queues whose retiring_at is set, for a '
    'snapshot-isolation-safe placement fence. Maintained by the queues trigger '
    'queues_retirement_fence_sync.';

CREATE OR REPLACE FUNCTION "{schema}".sync_queue_retirement_fence()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qrfence$
BEGIN
    IF TG_OP OPERATOR(pg_catalog.=) 'DELETE' THEN
        DELETE FROM "{schema}".queue_retirement_fences AS f
         WHERE f.queue OPERATOR(pg_catalog.=) OLD.name;
        RETURN NULL;
    END IF;

    IF TG_OP OPERATOR(pg_catalog.=) 'UPDATE'
       AND OLD.name OPERATOR(pg_catalog.<>) NEW.name THEN
        DELETE FROM "{schema}".queue_retirement_fences AS f
         WHERE f.queue OPERATOR(pg_catalog.=) OLD.name;
    END IF;

    IF NEW.retiring_at IS NOT NULL THEN
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', NEW.name),
                0
            )
        );
        INSERT INTO "{schema}".queue_retirement_fences (queue)
        VALUES (NEW.name)
        ON CONFLICT (queue) DO NOTHING;
    ELSE
        DELETE FROM "{schema}".queue_retirement_fences AS f
         WHERE f.queue OPERATOR(pg_catalog.=) NEW.name;
    END IF;

    RETURN NULL;
END;
$qrfence$;

DROP TRIGGER IF EXISTS queues_retirement_fence_sync ON "{schema}".queues;

CREATE TRIGGER queues_retirement_fence_sync
AFTER INSERT OR DELETE OR UPDATE OF retiring_at, name ON "{schema}".queues
FOR EACH ROW
EXECUTE FUNCTION "{schema}".sync_queue_retirement_fence();

-- The CREATE TRIGGER lock is held through this transaction, so no queue
-- writer can commit between this seed and the trigger becoming active.
INSERT INTO "{schema}".queue_retirement_fences (queue)
SELECT q.name
  FROM "{schema}".queues AS q
 WHERE q.retiring_at IS NOT NULL
ON CONFLICT (queue) DO NOTHING;

CREATE OR REPLACE FUNCTION "{schema}".guard_jobs_queue_not_retiring()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $fence$
DECLARE
    v_target pg_catalog.text;
    v_actor_queue pg_catalog.text;
    v_retiring_at pg_catalog.timestamptz;
    v_isolation pg_catalog.text;
    v_refused pg_catalog.bool := false;
BEGIN
    IF NEW.queue_override IS NOT NULL THEN
        v_target := NEW.queue_override;
    ELSIF TG_OP OPERATOR(pg_catalog.=) 'UPDATE' THEN
        IF OLD.queue_override IS NOT NULL AND NEW.assignment_routed THEN
            SELECT ac.queue
              INTO v_actor_queue
              FROM "{schema}".actor_config AS ac
             WHERE ac.actor OPERATOR(pg_catalog.=) NEW.actor;
            IF v_actor_queue IS NOT NULL THEN
                v_target := v_actor_queue;
            ELSE
                v_target := NEW.queue;
            END IF;
        ELSE
            v_target := NEW.queue;
        END IF;
    ELSE
        v_target := NEW.queue;
    END IF;

    IF v_target IS NULL THEN
        RETURN NEW;
    END IF;

    PERFORM pg_catalog.pg_advisory_xact_lock_shared(
        pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', v_target),
            0
        )
    );

    SELECT q.retiring_at
      INTO v_retiring_at
      FROM "{schema}".queues AS q
     WHERE q.name OPERATOR(pg_catalog.=) v_target;

    v_isolation := pg_catalog.current_setting('transaction_isolation');
    IF v_isolation OPERATOR(pg_catalog.=) 'repeatable read'
       OR v_isolation OPERATOR(pg_catalog.=) 'serializable' THEN
        BEGIN
            INSERT INTO "{schema}".queue_retirement_fences (queue)
            VALUES (v_target);
            RAISE EXCEPTION USING
                ERRCODE = 'P0001',
                MESSAGE = 'taskq:queue_retirement_fence_probe';
        EXCEPTION
            WHEN unique_violation THEN
                v_refused := true;
            WHEN raise_exception THEN
                NULL;
        END;
    ELSIF v_retiring_at IS NOT NULL THEN
        v_refused := true;
    END IF;

    IF v_refused THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            CONSTRAINT = 'jobs_queue_not_retiring',
            MESSAGE = pg_catalog.format(
                'queue %s is retiring and refuses new job placements; unretire the queue or choose another queue',
                pg_catalog.left(v_target, 128)
            );
    END IF;

    RETURN NEW;
END;
$fence$;

DROP TRIGGER IF EXISTS jobs_queue_not_retiring ON "{schema}".jobs;

CREATE TRIGGER jobs_queue_not_retiring
BEFORE INSERT OR UPDATE OF queue, queue_override ON "{schema}".jobs
FOR EACH ROW
EXECUTE FUNCTION "{schema}".guard_jobs_queue_not_retiring();

CREATE OR REPLACE FUNCTION "{schema}".notify_job_insert()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.status OPERATOR(pg_catalog.=) 'pending'
       AND NEW.deps_pending OPERATOR(pg_catalog.=) 0
       AND (NEW.step_key IS NULL OR NEW.step_key OPERATOR(pg_catalog.<>) '__flow__') THEN
        PERFORM pg_catalog.pg_notify(
            'taskq_wake_' OPERATOR(pg_catalog.||) pg_catalog.left(
                pg_catalog.encode(
                    pg_catalog.sha224(pg_catalog.convert_to(TG_TABLE_SCHEMA::pg_catalog.text, 'UTF8')),
                    'hex'
                ),
                10
            ),
            COALESCE(
                NEW.queue_override,
                CASE WHEN NEW.assignment_routed THEN COALESCE(
                    (SELECT ac.queue
                       FROM "{schema}".actor_config AS ac
                      WHERE ac.actor OPERATOR(pg_catalog.=) NEW.actor),
                    NEW.queue
                ) ELSE NEW.queue END
            )
        );
    END IF;
    RETURN NEW;
END;
$$;

-- Database-authoritative placement fence: refuse new job placements into a
-- retiring queue (queues.retiring_at IS NOT NULL).
-- Forward-only; there is no down migration. To revert, drop the trigger and
-- function:
--
--   DROP TRIGGER IF EXISTS jobs_queue_not_retiring ON "{schema}".jobs;
--   DROP FUNCTION IF EXISTS "{schema}".guard_jobs_queue_not_retiring();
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
-- LOCK SCOPE. CREATE OR REPLACE FUNCTION and CREATE TRIGGER are catalog writes
-- in the runner's single transaction. Installing the trigger takes a brief
-- SHARE ROW EXCLUSIVE lock on "{schema}".jobs; no backfill, scan, or rewrite.
--
-- SEARCH_PATH SAFETY. The function runs with invoker rights, so every operator
-- is OPERATOR(pg_catalog.<op>), every built-in is pg_catalog-qualified, every
-- type name is pg_catalog-qualified, and both relations are schema-qualified.
-- A caller's decoy schema must never be reached.

CREATE OR REPLACE FUNCTION "{schema}".guard_jobs_queue_not_retiring()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $fence$
DECLARE
    v_target pg_catalog.text;
    v_actor_queue pg_catalog.text;
    v_retiring_at pg_catalog.timestamptz;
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

    SELECT q.retiring_at
      INTO v_retiring_at
      FROM "{schema}".queues AS q
     WHERE q.name OPERATOR(pg_catalog.=) v_target;

    IF v_retiring_at IS NOT NULL THEN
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

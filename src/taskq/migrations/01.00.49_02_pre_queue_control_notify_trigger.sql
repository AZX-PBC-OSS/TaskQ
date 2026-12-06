-- Queue-control notification: broadcast every "{schema}".queues row change on
-- the schema's dedicated queue-control channel. Forward-only; there is no
-- down migration. To revert, drop the trigger and function.
-- The literal "{schema}" token is substituted at apply time by the runner.
--
-- WHY A TRIGGER
-- -------------
-- Queue pause state has several writers (the admin UI, the `taskq queues`
-- CLI, the backend seam, and an operator's raw SQL) and none of them is the
-- authority: the column is. Capturing at the table is the only seam that
-- sees every writer, including the emergency `UPDATE ... SET paused_at =
-- now()` during an incident, and it keeps the broadcast atomic with the row
-- change it describes. A missed broadcast is never a correctness hole — the
-- dispatch gate reads the column itself — so the notification is a latency
-- accelerator only.
--
-- WHY A DEDICATED CHANNEL
-- -----------------------
-- The fleet events channel (taskq_events_*) is rendered straight to admin
-- browsers as `event: state_change` by the SSE route, so queue-control
-- traffic there would surface as user-visible fleet events. The payload is
-- the queue name, the same convention the wake channel uses, so a receiver
-- can wake exactly the subscribers that poll that queue.
--
-- LOCK SCOPE
-- ----------
-- CREATE OR REPLACE FUNCTION and CREATE TRIGGER are catalog writes. The
-- whole file runs in the migration runner's single transaction. No backfill,
-- index build, validation scan, or destructive statement exists. The
-- CREATE TRIGGER takes SHARE ROW EXCLUSIVE on "{schema}".queues, which
-- blocks writes to that table for the statement's own duration. It does not
-- block the dispatch statement's pause-gate SELECTs, which take ACCESS SHARE.
-- See docs/guides/upgrading.md §01.00.49.
--
-- SEARCH_PATH SAFETY
-- ------------------
-- The function runs with invoker rights, so a caller's search_path can
-- shadow an unqualified operator, built-in, or type name. The channel name
-- is derived with pg_catalog-qualified calls only (the same
-- sha224/left/encode derivation the wake trigger uses, so both halves of
-- this conversation agree), the string concatenation is
-- OPERATOR(pg_catalog.||), the tag comparison is OPERATOR(pg_catalog.=),
-- and every type name is pg_catalog-qualified - including the local
-- variable's, because a decoy schema defining a ``text`` domain would
-- otherwise hijack the declaration and fail every ``queues`` write with a
-- domain check violation. A decoy schema that defines ||, =, left(), or
-- text must never be reached by this trigger; the regression pins live in
-- tests/test_queue_control_trigger_pg.py.

CREATE OR REPLACE FUNCTION "{schema}".notify_queue_control()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qctrl$
DECLARE
    v_queue pg_catalog.text;
BEGIN
    IF TG_OP OPERATOR(pg_catalog.=) 'DELETE' THEN
        v_queue := OLD.name;
    ELSE
        v_queue := NEW.name;
    END IF;

    PERFORM pg_catalog.pg_notify(
        'taskq_qctrl_' OPERATOR(pg_catalog.||) pg_catalog.left(
            pg_catalog.encode(
                pg_catalog.sha224(pg_catalog.convert_to(TG_TABLE_SCHEMA::pg_catalog.text, 'UTF8')),
                'hex'
            ),
            10
        ),
        v_queue
    );
    RETURN NULL;
END;
$qctrl$;

DROP TRIGGER IF EXISTS queue_control_notify ON "{schema}".queues;

CREATE TRIGGER queue_control_notify
AFTER INSERT OR UPDATE OR DELETE ON "{schema}".queues
FOR EACH ROW
EXECUTE FUNCTION "{schema}".notify_queue_control();

-- Notify only for rows claimable on arrival: workflow roots and rows with
-- unresolved dependencies otherwise buy claim rounds that return no work.
-- Replace the function rather than the trigger so no jobs table lock is needed.
-- Every operator and built-in is pg_catalog-qualified so invoker-rights calls
-- cannot be hijacked by a caller's search_path. Later unblock UPDATEs never
-- used this AFTER INSERT trigger and keep their existing wakes.
-- Forward-only; to revert, re-apply the unfiltered body from 01.00.16_01.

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
            NEW.queue
        );
    END IF;
    RETURN NEW;
END;
$$;

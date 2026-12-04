-- Notify only for rows claimable on arrival: workflow roots and rows with
-- unresolved dependencies otherwise buy claim rounds that return no work.
-- Replace the function rather than the trigger so no jobs table lock is needed.
-- IS DISTINCT FROM keeps vanilla rows (step_key NULL) eligible. Later unblock
-- UPDATEs never used this AFTER INSERT trigger and keep their existing wakes.
-- Forward-only; to revert, re-apply the unfiltered body from 01.00.16_01.

CREATE OR REPLACE FUNCTION "{schema}".notify_job_insert()
RETURNS trigger AS $$
BEGIN
    IF NEW.status = 'pending'
       AND NEW.deps_pending = 0
       AND NEW.step_key IS DISTINCT FROM '__flow__' THEN
        PERFORM pg_notify(
            'taskq_wake_' || left(encode(sha224(convert_to(TG_TABLE_SCHEMA::text, 'UTF8')), 'hex'), 10),
            NEW.queue
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

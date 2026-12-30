-- Committed current-assignment marker: mirror "this actor's committed
-- actor_config row names this queue" so guards that resolve a job's
-- effective target through an actor's assignment can prove the selection
-- itself against committed rows, even when the caller's transaction runs
-- under REPEATABLE READ or SERIALIZABLE and its snapshot predates a move.
-- Forward-only; there is no down migration. To revert, drop the marker
-- table and restore the 61_12 body of the actor_config fence triggers
-- (their queue-keyed maintenance only) along with the 61_03 body of the
-- jobs fence; both functions then degrade to the visible-read proof, the
-- pre-61_13 behavior:
--
--   DROP TABLE IF EXISTS "{schema}".actor_assignment_fences;
--
-- The btree_gist extension may stay: nothing else references it once the
-- table is gone.
--
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
--
-- WHY --phase post, NOT pre. This file's statement triggers make every
-- actor_config write acquire its actor-scoped and queue-lifecycle advisory
-- locks AFTER the statement's row locks — the strict total order below. The
-- release being replaced here splits its boot sync across several upsert
-- statements inside one transaction (one per capacity-owner face): its first
-- statement's INSERT trigger holds the new actor's queue lifecycle lock
-- (shared, held to commit) while a later statement waits on an actor_config
-- row lock a concurrent deregistration holds, and that deregistration's own
-- DELETE trigger waits on the same queue's EXCLUSIVE lifecycle lock — a
-- deadlock cycle the old binary cannot shed. Installing these triggers in
-- the pre phase would arm that cycle against every old worker restarting
-- during the rolling window, so they install here, in the post phase, after
-- every old worker is gone. Until then the schema offers the pre-61_13
-- proofs: the jobs fence keeps 01.00.61_03's visible-read resolution for
-- assignment-following writes, and the Python guards (the redrive preflight,
-- the override clear) keep the visible/fresh assignment resolution with its
-- missing-marker fallbacks.
--
-- WHY A PER-ACTOR MARKER. The queue-keyed marker of 01.00.61_12 proves
-- "some actor is still assigned to this queue"; it cannot answer "which
-- queue is THIS actor assigned to". A guard that resolves an effective
-- target through an assignment (the DLQ redrive's unpinned clone, the jobs
-- fence's cleared-override branch) selects a queue with a snapshot-visible
-- read, and a move committed after the caller's snapshot began leaves that
-- selection silently stale: the old queue's markers are all clean, so the
-- guard proves the wrong queue and the write lands on an effective target
-- the snapshot never saw.
--
-- THE EXCLUSION ORACLE. Under a fixed MVCC snapshot no read and no locking
-- read can see a row committed after the snapshot began, and a unique-index
-- conflict proves only that the probed key exists — it cannot report which
-- different key holds. The one channel PostgreSQL offers for committed-
-- invisible VALUES is an exclusion constraint's violation detail: probing
-- (actor, candidate) against EXCLUDE (actor WITH =, queue WITH <>) raises
-- with a detail naming the EXISTING committed (actor, queue) pair, so the
-- guard learns the moved-to queue's name without ever reading it. The
-- UNIQUE (actor, queue) twin makes one probe statement answer three ways,
-- mutually exclusive by value so there is no index-order ambiguity:
--
--   unique_violation     the committed assignment is exactly the candidate;
--   exclusion_violation  the committed assignment is a different queue,
--                        named in the violation detail;
--   clean insert         no committed marker row for the actor at all
--                        (deregistered); the probe row is rolled back with
--                        the sentinel subtransaction, the 01.00.61_03
--                        probe discipline.
--
-- The detail is parsed with a right-anchored pattern that accepts only the
-- queue-name charset every enqueue path validates, so an exotic raw-SQL
-- queue name fails the match and the guard refuses fail-closed instead of
-- attributing the wrong queue. These semantics (the three-way answer, the
-- detail format, in-doubt probe waits resolving on the mover's commit, and
-- plpgsql variable assignments surviving the sentinel rollback) were
-- verified against PostgreSQL 18 before this migration relied on them.
--
-- EXTENSION PREREQUISITE. The exclusion constraint's gist operator classes
-- for text come from btree_gist, a trusted extension: CREATE EXTENSION
-- needs CREATE privilege on the current database (the database owner has
-- it; a schema-only migration role needs the DBA to install it once, the
-- same class of prerequisite as creating the schema itself). The operators
-- are pg_catalog-qualified per the search-path discipline; the opclass is
-- left to PostgreSQL's namespace-agnostic default lookup so the constraint
-- resolves regardless of which schema the extension was installed into.
--
-- ONE LOCK ORDER. Every writer, reader, and trigger touching an actor's
-- assignment or a queue's lifecycle acquires its locks in ONE strict total
-- order, so no pair of them can interleave into a deadlock cycle:
--
--   1. R_ac(actor) — the actor_config row lock. PostgreSQL takes it
--      natively on INSERT/UPDATE/DELETE before any AFTER trigger runs, and
--      explicitly via SELECT ... FOR UPDATE. TaskQ's sorted boot UPSERT
--      takes it in ascending actor order (COLLATE "C", the UTF-8
--      codepoint order the statement triggers below also use). Raw
--      multi-row INSERT/UPDATE/DELETE statements take row locks in engine
--      visit order, outside that guarantee, exactly as the raw multi-row
--      assignment-routed jobs writes are outside it. The boot UPSERT is
--      ONE statement for the whole boot (worker/startup.py), so its row
--      locks are all taken before this migration's statement triggers
--      acquire any advisory lock — the property that makes this file safe
--      to install only once every worker runs that single-statement boot
--      (the WHY --phase post block above names the split-statement release
--      it protects against).
--   2. L_a(actor) — the actor-scoped assignment advisory lock (the
--      actor_assignment key family): EXCLUSIVE for writers, SHARED for
--      assignment-resolving readers. Multiple actor keys acquired by one
--      batch are ordered by actor COLLATE "C".
--   3. R_q(queue) — the queues row lock (retire_queue's upsert, the
--      deregister purge's pre-lock); at most one queue per transaction.
--   4. L_q(queue) — the queue lifecycle advisory lock (the queue_retirement
--      key family), EXCLUSIVE or SHARED, multiple keys ordered by
--      pg_catalog.hashtextextended(key, 0) — for BOTH modes, because
--      PostgreSQL's lock-manager FIFO fairness queues a later SHARED
--      request behind an already-waiting EXCLUSIVE one, so out-of-order
--      SHARED acquisitions could otherwise form a three-party cycle with
--      retire_queue and move_actor_queue.
--
-- The actor_config maintenance below rides that order: the INSERT and
-- DELETE arms are STATEMENT triggers that order their L_a and L_q
-- acquisitions explicitly (a row-level arm would acquire them in whatever
-- order the rows happen to be visited), and the UPDATE arm — necessarily
-- row-level, because PostgreSQL forbids transition tables on an UPDATE OF
-- <column> trigger and dropping the column filter would fire on every
-- dispatch round's capacity UPDATE — takes L_a(NEW.actor) first and then
-- both endpoint L_q locks in hashtextextended order, matching every Python
-- writer (worker/startup.py's boot sync, actor_config_ops.py's move and
-- deregister, backend/_dlq.py's redrive batches, worker/queue_ops.py's
-- override clear) which pre-acquires the same locks in the same order.
--
-- SNAPSHOT-SAFE MARKER REMOVAL. The queue-keyed marker's DELETE (a
-- vacated queue's last assignment leaving) is guarded by the caller's
-- isolation: under REPEATABLE READ or SERIALIZABLE the NOT EXISTS probe
-- reads the caller's fixed snapshot, so an assignment committed onto the
-- queue after that snapshot began is invisible and the DELETE would erase
-- a still-valid marker (a later snapshot-isolated retire_queue then
-- retires a queue an actor is still assigned to). Under those isolation
-- levels the trigger therefore SKIPS the queue-keyed DELETE unconditionally
-- — failing closed: the stale marker only refuses retirement, and a READ
-- COMMITTED retire_queue self-heals it (worker/queue_ops.py) once its
-- exclusive lifecycle lock proves the queue truly has no assignments.
-- Under READ COMMITTED the trigger holds OLD.queue's exclusive lifecycle
-- lock, so the NOT EXISTS read sees fresh committed state and the DELETE
-- is accurate. The per-actor mirror rows (keyed per (actor, queue)) are
-- removed unconditionally at both levels: a stale mirror row only makes a
-- later probe answer "the committed assignment is elsewhere", which the
-- actor's actor_config primary key contradicts at the next write.
--
-- LOCK SCOPE. CREATE EXTENSION, CREATE TABLE, the CREATE OR REPLACE
-- FUNCTIONs, the trigger drops and creations, and the seed are catalog and
-- small-table writes in the runner's single transaction. Replacing
-- guard_jobs_queue_not_retiring needs no jobs lock: it is a catalog swap,
-- and a jobs writer that began before the swap simply finishes on the prior
-- body. The actor_config triggers are dropped and re-created purely to
-- re-take the triggers' table locks — DROP TRIGGER takes a brief ACCESS
-- EXCLUSIVE lock on actor_config, CREATE TRIGGER a brief SHARE ROW
-- EXCLUSIVE one — held through the seed so no actor_config writer can
-- commit between the seed and the extended bodies becoming active. No
-- actor_config backfill, scan, or rewrite beyond the one seed read. The
-- advisory locks the function bodies take are runtime locks inside those
-- bodies, not install-time locks; the install's own lock set is unchanged.
--
-- SEARCH_PATH SAFETY. Every function runs with invoker rights, so every
-- operator is OPERATOR(pg_catalog.<op>), every built-in is
-- pg_catalog-qualified, and every relation is schema-qualified, matching
-- 01.00.61_03's discipline. A caller's decoy schema must never be reached.

CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE IF NOT EXISTS "{schema}".actor_assignment_fences (
    actor pg_catalog.text NOT NULL,
    queue pg_catalog.text NOT NULL,
    UNIQUE (actor, queue),
    EXCLUDE USING gist (actor WITH OPERATOR(pg_catalog.=), queue WITH OPERATOR(pg_catalog.<>))
);

COMMENT ON TABLE "{schema}".actor_assignment_fences IS
    'Marker rows mirroring each actor_config row''s committed queue '
    'assignment, for the snapshot-isolation-safe current-assignment proof. '
    'The unique twin answers "is the committed assignment exactly this '
    'queue"; the exclusion twin reports the existing committed pair when it '
    'is not. Maintained by the actor_config fence triggers '
    '(actor_config_assignment_fence_sync_insert, _delete, and the '
    'UPDATE OF queue arm).';

-- ── the INSERT arm: statement-level, ordered L_a then L_q ──────────────

CREATE OR REPLACE FUNCTION "{schema}".sync_queue_assignment_fence_insert()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qafencei$
DECLARE
    r pg_catalog.record;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM new_rows) THEN
        -- An INSERT ... ON CONFLICT DO UPDATE whose every row took the
        -- conflict arm inserts nothing: the trigger still fires (statement
        -- triggers fire for the event the statement names), and there is
        -- no assignment to mirror and no lock to take. Returning before
        -- any marker-table statement also keeps a privilege-restricted
        -- role from paying a probe it has no rows for.
        RETURN NULL;
    END IF;

    -- Level 2 of the total order: the actor-scoped EXCLUSIVE fence for
    -- every distinct actor the statement inserted, in ascending actor
    -- order (COLLATE "C" — the order the sorted boot upsert and every
    -- other multi-actor writer acquires its actor keys in). A jobs-fence
    -- reader holding an actor's SHARED lock proves that actor's committed
    -- assignment — including a proved absence — and holds it through its
    -- write, so this writer must not commit while that proof stands.
    FOR r IN
        SELECT actor
          FROM new_rows
         GROUP BY actor
         ORDER BY actor COLLATE "C"
    LOOP
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', r.actor),
                0
            )
        );
    END LOOP;

    -- Level 4: the queues' SHARED lifecycle locks (the placement level,
    -- concurrent assignments do not serialize with each other), in
    -- hashtextextended order so every multi-queue acquirer — this trigger,
    -- the delete arm, retire_queue, move_actor_queue — walks one global
    -- order regardless of mode.
    FOR r IN
        SELECT queue
          FROM new_rows
         GROUP BY queue
         ORDER BY pg_catalog.hashtextextended(
                      pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', queue),
                      0),
                  queue
    LOOP
        PERFORM pg_catalog.pg_advisory_xact_lock_shared(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', r.queue),
                0
            )
        );
    END LOOP;

    INSERT INTO "{schema}".queue_assignment_fences (queue)
    SELECT DISTINCT queue FROM new_rows
    ON CONFLICT (queue) DO NOTHING;

    -- The per-actor mirror rides the same lock scope. The pair conflict
    -- arm is the idempotent re-run; an exclusion violation here means a
    -- stale (actor, other queue) marker row contradicts the actor_config
    -- primary key this insert just satisfied, so failing the write is the
    -- honest integrity signal.
    INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
    SELECT actor, queue FROM new_rows
    ON CONFLICT (actor, queue) DO NOTHING;

    RETURN NULL;
END;
$qafencei$;

-- ── the DELETE arm: statement-level, ordered L_a then L_q ──────────────

CREATE OR REPLACE FUNCTION "{schema}".sync_queue_assignment_fence_delete()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qafenced$
DECLARE
    r pg_catalog.record;
    v_isolation pg_catalog.text := pg_catalog.current_setting('transaction_isolation');
BEGIN
    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN
        RETURN NULL;
    END IF;

    -- Level 2: the actor-scoped EXCLUSIVE fence for every distinct actor
    -- the statement removed, in actor order.
    FOR r IN
        SELECT actor
          FROM old_rows
         GROUP BY actor
         ORDER BY actor COLLATE "C"
    LOOP
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', r.actor),
                0
            )
        );
    END LOOP;

    -- Level 4: the vacated queues' EXCLUSIVE lifecycle locks (a removal is
    -- a lifecycle decision), in hashtextextended order.
    FOR r IN
        SELECT queue
          FROM old_rows
         GROUP BY queue
         ORDER BY pg_catalog.hashtextextended(
                      pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', queue),
                      0),
                  queue
    LOOP
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', r.queue),
                0
            )
        );
        IF v_isolation OPERATOR(pg_catalog.<>) 'repeatable read'
           AND v_isolation OPERATOR(pg_catalog.<>) 'serializable' THEN
            -- READ COMMITTED: this trigger holds the queue's exclusive
            -- lifecycle lock, so the NOT EXISTS probe below reads fresh
            -- committed state and the vacated-marker DELETE is accurate.
            IF NOT EXISTS (
                SELECT 1
                  FROM "{schema}".actor_config AS ac
                 WHERE ac.queue OPERATOR(pg_catalog.=) r.queue
            ) THEN
                DELETE FROM "{schema}".queue_assignment_fences AS f
                 WHERE f.queue OPERATOR(pg_catalog.=) r.queue;
            END IF;
        END IF;
        -- Under REPEATABLE READ / SERIALIZABLE the queue-keyed DELETE is
        -- SKIPPED unconditionally: the probe would read the caller's fixed
        -- snapshot, miss an assignment committed onto the queue after that
        -- snapshot began, and erase a still-valid marker. Failing closed
        -- here leaves a stale marker that only refuses retirement; a READ
        -- COMMITTED retire_queue self-heals it under the same exclusive
        -- lock this arm holds.
    END LOOP;

    -- The per-actor mirror rows are removed unconditionally at every
    -- isolation level: a stale mirror row contradicts the actor's
    -- actor_config primary key at the next write, never a live assignment.
    DELETE FROM "{schema}".actor_assignment_fences AS af
     USING old_rows AS o
    WHERE af.actor OPERATOR(pg_catalog.=) o.actor
      AND af.queue OPERATOR(pg_catalog.=) o.queue;

    RETURN NULL;
END;
$qafenced$;

-- ── the UPDATE arm: row-level (column-filtered), L_a then the L_q pair ──

CREATE OR REPLACE FUNCTION "{schema}".sync_queue_assignment_fence()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qafence$
DECLARE
    v_old_key pg_catalog.int8;
    v_new_key pg_catalog.int8;
    v_isolation pg_catalog.text := pg_catalog.current_setting('transaction_isolation');
BEGIN
    IF TG_OP OPERATOR(pg_catalog.=) 'UPDATE' THEN
        IF OLD.queue OPERATOR(pg_catalog.=) NEW.queue THEN
            RETURN NULL;
        END IF;
        -- Level 2 first: the moving actor's EXCLUSIVE assignment fence,
        -- taken before ANY queue lock (the one total order). A jobs-fence
        -- reader holding this actor's SHARED lock has a frozen selection —
        -- including a proved absence — so this move cannot commit while
        -- that proof stands; and taking the actor lock first means this
        -- trigger can never hold a queue lock while waiting for an actor
        -- lock a concurrent writer holds.
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', NEW.actor),
                0
            )
        );
        -- Level 4: the vacated queue EXCLUSIVE (a removal decision) and
        -- the destination queue SHARED (a placement), in hashtextextended
        -- order — the same order every Python writer pre-acquires its
        -- endpoint pair in, making the re-entrant requests inside this
        -- body zero-wait.
        v_old_key := pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', OLD.queue), 0);
        v_new_key := pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', NEW.queue), 0);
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
            -- READ COMMITTED only, for the same snapshot-safety reason the
            -- delete arm documents; under a fixed snapshot the DELETE is
            -- skipped and retire_queue's READ COMMITTED self-heal owns the
            -- cleanup.
            DELETE FROM "{schema}".queue_assignment_fences AS f
             WHERE f.queue OPERATOR(pg_catalog.=) OLD.queue;
        END IF;
        -- The moving actor's mirror row moves with it, under the same two
        -- lock scopes the queue-keyed maintenance just took.
        DELETE FROM "{schema}".actor_assignment_fences AS af
         WHERE af.actor OPERATOR(pg_catalog.=) NEW.actor
           AND af.queue OPERATOR(pg_catalog.=) OLD.queue;
        INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
        VALUES (NEW.actor, NEW.queue)
        ON CONFLICT (actor, queue) DO NOTHING;
        RETURN NULL;
    END IF;
    RAISE EXCEPTION USING
        ERRCODE = 'P0001',
        MESSAGE = 'sync_queue_assignment_fence is the UPDATE OF queue arm; INSERT and DELETE are served by the statement-level twins';
END;
$qafence$;

-- The drops and re-creations re-take the CREATE TRIGGER table locks so the
-- seed below cannot interleave with a writer. The old combined row-level
-- trigger goes first (its name is the one 01.00.61_12 installed), then the
-- statement-level names, so a re-run of this file is idempotent.
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync ON "{schema}".actor_config;
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync_insert ON "{schema}".actor_config;
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync_delete ON "{schema}".actor_config;

-- Multi-row INSERTs and DELETEs must never acquire L_q before finishing
-- all L_a locks (a row-level arm would), so the add and removal arms are
-- STATEMENT triggers over the transition tables. UPDATE OF queue stays
-- ROW-level and column-filtered: PostgreSQL forbids transition tables on
-- an UPDATE OF <column> trigger, and dropping the column filter would fire
-- on every dispatch round's capacity UPDATE. A multi-row raw-SQL UPDATE OF
-- queue is the documented raw boundary (it acquires L_a -> L_q row by row,
-- in visit order); TaskQ's own writers either pre-acquire both levels in
-- the total order or write single rows.
CREATE TRIGGER actor_config_assignment_fence_sync_insert
AFTER INSERT ON "{schema}".actor_config
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT
EXECUTE FUNCTION "{schema}".sync_queue_assignment_fence_insert();

CREATE TRIGGER actor_config_assignment_fence_sync_delete
AFTER DELETE ON "{schema}".actor_config
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT
EXECUTE FUNCTION "{schema}".sync_queue_assignment_fence_delete();

CREATE TRIGGER actor_config_assignment_fence_sync
AFTER UPDATE OF queue ON "{schema}".actor_config
FOR EACH ROW
EXECUTE FUNCTION "{schema}".sync_queue_assignment_fence();

-- The CREATE TRIGGER locks are held through this transaction, so no
-- actor_config writer can commit between this seed and the extended bodies
-- becoming active. actor_config's primary key is (actor), so the seed
-- writes at most one row per actor and cannot trip the exclusion twin.
INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
SELECT ac.actor, ac.queue
  FROM "{schema}".actor_config AS ac
ON CONFLICT (actor, queue) DO NOTHING;

-- ── the jobs placement fence: actor lock first, resolve once ───────────

CREATE OR REPLACE FUNCTION "{schema}".guard_jobs_queue_not_retiring()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $fence$
DECLARE
    v_target pg_catalog.text;
    v_resolved pg_catalog.text;
    v_current pg_catalog.text;
    v_detail pg_catalog.text;
    v_queue pg_catalog.text;
    v_retiring_at pg_catalog.timestamptz;
    v_isolation pg_catalog.text := pg_catalog.current_setting('transaction_isolation');
BEGIN
    IF NEW.queue_override IS NOT NULL THEN
        v_target := NEW.queue_override;
    ELSE
        v_resolved := NULL;
        IF TG_OP OPERATOR(pg_catalog.=) 'UPDATE'
           AND OLD.queue_override IS NOT NULL
           AND NEW.assignment_routed THEN
            -- Clearing the pin returns the row to assignment routing, so
            -- the fence must prove the queue the assignment will route it
            -- through. The row's stored label is only a candidate: the
            -- committed current assignment decides.
            v_resolved := NEW.queue;
        ELSIF TG_OP OPERATOR(pg_catalog.=) 'INSERT'
              AND NEW.assignment_routed
              AND NEW.actor IS NOT NULL THEN
            -- A fresh assignment-routed unpinned placement follows the
            -- actor's live assignment at dispatch, so the caller's label
            -- is only a candidate: the same proof names, at the write
            -- itself, the committed queue the assignment actually names —
            -- or holds a proved absence. A long-lived redrive transaction
            -- can select a target in its preflight and have an assignment
            -- created after that proof, so the write must be its own final
            -- authority. Pinned rows keep the plain label check below: an
            -- override, or a row that is not assignment-routed, has the
            -- label AS its effective target, so there is no selection to
            -- prove. The DLQ redrive's unpinned clone is the one shipped
            -- INSERT that stamps assignment_routed; producer-placed
            -- enqueues (workflow child emits included) leave it false and
            -- route by their label.
            v_resolved := NEW.queue;
        END IF;

        IF v_resolved IS NOT NULL THEN
            -- Level 2 FIRST: the actor-scoped SHARED assignment lock,
            -- taken before ANY queue lock (the one total order). Holding
            -- it freezes the actor's whole assignment stream — including a
            -- proved absence, which no queue-keyed lock can freeze —
            -- through this transaction's commit: no actor_config write for
            -- this actor can commit in between, so the resolution below is
            -- final and needs no re-proof loop; a move in flight either
            -- committed before the lock (the probe below sees it) or waits
            -- for this transaction to finish.
            PERFORM pg_catalog.pg_advisory_xact_lock_shared(
                pg_catalog.hashtextextended(
                    pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', NEW.actor),
                    0
                )
            );
            IF v_isolation OPERATOR(pg_catalog.=) 'repeatable read'
               OR v_isolation OPERATOR(pg_catalog.=) 'serializable' THEN
                BEGIN
                    INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
                    VALUES (NEW.actor, v_resolved);
                    -- Clean insert: no committed marker row for this actor
                    -- at all, so the absence is PROVED under the held actor
                    -- lock and the row's own label is the frozen answer.
                    v_resolved := NEW.queue;
                    RAISE EXCEPTION USING
                        ERRCODE = 'P0001',
                        MESSAGE = 'taskq:actor_assignment_fence_probe';
                EXCEPTION
                    WHEN unique_violation THEN
                        -- Exact pair: the committed assignment IS the
                        -- candidate; the failed statement is already rolled
                        -- back, no sentinel is needed.
                        NULL;
                    WHEN exclusion_violation THEN
                        -- The committed assignment is a different queue,
                        -- and the violation's detail names it. The actor
                        -- lock is already held, so this answer is final:
                        -- it was committed before the lock was granted.
                        GET STACKED DIAGNOSTICS v_detail = PG_EXCEPTION_DETAIL;
                        v_queue := (pg_catalog.regexp_match(
                            v_detail,
                            'conflicts with existing key \(actor, queue\)=\(.*,\s*([A-Za-z0-9_][A-Za-z0-9_.-]*)\)\.$'
                        ))[1];
                        IF v_queue IS NULL THEN
                            RAISE EXCEPTION USING
                                ERRCODE = '23514',
                                CONSTRAINT = 'jobs_queue_not_retiring',
                                MESSAGE = pg_catalog.format(
                                    'actor %s changed assignment after this transaction''s snapshot and its committed queue could not be attributed; retry under READ COMMITTED',
                                    pg_catalog.left(NEW.actor, 128));
                        END IF;
                        v_resolved := v_queue;
                    WHEN raise_exception THEN
                        -- The sentinel rolled the clean probe back; the
                        -- label fallback stands.
                        NULL;
                END;
            ELSE
                -- READ COMMITTED: a fresh statement read is authoritative
                -- at statement time, and the held actor lock makes it
                -- final (no assignment writer for this actor can commit
                -- until this transaction does).
                SELECT ac.queue
                  INTO v_current
                  FROM "{schema}".actor_config AS ac
                 WHERE ac.actor OPERATOR(pg_catalog.=) NEW.actor;
                IF v_current IS NULL THEN
                    v_resolved := NEW.queue;
                ELSE
                    v_resolved := v_current;
                END IF;
            END IF;
            v_target := v_resolved;
        ELSE
            v_target := NEW.queue;
        END IF;
    END IF;

    IF v_target IS NULL THEN
        RETURN NEW;
    END IF;

    -- Level 4: the (possibly just-resolved) target's SHARED lifecycle
    -- lock, then the retirement proof — a fresh read under READ COMMITTED
    -- (authoritative under the lock), the committed fence-marker probe
    -- under a fixed snapshot (a unique-index conflict is checked against
    -- committed rows, not the caller's snapshot).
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
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    CONSTRAINT = 'jobs_queue_not_retiring',
                    MESSAGE = pg_catalog.format(
                        'queue %s is retiring and refuses new job placements; unretire the queue or choose another queue',
                        pg_catalog.left(v_target, 128)),
                    DETAIL = pg_catalog.format(
                        'queue: %s',
                        v_target);
            WHEN raise_exception THEN
                NULL;
        END;
    ELSIF v_retiring_at IS NOT NULL THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            CONSTRAINT = 'jobs_queue_not_retiring',
            MESSAGE = pg_catalog.format(
                'queue %s is retiring and refuses new job placements; unretire the queue or choose another queue',
                pg_catalog.left(v_target, 128)),
            DETAIL = pg_catalog.format(
                'queue: %s',
                v_target);
    END IF;

    RETURN NEW;
END;
$fence$;

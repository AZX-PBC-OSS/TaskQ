-- Committed current-assignment marker: mirror "this actor's committed
-- actor_config row names this queue" so guards that resolve a job's
-- effective target through an actor's assignment can prove the selection
-- itself against committed rows, even when the caller's transaction runs
-- under REPEATABLE READ or SERIALIZABLE and its snapshot predates a move.
-- Forward-only; there is no down migration. To revert, drop the marker
-- table and restore the 61_12 body of the actor_config trigger
-- actor_config_assignment_fence_sync (its queue-keyed maintenance only)
-- along with the 61_03 body of the jobs fence; both functions then
-- degrade to the visible-read proof, the pre-01.00.61_13 behavior:
--
--   DROP TABLE IF EXISTS "{schema}".actor_assignment_fences;
--
-- The btree_gist extension may stay: nothing else references it once the
-- table is gone.
--
-- The literal "{schema}" token is substituted at apply time by the migration
-- runner.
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
-- MAINTENANCE. sync_queue_assignment_fence() gains the per-actor mirror in
-- the same transaction as every actor_config write that creates, moves, or
-- removes an assignment, including raw SQL writes, inside the very lock
-- scopes the queue-keyed arms already take: the add arm under the queue's
-- SHARED lifecycle lock, the removal arm under its EXCLUSIVE lock, the move
-- arm under both in advisory-key order. A guard that holds the resolved
-- queue's SHARED lifecycle lock across its proof and write therefore also
-- freezes this actor's marker row: every move or removal naming that queue
-- needs the EXCLUSIVE lock and cannot commit in between.
--
-- THE ACTOR-SCOPED ASSIGNMENT LOCK. Freezing the resolved queue's
-- retirement is not enough to freeze the selection itself: an assignment
-- created or moved AFTER a guard's proof names a queue the guard never
-- examined, and no queue-keyed lock can freeze an absence. Every arm of
-- this trigger therefore also takes the actor-scoped EXCLUSIVE advisory
-- lock keyed 'taskq:actor_assignment:<schema>:<actor>' — after its queue
-- lifecycle locks, in the one order the jobs fence's readers take their
-- queue-then-actor shared pair, so no reader/writer pair can interleave
-- its two locks into a cycle — and the jobs fence's assignment-resolving
-- arms take the SHARED twin at their re-proof and hold it through the
-- write. A writer cannot commit while a reader's proof stands, so an
-- assignment cannot appear or change under a proved absence or a proved
-- current queue: the write's own commit instant is the fence. Riding the
-- trigger covers every writer path, raw SQL included.
--
-- GUARDS. The jobs fence (this file also replaces
-- guard_jobs_queue_not_retiring) resolves the committed current assignment
-- for every placement whose effective target follows the actor's
-- assignment: the cleared-override UPDATE branch, and — new here — every
-- assignment-routed unpinned INSERT. The DLQ redrive's clone is the one
-- shipped INSERT that stamps assignment_routed; producer-placed enqueues
-- (workflow child emits included) leave it false and route by their label,
-- and the other assignment-following writers are re-pend UPDATEs, which
-- do not re-place the row (their live routing is owned by the retire
-- path's assignment refusal). The arm still guards any future or
-- raw-SQL insert of the assignment-routed shape. The redrive's preflight
-- can prove a target inside a long-lived transaction and then have an
-- assignment CREATED after the proof, so the write itself must be the
-- final authority. Each resolving arm resolves lock-free first, then
-- takes the resolved queue's shared lifecycle lock, then the
-- actor-scoped shared assignment lock, and re-proves under both (a
-- bounded re-resolution loop: a move can commit between one resolution
-- and its locks). Under the actor lock the re-proof is final and held
-- through the row write and the caller's commit — no actor_config write
-- for that actor can commit in between, which is the only way to freeze
-- a proved ABSENCE: no queue-keyed lock can, because the created
-- assignment may name any queue. Producer-placed rows (fresh enqueues,
-- which carry assignment_routed false and route by their label) and
-- pinned rows (an override) keep the plain label check: the label IS
-- their effective target, so there is no selection to prove. The DLQ
-- redrive's unpinned preflight keeps its advisory resolution; the insert
-- re-proves under the locks, then redrive resolves once more under the held
-- actor lock to wake the accepted target. The operator verbs (retire, move,
-- retarget-to, boot sync) resolve no
-- assignment — their targets are caller-named queues — so they are
-- unchanged.
--
-- LOCK SCOPE. CREATE EXTENSION, CREATE TABLE, both CREATE OR REPLACE
-- FUNCTION, and the seed are catalog and small-table writes in the
-- runner's single transaction. Replacing guard_jobs_queue_not_retiring
-- needs no jobs lock: it is a catalog swap, and a jobs writer that began
-- before the swap simply finishes on the prior body. The actor_config
-- trigger is dropped and re-created (its definition is unchanged) purely
-- to re-take the trigger's table locks — DROP TRIGGER takes a brief
-- ACCESS EXCLUSIVE lock on actor_config, CREATE TRIGGER a brief SHARE ROW
-- EXCLUSIVE one — held through the seed so no actor_config writer can
-- commit between the seed and the extended body becoming active. No
-- actor_config backfill, scan, or rewrite beyond the one seed read. The
-- advisory locks the two function bodies take are runtime locks inside
-- those bodies, not install-time locks; the install's own lock set is
-- unchanged.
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
    'is not. Maintained by the actor_config trigger '
    'actor_config_assignment_fence_sync.';

CREATE OR REPLACE FUNCTION "{schema}".sync_queue_assignment_fence()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $qafence$
DECLARE
    v_old_key pg_catalog.int8;
    v_new_key pg_catalog.int8;
BEGIN
    IF TG_OP OPERATOR(pg_catalog.=) 'INSERT' THEN
        PERFORM pg_catalog.pg_advisory_xact_lock_shared(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', NEW.queue),
                0
            )
        );
        -- The actor-scoped EXCLUSIVE fence, taken after the queue lock (the
        -- one order every reader and writer of both lock families takes):
        -- a jobs-fence reader holding the actor's SHARED lock proves this
        -- actor's committed assignment — including a proved absence — and
        -- holds it through its write, so this writer must not commit while
        -- that proof stands. Riding the trigger covers every writer path,
        -- raw SQL included.
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', NEW.actor),
                0
            )
        );
        INSERT INTO "{schema}".queue_assignment_fences (queue)
        VALUES (NEW.queue)
        ON CONFLICT (queue) DO NOTHING;
        -- The per-actor mirror rides the same shared lock scope. The pair
        -- conflict arm is the idempotent re-run; an exclusion violation
        -- here means a stale (actor, other queue) marker row contradicts
        -- the actor_config primary key this insert just satisfied, so
        -- failing the write is the honest integrity signal.
        INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
        VALUES (NEW.actor, NEW.queue)
        ON CONFLICT (actor, queue) DO NOTHING;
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
        -- The actor-scoped exclusive fence after the queue locks, in the
        -- same queue-then-actor order the INSERT arm documents.
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', NEW.actor),
                0
            )
        );
        INSERT INTO "{schema}".queue_assignment_fences (queue)
        VALUES (NEW.queue)
        ON CONFLICT (queue) DO NOTHING;
        IF NOT EXISTS (
            SELECT 1
              FROM "{schema}".actor_config AS ac
             WHERE ac.queue OPERATOR(pg_catalog.=) OLD.queue
        ) THEN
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

    -- DELETE: the removal arm.
    PERFORM pg_catalog.pg_advisory_xact_lock(
        pg_catalog.hashtextextended(
            pg_catalog.format('taskq:queue_retirement:%s:%s', '{schema}', OLD.queue),
            0
        )
    );
    -- The actor-scoped exclusive fence after the queue lock, in the
    -- same queue-then-actor order the other arms document.
    PERFORM pg_catalog.pg_advisory_xact_lock(
        pg_catalog.hashtextextended(
            pg_catalog.format('taskq:actor_assignment:%s:%s', '{schema}', OLD.actor),
            0
        )
    );
    IF NOT EXISTS (
        SELECT 1
          FROM "{schema}".actor_config AS ac
         WHERE ac.queue OPERATOR(pg_catalog.=) OLD.queue
    ) THEN
        DELETE FROM "{schema}".queue_assignment_fences AS f
         WHERE f.queue OPERATOR(pg_catalog.=) OLD.queue;
    END IF;
    DELETE FROM "{schema}".actor_assignment_fences AS af
     WHERE af.actor OPERATOR(pg_catalog.=) OLD.actor
       AND af.queue OPERATOR(pg_catalog.=) OLD.queue;

    RETURN NULL;
END;
$qafence$;

-- The definition is unchanged; the drop and re-create re-take the CREATE
-- TRIGGER table lock so the seed below cannot interleave with a writer.
DROP TRIGGER IF EXISTS actor_config_assignment_fence_sync ON "{schema}".actor_config;

CREATE TRIGGER actor_config_assignment_fence_sync
AFTER INSERT OR UPDATE OF queue OR DELETE ON "{schema}".actor_config
FOR EACH ROW
EXECUTE FUNCTION "{schema}".sync_queue_assignment_fence();

-- The CREATE TRIGGER lock is held through this transaction, so no
-- actor_config writer can commit between this seed and the extended body
-- becoming active. actor_config's primary key is (actor), so the seed
-- writes at most one row per actor and cannot trip the exclusion twin.
INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
SELECT ac.actor, ac.queue
  FROM "{schema}".actor_config AS ac
ON CONFLICT (actor, queue) DO NOTHING;

CREATE OR REPLACE FUNCTION "{schema}".guard_jobs_queue_not_retiring()
RETURNS pg_catalog.trigger
LANGUAGE plpgsql
AS $fence$
DECLARE
    v_target pg_catalog.text;
    v_visible pg_catalog.text;
    v_current pg_catalog.text;
    v_resolved pg_catalog.text;
    v_detail pg_catalog.text;
    v_queue pg_catalog.text;
    v_retiring_at pg_catalog.timestamptz;
    v_isolation pg_catalog.text;
    v_attempts pg_catalog.int4 := 0;
BEGIN
    IF NEW.queue_override IS NOT NULL THEN
        v_target := NEW.queue_override;
    ELSE
        IF TG_OP OPERATOR(pg_catalog.=) 'UPDATE'
           AND OLD.queue_override IS NOT NULL
           AND NEW.assignment_routed THEN
            -- Clearing the pin returns the row to assignment routing, so
            -- the fence must prove the queue the assignment will route it
            -- through. The visible read selects a candidate; the
            -- current-assignment loop below proves which queue that
            -- selection must name, against committed rows, at either
            -- isolation.
            SELECT ac.queue
              INTO v_visible
              FROM "{schema}".actor_config AS ac
             WHERE ac.actor OPERATOR(pg_catalog.=) NEW.actor;
            -- With no visible assignment, the stored label is still a
            -- candidate for the committed probe: an actor created after the
            -- snapshot changes the effective target just as a move does.
            v_resolved := COALESCE(v_visible, NEW.queue);
        ELSIF TG_OP OPERATOR(pg_catalog.=) 'INSERT'
              AND NEW.assignment_routed
              AND NEW.actor IS NOT NULL THEN
            -- A fresh assignment-routed unpinned placement follows the
            -- actor's live assignment at dispatch, so the caller's label is
            -- only a candidate: the same loop proves, at the write itself,
            -- the committed queue the assignment actually names — or holds
            -- a proved absence — against the same committed rows the clear
            -- branch proves. A long-lived redrive transaction can select a
            -- target in its preflight and have an assignment created after
            -- that proof, so the write must be its own final authority.
            -- Pinned rows keep the plain label check below: an override, or
            -- a row that is not assignment-routed, has the label AS its
            -- effective target, so there is no selection to prove.
            v_resolved := NEW.queue;
        ELSE
            v_resolved := NULL;
        END IF;

        IF v_resolved IS NOT NULL THEN
            v_isolation := pg_catalog.current_setting('transaction_isolation');
            LOOP
                    v_attempts := v_attempts + 1;
                    IF v_attempts OPERATOR(pg_catalog.>) 3 THEN
                        RAISE EXCEPTION USING
                            ERRCODE = '23514',
                            CONSTRAINT = 'jobs_queue_not_retiring',
                            MESSAGE = pg_catalog.format(
                                'actor %s kept changing assignment while the placement was proving its target; retry under READ COMMITTED',
                                pg_catalog.left(NEW.actor, 128));
                    END IF;
                    -- Phase 1: resolve the committed current assignment
                    -- WITHOUT holding any advisory lock. Resolving before
                    -- locking is the deadlock discipline: the loop never
                    -- holds one queue's shared lock while requesting the
                    -- next one it can be denied, the unsorted two-lock
                    -- accumulation a ping-pong pair of opposite moves could
                    -- otherwise close into a cycle.
                    IF v_isolation OPERATOR(pg_catalog.=) 'repeatable read'
                       OR v_isolation OPERATOR(pg_catalog.=) 'serializable' THEN
                        BEGIN
                            INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
                            VALUES (NEW.actor, v_resolved);
                            -- Clean insert: no committed marker row for this
                            -- actor at all, so the visible assignment is a
                            -- ghost and the row's own label is the fallback.
                            v_resolved := NEW.queue;
                            RAISE EXCEPTION USING
                                ERRCODE = 'P0001',
                                MESSAGE = 'taskq:actor_assignment_fence_probe';
                        EXCEPTION
                            WHEN unique_violation THEN
                                -- Exact pair: the committed assignment IS
                                -- v_resolved. The failed statement is already
                                -- rolled back; no sentinel is needed.
                                NULL;
                            WHEN exclusion_violation THEN
                                -- The committed assignment is a different
                                -- queue, and the violation's detail names it.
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
                                CONTINUE;
                            WHEN undefined_table THEN
                                -- Pre-01.00.61_13 schema: no per-actor marker
                                -- to probe; the visible read (or the row's
                                -- own label, when no assignment is visible)
                                -- is the best proof that schema offers.
                                v_resolved := COALESCE(v_visible, NEW.queue);
                            WHEN raise_exception THEN
                                -- The sentinel rolled the clean probe back;
                                -- the fallback assignment stands.
                                NULL;
                        END;
                    ELSE
                        -- READ COMMITTED: a fresh statement read is
                        -- authoritative at statement time.
                        SELECT ac.queue
                          INTO v_current
                          FROM "{schema}".actor_config AS ac
                         WHERE ac.actor OPERATOR(pg_catalog.=) NEW.actor;
                        IF v_current IS NULL THEN
                            v_resolved := NEW.queue;
                        ELSIF v_current OPERATOR(pg_catalog.<>) v_resolved THEN
                            v_resolved := v_current;
                            CONTINUE;
                        END IF;
                    END IF;
                    -- Phase 2: freeze the resolved queue's lifecycle, then
                    -- the actor's whole assignment stream, and re-prove
                    -- under both. The queue lock first is the one order
                    -- every writer of both lock families takes — the
                    -- actor_config trigger below takes its queue lifecycle
                    -- locks before its actor lock — so a move in flight
                    -- cannot interleave its two locks between a reader's
                    -- two. Under the actor-scoped shared lock the re-proof
                    -- is final: no actor_config write for this actor can
                    -- commit until this transaction does, so the answer —
                    -- including a proved ABSENCE, which no queue-keyed lock
                    -- can freeze — is held through the row write and the
                    -- caller's commit. A move that committed in the
                    -- phase-1-to-lock gap is caught here and re-resolved.
                    PERFORM pg_catalog.pg_advisory_xact_lock_shared(
                        pg_catalog.hashtextextended(
                            pg_catalog.format(
                                'taskq:queue_retirement:%s:%s', '{schema}', v_resolved),
                            0
                        )
                    );
                    PERFORM pg_catalog.pg_advisory_xact_lock_shared(
                        pg_catalog.hashtextextended(
                            pg_catalog.format(
                                'taskq:actor_assignment:%s:%s', '{schema}', NEW.actor),
                            0
                        )
                    );
                    IF v_isolation OPERATOR(pg_catalog.=) 'repeatable read'
                       OR v_isolation OPERATOR(pg_catalog.=) 'serializable' THEN
                        BEGIN
                            INSERT INTO "{schema}".actor_assignment_fences (actor, queue)
                            VALUES (NEW.actor, v_resolved);
                            RAISE EXCEPTION USING
                                ERRCODE = 'P0001',
                                MESSAGE = 'taskq:actor_assignment_fence_probe';
                        EXCEPTION
                            WHEN unique_violation THEN
                                -- Stable under both locks: the proof stands.
                                NULL;
                            WHEN exclusion_violation THEN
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
                                CONTINUE;
                            WHEN undefined_table THEN
                                v_resolved := COALESCE(v_visible, NEW.queue);
                            WHEN raise_exception THEN
                                -- The committed row vanished before the actor
                                -- lock (a deregistration won the gap): the
                                -- absence is now PROVED under the held actor
                                -- lock, so the row's own label is the frozen
                                -- answer, held through the write.
                                v_resolved := NEW.queue;
                        END;
                    ELSE
                        SELECT ac.queue
                          INTO v_current
                          FROM "{schema}".actor_config AS ac
                         WHERE ac.actor OPERATOR(pg_catalog.=) NEW.actor;
                        IF v_current IS NULL THEN
                            v_resolved := NEW.queue;
                        ELSIF v_current OPERATOR(pg_catalog.<>) v_resolved THEN
                            v_resolved := v_current;
                            CONTINUE;
                        END IF;
                    END IF;
                    EXIT;
            END LOOP;
            v_target := COALESCE(v_resolved, NEW.queue);
        ELSE
            v_target := NEW.queue;
        END IF;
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

    IF v_isolation IS NULL THEN
        v_isolation := pg_catalog.current_setting('transaction_isolation');
    END IF;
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

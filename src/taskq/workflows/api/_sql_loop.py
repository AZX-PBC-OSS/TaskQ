"""The loop's statement constants — the budget columns' reads and
writes, the atomic carry-advance + cap guard, and the named-exhaustion
terminalization. The schema identifier is the only interpolated value
(validated at :meth:`WorkflowSql.build`'s callers); every
caller-controlled value uses ``$N`` parameter binding. See ``_sql.py``
for the bundle law and the JSONB-landmine rule.

Every wall comparison is against PG's
``clock_timestamp()`` — the app clock is skewable (+1h under the skew
fixture), PG's clock is the truth (the BUDGET-DB-CLOCK pin's subject).
"""

from __future__ import annotations

from typing import Final

from taskq._sql_render import render as shared_render

__all__ = ["render_loop_sql"]


def render_loop_sql(template: str, schema: str) -> str:
    """Render one loop statement for *schema* — the same substitution
    every statement family rides (the shared render's law: the schema
    identifier is validated before anything renders; the
    ``{terminal}`` token is the terminal-status SQL set — the bundle's
    own constant; the doubled braces are the migration-runner
    convention, substitution needs them single). The loop statements
    live beside the bundle (``_sql_loop.py``) for the same no-god-file
    law; the RENDER is the shared helper's."""
    from taskq.workflows._sql import TERMINAL_SQL_SET

    return shared_render(
        template,
        schema,
        subs=(("{terminal}", TERMINAL_SQL_SET),),
        collapse_braces=True,
    )


#: The loop node's init (the claim-time write): the budget deadline is
#: computed FROM PG'S clock (`now() + $2 seconds`) — never the app's.
#: The metadata carries the loop's kind marker (the sweep arm's target),
#: the iteration counter (the cap wall's truth) and the carry.
LOOP_INIT_SQL = """\
UPDATE {schema}.jobs
SET budget_deadline = CASE
        -- THE NO-WALL SHAPE (the deploy matrix's drain-fix): a loop
        -- that declares NO budget is NOT a loop with an already-expired
        -- budget. ``$2`` NULL → the deadline NULL (the sweep's arm
        -- reads a NULL deadline as NO wall); the old init coerced the
        -- absence to ``now() + 0`` — a deadline in the PAST the instant
        -- it landed, so the budget sweep's arm exhausted every
        -- budget-less loop that ever lost its holder (the drain cell's
        -- requeue was eaten by a wall the app never declared).
        WHEN $2::double precision IS NULL THEN NULL
        ELSE now() + ($2::double precision * interval '1 second')
    END,
    metadata = metadata || $3::jsonb
WHERE id = $1
  AND status = 'running'
RETURNING id
"""

#: the advance statement — the carry advanced exactly once per iteration,
#: atomic with the cap guard: advancing to iteration i+1 admits iteration i+1's
#: spawn, so the guard refuses the advance that would start spawn
#: #max_iterations+2 (the cap bounds total spawns): the guard lets the advance
#: reach exactly the cap (``i+1 <= max``), so the final iteration runs and the
#: metadata's counter reaches ``max`` — the state the crash window (a worker
#: death after the final advance, before the driver's top-of-loop cap check)
#: leaves on a running row, which is what makes the sweep's ``iteration >=
#: max`` predicate reachable in production (the vacuous arm's fix: the shipped
#: ``i+1 < max`` guard topped the counter at ``max-1`` forever — the sweep's
#: trigger state was unconstructible). The driver's top-of-loop cap check
#: exhausts the live path; a refused advance (a concurrent terminal) stays the
#: backstop exhaustion. This one-statement atomicity is the carry-optimistic
#: guard: a carry advanced at hold/retry time (outside this statement) is the
#: double-apply/lost-apply variant, kept red forever. the claim identity's
#: fence (the one-tx-finalize doctrine's terminal-write law, on the advance —
#: the unguarded statement was the doctrine's back door): worker + attempt +
#: claim_epoch, the same legs the terminal-mark CAS carries. A zombie driver
#: (its claim lapsed, the loop reclaimed at a fresh attempt + epoch) is refused
#: — its stale payload can never move the iteration counter backward, and the
#: reclaimed loop's own driver advances exactly once. The NULL-tolerant form on
#: the worker leg (``is not DISTINCT FROM``): a reclaimed/never-claimed row
#: (``locked_by_worker is NULL``) is refuse-all for a live identity, and the
#: sweep's under-lock identity read matches it exactly; attempt/claim_epoch are
#: not NULL columns, so the form is plain equality for them.
LOOP_ADVANCE_SQL = """\
UPDATE {schema}.jobs
SET metadata = metadata || $2::jsonb
WHERE id = $1
  AND status = 'running'
  AND (metadata->>'iteration')::int + 1 <= $3::int
  AND locked_by_worker IS NOT DISTINCT FROM $4::uuid
  AND attempt IS NOT DISTINCT FROM $5::int
  AND claim_epoch IS NOT DISTINCT FROM $6::bigint
RETURNING (metadata->>'iteration')::int AS iteration
"""

#: the loop node gets the ``iteration_cap_exhausted`` state (the metadata's
#: ``iteration_state`` + the typed failure class on the row) and the flow root
#: flips terminal in the same statement — a wedged ``running`` flow that ticks
#: forever is the rejected variant, kept red forever. Idempotent: a terminal
#: loop row (or a terminal flow) updates nothing. the claim identity's fence
#: (the same legs the advance and the terminal-mark carry — the one-tx-finalize
#: doctrine's back door closed): the exhaust lands only on the row the caller's
#: own claim identity holds. A zombie driver's exhaust (its claim lapsed, the
#: loop reclaimed and healthy under a new driver) is refused — it can no longer
#: kill the reclaimed loop, write its escalation row, or fire the named state
#: from a stale view. The sweep's batch binds the candidate identity to the
#: same CAS after taking the run root's arbitration lock; the worker leg's
#: NULL-tolerant form matches a never-claimed/reclaimed row exactly (see
#: LOOP_ADVANCE_SQL's note). When the run's operator cancel has already
#: committed, the statement writes nothing and answers the ``cancelled``
#: flag instead: the caller then applies the engine's own cancelled terminal
#: (the body-shaped failure is never a second verdict beside the operator's).
LOOP_EXHAUST_SQL = """\
WITH root_state AS MATERIALIZED (
    -- THE RUN'S OWN VERDICT, read before the loop's terminal: when an
    -- operator cancel has already committed, the loop's failure write does
    -- NOT run — the node's terminal is the engine's own cancelled finalize
    -- (the door every other cancelled claim takes: the ledger, the attempt,
    -- the event, the reservation release and the wake-ups, under the
    -- cancel's vocabulary), which the caller applies on this flag. Writing
    -- the body-shaped failure here would be a second verdict beside the
    -- operator's, which the engine's own rule (`_run_tx1`'s cancelled-run
    -- conversion) never allows any other terminal writer to record.
    --
    -- The root's FOR UPDATE is the arbitration point, before this statement
    -- takes the loop row: the cancel takes that same root lock before its
    -- node cascade. Whichever transaction takes it first commits its verdict
    -- first; the other then reads the committed state. A plain snapshot read
    -- would let a cancel commit while this statement waited on the loop row,
    -- after which the stale `cancelled = false` could still record a failure.
    --
    -- COALESCE keeps the algebra total: a node with no flow root (a
    -- hand-built row, a pruned root) reads `false` and keeps the failure
    -- shape it always had.
    SELECT COALESCE((
        SELECT r.status = 'cancelled'
        FROM {schema}.jobs r
        WHERE r.id = (SELECT (j.metadata->>'flow_id')::uuid
                      FROM {schema}.jobs j WHERE j.id = $1)
        FOR UPDATE
    ), false) AS cancelled
),
loop_row AS (
    UPDATE {schema}.jobs
    SET status = 'failed',
        error_class = $2,
        error_message = $4,
        finished_at = clock_timestamp(),
        -- THE TERMINAL RELEASES THE LEASE: a finished row holds no lock
        -- (the same leg every other terminal write carries).
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        -- THE §2.4 TERMINAL REMOVES THE RESERVATION KEY.
        metadata = (metadata - 'wf_emit_reservation') || $3::jsonb
    WHERE id = $1
      AND status = 'running'
      AND locked_by_worker IS NOT DISTINCT FROM $5::uuid
      AND attempt IS NOT DISTINCT FROM $6::int
      AND claim_epoch IS NOT DISTINCT FROM $7::bigint
      AND NOT (SELECT cancelled FROM root_state)
    RETURNING id, (metadata->>'flow_id')::uuid AS flow_id
),
-- THE LEDGER-TRUTH LAW at the loop's own exhaustion: the winning CAS's
-- terminal record rides THIS statement — the LOOP'S OWN ledger row takes
-- the 'failed' terminal with the exhaust's own named class, keyed on the
-- LEDGER ARBITER (flow, step_key, COALESCE(map_index,-1), attempt,
-- claim_epoch — the unique claim identity). job_id/attempt/epoch alone are
-- NOT claim-exact: a ctx.substep claim shares the outer job's attempt and
-- epoch and differs only by its own step key — a job-wide match would
-- rewrite the substep's own claim history (the demonstrated corruption).
-- Never a running row left for the phantom reaper to fence into a lie,
-- and never a sibling claim's row.
loop_ledger AS (
    UPDATE {schema}.wf_step_ledger l
    SET status = 'failed',
        error_class = $2,
        error_message = $4,
        updated_at = clock_timestamp()
    WHERE (SELECT flow_id FROM loop_row) IS NOT NULL
      AND l.flow_id = (SELECT flow_id FROM loop_row)
      AND l.step_key = $8::text
      AND COALESCE(l.map_index, -1) IS NOT DISTINCT FROM COALESCE($9::bigint, -1)
      AND l.attempt IS NOT DISTINCT FROM $6::int
      AND l.claim_epoch IS NOT DISTINCT FROM $7::bigint
      AND l.status IN ('running', 'awaited', 'crashed')
),
flow_terminal AS (
    UPDATE {schema}.jobs f
    SET status = 'failed',
        error_class = $2,
        finished_at = clock_timestamp()
    WHERE (SELECT flow_id FROM loop_row) IS NOT NULL
      AND f.id = (SELECT flow_id FROM loop_row)
      AND f.status NOT IN {terminal}
    RETURNING f.id
)
SELECT (SELECT count(*) FROM loop_row) AS loop_exhausted,
       (SELECT count(*) FROM flow_terminal) AS flow_terminalized,
       -- The cancellation read: true means this exhaustion wrote nothing and
       -- the caller applies the engine's cancelled terminal instead.
       (SELECT cancelled FROM root_state) AS cancelled
"""

#: the named state is the record; the escalation actor's enqueue rides the same
#: outbox the fired joins use (no second delivery mechanism).
LOOP_ESCALATION_OUTBOX_SQL = """\
INSERT INTO {schema}.wf_outbox
    (id, join_job_id, flow_id, consumer_step_key, bindings)
VALUES ($1, $2, $3, $4, $5::jsonb)
"""

#: the batch's exhaust rows bound as parallel arrays (the sweep_join_rederive
#: fire arm's shape — one statement per pass, never one round trip per loop
#: row). The claim identity's fence rides every row of the batch (the same
#: three legs the keyed statement carries — worker + attempt + claim_epoch, the
#: NULL-tolerant is not DISTINCT FROM forms — bound per row), the flow
#: terminalizes in the same statement (the stranded-flow law), and the refusals
#: (a CAS leg that no longer matches) fall out of the RETURNING — the sweep's
#: count and escalation arm read the winners only. The flow root's error class
#: is the FIRST winner's in the batch's order (DISTINCT ON the flow id by
#: ordinal), the same first-writer-wins the sequential per-row statements
#: produced.
LOOP_EXHAUST_BATCH_SQL = """\
WITH batch AS (
    SELECT b.loop_id, b.error_class, b.exhaust_meta, b.message,
           b.worker, b.attempt, b.claim_epoch, b.step_key, b.map_index, b.ord
    FROM unnest($1::uuid[], $2::text[], $3::jsonb[], $4::text[],
                $5::uuid[], $6::int[], $7::bigint[], $8::text[], $9::bigint[])
        WITH ORDINALITY AS b(loop_id, error_class, exhaust_meta, message, worker, attempt, claim_epoch, step_key, map_index, ord)
),
root_state AS MATERIALIZED (
    -- Root-before-node arbitration for the batch, exactly as the keyed
    -- exhaust and the engine's finalize do it. The candidate read takes no
    -- node lock: holding one here while the cancel holds the root and waits
    -- for that node would deadlock the terminal against the operator. This
    -- CTE takes each run root first, in candidate order; the loop UPDATE's
    -- claim CAS below remains the node-write fence. A root the cancel
    -- already flipped suppresses the failure write even when the candidate
    -- was read before that cancel committed.
    SELECT b.loop_id,
           COALESCE((
               SELECT r.status = 'cancelled'
               FROM {schema}.jobs r
               WHERE r.id = (SELECT (j.metadata->>'flow_id')::uuid
                             FROM {schema}.jobs j WHERE j.id = b.loop_id)
               FOR UPDATE
           ), false) AS cancelled
    FROM batch b
    ORDER BY b.ord
),
loop_row AS (
    UPDATE {schema}.jobs j
    SET status = 'failed',
        error_class = b.error_class,
        error_message = b.message,
        finished_at = clock_timestamp(),
        -- THE TERMINAL RELEASES THE LEASE: a finished row holds no lock.
        locked_by_worker = NULL,
        lock_expires_at = NULL,
        -- THE §2.4 TERMINAL REMOVES THE RESERVATION KEY.
        metadata = (j.metadata - 'wf_emit_reservation') || b.exhaust_meta
    FROM batch b
    WHERE j.id = b.loop_id
      AND j.status = 'running'
      AND j.locked_by_worker IS NOT DISTINCT FROM b.worker
      AND j.attempt IS NOT DISTINCT FROM b.attempt
      AND j.claim_epoch IS NOT DISTINCT FROM b.claim_epoch
      AND NOT (SELECT rs.cancelled FROM root_state rs WHERE rs.loop_id = b.loop_id)
    RETURNING j.id, (j.metadata->>'flow_id')::uuid AS flow_id, b.error_class, b.ord
),
-- THE LEDGER-TRUTH LAW at the batched exhaustion: each winner's OWN ledger
-- row takes the 'failed' terminal with the exhaust's own class, keyed on
-- the LEDGER ARBITER (flow, step_key, COALESCE(map_index,-1), attempt,
-- claim_epoch — the unique claim identity). job_id/attempt/epoch alone are
-- NOT claim-exact: a ctx.substep claim shares the outer job's attempt and
-- epoch and differs only by its own step key — a job-wide match would
-- rewrite the substep's own claim history. Never a running row left for
-- the phantom reaper to fence into a lie, and never a sibling claim's row.
loop_ledger AS (
    UPDATE {schema}.wf_step_ledger l
    SET status = 'failed',
        error_class = b.error_class,
        error_message = b.message,
        updated_at = clock_timestamp()
    FROM batch b
    JOIN loop_row lr ON lr.id = b.loop_id
    WHERE l.flow_id = lr.flow_id
      AND l.step_key = b.step_key
      AND COALESCE(l.map_index, -1) IS NOT DISTINCT FROM COALESCE(b.map_index, -1)
      AND l.attempt IS NOT DISTINCT FROM b.attempt
      AND l.claim_epoch IS NOT DISTINCT FROM b.claim_epoch
      AND l.status IN ('running', 'awaited', 'crashed')
),
flow_terminal AS (
    UPDATE {schema}.jobs f
    SET status = 'failed',
        error_class = w.error_class,
        finished_at = clock_timestamp()
    FROM (
        SELECT DISTINCT ON (flow_id) flow_id, error_class
        FROM loop_row
        WHERE flow_id IS NOT NULL
        ORDER BY flow_id, ord
    ) w
    WHERE f.id = w.flow_id
      AND f.status NOT IN {terminal}
)
SELECT id, flow_id FROM loop_row
"""
#: The value-shape guard for a loop row's ``metadata.flow_id`` link. The
#: key is caller-settable (``jobs.enqueue(metadata=...)`` validates shape,
#: never which keys a caller may use), so the text is NOT castable to uuid on
#: trust. Restate both conjuncts the partial expression index
#: (``jobs_wf_flow_nodes_idx``) carries, so the qual matches the index and a
#: vanilla-shaped row's free-form link is never cast at all — then guard the
#: cast by value shape for the rows a GIN scan on ``metadata`` reaches before
#: any ``WHERE`` leg does. One expression for both the projection and the
#: ``LEFT JOIN`` predicate: a second hand-written spelling is exactly the
#: drift that leaves one of the two casts unguarded.
LOOP_FLOW_LINK_UUID_SQL = (
    "CASE WHEN j.metadata ? 'flow_id' "
    "AND (j.metadata->>'flow_id') ~"
    " '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$' "
    "THEN (j.metadata->>'flow_id')::uuid ELSE NULL END"
)

#: The same value-shape discipline for the loop counters the arm casts to
#: ``int``: ``iteration`` and ``max_iterations`` are as caller-settable as the
#: link above, and one non-numeric value would abort every pass of the only
#: enforcer of every loop's budget. Absent or malformed reads as NULL, which
#: the sweep's ``cap_hit`` test already treats as "no cap" — never an error.
LOOP_COUNTER_SQL = (
    "CASE WHEN (j.metadata->>'{key}') ~ '^-?[0-9]+$' "
    "AND length(j.metadata->>'{key}') <= 11 THEN "
    # The outer CASE makes the length check precede the widening cast. Every
    # accepted string fits bigint; the range check then makes the int cast
    # total, including a syntactically numeric value such as 2147483648.
    "CASE WHEN (j.metadata->>'{key}')::bigint "
    "BETWEEN -2147483648 AND 2147483647 "
    "THEN (j.metadata->>'{key}')::int ELSE NULL END "
    "ELSE NULL END"
)

#: the arm's heart is ``and not budget_paused`` — a loop holding on a human is
#: invisible to the wall even when its deadline is forced into the past (the
#: consume-budget guard; the arm missing the leg is the mutation the pin
#: exercises). The cap wall rides the same arm (two walls, one sweep, different
#: predicates): a running loop at/over its iteration cap is exhausted by the
#: sweep — an ``if`` in the body would red the crash pin (the worker dies, the
#: body never runs, the cap never fires). The clock comparison is PG's
#: ``clock_timestamp()`` (the DB-clock doctrine). The claim identity columns
#: ride the candidate read into the batch's CAS. This read deliberately takes
#: NO node lock: the batch's root_state CTE takes the run root first, then the
#: exhaust's worker/attempt/epoch legs admit the node write. A stale candidate
#: therefore loses the CAS, and a cancel racing the candidate serializes on
#: the root instead of deadlocking root-vs-node. The wall columns and policy
#: source still ride this one read; the terminal statement's fresh root lock
#: and claim CAS, not a stale candidate snapshot, own the write decision.
LOOP_BUDGET_SWEEP_SQL = (
    """\
WITH loops AS (
    SELECT j.id, __flow_link__ AS flow_id, j.step_key,
           j.locked_by_worker, j.attempt, j.claim_epoch, j.map_index,
           __iteration__ AS iteration,
           __max_iterations__ AS max_iterations,
           root.metadata->>'workflow' AS workflow_name
    FROM {schema}.jobs j
    LEFT JOIN {schema}.jobs root ON root.id = __flow_link__
    WHERE j.metadata @> '{{"kind": "loop"}}'::jsonb
      AND j.status = 'running'
      AND NOT j.budget_paused
      -- A loop NODE, never merely a row whose caller-set metadata says
      -- ``kind: loop``: a vanilla job carries a NULL ``step_key`` and its
      -- ``flow_id`` is a fairness cohort, not a run link. Without this leg a
      -- vanilla row that lapsed its lease and claims a lapsed cap is failed
      -- by the wall as if it were a loop.
      AND j.step_key IS NOT NULL
      AND j.step_key <> '__flow__'
      -- THE CANCELLED-RUN EXCLUSION: a loop whose run already carries the
      -- operator's cancelled verdict is not this arm's to fail — the
      -- operator's cancel owns it, and the cancelled-claims arm settles it
      -- through the engine's own cancelled terminal once the cancel
      -- protocol's grace ladder has elapsed (a cancelled run's claimed
      -- nodes carry the mark on either carrier, so that arm sees them).
      -- IS DISTINCT FROM keeps a rootless loop row (a LEFT JOIN NULL)
      -- inside this arm: the wall still fires for it.
      AND root.status IS DISTINCT FROM 'cancelled'
      AND (
        (j.budget_deadline IS NOT NULL AND j.budget_deadline <= clock_timestamp())
        OR (
            (j.lock_expires_at IS NULL OR j.lock_expires_at < clock_timestamp())
            AND j.metadata ? 'max_iterations'
            AND COALESCE(__iteration__, 0) >= __max_iterations__
        )
      )
    ORDER BY j.id
    LIMIT $1
)
SELECT l.id, l.flow_id, l.step_key, l.locked_by_worker, l.attempt, l.claim_epoch,
       l.map_index, l.iteration, l.max_iterations, l.workflow_name
FROM loops l
""".replace("__flow_link__", LOOP_FLOW_LINK_UUID_SQL)
    .replace("__iteration__", LOOP_COUNTER_SQL.format(key="iteration"))
    .replace("__max_iterations__", LOOP_COUNTER_SQL.format(key="max_iterations"))
)

#: holds are free. computed FROM PG'S clock on every resume — the deadline is
#: not burning while the loop waits on a human; the remaining is a read of the
#: wall, never a carried snapshot.
LOOP_REMAINING_SQL = """\
UPDATE {schema}.jobs
SET budget_remaining_ms = GREATEST(
        0,
        (EXTRACT(epoch FROM (budget_deadline - clock_timestamp())) * 1000)::bigint
    )
WHERE id = $1
  AND budget_deadline IS NOT NULL
RETURNING budget_remaining_ms
"""

#: The loop node's wall face (the sweep's which-wall read): the iteration
#: counter, the cap, the budget columns.
LOOP_NODE_WALL_SQL = """\
SELECT (metadata->>'iteration')::int AS iteration,
       (metadata->>'max_iterations')::int AS max_iterations,
       budget_deadline,
       budget_paused
FROM {schema}.jobs
WHERE id = $1
"""

#: The loop node's row read (the driver's iteration counter + carry):
#: jsonb decoded once by the caller (the estate's `_json` seam).
LOOP_NODE_STATE_SQL = """\
SELECT status, metadata, budget_deadline, budget_paused
FROM {schema}.jobs
WHERE id = $1
"""

#: The iteration's carried state update is the advance statement's job —
#: this read is the memoized iteration timeline (the §13.3 trace shape:
#: the iteration index + the Done/Refine kind per iteration).
LOOP_TIMELINE_SQL = """\
SELECT step_key, map_index, attempt, status, result
FROM {schema}.wf_step_ledger
WHERE flow_id = $1
  AND step_key LIKE $2 || '.iter%'
ORDER BY id
"""

#: The index-driven plan's assert target (the ≤ 5 ms-class band — the
#: gate class): the arm's plan must walk the budget predicate from an
#: index, never a seq scan of the jobs table (the EXPLAIN pin's subject).
#: Derived FROM the production statement itself, never restated: a
#: hand-copied predicate drifts (this constant once lacked the cancelled-run
#: exclusion the sweep had gained), and the plan being audited has to be the
#: plan that ships.
LOOP_BUDGET_EXPLAIN_SQL = "EXPLAIN (FORMAT JSON) " + LOOP_BUDGET_SWEEP_SQL

#: The named states' vocabulary (the loop's error + events face — a
#: defined ledger record, never a silent stop).
ITERATION_STATE_CAP_EXHAUSTED: Final[str] = "iteration_cap_exhausted"
ITERATION_STATE_BUDGET_EXHAUSTED: Final[str] = "budget_exhausted"

#: The loop node's metadata kind marker (the sweep arm's target).
LOOP_KIND_MARKER: Final[str] = "loop"

#: The loop's typed failure classes (the errors the pins name).
LOOP_ERROR_CAP: Final[str] = "IterationLimitExhausted"
LOOP_ERROR_BUDGET: Final[str] = "LoopBudgetExhausted"
LOOP_ERROR_BODY: Final[str] = "LoopBodyFailure"
#: a body returning neither Done nor Refine is the typed shape error — named at
#: the iteration's ledger terminal and in the loop node's diagnosis; never a
#: succeeded row the memo replay would re-thread as a Refine.
LOOP_ERROR_SHAPE: Final[str] = "LoopBodyShapeError"

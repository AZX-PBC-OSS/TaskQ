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
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE
from taskq.workflows._sql_claim import current_claim_join
from taskq.workflows._sql_finalize import validated_reservation_width
from taskq.workflows._sql_status import (
    CLAIMABLE_MARKERS_SQL,
    ordinary_member_predicate,
    released_run_slots_cte_for_drained_graph,
)

__all__ = ["render_loop_sql"]

#: The ordinary graph-member exclusion composed into both exhaust
#: statements' sibling scans. The predicate is brace-free, so the loop
#: family's renderer shares the same spelling as every other run-level read.
_LOOP_ORDINARY_MEMBER_SQL: Final[str] = ordinary_member_predicate("s")

#: The peer-failure cause stamped on a sibling the exhaustion cancels: the
#: same cancel-origin vocabulary the fail-closed cascade writes, so a sibling
#: settled here reads ``CancelledByPeerFailure`` on every surface (the
#: exhausting loop is the peer that failed). ``b.cause_id`` is the winning
#: loop row's id, projected by each statement's sibling scan.
_LOOP_PEER_CANCEL_RECORD_SQL: Final[str] = (
    "jsonb_build_object('peer_cancel', jsonb_build_object("
    "'by', 'peer_failure', 'cascade_from', b.cause_id::text))"
)


_LOOP_SIBLING_SCAN_SQL: Final[str] = """\
    SELECT s.id, s.status::text AS status, s.locked_by_worker, lr.id AS cause_id,
           (s.metadata->>'flow_id')::uuid AS flow_id,
           ((s.metadata ? 'blocking_reason')
            AND (s.deps_pending > 0
                 OR s.metadata->>'blocking_reason'
                    NOT IN (__CLAIMABLE_MARKERS__))) AS resolved_representation
    FROM {schema}.jobs s
__sibling_association__
    WHERE s.metadata ? 'flow_id'
__sibling_exclusion__
      AND s.step_key IS NOT NULL
      AND s.step_key <> '__flow__'
      AND __ordinary_member__
      AND s.status IN ('pending', 'scheduled', 'running')
    ORDER BY s.id
    FOR UPDATE
""".replace("__CLAIMABLE_MARKERS__", CLAIMABLE_MARKERS_SQL)


def _sibling_scan_sql(*, association: str, exclusion: str) -> str:
    """Render the sibling selection both exhaust statements settle from — one
    authoritative spelling of *which* rows are the run's other graph members.

    The selection is the run's non-terminal ORDINARY members (the shared
    predicate, never a private re-derivation), locked in ascending id order
    after the root and after the statement won its loop row. The status filter
    admits every non-terminal member, so a concurrent dispatch claim (an
    uncommitted pending-to-running move) is waited for and then re-read
    post-wait: the settle branches on what the lock actually handed it, never
    on the statement's older snapshot. Without it the flow root flipped
    'failed' under a sibling whose body was already dispatching.

    Only the association to the winning loop row differs between the keyed and
    the batched statement, so each supplies exactly that: ``association`` names
    each sibling's flow and its cause loop row, ``exclusion`` drops the loop
    row(s) themselves. Every other leg — the projection the settle and the
    wake-up targets read, the ordering, and the lock — is rendered here."""
    return (
        _LOOP_SIBLING_SCAN_SQL.replace("__sibling_association__", association)
        .replace("__sibling_exclusion__", exclusion)
        .replace("__ordinary_member__", _LOOP_ORDINARY_MEMBER_SQL)
    )


#: The sibling settle's write set, shared by both exhaust statements: the
#: statement's own RUNNABLE non-terminal ordinary graph members (a resolved
#: resting representation — a join-wait row, a blocked row, a capacity park —
#: is its own owner's and is skipped by the scan's predicate). A sibling the
#: exhaustion wins is settled here — a running one takes only the cooperative
#: phase-1 mark (its body is still executing; its own terminal writer records
#: the running-to-terminal event and releases its reservation), a resting one
#: is cancelled outright. The scan rides ``jobs_wf_flow_nodes_idx`` (the
#: ``metadata ? 'flow_id'`` + ``step_key <> '__flow__'`` legs are restated
#: verbatim), so its bound is one run's graph — never the jobs backlog.
_LOOP_SIBLING_SETTLE_SQL: Final[str] = (
    """
settled AS (
    UPDATE {schema}.jobs s
    SET status = CASE
            WHEN b.status = 'running' THEN s.status
            ELSE 'cancelled'
        END,
        finished_at = CASE
            WHEN b.status = 'running' THEN s.finished_at
            ELSE clock_timestamp()
        END,
        error_class = CASE
            WHEN b.status = 'running' THEN s.error_class
            ELSE '__peer_cancel_class__'
        END,
        cancel_phase = CASE
            WHEN b.status = 'running' THEN GREATEST(s.cancel_phase, 1)
            ELSE s.cancel_phase
        END,
        cancel_requested_at = CASE
            WHEN b.status = 'running'
                THEN COALESCE(s.cancel_requested_at, clock_timestamp())
            ELSE s.cancel_requested_at
        END,
        metadata = CASE
            WHEN b.status = 'running'
                THEN s.metadata || '{{"cancel_phase": "cooperative"}}'::jsonb
                     || __peer_cancel_record__
            ELSE (s.metadata - 'wf_emit_reservation') || __peer_cancel_record__
        END
    FROM siblings b
    WHERE s.id = b.id
      -- The settled set is the run's RUNNABLE resting work plus every running
      -- member. One shape is left to its own owner: a RESOLVED resting
      -- representation — a join-wait row, a blocked row, a capacity park (see
      -- the scan's own predicate). A fired join's retained ``join`` marker and
      -- a ``body_unavailable`` loudness record are NOT resolutions when
      -- ``deps_pending = 0``: those rows are claimable work, so the exhaust
      -- must cancel them rather than strand them on a dead root.
      --
      -- The park is deliberately NOT settled: the capacity contract makes the
      -- terminal root the park's owner (the promotion CAS refuses a terminal
      -- root, the source stays scheduled with zero wakes, and the pending
      -- intent is the operator-facing record). Settling it here would rewrite
      -- that contract from the wrong seat. What must NOT survive is the rest
      -- of the run's resting work: the terminal-root dispatch fence never
      -- claims it, so leaving it would strand it forever.
      -- The skipped shapes are still LOCKED by the scan above, so a concurrent
      -- promotion of one is serialized on this statement.
      AND (
          b.status = 'running'
          OR NOT b.resolved_representation
      )
    RETURNING s.id, b.status AS from_state, (b.status = 'running') AS cooperative,
              b.cause_id, b.flow_id, s.locked_by_worker, s.claim_epoch, s.step_key, s.map_index,
              __validated_reservation_width__ AS released_emit_reservation_width
),
cancelled_siblings AS MATERIALIZED (
    SELECT * FROM settled WHERE NOT cooperative
),
-- The settled siblings' exact current claims: the same association core
-- every other cancel-fence seat renders (job id + claim epoch + step key +
-- null-safe map index), read in THIS statement's snapshot for the first
-- fence only. A claim that commits while this statement waits on a sibling's
-- row lock is invisible here, so the caller runs the post-win fence over
-- ``cancelled_sibling_ids`` in the same transaction — one authority per
-- snapshot, exactly once per winner.
cancelled_sibling_claims AS MATERIALIZED (
    SELECT f.id AS job_id, l.id AS ledger_id, l.updated_at AS claimed_at,
           l.attempt AS claim_attempt
    FROM cancelled_siblings f
    JOIN {schema}.wf_step_ledger l
      ON __current_claim_join__
),
fenced_ledger AS (
    UPDATE {schema}.wf_step_ledger l
    SET status = 'fenced', error_class = '__peer_cancel_class__',
        updated_at = clock_timestamp()
    FROM cancelled_sibling_claims c
    WHERE l.id = c.ledger_id
      AND l.updated_at = c.claimed_at
    RETURNING l.id
),
evt AS (
    -- Every resting sibling this settle actually terminalized gets exactly
    -- one truthful transition, including a never-claimed pending row (the
    -- optional claim association only adds detail). A cooperatively marked
    -- running sibling is absent: its own terminal writer owns that event.
    INSERT INTO {schema}.job_events
    (job_id, occurred_at, kind, detail)
    SELECT f.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(jsonb_build_object(
               'from_state', f.from_state,
               'to_state', 'cancelled',
               'error_class', '__peer_cancel_class__',
               'peer_cancel', jsonb_build_object(
                   'by', 'peer_failure', 'cascade_from', f.cause_id::text),
               'claim_attempt', c.claim_attempt,
               'released_emit_reservation_width', f.released_emit_reservation_width
           ))
    FROM cancelled_siblings f
    LEFT JOIN cancelled_sibling_claims c ON c.job_id = f.id
),
""".replace("__peer_cancel_class__", CANCEL_ORIGIN_PEER_FAILURE)
    .replace("__peer_cancel_record__", _LOOP_PEER_CANCEL_RECORD_SQL)
    .replace("__validated_reservation_width__", validated_reservation_width("OLD"))
    .replace(
        "__current_claim_join__",
        current_claim_join("f", "l", ("running", "awaited", "crashed")),
    )
)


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
#: not NULL columns, so they compare with plain equality (the NULL-tolerant form
#: reads as a function of the column and hides it from any index qual a future
#: probe could use).
LOOP_ADVANCE_SQL = """\
UPDATE {schema}.jobs
SET metadata = metadata || $2::jsonb
WHERE id = $1
  AND status = 'running'
  AND (metadata->>'iteration')::int + 1 <= $3::int
  AND locked_by_worker IS NOT DISTINCT FROM $4::uuid
  AND attempt = $5::int
  AND claim_epoch = $6::bigint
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
LOOP_EXHAUST_SQL = (
    """\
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
siblings AS MATERIALIZED (
    -- THE RUN'S OTHER ORDINARY GRAPH MEMBERS (the shared scan body); the
    -- cause of each settle is this statement's own winning loop row.
__sibling_scan__),
__sibling_settle__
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
      AND COALESCE(l.map_index, -1) = COALESCE($9::bigint, -1)
      AND l.attempt = $6::int
      AND l.claim_epoch = $7::bigint
      AND l.status IN ('running', 'awaited', 'crashed')
),
flow_terminal AS (
    -- THE GATED ROOT FAILURE: the root fails only once NO settled sibling is
    -- still running. A cooperatively marked sibling withholds the failure, and
    -- the run's maintenance leg finalizes the root once that body unwinds —
    -- the same deferred-failure contract the fail-closed cascade carries.
    UPDATE {schema}.jobs f
    SET status = 'failed',
        error_class = $2,
        finished_at = clock_timestamp()
    WHERE (SELECT flow_id FROM loop_row) IS NOT NULL
      AND f.id = (SELECT flow_id FROM loop_row)
      AND f.status NOT IN {terminal}
      AND NOT EXISTS (SELECT 1 FROM settled WHERE cooperative)
    RETURNING f.id
),
-- The run's own seat: a root this exhaust terminalized owes no run_reservations
-- hold, and the release rides this transaction. The gated failure above only
-- flips the root once no cooperatively marked sibling is still running, so the
-- cooperative-cancel barrier holds whenever this CTE can match.
__released_run_slots__SELECT (SELECT count(*) FROM loop_row) AS loop_exhausted,
       (SELECT count(*) FROM flow_terminal) AS flow_terminalized,
       -- The cancellation read: true means this exhaustion wrote nothing and
       -- the caller applies the engine's cancelled terminal instead.
       (SELECT cancelled FROM root_state) AS cancelled,
       -- THE SETTLED SIBLINGS for the caller's in-transaction post-win fence:
       -- a claim that committed while this statement waited on a sibling's row
       -- lock is invisible to the fence above.
       (SELECT coalesce(array_agg(id), '{}'::uuid[]) FROM cancelled_siblings)
           AS cancelled_sibling_ids,
       -- THE POST-COMMIT WAKE-UP TARGETS: the workers holding a sibling this
       -- statement cooperatively marked, so a body learns of the mark without
       -- waiting for the next heartbeat cancel poll (the durable backstop).
       (SELECT coalesce(jsonb_agg(jsonb_build_object(
                   'id', id, 'locked_by_worker', locked_by_worker)), '[]'::jsonb)
        FROM settled
        WHERE cooperative AND locked_by_worker IS NOT NULL)
           AS notify_targets
""".replace("__ordinary_member__", _LOOP_ORDINARY_MEMBER_SQL)
    .replace("__sibling_settle__", _LOOP_SIBLING_SETTLE_SQL)
    .replace(  # Why: the fragment is module-constant text holding only the validated
        # schema token; every value is $-bound.
        "__released_run_slots__",
        released_run_slots_cte_for_drained_graph("SELECT id FROM flow_terminal")  # noqa: S608
        + "\n",
    )
    .replace(
        "__sibling_scan__",
        _sibling_scan_sql(
            association=(
                "    JOIN loop_row lr\n      ON (s.metadata->>'flow_id')::uuid = lr.flow_id"
            ),
            exclusion="      AND s.id <> lr.id",
        ),
    )
)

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
LOOP_EXHAUST_BATCH_SQL = (
    """\
WITH batch AS (
    SELECT b.loop_id, b.error_class, b.exhaust_meta, b.message,
           b.worker, b.attempt, b.claim_epoch, b.step_key, b.map_index, b.ord
    FROM unnest($1::uuid[], $2::text[], $3::jsonb[], $4::text[],
                $5::uuid[], $6::int[], $7::bigint[], $8::text[], $9::bigint[])
        WITH ORDINALITY AS b(loop_id, error_class, exhaust_meta, message, worker, attempt, claim_epoch, step_key, map_index, ord)
),
batch_roots AS MATERIALIZED (
    SELECT b.loop_id, b.ord,
           (SELECT (j.metadata->>'flow_id')::uuid
            FROM {schema}.jobs j WHERE j.id = b.loop_id) AS flow_id
    FROM batch b
),
distinct_roots AS MATERIALIZED (
    SELECT DISTINCT flow_id FROM batch_roots WHERE flow_id IS NOT NULL
),
locked_roots AS MATERIALIZED (
    -- Root-before-node arbitration for the batch, exactly as the keyed
    -- exhaust and the engine's finalize do it. The candidate read takes no
    -- node lock: holding one here while the cancel holds the root and waits
    -- for that node would deadlock the terminal against the operator. This
    -- CTE takes each DISTINCT run root ONCE, in ASCENDING ROOT ID ORDER —
    -- the canonical order every other root-locking transaction uses, so a
    -- batch whose candidate array happens to arrive in a different order can
    -- no longer invert the lock order against them. The `cancelled` verdict
    -- is read INSIDE the locking statement: when an operator cancel commits
    -- while this statement waits for the root, the post-wait re-read decides
    -- from the committed row, so `root_state` below (which reads no jobs row
    -- of its own) cannot resurrect the pre-wait snapshot's answer.
    SELECT r.id AS flow_id,
           (r.status = 'cancelled') AS cancelled
    FROM {schema}.jobs r
    WHERE r.id IN (SELECT flow_id FROM distinct_roots)
    ORDER BY r.id
    FOR UPDATE
),
root_state AS MATERIALIZED (
    SELECT br.loop_id,
           COALESCE(lr.cancelled, false) AS cancelled
    FROM batch_roots br
    LEFT JOIN locked_roots lr ON lr.flow_id = br.flow_id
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
siblings AS MATERIALIZED (
    -- THE WINNING RUNS' OTHER ORDINARY GRAPH MEMBERS (the shared scan body).
    -- The cause of each settle is the flow's FIRST winning loop row in the
    -- batch's order (the same first-writer-wins the root's error class uses).
__sibling_scan__),
__sibling_settle__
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
      AND COALESCE(l.map_index, -1) = COALESCE(b.map_index, -1)
      AND l.attempt = b.attempt
      AND l.claim_epoch = b.claim_epoch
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
      -- THE GATED ROOT FAILURE: a flow whose sibling was cooperatively marked
      -- stays running until that body unwinds; the maintenance leg finalizes it
      -- then (the deferred-failure contract the fail-closed cascade shares).
      AND NOT EXISTS (
          SELECT 1 FROM settled st
          WHERE st.cooperative AND st.flow_id = f.id
      )
    -- The winner's own id, so the run-slot release below can name the runs this
    -- batch terminalized (a data-modifying CTE exposes nothing without
    -- RETURNING).
    RETURNING f.id
),
-- The runs' own seats: every root this batch terminalized owes no
-- run_reservations hold, and the releases ride this transaction. The gated
-- failure above only flips a root once no cooperatively marked sibling is still
-- running, so the cooperative-cancel barrier holds whenever this CTE matches.
__released_run_slots__SELECT id, flow_id,
       -- THE SETTLED SIBLINGS for the caller's in-transaction post-win fence.
       -- Scope each aggregate to THIS winner's flow: the caller concatenates
       -- the winners' sets, so a batch-wide aggregate repeated on every row
       -- would fence and notify the same sibling once per winning loop.
       (SELECT coalesce(array_agg(cs.id), '{}'::uuid[])
        FROM cancelled_siblings cs
        WHERE cs.flow_id = loop_row.flow_id)
           AS cancelled_sibling_ids,
       -- THE POST-COMMIT WAKE-UP TARGETS: the workers holding a sibling this
       -- statement cooperatively marked in THIS winner's flow.
       (SELECT coalesce(jsonb_agg(jsonb_build_object(
                   'id', st.id, 'locked_by_worker', st.locked_by_worker)), '[]'::jsonb)
        FROM settled st
        WHERE st.flow_id = loop_row.flow_id
          AND st.cooperative AND st.locked_by_worker IS NOT NULL)
           AS notify_targets
FROM loop_row
""".replace("__ordinary_member__", _LOOP_ORDINARY_MEMBER_SQL)
    .replace("__sibling_settle__", _LOOP_SIBLING_SETTLE_SQL)
    .replace(  # Why: the fragment is module-constant text holding only the validated
        # schema token; every value is $-bound.
        "__released_run_slots__",
        released_run_slots_cte_for_drained_graph("SELECT id FROM flow_terminal")  # noqa: S608
        + "\n",
    )
    .replace(
        "__sibling_scan__",
        _sibling_scan_sql(
            association=(
                "    JOIN LATERAL (\n"
                "        SELECT l.id\n"
                "        FROM loop_row l\n"
                "        WHERE l.flow_id = (s.metadata->>'flow_id')::uuid\n"
                "        ORDER BY l.ord\n"
                "        LIMIT 1\n"
                "    ) lr ON TRUE"
            ),
            exclusion="      AND NOT (s.id = ANY(ARRAY(SELECT id FROM loop_row)))",
        ),
    )
)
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

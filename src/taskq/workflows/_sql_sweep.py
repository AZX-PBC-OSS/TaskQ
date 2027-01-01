"""The sweep-arm statement constants: the lock-first re-derive, the sweep's fire arm, the outbox drain, the phantom-ledger reaper.

The schema identifier is the only interpolated value (validated at
WorkflowSql.build); every caller-controlled value uses ``$N`` parameter
binding. See _sql.py for the bundle and the JSONB-landmine rule.
"""

from __future__ import annotations

from taskq._sql_render import render as shared_render
from taskq.backend._sql_fragments import RECLAIM_CANCEL_LADDER_SQL, WORKFLOW_NODE_ROW_SQL
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED
from taskq.workflows._sql_status import (
    FAILURE_TERMINAL_STATUSES_SQL,
    join_parent_failed_required_predicate,
    join_parent_unresolved_predicate,
    released_run_slots_cte,
)

# The sweep's lock-first re-derive — one batched statement. The fanout
# shape beats the per-join round-trip variant on measure: 14.9 ms @ 200
# joins vs the unscoped seq-scan 83.7 ms @ 75k
# (``.measurements/runs/sweep-cost-scale-curve-*.json``). Lock first (for
# UPDATE skip locked the join-wait children), then count the UNRESOLVED
# parent-edges from the edge ledger inside the same transaction — an edge
# resolves only on a succeeded parent, or a failure terminal the edge's
# policy absorbs (``_sql_status.join_parent_unresolved_predicate``: a
# cancelled parent resolves nothing on every policy, and a failure terminal
# on a non-absorbing edge never counts toward the fire). In-flight
# decrements are skipped this pass (the healthy worker wins); committed
# decrements are visible to the count. Stale writes impossible by
# construction: there is no snapshot-derived counter write — the
# reconcile UPDATE re-evaluates `deps_pending <> unterminal` under the
# child's own row lock.
#
# Missing parents (a misnamed-child edge) never fire silently: the blocked
# arm stamps metadata.blocking_reason='orphan_parent' and the firable arm
# excludes them — the record must never look healthy while the work is wrong. The
# stamp is a LIVE-FLOW diagnosis: a flow-terminal row is flow_fenced's
# (its 'flow_dead'/'failed_parent' resolution is the truthful one, and
# the blocked stamp would destroy the 'join' sentinel that arm keys on),
# and an edge-less live row defers while another live row can still
# write its edge (a static consumer of a fork-spawned join is born that
# way — the nested fork's edge is the only thing that releases it).
REDERIVE_SWEEP_SQL = (
    """\
WITH locked AS (
    SELECT c.id, c.step_key, c.metadata->>'flow_id' AS flow_id, c.deps_pending,
           c.metadata->'reserved_parents' AS reserved_parents
    FROM {schema}.jobs c
    WHERE c.status = 'pending'
      AND c.deps_pending > 0
      AND c.metadata @> '{{"blocking_reason": "join"}}'::jsonb
      -- HELD-ROW EXCLUSIVITY (the invariant every sweep arm
      -- obeys): a held row's scheduled_at (the signal deadline) is the only
      -- live timer on it — a row scheduled into the future is invisible to
      -- this arm, whatever its counter says.
      AND c.scheduled_at <= statement_timestamp()
    ORDER BY c.id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
counts AS (
    SELECT l.id AS child_id,
           -- the flow link, for the blocked arm's two liveness legs (the
           -- terminal-flow hand-off and the reserved-consumer deferral).
           l.flow_id AS flow_id,
           count(*) FILTER (WHERE e.child_id IS NOT NULL) AS edge_count,
           count(*) FILTER (WHERE e.child_id IS NOT NULL AND p.id IS NULL) AS missing_parents,
           -- the shared unresolved-parent-edge predicate (_sql_status.py):
           -- only a succeeded parent on any policy, or a failure terminal
           -- on an absorbing edge, counts as resolved — a cancelled parent
           -- resolves nothing on every policy, and a failure terminal on a
           -- non-absorbing edge stays unresolved (the direct path's
           -- zero-guard, one spelling for both sweep statements).
           count(*) FILTER (
               WHERE e.child_id IS NOT NULL
                 AND p.id IS NOT NULL
                 AND __unresolved_parent_edge__
           ) AS unterminal,
           -- the failed-required companion: a failure terminal on a
           -- non-absorbing edge never fires the join — the heal resolves
           -- it the way the direct path's cascade would have (the crash
           -- window ate the child's tx2): the blocked_required arm stamps
           -- it, the firable arm excludes it. A collect/maybe join's
           -- failure-terminal parent is RESOLVED whichever writer settled
           -- the parent (the policy absorbs it); the count above is all it
           -- reads. 'cancelled' is NOT failed-required — a cancelled parent
           -- resolves nothing, it does not fail the parent — so the arm
           -- below owns that row instead.
           count(*) FILTER (
               WHERE e.child_id IS NOT NULL
                 AND p.id IS NOT NULL
                 AND __failed_required_parent_edge__
           ) AS failed_required,
           -- the third cell of the contract: a cancelled parent resolves
           -- nothing on ANY policy, so an edge naming one can never deliver
           -- this join's fan-in. The cancelled_parent arm below terminalizes
           -- such a row; this count is its trigger, so every other arm can
           -- stand down for it.
           count(*) FILTER (
               WHERE e.child_id IS NOT NULL
                 AND p.id IS NOT NULL
                 AND p.status = 'cancelled'
           ) AS cancelled_parents
    FROM locked l
    -- LEFT-JOIN, not INNER: a join-wait row with NO edge rows (a public
    -- path that never wrote its edges) must be ENUMERATED — the inner
    -- join made it invisible (never reconciled, never fired, never
    -- stamped blocked-with-reason): silently stranded in join-wait
    -- forever with a healthy-looking record. The edge-less row is
    -- DIAGNOSED by the blocked arm's guarded legs (the misnamed-child
    -- case, or — once nothing live is left to write the edge — the
    -- reserved-consumer case), the 'record healthy, work wrong' class
    -- rejected with a reason.
    LEFT JOIN {schema}.wf_edge e ON e.child_id = l.id
    LEFT JOIN {schema}.jobs p ON p.id = e.parent_id
    GROUP BY l.id, l.flow_id
),
-- THE UNWRITTEN RESERVATION: creation counts a fork-spawned join before
-- its edge exists and records the parent key in ``metadata.reserved_parents``.
-- Reconciling or firing while a recorded key lacks its edge would dispatch
-- before that join exists. Absent/non-array records are empty; writing the
-- edge retires the reservation without another write.
reservations AS (
    SELECT l.id AS child_id,
           EXISTS (
               SELECT 1
               FROM jsonb_array_elements_text(
                        CASE
                            WHEN jsonb_typeof(l.reserved_parents) = 'array'
                            THEN l.reserved_parents
                            ELSE '[]'::jsonb
                        END
                    ) AS reserved(step_key)
               WHERE NOT EXISTS (
                   SELECT 1
                   FROM {schema}.wf_edge re
                   JOIN {schema}.jobs rp ON rp.id = re.parent_id
                   WHERE re.child_id = l.id
                     AND rp.step_key = reserved.step_key
               )
           ) AS unwritten
    FROM locked l
),
blocked AS (
    UPDATE {schema}.jobs j
    SET metadata = jsonb_set(
            j.metadata,
            '{{blocking_reason}}',
            to_jsonb($2::text),
            true
        )
    FROM counts c
    WHERE j.id = c.child_id
      AND (
          -- The misnamed-child edge: a written edge whose parent row does
          -- not exist can never resolve, whatever else the flow is doing.
          c.missing_parents > 0
          -- The edge-less join-wait row: a wiring fault only once nothing
          -- is left that could still write its edge. A static consumer of
          -- a fork-spawned join is born exactly this shape — pending, the
          -- counter reserved, ZERO edges — while the nested fork that
          -- writes ``FORK_CONSUMER_EDGES_SQL`` has not run yet (its source
          -- join is still live in the flow). While ANY other live non-root
          -- row exists in the flow it can still fork and write that edge,
          -- so this pass DEFERS; when the candidate is the flow's only
          -- live row, nothing can release it and the stamp is truthful.
          OR (
              c.edge_count = 0
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.jobs live
                  WHERE (live.metadata->>'flow_id')::uuid = (c.flow_id)::uuid
                    AND live.id <> c.child_id
                    AND live.step_key <> '__flow__'
                    AND live.status IN ('pending', 'scheduled', 'running')
              )
          )
      )
      -- A terminal flow's resolution is the fence's, never this arm's: the
      -- flow_fenced arm below stamps 'flow_dead'/'failed_parent', and it
      -- keys on the 'join' sentinel this stamp would overwrite — stamping
      -- here first made the truthful reason unreachable for the reserved
      -- consumer of a nested join whose fork never ran (the flow died
      -- first). 'orphan_parent' is a live-flow diagnosis only.
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs f
          WHERE f.id = (c.flow_id)::uuid
            AND f.step_key = '__flow__'
            AND f.status IN {terminal}
      )
      AND NOT j.metadata @> '{{"blocking_reason": "orphan_parent"}}'::jsonb
    RETURNING j.id
),
-- the heal: the join whose parent TERMINAL-FAILED on a non-absorbing edge
-- while this join's own tx2 never ran (the crash window) — the same
-- blocked-with-reason resolution the direct path's cascade stamps, so
-- the record never shows a hanging join whatever process healed. The
-- parent that caused it is NAMED beside the reason ('failed_parent' alone
-- sends the responder hunting through the run's other nodes), which is the
-- same attribution the flow-fenced arm below carries.
blocked_required AS (
    UPDATE {schema}.jobs j
    SET metadata = j.metadata
        || jsonb_build_object(
               'blocking_reason', $3::text,
               'failed_parent', cp.parent_id,
               'failed_step', cp.step_key
           )
    FROM counts c
    LEFT JOIN LATERAL (
        SELECT p.id AS parent_id, p.step_key
        FROM {schema}.wf_edge e
        JOIN {schema}.jobs p ON p.id = e.parent_id
        WHERE e.child_id = c.child_id
          AND __failed_required_parent_edge__
        ORDER BY p.id
        LIMIT 1
    ) cp ON true
    WHERE j.id = c.child_id
      AND c.failed_required > 0
      AND c.missing_parents = 0
      AND c.edge_count > 0
      AND NOT j.metadata @> '{{"blocking_reason": "failed_parent"}}'::jsonb
    RETURNING j.id
),
-- THE UNREACHABLE JOIN: a pending join-wait row whose parent terminalized
-- 'cancelled'. A cancel resolves nothing on any policy (the shared
-- unresolved-edge predicate above), so no other arm can progress the row:
-- without this one the row rests pending with its counter reserved for the
-- life of the run — it holds the root 'live' forever (root maintenance's
-- has_live), reconstructs as 'blocked' instead of the cancel the rows
-- report, and, because uuidv7 ids are time-ordered, sits permanently at the
-- head of jobs_wf_join_fire_probe_idx until a whole batch of them starves
-- every newer join fleet-wide.
--
-- The resolution is the row's OWN terminal, not a new blocked stamp: a
-- pending row with any stamp is still live to every liveness read (root
-- maintenance, NodeView.is_blocked_row, the prune root-guard), so the run
-- could never finish. Terminalizing uses machinery every reader already
-- has — the row leaves the join-wait index at once, nests (a downstream
-- join's parent is now cancelled, so the next pass cancels it too), and the
-- deferred sibling tx2 cannot resurrect it (DECREMENT_SQL / FIRE_SQL both
-- guard ``status = 'pending'``).
--
-- Live flows only: a flow that is ALREADY terminal is the flow_fenced arm's
-- (below), whose 'flow_dead'/'failed_parent' resolution is the truthful one.
-- ``deps_pending`` records the write-time edge ledger (``c.unterminal``)
-- under this row's own lock, the reconciled arm's own rule — never a
-- snapshot-derived hand-zero. ``blocking_reason`` stays 'join' as the
-- joined-row family discriminator every fired/terminal join row carries (the
-- map-progress readers exclude the family by it); every block classification
-- gates that marker on ``status = 'pending'``, so a cancelled row is never
-- classified as waiting. ``wf_emit_reservation`` is dropped: no emit of this
-- join can ever commit, and holding the reservation would pin capacity for a
-- run that is ending.
cancelled_parent AS (
    UPDATE {schema}.jobs j
    SET status = 'cancelled'::"{schema}".job_status,
        finished_at = clock_timestamp(),
        deps_pending = c.unterminal::smallint,
        error_class = '__cancelled_parent_class__',
        metadata = (j.metadata - 'wf_emit_reservation')
            || jsonb_build_object(
                   'cancelled_parent', cp.parent_id,
                   'cancelled_step', cp.step_key
               )
    FROM counts c
    LEFT JOIN LATERAL (
        SELECT p.id AS parent_id, p.step_key
        FROM {schema}.wf_edge e
        JOIN {schema}.jobs p ON p.id = e.parent_id
        WHERE e.child_id = c.child_id
          AND p.status = 'cancelled'
        ORDER BY p.id
        LIMIT 1
    ) cp ON true
    WHERE j.id = c.child_id
      AND c.cancelled_parents > 0
      AND c.failed_required = 0
      AND c.missing_parents = 0
      AND c.edge_count > 0
      AND j.deps_pending > 0
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.wf_join_fire fire WHERE fire.join_job_id = j.id
      )
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs f
          WHERE f.id = (c.flow_id)::uuid
            AND f.step_key = '__flow__'
            AND f.status IN {terminal}
      )
    RETURNING j.id, j.error_class, j.metadata
),
-- The transition's audit row rides the same statement (a terminal write an
-- events reader cannot see never happened — the reap arm's own rule).
cancelled_parent_events AS (
    INSERT INTO {schema}.job_events (job_id, occurred_at, kind, detail)
    SELECT cp.id, clock_timestamp(), 'state_change',
           jsonb_build_object(
               'from_state', 'pending',
               'to_state', 'cancelled',
               'error_class', cp.error_class,
               'cancelled_parent', cp.metadata->>'cancelled_parent',
               'cancelled_step', cp.metadata->>'cancelled_step'
           )
    FROM cancelled_parent cp
),
-- A never-fired
-- join row whose resolution the flow's own death fenced — the fire's
-- flow-status leg refuses a terminal flow, so this row can never fire
-- again; without the stamp the sweep's recount would RECONCILE
-- its counter to 0, leaving a claimable never-fired join row on a failed
-- flow. The fence is not absorption: the resolution the direct path's
-- cascade stamps is stamped HERE — 'failed_parent' naming any parent that
-- reached a failure terminal (including a fenced collect/maybe parent),
-- 'flow_dead' when the parents terminalized without a failure and the fire
-- the flow's death fenced was the
-- join's last resort. The reconciled and
-- firable arms exclude the stamped rows (a stamped row is resolved: the
-- dead-run rescan ends here).
--
-- THE TWO SEATS, named once so the next editor of either knows the other
-- exists:
--
-- * THIS ARM serves a flow that was ALREADY terminal when the statement
--   ran. Its predicate is exactly the partial index's own
--   (jobs_wf_join_fire_probe_idx: status='pending' AND metadata @>
--   '{{"blocking_reason": "join"}}'), so it is 100% index-served and its
--   cost is flat in the join-wait population. Adding an OR of a second
--   reason here breaks that implication (A OR B does not imply A) and
--   turns the fleet's heal arm into a walk over the pending population:
--   measured 0.063 ms -> 13.17 ms per arm at 100k pending rows, and the
--   whole statement 12 ms -> 2.4 s. Never widen this predicate.
-- * WORKFLOW_ROOT_MAINTAIN_SQL's ``fenced_waiters`` serves the roots THIS
--   PASS terminalizes, covering both ``join`` rows and rows an earlier
--   pass stamped ``orphan_parent`` (root maintenance runs after this
--   statement, so the same-transaction terminal write would otherwise
--   leave that live-flow diagnosis on a dead run). It carries
--   ``FOR UPDATE OF jj SKIP LOCKED`` for the same reason every sweep seat
--   does: a contended row is skipped and healed next pass, never queued
--   behind.
--
-- The candidate selection here also takes ``FOR UPDATE OF jj SKIP LOCKED``
-- (the lock-order exemption's rule): a fence skipped under contention is
-- healed by the next pass, and the sweep never waits on a row another
-- transaction holds.
flow_fenced AS (
    UPDATE {schema}.jobs j
    SET metadata = (j.metadata - 'failed_parent' - 'failed_step')
        || jsonb_strip_nulls(jsonb_build_object(
               'blocking_reason',
               CASE WHEN cand.parent_id IS NOT NULL THEN $3::text ELSE $4::text END,
               'failed_parent',
               cand.parent_id,
               'failed_step',
               cand.step_key
           ))
    FROM (
        SELECT jj.id, fp.parent_id, fp.step_key
        FROM {schema}.jobs jj
        JOIN {schema}.jobs f
          ON f.id = (jj.metadata->>'flow_id')::uuid
        LEFT JOIN LATERAL (
            SELECT p.id AS parent_id, p.step_key
            FROM {schema}.wf_edge e
            JOIN {schema}.jobs p ON p.id = e.parent_id
            WHERE e.child_id = jj.id
              AND p.status IN __failure_terminal_statuses__
            ORDER BY p.id
            LIMIT 1
        ) fp ON true
        WHERE f.step_key = '__flow__'
          AND f.status IN {terminal}
          AND jj.status = 'pending'
          AND jj.metadata @> '{{"blocking_reason": "join"}}'::jsonb
          AND NOT EXISTS (
              SELECT 1 FROM {schema}.wf_join_fire fire WHERE fire.join_job_id = jj.id
          )
          -- One resolution per row per pass: the arms all see the same
          -- statement snapshot, so the exclusion (not the write order)
          -- keeps the double-update undefined-result class out. The
          -- blocked arm is flow-live-only (it yields a terminal flow's
          -- rows to THIS arm), so its exclusion here is a belt; the
          -- blocked_required exclusion is the load-bearing one.
          AND NOT EXISTS (SELECT 1 FROM blocked b WHERE b.id = jj.id)
          AND NOT EXISTS (SELECT 1 FROM blocked_required br WHERE br.id = jj.id)
          AND NOT EXISTS (SELECT 1 FROM cancelled_parent cp WHERE cp.id = jj.id)
        ORDER BY jj.id
        FOR UPDATE OF jj SKIP LOCKED
    ) cand
    WHERE j.id = cand.id
    RETURNING j.id
),
reconciled AS (
    UPDATE {schema}.jobs j
    SET deps_pending = c.unterminal::smallint
    FROM counts c
    JOIN reservations r ON r.child_id = c.child_id
    WHERE j.id = c.child_id
      AND c.missing_parents = 0
      AND c.failed_required = 0
      AND c.edge_count > 0
      -- Never shrink past an unwritten reservation. The edge-count guard
      -- also protects pre-record rows whose counter still carries that dep.
      AND NOT r.unwritten
      AND j.deps_pending <= c.edge_count
      AND NOT EXISTS (SELECT 1 FROM flow_fenced ff WHERE ff.id = j.id)
      AND NOT EXISTS (SELECT 1 FROM cancelled_parent cp WHERE cp.id = j.id)
      AND j.deps_pending <> c.unterminal::smallint
    RETURNING j.id
),
firable AS (
    SELECT l.id, l.flow_id, l.step_key
    FROM locked l
    JOIN counts c ON c.child_id = l.id
    JOIN reservations r ON r.child_id = l.id
    WHERE c.edge_count > 0
      AND c.missing_parents = 0
      AND c.unterminal = 0
      -- A join no parent can resolve is the cancelled_parent arm's: it is
      -- already terminal, never firable.
      AND c.cancelled_parents = 0
      -- A join whose parent terminal-failed on a non-absorbing edge is never
      -- firable: the blocked_required arm owns its resolution.
      AND c.failed_required = 0
      -- Nor is a row still holding a dep the ledger has not seen.
      AND NOT r.unwritten
      AND l.deps_pending <= c.edge_count
      -- Nor is a flow-fenced join (the flow-fenced arm owns its resolution — the
      -- fire's flow-status leg would refuse it every pass forever).
      AND NOT EXISTS (SELECT 1 FROM flow_fenced ff WHERE ff.id = l.id)
)
SELECT
    (SELECT count(*) FROM blocked) AS blocked,
    (SELECT count(*) FROM blocked_required) AS blocked_required,
    (SELECT count(*) FROM cancelled_parent) AS cancelled_parent,
    (SELECT count(*) FROM flow_fenced) AS flow_fenced,
    (SELECT count(*) FROM reconciled) AS reconciled,
    (SELECT count(*) FROM firable) AS firable
""".replace("__unresolved_parent_edge__", join_parent_unresolved_predicate("p", "e"))
    .replace("__failed_required_parent_edge__", join_parent_failed_required_predicate("p", "e"))
    .replace("__failure_terminal_statuses__", FAILURE_TERMINAL_STATUSES_SQL)
    .replace("__cancelled_parent_class__", CANCEL_ORIGIN_PARENT_CANCELLED)
)


# The sweep's fire arm: set-based (never one round trip per join — the
# crime), computing the firable set itself inside the caller's
# still-open transaction (the rederive statement's row locks are held by
# the same connection, so the re-derivation is deterministic). The fire
# row's id is minted server-side by the column default (01.00.44_03's
# `DEFAULT uuidv7()`), so the statement carries no id pool beside it:
# every inserted row gets its own time-ordered id, and a row that stops
# being firable between the rederive and this statement simply is not
# inserted (it stays firable next pass — there is no pool to run dry).
# The flow-status leg rides inside the fire statement (pin 5): a flow
# that cancelled refuses here, in the sweep's own fire statement.
SWEEP_FIRE_SQL = """\
WITH locked AS (
    SELECT c.id, c.step_key,
           -- The metadata flow link CAST HERE: the flow-status leg compares
           -- it against jobs.id (uuid) -- an uncast ->>'flow_id' (text)
           -- leaves the comparison unresolvable (uuid = text).
           (c.metadata->>'flow_id')::uuid AS flow_id,
           c.deps_pending,
           c.metadata->'reserved_parents' AS reserved_parents
    FROM {schema}.jobs c
    WHERE c.status = 'pending'
      -- NOT `deps_pending > 0`: the rederive statement (same tx, same
      -- locks) already reconciled the CACHE to the ledger's truth for the
      -- firable rows -- the fire arm identifies them by the COUNT
      -- (unterminal = 0), never by the counter (the counter-as-cache).
      -- The fire's own `j.deps_pending = 0` + the PK make this safe:
      -- a row the cache says is still waiting cannot fire (the guard),
      -- and a row already fired cannot fire twice (the UNIQUE).
      AND c.metadata @> '{{"blocking_reason": "join"}}'::jsonb
      -- HELD-ROW EXCLUSIVITY: the held row's scheduled_at
      -- (the signal deadline) is the only live timer on it.
      AND c.scheduled_at <= statement_timestamp()
    ORDER BY c.id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
),
counts AS (
    SELECT l.id AS child_id,
           count(*) FILTER (WHERE e.child_id IS NOT NULL) AS edge_count,
           count(*) FILTER (WHERE e.child_id IS NOT NULL AND p.id IS NULL) AS missing_parents,
           -- the shared unresolved-parent-edge predicate (the rederive's
           -- counts CTE, one spelling): a cancelled parent resolves
           -- nothing and a failure terminal on a non-absorbing edge stays
           -- unresolved, so neither can ever make this row firable.
           count(*) FILTER (
               WHERE e.child_id IS NOT NULL
                 AND p.id IS NOT NULL
                 AND __unresolved_parent_edge__
           ) AS unterminal,
           -- The propagation: a failure terminal on a non-absorbing edge
           -- never fires (the rederive's blocked_required arm owns that
           -- row's resolution; the fire arm excludes it from the firable
           -- set — the same guard, stated twice because both statements
           -- re-derive). 'cancelled' is not failed-required and never
           -- reconciles: the rederive terminalizes such a row, so it is out
           -- of this statement's pending window entirely.
           count(*) FILTER (
               WHERE e.child_id IS NOT NULL
                 AND p.id IS NOT NULL
                 AND __failed_required_parent_edge__
           ) AS failed_required
    FROM locked l
    -- LEFT-JOIN, not INNER (the rederive arm's hardened shape): an
    -- edge-less join-wait row is enumerated and EXCLUDED from firable
    -- (edge_count = 0) — the rederive stamps it orphan_parent.
    LEFT JOIN {schema}.wf_edge e ON e.child_id = l.id
    LEFT JOIN {schema}.jobs p ON p.id = e.parent_id
    GROUP BY l.id
),
-- THE UNWRITTEN RESERVATION: this statement re-derives the same firable set
-- from the same ledger, so it carries the rederive's reservation guard --
-- another join in the batch being firable must not fire a consumer whose
-- own fork-spawned join edge does not exist yet.
reservations AS (
    SELECT l.id AS child_id,
           EXISTS (
               SELECT 1
               FROM jsonb_array_elements_text(
                        CASE
                            WHEN jsonb_typeof(l.reserved_parents) = 'array'
                            THEN l.reserved_parents
                            ELSE '[]'::jsonb
                        END
                    ) AS reserved(step_key)
               WHERE NOT EXISTS (
                   SELECT 1
                   FROM {schema}.wf_edge re
                   JOIN {schema}.jobs rp ON rp.id = re.parent_id
                   WHERE re.child_id = l.id
                     AND rp.step_key = reserved.step_key
               )
           ) AS unwritten
    FROM locked l
),
firable AS (
    SELECT l.id, l.flow_id, l.step_key
    FROM locked l
    JOIN counts c ON c.child_id = l.id
    JOIN reservations r ON r.child_id = l.id
    WHERE c.edge_count > 0
      AND c.missing_parents = 0
      AND c.unterminal = 0
      AND c.failed_required = 0
      AND NOT r.unwritten
      AND l.deps_pending <= c.edge_count
),
wins AS (
    INSERT INTO {schema}.wf_join_fire (join_job_id, flow_id, step_key, fired_by)
    SELECT f.id, f.flow_id, f.step_key, 'sweep'
    FROM firable f
    WHERE EXISTS (
          SELECT 1 FROM {schema}.jobs fl
          WHERE fl.id = f.flow_id
            AND fl.status NOT IN {terminal}
      )
    ON CONFLICT (join_job_id) DO NOTHING
    -- The inserted row's OWN id (the column default's uuidv7()) IS the fire
    -- id; the RETURNING list cannot read the statement's source relations.
    RETURNING id AS fire_id, join_job_id, flow_id, step_key
)
SELECT w.join_job_id, w.step_key, w.flow_id, w.fire_id, j.trace_id,
       j.metadata->'consumers' AS consumers,
       -- The workflow name stamp: the flow root's metadata names the
       -- workflow whose registered definition carries the fired join's step
       -- body — the fire arm checks it against this process's definition
       -- registry, whatever process finalized. NULL when the root predates
       -- the stamp.
       root.metadata->>'workflow' AS workflow_name
FROM wins w
JOIN {schema}.jobs j ON j.id = w.join_job_id
JOIN {schema}.jobs root ON root.id = w.flow_id
""".replace("__unresolved_parent_edge__", join_parent_unresolved_predicate("p", "e")).replace(
    "__failed_required_parent_edge__", join_parent_failed_required_predicate("p", "e")
)


OUTBOX_FETCH_UNDELIVERED_SQL = """\
SELECT o.id, o.join_job_id, o.flow_id, o.consumer_step_key, o.map_index, o.bindings,
       -- The run-priority stamp's resolution (the priority surface's
       -- drain leg): the flow root's stamped per-call override. Python's
       -- resolve_priority_stamp is the CONSUMER's authority (see
       -- _sweep._outbox_priority: it resolves the stamp below first, and
       -- this column is only a later fallback, behind the binding's own
       -- declaration); this SQL is a second, narrower face. The regex
       -- applied here is the shared
       -- PRIORITY_STAMP_INT_PATTERN, while the Python face parses with
       -- int() — a STRICT SUPERSET of the regex's accept set (int()
       -- also takes surrounding whitespace, underscores, and non-ASCII
       -- digits). So this CASE can resolve nothing where Python resolves
       -- a value; the bounds are the shared SMALLINT_MIN/MAX. Unparseable
       -- or out-of-smallint-domain → the COALESCEd column default (0 —
       -- the unset case binds the column default's own value, the
       -- pre-fix byte-identical row). The escalation is an interactive
       -- run's most latency-sensitive follow-up: its consumer row
       -- materializes at the RUN's priority, never the default.
       COALESCE(
           CASE
             WHEN root.metadata->>'wf_priority' ~ '{priority_stamp_int_pattern}'
                  AND (root.metadata->>'wf_priority')::int
                      BETWEEN {smallint_min} AND {smallint_max}
             THEN (root.metadata->>'wf_priority')::int
           END,
           0
       ) AS priority,
        root.metadata->>'wf_priority' AS run_priority
FROM {schema}.wf_outbox o
-- The deliverable-set boundary: the consumer insert below inner-joins the
-- run root, so an intent with no root can materialize no consumer. An
-- inner join here keeps such intents out of the ORDER BY o.id LIMIT $1
-- head, where they would otherwise occupy every pass and starve healthy
-- intents behind them. Rootless intents are surfaced separately by
-- OUTBOX_FETCH_ROOTLESS_SQL and left undelivered; OUTBOX_RETENTION_SQL
-- deletes delivered rows only, so their evidence survives. The root
-- identity is part of the join for the same reason the fences require it:
-- a pointee that is not the run's __flow__ row resolves no body.
JOIN {schema}.jobs root ON root.id = o.flow_id AND root.step_key = '__flow__'
WHERE NOT o.delivered
ORDER BY o.id
LIMIT $1
FOR UPDATE OF o SKIP LOCKED
"""


# The drain's rootless-intent observation: an undelivered intent whose run
# root is absent can never materialize its consumer, and the flip below
# refuses to acknowledge it. The drain reports this set (a rootless intent is
# durable delivery loss, never a healthy empty pass) and leaves the rows in
# place for the operator. Ordered by id so the bounded sample is stable.
OUTBOX_FETCH_ROOTLESS_SQL = """\
SELECT o.id, o.flow_id
FROM {schema}.wf_outbox o
WHERE NOT o.delivered
  AND NOT EXISTS (
      SELECT 1 FROM {schema}.jobs root
      WHERE root.id = o.flow_id AND root.step_key = '__flow__'
  )
ORDER BY o.id
LIMIT $1
"""


# The outbox drain's consumer insert: idempotent on the consumer step key —
# the composite (idempotency_scope, idempotency_key) arbiter
# (jobs_idempotency_scope_key_uniq, 01.00.03) is the dedup authority. A crash
# between fire-commit and consumer-insert re-drains; the arbiter makes the
# retry a no-op (pin 20: the drain completes the dispatch exactly once).
# priority is the run's stamped override the drain's fetch resolved (the
# wf-priority fix — the loop escalation's consumer materializes at the
# run's priority; the fleet door's own arithmetic, mirrored in the fetch's
# SQL): resolved by OUTBOX_FETCH_UNDELIVERED_SQL, COALESCEd to the column
# default's own value (0 — the pre-fix byte-identical row).
# start_to_close is the consumer's declared deadline (the wf
# start_to_close fix): the fire's bindings carry the downstream node's
# own resolution (the join row's metadata `consumers` array, serialized
# as seconds — the jsonb wire form); the unset case binds NULL
# (pre-fix identical).
# fairness_key is the consumer row's dispatch cohort (the wf fairness
# stamp): the run's flow_id, the same birth stamp every claimable wf
# row of the run carries.
OUTBOX_DRAIN_CONSUMERS_SQL = """\
INSERT INTO {schema}.jobs
    (id, actor, queue, payload, max_attempts, retry_kind,
     parent_id, map_index, step_key, trace_id, metadata,
     idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
     retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter,
     required_worker_schema)
SELECT delivery.*, root.required_worker_schema
FROM unnest(
    $1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::smallint[],
    $6::text[], $7::uuid[], $8::bigint[], $9::text[], $10::text[],
    $11::jsonb[], $12::text[], $13::text[], $14::smallint[], $15::interval[],
    $16::text[], $17::double precision[], $18::double precision[],
    $19::text[], $20::double precision[]
) AS delivery(
    id, actor, queue, payload, max_attempts, retry_kind,
    parent_id, map_index, step_key, trace_id, metadata,
    idempotency_scope, idempotency_key, priority, start_to_close, fairness_key,
    retry_base_seconds, retry_cap_seconds, retry_backoff, retry_jitter
)
JOIN {schema}.jobs AS root
  ON root.id = (delivery.metadata->>'flow_id')::uuid
 AND root.step_key = '__flow__'
ON CONFLICT (idempotency_scope, idempotency_key)
    WHERE idempotency_key IS NOT NULL
DO NOTHING
RETURNING id
"""


OUTBOX_DRAIN_FLIP_SQL = """\
UPDATE {schema}.wf_outbox o
SET delivered = true
WHERE o.id = ANY($1::uuid[])
  AND NOT o.delivered
  -- Acknowledge only a delivery that happened: the consumer insert's root
  -- join resolved the run root. A root that vanished inside this
  -- transaction leaves the intent undelivered and out of RETURNING, so the
  -- caller reports it instead of consuming durable delivery silently.
  AND EXISTS (
      SELECT 1 FROM {schema}.jobs root
      WHERE root.id = o.flow_id AND root.step_key = '__flow__'
  )
RETURNING o.id
"""


# The body-unavailable stamp: the fire arm delivers a fired join's consumers
# even when this process's definition registry does not carry the fired row's
# workflow — at-least-once delivery is the contract — but the record must not
# look healthy while the work was wrong. Keyed single join row; the stamp rides
# the fire's own transaction (a rolled-back pass rolls it back with it).
JOIN_BODY_UNAVAILABLE_SQL = """\
UPDATE {schema}.jobs
SET metadata = jsonb_set(
        metadata,
        '{{blocking_reason}}',
        to_jsonb($2::text),
        true
    )
WHERE id = $1
  AND NOT metadata @> '{{"blocking_reason": "body_unavailable"}}'::jsonb
RETURNING id
"""


# The fenced-attempt sweep arm (the fenced-attempt arms): reap phantom 'running'
# ledger rows on terminal flows so the rows-alone reconstruction reconciles
# (a terminal flow is reconstructible from rows alone; pin 15).
PHANTOM_REAP_SQL = """\
UPDATE {schema}.wf_step_ledger l
SET status = 'fenced',
    -- A ctx.substep row (its key starts with its own job id) keeps
    -- its claim instant: the exclusion below reads the OWNING job's lease,
    -- which a substep can outlive (the duplicate refusal's orphan is still
    -- inside fn after its node failed). Its fence is provisional: the
    -- claimant's own id+instant terminal write may still land over it
    -- (LEDGER_TERMINAL_BY_ID_SQL). Every other row is re-stamped, final.
    updated_at = CASE WHEN starts_with(l.step_key, l.job_id::text)
                      THEN l.updated_at ELSE clock_timestamp() END
WHERE l.status IN ('running', 'awaited', 'crashed')
  AND EXISTS (
      SELECT 1 FROM {schema}.jobs f
      WHERE f.id = l.flow_id
        AND f.status IN {terminal}
  )
  -- THE LIVE-CLAIM EXCLUSION: a ledger row whose OWN job is a live
  -- claimed running row (its lease still holds) belongs to an attempt
  -- that is executing RIGHT NOW and will write its own terminal — the
  -- reaper must never fence it (a fenced record over a heartbeating
  -- attempt is the ledger lie: the deadline's own disposition would then
  -- refuse its truthful write). The reaper's subjects are the rows whose
  -- worker died: a lapsed lease, a non-running job, a refunded park. A
  -- substep row can be live under a non-running job; see the SET above.
  AND NOT EXISTS (
      SELECT 1 FROM {schema}.jobs j2
      WHERE j2.id = l.job_id
        AND j2.status = 'running'
        AND j2.lock_expires_at IS NOT NULL
        AND j2.lock_expires_at > clock_timestamp()
  )
RETURNING l.id, l.flow_id
"""


# ── The operator-cancelled claims' crash recovery ───────────────────────
# A held workflow node whose operator cancel has been in flight past the
# whole cancellation protocol's grace ladder: its holder is provably gone
# (the reclaim sweep's own arithmetic — ``cancel_ladder`` IS that
# statement's threshold, shared so the two owners cannot drift), so the
# node's terminal belongs to the ENGINE, not to the generic reclaim's
# job-row write. ``taskq/backend/_sweeps.py`` excludes workflow-node rows
# from its cancel leg for exactly this reason; this read hands them to
# :func:`taskq.workflows._worker_execution.terminalize_operator_cancelled_claim`,
# which settles the jobs row, the step ledger, the reservation and the
# lease in one fenced finalize — the same door the worker's cancel ladder
# and shutdown orchestration use. The batch bound is the estate's usual
# (the arm drains over passes); the population is the live fleet's
# claimed rows, bounded by its concurrency, never history.
#
# Both deadlines the reclaim sweep's cancel leg covers are covered here,
# so the hand-off is total: a lapsed lease, and a silent holder past its
# per-job heartbeat while the lease still holds.
CANCELLED_CLAIM_CANDIDATES_SQL = """\
SELECT id, locked_by_worker, attempt, claim_epoch
FROM {schema}.jobs
WHERE status = 'running'
  AND {workflow_node}
  -- THE MARK RIDES EITHER CARRIER: the column phase the cooperative
  -- writers stamp, or the metadata stamp a cancel writes beside it
  -- (the same mark every estate fence reads — the hold mint, the
  -- deadline disposition, the attempt CAS). A node marked on either
  -- carrier past the ladder is the recovery's subject; a mark on only
  -- one carrier is still a mark, not an ordinary expired claim.
  AND (cancel_phase != 0 OR metadata ? 'cancel_phase')
  AND locked_by_worker IS NOT NULL
  AND (
        lock_expires_at < {cancel_ladder}
        OR (heartbeat_timeout > interval '0'
            AND last_heartbeat_at + heartbeat_timeout < {cancel_ladder})
      )
ORDER BY id
LIMIT $3
""".replace("{cancel_ladder}", RECLAIM_CANCEL_LADDER_SQL).replace(
    "{workflow_node}", WORKFLOW_NODE_ROW_SQL
)


# ── The nodeless-root reap (the create seam's belt) ─────────────────────
# The create's atomicity makes the orphan root unrepresentable (root +
# nodes + edges + ROOT_START are one transaction); this arm is the second
# fence: any nodeless root that could ever exist — a future statement-
# order regression's debris, a hand-crafted row — is reaped 'failed' with
# the loud error class once it is past the grace. The shapes reaped: a
# root (step_key '__flow__') with zero node rows in 'pending' or
# 'running' — the maintenance derivation can never develop either (its
# rollup inner-joins the node rows: a nodeless root never derives, never
# terminalizes, never prunes — unbounded retention + a run key squatted
# forever). The grace ($1) keeps an in-flight
# create of a buggy future shape from being reaped mid-flight; the clock is
# PG's own, the batch bounded ($2, skip locked).
# The event leg rides the same statement (a terminal transition an
# events reader cannot see never happened). The reap is the defined
# verdict, not a heal: the run's key stays with the reaped run — the
# caller's re-run is a new key (the typed claim surface states the
# existing-terminal verdict loudly).
NODELESS_ROOT_REAP_SQL = """\
WITH orphans AS (
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN ('pending', 'running')
      AND f.created_at < now() - $1::interval
      AND NOT EXISTS (
          SELECT 1
          FROM {schema}.jobs n
          WHERE (n.metadata->>'flow_id')::uuid = f.id
            AND n.metadata ? 'flow_id'
            AND n.step_key <> '__flow__'
      )
    ORDER BY f.id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
), evt AS (
    INSERT INTO {schema}.job_events (job_id, occurred_at, kind, detail)
    SELECT o.id, clock_timestamp(), 'state_change',
           jsonb_build_object('from_state', 'pending', 'to_state', 'failed',
                              'error_class', 'NodelessRunReaped')
    FROM orphans o
), reaped AS (
    UPDATE {schema}.jobs f
    SET status = 'failed',
        error_class = 'NodelessRunReaped',
        error_message = 'the run root has no node rows past the reap grace — '
                         'the create did not commit atomically (the orphan '
                         'root: undevelopable by the derivation, the run key '
                         'squatted); re-run with a NEW run key',
        finished_at = clock_timestamp()
    FROM orphans o
    WHERE f.id = o.id
    RETURNING f.id
),
-- The run's own seat: a reaped root ends the run, so nothing may keep holding
-- its run_reservations seats. A nodeless root has no running node by
-- construction, so the cooperative-cancel barrier is satisfied by the shape.
__released_run_slots__-- The caller reads TWO scalars in one round trip: the true reap count (a
-- RETURNING f.id here handed the caller the FIRST reaped row's UUID, and
-- ``int(uuid)`` converts the 128-bit identity into a garbage row-count — a
-- hash fragment — straight into ``taskq.sweep.rows``'s sample) and the
-- reaped ids, so the caller can settle each run's run-level terminal hook in
-- this same transaction.
SELECT count(*)::int AS reaped,
       COALESCE(array_agg(id), '{}'::uuid[]) AS reaped_ids
FROM reaped
""".replace(
    "__released_run_slots__",
    # Why: the fragment is module-constant text holding only the validated
    # schema token; every value is $-bound.
    released_run_slots_cte("SELECT id FROM reaped") + "\n",  # noqa: S608
)

# The hold-stamp wedge (measured in the soak): a non-terminal node row
# carrying the held representation's stamp (``metadata.hold`` — the
# claimable fence ``and not metadata ? 'hold'`` excludes it from every
# claim) whose hold row is no longer 'held' is unclaimable forever — the
# SIGKILL-during-a-held-loop end state the soak measured twenty of (the
# rows sat pending, stamped, deps_pending 0, their signals delivered,
# hours unclaimed; nothing detected them and no stranded-row reason named
# them). The hold's state decides:
#
# * still 'held'  → the row is the legitimate held representation (the
#   hold is the truth — the resume re-dispatches): the arm leaves it.
# * delivered / abandoned / cancelled / absent → the stamp is a dead
#   pointer: cleared (the same clear the resume writes —
#   ``metadata - 'hold' - 'held_signal'``, the loop's budget pause
#   released with it), the row re-claims (``scheduled_at = now()``). The
#   body's re-execution owns the next named state from there: a delivered
#   hold's answer replays from the queue (the resume contract), an
#   abandoned one returns the union's Expired member at the wait site
#   (the fail-close arm the checker forces — the body that wants the
#   failure raises SignalTimeoutError itself off the member), an absent
#   one re-asks. NOTHING wedges: every path lands in a named state.
#
# Lock-first (FOR UPDATE SKIP LOCKED the stamped candidates) so a
# concurrent deliver's resume — the same clear, one tx — serializes
# against this arm: whoever lands second finds no stamp (the clear is
# idempotent, the race is free). The pending/scheduled scope is the
# wedge's own: terminal rows need no fence and running rows are the
# lease machinery's.
#
# The live-hold filter rides the CTE, ahead of the LIMIT:
# ids are time-ordered, so a batch of older standing holds taking the
# window would starve every newer dead stamp forever, and the fleet's
# dispatch fence never claims a stamped row. It is a NOT EXISTS because
# FOR UPDATE refuses the nullable side of an outer join. The LIMIT bounds
# the rows cleared; the read is one pass over the stamped jobs rows plus
# one pass over wf_signals (the anti-join's hash side, filtered
# status = 'held') — measured as a Hash Anti Join, so its cost tracks the
# signal table's population, not only the open holds.
HOLD_STAMP_RECONCILE_SQL = """\
WITH stamped AS (
    SELECT j.id, j.metadata->>'hold' AS hold_id
    FROM {schema}.jobs j
    WHERE j.metadata ? 'hold'
      AND j.metadata ? 'flow_id'
      AND j.status IN ('pending', 'scheduled')
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.wf_signals live
          WHERE live.id::text = j.metadata->>'hold'
            AND live.status = 'held'
      )
    ORDER BY j.id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE {schema}.jobs j
SET metadata = j.metadata - 'hold' - 'held_signal',
    scheduled_at = clock_timestamp(),
    budget_paused = false
FROM stamped s
LEFT JOIN {schema}.wf_signals sig ON sig.id::text = s.hold_id
WHERE j.id = s.id
  AND (sig.id IS NULL OR sig.status <> 'held')
RETURNING j.id, (j.metadata->>'flow_id') AS flow_id, (sig.id IS NULL) AS hold_absent
"""


# The delivered outbox's TTL (measured in the soak): a delivered outbox row is
# narration — the consumer rows exist (the drain's arbiter inserted them),
# wf_join_fire is the exactly-once ledger, and the soak measured the
# delivered population growing monotonically forever (5.9k at close, no
# pruner touched it). Delivered rows past
# the TTL delete, one bounded committed batch per pass; undelivered rows
# are never touched here (the drain owns them — deleting an undelivered
# row would lose the delivery it exists to make). The period is the
# sweep-family's zero-means-off sentinel (settings level): a brand-new
# deletion loop's safe misconfiguration is off.
OUTBOX_RETENTION_SQL = """\
WITH doomed AS (
    SELECT id FROM {schema}.wf_outbox
    WHERE delivered
      AND created_at <= clock_timestamp() - $2::interval
    ORDER BY id
    LIMIT $1
)
DELETE FROM {schema}.wf_outbox o USING doomed d
WHERE o.id = d.id
RETURNING o.id
"""


# The step cache's retention arm: the cross-run cache's expired
# corpses are dead weight — the lookup's freshness leg already refuses
# them (a miss, the body re-runs), and without this arm the expired
# population grows monotone-forever (the delivered-outbox arm's own
# finding class). The store's CAS re-fills an expired row on the
# re-run's success; this arm deletes what no re-run ever visits. The
# DB clock is the comparison; one bounded
# committed batch per pass.
STEP_CACHE_RETENTION_SQL = """\
WITH doomed AS (
    SELECT content_address FROM {schema}.wf_step_cache
    WHERE expires_at <= clock_timestamp()
    ORDER BY expires_at
    LIMIT $1
)
DELETE FROM {schema}.wf_step_cache o USING doomed d
WHERE o.content_address = d.content_address
RETURNING o.content_address
"""


# ── The six flow-history retention arms ──────────────────────────────────
# Six tables grow monotone-forever with no retention arm and no FK for
# the job prune to cascade: wf_edge, wf_step_ledger, wf_join_fire,
# wf_signals, wf_node_progress, wf_node_stream. The outbox/step-cache
# arms prune derived data (a deleted outbox row's narration is already
# delivered; a deleted cache row re-fills); these prune the flow history
# itself.
#
# Two passes. Selecting doomed rows out of each wf table instead — every
# row's predicate probing the jobs side twice (terminal-EXISTS + rootless
# not-exists), with wf_edge, having no clock of its own, evaluating the
# probe for every row — walks the whole table in the zero-doomed
# steady state, 2 jobs-probes per row: TimeoutError at 3M rows, the arms
# permanently stopped pruning at exactly the scale they exist for.
# Selection starts on the flows side:
#
# * The flows-side pass (every call): the terminal-aged roots are
#   selected first — a tiny jobs-side set served by jobs_finished_at_idx
#   (status, finished_at): ``step_key = '__flow__'`` (the root identity),
#   a terminal status, and
#   the root's own ``finished_at`` past the period. Each selected flow's
#   rows then delete through the table's flow_id index (the delete joins
#   the table's flow column), row-LIMITed to the batch. The floor is
#   O(terminal flows + batch) — never O(table). The node_progress arm's
#   pass carries two batch-bounded deletes in one statement (the
#   stream fold): its own table's rows and the doomed flows'
#   ``wf_node_stream`` rows — the stream channel (a dead node's ring,
#   nodes x 64 rows unbounded) has the same doomed-flow identity, its
#   rows carry the flow_id column directly, and wf_node_stream_flow_seq_idx
#   (01.00.29_01) serves the delete — two bounded deletes per pass is the
#   family's one-batch-per-pass allowance (each CTE
#   carries its own LIMIT $1; the pass's cost stays
#   O(terminal flows + 2x batch)).
# * The rootless pass (a separate, coarser-cadence statement — the
#   leader wiring runs it every Nth call): the orphan class — the row's
#   pointee is not a flow root at all (absent, or a live non-root job) —
#   cannot be found from the flows side, so its statement is
#   a PK-ordered walk that visits at most the batch (the LIMIT bounds
#   the scan, not the result)
#   and probes each visited row's pointee once. The walk advances as the
#   table's aged front drains (the flows-side pass deletes the
#   terminal-aged flows' rows ahead of it).
#
# The rootless walk needs a persisted cursor: ``ORDER BY PK LIMIT batch``
# re-visits the same first batch every pass when that batch's probes all
# answer "live root" — a 3,000-row live front, batch 1,000, five passes,
# deleted=0, the orphans beyond the front stranded forever. The watermark
# precedent (``job_events_prune_state``, 01.00.20_02): a persisted cursor
# row per arm (``wf_rootless_sweep_state``, 01.00.36_01) that the walk
# seeks strictly past — the cursor rides the last visited row (visited,
# not deleted: a live front's rows are the advance), and it advances in
# the same statement/transaction as the deletes (the watermark rule:
# never lag what is already gone, never claim what is not — a crashed
# pass rolls the cursor back with its deletes and re-walks them). When
# the walk finds NOTHING above its cursor it rewinds the cursor to the
# start (the wraparound: a row whose root died after the walk had
# passed is re-probed on the next sweep; one empty pass per full sweep,
# the batch still bounding every pass). The seek's fresh-cursor face is
# a COALESCE to the below-everything sentinel (the nil uuid / seq 0 /
# the empty channel) — not an ``or cursor is NULL`` leg, which would
# cost the walk its PK index.
#
# Age clocks, one per leg: the flows-side pass ages by
# the root's ``finished_at`` — the flow's terminalization stamp, the
# latest clock any of the flow's rows can carry (a row written before
# the flow terminalized is older than the stamp: the root's age subsumes
# the row clocks, and one selection serves all the arms). The rootless
# pass ages by the row's own clock where the table has one
# (created_at/fired_at/updated_at/emitted_at — a rootless row cannot
# ride a root's stamp); wf_edge has no timestamp column at all (checked:
# 01.00.24_02 + 01.00.25_01 — child/parent/flow_id/failure_policy), so
# its rootless class deletes on sight: the pointee's absence is the age
# proof (a committed edge's root can only be absent by deletion).
#
# The NULL-stamp leg is conservative:
# a terminal root whose ``finished_at`` was never stamped is skipped —
# never doomed. Selecting it anyway is degenerate both ways: [idle] a
# seconds-old flow's entire history deleted under a 30-day period
# because its stamp never landed (the delete eager, the period
# meaningless); [busy] the ``ORDER BY finished_at NULLS LAST`` tail puts
# the NULL-stamped roots past the LIMIT — never selected, never
# deleted, and the tripwire (keyed on deletion) never fires. So the
# delete is never eager — no history is removed that has no age — and
# the tripwire is always live: the flows-side statements observe the
# class (a ``null_observed`` count over the same jobs_finished_at_idx
# face — the NULLs sit contiguous per status; the observation is not the
# selection and cannot starve behind
# the batch), and the arm function warns, rate-limited to the leader's
# warn cadence (``wf-retention-null-finished-at``): fix the stamping bug
# or backfill the stamps — the rows stay until their stamp lands.
#
# Clock vocabulary: every comparison here is
# ``statement_timestamp()`` — the prune family's own selection-bound
# clock (stable: the bound is fixed at the statement's start; a volatile
# ``clock_timestamp()`` bound cannot be a btree index condition —
# test_index_audit.py documents the two-clock split).
# One face across all the family's statements.
#
# The per-table row sources (checked against the actual migrations —
# 01.00.24_02, 01.00.25_01, 01.00.28_01, 01.00.29_01):
#
# * wf_edge keys rows by (child_id, parent_id) with a flow_id column;
# * wf_join_fire's creation clock is ``fired_at`` (its own name for
#   created_at, default clock_timestamp());
# * wf_step_ledger / wf_signals carry ``created_at`` (wf_signals names
#   its flow column ``workflow_id``);
# * wf_node_progress carries ``updated_at`` (the upsert's latest-wins
#   stamp) and no flow column — the flow is reached through the node's
#   jobs row (metadata.flow_id), the flow-nodes expression index
#   (01.00.26_02) serving the probe;
# * wf_node_stream carries ``emitted_at``, the flow_id column directly
#   (wf_node_stream_flow_seq_idx serves both the flows-side delete and
#   the SSE run-tail read), and the seq bigserial PK — its orphan class
#   (the node gone, or the carried flow not a root) rides the folded
#   rootless pass's second batch-bounded walk.
#
# The step ledger's per-row statuses ('running'/'succeeded'/'failed'/
# 'fenced'/'awaited') need no guard here: a terminal flow's 'running'
# ledger row is the phantom class the reap arm fences first, and
# deleting it outright reconstructs the same (the row is gone, not
# lying — the flow stays reconstructible from rows alone). A terminal
# flow's held signals are exactly the abandoned-hold class — they
# delete with the flow (nothing will ever deliver them: the wait site
# is terminal).
EDGE_RETENTION_SQL = """\
WITH doomed_flows AS (
    -- The flows-side doomed selection: the terminal-aged ROOTS
    -- first — a tiny jobs-side set via jobs_finished_at_idx; LIMIT $1
    -- bounds the flow set, the same batch bounds the row deletion
    -- below. The root identity (step_key = '__flow__') is stated
    -- here, once per arm. The NULL-stamped terminal roots are NOT
    -- selected (the conservative shape: the delete never eager — a
    -- root with no age dooms nothing).
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at <= statement_timestamp() - $2::interval
    ORDER BY f.finished_at, f.id
    LIMIT $1
),
null_observed AS (
    -- Counts the NULL-stamped TERMINAL roots —
    -- NOT selected (the tripwire is the observation, and the
    -- observation cannot starve behind the batch). The NULLs sit
    -- contiguous per status on
    -- jobs_finished_at_idx: the count is an index range probe, not a
    -- scan. The arm function warns, rate-limited, when this is > 0.
    SELECT count(*) AS n
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at IS NULL
),
doomed AS (
    -- Each selected flow's rows, through the table's flow_id index
    -- (wf_edge_flow_idx, 01.00.35_01); LIMIT $1 bounds the ROWS a pass
    -- deletes (a deep flow drains over passes, never unbounded in one).
    SELECT e.child_id, e.parent_id
    FROM {schema}.wf_edge e
    JOIN doomed_flows df ON df.id = e.flow_id
    LIMIT $1
),
deleted AS (
    DELETE FROM {schema}.wf_edge o USING doomed d
    WHERE o.child_id = d.child_id
      AND o.parent_id = d.parent_id
    RETURNING o.child_id
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT n FROM null_observed) AS null_observed
"""


EDGE_ROOTLESS_RETENTION_SQL = """\
WITH cur AS (
    -- The persisted cursor (wf_rootless_sweep_state, 01.00.36_01,
    -- the job_events_prune_state precedent): the walk seeks strictly PAST
    -- the arm's last VISITED row — a live PK front's rows are visited
    -- once, answered 'live root', and the next pass starts behind them
    -- no more. FOR UPDATE serializes a concurrent pass of the same arm;
    -- the advance rides the DELETE's own transaction below.
    SELECT s.cursor_a AS cursor_a, s.cursor_b AS cursor_b
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm = 'wf_edge'
    FOR UPDATE
),
visited AS (
    -- The rootless leg's bounded walk: the
    -- PK-ordered scan visits AT MOST $1 rows (the LIMIT bounds the SCAN,
    -- not the result), each visited row's pointee probed once by PK.
    -- The SEEK past the cursor: COALESCE to the below-everything
    -- sentinel (the nil uuid) on a fresh/reset cursor — no OR leg, the
    -- PK index walk stays the plan.
    SELECT e.child_id, e.parent_id, e.flow_id
    FROM {schema}.wf_edge e
    WHERE (e.child_id, e.parent_id) > (
        COALESCE((SELECT cursor_a FROM cur),
                 '00000000-0000-0000-0000-000000000000')::uuid,
        COALESCE((SELECT cursor_b FROM cur),
                 '00000000-0000-0000-0000-000000000000')::uuid
    )
    ORDER BY e.child_id, e.parent_id
    LIMIT $1
),
doomed AS (
    -- The root identity: the pointee must be a flow root for the
    -- row to have a live owner — absent, or a live NON-root job, are
    -- one NOT-EXISTS. wf_edge has no clock of its own: the pointee's
    -- absence (or non-rootness) IS the age proof — a committed edge's
    -- flow column can only name a deleted or corrupted link — so this
    -- leg carries no age condition. A LIVE root (any status) survives;
    -- a TERMINAL root's rows are the flows-side pass's own (it deletes
    -- them by the same identity, aged).
    SELECT v.child_id, v.parent_id
    FROM visited v
    WHERE NOT EXISTS (
        SELECT 1 FROM {schema}.jobs f
        WHERE f.id = v.flow_id
          AND f.step_key = '__flow__'
    )
),
deleted AS (
    DELETE FROM {schema}.wf_edge o USING doomed d
    WHERE o.child_id = d.child_id
      AND o.parent_id = d.parent_id
    RETURNING o.child_id
),
last_visit AS (
    -- The advance's key: the last VISITED row — visited, not deleted
    -- (a live front's rows ARE the advance).
    SELECT v.child_id, v.parent_id
    FROM visited v
    ORDER BY v.child_id DESC, v.parent_id DESC
    LIMIT 1
),
advanced AS (
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, cursor_b, updated_at)
    SELECT 'wf_edge',
           (SELECT child_id::text FROM last_visit),
           (SELECT parent_id::text FROM last_visit),
           statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM visited)
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a,
            cursor_b = EXCLUDED.cursor_b,
            updated_at = EXCLUDED.updated_at
),
rewound AS (
    -- The wraparound: nothing above the cursor — the walk re-seeks from
    -- the start next pass (a row whose root died after the walk passed
    -- is re-probed; one empty pass per full sweep).
    UPDATE {schema}.wf_rootless_sweep_state s
    SET cursor_a = NULL, cursor_b = NULL, updated_at = statement_timestamp()
    WHERE s.arm = 'wf_edge'
      AND (SELECT cursor_a FROM cur) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM visited)
    RETURNING s.arm
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT count(*) FROM visited) AS visited
"""


JOIN_FIRE_RETENTION_SQL = """\
WITH doomed_flows AS (
    -- The flows-side doomed selection: see EDGE_RETENTION_SQL —
    -- the same terminal-aged ROOTS first, the same batch bounding both
    -- the flow set and the row deletion, the same NULL-stamp SKIP.
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at <= statement_timestamp() - $2::interval
    ORDER BY f.finished_at, f.id
    LIMIT $1
),
null_observed AS (
    -- The null-stamp observer: see EDGE_RETENTION_SQL.
    SELECT count(*) AS n
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at IS NULL
),
doomed AS (
    -- The selected flows' fire rows, through wf_join_fire_flow_idx
    -- (01.00.35_01), LIMITed to the batch.
    SELECT o.id
    FROM {schema}.wf_join_fire o
    JOIN doomed_flows df ON df.id = o.flow_id
    LIMIT $1
),
deleted AS (
    DELETE FROM {schema}.wf_join_fire x USING doomed d
    WHERE x.id = d.id
    RETURNING x.id
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT n FROM null_observed) AS null_observed
"""


JOIN_FIRE_ROOTLESS_RETENTION_SQL = """\
WITH cur AS (
    -- The persisted cursor (01.00.36_01): see
    -- EDGE_ROOTLESS_RETENTION_SQL.
    SELECT s.cursor_a AS cursor_a
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm = 'wf_join_fire'
    FOR UPDATE
),
visited AS (
    -- The rootless leg's bounded walk: the
    -- PK-ordered scan visits AT MOST $1 rows, one PK probe each, SEEKING
    -- strictly past the cursor (the nil-uuid sentinel on a fresh/reset
    -- cursor — no OR leg, the PK index walk stays the plan).
    SELECT o.id, o.flow_id, o.fired_at
    FROM {schema}.wf_join_fire o
    WHERE o.id > COALESCE((SELECT cursor_a FROM cur),
                          '00000000-0000-0000-0000-000000000000')::uuid
    ORDER BY o.id
    LIMIT $1
),
doomed AS (
    -- The root identity + the row's own clock (a rootless row cannot
    -- ride a root's finished_at — the row's creation clock is its age).
    SELECT v.id
    FROM visited v
    WHERE v.fired_at <= statement_timestamp() - $2::interval
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs f
          WHERE f.id = v.flow_id
            AND f.step_key = '__flow__'
      )
),
deleted AS (
    DELETE FROM {schema}.wf_join_fire o USING doomed d
    WHERE o.id = d.id
    RETURNING o.id
),
last_visit AS (
    -- max() does not exist over uuid: the last row in the walk's own
    -- order, picked by the walk's ORDER BY in reverse.
    SELECT v.id
    FROM visited v
    ORDER BY v.id DESC
    LIMIT 1
),
advanced AS (
    -- The advance: the last VISITED row — a live front's rows ARE
    -- the advance. The same transaction as the deletes above.
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, updated_at)
    SELECT 'wf_join_fire', (SELECT id::text FROM last_visit), statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM visited)
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a, updated_at = EXCLUDED.updated_at
),
rewound AS (
    -- The wraparound: see EDGE_ROOTLESS_RETENTION_SQL.
    UPDATE {schema}.wf_rootless_sweep_state s
    SET cursor_a = NULL, updated_at = statement_timestamp()
    WHERE s.arm = 'wf_join_fire'
      AND (SELECT cursor_a FROM cur) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM visited)
    RETURNING s.arm
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT count(*) FROM visited) AS visited
"""


STEP_LEDGER_RETENTION_SQL = """\
WITH doomed_flows AS (
    -- The flows-side doomed selection: see EDGE_RETENTION_SQL.
    -- The NULL-stamped terminal roots are SKIPPED (the conservative
    -- shape), observed instead.
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at <= statement_timestamp() - $2::interval
    ORDER BY f.finished_at, f.id
    LIMIT $1
),
null_observed AS (
    -- The null-stamp observer: see EDGE_RETENTION_SQL.
    SELECT count(*) AS n
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at IS NULL
),
doomed AS (
    -- The selected flows' ledger rows through the CLAIM ARBITER's
    -- leading flow_id column (flow_id, step_key, COALESCE(map_index,-1),
    -- attempt — 01.00.28_01): the narrowest flow probe the table ships
    -- (wf_step_ledger_flow_idx is NOT built — redundant write
    -- amplification on the hottest table).
    SELECT o.id
    FROM {schema}.wf_step_ledger o
    JOIN doomed_flows df ON df.id = o.flow_id
    LIMIT $1
),
deleted AS (
    DELETE FROM {schema}.wf_step_ledger x USING doomed d
    WHERE x.id = d.id
    RETURNING x.id
),
capacity_gone AS (
    -- A run's capacity record shares its run's retention lifetime and is
    -- deleted only once the run is terminal-aged with no live
    -- (pending/scheduled/running) node rows remaining, in the same retention
    -- statement that deletes the run's ledger rows.
    DELETE FROM {schema}.wf_emit_capacity c
    USING doomed_flows df
    WHERE c.flow_id = df.id
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs n
          WHERE (n.metadata->>'flow_id')::uuid = df.id
            AND n.metadata ? 'flow_id'
            AND n.step_key <> '__flow__'
            AND n.status IN ('pending', 'scheduled', 'running')
      )
    RETURNING c.flow_id
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT n FROM null_observed) AS null_observed,
       (SELECT count(*) FROM capacity_gone) AS capacity_gone
"""


STEP_LEDGER_ROOTLESS_RETENTION_SQL = """\
WITH cur AS (
    -- The persisted cursor (01.00.36_01): see
    -- EDGE_ROOTLESS_RETENTION_SQL.
    SELECT s.cursor_a AS cursor_a
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm = 'wf_step_ledger'
    FOR UPDATE
),
visited AS (
    -- The rootless leg's bounded walk: the
    -- PK-ordered scan visits AT MOST $1 rows, one PK probe each, SEEKING
    -- strictly past the cursor.
    SELECT o.id, o.flow_id, o.created_at
    FROM {schema}.wf_step_ledger o
    WHERE o.id > COALESCE((SELECT cursor_a FROM cur),
                          '00000000-0000-0000-0000-000000000000')::uuid
    ORDER BY o.id
    LIMIT $1
),
doomed AS (
    -- The root identity + the row's own clock.
    SELECT v.id
    FROM visited v
    WHERE v.created_at <= statement_timestamp() - $2::interval
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs f
          WHERE f.id = v.flow_id
            AND f.step_key = '__flow__'
      )
),
deleted AS (
    DELETE FROM {schema}.wf_step_ledger o USING doomed d
    WHERE o.id = d.id
    RETURNING o.id
),
last_visit AS (
    -- max() does not exist over uuid: the walk's own ORDER BY in
    -- reverse (see JOIN_FIRE_ROOTLESS_RETENTION_SQL).
    SELECT v.id
    FROM visited v
    ORDER BY v.id DESC
    LIMIT 1
),
advanced AS (
    -- The advance: see EDGE_ROOTLESS_RETENTION_SQL.
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, updated_at)
    SELECT 'wf_step_ledger', (SELECT id::text FROM last_visit), statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM visited)
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a, updated_at = EXCLUDED.updated_at
),
rewound AS (
    -- The wraparound: see EDGE_ROOTLESS_RETENTION_SQL.
    UPDATE {schema}.wf_rootless_sweep_state s
    SET cursor_a = NULL, updated_at = statement_timestamp()
    WHERE s.arm = 'wf_step_ledger'
      AND (SELECT cursor_a FROM cur) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM visited)
    RETURNING s.arm
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT count(*) FROM visited) AS visited
"""


SIGNALS_RETENTION_SQL = """\
WITH doomed_flows AS (
    -- The flows-side doomed selection: see EDGE_RETENTION_SQL.
    -- The NULL-stamped terminal roots are SKIPPED (the conservative
    -- shape), observed instead.
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at <= statement_timestamp() - $2::interval
    ORDER BY f.finished_at, f.id
    LIMIT $1
),
null_observed AS (
    -- The null-stamp observer: see EDGE_RETENTION_SQL.
    SELECT count(*) AS n
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at IS NULL
),
doomed AS (
    -- The selected flows' signal rows (the flow column's own name is
    -- workflow_id) through wf_signals_run_status_idx's leading flow
    -- key (01.00.28_01 — the table ships no separate flow index for
    -- exactly this reason), LIMITed to the batch.
    SELECT o.id
    FROM {schema}.wf_signals o
    JOIN doomed_flows df ON df.id = o.workflow_id
    LIMIT $1
),
deleted AS (
    DELETE FROM {schema}.wf_signals x USING doomed d
    WHERE x.id = d.id
    RETURNING x.id
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT n FROM null_observed) AS null_observed
"""


SIGNALS_ROOTLESS_RETENTION_SQL = """\
WITH cur AS (
    -- The persisted cursor (01.00.36_01): see
    -- EDGE_ROOTLESS_RETENTION_SQL.
    SELECT s.cursor_a AS cursor_a
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm = 'wf_signals'
    FOR UPDATE
),
visited AS (
    -- The rootless leg's bounded walk: the
    -- PK-ordered scan visits AT MOST $1 rows, one PK probe each, SEEKING
    -- strictly past the cursor.
    SELECT o.id, o.workflow_id, o.created_at
    FROM {schema}.wf_signals o
    WHERE o.id > COALESCE((SELECT cursor_a FROM cur),
                          '00000000-0000-0000-0000-000000000000')::uuid
    ORDER BY o.id
    LIMIT $1
),
doomed AS (
    -- The root identity + the row's own clock. A terminal
    -- flow's HELD signals (the abandoned-hold class) delete with the
    -- flow via the flows-side pass; the rootless class here is the
    -- same narration with no root left to age by.
    SELECT v.id
    FROM visited v
    WHERE v.created_at <= statement_timestamp() - $2::interval
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs f
          WHERE f.id = v.workflow_id
            AND f.step_key = '__flow__'
      )
),
deleted AS (
    DELETE FROM {schema}.wf_signals o USING doomed d
    WHERE o.id = d.id
    RETURNING o.id
),
last_visit AS (
    -- max() does not exist over uuid: the walk's own ORDER BY in
    -- reverse (see JOIN_FIRE_ROOTLESS_RETENTION_SQL).
    SELECT v.id
    FROM visited v
    ORDER BY v.id DESC
    LIMIT 1
),
advanced AS (
    -- The advance: see EDGE_ROOTLESS_RETENTION_SQL.
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, updated_at)
    SELECT 'wf_signals', (SELECT id::text FROM last_visit), statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM visited)
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a, updated_at = EXCLUDED.updated_at
),
rewound AS (
    -- The wraparound: see EDGE_ROOTLESS_RETENTION_SQL.
    UPDATE {schema}.wf_rootless_sweep_state s
    SET cursor_a = NULL, updated_at = statement_timestamp()
    WHERE s.arm = 'wf_signals'
      AND (SELECT cursor_a FROM cur) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM visited)
    RETURNING s.arm
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT count(*) FROM visited) AS visited
"""


NODE_PROGRESS_RETENTION_SQL = """\
WITH doomed_flows AS (
    -- The flows-side doomed selection: see EDGE_RETENTION_SQL.
    -- The NULL-stamped terminal roots are SKIPPED (the conservative
    -- shape), observed instead.
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at <= statement_timestamp() - $2::interval
    ORDER BY f.finished_at, f.id
    LIMIT $1
),
null_observed AS (
    -- The null-stamp observer: see EDGE_RETENTION_SQL.
    SELECT count(*) AS n
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status IN {terminal}
      AND f.finished_at IS NULL
),
doomed AS (
    -- The selected flows' NODE ids first (the flow-nodes expression
    -- index, 01.00.26_02 — the uuid-cast expression the reads must
    -- spell letter for letter, the workflow-rows-only partial the
    -- quals must imply), then each node's progress rows by the PK probe
    -- (node_id, channel), LIMITed to the batch.
    SELECT wp.node_id, wp.channel
    FROM {schema}.wf_node_progress wp
    JOIN {schema}.jobs n ON n.id = wp.node_id
    JOIN doomed_flows df ON df.id = (n.metadata->>'flow_id')::uuid
    WHERE n.step_key <> '__flow__'
      AND n.metadata ? 'flow_id'
      -- Retirement order: an unrotated stream counter waits for its ring to
      -- retire first, so a surviving ring never loses its counter (which
      -- would look like rotation/legacy remnant to the run-scoped check).
      AND NOT (
          wp.channel = '__stream__'
          AND wp.dropped = 0
          AND EXISTS (
              SELECT 1 FROM {schema}.wf_node_stream s
              WHERE s.node_id = wp.node_id
          )
      )
    LIMIT $1
),
deleted AS (
    DELETE FROM {schema}.wf_node_progress x USING doomed d
    WHERE x.node_id = d.node_id
      AND x.channel = d.channel
    RETURNING x.node_id
),
stream_candidates AS MATERIALIZED (
    -- The sixth table's flows-side leg (the fold):
    -- wf_node_stream grew monotone-forever with the
    -- same five (a dead node's ring — nodes x 64 rows — never had a
    -- pruner); its doomed-flow identity is the SAME terminal-aged root
    -- set just selected, its rows carry the flow_id column DIRECTLY
    -- (the progress sibling has none), and wf_node_stream_flow_seq_idx
    -- (01.00.29_01) serves the delete. One pass, TWO batch-bounded
    -- deletes — the family's one-batch-per-pass allowance: each
    -- data-modifying CTE carries its own LIMIT $1, the
    -- pass's cost stays O(terminal flows + 2x batch). A LIVE node's ring
    -- is never touched here (its flow is not terminal-aged) — the ring
    -- trim owns the live side. Bounded BEFORE the counter probe so a
    -- front of surviving counters cannot make one pass probe every ring
    -- row in a doomed flow.
    SELECT o.seq, o.node_id
    FROM {schema}.wf_node_stream o
    JOIN doomed_flows df ON df.id = o.flow_id
    LIMIT $1
),
stream_doomed AS (
    -- A node whose ROTATED stream counter row still survives keeps its ring
    -- until that counter retires: the ring's flow_id is the only flow-scoped
    -- loss evidence for a rotated node, so the two tables must not split into
    -- an empty ring plus a surviving rotated counter (a later pass deletes the
    -- ring once the counter is gone). An unrotated counter does not hold the
    -- ring; it is held above while the ring exists, so the ring retires first.
    SELECT c.seq
    FROM stream_candidates c
    WHERE NOT EXISTS (
        SELECT 1 FROM {schema}.wf_node_progress p
        WHERE p.node_id = c.node_id
          AND p.channel = '__stream__'
          AND p.dropped > 0
    )
),
stream_deleted AS (
    DELETE FROM {schema}.wf_node_stream x USING stream_doomed d
    WHERE x.seq = d.seq
    RETURNING x.seq
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT count(*) FROM stream_deleted) AS stream_deleted,
       (SELECT n FROM null_observed) AS null_observed
"""


NODE_PROGRESS_ROOTLESS_RETENTION_SQL = """\
WITH cur AS (
    -- The persisted cursors (01.00.36_01): see
    -- EDGE_ROOTLESS_RETENTION_SQL. The fold gives this statement
    -- TWO walks and TWO arm rows: the progress walk (the composite
    -- node_id/channel cursor) and the stream walk (the seq cursor).
    -- FOR UPDATE holds both rows against a concurrent pass.
    SELECT s.arm, s.cursor_a, s.cursor_b
    FROM {schema}.wf_rootless_sweep_state s
    WHERE s.arm IN ('wf_node_progress', 'wf_node_stream')
    FOR UPDATE
),
visited AS (
    -- The progress walk: the PK-ordered scan
    -- visits AT MOST $1 rows, one probe set each, SEEKING strictly past
    -- the composite cursor (the nil-uuid / empty-channel sentinels on a
    -- fresh/reset cursor — no OR leg, the PK index walk stays the plan).
    SELECT wp.node_id, wp.channel, wp.dropped, wp.updated_at
    FROM {schema}.wf_node_progress wp
    WHERE (wp.node_id, wp.channel) > (
        COALESCE((SELECT cursor_a FROM cur WHERE arm = 'wf_node_progress'),
                 '00000000-0000-0000-0000-000000000000')::uuid,
        COALESCE((SELECT cursor_b FROM cur WHERE arm = 'wf_node_progress'), '')
    )
    ORDER BY wp.node_id, wp.channel
    LIMIT $1
),
stream_visited AS (
    -- The stream walk (the fold's second bounded walk): the seq
    -- PK-ordered scan, AT MOST $1 rows, SEEKING strictly past the seq
    -- cursor (0 = from the start).
    SELECT o.seq, o.node_id, o.flow_id, o.emitted_at
    FROM {schema}.wf_node_stream o
    WHERE o.seq > COALESCE(
        (SELECT cursor_a FROM cur WHERE arm = 'wf_node_stream'), '0'
    )::bigint
    ORDER BY o.seq
    LIMIT $1
),
doomed AS (
    -- The node's owner identity: the progress row's owner is the
    -- NODE's flow link naming a FLOW ROOT. One NOT-EXISTS, three
    -- legs: the node GONE, the node WITHOUT the flow_id stamp (a
    -- vanilla node — the unprunable class), or the pointee
    -- NOT a flow root (absent, or a live NON-root job). A node whose
    -- pointee IS a live root survives; a node whose pointee is a
    -- TERMINAL root's rows are the flows-side pass's own (aged by the
    -- root's finished_at there; the row's updated_at ages the
    -- rootless class here).
    SELECT v.node_id, v.channel
    FROM visited v
    WHERE v.updated_at <= statement_timestamp() - $2::interval
      -- Retirement order: an unrotated stream counter waits for its ring to
      -- retire first, so a surviving ring never loses its counter (which
      -- would look like rotation/legacy remnant to the run-scoped check).
      AND NOT (
          v.channel = '__stream__'
          AND v.dropped = 0
          AND EXISTS (
              SELECT 1 FROM {schema}.wf_node_stream s
              WHERE s.node_id = v.node_id
          )
      )
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.jobs n
          WHERE n.id = v.node_id
            AND n.metadata ? 'flow_id'
            AND EXISTS (
                SELECT 1 FROM {schema}.jobs f
                WHERE f.id = (n.metadata->>'flow_id')::uuid
                  AND f.step_key = '__flow__'
            )
      )
),
stream_doomed AS (
    -- The stream's orphan class (the node-join legs): the node GONE
    -- (a dead node's ring — nothing will ever trim or read it), or the
    -- CARRIED flow link naming a NON-root (absent, or a live NON-root
    -- job — the flow gone). A row whose node is live AND whose carried
    -- flow is a root (live or terminal) survives: the live side is the
    -- ring trim's, the terminal side the flows-side pass's. A node whose
    -- ROTATED stream counter row still survives keeps its ring until that
    -- counter retires: the flow_id on the ring is the only flow-scoped
    -- evidence that the node rotated, so retention must not strand the
    -- rotated counter without its ring. An unrotated counter does not hold
    -- the ring; it is held above while the ring exists, so the ring retires
    -- first.
    SELECT v.seq
    FROM stream_visited v
    WHERE v.emitted_at <= statement_timestamp() - $2::interval
      AND (
          NOT EXISTS (
              SELECT 1 FROM {schema}.jobs n WHERE n.id = v.node_id
          )
          OR NOT EXISTS (
              SELECT 1 FROM {schema}.jobs f
              WHERE f.id = v.flow_id
                AND f.step_key = '__flow__'
          )
      )
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.wf_node_progress p
          WHERE p.node_id = v.node_id
            AND p.channel = '__stream__'
            AND p.dropped > 0
      )
),
deleted AS (
    DELETE FROM {schema}.wf_node_progress o USING doomed d
    WHERE o.node_id = d.node_id
      AND o.channel = d.channel
    RETURNING o.node_id
),
stream_deleted AS (
    DELETE FROM {schema}.wf_node_stream o USING stream_doomed d
    WHERE o.seq = d.seq
    RETURNING o.seq
),
last_visit AS (
    SELECT v.node_id, v.channel
    FROM visited v
    ORDER BY v.node_id DESC, v.channel DESC
    LIMIT 1
),
stream_last_visit AS (
    SELECT max(v.seq) AS seq FROM stream_visited v
),
advanced AS (
    -- The advance (one row per walk): a live front's
    -- rows ARE the advance. The same transaction as the deletes above.
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, cursor_b, updated_at)
    SELECT 'wf_node_progress',
           (SELECT node_id::text FROM last_visit),
           (SELECT channel FROM last_visit),
           statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM visited)
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a,
            cursor_b = EXCLUDED.cursor_b,
            updated_at = EXCLUDED.updated_at
),
stream_advanced AS (
    INSERT INTO {schema}.wf_rootless_sweep_state (arm, cursor_a, updated_at)
    SELECT 'wf_node_stream', (SELECT seq::text FROM stream_last_visit), statement_timestamp()
    WHERE EXISTS (SELECT 1 FROM stream_visited)
    ON CONFLICT (arm) DO UPDATE
        SET cursor_a = EXCLUDED.cursor_a, updated_at = EXCLUDED.updated_at
),
rewound AS (
    -- The wraparound per walk: see EDGE_ROOTLESS_RETENTION_SQL.
    UPDATE {schema}.wf_rootless_sweep_state s
    SET cursor_a = NULL, cursor_b = NULL, updated_at = statement_timestamp()
    WHERE s.arm = 'wf_node_progress'
      AND (SELECT cursor_a FROM cur WHERE arm = 'wf_node_progress') IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM visited)
    RETURNING s.arm
),
stream_rewound AS (
    UPDATE {schema}.wf_rootless_sweep_state s
    SET cursor_a = NULL, updated_at = statement_timestamp()
    WHERE s.arm = 'wf_node_stream'
      AND (SELECT cursor_a FROM cur WHERE arm = 'wf_node_stream') IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM stream_visited)
    RETURNING s.arm
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       (SELECT count(*) FROM stream_deleted) AS stream_deleted,
       (SELECT count(*) FROM visited) AS visited,
       (SELECT count(*) FROM stream_visited) AS stream_visited
"""


def render_rootless_retention_sql(template: str, schema: str) -> str:
    """The ROOTLESS-leg statements' renderer (the second pass).

    The flows-side statements ride the :class:`WorkflowSql` bundle's own
    fields (the bundle renders them in ``build``); the rootless
    statements render here rather than growing the bundle, so the
    two-pass law lives entirely in this module. The substitution is the
    shared render's (the validated schema, the doubled braces
    un-doubled) — the schema identifier stays the only interpolated
    value, ``$N`` binding for everything a caller controls. The
    rootless statements carry no ``{terminal}`` token (the root
    identity is a step-key check, never a status list), so no import of
    the bundle is needed — _sql.py imports THIS module's constants, the
    reverse import would be a cycle.

    Each rootless statement is SELF-CONTAINED on its cursor (01.00.36_01,
    the persisted-cursor fix): it seeks past the arm's persisted
    ``wf_rootless_sweep_state`` row, advances that row to the last
    VISITED key, and rewinds it on the exhausted pass — all in the
    delete's own statement/transaction, the job_events_prune_state
    watermark's own law. The caller binds (batch[, retention]) and
    nothing else.
    """
    return shared_render(template, schema, collapse_braces=True)

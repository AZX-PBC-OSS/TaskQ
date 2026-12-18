"""The status-rollup statement constants: the grouped rollup (the
current jobs rows are the current-node record — no status cache to
corrupt; wf_step_ledger is claim/attempt history and replay data, never
a current-status source), the per-node
variant (the admin page's read, by run id — bounded), the fleet
wf-progress sampler (the maintenance leader's gauge read, deriving the
node-state classes IN the query — the gauge's contract is the
derivation's), the per-map
done/total (the counter's complement, computed IN the query — not a
second instrument, one fewer series to keep consistent), and the
root-maintenance derivation whose two doors (the sweep's batch window and
the eager release's single run) also carry the run_reservations release.

It is also the home of the run-membership and run-coupled-hold predicates:
the ordinary-member exclusion, the hold's shape, the cooperative-cancel
barrier, and the release CTE the statement-scoped terminalization doors
embed — one spelling each, so a door's release, the acquire's steal, the
standalone release and the reclaim sweep cannot disagree about which seats
are free.

The schema identifier is the only interpolated value (validated at
WorkflowSql.build); every caller-controlled value uses ``$N`` positional
parameter binding (the JSONB-landmine rule, _sql.py's docstring).
"""

from __future__ import annotations

from typing import Final

from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED, WF_LOOP_ESCALATION_STEP_KEY

#: The terminal-status SQL set as a literal, derived from the state machine's
#: own vocabulary so a status added there is terminal for these reads without a
#: second edit. A literal rather than the bundle's ``{terminal}`` token because
#: the predicates built here are shared by statements on BOTH render paths — the
#: bundle's (which substitutes ``{terminal}``) and the runner's plain replace
#: (which does not).
TERMINAL_STATUS_SQL: Final[str] = "(" + ",".join(f"'{s}'" for s in sorted(TERMINAL_STATUSES)) + ")"


# ── the ordinary workflow graph member ───────────────────
# A run's graph is its ordinary node rows. Two families share the run's
# ``metadata.flow_id`` link and a non-null ``step_key``, yet are NOT members
# of that graph: a post-terminal obligation leaf (``wf_after_terminal_effect``
# — the durable effect a terminal failure owes, dispatched after the run
# finishes) and the loop escalation row (``loop.escalation``, owned by the
# workflow but enqueued only after a loop's named exhaustion). Both may be
# live or failed while the ordinary graph is complete, so every read that
# derives a run-level verdict (root maintenance, gated root failure, failure
# attribution, status reconstruction, the rollup and progress rollups, the
# CLI's run list, the loop-exhaustion sibling scan) must exclude them with
# THIS predicate — one spelling, so the surfaces cannot drift about what
# belongs to a run. The ``metadata ? 'flow_id' AND step_key <> '__flow__'``
# legs stay at each site: they are what lets the planner prove
# ``jobs_wf_flow_nodes_idx`` serves the read.
def ordinary_member_predicate(alias: str) -> str:
    return (
        f"NOT ({alias}.metadata ? 'wf_after_terminal_effect')"
        f" AND {alias}.step_key <> '{WF_LOOP_ESCALATION_STEP_KEY}'"
    )


def unresolved_live_member_predicate(alias: str) -> str:
    """The row can still do work: the maintenance derivation's own liveness leg.

    ``{alias}`` is an ordinary workflow member (the caller states the
    ``flow_id`` link and the step-key legs that make the partial index
    provable). A running row is live; a pending/scheduled row is live unless it
    carries a RESOLVED block — a ``failed_parent`` / ``orphan_parent`` /
    ``flow_dead`` stamp nothing will ever pick up. The claimed-marker arm keeps
    a fired join whose retained ``join`` marker sits at ``deps_pending = 0``
    live, because that row is still claimable work.

    The result is a PARENTHESIZED group: ``AND`` binds tighter than ``OR``, so a
    caller that splices this after its own ``AND`` without grouping would silently
    drop that leg from every branch but the first.

    One spelling, so the derivation's ``has_unresolved``, the eager drain seat's
    probe and the run-level terminal hook's quiescence gate cannot disagree
    about whether a run has drained.
    """
    return (
        "("
        f"{alias}.status = 'running'\n"
        f"          OR ({alias}.status IN ('pending', 'scheduled')\n"
        f"              AND (NOT ({alias}.metadata ? 'blocking_reason')\n"
        f"                   OR ({alias}.deps_pending = 0\n"
        f"                       AND {alias}.metadata->>'blocking_reason' IN ({CLAIMABLE_MARKERS_SQL}))))"
        ")"
    )


def run_coupled_hold_shape_predicate(alias: str) -> str:
    """The shape of a durable run hold: no worker lease, no expiry.

    ``{alias}`` is a ``reservation_slots`` row. A run owes its seat exactly as
    long as its root row is live, so ``held_by_worker_id IS NULL`` with a NULL
    ``lease_expires_at`` is the definition of a run hold, not an optimisation: a
    worker-held slot belongs to the job lease machinery and is never a run's.
    """
    return f"{alias}.held_by_worker_id IS NULL\n      AND {alias}.lease_expires_at IS NULL"


def run_coupled_hold_barrier_predicate(alias: str) -> str:
    """The shape legs plus the cooperative-cancel barrier: a run-coupled hold
    that no layer may reclaim while one of its bodies can still execute.

    An operator cancel flips the root and leaves the running bodies to unwind
    under their own lease; freeing the run's seat before those bodies finish
    would let a second run into the bucket while the first is still doing work,
    which is the whole exclusion the seat exists to provide. Post-terminal
    effects and loop escalation rows run outside ``run_reservations`` by
    construction (the compiled graph refuses the overlap), so they are excluded
    exactly as the run-membership predicate excludes them.

    The read is an unlocked MVCC check: a reclaim seat must never take the dead
    holder's node row locks, or it would invert the canonical
    ``jobs -> reservation_slots`` order against every terminalization door.
    """
    return (
        run_coupled_hold_shape_predicate(alias) + "\n"
        "      AND NOT EXISTS (\n"
        "          SELECT 1 FROM {schema}.jobs n\n"
        f"          WHERE (n.metadata->>'flow_id')::uuid = {alias}.job_id\n"
        "            AND n.metadata ? 'flow_id'\n"
        "            AND n.step_key <> '__flow__'\n"
        "            AND n.status = 'running'\n"
        "            AND (n.lock_expires_at IS NULL"
        " OR n.lock_expires_at >= clock_timestamp())\n"
        f"            AND {ordinary_member_predicate('n')}\n"
        "      )"
    )


def run_coupled_dead_hold_predicate(alias: str) -> str:
    """The barrier legs plus the owning root's own liveness: the full victim
    predicate for the layers that reclaim a seat from OUTSIDE its run — the
    acquire-time steal, the standalone release and the reclaim sweep.

    The root-liveness leg is deliberately absent from
    :func:`run_coupled_hold_barrier_predicate`: a statement that terminalizes a
    root in its own WITH list cannot see its own write (one statement, one
    snapshot), so a door's release keys on the door's own terminalized set
    instead of re-reading a root row that still reads ``running`` inside that
    same statement.
    """
    return (
        run_coupled_hold_barrier_predicate(alias) + "\n"
        "      AND NOT EXISTS (\n"
        "          SELECT 1 FROM {schema}.jobs r\n"
        f"          WHERE r.id = {alias}.job_id\n"
        "            AND r.step_key = '__flow__'\n"
        f"            AND r.status NOT IN {TERMINAL_STATUS_SQL}\n"
        "      )"
    )


def _released_run_slots_cte(terminalized_flows_sql: str, victims_sql: str) -> str:
    """The release CTE pair, with the victim predicate named by the caller.

    *terminalized_flows_sql* is the door's own ``SELECT`` of the flow ids its
    statement actually terminalized, so the release set is exactly the roots
    that transitioned in this statement — never a row the door merely looked
    at. It rides the door's own round trip as data-modifying CTEs (executed
    whether or not the door's tail reads them) and therefore commits in the
    same transaction that ends the run: "the run is over" and "its exclusion
    is free" are one atomic fact, which is what keeps a cancelled or exhausted
    run from leaking its seat through a crash between the two.

    ``released_run_slots`` takes ``FOR UPDATE ... SKIP LOCKED`` in
    ``(bucket_name, slot_index)`` order — the order a multi-bucket acquire
    walks, so the two can never invert — and skips rather than queues, so a
    reclaim seat never blocks behind a peer (and cannot form a lock cycle with
    one). Every target is fenced on the row's own ``job_id``: a release from a
    dead run can never clear a seat a newer run has since acquired.

    The two write arms split on the ``draining`` value the locking read returned
    and are therefore disjoint: a row the shrunken cap no longer counts is
    DELETED, every other row is freed. Freeing a surplus row instead would make
    it reacquirable by the next run, which is how a cap creeps back up behind the
    operator's back; the door's round trip is unchanged, since the delete rides
    the same WITH list as the update.
    """
    return (
        "released_run_slots AS MATERIALIZED (\n"
        "    SELECT rs.bucket_name, rs.slot_index, rs.draining\n"
        "    FROM {schema}.reservation_slots rs\n"
        f"    WHERE rs.job_id IN ({terminalized_flows_sql})\n"
        f"      AND {victims_sql}\n"
        "    ORDER BY rs.bucket_name, rs.slot_index\n"
        "    FOR UPDATE OF rs SKIP LOCKED\n"
        "),\n"
        "released_run_slot_rows AS (\n"
        "    UPDATE {schema}.reservation_slots rs\n"
        "    SET job_id = NULL,\n"
        "        held_by_worker_id = NULL,\n"
        "        acquired_at = NULL,\n"
        "        lease_expires_at = NULL,\n"
        "        last_used_at = clock_timestamp()\n"
        "    FROM released_run_slots v\n"
        "    WHERE rs.bucket_name = v.bucket_name\n"
        "      AND rs.slot_index = v.slot_index\n"
        "      AND NOT v.draining\n"
        "),\n"
        "purged_run_slot_rows AS (\n"
        "    DELETE FROM {schema}.reservation_slots rs\n"
        "    USING released_run_slots v\n"
        "    WHERE rs.bucket_name = v.bucket_name\n"
        "      AND rs.slot_index = v.slot_index\n"
        "      AND v.draining\n"
        ")"
    )


def released_run_slots_cte(terminalized_flows_sql: str) -> str:
    """The release CTE pair for a door whose snapshot can still show a running
    body of the run it is ending: it checks the barrier
    (:func:`run_coupled_hold_barrier_predicate`).

    Used by the doors that terminalize a root over rows this statement does NOT
    drain — the maintenance derivation and the gated root failure (whose gates
    already exclude live work, so the barrier only ever defers them), and the
    orphan-root reap (whose run has no nodes at all). The operator cancel uses
    the standalone release after its node cascade instead: a dispatch claim
    committed after the root statement's snapshot must be visible to the barrier.
    """
    return _released_run_slots_cte(terminalized_flows_sql, run_coupled_hold_barrier_predicate("rs"))


def released_run_slots_cte_for_drained_graph(terminalized_flows_sql: str) -> str:
    """The release CTE pair for a door that has ALREADY proven the run's graph
    drained in its own statement, so only the hold's shape is checked.

    The loop-exhaustion doors are that shape: their sibling scan takes every
    non-terminal ordinary member under ``FOR UPDATE`` and settles it, and the
    root's terminal is withheld while any of them was still running
    (``NOT EXISTS (SELECT 1 FROM settled WHERE cooperative)``). Re-checking the
    barrier here would invert the answer, because this statement's own settle
    writes are invisible to its snapshot: a sibling it has just marked
    cooperatively still reads ``running``. The door's gate IS the barrier.
    """
    return _released_run_slots_cte(terminalized_flows_sql, run_coupled_hold_shape_predicate("rs"))


#: The ``metadata.blocking_reason`` markers that are NOT a resolution once the
#: row's join counter is zero: a fired join keeps its retained ``join`` marker
#: while its body executes, and a fired join whose workflow definition is not
#: registered in the healing process keeps the ``body_unavailable`` loudness
#: stamp. Both rows are CLAIMABLE work, so every read that has to tell a
#: resolved representation from live work reads this one set: the state
#: projection below, the run-level liveness predicates (root maintenance and
#: the gated root failure), the loop exhaust's sibling scan, and the
#: derivation's own ``is_blocked_row``.
#: A new non-blocking marker joins here, never as a fifth hand-written tuple.
CLAIMABLE_MARKERS_AT_ZERO_DEPS: Final[tuple[str, ...]] = ("join", "body_unavailable")

#: The same set as a SQL list literal (``'join', 'body_unavailable'``).
CLAIMABLE_MARKERS_SQL: Final[str] = ", ".join(
    f"'{marker}'" for marker in CLAIMABLE_MARKERS_AT_ZERO_DEPS
)


#: The failure class the derivation folds together (``failed`` / ``crashed`` /
#: ``abandoned``) — every terminal status that is neither a success nor a
#: cancel, derived from the state machine's own vocabulary like
#: :data:`TERMINAL_STATUS_SQL` so a failure-class status added there reaches
#: every predicate built on it without a second edit. A literal, not a
#: ``{...}`` token: the statements built here are shared by two render paths
#: (the bundle's token table and the runner's plain replace), and the plain
#: path substitutes only the schema.
FAILURE_TERMINAL_STATUSES_SQL: Final[str] = (
    "(" + ",".join(f"'{s}'" for s in sorted(TERMINAL_STATUSES - {"succeeded", "cancelled"})) + ")"
)

#: The statuses that count as complete-class members in the derivation's
#: terminal-complete row after the crashed/abandoned fold: every terminal
#: status except cancelled, plus the collector's skipped vocabulary.
COMPLETE_MEMBER_STATUSES_SQL: Final[str] = (
    "("
    + ",".join(f"'{s}'" for s in sorted((set(TERMINAL_STATUSES) - {"cancelled"}) | {"skipped"}))
    + ")"
)


# ── the absorption record (the flow-fenced join fix) ──────
# One predicate, and every rendering site applies its own status gate:
# ``absorbed_exists`` is the POLICY-vs-FENCE probe and is status-blind on
# the node it is handed. Its consumers:
#
# * ``absorbed_projection`` wraps it in the failure-class CASE for the
#   per-node rollup (``WORKFLOW_NODES_SQL``) and ``taskq flows list``'s
#   node projection — only failed / crashed / abandoned rows can be
#   absorbed, so a cancelled skip on a collect/maybe edge stays cancelled
#   rather than deriving through the edge as an absorbed failure;
# * ``WORKFLOW_ROOT_MAINTAIN_SQL`` (the maintenance leg) conjoins the
#   probe with the same failure-class gate at both of its sites, spelled
#   inline because ``bool_or`` / ``array_agg`` need the predicate, not a
#   projected column;
# * ``FLOW_FAILURE_SQL_TEMPLATE`` (``api/_sql_runner.py`` — the run's
#   failure face) negates the probe to find the newest non-absorbed failed
#   node;
# * ``WORKFLOW_PROGRESS_SQL`` (the fleet sampler) builds the same
#   policy-vs-fence set once in its ``absorbed`` CTE, sharing
#   ``_ABSORBING_POLICIES_SQL`` and ``_child_unfenced_predicate`` with the
#   probe, and joins it as ``a.id IS NOT NULL``.
#
# The probe itself: the edge's declared policy (collect | maybe) alone
# absorbs nothing — the record must show the absorption ran, and a child row
# that can never deliver the fan-in delivers nothing. Two legs fence such a
# row:
#
# * a PENDING join row stamped with a terminal reason ('failed_parent' — a
#   failed parent's fail-closed/fenced resolution — 'orphan_parent', or
#   'flow_dead' — the flow's own death fencing the fire);
# * a join row the sweep already CANCELED because a parent terminalized
#   cancelled (``CANCEL_ORIGIN_PARENT_CANCELLED``): the cancel resolves
#   nothing on any policy, so the fan-in never landed. The clause is scoped
#   to that origin, not to ``status = 'cancelled'`` wholesale: an
#   operator-cancelled (``WorkflowCancelled``) or cascade-cancelled
#   (``CancelledByPeerFailure``) child keeps its historical absorption
#   semantics, so already-persisted operator-cancelled runs keep deriving the
#   verdict their own root carries. ``IS NOT DISTINCT FROM`` rather than
#   ``=``: a cancelled row whose ``error_class`` is NULL (the
#   crash-during-cancel shape ``docs/guides/cancellation.md`` records) would
#   make ``NOT (TRUE AND NULL)`` evaluate to NULL in ``WHERE ... AND``,
#   falsely fencing that row out of absorption — the 3-valued trap.
#
# The EXISTS-any-absorbing-edge variant marked every mixed-policy failure
# absorbed, and the derivation could never say 'failed' for a failed-closed
# run — the envelope lied. ``{node}`` is the failed node's row alias.

#: The edge policies whose declared fan-in can absorb a failure.
_ABSORBING_POLICIES_SQL = "('collect', 'maybe')"

#: The terminal ``blocking_reason`` stamps the fence writes on a join row
#: that can never fire; such a row cannot deliver the fan-in.
_FENCED_BLOCKING_REASONS_SQL = "('failed_parent', 'orphan_parent', 'flow_dead')"


def _child_unfenced_predicate(alias: str) -> str:
    """The child row can still deliver its edge's fan-in: it is neither a
    pending row blocked with a terminal reason nor a join the sweep cancelled
    because a parent terminalized cancelled."""
    return (
        f"NOT ({alias}.status = 'pending'"
        f" AND {alias}.metadata->>'blocking_reason' IN {_FENCED_BLOCKING_REASONS_SQL})"
        f" AND NOT ({alias}.status = 'cancelled'"
        f" AND {alias}.error_class IS NOT DISTINCT FROM '{CANCEL_ORIGIN_PARENT_CANCELLED}')"
    )


def absorbed_exists(node_alias: str) -> str:
    return (
        "EXISTS (\n"
        "            SELECT 1\n"
        '            FROM "{schema}".wf_edge e\n'
        '            JOIN "{schema}".jobs j2 ON j2.id = e.child_id\n'
        f"            WHERE e.parent_id = {node_alias}.id\n"
        f"              AND e.failure_policy IN {_ABSORBING_POLICIES_SQL}\n"
        f"              AND {_child_unfenced_predicate('j2')}\n"
        "        )"
    )


# The failure-class gate every absorption projection applies. A node can be
# absorbed only when it failed (the derivation folds crashed/abandoned into
# the failed class); a cancelled or otherwise non-failed row that happens to
# parent a collect/maybe edge is NOT absorbed. One rendering of the gate for
# the per-node rollup, ``taskq flows list`` and the fleet sampler, so the
# surfaces cannot disagree about which rows are even candidates.
#
# ``absorbed`` overrides the correlated probe for the fleet sampler, which
# precomputes the same set once and passes ``a.id IS NOT NULL`` against its
# materialized CTE: PostgreSQL decorrelates the correlated form inside the
# sampler into a hashed subplan built before any row is classified (a full
# ``jobs`` + ``wf_edge`` walk — measured), while the CTE form stays
# per-relation index-driven.
def absorbed_projection(node_alias: str, *, absorbed: str | None = None) -> str:
    probe = absorbed if absorbed is not None else absorbed_exists(node_alias)
    return (
        "CASE WHEN "
        f"{node_alias}.status IN {FAILURE_TERMINAL_STATUSES_SQL}\n"
        f"            THEN {probe}\n"
        "            ELSE FALSE\n"
        "       END"
    )


# ── the join parent-edge contract (sweep + finalize accounting) ──
# When does one join parent-edge count as RESOLVED? Spelled once so the
# direct finalize path's zero-guard (_sql_finalize.py's
# _DECREMENT_ZERO_GUARD_SQL) and both sweep statements' counts CTEs
# (_sql_sweep.py's REDERIVE_SWEEP_SQL / SWEEP_FIRE_SQL) cannot drift
# apart — the drift by which the sweep kept firing joins over cancelled
# and crashed work the guard had already hardened against. ``{parent}``
# is the parent job row's alias, ``{edge}`` the wf_edge row's alias; the
# edge-existence legs (``e.child_id IS NOT NULL AND p.id IS NOT NULL``
# in the sweep, ``p2.id IS NULL`` in the guard) stay at each site.
#
# Resolved means: the parent succeeded on any policy, or terminal-failed
# on an ABSORBING edge (the fan-in landed at its finalize). Everything
# else is unresolved: a cancelled parent resolves nothing on every
# policy (engine._run_tx2's cancelled arm skips the decrement), and a
# failure terminal on a non-absorbing edge must never let the join fire
# — failing closed for any non-absorbing policy value, not just the
# literal 'fail_closed'.
#
# The failed-required companion is the blocked_required arm's trigger: a
# failure terminal on a non-absorbing edge blocks the join with
# 'failed_parent'. It excludes 'cancelled' (a cancelled parent resolves
# nothing, it does not fail the parent) and non-terminal statuses (a
# mid-ladder retry must never trip blocked_required).
#
# A cancelled parent therefore leaves ONE cell no stamp resolves: the
# sweep's ``cancelled_parent`` arm owns it and terminalizes the join row
# itself (status 'cancelled', error_class 'CancelledByCancelledParent', the
# parent named on the record) — a pending row here would hold its run live
# forever and sit at the head of every join-wait batch. The row keeps
# ``blocking_reason='join'`` as the joined-row family discriminator (the
# map-progress readers exclude the family by it), which is why every block
# classification gates that marker on ``status = 'pending'``.
#
# BOTH return a parenthesized group: AND binds tighter than OR in SQL, so
# an unparenthesized OR-chain spliced after a site's own ``AND`` legs would
# silently drop them from every leg but the first. The group makes each
# predicate self-contained — a caller ANDs or ORs it without re-grouping.


def join_parent_unresolved_predicate(parent_alias: str, edge_alias: str) -> str:
    """The unresolved join parent-edge predicate (see the section comment)."""
    return (
        "(\n"
        f"                 {parent_alias}.status NOT IN {TERMINAL_STATUS_SQL}\n"
        f"                 OR {parent_alias}.status = 'cancelled'\n"
        "                 OR (\n"
        f"                     {parent_alias}.status <> 'succeeded'\n"
        f"                     AND {edge_alias}.failure_policy NOT IN {_ABSORBING_POLICIES_SQL}\n"
        "                 )\n"
        "             )"
    )


def join_parent_failed_required_predicate(parent_alias: str, edge_alias: str) -> str:
    """The failed-required join parent-edge predicate (see the section comment)."""
    return (
        "(\n"
        f"                 {parent_alias}.status IN {FAILURE_TERMINAL_STATUSES_SQL}\n"
        f"                 AND {edge_alias}.failure_policy NOT IN {_ABSORBING_POLICIES_SQL}\n"
        "             )"
    )


# The workflow-level grouped rollup: one grouped read per status read —
# the admin page's status panel and the wf-progress gauge share the same
# read (the query-count pin). The flow root row itself (step_key='__flow__')
# is the run's linearization point, read beside the nodes (its status is
# the reported status the always-on status-truth assertion reconstructs against),
# never counted among them — the WHERE names that (the root's own status
# is not a node's status, and counting it manufactured a phantom one).
# The two exact clauses (step_key <> '__flow__' + the flow link present)
# are what let the planner prove the partial index (01.00.26_02 — the
# uuid-cast expression, the workflow-rows-only partial) serves this read
# at the fleet shape: without them the read was a Seq Scan of the whole
# jobs table per status read.
WORKFLOW_ROLLUP_SQL = (
    """\
SELECT j.status, count(*) AS count
FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
  AND j.metadata ? 'flow_id'
  AND j.step_key <> '__flow__'
  AND """
    + ordinary_member_predicate("j")
    + """
GROUP BY j.status
"""
)


# The per-node variant (the admin page's read, bounded by the run's own
# node count): the node's identity rides the row too (step_key +
# map_index — the display's named view reads them), the derived view
# fields ride the row — the join
# counter (join-wait), the blocked-with-reason stamp, the hold shape (the
# future scheduled_at + the unresolved signal), the absorption record
# (the edge ledger's declared policy for this node's failure + the
# absorbing join's failures array — the derivation reads the record, never
# a heuristic), and the parent link (the map-child mark's input — the
# admin run view collapses a row parented at another run node into its
# source's hexagon; static nodes are parented at NULL).
#
# The 3am columns at the source: the row
# also carries started_at (the running face's age source), the
# failed_parent stamp (metadata.failed_parent — the dead parent's id,
# named on the record by the failed-parent cascade), the sweep-cancelled
# join's own attribution (metadata.cancelled_parent / cancelled_step), and
# the lease face's columns
# (lock_expires_at + last_heartbeat_at — the reclaim-requires-a-leader
# marker's derivation input). Every status surface reads this query; the
# columns at the source are one read — no CLI-side supplement fetch
# (two reads where one suffices).
# The absorption record is absorbed_projection's failure-class gate around
# absorbed_exists — the edge's declaration alone absorbs nothing (the
# envelope never lies). Project it only for the failure class: the predicate
# is status-blind on the node, and a cancelled skip on a collect/maybe edge
# is cancelled, never an absorbed failure.
WORKFLOW_NODES_SQL = (
    """\
SELECT j.id, j.step_key, j.map_index, j.status, j.deps_pending, j.parent_id,
       j.metadata->>'blocking_reason' AS blocking_reason,
       j.metadata->'wf_route' AS wf_route,
       j.metadata->'wf_skip' AS wf_skip,
       j.metadata->'wf_exit' AS wf_exit,
       j.metadata->'wf_loop_outcome' AS wf_loop_outcome,
       j.attempt, j.max_attempts,
       j.started_at,
       -- THE DEFERRAL FACES (the run page's "why is this step sitting
       -- here" answer — the snoozed step's own columns): the next fire
       -- time (the disposition's reschedule), the row's deferral counter,
       -- and the deferral stamp (the signal + the budget face + the
       -- disposition's own post-attempt ordinal — the discriminator the
       -- label renders from).
       j.scheduled_at, j.snooze_count,
       j.metadata->'wf_deferral' AS deferral,
       -- THE DEADLINE FACE (the wf start_to_close bound): the row's own
       -- declared bound — the node panel's "the bound where declared +
       -- the deadline's reality for a RUNNING node" line (the claim's
       -- started_at is already read; the label derives from the pair).
       j.start_to_close,
       -- THE CLOCK ARBITER (the single-arbiter doctrine — the label
       -- reads the DATABASE's clock, ``running_for_ms``'s own law): the
       -- deadline's remaining computed HERE against clock_timestamp() —
       -- started_at is DATABASE-written, so measuring it against the
       -- app's clock skews the span by the app-to-database offset (a
       -- DB two minutes ahead read as "expired 120s ago" on a step that
       -- just started: the label contradicting its own row). Positive =
       -- the time left; negative = the expiry's age; NULL when the
       -- reality's face doesn't render (a non-running row, no bound, no
       -- claim instant — the bound-alone face).
       CASE WHEN j.status = 'running' AND j.started_at IS NOT NULL
                 AND j.start_to_close IS NOT NULL
            THEN extract(epoch from (j.started_at + j.start_to_close) - clock_timestamp())
            ELSE NULL END AS deadline_remaining_s,
       j.metadata->>'failed_parent' AS failed_parent,
       -- the dead parent's STEP KEY beside its id (the cancelled_parent /
       -- cancelled_step pair's sibling): `taskq flows retry` takes a step
       -- key, so the line names the one it can act on.
       j.metadata->>'failed_step' AS failed_step,
       -- THE SWEEP-CANCELLED JOIN'S ATTRIBUTION (the same 3am column family as
       -- failed_parent): the parent the sweep found cancelled when it
       -- terminalized this join (metadata.cancelled_parent /
       -- cancelled_step, stamped beside error_class
       -- 'CancelledByCancelledParent'). The why-stuck face names it where the
       -- operator stands — never a hand-walk of wf_edge.
       j.metadata->>'cancelled_parent' AS cancelled_parent,
       j.metadata->>'cancelled_step' AS cancelled_step,
       -- THE BARRIER FACE: whether this row sits behind (or is) a chain
       -- barrier, which barriers a downstream row waits on, and — on the
       -- barrier row itself — the source and chain it drains. The create
       -- stamps 'wf_post_barrier' downstream, 'wf_barrier_source' +
       -- 'wf_barrier_steps' on the barrier; the CLI's flow_dead remedy reads
       -- them to decide which shipped retry can actually re-arm the barrier,
       -- so it never offers an unrelated sibling and never claims a remedy
       -- for a source retry cannot re-open.
       (j.metadata ? 'wf_post_barrier' OR j.metadata ? 'wf_barrier_source')
           AS post_barrier,
       CASE WHEN jsonb_typeof(j.metadata->'wf_post_barrier') = 'array'
            THEN ARRAY(SELECT jsonb_array_elements_text(j.metadata->'wf_post_barrier'))
            ELSE '{}'::text[] END AS post_barrier_keys,
       j.metadata->>'wf_barrier_source' AS barrier_source,
       CASE WHEN jsonb_typeof(j.metadata->'wf_barrier_steps') = 'array'
            THEN ARRAY(SELECT jsonb_array_elements_text(j.metadata->'wf_barrier_steps'))
            ELSE '{}'::text[] END AS barrier_step_keys,
       j.lock_expires_at, j.last_heartbeat_at,
       j.code_version,
       """
    + absorbed_projection("j")
    + """ AS absorbed,
       j.metadata->>'error' AS error_jsonb,
       j.error_class, j.error_message
FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
  AND j.metadata ? 'flow_id'
  AND j.step_key <> '__flow__'
  AND """
    + ordinary_member_predicate("j")
    + """
ORDER BY j.id
"""
)


# The fleet wf-progress sampler: per (declared workflow, DERIVED node
# state) node counts — one grouped read for ``taskq.wf_progress_nodes_total``
# and its ``TaskQWorkflowBlockedStuck`` alert. The gauge's documented
# contract (docs/guides/observability.md) is the derivation's node-state
# classes, NOT the raw ``job_status`` enum: the enum has no 'blocked' and
# no 'complete' member (01.00.00_01), so a raw projection left
# ``state="blocked"`` emit-able by nothing and the alert permanently dead.
# The classification below is ``NodeView.is_blocked_row`` /
# ``derive_workflow_status`` (``_status.py``) applied per ROW — this gauge
# counts individual nodes, so the derivation's run-level
# ``cancel_in_flight`` reads the node's own ``cancel_phase`` rather than
# the root's ``cancel_requested_at``.
#
# THE PLAN IS PART OF THE CONTRACT (measured, not asserted). Every
# relation is index-served: the ``nodes`` pass rides
# ``jobs_wf_flow_nodes_idx`` (01.00.26_02 — the uuid-cast expression, the
# workflow-rows-only partial, which this WHERE names exactly) exactly
# ONCE; ``failed_nodes`` is derived from that materialized projection (no
# second walk of the node index). The root population rides
# ``jobs_wf_root_retention_idx`` (the root-only partial, 01.00.43_01 — one
# row per run), the absorption candidate scan rides ``wf_edge_parent_idx``
# ONCE (driven by the failed ids as an array, so the edge ledger is
# probed, never walked), and each candidate's fence check rides
# ``jobs_pkey`` over the parent's aggregated child ids (``LIMIT 1`` stops
# at the first absorbing edge). Measured with EXPLAIN (ANALYZE, BUFFERS) at
# 140,050 jobs / 40,050 workflow nodes / 10,000 failed-class rows:
# zero Seq Scan on ``jobs`` and zero Seq Scan on ``wf_edge``; one scan of
# ``jobs_wf_flow_nodes_idx`` and one of ``wf_edge_parent_idx``; total cost
# ~1.1e4, p50 ~56 ms and ~15.7k shared buffer hits on the development host
# (warm cache) — equal-or-better than the prior two-scan CTE form on the
# same host (~1.5e4, ~58 ms, ~28k hits). Below ``jit_above_cost`` so
# nothing is JIT-amplified. The same access paths hold at a 110,000-edge
# shape (one bitmap index probe of ``wf_edge_parent_idx``, ~174 ms, still
# zero Seq Scan on ``wf_edge``).
# The correlated form (``absorbed_exists`` inline in the CASE) is NOT
# used here: PostgreSQL decorrelates it into a hashed subplan built
# before any row is classified — a full ``Seq Scan`` of ``jobs`` (130k
# rows at that shape) plus ``wf_edge``, cost ~1.2e6, ~451-600 ms. The
# branch guard was inert in this statement, whatever it buys the
# per-node read. Precomputing the same predicate into ``absorbed``
# keeps the gate literal (only failed/crashed/abandoned rows are
# probed) and the plan linear in the node population.
#
# Held detection is the in-row ``metadata ? 'hold'`` JSONB check — the
# dispatch fence itself (``_dispatch_sql``), so no ``wf_signals`` join.
# The ``nodes`` projection carries only the scalar columns the
# classification reads (never the raw JSONB blob). The ``_other_``
# collapse stays in the sampler (it knows the registered names); the read
# groups by the run's own stamped name, registered or not.
# The fallback is ``n.status::text``, not ``'pending'``: every current enum
# member is classified explicitly, so a future one surfaces loudly instead
# of silently folding into the queue bucket.
WORKFLOW_PROGRESS_SQL = (
    (
        """\
WITH nodes AS MATERIALIZED (
    SELECT n.id, n.status, n.deps_pending, n.cancel_phase,
           (n.metadata ? 'hold') AS held,
           n.metadata->>'blocking_reason' AS blocking_reason,
           (n.metadata->>'flow_id')::uuid AS flow_id
    FROM "{schema}".jobs n
    WHERE n.metadata ? 'flow_id'
      AND n.step_key IS NOT NULL AND n.step_key <> '__flow__'
      AND """
        + ordinary_member_predicate("n")
        + """
),
roots AS MATERIALIZED (
    SELECT r.id, r.metadata->>'workflow' AS workflow
    FROM "{schema}".jobs r
    WHERE r.step_key = '__flow__'
),
failed_nodes AS MATERIALIZED (
    SELECT id FROM nodes WHERE status IN __failure_terminal_statuses__
),
failed_ids AS MATERIALIZED (
    SELECT array_agg(id) AS ids FROM failed_nodes
),
edge_parents AS MATERIALIZED (
    SELECT e.parent_id AS id, array_agg(e.child_id) AS child_ids
    FROM failed_ids fi
    CROSS JOIN LATERAL (
        SELECT e.parent_id, e.child_id
        FROM "{schema}".wf_edge e
        WHERE e.parent_id = ANY(fi.ids)
          AND e.failure_policy IN """
        + _ABSORBING_POLICIES_SQL
        + """
    ) e
    GROUP BY e.parent_id
),
absorbed AS MATERIALIZED (
    SELECT DISTINCT ep.id
    FROM edge_parents ep
    JOIN LATERAL (
        SELECT 1 AS hit
        FROM "{schema}".jobs j2
        WHERE j2.id = ANY(ep.child_ids)
          AND """
        + _child_unfenced_predicate("j2")
        + """
        LIMIT 1
    ) hit ON TRUE
)
SELECT COALESCE(rt.workflow, '_other_') AS workflow,
       CASE
           WHEN n.status = 'running' THEN 'running'
           WHEN n.status IN ('pending', 'scheduled') AND n.cancel_phase > 0
               THEN 'running'
           WHEN """
        + absorbed_projection("n", absorbed="a.id IS NOT NULL")
        + """
               THEN 'complete'
           WHEN n.status IN __failure_terminal_statuses__ THEN 'failed'
           WHEN n.status = 'succeeded' THEN 'complete'
           WHEN n.status = 'cancelled' THEN 'cancelled'
           WHEN n.status = 'pending' AND (
                   n.deps_pending > 0
                   OR n.held
                   OR (n.blocking_reason IS NOT NULL
                       AND n.blocking_reason NOT IN (__CLAIMABLE_MARKERS__))
               ) THEN 'blocked'
           WHEN n.status IN ('pending', 'scheduled') THEN 'pending'
           ELSE n.status::text
       END AS state,
       count(*) AS count
FROM nodes n
JOIN roots rt ON rt.id = n.flow_id
LEFT JOIN absorbed a ON a.id = n.id
GROUP BY 1, 2
"""
    )
    .replace("__CLAIMABLE_MARKERS__", CLAIMABLE_MARKERS_SQL)
    .replace("__failure_terminal_statuses__", FAILURE_TERMINAL_STATUSES_SQL)
)


# The per-map done/total (the counter's complement — "417/1000 · 3
# retrying · 580 blocked" from one read, computed in the query, never a
# second instrument).
#
# extension (the aggregation's map line): the same grouped
# read LEFT JOINed to the STATE channel — the children's emitted progress
# (avg pct, the freshest update) rides the same read, computed in the
# query, never a second instrument and never a per-child series (the
# fence: per-child progress lives in the rows this read serves on demand,
# never in a metric label). A child that never emitted reads NULL avg_pct
# — the LEFT JOIN keeps the counts complete without it.
WORKFLOW_MAP_PROGRESS_SQL = """\
SELECT c.step_key,
       count(*) AS total,
       count(*) FILTER (WHERE c.status IN {terminal}) AS done,
       count(*) FILTER (WHERE c.status = 'running') AS running,
       count(*) FILTER (WHERE c.status = 'pending' AND c.deps_pending > 0) AS blocked,
       count(*) FILTER (WHERE c.status = 'failed') AS failed,
       round(avg(p.pct))::int AS avg_pct,
       max(p.updated_at) AS freshest
FROM {schema}.jobs c
LEFT JOIN {schema}.wf_node_progress p ON p.node_id = c.id AND p.channel = 'progress'
WHERE c.parent_id = $1::uuid
GROUP BY c.step_key
"""


# The per-source variant (the admin run-explorer's collapse feed — the
# dead map-collapse's fix, Q1d): the same done/total aggregate, grouped
# by the children's true parent — the map-source node the fork/emit
# parented every child at (the fork/emit INSERT binds the source's job
# id, never the run root; the root's own id matches NOTHING). The fan-in
# JOIN row is not a counted child: it is born parented at the source
# too, but it is a node (the joined-row family's blocking_reason marker
# carries on its metadata) — counting it read the hexagon 3/4 for a
# 3-item map. The admin view passes the run's node IDS and gets one row
# per source node: the hexagon collapse renders per source, and the
# root's counter is the sum across sources (assembled in _wf_rows). One
# bound statement (any($1)), computed in the query — never a per-source
# round trip (the fan-out tx band's shape), never a second instrument
# (the single-source read above keeps its own signature: it answers one
# source's id, this one many).
WORKFLOW_MAP_PROGRESS_SOURCES_SQL = """\
SELECT p.id AS source_id,
       p.step_key AS source_key,
       count(*) AS total,
       count(*) FILTER (WHERE c.status IN {terminal}) AS done
FROM {schema}.jobs c
JOIN {schema}.jobs p ON p.id = c.parent_id
WHERE c.parent_id = ANY($1::uuid[])
  AND c.metadata->>'blocking_reason' IS NULL
GROUP BY p.id, p.step_key
"""


# Re-derive each flow root's terminal status from its node rows: a
# non-absorbed failed node marks the root 'failed' (healing crash windows
# in the failure cascade); all nodes terminal-succeeded/absorbed marks the
# root 'succeeded'. Bounded via FOR UPDATE SKIP LOCKED (LIMIT $2): SKIP LOCKED
# defers contended roots held by drain/cascade transactions rather than
# forming a lock cycle, and the per-root node scan uses jobs_wf_flow_nodes_idx.
# The rows
# are truth, the root row is a cache: the maintenance leg derives the root's
# terminal state from the node rows — the same reconstruction the debug view
# uses — and finalizes the root in the same tx when the derivation is terminal
# and the root row isn't. The precedence is the derivation's, applied in order:
# a non-absorbed failure finalizes the root 'failed' even while
# resolved-blocked rows rest on the run — the failed row outranks the blocked
# row. The wedge this guards: the crash-window fail_closed run whose
# blocked_required heal stamps the join — the stamped join row is
# terminalizable by nothing (nothing dispatches it, nothing fires it), so a
# gate that required every row terminal before the case ran would leave the
# root wedged 'running' forever (unbounded retention — the pruner's liveness
# guard holds every row — and the dead run re-scanned every sweep pass). The
# finalize names its terminal state and the reason: error_class carries the
# maintenance stamp — 'UnabsorbedNodeFailure' for a failure verdict, the
# sweep's graph origin when a swept join is why the run stopped.
_ROOT_MAINTAIN_ROOTS_BATCH: Final[str] = """\
roots AS (
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.step_key = '__flow__'
      AND f.status = 'running'
    ORDER BY f.id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)"""

#: The same window for ONE run the caller already named — the eager release's
#: own root. ``SKIP LOCKED``: a root a peer's transaction holds is left to that
#: transaction (or the next terminalization) rather than blocking the node that
#: just finished.
_ROOT_MAINTAIN_ROOTS_ONE: Final[str] = """\
roots AS (
    SELECT f.id
    FROM {schema}.jobs f
    WHERE f.id = $1::uuid
      AND f.step_key = '__flow__'
      AND f.status = 'running'
    FOR UPDATE SKIP LOCKED
)"""


def _root_maintain_sql(roots_cte: str) -> str:
    """The root-maintenance derivation for one roots window.

    Two callers, one body: the sweep's bounded batch (``LIMIT $1`` roots a
    pass), and the eager release's single named run. The two must never drift —
    a root finalized by the eager leg and one finalized by the sweep are the
    same verdict from the same rows, with the same audit event, the same
    waiter fence and the same run-slot release.

    ``released_run_slots`` rides this statement (see
    :func:`released_run_slots_cte`), so every root this pass terminalizes frees
    its run's seats in the same transaction.
    """
    return (
        (
            "WITH "
            + roots_cte
            + """,
per_flow AS (
    SELECT r.id AS flow_id,
           -- THE ABSORPTION RECORD (the same absorbed_exists POLICY-vs-
           -- FENCE predicate the per-node rollup serves — the derivation
           -- and the root finalize can never drift): a failed node whose
           -- failure the flow's fence never delivered is NOT absorbed.
           bool_or(
               n.status IN __failure_terminal_statuses__
               AND NOT """
            + absorbed_exists("n")
            + """
           ) AS has_failed,
           -- THE CAUSAL CHILD (F11): the ACTUAL current non-root node that
           -- made has_failed true — the same failed/crashed/abandoned AND
           -- NOT-absorbed rows the failure predicate reads, deterministically
           -- ordered (the freshest finish, then the id) — never the latest
           -- failed LEDGER attempt (an old failed attempt whose job later
           -- succeeded, or a crashed/abandoned terminal with no failed
           -- ledger row, named the wrong child). The non-drainage fence's
           -- causal record comes directly from the node rows.
           (array_agg(n.id ORDER BY n.finished_at DESC NULLS LAST, n.id DESC)
               FILTER (WHERE n.status IN __failure_terminal_statuses__
                       AND NOT """
            + absorbed_exists("n")
            + """))[1] AS failure_cause_id,
           -- THE FAILED ARM'S LIVENESS (derived against the state machine's
           -- totality table): live UNRESOLVED work holds
           -- a failing run — a RUNNING row (the reclaim arms' ONLY
           -- input) and a pending/scheduled row that is claimable or
           -- unresolved. A genuine blocked representation is resolved; the
           -- retained ``join`` / ``body_unavailable`` markers at deps=0 are
           -- not blocks (the fired join is still claimable), so they hold
           -- the root too. THE TERMINAL-CRASH CLASS IS GONE
           -- FROM THIS PREDICATE: crashed/abandoned have ZERO outbound
           -- transitions (statemachine.VALID_TRANSITIONS), no sweep arm
           -- ever reclaims them (the reclaim's input is 'running' — its
           -- crashed branch wrote the row BECAUSE the budget was
           -- exhausted), so they are TERMINALS, never liveness — the old
           -- 'running/crashed/abandoned' spelling was the crashed-
           -- terminal wedge: a {succeeded, crashed} run's corpse root
           -- stayed 'running' forever (the att_t20 evidence roots).
           -- THE 149-STRANDED-CHAINS WEDGE this fixes: a no-fan-in
           -- streaming batch's FIRST chain failure must not finalize the
           -- root while the other chains are pending — the dispatch
           -- fence (workflow children of a terminal flow are
           -- unclaimable) would strand them forever. Excluding genuinely blocked
           -- rows is required: a resolved failed-parent join is
           -- terminalizable by nothing and must not hold the run, or the
           -- original wedge returns.
           bool_or(n.status = 'running'
                   OR (n.status IN ('pending', 'scheduled')
                       AND (NOT (n.metadata ? 'blocking_reason')
                            OR (n.deps_pending = 0
                                AND n.metadata->>'blocking_reason'
                                    IN (__CLAIMABLE_MARKERS__)))))
               AS has_unresolved,
           bool_or(n.status = 'cancelled') AS has_cancelled,
           -- THE SWEPT-CANCEL ORIGIN: whether this run holds a row the sweep
           -- terminalized because a cancelled parent left its join
           -- unreachable (the ``cancelled_parent`` arm's own error_class).
           -- The root's verdict carries it below, so a graph-stopped run
           -- never reads as a reasonless operator cancel. ``IS NOT DISTINCT
           -- FROM`` is the NULL-safe spelling the child-unfenced predicate
           -- uses for the same contract (a bare ``=`` would make a NULL
           -- error_class clause NULL), and it keeps this bool strictly
           -- two-valued — the stamp gates below compare it directly, so a
           -- NULL (an all-NULL ``bool_or``) would silently never fire.
           bool_or(n.status = 'cancelled'
                   AND n.error_class IS NOT DISTINCT FROM '__cancelled_parent_class__')
               AS has_swept_cancelled,
           -- EVERY non-terminal row is a live run: pending rows (join-wait,
           -- held, blocked-with-reason — the blocked representations
           -- derive 'blocked', a LIVE state) and scheduled rows derive
           -- 'pending'/'blocked' — never a terminal verdict. THE
           -- TERMINAL-CRASH CLASS IS GONE (the zombie audit's same
           -- re-derivation): crashed/abandoned are terminal statuses —
           -- has_live counting them held the corpse root's finalize
           -- forever (the wedge's second seat).
           bool_or(n.status IN ('pending', 'running', 'scheduled'))
               AS has_live
    FROM roots r
    JOIN {schema}.jobs n
      ON (n.metadata->>'flow_id')::uuid = r.id
     AND n.metadata ? 'flow_id'
     AND n.step_key <> '__flow__'
     AND """
            + ordinary_member_predicate("n")
            + """
    GROUP BY r.id
),
maintained AS (
    UPDATE {schema}.jobs f
    SET status = CASE
            WHEN pf.has_failed THEN 'failed'
            WHEN pf.has_cancelled THEN 'cancelled'
            ELSE 'succeeded'
        END::"{schema}".job_status,
        finished_at = clock_timestamp(),
        -- THE VERDICT'S CAUSE, stamped with the verdict. This window is
        -- running roots only, and every shipped writer that carries a marker
        -- (the operator cancel, the gated failure flip) terminalizes the root
        -- in the same statement — so there is no pre-existing marker to
        -- preserve here, and a stale class left on a running root must not
        -- survive into a mismatched verdict.
        error_class = CASE
            WHEN pf.has_failed THEN 'UnabsorbedNodeFailure'
            WHEN pf.has_swept_cancelled THEN '__cancelled_parent_class__'
        END,
        -- the run's cause as the read face reports it
        -- (``WorkflowRunCancelledError(reason)``, the admin run view): named
        -- only for the sweep's cancel, the one cancelled verdict with a cause
        -- to tell. A failure's own cause is the node's record.
        error_message = CASE
            WHEN NOT pf.has_failed AND pf.has_swept_cancelled
            THEN 'the sweep terminalized this run cancelled: a parent terminalized '
                 'cancelled, so one of its joins could never fire '
                 '(__cancelled_parent_class__)'
        END
    FROM per_flow pf
    WHERE f.id = pf.flow_id
      AND (
          -- THE FAILED ROOT (precedence row 2): the non-absorbed failure
          -- finalizes the root only when NO live UNRESOLVED work rests
          -- on the run (pending/scheduled chain rows hold it;
          -- resolved-blocked stamps do not — the wedge's fix).
          -- Row 1 outranks it: live unresolved work keeps the run live.
          (pf.has_failed AND NOT COALESCE(pf.has_unresolved, false))
          -- THE COMPLETED/CANCELLED ROOT: every row terminal (rows 4-5).
          OR NOT COALESCE(pf.has_live, true)
      )
    RETURNING f.id, f.status::text AS to_state,
          f.error_class,
          CASE WHEN pf.has_failed THEN 1 ELSE 0 END AS failed_root,
          pf.failure_cause_id
),
-- THE TERMINAL WAITERS' FENCE (the second seat of the flow-fenced fix):
-- the roots THIS pass terminalizes can still hold pending join-wait rows —
-- a never-fired ``<source>.join`` (``blocking_reason='join'``), or a
-- consumer an EARLIER pass stamped ``orphan_parent`` while its root was
-- still running (the bounded roots batch, or a root held by a concurrent
-- transaction, deferred that root past the stamp pass). Both are
-- live-flow records on a run that is now dead: the fire's flow-status leg
-- refuses a terminal flow forever, so the truthful resolution is the
-- fence's — ``failed_parent`` naming a failed parent when one exists,
-- ``flow_dead`` otherwise.
--
-- The candidate join rides jobs_wf_flow_nodes_idx (01.00.26_02 — the
-- uuid-cast expression + the workflow-rows-only partial): ``maintained``
-- is bounded by $1, and each maintained root probes its own node rows, so
-- the arm is O(the pass's terminalized roots' nodes), never a jobs walk.
-- ``FOR UPDATE OF jj SKIP LOCKED`` is the seat's lock-order rule: a
-- contended waiter is skipped, never queued behind while the pass holds its
-- maintained roots and join rows. A row stamped in THIS pass cannot be
-- skipped — the ``blocked`` arm's own UPDATE holds its lock in this
-- transaction — so the skip only defers a waiter an unrelated transaction
-- already holds; a ``join`` row is then healed by the next pass's rederive
-- fence (this statement is the terminalizing-pass half only).
--
-- The ``join`` rows of flows that were ALREADY terminal when the pass
-- began are REDERIVE_SWEEP_SQL's ``flow_fenced`` arm, whose predicate is
-- exactly jobs_wf_join_fire_probe_idx's partial — keep that arm pure so
-- it stays index-served. This CTE is the terminalizing-pass half only.
fenced_candidates AS (
    SELECT jj.id
    FROM maintained m
    JOIN {schema}.jobs jj
      ON (jj.metadata->>'flow_id')::uuid = m.id
     AND jj.metadata ? 'flow_id'
     AND jj.step_key <> '__flow__'
    WHERE jj.status = 'pending'
      AND (
          jj.metadata @> '{{"blocking_reason": "join"}}'::jsonb
          OR jj.metadata @> '{{"blocking_reason": "orphan_parent"}}'::jsonb
      )
      AND NOT EXISTS (
          SELECT 1 FROM {schema}.wf_join_fire fire WHERE fire.join_job_id = jj.id
      )
    ORDER BY jj.id
    FOR UPDATE OF jj SKIP LOCKED
),
fenced_waiters AS (
    UPDATE {schema}.jobs j
    SET metadata = (j.metadata - 'failed_parent' - 'failed_step')
        || jsonb_strip_nulls(jsonb_build_object(
            'blocking_reason',
            CASE WHEN fp.parent_id IS NOT NULL THEN 'failed_parent' ELSE 'flow_dead' END,
            'failed_parent', fp.parent_id,
            'failed_step', fp.step_key
        ))
    FROM fenced_candidates fc
    LEFT JOIN LATERAL (
        SELECT p.id AS parent_id, p.step_key
        FROM {schema}.wf_edge e
        JOIN {schema}.jobs p ON p.id = e.parent_id
        WHERE e.child_id = fc.id
          AND p.status IN __failure_terminal_statuses__
        ORDER BY p.id
        LIMIT 1
    ) fp ON true
    WHERE j.id = fc.id
    RETURNING j.id
),
-- THE AUDIT ROW RIDES THE DERIVATION (the deploy matrix's audit fix):
-- the root's terminal is a mutation like any other — the events reader
-- gets the state_change that names it (the shared tier invariant reads
-- a terminal row's OWN event here; a derived write is not exempt).
evt AS (
    INSERT INTO {schema}.job_events
    (job_id, occurred_at, kind, detail)
    SELECT m.id, clock_timestamp(), 'state_change',
           jsonb_strip_nulls(
               jsonb_build_object('from_state', 'running',
                                  'to_state', m.to_state,
                                  'reason', 'workflow-maintained',
                                  'error_class', m.error_class)
           )
    FROM maintained m
),
-- Non-drainage fence: when maintenance terminal-fails a root while an exact
-- parked source still holds un-emitted work (including a first-page park with
-- no committed cursor), fence every such parked source in the same transaction.
not_draining AS (
    SELECT {schema}.fence_not_draining_parked(maintained.id, maintained.failure_cause_id) AS fenced
    FROM maintained
    WHERE maintained.failed_root = 1
),
__released_run_slots__SELECT (SELECT count(*)::int FROM maintained) AS roots_updated,
       -- The roots this pass terminalized, so the caller can settle each run's
       -- run-level terminal hook inside the same transaction that ended it.
       (SELECT COALESCE(array_agg(id), '{}'::uuid[]) FROM maintained) AS maintained_flow_ids,
       COALESCE((SELECT sum(fenced)::int FROM not_draining), 0) AS not_draining_fenced,
       (SELECT count(*)::int FROM fenced_waiters) AS flow_fenced
"""
        )
        .replace(
            "__released_run_slots__",
            released_run_slots_cte("SELECT id FROM maintained") + "\n",
        )
        .replace("__CLAIMABLE_MARKERS__", CLAIMABLE_MARKERS_SQL)
        .replace("__failure_terminal_statuses__", FAILURE_TERMINAL_STATUSES_SQL)
        .replace("__cancelled_parent_class__", CANCEL_ORIGIN_PARENT_CANCELLED)
    )


#: The batch door: the sweep's bounded roots window.
WORKFLOW_ROOT_MAINTAIN_SQL: Final[str] = _root_maintain_sql(_ROOT_MAINTAIN_ROOTS_BATCH)

#: The single-run door: the eager release names its own root, so the run whose
#: last live node just finished is finalized (and its seats freed) now rather
#: than at the next sweep tick — the whole point of the eager layer.
WORKFLOW_ROOT_MAINTAIN_ONE_SQL: Final[str] = _root_maintain_sql(_ROOT_MAINTAIN_ROOTS_ONE)

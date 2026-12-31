"""Shared SQL constants and statement fragments, importable everywhere.

This module carries the single-source pieces of the shipped SQL that more
than one module reads: the deadline-failure message texts, the terminal-write
fence predicate, the lease-clear SET trio, the progress-merge SET pair, the
attempt-refund expression, and the pre-rendered
non-consuming deferral floor. The pre-rendered statement bundle
(``taskq.backend._sql_templates``) interpolates them; the in-memory twins in
``taskq.testing`` read the same constants so the two backends cannot drift.

The module is deliberately import-only: no backend implementation, no
driver, no runtime dependencies beyond ``taskq.constants``. The testing
package's driver-free surface (pinned by
``tests/test_memory_jobs_fixture.py::test_testing_surface_imports_without_heavy_dependencies``)
imports these constants at module level, so nothing here may reach
``asyncpg`` or any other database package, even transitively.
"""

from collections.abc import Mapping
from typing import Final

from taskq.constants import MIN_DEFERRAL_INTERVAL, WF_LOOP_ESCALATION_STEP_KEY

__all__ = [
    "ADMIN_SNOOZE_EVENT_REASON",
    "ASSIGNMENT_ROUTED_UNPINNED_PREDICATE_SQL",
    "ATTEMPT_REFUND_SQL",
    "CALLER_EMIT_HOLD_ROW_SQL",
    "CURSOR_EXEMPT_OVERRIDE_PREDICATE_SQL",
    "DEADLINE_EXCEEDED_MESSAGE",
    "DEADLINE_RETRY_EXCEEDED_MESSAGE",
    "EFFECTIVE_ROUTING_QUEUE_SQL",
    "JOB_FENCE_BOUND_SQL",
    "JOB_FENCE_SQL",
    "LEASE_CLEAR_SQL",
    "MIN_DEFERRAL_INTERVAL_SQL",
    "PROGRESS_MERGE_SQL",
    "RECLAIM_CANCEL_LADDER_SQL",
    "ROW_ROUTED_PREDICATE_SQL",
    "ROW_ROUTED_QUEUE_SQL",
    "WORKFLOW_CANCEL_EXCLUDED_ROW_SQL",
    "WORKFLOW_NODE_ROW_SQL",
    "WORKFLOW_RETRY_EXCLUDED_ROW_SQL",
    "assignment_routed_unpinned_predicate_sql",
    "claim_cursor_exempt_row",
    "cursor_exempt_override_predicate_sql",
    "cursor_exempt_override_row",
    "double_braces",
    "effective_routing_queue",
    "effective_routing_queue_sql",
    "emit_park_marker_core",
    "emit_park_predicate",
    "emit_park_predicate_qualified",
    "queue_cap_slot_counts_sql",
    "row_routed_predicate_sql",
    "row_routed_queue_sql",
    "workflow_cancel_excluded_row",
    "workflow_node_row_sql",
    "workflow_retry_excluded_row",
]

#: The ``job_events.detail.reason`` stamp an operator deferral carries, so a
#: lifecycle reader can tell a human's "come back later" apart from an actor's
#: own ``Snooze`` and from the platform's deferrals. Read by the PostgreSQL
#: statement and the in-memory twin alike, so the two backends write the same
#: label.
ADMIN_SNOOZE_EVENT_REASON: Final[str] = "admin_snooze"


def workflow_node_row_sql(alias: str = "") -> str:
    """Render the workflow-node predicate for one ``jobs`` alias.

    The unqualified form is :data:`WORKFLOW_NODE_ROW_SQL`; queries whose
    recursive CTEs carry the jobs columns alongside a ``jobs`` relation use
    the alias-qualified form so the predicate cannot bind to the wrong scope.
    """
    q = f"{alias}." if alias else ""
    return f"({q}metadata ? 'flow_id' AND {q}step_key IS NOT NULL AND {q}step_key <> '__flow__')"


#: A workflow NODE, not merely a row whose free-form metadata mentions a flow.
#: Vanilla jobs may carry a user ``flow_id``/fairness cohort with NULL
#: ``step_key``; those rows remain the generic writers' responsibility (a
#: cancel, a snooze, a retry, an interruption, a reclaim). The workflow
#: recovery arm, the generic reclaim owner's exclusion, and the generic
#: deferral/release/retry arms' cancel fences splice this same predicate so
#: none of them can strand or double-own that public vanilla shape. Lives
#: here, in the driver-free
#: fragment module, because both ``backend/_sweeps.py`` and
#: ``backend/_sql_templates.py`` consume it and the sweep implementation must
#: not become a template dependency.
WORKFLOW_NODE_ROW_SQL: Final[str] = workflow_node_row_sql()

#: The caller-owned emit's internal hold mark, recognised only on the
#: canonical workflow-node shape. Vanilla job metadata is caller-owned: a
#: coincidental key must neither be stripped by a heartbeat nor defer the
#: generic reclaim. Unqualified for the same single-row-scope consumers as
#: WORKFLOW_NODE_ROW_SQL.
CALLER_EMIT_HOLD_ROW_SQL: Final[str] = (
    f"({WORKFLOW_NODE_ROW_SQL} AND metadata ? 'wf_caller_emit_hold')"
)

#: The ownership partition: TRUE exactly for the rows a generic cancel must
#: not touch — the ``__flow__`` root and every workflow graph node that is
#: not an independent ``wf_after_terminal_effect`` leaf. Those rows belong to
#: the workflow cancel door (``cancel_workflow_run``). Cancelling a graph node
#: here terminalises its job row while the run's ``wf_step_ledger`` claim and
#: dependents still expect it to settle, and stamping ``cancel_phase`` on a
#: node or root leaves a request no workflow cancel controller reads.
#: ``wf_after_terminal_effect`` rows are durable leaf obligations outside the
#: graph, so they stay generically cancellable, and a vanilla job carrying a
#: coincidental ``metadata.flow_id`` (``step_key`` NULL) stays generic too —
#: the same vanilla shape ``WORKFLOW_NODE_ROW_SQL`` protects.
#:
#: The ``step_key IS NOT NULL`` guard is required, not stylistic: ``step_key``
#: is NULL on every vanilla row, so ``step_key = '__flow__' OR (...)``
#: evaluates to UNKNOWN for them and ``NOT`` of UNKNOWN is UNKNOWN, which a
#: WHERE clause rejects — that spelling excludes the whole vanilla estate from
#: every cancel. With the guard every row evaluates TRUE or FALSE
#: (``jobs.metadata`` is NOT NULL), so ``NOT`` of this fragment is decidable.
#:
#: Unqualified: every consumer splices it where ``jobs`` is the only relation
#: in scope exposing ``metadata``/``step_key``. A consumer that joins another
#: relation carrying those columns (the single-job cancel's ``prev`` CTE)
#: projects this as a boolean from its own single-relation subquery instead of
#: splicing it into the outer join.
WORKFLOW_CANCEL_EXCLUDED_ROW_SQL: Final[str] = (
    "(step_key IS NOT NULL"
    " AND (step_key = '__flow__'"
    f" OR ({WORKFLOW_NODE_ROW_SQL}"
    " AND NOT metadata ? 'wf_after_terminal_effect')))"
)

#: The ownership partition for a generic RETRY: every row the cancel
#: partition reserves for the workflow door, EXCEPT the loop escalation row.
#:
#: Re-pending a workflow graph node or a ``__flow__`` root is the corruption
#: the workflow retry door exists to prevent: it skips the root ``FOR UPDATE``
#: serialization, the descendant/barrier closure reopen, the ``failed_parent``
#: stamp clear, the prior-epoch settlement, and the ``run_epoch`` advance, so
#: the row comes back pending while the run it belongs to still considers it
#: settled (or the dispatch root-existence fence refuses it forever).
#:
#: The loop escalation row is the deliberate carve-out, and the reason is the
#: dispatch fence: ``_dispatch_sql``'s root-existence leg admits an escalation
#: row under a TERMINAL run, so re-pending it is not the pending-node-under-a-
#: dead-root wedge, and ``retry_workflow_node`` treats it as a non-ordinary
#: member (its own work, not the run's). ``wf_after_terminal_effect`` leaves
#: are outside the cancel partition for the same reason and stay retryable
#: here, as does a vanilla row whose metadata happens to carry ``flow_id``.
#:
#: Derived from :data:`WORKFLOW_CANCEL_EXCLUDED_ROW_SQL` rather than re-spelt,
#: so the retry partition can only ever be a subset of the cancel partition.
#: ``IS DISTINCT FROM`` (not ``<>``) keeps the fragment two-valued on a NULL
#: ``step_key``; the cancel fragment already made every row decidable, so the
#: conjunction needs no second ``step_key IS NOT NULL`` guard.
WORKFLOW_RETRY_EXCLUDED_ROW_SQL: Final[str] = (
    f"({WORKFLOW_CANCEL_EXCLUDED_ROW_SQL}"
    f" AND step_key IS DISTINCT FROM '{WF_LOOP_ESCALATION_STEP_KEY}')"
)

#: The cancellation protocol's grace-ladder threshold: the instant before
#: which a cancelling row's deadline must have passed before crash recovery
#: pre-empts the live cancellation (see ``_SWEEP_1_BODY``'s comment block).
#: ``$1``/``$2`` are the caller's cancel_grace / cleanup_grace intervals.
#: The workflow estate's own cancelled-claim arm binds the same two
#: parameters in the same positions and splices this same text, so the two
#: recovery owners can never disagree about when a cancel is abandoned, and
#: the running-lease-expired gauge splices it a third time so a cancelling
#: row stays out of the zombie count exactly while the ladder still owns it.
#:
#: Lives here rather than in ``backend/_sweeps.py`` because its consumers
#: span the workflow and worker packages too: a fragment defined beside one
#: sweep implementation makes that implementation a template dependency for
#: every other package that reads it.
RECLAIM_CANCEL_LADDER_SQL: Final[str] = (
    "statement_timestamp() - $1::interval - $2::interval - interval '60 seconds'"
)

# The non-consuming deferral floor, pre-rendered for the two arms that
# carry it (mark_snoozed's snoozed arm and mark_retry_after's
# consume_budget=False snoozed arm). Derived from the constant so the
# SQL and the in-memory twin read one value and cannot drift.
MIN_DEFERRAL_INTERVAL_SQL: Final[str] = (
    f"interval '{MIN_DEFERRAL_INTERVAL.total_seconds()} seconds'"
)

# The non-consuming release's attempt refund, one fragment shared by every
# release arm that hands back an attempt the actor did not finish on its
# own terms and did not start: mark_snoozed's 'snoozed'/'unavailable' arm,
# mark_retry_after_consume_false's snoozed arm, and the shutdown drain's
# hand-back (worker/shutdown.py imports this constant). Dispatch stamps
# ``attempt = j.attempt + 1`` at claim (backend/_dispatch_sql.py); a
# release that executed nothing returns the increment, floored at 0. The
# refund revisits an attempt number, which is collision-safe: a
# non-terminal release writes no job_attempts row, so the PK (job_id,
# attempt) is never revisited by a writer (see the mark_snoozed comment
# block in backend/_sql_templates.py for the full argument).
#
# mark_interrupted's release arm is deliberately not a consumer: its
# attempt did start executing, so refunding the increment re-creates the
# exact attempt epoch the interrupted (zombie) handler still holds; the
# zombie's later terminal write then passes the attempt fence and lands
# on the re-dispatched attempt, and the live execution's own terminal
# write no-ops. An interruption charges the attempt it ran.
# The reference is alias-qualified (``j.``): every consumer of the
# fragment aliases its target table ``j``.
#
# None of these release arms wakes the fleet. A row they land as
# 'pending' is re-pended by UPDATE, which the INSERT-only wake trigger
# never sees, and no arm issues a pg_notify of its own: the producer's
# poll floor (WorkerSettings.notify_poll_interval with NOTIFY on,
# poll_interval without) is the wake source for a released row, the same
# trade the sweeps' UPDATE re-pends would make were they not batched
# behind their own single notify. A release is the worker giving a row
# back (a snooze, a retry-after, a shutdown interrupt), never new work,
# so a claim within the poll floor is the intended latency.
ATTEMPT_REFUND_SQL: Final[str] = "GREATEST(j.attempt - 1, 0)"

# The deadline-failure message and its mark_retry variant, one constant per
# spelling (the _ATTEMPT_MESSAGES pattern): every schedule_to_close terminal
# exit stamps the message on the row, the job_attempts row, and the
# state_change event, and the same texts are pinned verbatim by the
# differential corpus, so the templates and the in-memory twins read the two
# constants instead of hand-restating the strings. The variant exists because
# mark_retry's deadline arm names the deadline that actually fires: the
# schedule_to_close check there includes the retry delay itself, so the next
# dispatch the deadline cuts off is the next retry dispatch, not the next
# ordinary one. no value may change: the pins assert exact texts.
DEADLINE_EXCEEDED_MESSAGE: Final[str] = "schedule_to_close reached before next dispatch"
DEADLINE_RETRY_EXCEEDED_MESSAGE: Final[str] = "schedule_to_close reached before next retry dispatch"

# The terminal-write fence, one fragment per spelling (the {has_budget}
# mechanism): every worker-scoped terminal or deferral arm re-checks that the
# row is still running, still locked by this worker, and still at the
# attempt epoch the caller presents, and a fence conjunct edited in one
# statement but not its siblings is exactly the drift that lets a stale
# handler's write land (see the attempt-epoch fencing note in
# backend/_sql_templates.py's render()). Both spellings also carry the
# claim-epoch conjunct: the row's claim_epoch must equal the epoch the
# caller was dispatched under, so a write from a claim that dispatch has
# since superseded (a retry re-claimed the row) no-ops even when the
# attempt number survives the ceiling wrap. The epoch is a non-saturating
# bigint stamped only by the dispatch claim, and a NULL bind never matches
# (SQL equality against NULL is NULL, so a caller that presents no claim
# view fences itself out rather than matching every row). The aliased
# spelling is the multi-arm arbiters' (they resolve ids through the params
# CTE, which binds the caller's claim_epoch beside the attempt); the bound
# spelling is the single-row mark_succeeded / mark_failed / mark_cancelled
# UPDATEs, which bind the worker id and the two epochs directly at
# per-statement positions, so the bound fragment is a function of the
# attempt bind's placeholder number ($8 in mark_succeeded / mark_failed,
# $5 in mark_cancelled) and the epoch bind's ($9 and $6, each directly
# after its attempt). Substituted by name into the templates so the
# rendered statements stay byte-identical to the hand-maintained conjuncts;
# the in-memory twin mirrors the predicate through its own _fenced helper
# (testing/_terminal.py), the same one-predicate discipline on the Python
# side.
JOB_FENCE_SQL: Final[str] = (
    "AND j.status = 'running'\n"
    "      AND j.locked_by_worker = (SELECT worker_id FROM params)\n"
    "      AND j.attempt = (SELECT attempt FROM params)\n"
    "      AND j.claim_epoch = (SELECT claim_epoch FROM params)"
)

# The bound spelling's attempt-epoch and claim-epoch placeholders,
# substituted at the three single-row call sites ($8/$9 in mark_succeeded /
# mark_failed, $5/$6 in mark_cancelled): one fence text, per-statement bind
# positions.
JOB_FENCE_BOUND_SQL: Final[str] = (
    "id = $1 AND status = 'running' AND locked_by_worker = $2 "
    "AND attempt = ${attempt_bind} AND claim_epoch = ${epoch_bind}"
)

# The lease-clear set trio, one fragment for every arm that releases a
# row's claim (the terminal writes, the deferral arms, the interruption
# release): the row's claim dies with the transition, so the lock's three
# columns clear together. Editing one column of the trio in one statement
# but not its siblings is exactly the drift that lets a released row stay
# locked on one axis (a cleared lock_expires_at with a stale
# last_heartbeat_at misleads the stale-heartbeat readers; the reverse
# misleads the reclaim probe), so the trio travels as one fragment.
# Deliberately not a consumer: the mark_succeeded / mark_failed /
# mark_cancelled trio clears only the two lock columns and keeps
# last_heartbeat_at (the attempt that finished is the row's last heartbeat,
# the audit trail a terminal row should keep), so their 2-column shape is
# hand-maintained. The reference is
# unqualified (a set clause, no alias) with the continuation indent baked in
# at the templates' set-body depth; a trailing comma is the caller's, since
# the trio is always followed by another assignment.
LEASE_CLEAR_SQL: Final[str] = (
    "locked_by_worker = NULL,\n        lock_expires_at = NULL,\n        last_heartbeat_at = NULL"
)

# The progress-merge set pair, one fragment for every arm that folds a
# caller's progress update into the row (the terminal writes and the
# deferral arms alike: progress published before the outcome must survive
# it). ``progress_seq`` ratchets (greatest, an out-of-order publish never
# regresses the sequence) and ``progress_state`` concatenates the update
# only when one was bound (the params CTE carries it as NULL otherwise),
# the exact two-line discipline restated in the in-memory twin's
# _merge_progress helper (testing/_terminal.py). The fragment assumes the
# consuming statement defines the two binds in a ``params`` CTE (the
# multi-arm arbiters' shape); the single-row statements that bind progress
# directly ($N) hand-maintain their pair instead. Unqualified set-clause
# spelling, continuation indent baked in, trailing comma on the caller.
PROGRESS_MERGE_SQL: Final[str] = (
    "progress_seq = GREATEST(j.progress_seq, (SELECT progress_seq FROM params)),\n"
    "        progress_state = CASE WHEN (SELECT progress_state FROM params) IS NOT NULL\n"
    "                              THEN COALESCE(j.progress_state, '{}'::jsonb)"
    " || (SELECT progress_state FROM params)\n"
    "                              ELSE j.progress_state END"
)


# ── The exact-park predicate P(a) and its marker core C(a) ─────────────
#
# One ordered seven-leg list, one renderer, exactly two projections (the
# #718 correction layer's C4): the COMPLETE predicate P(a) — every park's
# identity, the status leg first — and the MARKER CORE C(a) — complete
# minus its first status leg, preserving the other six legs and their
# order. The core is a projection of the same list, never a second
# hand-written list. Python surfaces render these leaves; released
# catalog SQL (the frozen migration) necessarily inlines its own forms;
# the maintained literal parity control (tests/test_wf_park_predicate_
# parity.py) owns that unavoidable boundary.
#
# Brace encoding is a shallow rendering convention, never another
# predicate definition: the canonical output is single-brace (the true
# SQL text); consumers embedding a projection into a template that
# collapses doubled braces call :func:`double_braces` first.
_PARK_LEGS: Final[tuple[str, ...]] = (
    "{q}status = 'scheduled'",
    '{q}metadata @> \'{"blocking_reason":"backpressure"}\'::jsonb',
    '{q}metadata @> \'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::jsonb',
    '{q}metadata @> \'{"wf_emit_backpressure":{"version":1}}\'::jsonb',
    "{q}step_key IS NOT NULL",
    "{q}step_key <> '__flow__'",
    "{q}metadata ? 'flow_id'",
)


def _render_park_legs(alias: str, first: int) -> str:
    """The shared walker over the ONE leg list (``first`` = 0 for the
    complete predicate, 1 for the marker core). An empty alias renders
    the unqualified form; otherwise the alias qualifies every leg."""
    q = f"{alias}." if alias else ""
    return "\n  AND ".join(leg.replace("{q}", q) for leg in _PARK_LEGS[first:])


#: The caller-path resolution of the SAME seven legs, in the same order,
#: with every operator reference pinned to ``pg_catalog``: PostgreSQL
#: resolves unqualified OPERATORS through the connection's ``search_path``
#: exactly as it resolves unqualified functions, and the caller-owned
#: emit's admission statements run on a connection whose ``search_path``
#: the caller controls — a decoy ``@(jsonb, jsonb)`` defined in an earlier
#: schema could turn a live row into a zero-width park and over-admit
#: past the bound. The unqualified list above stays the engine/catalog
#: spelling bound by the written-literal parity control; this list is the
#: SAME design at the caller's resolution, and
#: ``tests/test_wf_park_predicate_parity.py`` owns the boundary between
#: them (the written qualified literal + the inverse-map structural
#: binding to :func:`emit_park_predicate`).
_PARK_LEGS_CALLER_SAFE: Final[tuple[str, ...]] = (
    "{q}status OPERATOR(pg_catalog.=) 'scheduled'",
    '{q}metadata OPERATOR(pg_catalog.@>) \'{"blocking_reason":"backpressure"}\'::pg_catalog.jsonb',
    '{q}metadata OPERATOR(pg_catalog.@>) \'{"wf_deferral":{"signal":"EmitBackpressure","consume_budget":false,"attempt":0}}\'::pg_catalog.jsonb',
    '{q}metadata OPERATOR(pg_catalog.@>) \'{"wf_emit_backpressure":{"version":1}}\'::pg_catalog.jsonb',
    "{q}step_key IS NOT NULL",
    "{q}step_key OPERATOR(pg_catalog.<>) '__flow__'",
    "{q}metadata OPERATOR(pg_catalog.?) 'flow_id'",
)


def emit_park_predicate_qualified(alias: str) -> str:
    """The COMPLETE exact-park predicate ``P(a)`` in its caller-path
    resolution: the same seven legs in the same order, every operator
    reference ``pg_catalog``-qualified (see
    :data:`_PARK_LEGS_CALLER_SAFE`). Bound to the shared leaf by the
    parity control's structural inverse-map test — a leg drift in either
    spelling reds."""
    q = f"{alias}." if alias else ""
    return "\n  AND ".join(leg.replace("{q}", q) for leg in _PARK_LEGS_CALLER_SAFE)


def emit_park_predicate(alias: str) -> str:
    """The COMPLETE exact-park predicate ``P(a)`` (all seven legs in
    order, the ``status = 'scheduled'`` leg first) — the representation's
    own identity: the marker, never a timestamp, discriminates, and
    ``scheduled_at`` is deliberately absent from park identity (it stores
    the park instant and is never a due date). Bind the complete
    predicate only where COMPLETE park identity is required (the drift
    fence's parks predicate beside its own written flow-filter literal;
    the exact-park partial index's unqualified form). Single-brace
    canonical text; double it for a brace-collapsing template."""
    return _render_park_legs(alias, 0)


def emit_park_marker_core(alias: str) -> str:
    """The MARKER CORE ``C(a)``: the complete predicate minus its first
    status leg, preserving the other six legs and their order (a
    projection of the same list, never a second hand-written list). The
    marker core is the only correct projection for a NOT-(...) exclusion
    over a row that may be `pending`: a claimable pending row carrying
    the marker must stay excluded (``NOT core`` is false), while the
    complete predicate's status leg would make the exclusion evaluate
    true and ADMIT the row (the migration's guard trigger covers only
    scheduled -> pending, so the wrong projection is unprotected).
    Single-brace canonical text; double it for a brace-collapsing
    template."""
    return _render_park_legs(alias, 1)


def workflow_cancel_excluded_row(
    step_key: str | None, metadata: Mapping[str, object] | None
) -> bool:
    """The Python projection of :data:`WORKFLOW_CANCEL_EXCLUDED_ROW_SQL`.

    Duplicating a SQL predicate in Python is only safe when the two are
    pinned equal, so ``tests/test_wf_generic_cancel_ownership_partition.py``
    evaluates the fragment in PostgreSQL against this function over every
    row shape either side can see. The only reason a Python spelling exists
    at all: the admin job page reads the row through ``SELECT *`` and must
    decide *before* rendering whether to offer the generic cancel form, and
    a second round trip only to ask the database that question would be a
    TOCTOU window on the page instead of an answer.

    ``metadata`` is the decoded jsonb mapping; ``None`` reads as the empty
    object the column defaults to.
    """
    if step_key is None:
        return False
    if step_key == "__flow__":
        return True
    if metadata is None or "flow_id" not in metadata:
        return False
    return "wf_after_terminal_effect" not in metadata


def workflow_retry_excluded_row(
    step_key: str | None, metadata: Mapping[str, object] | None
) -> bool:
    """The Python projection of :data:`WORKFLOW_RETRY_EXCLUDED_ROW_SQL`.

    Pinned equal to the SQL fragment in real PostgreSQL by
    ``tests/test_wf_generic_retry_ownership_partition.py`` over every row shape
    either side can see. The only reason the Python spelling exists: the admin
    job page reads the row through ``SELECT *`` and must decide *before*
    rendering whether to offer the generic retry form, and a second round trip
    only to ask the database that question would be a TOCTOU window on the page
    instead of an answer.

    Derived from :func:`workflow_cancel_excluded_row` so the two partitions
    cannot drift into disagreeing about which rows are graph-owned: a retry
    excludes exactly what a cancel excludes, minus the loop escalation row.
    """
    if not workflow_cancel_excluded_row(step_key, metadata):
        return False
    # A cancel-excluded row always carries a non-null step_key.
    return step_key != WF_LOOP_ESCALATION_STEP_KEY


def queue_cap_slot_counts_sql(
    alias: str = "",
    *,
    held_as: str = "held_slots",
    draining_as: str = "draining_slots",
) -> str:
    """Return the SELECT-list pair counting held and draining queue-cap slots.

    Counts slots currently held by a job (``job_id IS NOT NULL``) and the held
    subset marked ``draining`` by a shrunken or cleared cap. A free marked row
    (``job_id IS NULL AND draining``) is not capacity in use and never counts.
    """
    prefix = f"{alias}." if alias else ""
    return (
        f"count(*) FILTER (WHERE {prefix}job_id IS NOT NULL) AS {held_as}, "
        f"count(*) FILTER (WHERE {prefix}job_id IS NOT NULL AND {prefix}draining) AS {draining_as}"
    )


def effective_routing_queue_sql(
    job_alias: str = "j",
    actor_config_alias: str = "ac",
    *,
    actor_queue_sql: str | None = None,
) -> str:
    """Render the single-source effective routing expression for a job row.

    The precedence is the durable override first, then the assignment-routed
    actor's current queue falling back to the row's label, then the row's own
    placement label. Downstream live dispatch, wake, read, and diagnostic
    surfaces must use this expression verbatim so the two backends and the SQL
    statements cannot drift on where a job routes.

    *actor_queue_sql* overrides the default ``<actor_config_alias>.queue``
    reference for RETURNING clauses that cannot join actor_config and must
    supply a correlated subquery expression instead.
    """
    j = f"{job_alias}." if job_alias else ""
    ac = f"{actor_config_alias}." if actor_config_alias else ""
    actor_queue = actor_queue_sql if actor_queue_sql is not None else f"{ac}queue"
    return (
        f"COALESCE({j}queue_override, CASE WHEN {j}assignment_routed "
        f"THEN COALESCE({actor_queue}, {j}queue) ELSE {j}queue END)"
    )


#: The canonical default-alias spelling of the effective routing
#: expression: ``COALESCE(j.queue_override, CASE WHEN j.assignment_routed THEN
#: COALESCE(ac.queue, j.queue) ELSE j.queue END)``. Kept as a module constant
#: so every SQL consumer splices the identical expression the partial indexes
#: are built on.
EFFECTIVE_ROUTING_QUEUE_SQL: Final[str] = effective_routing_queue_sql()


def row_routed_queue_sql(job_alias: str = "j") -> str:
    """The row-routed dispatch arm's effective queue label.

    Under the row-routed arm predicate the override always wins, so the arm
    matches its partial index key expression verbatim: the index expression
    and query expression must stay identical byte-for-byte for the planner.
    """
    j = f"{job_alias}." if job_alias else ""
    return f"COALESCE({j}queue_override, {j}queue)"


#: Default-alias spelling of :func:`row_routed_queue_sql`; matches the
#: ``(COALESCE(queue_override, queue), ...)`` key expressions of the
#: ``01.00.61`` row-routed partial indexes.
ROW_ROUTED_QUEUE_SQL: Final[str] = row_routed_queue_sql()


def row_routed_predicate_sql(job_alias: str = "j") -> str:
    """The disjoint row-routed dispatch population predicate.

    Rows carrying a durable override plus never-re-pended producer rows. Must
    stay verbatim-identical to the partial-index predicate in ``01.00.61``.
    """
    j = f"{job_alias}." if job_alias else ""
    return f"({j}queue_override IS NOT NULL OR NOT {j}assignment_routed)"


#: Default-alias spelling of :func:`row_routed_predicate_sql`.
ROW_ROUTED_PREDICATE_SQL: Final[str] = row_routed_predicate_sql()


def assignment_routed_unpinned_predicate_sql(job_alias: str = "j") -> str:
    """The disjoint assignment-routed dispatch population predicate.

    Re-pended rows whose override is absent, routed by the actor's current
    stored assignment. Must stay verbatim-identical to the
    ``01.00.61`` assignment-routed unpinned partial-index predicate.
    """
    j = f"{job_alias}." if job_alias else ""
    return f"({j}assignment_routed AND {j}queue_override IS NULL)"


def cursor_exempt_override_predicate_sql(job_alias: str = "j") -> str:
    """The claim-cursor-exempt override population predicate.

    Pending override rows the strict-FIFO claim cursor must never hide:
    pinned re-pends (``assignment_routed`` set by a retry) and rows whose
    override retargets them off their placement label (a
    ``retarget_queue_overrides`` move, or a low-level enqueue carrying a
    mismatched override). Both shapes re-enter the pending population with
    ids that predate the target queue's live cursor, so the cursor bound
    would strand them for a whole reset window. Must stay
    verbatim-identical to the partial-index predicate of
    ``jobs_cursor_exempt_override_dispatch_idx`` (``01.00.61_15``); the
    fresh explicit-queue client shape (``queue_override = queue AND NOT
    assignment_routed``) deliberately stays OUT so the cursor's dead-tuple
    protection keeps covering the hot producer path.
    """
    j = f"{job_alias}." if job_alias else ""
    return (
        f"({j}status = 'pending' AND {j}queue_override IS NOT NULL "
        f"AND ({j}assignment_routed OR {j}queue_override <> {j}queue))"
    )


#: Default-alias spelling of :func:`cursor_exempt_override_predicate_sql`;
#: matches the ``jobs_cursor_exempt_override_dispatch_idx`` partial-index
#: predicate verbatim (``01.00.61_15``).
CURSOR_EXEMPT_OVERRIDE_PREDICATE_SQL: Final[str] = cursor_exempt_override_predicate_sql()


def cursor_exempt_override_row(
    *,
    queue: str,
    queue_override: str | None,
    assignment_routed: bool,
    status: str,
) -> bool:
    """Pure-Python projection of :func:`cursor_exempt_override_predicate_sql`.

    The in-memory dispatch twin uses this one spelling so the SQL predicate
    and the Python exemption cannot drift apart. Post-claim cursor
    advancement uses :func:`claim_cursor_exempt_row` instead, whose
    provenance rule also covers unpinned assignment-routed re-pends.
    """
    return (
        status == "pending"
        and queue_override is not None
        and (assignment_routed or queue_override != queue)
    )


def claim_cursor_exempt_row(
    *,
    queue: str,
    queue_override: str | None,
    assignment_routed: bool,
) -> bool:
    """Whether a claimed row must not advance the strict-FIFO claim cursor.

    Unpinned re-pends are exempt because the assignment-routed claim arm has
    no cursor bound. Pinned re-pends and retargeted or mismatched overrides
    are exempt because their ids can predate the target queue's live cursor.
    This is the status-free post-claim counterpart of
    :func:`cursor_exempt_override_row`, whose pending predicate selects the
    below-cursor SQL probe population.
    """
    return assignment_routed or (queue_override is not None and queue_override != queue)


#: Default-alias spelling of :func:`assignment_routed_unpinned_predicate_sql`.
ASSIGNMENT_ROUTED_UNPINNED_PREDICATE_SQL: Final[str] = assignment_routed_unpinned_predicate_sql()


def effective_routing_queue(
    queue: str,
    queue_override: str | None = None,
    *,
    assignment_routed: bool = False,
    actor_queue: str | None = None,
) -> str:
    """Pure-Python projection of :data:`EFFECTIVE_ROUTING_QUEUE_SQL`.

    The in-memory twin and placement fence resolve routing through this
    function so the Python and SQL spellings share one precedence rule.
    """
    if queue_override is not None:
        return queue_override
    if assignment_routed and actor_queue is not None:
        return actor_queue
    return queue


def double_braces(text: str) -> str:
    """The shallow brace-encoding convention for templates that collapse
    doubled braces (``.format``/``collapse_braces`` consumers). A
    rendering concern, never a predicate definition."""
    return text.replace("{", "{{").replace("}", "}}")

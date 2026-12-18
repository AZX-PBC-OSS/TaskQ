"""The workflow status derivation + the rows-only reconstruction.

the DERIVATION TABLE — the workflow-level status derived from the
NODE statuses, precedence applied IN ORDER. No status cache exists to
corrupt: the current ``jobs`` rows are the current-node record, and the
derivation is a PURE function over them (the crash-safety proof is the
derivation's corollary — the status can be RECONSTRUCTED from the
committed node rows alone; there is no cache, only rows to re-read).

the ABSORBED-FAILURE CLAUSE COMES first (the clause that
makes the fail-closed gate and the maybe policy hold): a ``failed`` node whose
failure was ABSORBED by its edge's declared policy (``collect``, or a
``maybe`` edge — the edge ledger records the policy; the join row's
``failures`` array records the absorption) derives through its PARENT'S
outcome, not ``failed`` — a partial-failure collect (997 Ok + 3 Failed)
and a maybe-absorption derive ``complete``/the parent's outcome, never
``failed``. The absorption is on the record: the edge ledger's policy +
the absorbed-child list are how the derivation KNOWS — never a heuristic.

join-wait = ``pending`` + ``deps_pending > 0``; held = ``pending`` + the
``scheduled_at`` deadline + the unresolved signal row. No ``hold`` /
``pending_join`` status exists to group — both are pending-row
representations, derived to ``blocked`` here.

the TERMINAL-CRASH CLASS (the crashed-terminal wedge — the
semantics decision, the design law): a jobs row in status ``crashed`` or
``abandoned`` is TERMINAL-FOR-REAL, and the derivation folds it into the
FAILED-CLASS terminal. the WHY: the state machine's totality table gives
both statuses ZERO outbound transitions
(``statemachine.VALID_TRANSITIONS``); a row reaches ``crashed`` only
through the reclaim's crashed branch — the attempt budget exhausted
(``{has_budget}`` false at reclaim time) — and ``abandoned`` only
through ``mark_abandoned`` (the rolling-deploy record). NOTHING will
ever revive either: the row's own state decides, deterministically. The
REAL crash recovery is the reclaim of a ``running`` row whose holder
died WITH budget remaining — that row re-pends and never carries the
crash terminal, so ``crashed`` is never the reclaim's input (the old
row-1 comment claimed it was, and the wedge was the proof: a
{succeeded, crashed} run derived ``running`` forever — status truth green on a
dead run, retention holding the corpse forever, because no sweep arm
touches a crashed row and the derivation refused to terminalize it).
The asymmetry doctrine: a wedge (the flow never terminal) is the state
an operator must notice FOREVER; an honest failed terminal is the
runbook's resumable-by-rerun. The LEDGER's ``crashed`` rows are a
DIFFERENT class: the attempt-level reclaim receipt (the row re-pends),
never read by the status reconstruction at all — the ledger is
claim/attempt history and replay data, not a current-status source.

the no-zombie promise holds BY this fold: every node status maps to
exactly one workflow status, and the terminal classes cannot derive
liveness.
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Final, Literal

from taskq.backend._protocol import ConnLike, JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sql_status import (
    CLAIMABLE_MARKERS_AT_ZERO_DEPS,
    ordinary_member_predicate,
)

__all__ = [
    "NodeView",
    "WorkflowStatus",
    "WorkflowStatusFacts",
    "derive_workflow_status",
    "derive_workflow_status_from_facts",
    "reconstruct_workflow_status",
]

#: The workflow-level statuses the derivation yields (exactly one, per the
#: totality property). ``blocked`` covers held + join-wait + blocked rows.
WorkflowStatus = Literal["running", "failed", "blocked", "complete", "cancelled", "pending"]

#: the terminal-crash class — the node statuses that fold into the failed-class
#: terminal: both are deterministic deaths with zero outbound transitions in
#: the state machine's totality table, and no sweep arm ever reclaims them.
_TERMINAL_CRASH_CLASS: Final[frozenset[str]] = frozenset({"crashed", "abandoned"})


@dataclass(frozen=True, slots=True)
class NodeView:
    """One node's derived view — the per-node rollup row's inputs plus the
    pending-row shapes (the canonical vocabulary):

    * ``status`` — the jobs row's status;
    * ``deps_pending`` — the join counter (join-wait = pending + > 0);
    * ``blocking_reason`` — the row's metadata.blocking_reason (a
      blocked-with-reason row: orphan_parent / failed_parent /
      body_unavailable);
    * ``held`` — the held-row representation (pending + the
      ``scheduled_at`` deadline + the unresolved signal row);
    * ``absorbed`` — the node's failure was ABSORBED by its edge's
      declared policy (collect / maybe — the edge ledger + the join row's
      ``failures`` array are the record; never a heuristic). A SUCCEEDED
      or non-failed node is never absorbed (the clause reads ``failed``
      nodes only).
    * ``cancel_in_flight`` — the run has a cancel in flight (the
      derivation's first row reads it beside ``running``).
    """

    status: str
    deps_pending: int = 0
    blocking_reason: str | None = None
    held: bool = False
    absorbed: bool = False
    cancel_in_flight: bool = False

    @property
    def is_join_wait(self) -> bool:
        """Join-wait: pending + deps_pending > 0 (the held representation's own
        shape)."""
        return self.status == "pending" and self.deps_pending > 0

    @property
    def is_blocked_row(self) -> bool:
        """A pending-row representation that resolves to ``blocked``:
        join-wait (deps > 0), or a blocked-with-reason stamp. Two markers
        never read as blocks: the bare 'join' marker on a deps == 0 row is
        a FIRED join (claimable like any other row), and 'body_unavailable'
        is the loudness record on a fired join whose workflow definition was
        absent from the healing process's registry — the delivery CONTINUED
        (the run proceeds; the operator sees the warning), the row is not blocked."""
        if self.status != "pending":
            return False
        if self.held:
            return True
        if self.deps_pending > 0:
            return True
        if self.blocking_reason is None:
            return False
        return self.blocking_reason not in CLAIMABLE_MARKERS_AT_ZERO_DEPS

    @property
    def counts_failed(self) -> bool:
        """A failed node whose failure was
        absorbed derives through its PARENT'S outcome — it does not
        trigger the derivation's ``failed`` row."""
        return self.status == "failed" and not self.absorbed


@dataclass(frozen=True, slots=True)
class WorkflowStatusFacts:
    """Aggregated node facts consumed by the derivation table.

    The SQL summary reads project these booleans instead of streaming every
    node row into Python; :func:`derive_workflow_status` reduces a
    :class:`NodeView` multiset to the same facts so both paths share one
    precedence order.
    """

    node_count: int
    has_running: bool
    has_unabsorbed_failed: bool
    has_blocked: bool
    all_complete: bool
    has_cancelled: bool


def derive_workflow_status_from_facts(facts: WorkflowStatusFacts) -> WorkflowStatus:
    """The derivation table over pre-aggregated node facts.

    Precedence is applied in order and is exactly the table the
    :class:`NodeView` path uses:

    1. any running node or cancel in flight;
    2. any non-absorbed failure (the terminal-crash fold is already in the
       ``has_unabsorbed_failed``/``all_complete`` facts);
    3. any held, join-wait, or blocked pending row;
    4. every node in the complete class (absorbed failures included);
    5. any cancelled node;
    6. otherwise pending.
    """
    if facts.has_running:
        return "running"
    if facts.has_unabsorbed_failed:
        return "failed"
    if facts.has_blocked:
        return "blocked"
    if facts.node_count > 0 and facts.all_complete:
        return "complete"
    if facts.has_cancelled:
        return "cancelled"
    return "pending"


def derive_workflow_status(nodes: tuple[NodeView, ...]) -> WorkflowStatus:
    """The derivation table, precedence applied in order. the
    TOTALITY IS A PROPERTY: for every input multiset the
    derivation yields EXACTLY one workflow status — a new node
    representation added without a table row breaks the property (the
    totality is the test, ``tests/test_wf_status_property.py``).

    the TERMINAL-CRASH FOLD comes first (the module docstring's semantics
    decision): ``crashed``/``abandoned`` node rows enter the table as the
    failed-class terminal — the raw status stays on the
    :class:`NodeView`, the fold is the derivation's own row-0."""
    folded = tuple(
        dataclasses.replace(n, status="failed") if n.status in _TERMINAL_CRASH_CLASS else n
        for n in nodes
    )
    facts = WorkflowStatusFacts(
        node_count=len(folded),
        # 1. any node running or any cancel in flight → running. the
        #    liveness vocabulary (the crashed-terminal wedge's fix): exactly
        #    one jobs status is live-executing — ``running``, the reclaim
        #    arms' only input (a holder that died with budget remaining
        #    re-pends from here). ``crashed``/``abandoned`` are terminals
        #    (zero outbound transitions; the reclaim's crashed branch wrote
        #    them precisely because nothing would ever revive the row) — the
        #    old predicate read them as "the reclaim's input" and the wedge
        #    was the proof: nothing ever reclaimed them, the corpse derived
        #    ``running`` forever.
        has_running=any(n.status == "running" or n.cancel_in_flight for n in folded),
        # 2. Absorbed failures come first: an absorbed failure derives
        #    through its parent's outcome — the failed row below reads only
        #    non-absorbed failures (counts_failed).
        has_unabsorbed_failed=any(n.counts_failed for n in folded),
        # 3. any node held, join-wait, or blocked → blocked (the pending-row
        #    representations — no hold/pending_join status exists to group).
        has_blocked=any(n.is_blocked_row for n in folded),
        # 4. all terminal-succeeded/skipped → complete. An absorbed failure
        #    derives through its parent here: the collect's workflow completes
        #    with the failure report (the fail-closed gate; the maybe policy).
        all_complete=bool(folded)
        and all(n.status in ("succeeded", "failed", "skipped") or n.absorbed for n in folded),
        # 5. any cancelled → cancelled.
        has_cancelled=any(n.status == "cancelled" for n in folded),
    )
    # 6. nothing scheduled (plain queued nodes remain) → pending.
    return derive_workflow_status_from_facts(facts)


# ── the reconstruction (rows-only, one source: the committed node rows) ──
#
# The current ``jobs`` rows ARE the current-node record: a row that is
# ``pending``, ``scheduled``, or ``running`` is live current state, and a
# terminal node row supplies its terminal fact directly. ``wf_step_ledger``
# is claim/attempt history and replay data — it is NEVER a second
# current-status source, and no ledger terminal (however exactly keyed)
# may relabel a live node: the node terminal and its own ledger terminal
# commit in ONE transaction (``_run_tx1``), so a live row beside a ledger
# terminal is a deliberate live shape (a ladder re-pend, a manual retry, a
# held/awaited claim, an inner substep/iteration claim) — attempt history,
# not a recoverable partial commit and never a terminal verdict.
# Reconstruction therefore runs exactly two statements (the node read and
# the never-granted read) and reads no ledger table:
#   * the node rows supply every current status, terminal or live;
#   * the never-granted read re-draws the terminal CLASS for the
#     cancelled/crashed/abandoned rows (their terminal fact rides the
#     row itself; the append keeps the existing behavior).
# This is what makes the always-on status-truth assertion lawful in every workflow
# integration test (the reconstruction helper the fixture calls; the docs
# state the rule).

#: The terminal classes the never-granted read re-draws from the row itself:
#: ``cancelled`` plus the terminal-crash class. Rendered into
#: ``_NEVER_GRANTED_SQL`` from this set, so a class added to
#: ``_TERMINAL_CRASH_CLASS`` reaches the read instead of drifting from a
#: hand-spelled literal.
_NEVER_GRANTED_CLASS: Final[frozenset[str]] = frozenset({"cancelled"}) | _TERMINAL_CRASH_CLASS

_NEVER_GRANTED_SQL = (
    """\
SELECT j.id, j.step_key, j.status
FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1::uuid
  AND j.metadata ? 'flow_id'
  AND j.step_key <> '__flow__'
  AND """
    + ordinary_member_predicate("j")
    + """
  AND j.status IN ("""
    + ", ".join(f"'{status}'" for status in sorted(_NEVER_GRANTED_CLASS))
    + """)
"""
)


async def reconstruct_workflow_status(
    conn: ConnLike, wsql: WorkflowSql, flow_id: JobId
) -> WorkflowStatus:
    """Rows-only status reconstruction: derive workflow status from committed
    node rows alone, without consulting cached root status or the step ledger
    (which holds attempt history and replay data, never current node state). A
    live row (pending/scheduled/running — a retry, a hold, an inner
    claim) is never relabelled by any ledger terminal."""
    node_rows = await conn.fetch(wsql.workflow_nodes, flow_id)
    never_granted = await conn.fetch(_NEVER_GRANTED_SQL.format(schema=wsql.schema), flow_id)

    # The absorption record: which nodes' failures the edge ledger
    # absorbed (the policy + the absorbed-child list are on the record).
    # The terminal-crash class reads through the same clause (the fold's
    # consistency: the derivation folds crashed/abandoned into the
    # failed-class terminal, so an absorbing edge absorbs the crash the
    # way it absorbs the failure — the SQL maintenance leg's
    # absorbed_exists predicate is status-blind on the parent for
    # exactly this reason).
    # Only the failure class can be absorbed. The SQL predicate is
    # status-blind on the node, so a cancelled skip on a collect/maybe edge
    # also satisfies it; admitting that row here would erase the cancelled
    # verdict on both its node view and its never-granted duplicate.
    absorbed_ids = {
        r["id"]
        for r in node_rows
        if r["absorbed"] and (r["status"] == "failed" or r["status"] in _TERMINAL_CRASH_CLASS)
    }

    nodes: list[NodeView] = []
    for r in node_rows:
        # The CURRENT NODE ROW IS THE RECORD: the row's own status —
        # terminal or live — is the node's status, verbatim. A live row
        # (pending/scheduled/running) is never relabelled from any ledger
        # terminal: a terminal and its own ledger row commit in one
        # transaction, so a live row beside ledger history is a deliberate
        # live shape (a retry, a hold, an inner claim), not a partial
        # commit to recover.
        nodes.append(
            NodeView(
                status=r["status"],
                deps_pending=r["deps_pending"],
                blocking_reason=r["blocking_reason"],
                absorbed=r["id"] in absorbed_ids,
            )
        )
    # The never-granted terminals (a cancelled pending node, a
    # budget-killed iteration, a skip — no ledger rows; the terminal class
    # rides the node row's error jsonb / error columns). The
    # terminal-crash class rides here too — the row's own status is the
    # record (the reclaim's crashed branch: the budget exhausted) — and
    # the derivation folds it into the failed-class terminal.
    for r in never_granted:
        # The node read already carries this row's absorption record. Preserve
        # it on the terminal-class duplicate: dropping it would turn an
        # absorbed crashed/abandoned node back into an unabsorbed failure.
        nodes.append(NodeView(status=r["status"], absorbed=r["id"] in absorbed_ids))
    return derive_workflow_status(tuple(nodes))

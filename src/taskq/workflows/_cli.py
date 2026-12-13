"""The ``taskq flows`` analysis engine: one question, one surface.

Every function here is pure analysis — fetched rows in, report lines out.
Nothing in this module touches Typer, a connection, or any CLI state: the
asyncpg fetchers and the ``typer.echo`` rendering live in ``taskq.cli``
(the ``flows`` sub-app), which is this module's only importer. This is the
seam :mod:`taskq.doctor` draws for ``taskq doctor``, mirrored.

The run status reported here uses the canonical node-row derivation
(:func:`taskq.workflows._status.derive_workflow_status`) — the CLI never
re-derives, it converts the fetched rows into ``NodeView`` inputs and reads
the shared output so backend, SSE, and CLI stay consistent.

:func:`stuck_lines` is the shared analysis a
future ``taskq explain <job_id>`` calls for the per-node why-stuck arm —
``flows status`` CALLS it; it is never re-implemented per surface.

* every number names its evidence source (``taskq.doctor``'s report style);
* every stuck finding names its REMEDY (the command that answers it);
* an empty snapshot prints the honest degraded line — never a blank
  section that reads as a healthy zero (#673's empty-snapshot rule).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, cast

from pydantic import BaseModel, ValidationError

from taskq._json import loads as _json_loads
from taskq._text import (
    PG_CREDENTIAL_PROVIDER_FLAG,
    append_shell_option,
)
from taskq._text import (
    bounded_line as _bounded_line,
)
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED, CANCEL_ORIGIN_PEER_FAILURE
from taskq.workflows._sql import BLOCKING_REASON_CHAIN_BARRIER
from taskq.workflows._status import NodeView, WorkflowStatus, derive_workflow_status
from taskq.workflows.api._hitl import TIMER_SIGNAL_PREFIX, HoldContext, starts_with_timer

__all__ = [
    "FLOW_ROOT_STEP_KEY",
    "FlowListRow",
    "FlowNodeRow",
    "FlowRunHoldRow",
    "barrier_recovery_steps",
    "code_version_drift_lines",
    "derive_flow_status",
    "format_flow_list",
    "format_flow_status",
    "format_holds",
    "gate_models_for",
    "parse_decision",
    "stranded_lines",
    "stuck_lines",
    "validate_gate_payload",
]

#: The flow root row's step_key — the run's linearization point, never
#: counted among the nodes (the rollup's own clause spells it).
FLOW_ROOT_STEP_KEY: Final[str] = "__flow__"


@dataclass(frozen=True, slots=True)
class FlowNodeRow:
    """One node's fetched rollup row (``WORKFLOW_NODES_SQL``) + the hold
    shape resolved beside it (the held row's representation is the
    signal row — the node row alone cannot say WHAT it waits for)."""

    step_key: str
    status: str
    deps_pending: int = 0
    blocking_reason: str | None = None
    absorbed: bool = False
    error_class: str | None = None
    error_message: str | None = None
    hold: HoldContext | None = None
    max_attempts: int = 3
    attempt: int = 0
    # The 3am fields (the engine query selects them at
    # the source, one read): the node row's own id + started_at (the
    # running face's age source) + the failed_parent / failed_step stamp
    # (metadata.failed_parent / metadata.failed_step — the dead parent named
    # on the record) + the lease face's columns (the reclaim-requires-a-leader
    # marker's derivation input). Optional with None defaults: every existing
    # constructor keeps its shape.
    job_id: str | None = None
    started_at: datetime | None = None
    #: The row's map slot: ``None`` on a step's own row, set on the items a chain
    #: fan-out emits. The barrier's static source is the barrier source key's
    #: ``map_index IS NULL`` row.
    map_index: int | None = None
    failed_parent: str | None = None
    failed_step: str | None = None
    #: The sweep-cancelled join's attribution (metadata.cancelled_parent /
    #: cancelled_step, stamped beside error_class
    #: ``CancelledByCancelledParent``): the parent the sweep found cancelled
    #: when it terminalized the unreachable join.
    cancelled_parent: str | None = None
    cancelled_step: str | None = None
    lock_expires_at: datetime | None = None
    last_heartbeat_at: datetime | None = None
    #: Whether this node sits behind (or is) a chain barrier: the create
    #: stamps ``metadata.wf_post_barrier`` on every downstream node and
    #: ``metadata.wf_barrier_source`` on the barrier itself. It is what tells
    #: a ``flow_dead`` row whose recovery the shipped retry verb owns (the
    #: failed side is the barrier's chain step, re-openable) apart from an
    #: ordinary join whose root died.
    post_barrier: bool = False
    #: Barrier step keys this downstream row waits on (metadata.wf_post_barrier).
    post_barrier_keys: tuple[str, ...] = ()
    #: On a chain barrier's own row: the source step key it drains
    #: (metadata.wf_barrier_source). ``None`` on every other row.
    barrier_source: str | None = None
    #: On a chain barrier's own row: the chain's step keys
    #: (metadata.wf_barrier_steps), the rows whose failures fence it.
    barrier_step_keys: tuple[str, ...] = ()

    def view(self) -> NodeView:
        """The derivation's input — the one CONVERSION (no second
        derivation lives anywhere)."""
        return NodeView(
            status=self.status,
            deps_pending=self.deps_pending,
            blocking_reason=self.blocking_reason,
            held=self.hold is not None,
            absorbed=self.absorbed,
        )


@dataclass(frozen=True, slots=True)
class FlowListRow:
    """One run's list row: the root row + the derived status."""

    run_id: str
    workflow: str
    root_status: str
    derived: WorkflowStatus
    nodes_total: int
    created_at: datetime | None


def derive_flow_status(nodes: Sequence[FlowNodeRow]) -> WorkflowStatus:
    """The run's status — the derivation's output (never a re-derivation
    here; the row→NodeView conversion is the only CLI-side code)."""
    return derive_workflow_status(tuple(n.view() for n in nodes))


def stuck_lines(
    node: FlowNodeRow,
    run_id: str,
    *,
    root_status: str | None = None,
    retryable_steps: Sequence[str] | None = None,
    pg_provider_ref: str | None = None,
) -> list[str]:
    """What this node is waiting
    on and the one command that answers it. A live (non-stuck) node
    yields an empty list — a running row is not a finding.

    *root_status* is the run root row's cached status when the caller has it.
    A ``flow_dead`` stamp only means "the run is over" when the root really is
    terminal; on a live root it is a stale fence, and telling the operator the
    root is ALREADY TERMINAL would send them to a remedy for a different
    state. ``None`` keeps the terminal-root reading (the stamp's own meaning
    when the caller cannot see the root).

    *retryable_steps* are the step keys whose retry re-arms this row's
    barrier(s) — the barrier's own stamped ``failed_step``, or a ``flow_dead``
    barrier's failed source/chain set. Retrying one re-arms the barrier and
    returns its downstream ``flow_dead`` row to join wait; an unrelated failed
    sibling cannot, and an empty sequence means no shipped retry recovers the
    barrier at all.

    *pg_provider_ref* is the credential provider this command resolved with.
    Every copy-pasteable remedy repeats it, so the pasted command
    authenticates the same way instead of deferring to the next shell's
    environment.

    the BLOCKED-before-JOIN-WAIT ORDER (the false-remedy defect's
    the remedy's own fix): a row whose parent ALREADY finalized as a failure
    carries ``blocking_reason='failed_parent'`` — the join can never
    fire. Reading the join-wait arm first promised "the join fires when
    its parents finalize" for a join that never will; the blocking
    REASON wins the read, and each reason's remedy derives from the
    reason (truthful per state), never from the shape it resembles."""
    if node.hold is not None:
        # a hold under the reserved ``__timer__`` prefix is the clock's — the
        # resolve remedy is a lie the boundary would refuse. The line names the
        # timer as a timer: the key, the scheduled instant, the wake's own face
        # (no resolve, no expiry fail-close — the wake fires).
        if starts_with_timer(node.hold.signal_name):
            timer_key = node.hold.signal_name[len(TIMER_SIGNAL_PREFIX) :] or "(anonymous)"
            scheduled = (
                f" · scheduled {node.hold.expires_at}"
                if node.hold.expires_at is not None
                else " · NO scheduled instant (a timer whose row carries no deadline — "
                "a hand-written row; the wake cannot fire)"
            )
            return [
                f"  {node.step_key}: HELD — waiting on: durable timer '{timer_key}'"
                f" · hold {node.hold.hold_id}{scheduled} "
                "(source: the wf_signals hold row's reserved __timer__ prefix)",
                "       remedy: none — the clock is the only resolver; the wake "
                "fires itself at/after the scheduled instant (the timer's "
                "deadline-pass is the continuation, never a fail-close)",
            ]
        deadline = (
            f" · deadline {node.hold.expires_at}"
            if node.hold.expires_at is not None
            else " · NO deadline (the W1 warning's subject — a workflow that waits "
            "forever on a human is a support ticket)"
        )
        resolve_command = append_shell_option(
            f"taskq flows resolve {node.hold.hold_id} '<decision json>'",
            PG_CREDENTIAL_PROVIDER_FLAG,
            pg_provider_ref,
        )
        lines = [
            f"  {node.step_key}: HELD — waiting for: signal '{node.hold.signal_name}'"
            f" · hold {node.hold.hold_id}{deadline}",
            f"       remedy: {resolve_command}",
        ]
        if node.hold.reason:
            # the waiting-on state's why — through the discipline: a DB-sourced
            # reason cannot forge a line.
            lines.insert(1, f"       reason: {_bounded_line(node.hold.reason)}")
        return lines
    if (
        node.blocking_reason is not None
        and node.blocking_reason != "join"
        and node.view().is_blocked_row
    ):
        # the 'join' exclusion (the 3am false-remedy fix): the
        # bare 'join' stamp is the healthy join-wait shape every emitted
        # join carries — it must fall through to the JOIN-WAIT arm below
        # (the honest "the join fires when its parents finalize"), never
        # into this arm's retry-the-failed-upstream remedy, which names a
        # failed node that does not exist.
        reason = node.blocking_reason
        if reason == "flow_dead":
            # flow_dead is stamped by the fence over the roots THIS pass
            # terminalised, and only when NO parent of the join is failed.
            # Both facts make the old prescription inert: cancel returns at
            # the terminal root without touching a node row, and there is no
            # failed upstream node to retry. Say what is true — the root is
            # already terminal and no shipped verb clears the retained row.
            live_root = root_status is not None and root_status not in TERMINAL_STATUSES
            if live_root and not (node.post_barrier and retryable_steps):
                # A ``flow_dead`` stamp only means "the run is over" when the
                # root really is terminal; on a live root it is a stale fence.
                # The fence is STALE: a manual retry reopened the root to
                # 'running', but this row is outside that retry's re-arm set
                # (an unrelated branch's join, an armed barrier with no failed
                # owner) — nothing shipped clears it. Telling the operator the
                # run is over would be false.
                return [
                    f"  {node.step_key}: BLOCKED — flow_dead "
                    "(source: the row's metadata.blocking_reason stamp): a "
                    f"STALE dead-flow fence — the run's root is {root_status!r}, "
                    "not terminal, so this row's flow_dead stamp outlived the "
                    "fence that wrote it; the join is not waiting on anything "
                    "that can clear it and no shipped CLI verb clears it",
                    "       remedy: no shipped CLI verb clears a retained "
                    "flow_dead row on a live run; after confirming the "
                    "upstream work is not still running, repair the row "
                    "directly (a hand UPDATE restoring its blocking_reason), "
                    "or leave it — it keeps the run's alert open either way",
                ]
            if node.post_barrier:
                # A live root is reachable here, and `retry_workflow_node`
                # accepts one, so the retry below is a real remedy.
                if not live_root and root_status is not None and root_status != "failed":
                    return [
                        f"  {node.step_key}: BLOCKED — flow_dead "
                        "(source: the row's metadata.blocking_reason stamp): this "
                        "row waits on a chain barrier, but the run's root is "
                        f"{root_status!r}, not 'failed', so retry cannot re-open the run",
                        "       remedy: none for this retained row — re-run the "
                        "required work under a new run_key",
                    ]
                if retryable_steps is not None and not retryable_steps:
                    return [
                        f"  {node.step_key}: BLOCKED — flow_dead "
                        "(source: the row's metadata.blocking_reason stamp): this "
                        "row waits on a chain barrier whose source/chain holds a "
                        "disposition no shipped retry re-opens ('failed' is the "
                        "only re-armable one; cancelled/crashed/abandoned — and a "
                        "source that is gone — are not)",
                        "       remedy: none for this retained row — re-run the "
                        "required work under a new run_key",
                    ]
                # The failed side of the barrier is a chain step, not this join's
                # direct parent: retrying a status='failed' chain step re-arms the
                # barrier and returns this row to its ordinary join wait.
                steps_note = ""
                if retryable_steps:
                    steps_note = (
                        f"; status='failed' step(s) on this run: {', '.join(retryable_steps)}"
                    )
                    if len(retryable_steps) > 1:
                        # Every one of the barrier's failed owners has to be
                        # retried: one re-armed owner does not clear another's
                        # failure.
                        steps_note += (
                            " — retry each of them, since one alone leaves the "
                            "other's failure in place"
                        )
                    steps_note += (
                        " (retry re-opens status='failed' rows only, so a "
                        "'crashed'/'abandoned' upstream is not re-armable)"
                    )
                retry_command = append_shell_option(
                    f"taskq flows retry {run_id} <step>",
                    PG_CREDENTIAL_PROVIDER_FLAG,
                    pg_provider_ref,
                )
                return [
                    f"  {node.step_key}: BLOCKED — flow_dead "
                    "(source: the row's metadata.blocking_reason stamp): this "
                    "row waits on a chain barrier, so the dead-flow fence "
                    "stamped it while the barrier — not this row — was the "
                    "failed side",
                    f"       remedy: {retry_command} re-opens a "
                    "failed chain step, re-arms the barrier and restores this row "
                    f"to its join wait{steps_note}",
                ]
            return [
                f"  {node.step_key}: BLOCKED — flow_dead "
                "(source: the row's metadata.blocking_reason stamp): the "
                "fence's record — the run's root is ALREADY TERMINAL and no "
                "parent of this join failed; the join can never fire and no "
                "shipped CLI verb clears the retained row",
                "       remedy: none shipped — the cancel verb is an "
                "idempotent no-op on the already-terminal root and there is no "
                "failed upstream node to retry; only terminalising the "
                "retained row directly (a hand UPDATE) clears it",
            ]
        if reason == BLOCKING_REASON_CHAIN_BARRIER:
            # An armed barrier is a wait on REAL work (the source's remaining
            # pages and every emitted record's branch), not a failed upstream:
            # the retry remedy below names a node that is not failed.
            status_command = append_shell_option(
                f"taskq flows status {run_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
            )
            return [
                f"  {node.step_key}: BLOCKED — {BLOCKING_REASON_CHAIN_BARRIER} "
                "(source: the row's metadata.blocking_reason stamp): the barrier "
                "waits for its chain source to finish emitting and for every "
                "emitted record's chain branch to reach a terminal state",
                "       remedy: none — the barrier fires itself when the chain "
                "drains; if it stays armed, inspect the chain source's row and "
                f"its emitted children with {status_command}",
            ]
        if reason == "failed_parent":
            status_command = append_shell_option(
                f"taskq flows status {run_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
            )
            retry_command = append_shell_option(
                f"taskq flows retry {run_id} <node>", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
            )
            lines = [
                f"  {node.step_key}: BLOCKED — failed_parent "
                "(source: the row's metadata.blocking_reason stamp): a "
                "parent reached a FAILURE terminal ('failed'/'crashed'/'abandoned') "
                "— the join can never fire and this node can never run",
                f"       remedy: {status_command} names the parent. "
                "When that parent is status='failed' and the run root is live or "
                f"'failed', {retry_command} re-opens it — but "
                "a retry cannot fire this join on its own when the fail-closed "
                f"cascade also cancelled a co-parent ({CANCEL_ORIGIN_PEER_FAILURE}): "
                "a cancelled co-parent resolves no edge, so the next sweep "
                "terminalizes the join and the run cancelled. A cancelled root "
                "refuses retry, and a 'crashed'/'abandoned' parent is NOT "
                "re-armable (the verb re-opens status='failed' rows only): re-run "
                "the work under a new run_key instead",
            ]
            if node.failed_parent:
                # the dead parent, named on the record (the 3am operator-truth
                # gap: the cascade stamps metadata.failed_parent with the
                # parent's id — the line must print it, never send the
                # operator hunting through the run's other nodes).
                named = (
                    "       the failed parent, NAMED on the record "
                    f"(metadata.failed_parent): {node.failed_parent}"
                )
                if node.failed_step:
                    named += f" (step {node.failed_step})"
                lines.insert(1, named)
            return lines
        else:
            status_command = append_shell_option(
                f"taskq flows status {run_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
            )
            lines = [
                f"  {node.step_key}: BLOCKED — {reason} "
                "(source: the row's metadata.blocking_reason stamp)",
                f"       remedy: retry the failed upstream node — {status_command} names it",
            ]
        return lines
    if node.view().is_join_wait:
        return [
            f"  {node.step_key}: JOIN-WAIT — waiting on {node.deps_pending} upstream "
            "result(s) (source: the row's deps_pending counter, jobs.deps_pending)",
            "       remedy: none — the join fires when its parents finalize",
        ]
    if node.status == "cancelled" and (
        node.cancelled_parent is not None or node.error_class == CANCEL_ORIGIN_PARENT_CANCELLED
    ):
        # the UNREACHABLE JOIN (the swept cancelled-parent class): a cancel
        # resolves nothing on any edge policy, so this join could never fire
        # — the sweep terminalized it instead of leaving the run live. The
        # row is terminal, not a finding waiting on a remedy. The run's own
        # verdict still derives from every node; the honest next step is a re-run.
        lines = [
            f"  {node.step_key}: CANCELLED — "
            f"{_bounded_line(node.error_class or CANCEL_ORIGIN_PARENT_CANCELLED, 60)} "
            "(source: the jobs row's status + error_class): a parent of this join "
            "terminalized CANCELLED and a cancel resolves no edge on any failure "
            "policy, so the join can never fire — the sweep terminalized the row "
            "rather than leave the run live forever",
        ]
        if node.cancelled_parent:
            # the cancelled parent, NAMED on the record (the failed_parent
            # line's own doctrine: never send the operator hunting through the
            # run's other nodes).
            named = f"       the cancelled parent, NAMED on the record (metadata.cancelled_parent): {node.cancelled_parent}"
            if node.cancelled_step:
                named += f" (step {node.cancelled_step})"
            lines.insert(1, named)
        lines.append(
            "       remedy: none for this terminal row — the run's verdict still "
            "derives from every node (an unabsorbed failure takes precedence); "
            "if the work is still needed, re-run under a new run_key"
        )
        return lines
    if node.status in ("failed", "crashed", "abandoned"):
        # the derivation folds crashed/abandoned into the failed class (the
        # row-0), and the why-stuck face must fold with it — a '1 crashed'
        # count with no line left the row's story (the WorkerCrashed class, the
        # reclaim's death record) invisible. The REMEDY does not fold with it:
        # ``taskq flows retry`` re-arms ``status = 'failed'`` rows only, so
        # prescribing it for a crashed/abandoned row is a command that can only
        # refuse.
        headroom = node.max_attempts - node.attempt
        headroom_note = (
            f" · ladder headroom {headroom} attempt(s) left"
            if headroom > 0
            else " · the ladder is EXHAUSTED (attempt = max_attempts)"
        )
        lines = [
            f"  {node.step_key}: FAILED — {_bounded_line(node.error_class or 'UnknownError', 60)}: "
            f"{_bounded_line(node.error_message)}{headroom_note} "
            "(source: the jobs row's error columns + attempt counters)",
        ]
        if node.status == "failed":
            retry_command = append_shell_option(
                f"taskq flows retry {run_id} {node.step_key}",
                PG_CREDENTIAL_PROVIDER_FLAG,
                pg_provider_ref,
            )
            lines.append(
                f"       remedy: {retry_command}"
                "  (re-pends the node and re-opens its blocked closure)"
            )
        else:
            lines.append(
                f"       remedy: none for this row — the {node.status} terminal is "
                "not re-armable (taskq flows retry re-opens status='failed' rows "
                "only); re-run the work under a new run_key"
            )
        return lines
    return []


def _counts_by_status(nodes: Sequence[FlowNodeRow]) -> list[tuple[str, int]]:
    """The per-status counts, deterministic (status-sorted)."""
    counts: dict[str, int] = {}
    for n in nodes:
        counts[n.status] = counts.get(n.status, 0) + 1
    return sorted(counts.items())


def _registry_family_key(step_key: str) -> str:
    """The run node key's REGISTRY family (the fork's own shape): a
    map/fork child runs under ``<source>.item…`` — the CURRENT
    registry's compiled graph declares the SOURCE only (the children
    are runtime-forked, never compiled nodes). The family key is what
    the stranded-check compares."""
    if ".item" in step_key:
        return step_key.split(".item", 1)[0]
    return step_key


def stranded_lines(
    run_node_keys: Sequence[str],
    registry_node_keys: Sequence[str],
    *,
    workflow: str,
    pg_provider_ref: str | None = None,
) -> list[str]:
    """the VERSIONING WEDGE'S SURFACE (the timer hardening's fix 5 —
    the surface, not the semantics): the run's node inventory vs the
    CURRENT registry's compiled graph — a run node neither the registry
    nor the compiled graph declares cannot resolve a body. An in-flight
    node that reaches it terminal-fails with ``VanishedNodeError`` (the
    rename/remove redeploy wedge). The lines NAME the stranded nodes,
    state the terminal-failure law and the mid-map mixing read (a redeploy
    mid-map provably mixes v1+v2 results in one run — the
    registry-is-truth contract; the per-node ``jobs.code_version``
    stamps name which side each attempt ran), and give the cancel-then-restart
    remedy.

    Every line names its evidence source (the run's
    node rows vs the --app module's compiled graph); the healthy zero is
    the EMPTY list (no line — a drift-free run renders no section)."""
    registry = set(registry_node_keys)
    stranded = sorted({key for key in run_node_keys if _registry_family_key(key) not in registry})
    if not stranded:
        return []
    shown = ", ".join(stranded[:8])
    if len(stranded) > 8:
        shown += f" … (+{len(stranded) - 8} more)"
    cancel_command = append_shell_option(
        "taskq flows cancel <run_id>", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
    )
    return [
        f"versioning drift: {len(stranded)} node(s) of this run are NOT in the "
        f"current registry's graph for workflow {workflow!r}: {shown} "
        "(source: the run's node rows vs the --app module's compiled graph)",
        "  a node neither the current registry nor the compiled graph declares "
        "cannot resolve a body; when claimed it terminal-fails with "
        "VanishedNodeError (the rename/remove redeploy wedge)",
        "  a mid-map redeploy also MIXES code versions in one run (the "
        "registry-is-truth contract): the per-node stamps (jobs.code_version) "
        "name which side of the drift each attempt ran",
        f"  remedy: cancel the run — {cancel_command} — and re-run on "
        "the current code under a new run key",
    ]


def code_version_drift_lines(
    stamps: Sequence[tuple[str, str | None]],
) -> list[str]:
    """the STAMPS' DRIFT FACE (the surface, the
    stamps are the data): a run whose node rows carry >1 DISTINCT
    ``code_version`` was redeployed mid-flight — the run mixes pre- and
    post-deploy attempts, and the operator sees it here, from the run's
    own rows (no ``--app`` door needed: the stamps ride the rows).

    the OUTPUT CONTRACT (the stranded face's own — one coherent drift
    section): every line names its evidence source (the run's node rows'
    ``jobs.code_version``); the multi-hash nodes are named WITH their
    hashes (a map family whose rows straddle the deploy names both
    sides); the healthy zero is the EMPTY list (a single-stamp run
    renders no section)."""
    by_key: dict[str, set[str]] = {}
    for step_key, version in stamps:
        if version is None:
            continue
        by_key.setdefault(step_key, set()).add(version)
    distinct = sorted({v for versions in by_key.values() for v in versions})
    if len(distinct) < 2:
        return []
    multi = sorted(key for key, versions in by_key.items() if len(versions) > 1)
    lines = [
        f"code-version drift: {len(distinct)} distinct stamps on this run's rows "
        f"(source: the node rows' jobs.code_version — the record): "
        + " ".join(f"{v[:12]}…" for v in distinct[:4])
        + (" …" if len(distinct) > 4 else ""),
    ]
    if multi:
        shown = ", ".join(f"{key} ({'/'.join(sorted(by_key[key])[:3])})" for key in multi[:8])
        if len(multi) > 8:
            shown += f" … (+{len(multi) - 8} more)"
        lines.append(
            f"  multi-hash nodes: {shown} — a redeploy landed mid-family (the "
            "map's rows straddle the deploy)"
        )
    lines.append(
        "  the run mixes pre- and post-deploy attempts; if the mix matters, "
        "cancel + re-run on the current code under a new run key"
    )
    return lines


def _running_lines(
    nodes: Sequence[FlowNodeRow],
    *,
    now: datetime,
    running_face_after_s: float,
    cap: int = 6,
    pg_provider_ref: str | None = None,
) -> list[str]:
    """A running
    row's AGE, named — a hung body (a long wait inside the step's own
    code) produces no stuck finding (a running row is not a finding), so
    without this face every surface read the hang as a bare '1 running'
    count. The face states the age FACTUALLY (source-named: the jobs
    row's started_at) and names the lease-check remedy that CAN
    distinguish stuck from slow (``job show``'s lease face +
    ``job events``' lock_expired record). A row younger than
    *running_face_after_s* is live work, not a finding — its line would
    be noise on every progress report.

    The reclaim-requires-a-leader marker (the dead-fleet face): a running
    row whose ``lock_expires_at`` has
    passed is the OPPOSITE verdict — the holder is presumed dead and the
    row is RECLAIMABLE, but the reclaim sweep runs only under a leader:
    with the fleet down nothing ever stamps the row (a sweep-stamp face
    would lie by absence), so the marker is DERIVED from the row's own
    lease column — the operator's 'is this work slow or is everyone
    dead' is answerable from the surface alone."""
    out: list[str] = []
    for n in nodes:
        if n.status != "running":
            continue
        if n.lock_expires_at is not None:
            expires = (
                n.lock_expires_at
                if n.lock_expires_at.tzinfo
                else n.lock_expires_at.replace(tzinfo=UTC)
            )
            if expires < now:
                lapsed_s = max(int((now - expires).total_seconds()), 0)
                lapsed = f"{lapsed_s // 3600:02d}:{(lapsed_s % 3600) // 60:02d}:{lapsed_s % 60:02d}"
                out.append(
                    f"  {n.step_key}: RECLAIMABLE, awaiting a leader — the lease "
                    f"lapsed {lapsed} ago (source: the jobs row's lock_expires_at): "
                    "the holder is presumed DEAD — this is 'the fleet is dead', "
                    "not 'the work is slow'. The reclaim sweep repends (or "
                    "crashes) the row within TASKQ_SWEEP_INTERVAL (default 30s) "
                    "once a leader is up; with no leader the row waits"
                )
                if n.job_id:
                    events_command = append_shell_option(
                        f"taskq job events {n.job_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
                    )
                    out.append(
                        "       remedy: bring a worker up — the leader's reclaim "
                        "sweep repends it within TASKQ_SWEEP_INTERVAL; the "
                        f"death's record: {events_command}"
                    )
                continue
        if n.started_at is None:
            continue
        started = n.started_at if n.started_at.tzinfo else n.started_at.replace(tzinfo=UTC)
        age_s = (now - started).total_seconds()
        if age_s < running_face_after_s:
            continue
        age = f"{int(age_s // 3600):02d}:{int((age_s % 3600) // 60):02d}:{int(age_s % 60):02d}"
        clock = started.strftime("%H:%M:%S")
        if n.job_id:
            show_command = append_shell_option(
                f"taskq job show {n.job_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
            )
            events_command = append_shell_option(
                f"taskq job events {n.job_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
            )
            out.append(
                f"  {n.step_key}: RUNNING for {age} (since {clock} UTC · source: the "
                "jobs row's started_at) — this face cannot tell stuck from slow; "
                f"the lease check names the holder: {show_command} "
                f"+ {events_command}"
            )
        else:
            out.append(
                f"  {n.step_key}: RUNNING for {age} (since {clock} UTC · source: the "
                "jobs row's started_at)"
            )
    if len(out) > cap:
        out = out[:cap]
        out.append(f"  ... and {len(out)} more running row(s) — see the run explorer")
    return out


@dataclass(frozen=True, slots=True)
class FlowRunHoldRow:
    """One root-coupled reservation hold of a run: a ``reservation_slots`` row
    whose ``job_id`` is the run's root and whose lease columns are NULL (the
    seat the run owns for its whole life, see ``_run_reservations``)."""

    bucket_name: str
    slot_index: int
    acquired_at: datetime | None = None


def run_reservation_lines(
    run_reservations: Sequence[str] | None,
    holds: Sequence[FlowRunHoldRow] | None,
    *,
    now: datetime | None = None,
) -> list[str]:
    """The run's strict-exclusion section: what it declared, and what it holds.

    A run that adopted ``run_reservations`` renders its declared buckets and,
    for each live root-coupled hold, the bucket, the slot and how long it has
    held it (the ``acquired_at`` stamp the lifecycle maintains). A run that
    declared none renders NOTHING — the section is an addition, never a change
    to an ordinary run's report. A declared run with no hold yet says so
    explicitly: "holds none" is STATE, not a blank line.
    """
    declared = list(run_reservations or ())
    if not declared:
        return []
    lines = [
        "run_reservations: "
        + ", ".join(declared)
        + " (run-scoped strict exclusion; source: the root row's stamp)"
    ]
    if not holds:
        lines.append(
            "  holds: none — no node has been admitted under the run's seats yet "
            "(or the run already released them)"
        )
        return lines
    clock = now if now is not None else datetime.now(UTC)
    for hold in holds:
        if hold.acquired_at is None:
            lines.append(f"  holds {hold.bucket_name} slot {hold.slot_index}")
            continue
        acquired = (
            hold.acquired_at if hold.acquired_at.tzinfo else hold.acquired_at.replace(tzinfo=UTC)
        )
        age_s = max(int((clock - acquired).total_seconds()), 0)
        age = f"{age_s // 3600:02d}:{(age_s % 3600) // 60:02d}:{age_s % 60:02d}"
        lines.append(
            f"  holds {hold.bucket_name} slot {hold.slot_index} "
            f"(acquired {acquired.strftime('%H:%M:%S')} UTC, age {age})"
        )
    return lines


#: The terminals retry cannot re-arm: ``RETRY_NODE_CAS_SQL_TEMPLATE`` matches
#: ``status = 'failed'`` only.
_UNREOPENABLE_TERMINALS: Final[frozenset[str]] = frozenset({"crashed", "abandoned"})
#: Statuses in which a barrier's source can still complete, so an unrelated
#: failed branch's retry (which reopens the root and the flow-scoped barrier)
#: is a real remedy.
_RECOVERABLE_SOURCE_STATUSES: Final[frozenset[str]] = frozenset(
    {"succeeded", "pending", "scheduled", "running"}
)


def _static_row(
    rows_by_key: dict[str, list[FlowNodeRow]], step_key: str | None
) -> FlowNodeRow | None:
    """Return the static (``map_index IS NULL``) row for *step_key*, if present."""
    if not step_key:
        return None
    return next((row for row in rows_by_key.get(step_key, ()) if row.map_index is None), None)


def _barrier_chain_rows(
    barrier: FlowNodeRow, rows_by_key: dict[str, list[FlowNodeRow]]
) -> list[FlowNodeRow]:
    return [row for key in barrier.barrier_step_keys for row in rows_by_key.get(key, ())]


def barrier_recovery_steps(nodes: Sequence[FlowNodeRow]) -> dict[str, tuple[str, ...]]:
    """Per barrier step key, the step keys whose retry actually re-arms it.

    The mapping is the *retry write set's* own facts, not a run-wide guess:

    * a ``failed`` barrier is re-armed by retrying itself (the CAS matches the
      barrier row and the closure reopens its consumers);
    * a ``failed_parent`` barrier is re-armed only through the ``failed_step``
      stamped on the episode, and only while that row is still ``failed`` and
      no known source/chain disposition already forecloses release — an
      unrelated failed sibling cannot reopen it;
    * a ``flow_dead`` barrier (an *unrelated* branch terminalised the root) is
      re-armed when the retry reopens the root, so the remedy is the failed
      step keys inside its own recovery unit: the static source row and every
      row of its chain. A source or chain row retry cannot re-open
      (``cancelled``/``crashed``/``abandoned``, or absent) leaves no shipped
      remedy at all; only a source that already succeeded or is still live
      lets an ordinary failed branch stand in for the remedy.

    An empty tuple means "no shipped retry recovers this barrier"; it never
    falls open to the run's other failed rows, because retrying one of those
    would leave the barrier armed with nothing able to settle it.
    """
    failed_steps = {n.step_key for n in nodes if n.status == "failed"}
    rows_by_key: dict[str, list[FlowNodeRow]] = {}
    for node in nodes:
        rows_by_key.setdefault(node.step_key, []).append(node)
    referenced = {key for node in nodes for key in node.post_barrier_keys}
    recovery: dict[str, tuple[str, ...]] = {}
    for barrier in nodes:
        if barrier.barrier_source is None and barrier.step_key not in referenced:
            continue
        if barrier.status == "failed":
            recovery[barrier.step_key] = (
                (barrier.step_key,) if barrier.step_key in failed_steps else ()
            )
        elif barrier.blocking_reason == "failed_parent":
            owner = barrier.failed_step
            source = _static_row(rows_by_key, barrier.barrier_source)
            chain_rows = _barrier_chain_rows(barrier, rows_by_key)
            source_foreclosed = (
                source is not None
                and source.status not in _RECOVERABLE_SOURCE_STATUSES | {"failed"}
            )
            chain_foreclosed = any(row.status in _UNREOPENABLE_TERMINALS for row in chain_rows)
            recovery[barrier.step_key] = (
                (owner,)
                if owner is not None
                and owner in failed_steps
                and not source_foreclosed
                and not chain_foreclosed
                else ()
            )
        elif barrier.blocking_reason == "flow_dead" and barrier.barrier_source is not None:
            recovery[barrier.step_key] = _flow_dead_recovery_steps(
                barrier, rows_by_key, failed_steps
            )
        else:
            # An armed barrier waits on real work, and a row whose episode has
            # already been cleared has nothing to re-arm.
            recovery[barrier.step_key] = ()
    return recovery


def _flow_dead_recovery_steps(
    barrier: FlowNodeRow,
    rows_by_key: dict[str, list[FlowNodeRow]],
    failed_steps: set[str],
) -> tuple[str, ...]:
    """The retry set for a ``flow_dead`` barrier: its own source + chain rows."""
    source = _static_row(rows_by_key, barrier.barrier_source)
    if source is None or source.status not in _RECOVERABLE_SOURCE_STATUSES | {"failed"}:
        return ()
    chain_rows = _barrier_chain_rows(barrier, rows_by_key)
    # A crashed/abandoned chain row can never be re-opened, so the barrier can
    # never settle: prescribing a retry would send the operator to a command
    # that cannot restore the run.
    if any(row.status in _UNREOPENABLE_TERMINALS for row in chain_rows):
        return ()
    required = {row.step_key for row in (source, *chain_rows) if row.status == "failed"}
    if required:
        return tuple(sorted(required))
    if source.status in _RECOVERABLE_SOURCE_STATUSES:
        # The source still completes (or already has), so retrying an ordinary
        # failed branch reopens the root and lets the settle re-arm the barrier.
        return tuple(sorted(failed_steps))
    return ()


def _barrier_can_progress_without_retry(
    owner: FlowNodeRow, rows_by_key: dict[str, list[FlowNodeRow]]
) -> bool:
    """Whether a referenced barrier can finish on its own without a retry.

    A barrier that already succeeded or is claimable/running with no fence
    satisfies its consumer; an armed ``chain_barrier`` counts only when its
    static source can still complete and no chain row has reached a failure or
    unreopenable terminal that will fence it on the next settle.
    """
    if owner.status not in _RECOVERABLE_SOURCE_STATUSES:
        return False
    if owner.blocking_reason is None:
        return True
    if owner.blocking_reason != BLOCKING_REASON_CHAIN_BARRIER:
        return False
    source = _static_row(rows_by_key, owner.barrier_source)
    if source is None or source.status not in _RECOVERABLE_SOURCE_STATUSES:
        return False
    chain_rows = _barrier_chain_rows(owner, rows_by_key)
    return not any(
        row.status in _UNREOPENABLE_TERMINALS or row.status == "failed" for row in chain_rows
    )


def format_flow_status(
    *,
    run_id: str,
    workflow: str,
    root_status: str,
    nodes: Sequence[FlowNodeRow],
    cancel_in_flight: bool = False,
    registry_node_keys: Sequence[str] | None = None,
    code_version_stamps: Sequence[tuple[str, str | None]] | None = None,
    run_reservations: Sequence[str] | None = None,
    run_holds: Sequence[FlowRunHoldRow] | None = None,
    now: datetime | None = None,
    running_face_after_s: float = 60.0,
    pg_provider_ref: str | None = None,
) -> list[str]:
    """`flows status <run_id>`'s report lines.

    The order is: the header (the run's identity + the DERIVED status),
    the counts (with their source), the running face (each long-running
    row's age + the lease-check remedy — the stuck-vs-slow seam), the
    stuck nodes' why-stuck lines (the explain seam), the one coherent
    versioning-drift section — stranded nodes (only when
    *registry_node_keys* is given via ``--app``) plus ``code_version``
    stamp drift (when the run's rows carry >1 distinct ``code_version`` —
    the stamps are the data, no ``--app`` needed) — then the remedy footer.
    A run that adopted ``run_reservations`` carries its strict-exclusion
    section (what it declared, what it currently holds) right after the
    counts; every other run's report is byte-identical to before. The root
    row's own status is reported as a cache of the derived node state.

    *pg_provider_ref* is threaded into every copy-pasteable remedy (and the
    running face's lease check), so pasting one re-selects the credential
    provider this command resolved with.
    """
    derived = derive_flow_status(nodes) if nodes else "pending"
    lines = [
        f"run {run_id}",
        f"workflow: {workflow or '(unrecorded)'}",
        f"status: {derived}  (derived from the node rows; the root row caches {root_status!r})",
    ]
    if registry_node_keys is not None and nodes:
        lines.extend(
            stranded_lines(
                [n.step_key for n in nodes],
                registry_node_keys,
                workflow=workflow,
                pg_provider_ref=pg_provider_ref,
            )
        )
    if code_version_stamps:
        lines.extend(code_version_drift_lines(code_version_stamps))
    if cancel_in_flight:
        lines.append("cancel: IN FLIGHT (the row's cancel_requested_at is set)")
    if not nodes:
        # #673's rule. an honest degraded line, never a blank section that
        # reads as a healthy zero.
        list_command = append_shell_option(
            "taskq flows list", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
        )
        lines.append(
            "nodes: none yet (source: jobs rows by metadata.flow_id — the run "
            "was created but its nodes are not inserted, or the id names no run)"
        )
        lines.append(f"       remedy: check the id — {list_command} shows the recent runs")
        # The run's exclusion is a property of the RUN, not of its node rows: a
        # guarded run whose nodes are not inserted yet still declared (and may
        # hold) its seats, and that is exactly the "why is the bucket full"
        # question this face answers.
        lines.extend(
            run_reservation_lines(
                run_reservations,
                run_holds,
                now=now if now is not None else datetime.now(UTC),
            )
        )
        return lines
    counts = ", ".join(f"{c} {s}" for s, c in _counts_by_status(nodes))
    lines.append(f"nodes: {len(nodes)} — {counts} (source: jobs rows by metadata.flow_id)")
    lines.extend(
        run_reservation_lines(
            run_reservations,
            run_holds,
            now=now if now is not None else datetime.now(UTC),
        )
    )
    # the running face — before the stuck lines: a hung body's row is
    # 'running', which no stuck arm ever names.
    running_face = _running_lines(
        nodes,
        now=now if now is not None else datetime.now(UTC),
        running_face_after_s=running_face_after_s,
        pg_provider_ref=pg_provider_ref,
    )
    lines.extend(running_face)
    # The stuck section is bounded (the admin's timeline-truncation
    # convention): a 1000-child map's 3 failures name themselves; a
    # 500-child stuck map would otherwise flood the operator's terminal —
    # the remainder is counted, never silently dropped.
    # Only the failed_step stamped on a row's fenced barrier can reopen its
    # failed_parent fence, and a flow_dead barrier re-arms only through its own
    # source/chain set: a run-wide failed sibling is never a remedy for a
    # barrier outside the retry's write set.
    retryable_steps = sorted({n.step_key for n in nodes if n.status == "failed"})
    recovery = barrier_recovery_steps(nodes)
    rows_by_key: dict[str, list[FlowNodeRow]] = {}
    for node in nodes:
        rows_by_key.setdefault(node.step_key, []).append(node)
    stuck: list[str] = []
    for n in nodes:
        node_retryable = retryable_steps
        if n.post_barrier:
            owner_keys = n.post_barrier_keys or (n.step_key,)
            owners = [_static_row(rows_by_key, key) for key in owner_keys]
            if any(
                owner is None
                or (
                    not recovery.get(key)
                    and not _barrier_can_progress_without_retry(owner, rows_by_key)
                )
                for key, owner in zip(owner_keys, owners, strict=True)
            ):
                # A fan-in consumer needs EVERY referenced barrier to release.
                # One unrecoverable required barrier vetoes the partial remedy.
                node_retryable = []
            else:
                node_retryable = sorted(
                    {key for owner in owner_keys for key in recovery.get(owner, ())}
                )
        stuck.extend(
            stuck_lines(
                n,
                run_id,
                root_status=root_status,
                retryable_steps=node_retryable,
                pg_provider_ref=pg_provider_ref,
            )
        )
    stuck_cap = 12
    lines.extend(stuck[:stuck_cap])
    if len(stuck) > stuck_cap:
        holds_command = append_shell_option(
            f"taskq flows holds {run_id}", PG_CREDENTIAL_PROVIDER_FLAG, pg_provider_ref
        )
        lines.append(
            f"  ... and {len(stuck) - stuck_cap} more stuck row(s) — narrow with "
            f"{holds_command} or the admin's run explorer"
        )
    if not stuck:
        lines.append("next: nothing is stuck — the run is progressing or terminal")
    return lines


def format_holds(
    holds: Sequence[HoldContext],
    *,
    run_id: str | None = None,
    pg_provider_ref: str | None = None,
) -> list[str]:
    """`flows holds <run_id>`'s report lines — the operator's "what is
    this run waiting on" answer. the EMPTY SNAPSHOT: a run with zero
    pending holds prints the honest line (a healthy zero is STATE — it
    must say so, not render blank)."""
    if not holds:
        where = f" for run {run_id}" if run_id else ""
        return [
            f"holds: none pending{where} (source: wf_signals rows with status = 'held')",
            "       that is a healthy zero — nothing in this run waits on a human",
        ]
    lines = [f"holds: {len(holds)} pending (source: wf_signals rows with status = 'held')"]
    for h in holds:
        deadline = f" · deadline {h.expires_at}" if h.expires_at is not None else " · no deadline"
        lines.append(
            f"  hold {h.hold_id} — gate {h.signal_name} · node {h.node_key}"
            f" · epoch {h.hold_epoch}{deadline}"
        )
        if h.reason:
            lines.append(f"    reason: {_bounded_line(h.reason)}")
        resolve_command = append_shell_option(
            f"taskq flows resolve {h.hold_id} '<decision json>'",
            PG_CREDENTIAL_PROVIDER_FLAG,
            pg_provider_ref,
        )
        lines.append(f"    remedy: {resolve_command}")
    return lines


def format_flow_list(rows: Sequence[FlowListRow]) -> list[str]:
    """`flows list`'s report lines — the recent runs with their DERIVED
    statuses. the EMPTY SNAPSHOT: no runs recorded yet → the honest line."""
    if not rows:
        return [
            "runs: none yet (source: jobs rows where step_key = '__flow__')",
            "      a fresh install or a schema with no workflow runs yet is not an "
            "error — trigger one from your app or the demo",
        ]
    lines = [f"runs: {len(rows)} (source: jobs rows where step_key = '__flow__', newest first)"]
    for r in rows:
        lines.append(
            f"  {r.run_id}  {r.derived:<10} root={r.root_status:<10} "
            f"nodes={r.nodes_total:<4} {r.workflow}  {r.created_at}"
        )
    return lines


def parse_decision(raw: str) -> dict[str, object]:
    """The resolve/signal payload's parse: a JSON object in, a dict out;
    anything else raises the named error the operator SEES (the caller
    turns it into exit 1 — the CLI's refusal shape, never a traceback)."""
    try:
        parsed = _json_loads(raw)
    except ValueError as exc:
        raise ValueError(f"the decision is not valid JSON: {exc}") from None
    if not isinstance(parsed, dict):
        raise ValueError(
            f"the decision must be a JSON object, got {type(parsed).__name__}: {raw[:80]}"
        )
    return cast(dict[str, object], parsed)


def gate_models_for(app: Any, workflow: str, node_key: str) -> tuple[type[BaseModel], ...]:
    """The bound gates' payload models for one node (the typed door's
    runtime half — the compile bound them at the gate; the CLI loads
    the app and reads the same registry, never a second one)."""
    compiled = app.get(workflow)
    decl = compiled.nodes[node_key]
    models: list[type[BaseModel]] = []
    for gate in decl.gates:
        models.extend(gate.payload_models)
    return tuple(models)


def validate_gate_payload(
    models: Sequence[type[BaseModel]],
    signal_name: str,
    payload: dict[str, object],
    *,
    fallback_all: bool = False,
) -> tuple[dict[str, object] | None, str | None]:
    """The typed door's shared core — the CLI's and the admin's one
    validation body: split the hold's signal name on ``|``, take the
    bound gate models that name it, and validate *payload* against the
    candidates in turn; the first acceptance wins and its
    ``model_dump(mode="json")`` is the delivered shape.

    The candidate policy is the two surfaces' DELIBERATE divergence,
    carried by *fallback_all*: the CLI resolves the gates for the run's
    named workflow and REFUSES when no bound model names the signal (the
    shapes cannot match is the operator's answer); the admin loops every
    mounted workflow — it cannot know the run's — and FALLS BACK TO ALL
    BOUND MODELS when none names the signal.

    Returns ``(dump, None)`` on acceptance.  On refusal:
    ``(None, refusal_text)`` — *refusal_text* is the full refusal
    sentence the caller renders in its own error shape (the CLI's
    ``typer.echo`` + exit 1, the admin's HTTP 422 detail, which its
    audited wrapper records verbatim).  Each surface's established
    wording rides the same flag as the policy it belongs to: the CLI's
    pydantic refusal names the signal, the admin's does not.
    """
    members = signal_name.split("|")
    candidates = [m for m in models if m.__name__ in members]
    if not candidates:
        if fallback_all:
            candidates = list(models)
        else:
            return None, (
                f"the hold declares signal {signal_name!r} but the node's bound gates are "
                f"{[m.__name__ for m in models]} — the shapes cannot match"
            )
    errors: list[str] = []
    for model in candidates:
        try:
            validated = model.model_validate(payload)
        except ValidationError as exc:
            errors.append(
                f"{model.__name__}: "
                + "; ".join(
                    f"{'.'.join(str(loc) for loc in e['loc'])}: {e['msg']}" for e in exc.errors()
                )
            )
            continue
        dumped: dict[str, object] = validated.model_dump(mode="json")
        return dumped, None
    lead = (
        "pydantic refused the payload"
        if fallback_all
        else f"pydantic refused the payload for signal {signal_name!r}"
    )
    return None, f"{lead}: " + " | ".join(errors)

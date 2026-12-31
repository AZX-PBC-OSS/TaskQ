"""CHILD FLOWS — ``ctx.spawn_flow`` + the join hold: a step
spawns a SUB-FLOW (a REAL flow — its own run rows; the run explorer sees
it, the admin operates it, the CLI lists it) and JOINS its terminal (the
HITL machinery's own shape: the wait IS a hold; the child's terminal
event is the hold's resolver; the wake arm delivers + resumes; the sweep
belt reaps the orphaned waiter).

Maintainer note: the compatibility facade at
``src/taskq/workflows/_childflow.py`` carries the same 15-name ``__all__``
and must stay in sync when adding public child-flow exports.

the SPAWN = the child's ``create_flow`` inside the parent's step — the
create-seam's one-transaction law respected BY CONSTRUCTION (the child's
root + static nodes + edges + ROOT_START land in the child create's own
transaction; the parent's step never wraps it in a second one).

The spawn's run key is
``childflow:{parent_flow_id}:{node_key}:{slot}`` — in a loop body the node
segment is ``{node_key}.iter{i}`` (the iteration's ledger key), and on a
map item it is ``{node_key}.item{m}`` (the sibling's ``map_index``; map
items share one ``step_key``) — under the child's own
``workflow-run:<child name>`` scope — the run-key arbiter is the rememberer.
The SLOT is the spawn site's identity, STABLE ACROSS RETRIES: the body
re-executes from the top (the hold's resume, the retry's reclaim) and
re-derives the same keys — the arbiter conflict ADOPTS the same child,
never a duplicate (the retry-completion census's law, at the flow
boundary). A terminal child adopted as-is is the deterministic replay:
the retried body re-decides off the same terminal child.

The per-claim spawn cursor on the executing node's
row (``metadata.spawn_slot_{attempt}`` holds the claim's ``claim_epoch``
beside the counter): every live claim's execution, including a re-claim at a
refunded attempt number (a ``Snooze``, the lost-claim refund), restarts at
slot 0, so the re-run re-derives the same slots and the arbiter adopts. A
stale execution (an older epoch, a missing row, or a node no longer running)
is fenced before any cursor write, so it neither advances nor re-slots on the
successor's row; a still-running claim that carries a cancel mark refuses the
spawn and settles cancelled. A loop's iterations run on the loop node's own
row under one claim, so each iteration keeps its own cursor
(``spawn_slot_{attempt}.iter{i}``) and its own run keys: a resume or a
deferral that re-runs iteration k restarts at k's slot 0 and adopts k's
children. A map item is its OWN job row, so its cursor is already per-sibling;
the run key carries the item (``{node_key}.item{m}``) because its siblings
share one ``step_key``. An explicit ``key=`` overrides the slot (the author's
identity, never scoped to an iteration) and may not be a bare decimal string:
that spelling is byte-identical to the slot segment, so the spawn refuses
it.

The parent's node row
carries the child's flow id (``metadata.child_flows`` — the idempotent
ensure-append, dedup'd: an adoption re-run never duplicates the
receipt); the child's ROOT row carries the parent's
(``parent_flow_id`` / ``parent_node_id`` / ``parent_step_key`` — riding
the create's one transaction via ``create_flow(root_metadata_extra=…)``,
never a post-create UPDATE that would re-open the orphan window).

the JOIN = the HOLD (the hold machinery, the ``Decision | Expired``
pattern's sibling): the join site registers a hold on the PARENT's node
(signal ``__child__:{child_flow_id}``, the declared result model as the
payload contract — the contract is mandatory at hold time), marks the
ledger ``awaited``, and raises :class:`NodeHeldError` — the held
representation (pending + the deadline + the signal row as truth; no
terminal, no ledger failure), the worker releases the slot. The child's
terminal is the hold's RESOLVER: :func:`sweep_child_joins` (a sweep arm,
wired after the root-maintain leg) CAS-delivers the held join, resumes
the parent node, and broadcasts :data:`CHILD_TERMINAL_CHANNEL` (the
transport — the pointer-only payload). The resumed body re-executes from
the top; the join site reads the CHILD ROW first (the row is the truth)
and returns the CLOSED UNION member:

* ``ChildOk(result=…)`` — the child's typed result decoded into the
  parent's body (the typed result face at the flow boundary);
* ``ChildFailed`` — the child terminal-failed (or its rows are GONE —
  the fail-close face; never a silent swallow, never a raised error:
  the body's own arm decides);
* ``ChildCancelled`` — the child was cancelled (the cascade: the
  parent's cancel walks the receipts and cancels each child —
  ``cancel_workflow_run``'s extension);
* ``Expired`` — the join's patience expired (the hold deadline armed by
  ``wait(timeout_s=…)``; fires once per abandoned row per execution so an
  expired wait never loops into re-holding indefinitely). The replay slot is
  one per node row and attempt,
  not one per child: when one execution observes two expired children, a
  deliberate re-wait on the FIRST replays ``Expired`` again instead of
  minting a new hold.

The wait returns
``ChildOutcome[M] | Expired`` — a body that matches only the ``ChildOk``
arm falls through and reds against its declared return; a body that
bare-unwraps reds the attribute.
"""

from __future__ import annotations

import re
import types
from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar, Final, Protocol, cast, get_origin

from pydantic import BaseModel, ValidationError

from taskq._ids import new_uuid
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.workflows._machinery import machinery_checkout, machinery_region, machinery_statement
from taskq.workflows._sql_status import ordinary_member_predicate
from taskq.workflows.api._ctx_wait import (
    Expired,
    HoldMintFencedError,
    NodeHeldError,
    read_claim_marker,
    require_claim_epoch,
    write_claim_marker,
)
from taskq.workflows.api._runner_codec import decode_result_with_detail
from taskq.workflows.api._runner_errors import (
    RunReservationAncestorConflictError,
    WorkflowResultDetailUnavailableError,
    WorkflowRunError,
)
from taskq.workflows.api._sql_runner import render_sql

if TYPE_CHECKING:
    import asyncpg

    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows.api._app import CompiledWorkflow, WorkflowSymbol

__all__ = [
    "DEFAULT_SPAWN_MAX_DEPTH",
    "ChildCancelled",
    "ChildFailed",
    "ChildFlowLostError",
    "ChildHandle",
    "ChildOk",
    "ChildOutcome",
    "ChildResultContractError",
    "ChildWorkflowNoTerminalError",
    "ChildWorkflowUnknownError",
    "SpawnDepthExceededError",
    "SpawnKeyReservedError",
    "SpawnResultModelError",
    "SpawnRootNotLiveError",
    "SpawnTargetNotAWorkflowError",
]

from taskq.workflows.api._hitl import CHILD_JOIN_SIGNAL_PREFIX

#: An author key shaped exactly like the unkeyed run key's slot segment. The
#: keyed derivation splices the author's string into the same position the
#: unkeyed one fills with ``int(slot)``, so this shape aliases the node's
#: first unkeyed spawn (a plain node with two spawn sites hands one caller
#: the other's child). The spawn refuses it; every other key keeps its
#: byte-identical run key.
_BARE_DECIMAL_KEY_RE: Final = re.compile(r"[0-9]+")


class ChildWorkflowUnknownError(RuntimeError):
    """``ctx.spawn_flow`` named a workflow the registry does not carry. This
    is the typed refusal (the registration door, ``app.get(name)``, is the only
    body source).

    Raised directly for an unregistered name, and the base of the more
    specific target refusals, so ``except ChildWorkflowUnknownError:`` keeps
    matching every spawn target refusal."""


class ChildWorkflowNoTerminalError(ChildWorkflowUnknownError):
    """``ctx.spawn_flow`` named a child workflow that is registered and
    compiled in this process but declares no terminal node. The join could
    never read a result, so the spawn refuses before any child row or spawn
    cursor is written.

    This is a deterministic authoring failure: within a process, re-running
    cannot give the compiled graph a terminal, so the refusal spends no retry
    budget and writes one failed ledger row (``jobs.attempt`` reads the claim
    ordinal, which a prior hold's resume increments, so it is not always 1),
    with this class on the record and no ``on_exhaustion`` effect. During a
    mixed-version rolling deploy that adds a terminal to a previously
    terminal-less child, an in-flight parent landing on an older worker fails
    deterministically without retrying onto a newer worker.

    It is distinct from its base :class:`ChildWorkflowUnknownError` because the
    workflow is neither unknown nor missing, and reusing that class would
    record a registered workflow as unregistered. The remedy is to give the
    child workflow a terminal (return its step promise, or ``build(...)`` it)
    rather than sinking it."""


class SpawnTargetNotAWorkflowError(ChildWorkflowUnknownError):
    """``ctx.spawn_flow`` was handed a callable that is not a workflow
    symbol: it carries no registered name (its builder was never decorated
    with ``@app.workflow``), so the spawn has nothing to resolve.

    A DETERMINISTIC authoring failure (the ladder's own routing): no retry
    can decorate the builder, so the refusal spends no retry budget and no
    ``on_exhaustion`` effect fires. Distinct from its base
    :class:`ChildWorkflowUnknownError`, whose unregistered-NAME face keeps
    the rolling deploy's retry tolerance: a decorated target may simply not
    be imported on this worker yet, a symbol-less callable never will be.
    The remedy: decorate the child's builder with ``@app.workflow`` (or pass
    the registered workflow name)."""


class ChildFlowLostError(RuntimeError):
    """The retention-respawn fail-close: the parent's resume found a
    dangling child pointer, where the parent's row still names a child flow
    whose rows are gone (the retention purge must walk the parent links
    first).

    A dangling pointer must fail the run, never respawn: re-minting a fresh
    child would run the child's side effects (emails, payments) twice while
    the parent run reads succeeded, which is fabricated health. The spawn
    refuses: the dangling pointer is the failure, and the run terminal-fails
    with this class on the record, never a silent respawn. This is a
    deterministic failure, because re-running cannot restore the purged
    rows."""


class SpawnDepthExceededError(ValueError):
    """The depth bound on spawns. The spawn's ancestor walk (the rows'
    ``parent_flow_id`` links, with cycle detection folded into the same walk)
    reached the declared max depth, so a self-spawning flow cannot mint a
    generation per sweep tick forever and a corrupted cyclic parent link
    cannot run the walk forever either.

    This is a deterministic authoring failure: re-running cannot shrink the
    ancestor chain, so the retry ladder never burns and the node terminal-fails
    with this class on the record. The remedy is to bound the fan-out (raise
    ``max_depth=`` at the spawn site, or flatten the recursion into a loop over
    a ledgered step)."""


class SpawnResultModelError(TypeError):
    """``ctx.spawn_flow(result=…)`` is not a pydantic model subclass (bare
    ``BaseModel`` is refused too), or is a model class pydantic cannot
    render the hold's JSON schema for. That class is the child's typed
    result contract, which the join's hold schema and the ChildOk decode
    read. A DETERMINISTIC authoring failure: refused before the slot claim
    and the child create, the retry ladder never burns."""


class ChildResultContractError(ValueError):
    """The child terminal-succeeded but its result does not satisfy the
    parent's declared ``result=`` model. The decode door re-raised pydantic's
    ``ValidationError`` as this class. This is a deterministic authoring
    failure: the child's terminal row is the truth, so every attempt re-reads
    the same undecodable result and the retry ladder never burns. The remedy
    is to pass the child's own result model at the spawn site."""


class SpawnKeyReservedError(ValueError):
    """``ctx.spawn_flow(key=...)`` named a bare decimal string (``"0"``,
    ``"12"``), a spelling the unkeyed derivation owns as its slot segment.

    The keyed run key ``childflow:{flow}:{node}:{key}`` and the unkeyed
    ``childflow:{flow}:{node}:{int(slot)}`` are one string for such a key,
    so it would alias the node's first unkeyed spawn (or a numeric keyed
    site's) and hand a caller another site's child. This is a deterministic
    authoring failure: re-executing cannot change the key, so the node
    terminal-fails with this class on the record. It subclasses
    ``ValueError`` so callers that guarded the earlier refusal shape keep
    working. The remedy is to give the key an unmistakable shape
    (``f"item-{i}"``) or drop ``key=`` to use the slot."""


class SpawnRootNotLiveError(WorkflowRunError):
    """``ctx.spawn_flow`` was called from a run whose ``__flow__`` root is no
    longer live: cancelled, another terminal status, or missing.

    A cancelled or terminal run cannot mint children: its cancellation walk
    has already read (or will never walk again) the lineage, so a new child
    would be an orphan outside the cancellation promise. The refusal is
    deterministic (re-running cannot revive the root), so the retry ladder
    never burns its budget on it. The remedy is to spawn from a live step of
    a running flow or start a new run."""

    def __init__(
        self,
        *,
        flow_id: object,
        status: str | None,
        child_workflow: str | None = None,
    ) -> None:
        self.flow_id = flow_id
        self.status = status
        self.child_workflow = child_workflow
        target = (
            f" for child {_display_spawn_name(child_workflow)}"
            if child_workflow is not None
            else ""
        )
        state = f"status {status!r}" if status is not None else "its __flow__ root row is missing"
        super().__init__(
            f"ctx.spawn_flow{target} from flow {flow_id} refused: the spawning root "
            f"is not live ({state}); a cancelled or terminal run cannot mint a "
            "child flow. Spawn from a live step of a running flow or start a new run."
        )


class SpawnClaimFencedError(Exception):
    """INTERNAL control-flow unwind: the spawn slot claim or the parent-node
    guard matched no live claim at the executing ``claim_epoch``: the node
    row is missing, its ``claim_epoch`` moved on, or it is no longer running.
    Nothing was written (no slot cursor advance, no child root, no receipt),
    so the runner unwinds the stale attempt as ``"fenced"``, mirroring
    :class:`~taskq.workflows.api._ctx_wait.HoldMintFencedError`. A live claim
    at this epoch that carries a cooperative cancel mark is refused as
    :class:`SpawnClaimCancelMarkedError` and settles ``"cancelled"`` instead.
    Never a ``WorkflowRunError``: the worker translates that family into
    body-unresolvable parking, which a stale claim must not reach."""

    _action: ClassVar[str] = "was fenced"

    def __init__(
        self,
        *,
        flow_id: JobId,
        node_id: JobId,
        claim_epoch: int,
        reason: str,
    ) -> None:
        self.flow_id = flow_id
        self.node_id = node_id
        self.claim_epoch = claim_epoch
        self.reason = reason
        super().__init__(
            f"ctx.spawn_flow on node {node_id} of flow {flow_id} at "
            f"claim_epoch={claim_epoch} {self._action}: {reason}"
        )


class SpawnClaimCancelMarkedError(SpawnClaimFencedError):
    """INTERNAL control-flow unwind: the spawning node still runs at the
    executing ``claim_epoch`` but carries a cooperative cancel mark (the
    column or ``metadata.cancel_phase``). The spawn refuses without side
    effects and the runner settles the live claim as ``"cancelled"`` (keeping
    the peer cause when the cancel came from a peer's failure) rather than
    fencing it as stale."""

    _action: ClassVar[str] = "was refused"


def spawn_claim_fence_leaf(exc: BaseException) -> SpawnClaimFencedError | None:
    """The spawn-claim fence carried by *exc* when it is a direct fence or a
    ``BaseExceptionGroup`` made only of fences; ``None`` for a mixed group or
    any other exception. Explicit ``__cause__`` chains are not followed.

    A group that carries any cancel-marked live-claim leaf returns that leaf,
    so the runner records the cancellation instead of fencing the group."""
    if isinstance(exc, SpawnClaimFencedError):
        return exc
    if not isinstance(exc, BaseExceptionGroup):
        return None
    group = cast("BaseExceptionGroup[BaseException]", exc)
    if group.split(SpawnClaimFencedError)[1] is not None:
        return None
    from taskq.workflows.api._runner_ladder import find_embedded_exception

    cancel_marked = find_embedded_exception(
        group, (SpawnClaimCancelMarkedError,), follow_cause=False
    )
    if cancel_marked is not None:
        return cancel_marked
    return find_embedded_exception(group, (SpawnClaimFencedError,), follow_cause=False)


@dataclass(frozen=True, slots=True)
class SpawnParentGuard:
    """The child-create transaction's parent fence (internal): the spawning
    flow root, the executing node row, and the claim epoch the caller holds.
    ``FlowRunner.create_flow`` locks and verifies these inside its child-root
    transaction so the child cannot commit after the parent's cancel walk and a
    stale claim cannot mint."""

    parent_flow_id: JobId
    parent_node_id: JobId
    claim_epoch: int


@dataclass(frozen=True, slots=True)
class SpawnSlotClaim:
    """The unkeyed spawn's slot-claim request (internal): carried into the
    child-create transaction so the per-claim cursor advance commits or rolls
    back with the child root, after the parent guard has fenced the claim."""

    parent_flow_id: JobId
    parent_node_id: JobId
    node_key: str
    attempt: int
    claim_epoch: int
    loop_iteration: int | None
    map_index: int | None


#: the ancestor chain the spawn walks is bounded here; a deeper fan-out is the
#: typed refusal's, never an unbounded generation machine. A spawn site that
#: genuinely needs more depth declares ``max_depth=`` — the author's identity,
#: recorded on the spawn.
DEFAULT_SPAWN_MAX_DEPTH: Final[int] = 32
"""Default maximum ancestor-chain depth for ``ctx.spawn_flow`` (32 levels)."""


# ── the typed outcome (the closed union's members) ──────────────────────


@dataclass(frozen=True, slots=True)
class ChildOk[G: BaseModel]:
    """The child terminal-succeeded: ``result`` is the child's typed result,
    decoded from the child's terminal node row (the typed result face at the
    flow boundary). The members are in-memory verdicts, never rows: these are
    dataclasses, not pydantic models, and nothing here round-trips the wire."""

    flow_id: str
    result: G


@dataclass(frozen=True, slots=True)
class ChildFailed:
    """The child terminal-failed (or its rows are gone, the fail-close face).
    The verdict is a member, never a raised error: the body's own arm decides
    whether to fail the step, substitute a value, or finish with what it
    has."""

    flow_id: str
    error_class: str
    error_message: str


@dataclass(frozen=True, slots=True)
class ChildCancelled:
    """The child was CANCELLED (the cascade: the parent's cancel walks both
    the child-root lineage and the parent's receipts)."""

    flow_id: str


#: The closed union the checker forces (the ``Decision | Expired``
#: pattern's sibling).
type ChildOutcome[G: BaseModel] = ChildOk[G] | ChildFailed | ChildCancelled
"""The closed child-terminal union in ``ChildHandle.wait()``'s result.

A wait that expires returns :class:`Expired` beside this union, not a fourth
child-terminal member.
"""


# ── the spawn site's typed host (the same seam _ctx_wait spells) ────────


class _SpawnHost(Protocol):
    """The context surface the spawn machinery reads."""

    flow_id: JobId
    job_id: JobId
    node_key: str
    attempt: int
    claim_epoch: int
    _pool: asyncpg.Pool
    _wsql: WorkflowSql
    _ledger_id: JobId | None
    _loop_iteration: int | None
    _map_index: int | None
    #: The context's pool-checkout bound, threaded from the runner that built it.
    _acquire_timeout: float | None


@dataclass(frozen=True, slots=True)
class JoinSite:
    """The PARENT's wait-site identity: the fields the join hold and the
    child reads key on (public — the handle reads its own record, never
    reaches into the context's privates)."""

    pool: asyncpg.Pool
    wsql: WorkflowSql
    flow_id: JobId
    job_id: JobId
    node_key: str
    attempt: int
    ledger_id: JobId | None
    claim_epoch: int
    #: The spawning context's pool-checkout bound (the join's own reads take it).
    acquire_timeout: float | None = None


class ChildHandle[G: BaseModel]:
    """The spawn's receipt: the child flow's id and the join face. The handle
    is inert data plus one method; every fact is a row."""

    __slots__ = ("_result_model", "_site", "_terminal_key", "flow_id")

    def __init__(
        self,
        *,
        site: JoinSite,
        flow_id: JobId,
        result_model: type[G],
        terminal_key: str | None,
    ) -> None:
        self._site = site
        self.flow_id = flow_id
        self._result_model = result_model
        self._terminal_key = terminal_key

    async def wait(self, *, timeout_s: float | None = None) -> ChildOutcome[G] | Expired:
        """A terminal child returns the typed member immediately (the row is
        the truth and this is the resume's pure row-replay face). A live child
        registers the join hold and raises :class:`NodeHeldError`, the held
        representation where the slot is released and the ledger is 'awaited',
        never a failed attempt.

        ``timeout_s=`` arms the hold's deadline on the DB clock. The expiry
        sweep abandons the hold, the body resumes, and this site returns the
        :class:`Expired` member once per abandoned row per execution (the
        marker is scoped to the executing claim, so a re-claim at a refunded
        attempt ordinal replays the member instead of minting a second join
        hold). The slot is one per node row and attempt, not one per child:
        two expired children observed in one execution share it, so a
        deliberate re-wait on the first replays ``Expired`` again rather than
        minting a new hold. ``None`` waits as long as the child lives, which
        is safe by the cascade (a cancelled parent cancels its children, so no
        join outlives its flow).

        A succeeded child whose terminal value cannot be read raises
        :class:`~taskq.workflows.api._runner_errors.WorkflowResultDetailUnavailableError`:
        the terminal row is missing, or a truncated join's parent detail rows
        have aged out or been purged. The raise lands inside the calling
        node's body, so the failure is recorded against the consumer's row and
        not the child's. It is deterministic: a retry cannot restore the rows,
        so the ladder does not spend its budget on it."""
        site = self._site
        signal_name = f"{CHILD_JOIN_SIGNAL_PREFIX}{self.flow_id}"
        # The checkout is the acquire alone: this block validates the child's
        # result through the parent's declared model and builds the hold's
        # payload schema, both author code. Every statement that is the
        # machinery's is marked one at a time.
        async with machinery_checkout(
            site.pool, timeout=site.acquire_timeout, operation="child join"
        ) as conn:
            # the child's terminal read first — a terminal child needs no hold
            # at all (this is the resume's pure row-replay face, and the
            # crash-mid-wait's wake: the successor's body re-executes, reads,
            # joins).
            root = await machinery_statement(
                conn.fetchrow(render_sql(_CHILD_ROOT_STATUS_SQL, site.wsql.schema), self.flow_id),
                operation="child join root read",
            )
            if root is not None:
                status = str(root["status"])
                if status == "succeeded":
                    return await self._ok_result(conn)
                if status in ("failed", "crashed", "abandoned"):
                    return await machinery_statement(
                        self._failed_result(conn, status), operation="child join failure read"
                    )
                if status == "cancelled":
                    return ChildCancelled(flow_id=str(self.flow_id))

            # the Expired member, once per abandoned row per execution (the
            # face marker, scoped to the executing claim; one slot per node
            # row and attempt, shared by that execution's children). the
            # door marker rides the read: the sweep's rows read 'timeout',
            # the operator abandon's payload marker reads 'operator' (the
            # same member either way — the fail-close).
            abandoned = await machinery_statement(
                conn.fetchrow(
                    render_sql(
                        "SELECT id, hold_epoch, "
                        "COALESCE(payload->>'abandoned_by', 'timeout') AS abandoned_by "
                        "FROM {schema}.wf_signals "
                        "WHERE workflow_id = $1 AND node_key = $2 AND signal_name = $3 "
                        "AND status = 'abandoned' ORDER BY hold_epoch DESC LIMIT 1",
                        site.wsql.schema,
                    ),
                    site.flow_id,
                    site.node_key,
                    signal_name,
                ),
                operation="child join abandoned read",
            )
            if abandoned is not None:
                # the face marker is claim-scoped (the same document the wait
                # and timer cursors carry): this join's Expired is surfaced
                # once per abandoned row per EXECUTION, so a deliberate second
                # ``wait()`` under this claim re-holds while a re-claim after
                # a ``Snooze`` / free ``RetryAfter`` (a refunded attempt
                # ordinal, a new epoch) replays Expired instead of minting a
                # second join hold. The slot is one per node row and attempt,
                # NOT one per child: an execution that observes two expired
                # children leaves the second child's ``hold_epoch`` in the
                # slot, so a deliberate re-wait on the first replays Expired
                # again instead of minting a new hold. The key is this site's
                # own (per attempt, beside the legacy bare-integer
                # ``child_join_face_*`` the previous release wrote, which now
                # reads as no marker at all).
                face_key = f"child_join_replay_{site.attempt}"
                marker = await machinery_statement(
                    read_claim_marker(
                        conn,
                        schema=site.wsql.schema,
                        job_id=site.job_id,
                        key=face_key,
                        claim_epoch=site.claim_epoch,
                    ),
                    operation="child join face marker read",
                )
                hold_epoch = int(abandoned["hold_epoch"])
                if marker.get("hold_epoch") != hold_epoch:
                    require_claim_epoch(
                        "ChildHandle.wait",
                        flow_id=site.flow_id,
                        node_key=site.node_key,
                        claim_epoch=site.claim_epoch,
                    )
                    await machinery_statement(
                        write_claim_marker(
                            conn,
                            schema=site.wsql.schema,
                            job_id=site.job_id,
                            key=face_key,
                            claim_epoch=site.claim_epoch,
                            marker={"hold_epoch": hold_epoch},
                        ),
                        operation="child join face marker write",
                    )
                    return Expired(
                        signal=signal_name,
                        node_key=site.node_key,
                        hold_id=str(abandoned["id"]),
                        abandoned_by=str(abandoned["abandoned_by"]),  # pyright: ignore[reportArgumentType]  # Why: the row's COALESCE vocabulary is the writer's own closed pair ('timeout'/'operator') — the member's Literal re-validates it.
                    )

                    # this join already registered (the resume's re-execution before
            # the wake) — idempotent, never a second registration of one wait.
            held_row = await machinery_statement(
                conn.fetchrow(
                    render_sql(
                        "SELECT id, signal_name, expires_at FROM {schema}.wf_signals "
                        "WHERE workflow_id = $1 AND node_key = $2 AND signal_name = $3 "
                        "AND status = 'held' ORDER BY hold_epoch DESC LIMIT 1",
                        site.wsql.schema,
                    ),
                    site.flow_id,
                    site.node_key,
                    signal_name,
                ),
                operation="child join held read",
            )
            from taskq.workflows.api._hitl import mark_awaited, reassert_hold, register_hold

            if held_row is not None:
                # this claim re-entered onto the standing hold: park the row
                # onto it, or it stays 'running' with nothing executing it.
                # A missed park wrote nothing — a newer claim owns the row —
                # so the unwind is the fresh mint's fence label, never "held".
                if site.ledger_id is not None:
                    await machinery_statement(
                        mark_awaited(conn, site.wsql.schema, site.ledger_id),
                        operation="child join ledger mark",
                    )
                parked = await machinery_statement(
                    reassert_hold(
                        conn,
                        schema=site.wsql.schema,
                        node_id=site.job_id,
                        hold_id=held_row["id"],
                        signal_name=str(held_row["signal_name"]),
                        expires_at=held_row["expires_at"],
                        claim_epoch=site.claim_epoch,
                    ),
                    operation="child join hold reassert",
                )
                if not parked:
                    raise HoldMintFencedError(node_id=site.job_id, claim_epoch=site.claim_epoch)
                raise NodeHeldError(hold_id=str(held_row["id"]), signal_names=(signal_name,))

            # register: the ledger 'awaited' (resume-not-retry), then the
            # hold — the payload contract is the child's declared result
            # model (mandatory at hold time — the audit hole's law).
            if site.ledger_id is not None:
                await machinery_statement(
                    mark_awaited(conn, site.wsql.schema, site.ledger_id),
                    operation="child join ledger mark",
                )
            epoch = await machinery_statement(
                conn.fetchval(
                    render_sql(
                        "SELECT COALESCE(MAX(hold_epoch), 0) + 1 FROM {schema}.wf_signals "
                        "WHERE workflow_id = $1 AND node_key = $2",
                        site.wsql.schema,
                    ),
                    site.flow_id,
                    site.node_key,
                ),
                operation="child join epoch read",
            )
            hold_id = await register_hold(
                conn,
                schema=site.wsql.schema,
                workflow_id=site.flow_id,
                node_id=site.job_id,
                node_key=site.node_key,
                signal_name=signal_name,
                hold_epoch=int(epoch),  # pyright: ignore[reportAny, reportArgumentType]
                call_id=f"call:{new_uuid()}",
                payload_schema={
                    self._result_model.__name__: self._result_model.model_json_schema()
                },
                timeout_s=timeout_s,
                context={"kind": "child_join", "child_flow_id": str(self.flow_id)},
                claim_epoch=site.claim_epoch,
                operation="child join hold register",
            )
        raise NodeHeldError(hold_id=str(hold_id), signal_names=(signal_name,))

    async def _ok_result(self, conn: ConnLike) -> ChildOk[G]:
        """The child's typed result read: the terminal node's decoded
        row result re-validated into the declared model (the decode
        once, typed end to end — the typed result face at the flow
        boundary).

        A terminal that is a JOIN reads through THE one detail re-read
        (:func:`taskq.workflows.api._runner_codec.decode_result_with_detail`)
        — the same function ``FlowRunner.result()`` uses — so a bounded
        collect's truncated summary row hands back the FULL collect, and a
        truncated ``gather`` flattens exactly as its own packer did.

        The flatten authority differs by row age, and this seat has to be
        honest about it: a row born after this deploy carries the durable
        ``wf_node_kind`` stamp in its ``metadata``, which is this reader's
        authority (it holds no ``CompiledWorkflow`` to ask). A row born
        before the stamp existed carries no kind here, so the re-read
        falls back to a COUNT-VERIFIED reconciliation: when the rebuilt
        parent values do not match the recorded item count and every one
        of them is a list, it tries the one-level gather flatten and
        accepts it only if the flattened length equals the recorded count.
        If neither shape reconciles the read refuses.

        A row with no durable value at all — a swept or re-pended terminal,
        or a truncated join whose parent detail rows were purged — raises
        :class:`~taskq.workflows.api._runner_errors.WorkflowResultDetailUnavailableError`,
        the same fail-closed class the runner seats raise, so the join
        fails LOUDLY instead of returning a 64 KiB prefix or validating a
        ``None`` into a pydantic ``ValidationError``."""
        if self._terminal_key is None:  # pragma: no cover - the spawn refuses a terminal-less child
            raise ChildWorkflowNoTerminalError(
                f"the child flow {self.flow_id} names no terminal — the spawn "
                "refuses a terminal-less child (the join could never read a result)"
            )
        row = await machinery_statement(
            conn.fetchrow(
                render_sql(_CHILD_TERMINAL_RESULT_SQL, self._site.wsql.schema),
                self._terminal_key,
                self.flow_id,
            ),
            operation="child result read",
        )
        if row is None:
            # The child's root said ``succeeded`` and its terminal row is
            # gone: the result face has no source. Deterministic corruption
            # (no re-run restores the row) — the same fail-closed class the
            # detail re-read raises, so the ladder does not burn retries on a
            # read that can never succeed.
            raise WorkflowResultDetailUnavailableError(
                node_id=self.flow_id,
                step_key=self._terminal_key,
                reason=(
                    f"the child flow {self.flow_id} reads as succeeded but its "
                    "terminal row is missing (purged or never written)"
                ),
            )
        decoded = await machinery_statement(
            decode_result_with_detail(
                conn,
                self._site.wsql.schema,
                node_id=row["id"],  # pyright: ignore[reportUnknownArgumentType]  # Why: the asyncpg Record's members are Unknown; the statement's SELECT names the columns.
                raw=row["result"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                metadata=row["metadata"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                step_key=str(row["step_key"]),  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                result_expired=bool(row["result_expired"]),  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
            ),
            operation="child result detail re-read",
        )
        try:
            result = self._result_model.model_validate(decoded)
        except ValidationError as exc:
            # the summary names WHERE and WHAT KIND of mismatch, never the
            # child's values: the text is persisted through the redaction
            # pipeline, but a custom hook need not know these values.
            fields = ", ".join(
                f"{'.'.join(str(part) for part in error['loc']) or '<root>'}: {error['type']}"
                for error in exc.errors(include_input=False, include_url=False)
            )
            raise ChildResultContractError(
                f"the child flow {self.flow_id} returned a result the parent's "
                f"declared result= model {self._result_model.__name__} cannot "
                f"decode ({fields or 'no field detail'}) — pass the child's own "
                "result model at the spawn site"
            ) from exc
        return ChildOk(flow_id=str(self.flow_id), result=result)

    async def _failed_result(self, conn: ConnLike, status: str) -> ChildFailed:
        """The fail-close verdict: the newest terminal-failed node row's
        error class + message; a crash/abandonment with no failed node
        row carries the maintenance verdict's own class (the rows are
        the truth — the envelope never lies about WHY)."""
        row = await conn.fetchrow(
            render_sql(_CHILD_FAILURE_READ_SQL, self._site.wsql.schema), self.flow_id
        )
        if row is None:
            return ChildFailed(
                flow_id=str(self.flow_id),
                error_class=f"ChildFlow{status.capitalize()}",
                error_message="",
            )
        return ChildFailed(
            flow_id=str(self.flow_id),
            error_class=str(row["error_class"] or f"ChildFlow{status.capitalize()}"),
            error_message=str(row["error_message"] or ""),
        )


# ── the spawn (the ctx mixin) ───────────────────────────────────────────


#: The persisted refusal message's name budget, measured on the RENDERED
#: ``repr`` (``repr`` is not length-preserving: a non-printable astral code
#: point costs ten characters). The ladder and the loop boundary keep only
#: the first ``MESSAGE_TERMINAL_MAX`` characters of the body's exception
#: (``_progress``), so the rendered name is bounded to keep the diagnosis
#: and the remedy inside that window for any registry key — nothing else
#: bounds a workflow name.
_SPAWN_NAME_DISPLAY_MAX: Final[int] = 40


def _display_spawn_name(name: str) -> str:
    """The workflow name as the persisted message shows it: the already
    quoted ``repr`` (the repr IS the display) bounded so escaped
    non-printable characters cannot crowd the diagnosis and the remedy out
    of the ``MESSAGE_TERMINAL_MAX`` window."""
    rendered = repr(name)
    if len(rendered) <= _SPAWN_NAME_DISPLAY_MAX:
        return rendered
    return f"{rendered[: _SPAWN_NAME_DISPLAY_MAX - 3]}..."


def _offending_value_name(value: object) -> str:
    """Name a refused ``result=`` value. Only a type or a typing/union alias
    keeps its ``repr`` (the repr IS the diagnosis); every other value is
    named by class, because the message is persisted into
    ``jobs.error_message`` and ``wf_step_ledger.error_message`` and an
    arbitrary value's repr may carry text no redaction rule knows."""
    if (
        isinstance(value, (type, types.GenericAlias, types.UnionType))
        or get_origin(value) is not None
    ):
        return repr(value)
    return f"an instance of {type(value).__name__}"


def _spawnable_reservation_names(compiled: CompiledWorkflow, spawn_input: object) -> set[str]:
    """Every concrete reservation bucket the child can acquire from
    SPAWN-TIME information alone: its own run-level reservations, every static
    reservation its nodes, route arms, chain steps and terminal effects
    declare, and the keyed and finite-cohort buckets the rows ``create_flow``
    inserts resolve from the spawn input and the step's own declared args.

    A bucket only a parent's *result* could resolve is not spawn-time
    resolvable and is out of scope here."""
    from taskq.workflows._policy import (
        iter_reservation_declaration_sites,
        resolve_reservation_names,
    )
    from taskq.workflows.api._graph import reservation_names

    names: set[str] = set(
        resolve_reservation_names(
            compiled.run_reservations,
            (spawn_input,),
            what=f"workflow {compiled.name!r}'s run_reservations",
        )
    )
    for site in iter_reservation_declaration_sites(compiled):
        if site.declared_args is None:
            # Not created from the run's input: only its static names can fire.
            names.update(reservation_names(site.declarations, what=site.label))
            continue
        payloads = ((spawn_input,) if site.input_scoped else ()) + site.declared_args
        names.update(resolve_reservation_names(site.declarations, payloads, what=site.label))
    return names


class CtxSpawnOps(_SpawnHost):
    """The context's spawn mixin (the machinery's home; the context
    composes it — beside :class:`CtxWaitOps`)."""

    __slots__ = ()

    async def spawn_flow[G: BaseModel](
        self,
        name: str | WorkflowSymbol[object],
        *,
        # the child root's input payload; the child body receives decoded JSON and validates it
        input: object = None,
        result: type[G],
        key: str | None = None,
        max_depth: int | None = None,
    ) -> ChildHandle[G]:
        """``handle = await ctx.spawn_flow("child_name",
        input=..., result=ChildResult)`` starts a real child flow with its own
        run rows, using the create seam's one-transaction law. The spawn's run
        key is the two-claims law at the flow level: a retry adopts the same
        child, never duplicates it.

        *name* is the child's registered workflow name or the builder
        decorated with ``child_app.workflow`` (the typed spelling, so a helper
        taking a ``WorkflowSymbol`` cannot pass a same-named child by
        accident). A decorated symbol resolves to the name it registered under;
        anything else that is not a workflow symbol is refused as
        ``SpawnTargetNotAWorkflowError`` before any row is read or written.

        ``result=`` is the child's typed result contract (``type[BaseModel]``).
        The join's hold schema is rendered from it and ``ChildOk.result``
        re-validates into it. A value that is not a pydantic model subclass
        (bare ``BaseModel`` included), or a model class pydantic cannot render
        a JSON schema for, is refused with :class:`SpawnResultModelError`
        before anything is read or written. A child result the declared model
        cannot decode raises :class:`ChildResultContractError` at the join;
        this is deterministic, so the retry ladder never burns. The spawn
        refuses a terminal-less child (the join could never read a result)
        with :class:`ChildWorkflowNoTerminalError`, a deterministic authoring
        failure, so the retry ladder never burns and no ``on_exhaustion``
        effect fires.

        ``key=`` overrides the slot (the author's identity, the same key in
        every loop iteration unless the author puts the iteration in it). The
        default slot is the per-claim spawn cursor: every execution restarts
        at slot 0, so a retry or a deferral's re-run adopts. In a loop body the
        cursor and the run key are per iteration, so a re-run of iteration k
        adopts k's own children; a map item's cursor is its own row's, and its
        run key carries the sibling's index. ``key=`` may not be a bare decimal
        string (``"0"``, ``"12"``): the slot segment of the default run key is
        exactly that spelling, so a numeric key would alias the node's first
        unkeyed spawn and hand a caller another site's child. The spawn
        refuses it instead of minting the collision.

        ``max_depth=`` raises the spawn's default depth bound
        (:data:`DEFAULT_SPAWN_MAX_DEPTH`) for a fan-out that genuinely needs
        it, and the bound's typed arm is :class:`SpawnDepthExceededError`.

        The spawn's atomicity face (the gather guard): the default slot's read
        and write is one atomic claim at the row (an ``UPDATE ... RETURNING``
        increment), so K concurrent spawns
        (``asyncio.gather(*[ctx.spawn_flow(...) ...])``, the natural fan-out
        spelling) take K distinct slots and mint K distinct children. A cursor
        read and write race would adopt the same slot (run key) for all K
        spawns, mint one child, and hand every caller tenant-0's verdict
        wearing K labels, the silent fabricated result. A same-key concurrent
        spawn adopts the same child (the arbiter's CAS, the run-key claim at
        the row) and every caller receives that child's handle: the shared
        face, never a fabricated per-caller verdict. A concurrent fan-out that
        must join stably across the resume passes ``key=`` (slot allocation
        order is the scheduler's, while the author's identity is the
        caller's)."""
        if isinstance(name, str):
            workflow_name = name
        else:
            from taskq.workflows.api._app import workflow_symbol_name

            declared = workflow_symbol_name(name)
            if declared is None:
                raise SpawnTargetNotAWorkflowError(
                    "ctx.spawn_flow: the given value is not a workflow symbol; "
                    "decorate the child's builder with @app.workflow, or pass the "
                    "child's registered workflow name"
                )
            workflow_name = declared
        if not (isinstance(result, type) and issubclass(result, BaseModel)) or result is BaseModel:  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the type[G] bound is checker-only; this is its runtime half.
            # an offending value is named by class: the message is persisted
            # through the redaction pipeline, but an arbitrary value's repr may
            # carry text no redaction rule knows.
            got = _offending_value_name(result)
            # remedy before the value: the loop boundary keeps only
            # MESSAGE_TERMINAL_MAX chars (`_progress`), and the name is
            # bounded so the remedy lands there for any key.
            raise SpawnResultModelError(
                f"ctx.spawn_flow({_display_spawn_name(workflow_name)}): result= must be a "
                "subclass of pydantic BaseModel (not BaseModel itself); pass that "
                f"class; got {got}"
            )
        # the guard asks the hold door's own question: ``wait`` registers the
        # model's JSON schema as the hold's payload contract, and the schema
        # generator can refuse a class the predicate accepted. Any failure
        # means the class is not a usable result contract.
        try:
            result.model_json_schema()
        except Exception as exc:  # Why: pydantic runs author types' schema hooks here; any failure means the hold cannot use the class.
            raise SpawnResultModelError(
                f"ctx.spawn_flow({_display_spawn_name(workflow_name)}): result= must be a "
                "model class pydantic can schema; pass that class; "
                f"{result.__name__} failed ({type(exc).__name__})"
            ) from exc
        from taskq.workflows._capability import RUN_RESERVATIONS_SCHEMA
        from taskq.workflows._worker_execution import get_compiled_workflow

        if isinstance(name, str):
            try:
                compiled_obj = get_compiled_workflow(workflow_name)
            except KeyError:
                raise ChildWorkflowUnknownError(
                    f"workflow {_display_spawn_name(workflow_name)} is not registered: the spawn "
                    "resolves the child from the compile registry (the registration door: "
                    "app.get(name); the definitions must be imported in THIS process)"
                ) from None
        else:
            from taskq.workflows.api._app import WorkflowApp, compile_workflow_symbol

            owner = getattr(name, "__wf_app__", None)
            if not isinstance(owner, WorkflowApp) or not owner.has(name):
                raise SpawnTargetNotAWorkflowError(
                    f"ctx.spawn_flow({_display_spawn_name(workflow_name)}): the given value "
                    "is not a registered workflow symbol on its declaring app; decorate the "
                    "child's builder with @app.workflow, or pass the child's registered "
                    "workflow name"
                )
            # A symbol compiles through its own app by exact identity. Looking
            # up only its stamped name could spawn another app's same-named graph.
            compiled_obj = compile_workflow_symbol(name)
        if compiled_obj.terminal is None:
            # the rendered name is bounded so the diagnosis and the remedy stay
            # inside the persisted message window (`_progress`) for any key.
            raise ChildWorkflowNoTerminalError(
                f"ctx.spawn_flow({_display_spawn_name(workflow_name)}): the named child "
                "workflow is registered but declares no terminal node — the join "
                "could never read a result; return the child's step promise (or "
                "build(...) it) instead of sink-ing it"
            )

        # The ancestor chain read from the rows' parent links: one walk serves
        # the spawning root's liveness check, the depth bound, the reservation
        # conflict check and the capability lineage (a cycle's walk reaches the
        # cap and fires the bound).
        bound = DEFAULT_SPAWN_MAX_DEPTH if max_depth is None else max_depth
        async with machinery_region(
            self._pool, timeout=self._acquire_timeout, operation="spawn ancestor chain"
        ) as conn:
            chain = await conn.fetch(
                render_sql(_ANCESTOR_CHAIN_SQL, self._wsql.schema), self.flow_id, bound
            )
        root_row = next((row for row in chain if int(row["depth"]) == 0), None)
        if root_row is None:
            raise SpawnRootNotLiveError(
                flow_id=self.flow_id,
                status=None,
                child_workflow=workflow_name,
            )
        root_status = str(root_row["status"])
        if root_status in TERMINAL_STATUSES:
            raise SpawnRootNotLiveError(
                flow_id=self.flow_id,
                status=root_status,
                child_workflow=workflow_name,
            )
        chain_depth = max((int(row["depth"]) for row in chain), default=0)
        if chain_depth >= bound:
            raise SpawnDepthExceededError(
                f"spawn under flow {self.flow_id} exceeds the declared max "
                f"spawn depth ({bound}): the ancestor chain walked the rows' "
                "parent links to the cap (or a CYCLE in the parent links — "
                "the same walk detects it). The remedy: bound the fan-out "
                "(flatten the recursion into a loop over a ledgered step), "
                "or declare max_depth= at the spawn site."
            )
        # The ancestor's run-scoped strict reservations are held for as long as
        # the ancestor lives, so a child acquiring the same bucket waits on a
        # hold that can only be released after the child it is waiting for — a
        # structural self-deadlock. A TERMINAL ancestor holds nothing: only the
        # live ones contribute buckets (the depth count above stays over the
        # full chain regardless of status, so the bound never moves). The
        # terminal set is the state machine's own — the same constant the
        # claim-time ancestor probe's SQL half spells through
        # ``TERMINAL_STATUS_SQL``, so the two halves of one verdict cannot
        # drift apart.
        live_ancestors = [row for row in chain if str(row["status"]) not in TERMINAL_STATUSES]
        ancestor_buckets = {
            name for row in live_ancestors for name in cast("list[str]", row["run_reservations"])
        }
        if ancestor_buckets:
            conflicting = sorted(
                ancestor_buckets.intersection(_spawnable_reservation_names(compiled_obj, input))
            )
            if conflicting:
                raise RunReservationAncestorConflictError(
                    flow_id=self.flow_id,
                    child_workflow=workflow_name,
                    buckets=tuple(conflicting),
                )
        # The capability fence propagates monotonically down the chain: the
        # child of a guarded run must never be claimable by a worker that
        # ignores run-scoped exclusion, even when the child declares no
        # run_reservations of its own (its descendants may still acquire
        # run-level buckets). The ancestor bucket lists are NOT copied onto the
        # child — the parent pointer is the lineage seam, and a copied list
        # would go stale the moment the ancestor terminalises.
        #
        # Schema 4 names the run-level hook, not reservation lineage, so the
        # floor alone cannot answer this: an ``on_terminal`` run that inherited
        # schema 3 and one that inherited nothing both read 4. The lineage stamp
        # is the durable half (``WF_RUN_RESERVATION_LINEAGE_KEY``): every run
        # re-stamps it at create when it declares ``run_reservations`` or its
        # parent carries it, so a descendant keeps its schema-3 floor even after
        # retention archives the run that declared the reservation. The other two
        # readings cover rows written before the stamp existed: a floor of
        # EXACTLY 3 is itself a lineage record (level 3's only feature is
        # run_reservations, and the floor is a maximum, so a run that reads 3 has
        # reservations in its lineage), and the declaring ancestor's own bucket
        # list is readable while that ancestor's row still exists.
        parent_floor = next(
            (
                int(cast("int | None", row["required_worker_schema"]) or 0)
                for row in chain
                if int(row["depth"]) == 0
            ),
            0,
        )
        inherited_reservation_lineage = (
            any(
                bool(row["reservation_lineage"]) or bool(cast("list[str]", row["run_reservations"]))
                for row in chain
            )
            or parent_floor == RUN_RESERVATIONS_SCHEMA
        )

        # The fail-close: a dangling child pointer on the parent's own
        # receipts (a receipt whose child rows are gone) is the typed
        # refusal, never a silent respawn (a respawn would run the child's
        # side effects twice while the parent reads succeeded).
        async with machinery_region(
            self._pool, timeout=self._acquire_timeout, operation="spawn dangling receipt"
        ) as conn:
            dangling = await conn.fetchval(
                render_sql(_DANGLING_RECEIPT_SQL, self._wsql.schema), self.flow_id
            )
            if dangling is not None:
                raise ChildFlowLostError(
                    f"the parent flow {self.flow_id} still names child flow "
                    f"{dangling} and that child's rows are GONE (the retention "
                    "purge). The spawn REFUSES to re-execute the child; a "
                    "silent respawn runs the child's side effects twice. The "
                    "purge must walk the parent links (the operator's law); "
                    "to proceed, clear the dangling receipt from the parent's "
                    "row and re-run the flow on the current code."
                )

        # The claim epoch is required on every spawn path (keyed and unkeyed):
        # the child-create guard fences the node claim on it, and the unkeyed
        # cursor's reset law compares the stored epoch against it. At 0 every
        # comparison is NULL/false and a re-claim never resets, minting a
        # duplicate child per resume, so an unsupplied epoch must be loud.
        if self.claim_epoch <= 0:
            raise WorkflowRunError(
                f"spawn_flow on node {self.node_key!r} of flow {self.flow_id} has "
                f"claim_epoch={self.claim_epoch!r}; an executing claim's epoch is "
                "at least 1 (both claim doors increment it). Building a context "
                "without the real claim epoch would leave the spawn slot's reset "
                "law inert; pass the claim's granted epoch."
            )

        # The per-claim spawn cursor is claimed inside the child-create
        # transaction after the parent guard: the cursor advance and the child
        # root commit or roll back together, so a fenced stale execution never
        # leaves a cursor on the live claim's row. A keyed site never touches
        # the cursor.
        slot_request: SpawnSlotClaim | None = None
        spawn_key: str | None = None
        if key is not None:
            # The author's identity is the key: no slot claimed (the parent
            # row's counter never moves for a keyed site), and the derivation
            # stays byte-identical for every key that cannot be confused with
            # the slot segment. A bare decimal key is refused because it WOULD
            # be that segment.
            if _BARE_DECIMAL_KEY_RE.fullmatch(key):
                raise SpawnKeyReservedError(
                    f"spawn key {key!r} on node {self.node_key!r} is a bare decimal "
                    "string — the unkeyed run key's slot segment is exactly that "
                    "spelling, so this key would alias the node's first unkeyed "
                    "spawn (or any other numeric keyed site's) and hand a caller a "
                    "different spawn site's child. Give the key an unmistakable "
                    "shape (e.g. f'item-{key}') or drop key= to use the slot."
                )
            spawn_key = f"childflow:{self.flow_id}:{self.node_key}:{key}"
        else:
            # a loop's iterations share one row and one claim: the cursor and
            # the key carry the iteration (the ledger's <key>.iter<i>), so a
            # re-run of iteration k restarts at k's slot 0 and adopts k's children.
            # A map item is its own row (its cursor is already per-sibling);
            # its run key carries the sibling's map_index, because every map
            # item shares one step_key (the fork's own :{map_index} law).
            slot_request = SpawnSlotClaim(
                parent_flow_id=self.flow_id,
                parent_node_id=self.job_id,
                node_key=self.node_key,
                attempt=self.attempt,
                claim_epoch=self.claim_epoch,
                loop_iteration=self._loop_iteration,
                map_index=self._map_index,
            )
        from taskq.workflows.api._runner import FlowRunner

        # NB: this runner only creates the child run's rows (the spawn +
        # the join's receipts) — it executes no bodies. The child's rows
        # execute through the doors that own them (the fleet's
        # ``execute_flow_job``, the dev drive's ``_runner_for_flow``) —
        # each threads the worker's default deadline itself (the wf
        # start_to_close fix's own resolution chain).
        child_runner = FlowRunner(
            compiled_obj,
            self._pool,
            self._wsql.schema,
            # The descendant inherits its parent's topology and checkout bound:
            # its create is part of this attempt's machinery, not a new worker
            # with independent settings.
            prefer_sql=self._wsql.prefer_sql,
            acquire_timeout=self._acquire_timeout,
        )
        claim = await child_runner.create_flow(
            input=input,
            run_key=spawn_key,
            root_metadata_extra={
                "parent_flow_id": str(self.flow_id),
                "parent_node_id": str(self.job_id),
                "parent_step_key": self.node_key,
            },
            _inherited_reservation_lineage=inherited_reservation_lineage,
            _spawn_guard=SpawnParentGuard(
                parent_flow_id=self.flow_id,
                parent_node_id=self.job_id,
                claim_epoch=self.claim_epoch,
            ),
            _spawn_slot=slot_request,
            _checkout_operation="child create",
        )
        handle = ChildHandle[G](
            site=JoinSite(
                pool=self._pool,
                wsql=self._wsql,
                flow_id=self.flow_id,
                job_id=self.job_id,
                node_key=self.node_key,
                attempt=self.attempt,
                ledger_id=self._ledger_id,
                claim_epoch=self.claim_epoch,
                acquire_timeout=self._acquire_timeout,
            ),
            flow_id=claim.flow_id,
            result_model=result,
            terminal_key=compiled_obj.terminal,
        )

        # the ensure-append is dedup'd (an adoption re-run never duplicates) and
        # fenced to the executing claim: a late receipt after a reclaim or
        # cancel must not touch the newer owner's row. If skipped, the child's
        # parent_flow_id still carries the lineage (the rows law).
        async with machinery_region(
            self._pool, timeout=self._acquire_timeout, operation="spawn receipt"
        ) as conn:
            await conn.execute(
                render_sql(_CHILD_RECEIPT_ENSURE_SQL, self._wsql.schema),
                self.job_id,
                str(claim.flow_id),
                self.claim_epoch,
            )
        return handle


# ── the named statements (never an inline f-string — the schema is the
# bundle's validated identifier; every value is $-bound) ─────────────────

#: The receipt append is the spawn's post-commit late write, so it is fenced
#: to the executing claim: a newer claim or a cancel must never see the stale
#: execution mutate its row. If the fence skips the receipt, the child root's
#: parent_flow_id already carries the lineage (the rows law).
_CHILD_RECEIPT_ENSURE_SQL = """
UPDATE {schema}.jobs
SET metadata = jsonb_set(
    metadata,
    '{child_flows}',
    CASE WHEN metadata->'child_flows' ? $2::text
         THEN metadata->'child_flows'
         ELSE COALESCE(metadata->'child_flows', '[]'::jsonb) || to_jsonb($2::text)
    END
)
WHERE id = $1
  AND status = 'running'
  AND claim_epoch = $3::bigint
  AND cancel_phase = 0
  AND NOT metadata ? 'cancel_phase'
"""

#: the per-claim cursor's read+write is one statement — the attempt's key
#: holds ``{epoch, n}``: the counter increments under the same claim_epoch
#: and restarts at 0 under a newer claim's epoch, and the allocated slot
#: returns from the UPDATE. Concurrent claims serialize on the row lock and
#: each receives a DISTINCT slot; a same-key spawn never reaches this
#: statement (the explicit key bypasses the slot). One key per attempt number
#: keeps the metadata bounded under a polling deferral; a loop body keys per
#: attempt and iteration, so a spawning loop adds one key per spawning
#: iteration, growing at the rate of the ``child_flows`` receipts those
#: spawns append.
#:
#: The statement is FENCED to the executing claim: the row must still be
#: ``running`` at this exact ``claim_epoch`` and carry neither cancel mark.
#: A stale writer whose lease lapsed (a missing row, an older ``claim_epoch``
#: on the same row, or a non-running row) matches no row, so it neither
#: advances the cursor nor mints a duplicate child; the stale execution
#: unwinds as fenced. A still-running cancel-marked node refuses earlier in
#: the parent guard (``SpawnClaimCancelMarkedError``), so it never reaches
#: this statement. A live claim keeps slot adoption intact: its fresh epoch
#: resets the counter to 0 so the re-run re-derives slot 0 and the run-key
#: arbiter adopts its own child. It runs inside the child-create transaction
#: after the parent guard (``claim_spawn_slot``), so a fence rolls back the
#: cursor and the child together; the explicit ``key=`` site bypasses this
#: statement, while the parent-node guard applies the same live-claim fence
#: to both spawn paths.
_SPAWN_SLOT_CLAIM_SQL = """
UPDATE {schema}.jobs
SET metadata = jsonb_set(
    metadata,
    ARRAY[$2::text],
    jsonb_build_object(
        'epoch', GREATEST($3::bigint, (metadata->$2->>'epoch')::bigint),
        'n', CASE WHEN (metadata->$2->>'epoch')::bigint >= $3::bigint
                  THEN (metadata->$2->>'n')::int + 1 ELSE 0 END
    )
)
WHERE id = $1
  AND status = 'running'
  AND claim_epoch = $3::bigint
  AND cancel_phase = 0
  AND NOT metadata ? 'cancel_phase'
RETURNING (metadata->$2->>'n')::int
"""

#: The child-create transaction's parent-root lock: FOR SHARE serializes with
#: ``_cancel_one_run``'s root UPDATE (which must win or wait, never interleave
#: a child create between the root flip and the cascade's child read) while
#: concurrent sibling spawns share the lock. Root-before-node matches the
#: cancel walk's lock order, so the two cannot deadlock.
_SPAWN_PARENT_ROOT_GUARD_SQL = """
SELECT status::text AS status
FROM {schema}.jobs
WHERE id = $1 AND step_key = '__flow__'
FOR SHARE
"""

#: The spawning node's live-claim check under that lock: status running, the
#: exact executing claim_epoch, and neither cancel carrier. FOR SHARE holds
#: the node's claim against a concurrent re-claim until the child root commits,
#: so the epoch checked is the epoch serialized with this create. An unkeyed
#: spawn claims its slot in this same transaction after the guard and so takes
#: FOR UPDATE upfront instead: upgrading SHARE to UPDATE after another sibling
#: also held SHARE would deadlock. Exclusive acquisition serializes unkeyed
#: siblings through the cursor claim and child-create transaction; the root
#: remains FOR SHARE, so it does not add another exclusive fan-out bottleneck.
_SPAWN_PARENT_NODE_GUARD_BASE_SQL = """
SELECT status::text AS status,
       claim_epoch::bigint AS claim_epoch,
       cancel_phase::int AS cancel_phase,
       (metadata ? 'cancel_phase') AS cancel_marked
FROM {schema}.jobs
WHERE id = $1 AND (metadata->>'flow_id')::uuid = $2
"""
_SPAWN_PARENT_NODE_GUARD_SQL = _SPAWN_PARENT_NODE_GUARD_BASE_SQL + "FOR SHARE\n"
_SPAWN_PARENT_NODE_GUARD_FOR_UPDATE_SQL = _SPAWN_PARENT_NODE_GUARD_BASE_SQL + "FOR UPDATE\n"


async def enforce_spawn_parent_guard(
    conn: ConnLike,
    *,
    schema: str,
    guard: SpawnParentGuard,
    child_workflow: str,
    lock_node_for_update: bool = False,
) -> None:
    """Lock and verify the spawning root + node inside the child-create
    transaction, before any child row can land.

    The parent root's ``FOR SHARE`` lock serializes child creation with
    ``_cancel_one_run``: if cancellation already committed, the root reads
    terminal and the spawn refuses typed; if this create holds the lock first,
    cancellation waits for the child commit and its cascade's child read then
    observes the child. Either interleaving leaves no live orphan. The node
    check then fences a stale claim (a missing row, a wrong ``claim_epoch``,
    or a node no longer running) on both unkeyed and keyed spawns, writing
    nothing; a node still running at this epoch that carries a cancel mark
    refuses with :class:`SpawnClaimCancelMarkedError` so its execution settles
    cancelled instead of unwinding as stale. ``lock_node_for_update`` is set
    when an unkeyed slot claim will update this same node row later in the
    transaction."""
    root = await machinery_statement(
        conn.fetchrow(
            render_sql(_SPAWN_PARENT_ROOT_GUARD_SQL, schema),
            guard.parent_flow_id,
        ),
        operation="spawn parent root guard",
    )
    if root is None:
        raise SpawnRootNotLiveError(
            flow_id=guard.parent_flow_id,
            status=None,
            child_workflow=child_workflow,
        )
    root_status = str(root["status"])
    if root_status in TERMINAL_STATUSES:
        raise SpawnRootNotLiveError(
            flow_id=guard.parent_flow_id,
            status=root_status,
            child_workflow=child_workflow,
        )
    node = await machinery_statement(
        conn.fetchrow(
            render_sql(
                _SPAWN_PARENT_NODE_GUARD_FOR_UPDATE_SQL
                if lock_node_for_update
                else _SPAWN_PARENT_NODE_GUARD_SQL,
                schema,
            ),
            guard.parent_node_id,
            guard.parent_flow_id,
        ),
        operation="spawn parent node guard",
    )
    if node is None:
        raise SpawnClaimFencedError(
            flow_id=guard.parent_flow_id,
            node_id=guard.parent_node_id,
            claim_epoch=guard.claim_epoch,
            reason="the spawning node row is missing",
        )
    node_status = str(node["status"])
    node_epoch = int(node["claim_epoch"])
    cancel_phase = int(node["cancel_phase"])
    cancel_marked = bool(node["cancel_marked"])
    if node_status != "running" or node_epoch != guard.claim_epoch:
        raise SpawnClaimFencedError(
            flow_id=guard.parent_flow_id,
            node_id=guard.parent_node_id,
            claim_epoch=guard.claim_epoch,
            reason=(f"the spawning node is status={node_status!r}, claim_epoch={node_epoch}"),
        )
    if cancel_phase != 0 or cancel_marked:
        raise SpawnClaimCancelMarkedError(
            flow_id=guard.parent_flow_id,
            node_id=guard.parent_node_id,
            claim_epoch=guard.claim_epoch,
            reason=(
                "the live claim is cancel-marked "
                f"(cancel_phase={cancel_phase}, "
                f"metadata_cancel_marked={cancel_marked})"
            ),
        )


async def claim_spawn_slot(
    conn: ConnLike,
    *,
    schema: str,
    slot: SpawnSlotClaim,
) -> str:
    """Claim the unkeyed spawn's slot inside the child-create transaction,
    after :func:`enforce_spawn_parent_guard` has locked the parent, and return
    the derived child run key.

    The row-CAS increment and the child insert share this transaction, so a
    fence or any later create failure rolls both back: a stale execution never
    leaves its cursor on the live claim's row. A loop iteration's suffix rides
    the cursor key and the run key; a map item's sibling index rides the run
    key (the cursor is already per-sibling row)."""
    iter_suffix = "" if slot.loop_iteration is None else f".iter{slot.loop_iteration}"
    map_suffix = "" if slot.map_index is None else f".item{slot.map_index}"
    cursor_key = f"spawn_slot_{slot.attempt}{iter_suffix}"
    raw_slot = await machinery_statement(
        conn.fetchval(
            render_sql(_SPAWN_SLOT_CLAIM_SQL, schema),
            slot.parent_node_id,
            cursor_key,
            slot.claim_epoch,
        ),
        operation="spawn slot claim",
    )
    if raw_slot is None:
        raise SpawnClaimFencedError(
            flow_id=slot.parent_flow_id,
            node_id=slot.parent_node_id,
            claim_epoch=slot.claim_epoch,
            reason=(
                "the spawn slot claim matched no live claim (the node is "
                "no longer running at this claim_epoch)"
            ),
        )
    return (
        f"childflow:{slot.parent_flow_id}:{slot.node_key}{map_suffix}{iter_suffix}:{int(raw_slot)}"
    )


#: a receipt on the parent's rows whose child's root row is gone. one id is
#: enough to refuse the spawn (the purge's own law: it must walk the parent
#: links — a purge that leaves a pointer is this read's catch).
_DANGLING_RECEIPT_SQL = """
SELECT r.cid FROM (
    SELECT DISTINCT jsonb_array_elements_text(metadata->'child_flows') AS cid
    FROM {schema}.jobs
    WHERE (metadata->>'flow_id')::uuid = $1
      AND metadata ? 'child_flows'
) r
WHERE NOT EXISTS (
    SELECT 1 FROM {schema}.jobs j
    WHERE j.id = r.cid::uuid AND j.step_key = '__flow__'
)
LIMIT 1
"""

#: the chain of the parent flow's own ancestors read from the rows'
#: ``parent_flow_id`` links, capped at the declared bound (the cap is what
#: makes a cycle's walk terminate — the bound fires on it). Depth 0 is the
#: spawning flow's own root, so the chain is the full ancestor set the spawn
#: has to reason about: ``MAX(depth)`` is the same ancestor count the depth
#: bound has always counted, ``status`` and ``run_reservations`` are what the
#: conflict check reads (a terminal ancestor holds nothing), and
#: ``reservation_lineage`` / ``run_reservations`` / ``required_worker_schema``
#: are what the capability fence inherits — the stamp survives retention
#: archiving the declaring run, the floor of exactly 3 records the same lineage
#: for rows written before the stamp existed, and the bucket list is a run's own
#: declaration. ``run_reservations`` is unnested here, so no caller has to know
#: how jsonb arrives on an un-coded connection.
_ANCESTOR_CHAIN_SQL = """
WITH RECURSIVE chain AS (
    SELECT
        0 AS depth,
        status::text AS status,
        (metadata->>'parent_flow_id')::uuid AS parent,
        CASE WHEN jsonb_typeof(metadata->'run_reservations') = 'array'
             THEN ARRAY(SELECT jsonb_array_elements_text(metadata->'run_reservations'))
             ELSE ARRAY[]::text[]
        END AS run_reservations,
        COALESCE(metadata->>'wf_run_reservation_lineage' = 'true', false) AS reservation_lineage,
        required_worker_schema
    FROM {schema}.jobs WHERE id = $1 AND step_key = '__flow__'
    UNION ALL
    SELECT
        c.depth + 1,
        r.status::text,
        (r.metadata->>'parent_flow_id')::uuid,
        CASE WHEN jsonb_typeof(r.metadata->'run_reservations') = 'array'
             THEN ARRAY(SELECT jsonb_array_elements_text(r.metadata->'run_reservations'))
             ELSE ARRAY[]::text[]
        END,
        COALESCE(r.metadata->>'wf_run_reservation_lineage' = 'true', false),
        r.required_worker_schema
    FROM chain c
    JOIN {schema}.jobs r ON r.id = c.parent AND r.step_key = '__flow__'
    WHERE c.depth < $2
)
SELECT depth, status, run_reservations, reservation_lineage, required_worker_schema FROM chain
"""

_CHILD_ROOT_STATUS_SQL = """
SELECT status FROM {schema}.jobs WHERE id = $1 AND step_key = '__flow__'
"""

_CHILD_TERMINAL_RESULT_SQL = """
SELECT id, step_key, result, metadata, (result IS NULL) AS result_expired
FROM {schema}.jobs WHERE step_key = $1
  AND (metadata->>'flow_id')::uuid = $2
"""

_CHILD_FAILURE_READ_SQL = (
    """
SELECT j.error_class, j.error_message FROM {schema}.jobs j
WHERE (j.metadata->>'flow_id')::uuid = $1
  AND j.metadata ? 'flow_id'
  AND j.status = 'failed'
  AND j.step_key <> '__flow__'
  AND """
    + ordinary_member_predicate("j")
    + """
ORDER BY j.finished_at DESC NULLS LAST
LIMIT 1
"""
)

#: the children of one run read both directions — the crash-unsafe receipts
#: (the parent's node rows' ``child_flows``) and the crash-safe
#: ``parent_flow_id`` direction the child's root rows carry from the create
#: transaction. The receipts accelerate the common case; the rows are the law:
#: a child created but never receipted (the crash between create and
#: receipt-write) is still collected — the orphan window is unrepresentable.
CHILD_FLOWS_OF_RUN_SQL_TEMPLATE = """
WITH receipt_children AS (
    SELECT DISTINCT (e.val)::uuid AS cid
    FROM {schema}.jobs j
    CROSS JOIN LATERAL jsonb_array_elements_text(j.metadata->'child_flows') AS e(val)
    WHERE j.metadata @> jsonb_build_object('flow_id', $1::uuid)
      AND j.metadata ? 'child_flows'
), row_children AS (
    SELECT (metadata->>'flow_id')::uuid AS cid
    FROM {schema}.jobs
    WHERE step_key = '__flow__'
      AND metadata @> jsonb_build_object('parent_flow_id', $1::uuid)
      AND metadata ? 'flow_id'
)
SELECT DISTINCT cid FROM (
    SELECT cid FROM receipt_children
    UNION
    SELECT cid FROM row_children
) u
"""

#: The descendants' drive (the dev-loop driver's face — the child is a
#: real flow and its rows need a claimer): the recursive CTE walks BOTH
#: lineage directions, like the cancellation walk. Receipts accelerate the
#: common case; the child root's ``parent_flow_id`` is the crash-safe law
#: when a create committed but its receipt was skipped or lost. The union's
#: dedup terminates the walk; the seed itself is EXCLUDED (``fid <> $1``;
#: the parent's own claim pass is tick's first half, never the descendants'
#: walk; re-including it would re-claim the parent's rows and the fork's
#: fresh children in the same pass; the mid-flight world the progress pins
#: stage).
DESCENDANT_FLOWS_SQL_TEMPLATE = """
WITH RECURSIVE tree AS (
    SELECT $1::uuid AS fid
    UNION
    SELECT child.cid
    FROM tree t
    JOIN LATERAL (
        SELECT (e.val)::uuid AS cid
        FROM {schema}.jobs j
        CROSS JOIN LATERAL jsonb_array_elements_text(j.metadata->'child_flows') AS e(val)
        WHERE (j.metadata->>'flow_id')::uuid = t.fid
          AND j.metadata ? 'child_flows'
        UNION
        SELECT (j.metadata->>'flow_id')::uuid AS cid
        FROM {schema}.jobs j
        WHERE j.step_key = '__flow__'
          AND j.metadata @> jsonb_build_object('parent_flow_id', t.fid)
          AND j.metadata ? 'flow_id'
    ) child ON true
)
SELECT fid FROM tree WHERE fid <> $1
"""

#: The child root's workflow name (the descendant runner's resolution —
#: the registry's key stamped on the root at create).
FLOW_WORKFLOW_NAME_SQL_TEMPLATE = """
SELECT metadata->>'workflow' AS workflow FROM {schema}.jobs
WHERE id = $1 AND step_key = '__flow__'
"""

"""Retry ladder and failure-class routing: count-and-repend retry handling
and the single failure-class classifier shared across workflow execution.

Module homes: the loop machinery's reclaim arm (the classifier's other
consumer) lives in ``_runner_loop``; the engine's propagation (the
terminal-fail cascade) in ``taskq.workflows.engine``.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast

import asyncpg
import structlog
from opentelemetry import trace

from taskq.backend._protocol import JobId
from taskq.obs import get_logger, safe_str
from taskq.retry import compute_backoff
from taskq.workflows._capture import redact_capture
from taskq.workflows._machinery import recorded_fault
from taskq.workflows._obs import record_step_laddered
from taskq.workflows._policy import (
    RetrySpec,
    TerminalEffect,
    WorkflowRetryOverride,
    canonical_retry_kind,
)
from taskq.workflows._progress import (
    KIND_NODE_TERMINAL,
    MESSAGE_TERMINAL_MAX,
)
from taskq.workflows.api._attempt import AttemptClaim, repend_attempt
from taskq.workflows.api._runner_defer import WORKFLOW_CANCELLED_CLASS
from taskq.workflows.api._sql_runner import (
    NODE_DEADLINE_REPEND_SQL,
    render_sql,
    wf_conn_fetchval,
)
from taskq.workflows.engine import finalize_node

if TYPE_CHECKING:
    from taskq.workflows._sql import WorkflowSql

__all__ = [
    "LadderOps",
    "deterministic_failure_leaf",
    "is_deterministic_authoring_failure",
    "is_infra_fault",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: the deadline's record stamp -- the pair below. The wf face records the same
#: pair: the deadline is the machinery's expiry, and the record reads like the
#: vanilla rows'.
DEADLINE_ERROR_CLASS: Final[str] = "TimeoutError"
DEADLINE_ERROR_MESSAGE: Final[str] = "start_to_close"

#: one statement, two consumers — never a drifted pair of inline strings.
_FAILED_COUNT_SQL = (
    "SELECT count(*) FROM {schema}.wf_step_ledger WHERE flow_id = $1 "
    "AND step_key = $2 AND COALESCE(map_index, -1) = COALESCE($3::bigint, -1) "
    "AND status = 'failed'"
)


def is_infra_fault(exc: BaseException) -> bool:
    """the LADDER-ROUTES-BY-FAILURE-CLASS classifier (the classifier's semantics
    decision, stated once) — the escape-point contract sharpened it to the
    ESCAPE-POINT contract: the classifier reads WHERE the error escaped,
    never merely its type. It is consulted only at the MACHINERY
    boundary (a driver/sweep/client statement failed — the loop's own
    state reads, the ledger claims, the advance, the exhaust): a
    RECLAIM-ELIGIBLE transport fault (connection loss, admin shutdown,
    interface failure — the storm's ConnectionDoesNotExist class) routes
    to RECLAIM and never burns the retry ladder; the vanilla lease
    machinery re-claims from the ledger — the ledger row says 'crashed',
    the ladder counts 'failed'.

    The BODY boundary never consults this function: an exception the
    BODY raised is a body failure by WHERE it escaped — a body-raised
    ``ConnectionError`` exhausts the loop as the body failure it is (the
    body cannot forge an infra fault; the STRANDED-FLOW wedge — 20
    crashed rows, a ``running`` flow forever — is the rejected variant,
    covered by the body-failure control tests). ``TimeoutError`` is here for
    the same reason: at a machinery boundary it can only be a bounded checkout
    or statement that ran out of time. Either can expire while the body is
    running, and both reach this boundary as the machinery's own
    :class:`taskq.workflows._machinery.MachineryTimeoutError` marker: the body
    boundaries re-raise an unwrapped or ``BaseExceptionGroup``-embedded marker
    rather than classifying arbitrary body ``TimeoutError`` exceptions, so a
    body's own ``TimeoutError`` or an author exception wrapping a machinery
    timeout via ``__cause__`` stays at the body boundary and spends the retry
    ladder."""
    import asyncpg as _asyncpg

    infra: tuple[type[BaseException], ...] = (
        _asyncpg.exceptions.ConnectionDoesNotExistError,
        _asyncpg.exceptions.InterfaceError,
        _asyncpg.exceptions.AdminShutdownError,
        _asyncpg.exceptions.CannotConnectNowError,
        ConnectionError,
        TimeoutError,
    )
    return isinstance(exc, infra)


def _deterministic_classes() -> tuple[type[BaseException], ...]:
    """Deterministic authoring-failure classes (fail-closed engine refusals):
    each is raised by an engine gate for a defect that retrying cannot fix.
    Shared by both the routing predicate and the terminal record-class helper.

    The route's membership is the ENGINE-PRIVATE raiser
    (:class:`taskq.workflows.chain._EngineRouterNotTotal`), never the public
    ``RouterNotTotal``: a body that raises or chains the public class is not
    an engine refusal and keeps its own retry budget and recorded class."""
    from taskq.exceptions import ReservedTimerNamespaceError
    from taskq.workflows._emit import (
        EmitCapacityCorruptionError,
        EmitReservationExceededError,
        MapIndexExhaustedError,
        PageDivergedError,
    )
    from taskq.workflows._progress import ProgressRefusedError
    from taskq.workflows._types import MapIndexSchemaError
    from taskq.workflows.api._childflow import (
        ChildFlowLostError,
        ChildResultContractError,
        ChildWorkflowNoTerminalError,
        SpawnDepthExceededError,
        SpawnKeyReservedError,
        SpawnResultModelError,
        SpawnRootNotLiveError,
        SpawnTargetNotAWorkflowError,
    )
    from taskq.workflows.api._runner_errors import (
        ChainBarrierConservationError,
        ClaimEpochMissingError,
        DuplicateSubstepError,
        EmitOutsideChainSourceError,
        EmitTransactionError,
        RunReservationAncestorConflictError,
        SkippedFanOutSourceError,
        VanishedNodeError,
        WorkflowResultDetailUnavailableError,
        _RouteForkMissingError,  # pyright: ignore[reportPrivateUsage]  # Why: the fail-closed guard's own refusal is deterministic by construction; its home is the runner's error module.
    )
    from taskq.workflows.api._validate import WorkflowValidationError
    from taskq.workflows.chain import (
        _EngineRouterNotTotal,  # pyright: ignore[reportPrivateUsage]  # Why: only the engine's own route throws are deterministic; the public class stays caller-classified.
    )
    from taskq.workflows.definitions import (
        DuplicateStepBodyError,
        DuplicateWorkflowError,
        FanInBoundExceededError,
    )

    return (
        ProgressRefusedError,
        PageDivergedError,
        EmitReservationExceededError,
        EmitCapacityCorruptionError,
        MapIndexExhaustedError,
        MapIndexSchemaError,
        FanInBoundExceededError,
        DuplicateStepBodyError,  # compile-time body collision (e.g. symbol spawn registering conflicting loop escalations): retrying in-process cannot resolve it.
        DuplicateWorkflowError,  # compile-time conflict (e.g. symbol spawn against a same-named graph): retrying in-process cannot resolve it.
        WorkflowValidationError,  # invalid child graph on symbol spawn: retrying in-process cannot repair authoring validation errors.
        _EngineRouterNotTotal,
        _RouteForkMissingError,
        ReservedTimerNamespaceError,
        SpawnDepthExceededError,
        SpawnKeyReservedError,
        ChildFlowLostError,
        SpawnResultModelError,  # never plain TypeError: every body TypeError would turn terminal.
        SpawnRootNotLiveError,  # a cancelled or terminal spawning root cannot revive on retry.
        ChildResultContractError,  # the join's decode refusal (the declared result= model cannot read the child's row).
        ChildWorkflowNoTerminalError,  # never plain ChildWorkflowUnknownError: the unregistered-NAME refusal keeps its rolling-deploy retry tolerance.
        SpawnTargetNotAWorkflowError,  # a symbol-less callable never becomes a workflow; same split from the base as above.
        ClaimEpochMissingError,
        VanishedNodeError,
        DuplicateSubstepError,
        EmitOutsideChainSourceError,
        EmitTransactionError,
        SkippedFanOutSourceError,
        WorkflowResultDetailUnavailableError,
        RunReservationAncestorConflictError,  # the spawn's structural self-deadlock: no re-run gives the child a disjoint bucket.
        ChainBarrierConservationError,
    )


def find_embedded_exception[T: BaseException](
    exc: BaseException,
    classes: tuple[type[T], ...],
    *,
    follow_cause: bool = True,
) -> T | None:
    """The ONE typed, private, cycle-bounded embedded-leaf finder
    shared by deterministic classification, backpressure routing, and
    task-grouped machinery timeouts.

    Contract: match the CURRENT object before descent; traverse
    ``BaseExceptionGroup.exceptions`` left-to-right recursively; when
    *follow_cause* is ``True`` (the default), then traverse the explicit
    ``__cause__`` chain (pass ``follow_cause=False`` when an author exception
    chaining a marker via ``__cause__`` must stay an author failure); one
    identity ``seen`` set for the whole traversal (a cycle or a shared subgroup
    can neither loop nor blow the stack). Implicit ``__context__`` is NEVER
    traversed: a previously handled control exception hiding in context is not
    this body's outcome. Returns the ACTUAL first matching exception object
    (never a class-name recreation) so the caller's disposition carries the
    leaf's own validated facts; ``None`` when no leaf matches."""
    seen: set[int] = {id(exc)}

    def _walk(candidate: BaseException) -> T | None:
        if isinstance(candidate, classes):
            return candidate
        if isinstance(candidate, BaseExceptionGroup):
            for leaf in cast(
                "tuple[BaseException, ...]", candidate.exceptions
            ):  # Why: pyright narrows BaseExceptionGroup to BaseExceptionGroup[Unknown], so .exceptions is partially unknown without this cast (verified probe) — the members are BaseException by the group's own contract.
                if id(leaf) in seen:
                    continue
                seen.add(id(leaf))
                found = _walk(leaf)
                if found is not None:
                    return found
        if follow_cause:
            cause = candidate.__cause__
            if cause is not None and id(cause) not in seen:
                seen.add(id(cause))
                return _walk(cause)
        return None

    return _walk(exc)


def deterministic_failure_leaf(exc: BaseException) -> BaseException:
    """The error object the terminal record must describe.

    A deterministic refusal can travel inside an ``ExceptionGroup`` or a
    ``__cause__`` wrapper (the shapes a body's ``asyncio.TaskGroup`` or
    ``gather`` produce). The record names the deterministic LEAF's class, so
    its message must be the leaf's own text — otherwise the row says
    ``DuplicateSubstepError`` and the operator reads ``unhandled errors in a
    TaskGroup``. Falls back to the raised object when no deterministic leaf is
    embedded, which leaves every non-grouped message byte for byte."""
    leaf = find_embedded_exception(exc, _deterministic_classes())
    return leaf if leaf is not None else exc


def _record_class_name(leaf: BaseException) -> str:
    """The durable record name of a failure leaf.

    The engine's private route raiser records as the public
    ``RouterNotTotal`` — the durable row and projection name the class the
    docs and the operator surfaces teach, not the engine's subclass."""
    from taskq.workflows.chain import (
        _EngineRouterNotTotal,  # pyright: ignore[reportPrivateUsage]  # Why: the record-name mapping is exactly the seam this private class exists for.
    )

    return "RouterNotTotal" if isinstance(leaf, _EngineRouterNotTotal) else type(leaf).__name__


def _find_deterministic_leaf(exc: BaseException) -> str | None:
    """The FIRST deterministic leaf's own RECORD name (the shared walker's
    deterministic face); None when nothing deterministic is carried."""
    leaf = find_embedded_exception(exc, _deterministic_classes())
    return _record_class_name(leaf) if leaf is not None else None


def is_deterministic_authoring_failure(exc: BaseException) -> bool:
    """the FAILURE-CLASS ROUTING RULE's deterministic leg (the rule
    stated once, pinned per class): a DETERMINISTIC authoring failure
    never rides the retry ladder.

    The classes are :func:`_deterministic_classes`' own tuple (the
    engine's own fail-closed refusals — each re-raises on every retry,
    so a retry budget spent on one is the record's lie). The GROUPED
    face (N2): a body that emits pages inside ``asyncio.TaskGroup`` (or
    a multi-coroutine gather) receives an ``ExceptionGroup`` — the
    group is an ordinary ``Exception`` to the body arm, but the
    deterministic facts ride its LEAVES: a grouped deterministic error
    IS deterministic (re-running the body re-presents the same page and
    re-raises the same leaf), recursively over nested groups and,
    defensively, over a wrapped ``__cause__``.
    """
    return _find_deterministic_leaf(exc) is not None


class _LadderHost(Protocol):
    """The runner surface the ladder reads (the split's typed seam —
    the fields live on the runner, the machinery here)."""

    pool: asyncpg.Pool
    wsql: WorkflowSql
    schema: str
    compiled: Any  # the compiled workflow (the declared capture's source)
    _worker_id: JobId
    # Host-side gate for bounded-run emit-capacity probes and post-COMMIT
    # drain triggering.
    _emit_capacity: bool
    #: The runner's pool-checkout bound (its own settlement deadline).
    _acquire_timeout: float

    async def _drain_created_intent(self, flow_id: JobId, intent_created: bool) -> None: ...

    def _redact_hook(self) -> Callable[[str], str] | None:
        """The workflow's declared redact hook (the capture writer's and the
        failure-persistence paths' supplier)."""
        ...

    async def _project_auto(
        self, flow_id: JobId, node_id: JobId, kind: str, payload: dict[str, Any]
    ) -> None: ...


class LadderOps(_LadderHost):
    """The runner's ladder mixin (the machinery's home; the runner
    composes it)."""

    __slots__ = ()

    def _map_child_ladder_terms(self, node_key: str) -> tuple[int, str]:
        """The fork-spawned map child's ladder terms: the
        SOURCE's ``map_max_attempts`` + ``retry_kind`` — the same
        inheritance the progress schema's read carries
        (:meth:`_progress_schema`: the ``.item`` / ``.item:`` derived
        namespaces have no decl of their own). A step key that is no
        map child (an outbox consumer, the escalation step) keeps the
        engine's defaults (3 / transient) — correct for every key the
        fork never spawned."""
        source: Any = None
        if node_key.endswith(".item"):
            source = self.compiled.nodes.get(node_key[: -len(".item")])
        elif ".item:" in node_key:
            source = self.compiled.nodes.get(node_key.split(".item:", 1)[0])
        if source is not None:
            return source.map_max_attempts, source.retry_kind if source.retry_kind else "transient"
        return 3, "transient"

    def _target_retry_spec(self, node: Any, row: dict[str, Any]) -> RetrySpec | None:
        """Read the declared source/effect resolver that planned this exact row."""
        registered = getattr(self, "_terminal_effects", {}).get(row["step_key"])
        if registered is not None:
            retry = registered.effect.policy.retry
            return retry if isinstance(retry, RetrySpec) else None
        if node is not None:
            resolved = getattr(node, "execution_policy", None)
            return resolved.retry if resolved is not None else None
        chain = getattr(self, "_chain_steps", {}).get(row["step_key"])
        if chain is None:
            return None
        return chain.resolved_policy(row["step_key"], resolve_names=False).retry

    def _terminal_effect_for(self, node: Any, row: dict[str, Any]) -> TerminalEffect | None:
        from taskq.workflows._effects import effect_for_source

        return effect_for_source(getattr(self, "_terminal_effects", {}), str(row["step_key"]))

    @staticmethod
    def _row_ladder_terms(
        row: dict[str, Any], node: Any, fallback: tuple[int, str]
    ) -> tuple[int, str]:
        max_attempts = row.get("max_attempts")
        retry_kind = row.get("retry_kind")
        if max_attempts is None:
            max_attempts = fallback[0]
        if retry_kind is None:
            retry_kind = fallback[1]
        return (
            int(max_attempts),
            canonical_retry_kind(str(retry_kind)),
        )

    async def _route_refused_attempt(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        exc: Exception,
        *,
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> str:
        """Settle a claimed attempt the machinery refused BEFORE its body ran.

        The skip predicate's gate and the fleet admission gate both decide about
        an attempt outside the body boundary, and both owe the same settlement:
        the ladder's route (a deterministic class terminal-fails on this attempt
        with its own class on the record; anything else spends the budget it
        declares) reported in the tail's outcome vocabulary. Nothing may escape
        here — an escaping raise would leave the just-claimed node ``running``
        until its lease expired.

        Returns ``"deferred"`` / ``"cancelled"`` / ``"fenced"`` / ``"laddered"``.
        """
        route = await self._ladder_or_fail(
            flow_id,
            row,
            attempt,
            node,
            exc,
            claim_epoch=claim_epoch,
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
        )
        if route == "deferred":
            return "deferred"
        if route in ("cancelled", "fenced"):
            # A fenced attempt wrote no terminal: it is not a laddered failure
            # and must not emit the ladder's retried=False event (the caller's
            # label echoes the ledger row, which says fenced).
            return route
        record_step_laddered(trace.get_current_span(), exc, retried=route == "retried")
        return "laddered"

    async def _ladder_or_fail(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        exc: Exception,
        *,
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> Literal["retried", "failed", "cancelled", "fenced", "deferred"]:
        """The ladder: an attempt failure emits no terminal —
        the node re-pends with backoff until ``max_attempts``, then
        terminal-fails (the failed-parent propagation takes over). ``permanent`` retry
        kinds fail immediately (the classifier knob). Returns the
        route the ladder took — ``"retried"`` (the re-pend; the attempt's
        span echoes it on the ``wf.laddered`` event) or ``"failed"`` (the
        terminal landed); a fenced terminal-mark CAS (a peer owns the row)
        returns ``"fenced"``, and a cancelled/parked row its own label.

        A
        fork-spawned map child (``<src>.item`` / ``<src>.item:<tag>``)
        has no compiled decl of its own — the ladder reads the SOURCE's
        ``map_max_attempts`` (the knob the operator wired onto the
        map_source, stamped on the child rows by the fork). The
        pre-fix fallback (the bare 3) made the ROW LIE: the record
        carried the operator's budget, the death came at the hardcoded
        ceiling (the team's probe: a plain step wired 7 laddered 7; a
        map item wired 7 died at 3).

        the DETERMINISTIC ROUTE (the failure-class routing rule —
        :func:`is_deterministic_authoring_failure`): a DETERMINISTIC
        authoring failure finalizes immediately with the named class, the
        ladder unburned — whatever the declared ``retry_kind`` (the rule
        outranks the knob: a retry budget spent on a deterministic death
        is the record's lie)."""
        fallback = (
            (node.max_attempts, node.retry_kind or "transient")
            if node is not None
            else self._map_child_ladder_terms(row["step_key"])
        )
        max_attempts, retry_kind = self._row_ladder_terms(row, node, fallback)
        retry_spec = self._target_retry_spec(node, row)
        # ONE walk of the exception tree: the routing decision (deterministic
        # or laddered) and the record (class + message) both read the same
        # embedded deterministic leaf, falling back to the raised object when
        # none is embedded. Walking once here keeps the write, its
        # projection, and the message from disagreeing — and from
        # re-traversing a deeply nested group apiece.
        found = find_embedded_exception(exc, _deterministic_classes())
        deterministic = found is not None
        leaf: BaseException = found if found is not None else exc
        recorded_class = _record_class_name(leaf)
        # resume-not-retry: the ladder counts the ledger's
        # 'failed' rows — the claim's attempt ordinal increments on every
        # claim (holds' resumes included), so a hold-heavy node keeps its
        # full retry curve (the shared-counter variant — 2 holds +
        # max_attempts=3 = terminal failure with zero retries — is pin
        # 7's red forever). the deterministic route skips the count (the
        # ladder is not consulted).
        failed_count = 0
        if not deterministic:
            failed_count = int(
                await wf_conn_fetchval(
                    self.pool,
                    self.schema,
                    _FAILED_COUNT_SQL,
                    flow_id,
                    row["step_key"],
                    row["map_index"],
                    acquire_timeout=self._acquire_timeout,
                )
            )
        override = (
            retry_spec.classify(
                exc,
                failed_count + 1,
                flow_id=str(flow_id),
                step_key=str(row["step_key"]),
            )
            if retry_spec is not None and not deterministic
            else None
        )
        if (
            retry_spec is not None
            and isinstance(override, WorkflowRetryOverride)
            and not override.consume_budget
        ):
            from taskq.workflows.api._runner_defer import policy_retry_defer

            # The classifier only sees this body exception. Deadlines, control
            # flow, deterministic engine authoring faults, cancellation, and
            # infrastructure never enter this arm.
            assert override.delay is not None
            outcome = await policy_retry_defer(
                self.pool,
                self.wsql,
                flow_id=flow_id,
                row=row,
                worker_id=self._worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
                exc=exc,
                delay=override.delay,
                capture_policy=self.compiled.capture,
                redact=self._redact_hook(),
                project_auto=self._project_auto,
                terminal_effect=self._terminal_effect_for(node, row),
                acquire_timeout=self._acquire_timeout,
            )
            return (
                "deferred"
                if outcome == "deferred"
                else (
                    "cancelled"
                    if outcome == "cancelled"
                    else "fenced"
                    if outcome == "fenced"
                    else "failed"
                )
            )
        if override is not None and override.kind is not None:
            retry_kind = override.kind
        backoff_s = (
            override.delay.total_seconds()
            if override is not None and override.delay is not None
            else (
                compute_backoff(retry_spec.policy, failed_count + 1).total_seconds()
                if retry_spec is not None
                else 0.05 * (2**failed_count)
            )
        )
        # One full-fenced transaction owns both the row transition and the
        # claim-owned ledger result. A cancelled row is not another failed
        # attempt; a stale row cannot report a retry it did not write.
        cancel_fenced_class: str | None = None
        if not deterministic:
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn, conn.transaction():
                disposition = await repend_attempt(
                    conn,
                    self.wsql,
                    claim=AttemptClaim(
                        job_id=JobId(row["id"]),
                        flow_id=flow_id,
                        step_key=row["step_key"],
                        worker_id=self._worker_id,
                        attempt=attempt,
                        claim_epoch=claim_epoch,
                        ledger_id=ledger_id,
                        ledger_claimed_at=ledger_claimed_at,
                        map_index=row["map_index"],
                    ),
                    error_class=type(exc).__name__,
                    error_message=redact_capture(
                        safe_str(exc),
                        redact=self._redact_hook(),
                        fail_closed=True,
                        flow_id=str(flow_id),
                        step_key=str(row["step_key"]),
                    )[:MESSAGE_TERMINAL_MAX],
                    failures_before=failed_count,
                    max_attempts=max_attempts,
                    retry_kind=retry_kind,
                    backoff_s=backoff_s,
                    # Only the compiled chain_source declaration enters the
                    # logical-source carrier domain. Static/map/chain-step
                    # rows keep their physical claim ordinal unchanged.
                    chain_source=getattr(node, "kind", None) == "chain_source",
                )
                if disposition == "cancel_fenced":
                    # Capture the committed class BEFORE this transaction
                    # releases its row: a generic operator retry can legally
                    # re-arm the cancelled node immediately after commit and
                    # clear the old episode's class before projection.
                    cancel_fenced_class = await conn.fetchval(
                        render_sql(
                            "SELECT error_class FROM {schema}.jobs WHERE id = $1",
                            self.schema,
                        ),
                        JobId(row["id"]),
                    )
            if disposition == "repended":
                return "retried"
            if disposition == "cancel_fenced":
                # The cancel won the terminal race: project the class captured
                # in its own transaction, never a fresh episode installed by a
                # post-commit operator retry.
                await self._project_auto(
                    flow_id,
                    JobId(row["id"]),
                    KIND_NODE_TERMINAL,
                    {
                        "outcome": "cancelled",
                        "step_key": row["step_key"],
                        "error_class": cancel_fenced_class or WORKFLOW_CANCELLED_CLASS,
                    },
                )
                return "cancelled"
            if disposition == "stale":
                return "fenced"
        final = await finalize_node(
            self.pool,
            self.wsql,
            flow_id=flow_id,
            job_id=JobId(row["id"]),
            step_key=row["step_key"],
            worker_id=self._worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            outcome="failed",
            # THE RECORD'S OWN TRUTH (N2): the deterministic terminal names
            # the DETERMINISTIC refusal's own class — a grouped
            # deterministic error records its deterministic LEAF's name
            # (the refusal the remedy names), never the group's own
            # wrapper name.
            error_class=recorded_class,
            # The engine redacts before applying the terminal bound. Cutting
            # here first could leave an unrecognizable credential prefix.
            error_message=safe_str(leaf),
            capture_policy=self.compiled.capture,  # pyright: ignore[reportAttributeAccessIssue]  # Why: the declared capture policy rides the compile (the workflow decorator's declaration); the host protocol's compiled is the runner's Any-typed field.
            redact=self._redact_hook(),
            map_index=row["map_index"],
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            emit_capacity=self._emit_capacity,
            terminal_effect=(None if deterministic else self._terminal_effect_for(node, row)),
            terminal_reason=(
                "non_retryable" if retry_kind == "non_retryable" else "retry_exhausted"
            ),
            acquire_timeout=self._acquire_timeout,
        )
        await self._drain_created_intent(flow_id, final.intent_created)
        if final.applied:
            committed_cancel = final.outcome == "cancelled"
            await self._project_auto(
                flow_id,
                JobId(row["id"]),
                KIND_NODE_TERMINAL,
                {
                    "outcome": final.outcome,
                    "step_key": row["step_key"],
                    # THE RECORD'S OWN TRUTH, projected: the same
                    # leaf the terminal write just used — the deterministic
                    # LEAF's own class name (a grouped deterministic error
                    # projects the leaf, never the group's wrapper name).
                    # A cancel winning the terminal race instead supplies its
                    # own class, matching the converted jobs/ledger records.
                    "error_class": (
                        (final.error_class or WORKFLOW_CANCELLED_CLASS)
                        if committed_cancel
                        else recorded_class
                    ),
                },
            )
            return "cancelled" if committed_cancel else "failed"
        # applied=False on a claimed path is the terminal-mark CAS's fence: a
        # peer owns the row (the ledger records this attempt 'fenced'). The
        # identity-less arm (ledger_id is None) is not a fence and keeps the
        # 'failed' label.
        return "fenced" if ledger_id is not None else "failed"

    async def _deadline_disposition(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        *,
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> str:
        """the DEADLINE'S DISPOSITION (the wf face of the vanilla
        ``_handle_timeout`` — the start_to_close expiry's own ladder arm,
        the deferral's SIBLING: a START_TO_CLOSE TimeoutError is a REAL
        attempt burn, never a Snooze):

        * the attempt BURNS — the claim's increment stands, the ledger's
          failed row records the deadline (the truthful
          :data:`DEADLINE_ERROR_CLASS`/message pair — the vanilla rows'
          own stamp, never the private marker's name), and the row
          re-pends at the ladder's own backoff curve until
          ``max_attempts`` then terminal-fails (the retry per the
          contract; ``permanent`` fails immediately — the ladder's own
          arms);
        * the CANCEL WINS (the vanilla ``mark_retry``'s own law, mirrored
          in-statement — a phase-carrying row on EITHER carrier matches
          no arm of ``NODE_DEADLINE_REPEND_SQL``): the node terminalises
          'cancelled' through the wf terminal door (the deferral's
          cancel_fenced shape — the cancel's vocabulary, the ledger row
          the cancel's record), never re-queued under the deadline's
          backoff;
        * the ZOMBIE (the claim fence matched nothing — a newer attempt
          owns the row): the ledger records 'fenced' keyed on the claim's
          own instant (the re-mint guard's own shape), — never a
          running row left forever.

        Returns the attempt's outcome label (the caller's log line — the
        ROW is the truth, this is the record's echo): ``"laddered"`` /
        ``"cancelled"`` / ``"fenced"``."""
        from taskq.workflows.api._runner_defer import route_defer_terminal

        fallback = (
            (node.max_attempts, node.retry_kind or "transient")
            if node is not None
            else self._map_child_ladder_terms(row["step_key"])
        )
        max_attempts, retry_kind = self._row_ladder_terms(row, node, fallback)
        retry_spec = self._target_retry_spec(node, row)
        # the ladder's own count + curve (the burn prices like any body
        # failure: the ledger's failed rows count, the backoff doubles).
        failed_count = int(
            await wf_conn_fetchval(
                self.pool,
                self.schema,
                _FAILED_COUNT_SQL,
                flow_id,
                row["step_key"],
                row["map_index"],
                acquire_timeout=self._acquire_timeout,
            )
        )
        # Deadline enforcement stays outside the author classifier. Its policy
        # is still RETRY, with the same failed ordinal and full declared curve.
        backoff_s = (
            compute_backoff(retry_spec.policy, failed_count + 1).total_seconds()
            if retry_spec is not None
            else 0.05 * (2**failed_count)
        )
        exhausted = retry_kind == "non_retryable" or failed_count + 1 >= max_attempts
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn, conn.transaction():
            rec = await conn.fetchrow(
                render_sql(NODE_DEADLINE_REPEND_SQL, self.schema),
                row["id"],
                backoff_s,
                exhausted,
                # the deadline's disposition flips only the row the caller's
                # own claim holds; a zombie's no-match routes to the zombie
                # face below.
                self._worker_id,
                attempt,
                claim_epoch,
            )
            if rec is None:
                # the claim fence matched nothing — the row moved to a newer
                # attempt, the winner owns it. The ledger's 'fenced' keyed on
                # the claim's own instant (the re-mint guard — a re-minted row
                # is the live winner's, never ours).
                if ledger_id is not None:
                    await conn.execute(
                        self.wsql.ledger_fence_by_id,
                        ledger_id,
                        DEADLINE_ERROR_CLASS,
                        ledger_claimed_at,
                    )
                verdict = "fenced"
            else:
                verdict = str(rec["verdict"])
                # The cancel_fenced verdict writes NO ledger terminal here: the
                # cancel route below takes the node's terminal through the
                # engine's tx1, which writes the job row AND this claim's ledger
                # row under one resolved class. A pre-write would pin the
                # operator's class before the engine could resolve a peer
                # cause, and would leave a terminal ledger row beside a job the
                # route then refused to terminalise.
                if ledger_id is not None and verdict != "cancel_fenced" and not exhausted:
                    # A repended attempt needs its failed history now. The
                    # exhausted terminal instead lets finalize_node write
                    # the ledger with the jobs row in one transaction; a
                    # cancel racing that finalize may convert both to
                    # cancelled, which a premature failed write would block.
                    await conn.execute(
                        self.wsql.ledger_terminal_by_id,
                        ledger_id,
                        "failed",
                        None,
                        DEADLINE_ERROR_CLASS,
                        redact_capture(
                            DEADLINE_ERROR_MESSAGE,
                            redact=self._redact_hook(),
                            fail_closed=True,
                            flow_id=str(flow_id),
                            step_key=str(row["step_key"]),
                        )[:MESSAGE_TERMINAL_MAX],
                        None,
                        ledger_claimed_at,
                    )
        if verdict == "fenced":
            logger.info(
                "node.deadline-fenced",
                run_id=str(flow_id),
                node=row["step_key"],
                error_class=DEADLINE_ERROR_CLASS,
            )
            return "fenced"
        if verdict == "cancel_fenced":
            # the node terminalises through the wf terminal door (the own route
            # — the ledger's terminal + finalize_node + the projection ride
            # it).
            committed = await route_defer_terminal(
                self.pool,
                self.wsql,
                flow_id=flow_id,
                row=row,
                worker_id=self._worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
                capture_policy=self.compiled.capture,  # pyright: ignore[reportAttributeAccessIssue]  # Why: the declared capture policy rides the compile (the ladder's own call shape — the host's compiled is Any-typed).
                redact=self._redact_hook(),
                project_auto=self._project_auto,
                outcome="cancelled",
                error_class=WORKFLOW_CANCELLED_CLASS,
                error_message=(
                    "cancelled while past its start_to_close "
                    "(the operator's cancel outranks the deadline)"
                ),
                acquire_timeout=self._acquire_timeout,
            )
            logger.info(
                "node.deadline-cancelled" if committed == "cancelled" else "node.deadline-fenced",
                run_id=str(flow_id),
                node=row["step_key"],
                error_class=WORKFLOW_CANCELLED_CLASS,
            )
            return "cancelled" if committed == "cancelled" else "fenced"
        # the row re-pended at the backoff (the burn's retry). The budget's
        # bound: past max_attempts — or a ``permanent`` kind — the deadline
        # terminal-fails the node (the ladder's own exhaustion face, the
        # deadline's stamp on the record).
        committed_cancel = False
        terminal_fenced = False
        if exhausted:
            final = await finalize_node(
                self.pool,
                self.wsql,
                flow_id=flow_id,
                job_id=JobId(row["id"]),
                step_key=row["step_key"],
                worker_id=self._worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
                outcome="failed",
                error_class=DEADLINE_ERROR_CLASS,
                error_message=DEADLINE_ERROR_MESSAGE,
                capture_policy=self.compiled.capture,  # pyright: ignore[reportAttributeAccessIssue]
                redact=self._redact_hook(),
                map_index=row["map_index"],
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
                emit_capacity=self._emit_capacity,
                terminal_effect=self._terminal_effect_for(node, row),
                terminal_reason="deadline",
                acquire_timeout=self._acquire_timeout,
            )
            await self._drain_created_intent(flow_id, final.intent_created)
            committed_cancel = final.applied and final.outcome == "cancelled"
            terminal_fenced = not final.applied and ledger_id is not None
            if final.applied:
                await self._project_auto(
                    flow_id,
                    JobId(row["id"]),
                    KIND_NODE_TERMINAL,
                    {
                        "outcome": final.outcome,
                        "step_key": row["step_key"],
                        "error_class": (
                            (final.error_class or WORKFLOW_CANCELLED_CLASS)
                            if committed_cancel
                            else DEADLINE_ERROR_CLASS
                        ),
                    },
                )
        logger.info(
            "node.deadline-exceeded",
            run_id=str(flow_id),
            node=row["step_key"],
            attempt=attempt,
            error_class=DEADLINE_ERROR_CLASS,
            exhausted=exhausted,
        )
        if terminal_fenced:
            return "fenced"
        return "cancelled" if committed_cancel else "laddered"

    async def _reclaim_step(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        exc: Exception,
        *,
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> None:
        """the STEP NODE'S MACHINERY RECLAIM (the claim tail's
        escape-point contract — the machinery boundary, the classifier's law applied
        SYMMETRICALLY): an INFRA fault escaping the claim tail's own
        statements (:meth:`_finalize_success` on EITHER face — the hit's
        and the miss's finalize share this one seat — plus the receipt
        write and the cache store) is the RECLAIM class:

        * the ledger records the MACHINERY's truth — ``crashed``, never
          ``failed`` (the ladder is UNTOUCHED, no failure record lands,
          the retry budget is never spent on a transport blip);
        * the row re-pends (the vanilla re-claim's own statement —
          ``NODE_REPEND_SQL_TEMPLATE``, the loop driver's
          ``_reclaim_loop`` shape) — the node stands RECLAIM-ELIGIBLE;
        * the ESCAPE ITSELF IS PRESERVED — the caller re-raises: the
          fault surfaces to the driver (the worker loop counts it),
          and the cleared-fault RE-DRIVE completes the step —
          via the HIT when the step is cached (the body still never
          runs; the cache's whole point).

        One fault, one semantics: the identical fault at either
        finalize face takes the identical seat — never a second patched
        boundary."""
        error_class, raw_message = recorded_fault(exc)
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn, conn.transaction():
            await repend_attempt(
                conn,
                self.wsql,
                claim=AttemptClaim(
                    job_id=JobId(row["id"]),
                    flow_id=flow_id,
                    step_key=row["step_key"],
                    worker_id=self._worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                    map_index=row["map_index"],
                ),
                error_class=error_class,
                error_message=redact_capture(
                    raw_message,
                    redact=self._redact_hook(),
                    fail_closed=True,
                    flow_id=str(flow_id),
                    step_key=str(row["step_key"]),
                )[:MESSAGE_TERMINAL_MAX],
                failures_before=0,
                max_attempts=1,
                retry_kind="transient",
                backoff_s=0.05,
                machinery_crashed=True,
                # Reclaim can persist a legacy source's current ordinal but
                # never turns infrastructure into another authored failure.
                chain_source=(
                    getattr(self.compiled.nodes.get(row["step_key"]), "kind", None)
                    == "chain_source"
                ),
            )

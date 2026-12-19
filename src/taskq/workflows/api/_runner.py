"""The flow RUNNER: lowers a :class:`CompiledWorkflow` into the
engine's rows and drives them — ``create_flow(spec, input)`` (the
run carries its input, cross-flow data never dies in a Python closure),
the dispatch loop whose bodies resolve FROM the REGISTERED DEFINITION
when an entry exists and from the compiled node on a direct unregistered
run. A per-call body map is the rejected double-dispatch shape.
The test/demo driver is
``drive(flow_id, until=…)`` (no consumer hand-rolls a
dispatch-poll loop).

A claimable node is ``pending`` + ``deps_pending
= 0`` on a live flow; the claim is one fenced statement (the row goes
``running`` under this worker's id, the attempt increments — the only
grant of work); the body runs with the DECODED parent results
(jsonb decoded once); the finalize is the engine's own
``finalize_node`` (the two-tx shape unchanged). A body exception ladders:
attempt failures emit no terminal — the node re-pends with
backoff until ``max_attempts``, then terminal-fails and the failed-parent propagation
takes over (the cascade / the collect fan-in, per the edges' declared
policy).

The runner is the API's test/demo driver and the reference worker shape —
a fleet worker replaces only the claim loop's concurrency, never the
semantics.

Module map:

* ``_sql_runner`` — named SQL statements;
* ``_runner_codec`` — JSONB envelope serialization boundary;
* ``_runner_errors`` — :class:`WorkflowRunError`;
* ``_ctx`` / ``_ctx_wait`` / ``_ctx_cancel`` — step runtime context, HITL
  wait/deliver machinery, and live cancellation state;
* ``_runner_loop`` — loop driver and reclaim handling;
* ``_runner_chain`` — chain step routed finalize;
* ``_runner_ladder`` — retry ladder and failure-class classifier;
* ``_runner_exit`` — typed early-exit and manual resume;
* ``_runner`` (this module) — driving loop: create, dispatch,
  finalize-success, args/codec resolution, cancel, and reads.

The public surface re-exports ``FlowRunner``/``StepContext``/
``WorkflowRunError`` from here; the concern modules keep the implementation
split readable without creating a second execution semantics.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable, Collection, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Self, cast
from uuid import UUID

import asyncpg
import structlog
from opentelemetry import trace
from opentelemetry.trace import SpanKind
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq._json import loads as _json_loads
from taskq.actor_config import UNSET
from taskq.backend._protocol import ConnLike, JobId, JobStatus
from taskq.constants import DEFAULT_DISPATCHER_COMMAND_TIMEOUT
from taskq.exceptions import RetryAfter, Snooze
from taskq.obs import get_logger, safe_start_span
from taskq.retry import RetryPolicy
from taskq.workflows._admission import (
    DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS,
    admit_active_run,
    adopt_committed_run,
    read_named_run,
    resolve_max_active_runs,
)
from taskq.workflows._cache import CachedStep
from taskq.workflows._capability import (
    RUN_RESERVATIONS_SCHEMA,
    WF_RUN_RESERVATION_LINEAGE_KEY,
    direct_capability_refusal,
    postgres_capability_error,
    required_workflow_schema,
    validate_required_worker_schema,
)
from taskq.workflows._decision_events import (
    emit_cache_hit,
    emit_loop_completed,
    emit_route_decisions,
    emit_step_skipped,
    loop_outcome_metadata,
    route_metadata,
    skip_metadata,
)
from taskq.workflows._emit import EmitBackpressure, prime_pool_target, run_pays_emit_capacity
from taskq.workflows._machinery import (
    MachineryTimeoutError,
    machinery_checkout,
    machinery_region,
    machinery_statement,
    machinery_transaction,
)
from taskq.workflows._obs import (
    finish_step_span,
    record_step_deferred,
    record_step_forked,
    record_step_held,
    record_step_join_fired,
    record_step_laddered,
    step_span_attributes,
    step_span_name,
)
from taskq.workflows._policy import (
    RetrySpec,
    TerminalEffect,
    declared_retry_kind,
    resolve_reservation_names,
    row_retry_curve,
)
from taskq.workflows._progress import (
    KIND_NODE_STARTED,
    KIND_NODE_TERMINAL,
    ProgressEmitter,
    project_auto_event,
)
from taskq.workflows._root_metadata import refuse_reserved_root_metadata
from taskq.workflows._sql import (
    BLOCKING_REASON_CHAIN_BARRIER,
    BLOCKING_REASON_JOIN,
    WorkflowSql,
)
from taskq.workflows._sql_barrier import (
    WF_BARRIER_SOURCE_KEY,
    WF_BARRIER_STEPS_KEY,
    WF_CHAIN_BARRIER_KEY,
)
from taskq.workflows._sql_finalize import (
    COLLECT_TRUNCATION_RECEIPT_SQL,
    FANIN_FAILURES_BYTE_CAP,
    STATIC_NODES_INSERT_SQL,
    WF_POST_BARRIER_KEY,
)
from taskq.workflows._types import (
    ChildSpec,
    FinalizeResult,
    ForkSpec,
    JoinSpec,
    NodeSpec,
    _jsonb,
    _row_metadata,
)
from taskq.workflows._unique_for import (
    DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
    WorkflowUniqueForNoIdentityWarner,
    acquire_unique_for_lock,
    find_run_within_window,
    resolve_unique_for_window,
    resolve_unique_states,
    validate_identity_key,
)
from taskq.workflows.api._app import (
    CompiledWorkflow,
    WorkflowSymbol,
    compile_workflow_symbol,
)
from taskq.workflows.api._ctx import StepContext, build_step_context
from taskq.workflows.api._ctx_cancel import CancelCarrier
from taskq.workflows.api._ctx_wait import HoldMintFencedError, NodeHeldError
from taskq.workflows.api._deps import deps_param_declared
from taskq.workflows.api._deps_factory import DepsResolution, DepsRotation, Generation
from taskq.workflows.api._graph import (
    Exit,
    NodeDecl,
    keyed_rate_limit_names,
    rate_limit_names,
    reservation_names,
    route_child_key,
)
from taskq.workflows.api._reflect import CallableMemo
from taskq.workflows.api._runner_chain import ChainOps
from taskq.workflows.api._runner_codec import (
    FLOW_INPUT_UNREAD,
    WF_NODE_KIND_KEY,
    FlowEntryShim,
    decode_flow_input,
    decode_result_with_detail,
    encode_data_arg,
    encode_result,
    jsonable,
    next_data,
)
from taskq.workflows.api._runner_defer import DeferOps
from taskq.workflows.api._runner_errors import (
    EmitOutsideChainSourceError,
    SkippedFanOutSourceError,
    VanishedNodeError,
    WorkflowRunCancelledError,
    WorkflowRunError,
    _RouteForkMissingError,  # pyright: ignore[reportPrivateUsage]  # Why: the fail-closed guard lives in this module's own error home; the underscore keeps it out of the caller-catchable surface.
)
from taskq.workflows.api._runner_exit import ExitOps
from taskq.workflows.api._runner_ladder import (
    LadderOps,
    find_embedded_exception,
    is_deterministic_authoring_failure,
    is_infra_fault,
)
from taskq.workflows.api._runner_loop import LoopOps
from taskq.workflows.api._sql_runner import (
    CLAIMABLE_NODES_SQL_TEMPLATE,
    FLOW_CANCELLED_SQL_TEMPLATE,
    FLOW_FAILURE_SQL_TEMPLATE,
    FLOW_NODE_CENSUS_SQL_TEMPLATE,
    FLOW_PAYLOAD_SQL_TEMPLATE,
    FLOW_REQUIRED_WORKER_SCHEMA_SQL_TEMPLATE,
    FLOW_STATUS_SQL_TEMPLATE,
    HELD_COUNT_SQL_TEMPLATE,
    INPUT_KEY,
    ITEM_KEY,
    NODE_CLAIM_SQL_TEMPLATE,
    NODE_CLAIM_WITH_LEASE_SQL_TEMPLATE,
    PARENT_RESULTS_BY_KEY_SQL_TEMPLATE,
    ROOT_PRIORITY_STAMP_SQL_TEMPLATE,
    ROOT_START_SQL_TEMPLATE,
    SKIPPED_RESULT,
    SUCCEEDED_RESULTS_SQL_TEMPLATE,
    TERMINAL_RESULT_SQL_TEMPLATE,
    WF_ARGS_KEY,
    render_sql,
)
from taskq.workflows.chain import (
    Chain,
    _EngineRouterNotTotal,  # pyright: ignore[reportPrivateUsage]  # Why: the engine's own route refusal subclass is the class its own finalize boundaries must catch; the underscore keeps it out of the caller-catchable surface.
    type_tag,
)
from taskq.workflows.definitions import FanInBoundExceededError, validate_fork
from taskq.workflows.engine import finalize_node
from taskq.workflows.fork import ForkRunResult, execute_fork
from taskq.workflows.ledger import (
    LedgerClaim,
    RunClaim,
    insert_flow_run,
    run_idempotency_scope,
    step_idempotency_key,
    step_idempotency_scope,
)
from taskq.workflows.targets import StepOverride, StepTargetLike

__all__ = ["FlowRunner", "StepContext", "VanishedNodeError", "WorkflowRunError"]

if TYPE_CHECKING:
    from taskq.workflows._policy import PolicyReservation

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


class _UnsetPriority:
    """Sentinel for :meth:`FlowRunner.tick`'s unresolved ``run_priority``.

    ``None`` is a REAL resolved value (the run stamps no override), so the
    two cannot share a default: ``drive`` resolves the stamp once per run
    and passes it — ``None`` included — while a direct ``tick(flow_id)``
    omits the argument and resolves the run's own stamp inside the tick.
    Without the sentinel every tick of an un-overridden run would repeat
    that primary-key read.
    """

    __slots__ = ()


_UNSET_PRIORITY = _UnsetPriority()


#: The idle poll's ceiling: a drive whose iterations move no work spaces them
#: from ``tick`` out to this bound, so a waiting flow asks Postgres a few times
#: a second instead of ``tick``'s 50. Running a node resets the wait to ``tick``.
_IDLE_POLL_CEILING_S = 0.25


def _bounded_collect(values: list[object]) -> dict[str, object]:
    """the COLLECTED RESULT'S CAP (the F4 fix — one mechanism with the
    failures'-collect's own discipline, ``_sql_finalize.py``'s
    ``COLLECT_FAN_IN_APPEND_SQL`` arms mirrored at the collect face): a
    join/gather's envelope — the identity packer's
    ``{"value": [every parent's result]}`` — compacts PAST the estate's
    result cap (``FANIN_FAILURES_BYTE_CAP``, the same 64 Ki bound the
    failures' array honors):

    * under the cap: byte-identical to the pre-fix shape (the common
      case pays nothing);
    * over the cap: the fitted PREFIX of items stays spelled under
      ``value`` (the collect's arm-2 face — keep what fits), and the
      truncation is HONEST — ``__truncated__`` counts the items no
      longer spelled on this row (the marker is the read's own warning,
      the failures'-collect's arm-3 pattern) and ``detail_home`` names
      where the full collect lives: the CHILD ROWS — each map child /
      gather parent carries its own result row (the record never loses
      the detail; the join row is the bounded summary, exactly the
      failures' split: the ledger/children the detail, the row the
      summary).

    The pre-fix face was the bypass: the wf finalize's TERMINAL_MARK
    checked no ``result_max_bytes`` — a 700-child map landed a
    730,001-byte envelope (11.1x the cap every plain job's terminal
    enforces non-retryably); the ceiling at the fan-in bound was
    ~305 MiB of jsonb in one row. The byte measure is the finalize's
    own (``_jsonb`` → utf-8 length), so the recorded
    ``result_size_bytes`` IS the bounded number."""
    detail_home = (
        "the full collect lives on the children's own result rows (the "
        "fork-spawned .item rows / the gather's parents); this join row "
        "carries the bounded summary"
    )
    envelope: dict[str, object] = {"value": values}
    if len(_jsonb(envelope).encode("utf-8")) <= FANIN_FAILURES_BYTE_CAP:
        return envelope
    # The fitting pass is LINEAR in the fitted prefix: measure the fixed shell
    # once, serialise each candidate item once, and keep a running byte total.
    # JSON array serialisation is ``[`` item (``,`` item)* ``]``, so the row's
    # bytes are the shell + each item's own serialised bytes + one comma
    # between items. The ``__truncated__`` digit width is re-added per step
    # because it SHRINKS as the kept prefix grows (``10000`` -> ``9999``); the
    # measure still matches the greedy prefix the pre-linear loop kept.
    shell_head = '{"value":['
    shell_mid = '],"__truncated__":'
    shell_tail = ',"detail_home":' + dumps_jsonb_str(detail_home) + "}"
    shell_bytes = len((shell_head + shell_mid + shell_tail).encode("utf-8"))
    kept: list[object] = []
    items_bytes = 0
    for value in values:
        # Measure through ``_jsonb`` (never ``_jsonb(value)``: a bare ``str``
        # is returned RAW, not JSON-quoted) — a single-element array is the
        # item's exact serialised width, minus its two brackets.
        item_bytes = len(_jsonb([value]).encode("utf-8")) - 2
        candidate_items_bytes = items_bytes + item_bytes + (1 if kept else 0)
        remaining = len(values) - len(kept) - 1
        candidate_bytes = shell_bytes + candidate_items_bytes + len(str(remaining))
        if candidate_bytes > FANIN_FAILURES_BYTE_CAP:
            break
        kept.append(value)
        items_bytes = candidate_items_bytes
    return {
        "value": kept,
        "__truncated__": len(values) - len(kept),
        "detail_home": detail_home,
    }


@dataclass(frozen=True, slots=True)
class _StaticNodeRow:
    """One static node's resolved row values, bound column-by-column by
    :meth:`FlowRunner._insert_static_nodes`' single ``unnest`` insert."""

    node_id: UUID
    spec: NodeSpec
    metadata: dict[str, object]
    deps_pending: int
    retry_curve: tuple[float, float, str, float]


def _node_retry_spec(node: Any) -> RetrySpec | None:
    """Lower an ordinary static node's compatibility retry row for consumers."""
    resolved = getattr(node, "execution_policy", None)
    if resolved is not None and resolved.retry is not None:
        return resolved.retry
    kind = declared_retry_kind(node.retry_kind or "transient")
    if node.max_attempts == 3 and kind == "transient":
        return None
    return RetrySpec(policy=RetryPolicy(max_attempts=node.max_attempts, kind=kind))


def _resolve_priority(*levels: int | None) -> int:
    """the PRECEDENCE LAW'S ARITHMETIC (the priority surface), stated
    once: the first non-``None`` level wins; ``None`` everywhere = the
    column default's own value (0). The levels, in the law's order: the
    explicit per-call override, the step's declaration, the arm's
    override, the actor handle's declaration."""
    for value in levels:
        if value is not None:
            return value
    return 0


def _first_declared(*levels: timedelta | None) -> timedelta | None:
    """the DEADLINE RESOLUTION'S ARITHMETIC (the wf start_to_close bound
    — the priority helper's own shape, the coalesce the timedelta's
    ``None``-or-value face needs): the first non-``None`` level wins;
    ``None`` everywhere = nothing declared (the row's column NULL — the
    worker's ``default_start_to_close`` applies at the enforcement, the
    resolution chain's own tail). The levels, in the law's order: the
    arm's own declaration, the arm body handle's declaration, the source
    node's declaration."""
    for value in levels:
        if value is not None:
            return value
    return None


def _post_barrier_nodes(nodes: Mapping[str, NodeDecl]) -> dict[str, list[str]]:
    """Every node that lives behind a declared chain barrier, mapped to the
    sorted step keys of the barriers it waits behind.

    The create stamps ``wf_post_barrier`` on this family so the emit-capacity
    observation exempts their dependency waits: an armed barrier behind a
    full-capacity page must not charge against the very budget its own chain
    needs to drain. The stamp is BARRIER-SCOPED, not run-scoped: a node that
    waits behind two barriers names both, and a node behind a released barrier
    is charged again as soon as THAT barrier is released, even while an
    unrelated sibling barrier is still armed. Reachability is graph-directional
    (parent links), the same edges the static insert writes, so each barrier
    contributes its own downstream family.
    """
    children: dict[str, list[str]] = {}
    for key, node in nodes.items():
        for parent in node.parents:
            children.setdefault(parent, []).append(key)
    owners: dict[str, set[str]] = {}
    for barrier in sorted(key for key, node in nodes.items() if node.kind == "chain_barrier"):
        stack = [barrier]
        seen: set[str] = set()
        while stack:
            key = stack.pop()
            if key in seen:
                continue
            seen.add(key)
            owners.setdefault(key, set()).add(barrier)
            stack.extend(children.get(key, ()))
    return {key: sorted(value) for key, value in owners.items()}


def _barrier_step_keys(compiled: CompiledWorkflow, barrier: NodeDecl) -> list[str]:
    """The step keys of the chain a barrier drains: the chain declared by the
    ``chain_source`` node the barrier names.

    The barrier row records them so its release probe and crash healer work from
    the row's own facts — the healer runs in whatever process the leader belt
    picked, which may never have compiled this graph. The summary body instead
    uses the compiled chain declaration captured by its closure. The barrier verb
    requires a ``chain_source`` parent, so the source node and its chain are
    always present here.
    """
    source = compiled.nodes.get(barrier.barrier_source or "")
    chain = getattr(source, "chain", None) if source is not None else None
    steps = getattr(chain, "steps", None)
    if not isinstance(steps, dict):
        return []
    return [str(step_key) for step_key in cast("dict[object, object]", steps)]


def _list_width(value: object) -> int:
    """The element count of a body-returned list, or 0 for a non-list.

    A map/route body's return is ``Any``-typed, so its elements are Unknown
    to the checker; only the width is read here (the high-candidate probe's
    trigger) and the list is never iterated."""
    if not isinstance(value, list):
        return 0
    return len(value)  # pyright: ignore[reportUnknownArgumentType]  # Why: the Any-contract walk — the list's members are Unknown by construction; only its length is read.


def _committed_success_label(final: FinalizeResult, *, success_label: str = "succeeded") -> str:
    """Return the committed verdict for a path that requested success.

    An already-cancelled run converts a late body success to ``cancelled``.
    Preserve the caller's existing label for every other result (including a
    fenced write), but never report the converted terminal as a success.
    """
    if final.applied and final.outcome == "cancelled":
        return "cancelled"
    return success_label


@dataclass(frozen=True, slots=True)
class _BodyCodeVersion:
    """One body's code-version answer: the canonical hash, or why the hash
    could not be read. The reason is kept with the verdict so every claim
    logs the loss while the reflection behind it runs once per body."""

    version: str | None
    unstamped: str | None


_code_versions: CallableMemo[_BodyCodeVersion] = CallableMemo()


def _read_code_version(target: object) -> _BodyCodeVersion:
    """The hash computation behind ``FlowRunner._body_code_version`` — the
    body's own verified source (:func:`taskq.workflows.api._hints.own_source`,
    the unwrap + slice-identity guard the validator shares) through the
    canonical code-version hash. An ``exec``'d body re-slices to prose, so an
    unreadable source is skipped rather than stamped with unreproducible text."""
    from taskq.workflows._version import compute_code_version
    from taskq.workflows.api._hints import own_source

    source = own_source(target)
    if source is None:
        return _BodyCodeVersion(
            version=None,
            unstamped="the body's own source is not verifiable (unreadable, or not its own slice)",
        )
    try:
        return _BodyCodeVersion(
            version=compute_code_version(
                getattr(target, "__module__", "") or "",
                getattr(target, "__qualname__", getattr(target, "__name__", "")) or "",
                source,
            ),
            unstamped=None,
        )
    except (
        Exception
    ) as exc:  # Why: the record's asymmetry — a hash loss is logged, never a node failure.
        return _BodyCodeVersion(version=None, unstamped=str(exc)[:200])


class FlowRunner(ChainOps, ExitOps, LadderOps, LoopOps, DeferOps):
    """The API's runner: create, drive, read. One engine, many surfaces —
    every durable workflow fact is a row; the runner owns its local deps
    resolution and child-runner lifecycle. Concern modules (loop driver,
    retry ladder, early exit, chain finalize, deferral) compose in as
    mixins."""

    def __init__(
        self,
        compiled: CompiledWorkflow | WorkflowSymbol[Any],
        pool: asyncpg.Pool,
        schema: str,
        *,
        worker_id: JobId | None = None,
        deps: object | None = None,
        deps_factory: Callable[..., object] | None = None,
        deps_teardown: Callable[[object], object] | None = None,
        deps_generation: Callable[[], Generation] | None = None,
        deps_resolution: DepsResolution | None = None,
        default_start_to_close: timedelta | None = None,
        cancel_state: CancelCarrier | None = None,
        acquire_timeout: float | None = None,
        prefer_sql: bool = False,
        lock_lease: timedelta | None = None,
    ) -> None:
        from taskq.workflows.api._deps_factory import DepsResolver, deps_factory_declaration
        from taskq.workflows.api._validate import validate_compiled

        # A decorated SYMBOL compiles through the app that declared it (the
        # registration door), so the runner carries one graph shape from here
        # on; an undecorated callable is the loud refusal.
        if not isinstance(compiled, CompiledWorkflow):
            compiled = compile_workflow_symbol(compiled)

        # the runner binds ONE deps declaration — an explicit *deps* or
        # *deps_factory* override supersedes the compiled's binding (the
        # app's, bound once at ``WorkflowApp(deps=…)`` / ``deps_factory=…``);
        # passing both is refused at this door. The validation runs against the
        # EFFECTIVE binding (a frozen-compile copy carries it — the E12 rule
        # reads what the bodies will actually receive), so a binding the
        # bodies' declarations do not satisfy is refused here too.
        declared_factory = deps_factory_declaration(
            deps=deps,
            deps_factory=deps_factory,
            deps_teardown=deps_teardown,
            deps_generation=deps_generation,
        )
        if deps_resolution is not None and (deps is not None or declared_factory is not None):
            raise ValueError(
                "deps_resolution= is an already-owned deps resolution (the "
                "worker-scoped one) and cannot be combined with deps=, "
                "deps_factory=, deps_teardown= or deps_generation=, which declare "
                "a binding this runner would own"
            )
        compiled_deps = compiled.deps
        compiled_factory = compiled.deps_factory
        if deps_resolution is not None:
            # the worker-hosted door's shared resolution: its own binding is
            # what the bodies receive, so E12 validates against that rather
            # than against whatever the compile happens to carry.
            effective_deps, effective_factory = None, deps_resolution.binding
            self._owns_deps_resolution = False
        elif deps is not None:
            effective_deps, effective_factory = deps, None
            self._owns_deps_resolution = False
        elif declared_factory is not None:
            effective_deps, effective_factory = None, declared_factory
            self._owns_deps_resolution = True
        else:
            effective_deps, effective_factory = compiled_deps, compiled_factory
            self._owns_deps_resolution = effective_factory is not None
        self._deps: object | None = effective_deps
        #: the lazy arm: one resolution per runner, created on the running
        #: loop at the first body that declares the deps shape (the resolution
        #: state — the lock, the instance, the single teardown attempt — lives
        #: in ``_deps_factory.DepsResolver``). An injected one (the worker's,
        #: shared across the app's runners) is already that shape.
        self._deps_resolver: DepsResolution | None = (
            deps_resolution
            if deps_resolution is not None
            else DepsResolver(effective_factory)
            if effective_factory is not None
            else None
        )
        validation_view = compiled
        if effective_deps is not compiled_deps or effective_factory is not compiled_factory:
            validation_view = replace(compiled, deps=effective_deps, deps_factory=effective_factory)
        validate_compiled(validation_view)  # a graph with errors does not run
        self.compiled = compiled
        from taskq.workflows._effects import (
            RegisteredTerminalEffect,
            collect_terminal_effects,
            run_terminal_effect,
        )

        self._terminal_effects: dict[str, RegisteredTerminalEffect] = collect_terminal_effects(
            compiled
        )
        #: The workflow's declared run-level terminal hook, if any. Resolved
        #: into its static binding template once per create and stamped on the
        #: root, so settlement reads the row and no registry.
        self._on_terminal: TerminalEffect | None = run_terminal_effect(self._terminal_effects)
        #: The workflow's declared run-scoped strict reservations. Resolved once
        #: per create against the run's input and stamped on the root, so every
        #: later reader (the fleet admission gate, the release seats) reads one
        #: canonical list rather than re-deriving it from the compile.
        self._run_reservation_decls: tuple[PolicyReservation, ...] = compiled.run_reservations
        #: Whether a node terminal can leave this run with nothing live and owe
        #: the eager drain seat: its run_reservation seats, or its run-level
        #: terminal hook's intent. An undeclared workflow pays no query at all.
        self._owes_eager_drain_finish: bool = (
            bool(self._run_reservation_decls) or self._on_terminal is not None
        )
        self.pool = pool
        # Whether this runner's pool reaches a transaction-mode pooler (the
        # deployment's declaration - ``TASKQ_PG_IS_POOLED`` - in the capability
        # module's own vocabulary). It rides the bundle because the statements
        # that vary are chosen at execution time from the connection, and a
        # pooler's startup packet is not evidence about the server behind it:
        # the run-key claim and the capacity stamp settle the version before a
        # caller-owned transaction writes (the ticket's one-statement writes
        # hold on a direct pool, which is the default).
        self.wsql: WorkflowSql = WorkflowSql.build(schema, prefer_sql=prefer_sql)
        self.schema = schema
        # the in-process driver mints its own (no worker behind it); a
        # worker-hosted runner passes the real worker's id — every fence (the
        # finalize CAS, the emit's cursor checkpoint) then names the worker
        # that actually holds the row (the fleet-claimed door,
        # _worker_execution).
        self._worker_id = worker_id if worker_id is not None else JobId(new_uuid())
        # the workflow's declared chains — a chain step row (fork-spawned or
        # emitted) has no compiled NodeDecl; its route resolves from here (the
        # compiled chain), its body from the registry.
        self._chain_steps: dict[str, Chain] = {
            step_key: chain for chain in compiled.chains for step_key in chain.steps
        }
        #: Whether this workflow declares an all-emitted chain barrier. The
        #: create stamps it on the run root, and the finalize's tx2 reads the
        #: stamp to decide whether to settle an armed barrier — a barrier-free
        #: run never runs the probe.
        self._declares_chain_barrier = any(
            node.kind == "chain_barrier" for node in compiled.nodes.values()
        )
        # the child flow's runner resolved once per drive (the root's stamped
        # workflow name → the compile registry).
        self._child_runners: dict[str, FlowRunner] = {}
        # Compiled declarations gate bounded-run emit-capacity tracking
        # (shared with the worker out-of-band cancel terminalizer). Source-free
        # or unbounded workflows skip per-terminal probe SQL completely; the
        # durable exact-marker sweep handles recovery.
        self._emit_capacity = run_pays_emit_capacity(compiled)
        # the worker settings' value the fleet door threads
        # (``_worker_execution.execute_flow_job`` ←
        # ``run._dispatch_flow_job``'s deps.settings). The row's own stamp
        # outranks it (the vanilla ``_effective_start_to_close`` chain:
        # ``job.start_to_close if not None else default``); the dev door
        # constructs without one — the pre-fix face (an undeclared row's
        # deadline is unbounded there, the dev loop never had a worker
        # default). ``None`` = no default — the undeclared row's body runs
        # unbounded.
        self._default_start_to_close = default_start_to_close
        # the DIRECT DOOR's cancel carrier (the fleet threads its own per
        # claim — ``run_fleet_claimed_step``'s argument outranks this). An
        # embedder driving the run in-process supplies a carrier to signal
        # the bodies; ``None`` leaves each context with a fresh unset event
        # at ``CancelOrigin.NONE``.
        self._cancel_state = cancel_state
        # The pool-checkout bound for every runner-owned and step-context
        # checkout. The fleet door threads the worker's
        # ``dispatcher_command_timeout``; an embedder that owns no worker
        # settings gets the shared finite default rather than an unbounded
        # checkout, so a starving pool cannot park the attempt forever.
        self._acquire_timeout = (
            DEFAULT_DISPATCHER_COMMAND_TIMEOUT if acquire_timeout is None else acquire_timeout
        )
        #: The claim lease this runner's rows are claimed with (the worker's
        #: ``lock_lease``), threaded to every ``StepContext`` so a body's
        #: caller-owned emit can re-stamp the source's lease when the caller's
        #: own transaction commits a page. ``None`` = no lease known (the
        #: direct/dev door that never passes one): a ``conn=`` emit then
        #: refuses loudly instead of inventing a lease.
        if lock_lease is not None and lock_lease <= timedelta(0):
            raise ValueError(
                f"lock_lease must be a positive duration; got {lock_lease!r}. "
                "The claim stamps lock_expires_at = now() + lock_lease, so a "
                "zero or negative lease is already expired when the row is "
                "claimed and the reclaim sweep can hand it to a second worker "
                "while this one is still running the body."
            )
        self._lock_lease = lock_lease
        #: The windowed-dedupe pairing's warn-once state (one per runner, never
        #: module-global): a ``unique_for`` without an ``identity_key`` enforces
        #: nothing, and the caller is told once per runner.
        self._unique_for_warner = WorkflowUniqueForNoIdentityWarner()

    # ── lifecycle ────────────────────────────────────────────────────

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Release what the direct door created: the lazily resolved deps
        (ONE teardown attempt, a no-op when nothing resolved or when already
        closed) and every child runner this runner built during a drive (each
        owns its own resolution, so each closes its own instance).

        A resolution the runner did not mint (the worker-hosted door's shared,
        worker-scoped one) is NOT closed here: its owner releases it at worker
        shutdown, and closing it from one runner would tear it down under
        every body still sharing it.

        Callers dispose deterministically with ``async with FlowRunner(…)``
        or ``await runner.aclose()``; the packaged ``run(…)`` does it for
        them. Teardown after the drive — never mid-body. Every owner is
        attempted even when an earlier child's release fails."""
        async with AsyncExitStack() as cleanup:
            if self._deps_resolver is not None and self._owns_deps_resolution:
                cleanup.push_async_callback(self._deps_resolver.aclose)
            # The stack unwinds LIFO: children close in creation order, then
            # the parent, and one failing release cannot skip the others.
            for child in reversed(list(self._child_runners.values())):
                cleanup.push_async_callback(child.aclose)

    # ── create ───────────────────────────────────────────────────────

    async def create_flow(
        self,
        *,
        input: object = None,
        key: str | None = None,
        run_key: str | None = None,
        root_metadata_extra: dict[str, object] | None = None,
        priority: int | None = None,
        max_active_runs: int | None = None,
        max_active_runs_lock_timeout_ms: float = DEFAULT_MAX_ACTIVE_RUNS_LOCK_TIMEOUT_MS,
        identity_key: str | None = None,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] | None = None,
        unique_for_lock_timeout_ms: float = DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
        _required_worker_schema: int | None = None,
        _inherited_reservation_lineage: bool = False,
        _checkout_operation: str | None = None,
    ) -> RunClaim:
        """Create the run: the flow root (its payload CARRIES the input) + every
        non-map node upfront (the join-wait rows among
         them, edges declared in the same call). The map joins are
         runtime-spawned by their source's fork (the engine's FORK
         ATOMICITY) — the wiring's downstream consumers ride the join's
         declared consumers (the outbox).

         The create's atomicity (the fork-atomicity rule at creation
         granularity): the ROOT INSERT rides the same transaction as the
         static nodes + edges + ROOT_START. Committing the root ALONE
         (its own acquire) with the wiring in a second
         transaction — a kill in between strands the ORPHAN ROOT
         (pending, ZERO nodes): a root the maintenance derivation can
         never develop (its rollup INNER-JOINS the node rows — a nodeless
         root never derives, never terminalizes, never prunes) and one
         that SQUATS the RUN KEY (the retry's arbiter conflict answered
         ``created=False`` and the nodes never landed — ``drive()`` ran to
         ``max_ticks``). One transaction makes the orphan UNREPRESENTABLE
         (the create-time face of the fleet-crash guard's own law — the
         dispatch's visibility is bounded to the WHOLE wiring, and now to
         the root that owns it).

         The
         TYPED :class:`RunClaim` returns — ``created`` /
         ``existing-running`` / ``existing-terminal`` (the
         :attr:`RunClaim.kind` verdict) — never a bare id the caller
         cannot read a status off.

         An arbiter
         conflict over a PENDING run with ZERO node rows is the orphan's
         one remaining signature (the pre-fix debris) — the nodes
         re-insert and the root starts IN the same TRANSACTION (the retry
         completes; the killed create's key is finished, not squatted). A
         conflict over anything else is the run-key-arbiter contract: the EXISTING run,
         never a second silent run, and a terminal run's key is never
         re-fired. the REAP BELT: the census-grace arm
         (:func:`taskq.workflows._sweep.reap_nodeless_roots`) reaps any
         orphan that could ever exist (a future statement-order
         regression's debris) past the grace.

         *root_metadata_extra* rides the same create transaction (the
         child root's parent pointers land ATOMICALLY with the root —
         never a post-create UPDATE that would re-open the orphan window
         this seam closed). ``None`` (the default) = the shipped shape
         byte-identical. The engine-owned root keys are REFUSED
         (:data:`taskq.workflows._root_metadata.RESERVED_ROOT_METADATA_KEYS`):
         ``wf_priority`` (owned by the ``priority=`` argument —
         domain-checked, and the leg every post-create reader resolves),
         ``run_reservations`` (resolved here from the workflow's own
         declaration against the run's input and canonicalized),
         ``flow_id``/``workflow``, ``root_job_id``, the barrier and
         terminal-effect markers, the reservation lineage stamp, and the
         run-level terminal hook's keys. A caller-written
         value would be skipped by the validation that produced the real
         one and split the run into two cohorts — this create's rows at
         one setting, every later reader at another.

         *_required_worker_schema* is the engine's private floor door (the
         guarded-create seam and ``ctx.spawn_flow``), and
         *_inherited_reservation_lineage* is the spawn's own claim that an
         ANCESTOR declares run-scoped strict reservations (this run's own
         declaration is read here, never passed in). The lineage is stamped on
         the root because the floor is a maximum and cannot say whether
         reservations are part of it — a fact a descendant's spawn still needs
         after retention archives the ancestor that declared the reservation.

         *_checkout_operation* names this create's seat in a machinery
         timeout's message, so a spawn's child create and a direct create are
         told apart in the operator's log.

         *max_active_runs* TIGHTENS the workflow's declared
         ``max_active_runs=`` cap for this create (higher values raise
         ``ValueError``; ``None`` inherits the declaration). ``None``
         everywhere = unbounded, the shipped shape: no admission lock and
         no count. A capped create serializes with the workflow's other
         producers on an advisory lock, adopts an already-committed
         explicit run key lock-free (``dedup_reason="run_key"``), and
         refuses a fresh run at the cap with
         :class:`~taskq.exceptions.MaxActiveRunsExceededError`, holding the
         lock across the batched static graph insert and the root start so
         the lock-hold window stays a few milliseconds on a wide graph.
         *max_active_runs_lock_timeout_ms* bounds the wait for that lock;
         expiry raises :class:`~taskq.exceptions.MaxActiveRunsLockTimeoutError`.
         Both refusals are ``BackpressureError`` subclasses, counted on
         ``taskq.backpressure.errors``.

         *identity_key* names the business entity this run belongs to — the
         durable identity a ``unique_for`` window dedupes on (stored on the
         root's ``jobs.identity_key``). ``None`` = no identity declared.

         *unique_for* is the windowed-dedupe window for this create, overriding
         the workflow's ``unique_for=`` declaration (either direction — the
         window is this create's own question, not a workflow-wide invariant).
         With an *identity_key* the create serializes on the identity's
         advisory lock, re-checks an explicit run key, then asks for the newest
         run of that identity created inside the window in *unique_states*
         (default: the workflow's declaration, itself ``DEFAULT_UNIQUE_STATES``).
         A committed ``pending`` root is never the window's answer, whatever the
         match set contains: a pending workflow root is the interrupted-create
         signature (its node pass never committed), so the window skips it and
         the create proceeds, the same rule ``adopt_committed_run`` applies to
         explicit run keys.
         A match returns that run as
         ``RunClaim(created=False, dedup_reason="unique_for")`` WITHOUT taking
         the capacity lock, so a dedupe hit is never refused by a full
         ``max_active_runs`` window; a miss proceeds to capacity and creates.
         An explicit *run_key* ALWAYS outranks the window: when both match, the
         run key's run is returned (``dedup_reason="run_key"``); when it names an
         interrupted create (a pending nodeless root) the retry completes that
         root and the window is not consulted.
         *unique_for_lock_timeout_ms* bounds the wait for the identity lock and
         expiry raises :class:`~taskq.exceptions.UniqueForLockTimeoutError` —
         deliberately not a ``BackpressureError`` and not counted as backpressure,
         because identity contention is not a capacity signal; the retry usually
         dedupes against the winner.

         A window without an *identity_key* enforces nothing: it warns once per
         runner (``workflow_unique_for_ignored``) and the create proceeds exactly
         as an undeclared workflow would. That includes a workflow-declared window
         reached through ``ctx.spawn_flow``, which names its child run by a
         deterministic spawn key and carries no identity.

         the PER-CALL PRIORITY OVERRIDE (the priority surface — the
         run's ordering law): *priority* is the run's explicit override —
         every row this create materializes (the static nodes) lands at
         the value in the ``jobs.priority`` column, and the ROOT's
         metadata stamps it (``wf_priority``) so EVERY later reader
         resolves the same override for rows materialized later — the
         fleet door's fork builds (the map/route children a worker forks
         mid-run), the adopt read, and ``drive``/``tick`` on any runner
         handle (each resolves the driven run's own stamp). The law's
         precedence: this override > the step's declaration > the actor
         handle's > the column default. ``None`` (the default) = no
         override — the declarations (or the column default) speak, the
         pre-fix byte-identical shape. The domain is the smallint column's
         (``check_priority_domain`` — the same refusal at every layer that
         accepts a priority).
        """
        from taskq.constants import check_priority_domain
        from taskq.workflows.api._graph import WorkflowBuildError

        declared_effect_kinds = frozenset(
            registered.kind for registered in self._terminal_effects.values()
        )
        # The run's immutable capability floor, derived from what it actually
        # declares: an ``on_exhaustion``-only run stays at schema 2 and a
        # ``run_reservations``-only run at 3, so neither is forced onto a
        # schema-4 fleet.
        declared_floor = required_workflow_schema(
            on_exhaustion="exhaustion" in declared_effect_kinds,
            run_reservations=bool(self._run_reservation_decls),
            on_terminal="run_terminal" in declared_effect_kinds,
        )
        if declared_floor is not None:
            if _required_worker_schema is None:
                _required_worker_schema = declared_floor
            elif _required_worker_schema < declared_floor:
                if declared_effect_kinds == frozenset(("exhaustion",)):
                    # Preserve the terminal-effect producer's explicit refusal.
                    raise WorkflowRunError(
                        "a workflow declaring guarded terminal effects requires worker "
                        f"schema >= {declared_floor}; apply the run-epoch/effect PRE "
                        "migrations and use capable fleet workers"
                    )
                # Run reservations and run-level hooks raise an inherited floor:
                # a schema-3 parent may spawn a schema-4 on_terminal child.
                _required_worker_schema = declared_floor
        # The run's reservation LINEAGE, which the floor cannot express: the
        # floor is a maximum, so a run whose own declaration is ``on_terminal``
        # reads the same schema 4 whether or not it also inherited schema 3. The
        # stamp is what a descendant's spawn reads after retention archives the
        # declaring ancestor (``_capability.WF_RUN_RESERVATION_LINEAGE_KEY``); it
        # is monotone down the spawn pointer and never the bucket list itself.
        reservation_lineage = bool(self._run_reservation_decls) or _inherited_reservation_lineage
        if reservation_lineage:
            # Composes with whatever this run declares: the lineage's schema-3
            # floor is a lower bound, and a schema-4 hook of its own stays 4.
            _required_worker_schema = max(_required_worker_schema or 0, RUN_RESERVATIONS_SCHEMA)
        # The run's own strict-reservation buckets, resolved ONCE here from the
        # run's input (the same law the static rows' node reservations resolve
        # through) and stamped canonically on the root. ``run_reservations``
        # rides the declaration, never the caller's metadata: the stamp is the
        # contract every later admission and release reader resolves.
        run_reservation_names: tuple[str, ...] = ()
        if self._run_reservation_decls:
            run_reservation_names = tuple(
                sorted(
                    dict.fromkeys(
                        resolve_reservation_names(
                            self._run_reservation_decls,
                            (input,),
                            what=f"workflow {self.compiled.name!r}'s run_reservations",
                        )
                    )
                )
            )
        if _required_worker_schema is not None:
            # Private producer door used only by workflows._capability; this
            # second validation deliberately rejects post-construction mutation.
            validate_required_worker_schema(_required_worker_schema)
        if priority is not None:
            check_priority_domain(priority, what="the run's priority override")
            # ``key=``; ``run_key=`` rides as the alias (either accepted, one name
        # in the docs).
        if run_key is None:
            run_key = key
        elif key is not None and key != run_key:
            raise WorkflowBuildError(
                f"create_flow: key={key!r} and run_key={run_key!r} are both given "
                "and disagree — the run key is ONE value; pass key= only"
            )
        refuse_reserved_root_metadata(root_metadata_extra)
        effective_max_active_runs = resolve_max_active_runs(
            self.compiled.max_active_runs,
            max_active_runs,
            workflow=self.compiled.name,
        )
        effective_unique_for = resolve_unique_for_window(
            self.compiled.unique_for,
            unique_for,
            workflow=self.compiled.name,
        )
        effective_unique_states = resolve_unique_states(
            self.compiled.unique_states,
            unique_states,
            workflow=self.compiled.name,
        )
        if identity_key is not None:
            identity_key = validate_identity_key(
                identity_key, what=f"the run of {self.compiled.name!r}'s identity_key"
            )
        # The windowed-dedupe arm's parameters, or ``None`` when the pairing is
        # incomplete. A declared window without an identity is the documented
        # no-op (the vanilla single-flight rule): warn once, then create exactly
        # as an undeclared workflow would.
        window_dedupe: tuple[str, timedelta] | None = None
        if effective_unique_for is not None:
            if identity_key is None:
                self._unique_for_warner.maybe_warn(
                    workflow=self.compiled.name, unique_for=effective_unique_for
                )
            else:
                window_dedupe = (identity_key, effective_unique_for)
        run_scope = run_idempotency_scope(self.compiled.name)
        if run_reservation_names:
            root_metadata_extra = {
                **(root_metadata_extra or {}),
                "run_reservations": list(run_reservation_names),
            }
        if reservation_lineage:
            root_metadata_extra = {
                **(root_metadata_extra or {}),
                WF_RUN_RESERVATION_LINEAGE_KEY: True,
            }
        if priority is not None:
            root_metadata_extra = {**(root_metadata_extra or {}), "wf_priority": priority}
        if self._declares_chain_barrier:
            # The run's barrier declaration: every terminal of this run settles
            # its armed barrier (the finalize reads this under the root's entry
            # lock), and the crash healer resolves the same fact from the rows.
            root_metadata_extra = {**(root_metadata_extra or {}), WF_CHAIN_BARRIER_KEY: True}
        if self._on_terminal is not None:
            from taskq.workflows._effects import (
                WF_ON_TERMINAL_KEY,
                WF_ON_TERMINAL_PENDING_KEY,
                run_terminal_binding_template,
            )

            # The run's hook, stamped whole: the static placement/policy terms
            # and the settlement marker. Both keys land in one jsonb write, so
            # settlement runs from the row with no workflow registry involved.
            root_metadata_extra = {
                **(root_metadata_extra or {}),
                WF_ON_TERMINAL_KEY: run_terminal_binding_template(self._on_terminal),
                WF_ON_TERMINAL_PENDING_KEY: True,
            }
        # The checkout is marked alone: this block encodes the author's input
        # and resolves the keyed payload models while it holds the connection,
        # so each machinery statement is marked one at a time.
        operation = _checkout_operation or "run create"
        try:
            async with (
                machinery_checkout(
                    self.pool,
                    timeout=self._acquire_timeout,
                    operation=operation,
                ) as conn,
                machinery_transaction(conn, operation=operation),
            ):
                # The admission window: a capped or identity-deduped workflow
                # serializes its producers on advisory locks for the rest of this
                # transaction. An explicit run key whose committed run exists is
                # adopted BEFORE any lock (webhook retry storms take zero locks);
                # the post-lock re-checks below make the decision authoritative
                # against concurrent producers.
                if (
                    effective_max_active_runs is not None or window_dedupe is not None
                ) and run_key is not None:
                    adopted = await machinery_statement(
                        adopt_committed_run(
                            conn,
                            self.wsql,
                            scope=run_scope,
                            run_key=run_key,
                        ),
                        operation="committed run adoption",
                    )
                    if adopted is not None:
                        self._refuse_claim_capability_drift(
                            adopted, _required_worker_schema, run_key
                        )
                        return adopted
                if window_dedupe is not None:
                    # Lock order, global and fixed: the identity lock FIRST, the
                    # workflow's capacity lock second (below). Every producer
                    # takes them in this order, so no cycle can form.
                    identity, window = window_dedupe
                    await machinery_statement(
                        acquire_unique_for_lock(
                            conn,
                            schema=self.schema,
                            workflow=self.compiled.name,
                            identity_key=identity,
                            timeout_ms=unique_for_lock_timeout_ms,
                        ),
                        operation="identity lock",
                    )
                    named: RunClaim | None = None
                    if run_key is not None:
                        # The authoritative run-key re-check: an explicit run key
                        # ALWAYS outranks the window when it names a run, and the
                        # lock-free read above may predate a concurrent create's
                        # commit.
                        named = await machinery_statement(
                            read_named_run(
                                conn,
                                self.wsql,
                                scope=run_scope,
                                run_key=run_key,
                            ),
                            operation="named run read",
                        )
                        if named is not None and named.status != "pending":
                            self._refuse_claim_capability_drift(
                                named, _required_worker_schema, run_key
                            )
                            return named
                    if named is None:
                        # No run owns the explicit key, so the window may answer.
                        # A pending named root skips this branch: this retry's own
                        # insert completes that interrupted create rather than
                        # stranding its key on an orphan the reaper can only fail.
                        existing = await machinery_statement(
                            find_run_within_window(
                                conn,
                                self.wsql,
                                workflow=self.compiled.name,
                                scope=run_scope,
                                identity_key=identity,
                                states=effective_unique_states,
                                window=window,
                            ),
                            operation="dedupe window read",
                        )
                        if existing is not None:
                            # A dedupe hit never consumes capacity, so it returns
                            # before the cap lock is ever requested. No capability
                            # floor check: a run key NAMES one run whose immutable
                            # floor must match the replay, while the window names
                            # whichever incarnation already owns the identity —
                            # returning it is the dedupe, not a claim about this
                            # create's own floor.
                            return existing
                if effective_max_active_runs is not None:
                    admitted = await machinery_statement(
                        admit_active_run(
                            conn,
                            self.wsql,
                            workflow=self.compiled.name,
                            scope=run_scope,
                            cap=effective_max_active_runs,
                            timeout_ms=max_active_runs_lock_timeout_ms,
                            run_key=run_key,
                        ),
                        operation="active run admission",
                    )
                    if admitted is not None:
                        self._refuse_claim_capability_drift(
                            admitted, _required_worker_schema, run_key
                        )
                        return admitted
                claim = await self._insert_root(
                    conn,
                    input,
                    run_key,
                    root_metadata_extra,
                    required_worker_schema=_required_worker_schema,
                    identity_key=identity_key,
                )
                self._refuse_claim_capability_drift(claim, _required_worker_schema, run_key)
                complete = claim.created
                if not complete:
                    # the orphan's signature is pending + zero nodes — a
                    # committed create whose node pass never rode the root's
                    # tx. Anything else is the existing run.
                    complete = (
                        claim.status == "pending"
                        and await machinery_statement(
                            self._node_census(conn, claim.flow_id),
                            operation="node census",
                        )
                        == 0
                    )
                if complete:
                    # the rows, the edges, the root's start — one commit. The
                    # create ran statement-autocommit before, and the fleet's
                    # dispatch round swept the not-yet-wired rows up inside the
                    # create: a join-wait child claimed (and executed — its
                    # parents' results did not exist, the arg resolution
                    # crashed the worker), the flow's own wiring half-born. A
                    # transaction bounds the dispatch's visibility to the whole
                    # wiring (the fork's atomicity law, create-time face).
                    if claim.required_worker_schema is None:
                        # Preserve the long-standing private hook call shape for
                        # ordinary creates (including test crash-injection seams).
                        await self._insert_static_nodes(
                            conn, claim.flow_id, input, run_priority=priority
                        )
                    else:
                        await self._insert_static_nodes(
                            conn,
                            claim.flow_id,
                            input,
                            run_priority=priority,
                            required_worker_schema=claim.required_worker_schema,
                        )
                    # The run is live: the root flips pending → running (the
                    # maintenance leg's derivation owns the terminal verdict
                    # from the rows — the root is a cache, never the decider).
                    await machinery_statement(
                        conn.execute(
                            render_sql(ROOT_START_SQL_TEMPLATE, self.schema), claim.flow_id
                        ),
                        operation="root start",
                    )
                    # the ROOT_START rode the same tx — the run returns live
                    # ('running'), never the insert's pre-start 'pending' (the
                    # envelope never lies about the state it handed back).
                    claim = replace(claim, status="running")
                if self._emit_capacity and claim.created:
                    from taskq.workflows._emit import ensure_emit_capacity

                    # Stamp the bounded run's immutable capacity record in the
                    # create transaction (unbounded runs have neither stamp nor
                    # intent row).
                    await machinery_statement(
                        ensure_emit_capacity(
                            conn,
                            self.wsql,
                            flow_id=claim.flow_id,
                            bound=int(self.compiled.max_in_flight),
                        ),
                        operation="emit capacity stamp",
                    )
        except asyncpg.exceptions.UndefinedTableError as exc:
            # The first contact's translation: the runner door on an
            # unmigrated schema raises the same typed
            # SchemaNotMigratedError the packaged run() raises — the
            # setup defect is actionable (the remedy's message), never a
            # raw asyncpg traceback; the original chained via __cause__.
            from taskq.exceptions import SchemaNotMigratedError

            raise SchemaNotMigratedError(self.schema) from exc
        return claim

    async def fork_run(
        self,
        source_run_id: JobId,
        *,
        overrides: Mapping[StepTargetLike, object] | Sequence[StepOverride] | None = None,
        from_steps: Collection[StepTargetLike] = (),
        input: object = UNSET,
        key: str | None = None,
        run_key: str | None = None,
        priority: int | None = None,
        max_active_runs: int | None = None,
        bypass_cache: bool = True,
        principal: object = None,
        reason: str | None = None,
    ) -> ForkRunResult:
        """Create an immutable forked run from a terminal source run.

        ``overrides`` replaces named static step results; ``from_steps`` re-runs
        the named nodes and their downstream closure; ``input`` replaces the
        run input without reusing ``None`` as the omission sentinel. The
        source run is never mutated. See :mod:`taskq.workflows.fork` for the
        acceptance rules and typed refusals.
        """
        return await execute_fork(
            self.compiled,
            self.pool,
            self.schema,
            source_run_id=source_run_id,
            overrides=overrides,
            from_steps=from_steps,
            input=input,
            key=key,
            run_key=run_key,
            priority=priority,
            max_active_runs=max_active_runs,
            bypass_cache=bypass_cache,
            principal=principal,
            reason=reason,
            acquire_timeout=self._acquire_timeout,
            wsql=self.wsql,
        )

    @staticmethod
    def _refuse_claim_capability_drift(
        claim: RunClaim, required_worker_schema: int | None, run_key: str | None
    ) -> None:
        """An explicit run key names ONE run with ONE immutable capability
        floor: a replay asking for a different floor is refused rather than
        silently handed a run whose guard does not match the request."""
        if not claim.created and claim.required_worker_schema != required_worker_schema:
            raise WorkflowRunError(
                f"run key {run_key!r} already names a run with "
                f"required_worker_schema={claim.required_worker_schema!r}; "
                f"the internal create requested {required_worker_schema!r}. "
                "Use a fresh run key rather than changing an immutable capability."
            )

    async def _adopted_run_priority(self, conn: ConnLike, flow_id: JobId) -> int | None:
        """The
        root's stamped ``wf_priority``, resolved through the shared
        parse → domain-clamp → degrade cascade
        (:func:`resolve_priority_stamp` — the fleet door's own arithmetic;
        ``None`` = no override stamped, the declarations — or the column
        default — speak)."""
        from taskq.constants import resolve_priority_stamp

        read = await conn.fetchrow(
            render_sql(ROOT_PRIORITY_STAMP_SQL_TEMPLATE, self.schema), flow_id
        )
        raw_priority: object | None = read["wf_priority"] if read is not None else None
        return resolve_priority_stamp(raw_priority)

    async def _run_priority_for(self, flow_id: JobId) -> int | None:
        """The GIVEN run's own priority stamp, resolved from its root (one
        bounded primary-key read — :meth:`_adopted_run_priority`'s
        arithmetic).

        The driven doors resolve it PER DRIVEN RUN, never from handle
        state: one runner can create or adopt several runs and drive any
        of them, so a sibling run's override must never reach this run's
        rows, and a resume on a runner that never created the run (the
        operator's ``FlowRunner(...).drive(run_id)`` door) must still
        find the stamp. ``None`` = no override stamped — the
        declarations, or the column default, speak."""
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            return await self._adopted_run_priority(conn, flow_id)

    async def _node_census(self, conn: ConnLike, flow_id: JobId) -> int:
        """The run's node-row count — the orphan's census (a nodeless
        root counts ZERO). The named statement, never inline SQL."""
        raw = await conn.fetchval(render_sql(FLOW_NODE_CENSUS_SQL_TEMPLATE, self.schema), flow_id)
        return int(raw or 0)

    async def _insert_root(
        self,
        conn: ConnLike,
        input: object,
        run_key: str | None,
        root_metadata_extra: dict[str, object] | None = None,
        *,
        required_worker_schema: int | None = None,
        identity_key: str | None = None,
    ) -> RunClaim:
        key = run_key or f"flow:{new_uuid()}"
        # The input's encoding runs the author's own serializers, so only the
        # row write is the machinery's.
        entry_payload: dict[str, object] = {INPUT_KEY: encode_data_arg(input)}
        return await machinery_statement(
            insert_flow_run(
                conn,
                self.wsql,
                entry=FlowEntryShim(self.compiled.name, entry_payload),
                run_key=key,
                extra_metadata=root_metadata_extra,
                required_worker_schema=required_worker_schema,
                identity_key=identity_key,
            ),
            operation="root insert",
        )

    async def _insert_static_nodes(
        self,
        conn: ConnLike,
        flow_id: JobId,
        input: object,
        *,
        run_priority: int | None = None,
        required_worker_schema: int | None = None,
    ) -> None:
        """Insert the run's static node and edge rows in two set-based
        statements.

        The create holds the workflow's admission lock (when capped) for the
        whole transaction, so the graph must not cost O(N+E) round trips: one
        ``unnest`` insert for every static node, one for every static edge.
        The two derived counters the old per-edge statements maintained are
        computed here instead, with the same result:

        * ``deps_pending`` counts the node's distinct static parents (each
          with a written ``wf_edge``) plus its distinct reserved parents —
          parents that are fork-spawned joins whose edge the source's fork
          writes later. A reserved parent is also RECORDED by key in
          ``metadata.reserved_parents``, because the sweep re-derives the
          counter from the edge ledger where that unwritten edge is
          invisible.
        * ``blocking_reason='join'`` is stamped on every node with at least
          one of either kind; a ``chain_barrier`` keeps its own reserved
          reason when it has no parents.

        Nodes whose row is written by their source's fork
        (``is_fork_spawned_join``) are skipped: their edges and rows belong
        to the fork.
        """
        post_barrier = _post_barrier_nodes(self.compiled.nodes)
        static_keys = [
            key
            for key in sorted(self.compiled.nodes)
            if not self.compiled.nodes[key].is_fork_spawned_join
        ]
        node_ids = {key: new_uuid() for key in static_keys}

        # The row build below encodes the author's payloads and resolves their
        # keyed rate-limit and reservation names through the declared models;
        # only the two inserts are the machinery's.

        rows: list[_StaticNodeRow] = []
        edge_children: list[UUID] = []
        edge_parents: list[UUID] = []
        edge_policies: list[str] = []

        for key in static_keys:
            node = self.compiled.nodes[key]
            # The map-join's downstream is a static row: every non-join node
            # is inserted upfront — a node whose parent is a fork-spawned map
            # join carries the reserved dep, so it can never dispatch before
            # the join's terminal. A descendant riding only the outbox's
            # side-channel would leave an arg resolution with no result.
            data_args = [v for kind, v in node.args if kind == "d"]
            payload: dict[str, object] = (
                {INPUT_KEY: encode_data_arg(input)} if not node.parents else {}
            )
            if data_args:
                payload[WF_ARGS_KEY] = [encode_data_arg(v) for v in data_args]
            parent_keys = tuple(dict.fromkeys(node.parents))
            static_parents = [parent for parent in parent_keys if parent in node_ids]
            reserved_parents = [
                parent
                for parent in parent_keys
                if parent not in node_ids
                and self.compiled.nodes.get(parent) is not None
                and self.compiled.nodes[parent].is_fork_spawned_join
            ]
            barrier_dependency = node.kind == "chain_barrier"
            deps_pending = (
                (1 if barrier_dependency else 0) + len(static_parents) + len(reserved_parents)
            )
            spec = NodeSpec(
                flow_id=flow_id,
                step_key=key,
                actor=node.actor,
                queue=node.queue,
                payload=payload,
                parents=(),
                deps_pending=deps_pending,
                max_attempts=node.max_attempts,
                retry_kind=node.retry_kind or "transient",
                # the per-call override > the node's declared (the handle's
                # folded in at the wiring) > the column default.
                priority=_resolve_priority(run_priority, node.priority),
                # the node's own resolution (the step's own or the handle's
                # folded in at the wiring) — no run-level face exists.
                start_to_close=node.start_to_close,
                required_worker_schema=(required_worker_schema),
                retry=(node.execution_policy.retry if node.execution_policy is not None else None),
            )
            # a step declaring rate_limits carries the bucket names on its
            # metadata, and a step declaring reservations carries their names
            # beside them (the claim path's read). A keyed ref resolves its
            # concrete name from the row's declared payload values — for a
            # parentless node the run's own input first (one bucket per run),
            # then the node's data args; the wiring refuses the keyed shape on
            # a node whose args resolve from parents.
            declared_args = tuple(v for kind, v in node.args if kind == "d")
            key_payloads = (input, *declared_args) if not node.parents else declared_args
            static_rl = rate_limit_names(
                node.rate_limits, what=f"step {key!r}'s rate_limits"
            ) + keyed_rate_limit_names(
                node.rate_limits, key_payloads, what=f"step {key!r}'s rate_limits"
            )
            static_res = resolve_reservation_names(
                tuple(node.reservations),
                key_payloads,
                what=f"step {key!r}'s reservations",
            )
            row_meta: dict[str, object] = _row_metadata(
                flow_id,
                rate_limits=static_rl,
                reservations=static_res,
                retry=spec.retry,
            )
            if node.kind == "chain_source":
                # The public/logical source ordinal is born once before its
                # first claim. Park/wake preserve it; only a genuine source
                # failure disposition advances it.
                row_meta["wf_source_logical_attempt"] = 1
            if key in post_barrier:
                # The emit-capacity exemption's marker: the family behind a
                # barrier is stamped with the barrier keys it waits behind, so
                # only the still-armed barrier's own downstream waits are
                # exempt from the live charge.
                row_meta[WF_POST_BARRIER_KEY] = post_barrier[key]
            if barrier_dependency:
                # The barrier's dependency is RESERVED, not an edge: the
                # source-to-barrier relation is not a join, so the row's own
                # birth stamp arms it and the barrier's release owns the
                # decrement. The row also carries WHAT it drains so the
                # release probe and crash healer need no compiled graph.
                row_meta["blocking_reason"] = BLOCKING_REASON_CHAIN_BARRIER
                row_meta[WF_BARRIER_SOURCE_KEY] = node.barrier_source
                row_meta[WF_BARRIER_STEPS_KEY] = _barrier_step_keys(self.compiled, node)
            if reserved_parents:
                # Recorded by parent key, not just counted: the sweep
                # re-derives the counter from the edge ledger, where a fork
                # join's unwritten edge is invisible.
                row_meta["reserved_parents"] = reserved_parents
            if len(static_parents) + len(reserved_parents):
                # The join-wait mark every joined row carries (the stamp the
                # failed-parent cascade and the sweep's re-derive key on);
                # the edge pass's stamp was the last word before, so it stays
                # the last word here.
                row_meta["blocking_reason"] = BLOCKING_REASON_JOIN
            if node.kind == "gather" and node.body is None:
                # THE DURABLE FLATTEN MARKER, born with the row: a bodyless
                # ``gather`` is the one kind whose collect flattens its
                # parents' lists one level, and every reader rebuilding a
                # truncated collect applies the same rule — including
                # ``ChildHandle._ok_result``, which holds no compiled graph.
                row_meta[WF_NODE_KIND_KEY] = "gather"

            retry_curve = row_retry_curve(spec.retry_policy)
            rows.append(
                _StaticNodeRow(
                    node_id=node_ids[key],
                    spec=spec,
                    metadata=row_meta,
                    deps_pending=deps_pending,
                    retry_curve=retry_curve,
                )
            )
            for parent in static_parents:
                edge_children.append(node_ids[key])
                edge_parents.append(node_ids[parent])
                edge_policies.append(node.on_failure)

        if rows:
            await machinery_statement(
                conn.execute(
                    render_sql(STATIC_NODES_INSERT_SQL, self.schema),
                    [row.node_id for row in rows],
                    [row.spec.actor for row in rows],
                    [row.spec.queue for row in rows],
                    [_jsonb(row.spec.payload) for row in rows],
                    [row.spec.max_attempts for row in rows],
                    [row.spec.retry_kind for row in rows],
                    [row.spec.step_key for row in rows],
                    [row.deps_pending for row in rows],
                    [_jsonb(row.metadata) for row in rows],
                    [step_idempotency_scope(flow_id)] * len(rows),
                    [step_idempotency_key(row.spec.step_key) for row in rows],
                    [row.spec.priority for row in rows],
                    [row.spec.start_to_close for row in rows],
                    # the run's flow_id; one cohort per run on the round-robin queues.
                    [str(flow_id)] * len(rows),
                    [row.spec.required_worker_schema for row in rows],
                    [row.retry_curve[0] for row in rows],
                    [row.retry_curve[1] for row in rows],
                    [row.retry_curve[2] for row in rows],
                    [row.retry_curve[3] for row in rows],
                ),
                operation="static nodes insert",
            )
        if edge_children:
            # The fork's own set-based edge insert: same table, same columns,
            # same unnest shape — one statement for the whole ledger.
            await machinery_statement(
                conn.execute(
                    self.wsql.fork_edges,
                    edge_children,
                    edge_parents,
                    [flow_id] * len(edge_children),
                    edge_policies,
                ),
                operation="static edges insert",
            )

    # ── drive ────────────────────────────────────────────────────────

    async def _refuse_guarded_direct_run(self, flow_id: JobId) -> None:
        """Root-level early refusal; roots never execute through the DB trigger.

        The row read is the current root's immutable field, not an inferred
        feature flag. A later child-only guarded row is also refused directly
        at ``_run_node`` before body resolution or the claim CAS.
        """
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            required: object = await conn.fetchval(
                render_sql(FLOW_REQUIRED_WORKER_SCHEMA_SQL_TEMPLATE, self.schema), flow_id
            )
        if required is not None:
            raise direct_capability_refusal(required, flow_id=flow_id)

    async def drive(
        self,
        flow_id: JobId,
        *,
        until: Literal["held", "terminal"] = "terminal",
        tick: float = 0.02,
        max_ticks: int = 5000,
        execute: bool = True,
    ) -> str:
        """The driver: dispatch + sweeps until ``until`` —
        ``"terminal"`` (the flow row is terminal) or ``"held"`` (a node
        waits on a human / a deadline). BOUNDED: ``max_ticks`` caps the
        loop (a hang is a defect with no stack trace); the bound is
        tested by the timeout pins.

        ``execute=False`` is the ORCHESTRATION-only drive (the execution
        verdict's probe-B shape): this process claims and executes
        NOTHING — the tick runs only the sweep arms (the crash-window
        heal + the outbox drain) and the flow's WORK is executed by the
        fleet's workers through the queue-routed dispatch (the
        worker-hosted door). The in-process body execution — the
        dev-loop driver — is the ``execute=True`` default, unchanged.

        Each new runner drive performs one initial flow backfill before the
        first tick so a crashed predecessor's committed but undrained intent
        is reconciled from live rows rather than elapsed time.

        The poll interval is adaptive: an iteration that ran a node costs no
        wait at all and resets the next wait to ``tick``; each consecutive
        idle iteration doubles the wait up to ``max(tick,
        _IDLE_POLL_CEILING_S)``. That spacing IS the maintenance sweeps'
        cadence — they ride :meth:`tick`, one pass per iteration — so an idle
        waiting flow pays a handful of round trips a second instead of 50 Hz,
        while running a node returns it to ``tick`` immediately. The sweeps are
        estate-wide, so their row counts do not testify about THIS flow (a
        busy sibling would pin every waiter at ``tick``); work a sweep creates
        for this run is claimed on the next pass, one ceiling later at worst.
        A zero ``tick`` is the caller's explicit no-wait and stays a hot loop.
        ``max_ticks`` counts ITERATIONS, so an idle drive's give-up arrives
        later in wall clock than the old fixed poll's (≈0.25 s per idle pass
        instead of ≈0.02 s): a run that holds must be driven ``until="held"``,
        never a bare terminal drive past it.

        The driven run's OWN priority stamp is resolved here, ONCE (one
        bounded primary-key read), and threaded to every node this drive
        executes (:meth:`_run_node` → the fork legs). The row is the law:
        a runner handle can create or adopt several runs and drive any of
        them, so the stamp never rides handle state."""
        if execute:
            await self._refuse_guarded_direct_run(flow_id)
        run_priority = await self._run_priority_for(flow_id)
        if self._emit_capacity:
            from taskq.workflows._emit import (
                EmitCapacityCorruptionError,
                ensure_emit_capacity,
                wake_emit_backpressure,
            )

            # One-time adoption for an existing active run created by an older
            # binary: stamp the immutable capacity record under the live root
            # lock and verify the stored bound matches the compiled bound
            # (a mismatch fails closed as corruption). Already-stamped runs
            # pass through as a no-op before the drain below runs.
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn, conn.transaction():
                root_id = await conn.fetchval(self.wsql.emit_root_lock, flow_id)
                if root_id is None:
                    raise EmitCapacityCorruptionError(
                        f"the bounded run {flow_id} has no live root row at "
                        "its adoption — the __flow__ row is missing (fail-closed)"
                    )
                await ensure_emit_capacity(
                    conn, self.wsql, flow_id=flow_id, bound=int(self.compiled.max_in_flight)
                )
            await wake_emit_backpressure(
                self.pool, self.wsql, flow_id=flow_id, acquire_timeout=self._acquire_timeout
            )
        idle_wait = tick
        idle_ceiling = max(tick, _IDLE_POLL_CEILING_S)
        for _ in range(max_ticks):
            if await self._flow_status(flow_id) in ("succeeded", "failed", "cancelled"):
                return "terminal"
            if until == "held" and await self._any_held(flow_id):
                return "held"
            ran = await self.tick(
                flow_id, execute=execute, _capability_checked=True, run_priority=run_priority
            )
            if ran:
                idle_wait = tick
                continue
            await asyncio.sleep(idle_wait)
            idle_wait = min(idle_wait * 2, idle_ceiling)
        return "max_ticks"

    async def tick(
        self,
        flow_id: JobId,
        *,
        execute: bool = True,
        _capability_checked: bool = False,
        run_priority: int | _UnsetPriority | None = _UNSET_PRIORITY,
    ) -> bool:
        """One dispatch pass: claim + run + finalize every claimable node
        (``execute=True`` — the dev-loop driver); then the sweep arms
        (the crash-window heal + the outbox drain + the DURABLE TIMER's
        fire + the hold-stamp reconcile — the dev loop's arms mirror the
        leader's, so a timer flow completes in-process exactly as it
        completes on the fleet, and the dead stamp a re-entered wait can
        leave is healed in-process instead of stranding the run). With
        ``execute=False`` the sweep arms only — the orchestration-only
        pass. Returns whether any node ran.

        ``run_priority`` is the driven run's resolved priority stamp
        (:meth:`drive` reads it once and passes it — a resolved ``None``
        included, so the un-overridden run's ticks pay no repeat read).
        OMITTING it — a direct ``tick(flow_id)`` — resolves the run's OWN
        stamp here, so a direct tick can never fork a run's rows at a
        different level than the run itself carries."""
        ran = False
        if execute:
            if not _capability_checked:
                await self._refuse_guarded_direct_run(flow_id)
            if isinstance(run_priority, _UnsetPriority):
                run_priority = await self._run_priority_for(flow_id)
            for row in await self._claimable(flow_id):
                ran = True
                await self._run_node(flow_id, row, run_priority=run_priority)
                # the child is a real flow — the dev-loop driver walks the receipts
            # and claims its rows too (the fleet door needs nothing: the
            # child's rows are queue-dispatched like any flow's).
            ran |= await self._drive_descendants(flow_id, execute=execute)
        from taskq.workflows._sweep import DEFAULT_BATCH_SIZE, drain_outbox, sweep_join_rederive

        await sweep_join_rederive(self.pool, self.wsql, acquire_timeout=self._acquire_timeout)
        # The run-level hook's backstop, in the leader's own position: between
        # the join re-derive (which terminalizes drained roots through the
        # maintenance leg) and the outbox drain that delivers what it wrote.
        from taskq.workflows._effects import settle_terminal_hooks

        await settle_terminal_hooks(
            self.pool,
            self.wsql,
            batch_size=DEFAULT_BATCH_SIZE,
            acquire_timeout=self._acquire_timeout,
        )
        # the child's terminal is the join hold's resolver — the arm runs after
        # the root-maintain leg (a child terminalized this tick wakes its
        # waiter this tick).
        from taskq.workflows.api._hitl import sweep_child_joins

        await sweep_child_joins(self.pool, self.wsql, acquire_timeout=self._acquire_timeout)
        # the tick runs the signal sweep's expiry leg, so a ``timeout_s`` wait
        # in a dev drive fires the ``Expired`` member exactly as it does under
        # the leader's belt — the pre-fix dev face parked on the hold until
        # ``max_ticks`` (the deadline inert, the dev loop a different engine
        # from the fleet's).
        from taskq.workflows.api._hitl import sweep_expired_signals

        await sweep_expired_signals(
            self.pool, schema=self.schema, acquire_timeout=self._acquire_timeout
        )
        # the hold-stamp reconcile mirrors the leader's arm: the re-entry
        # re-park can leave a dead stamp whose delivery landed inside the
        # read-then-park window, and the stamp makes the row unclaimable
        # forever. Without this arm the dev drive stalls at ``max_ticks``
        # with nothing naming the wedge.
        from taskq.workflows._sweep import sweep_hold_stamps

        await sweep_hold_stamps(self.pool, self.wsql, acquire_timeout=self._acquire_timeout)
        # The reclaim arm mirrors the leader's: a run that died holding its
        # run_reservations seats must not deny its bucket until the fleet's
        # leader happens to run the same sweep — the in-process driver owns the
        # same belt. One bounded batch per tick (the dev loop's arms are
        # per-tick, never backlog-proportional).
        from taskq.workflows._run_reservations import reclaim_dead_run_slots

        await reclaim_dead_run_slots(
            self.pool,
            self.wsql,
            batch_size=DEFAULT_BATCH_SIZE,
            acquire_timeout=self._acquire_timeout,
        )
        await drain_outbox(self.pool, self.wsql, acquire_timeout=self._acquire_timeout)
        from taskq.workflows.api._hitl import sweep_due_timers

        # the dev loop's timer arm mirrors the leader's — the due set empties
        # per tick.
        await sweep_due_timers(
            self.pool, schema=self.schema, drain=True, acquire_timeout=self._acquire_timeout
        )
        return ran

    async def _drain_created_intent(self, flow_id: JobId, intent_created: bool) -> None:
        """Post-COMMIT drain trigger for a terminal route: when
        ``intent_created`` is True, invoke the promotion primitive once after
        the producing transaction has committed. A drain error propagates while
        leaving the committed terminal intact; re-entering :meth:`drive`
        reconciles."""
        if not intent_created:
            return
        from taskq.workflows._emit import wake_emit_backpressure

        await wake_emit_backpressure(
            self.pool, self.wsql, flow_id=flow_id, acquire_timeout=self._acquire_timeout
        )

    async def _drive_descendants(self, flow_id: JobId, *, execute: bool) -> bool:
        """The descendant flows' one claim pass (the dev-loop driver's
        face): the receipts' recursive walk (the UNION's dedup
        terminates it), each descendant's claimable nodes run through
        ITS own runner (the child's compiled graph resolves its bodies
        and args — never the parent's)."""
        from taskq.workflows._childflow import DESCENDANT_FLOWS_SQL_TEMPLATE

        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            rows = await conn.fetch(render_sql(DESCENDANT_FLOWS_SQL_TEMPLATE, self.schema), flow_id)
        ran = False
        for fid_row in rows:
            fid = JobId(fid_row["fid"])
            child = await self._runner_for_flow(fid)
            if child is None or not execute:
                continue
            await child._refuse_guarded_direct_run(fid)
            # the CHILD run's own stamp, never the parent's (a spawned
            # childflow run resolves its OWN declarations): resolved once per
            # descendant, threaded through every node.
            child_priority = await child._run_priority_for(fid)
            for row in await child._claimable(fid):
                ran = True
                await child._run_node(fid, row, run_priority=child_priority)
        return ran

    async def _runner_for_flow(self, flow_id: JobId) -> FlowRunner | None:
        """The descendant flow's runner: the root row's stamped workflow
        name resolves through the compile registry (the same
        registry the spawn and the fleet door read). ``None`` = the
        name is unregistered in THIS process (loud, logged; the rows
        keep their work for a driver that carries the definition)."""
        from taskq.workflows._childflow import FLOW_WORKFLOW_NAME_SQL_TEMPLATE
        from taskq.workflows._worker_execution import get_compiled_workflow

        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            name = await conn.fetchval(
                render_sql(FLOW_WORKFLOW_NAME_SQL_TEMPLATE, self.schema), flow_id
            )
        if not name:
            return None
        cached = self._child_runners.get(str(flow_id))
        if cached is not None:
            return cached
        try:
            compiled = get_compiled_workflow(name)
        except KeyError:
            logger.warning(
                "childflow.definition-unregistered",
                run_id=str(flow_id),
                workflow=name,
            )
            return None
        # the worker's default deadline threads (the wf start_to_close
        # fix — the descendant's runner inherits its parent runner's
        # value: the same worker's settings govern the descendant's
        # undeclared steps).
        child = FlowRunner(
            compiled,
            self.pool,
            self.schema,
            default_start_to_close=self._default_start_to_close,
            cancel_state=self._cancel_state,
            acquire_timeout=self._acquire_timeout,
            prefer_sql=self.wsql.prefer_sql,
            lock_lease=self._lock_lease,
        )
        self._child_runners[str(flow_id)] = child
        return child

    async def _claimable(self, flow_id: JobId) -> list[dict[str, Any]]:
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            rows = await conn.fetch(render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, self.schema), flow_id)
        return [dict(r) for r in rows]

    async def _claim_node_row(self, conn: ConnLike, node_id: JobId) -> asyncpg.Record | None:
        """Claim with the lease this runner later threads into caller-owned
        emit checkpoints; the no-configuration door keeps its legacy 90s."""
        if self._lock_lease is None:
            return await conn.fetchrow(
                render_sql(NODE_CLAIM_SQL_TEMPLATE, self.schema), node_id, self._worker_id
            )
        return await conn.fetchrow(
            render_sql(NODE_CLAIM_WITH_LEASE_SQL_TEMPLATE, self.schema),
            node_id,
            self._worker_id,
            self._lock_lease,
        )

    async def _run_node(
        self, flow_id: JobId, row: dict[str, Any], *, run_priority: int | None
    ) -> None:
        """Run one claimable node row. ``run_priority`` is the driven run's
        resolved priority stamp (``tick``/``drive`` supply it; required so
        an omission cannot silently fork at the declarations) — the fork
        legs this attempt builds resolve it as the law's first level."""
        required_worker_schema: object = row.get("required_worker_schema")
        if required_worker_schema is not None:
            raise direct_capability_refusal(
                required_worker_schema, flow_id=flow_id, job_id=JobId(row["id"])
            )
        node_key = row["step_key"]
        node = self.compiled.nodes.get(node_key)
        try:
            body = self._resolve_body(node_key, node)
        except WorkflowRunError as exc:
            # the vanished-node wedge's loud terminal: the body resolves
            # nowhere (the structural redeploy — the registry-is-truth law).
            # Before this fix the error escaped drive() raw — the row
            # stayed ``pending``, the root ``running``, NOTHING surfaced on the
            # run (the eternal zombie). Now the node is claimed (the attempt's
            # ledger row exists — the record's truth) and routed through the
            # ladder, whose deterministic route terminal-fails it on the first
            # attempt with the typed class on the record; the propagation fails
            # the root. The driver never raises; the rows tell the operator the
            # truth.
            await self._fail_vanished_node(flow_id, row, exc)
            return
            # two fenced writes, one grant of work. the job row goes running under
        # this worker (the attempt increments — the fence's token), and the
        # ledger claim inserts the attempt's running row (the contract — the
        # terminal write keys the claim's own row; a skipped ledger claim
        # strands the terminal).
        ledger_id: JobId | None = None
        ledger_claimed_at: Any = None
        claimed_row: asyncpg.Record | None = None
        entry_claim: LedgerClaim | None = None
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            try:
                claimed_row = await self._claim_node_row(conn, JobId(row["id"]))
            except asyncpg.PostgresError as claim_exc:
                mapped = postgres_capability_error(
                    claim_exc, flow_id=flow_id, job_id=JobId(row["id"])
                )
                if mapped is not None:
                    raise mapped from claim_exc
                raise
            if claimed_row is not None:
                from taskq.workflows.ledger import claim_step_ledger_if_live

                # THE CLAIM'S OWN IDENTITY: the CAS returned the attempt AND
                # the epoch it granted — the ledger claim and every
                # context/finalize fence carry the pair (never a hardcoded
                # zero). The ENTRY claim is gated on the row still being ours
                # (`claim_step_ledger_if_live`): a terminal transition that
                # landed between the CAS and this claim wins, and the attempt
                # records nothing — the step is not run at all. The attempt's
                # code-version record rides the same statement.
                entry_claim = await claim_step_ledger_if_live(
                    conn,
                    self.wsql,
                    flow_id=flow_id,
                    job_id=JobId(row["id"]),
                    step_key=row["step_key"],
                    map_index=row["map_index"],
                    attempt=int(claimed_row["attempt"]),
                    claim_epoch=int(claimed_row["claim_epoch"]),
                    code_version=self._body_code_version(row["step_key"], node, body),
                )
                if entry_claim is not None:
                    ledger_id = entry_claim.ledger_id
                    ledger_claimed_at = entry_claim.claimed_at
        if claimed_row is None:
            return  # someone else claimed it (or the flow died) — no error
        if entry_claim is None:
            return  # the row left `running` between the CAS and the claim — its owner owns the verdict
        attempt = int(claimed_row["attempt"])
        claim_epoch_direct = int(claimed_row["claim_epoch"])

        # the tail is shared with the worker-hosted execution
        # (``_worker_execution``'s fleet-claimed door): from the ledger
        # claim on, the machinery is one machinery — the auto projection, the
        # emitter, the router, the ladder, the finalize — and the two drivers
        # differ only in who claimed (this driver's own CAS granted a fresh
        # epoch; the fleet's dispatch claim carries the row's epoch).
        await self._execute_claimed(
            flow_id,
            row,
            attempt,
            ledger_id,
            node,
            body,
            claim_epoch=claim_epoch_direct,
            run_priority=run_priority,
            ledger_claimed_at=ledger_claimed_at,
            cancel_state=self._cancel_state,
        )

    async def _fail_vanished_node(
        self, flow_id: JobId, row: dict[str, Any], exc: WorkflowRunError
    ) -> None:
        """the VANISHED-NODE WEDGE's loud terminal (the
        structural redeploy's pending row must terminal-fail, never
        zombie). The node is claimed here (the CAS — pending → running,
        the attempt incremented, the ledger claim's running row inserted:
        the record's truth), then the error routes through
        :meth:`LadderOps._ladder_or_fail` — :class:`VanishedNodeError` is
        a DETERMINISTIC authoring failure (a re-run can never resolve a
        key the registry does not carry), so the ladder's deterministic
        route terminal-fails the node ON the first ATTEMPT with the typed
        class + the cancel-then-restart remedy on the record, the ladder
        unburned; the failed-parent propagation fails the root.

        A lost CAS (a peer claimed the row first — or the flow died)
        touches nothing: the winner's own drive owns the verdict."""
        ledger_id: JobId | None = None
        ledger_claimed_at: Any = None
        claimed_row: asyncpg.Record | None = None
        entry_claim: LedgerClaim | None = None
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            try:
                claimed_row = await self._claim_node_row(conn, JobId(row["id"]))
            except asyncpg.PostgresError as claim_exc:
                mapped = postgres_capability_error(
                    claim_exc, flow_id=flow_id, job_id=JobId(row["id"])
                )
                if mapped is not None:
                    raise mapped from claim_exc
                raise
            if claimed_row is not None:
                from taskq.workflows.ledger import claim_step_ledger_if_live

                entry_claim = await claim_step_ledger_if_live(
                    conn,
                    self.wsql,
                    flow_id=flow_id,
                    job_id=JobId(row["id"]),
                    step_key=row["step_key"],
                    map_index=row["map_index"],
                    attempt=int(claimed_row["attempt"]),
                    claim_epoch=int(claimed_row["claim_epoch"]),
                    # the body resolved nowhere, so there is no hash to record;
                    # the claim statement keeps the row's existing stamp.
                    code_version=None,
                )
                if entry_claim is not None:
                    ledger_id = entry_claim.ledger_id
                    ledger_claimed_at = entry_claim.claimed_at
        if claimed_row is None:
            return  # someone else claimed it (or the flow died) — their drive owns the verdict
        if entry_claim is None:
            return  # the row left `running` between the CAS and the claim — their drive owns the verdict
        logger.warning(
            "node.vanished-from-registry",
            run_id=str(flow_id),
            node=row["step_key"],
            error_class=type(exc).__name__,
            error=str(exc)[:200],
        )
        await self._ladder_or_fail(
            flow_id,
            row,
            int(claimed_row["attempt"]),
            None,
            exc,
            claim_epoch=int(claimed_row["claim_epoch"]),
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
        )

    @asynccontextmanager
    async def _deps_scope(
        self, body: Callable[..., object], wired_count: int
    ) -> AsyncGenerator[tuple[object, ...], None]:
        """
        the bound instance rides as the last positional argument when the
        body declares the deps shape (one positional param beyond ctx +
        the wired sources — the same shape E12 rejects at build; the
        runtime read is the signature's positional truth, so an
        unresolvable-annotations body still gets the injection it
        declared). A static instance is the app's, bound once — never a
        copy, never a re-mint; a factory's instance is resolved on first
        use, on this loop, and reused from then on. A body that does NOT
        declare the deps shape never triggers a factory: resolution is
        lazy per body claim. The runner never inspects the instance.

        The instance is LEASED for the body's lifetime: a reload's
        generation rotation drains bodies still holding the superseded
        instance before releasing it, so a slow body finishes against its
        own resource rather than one closed underneath it."""
        if not deps_param_declared(body, wired_count):
            yield ()
            return
        if self._deps is not None:
            yield (self._deps,)
            return
        resolver = self._deps_resolver
        if resolver is None:
            yield ()
            return
        async with resolver.body(workflow=self.compiled.name) as instance:
            yield (instance,)

    @asynccontextmanager
    async def _deps_hold(self) -> AsyncGenerator[None, None]:
        """Hold the current deps generation for ONE claim — its body and the
        finalize that follows — without resolving anything.

        A reload's generation rotation drains holds on the superseded entry
        before releasing that entry's instance. The hold captures one
        generation; the WORKER POOL a claim executes on is not this hold's to
        protect — the worker's reload gate holds the admitted pool for the
        claim's lifetime (``taskq.worker.deps.ReloadGate``). Nothing to hold
        for a static ``deps=`` binding or a runner with no factory."""
        resolver = self._deps_resolver
        if self._deps is not None or resolver is None:
            yield
            return
        async with resolver.hold():
            yield

    async def reload_deps(self, *, drain_timeout: float) -> DepsRotation:
        """Rotate this runner's factory-created deps to its binding's current
        generation — the direct door's explicit reload trigger.

        The same contract the worker-hosted door upholds: bodies already
        running against the superseded instance get *drain_timeout* to finish
        (and keep working meanwhile), a body claiming during the rotation gets
        the new generation's instance, and the superseded instance is released
        exactly once. A binding whose generation did not change rotates
        nothing. Every factory-bound child runner this runner created rotates
        with it, including a child of another app or of a parent with no deps
        declaration of its own. The first owning runner's generation labels
        anchor the report; aggregate drain and failure status ensure a child
        cannot fail silently. Teardown of what the runner minted still happens
        in :meth:`aclose`.
        """
        resolver = self._deps_resolver
        if resolver is not None and not self._owns_deps_resolution:
            raise RuntimeError(
                "reload_deps() cannot rotate a resolution this runner does not "
                "own — the worker-hosted door owns its resolution and rotates "
                "it through the worker's reload coordinator"
            )
        reports = await self._rotate_owned_deps(drain_timeout)
        if not reports:
            raise RuntimeError(
                "reload_deps() requires a deps_factory= binding — this runner "
                "and its children resolve no factory-created instance to rotate"
            )
        primary = reports[0]
        return DepsRotation(
            rotated=any(item.rotated for item in reports),
            generation=primary.generation,
            previous_generation=primary.previous_generation,
            had_instance=any(item.had_instance for item in reports),
            drained=all(item.drained for item in reports),
            error=next((item.error for item in reports if item.error is not None), None),
        )

    async def _rotate_owned_deps(self, drain_timeout: float) -> list[DepsRotation]:
        """Rotate this runner's owned resolution and every owned descendant's.

        The ownership walk mirrors :meth:`aclose`: a parent is the only public
        handle reaching child runners its drive created, regardless of which
        app declared each child's factory. Children registered while an
        earlier child's rotation is awaiting must also rotate before this
        reload returns; a one-time snapshot would leave them stale.
        """
        reports: list[DepsRotation] = []
        resolver = self._deps_resolver
        if self._owns_deps_resolution and resolver is not None:
            reports.append(await resolver.rotate(drain_timeout=drain_timeout))
        visited: set[str] = set()
        while True:
            children = [
                (key, child) for key, child in self._child_runners.items() if key not in visited
            ]
            if not children:
                break
            for key, child in children:
                visited.add(key)
                reports.extend(await child._rotate_owned_deps(drain_timeout))
        return reports

    def _body_deadline_seconds(self, row: dict[str, Any]) -> float | None:
        """The deadline resolution at the enforcement (the vanilla
        consumer's own
        ``_effective_start_to_close`` arithmetic):
        the ROW's own stamp (the declared bound the INSERTs wrote — the
        step's/arm's resolution) > the worker's default (the runner's
        field — the fleet door threads the worker settings' value);
        ``None`` everywhere = UNBOUNDED (the body invoked inline)."""
        row_bound = row.get("start_to_close")
        effective = (
            row_bound  # pyright: ignore[reportUnknownVariableType] — the row dict's jsonb read is Any-typed; the interval's decode is the timedelta the column carries.
            if row_bound is not None
            else self._default_start_to_close
        )
        if effective is None:
            return None
        return (
            effective.total_seconds() if isinstance(effective, timedelta) else float(effective)  # pyright: ignore[reportArgumentType]  # Why: a hand-built row dict may carry the seconds number — the same degrade the fleet door's reads keep.
        )

    def _body_queue(self, node: Any, row: dict[str, Any]) -> str | None:
        if node is not None:
            return cast("str | None", node.queue)
        registered = self._terminal_effects.get(row["step_key"])
        if registered is None:
            return None
        queue = registered.effect.policy.queue
        assert isinstance(queue, str)  # TerminalEffect declaration validated
        return queue

    async def run_fleet_claimed_step(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        *,
        attempt: int,
        claim_epoch: int,
        run_priority: int | None = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None,
        admission_refusal: Exception | None = None,
    ) -> str:
        """the WORKER-HOSTED EXECUTION DOOR (the execution verdict's gap-1
        fix): *row* is a node the FLEET's queue-routed dispatch already
        claimed (``dispatch_batch`` — the row is ``running``, the attempt
        incremented, the claim epoch bumped, the lock held by the worker
        that dispatched it). This door borrows the runner's own machinery
        — the ledger claim, the emitter, the router, the ladder, the
        two-transaction finalize — and differs from :meth:`_run_node`
        only in WHO CLAIMED: no claim CAS runs here (the row is past
        ``pending``), the ledger claim keys the fleet claim's attempt,
        and every fence carries the fleet claim's epoch.

        *row* is the claimed node's read model: ``id`` / ``step_key`` /
        ``map_index`` / ``payload`` / ``trace_id`` / ``start_to_close`` —
        the fields the tail consumes (the worker's intercept reads them
        off the claimed row plus one bounded read of the step key and
        map index; the deadline's resolution reads the row's own
        declared bound off the same decode).

        ``run_priority`` is the RUN's per-call override (the wf-priority
        fix), resolved by the CALLER from the root's metadata stamp
        (``execute_flow_job``'s bounded read — the same round trip the
        workflow-name stamp rides): the fork builds this door performs
        resolve it as the law's first level. ``None`` = no override (the
        declarations — or the column default — speak).

        ``flow_input`` is the run's declared input, likewise resolved by
        the CALLER from that same bounded read (the root row's payload) so
        the step's ``ctx.input`` costs no second round trip. The default
        :data:`FLOW_INPUT_UNREAD` says this caller did not read it (the
        in-process driver, a direct caller): the context then reads the
        root row itself.

        ``cancel_state`` is the attempt's LIVE cancel carrier — the
        dispatch's own ``JobContext``, registered in ``deps.active_jobs``
        before this door was entered, so the shutdown orchestrator and the
        cancel controller mutate exactly the state this attempt's bodies
        observe. ``None`` = a direct/unit caller driving the tail without
        one (each context gets a fresh unset event at ``CancelOrigin.NONE``).

        The worker's heartbeat renews the fleet claim's lease
        for as long as the body runs (the row is ``running`` and locked
        by this worker); a lapsed lease re-claimed by a peer fences THIS
        attempt's terminal out (the CAS) — the same at-least-once
        boundary the ledger states everywhere else.
        """
        from taskq.workflows.ledger import claim_step_ledger_if_live

        node_key = row["step_key"]
        node = self.compiled.nodes.get(node_key)
        # a body unresolvable in this process raises; the door translates it to
        # the WorkflowBodyUnresolvableError parking (the loud, budget-free
        # snooze) and the fleet's other workers — the new deploy's rolling wave
        # — re-claim and finish the run. This is the skew face, deliberately
        # not the terminal-fail door: the dev drive (:meth:`_run_node`) is the
        # workflow-owning process (no other resolver exists — the vanished key
        # is the run's own wedge, and that door terminal-fails loudly); the
        # fleet worker is one claimant among many (the parking is the handoff,
        # never a zombie).
        body = self._resolve_body(node_key, node)
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            claim = await claim_step_ledger_if_live(
                conn,
                self.wsql,
                flow_id=flow_id,
                job_id=JobId(row["id"]),
                step_key=node_key,
                map_index=row["map_index"],
                attempt=attempt,
                claim_epoch=claim_epoch,
                code_version=self._body_code_version(node_key, node, body),
            )
        if claim is None:
            # THE ENTRY REFUSAL: the dispatch grant is not permission to run.
            # The row left `running` (a cancel, the fail-closed cascade) or a
            # peer re-claimed it while this worker was stalled before its
            # ledger claim — that owner already has the disposition, and the
            # body's effects could not be retracted by any later fence.
            logger.info(
                "node.claim-fenced",
                run_id=str(flow_id),
                node=node_key,
                attempt=attempt,
                claim_epoch=claim_epoch,
            )
            return "fenced"
        return await self._execute_claimed(
            flow_id,
            row,
            attempt,
            claim.ledger_id,
            node,
            body,
            claim_epoch=claim_epoch,
            run_priority=run_priority,
            ledger_claimed_at=claim.claimed_at,
            flow_input=flow_input,
            cancel_state=cancel_state,
            admission_refusal=admission_refusal,
        )

    async def _execute_claimed(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        ledger_id: JobId | None,
        node: Any,
        body: Any,
        *,
        claim_epoch: int,
        run_priority: int | None = None,
        ledger_claimed_at: Any = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None,
        admission_refusal: Exception | None = None,
    ) -> str:
        """The shared execution tail, from the ledger claim to the
        terminal: the in-process driver (:meth:`_run_node`) and the
        worker-hosted fleet-claimed door (:meth:`run_fleet_claimed_step`)
        both land here — one execution semantics, the machinery never
        forked, the drivers differing only in WHO CLAIMED. ``claim_epoch``
        is the fence epoch the finalize/emit fences carry: the direct
        driver's own claim grants the NEXT epoch atomically with its
        attempt (the CAS's ``claim_epoch + 1``); a fleet-claimed row
        carries its dispatch claim's granted epoch. Returns the attempt's
        outcome label (the caller's log line — the ROW is the truth, this
        is the record's echo).

        ``ledger_claimed_at`` is the ledger claim's own RETURNING instant
        (the re-mint guard's discriminator) — threaded to the
        deferral's zombie fence so a re-minted row is never fenced by the
        stale claimant.

        ``run_priority`` is the RUN's per-call override (the wf-priority
        fix): the fork builds (the map's children, the route's arms)
        resolve it as the law's first level. Both doors resolve it from the
        claiming run's OWN root stamp — the dev door per driven run in
        ``drive``/``tick``, the fleet door in ``execute_flow_job`` — so a
        runner's sibling run can never supply it. ``None`` = no override
        stamped (the declarations — or the column default — speak).

        ``flow_input`` is the run's declared input when the caller's claim
        read folded it in (:data:`FLOW_INPUT_UNREAD` = this caller did not,
        so the context reads the root row itself).

        the STEP SPAN (the wf's face of the vanilla obs law — the
        contract lives in ``workflows/_obs.py``): THIS call is one
        attempt's lifecycle, so the span wraps it whole — the name
        ``step {step_key}``, the ``taskq.*`` attribute document (the
        flow link, the workflow, the step key, the attempt ordinal, the
        node's queue when the decl carries one, the map index when the
        row has one), the outcome attribute echoing THIS method's return
        label, and the status mapped by the vanilla consumer span's own
        law. Telemetry off → the attributes are never built (the
        vanilla's gated-allocation law) and the span is the
        non-recording no-op."""
        if self._emit_capacity and getattr(node, "kind", None) == "chain_source":
            from taskq.workflows._emit import bump_emit_census

            # Count each claimed execution of a bounded chain_source body
            # (including post-park resumptions and failure re-claims).
            bump_emit_census("source_body_claims")
        with safe_start_span(
            step_span_name(row["step_key"]),
            kind=SpanKind.INTERNAL,
            attributes=step_span_attributes(
                flow_id=str(flow_id),
                workflow=self.compiled.name,
                step_key=row["step_key"],
                attempt=attempt,
                queue=self._body_queue(node, row),
                map_index=row["map_index"],
            ),
        ) as span:
            try:
                async with self._deps_hold():
                    outcome = await self._execute_claimed_tail(
                        flow_id,
                        row,
                        attempt,
                        ledger_id,
                        node,
                        body,
                        claim_epoch=claim_epoch,
                        run_priority=run_priority,
                        ledger_claimed_at=ledger_claimed_at,
                        flow_input=flow_input,
                        cancel_state=cancel_state,
                        admission_refusal=admission_refusal,
                    )
            except Exception:
                # safe_start_span's fallback recorded the scrubbed error on its
                # way out; the outcome attribute names the ledger's own
                # 'crashed' vocabulary.
                span.set_attribute("taskq.outcome", "crashed")
                raise
            finally:
                # THE EAGER RUN-SLOT RELEASE: a guarded run owes its
                # run_reservations seats only while its graph is live, so the
                # node terminal that leaves no live work behind frees them now
                # rather than at the next sweep tick. Gated on the run's own
                # compiled declaration, so an ordinary workflow pays no query at
                # all; the helper's O(1) probe short-circuits every mid-graph
                # terminal. Runs on the failure path too — the probe decides
                # from the rows, not from this attempt's outcome.
                if self._owes_eager_drain_finish or admission_refusal is not None:
                    # An unguarded child can still be refused for a dynamic
                    # step-level ancestor conflict. Its terminal node must end
                    # the root now too, or the waiting parent sleeps until an
                    # unrelated maintenance pass notices the finished graph.
                    await self._release_run_slots_if_drained(flow_id)
            finish_step_span(span, outcome)
            return outcome

    async def _release_run_slots_if_drained(self, flow_id: JobId) -> None:
        """The eager run-slot release for one drained run (the claim tail's
        seat; see :func:`taskq.workflows._run_reservations.release_run_slots_if_drained`)."""
        from taskq.workflows._run_reservations import release_run_slots_if_drained

        await release_run_slots_if_drained(
            self.pool, self.wsql, flow_id, acquire_timeout=self._acquire_timeout
        )

    async def _execute_claimed_tail(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        ledger_id: JobId | None,
        node: Any,
        body: Any,
        *,
        claim_epoch: int,
        run_priority: int | None = None,
        ledger_claimed_at: Any = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None,
        admission_refusal: Exception | None = None,
    ) -> str:
        """Reclaim transport faults from any machinery in the claimed tail.

        The inner body boundary consumes author exceptions first, so only an
        exception escaping machinery reaches this classifier, including retry
        bookkeeping after an ordinary body failure. A machinery checkout or
        statement that expired while the body awaited a context helper arrives
        here as an unwrapped or ``BaseExceptionGroup``-embedded
        :class:`MachineryTimeoutError` (an author exception catching and
        chaining the expiry via ``__cause__`` stays a body failure). The
        reclaim persists the underlying public error class while keeping the
        marker's operation description.
        """
        try:
            return await self._execute_claimed_tail_inner(
                flow_id,
                row,
                attempt,
                ledger_id,
                node,
                body,
                claim_epoch=claim_epoch,
                run_priority=run_priority,
                ledger_claimed_at=ledger_claimed_at,
                flow_input=flow_input,
                cancel_state=cancel_state,
                admission_refusal=admission_refusal,
            )
        except Exception as exc:  # Why: the claimed tail's outer boundary classifies only errors that escaped its inner author boundaries.
            if is_infra_fault(exc):
                await self._reclaim_step(
                    flow_id,
                    row,
                    attempt,
                    exc,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                )
            raise

    async def _execute_claimed_tail_inner(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        ledger_id: JobId | None,
        node: Any,
        body: Any,
        *,
        claim_epoch: int,
        run_priority: int | None = None,
        ledger_claimed_at: Any = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        cancel_state: CancelCarrier | None,
        admission_refusal: Exception | None = None,
    ) -> str:
        """The claim tail's body — :meth:`_execute_claimed` wraps THIS
        call in the step span; the semantics, the fences and the
        returns are untouched by it (the spans wrap the lifecycle
        points, they never steer them)."""
        # the worker-module imports are lazy (the deadline enforcement and its
        # marker live in the worker's own modules — ``import taskq`` never
        # imports them through the authoring surface).
        from taskq.worker._handlers import _StartToCloseExceededError

        if admission_refusal is not None:
            # The admission gate refused this attempt before its body: the node
            # still owes a terminal, and the ladder is the one owner of that
            # write (a deterministic refusal lands on this attempt with its class
            # on the record, so the run itself can end and wake whoever waits on
            # it). Re-raising here instead would strand the claimed row running
            # until some unrelated door terminalized it.
            return await self._route_refused_attempt(
                flow_id,
                row,
                attempt,
                node,
                admission_refusal,
                claim_epoch=claim_epoch,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
            )

        # the claim seam's additive write, class='auto', the one stream.
        # Best-effort: a lost projection is a logged freshness loss, never a
        # node failure (the asymmetry — the projection never runs inside the
        # claim's statements).
        await self._project_auto(
            flow_id,
            JobId(row["id"]),
            KIND_NODE_STARTED,
            {"step_key": row["step_key"], "attempt": attempt, "map_index": row["map_index"]},
        )

        # decided now, against the flow's state — never at create time.
        if node is not None and node.skip is not None:
            # The state read and the predicate sit ABOVE the ladder ``try``:
            # nothing inside the claim tail's body-failure arm can see a raise
            # from here, so an escaping one would leave the just-claimed node
            # ``running`` until its lease expired — the eternal-zombie wedge.
            # Every raise is caught, not just the truncation refusal: the state
            # read's :class:`WorkflowResultDetailUnavailableError` and any
            # ordinary authoring bug in the predicate (a misspelt key, a bad
            # comparison) all route through the ladder. A deterministic class
            # terminal-fails on attempt 1 with the class on the record; a
            # transient one spends the budget it declares. Either way the node
            # gets a disposition and the tail's outcome vocabulary
            # (``laddered`` / ``deferred`` / ``cancelled`` / ``fenced``) keeps
            # its census meaning.
            try:
                if self.compiled.is_fan_out_source(row["step_key"]):
                    # The fail-closed defense: a fan-out source owns the
                    # fork (and the derived join the fork writes), so the
                    # skip path would finalize it succeeded without ever
                    # spawning that join — the wiring and the validator both
                    # refuse the combination, so a graph reaching this seat
                    # was mutated after construction. The graph-aware
                    # question is load-bearing: clearing the attachment
                    # fields while the derived join decl remains still
                    # declares a fork this node owns. Fail the node on
                    # attempt 1 rather than wedge the run.
                    raise SkippedFanOutSourceError(row["step_key"])
                should_skip = node.skip(await self._flow_state(flow_id))
            except MachineryTimeoutError:
                # The state read's own checkout expired: machinery, never the
                # predicate's answer. Routing it through the refusal seat would
                # spend the node's first attempt on a saturated pool, so it
                # escapes to the claim tail's machinery boundary and reclaims.
                raise
            except Exception as exc:  # Why: the gate is outside the body-failure boundary — every raise must be routed, or the claimed node is stranded.
                return await self._route_refused_attempt(
                    flow_id,
                    row,
                    attempt,
                    node,
                    exc,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                )
            if should_skip:
                skipped_final = await self._finalize_skipped(
                    flow_id,
                    row,
                    node,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                )
                return _committed_success_label(skipped_final, success_label="skipped")

        # the emission op's buffer: the attempt's own emitter — the declared
        # progress schema rides the node's decl (a map child inherits its
        # source's: the fork-spawned keys have no decl of their own).
        emitter = ProgressEmitter(
            self.pool,
            self.wsql,
            flow_id=flow_id,
            node_id=JobId(row["id"]),
            schema_decl=self._progress_schema(row["step_key"], node),
            acquire_timeout=self._acquire_timeout,
        )

        # the driver owns the node's lifecycle (the iterations, the walls) —
        # the caller's body path never runs for it. The emitter rides in; the
        # driver's ctx gets it, and the close is this call's finally (bounded,
        # best-effort — the driver's internal finalizes never wait on the
        # buffer).
        if node is not None and node.loop_spec is not None:
            try:
                loop_outcome = await self._run_loop_node(
                    flow_id,
                    row,
                    attempt,
                    node,
                    ledger_id,
                    emitter,
                    claim_epoch=claim_epoch,
                    ledger_claimed_at=ledger_claimed_at,
                    flow_input=flow_input,
                    # the run's per-call override rides into the driver — the
                    # loop's success finalize forks the map's children, and
                    # they resolve the run's stamped override like every
                    # other forked row (the priority surface's first level).
                    run_priority=run_priority,
                    # the same live carrier every other body kind receives:
                    # each iteration's context reads through it, so a cancel
                    # arriving between iterations is observed on the next one.
                    cancel_state=cancel_state,
                )
            finally:
                await emitter.aclose()
            return loop_outcome if loop_outcome is not None else "loop"

        route_fork: ForkSpec | None = (
            None  # the typed route's prebuilt fork (the body path builds it from the live elements)
        )
        # Chain routing/finalization is intentionally outside the body-failure
        # catch. A successful body followed by a failing route write is
        # machinery recovery, never another author-classified body attempt.
        chain_success: tuple[Any, object, dict[str, object]] | None = None
        # The typed early-exit's encoded envelope, captured (and validated)
        # inside the body boundary and finalized at the machinery boundary
        # after the emitter's one close, plus the payload's declared type tag.
        exit_result: dict[str, object] | None = None
        exit_tag: str | None = None

        # the miss path's envelope, None on the hit path (the hit's finalize is
        # the tail's — below — and returns before the miss finalize reads
        # this).
        result: dict[str, object] | None = None
        collected: list[object] | None = None  # the join's full pack before the cap
        logical_attempt = attempt
        is_chain_source = node is not None and node.kind == "chain_source"
        if is_chain_source:
            from taskq.workflows.api._attempt import resolve_source_logical_attempt

            # The durable carrier is the only public source attempt authority;
            # the actual claim's physical attempt stays private to fencing.
            logical_attempt = resolve_source_logical_attempt(row["metadata"], attempt)
            # Warm the pool's identity BEFORE the body can open its caller-owned
            # transaction: a caller-owned page performs zero pool acquires, and
            # a cold cache would otherwise have to acquire a connection from the
            # very pool the body is holding.
            await prime_pool_target(self.pool)
        step_input = (
            await self._flow_input(flow_id) if flow_input is FLOW_INPUT_UNREAD else flow_input
        )
        ctx = build_step_context(
            flow_id=flow_id,
            job_id=JobId(row["id"]),
            node_key=row["step_key"],
            attempt=logical_attempt,
            physical_attempt=attempt,
            pool=self.pool,
            wsql=self.wsql,
            input=step_input,
            map_index=row["map_index"],
            ledger_id=ledger_id,
            worker_id=self._worker_id,
            is_chain_source=is_chain_source,
            workflow_name=self.compiled.name,
            redact=self._redact_hook(),
            progress=emitter,
            claim_epoch=claim_epoch,
            # the run's declared admission control, handed to every
            # ctx.emit_batch (the workflow-level declare's runtime wiring).
            max_in_flight=getattr(self.compiled, "max_in_flight", None),
            # the runtime info (the context contract, the observability
            # primitive the body asserts on).
            flow_name=self.compiled.name,
            queue=self._body_queue(node, row),
            claimed_at=datetime.now(UTC),
            run_priority=run_priority,
            cancel_state=cancel_state,
            lock_lease=self._lock_lease,
            acquire_timeout=self._acquire_timeout,
        )

        async def _route_deterministic_refusal(exc: Exception) -> str:
            """Route a deterministic authoring refusal to the ladder.

            The identity/schema/fan-in refusals and the emit face's
            :class:`EmitOutsideChainSourceError` are deterministic authoring
            failures: routing them through the machinery reclaim boundary
            would re-crash the same statement forever. They terminal-fail on
            the first attempt with the named class on the record. The emitter's
            one close already ran on every ordinary-path exit, before this
            refusal's terminal write."""
            return await self._route_refused_attempt(
                flow_id,
                row,
                attempt,
                node,
                exc,
                claim_epoch=claim_epoch,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
            )

        try:
            try:
                # the parents' results' read and the arg resolution ran before the
                # try — a resolution failure (a parent with no result yet, a
                # payload decode) escaped the ladder's classification and killed
                # the worker (the exception surfaced on the dispatch loop, the
                # whole process died with every live run of its estate). The
                # boundary is the execution's boundary: from the ledger claim on,
                # anything the attempt raises routes through the ladder — never
                # through the worker's skull.
                payload_raw = row["payload"]
                payload = _json_loads(payload_raw) if isinstance(payload_raw, str) else payload_raw
                assert isinstance(payload, dict)  # the Any-contract walk (the seed wrote the shape)
                payload_doc: dict[str, object] = payload  # pyright: ignore[reportUnknownVariableType]  # Why: the Any-contract walk's boundary — the seed wrote the shape; the assert is the runtime check.
                # Payload-carried and compiled zero-parent body nodes need no
                # wf_edge read. Bodyless joins and dynamic nodes still read it:
                # their durable parents can differ from the static declaration.
                # Streaming emit children also avoid their running chain_source's
                # NULL result.
                skips_parent_read = body is not None and (
                    ITEM_KEY in payload_doc
                    or row["step_key"] in self._terminal_effects
                    or (node is None and bool(payload_doc.get(WF_ARGS_KEY)))
                    or (node is not None and not node.parents)
                )
                if skips_parent_read:
                    parents_ordered: list[tuple[str, object]] = []
                    parents_by_key: dict[str, object] = {}
                else:
                    parents_ordered, parents_by_key = await self._parent_results(row["id"])
                args = self._resolve_args(
                    node, body, parents_by_key, payload_doc, node_key=row["step_key"]
                )

                # Cross-run step cache claim-path lookup (opt-in via ``cache=`` on
                # plain steps): address is a recursive hash of the body's
                # code-version hash plus the resolved input's canonical JSONB. A hit (the row's freshness leg, the DB clock) delivers the
                # cached envelope through the ordinary fenced finalize — the body
                # never runs, the node row carries the receipt. A miss runs the
                # body; the store happens on terminal-succeeded only (the
                # failed-run-squats-the-key bug closed by construction).
                cache_address: str | None = None
                cache_hit: CachedStep | None = None
                if node is not None and node.cache and body is not None and node.kind == "step":
                    code_version = self._body_code_version(row["step_key"], node, body)
                    if code_version is None:
                        logger.warning(
                            "step-cache-unaddressable",
                            run_id=str(flow_id),
                            node=row["step_key"],
                            error="the body's code-version hash is not reproducible — caching NOTHING",
                        )
                    else:
                        from taskq.workflows._cache import cache_address as _cache_address
                        from taskq.workflows.api._runner_codec import encode_data_arg

                        cache_address = _cache_address(
                            code_version, [encode_data_arg(a) for a in args]
                        )
                        from taskq.workflows._cache import lookup_step_cache

                        hit = await lookup_step_cache(
                            self.pool,
                            self.wsql,
                            address=cache_address,
                            metadata=row.get("metadata"),
                            acquire_timeout=self._acquire_timeout,
                        )
                        if hit is not None:
                            # the cached envelope is the result — the finalize runs
                            # outside the body boundary (the claim tail, below —
                            # the unify arm): the body never runs, the same typed
                            # decode downstream.
                            cache_hit = hit

                if cache_hit is not None:
                    # the body never runs — the cached envelope's finalize is the
                    # claim tail's (below, outside the body boundary: the unify arm
                    # — a finalize fault there is machinery, never a body failure).
                    pass
                elif body is None:
                    # the join's result is the decoded parents' list — the flat
                    # shape the downstream body's list param declares (the gather's
                    # contract): a gather whose every parent returned a list
                    # flattens one level (the barrier over per-stage lists); the
                    # map join packs the items as-is (a map over list items is a
                    # collect of lists — never flattened). Edge order (map children
                    # distinct, the gather's wiring order).
                    parents_values = [r for _key, r in parents_ordered]
                    if (
                        node is not None
                        and node.kind == "gather"
                        and parents_values
                        and all(isinstance(v, list) for v in parents_values)
                    ):
                        parents_values = [
                            item for v in parents_values for item in cast(list[object], v)
                        ]
                    # The collected result's cap: the envelope
                    # compacts past the estate's result cap — the same
                    # discipline the failures' collect ships (the cap, the
                    # __truncated__ marker, the detail on the child
                    # rows). Under the cap: byte-identical.
                    result = _bounded_collect(parents_values)
                    collected = parents_values
                else:
                    deadline_s = self._body_deadline_seconds(row)
                    if deadline_s is None:
                        # The control (the byte-identical law): no declaration
                        # anywhere (the row's column NULL, no worker default)
                        # — the body invoked inline, no task, no machinery, no
                        # deadline.
                        async with self._deps_scope(body, len(args)) as deps_tail:
                            outcome_value = await body(ctx, *args, *deps_tail)
                    else:
                        # The deadline (the start_to_close bound — the
                        # vanilla enforcement, imported: the
                        # TimeoutError-conflation fix, the unwind budget,
                        # the hostile-finally handling inherited). The body
                        # runs in its own task; the deadline's expiry raises
                        # the marker (a bare TimeoutError the body raised
                        # stays its own ordinary failure — the same split the
                        # vanilla rows record); a body-raised Snooze within
                        # the window propagates (the deferral wins the race —
                        # the vanilla's own semantics).
                        from taskq.worker._consumer import (
                            _enforce_start_to_close,  # pyright: ignore[reportPrivateUsage]  # Why: the deadline enforcement is the consumer module's shared machinery by design (the wf face imports the same function — the three holes, the unwind budget, the hostile-finally handling inherited); the private name is the honest boundary of that import.
                        )

                        # Resolve before arming the body's deadline, then transfer
                        # the lease into the body task. The enforcement may return
                        # with a timed-out body still unwinding; only that task's
                        # own finally may release the dependency it is still using.
                        deps_scope = self._deps_scope(body, len(args))
                        deps_tail = await deps_scope.__aenter__()
                        body_started = False

                        async def _run_wf_body(
                            _job: object, run_ctx: object
                        ) -> object:  # the enforcement's shared face: the row is opaque here
                            nonlocal body_started
                            body_started = True
                            try:
                                return await body(cast("StepContext", run_ctx), *args, *deps_tail)
                            finally:
                                await deps_scope.__aexit__(None, None, None)

                        try:
                            outcome_value = await _enforce_start_to_close(
                                _run_wf_body, None, ctx, deadline_s
                            )
                        finally:
                            if not body_started:
                                await deps_scope.__aexit__(None, None, None)
                    chain = self._chain_steps.get(row["step_key"])
                    if chain is not None:
                        # Only capture the completed body/value here. Routing and all
                        # persistence execute after the body exception boundary.
                        chain_success = (chain, outcome_value, payload_doc)
                    elif isinstance(outcome_value, Exit):
                        # the sentinel ends the node now — terminal-succeed with
                        # the typed payload, the downstream graph marked
                        # skipped-with-the-record. The payload is ENCODED and
                        # validated HERE, inside the body boundary: a payload the
                        # JSON layer refuses (an unserialisable authoring value) is
                        # a body failure the ladder names on the record, never a
                        # machinery escape that would leave the row `running`.
                        # The finalize itself runs at the machinery boundary, after
                        # the emitter's one close.
                        exit_payload = cast("Exit[object]", outcome_value)  # pyright: ignore[reportUnknownArgumentType]  # Why: the body's object-typed return — the isinstance guard is the runtime shape check; the sentinel's payload is the walk's boundary.
                        exit_result = {"value": jsonable(exit_payload.payload), "exit": True}
                        exit_tag = type_tag(type(exit_payload.payload))
                        _jsonb(exit_result)
                    else:
                        if node is not None and node.map_arms is not None:
                            # the typed route's arm dispatch — on the live elements.
                            # A non-list return or a no-arm element is the loud death:
                            # RouterNotTotal escapes into the body-failure boundary
                            # below and the deterministic ladder terminal-fails the
                            # source on attempt 1 with ``error_class='RouterNotTotal'``
                            # — NOTHING routes (the skip-silent shape is dead).

                            # No identity read happens here: this is the BODY failure
                            # boundary, and a runner-issued catalog statement escaping it
                            # would be recorded as a body failure. A route's width is
                            # bounded by jobs.deps_pending (the join counter); the fork's
                            # own validate_fork call below sits on this body path, inside
                            # the execution ladder's try, so the bound's exceed is the
                            # deterministic named refusal, never a mid-finalize raise.
                            route_fork = self._route_fork(
                                row,
                                node,
                                outcome_value,
                                run_priority=run_priority,
                            )
                        result = encode_result(outcome_value)
            finally:
                # The attempt's ONE close, structural: every ordinary-path exit
                # (a value, a typed exit, a hold, a deferral, a refusal, a
                # deadline, a failure, a cancellation) drains the buffer here,
                # before the handlers below write the disposition they own. A
                # flush task that outlived the attempt would write this node's
                # progress onto a row a peer may now own (the flush is
                # node-keyed and unfenced), so the close is unconditional; it
                # counts and swallows its own flush failures, and a caller's
                # cancellation passes the ladder below untouched because
                # CancelledError is not an Exception. The hold is the one park
                # its raising wait already committed, so there the close is the
                # last thing the attempt does.
                await emitter.aclose()
        except NodeHeldError as held:
            # the node rests in the held representation (pending + the deadline
            # + the signal row as truth) — no terminal, no ledger failure; the
            # resume re-executes the body from the top. The runner's tick
            # reports it ran. The buffer's final flush already ran (bounded,
            # best-effort — the hold is not a terminal; the progress survives).
            logger.info(
                "node.held",
                run_id=str(flow_id),
                node=row["step_key"],
                hold_id=held.hold_id,
                signals=list(held.signal_names),
            )
            record_step_held(trace.get_current_span(), held.hold_id, held.signal_names)
            return "held"
        except HoldMintFencedError as fenced:
            # the fresh mint's park matched nothing: this execution's lease
            # lapsed and a successor owns the row, or a resume/cancel moved it
            # first. Nothing was written (the mint's transaction rolled back),
            # so this execution unwinds as fenced — the same label the
            # deferral route's claim fence uses: no consumed outcome, no
            # ladder attempt, and the stale attempt's own ledger row is fenced
            # so it cannot outlive the claim it no longer holds.
            logger.info(
                "node.hold-mint-fenced",
                run_id=str(flow_id),
                node=row["step_key"],
                claim_epoch=fenced.claim_epoch,
            )
            if ledger_id is not None:
                async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                    await conn.execute(
                        self.wsql.ledger_fence_by_id,
                        ledger_id,
                        type(fenced).__name__,
                        ledger_claimed_at,
                    )
            return "fenced"
        except EmitBackpressure as exc:
            # Ordinary whole-page capacity is control flow, never an error
            # ladder — but only for the node kind that can resume from it. A
            # ``chain_source`` owns the durable logical attempt the refunded
            # park restores, so its replay keeps the ``call:1..attempt`` answer
            # window. Any other body re-claims at attempt 1 with no carrier
            # (the answers delivered at attempt >= 2 fall out of the window),
            # so its page emit or forged park is the deterministic authoring
            # refusal. The dedicated park commits before the one fresh recheck;
            # cancellation still uses the existing claim-fenced terminal door.
            # The direct catch must apply the same deterministic-first rule as
            # the generic embedded arm: an explicit deterministic __cause__ is
            # the authoring failure to record, not the backpressure wrapper.
            if is_deterministic_authoring_failure(exc):
                return await _route_deterministic_refusal(exc)
            if not is_chain_source:
                return await _route_deterministic_refusal(
                    EmitOutsideChainSourceError(row["step_key"], cause=exc)
                )
            return await self._defer_step(
                flow_id,
                row,
                attempt,
                ledger_id,
                exc,
                claim_epoch=claim_epoch,
                ledger_claimed_at=ledger_claimed_at,
            )
        except (Snooze, RetryAfter) as exc:
            # the body's typed control-flow signals re-schedule the node at the
            # delay — the attempt refunded (never burned: a deferral did not
            # execute), the budget-gated consuming face terminalised through
            # the wf terminal door, the run alive, no terminal, no decrement
            # (the join's accounting unchanged). The catch's placement is the
            # vanilla catch's own: around the body invocation, before the
            # ladder's body-failure catch — the signals are the body's control
            # flow, never a failure the ladder may classify. The buffer closed
            # first (the asymmetry's ordering law — the progress published
            # before the deferral survives it). the seat: this is the runner's
            # step-body seam (the step, the chain, the map's item children, the
            # route's arms — every body this tail invokes); the loop driver's
            # iteration bodies have their own boundary (the loop's body-failure
            # face, unchanged).
            record_step_deferred(trace.get_current_span(), exc)
            verdict = await self._defer_step(
                flow_id,
                row,
                attempt,
                ledger_id,
                exc,
                claim_epoch=claim_epoch,
                ledger_claimed_at=ledger_claimed_at,
            )
            if verdict == "laddered":
                # the body's real signal is in scope, the route is the terminal
                # (retried False).
                record_step_laddered(trace.get_current_span(), exc, retried=False)
            return verdict
        except _StartToCloseExceededError:
            # the marker is the machinery's own expiry (the enforcement raised
            # it — a body-raised TimeoutError propagates unchanged and takes
            # the generic catch below). The attempt burns — a
            # real execution, the retry per the contract, never a deferral (the
            # deadline-deferral's sibling; the vanilla's own race law mirrored:
            # a body converting the deadline's cancellation to a Snooze loses —
            # the clock's win is final). The cancel mark is fenced in-statement
            # (the vanilla mark_retry's own law: a phase-carrying row matches
            # no arm — the cancel wins).
            return await self._deadline_disposition(
                flow_id,
                row,
                attempt,
                node,
                claim_epoch=claim_epoch,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
            )
        except MachineryTimeoutError:
            # A machinery helper's checkout or statement expired while the body
            # was awaiting it (a substep's ledger claim, a wait's hold mint, a
            # spawn's slot, an emit page, a parent or state read). The
            # machinery's fault, not the author's: the ladder must not charge
            # the body for a saturated pool or a stalled database, so it escapes
            # this boundary to the claim tail's own classifier and reclaims (the
            # upgrade note's rule). The original TimeoutError rides the marker's
            # cause.
            raise
        except Exception as exc:  # Why: the ladder's boundary — any body failure routes through the retry classification.
            # Preserve TaskGroup leaves (BaseExceptionGroup) without walking
            # author-controlled __cause__ chains so an author exception that
            # catches and wraps a machinery expiry stays a body failure.
            machinery_timeout = find_embedded_exception(
                exc, (MachineryTimeoutError,), follow_cause=False
            )
            if machinery_timeout is not None:
                raise machinery_timeout from machinery_timeout.__cause__
            # THE EMBEDDED CONTROL SIGNAL: a grouped/wrapped
            # deterministic authoring failure keeps its N2 precedence (the
            # ladder's own classification below re-finds it), and otherwise
            # an `EmitBackpressure` leaf carried by an `ExceptionGroup` or
            # an explicit `__cause__` is the SAME control signal as the
            # direct catch above — the park door receives the ACTUAL leaf
            # object (its validated page/bound/outstanding facts), the
            # exact same close/park/post-commit path, never the generic
            # ladder's three-attempt burn of the identical page. Outside a
            # ``chain_source`` it is instead the same authoring refusal the
            # direct catch names. An exception with no such leaf follows the
            # old generic route.
            from taskq.workflows._emit import EmitBackpressure as _EmitBackpressure

            if not is_deterministic_authoring_failure(exc):
                embedded_bp = find_embedded_exception(exc, (_EmitBackpressure,))
                if embedded_bp is not None:
                    if not is_chain_source:
                        return await _route_deterministic_refusal(
                            EmitOutsideChainSourceError(row["step_key"], cause=exc)
                        )
                    return await self._defer_step(
                        flow_id,
                        row,
                        attempt,
                        ledger_id,
                        embedded_bp,
                        claim_epoch=claim_epoch,
                        ledger_claimed_at=ledger_claimed_at,
                    )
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
            # the scrubbed render + the ladder's route (retried / the
            # terminal). The current span is this attempt's step span (the
            # wrapper above).
            if route == "deferred":
                return "deferred"
            if route in ("cancelled", "fenced"):
                # A fenced attempt wrote no terminal: it is not a laddered
                # failure and must not emit the ladder's retried=False event
                # (the caller's label echoes the ledger row, which says fenced).
                return route
            record_step_laddered(trace.get_current_span(), exc, retried=route == "retried")
            return "laddered"

        from taskq.workflows._emit import MapIndexExhaustedError
        from taskq.workflows._types import MapIndexSchemaError

        try:
            # everything from here to the return is the machinery's own
            # statements (the finalize on either face, the receipt write, the
            # cache store) — the body boundary above already routed the body's
            # exceptions and closed the emitter, so any exception reaching this
            # boundary escaped the machinery. The classifier's law applies
            # symmetrically to both finalize faces: an infra fault (the storm's
            # ConnectionError class — :func:`is_infra_fault`) is the reclaim
            # class — the ledger records 'crashed' (never 'failed': the ladder
            # unburned, no failure record), the row re-pends (reclaim-eligible
            # — the cleared-fault re-drive completes the step, via the hit when
            # cached: the body still never runs), and the escape is preserved
            # (the re-raise — the driver's loop counts it).
            # Anything else re-raises unchanged (the loud escape).
            if exit_result is not None:
                assert exit_tag is not None  # set beside exit_result in the body boundary
                exit_final = await self._finalize_exit(
                    flow_id,
                    row,
                    attempt,
                    node,
                    exit_result,
                    exit_tag=exit_tag,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                )
                return _committed_success_label(exit_final)
            if chain_success is not None:
                chain, chain_outcome, chain_payload = chain_success
                try:
                    chain_final = await self._finalize_chain_step(
                        flow_id,
                        row,
                        attempt,
                        row["step_key"],
                        chain,
                        chain_outcome,
                        chain_payload,
                        claim_epoch=claim_epoch,
                        run_priority=run_priority,
                        ledger_id=ledger_id,
                        ledger_claimed_at=ledger_claimed_at,
                    )
                except (
                    FanInBoundExceededError,
                    MapIndexExhaustedError,
                    MapIndexSchemaError,
                    _EngineRouterNotTotal,
                ) as exc:
                    return await _route_deterministic_refusal(exc)
                return _committed_success_label(chain_final)
            if cache_hit is not None:
                # a fault escaping this finalize is the machinery's seat, never
                # the body's — the body never ran, and the identical fault on
                # the miss path (below) escapes through this exact tail (the
                # escape-point contract: the machinery boundary's classifier
                # reads WHERE the error escaped). The pre-fix seat routed the
                # hit's finalize fault through the body ladder: a transient
                # blip terminal-failed a max_attempts=1 step whose body never
                # ran (the live node failed, InterfaceError on the record, the
                # run killed UnabsorbedNodeFailure). One fault, one seat: the
                # infra class — the reclaim, the ladder unburned.
                try:
                    final = await self._finalize_success(
                        flow_id,
                        row,
                        attempt,
                        node,
                        cache_hit.envelope,
                        claim_epoch=claim_epoch,
                        run_priority=run_priority,
                        ledger_id=ledger_id,
                        ledger_claimed_at=ledger_claimed_at,
                    )
                except (
                    FanInBoundExceededError,
                    MapIndexExhaustedError,
                    MapIndexSchemaError,
                    _RouteForkMissingError,
                ) as exc:
                    return await _route_deterministic_refusal(exc)
                if final.applied and final.outcome == "succeeded":
                    await self._write_cache_receipt(
                        JobId(row["id"]), row["step_key"], flow_id, cache_hit
                    )
                    await emit_cache_hit(
                        self.pool,
                        self.wsql,
                        job_id=JobId(row["id"]),
                        step_key=row["step_key"],
                        map_index=row["map_index"],
                        attempt=attempt,
                        claim_epoch=claim_epoch,
                        address=cache_hit.address,
                        source_run_id=cache_hit.run_id,
                        stored_at=cache_hit.stored_at,
                        acquire_timeout=self._acquire_timeout,
                    )
                return _committed_success_label(final)
                # the map fork's build (and the fork's own validation,
            # insert_fork's door) runs inside _finalize_success — before this
            # wrapper, the fan-in/identity/schema refusals escaped the ladder's
            # boundary, the finalize tx rolled back, and the reclaim re-crashed
            # the node forever (the wedge the finding named).
            # FanInBoundExceededError, MapIndexExhaustedError and
            # MapIndexSchemaError are deterministic authoring failures: the
            # ladder's deterministic route terminal-fails them on the first
            # attempt, the error class on the record — the reclaim path heals
            # or fails named, never wedges. Unwrapped infra faults still escape
            # this catch to the outer claimed-tail machinery boundary.
            try:
                final = await self._finalize_success(
                    flow_id,
                    row,
                    attempt,
                    node,
                    result,
                    claim_epoch=claim_epoch,
                    prebuilt_route_fork=route_fork,
                    run_priority=run_priority,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                    collected=collected,
                )
            except (
                FanInBoundExceededError,
                MapIndexExhaustedError,
                MapIndexSchemaError,
                _RouteForkMissingError,
            ) as exc:
                return await _route_deterministic_refusal(exc)
                # the miss ran the body — the cache fill happens only on the
            # terminal that actually landed (a fenced write is a zombie's,
            # never a terminal-succeeded). The CAS inside the store keeps one
            # winner per address.
            if (
                final.applied
                and final.outcome == "succeeded"
                and cache_address is not None
                and result is not None
            ):
                await self._store_step_result(cache_address, result, flow_id, row["step_key"])
            return _committed_success_label(final)
        except Exception:  # Why: the outer claimed-tail boundary classifies every machinery escape, not only finalize failures.
            raise

    def _body_code_version(self, node_key: str, node: Any, body: Any) -> str | None:
        """The body's canonical hash — the pure computation the
        per-attempt RECORD (the entry claim's own jobs write) and the
        cross-run cache's ADDRESS both consume; ``None`` when the hash
        cannot read the body (a builtin, a partial, an unreadable
        source): the record's loss is logged, and an UNADDRESSABLE body
        caches NOTHING (the cache seam decides — a key that cannot be
        reproduced is the stale-truth hazard itself).

        The wrapper's unwrap: the
        ``@app.actor`` canonical path wires the ``WorkflowActor`` HANDLE
        into the node — a stamp that read the WRAPPER's identity would
        have ``getsource`` refuse the instance outright (every canonical
        node would record ``node.code-version-unstamped``, the
        deploy-drift record dead where the docs teach the path). The
        stamp reads the INNER function through
        :func:`taskq.workflows.api._hints.inner_fn` — the one-unwrap
        seam the validator's own walk shares.

        Memoized per FUNCTION OBJECT: a ``cache=True`` step asks for the
        same hash twice in one claim (the record and the address), and
        every later claim of the body asks again — the source read, the
        slice guard and the hash are the function's own facts. The loss
        is still logged per call: the reason rides the memo, the warning
        rides the claim."""
        from taskq.workflows.api._hints import inner_fn

        target = (
            body
            if body is not None
            else (getattr(node, "body", None) if node is not None else None)
        )
        if target is None:
            return None  # the join/gather kinds: the identity packer is the engine's own code
        target = inner_fn(target)
        record = _code_versions.get(target, lambda: _read_code_version(target))
        if record.unstamped is not None:
            logger.warning(
                "node.code-version-unstamped",
                node=node_key,
                error=record.unstamped,
            )
        return record.version

    def _redact_hook(self) -> Callable[[str], str] | None:
        """The workflow's own redact hook (the crash-window fix: nothing
        wired the workflow's hook into the hold surface): the hold
        context's chain-then-hook composition reads it from here.

        The COMPILED declaration is the source: the decorator stamps it on
        the graph, so a runner driving a compiled workflow directly (no
        registration door behind it) still redacts. The registry is the
        fallback for a graph registered by another process path, and a
        name registered nowhere yields ``None``. The built-in chain still
        runs when no custom hook resolves."""
        declared: Callable[[str], str] | None = getattr(self.compiled, "redact", None)
        if declared is not None:
            return declared
        from taskq.workflows.definitions import get_registry

        try:
            return get_registry().get(self.compiled.name).redact
        except KeyError:
            return None

    def _progress_schema(self, node_key: str, node: Any) -> type[BaseModel] | None:
        """The node's DECLARED progress payload schema:
        the node's own decl; a MAP CHILD (the fork-spawned ``<src>.item``
        keys — no decl of their own) inherits its SOURCE's declaration;
        a ROUTE child (the fork-spawned ``<src>.item:<type-tag>``)
        inherits the same way (the ``.item:`` segment is the derived
        namespace's marker)."""
        if node is not None and getattr(node, "progress_schema", None) is not None:
            return node.progress_schema
        if node_key.endswith(".item"):
            source = self.compiled.nodes.get(node_key[: -len(".item")])
            if source is not None and source.progress_schema is not None:
                return source.progress_schema
        if ".item:" in node_key:
            source = self.compiled.nodes.get(node_key.split(".item:", 1)[0])
            if source is not None and source.progress_schema is not None:
                return source.progress_schema
        return None

    def _resolve_body(self, node_key: str, node: Any) -> Any:
        """The body resolves from the REGISTERED DEFINITION when an
        entry exists, never from a per-call map (the double-dispatch
        guard). A compiled node with no registered entry uses its declared
        body for a direct compiled run. A node that declares no body (the
        join/gather kinds) returns ``None``: the runner's default IDENTITY
        packer (the join's result IS the decoded parents' list). The
        registry answers first: the fork-spawned keys (``<src>.item``, the
        outbox consumers) have no compiled NodeDecl; their bodies live in
        the definition only.

        A key in
        NEITHER the compiled graph nor the registered
        definition raises the TYPED :class:`VanishedNodeError` — the
        redeploy renamed/removed the node while this run was in flight,
        and no re-run can ever resolve it. The claimants of the wedge
        (``_run_node`` / :meth:`run_fleet_claimed_step`) route the typed
        error into the ladder's DETERMINISTIC terminal — the node
        terminal-fails with the class on the record, the root follows,
        never an eternal zombie."""
        from taskq.workflows.definitions import resolve_step_body

        try:
            return resolve_step_body(self.compiled.name, node_key)
        except KeyError:
            pass
        if node is None:
            raise VanishedNodeError(
                f"step {node_key!r} is not in workflow "
                f"{self.compiled.name!r}'s compiled graph nor in its "
                "registered definition — THE VANISHED-NODE REDEPLOY "
                "WEDGE: a redeploy renamed or removed this node while "
                "the run was in flight. Neither the registered definition "
                "nor this compiled graph carries the key, so a re-run cannot "
                "resolve it. The remedy is cancel-then-restart: "
                "cancel this run and restart the work on the new deploy "
                "under a fresh run key"
            )
        return node.body

    async def _parent_results(
        self, node_id: Any
    ) -> tuple[list[tuple[str, object]], dict[str, object]]:
        """The parents' decoded results (decoded once): the
        ORDERED list — edge order (uuid7 = wiring creation order), the
        default packer's input, map children DISTINCT (they share one
        step key) — and the step-key dict for the NAMED-arg lookup (a
        named arg can never reference a map child: it references the
        node that produced the list, or the map's join)."""
        async with machinery_region(
            self.pool, timeout=self._acquire_timeout, operation="parent results"
        ) as conn:
            rows = await conn.fetch(
                render_sql(PARENT_RESULTS_BY_KEY_SQL_TEMPLATE, self.schema), node_id
            )
            ordered: list[tuple[str, object]] = []
            for r in rows:
                key: str = r["step_key"]  # pyright: ignore[reportUnknownVariableType]  # Why: the asyncpg Record's members are Unknown; the statement's SELECT names the columns.
                ordered.append(
                    (
                        key,
                        await self._decode_with_detail(
                            conn,
                            key,
                            r["id"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                            r["result"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                            r["metadata"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                            r["result_expired"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                        ),
                    )
                )
        return ordered, dict(ordered)

    async def _decode_with_detail(
        self,
        conn: ConnLike,
        step_key: str,
        node_id: Any,
        raw: object,
        metadata: object,
        result_expired: bool = False,
    ) -> object:
        """the BOUNDED COLLECT'S DETAIL RE-READ (the read-side
        reconciliation): the ONE shared implementation lives in
        :func:`taskq.workflows.api._runner_codec.decode_result_with_detail`
        (the same contract ``ChildHandle._ok_result`` reads with, so the
        runner and the runner-less join reader cannot drift). This seat
        supplies what only the runner has: the schema and the compiled
        graph's node-kind fallback for rows created before the durable
        ``wf_node_kind`` stamp existed. Non-truncated rows decode directly
        (the common case pays one marker check)."""
        return await decode_result_with_detail(
            conn,
            self.schema,
            node_id=node_id,
            raw=raw,
            metadata=metadata,
            step_key=step_key,
            result_expired=result_expired,
            resolve_node_kind=self._compiled_node_kind,
        )

    def _compiled_node_kind(self, step_key: str) -> str | None:
        """The compiled graph's node kind — the pre-stamp fallback for a
        gather row created before ``wf_node_kind`` existed (``None`` for
        the fork-spawned keys, which have no compiled decl of their own)."""
        node = self.compiled.nodes.get(step_key)
        return None if node is None else cast("str", node.kind)

    def _resolve_args(
        self,
        node: Any,
        body: Any,
        parent_results: dict[str, object],
        payload: dict[str, object],
        *,
        node_key: str | None = None,
    ) -> tuple[object, ...]:
        """Argument order is signature order. A promise
        position resolves to its parent's decoded result; a data position
        to the value RE-VALIDATED into its declared model (the typed
        boundary: the body sees the TYPE it declared, never a raw dict —
        the payload codec hook). The map child's item key is the fork's
        single-arg form."""
        if ITEM_KEY in payload:
            item_raw: object = payload[ITEM_KEY]  # pyright: ignore[reportUnknownVariableType] — the Any-contract walk; the fork wrote the shape.
            return (self._coerce(item_raw, node, body, 0),)
        if node_key is not None and node_key in self._terminal_effects:
            # The outbox JSON is validated into the declared effect input at the
            # actual body boundary, not passed as an untyped callback dict. The
            # declaration's kind names the event model: a per-node exhaustion
            # hook receives the failed node's record, the run-level hook the
            # run's own terminal verdict.
            registered = self._terminal_effects[node_key]
            if registered.kind == "run_terminal":
                from taskq.workflows._policy import RunTerminalEvent

                return (RunTerminalEvent.model_validate(payload),)
            from taskq.workflows._policy import ExhaustionEvent

            return (ExhaustionEvent.model_validate(payload),)
        if node is None:
            # The outbox consumer with no compiled NodeDecl (the
            # escalation step): its declared
            # payload rides the row as data args (the bindings'
            # ``wf_args``), the body's own contract with the enqueue's
            # context. No parents exist for such a consumer — the
            # parent-results walk has nothing to say.
            wf_args_raw: object = payload.get(WF_ARGS_KEY, [])
            if wf_args_raw:
                return tuple(cast(list[object], wf_args_raw))
            return tuple(parent_results.values())
        if not node.args:
            return tuple(parent_results.values())
        wf_args_raw: object = payload.get(WF_ARGS_KEY, [])
        wf_args = cast(list[object], wf_args_raw)  # the seed wrote the list
        data_iter = iter(wf_args)
        parts: list[object] = []
        for position, (kind, value) in enumerate(node.args):
            if kind == "p":
                parent_result = parent_results.get(value)
                assert parent_result is not None, (
                    f"the parent {value!r} has no result yet — the arg "
                    "resolution ran before the edge's terminal (a dispatch bug)"
                )
                parts.append(self._coerce(parent_result, node, body, position))
            else:
                parts.append(self._coerce(next_data(data_iter), node, body, position))
        return tuple(parts)

    def _coerce(self, raw: object, node: Any, body: Any, position: int) -> object:
        """The payload codec hook: the body's declared param annotation
        re-validates the jsonb round-trip's value (the decode once, typed
        end to end). The walk lives in the CODEC module
        (``_runner_codec.coerce_arg`` — bare models fast-path, lists/
        unions/generics walk the TypeAdapter)."""
        if body is None:
            return raw
        from taskq.workflows.api._hints import body_hints
        from taskq.workflows.api._runner_codec import coerce_arg

        hints = body_hints(body)
        params = [v for k, v in hints.items() if k not in ("return", "ctx")]
        if position >= len(params):
            return raw
        param = params[position]
        return coerce_arg(raw, param=param)

    async def cancel_workflow(
        self,
        flow_id: JobId,
        *,
        reason: str | None = None,
        principal: Any = None,
    ) -> int:
        """The cancel: one transaction per run — the flow
        flip is the linearization point; every non-terminal node + held
        signal resolves in the same snapshot; running children take the
        existing two-phase cooperative cancel; terminal rows untouched;
        IDEMPOTENT (cancel twice = one cancel — a terminal root updates
        nothing). Auditability: "who cancelled this" is a ROW, not a
        log line.

        the CASCADE IS the ROWS' own (the same walk
        the id-addressed verb carries): the worklist walk, never Python
        recursion (a 1200-deep cascade cancels clean), and the children
        are read from the ROWS' crash-safe ``parent_flow_id`` direction
        first (the receipts the accelerator, the rows the law — the
        crash between create and receipt-write no longer orphans a
        child from the cascade)."""
        from taskq.workflows.api._runner_exit import cancel_cascade

        return await cancel_cascade(
            self.pool,
            schema=self.schema,
            flow_id=flow_id,
            reason=reason,
            principal=principal,
            acquire_timeout=self._acquire_timeout,
        )

    async def _finalize_success(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        result: dict[str, object] | None,
        *,
        claim_epoch: int = 0,
        prebuilt_route_fork: ForkSpec | None = None,
        # Required (no default): the fork build below resolves the run's
        # per-call override as the law's first level, and an omission at a
        # ``FlowRunner``-typed call site would bind ``None`` silently — the
        # dropped-priority defect this surface repairs. Every production
        # caller passes it.
        run_priority: int | None,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
        collected: list[object] | None = None,
        loop_outcome: Literal["refine", "done"] | None = None,
        loop_iteration: int | None = None,
    ) -> FinalizeResult:
        """The success finalize (the fenced terminal + the ledger row +
        the fork): the FinalizeResult is RETURNED now — the
        cross-run cache's SUCCESS-only store and the hit path's receipt
        merge both key on ``applied`` (a fenced write is a zombie's,
        never a terminal-succeeded). ``run_priority`` threads the RUN's
        per-call override into the fork build (the priority surface —
        the map's children resolve it as the law's first level).
        ``collected`` is the body-less join's full pack, which the map
        fork reads in place of the capped envelope."""
        fork: ForkSpec | None = None
        if node is not None and node.map_item is not None:
            # the fork covers every item the join packed, never the capped row's prefix
            fork_source: dict[str, object] | None = (
                {"value": collected} if collected is not None else result
            )
            from taskq.constants import SMALLINT_MAX
            from taskq.workflows._types import MAP_INDEX_CEILING, resolve_map_index_domain

            map_ceiling = MAP_INDEX_CEILING
            raw_items = fork_source.get("value") if fork_source is not None else None
            if _list_width(raw_items) > SMALLINT_MAX + 1:
                # Only a map past the legacy 16-bit window pays for the all-five
                # schema read; ordinary maps read nothing. A widened schema
                # activates the bigint identity without a worker restart.
                async with self.pool.acquire(timeout=self._acquire_timeout) as probe_conn:
                    map_ceiling = await resolve_map_index_domain(probe_conn, self.schema)
            try:
                fork = self._map_fork(
                    row, node, fork_source, run_priority=run_priority, map_index_ceiling=map_ceiling
                )
            except TimeoutError as exc:
                # The fork runs after the body boundary, but its keyed payload
                # validation and encoding still invoke author code. No database
                # statement runs in _map_fork, so this is never a machinery wait.
                from taskq.workflows.api._graph import WorkflowBuildError

                raise WorkflowBuildError(
                    f"map fork {row['step_key']!r} could not process the author's "
                    "payload: the author's validator or serializer raised TimeoutError"
                ) from exc
        elif node is not None and node.map_arms is not None:
            # the typed route's fork — built at the body path from
            # the live elements (the arm dispatch reads the element's
            # runtime type; the encoded envelope's dicts cannot).
            if prebuilt_route_fork is None:
                # Fail closed: _route_fork returns a ForkSpec or raises, and
                # the two authoring shapes that could skip it are refused at
                # build (cache=True by E17 and the wiring verb; skip= by the
                # wiring verb), so this branch is unreachable on valid paths.
                # A map_arms node finalized succeeded with fork=None would
                # silently skip the join and wedge the flow — never commit
                # that. The private class routes the refusal through the
                # deterministic ladder, so the day a fence is wrong the
                # operator gets a named failed row, not a silent `running` one.
                raise _RouteForkMissingError(
                    "a route source finalized succeeded without its route fork "
                    f"(the join never spawns, the flow wedges): {row['step_key']!r}"
                )
            fork = prebuilt_route_fork
        route_meta: dict[str, object] | None = None
        if node is not None and node.map_arms is not None and fork is not None:
            source_key = str(row["step_key"])
            chosen_keys = {child.step_key for child in fork.children}
            declared_arms = tuple(str(tag) for tag in cast("dict[str, object]", node.map_arms))
            chosen_arms = [
                (tag, route_child_key(source_key, tag))
                for tag in declared_arms
                if route_child_key(source_key, tag) in chosen_keys
            ]
            route_meta = route_metadata(chosen_arms, declared_arms)
        loop_patch = (
            loop_outcome_metadata(loop_outcome, loop_iteration)
            if loop_outcome is not None and loop_iteration is not None
            else None
        )
        transition_metadata: dict[str, object] = {}
        if route_meta is not None:
            transition_metadata["wf_route"] = route_meta
        if loop_patch is not None:
            transition_metadata["wf_loop_outcome"] = loop_patch
        final = await finalize_node(
            self.pool,
            self.wsql,
            flow_id=flow_id,
            job_id=JobId(row["id"]),
            step_key=row["step_key"],
            worker_id=self._worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            outcome="succeeded",
            result=result,
            metadata=transition_metadata or None,
            fork=fork,
            map_index=row["map_index"],
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            emit_capacity=self._emit_capacity,
            acquire_timeout=self._acquire_timeout,
        )
        await self._drain_created_intent(flow_id, final.intent_created)
        # the finalize seam's additive write, after the two-tx finalize
        # returned (the projection is never inside the finalize's transactions
        # — the zero-finalize-changes probe pins the terminal-mark statement's
        # blindness to the progress substrate). The ledger owns the state; the
        # projection only publishes it to the stream.
        if final.applied and final.outcome == "succeeded":
            # the fork's children and the fired joins are rows the finalize
            # materialized atomically with this terminal mark — the current
            # span is the finalizing step's own.
            if fork is not None:
                record_step_forked(trace.get_current_span(), len(fork.children))
            if final.fired:
                record_step_join_fired(
                    trace.get_current_span(), [fired.step_key for fired in final.fired]
                )
                # a bounded collect's envelope unwraps at the consumer's typed
            # boundary (decode_result's key-set door), so the ``__truncated__``
            # count surfaces here — the join row's metadata — for the reads
            # that decide, never swallowed by the unwrap. The hit path's cached
            # envelope (byte-equal to the producing run's) carries the same
            # face.
            if result is not None and "__truncated__" in result:
                await self._write_collect_receipt(
                    JobId(row["id"]),
                    row["step_key"],
                    flow_id,
                    int(result["__truncated__"]),  # pyright: ignore[reportAny,reportArgumentType]  # Why: the envelope's own marker (the bounded collect's write) — the int is the marker's contract.
                )
            await self._project_auto(
                flow_id,
                JobId(row["id"]),
                KIND_NODE_TERMINAL,
                {"outcome": "succeeded", "step_key": row["step_key"]},
            )
            if route_meta is not None:
                await emit_route_decisions(
                    self.pool,
                    self.wsql,
                    job_id=JobId(row["id"]),
                    step_key=row["step_key"],
                    map_index=row["map_index"],
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    route=route_meta,
                    acquire_timeout=self._acquire_timeout,
                )
            if loop_outcome is not None and loop_iteration is not None:
                await emit_loop_completed(
                    self.pool,
                    self.wsql,
                    job_id=JobId(row["id"]),
                    step_key=row["step_key"],
                    map_index=row["map_index"],
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    iteration=loop_iteration,
                    outcome=loop_outcome,
                    acquire_timeout=self._acquire_timeout,
                )
        elif final.applied:
            # A body that returned after the run was cancelled committed the
            # cancelled verdict, not its requested success. Project that same
            # verdict; none of the success-only cache/fork bookkeeping above
            # is allowed to follow it.
            await self._project_auto(
                flow_id,
                JobId(row["id"]),
                KIND_NODE_TERMINAL,
                {
                    "outcome": final.outcome,
                    "step_key": row["step_key"],
                    "error_class": final.error_class,
                },
            )
        return final

    async def _store_step_result(
        self, address: str, result: dict[str, object], flow_id: JobId, node_key: str
    ) -> None:
        """The terminal-succeeded body's
        result fills the cache — the CAS inside keeps one winner per
        address (a fresh winner never loses its row; an expired corpse
        is re-filled). Best-effort (the projection's asymmetry): a lost
        store is a logged freshness loss (the next run re-executes —
        the cache's miss face is always safe), never a node failure."""
        from taskq.workflows._cache import STEP_CACHE_TTL_DEFAULT_S, store_step_cache

        node = self.compiled.nodes.get(node_key)
        ttl = (
            float(node.cache_ttl)
            if node is not None and node.cache_ttl is not None
            else STEP_CACHE_TTL_DEFAULT_S
        )
        try:
            winner = await store_step_cache(
                self.pool,
                self.wsql,
                address=address,
                envelope=result,
                run_id=flow_id,
                ttl_s=ttl,
                acquire_timeout=self._acquire_timeout,
            )
        except Exception as exc:  # Why: the asymmetry — a lost store degrades to the miss face, never a node failure.
            logger.warning(
                "step-cache-store-lost",
                run_id=str(flow_id),
                node=node_key,
                error=str(exc)[:200],
            )
            return
        if not winner:
            logger.debug(
                "step-cache-cas-lost",
                run_id=str(flow_id),
                node=node_key,
                detail="a fresher winner holds the address (the CAS's loser)",
            )

    async def _write_cache_receipt(
        self, job_id: JobId, node_key: str, flow_id: JobId, hit: CachedStep
    ) -> None:
        """The hit run's node row carries the
        provenance (the address + the producing run's id + the store
        instant) in its metadata. Best-effort (the projection's
        asymmetry — a lost receipt is a logged freshness loss, never a
        node failure; the LEDGER owns the state)."""
        from taskq.workflows._cache import cache_receipt_metadata, merge_cache_receipt

        try:
            await merge_cache_receipt(
                self.pool,
                self.wsql,
                job_id=job_id,
                receipt=cache_receipt_metadata(
                    address=hit.address,
                    run_id=hit.run_id,
                    stored_at=hit.stored_at,
                ),
                acquire_timeout=self._acquire_timeout,
            )
        except (
            Exception
        ) as exc:  # Why: the asymmetry — a lost receipt degrades the audit, never correctness.
            logger.warning(
                "step-cache-receipt-lost",
                run_id=str(flow_id),
                node=node_key,
                error=str(exc)[:200],
            )

    async def _write_collect_receipt(
        self, job_id: JobId, node_key: str, flow_id: JobId, truncated: int
    ) -> None:
        """the TRUNCATION'S RECEIPT (the read-side
        reconciliation): the bounded collect's ``__truncated__`` count
        rides the join row's METADATA (``wf_collect_truncated`` — the
        wf_cache_hit receipt's own shape), because the decode's
        key-set door hands the consumer the declared ``list[...]`` and
        can never hand it the markers too. The raw row keeps the
        markers (the detail_home pointer included); the receipt is the
        READ face's own copy. Best-effort (the projection's asymmetry —
        a lost receipt is a logged freshness loss, never a node
        failure; the LEDGER owns the state)."""
        try:
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                # S608: the schema identifier is the settings boundary
                # the runner validated at build; the values are $-bound.
                await conn.execute(
                    render_sql(COLLECT_TRUNCATION_RECEIPT_SQL, self.schema),
                    job_id,
                    dumps_jsonb_str({"wf_collect_truncated": {"count": truncated}}),
                )
        except (
            Exception
        ) as exc:  # Why: the asymmetry — a lost receipt degrades the audit, never correctness.
            logger.warning(
                "collect-truncation-receipt-lost",
                run_id=str(flow_id),
                node=node_key,
                truncated=truncated,
                error=str(exc)[:200],
            )

    async def _project_auto(
        self, flow_id: JobId, node_id: JobId, kind: str, payload: dict[str, Any]
    ) -> None:
        """One auto-class projection, best-effort: a lost
        projection is a FRESHNESS loss — counted and warned, never raised
        into the node's path."""
        try:
            await project_auto_event(
                self.pool,
                self.wsql,
                flow_id=flow_id,
                node_id=node_id,
                kind=kind,
                payload=payload,
                acquire_timeout=self._acquire_timeout,
            )
        except (
            Exception
        ) as exc:  # Why: the asymmetry — the projection degrades first, never correctness.
            logger.warning(
                "progress-projection-lost",
                kind="progress-projection-lost",
                run_id=str(flow_id),
                node=str(node_id),
                projection=kind,
                error=str(exc)[:200],
            )

    @staticmethod
    def _source_row_reservations(row: dict[str, Any], *, what: str) -> tuple[str, ...]:
        """The claimed source row's ALREADY-RESOLVED reservation names
        (its own metadata's stamp — the static insert resolved them from
        the run's input and the declared args, keyed refs included): the
        fork's children ride them verbatim (the run's own cohort, never
        a per-item re-derivation). A row that carries no stamp (the
        undeclared face) contributes nothing."""
        raw: object = row.get("metadata")
        meta: object = _json_loads(raw) if isinstance(raw, str) else raw
        if not isinstance(meta, dict):
            return ()
        names: object = meta.get("reservations")  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType,reportAny]  # Why: the Any-contract walk — the jsonb round-trip's dict is Unknown by construction; the isinstance guards below assert the shape.
        if not isinstance(names, list):
            return ()
        return tuple(str(n) for n in names if isinstance(n, str))  # pyright: ignore[reportUnknownVariableType]  # Why: the same walk — the list's members are Unknown; the isinstance is the boundary.

    def _map_fork(
        self,
        row: dict[str, Any],
        node: Any,
        result: dict[str, object] | None,
        *,
        run_priority: int | None = None,
        map_index_ceiling: int | None = None,
    ) -> ForkSpec:
        """The map source's finalize fork: N children (the item body,
        one per list element — fresh jobs, per-item ledger identity) +
        the join whose consumers are the wiring's downstream nodes (the
        outbox carries the consumer bindings — the cascade
        fix), except a nested map's join, which its own fork writes.
        A body return that is not a list forks ZERO children (the
        map over nothing — the join fires empty, the collect states it).
        The typed route's sibling (``_route_fork``) refuses that shape
        instead: its arm set is a TOTALITY CONTRACT over the source's
        declared union members, so a non-list return is a shape the
        declared contract cannot express — there is no honest zero-child
        fork of a typed dispatch that promises one child per element of a
        declared sum. The plain map derives its children from whatever the
        body produced, and "no items" is a well-defined corpus with a
        well-defined empty join, so ``[]`` is the honest answer there.

        ``run_priority`` is the RUN's per-call override (the wf-priority
        fix): the children and the join land at the RESOLVED priority —
        the override > the source node's declaration > the column
        default (the children share the source's cohort, so the source's
        resolution is theirs). A map body wired as an ``@app.actor``
        HANDLE adds ITS declared priority as the CHILDREN'S actor level
        (never folded into the source node); the
        join stays the source's resolution."""
        from taskq.workflows._emit import MapIndexExhaustedError
        from taskq.workflows._types import MAP_INDEX_CEILING, ConsumerBinding

        ceiling = MAP_INDEX_CEILING if map_index_ceiling is None else map_index_ceiling
        raw_items = result.get("value") if result is not None else None
        items: list[object] = (
            list(raw_items) if isinstance(raw_items, list) else []  # pyright: ignore[reportUnknownArgumentType]  # Why: the Any-contract walk — the envelope's value is the body's own return, jsonb-round-tripped.
        )
        # the map children's ledger identity rides map_index — a map over more
        # than ceiling+1 items would mint an identity past the resolved
        # five-carrier domain (the whole fork rolled back by the raw bind). The
        # named refusal, before the tx: the record's identity cannot grow past
        # the schema's own domain.
        if len(items) > ceiling + 1:
            raise MapIndexExhaustedError(
                f"the map source {row['step_key']!r} returned "
                f"{len(items)} items — record #{ceiling + 1} is "
                f"past the map_index identity ceiling "
                f"({ceiling}); the fork refuses BEFORE the "
                "finalize tx (split the source's page)"
            )
        join_key = f"{row['step_key']}.join"
        # the map's children share the source's cohort — the source's
        # resolution is theirs (per-call override > the source node's
        # declaration > the column default). the map body handle's own LEVEL
        # (the never-a-silent-drop law, the capacity terms' own passthrough
        # shape): a map body wired as an ``@app.actor(priority=…)`` handle
        # carries its declaration as the children's actor level — read here, at
        # the fork, never folded into the source node (the source's row and the
        # join are the source's own cohort; the handle's value would
        # cross-contaminate them).
        from taskq.workflows.api._app import (
            WorkflowActor,  # the cycle-break (inner_fn's own pattern)
        )

        map_body_priority = (
            node.map_item.priority if isinstance(node.map_item, WorkflowActor) else None
        )
        child_priority = _resolve_priority(run_priority, map_body_priority, node.priority)
        # the JOIN'S LEVEL = the source's resolution (the map body
        # handle's declaration governs the children only — the join stays
        # the source's own).
        source_priority = _resolve_priority(run_priority, node.priority)
        # the children share the source's cohort — the map body handle's
        # deadline is the children's actor level (read here, at the fork, never
        # folded into the source node), then the source node's declaration; the
        # JOIN stays the source's own resolution.
        map_body_start_to_close = (
            node.map_item.start_to_close if isinstance(node.map_item, WorkflowActor) else None
        )
        child_start_to_close = _first_declared(map_body_start_to_close, node.start_to_close)
        source_start_to_close = node.start_to_close
        bindings = tuple(
            ConsumerBinding(
                step_key=downstream,
                actor=self.compiled.nodes[downstream].actor,
                queue=self.compiled.nodes[downstream].queue,
                payload={},
                # the fork writes the join→consumer edge with it — the
                # failed-parent propagation reads the policy off the ledger
                # when the JOIN terminal-fails.
                failure_policy=self.compiled.nodes[downstream].on_failure,
                # the downstream node's own resolution rides the binding (the
                # join row's metadata → the fire's outbox bindings → the
                # drain's consumer row's column).
                start_to_close=self.compiled.nodes[downstream].start_to_close,
                rate_limits=rate_limit_names(
                    self.compiled.nodes[downstream].rate_limits,
                    what=f"consumer {downstream!r}'s rate_limits",
                ),
                reservations=reservation_names(
                    self.compiled.nodes[downstream].reservations,
                    what=f"consumer {downstream!r}'s reservations",
                ),
                priority=self.compiled.nodes[downstream].priority,
                retry=_node_retry_spec(self.compiled.nodes[downstream]),
            )
            for downstream in sorted(self.compiled.nodes)
            if join_key in self.compiled.nodes[downstream].parents
            # a map on this join: its join is the nested fork's own row
            and not self.compiled.nodes[downstream].is_fork_spawned_join
        )
        return ForkSpec(
            children=tuple(
                ChildSpec(
                    step_key=f"{row['step_key']}.item",
                    actor=node.actor,
                    queue=node.map_queue,
                    payload={ITEM_KEY: encode_data_arg(item)},
                    map_index=i,
                    # the map's declared buckets' names on every child row —
                    # the claim path's read. A keyed ref resolves its concrete
                    # name per child from the child's own item payload (the
                    # fan-out is the keyed shape's home — each tenant's items
                    # stamp their own bucket name).
                    rate_limits=(
                        rate_limit_names(node.map_rate_limits, what="map_source's rate_limits")
                        + keyed_rate_limit_names(
                            node.map_rate_limits,
                            (item,),
                            what=f"map {row['step_key']!r}'s child {i}",
                        )
                    ),
                    # the map's children share the source node's cohort — the
                    # source row's already-resolved reservation names (its own
                    # metadata's stamp: the static insert resolved them from
                    # the run's input and the declared args, keyed refs
                    # included) ride the children's rows verbatim. never a
                    # per-item re-derivation: the reservation is the run's own
                    # cohort, not each item's bucket.
                    reservations=self._source_row_reservations(
                        row, what=f"map {row['step_key']!r}"
                    ),
                    # the source's resolution (above) rides every child row.
                    priority=child_priority,
                    # the source's resolution (above) rides every child row.
                    start_to_close=child_start_to_close,
                )
                for i, item in enumerate(items)
            ),
            join=JoinSpec(
                step_key=join_key,
                actor=node.actor,
                queue=node.map_queue,
                consumers=bindings,
                # the join row's metadata carries them — a nested fan-out over
                # this join reads the stamp and the depth-2 children inherit
                # the run's cap (depth-N, not depth-1).
                reservations=self._source_row_reservations(row, what=f"map {row['step_key']!r}"),
                failure_policy=node.map_on_failure,  # type: ignore[arg-type]  # Why: the policy vocabulary is the compile's own — validated by the engine's validators.
                # the map_source's child_driven= — past the bound the fire
                # counts its terminal children FROM the edge ledger (the choice
                # recorded on the joined node), never the counter cache.
                child_driven=node.map_child_driven,
            ),
            max_attempts=node.map_max_attempts,
            # the join is the source's own cohort — the map body handle's
            # declaration governs the children only.
            priority=source_priority,
            # the JOIN'S deadline = the source's resolution (the wf
            # start_to_close fix — the map body handle's declaration
            # governs the children only).
            start_to_close=source_start_to_close,
        )

    def _route_fork(
        self,
        row: dict[str, Any],
        node: Any,
        outcome_value: object,
        *,
        run_priority: int | None = None,
    ) -> ForkSpec:
        """the TYPED ROUTE'S FORK (the map fork's arm-dispatch
        sibling): the source's body returned the elements' LIST; each
        element's RUNTIME type tag picks its arm and the fork stamps the
        child's own derived step key (``<source>.item:<type-tag>`` — the
        row NAMES its arm), the arm's placement (the per-arm
        actor/queue), and the element's jsonb under the item key (the
        arm body's declared param type is the decode's target).

        The join's consumers are the wiring's downstream nodes (the outbox
        carries the consumer bindings — the cascade fix), EXCEPT a nested
        map's join, which its own fork writes: naming it here would
        put a binding for the nested join on the outer join's fire, and the
        drain would mint a second row for one step key. ``_map_fork``'s
        comprehension carries the same exclusion — change both or neither.

        Fail-closed totality (never silently skip): a body return
        that is NOT a list, or an element whose type has no arm, raises
        :class:`RouterNotTotal` before any row is written — the
        deterministic ladder terminal-fails the source on attempt 1 with
        ``error_class='RouterNotTotal'`` (the chain face's exact shape;
        nothing routes, the run fails). A source annotated
        ``-> list[...]`` returning ``None`` (the forgotten ``return``) or
        a bare model is an authoring defect, not an empty corpus.

        An EMPTY LIST is the empty-join precedent: the empty list IS the
        typed sum's honest value, so the fork fires its join with zero
        children — the join is born ``deps_pending=0``, fires
        immediately, and ``result() == []`` (the run terminal, SUCCESS
        truthful — a night with no documents chunked zero documents, and
        that is correct). The pre-fix ``None``-on-empty wedged the run
        (the join row never existed, the consumers' reserved deps never
        released — stuck ``running`` with zero error rows) or
        terminalized succeeded with the lying ``result() is None``.

        ``run_priority`` is the RUN's per-call override (the wf-priority
        fix): each ARM's children resolve the law's levels — the
        override > the ARM's own ``priority=`` (the down-override) > the
        arm body HANDLE's declaration (the actor level, read per arm
        and never folded into the source node) > the
        source node's declaration > the column default; the JOIN (the
        source's own cohort — the arm overrides never retouch it) lands
        at the SOURCE's resolution.

        An oversized route is NOT an identity refusal: ``validate_fork``'s
        join-count bound refuses more than ``SMALLINT_MAX`` children with
        ``FanInBoundExceededError`` at this call site — the body path, inside
        the execution ladder's try — so the exceed is the immediate named
        terminal, never the mid-finalize raise the reclaim re-crashed. The
        route fork therefore performs no catalog read on the body path."""
        from taskq.workflows._types import ConsumerBinding
        from taskq.workflows.chain import type_tag

        if not isinstance(outcome_value, list):
            # The type and remedy precede the unbounded step key: terminal
            # messages truncate at 500 chars, and the key must not erase them.
            raise _EngineRouterNotTotal(
                f"route source returned {type(outcome_value).__name__!r}; the route "
                "is a MAP face and requires the declared ``list[...]`` shape "
                "(``[]`` for an empty corpus). "
                f"Step {row['step_key']!r} lied about its return; NOTHING routes: "
                "the run fails loudly (the skip-silent shape is dead)."
            )
        items: list[object] = cast(
            "list[object]", outcome_value
        )  # Why: the isinstance narrowed the object-typed body return to list[Unknown] — the cast is the declared laundering (the element walk below re-narrows per element; the codec's own seam shape).
        # The routed arms share the map's fork identity, but a route's binding
        # limit is jobs.deps_pending's join counter, not the record identity:
        # validate_fork (called on this body path, below) refuses more than
        # SMALLINT_MAX children with FanInBoundExceededError. Reading the
        # identity domain here would put a DB statement inside the BODY failure
        # boundary, where a transport fault would be mis-recorded as a body
        # failure.
        # the JOIN's level — the arm overrides apply to the arm children, never
        # the join (the join is the source's own cohort, the placement fields'
        # law).
        source_priority = _resolve_priority(run_priority, node.priority)
        # an arm body wired as an ``@app.actor(priority=…)`` handle carries its
        # declaration as that arm's actor level — read per arm here, at the
        # fork, never folded into the source node (the other arms and the join
        # would cross-contaminate).
        from taskq.workflows.api._app import (
            WorkflowActor,  # the cycle-break (inner_fn's own pattern)
        )

        arms_typed = cast(
            "dict[str, Any]", node.map_arms or {}
        )  # Why: the compiled NodeDecl is Any-typed here — the cast names the arms' dict shape the walk reads.
        arm_handle_priorities: dict[str, int | None] = {
            arm_tag: arm.body.priority if isinstance(arm.body, WorkflowActor) else None
            for arm_tag, arm in arms_typed.items()
        }
        # an arm body wired as an ``@app.actor(start_to_close=…)`` handle
        # carries its declaration as that arm's actor level, read per arm here,
        # never folded into the source node.
        arm_handle_deadlines: dict[str, timedelta | None] = {
            arm_tag: arm.body.start_to_close if isinstance(arm.body, WorkflowActor) else None
            for arm_tag, arm in arms_typed.items()
        }
        join_key = f"{row['step_key']}.join"
        bindings = tuple(
            ConsumerBinding(
                step_key=downstream,
                actor=self.compiled.nodes[downstream].actor,
                queue=self.compiled.nodes[downstream].queue,
                payload={},
                # the fork writes the join→consumer edge with it — the
                # failed-parent propagation reads the policy off the ledger
                # when the JOIN terminal-fails.
                failure_policy=self.compiled.nodes[downstream].on_failure,
                # the downstream node's own resolution rides the binding (the
                # join row's metadata → the fire's outbox bindings → the
                # drain's consumer row's column).
                start_to_close=self.compiled.nodes[downstream].start_to_close,
                rate_limits=rate_limit_names(
                    self.compiled.nodes[downstream].rate_limits,
                    what=f"consumer {downstream!r}'s rate_limits",
                ),
                reservations=reservation_names(
                    self.compiled.nodes[downstream].reservations,
                    what=f"consumer {downstream!r}'s reservations",
                ),
                priority=self.compiled.nodes[downstream].priority,
                retry=_node_retry_spec(self.compiled.nodes[downstream]),
            )
            for downstream in sorted(self.compiled.nodes)
            if join_key in self.compiled.nodes[downstream].parents
            # a map on this join: its join is the nested fork's own row
            and not self.compiled.nodes[downstream].is_fork_spawned_join
        )
        children: list[ChildSpec] = []
        for i, element in enumerate(items):
            tag = type_tag(type(element))
            arm = node.map_arms.get(tag) if node.map_arms is not None else None
            if arm is None:
                # The dispatch tag and the remedy precede the unbounded step
                # key: terminal messages truncate at 500 chars, and the key must
                # not erase them. The tag — the arms' own key vocabulary — names
                # the class the arms did not match; a bare ``__name__`` is
                # indistinguishable from a declared member of the same name.
                raise _EngineRouterNotTotal(
                    f"element #{i} is {tag!r} — no route arm "
                    "for it (the route is total over the source's declared "
                    "union members): this is a defect, not a dead end — the body "
                    "lied about its union, or the union drifted from the "
                    "route. NOTHING routes: the run fails loudly (the "
                    f"skip-silent shape is dead). Step {row['step_key']!r}."
                )
            children.append(
                ChildSpec(
                    step_key=route_child_key(str(row["step_key"]), tag),
                    actor=arm.actor or node.actor,
                    queue=arm.queue or node.map_queue,
                    payload={ITEM_KEY: encode_data_arg(element)},
                    map_index=i,
                    # the arm's own buckets' names on its children's rows — and
                    # the bare arm (no own rate_limits, no actor override)
                    # inherits the source's rate_limits (the symmetrization:
                    # the reservations' own ride-the-cohort law, the same stamp
                    # the source's rows carry). An arm declaring its own keeps
                    # its own — never a silent merge. A keyed ref resolves its
                    # concrete name per child from the child's own element
                    # payload.
                    rate_limits=(
                        (
                            rate_limit_names(arm.rate_limits, what="route arm's rate_limits")
                            + keyed_rate_limit_names(
                                arm.rate_limits, (element,), what=f"route arm {tag!r}'s child {i}"
                            )
                        )
                        or (
                            ()
                            if (arm.actor is not None and arm.actor != node.actor)
                            else rate_limit_names(
                                tuple(node.rate_limits), what="the source node's rate_limits"
                            )
                            + keyed_rate_limit_names(
                                tuple(node.rate_limits),
                                (element,),
                                what=f"route arm {tag!r}'s child {i}",
                            )
                        )
                    ),
                    # the arm's own static declaration rides its rows; an arm
                    # declaring none keeps the source row's stamp (the arm
                    # rides the source's cohort — the already-resolved names
                    # the source row's metadata carries) and an arm overriding
                    # the actor stamps none (a different cohort — inheriting
                    # the source's cap onto it would be the silent lie; the
                    # wiring refused a capped body whose terms that override
                    # would drop). The keyed face never re-derives here: the
                    # run's cohort resolved once onto the source row (the arms'
                    # keyed declarations are refused at the wiring).
                    reservations=(
                        reservation_names(tuple(arm.reservations), what="route arm's reservations")
                        or (
                            ()
                            if (arm.actor is not None and arm.actor != node.actor)
                            else self._source_row_reservations(
                                row, what=f"route {row['step_key']!r}"
                            )
                        )
                    ),
                    # the arm's down-override — the override > the arm's own
                    # declaration > the arm body handle's declaration (the
                    # actor level) > the source node's declaration > the column
                    # default. ``None`` on a level means it declares nothing
                    # (the arm overrides down from the source, never up).
                    priority=_resolve_priority(
                        run_priority,
                        arm.priority,
                        arm_handle_priorities.get(tag),
                        node.priority,
                    ),
                    # the arm's own declaration > the arm body handle's
                    # declaration (the actor level — read per arm at the fork)
                    # > the source node's declaration. ``None`` on a level
                    # means it declares nothing (the arm overrides down from
                    # the source, never up).
                    start_to_close=_first_declared(
                        arm.start_to_close,
                        arm_handle_deadlines.get(tag),
                        node.start_to_close,
                    ),
                )
            )
        spec = ForkSpec(
            children=tuple(children),
            join=JoinSpec(
                step_key=join_key,
                actor=node.actor,
                queue=node.map_queue,
                consumers=bindings,
                # the join row's metadata carries them — a nested fan-out over
                # this join inherits the run's cap (depth-N, not depth-1).
                reservations=self._source_row_reservations(row, what=f"route {row['step_key']!r}"),
                failure_policy=node.map_on_failure,  # type: ignore[arg-type]  # Why: the policy vocabulary is the compile's own — validated by the engine's validators (the map fork's own declaration, the same seam).
                # F6 — the same face the map fork carries. the route's
                # child_driven= rides its join.
                child_driven=node.map_child_driven,
            ),
            max_attempts=node.map_max_attempts,
            # the JOIN'S priority = the source's resolution (the
            # wf-priority fix — the arm overrides never retouch it).
            priority=source_priority,
            # the JOIN'S deadline = the source's resolution (the wf
            # start_to_close fix — the arm overrides never retouch it).
            start_to_close=node.start_to_close,
        )
        # the fork validates here, at the body path — this call site sits
        # inside the execution ladder's try, so the fan-in bound's exceed is
        # the deterministic named refusal (FanInBoundExceededError → the
        # immediate named terminal), never the mid-finalize raise the reclaim
        # re-crashed forever.
        validate_fork(spec)
        return spec

    async def _finalize_skipped(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        node: Any,
        *,
        attempt: int,
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> FinalizeResult:
        """The v1 SKIP semantics: the node succeeds WITH the skip record
        (the envelope never lies about what ran); its ABSORBING joins
        (collect | maybe) receive the typed skip item — a skip is not an
        attempt (zero ledger rows for the skipped DOWNSTREAM nodes). The
        terminal keys the EXACT claim identity (the claim's own row id +
        instant) — never a four-expression fallback.

        *attempt* is the claim's own attempt, threaded from the claim tail
        that granted it. It is NEVER re-derived from *row*: the fleet door's
        read model carries no ``attempt`` key at all (the claim's CAS returned
        it), and the dev door's row is the pre-claim read — so a re-derivation
        was both a ``KeyError`` on one door and an off-by-one on the other."""
        skipped_final = await finalize_node(
            self.pool,
            self.wsql,
            flow_id=flow_id,
            job_id=JobId(row["id"]),
            step_key=row["step_key"],
            worker_id=self._worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            outcome="succeeded",
            result=dict(SKIPPED_RESULT),
            metadata={"wf_skip": skip_metadata("predicate", row["step_key"])},
            map_index=row["map_index"],
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            emit_capacity=self._emit_capacity,
            skip_fan_in=True,
            acquire_timeout=self._acquire_timeout,
        )
        await self._drain_created_intent(flow_id, skipped_final.intent_created)
        if skipped_final.applied:
            payload: dict[str, Any] = {
                "outcome": skipped_final.outcome,
                "step_key": row["step_key"],
            }
            if skipped_final.outcome == "succeeded":
                payload["skipped"] = True
            else:
                payload["error_class"] = skipped_final.error_class
            await self._project_auto(
                flow_id,
                JobId(row["id"]),
                KIND_NODE_TERMINAL,
                payload,
            )
            if skipped_final.outcome == "succeeded":
                await emit_step_skipped(
                    self.pool,
                    self.wsql,
                    job_id=JobId(row["id"]),
                    step_key=row["step_key"],
                    map_index=row["map_index"],
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    cause="predicate",
                    source=row["step_key"],
                    acquire_timeout=self._acquire_timeout,
                )
        return skipped_final

    # ── reads ────────────────────────────────────────────────────────

    async def result(self, flow_id: JobId) -> object:
        """The flow's answer: the terminal node's result,
        DECODED — never a raw jsonb string. ``None`` before the terminal
        node finalizes.

        the VERDICT'S SOURCE IS the RUN'S STATUS, not the terminal
        node's row: the terminal row supplies the payload only. A run
        whose terminal step succeeded while a sibling branch failed or
        was cancelled is a FAILED/CANCELLED run — the read raises the
        typed verdict, never a plausible result. the FAILURE and CANCEL
        FACES: a FAILED run's read raises the typed
        :class:`WorkflowRunError` carrying the failing node row's error
        class + message; a CANCELLED run's read raises the typed
        :class:`WorkflowRunCancelledError` (the same family) carrying
        the terminal status and the cancel reason — the run's first
        question (WHAT ended it, and why) answered AT the read face."""
        terminal = self.compiled.terminal
        if terminal is None:
            raise WorkflowRunError(
                f"workflow {self.compiled.name!r} names no terminal — "
                "wire one (wf.build(p)) to read a result"
            )

        async def _verdict_of(run_status: str) -> WorkflowRunError | None:
            if run_status == "cancelled":
                return await self._cancellation_verdict(flow_id)
            if run_status == "failed":
                return await self._failure_verdict(flow_id)
            return None

        async def _read_state() -> asyncpg.Record | None:
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                return await conn.fetchrow(
                    render_sql(TERMINAL_RESULT_SQL_TEMPLATE, self.schema), terminal, flow_id
                )

        state = await _read_state()
        run_status = state["run_status"] if state is not None else "missing"

        async def _decode(state_row: asyncpg.Record) -> object:
            # a truncating JOIN as the terminal node reads the full collect off
            # the children's rows — the decoded answer is the declared shape,
            # never the bounded summary's envelope. The row's OWN expiry flag
            # rides in: a swept terminal result is a definite "no durable
            # value", refused rather than answered as the None that means
            # "not terminal yet".
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                return await self._decode_with_detail(
                    conn,
                    str(state_row["node_key"]),  # pyright: ignore[reportUnknownArgumentType,reportAny]  # Why: the Record walk's boundary.
                    state_row["node_id"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                    state_row["node_result"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                    state_row["node_metadata"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                    bool(state_row["result_expired"]),  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                )

        if run_status == "succeeded" and state is not None and state["node_status"] == "succeeded":
            return await _decode(state)
            # the verdict comes from the run's own status (failed/cancelled raise
        # their verdicts); a run the snapshot still calls live gets the bounded
        # re-read — the flip that committed during the read shows there and
        # raises its verdict; a run genuinely still working (held, queued)
        # keeps the honest None.
        verdict = await _verdict_of(run_status)
        if verdict is not None:
            raise verdict
        status = await self._flow_status(flow_id)
        if status == "cancelled":
            raise await self._cancellation_verdict(flow_id)
        if status == "failed":
            raise await self._failure_verdict(flow_id)
        state2 = await _read_state()
        run_status2 = state2["run_status"] if state2 is not None else "missing"
        verdict2 = await _verdict_of(run_status2)
        if verdict2 is not None:
            raise verdict2
        if (
            run_status2 == "succeeded"
            and state2 is not None
            and state2["node_status"] == "succeeded"
        ):
            return await _decode(state2)
        return None

    async def _cancellation_verdict(self, flow_id: JobId) -> WorkflowRunCancelledError:
        """The cancelled run's typed verdict: the root row's stamped
        cancel reason (the cancel verb's own record — the audit row is
        the operator's trail; THIS is the row truth the read face
        answers from)."""
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            row = await conn.fetchrow(render_sql(FLOW_CANCELLED_SQL_TEMPLATE, self.schema), flow_id)
        if row is None:
            return WorkflowRunCancelledError(flow_id, None)
        return WorkflowRunCancelledError(flow_id, row["error_message"])

    async def _failure_verdict(self, flow_id: JobId) -> WorkflowRunError:
        """The failed run's typed verdict (the error the read raises):
        the newest terminal-FAILED node row's class + message — the
        rows are the truth, the propagation verdict on the root
        (``UnabsorbedNodeFailure``) is the CASCADE's face, never the
        body's own failure."""
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            row = await conn.fetchrow(render_sql(FLOW_FAILURE_SQL_TEMPLATE, self.schema), flow_id)
        if row is None:
            return WorkflowRunError(
                f"workflow run {flow_id} FAILED — no failing node row "
                "found (the root carries the verdict; inspect the run's "
                "rows: taskq flows status "
                f"{flow_id})"
            )
        return WorkflowRunError(
            f"workflow run {flow_id} FAILED — node {row['step_key']!r} "
            f"terminal-failed: [{row['error_class']}] "
            f"{row['error_message'] or '(no message)'} — the result face "
            "is the failure's face: inspect the run's rows (taskq flows "
            f"status {flow_id})"
        )

    async def _flow_status(self, flow_id: JobId) -> str:
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            status = await conn.fetchval(render_sql(FLOW_STATUS_SQL_TEMPLATE, self.schema), flow_id)
        return status or "missing"

    async def _flow_input(self, flow_id: JobId) -> object:
        async with machinery_region(
            self.pool, timeout=self._acquire_timeout, operation="flow input read"
        ) as conn:
            raw = await conn.fetchval(render_sql(FLOW_PAYLOAD_SQL_TEMPLATE, self.schema), flow_id)
        return decode_flow_input(raw)

    async def _flow_state(self, flow_id: JobId) -> dict[str, object]:
        """The dispatch-time predicate's view: the input + the
        completed results so far — the state a sibling-reading guard
        needs.

        Each succeeded row decodes through THE one detail re-read
        (:meth:`_decode_with_detail`) while this connection is held — a
        truncated ``map_join`` / ``gather`` entry is the FULL collect, the
        same value the step body on that node receives, so a ``skip=``
        predicate never decides against a 64 KiB prefix. An entry whose
        own result the retention sweep nulled, or a truncated entry whose
        parent detail rows are gone, raises
        :class:`WorkflowResultDetailUnavailableError` (the caller at the
        ``skip=`` gate routes it to the ladder as a deterministic
        refusal). The input read is taken after the connection is
        released, so only one connection is ever held."""
        async with machinery_region(
            self.pool, timeout=self._acquire_timeout, operation="flow state read"
        ) as conn:
            rows = await conn.fetch(
                render_sql(SUCCEEDED_RESULTS_SQL_TEMPLATE, self.schema), flow_id
            )
            results: dict[str, object] = {}
            for r in rows:
                key = str(r["step_key"])  # pyright: ignore[reportUnknownArgumentType]  # Why: the asyncpg Record's members are Unknown; the statement's SELECT names the columns.
                results[key] = await self._decode_with_detail(
                    conn,
                    key,
                    r["id"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                    r["result"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                    r["metadata"],  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                    bool(r["result_expired"]),  # pyright: ignore[reportUnknownArgumentType]  # Why: same walk.
                )
        return {"input": await self._flow_input(flow_id), "results": results}

    async def _any_held(self, flow_id: JobId) -> bool:
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            count = await conn.fetchval(render_sql(HELD_COUNT_SQL_TEMPLATE, self.schema), flow_id)
        return bool(count)

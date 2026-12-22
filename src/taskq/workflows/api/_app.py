"""The flow API's app surface: ``WorkflowApp`` — the authoring
entry — ``@app.actor`` / ``@app.workflow``, and the compiled workflow.

``@app.actor`` is a different decorator from ``taskq.actor``: it wraps the
decorated function in a reusable :class:`WorkflowActor` handle carrying its
retry, capacity, and row-default terms and records the handle's ``queue`` in
the app's known-queue universe for validation. Wiring a handle into
``step()`` seeds its terms onto the node, with explicit step arguments taking
precedence; placement (``actor=``/``queue=``) stays the step's decision. Boot
projection compiles the workflows and projects ``ActorConfig`` rows from the
compiled effective placement and folded capacity terms; it does not read
standalone handles.

Holds are declared with ``GateDecl`` directly in ``step(..., gates=...)``.
The declaration IS the gate registry: the compile's hold nodes, the
W1 timeout warning and the delivery runtime all read it.
"""

from __future__ import annotations

import contextlib
import weakref
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import (
    TYPE_CHECKING,
    Concatenate,
    Final,
    Generic,
    Literal,
    ParamSpec,
    TypeVar,
    cast,
    overload,
)

from taskq.actor_config import (
    CAPACITY_OWNER_OPERATOR,
    CapacityOwner,
    validate_capacity_owner,
)
from taskq.backend._protocol import DEFAULT_UNIQUE_STATES, JobStatus
from taskq.constants import check_max_attempts_domain, check_priority_domain
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.workflows._emit import EMIT_MAX_IN_FLIGHT_DEFAULT
from taskq.workflows._types import FiniteRetryKind, duration_seconds

# StepContext lives at module scope (not under TYPE_CHECKING) so
# typing.get_type_hints resolves the actor doors' signatures at runtime.
from taskq.workflows.api._ctx import StepContext
from taskq.workflows.api._graph import (
    BuildGraph,
    NodeDecl,
    Promise,
    check_start_to_close_decl,
    record_under,
    route_child_key,
)
from taskq.workflows.definitions import DuplicateWorkflowError

if TYPE_CHECKING:
    from collections.abc import Sequence

    from taskq.workflows._policy import PolicyReservation, TerminalEffect
    from taskq.workflows.api._deps_factory import DepsFactory
    from taskq.workflows.api._validate import WorkflowValidationError
    from taskq.workflows.chain import Chain

__all__ = [
    "CompiledWorkflow",
    "WorkflowActor",
    "WorkflowApp",
    "WorkflowSymbol",
]

#: A workflow SYMBOL: the builder ``@app.workflow`` returned. The decorator
#: hands back the original function, so this is what a helper that takes a
#: workflow annotates, and it is what ``app.get``/``app.has``, ``run``,
#: ``FlowRunner`` and ``ctx.spawn_flow`` resolve to the graph the declaring app
#: registered.
type WorkflowSymbol[R] = Callable[[], Promise[R]]
"""The builder returned by ``@app.workflow``, resolving to the graph the
declaring app registered."""


def _require_workflow_name(name: object) -> str:
    """The declaration's workflow name: a non-empty string, because the run
    root stamps it for body resolution and run-level terminal settlement."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError(
            "a workflow name must be a non-empty string: the run root stamps it "
            "for body resolution and run-level terminal settlement"
        )
    return name


def workflow_symbol_name(symbol: WorkflowSymbol[object]) -> str | None:
    """The name the decorator stamped on *symbol*, or ``None`` when the
    callable was never decorated with ``@app.workflow``.

    The decorator defaults the name to the builder's own ``__name__`` and
    stamps it as ``__wf_name__``; the stamp is the declaration, so a renamed
    builder cannot drift from the name it registered under."""
    declared = getattr(symbol, "__wf_name__", None)
    return declared if isinstance(declared, str) else None


def compile_workflow_symbol(symbol: WorkflowSymbol[object]) -> CompiledWorkflow:
    """Resolve the compiled workflow *symbol* declares through its owning app.

    First resolution runs the full registration door (``owner.get(symbol)``)
    and memoizes the compiled graph per app so repeated ``ctx.spawn_flow``
    and runner calls reuse it by identity without recompiling on the event
    loop. If the global compile registry was cleared or replaced (for example
    between tests), resolution re-runs ``owner.get(symbol)`` cleanly.
    """
    owner = getattr(symbol, "__wf_app__", None)
    if not isinstance(owner, WorkflowApp):
        raise TypeError(
            "expected a CompiledWorkflow or a builder decorated with "
            f"@app.workflow, got {type(symbol).__module__}.{type(symbol).__qualname__}"
        )
    return owner._resolve_symbol(symbol)  # pyright: ignore[reportPrivateUsage]  # Why: module-internal helper keeping the per-app symbol cache encapsulated on WorkflowApp.


#: The workflow actor's decorator defaults for the retry terms. They
#: exist so the step() fold can tell a declared term from a default:
#: only a value different from these folds into the node — a bare
#: ``@app.actor()`` never changes a step's retry shape.
ACTOR_MAX_ATTEMPTS_DEFAULT: Final = 3
ACTOR_RETRY_KIND_DEFAULT: Final[FiniteRetryKind] = "transient"


_P = ParamSpec("_P")
_R = TypeVar("_R", covariant=True)


class WorkflowActor(Generic[_P, _R]):  # noqa: UP046  # Why: module TypeVar/ParamSpec keeps get_type_hints resolvable on 3.12/3.14; PEP 695 class params break it.
    """The workflow actor handle: preserves ``__name__``/``__doc__``, is
    directly callable for unit tests (``await fetch(ctx, params)``), and
    carries retry, capacity, and row-default terms seeded onto wired
    ``step()`` nodes. Its ``name`` and ``queue`` identify the handle and its
    known-queue entry; placement stays the step's decision."""

    def __init__(
        self,
        fn: Callable[Concatenate[StepContext, _P], Awaitable[_R]],
        *,
        name: str,
        queue: str,
        max_attempts: int,
        retry_kind: FiniteRetryKind,
        max_concurrent: int | None = None,
        reservations: (
            list[ConcurrencyReservation] | tuple[ConcurrencyReservation, ...] | None
        ) = None,
        result_ttl: timedelta | float | None = None,
        priority: int | None = None,
        capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
        start_to_close: timedelta | None = None,
    ) -> None:
        self._fn: Callable[..., Awaitable[_R]] = fn
        self.name = name
        self.queue = queue
        from taskq.workflows._policy import declared_retry_kind

        check_max_attempts_domain(max_attempts)
        self.max_attempts = max_attempts
        declared_retry_kind(
            retry_kind, what="actor retry_kind"
        )  # validate only; preserve the public authoring alias
        # The explicit annotation keeps the declared vocabulary on the
        # attribute: the class-level form would shadow the handle's delegated
        # ``__annotations__`` read (E4's face), so it stays on the instance.
        self.retry_kind: FiniteRetryKind = retry_kind
        # the capacity terms . The projection carries these into the cohort's
        # ActorConfig — the same seed-only capacity law as vanilla actors: the
        # declaration seeds the row; the operator owns it thereafter
        # (ActorsClient.set_capacity).
        self.max_concurrent = max_concurrent
        self.reservations = list(reservations) if reservations else []
        self.result_ttl = duration_seconds(result_ttl)
        # the handle's enqueue default for its nodes' rows — the wiring folds
        # it into the node decl when the step declares none (the capacity-terms
        # flow's own shape). ``None`` = nothing declared — the column default
        # applies. not an actor_config axis: like the vanilla
        # ``ActorRef.priority``, it rides the handle and the enqueue, never the
        # config row.
        self.priority = priority
        # the handle's default for its nodes' rows — the wiring folds it into
        # the node decl when the step declares none (the priority fold's own
        # shape). ``None`` = nothing declared — the row's column NULL (the
        # worker's default_start_to_close applies at the enforcement). Like
        # priority, not an actor_config axis: the deadline is the row's own
        # column value, and two steps of one actor may declare different bounds
        # with no conflict law.
        self.start_to_close = start_to_close
        # "operator" (the default) keeps the estate's seed-only law — the
        # stored row wins every conflict after first boot. "code" hands
        # result_ttl and an explicitly declared max_concurrent to the declaration:
        # the config sync's upsert rewrites them from the projected literal on
        # every boot (an undeclared max_concurrent projects UNSET and preserves
        # the stored value). The declaration rides the handle into the wiring (the
        # decl), the projection's capacity terms, and the ActorConfig the sync
        # consumes.
        self.capacity_owner = capacity_owner

    @property
    def fn(self) -> Callable[Concatenate[StepContext, _P], Awaitable[_R]]:
        return self._fn

    # Callable-preserving for the awaited result: the runtime call is
    # positional-only (ctx, *data) and rejects keyword arguments; argument
    # types stay erased to object while the return type R is preserved.
    # The wiring verbs resolve bodies from the definition registry rather
    # than invoking this directly.
    async def __call__(self, ctx: StepContext, /, *args: object) -> _R:
        return await self._fn(ctx, *args)

    # Forwards the wrapped function's attributes (__name__, __doc__, stamps);
    # only the known actor API is typed.
    def __getattr__(self, attr: str) -> object:
        return getattr(self._fn, attr)

    def actor_config(self) -> dict[str, object]:
        """Handle-local snapshot in the ``ActorConfig`` field vocabulary,
        built from the handle's own ``name``, ``queue``, and capacity
        attributes. The mapping carries ``actor``, ``queue``,
        ``max_concurrent``, ``result_ttl``, ``metadata``, and
        ``capacity_owner``; ``reservations`` are materialized separately
        (``ActorConfig`` has no field for them). ``max_concurrent`` keeps the
        handle's ``int | None`` authoring spelling: ``None`` is the omitted
        cap. Boot projection does not call this helper; it compiles the
        workflows and projects ``ActorConfig`` rows from the compiled
        effective placement and folded capacity terms."""
        return {
            "actor": self.name,
            "queue": self.queue,
            "max_concurrent": self.max_concurrent,
            "result_ttl": self.result_ttl,
            "metadata": {"workflow_actor": True},
            "capacity_owner": self.capacity_owner,
        }


@dataclass(frozen=True, slots=True, weakref_slot=True)
class CompiledWorkflow:
    """The compile's product: the spelled graph, prepared for lowering. The
    same module compiles to the same graph, byte-stable (the Mermaid stability
    rule). Validation and Mermaid are pure functions of this object.

    ``weakref_slot``: the validation verdict memo keys on the graph's
    identity, so a per-request compile leaves no verdict behind."""

    name: str
    nodes: dict[str, NodeDecl]
    sunk: tuple[str, ...]
    terminal: str | None
    #: the app's one instance, bound at the door (``WorkflowApp(deps=…)``) and
    #: carried by the compile — validate's E12-deps-contract rule reads it (the
    #: bodies' declared deps parameters are checked against the binding), and
    #: every runner door (the direct door, the packaged ``run``, the
    #: worker-hosted ``_runner_for``) hands the same instance to the body
    #: invocations. ``None`` = the app binds no deps — a body declaring the
    #: deps shape is E12's refusal.
    deps: object | None = None
    input_type: object = None
    #: The workflow's declared chains — the chain source node owns
    #: its Chain; the runner resolves chain-step routes from here.
    chains: tuple[Chain, ...] = ()
    #: the run's admission control, declared at the workflow level; the runner
    #: hands it to every ``ctx.emit_batch``. ``None`` = the explicit unbounded.
    max_in_flight: int | None = EMIT_MAX_IN_FLIGHT_DEFAULT
    #: The cross-graph smuggles the wiring verbs recorded (the smuggle defect's
    #: fix): ``(consumer_key, parent_key)`` pairs — validate's E7 reads
    #: it.
    smuggled: tuple[tuple[str, str], ...] = ()
    #: The app's declared queue universe (``"default"`` + every workflow
    #: actor's queue + TASKQ_QUEUES' names — the fail-fast's fix):
    #: validate's W2 reads it; ``None`` = no universe declared, nothing
    #: to reject.
    known_queues: frozenset[str] | None = None
    # Declared capture/redaction policies — read from the compiled workflow
    # rather than hardcoded in the runner.
    capture: Literal["none", "errors-only", "all"] = "errors-only"
    redact: Callable[[str], str] | None = None
    #: the escalation consumer rows' address and the loop node's fallback
    #: placement. The current defaults ("workflow"/ "default") for non-adopters
    #: — no behavior change.
    def_actor: str = "workflow"
    def_queue: str = "default"
    #: the app's FACTORY binding (``WorkflowApp(deps_factory=…)``) — the lazy
    #: arm of the same seam: nothing is created until a body executes on a
    #: running loop, and the resolved instance then reaches every body the
    #: static binding reaches. E12 checks the bodies' declarations against the
    #: factory's product type. ``None`` = no factory declared (the static
    #: ``deps`` or nothing at all). Kept after every existing field so the
    #: public dataclass's positional constructor remains compatible.
    deps_factory: DepsFactory | None = None
    #: The workflow's RUN-SCOPED strict reservations: buckets every run of this
    #: workflow holds for its whole lifetime, declared once instead of on each
    #: claimed node. Validation refuses any overlap with the reservations the
    #: graph's own nodes, arms, chains and effects acquire (the run would wait
    #: on a bucket it holds itself); ``create_flow`` resolves the concrete names
    #: once from the run's input and stamps them on the root. Empty = no
    #: run-scoped exclusion declared (the ordinary workflow).
    run_reservations: tuple[PolicyReservation, ...] = ()
    #: The workflow's run-level admission cap (``max_active_runs``): how many
    #: non-terminal runs of this workflow may exist at once. ``None`` (the
    #: default) = unbounded, the shipped behaviour for a workflow that declares
    #: no cap. A create may tighten it per call, never raise it.
    max_active_runs: int | None = None
    #: The workflow's declared dedupe window (``unique_for``): a create that
    #: carries an ``identity_key`` is deduplicated against any run of this
    #: workflow for that identity created inside the window. ``None`` (the
    #: default) = no window declared, so an ``identity_key`` is stored but never
    #: matched. A create may override it per call.
    unique_for: timedelta | None = None
    #: The run states the declared window matches (``unique_states``); the
    #: default folds ``succeeded`` in, so a completed run keeps its identity for
    #: the rest of the window.
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES
    #: The workflow's RUN-LEVEL terminal hook (``on_terminal``): an ordinary
    #: bounded job materialized once per ``(flow_id, run_epoch)`` incarnation,
    #: delivered a frozen ``RunTerminalEvent`` when the run reaches a quiescent
    #: terminal state. ``None`` (the default) = no hook declared.
    on_terminal: TerminalEffect | None = None

    def node_keys(self) -> list[str]:
        """The compiled node keys (the wiring's census)."""
        return list(self.nodes)

    def parents_of(self, key: str) -> list[str]:
        """One node's incoming edges (the promise wiring's parent side)."""
        return list(self.nodes[key].parents)

    def skip_predicate(self, key: str) -> object | None:
        """The node's dispatch-time skip predicate, if declared."""
        return self.nodes[key].skip

    def is_fan_out_source(self, node_key: str) -> bool:
        """True when this node OWNS a fork in the compiled graph.

        The graph-level spelling of the question the validator's recheck
        (E22) and the runner's fail-closed guard both ask. A node is a
        fan-out source either because it still carries the attachment fields
        (``NodeDecl.is_fan_out_source``) or because the graph carries a derived
        ``map_join`` node whose parent it is. The second leg matters: a graph
        mutated to clear ``map_item``/``map_arms`` while leaving
        ``<source>.join`` in ``nodes`` still declares a fork the source owns,
        and asking only the node-local fields would let the skip path run and
        strand the consumer on a join that is never born.

        ``False`` for an unknown key (the caller's row may name a node the
        compile does not carry, so this is never a refusal or an exception).
        """
        node = self.nodes.get(node_key)
        if node is None:
            return False
        if node.is_fan_out_source:
            return True
        # The derived join's ``parents`` is the authoritative graph edge:
        # ``kind == "map_join"`` is the one spelling of "fork-spawned join"
        # (``NodeDecl.is_fork_spawned_join``).
        return any(
            other.is_fork_spawned_join and node_key in other.parents
            for other in self.nodes.values()
        )

    def validate(self) -> tuple[WorkflowValidationError, ...]:
        """The checker-independent validator (the totality refusals). Returns
        the one-pass report (rule → severity → message), empty when clean; the
        errors also raise."""
        from taskq.workflows.api._validate import validate_compiled

        return validate_compiled(self)

    def mermaid(self) -> str:
        """The compile-time Mermaid emission (byte-stable).

        ``compiled.mermaid()`` is a pure function of the wiring and is
        byte-stable. Node formats by kind: a stadium ``([])`` for a
        map source, a hexagon ``{{}}`` for the collapsed map's join, a
        rectangle ``[]`` for a plain actor, ``[[...]]`` for the gather join,
        a diamond ``{}`` for the chain barrier, and ``([(...)])`` for
        human-in-the-loop hold nodes, rendered with
        their gate name and timeout policy because the hold gate consumes the
        same declaration. Edge labels are the promise types. Every compiled
        node and edge appears in the emission, and nothing else does."""
        from taskq.workflows.api._mermaid import render_mermaid

        return render_mermaid(self)


class WorkflowApp:
    """The authoring surface: one app, many workflows; the definitions'
    registry is shared with the engine (no second registry).

    ``WorkflowApp(deps=...)`` binds one deps instance at the door. The app's
    bodies that declare the deps parameter (``(ctx, params, deps)``) receive
    the instance; the compile carries it (E12 checks the bodies' declarations
    against the binding at build), and every runner door hands the same
    instance to every body invocation: the step bodies, the map's item
    children, the loop driver's bodies, and the hold-wake's re-execution. The
    instance is held as ``object`` through the runner because the runner never
    inspects it. The typing is proven at the body's own declaration (the
    checker verifies the body's ``deps.*`` reads against the declared type)
    and at build (E12's runtime check of the binding against the declared
    type).

    ``WorkflowApp(deps_factory=...)`` is the same door's lazy arm: the factory
    is declared here, invoked only on the running event loop at the first body
    execution, and reused by every body (see
    :mod:`taskq.workflows.api._deps_factory` for the supported shapes and the
    single-owner teardown precedence). The two arms are mutually exclusive: a
    door binds one deps instance.

    ``WorkflowApp(deps_factory=..., deps_generation=...)`` makes that instance
    rotatable: the generation source is read when a reload asks, and an
    advanced value replaces the instance (the superseded one released once its
    in-flight bodies finish) so subsequent bodies receive the new generation's
    instance.

    Declaration-site refusals raise ``ValueError`` for ``deps=`` combined with
    ``deps_factory=``, for ``deps_teardown=`` or ``deps_generation=`` without a
    ``deps_factory=``, and for an async context-manager or async-generator
    factory paired with ``deps_teardown=``. A non-callable factory, teardown,
    or generation argument raises ``TypeError`` at the same boundary. A plain
    factory that produces an async context manager while ``deps_teardown=`` is
    also given is refused at resolve time. At rotation, a generation source
    answering any other type produces a ``TypeError`` through the rotation's
    error channel, and the current instance keeps serving.

    Each resolved instance has exactly one teardown owner and at most one
    teardown attempt: an async context-manager or async-generator factory owns
    it through its exit or finalisation; a plain factory with
    ``deps_teardown=`` uses the callback, even when the product also has
    ``aclose()``; a plain factory with no callback uses the product's
    ``aclose()`` when present, otherwise no teardown. The factory is invoked
    lazily on the running loop at the first body execution that declares the
    deps parameter, serialized by an ``asyncio.Lock`` so concurrent first
    claims run it once. A failing factory caches nothing: the exception
    propagates to that body and the next claim retries.

    On a worker the factory resolves once per declared binding, worker
    identity, and event loop, and every workflow of the app on that worker
    shares the instance; workgroup children and co-resident workers resolve
    their own, and one worker's teardown never reaches another's. The direct
    path is per runner, so each drive-created child runner owns its own. On a
    graceful shutdown or crash unwind, the TaskGroup drains, then every
    resolved factory-created deps instance is released once with a bounded
    attempt, then the Postgres role pools close. A hard-killed worker runs no
    teardown. Every reload (SIGHUP, ``request_reload()``, or scheduled) runs
    the deps hand-off before any pool swap: the generation is re-read,
    in-flight bodies drain with a bound, the superseded instance releases
    once, and cached runners are evicted when the generation advanced.
    Protection ends at the drain bound: a superseded instance is released
    anyway, old-pool closure proceeds after its own bounded claim drain, and
    a body or finalize still running after that point can fail and follows
    ordinary durable job-failure recovery. Its later unwind runs no second
    teardown, and the worker emits ``workflow-deps-drain-timeout``."""

    def __init__(
        self,
        *,
        actor: str = "wf",
        deps: object | None = None,
        deps_factory: Callable[..., object] | None = None,
        deps_teardown: Callable[[object], object] | None = None,
        deps_generation: Callable[[], int | str] | None = None,
        queues_strict: bool = False,
    ) -> None:
        from taskq.workflows.api._deps_factory import deps_factory_declaration

        self._actor = actor
        self._deps: object | None = deps
        # the factory arm of the same door: nothing is invoked here — the
        # declaration only records the callable, the optional teardown owner,
        # the generation source a reload rotates on, and the product type E12
        # reads (lazy, on the running loop, at the first body execution; the
        # mutual-exclusion and teardown-shape refusals are raised HERE, at the
        # declaration site).
        self._deps_factory = deps_factory_declaration(
            deps=deps,
            deps_factory=deps_factory,
            deps_teardown=deps_teardown,
            deps_generation=deps_generation,
        )
        # the app's own definition carries the strict contract in code — the
        # fleet that needs this face cannot coordinate a fleet-wide env var
        # (its workers each subscribe to a queue subset), but every worker
        # child already imports this app. The boot gate reads it off the app
        # registry (``any_app_declares_strict_queues``); the env
        # (``TASKQ_QUEUES_STRICT``) can only add strictness, never silence this
        # declaration. Default False: no declaration = the env's own arm,
        # today's behavior byte-identically.
        self.queues_strict = queues_strict
        self._workflows: dict[str, WorkflowSymbol[object]] = {}
        #: Per-app memo for symbol resolution (``compile_workflow_symbol``),
        #: keyed weakly by builder function so repeated ``spawn_flow(symbol)``
        #: calls reuse the compiled graph in O(1) while ``app.get(name)`` keeps
        #: its deliberate fresh compile semantics.
        self._compiled_symbols: weakref.WeakKeyDictionary[
            WorkflowSymbol[object], CompiledWorkflow
        ] = weakref.WeakKeyDictionary()
        #: The app's declared queue universe (the workflow actors'
        #: queues — validate's W2 rule reads the compiled projection;
        #: the fail-fast's fix).
        self._actor_queues: set[str] = set()
        # the app registers weakly, so the boot projection can find every
        # imported app — the projection compiles their workflows (the
        # registry's population in the worker's process) and projects the
        # (actor, queue) cohorts the estate's actor_config sees (the visibility
        # law's call site). The lazy import keeps the seam's module graph out
        # of the authoring surface's own import time.
        from taskq.workflows._worker_execution import register_app

        register_app(self)

    @overload
    def actor[**P, R](
        self,
        fn: Callable[Concatenate[StepContext, P], Awaitable[R]],
        /,
        *,
        name: str | None = None,
        queue: str = "default",
        max_attempts: int = ACTOR_MAX_ATTEMPTS_DEFAULT,
        retry_kind: FiniteRetryKind = ACTOR_RETRY_KIND_DEFAULT,
        max_concurrent: int | None = None,
        reservations: (
            list[ConcurrencyReservation] | tuple[ConcurrencyReservation, ...] | None
        ) = None,
        result_ttl: timedelta | float | None = None,
        priority: int | None = None,
        capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
        start_to_close: timedelta | None = None,
    ) -> WorkflowActor[P, R]: ...

    @overload
    def actor[**P, R](
        self,
        fn: None = None,
        /,
        *,
        name: str | None = None,
        queue: str = "default",
        max_attempts: int = ACTOR_MAX_ATTEMPTS_DEFAULT,
        retry_kind: FiniteRetryKind = ACTOR_RETRY_KIND_DEFAULT,
        max_concurrent: int | None = None,
        reservations: (
            list[ConcurrencyReservation] | tuple[ConcurrencyReservation, ...] | None
        ) = None,
        result_ttl: timedelta | float | None = None,
        priority: int | None = None,
        capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
        start_to_close: timedelta | None = None,
    ) -> Callable[[Callable[Concatenate[StepContext, P], Awaitable[R]]], WorkflowActor[P, R]]: ...

    def actor[**P, R](
        self,
        fn: Callable[Concatenate[StepContext, P], Awaitable[R]] | None = None,
        /,
        *,
        name: str | None = None,
        queue: str = "default",
        max_attempts: int = ACTOR_MAX_ATTEMPTS_DEFAULT,
        retry_kind: FiniteRetryKind = ACTOR_RETRY_KIND_DEFAULT,
        max_concurrent: int | None = None,
        reservations: (
            list[ConcurrencyReservation] | tuple[ConcurrencyReservation, ...] | None
        ) = None,
        result_ttl: timedelta | float | None = None,
        priority: int | None = None,
        capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
        start_to_close: timedelta | None = None,
    ) -> (
        WorkflowActor[P, R]
        | Callable[[Callable[Concatenate[StepContext, P], Awaitable[R]]], WorkflowActor[P, R]]
    ):
        """``@app.actor`` wraps a workflow body in a reusable
        ``WorkflowActor[P, R]`` handle carrying retry, capacity, and
        row-default terms seeded onto wired ``step()`` nodes (explicit step
        arguments override), and records the handle's ``queue`` in the app's
        known-queue universe for validation. Placement (``actor=``/``queue=``)
        stays the step's decision: the handle's ``name`` and ``queue`` are not
        inherited.
        ``priority=`` is the actor's declared enqueue default for its nodes'
        rows (the vanilla ``@actor(priority=)`` face; the step's own
        ``priority=`` overrides, and the run's per-call override overrides
        both).
        ``start_to_close=`` is the actor's declared deadline default for its
        nodes' rows (the vanilla ``@actor(start_to_close=)`` face, a timedelta
        sharing the positive-domain rule; the step's own ``start_to_close=``
        overrides).

        ``@app.actor`` is a different decorator from ``taskq.actor``. Boot
        projection compiles the workflows and projects ``ActorConfig`` rows
        from the compiled effective placement and folded capacity terms, so
        the config sync and its guards see workflow actors through that
        projection rather than at decoration time.

        The capture policy and the redaction hook are workflow-level
        declarations (``@app.workflow(capture=..., redact=...)``), never per
        actor: a step's capture rows and error text belong to the run that
        failed, so the policy is declared once for the workflow rather than
        per actor handle.

        ``max_concurrent`` is the per-round damper; ``reservations`` declares
        the strict slots through ``ConcurrencyReservation`` and
        ``KeyedReservationRef`` entries, whose concrete buckets resolve from
        the row's payload; ``result_ttl`` is the cohort's in-database
        result expiry; ``priority`` is the actor's declared claim-order
        default, overridden by the step and then by the per-call override.
        ``capacity_owner="operator"``, the default, seeds the stored row once
        and leaves it operator-owned, so a later literal change logs a
        mismatch instead of writing. ``"code"`` hands ``result_ttl`` and an
        explicitly declared ``max_concurrent`` to the declaration, so the boot
        sync rewrites them from the literal on every boot; a cohort that
        declares no ``max_concurrent`` projects it as omitted and keeps the
        stored value. On this handle, ``None`` remains the omitted default,
        while a chain policy's explicit ``CLEAR_POLICY`` projects a clear to
        SQL ``NULL``.

        The queue stays operator-owned under both owners. Because
        ``max_pending`` is not on the workflow surface, workflow cohorts
        project it as omitted so any stored ``max_pending`` is preserved
        untouched; on vanilla ``@actor``, explicit ``max_pending=N`` or
        ``None`` converges under ``capacity_owner="code"``, while an omitted
        ``max_pending`` preserves stored state. The reason ``max_pending`` is
        absent here is that the engine's inserts bypass enqueue admission and
        a claim-side gate would wedge the backlog. The declaration seeds the
        cohort's ``actor_config`` row, and the one-capacity-per-actor rule
        refuses two different declarations for one actor name."""

        def decorate(
            body: Callable[Concatenate[StepContext, P], Awaitable[R]],
        ) -> WorkflowActor[P, R]:
            from taskq.workflows.api._graph import reservation_names

            actor_name = name or body.__name__
            # the refusal at the declaration site, before anything is
            # registered.
            for field, value in (("max_concurrent", max_concurrent),):
                if value is not None and (
                    not isinstance(value, int) or isinstance(value, bool) or value < 0  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker (actor.py's own law); the bool arm refuses True/False passing as 1/0.
                ):
                    raise ValueError(
                        f"the workflow actor {actor_name!r}'s {field} must be a "
                        f"non-negative int or None, got {value!r}"
                    )
                    # the declaration is exactly one of the two owner names — anything
            # else is the refused declaration, never a silent anything.
            validate_capacity_owner(capacity_owner, what=f"the workflow actor {actor_name!r}'s")
            # a KeyedReservationRef (or any other unnamed shape) in
            # reservations= is the loud refusal at the declaration site — never
            # a silently-dropped cap.
            reservation_names(
                tuple(reservations or ()), what=f"the workflow actor {actor_name!r}'s reservations"
            )
            # the declaration-site refusal, before anything registers.
            if priority is not None:
                check_priority_domain(
                    priority, what=f"the workflow actor {actor_name!r}'s priority"
                )
                # the refusal before anything registers.
            check_start_to_close_decl(start_to_close, what=f"the workflow actor {actor_name!r}'s")
            handle = WorkflowActor(
                body,
                name=actor_name,
                queue=queue,
                max_attempts=max_attempts,
                retry_kind=retry_kind,
                max_concurrent=max_concurrent,
                reservations=reservations,
                result_ttl=result_ttl,
                priority=priority,
                capacity_owner=capacity_owner,
                start_to_close=start_to_close,
            )
            if queue not in self._actor_queues:
                self._actor_queues.add(queue)
                self._compiled_symbols.clear()
            return handle

        if fn is not None:
            return decorate(fn)
        return decorate

    #: The bare form: ``@app.workflow`` applied to the builder itself.
    @overload
    def workflow[R](
        self,
        build_fn: Callable[[], Promise[R]],
        /,
        *,
        name: str | None = None,
        actor: str | None = None,
        queue: str | None = None,
        capture_policy: Literal["none", "errors-only", "all"] | None = None,
        capture: Literal["none", "errors-only", "all"] | None = None,
        redact: Callable[[str], str] | None = None,
        max_in_flight: int | None = EMIT_MAX_IN_FLIGHT_DEFAULT,
        run_reservations: Sequence[PolicyReservation] | None = None,
        max_active_runs: int | None = None,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
        on_terminal: TerminalEffect | None = None,
    ) -> Callable[[], Promise[R]]: ...

    #: The decorator FACTORY forms: ``@app.workflow()``, the legacy positional
    #: ``@app.workflow("name")`` and the keyword-only options
    #: (``@app.workflow(max_active_runs=5)``). The name is positional-only here
    #: so the keyword spelling below owns ``name=``: one shape per spelling, and
    #: every one returns the builder's own type.
    @overload
    def workflow[R](
        self,
        name: str | None = None,
        /,
        *,
        actor: str | None = None,
        queue: str | None = None,
        capture_policy: Literal["none", "errors-only", "all"] | None = None,
        capture: Literal["none", "errors-only", "all"] | None = None,
        redact: Callable[[str], str] | None = None,
        max_in_flight: int | None = EMIT_MAX_IN_FLIGHT_DEFAULT,
        run_reservations: Sequence[PolicyReservation] | None = None,
        max_active_runs: int | None = None,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
        on_terminal: TerminalEffect | None = None,
    ) -> Callable[[Callable[[], Promise[R]]], Callable[[], Promise[R]]]: ...

    #: The keyword spelling: ``@app.workflow(name="legacy")``, and the bare
    #: options forms that name nothing.
    @overload
    def workflow[R](
        self,
        /,
        *,
        name: str | None = None,
        actor: str | None = None,
        queue: str | None = None,
        capture_policy: Literal["none", "errors-only", "all"] | None = None,
        capture: Literal["none", "errors-only", "all"] | None = None,
        redact: Callable[[str], str] | None = None,
        max_in_flight: int | None = EMIT_MAX_IN_FLIGHT_DEFAULT,
        run_reservations: Sequence[PolicyReservation] | None = None,
        max_active_runs: int | None = None,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
        on_terminal: TerminalEffect | None = None,
    ) -> Callable[[Callable[[], Promise[R]]], Callable[[], Promise[R]]]: ...

    def workflow[R](
        self,
        target: Callable[[], Promise[R]] | str | None = None,
        /,
        *,
        name: str | None = None,
        actor: str | None = None,
        queue: str | None = None,
        capture_policy: Literal["none", "errors-only", "all"] | None = None,
        capture: Literal["none", "errors-only", "all"] | None = None,
        redact: Callable[[str], str] | None = None,
        max_in_flight: int | None = EMIT_MAX_IN_FLIGHT_DEFAULT,
        run_reservations: Sequence[PolicyReservation] | None = None,
        max_active_runs: int | None = None,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
        on_terminal: TerminalEffect | None = None,
    ) -> Callable[[], Promise[R]] | Callable[[Callable[[], Promise[R]]], Callable[[], Promise[R]]]:
        """``@app.workflow(name, actor=..., queue=..., capture=..., redact=...,
        max_in_flight=...)`` is the per-workflow declaration (the policies).

        There are five authoring forms and one declaration: the bare
        ``@app.workflow`` (the name defaults to the builder's ``__name__``),
        ``@app.workflow()``, the legacy ``@app.workflow("name")``,
        ``@app.workflow(name="name")``, and the keyword-only options
        (``@app.workflow(max_active_runs=5)``). Every form returns the
        original builder: same function object, same ``__name__`` and
        ``__doc__``, so Go-to-Definition and a direct call still reach the
        author's code, stamped with its registered name (``__wf_name__``) and
        owning app (``__wf_app__``). Those stamps are what :meth:`get`,
        :meth:`has`, and the symbol-accepting run doors (``run``,
        ``FlowRunner``, ``ctx.spawn_flow``) resolve by identity: the symbol is
        the registered workflow, never a same-named function from another app.
        ``run`` and ``FlowRunner`` accept a symbol or a ``CompiledWorkflow``
        (the product of ``app.get(...)``), never a bare string; string names
        keep working at ``app.get``, ``app.has``, and ``ctx.spawn_flow``.

        The declaration is what the capture writer and every export surface
        consume. ``redact=fn`` is a per-value hook, one string in and one
        string out, that post-composes on the default chain's output. It never
        receives the raw text the chain masked; its own return value persists,
        so it must preserve those masks and must not introduce sensitive text
        from elsewhere. The hold's read-side document hook is a different shape
        and lives on ``HitlClient(redact=...)``, which receives the whole
        decoded payload document.

        The redaction hook signature is ``Callable[[str], str]``. It runs
        over the run's persisted failure text as well as its hold context: a
        failed node's ``error_message``, whether on the job row, the ledger
        terminal, the absorbed fan-in envelope, or the terminal-effect record,
        passes the chain and then the hook once, with the persisted message
        and traceback bounds applied after redaction.
        ``capture_policy="none"`` suppresses the capture row only, never that
        redaction. If the hook raises while a failure is persisted, the write
        fails closed: it stores ``[redacted: redaction hook failed]`` and
        emits the ``workflow-redact-hook-failed`` warning carrying only the
        hook exception's class, never its message. Finalizers requested as
        succeeded or cancelled do not invoke the hook and write no capture.
        The read-side hook, ``HitlClient(pool, schema, redact=...)``, receives
        the whole decoded hold payload document,
        ``Callable[[dict[str, Any]], dict[str, Any]]``, after the built-in
        chain has masked it, and returns the document to render. The same rule
        applies: the document hook must preserve the built-in masks and must
        not introduce sensitive text from elsewhere.

        ``actor=`` and ``queue=`` declare the workflow definition's own
        (actor, queue) pair, the address of the rows addressed by the
        definition rather than by a node declaration: the loop's escalation
        consumer rows (``escalation_bindings`` reads the definition) and the
        loop node's fallback placement (the loop's own rows fall back to the
        workflow's declared cohort instead of the hardcoded ``("wf",
        "default")``). The values follow the same one-queue rule the node
        cohorts keep: the projection refuses a conflict of one actor name with
        one queue, and split placement is expressed with distinct actor names.
        Unset keeps the current values ("workflow"/"default"), so non-adopters
        see no behavior change.

        The signature tells the truth: the build function is sync and pure
        (see ``get``'s docstring; the recorder's verbs never await), and its
        return is the terminal promise, so the decorator takes
        ``Callable[[], Promise[R]]``, not ``Callable[[], object]``.
        :class:`Promise` is covariant, so every ``Promise[X]`` is a
        ``Promise[object]``: the whole fleet's builders satisfy the door, with
        R carried intact through the generic (the registry's root keeps the
        terminal's own type). A build function annotated ``-> object``, left
        unannotated, or declared ``async`` is a static error at the decoration
        site because the decorator's parameter refuses it on type checkers.

        The run's admission control, ``max_in_flight=``, bounds how many
        non-terminal rows the run may materialize. The emit admits its whole
        page under the bound; a page that does not fit raises
        :class:`~taskq.workflows.EmitBackpressure` immediately (no wait, no
        poll), and the runner parks the source (the claim released and the
        ledger resting at nonterminal ``awaited``, never a ladder failure)
        until a durable promotion intent wakes it when capacity frees. The
        default is the bounded fence (``EMIT_MAX_IN_FLIGHT_DEFAULT``);
        ``None`` is explicitly unbounded.

        ``run_reservations=`` declares the run's own strict-reservation buckets,
        with exclusion scoped to the whole run instead of to one claimed node.
        A bucket can be a name, a ``ConcurrencyReservation``, a
        ``KeyedReservationRef`` (resolved from the run's input), or a
        ``FiniteReservationCohort``. The run holds each resolved bucket for as
        long as it lives, so validation refuses any declaration whose bucket
        overlaps one the graph's own nodes, route arms, chain steps, or
        terminal effects acquire, because that run would wait on a bucket it
        holds itself. A workflow declaring them requires worker execution
        schema 3, so an older worker cannot silently ignore the run's exclusion
        during a rolling deploy.

        ``create_flow`` resolves the run's reservations once from its input,
        stamps the sorted concrete names on the root at
        ``metadata.run_reservations`` (which ``root_metadata_extra`` may not
        write), and stamps a schema-3 minimum on ``required_worker_schema``.
        Another guarded declaration, such as ``on_terminal``, raises that floor
        when it requires a newer worker. The root also
        carries the engine-owned ``metadata.wf_run_reservation_lineage``,
        which marks the run as part of a reservation lineage so a spawned
        descendant inherits the schema-3 minimum even after retention archives
        the run that declared the reservation.

        A seat is a ``reservation_slots`` row keyed by the run's root id, with
        no worker lease and no expiry. It is held from the run's first admitted
        node to its root's terminal, across worker crashes, drains, retry
        backoff, human holds, and timers. The root-terminalizing paths release
        it, or the node whose terminal leaves no live work releases it eagerly.
        The next acquisition steals it when its run is dead, and the maintenance
        leader's ``wf_run_reservation_reclaim`` sweeps it. Every release honors
        the cooperative-cancel barrier: the root must be terminal and no
        reservation-scoped node may still be running under a live lease.

        A run-level bucket that overlaps one the graph's own nodes, route
        branches, chain steps, or terminal effects acquire is refused at
        compile with ``E23-run-reservation-overlap``. A child spawned under a
        live ancestor holding one of its buckets is refused at
        ``ctx.spawn_flow`` with ``RunReservationAncestorConflictError``. A
        guarded run is fleet-only: ``FlowRunner.drive(execute=True)`` refuses
        it with ``WorkflowWorkerCapabilityError``, and a denied waiter parks as
        a capacity denial on the capped jittered ladder (``1s`` to ``30s``,
        plus or minus 20 percent) keyed on its row's
        ``rate_limit_blocked_count``.

        ``max_active_runs=`` bounds how many non-terminal runs of this
        workflow may exist at once (``pending``, ``scheduled``, and
        ``running``; a HITL-held or backpressure-parked run still holds its
        slot). ``None`` is the unbounded default, and ``0`` refuses every fresh
        run. A run whose ``run_key`` or child-spawn key already exists is
        adopted without consuming capacity. A fresh over-cap create raises
        :class:`~taskq.exceptions.MaxActiveRunsExceededError` (a
        ``BackpressureError``), which a parent step can turn into ``Snooze``
        instead of spending retry budget.

        ``capture_policy=`` and ``capture=`` are two spellings of one policy,
        defaulting to ``"errors-only"``; declaring both with different values
        raises ``ValueError``.

        ``unique_for=`` declares this workflow's dedupe window: a create
        carrying an ``identity_key`` returns the existing run of the same
        identity when one was created inside the window, instead of
        creating a burst of duplicates. ``None`` is the undeclared default.
        ``unique_states=`` is the set of run states the window matches
        (default ``DEFAULT_UNIQUE_STATES``: ``pending``, ``scheduled``,
        ``running``, and ``succeeded``, with ``pending`` always skipped for
        workflow roots, so a completed run keeps its identity for the rest of
        the window). A committed ``pending`` workflow root is never matched,
        whatever ``unique_states`` contains: a pending root is the
        interrupted-create signature (its node pass never committed), so the
        window skips it and the create proceeds. A window without an
        ``identity_key`` is a documented no-op that warns once per runner,
        exactly as in the vanilla enqueue. A positive ``timedelta`` is
        required, and ``unique_states`` must be a non-empty tuple of known job
        statuses. The three producer access paths are among the 01.00.46
        pre-migration indexes; creates answer correctly without them and scan
        more.

        ``on_terminal=`` declares the run-level terminal hook: an ordinary
        bounded job (a :class:`~taskq.workflows.TerminalEffect`) that receives a
        frozen :class:`~taskq.workflows.RunTerminalEvent` once the run reaches a
        quiescent ``succeeded`` / ``failed`` / ``cancelled`` state. Exactly one
        intent and one consumer row exist per ``(run, run_epoch)``, because a
        run reopened by a manual retry is a new incarnation and earns its own
        delivery; the body itself is at-least-once. The hook's own placement
        (actor, queue, rate limits, reservations, retry) must resolve from the
        declaration alone: a payload-keyed rate limit or reservation is refused
        because a run-level hook has no payload to key a bucket from. A
        workflow declaring one requires worker execution schema 4.

        ``create_flow`` stamps the declaration's resolved placement and policy
        on the run root at ``metadata.wf_on_terminal`` together with a
        settlement marker, ``metadata.wf_on_terminal_pending``, so a leader can
        settle a run whose workflow it never compiled. A run settles when its
        root is terminal and nothing ordinary can still work; post-terminal
        effect leaves and loop escalation rows are excluded by construction
        because they run after the run. Settlement writes exactly one intent
        per ``(flow_id, run_epoch)`` and strips the marker in one statement,
        and the intent is then drained into the ordinary job.

        Because the hook is per incarnation, a run reopened by
        ``retry_workflow_node`` settles the epoch it is about to leave before
        advancing ``run_epoch``, then re-arms the marker on the reopened root,
        so epoch 1 and epoch 2 each deliver their own event. A reopen that
        cannot settle the prior epoch, because a peer is still working, is
        refused rather than abandoning it. An effect-only retry never reopens
        the run.

        The body, any external I/O, and provider effects are at-least-once. The
        hook is scoped to its own run, and a run reclaimed or abandoned by the
        engine still reports the verdict the derivation gave it. Direct in-process
        execution
        (``drive(execute=True)`` or ``run(execute=True)``) refuses the guarded
        run; use capable fleet workers. Retention holds a terminal root whose
        marker is still set, preserving the root's identity and binding
        template until the durable intent exists. Node rows are not held, so
        if retention archives them first the event's node-key fields can be
        ``None``.
        """
        # The positional slot is the builder (the bare form) or the legacy
        # name; ``name=`` is the keyword spelling of the same declaration. Both
        # are resolved before anything registers, so a refused declaration
        # never leaves a half-registered workflow behind.
        if isinstance(target, str):
            if name is not None and name != target:
                raise ValueError(
                    f"the workflow name {target!r} and name={name!r} are both given "
                    "and disagree: the name is ONE value; pass one spelling"
                )
            declared_name: str | None = target
            build_fn: Callable[[], Promise[R]] | None = None
        else:
            declared_name, build_fn = name, target

        # ``capture_policy=``; ``capture=`` rides as the alias. Both spellings
        # carry the None sentinel: two declared values that disagree are
        # refused (naming both) — never a silent winner decided by argument
        # order. The check needs no workflow name, so it is raised where the
        # declaration is written.
        if capture_policy is not None and capture is not None and capture_policy != capture:
            raise ValueError(
                f"capture_policy={capture_policy!r} and capture={capture!r} are both given "
                "and disagree — the capture policy is ONE value; pass capture_policy= only"
            )
        resolved_capture = capture_policy if capture_policy is not None else capture
        if resolved_capture is None:
            resolved_capture = "errors-only"
        elif resolved_capture not in ("none", "errors-only", "all"):
            raise ValueError(
                f"capture_policy={resolved_capture!r} is not one of 'none'/'errors-only'/'all'"
            )

        def validate_declaration(workflow_name: str) -> tuple[PolicyReservation, ...]:
            """The name-dependent declaration checks: the placement guard, the
            policy terms and the one-name law. Returns the resolved
            run_reservations declaration (the term the compile consumes)."""
            # The placement's declaration-site guard: the placement
            # names a real actor and a real queue; a non-str (or empty)
            # value is the refused declaration, never a silent anything.
            for field_name, value in (("actor", actor), ("queue", queue)):
                if value is not None and (
                    not isinstance(value, str) or not value.strip()  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
                ):
                    raise ValueError(
                        f"the workflow {workflow_name!r}'s {field_name}= must be a "
                        f"non-empty string or None (the current default), got {value!r}"
                    )
            if workflow_name in self._workflows:
                raise DuplicateWorkflowError(
                    f"workflow {workflow_name!r} is already declared on this app"
                )
            from taskq.workflows._admission import validate_max_active_runs
            from taskq.workflows._policy import validate_reservation_declarations
            from taskq.workflows._unique_for import validate_unique_for, validate_unique_states

            declared_run_reservations = validate_reservation_declarations(
                run_reservations, what=f"the workflow {workflow_name!r}'s run_reservations"
            )
            if max_active_runs is not None:
                validate_max_active_runs(
                    max_active_runs, what=f"the workflow {workflow_name!r}'s max_active_runs"
                )
            if unique_for is not None:
                validate_unique_for(unique_for, what=f"the workflow {workflow_name!r}'s unique_for")
            validate_unique_states(
                unique_states, what=f"the workflow {workflow_name!r}'s unique_states"
            )
            if on_terminal is not None:
                from taskq.workflows._policy import validate_run_terminal_effect

                validate_run_terminal_effect(
                    on_terminal, where=f"the workflow {workflow_name!r}'s on_terminal"
                )
            return declared_run_reservations

        if declared_name is not None:
            # The forms that declare a name are checked at the call, before a
            # decorator nobody may apply exists; a form whose name is the
            # builder's own validates when the decorator is applied below.
            validate_declaration(_require_workflow_name(declared_name))

        def decorate(build_fn: Callable[[], Promise[R]]) -> Callable[[], Promise[R]]:
            raw_name = (
                declared_name if declared_name is not None else getattr(build_fn, "__name__", None)
            )
            if not isinstance(raw_name, str):
                raise TypeError(
                    f"workflow builder {build_fn!r} ({type(build_fn).__name__}) has no __name__ "
                    "attribute; pass an explicit workflow name or declare a plain Python function"
                )
            workflow_name = _require_workflow_name(raw_name)
            declared_run_reservations = validate_declaration(workflow_name)
            existing_owner = getattr(build_fn, "__wf_app__", None)
            if isinstance(existing_owner, WorkflowApp):
                builder_label = getattr(build_fn, "__name__", repr(build_fn))
                existing_name = getattr(build_fn, "__wf_name__", None)
                name_suffix = f" as {existing_name!r}" if isinstance(existing_name, str) else ""
                if existing_owner is self:
                    raise ValueError(
                        f"workflow builder {builder_label!r} is already declared on this app"
                        f"{name_suffix}: a workflow symbol can carry only one registered name; "
                        "define a separate builder function for each workflow"
                    )
                raise ValueError(
                    f"workflow builder {builder_label!r} is already declared on another "
                    f"WorkflowApp{name_suffix}: a workflow symbol resolves to one owning app; "
                    "define a separate builder function for each app"
                )

            # Stamp all symbol metadata before publishing into self._workflows so
            # a callable that rejects custom attributes (bound methods, builtins,
            # __slots__ callables) fails cleanly without leaving an unresolvable
            # half-registered entry behind.
            stamps: tuple[tuple[str, object], ...] = (
                ("__wf_name__", workflow_name),
                ("__wf_app__", self),
                ("__wf_capture__", resolved_capture),
                ("__wf_redact__", redact),
                ("__wf_max_in_flight__", max_in_flight),
                ("__wf_actor__", actor),
                ("__wf_queue__", queue),
                ("__wf_run_reservations__", declared_run_reservations),
                ("__wf_max_active_runs__", max_active_runs),
                ("__wf_unique_for__", unique_for),
                ("__wf_unique_states__", unique_states),
                ("__wf_on_terminal__", on_terminal),
            )
            stamped: list[tuple[str, bool, object]] = []
            try:
                for attr, value in stamps:
                    had_attr = hasattr(build_fn, attr)
                    prev_value = getattr(build_fn, attr, None) if had_attr else None
                    setattr(build_fn, attr, value)
                    stamped.append((attr, had_attr, prev_value))
            except (AttributeError, TypeError) as exc:
                for attr, had_attr, prev_value in reversed(stamped):
                    with contextlib.suppress(AttributeError, TypeError):
                        if had_attr:
                            setattr(build_fn, attr, prev_value)
                        else:
                            delattr(build_fn, attr)
                raise TypeError(
                    f"workflow builder {build_fn!r} ({type(build_fn).__name__}) cannot carry "
                    "workflow symbol metadata (bound methods, builtins, and __slots__ callables "
                    "do not support custom attributes); declare a plain Python function instead"
                ) from exc

            self._workflows[workflow_name] = build_fn
            return build_fn

        return decorate(build_fn) if build_fn is not None else decorate

    @property
    def deps(self) -> object | None:
        """The app's static deps instance (``None`` when none is bound,
        either because there is no binding at all, where a body declaring the
        deps shape is E12's refusal, or because a ``deps_factory=`` binding
        creates its instance only on the running loop). Every body invocation
        receives this object, never a copy."""
        return self._deps

    def has(self, name: str | WorkflowSymbol[object]) -> bool:
        """Whether this app declared the workflow: a NAME answers from the
        registry, a decorated SYMBOL only when it is the exact function this
        app registered (a same-named function another app declared is not
        this app's workflow)."""
        if isinstance(name, str):
            return name in self._workflows
        declared = workflow_symbol_name(name)
        return declared is not None and self._workflows.get(declared) is name

    def workflow_names(self) -> list[str]:
        """The app's declared workflow names (the boot projection's
        enumeration face: the projection compiles every declared workflow to
        populate the registry and the cohort set)."""
        return list(self._workflows)

    def get(self, name: str | WorkflowSymbol[object]) -> CompiledWorkflow:
        """Compile the named workflow (or the decorated symbol) and put it
        through the registration door: compile, validate, register.

        The build function is sync and pure: the wiring is compile-time
        dataflow spelling (the recorder's verbs), and nothing async happens at
        compile. Its return is the terminal promise (or an explicit
        ``build(...)`` result). This is the surface a fleet passes through, so
        an invalid graph raises here at the door, never at first claim.

        A symbol resolves on the app whose ``@app.workflow`` declared it, by
        identity: the foreign app's same-named function is the loud ``KeyError``
        rather than a silent compile of this app's graph."""
        name = self._declared_name(name)
        compiled = self._compile(name)
        # The registration door validates: compile + register is the last compile-time
        # seam a fleet passes through before rows exist; an invalid graph
        # registered here is a fleet that refuses at first claim, never at
        # compile. Errors raise; warnings report (the zero-warning-budget
        # pins' teeth read them, the door never refuses on a warning).
        from taskq.workflows.api._validate import validate_compiled

        validate_compiled(compiled)
        _register_bodies(compiled)
        # the compiled graph is recorded under its registered name — the same
        # global namespace the definition registry keys.
        from taskq.workflows._worker_execution import record_compiled

        record_compiled(name, compiled)
        build_fn = self._workflows.get(name)
        if build_fn is not None:
            with contextlib.suppress(TypeError):
                self._compiled_symbols[build_fn] = compiled
        return compiled

    def _resolve_symbol(self, symbol: WorkflowSymbol[object]) -> CompiledWorkflow:
        """Return the memoized compile for *symbol* when still active in the
        global compile registry, otherwise compile and register via :meth:`get`."""
        cached: CompiledWorkflow | None = None
        with contextlib.suppress(TypeError):
            cached = self._compiled_symbols.get(symbol)
        if cached is not None:
            from taskq.workflows._worker_execution import get_compiled_workflow

            try:
                if get_compiled_workflow(cached.name) is cached:
                    return cached
            except KeyError:
                pass
        return self.get(symbol)

    def _declared_name(self, workflow: str | WorkflowSymbol[object]) -> str:
        """The name this app declared *workflow* under. A name passes
        through (existence is the compile's own refusal); a decorated symbol
        must be the exact function registered HERE."""
        if isinstance(workflow, str):
            return workflow
        declared = workflow_symbol_name(workflow)
        if declared is not None and self._workflows.get(declared) is workflow:
            return declared
        fallback = getattr(workflow, "__name__", None) or type(workflow).__name__
        name = declared if declared is not None else fallback
        raise KeyError(
            f"workflow {name!r} is not declared on this app: a workflow symbol "
            "resolves only on the app whose @app.workflow declared it, and only "
            "that exact function; pass the registered workflow name instead"
        )

    def _compile(self, name: str) -> CompiledWorkflow:
        """Compile without the registration door — the validator's own
        probe seam. The door raises on an invalid graph (that is its
        job); the validator's pins need the compiled graph OF an invalid
        graph (the diagnostics are the pin's subject). Anything that
        registers or runs a fleet goes through :meth:`get` — this seam
        compiles and stops."""
        build_fn = self._workflows.get(name)
        if build_fn is None:
            raise KeyError(f"workflow {name!r} is not declared on this app")
        graph = BuildGraph()
        # the decorator's declaration rides the build fn; the recorder carries
        # it so the loop's fallback placement (the wiring verbs run here)
        # resolves the same cohort the definition's own rows will stamp.
        graph.declared_actor = getattr(build_fn, "__wf_actor__", None)
        graph.declared_queue = getattr(build_fn, "__wf_queue__", None)
        # The builder's DECLARED return is ``Promise[R]``; the runtime value is
        # not checked, so it is read as ``object`` and refused below rather than
        # crashing on an attribute read a lying builder never provided.
        returned = cast("object", record_under(graph, build_fn))
        if graph.terminal is None:
            if isinstance(returned, Promise):
                graph.terminal = returned.key
            elif returned is not None:
                raise TypeError(
                    f"workflow {name!r}'s build function returned "
                    f"{type(returned).__name__!r} — the return IS the "
                    "terminal promise (wire one, or return build(p))"
                )
        return CompiledWorkflow(
            name=name,
            nodes=graph.nodes,
            sunk=graph.sunk,
            terminal=graph.terminal,
            deps=self._deps,
            deps_factory=self._deps_factory,
            smuggled=graph.smuggles,
            known_queues=self._known_queues(),
            chains=tuple(graph.chains),
            max_in_flight=getattr(build_fn, "__wf_max_in_flight__", EMIT_MAX_IN_FLIGHT_DEFAULT),
            capture=getattr(build_fn, "__wf_capture__", "errors-only"),
            redact=getattr(build_fn, "__wf_redact__", None),
            # the declared face, defaulted to the current values for the
            # non-adopter.
            def_actor=graph.declared_actor or "workflow",
            def_queue=graph.declared_queue or "default",
            run_reservations=getattr(build_fn, "__wf_run_reservations__", ()),
            max_active_runs=getattr(build_fn, "__wf_max_active_runs__", None),
            unique_for=getattr(build_fn, "__wf_unique_for__", None),
            unique_states=getattr(build_fn, "__wf_unique_states__", DEFAULT_UNIQUE_STATES),
            on_terminal=getattr(build_fn, "__wf_on_terminal__", None),
        )

    def _known_queues(self) -> frozenset[str]:
        """The app's declared queue universe: ``default`` + the workflow
        actors' queues + TASKQ_QUEUES' names (the strict boot's own list
        — the same universe the worker's fail-fast reads; the fail-fast's
        build-side face)."""
        import os

        queues = {"default", *self._actor_queues}
        declared = os.environ.get("TASKQ_QUEUES", "")
        queues.update(q.strip() for q in declared.split(",") if q.strip())
        return frozenset(queues)


def _register_bodies(compiled: CompiledWorkflow) -> None:
    """The compiled nodes' bodies go into the DEFINITION REGISTRY —
    the dispatch resolves them from there, never from a per-call map.
    The map's CHILDREN resolve under their own step keys
    (``<map>.item`` — the fork's per-item identity): the alias is the
    same body, registered under the key the child rows carry.

    The escalation step: a loop declaring
    ``on_exhausted="escalate"`` registers ITS escalation body under the
    ``loop.escalation`` step key — the author's ``escalates_to=`` body,
    or the framework default. The outbox's consumer job resolves its
    body from here at claim, so the escalation is never a
    dead letter. one escalation step per workflow: two loops
    declaring DIFFERENT escalation bodies is the refused shadow."""
    from taskq.workflows.api._loop import (
        ESCALATION_STEP_KEY,
        default_escalation_body,
    )
    from taskq.workflows.definitions import (
        DuplicateStepBodyError,
        StepBody,
        WorkflowDef,
        get_registry,
    )

    bodies: dict[str, StepBody] = {}
    loop_policies: dict[str, str] = {}
    escalation_body: StepBody | None = None
    aggregates: dict[str, object] = {}
    for node in compiled.nodes.values():
        if node.body is not None:
            bodies[node.key] = node.body
        # The map's children resolve under their own step keys
        # (``<source>.item`` — the fork's per-item identity): the alias
        # is the item body, registered under the key the child rows
        # carry.
        if node.map_item is not None:
            bodies[f"{node.key}.item"] = node.map_item
            # the typed route's arms resolve under their own derived keys
        # (``<source>.item:<type-tag>`` - the row's step_key names its
        # arm): each arm's body registered under the key its child rows carry
        # (the same body-from-registry doctrine, one arm per key — the
        # arms' bodies are
        # distinct by the route's own totality).
        if node.map_arms is not None:
            for tag, arm in node.map_arms.items():
                bodies[route_child_key(node.key, tag)] = arm.body
        if node.loop_spec is not None:
            # The loop attachment's declared type (the compile-visible
            # LoopSpec — the NodeDecl field is typed).
            spec = node.loop_spec
            loop_policies[node.key] = spec.on_exhausted
            if spec.on_exhausted == "escalate":
                candidate: StepBody = cast(
                    "StepBody", spec.escalation_body or default_escalation_body
                )  # Why: the escalation body's declared shape is the StepBody contract.
                if escalation_body is not None and escalation_body is not candidate:
                    raise DuplicateStepBodyError(
                        f"workflow {compiled.name!r} declares TWO loop "
                        f"escalation bodies ({node.key!r}'s differs from the "
                        f"first) — one escalation step per workflow "
                        f"({ESCALATION_STEP_KEY!r}); declare the same body or "
                        "fold them"
                    )
                escalation_body = candidate
                # keyed by the source node's step key — the children's parent (the read
        # surfaces resolve by the parent row's own step key; the durable leg is
        # the flow root's stamped workflow name).
        if node.map_aggregate is not None:
            aggregates[node.key] = node.map_aggregate
    if escalation_body is not None:
        bodies[ESCALATION_STEP_KEY] = escalation_body
        # registered under their own step keys (the emitted + fork-spawned
    # chain rows resolve their bodies from the registry; the chain's steps have
    # no compiled NodeDecl).

    for chain_decl in compiled.chains:
        chain = chain_decl
        for step_key, chain_step in chain.steps.items():
            if chain_step.body is not None:
                bodies.setdefault(step_key, cast("StepBody", chain_step.body))
    from taskq.workflows._effects import collect_terminal_effects

    for step_key, registered in collect_terminal_effects(compiled).items():
        if step_key in bodies and bodies[step_key] is not registered.effect.body:
            raise DuplicateStepBodyError(
                f"workflow {compiled.name!r} terminal-effect handler {step_key!r} collides "
                "with a different registered body"
            )
        bodies[step_key] = cast("StepBody", registered.effect.body)
    if bodies or aggregates or loop_policies:
        get_registry().register(
            WorkflowDef(
                name=compiled.name,
                bodies=bodies,
                # the decorator's declared (actor, queue) — the escalation
                # consumer rows' address (escalation_bindings reads this),
                # defaulted to the current values for the non-adopter.
                actor=compiled.def_actor,
                queue=compiled.def_queue,
                redact=compiled.redact,
                loop_policies=loop_policies,
                aggregates=aggregates,  # pyright: ignore[reportArgumentType]
            )
        )

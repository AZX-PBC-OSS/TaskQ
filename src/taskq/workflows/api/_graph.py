"""The flow API's wiring graph — :class:`Promise`, the fan-in/fan-out
combinators, and the compile-time recorder.

Plain types for data, ``Promise[T]`` for
wiring. A wiring function decorated with ``@app.workflow`` runs once under
the :class:`_Graph` recorder; its calls to :func:`step` / :func:`map` /
:func:`gather` / :func:`sink` / :func:`build` spell the DAG as DATAFLOW —
a promise consumed downstream is an edge; a call with several promise
arguments is the fan-in join. Nothing is stored about the tree: the graph
is SPELLED by the wiring, compiled fresh from the same module every time
(same module → same compile, byte-stable — the Mermaid golden's law).

``map`` returns a plain ``Promise[list[R]]`` over the
map's JOIN — never ``Promise[list[Promise[R]]]`` (the checker rejected the
nested shape — the checker's own recorded rejection).

The recorder is a ``ContextVar``, never a global: two apps compile
concurrently without seeing each other's wiring.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, MutableSequence, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    Final,
    Generic,
    TypeGuard,
    TypeVar,
    cast,
    get_args,
    get_origin,
    overload,
)

from pydantic import BaseModel

from taskq.actor_config import validate_capacity_owner
from taskq.constants import check_priority_domain
from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.workflows._policy import (
    ExecutionPolicy,
    ResolvedExecutionPolicy,
    declared_retry_kind,
    resolve_source_execution_policy,
)
from taskq.workflows._types import EdgeFailurePolicy, FiniteRetryKind, duration_seconds
from taskq.workflows.api._hints import (
    body_hint_namespaces,
    body_hints,
    ctx_input_reads,
    inner_fn,
    own_source,
)
from taskq.workflows.chain import Chain, ChainBarrierSummary

if TYPE_CHECKING:
    from typing import Never

    # the handle's type for the capacity-wiring helpers' annotations (the
    # runtime import stays function-local — the app module imports this
    # module).
    from taskq.workflows.api._app import WorkflowActor

    # _loop imports _graph's wiring verbs at runtime, so the import rides
    # TYPE_CHECKING here; the annotation is lazy (``from __future__ import
    # annotations``) and pyright binds it.
    from taskq.workflows.api._ctx import StepContext
    from taskq.workflows.api._loop import LoopSpec

__all__ = [
    "Exit",
    "GateDecl",
    "NodeDecl",
    "Promise",
    "RateLimitDecl",
    "RouteArm",
    "WorkflowBuildError",
    "active_graph",
    "build",
    "chain_barrier",
    "check_start_to_close_decl",
    "declared_exit_return",
    "gather",
    "map_source",
    "rate_limit_names",
    "reservation_names",
    "route",
    "route_child_key",
    "sink",
    "step",
    "unwrap_type_alias",
]

#: A step body: the coroutine the runner executes for one node —
#: ``await body(ctx, *decoded_parent_results)`` (the fan-in's decoded
#: args — decode-once; the bodies never see raw rows).
#:
#: the wiring verbs are generic over the body's result — :func:`step` is
#: ``step[R](body: Callable[..., Awaitable[R]]) -> Promise[R]`` (R is inferred
#: from the body's declared return — the promise carries the body's type);
#: :func:`gather` is ``gather[R](promises: list[Promise[R]]) ->
#: Promise[list[R]]`` (the join preserves the element type); :func:`build` is
#: ``build[R](result: Promise[R], *residuals: Promise[Never]) -> Promise[R]``
#: (a residual must be a produces-nothing handle — a body annotated ``->
#: NoReturn``; any real promise in the residual slot is the checker's error,
#: because :class:`Promise` is covariant and ``Never`` is the bottom type). The
#: verbs' bodies still take the decoded payload shapes — the wiring-site compat
#: between a producer's model and a consumer's param is the validator's face
#: (:func:`taskq.workflows.api._validate`'s ``E5-incompatible-consumer``); the
#: checker's face is the handle flow.
BodyFn = Callable[..., Awaitable[object]]


def is_workflow_actor(body: object) -> TypeGuard[WorkflowActor[..., object]]:
    """Narrow a wiring body to the erased ``WorkflowActor`` handle shape."""
    from taskq.workflows.api._app import WorkflowActor  # the cycle-break

    return isinstance(body, WorkflowActor)


#: A skip guard: ``Callable[[state], bool]``, called at
#: dispatch against the flow's state, never at
#: create time.
#:
#: deprecated for dispatch (the stringly face's defect, named honestly): this
#: face is stringly — the state it reads is decoded JSON dicts, and a
#: tag-keyed predicate ("skip unless mime == video") can drop an element
#: from every downstream arm and still let the run terminalize succeeded
#: having routed NOTHING — the exact silent drop the totality fence
#: exists to refuse). For
#: dispatch-by-type the taught face is the typed route
#: (:func:`route` — the union's members key the arms, a non-total route
#: is a build refusal (E15), and the no-match element dies loudly in
#: ``RouterNotTotal``). The predicate stays for the sibling-conditional
#: shapes it is honest for (an "only if X succeeded" dispatch) — never
#: for routing an element by what it is.
SkipPredicate = Callable[[dict[str, object]], bool]

#: the authoring union for the per-step admission terms: a primitive
#: instance, a plain name (resolved against the worker's registry — W2's
#: warning register when nothing registers it), or a keyed ref. The keyed ref's
#: concrete bucket is resolved per child — ``key_fn`` runs against each child's
#: declared payload at the fork/static-insert and the concrete name
#: (``f"{base_name}:{key}"``) is what stamps the row.
RateLimitDecl = str | KeyedRateLimitRef | TokenBucket | SlidingWindow


def refuse_cost_bearing_keyed_rate_limit(
    decls: tuple[RateLimitDecl, ...] | Sequence[RateLimitDecl], *, what: str
) -> None:
    """Refuse a workflow-declared keyed rate limit carrying a ``cost_fn``.

    A workflow row's admission terms are resolved to concrete bucket NAMES at
    fork/static-insert time and stamped on the row; the claim/flow gate then
    acquires those names with no payload. A ``cost_fn`` evaluated there could
    only be skipped (the payload is gone), silently charging the fixed 1.0
    instead of the declared cost. Variable cost is supported on the vanilla
    ``@actor`` dispatch path, which carries the validated payload to the
    acquire, so the declaration is refused here rather than silently
    mis-charged at claim time.
    """
    for entry in decls:
        if isinstance(entry, KeyedRateLimitRef) and entry.cost_fn is not None:
            raise WorkflowBuildError(
                f"{what}: KeyedRateLimitRef(base_name={entry.base_name!r}) "
                "declares a cost_fn — a workflow row is admitted by its "
                "resolved concrete bucket NAME, and the claim path has no "
                "payload to re-evaluate the per-job cost against, so it would "
                "silently charge 1.0 instead of cost_fn(payload). Declare "
                "variable-cost keyed limits on the @actor dispatch path, or "
                "drop cost_fn from this ref."
            )


def rate_limit_names(
    decls: tuple[RateLimitDecl, ...], *, what: str = "rate_limits"
) -> tuple[str, ...]:
    """The DECLARATION's concrete bucket NAMES — one stamp source: an
    instance contributes its ``.name`` (the registry's own
    normalization, ``acquire_for_actor``'s), a plain name passes
    through, and a keyed ref contributes no static name — its concrete
    bucket resolves per child from the child's own payload at the
    fork/static-insert (:func:`keyed_rate_limit_names`), so a declaration
    that cannot name a static bucket is admitted with its resolution
    deferred to the only site that holds the payload.

    A cost-bearing keyed ref is refused here (see
    :func:`refuse_cost_bearing_keyed_rate_limit`): this is the ordinary
    declaration door; route arms invoke the same refusal directly from
    :func:`_attach_route`, so every face fails where the author wrote it."""
    refuse_cost_bearing_keyed_rate_limit(decls, what=what)
    names: list[str] = []
    for entry in decls:
        if isinstance(entry, KeyedRateLimitRef):
            continue
        names.append(entry.name if isinstance(entry, TokenBucket | SlidingWindow) else entry)
    return tuple(names)


def _keyed_key_fn_arg(
    ref: KeyedRateLimitRef | KeyedReservationRef, payloads: Sequence[object], *, what: str
) -> BaseModel:
    """The keyed ref's ``key_fn`` argument: the child's DECLARED payload
    values (in the order the body's signature binds them) validated
    through the ref's ``payload_type`` — the registry's own conversion
    law (a same-type model instance passes through by identity, a
    different model re-validates through its dump, a raw dict validates
    directly); the first value the type validates provides the key. A
    persisted raw dict accepts both declared field names and aliases so
    inherited run input round-trips after ``encode_data_arg``. No value
    validates -> :class:`WorkflowBuildError` naming *what* (the
    step/child) — the fork's loud death, the row never lands
    half-stamped."""
    from pydantic import ValidationError

    for payload in payloads:
        if isinstance(payload, ref.payload_type):
            return payload
    last: ValidationError | None = None
    for payload in payloads:
        try:
            if isinstance(payload, BaseModel):
                return ref.payload_type.model_validate(payload.model_dump(by_alias=True))
            return ref.payload_type.model_validate(  # type: ignore[invalid-argument-type]  # Why: the raw-dict/raw-JSON arm; model_validate rejects non-dict shapes itself, the same boundary the registry's conversion runs.
                payload, by_name=True, by_alias=True
            )
        except ValidationError as exc:
            last = exc
    received = ", ".join(type(p).__name__ for p in payloads) or "no values"
    raise WorkflowBuildError(
        f"{what}: {type(ref).__name__}(base_name={ref.base_name!r})'s "
        f"payload_type={ref.payload_type.__name__} cannot validate this "
        f"child's payload ({received}) — a child whose key cannot resolve "
        "fails the fork loudly, never a half-stamped row"
    ) from last


def _keyed_concrete_name(
    entry: KeyedRateLimitRef | KeyedReservationRef, model: BaseModel, *, what: str
) -> str:
    """one keyed decl's concrete name for one child: ``key_fn`` runs
    against the validated model and the key re-runs the acquisition-path
    validation — a non-string/empty key, an over-length key, or a key
    outside the charset law is the child's LOUD refusal (the registry's
    own key law, mirrored here because the fork resolves without a
    registry)."""
    # The private constants' home owns the keyed charset/length law; the
    # workflows surface resolves the keys at the fork, before any
    # registry exists in the process.
    from taskq.constants import (  # pyright: ignore[reportPrivateUsage]  # Why: the constants' home's law — the fork resolves the keys before any registry exists in the process.
        _KEYED_KEY_RE,  # pyright: ignore[reportPrivateUsage]  # Why: the import's own line carries the private-usage boundary.
        _MAX_KEYED_KEY_LEN,  # pyright: ignore[reportPrivateUsage]  # Why: the same.
    )

    raw = entry.key_fn(model)  # type: ignore[arg-type]  # Why: key_fn is declared Callable[[BaseModel], str]; the arg is a validated instance of entry.payload_type (a BaseModel subclass) — the registry's own unsound-by-declaration contract.
    if not isinstance(raw, str) or not raw:  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: key_fn is caller code — its declared ``str`` return is verified at runtime, never trusted (the registry's own key law).
        raise WorkflowBuildError(
            f"{what}: {type(entry).__name__}(base_name={entry.base_name!r})'s "
            f"key_fn returned a non-string or empty key for this child's "
            "payload — the child's concrete name cannot resolve, the fork "
            "refuses loudly (never a half-stamped row)"
        )
    if len(raw) > _MAX_KEYED_KEY_LEN:
        raise WorkflowBuildError(
            f"{what}: {type(entry).__name__}(base_name={entry.base_name!r})'s "
            f"key_fn returned a key of length {len(raw)} for this child's "
            f"payload, past the maximum of {_MAX_KEYED_KEY_LEN} — the "
            "child's concrete name cannot resolve, the fork refuses loudly "
            "(never a half-stamped row)"
        )
    if not _KEYED_KEY_RE.match(raw):
        raise WorkflowBuildError(
            f"{what}: {type(entry).__name__}(base_name={entry.base_name!r})'s "
            f"key_fn returned key {raw!r} for this child's payload, outside "
            "the allowed set [A-Za-z0-9_\\-:.] — the child's concrete name "
            "cannot resolve, the fork refuses loudly (never a half-stamped row)"
        )
    return f"{entry.base_name}:{raw}"


def keyed_rate_limit_names(
    decls: tuple[RateLimitDecl, ...], payloads: Sequence[object], *, what: str = "rate_limits"
) -> tuple[str, ...]:
    """The KEYED decls' concrete bucket names, resolved from one child's
    declared payload values — the per-child stamp source: each
    :class:`KeyedRateLimitRef`'s ``payload_type`` validates the values
    (in the order the body's signature binds them; see
    :func:`_keyed_key_fn_arg`), ``key_fn`` derives the key, and the key
    re-runs the acquisition-path validation. A payload that fails
    validation raises :class:`WorkflowBuildError` naming *what* (the
    child) — the fork dies loudly, the row never lands half-stamped."""
    names: list[str] = []
    for entry in decls:
        if not isinstance(entry, KeyedRateLimitRef):
            continue
        model = _keyed_key_fn_arg(entry, payloads, what=what)
        try:
            names.append(_keyed_concrete_name(entry, model, what=what))
        except WorkflowBuildError:
            raise
        except Exception as exc:
            raise WorkflowBuildError(
                f"{what}: {type(entry).__name__}(base_name={entry.base_name!r})'s "
                f"key_fn could not resolve this child's key from its payload "
                f"({type(exc).__name__}: {exc}) — a child whose key cannot "
                "resolve fails the fork loudly, never a half-stamped row"
            ) from exc
    return tuple(names)


def check_start_to_close_decl(value: object, *, what: str = "") -> None:
    """the DEADLINE DECLARATION'S DOOR (the vanilla ``@actor``'s own law,
    actor.py's type+domain check — stated once, called at the
    resolution chain's every declaration site: ``@app.actor``'s, the
    wiring verb's, the arm's): the bound is a POSITIVE
    :class:`datetime.timedelta` — a bare number is the refused
    declaration (never a seconds-silent-coercion), a zero or negative
    bound the refused domain. ``None`` rides (nothing declared — the
    row's column NULL, the worker's default at the enforcement).

    The refusal is the VANILLA's own ValueError (the same class
    ``taskq.actor`` raises for the same kwarg — one law, one class at
    every layer that accepts the declaration, the priority domain's own
    convention)."""
    if value is None:
        return
    if not isinstance(value, timedelta):
        raise ValueError(
            f"{what} start_to_close must be a timedelta, got "
            f"{type(value).__name__} {value!r} — the declared bound is a "
            "duration, never a bare number"
        )
    if value <= timedelta(0):
        raise ValueError(
            f"{what} start_to_close must be > 0, got {value!r} — a deadline "
            "that expires on arrival is the refused domain (the vanilla "
            "@actor's own law)"
        )


def reservation_names(decls: tuple[object, ...], *, what: str = "reservations") -> tuple[str, ...]:
    """The CAPACITY DECLARATION's concrete reservation NAMES ('s
    loud door — ``rate_limit_names``' own pattern): a
    :class:`ConcurrencyReservation` instance contributes its ``.name``, a
    plain name (``str`` — the vanilla face's registry-name shape) passes
    through, and a :class:`KeyedReservationRef` contributes no static
    name — its concrete reservation resolves per child from the child's
    own payload at the fork/static-insert
    (:func:`keyed_reservation_names`), so a declaration that cannot name
    a static bucket is admitted with its resolution deferred to the only
    site that holds the payload."""
    names: list[str] = []
    for entry in decls:
        if isinstance(entry, ConcurrencyReservation):
            names.append(entry.name)
        elif isinstance(entry, str):
            names.append(entry)
    return tuple(names)


def keyed_reservation_names(
    decls: tuple[object, ...], payloads: Sequence[object], *, what: str = "reservations"
) -> tuple[str, ...]:
    """The KEYED capacity decls' concrete reservation names, resolved
    from one child's declared payload values —
    ``keyed_rate_limit_names``' own law on the strict-cap face:
    ``payload_type`` validates, ``key_fn`` derives, the key re-runs the
    acquisition-path validation, and a payload that cannot resolve
    raises :class:`WorkflowBuildError` naming *what* (the child) — the
    fork dies loudly, never a half-stamped row."""
    names: list[str] = []
    for entry in decls:
        if not isinstance(entry, KeyedReservationRef):
            continue
        model = _keyed_key_fn_arg(entry, payloads, what=what)
        try:
            names.append(_keyed_concrete_name(entry, model, what=what))
        except WorkflowBuildError:
            raise
        except Exception as exc:
            raise WorkflowBuildError(
                f"{what}: {type(entry).__name__}(base_name={entry.base_name!r})'s "
                f"key_fn could not resolve this child's key from its payload "
                f"({type(exc).__name__}: {exc}) — a child whose key cannot "
                "resolve fails the fork loudly, never a half-stamped row"
            ) from exc
    return tuple(names)


def _refuse_unbound_keyed_reservations(source_node: object, *, what: str) -> None:
    """The fan-out source's reservation-cohort door: the source's
    declared reservations stamp the source's own row (resolved once at
    create — the run's input and the source step's declared args) and
    the fork's children RIDE the source row's already-resolved names —
    one concrete bucket for the run. A keyed reservation whose
    ``payload_type`` binds NONE of the source step's declared data args
    cannot resolve on that face: the per-item shape it implies (each
    child its own bucket) is not what the cohort law stamps, so the
    declaration refuses here, at the wiring, with the rule stated."""
    declared = [arg for kind, arg in getattr(source_node, "args", ()) if kind == "d"]
    for entry in getattr(source_node, "reservations", ()):
        if not isinstance(entry, KeyedReservationRef):
            continue
        if not any(isinstance(arg, entry.payload_type) for arg in declared):
            raise WorkflowBuildError(
                f"{what}: a KeyedReservationRef(base_name={entry.base_name!r}, "
                f"payload_type={entry.payload_type.__name__}) does not bind any "
                "declared payload of the source step. THE RULE: a fan-out "
                "source's children RIDE the source row's already-resolved "
                "reservation names — one concrete bucket per RUN, resolved "
                "from the run's input and the source step's declared args "
                "(the run-scoped inheritance). Bind the ref to the source "
                "step's declared payload (payload_type= the declared arg's "
                "model), or declare the per-item cap as a keyed rate limit "
                "on the map (rate_limits=), which resolves per child."
            )


def _refuse_skipped_fan_out_source(source_node: object, *, what: str) -> None:
    """The fan-out source's dispatch-skip door: a ``skip=`` predicate on
    the node a map or route forks FROM refuses here, at the wiring.

    The skip path finalizes the source ``succeeded`` with
    ``{"skipped": true}`` and never spawns the derived
    ``<source>.join`` the fork owns — the source's row terminalizes, the
    join row never exists, and a downstream consumer waits on a join
    that cannot come (reserved ``deps_pending``, zero incoming edges).
    The run then stands wedged ``running`` forever with no error row
    anywhere, and a TERMINAL map (``build(mapped)``) reads
    ``succeeded`` over a ``result()`` of ``None``. A skip is a per-node
    guard, never a way to cancel a fan-out: return ``[]`` from the
    source body when there is nothing to fan out (the born-zero join
    fires immediately with the honest empty list), or move ``skip=``
    onto a step that does not fork."""
    if getattr(source_node, "skip", None) is None:
        return
    raise WorkflowBuildError(
        f"{what} declares a skip= predicate on its source node — the "
        "combination is refused: the dispatch-time skip finalizes the "
        "source succeeded WITHOUT spawning the fork, so the derived "
        "'<source>.join' row never exists, the downstream consumer waits "
        "on it forever (the run stands wedged 'running' with no error row "
        "anywhere), and a terminal map reads succeeded over a result of "
        "None. Return [] from the source body when there is nothing to "
        "fan out (the empty join fires immediately with the honest []), "
        "or move skip= onto a step that does not fork."
    )


def _capped_handle_of(body: object) -> WorkflowActor[..., object] | None:
    """The wired body's ``WorkflowActor`` handle WHEN it carries capacity
    terms (the subject — "a capped body"); ``None`` when the body is
    bare or the handle declares no terms.

    An owner declaration IS a
    capacity declaration — a handle carrying ``capacity_owner="code"``
    with no caps is RETURNED (wired owner-only at the honoring sites,
    refused NAMED at the dropping sites), never the zero-signal no-op
    the pre-fix predicate was."""
    if not is_workflow_actor(body):
        return None
    if (
        body.max_concurrent is not None
        or body.reservations
        or body.result_ttl is not None
        or body.capacity_owner != "operator"
    ):
        return body
    return None


def _same_reservation_names(a: tuple[object, ...], b: tuple[object, ...]) -> bool:
    """Whether two reservation DECLARATIONS name the same buckets (the
    collect's name-keyed identity — never instance identity, the name-keyed
    law: equal configs on different instances are one bucket)."""
    names_a = reservation_names(tuple(a), what="reservations")
    names_b = reservation_names(tuple(b), what="reservations")
    return names_a == names_b


def _wire_handle_terms_into_node(
    node: NodeDecl, handle: WorkflowActor[..., object], *, what: str
) -> None:
    """the HANDLE'S TERMS FLOW at the map/route attachment (the same law
    ``step()`` keeps): a capped handle wired where the placement KEEPS
    the node's actor fills the node's UNSET term slots — the children
    share the node's cohort and ``actor_config`` is keyed by actor (one
    capacity per actor, the estate's own law). A term the node ALREADY
    declares at a DIFFERENT value is the capacity conflict, named at the
    wiring — never a silent drop, never a silent overwrite.

    The handle's ``capacity_owner``
    is a carried VALUE (every handle has one — the default "operator" is
    the value, not an absence), so it flows UNCONDITIONALLY: the node's
    unset face ("operator") adopts the handle's; a node already carrying
    a DIFFERENT owner (a code-owned step handle met by a default-owner
    map/route body on one cohort) is the named conflict — one cohort,
    one owner. An OVERRIDING route arm never reaches here (its
    placement drops the terms — ``_uncovered_handle_terms`` demands the
    arm's own re-declaration, the per-arm thread)."""
    conflicts: list[str] = []
    if node.capacity_owner != handle.capacity_owner:
        # The adopt: the unset node ("operator") takes the handle's face.
        # The conflict: the node already carries a different owner.
        if node.capacity_owner == "operator":
            node.capacity_owner = handle.capacity_owner
        else:
            conflicts.append(
                f"capacity_owner: {node.capacity_owner!r} vs the handle's {handle.capacity_owner!r}"
            )
    if handle.max_concurrent is not None:
        if node.max_concurrent is None:
            node.max_concurrent = handle.max_concurrent
        elif node.max_concurrent != handle.max_concurrent:
            conflicts.append(
                f"max_concurrent: {node.max_concurrent!r} vs the handle's {handle.max_concurrent!r}"
            )
    if handle.reservations:
        if not node.reservations:
            node.reservations = tuple(handle.reservations or ())
        elif not _same_reservation_names(node.reservations, tuple(handle.reservations or ())):
            # the reservation instances have no __repr__ — rendering them raw
            # gives the operator two pointers and no bucket. The conflict's
            # terms are the names (the same identity the comparison itself keys
            # on).
            conflicts.append(
                f"reservations: {reservation_names(node.reservations, what='reservations')!r} "
                "vs the handle's "
                f"{reservation_names(tuple(handle.reservations or ()), what='reservations')!r}"
            )
    if handle.result_ttl is not None:
        if node.result_ttl is None:
            node.result_ttl = handle.result_ttl
        elif node.result_ttl != handle.result_ttl:
            conflicts.append(
                f"result_ttl: {node.result_ttl!r} vs the handle's {handle.result_ttl!r}"
            )
    if conflicts:
        raise WorkflowBuildError(
            f"{what}: the wired handle's capacity terms conflict with the "
            f"node's own declaration ({'; '.join(conflicts)}) — actor_config "
            "is keyed by actor (one capacity per actor, the estate's own "
            "law): give the differing placement its own actor name."
        )


def _uncovered_handle_terms(arm: RouteArm[object], handle: WorkflowActor[..., object]) -> list[str]:
    """The capped handle's terms the arm's own declaration does not
    re-declare (the refusal list — the terms the placement override
    would drop)."""
    uncovered: list[str] = []
    if handle.max_concurrent is not None and arm.max_concurrent is None:
        uncovered.append(f"max_concurrent={handle.max_concurrent!r}")
    if handle.reservations and not arm.reservations:
        uncovered.append("reservations")
    if handle.result_ttl is not None and arm.result_ttl is None:
        uncovered.append(f"result_ttl={handle.result_ttl!r}")
        # the override drops the handle's owner exactly like the caps — the arm's
    # own declaration carries it (the per-arm thread; the projection reads the
    # arm's field), and a missing/differing one is the named refusal, never the
    # silent drop.
    if handle.capacity_owner != "operator" and arm.capacity_owner != handle.capacity_owner:
        uncovered.append(f"capacity_owner={handle.capacity_owner!r}")
    return uncovered


class WorkflowBuildError(TypeError):
    """The wiring itself is malformed: refused at compile, before any row
    exists."""


class Exit[T]:
    """Typed early-exit sentinel: a body returns ``Exit(payload)`` to
    terminal-succeed the node immediately with a typed result, so the
    workflow's answer is decided and the remaining downstream graph does not
    run.

    * The runner unwraps it: the exited node terminal-succeeds with the
      exit's payload as its typed result (a plain ``T`` return is the data
      result; sentinels appear only where the body's control flow says so).
      Every non-terminal downstream node is then marked skipped in the record:
      it succeeds with ``{"skipped": true, "exit_from": <node>}``, so the
      record never lies about the nodes that did not get to run. Absorbing
      joins fan in the typed skip item; a skip is not an attempt and has zero
      ledger rows. All rows terminal means the derivation reports the workflow
      complete.
    * The ledger records it: the exited node's own ledger terminal carries the
      exit marker on the recorded result.
    * The type surface: a body whose return annotation promises ``Exit[DoneT]``
      but returns a bare value (or a bare ``return``) is a checker error,
      because the sentinel is the annotation's only valid return. A bare ``T``
      return is the data result under a ``T`` annotation.

    An ``Exit`` falling off the graph (returned but never reaching a downstream
    consumer) is a residual error: E2's rule owns the unconsumed promise, while
    the runner's unwrap owns the reached one."""

    __slots__ = ("payload",)

    def __init__(self, payload: T) -> None:
        self.payload = payload


_RouteArmResult = TypeVar("_RouteArmResult", covariant=True)


@dataclass(frozen=True, slots=True)
class RouteArm(Generic[_RouteArmResult]):  # noqa: UP046  # Why: explicit covariant TypeVar keeps the arm's result union inferable on both pinned checkers; PEP 695 variance markers are stub-only.
    """One typed route arm: the arm's body, a per-arm placement override
    (``processA`` on the gpu queue, ``processB`` on the io queue), and per-arm
    admission terms (``rate_limits=[TokenBucket(...)]``; "5 concurrent" is
    not "50/min" under varying latency). The generic ``R`` is the arm body's
    declared return, and the route's join promise solves its
    ``Promise[list[R]]`` to the union of the arms' returns (the typed sum). A
    bare ``Callable`` arm (no placement) is accepted at the verb and
    normalized to ``RouteArm(body=fn)``: the placement defaults to the route's
    own ``queue=`` and the source's actor.

    ``priority=None`` means the arm does not override, so the source node's
    priority resolution applies; the arm may raise or lower it freely, and
    the derived join keeps the source's value. ``capacity_owner`` is the
    arm's own declaration and is never inherited by the other arms or the
    join."""

    body: Callable[..., Awaitable[_RouteArmResult]]
    #: ``None`` = the source node's actor (the route carries no actor of
    #: its own — the arms override down from the source, never up).
    actor: str | None = None
    #: ``None`` = the route's declared queue (the verb's ``queue=``).
    queue: str | None = None
    #: The arm's children's admission terms (the admission terms): the fork stamps
    #: the buckets' names onto the child rows' metadata; the claim path
    #: acquires them through the same registry + the same denial path
    #: the queue-concurrency fence rides (one mechanism, the authoring
    #: face added). ``()`` = the arm declares no bucket.
    rate_limits: tuple[RateLimitDecl, ...] = ()
    #: a capped handle wired under an actor override must have its terms
    #: re-declared here — the arm's cohort projects the arm's own terms, never
    #: the handle's. The fields are the node surface's own (``max_concurrent``
    #: / ``reservations`` / ``result_ttl``; ``max_pending`` is off the wf
    #: surface).
    max_concurrent: int | None = None
    reservations: tuple[object, ...] | list[object] | None = ()
    result_ttl: timedelta | float | None = None
    #: the arm's children's rows land at this value in the ``jobs.priority``
    #: column — the claim SQL's ``priority desc`` then serves them ahead of the
    #: default-0 backlog. ``None`` = the arm does not override: the source
    #: node's resolution applies (the arm overrides down from the source, never
    #: up — the placement law's own arithmetic). not an actor_config axis (the
    #: column is the row's own, never the cohort's), so the arm's priority
    #: needs no one-cap-per-actor conflict law.
    priority: int | None = None
    #: the arm's children's rows land at this value in the row's existing
    #: ``jobs.start_to_close`` column, and the runner's body enforcement reads
    #: the row — the deadline fires on the arm's children at this bound.
    #: ``None`` = the arm does not override: the source node's resolution
    #: applies (the arm overrides down from the source, never up — the
    #: placement law's own arithmetic, the priority field's own shape).
    start_to_close: timedelta | None = None
    #: an overriding arm's body handle carrying ``capacity_owner="code"`` must
    #: be re-declared here (the handle's owner would be dropped by the
    #: placement override — the refusal names it); the projection reads this
    #: field onto the arm's effective cohort. per-arm, never folded into the
    #: source node: the other arms and the join must not inherit it (the join
    #: stays at the source's terms). Declare it only on an overriding arm — a
    #: no-override arm's cohort inherits the handle's flow, and a redundant
    #: declaration here enters the projection's one-cap comparison.
    capacity_owner: str = "operator"

    def __post_init__(self) -> None:
        # the accepted spellings become the stored forms before any reader sees
        # them — ``None`` reservations are the nothing-reserved arm (the
        # tuple), and a ``timedelta`` result_ttl is the seconds number the
        # projection's column and every reader of it expect.
        if self.reservations is None:
            object.__setattr__(self, "reservations", ())
        else:
            object.__setattr__(self, "reservations", tuple(self.reservations))
        object.__setattr__(self, "result_ttl", duration_seconds(self.result_ttl))


@dataclass(frozen=True, slots=True)
class GateDecl:
    """A node's declared hold gate (the compile carries it and the hold
    machinery runs it): the signal types the body waits on and the deadline
    policy. The declaration is what the Mermaid render's ``[(hold)]`` nodes
    and the validate warning ("a workflow that waits forever on a human")
    read, so the gate is compile-visible rather than discovered at runtime.

    Timer-policy semantics: ``on_timeout="fail"`` returns the closed union's
    ``Expired`` value rather than raising; bodies that want a failure raise
    :class:`taskq.exceptions.SignalTimeoutError` when matching ``Expired``.
    Other arms (``resume_with_default`` / ``escalate``) are recorded on the
    declaration for compile-time surfaces such as Mermaid without introducing
    a second runtime path.

    The double-timeout precedence divides the declaration across two places,
    and W4 enforces it where statically readable:

    * ``GateDecl.timeout_s`` feeds the compile surfaces only: the Mermaid
      render's hold-node deadline and W1's eternal-wait warning. It never arms
      the runtime.
    * The wait site's ``ctx.wait_signal(..., timeout_s=...)`` arms the runtime
      expiry (the hold row's ``expires_at``). When the two disagree, the
      wait's value wins on the rows, so keep them equal on purpose."""

    name: str
    payload_models: tuple[type[BaseModel], ...]
    timeout_s: timedelta | float | None = None
    on_timeout: str = "fail"


@dataclass(slots=True)
class NodeDecl:
    """One node of the spelled graph (the compile-time shape; the runner
    lowers it into the engine's ``NodeSpec`` / ``ForkSpec`` rows)."""

    key: str
    actor: str
    queue: str
    body: BodyFn | None
    parents: tuple[str, ...] = ()
    #: The wiring's argument sources, in signature ORDER — ``("p", key)``
    #: for a promise (resolved to that parent's decoded result at run
    #: time), ``("d", value)`` for plain data (rides the row's payload).
    #: This is the v1 wiring rule: argument ORDER is signature ORDER.
    args: tuple[tuple[str, object], ...] = ()
    #: The declared failure policy on this node's incoming edges (the
    #: JOIN-FAILURE-POLICY duality): required (fail_closed)
    #: default; the timeout arm resolves per the same policy.
    on_failure: str = "fail_closed"
    max_attempts: int = 3
    retry_kind: FiniteRetryKind | None = None
    skip: SkipPredicate | None = None
    gates: tuple[GateDecl, ...] = ()
    #: the claim path acquires these buckets before the body runs — the vanilla
    #: ``@actor``'s ``rate_limits=`` face on the workflow surface, the same
    #: registry, the same denial-snooze path. The fork's children carry the
    #: map's (``map_rate_limits``) / the arm's (``RouteArm.rate_limits``).
    rate_limits: tuple[RateLimitDecl, ...] = ()
    #: the node's capacity terms. The projection carries them
    #: into the cohort's ``ActorConfig`` (seed-only, operator-owned
    #: thereafter; an undeclared term projects UNSET, so
    #: ``capacity_owner="code"`` preserves the stored value); the fork's
    #: children inherit the source's terms unless the arm overrides. NB:
    #: ``max_pending`` is deliberately not on this surface (the engine's
    #: inserts bypass the enqueue admission and the claim SQL cannot bound a
    #: backlog without wedging it, so the knob was dead; removal is the honest
    #: scope).
    max_concurrent: int | None = None
    reservations: tuple[object, ...] = ()
    result_ttl: float | None = None
    #: the node's rows land at this value in the ``jobs.priority`` column; the
    #: dispatch claim's ``priority DESC`` (the same ORDER BY the vanilla rows
    #: obey) then serves them ahead of the default-0 backlog. The RESOLUTION
    #: LAW per row, first non-None wins: the explicit per-call
    #: (``create_flow``/``run`` ``priority=``) > this declaration > the actor
    #: handle's (folded in at the wiring when this is None) > the column
    #: default. The map's children + the route's arms resolve through the SAME
    #: law (the arms override DOWN from the source). ``None`` = nothing
    #: declared — the column default applies, the pre-fix byte-identical shape.
    #: NOT an actor_config axis (the column is the row's own, never the
    #: cohort's — the vanilla ``ActorRef.priority`` rides the ref and the
    #: enqueue, never the config row either), so two steps of one actor may
    #: declare different priorities with no conflict law.
    priority: int | None = None
    #: the node's rows land at this value in the row's existing
    #: ``jobs.start_to_close`` column (nullable, no default —
    #: migrations/01.00.00_01:85), and the runner's body enforcement reads the
    #: row (the same ``_enforce_start_to_close`` the vanilla consumer runs —
    #: preserving the body-TimeoutError vs deadline split, unwind budget, and hostile-finally handling). the resolution law per row, first non-``None`` wins: this
    #: declaration > the actor handle's (folded in at the wiring when this is
    #: None) > the row's NULL > the worker's ``default_start_to_close`` (the
    #: enforcement-time fallback — the ``_effective_start_to_close`` chain's
    #: own tail). The map's children + the route's arms resolve through the
    #: same law (the arms override down from the source; the join stays the
    #: source's own cohort). ``None`` = nothing declared — the column NULL, the
    #: pre-fix byte-identical row. not an actor_config axis (the deadline is
    #: the row's own, never the cohort's — two steps of one actor may declare
    #: different bounds with no conflict law).
    start_to_close: timedelta | None = None
    #: "operator" (the default) keeps the estate's seed-only law; "code" makes
    #: the config sync rewrite an explicitly declared cohort
    #: max_concurrent/result_ttl from the projected literal on every boot. The
    #: projection carries it into the cohort's ``ActorConfig``.
    capacity_owner: str = "operator"
    #: The compile's node discriminator. Exactly six values are assigned:
    #: ``"step"`` (the default), ``"gather"``, ``"map_join"``,
    #: ``"chain_source"``, ``"chain_barrier"`` and ``"loop"``. ``"map_source"``
    #: is NOT one of them: ``map_item is not None`` is the map-source marker
    #: (the runner's fork decision reads it). ``is_fork_spawned_join`` below is
    #: the single predicate for the ``"map_join"`` row the static insert
    #: skips and the fork builders refuse to name as a consumer.
    kind: str = "step"
    # a pydantic model the node's ``ctx.progress`` data emissions must satisfy.
    # On a map source the declaration reaches the children (the ``<src>.item``
    # keys resolve it through their source).
    progress_schema: type[BaseModel] | None = None
    # the per-item body + the children's placement/policy. ``map_item is not
    # None`` is the map-source marker (the runner's fork decision reads it).
    map_item: BodyFn | None = None
    map_queue: str = "default"
    map_max_attempts: int = 3
    map_on_failure: str = "fail_closed"
    #: the map/route join's ``child_driven`` shape — past
    #: :data:`MAX_FAN_IN_PER_JOIN` the fork's join counts its terminal children
    #: FROM the edge ledger at fire time (the counter-as-cache never trusted;
    #: ``metadata.join_shape`` records the choice). ``False`` (the default)
    #: keeps the bounded declared- edge shape the bound exists to protect.
    map_child_driven: bool = False
    #: The map's children's admission terms (the admission terms — the plain map's
    #: face; the typed route's arms carry their own on the RouteArm).
    map_rate_limits: tuple[RateLimitDecl, ...] = ()
    # the arms dict keyed by the source's union members' type tags
    # (``module.qualname`` — the chain's ``type_tag``), each arm the body + its
    # per-arm placement override. ``map_arms is not None`` is the route-source
    # marker (the runner's fork decision reads it; it and ``map_item`` are
    # mutually exclusive — a node finalizes once, one fork). The route is a map
    # attachment: the same join/carrier fields below carry the fork spec. The
    # arm's R is erased to ``object`` at the attachment (the arms' returns are
    # the join's union — the sum rides the promise's static type, never the
    # decl's field).
    map_arms: dict[str, RouteArm[object]] | None = None
    # the map's read-side aggregate (the declared pure
    # fn over the children's result rows — evaluated at read time, never
    # a blocking fan-in (the dataflow-only fence).
    map_aggregate: Callable[[list[Any]], object] | None = None
    # the loop node's spec + the iteration body + the awaited until-predicate.
    # ``loop_spec is not None`` is the loop-node marker. typed (the lazy-Any
    # correction): the spec is the loop module's own declared dataclass — the
    # validator and the runner consume the field's type, never an object-shaped
    # cast.
    loop_spec: LoopSpec | None = None
    loop_body: BodyFn | None = None
    loop_until: Callable[[], Awaitable[bool]] | None = None
    # a chain source node owns its declared Chain — the chain's step rows exist
    # only from the emit onward (no NodeDecl); the runner resolves their routes
    # from the compiled workflow's chains. ``chain is not None`` is the source
    # marker.
    chain: object | None = None
    #: The ``chain_source`` node key a ``chain_barrier`` waits on
    #: (``None`` for every other kind). The barrier is NOT wired as a child
    #: edge of the source: its reservation is the barrier's own metadata, so
    #: the source promise is consumed here in the dataflow's sense only. The
    #: field is the graph's one record of which chain the barrier drains;
    #: validation, exit descent and the Mermaid wait edge read it.
    barrier_source: str | None = None
    #: The fully resolved source policy. Chain steps use Chain.resolved_policy.
    execution_policy: ResolvedExecutionPolicy | None = None
    # the node's result may serve a later run over the same body + the same
    # input (the temporal dedup — the arbiter owns the concurrent one). Default
    # off: the cache is a decision, never a surprise. ``cache_ttl`` is the
    # in-DB expiry's seconds (``None`` = the cache module's 24h default); the
    # wiring face refuses a TTL without the opt-in and a non-positive TTL.
    cache: bool = False
    cache_ttl: float | None = None
    #: The compile-time result type resolved from the declaration's return
    #: annotation (a step's body, a loop's ``Done`` payload, or a join's
    #: element list). Fork override validation reads it to validate a
    #: replacement value before any write transaction opens.
    result_type: object = None

    @property
    def waits_on(self) -> tuple[str, ...]:
        """Every declaration-level node this node waits on: its parents plus,
        for a ``chain_barrier``, the ``chain_source`` its reservation drains
        (which deliberately has no ``wf_edge``). Row-derived readers keep
        ``CompiledWorkflow.parents_of``, which is edge-only by contract.
        """
        if self.barrier_source is None:
            return self.parents
        return (*self.parents, self.barrier_source)

    @property
    def is_fork_spawned_join(self) -> bool:
        """True when this node's row is written by its SOURCE's fork, not by
        the static insert: the one spelling of the question the static node
        pass (both loops) and both fork builders ask.

        The static pass must not pre-insert such a node (its source's fork
        writes the row) and the fork's consumer list must not name it (its
        own fork writes the nested one) — two behaviours, one fact. Today
        exactly ``kind == "map_join"``; a future derived-join kind decides
        here, once, instead of drifting across four call sites.
        """
        return self.kind == "map_join"

    @property
    def is_fan_out_source(self) -> bool:
        """True when this NODE carries a fork-spawning attachment — the
        node-local half of the question.

        Today exactly ``map_item is not None or map_arms is not None`` (the
        two are mutually exclusive — a node finalizes once, one fork); a
        future fork-spawning attachment decides here, once, instead of
        drifting across call sites. This property cannot see the graph, so
        it cannot tell that a cleared attachment's derived ``map_join``
        decl still names this node as its parent: the validator's re-proof
        and the runner's fail-closed guard ask
        :meth:`CompiledWorkflow.is_fan_out_source`, which consults both
        this property and the derived join's parent edge.
        """
        return self.map_item is not None or self.map_arms is not None


class Promise[T_co]:
    """The wiring handle to one node's future result.

    A promise is created only by the recorder (``step``, ``map``, or
    ``gather``), never constructed directly. The data type travels on the
    promise, where the compile's compatibility rule reads it, never through a
    runtime cast.

    The type parameter is covariant because it appears in no method signature:
    a promise is only ever read through, with its result flowing downstream,
    never written. The checkers therefore infer covariance, so
    ``Promise[Report]`` is a ``Promise[object]``, and a consumer declaring
    ``Promise[Config]`` rejects ``Promise[Report]`` (the contravariant-consumer
    rejection, which is the handle-flow compatibility face). The same
    covariance is what makes :func:`build`'s ``Promise[Never]`` residual slot
    refuse every real promise.
    """

    __slots__ = ("_data_type", "_graph", "_key")

    def __init__(self, key: str, data_type: object, graph: BuildGraph) -> None:
        self._key = key
        self._data_type = data_type
        self._graph = graph

    @property
    def key(self) -> str:
        """The producing node's key (the edge's parent side)."""
        return self._key

    @property
    def graph(self) -> BuildGraph:
        """The recorder this promise belongs to (the verbs' public backlink;
        the gather resolves its home graph through it)."""
        return self._graph

    @property
    def data_type(self) -> object:
        """The declared data type (the wiring's typing story)."""
        return self._data_type

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"<Promise {self._key}: {self._data_type!r}>"


class BuildGraph:
    """The recorder: nodes added by the wiring verbs while a build
    function runs; compiled into a :class:`CompiledWorkflow` when it
    returns."""

    def __init__(self) -> None:
        self.nodes: dict[str, NodeDecl] = {}
        self.sunk: tuple[str, ...] = ()
        self.terminal: str | None = None
        self.chains: list[Chain] = []
        self._auto_counter: dict[str, int] = {}
        #: The cross-graph smuggles recorded by the wiring verbs
        #: (the smuggle class): ``(consumer_key, parent_key)`` pairs
        #: wired from a promise whose home graph is not this recorder.
        #: The verbs record (never raise mid-build — the report is
        #: one-pass); validate rejects (``E7-cross-graph-promise``,
        #: error — the graph cannot run). The refused shape: a foreign
        #: promise wired under a colliding key builds a silently wrong
        #: edge to this app's own same-named node.
        self.smuggles: tuple[tuple[str, str], ...] = ()
        #: The WorkflowDef's own placement: the ``@app.workflow``
        #: decorator's declared (actor, queue) — set at compile before
        #: the build fn runs, so the loop's fallback placement (the
        #: wiring verbs read it mid-build) resolves the same cohort the
        #: definition's own rows (the escalation consumer rows) stamp.
        #: ``None`` = no placement declared — every fallback keeps its
        #: current default.
        self.declared_actor: str | None = None
        self.declared_queue: str | None = None

    def record_smuggle(self, consumer_key: str, parent_key: str) -> None:
        """One foreign-promise wiring recorded (the validate report's
        subject; the build completes — the run is what refuses)."""
        self.smuggles = (*self.smuggles, (consumer_key, parent_key))

    def auto_key(self, base: str) -> str:
        """A stable unique key for anonymous nodes (``gather[0]``...)."""
        n = self._auto_counter.get(base, 0)
        self._auto_counter[base] = n + 1
        return base if n == 0 else f"{base}:{n}"

    def add(self, node: NodeDecl) -> None:
        # The engine's reserved run-root marker is not a user node key: a
        # ``__flow__`` step row is excluded from the dispatch fence
        # (``step_key <> '__flow__'``) and from the nodeless-root reap's
        # node-existence check, so a node sharing it wedges the run and
        # then fails it under a false "create was not atomic" story.
        # Refused here, in the one place every wiring verb adds a node
        # (step, loop, chain_source, ...), so no verb can re-open the door.
        if node.key == "__flow__":
            raise WorkflowBuildError(
                f"node key {node.key!r} is the engine's reserved run-root marker "
                "(step_key = '__flow__'): a node sharing it is never claimed and "
                "is invisible to the nodeless-root reap, so the run wedges and "
                "then fails under a false cause; rename the node"
            )
        if node.key in self.nodes:
            raise WorkflowBuildError(
                f"node {node.key!r} is declared twice in one workflow — a "
                "step key is the ledger's identity, never a shadow"
            )
        # A registered chain's step keys are node keys too, but they live in
        # ``self.chains`` and never in ``self.nodes`` — so the ``key in
        # self.nodes`` check above cannot see them, and ``chain_source``'s own
        # clash check runs BEFORE the chain is registered, against the nodes
        # declared so far. A node wired AFTER the chain therefore shadowed one
        # of its step keys silently. The runner resolves a claimed row through
        # the chain router by step key, so the shadow misroutes one of the two:
        # the chain's records execute the static body, or the static node's own
        # row is finalized as a chain step and its fork is discarded — and a
        # barrier over that chain counts the static node's rows among
        # ``wf_barrier_steps``. Refused here, in the one place every wiring verb
        # adds a node, so no verb can re-open the door (the ``__flow__`` guard's
        # own rationale).
        if any(node.key in chain.steps for chain in self.chains):
            raise WorkflowBuildError(
                f"node {node.key!r} shadows a declared chain's step key — a "
                "step key is the ledger's identity, never a shadow; rename the "
                "node or the chain step"
            )
        self.nodes[node.key] = node


_active: ContextVar[BuildGraph | None] = ContextVar("wf_build_graph", default=None)


def active_graph() -> BuildGraph:
    """The recorder of the RUNNING build function; error outside one."""
    graph = _active.get()
    if graph is None:
        raise WorkflowBuildError(
            "the wiring verbs (step/map/gather/sink/build) run only inside "
            "an @app.workflow build function — there is no active graph"
        )
    return graph


def record_under[R](graph: BuildGraph, build_fn: Callable[[], R]) -> R:
    """Run *build_fn* with *graph* as the active recorder (the compile's
    entry — the verbs resolve the recorder from this ContextVar, so two
    apps' compiles never see each other's wiring). Returns the build
    function's result (the terminal promise, when it returns one)."""
    token = _active.set(graph)
    try:
        return build_fn()
    finally:
        _active.reset(token)


def _promise_args(args: tuple[object, ...]) -> tuple[list[str], list[object]]:
    """Split wiring args into (promise keys → parent edges, data args)."""
    keys: list[str] = []
    data: list[object] = []
    for arg in args:
        if isinstance(arg, Promise):
            keys.append(arg.key)
        else:
            data.append(arg)
    return keys, data


def declared_exit_return(body: object) -> bool:
    """Whether the body's DECLARED return is (or contains) the
    :class:`Exit` sentinel — the static read the cache-opt-in's refusal
    (below) shares with the validator's E19 re-proof. The resolved
    hints are walked THROUGH unions and list elements (a
    ``Report | Exit[Report]`` body is as exit-terminal as a bare
    ``Exit[Report]``); an UNRESOLVABLE annotation resolves to no hint —
    the skip (the zero-false-positive doctrine: a guess is never
    rejected)."""
    from types import UnionType
    from typing import Union

    returned = body_hints(cast("Callable[..., object]", body)).get("return")
    stack: list[object] = [returned]
    visited: set[tuple[object, ...]] = set()
    while stack:
        raw = stack.pop()
        # The visited guard sits on the RAW node: a recursive alias's
        # members re-reach the alias itself, and unwrapping it again
        # would re-push the same members forever.
        key = alias_visit_key(raw)
        if key is not None:
            if key in visited:
                continue
            visited.add(key)
        ann = unwrap_type_alias(raw)
        if ann is None:
            continue
        if ann is Exit or get_origin(ann) is Exit:
            return True
        origin = get_origin(ann)
        if origin is Union or origin is UnionType or origin is list:
            stack.extend(get_args(ann))
    return False


def union_types(types: Sequence[object]) -> object:
    """Combine resolved annotation members into one annotation, deduplicated."""
    unique: list[object] = []
    for item in types:
        if item not in unique:
            unique.append(item)
    if not unique:
        return object
    combined: Any = unique[0]
    for member in unique[1:]:
        try:
            combined = combined | member
        except TypeError:
            return object
    return cast("object", combined)


#: Bound on any one alias walk. Ancestor keys terminate every cycle a
#: key can see; the cap terminates walks whose shape no key names (a
#: pathological alias nest), degrading to ``object`` instead of a
#: compile-time crash.
_ALIAS_WALK_DEPTH_CAP: Final[int] = 96


def alias_visit_key(annotation: object) -> tuple[object, ...] | None:
    """A stable identity key for one alias-shaped annotation node, else ``None``.

    A bare alias keys on the alias object. A parameterized alias keys on
    the underlying :class:`TypeAliasType` plus its arguments, so two fresh
    ``Alias[int]`` instances (each subscript mints one) are the same node
    while ``Alias[int]`` and ``Alias[str]`` stay distinct, which is the identity a
    recursive walk needs to cut polymorphic cycles such as
    ``type Rec[T] = T | list[Rec[T]]``.
    """
    from typing import TypeAliasType, get_args, get_origin

    if isinstance(annotation, TypeAliasType):
        return ("alias", id(annotation))
    origin = get_origin(annotation)
    if isinstance(origin, TypeAliasType):
        args = get_args(annotation)
        key: tuple[object, ...] = ("alias", id(origin), args)
        try:
            hash(key)
        except TypeError:
            # Unhashable arguments (such as unhashable Annotated metadata):
            # degrade to the origin identity, which still cuts recursive cycles.
            return ("alias", id(origin))
        return key
    return None


def _resolve_alias_value(
    alias: Any,
    *,
    globalns: Mapping[str, object] | None = None,
    localns: Mapping[str, object] | None = None,
) -> object:
    """Evaluate a PEP 695 alias's value and resolve any quoted forward refs."""
    import sys
    import typing

    value = alias.__value__
    module_name = getattr(alias, "__module__", None)
    module = sys.modules.get(module_name) if isinstance(module_name, str) else None
    merged_globals: dict[str, object] = {}
    if globalns:
        merged_globals.update(globalns)
    if module is not None:
        merged_globals.update(vars(module))

    class _AliasValueHolder:
        pass

    _AliasValueHolder.__annotations__ = {"value": value}
    resolved = typing.get_type_hints(
        _AliasValueHolder,
        globalns=merged_globals or None,
        localns=dict(localns) if localns else None,
        include_extras=True,
    )
    return cast("object", resolved["value"])


def _specialize_type_alias(value: object, mapping: Mapping[object, object]) -> object:
    """Substitute one alias value's own type parameters through *mapping*.

    Parameter substitution goes by parameter identity, never by position:
    ``Identity[T] = T`` resolves to the argument itself, ``Const[T] = int``
    ignores the parameter, and ``Reorder[A, B] = dict[B, A]`` substitutes
    each parameter where it actually appears so a reordered value cannot
    silently swap arguments.
    """
    from typing import TypeVar

    if isinstance(value, TypeVar):
        return mapping.get(value, value)
    value_params = getattr(value, "__parameters__", ())
    if not value_params:
        return value
    substituted = tuple(mapping.get(param, param) for param in value_params)
    try:
        # Generic aliases expose no common subscript protocol across
        # typing/builtins forms; the cast is this walk's contained dynamic
        # boundary; its result leaves as the annotated object.
        return cast("Any", value)[substituted]
    except TypeError:
        # The value declares parameters but rejects the substituted set
        # (an unparameterizable carrier); keep it unspecialized rather
        # than failing the compile.
        return value


def _walk_type_aliases(
    annotation: object,
    *,
    unwrap_annotated: bool,
    seen: frozenset[tuple[object, ...]] = frozenset(),
    depth: int = 0,
    globalns: Mapping[str, object] | None = None,
    localns: Mapping[str, object] | None = None,
) -> tuple[object, frozenset[tuple[object, ...]]]:
    """The shared PEP 695 alias walk both unwrappers delegate to.

    A parameterized alias specializes its value's own type parameters
    (``Alias[int]`` becomes the value with ``T := int``). Ancestor keys
    bound the walk (passed by the recursive type inspectors so a
    recursive alias cannot loop), and the depth cap bounds any walk a key
    cannot see. Returns ``(resolved, updated_ancestors)``; an alias whose
    value or nested quoted forward reference cannot evaluate (such as a
    ``TYPE_CHECKING``-only name) degrades to ``object``.
    """
    from typing import Annotated, TypeAliasType, get_args, get_origin

    current = annotation
    while True:
        if depth >= _ALIAS_WALK_DEPTH_CAP:
            return object, seen
        depth += 1
        key = alias_visit_key(current)
        if key is not None:
            if key in seen:
                return current, seen
            seen = seen | {key}
        if isinstance(current, TypeAliasType):
            try:
                current = _resolve_alias_value(current, globalns=globalns, localns=localns)
            except Exception:
                return object, seen
            continue
        origin = get_origin(current)
        if isinstance(origin, TypeAliasType):
            args = get_args(current)
            params = getattr(origin, "__type_params__", ())
            try:
                value = _resolve_alias_value(origin, globalns=globalns, localns=localns)
            except Exception:
                return object, seen
            if args and len(args) == len(params):
                current = _specialize_type_alias(value, dict(zip(params, args, strict=True)))
            else:
                current = value
            continue
        if unwrap_annotated and origin is Annotated:
            args = get_args(current)
            if not args:
                return current, seen
            current = args[0]
            continue
        return current, seen


def unwrap_type_alias(
    annotation: object,
    *,
    globalns: Mapping[str, object] | None = None,
    localns: Mapping[str, object] | None = None,
) -> object:
    """Resolve PEP 695 ``TypeAliasType`` wrappers to the underlying annotation.

    ``typing.get_origin`` and ``typing.get_args`` cannot see through a PEP
    695 alias, so every recursive type inspection resolves aliases first,
    and an ``Annotated`` shell unwraps to the wrapped annotation so origin
    checks see the structural type. This is the INSPECTION primitive, the
    metadata-free view. The annotation handed to a ``TypeAdapter`` must come
    from :func:`resolve_type_alias` instead, or the declaration's validation
    metadata is lost.
    """
    return _walk_type_aliases(
        annotation, unwrap_annotated=True, globalns=globalns, localns=localns
    )[0]


def resolve_type_alias(
    annotation: object,
    *,
    globalns: Mapping[str, object] | None = None,
    localns: Mapping[str, object] | None = None,
) -> object:
    """Resolve PEP 695 ``TypeAliasType`` wrappers, keeping ``Annotated`` shells.

    The VALIDATION-FACING counterpart to :func:`unwrap_type_alias`: Pydantic
    reads Field constraints and union discriminators from ``Annotated``
    metadata, so a declared result type must reach the ``TypeAdapter`` with
    its metadata intact. The walk stops at an ``Annotated`` shell; the
    consumer resolves the wrapped type through its own recursion.
    """
    return _walk_type_aliases(
        annotation, unwrap_annotated=False, globalns=globalns, localns=localns
    )[0]


def _unwrap_exit_annotation(
    annotation: object,
    seen: frozenset[tuple[object, ...]] = frozenset(),
    *,
    globalns: Mapping[str, object] | None = None,
    localns: Mapping[str, object] | None = None,
) -> object:
    """The data result type behind a declared return annotation.

    An ``Exit[T]`` body's persisted result is the payload ``T``, so an
    override of that step validates against ``T``. Unions of data and
    ``Exit[data]`` collapse to the data union. ``Annotated`` validation
    metadata (Field constraints, discriminators) survives every shell this
    walk unwraps, so the type handed to override validation enforces what
    the declaration declared. A recursive alias reference is kept as the
    reference itself (Pydantic validates recursive aliases), never looped.
    """
    from types import UnionType
    from typing import Annotated, Union

    key = alias_visit_key(annotation)
    if key is not None:
        if key in seen:
            return annotation
        seen = seen | {key}
    resolved = resolve_type_alias(annotation, globalns=globalns, localns=localns)
    origin = get_origin(resolved)
    if resolved is Exit or origin is Exit:
        args = get_args(resolved)
        return args[0] if args else object
    if origin is Annotated:
        args = get_args(resolved)
        if not args:
            return resolved
        return Annotated[
            _unwrap_exit_annotation(args[0], seen, globalns=globalns, localns=localns),
            *args[1:],
        ]
    if origin is Union or origin is UnionType:
        return union_types(
            [
                _unwrap_exit_annotation(member, seen, globalns=globalns, localns=localns)
                for member in get_args(resolved)
            ]
        )
    if origin is list:
        args = get_args(resolved)
        if args:
            return list[_unwrap_exit_annotation(args[0], seen, globalns=globalns, localns=localns)]
    return resolved


def result_type_from_body(body: object) -> object:
    """Resolve one body's compile-time result type (``object`` when unknown)."""
    if body is None:
        return object
    try:
        inner = inner_fn(body)
        typed_inner = cast("Callable[..., object]", inner)
        # The lossless projection: Annotated validation metadata (Field
        # constraints, discriminators) must survive to the TypeAdapter that
        # validates fork overrides against this type.
        hints = body_hints(typed_inner, include_extras=True)
        if "return" not in hints:
            return object
        globalns, localns = body_hint_namespaces(typed_inner)
        return _unwrap_exit_annotation(hints["return"], globalns=globalns, localns=localns)
    except Exception:
        # An unexpected alias-resolution failure degrades to the documented
        # unknown type; compilation never crashes on an annotation.
        return object


def _list_result_type(element: object) -> object:
    return list[element]


def _json_array_element_type(
    annotation: object,
    seen: frozenset[tuple[object, ...]] = frozenset(),
) -> tuple[object, bool] | None:
    """Element type and certainty for an annotation that may persist as an array.

    A recursive alias reference contributes no array member: the union walk
    stays terminating and the certainty flag degrades rather than looping.
    """
    from types import UnionType
    from typing import Union

    key = alias_visit_key(annotation)
    if key is not None:
        if key in seen:
            return None
        seen = seen | {key}
    annotation = unwrap_type_alias(annotation)
    origin = get_origin(annotation)
    if origin is Union or origin is UnionType:
        members = get_args(annotation)
        array_members = [_json_array_element_type(member, seen) for member in members]
        present = [item for item in array_members if item is not None]
        if not present:
            return None
        element = union_types([item[0] for item in present])
        definite = len(present) == len(members) and all(item[1] for item in present)
        return element, definite
    container = origin or annotation
    # A Sequence or MutableSequence may be an array-backed list/tuple or a
    # scalar such as bytes or str; list and tuple are definite arrays.
    if container not in (list, tuple, Sequence, MutableSequence):
        return None
    args = get_args(annotation)
    if container is tuple and len(args) > 1 and args[-1] is not Ellipsis:
        return union_types(args), True
    return (args[0] if args else object), container in (list, tuple)


@overload
def step[**P, R](
    body: WorkflowActor[P, R],
    *args: object,
    key: str | None = None,
    actor: str = "wf",
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int | None = None,
    retry_kind: FiniteRetryKind | None = None,
    skip: SkipPredicate | None = None,
    gates: tuple[GateDecl, ...] = (),
    progress_schema: type[BaseModel] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    max_concurrent: int | None = None,
    reservations: tuple[object, ...] | list[object] | None = (),
    result_ttl: timedelta | float | None = None,
    priority: int | None = None,
    start_to_close: timedelta | None = None,
    cache: bool = False,
    cache_ttl: timedelta | float | None = None,
) -> Promise[R]: ...


@overload
def step[R](
    body: Callable[Concatenate[StepContext, ...], Awaitable[R]],
    *args: object,
    key: str | None = None,
    actor: str = "wf",
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int | None = None,
    retry_kind: FiniteRetryKind | None = None,
    skip: SkipPredicate | None = None,
    gates: tuple[GateDecl, ...] = (),
    progress_schema: type[BaseModel] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    max_concurrent: int | None = None,
    reservations: tuple[object, ...] | list[object] | None = (),
    result_ttl: timedelta | float | None = None,
    priority: int | None = None,
    start_to_close: timedelta | None = None,
    cache: bool = False,
    cache_ttl: timedelta | float | None = None,
) -> Promise[R]: ...


def step[R](
    body: WorkflowActor[..., object] | Callable[Concatenate[StepContext, ...], Awaitable[R]],
    *args: object,
    key: str | None = None,
    actor: str = "wf",
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int | None = None,
    retry_kind: FiniteRetryKind | None = None,
    skip: SkipPredicate | None = None,
    gates: tuple[GateDecl, ...] = (),
    progress_schema: type[BaseModel] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    max_concurrent: int | None = None,
    reservations: tuple[object, ...] | list[object] | None = (),
    result_ttl: timedelta | float | None = None,
    priority: int | None = None,
    start_to_close: timedelta | None = None,
    cache: bool = False,
    cache_ttl: timedelta | float | None = None,
) -> Promise[R]:
    """Wire one node: ``p = step(fetch_body, params)``. The promise is
    ``Promise[R]``, where ``R`` is the body's declared return, inferred rather
    than cast: a plain-function body annotated ``-> Report`` wires a
    ``Promise[Report]``, and an ``@app.actor`` body's ``WorkflowActor[P, R]``
    handle carries the same return type through the actor overload. The
    wiring arguments remain erased to ``object`` because bodies receive
    decoded data rather than handles, so payload compatibility is still the
    runtime validator's face.

    Promise arguments become the node's incoming edges (a fan-in when there
    are several; the join's user body is this node's body, run inside the
    join's finalize transaction with the decoded parent results), and plain
    arguments ride the node payload. ``skip=`` is the dispatch-time predicate.
    ``progress_schema=`` is the node's declared progress payload schema (the
    gate-declaration pattern): the body's ``ctx.progress`` data emissions are
    validated against it, and a wrong shape is refused. The declaration is
    what makes a separate UI render the emission, which is the
    context-contract rule.

    ``rate_limits=`` is the node's admission terms (the vanilla ``@actor``'s
    own face). The claim path acquires the buckets through the same registry
    the vanilla pre-flight reads, and a denial snoozes the row budget-free
    through the queue-concurrency fence's own path. The fork stamps the names
    onto the child rows so each row carries its own terms.

    ``cache=True`` lets this step's result serve a later run over the same
    body and the same input, which is temporal deduplication (the run-key
    arbiter owns the concurrent case; two concurrent misses both run their
    bodies). The cache stores on terminal success only, so a failure never
    squats the address. It delivers a hit through the ordinary finalize, so
    the downstream decodes the same typed shape, and it stamps the node row's
    metadata with the receipt (the address and the producing run's id).
    ``cache_ttl=`` is the in-database expiry in seconds (default 24h).
    Determinism hazard, stated plainly: the cache assumes the body is
    deterministic for the same input. A non-deterministic body with
    ``cache=True`` is stale by choice, because the address promises "same
    body, same input" and cannot promise the world stood still. The address
    covers the body's own source and the wired args. A changed helper is
    invisible to the address, so bump the body's own source when the closure's
    truth changes; this is the documented contract. The flow input
    (``ctx.input``) never enters the address. That scope is why the refusals
    below exist: a body reading ``ctx.input`` is refused because the flow
    input differs per run (the cross-tenant leak); a source node's run input
    is its only input, so wire the spec in as data or lift it through an
    uncached upstream step's wired result. An exit-returning body is refused
    because the sentinel never reaches the store; a typed-route source is
    refused at the route attachment because the hit path cannot rebuild the
    fork; and an unverifiable body source is refused because the cache cannot
    hash what it cannot read, and without the refusal the step would be
    silently uncached.

    There are two type faces. The checker reads the handle flow: R's
    inference, the promise threading, build's ``Promise[Never]`` residuals,
    and the element rule on the handle (``Promise[list[Word]]`` is not
    ``Promise[list[str]]``, because the promise is covariant and the list is
    invariant). The decoded-payload compatibility between a producer's
    declared data type and this body's parameter types is the validator's
    face (``validate()``'s ``E5-incompatible-consumer``, at the element level
    too: a ``list[Word]`` producer wired into a ``list[str]`` consumer is
    refused at build). The bodies take decoded data, not handles, so the
    wiring call itself is erased to ``object`` and the checker cannot see the
    edge's payload; the validate-time check is the mechanism the reads use.

    ``max_attempts=None`` is the unset sentinel: the wired actor handle's
    declared ``max_attempts`` applies when it declares one, otherwise the
    default of three attempts. Omitting the argument and passing ``3``
    explicitly are different declarations, and an explicit step value wins
    over the handle's. ``retry_kind=`` inherits the handle's declaration
    when omitted. ``skip=`` is refused on a fan-out source (``map_source``
    or ``route``) with ``E22-skip-fan-out-source``; return ``[]`` from the
    source body instead. ``priority=`` sets the claim order for the node's
    rows in ``jobs.priority``; ``None`` lets the actor's declaration apply,
    or the column default ``0``. Precedence is the per-call override, then
    the step's declaration, then the actor's, then the default.
    ``max_concurrent=`` is the per-round admission damper seeded on the
    cohort's ``actor_config``, not a strict cap; declare ``reservations=``
    when the bound must hold. ``reservations=`` accepts
    ``ConcurrencyReservation`` instances, keyed refs, or registered reservation
    names. Boot materializes the declared instances' slot rows; a row naming an
    unregistered reservation parks fail-closed with a loud error.
    ``result_ttl=`` stamps the node result's in-database TTL in seconds on
    the succeeded terminal row from the cohort's stored term.
    ``start_to_close=`` is a per-attempt deadline in
    ``jobs.start_to_close``. ``max_pending`` is deliberately absent from
    the workflow surface: the engine's inserts bypass enqueue admission and
    a claim-side gate would wedge the backlog."""
    graph = active_graph()
    keys, _data = _promise_args(args)
    node_key = key or graph.auto_key(getattr(body, "__name__", "step"))
    # an ``@app.actor(max_concurrent=…, reservations=…)``-wrapped body wired
    # here carries its terms as the node's admission defaults — the explicit
    # step params override, never the reverse. Placement
    # (``actor=``/``queue=``) stays the step's own decision (the handle's name
    # is not the node's actor: the wiring's placement law is unchanged).
    from taskq.workflows.api._app import (  # the cycle-break (inner_fn's own pattern)
        ACTOR_MAX_ATTEMPTS_DEFAULT,
        ACTOR_RETRY_KIND_DEFAULT,
    )

    # "operator" unless the wired body is a code-owned handle (below) — the
    # per-actor declaration, defaulted.
    capacity_owner = "operator"
    handle = body if is_workflow_actor(body) else None
    if handle is not None:
        if max_concurrent is None:
            max_concurrent = getattr(handle, "max_concurrent", None)
        if not reservations:
            handle_res = getattr(handle, "reservations", ())
            reservations = tuple(handle_res) if handle_res else ()
        if result_ttl is None:
            result_ttl = getattr(handle, "result_ttl", None)
        if priority is None:
            priority = getattr(handle, "priority", None)
            # the handle's declared bound is the node's default — the explicit step
        # param overrides, never the reverse.
        if start_to_close is None:
            start_to_close = getattr(handle, "start_to_close", None)
            # the handle's declared retry terms are the step's defaults — a
        # declared value (different from the decorator's own defaults) fills
        # the step's unset slot, and the step's explicit param still overrides.
        # A bare handle declares nothing: its decorator defaults are not a
        # declaration, so an undeclared wiring leaves the node byte-identical
        # to the unwired form (max_attempts 3, retry_kind None).
        if retry_kind is None and getattr(handle, "retry_kind", None) != ACTOR_RETRY_KIND_DEFAULT:
            retry_kind = handle.retry_kind
            # the handle's declaration is the node's — the projection carries it
        # into the cohort's ActorConfig, where the config sync's code-owned
        # upsert reads it. The wiring surface has no override kwarg of its own:
        # the declaration is per-actor (the handle's), never per-node.
        capacity_owner = handle.capacity_owner
        # the step's sentinel (``None``) means "the handle's declared attempts,
    # else the three-attempt default" — the declared handle value (seven)
    # reaches the node, the handle's decorator default does not (it is not a
    # declaration), and the step's own explicit count (three included — the
    # sentinel makes declared-three distinguishable from unset) always wins.
    if max_attempts is None:
        declared_attempts: int | None = (
            getattr(handle, "max_attempts", None) if handle is not None else None
        )
        if declared_attempts is not None and declared_attempts != ACTOR_MAX_ATTEMPTS_DEFAULT:
            max_attempts = declared_attempts
        else:
            max_attempts = 3
        # the resolved declaration (the step's own or the handle's folded default)
    # is checked once here — a value the smallint column cannot store is
    # refused at the wiring, before any row exists. ``None`` rides (it means
    # "nothing declared — the column default").
    if priority is not None:
        check_priority_domain(priority, what=f"step {node_key!r}'s priority")
        # the resolved declaration is checked once here — a non-timedelta or a
    # non-positive bound is refused at the wiring, before any row exists.
    # ``None`` rides (nothing declared — the row's column NULL).
    check_start_to_close_decl(start_to_close, what=f"step {node_key!r}'s")
    # a dotted wiring key is refused — the fork's derived namespace
    # (``<key>.item``, ``<key>.join``, ``<key>.iter<i>``) owns the dot; a
    # wiring key carrying one collides with the engine's own derived keys (the
    # parent-by-string-split dragon's remaining seam).
    if "." in node_key:
        raise WorkflowBuildError(
            f"node key {node_key!r} carries a dot — the dot is the engine's "
            "derived namespace (the map's <key>.item / <key>.join, the "
            "loop's <key>.iter<i>); a wiring key may not collide with it"
        )
        # the key is a URL path segment (the admin's affordances address nodes by
    # key — /nodes/<key>) and a Mermaid label; these characters 404 the
    # affordances or kill the graph render, so they never compile: /, ?, #, %
    # (the URL's own syntax), both quotes (the Mermaid label's delimiter), and
    # control characters (incl. newlines — the label's injected-structure
    # door). Edge whitespace refuses too (a key the operator cannot address
    # exactly).
    _forbidden = next(
        (ch for ch in node_key if ch in "/?#%\"'" or ord(ch) < 0x20 or ch == "\x7f"),
        None,
    )
    if _forbidden is not None:
        raise WorkflowBuildError(
            f"node key {node_key!r} carries {_forbidden!r} "
            f"(U+{ord(_forbidden):04X}) — the key is a URL path segment (the "
            "admin affordances address nodes by key) and a Mermaid label: "
            "/, ?, #, %, quotes and control characters 404 the affordances "
            "or break the graph render; rename the node (letters, digits, "
            "'-', '_', and — within the derived namespace's law — no dot)"
        )
    if node_key != node_key.strip():
        raise WorkflowBuildError(
            f"node key {node_key!r} carries leading/trailing whitespace — the "
            "key is a URL path segment (the admin affordances address nodes "
            "by key): an unaddressable key 404s its own panel; rename the "
            "node without the edge whitespace"
        )
        # the mechanically-impossible at the wiring site (the dotted-key
    # precedent). A TTL on a non-cache is a silent no-op parameter (the
    # surprise family); a non-positive TTL is an always-expired cache (the
    # lie); a cache on the multi-parent fan-in is outside the v1 surface (the
    # plain step is the cached shape — the gather's join face is the engine's
    # own machinery).
    if cache_ttl is not None and not cache:
        raise WorkflowBuildError(
            f"node {node_key!r} declares cache_ttl without cache=True — "
            "a TTL on a cache that does not exist is a silent no-op "
            "(the cache is a decision, never a surprise): pass cache=True"
        )
    cache_ttl_s = duration_seconds(cache_ttl)
    if cache and cache_ttl_s is not None and cache_ttl_s <= 0:
        raise WorkflowBuildError(
            f"node {node_key!r} declares cache_ttl={cache_ttl} — a "
            "non-positive TTL is an always-expired cache (the lie): a "
            "cached result must outlive at least one freshness window"
        )
    if cache and len(keys) > 1:
        raise WorkflowBuildError(
            f"node {node_key!r} declares cache=True on a gather (the "
            "multi-parent fan-in) — the v1 cache surface is the plain "
            "step: the gather's join face is the engine's own machinery, "
            "not a cacheable body's"
        )
        # two more mechanically-impossible shapes, both lies the address cannot see
    # — * the body reads ``ctx.input`` — the cross-tenant leak: the address
    # covers the wired args only; the flow input never enters it. A cached
    # answer produced under one flow input serves a later run whose flow input
    # differs — tenant A's answer delivered to tenant B, terminal-success,
    # audits clean. The typed refusal names the fix: lift the flow input into
    # the dataflow with an UNcached upstream step and wire its result as a
    # param — the param enters the address, the value differs per input, the
    # cache caches per value. * the body returns the Exit sentinel: an Exit
    # terminalizes through the exit finalize, which the success-only store
    # never sees — cache=True would silently no-op (every run re-executes the
    # body while the operator believes it caches).
    if cache and bool(ctx_input_reads(body)):
        raise WorkflowBuildError(
            f"node {node_key!r} declares cache=True but its body reads "
            "ctx.input — the flow input never enters the cache address "
            "(the wired args do): the cached answer produced under one "
            "flow input would serve a LATER run whose input differs (the "
            "cross-tenant leak — A's answer delivered to B, "
            "terminal-success, audits clean). Lift the flow input into "
            "the dataflow with an UNcached upstream step and wire its "
            "result as this body's PARAM (the param enters the address), "
            "or drop cache=True"
        )
    if cache and declared_exit_return(body):
        raise WorkflowBuildError(
            f"node {node_key!r} declares cache=True but its body "
            "declares the Exit sentinel as (or inside) its return — an "
            "Exit terminalizes through the exit finalize, which the "
            "success-only store never sees: the cache would silently "
            "no-op (every run re-executes the body while the operator "
            "believes it caches). Return the DATA result (the declared "
            "R) and let the cache hold it, or drop cache=True"
        )
        # the address requires the code-version canon (module + qualname + the
    # body's own source, through the same own_source read the stamper and the
    # validator share) — an unverifiable source (a builtin, a partial, an
    # exec'd fragment whose slice cannot be proven its own) made the step
    # silently uncached: the wiring accepted cache=True, every run re-executed
    # the body, and the only trace was the ``step-cache-unaddressable`` log
    # line (the live repro: recorded live). The operator must never learn the
    # face from a missing hit — the precondition refuses here, by name. The
    # read is deterministic (the runner's own hash reads the same source
    # through the same seam), so the refusal carries no false-positive risk: a
    # source the wiring cannot read is a source the claim path will never hash.
    if cache and own_source(body) is None:
        raise WorkflowBuildError(
            f"node {node_key!r} declares cache=True but its body's "
            "source is not verifiable (a builtin, a partial, or an "
            "exec'd fragment — the cache cannot hash what it cannot "
            "read): the address requires the code-version canon "
            "(module + qualname + the body's own source), and an "
            "unverifiable source made this step SILENTLY uncached — "
            "every run re-executes the body while the cache machinery "
            "looks armed. Define the body as a module-level def its "
            "source can be read from, or drop cache=True"
        )
    # The smuggle check (the smuggle class): a promise arg whose home
    # recorder is not this graph is recorded — validate rejects it
    # (E7-cross-graph-promise, error) before any row is written. The
    # refused shape: a foreign promise wired under a colliding key
    # resolves its edge against this app's own same-named node — a
    # silently wrong edge, clean at build, invisible to every rule that
    # reads only keys.
    for arg in args:
        if isinstance(arg, Promise) and arg.graph is not graph:
            graph.record_smuggle(node_key, arg.key)
    # The argument sources in ORDER (the wiring rule: argument order is
    # signature order — a promise position resolves to the parent's
    # decoded result, a data position to the value itself).
    sources: list[tuple[str, object]] = []
    for arg in args:
        if isinstance(arg, Promise):
            sources.append(("p", arg.key))
        else:
            sources.append(("d", arg))
        # the static faces' names resolve here (a malformed shape is refused before
    # any row exists); the decls ride the node (the boot's collect pass
    # registers the instances, the fork stamps the per-child names).
    rate_limit_names(tuple(rate_limits), what=f"step {node_key!r}'s rate_limits")
    reservation_names(tuple(reservations or ()), what=f"step {node_key!r}'s reservations")
    # a keyed ref resolves from the row's declared payload. A node with parents
    # resolves its body args from the parent results at dispatch — no payload
    # exists at create, so a keyed declaration there could never stamp an
    # honest name: refused at the wiring (the keyed shapes declare on the entry
    # step — the run input — or on a map/route fan-out, where each child's own
    # payload resolves the key).
    if keys and any(
        isinstance(entry, KeyedRateLimitRef | KeyedReservationRef)
        for entry in (*rate_limits, *(reservations or ()))
    ):
        raise WorkflowBuildError(
            f"step {node_key!r}: a keyed admission term (KeyedRateLimitRef/"
            "KeyedReservationRef) is declared on a node whose payload "
            "resolves from its parent results at dispatch — the child's key "
            "cannot resolve at create, so the row could never carry an "
            "honest concrete name. Declare the keyed shape on the entry "
            "step (the run input) or on a map/route fan-out (each child's "
            "own payload resolves the key)."
        )
    if retry_kind is not None:
        retry_kind = declared_retry_kind(retry_kind, what=f"step {node_key!r}'s retry_kind")
    graph.add(
        NodeDecl(
            key=node_key,
            actor=actor,
            queue=queue,
            body=body,
            parents=tuple(keys),
            args=tuple(sources),
            on_failure=on_failure,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            skip=skip,
            gates=gates,
            progress_schema=progress_schema,
            rate_limits=tuple(rate_limits),
            max_concurrent=max_concurrent,
            reservations=tuple(reservations or ()),
            result_ttl=duration_seconds(result_ttl),
            priority=priority,
            start_to_close=start_to_close,
            capacity_owner=capacity_owner,
            cache=cache,
            cache_ttl=duration_seconds(cache_ttl),
            kind="gather" if len(keys) > 1 else "step",
            result_type=result_type_from_body(body),
        )
    )
    return cast(
        "Promise[R]",
        Promise(node_key, getattr(body, "__annotations__", {}).get("return", object), graph),
    )  # Why: the promise's static type is the generic R (the body's declared return — the checker's face); the runtime data_type stays the annotation's declaration (string under future-annotations), read back by validate()'s compat rule. The constructor does not bind R — the cast is the seam.


@overload
def map_source[**P, S, R](
    source: Promise[S],
    body: WorkflowActor[P, R],
    *,
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int = 3,
    aggregate: Callable[[list[Any]], object] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    child_driven: bool = False,
) -> Promise[list[R]]: ...


@overload
def map_source[S, R](
    source: Promise[S],
    body: Callable[..., Awaitable[R]],
    *,
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int = 3,
    aggregate: Callable[[list[Any]], object] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    child_driven: bool = False,
) -> Promise[list[R]]: ...


@overload
def map_source[S, R](
    source: Promise[S],
    body: Mapping[type, RouteArm[R] | Callable[..., Awaitable[R]]],
    *,
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int = 3,
    aggregate: Callable[[list[Any]], object] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    child_driven: bool = False,
) -> Promise[list[R]]: ...


def map_source[S, R](
    source: Promise[S],
    body: (
        WorkflowActor[..., object]
        | Callable[..., Awaitable[R]]
        | Mapping[type, RouteArm[R] | Callable[..., Awaitable[R]]]
    ),
    *,
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int = 3,
    aggregate: Callable[[list[Any]], object] | None = None,
    rate_limits: tuple[RateLimitDecl, ...] | list[RateLimitDecl] = (),
    child_driven: bool = False,
) -> Promise[list[R]]:
    """Wire a map over *source*'s items: the source's body returns the list,
    and each item runs *body* as a fresh job with per-item ledger identity. The
    map's join collects into the flat ``Promise[list[R]]`` shape, with R
    inferred from the per-item body's declared return (the generic threads
    through every child body). The map attaches to the source node, whose
    finalize forks the children under the engine's fork atomicity. A second map
    on the same source is refused because a node finalizes once and has one
    fork, and so is a ``skip=`` predicate on that source: the dispatch-time
    skip never spawns the fork, so the derived join would never exist. Return
    ``[]`` from the source body when there is nothing to fan out.

    The dict form is the typed route's per-element case:
    ``map_source(src, {A: fn_a, B: fn_b})`` keys the arms by the source's union
    member types. Each element runs its type's arm as a fresh job (the fork
    stamps the child's placement from the arm's ``RouteArm``), the child rows
    feed the same derived join back by construction, and the join packs the
    arms' returns into the typed sum. This lowers through the same attachment
    the :func:`route` verb spells; the two spellings are one machinery.
    Totality is enforced at both compile doors (the verb's refusal and the
    validator's ``E15-route-totality``) plus the runtime loud door
    (``RouterNotTotal``): the route's keys must cover the union's members
    exactly.

    The join key is derived: the map has no ``key=`` parameter. The engine's
    fork and the runner address the map join by the source's own key plus
    ``'.join'``, and that addressing is load-bearing across the fork's atomic
    write set and the consumption door, so a custom join key cannot be honored
    without a second addressing scheme. To name the node, name the source
    (``step(source_body, key=...)``) and the join's key follows.

    ``aggregate=`` is the map's declared read-side aggregate: a pure function
    over the children's decoded result rows, evaluated at read time by the
    public aggregation reader (:func:`taskq.workflows.read_map_aggregate`,
    answering as :class:`taskq.workflows.AggregateRead`), never a blocking
    fan-in. The join node is for dataflow; a progress question is answered at
    read, unblocked, mid-flight.

    ``rate_limits=`` is the children's admission terms (the plain map's face):
    the fork stamps the names onto every child row. The typed route's dict form
    carries the per-arm buckets on the ``RouteArm`` objects instead, because a
    route-level ``rate_limits=`` would lie about which arm pays which bucket.

    ``on_failure=`` defaults to ``"fail_closed"``; ``"collect"`` absorbs
    failed children as ``FailureInfo`` items on the join.
    ``child_driven=True`` lets the join count terminal children from the edge
    ledger instead of the fan-in bound, for maps past
    ``MAX_FAN_IN_PER_JOIN``."""
    # Validate before the mapping overload lowers into _attach_route: that
    # branch returns below, so a cost-bearing ref here would otherwise bypass
    # this declaration door entirely.
    rate_limit_names(tuple(rate_limits), what=f"map_source {source.key!r}'s rate_limits")
    if isinstance(body, Mapping):
        return cast(
            "Promise[list[R]]",
            _attach_route(
                source,
                cast("Mapping[type, RouteArm[object] | Callable[..., Awaitable[object]]]", body),
                what=f"map_source {source.key!r}",
                queue=queue,
                on_failure=on_failure,
                max_attempts=max_attempts,
                aggregate=aggregate,
                child_driven=child_driven,
            ),
        )  # Why: the promise's static type is the overload's Promise[list[R]] (R solved at the call site); the attachment erases to list[object] — the cast is the seam.
    graph = source.graph
    source_node = graph.nodes.get(source.key)
    if source_node is None:
        raise WorkflowBuildError(
            f"map_source's promise {source.key!r} is not a node of this "
            "graph — maps attach to a wired source"
        )
    if source_node.map_item is not None or source_node.map_arms is not None:
        # The double-attach refusal, both spellings: a map over a routed
        # source attached on top would
        # clobber the route's placement fields (the
        # route's arms dead, the runner's map branch winning the elif),
        # and an error that said only "already carries a map" would
        # misname the attachment it refused. Both attachments refused, the text
        # names which.
        carried = "a map" if source_node.map_item is not None else "a typed route"
        raise WorkflowBuildError(
            f"node {source.key!r} already carries {carried} — a node "
            "finalizes once (one fork); wire the second map or route "
            "from a distinct source"
        )
    _refuse_unbound_keyed_reservations(source_node, what=f"map_source {source.key!r}")
    _refuse_skipped_fan_out_source(source_node, what=f"map_source {source.key!r}")
    source_node.map_item = body
    source_node.map_queue = queue
    source_node.map_max_attempts = max_attempts
    source_node.map_on_failure = on_failure
    source_node.map_aggregate = aggregate
    source_node.map_child_driven = child_driven
    source_node.map_rate_limits = tuple(rate_limits)
    # the map's body carries capacity terms and the placement keeps the node's
    # actor (the map has no actor override — ``map_queue`` only): the terms
    # flow into the node's unset slots (the children share the node's cohort),
    # never silently dropped. The gate is is-handle, not is-capped: the owner
    # is a carried value on every handle (the default "operator" is a value,
    # not an absence), so a default handle meeting a node that already carries
    # a different owner is the named conflict (one cohort, one owner) — while a
    # default handle alone writes nothing.
    if is_workflow_actor(body):
        # The fork owns map-row retry terms, but the wired handle's retry kind
        # still crosses this declaration door and must be a finite kind.
        declared_retry_kind(body.retry_kind, what=f"map {source.key!r}'s actor retry_kind")
        _wire_handle_terms_into_node(source_node, body, what=f"map {source.key!r}")
    join_key = f"{source.key}.join"
    graph.add(
        NodeDecl(
            key=join_key,
            actor=source_node.actor,
            queue=queue,
            body=None,  # the default identity packer (the join's result is the items' list)
            parents=(source.key,),
            on_failure=on_failure,
            kind="map_join",
            result_type=_list_result_type(result_type_from_body(body)),
        )
    )
    item_type = getattr(body, "__annotations__", {}).get("return", object)
    return cast(
        "Promise[list[R]]",
        Promise(join_key, list[item_type] if isinstance(item_type, type) else object, graph),
    )  # the join promise's static type is the flat Promise[list[R]] (R from the per-item body); the runtime data_type stays the wiring's declaration read back by validate(), and the constructor does not bind R — the cast is the seam.


def route_child_key(source_key: str, type_tag: str) -> str:
    """The route child's DERIVED step key (one home; the register,
    the runner and the validator derive the same address): the map's own
    ``<source>.item`` namespace extended by the arm's TYPE TAG —
    ``<source>.item:<module.qualname>``. The row's step_key NAMES its arm
    (the ledger receipt is direct), the body resolves from the registry
    under it, and the idempotency key + the claim arbiter
    discriminate normally (the element's ``map_index`` rides every
    child)."""
    return f"{source_key}.item:{type_tag}"


def _attach_route[S](
    source: Promise[S],
    arms: Mapping[type, RouteArm[object] | Callable[..., Awaitable[object]]],
    *,
    what: str,
    queue: str,
    on_failure: EdgeFailurePolicy,
    max_attempts: int,
    aggregate: Callable[[list[Any]], object] | None,
    child_driven: bool = False,
) -> Promise[list[object]]:
    """the TYPED ROUTE'S LOWERING (the type-tagged Route's machinery
    extended to the graph level): the arms are keyed by the source's
    union MEMBERS' types; the source node carries the attachment
    (``map_arms``, keyed by the members' type tags) and the derived
    ``<source>.join`` node is created exactly as the map's — the join-back
    is BY CONSTRUCTION (every routed child is a fork child with an edge
    to the join).

    ``what`` is the CALLING verb's own label (``"route 'docs'"`` /
    ``"map_source 'docs'"``) — this lowering serves both spellings, so the
    refusals it raises must name the verb the author actually wrote.

    the VERB'S DOOR (the map_source precedent — the mechanically-
    impossible refuses at the wiring site): an EMPTY arms dict, a
    non-TYPE key, a source that already carries an attachment (a node
    finalizes once — one fork), a source whose declared return does not
    resolve to a list of pydantic models, the TOTALITY breach — the keys
    must be EXACTLY the union's members (a missing member would route
    NOTHING — the silent drop the route exists to refuse; an unknown
    member would never fire) — and the two dispatch-time predicates that
    would skip the fork entirely: ``cache=True`` (the hit path cannot
    rebuild the fork from the cached envelope) and ``skip=`` (the skip
    gate finalizes the source without ever entering the fork's body
    path). The validator's ``E15-route-totality`` re-proves the totality
    fence from the compiled graph (checker-independently); the runtime
    ``RouterNotTotal`` names the body that lied about its type."""
    from taskq.workflows.chain import type_tag

    if not arms:
        raise WorkflowBuildError(
            "route() over an EMPTY arms dict — a route with no arms can "
            "route nothing (the stranded invisible dispatch); declare at "
            "least one arm per union member"
        )
    normalized: dict[str, RouteArm[object]] = {}
    tag_owners: dict[str, type] = {}  # the tag injectivity's ledger (the twin refusal reads it)
    for key, value in arms.items():
        if not isinstance(key, type):  # pyright: ignore[reportUnnecessaryIsInstance] — the keys are statically `type`, but the string key is the lie this door rejects (E13's pattern: the runtime check is the subject).
            raise WorkflowBuildError(
                f"route() arm key {key!r} is not a TYPE — the route's keys "
                "are the source's union MEMBERS (the type IS the tag; a "
                "string key is the enum face's habit, refused here)"
            )
        # The tag-injectivity refusal: the tag (module.qualname) is the
        # arms' identity — two
        # distinct classes sharing one tag (the same-qualname twin:
        # same module, same qualname — a class defined twice, a helper
        # factory's products) would collapse silently, the second arm
        # overwriting the first in the normalized map (the route would
        # route the twin's elements to the wrong body, clean at build).
        # The refusal names both owners and the remedy.
        tag = type_tag(key)
        owner = tag_owners.get(tag)
        if owner is not None and owner is not key:
            raise WorkflowBuildError(
                f"route() arms {owner!r} and {key!r} collapse to the same "
                f"type tag {tag!r} — the tags are the arms' identity and "
                "they are not injective here (the same-qualname twin: "
                "the second arm silently overwrote the first). Rename one "
                "class, or move it to its own module, so each arm owns "
                "its tag"
            )
        tag_owners[tag] = key
        # The R-erase at the attachment (the sum rides the promise's
        # static type, never the decl's field — the cast is the seam).
        arm = cast(
            "RouteArm[object]",
            value if isinstance(value, RouteArm) else RouteArm(body=value),
        )
        # An arm's buckets are stamped onto its child rows by name; the
        # claim path never sees the element payload again, so a cost-bearing
        # keyed ref here would silently charge 1.0. Refused at this wiring
        # door (the arms do not pass through rate_limit_names at build).
        refuse_cost_bearing_keyed_rate_limit(
            arm.rate_limits, what=f"route arm {tag!r}'s rate_limits"
        )
        # As above for map bodies: route-row terms come from the fork, while
        # the handle's own retry kind is still validated at this door.
        if is_workflow_actor(arm.body):
            declared_retry_kind(arm.body.retry_kind, what=f"route arm {tag!r}'s actor retry_kind")
        # The priority domain (step()'s own law — the wiring site
        # refuses before any row exists): the arm's override checked at
        # the same door the arms normalize through (both map_source's
        # dict form and route() lower here).
        if arm.priority is not None:
            check_priority_domain(arm.priority, what=f"route arm {tag!r}'s priority")
        # The deadline's domain (the same door): the arm's own bound
        # checked at the wiring — the same
        # refusal the step's and the actor's declarations raise.
        check_start_to_close_decl(arm.start_to_close, what=f"route arm {tag!r}'s")
        # The arm's own owner-shape door (the owner axis — the
        # priority surface's door shape): the arm's declared owner is
        # exactly one of the two names, validated at the wiring both
        # this lower and the map_source dict form share.
        validate_capacity_owner(arm.capacity_owner, what=f"route arm {tag!r}'s")
        # The arm's reservation-cohort door: an arm declares no payload
        # of its own — a keyed reservation in an arm's ``reservations=``
        # could only re-derive per element (the per-item bucket the
        # cohort law never stamps). Refused at the wiring, the rule
        # stated: the source step's own face resolves the run's cohort,
        # the arms ride it.
        for entry in arm.reservations or ():
            if isinstance(entry, KeyedReservationRef):
                raise WorkflowBuildError(
                    f"route arm {tag!r}: a KeyedReservationRef(base_name="
                    f"{entry.base_name!r}) in an arm's reservations= is the "
                    "refused declaration — an arm declares no payload of its "
                    "own, so the ref could only re-derive per element (a "
                    "per-item bucket the run's cohort law never stamps). "
                    "The rule: a fan-out source's children RIDE the source "
                    "row's already-resolved reservation names — one concrete "
                    "bucket per RUN. Declare the keyed reservation on the "
                    "source step (its declared payload face resolves it), "
                    "and the arms ride the source's cohort."
                )
        normalized[tag] = arm
    graph = source.graph
    source_node = graph.nodes.get(source.key)
    if source_node is None:
        raise WorkflowBuildError(
            f"route's promise {source.key!r} is not a node of this "
            "graph — routes attach to a wired source"
        )
    if source_node.map_item is not None or source_node.map_arms is not None:
        raise WorkflowBuildError(
            f"node {source.key!r} already carries a map or a route — a node "
            "finalizes once (one fork); wire the second from a distinct source"
        )
    _refuse_unbound_keyed_reservations(source_node, what=what)
    _refuse_skipped_fan_out_source(source_node, what=what)
    # an arm overriding the actor stamps none of the source's reservation names
    # (a different cohort — inheriting the source's cap onto it would be the
    # silent lie) — so the override would silently drop the run's own keyed
    # cap: the arm's children running outside the run's per-run bucket. The
    # same law the capped handle keeps (an override may not drop a cap
    # silently): the wiring refuses.
    for tag, arm in normalized.items():
        if (
            arm.actor is not None
            and arm.actor != source_node.actor
            and any(isinstance(entry, KeyedReservationRef) for entry in source_node.reservations)
        ):
            raise WorkflowBuildError(
                f"route arm {tag!r} overrides the actor to {arm.actor!r} while "
                f"the source step {source.key!r} declares a keyed reservation — "
                "the override drops the run's own cap: the arm's children "
                "would run OUTSIDE the run's per-run bucket (a different "
                "cohort stamps none of the source's names). THE RULE: the "
                "run's cap holds or the wiring refuses — keep the arms on "
                "the source's actor (they ride the source's cohort), or "
                "split the arm onto its own step with its own declared cap."
            )
            # a same-actor arm declaring its own reservation names stamps its names
        # on the arm's rows — the source's keyed run cap never rides them (the
        # arm's rows leave the run's cohort). The override law's other face:
        # the run's cap holds or the wiring refuses.
        if arm.reservations and any(
            isinstance(entry, KeyedReservationRef) for entry in source_node.reservations
        ):
            raise WorkflowBuildError(
                f"route arm {tag!r} declares its own reservations while the "
                f"source step {source.key!r} declares a keyed reservation — "
                "the arm's own names replace the run's keyed cap on the "
                "arm's rows (the silent drop of the run's per-run bucket). "
                "THE RULE: the run's cap holds or the wiring refuses — "
                "either keep the source's (drop the arm's own "
                "reservations= so the arm rides the source's cohort), or "
                "put the arm on its own step with its own declared cap."
            )
    if source_node.cache:
        # cache=True on a typed-route source wedges the run forever at the
        # first cache hit — the hit path never rebuilds the route fork (the arm
        # dispatch reads the element's runtime type; the cached envelope
        # carries only encoded dicts — the fork cannot be rebuilt from it), the
        # route children never spawn, the join never fires, and the run stands
        # wedged with the source row reading `succeeded` wearing a wf_cache_hit
        # receipt (the live repro: recorded live). The typed refusal names the
        # alternative: the fork is the engine's own machinery — cache the
        # deterministic arm bodies' work (each arm's expensive step its own
        # cache=True), never the fork-spawning source.
        raise WorkflowBuildError(
            f"node {source.key!r} declares cache=True and now carries a "
            "typed route — the combination is refused: at the first "
            "cache hit the source terminalizes from the cached envelope "
            "and the route fork NEVER SPAWNS (the arm dispatch reads the "
            "element's runtime type, which the cached envelope cannot "
            "carry) — the route's children and join never exist, the "
            "downstream waits forever, and the run wedges with the "
            "source reading succeeded. Cache the route's ARMS' work, not "
            "the fork: leave the source uncached and let each arm's own "
            "downstream cacheable step (its deterministic, "
            "addressable subwork) carry the cache=True"
        )
    if source_node.loop_spec is not None:
        # A loop node is a PARTIAL fork builder: the loop driver's success
        # finalizes build the MAP fork only (``_map_fork``), and they never
        # supply the route's ``prebuilt_route_fork`` — so a typed route
        # attached to a ``loop()`` source would never build its arms or its
        # join, the declared consumers would never be claimable, and the run
        # could report success over a route that routed nothing. Refused
        # explicitly (not incidentally by the source-body door below: a loop
        # node declares ``loop_body``, never ``body``, and that is not the
        # author's mistake). The alternatives are named.
        raise WorkflowBuildError(
            f"route's source {source.key!r} is a loop node — a typed route "
            "cannot attach to a loop() source: the loop driver never builds "
            "a route fork (its success finalizes fork a map's children "
            "only), so the route's arms and join would never be created, "
            "its consumers would never be claimable, and the run would "
            "report success having routed nothing. Attach a CALLABLE map "
            "to the loop node (map_source(loop_node, body)), or route the "
            "loop's output from a downstream step"
        )
    # The union members, resolved (the same resolution E5 and the codec
    # read — the resolved-hints seam; the actor handle unwrapped first).
    source_body = source_node.body
    if source_body is not None:
        inner = inner_fn(source_body)
        hints = body_hints(inner)
        returned = hints.get("return")
        members: set[type[BaseModel]] = set()
        if returned is None:
            # The message's truth: an unresolvable return annotation (a
            # function-scope model, a string the compile cannot chase —
            # body_hints resolved {}) is not a body that "does not
            # declare" — it declared and the compile cannot resolve it.
            # The refusal names the resolution failure (the remedy: name
            # the model at module scope so the annotation resolves).
            #
            # The two faces, distinguished — a body with no return
            # annotation also resolves to hints {} and would get the
            # cannot-resolve refusal, a lie in the other direction. The
            # discriminator is the raw annotation dict's own "return" key
            # (presence survives every resolution failure; the strings'
            # VALUES never resolve here):
            declared_raw = getattr(inner_fn(source_body), "__annotations__", {})
            if "return" in declared_raw:
                raise WorkflowBuildError(
                    f"route's source {source.key!r} has a return annotation "
                    "the compile CANNOT RESOLVE — the route keys its arms by "
                    "the union MEMBERS (the resolved hints are the only "
                    "resolution): move the element models to module scope so "
                    "the list[...] return resolves"
                )
            raise WorkflowBuildError(
                f"route's source {source.key!r} does not declare a "
                "list[...] return — the route is a MAP face: the source "
                "produces the elements' list, the arms key its members"
            )
        if get_origin(returned) is list:
            (element_type,) = get_args(cast("type[object]", returned))
            union_members = (
                get_args(element_type) if get_origin(element_type) is not None else (element_type,)
            )
            for member in union_members:
                if not (isinstance(member, type) and issubclass(member, BaseModel)):
                    raise WorkflowBuildError(
                        f"route's source {source.key!r} declares a return "
                        f"element {member!r} that is not a pydantic model — "
                        "the route dispatches by the element's TYPE TAG and "
                        "decodes into the arm's declared model: a non-model "
                        "member has no declared shape to decode"
                    )
                members.add(member)
            declared = set(normalized)
            wanted = {type_tag(m) for m in members}
            if declared != wanted:
                missing = sorted(wanted - declared)
                unknown = sorted(declared - wanted)
                raise WorkflowBuildError(
                    f"route over {source.key!r} is not total — missing "
                    f"{missing}, unknown {unknown}. A non-total route is "
                    "refused at the wiring: the element it drops would route "
                    "NOTHING (the silent drop the route exists to refuse; "
                    "the validator's E15-route-totality re-proves this fence "
                    "from the compiled graph, and the runtime's "
                    "RouterNotTotal names the body that lied)."
                )
        else:
            raise WorkflowBuildError(
                f"route's source {source.key!r} does not declare a "
                "list[...] return — the route is a MAP face: the source "
                "produces the elements' list, the arms key its members"
            )
    else:
        raise WorkflowBuildError(
            f"route's source {source.key!r} declares no body — a route "
            "attaches to a wired source node"
        )
    source_node.map_arms = normalized
    source_node.map_queue = queue
    source_node.map_max_attempts = max_attempts
    source_node.map_on_failure = on_failure
    source_node.map_aggregate = aggregate
    source_node.map_child_driven = child_driven
    # never a silent fail-open. an arm body carrying capacity terms is either
    # carried (the arm's own declaration — the passthrough above) or the wiring
    # refuses.
    for arm_tag, arm in normalized.items():
        handle = _capped_handle_of(arm.body)
        if handle is None:
            # a default-owner arm body handle is not "capped" (nothing to
            # refuse), but its owner face still flows when the placement keeps
            # the actor — the same-cohort conflict law reads it.
            if (arm.actor is None or arm.actor == source_node.actor) and is_workflow_actor(
                arm.body
            ):
                _wire_handle_terms_into_node(source_node, arm.body, what=f"route arm {arm_tag!r}")
            continue
        overrides = arm.actor is not None and arm.actor != source_node.actor
        if overrides:
            uncovered = _uncovered_handle_terms(arm, handle)
            if uncovered:
                raise WorkflowBuildError(
                    f"route arm {arm_tag!r}'s body carries capacity terms "
                    f"({', '.join(uncovered)}) — the handle's capacity "
                    "terms would be dropped by the placement override "
                    f"(actor={arm.actor!r}): the arm's cohort projects no "
                    "capacity and the guard fails open by rename. Declare "
                    "the terms on the override (RouteArm(max_concurrent=…,"
                    "reservations=…, result_ttl=…)) or keep the handle's "
                    "actor."
                )
        else:
            _wire_handle_terms_into_node(source_node, handle, what=f"route arm {arm_tag!r}")
    join_key = f"{source.key}.join"
    graph.add(
        NodeDecl(
            key=join_key,
            actor=source_node.actor,
            queue=queue,
            body=None,  # the default identity packer (the join's result is the arms' returns — the typed sum)
            parents=(source.key,),
            on_failure=on_failure,
            kind="map_join",
            result_type=_list_result_type(
                union_types([result_type_from_body(arm.body) for arm in normalized.values()])
            ),
        )
    )
    return cast(
        "Promise[list[object]]", Promise(join_key, list[object], graph)
    )  # Why: the join promise's runtime data_type stays the packing declaration (list[object]) read back by validate(); the static face is the verb's overload (Promise[list[R]], R solved at the call site). The cast is the seam.


def route[S, R](
    source: Promise[S],
    arms: Mapping[type, RouteArm[R] | Callable[..., Awaitable[R]]],
    *,
    queue: str = "default",
    on_failure: EdgeFailurePolicy = "fail_closed",
    max_attempts: int = 3,
    aggregate: Callable[[list[Any]], object] | None = None,
    child_driven: bool = False,
) -> Promise[list[R]]:
    """Wire a typed route over *source*'s items (the graph DSL's face of the
    type-tagged Route): the source's body returns the elements' list
    (``list[ImageItem | AudioItem]``), and *arms* keys the union member types
    to the arm bodies. Each element runs its type's arm as a fresh job with
    per-item ledger identity, and the fork's child row names its arm:
    ``<source>.item:<module.qualname>``. The children feed the derived
    ``<source>.join``, joined back by construction, and the join packs the
    arms' returns verbatim into the typed sum (``Promise[list[R]]``, with R
    solved to the union of the arms' returns). Verbatim means one join element
    per child, with the arm's return as-is: an arm returning ``Report`` packs
    ``list[Report]``, and an arm returning ``list[RowOutcome]`` packs that list
    as one element (the shape nests, so the join is
    ``list[list[RowOutcome]]`` and the consumer's annotation must declare the
    nesting or the decode fails loudly). Flatten the nested join in a
    downstream consumer when a flat list is wanted.

    An arm spelled ``RouteArm(body=process_image, queue="gpu")`` stamps its
    children's actor and queue (``processA`` on the gpu queue, ``processB`` on
    the io queue), and the rows are the receipt. A bare ``Callable`` arm
    defaults to the route's own ``queue=`` and the source's actor. Per-arm
    admission terms ride the same shape: ``RouteArm(rate_limits=[...])``
    stamps the arm's own token buckets onto its children's rows.

    The arm body's declared parameter type is the decode's target: the jsonb
    element re-validates into the arm's model at the typed boundary, a
    mis-declared arm fails loudly in the coercion, and a duck-typed arm
    (``dict``, unannotated, or ``Any``) is refused at build with
    ``E15-route-totality``.

    Totality is enforced at three boundaries. The wiring verb refuses a
    non-total route before any row exists (missing or unknown members are
    named). The validator's ``E15-route-totality`` re-validates the fence from
    the compiled graph independently of the checker, because the compiled
    graph is public mutable data. The runtime door raises
    :class:`taskq.workflows.RouterNotTotal` for an element whose type has no
    arm (a body that lied about its union) or a source return that is not the
    declared ``list[...]`` at all (a forgotten ``return`` or a bare model
    instead of ``[model]``): the source terminal-fails with
    ``error_class='RouterNotTotal'``, nothing routes, and the run fails. The
    stringly ``skip=`` predicate face is deprecated for dispatch because a
    decoded-dict predicate can drop an element from every arm and terminalize
    succeeded-having-routed-nothing; use the typed route.

    ``map_source(src, {A: fn_a, B: fn_b})`` is this verb's dict form with the
    same lowering for the per-element case at the map face.

    ``child_driven=True`` is the escape from the fan-in bound. A route or map
    over an input past :data:`MAX_FAN_IN_PER_JOIN` is refused with
    :class:`taskq.workflows.FanInBoundExceededError`; the child-driven join
    shape is declared here at the wiring, and the fire counts its terminal
    children from the edge ledger rather than the per-joined-row counter
    cache. The choice is recorded on the joined node's
    ``metadata.join_shape='child_driven'``. Prefer partitioning the map over
    the escape; the guide's fan-in section compares both.

    ``aggregate=`` is recorded on the workflow definition and evaluated at
    read time without writing, through
    ``read_map_aggregate(pool, wsql, flow_id, parent_id)``. The router takes a
    list source; a single-value ``Promise[A | B]`` is refused at build because
    the chain step's in-body ``Route`` is the single-value routing face."""
    return cast(
        "Promise[list[R]]",
        _attach_route(
            source,
            cast("Mapping[type, RouteArm[object] | Callable[..., Awaitable[object]]]", arms),
            what=f"route {source.key!r}",
            queue=queue,
            on_failure=on_failure,
            max_attempts=max_attempts,
            aggregate=aggregate,
            child_driven=child_driven,
        ),
    )  # Why: the promise's static type is the overload's Promise[list[R]] (R solved from the arms' bodies' returns — the union of the arms); the attachment erases to list[object] — the cast is the seam.


def gather[R](
    promises: list[Promise[R]], *, on_failure: EdgeFailurePolicy = "fail_closed"
) -> Promise[list[R]]:
    """The all-upstream join: ``gather([pa, pb]) → Promise[list[R]]``, the
    flat shape with the element type preserved. A homogeneous gather over
    ``Promise[Report]`` values is a ``Promise[list[Report]]`` (the generic's
    join face); a heterogeneous gather infers the union of its element types,
    so ``Report`` and ``Config`` promises join to
    ``Promise[list[Report | Config]]``. Upcast the list at the call site
    (``mixed: list[Promise[object]] = [p_report, p_config]``) when you want
    ``Promise[list[object]]``. The join's default body packs the decoded
    parents, and a consumer of the gather's promise is the join's downstream
    (a normal step). ``gather([])`` is refused at the verb."""
    if not promises:
        raise WorkflowBuildError(
            "gather([]) is the stranded invisible join — a join over zero "
            "upstreams can never fire (declare the parents, or drop the join)"
        )
    graph = promises[0].graph
    node_key = graph.auto_key("gather")
    # The smuggle check (the same check step() runs):
    # every joined promise must belong to the active recorder, not merely
    # to the first promise's graph (a build running under one graph while
    # joining promises from two others is exactly the smuggle).
    from taskq.workflows.api._graph import active_graph as _active_graph

    recorder = _active_graph()
    for p in promises:
        if p.graph is not recorder:
            graph.record_smuggle(node_key, p.key)
    element_types: list[object] = []
    for promise in promises:
        parent_node = promise.graph.nodes.get(promise.key)
        if parent_node is not None and parent_node.result_type is not None:
            element_types.append(parent_node.result_type)
        else:
            element_types.append(getattr(promise, "data_type", object))
    result_type = _list_result_type(union_types(element_types))
    array_element_types = [_json_array_element_type(item) for item in element_types]
    if array_element_types and all(item is not None for item in array_element_types):
        arrays = cast("list[tuple[object, bool]]", array_element_types)
        # JSONB persists tuples as arrays too. When every parent produces an
        # array the gather flattens one level. Optional arrays permit both the
        # flattened shape and the ordinary parent list.
        flat_result_type = _list_result_type(union_types([item[0] for item in arrays]))
        if all(item[1] for item in arrays):
            result_type = flat_result_type
        else:
            result_type = union_types([result_type, flat_result_type])
    graph.add(
        NodeDecl(
            key=node_key,
            actor="wf",
            queue="default",
            body=None,
            parents=tuple(p.key for p in promises),
            on_failure=on_failure,
            kind="gather",
            result_type=result_type,
        )
    )
    return cast(
        "Promise[list[R]]", Promise(node_key, list[object], graph)
    )  # Why: the join promise's static type is Promise[list[R]] (the element type preserved); the runtime data_type stays the packing declaration (list[object]) read back by validate(). The cast is the seam.


def chain_source(
    chain: Chain,
    source_body: BodyFn,
    *args: object,
    key: str | None = None,
    actor: str = "wf",
    queue: str = "default",
    max_attempts: int = 3,
    policy: ExecutionPolicy | None = None,
) -> Promise[None]:
    """Wire a chain source with its own execution policy.

    Source terms resolve only from this call, the source handle, and the
    compatibility kwargs; ``Chain.default_policy`` belongs to record leaves
    and is deliberately not inherited by the source.

    ``source_body`` is a paged generator, and each ``ctx.emit_batch`` yield
    is one page's emit transaction. The chain's step rows exist only from
    the emit onward, and the runner routes them from the compiled chain
    rather than as graph nodes. Only a compiled chain source owns
    ``ctx.emit_batch``. ``ctx.cursor`` reads that source's committed checkpoint,
    and the page capacity bound is the workflow's ``max_in_flight`` declaration.
    """
    graph = active_graph()
    node_key = key or chain.name
    step_keys = set(chain.steps)
    # The node key this call is about to add joins the checked set. A
    # ``chain_source`` keyed as one of its OWN chain's step keys was accepted
    # before only because the check ran before the key existed — and at runtime
    # ``_execute_claimed_tail`` resolves the row through ``_chain_steps`` (keyed
    # by chain STEP keys), so the source's own finalize is misrouted into the
    # chain router and a route attached to it silently discards its fork.
    claimed = step_keys | {node_key}
    existing = set(graph.nodes) | {k for c in graph.chains for k in c.steps}
    clashes = (claimed & existing) | ({node_key} & step_keys)
    if clashes:
        raise WorkflowBuildError(
            f"chain {chain.name!r}'s step keys {sorted(clashes)} collide "
            "with the source node key, wired nodes, or another chain's steps "
            "— a step key is the ledger's identity, never a shadow"
        )
    graph.chains.append(chain)
    sources: list[tuple[str, object]] = []
    for arg in args:
        sources.append(("p", arg.key) if isinstance(arg, Promise) else ("d", arg))
    if any(kind == "p" for kind, _value in sources):
        declarations = (
            *(
                policy.rate_limits
                if policy is not None and isinstance(policy.rate_limits, Sequence)
                else ()
            ),
            *(
                policy.reservations
                if policy is not None and isinstance(policy.reservations, Sequence)
                else ()
            ),
        )
        if any(
            isinstance(value, KeyedRateLimitRef | KeyedReservationRef) for value in declarations
        ):
            raise WorkflowBuildError(
                "chain_source with parent-derived payloads cannot resolve keyed admission; "
                "declare admission on the emitted record steps instead"
            )
    resolved = resolve_source_execution_policy(
        source_body=source_body,
        policy=policy,
        actor=actor,
        queue=queue,
        max_attempts=max_attempts,
        payload_values=tuple(value for kind, value in sources if kind == "d"),
    )
    graph.add(
        NodeDecl(
            key=node_key,
            actor=resolved.actor,
            queue=resolved.queue,
            body=source_body,
            parents=tuple(str(value) for kind, value in sources if kind == "p"),
            args=tuple(sources),
            max_attempts=resolved.max_attempts,
            retry_kind=resolved.retry_kind,
            rate_limits=resolved.rate_limit_decls,
            max_concurrent=resolved.max_concurrent,
            reservations=resolved.reservation_decls,
            result_ttl=resolved.result_ttl,
            priority=resolved.priority,
            start_to_close=resolved.start_to_close,
            capacity_owner=resolved.capacity_owner,
            kind="chain_source",
            chain=chain,
            execution_policy=resolved,
            result_type=result_type_from_body(source_body),
        )
    )
    return Promise(node_key, None, graph)


def chain_barrier(
    source: Promise[object],
    *,
    actor: str | None = None,
    queue: str | None = None,
) -> Promise[ChainBarrierSummary]:
    """Wire the ALL-EMITTED barrier over a ``chain_source``: the barrier
    node resolves once the source has finished emitting and every emitted
    record's chain branch is terminal, and hands the
    :class:`ChainBarrierSummary` downstream.

    The promise arrives through a plain ``step`` argument like any other
    produced value; the WAIT itself is not an edge from the source (the
    barrier is born with its own reserved dependency, so the source to
    barrier relation must never be counted as a join parent). Everything
    downstream of the barrier is stamped as post-barrier at create, and the
    emit-capacity observation exempts those rows' dependency waits: an armed
    barrier behind a full-capacity page must not deadlock its own chain.

    ``actor=None`` / ``queue=None`` inherit the source node's RESOLVED
    placement; an explicit value overrides that field alone. Empty or
    whitespace-only explicit values are refused here, before any row exists.

    Fail-closed in this shape: the barrier reports a summary only when every
    record has a terminal verdict, so there is no ``on_failure`` collection
    mode to declare. If the source fails, crashes, or poisons a page, or any
    emitted record's chain step fails, in-flight siblings drain without a
    peer-cancel storm. The barrier is fenced ``failed_parent``, the run fails
    with ``UnabsorbedNodeFailure`` on the root, and downstream steps do not
    run. For partial-success workflows, route degraded records to a fallback
    step inside the chain, or query the chain rows directly.

    The summary carries ``source_key``, ``emitted_records``,
    ``succeeded_records``, ``failed_records``, ``cancelled_records``, and
    ``cursor`` (the source's final committed checkpoint). The conservation
    identity ``emitted == succeeded + failed + cancelled`` holds exactly,
    and a record with both a failed and a succeeded hop counts once, in
    ``failed_records``. The barrier body verifies conservation, zero live
    records, and one group per emitted record before returning, and fails
    on any discrepancy.

    The barrier waits for every emitted record's chain steps to reach a
    terminal state, including steps parked in ``ctx.wait_signal`` or
    ``ctx.wait_until`` and awaited ``ctx.spawn_flow(...).wait()`` child
    flows. It does not wait for detached fire-and-forget ``spawn_flow``
    children or for asynchronous terminal effects declared with
    ``RetrySpec(on_exhaustion=...)``.

    The barrier is created armed (``deps_pending=1``,
    ``metadata.blocking_reason='chain_barrier'``) with no ``wf_edge`` from
    the source. The engine releases it reactively in the finalizing
    transaction of the last branch, or of the source itself when zero
    records were emitted, with one ``wf_join_fire`` row, and the workflow
    sweep heals any missed release. Operator retry re-arms a
    ``failed_parent`` or ``flow_dead`` barrier, and run cancellation fences
    it like any waiting row. Build-time refusals: a non-``chain_source``
    parent, a second barrier on the same source, a cross-graph source, and a
    downstream consumer incompatible with ``ChainBarrierSummary``.
    """
    graph = active_graph()
    node_key = f"{source.key}.barrier"
    if any(node_key in chain.steps for chain in graph.chains):
        raise WorkflowBuildError(
            f"chain_barrier({source.key!r}) derives the node key {node_key!r}, "
            "which a declared chain already uses as a step key — a step key is "
            "the ledger's identity, never a shadow; rename the chain step"
        )
    if source.graph is not graph:
        # The cross-graph smuggles are RECORDED, never raised mid-build (the
        # one-pass report): validate's E7 refuses the graph before any row.
        graph.record_smuggle(node_key, source.key)
    source_node = graph.nodes.get(source.key) if source.graph is graph else None
    if source.graph is graph and source_node is None:
        raise WorkflowBuildError(
            f"chain_barrier(source={source.key!r}): the promise names no node in "
            "this workflow's graph — wire the barrier over the promise a "
            "chain_source returned"
        )
    if source_node is not None and source_node.kind != "chain_source":
        raise WorkflowBuildError(
            f"chain_barrier(source={source.key!r}): the barrier waits on a "
            f"chain_source's emitted records, but this node is a "
            f"{source_node.kind!r} — the all-emitted barrier has no meaning "
            "over a node that emits no chain records"
        )
    if any(node.barrier_source == source.key for node in graph.nodes.values()):
        raise WorkflowBuildError(
            f"chain_barrier(source={source.key!r}): this source already has a "
            "barrier — one barrier per chain (two would race to release the "
            "same drained chain)"
        )
    if actor is not None and not actor.strip():
        raise WorkflowBuildError(
            f"chain_barrier(source={source.key!r}) declares actor={actor!r} — "
            "an explicit actor must be a non-empty string (pass None to "
            "inherit the chain source's actor)"
        )
    if queue is not None and not queue.strip():
        raise WorkflowBuildError(
            f"chain_barrier(source={source.key!r}) declares queue={queue!r} — "
            "an explicit queue must be a non-empty string (pass None to "
            "inherit the chain source's queue)"
        )
    # The placement inherits the source's RESOLVED terms; an explicit value
    # overrides one field independently. A smuggled source carries no node
    # here, and the graph is already refused by E7, so the fallback placement
    # is never materialized.
    barrier_steps: tuple[str, ...] = ()
    barrier_start: str | None = None
    if source_node is not None and isinstance(source_node.chain, Chain):
        barrier_steps = tuple(source_node.chain.steps)
        barrier_start = source_node.chain.start
    from taskq.workflows._barrier import chain_barrier_body

    barrier_body = chain_barrier_body(source.key, barrier_start, barrier_steps)
    graph.add(
        NodeDecl(
            key=node_key,
            actor=actor if actor is not None else (source_node.actor if source_node else "wf"),
            queue=queue if queue is not None else (source_node.queue if source_node else "default"),
            # The barrier's body is the summary reporter: it runs once the
            # barrier has released (its reserved dependency resolved) and hands
            # the drained chain's per-record accounting downstream. The chain's
            # start and step keys ride the body's closure — they are the graph's
            # own declaration — and the create stamps the step keys on the row
            # for the release probe and the crash healer. An unresolvable
            # declaration (a smuggled source, whose graph E7 refuses) reaches
            # the body with no chain, and the body fails loudly rather than
            # reporting an empty account.
            body=barrier_body,
            kind="chain_barrier",
            barrier_source=source.key,
            result_type=result_type_from_body(barrier_body),
        )
    )
    return Promise(node_key, ChainBarrierSummary, graph)


def sink(*dropped: Promise[object]) -> None:
    """Explicit fire-and-forget: the dropped promises are recorded in the
    compiled metadata, never silent (produced-never-consumed rejects the ones
    nobody declared)."""
    graph = active_graph()
    graph.sunk = (*graph.sunk, *(p.key for p in dropped))


def build[R](result: Promise[R], *residuals: Promise[Never]) -> Promise[R]:
    """The terminal completeness point: it names the workflow's result and
    accounts for every residual promise. The residual slot is
    ``Promise[Never]``, a handle whose body produces nothing (annotated
    ``-> NoReturn``). :class:`Promise` is covariant, so every real promise
    (``Promise[Report]``, and so on) is rejected in the slot: an unconsumed
    data handle passed to ``build`` is a checker error, the same shape
    validate's ``E2-produced-never-consumed`` rejects at build (two faces of
    one rule). At runtime the residuals are recorded so the
    produced-never-consumed rule never flags them."""
    graph = active_graph()
    graph.sunk = (*graph.sunk, *(p.key for p in residuals))
    graph.terminal = result.key
    # a foreign promise named terminal or residual is recorded for validate's
    # E7 report.
    for p in (result, *residuals):
        if p.graph is not graph:
            graph.record_smuggle(graph.terminal or "<terminal>", p.key)
    return result

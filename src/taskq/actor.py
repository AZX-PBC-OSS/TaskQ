"""Typed actor decorator and registration handle.

The :func:`actor` decorator is the user-facing entry point for
registering an async handler with the worker. It introspects the
handler's signature, validates it, and returns an :class:`ActorRef`
parameterized on the handler's payload (``P``) and return (``R``)
types.

Handler signatures follow the FastAPI principle, *declare what you
need*. The decorator accepts any of these shapes:

- ``async def fn(payload: P) -> R``, payload only.
- ``def fn(payload: P) -> R``, payload only (sync).
- ``async def fn(payload: P, ctx: JobContext[P]) -> R``, payload + context.
- ``async def fn(payload: P, *, db: DbSession, http: HttpClient) -> R``, payload + DI deps.
- ``async def fn(payload: P, ctx: JobContext[P], *, db: DbSession) -> R``, all three.

The first parameter is always the validated payload (``P: BaseModel``).
The optional second positional parameter is the typed
:class:`JobContext`. Any further parameters are dependency-injection
requests: their names and annotations are captured on
:attr:`ActorRef.dependencies` and resolved by the worker's DI pass at
dispatch time. Whether deps arrive as keyword-only (``*, db: ...``) or
positional is up to the handler, the dispatcher always passes them
as keyword arguments.

Sync functions (plain ``def``) are accepted and dispatched to
:func:`asyncio.to_thread`, freeing the event loop for other work.
Sync actors must cooperate with cancellation by polling
:meth:`JobContext.should_abort`. LOOP-scoped DI dependencies (e.g.
``asyncpg.Connection``) are not thread-safe and should not be used
from sync actors.

The ref carries a :class:`pydantic.TypeAdapter` for ``R`` so the
:class:`~taskq.client._handle.JobHandle` can round-trip the actor's
return value through the JSONB ``result`` column without losing the
type parameter.

Decoration-time validation is strict: the decorator validates annotations
on payload, ctx, and DI parameters. Sync (``def``) and async (``async def``)
handlers are both accepted.

The decorator also accepts ``tags=[...]``: job tags validated with the same
grammar as the enqueue path, deduplicated preserving first-occurrence order,
and stored as an immutable :attr:`ActorRef.tags` tuple on the ref.
"""

import asyncio
import inspect
import typing
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    Final,
    Protocol,
    cast,
    get_type_hints,
    overload,
)

import structlog
from pydantic import BaseModel, TypeAdapter

from taskq._tags import validate_and_dedup_tags
from taskq.actor_config import (
    CAPACITY_OWNER_OPERATOR,
    UNSET,
    CapacityOwner,
    Unset,
    normalize_retention_days,
    validate_capacity_owner,
)
from taskq.backend._protocol import (
    _QUEUE_NAME_MAX_CHARS,  # pyright: ignore[reportPrivateUsage]  # Why: the queue name's btree bound governs the actor name's too (the two share the composite dispatch indexes); one constant, no drift.
    DEFAULT_UNIQUE_STATES,
    JobStatus,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name validator; the enqueue path (client._args) runs the same one, so the charset cannot drift between the two chokepoints.
    validate_unique_for,
    validate_unique_states,
)
from taskq.constants import check_payload_float_constraints, check_priority_domain
from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.retry import (
    ActorConfigLike,
    OnCancel,
    OnRetryExhausted,
    OnSuccess,
    RetryClassifierHook,
    RetryPolicy,
)

if TYPE_CHECKING:
    from taskq.context import JobContext

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

__all__ = ["KEEP", "ActorFn", "ActorFnWithCtx", "ActorHandler", "ActorRef", "KeepOption", "actor"]


class KeepOption:
    """Sentinel marking an option :meth:`ActorRef.with_options` leaves unchanged.

    Distinct from :data:`~taskq.actor_config.UNSET` (which declares a
    capacity option omitted) and from ``None`` (which clears a nullable
    option), so omitted, ``UNSET``, ``None`` and an explicit value all stay
    unambiguous. Typed wrappers forwarding to :meth:`ActorRef.with_options`
    can use :data:`KEEP` (typed as :class:`KeepOption`) as their default.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "KEEP"


KEEP: Final[KeepOption] = KeepOption()


type ActorFn[P_: BaseModel, R_: (BaseModel | None)] = Callable[[P_], Awaitable[R_]]
"""Actor handler that takes only a payload.

The dispatcher injects nothing beyond the validated payload model.
Use this shape for actors that don't need cancellation cooperation,
attempt counters, or other context fields.
"""


type ActorFnWithCtx[P_: BaseModel, R_: (BaseModel | None)] = Callable[
    [P_, JobContext[P_]],
    Awaitable[R_],
]
"""Actor handler that takes a payload and a typed :class:`JobContext`.

Declare ``ctx: JobContext[YourPayload]`` as the second parameter to
opt into context injection. The dispatcher constructs the context per
attempt, populates it with the validated payload and a fresh
:class:`asyncio.Event` for cooperative cancellation, then passes it
to the handler. Handlers that don't declare ``ctx`` skip this work.
"""


class ActorHandler[P_: BaseModel, R_: BaseModel | None](Protocol):
    """Most-general actor signature: payload first, then ctx and/or DI deps.

    Pyright infers ``P_`` from the first positional parameter (the
    payload model) and ``R_`` from the awaited return type, regardless
    of how many additional ``ctx`` / DI parameters the handler
    declares. This lets the :func:`actor` decorator preserve full
    payload-and-result inference for FastAPI-style handlers like::

        async def my_actor(
            payload: OrderPayload,
            ctx: JobContext[OrderPayload],
            *,
            db: DbSession,
            http: HttpClient,
        ) -> OrderResult: ...

    Without ``ActorHandler``, callers would have to choose between
    :data:`ActorFn` (payload only) and :data:`ActorFnWithCtx` (payload
    + ctx), neither of which describes the DI case.
    """

    async def __call__(self, payload: P_, /, *args: object, **kwargs: object) -> R_: ...


class ActorRef[P: BaseModel, R: BaseModel | None]:
    """Typed reference to a registered actor.

    Created by the :func:`actor` decorator. Not callable directly via
    the queue path, enqueue jobs by passing this ref to
    :meth:`JobsClient.enqueue(ref, payload) <taskq.client.JobsClient.enqueue>`.
    Direct in-process invocation (``await my_actor(payload, ...)``) is
    available for tests and simulators.

    The two type parameters carry the actor's payload and result types
    end-to-end:

    - ``payload_type`` re-validates raw dispatch-time payloads back to
      ``P`` (via :meth:`pydantic.BaseModel.model_validate`).
    - ``result_adapter`` round-trips actor returns through the JSONB
      ``result`` column (``dump_python(mode="json")`` on the worker
      side, ``validate_python`` on the client side).

    Attributes:
        max_concurrent: Fleet-wide concurrency cap for this actor.
            ``None`` means unbounded, matches the
            ``actor_config.max_concurrent IS NULL`` semantics in the
            dispatch CTE. Allowed values are ``None`` or ``int >= 0``.
            A value of ``0`` means no jobs may run for this actor
            (useful for emergency drain scenarios). This is the resolved
            runtime cap; the declared tri-state (omitted, explicitly
            unbounded, or numeric) is :attr:`declared_max_concurrent`.

            max_concurrent may transiently exceed configured value by
            up to (num_active_producers - 1) * max_concurrent per
            actor under heavy contention (or (num_producers - 1) *
            limit_n when limit_n < max_concurrent). For strict
            correctness, use ConcurrencyReservation.

        declared_max_concurrent: The ``max_concurrent`` argument as
            declared: :data:`~taskq.actor_config.UNSET` when omitted,
            ``None`` for an explicit ``max_concurrent=None``, else the
            integer. ``capacity_owner="code"`` startup sync and
            ``taskq actor-config diff`` read this, so omitting the cap
            preserves any operator-tuned stored value while an explicit
            ``None`` converges the stored column to SQL ``NULL``.

        metadata: Arbitrary key-value metadata stored in
            ``actor_config.metadata`` (``jsonb not NULL``). Must be a
            plain ``dict[str, object]``, mapping proxies and
            frozendicts are rejected at decoration time to avoid
            surprises at JSONB serialization time. ``retention_days``
            accepts an integer or ASCII digit string from 0 through
            999999999, and 0 archives terminal jobs on the next prune
            sweep.

        tags: Validated, deduplicated, order-preserving job tags
            declared for this actor, stored as an immutable tuple. Enqueue
            paths use them as the actor's default tags, so producers do not
            have to re-declare them on every enqueue. The grammar is shared
            with job tags: word characters plus interior hyphens and colons.

    Both are stored as instance fields rather than class metadata so
    pyright can infer ``P`` and ``R`` from a constructor call without
    relying on phantom-type tricks.

    ``wants_ctx`` records whether the handler declared a
    :class:`JobContext` parameter; the dispatcher passes ``ctx`` only
    when set. ``dependencies`` maps each DI parameter name to its
    annotated type, the worker's DI pass resolves these at dispatch
    time and passes them as keyword arguments to the handler. The DI
    resolver itself is an erasure boundary (see
    the resolver operates on the registered provider graph at runtime): user-declared annotations on
    DI parameters are captured here as ``type[object]`` because the
    resolver operates on the registered provider graph at runtime.
    """

    __slots__ = (
        "_fn",
        "capacity_owner",
        "declared_max_concurrent",
        "declared_max_pending",
        "dependencies",
        "is_sync",
        "isolate",
        "max_concurrent",
        "max_pending",
        "metadata",
        "name",
        "non_retryable_exceptions",
        "on_cancel",
        "on_cancel_timeout",
        "on_retry_exhausted",
        "on_retry_exhausted_timeout",
        "on_success",
        "on_success_timeout",
        "payload_type",
        "priority",
        "queue",
        "rate_limits",
        "reservations",
        "result_adapter",
        "result_ttl",
        "retry",
        "retry_classifier",
        "singleton",
        "start_to_close",
        "tags",
        "unique_for",
        "unique_states",
        "wants_ctx",
    )

    def __init__(
        self,
        *,
        name: str,
        queue: str,
        fn: Callable[..., object],
        is_sync: bool = False,
        isolate: bool = False,
        wants_ctx: bool,
        dependencies: dict[str, type[object]],
        payload_type: type[P],
        result_adapter: TypeAdapter[R],
        retry: RetryPolicy,
        result_ttl: timedelta | None,
        singleton: bool = False,
        max_concurrent: int | Unset | None = UNSET,
        max_pending: int | Unset | None = UNSET,
        metadata: dict[str, object] | None = None,
        capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
        start_to_close: timedelta | None = None,
        rate_limits: list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] | None = None,
        reservations: list[str | KeyedReservationRef | ConcurrencyReservation] | None = None,
        non_retryable_exceptions: tuple[type[BaseException], ...] = (),
        retry_classifier: RetryClassifierHook | None = None,
        on_retry_exhausted: OnRetryExhausted | None = None,
        on_retry_exhausted_timeout: float = 3.0,
        on_success: OnSuccess | None = None,
        on_success_timeout: float = 3.0,
        on_cancel: OnCancel | None = None,
        on_cancel_timeout: float = 3.0,
        priority: int = 0,
        tags: Sequence[str] | None = None,
    ) -> None:
        self.name = name
        # A malformed declared queue strands every job the actor ever
        # enqueues on a queue no worker drains; fail at decoration time
        # (import time in the common case) instead. Same validator the
        # enqueue path runs, see client._args.build_enqueue_args.
        _validate_queue_name(queue)
        self.queue = queue
        self.is_sync = is_sync
        self.isolate = isolate
        self.wants_ctx = wants_ctx
        self.dependencies = dependencies
        self.payload_type = payload_type
        # Fail closed on payload models whose float fields carry integral
        # constraints beyond the f64 exact-integer range (the neighbors
        # alias; the queue would enforce a bound the type cannot
        # represent). Decoration time is where the fix is one edit away.
        check_payload_float_constraints(payload_type, what=f"actor handler {name!r} payload model")
        self.result_adapter = result_adapter
        self.retry = retry
        self.result_ttl = result_ttl
        self.singleton = singleton
        self.declared_max_concurrent: int | Unset | None = max_concurrent
        self.max_concurrent: int | None = (
            None if isinstance(max_concurrent, Unset) else max_concurrent
        )
        self.declared_max_pending: int | Unset | None = max_pending
        self.max_pending: int | None = None if isinstance(max_pending, Unset) else max_pending
        # "operator" (the default) is the estate's own law — the stored row
        # wins on every conflict. "code" hands result_ttl and an explicitly
        # declared max_concurrent to the declaration: the startup upsert
        # rewrites them from the literal on every boot (the retry contract's
        # law, on the capacity axes), so a changed literal deploys instead of
        # silently doing nothing after first boot. Omitting max_concurrent
        # (UNSET) preserves the stored cap even under "code": only an explicit
        # declaration overrides the operator's tuned value.
        self.capacity_owner: CapacityOwner = capacity_owner
        self.metadata = {} if metadata is None else metadata
        self.unique_for = unique_for
        self.unique_states = unique_states
        self.start_to_close = start_to_close
        self.rate_limits = [] if rate_limits is None else rate_limits
        self.reservations = [] if reservations is None else reservations
        self.non_retryable_exceptions = non_retryable_exceptions
        self.retry_classifier = retry_classifier
        self.on_retry_exhausted = on_retry_exhausted
        self.on_retry_exhausted_timeout = on_retry_exhausted_timeout
        self.on_success = on_success
        self.on_success_timeout = on_success_timeout
        self.on_cancel = on_cancel
        self.on_cancel_timeout = on_cancel_timeout
        self.priority = priority
        self.tags: tuple[str, ...] = validate_and_dedup_tags(tags, what=f"actor {name!r} tags")
        # Single storage slot. Call shape varies by handler, the
        # dispatcher (or :meth:`__call__`) routes based on
        # :attr:`wants_ctx`, :attr:`dependencies`, and :attr:`is_sync`.
        self._fn: Callable[..., object] = fn

    def with_options(
        self,
        *,
        name: str | KeepOption | None = KEEP,
        queue: str | KeepOption = KEEP,
        retry: RetryPolicy | KeepOption | None = KEEP,
        result_ttl: timedelta | KeepOption | None = KEEP,
        singleton: bool | KeepOption = KEEP,
        max_concurrent: int | Unset | KeepOption | None = KEEP,
        max_pending: int | Unset | KeepOption | None = KEEP,
        metadata: dict[str, object] | KeepOption | None = KEEP,
        capacity_owner: CapacityOwner | KeepOption = KEEP,
        unique_for: timedelta | KeepOption | None = KEEP,
        unique_states: tuple[JobStatus, ...] | KeepOption = KEEP,
        start_to_close: timedelta | KeepOption | None = KEEP,
        rate_limits: list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow]
        | KeepOption
        | None = KEEP,
        reservations: list[str | KeyedReservationRef | ConcurrencyReservation]
        | KeepOption
        | None = KEEP,
        non_retryable_exceptions: tuple[type[BaseException], ...] | KeepOption = KEEP,
        retry_classifier: RetryClassifierHook | KeepOption | None = KEEP,
        on_retry_exhausted: OnRetryExhausted | KeepOption | None = KEEP,
        on_retry_exhausted_timeout: float | KeepOption = KEEP,
        on_success: OnSuccess | KeepOption | None = KEEP,
        on_success_timeout: float | KeepOption = KEEP,
        on_cancel: OnCancel | KeepOption | None = KEEP,
        on_cancel_timeout: float | KeepOption = KEEP,
        priority: int | KeepOption = KEEP,
        tags: Sequence[str] | KeepOption | None = KEEP,
    ) -> "ActorRef[P, R]":
        """Return a new :class:`ActorRef` with the given options overridden.

        A clone reuses the parent's handler-derived identity (``fn``,
        ``payload_type``, ``result_adapter``, ``is_sync``, ``wants_ctx``,
        ``dependencies``) and ``isolate`` without re-running signature
        introspection, so deriving a deployment- or test-specific variant
        costs one object construction rather than a re-decoration. The
        clone is not registered anywhere; pass it to
        :meth:`JobsClient.enqueue` directly. Register the clone for dispatch
        when changing worker-side options such as ``max_concurrent`` or
        lifecycle hooks, and register a renamed clone under its new ``name``
        so its jobs dispatch.

        Omitted options (defaulting to :data:`KEEP`) keep the parent's value.
        ``None`` clears a nullable option: ``retry`` resets to a fresh
        :class:`RetryPolicy`, ``name`` re-derives ``fn.__qualname__``,
        ``metadata`` becomes ``{}``, ``rate_limits``/``reservations`` become
        ``[]``, and the TTLs, hooks, ``retry_classifier``, ``unique_for`` and
        ``start_to_close`` clear. ``unique_for`` must be a positive
        ``timedelta`` and ``unique_states`` a non-empty tuple of known job
        statuses; an invalid effective dedup term is refused here with
        ``ValueError``. ``tags`` keeps the declaration on ``KEEP``,
        clears to ``()`` on ``None``, ``()`` or ``[]``, and otherwise replaces
        it after validating and deduplicating the sequence. ``max_concurrent``
        and ``max_pending`` are tri-state: omitted (:data:`KEEP`) preserves
        :attr:`declared_max_concurrent` / :attr:`declared_max_pending`
        (including ``UNSET``), ``UNSET`` declares the option omitted, and
        ``None`` records an explicit clear (SQL ``NULL`` when the
        declaration is converged under ``capacity_owner="code"``).

        Mutable containers are copied at the top level only: a caller-owned
        ``metadata`` dict or rate-limit list cannot be mutated through the
        clone, but nested metadata values and list elements are shared (no
        deep copy).

        An isolated actor (``isolate=True``) resolves its child process by the
        handler's module and qualname and verifies
        :func:`~taskq.worker.actor_declaration_fingerprint` at boot, so a
        clone that changed ``name``, ``retry_classifier`` or
        ``non_retryable_exceptions`` would fail there. Those three are refused
        here instead; every parent-owned option stays overridable.
        """
        if isinstance(name, KeepOption):
            effective_name = self.name
        elif name is None:
            effective_name = self._fn.__qualname__
        else:
            effective_name = name

        if isinstance(retry, KeepOption):
            effective_retry = self.retry
        elif retry is None:
            effective_retry = RetryPolicy()
        else:
            effective_retry = retry

        if isinstance(metadata, KeepOption):
            raw_metadata: dict[str, object] | None = self.metadata
        else:
            raw_metadata = metadata

        if isinstance(rate_limits, KeepOption):
            effective_rate_limits = list(self.rate_limits)
        else:
            effective_rate_limits = [] if rate_limits is None else list(rate_limits)

        if isinstance(reservations, KeepOption):
            effective_reservations = list(self.reservations)
        else:
            effective_reservations = [] if reservations is None else list(reservations)

        effective_max_concurrent = (
            self.declared_max_concurrent
            if isinstance(max_concurrent, KeepOption)
            else max_concurrent
        )
        effective_max_pending = (
            self.declared_max_pending if isinstance(max_pending, KeepOption) else max_pending
        )
        effective_queue = _keep_or(queue, self.queue)
        effective_result_ttl = _keep_or(result_ttl, self.result_ttl)
        effective_singleton = _keep_or(singleton, self.singleton)
        effective_capacity_owner: CapacityOwner = (
            self.capacity_owner if isinstance(capacity_owner, KeepOption) else capacity_owner
        )
        effective_unique_for = _keep_or(unique_for, self.unique_for)
        effective_unique_states = _keep_or(unique_states, self.unique_states)
        effective_start_to_close = _keep_or(start_to_close, self.start_to_close)
        effective_non_retryable = _keep_or(non_retryable_exceptions, self.non_retryable_exceptions)
        effective_retry_classifier = _keep_or(retry_classifier, self.retry_classifier)
        effective_on_retry_exhausted = _keep_or(on_retry_exhausted, self.on_retry_exhausted)
        effective_on_retry_exhausted_timeout = _keep_or(
            on_retry_exhausted_timeout, self.on_retry_exhausted_timeout
        )
        effective_on_success = _keep_or(on_success, self.on_success)
        effective_on_success_timeout = _keep_or(on_success_timeout, self.on_success_timeout)
        effective_on_cancel = _keep_or(on_cancel, self.on_cancel)
        effective_on_cancel_timeout = _keep_or(on_cancel_timeout, self.on_cancel_timeout)
        effective_priority = _keep_or(priority, self.priority)
        effective_tags: Sequence[str] | None = self.tags if isinstance(tags, KeepOption) else tags

        _validate_actor_options(
            what=f"ActorRef.with_options() on {self.name!r}",
            name=effective_name,
            metadata=raw_metadata,
            max_concurrent=effective_max_concurrent,
            max_pending=effective_max_pending,
            capacity_owner=effective_capacity_owner,
            priority=effective_priority,
            singleton=effective_singleton,
            unique_for=effective_unique_for,
            unique_states=effective_unique_states,
            start_to_close=effective_start_to_close,
        )

        effective_metadata = {} if raw_metadata is None else dict(raw_metadata)

        if self.isolate:
            changed = [
                field
                for field, current, requested in (
                    ("name", self.name, effective_name),
                    ("retry_classifier", self.retry_classifier, effective_retry_classifier),
                    (
                        "non_retryable_exceptions",
                        self.non_retryable_exceptions,
                        effective_non_retryable,
                    ),
                )
                if requested != current
            ]
            if changed:
                raise ValueError(
                    f"isolated actor {self.name!r} cannot change {', '.join(changed)} via "
                    "ActorRef.with_options(); the child process resolves the handler by "
                    "module and qualname and verifies the declaration fingerprint "
                    "(name, retry_classifier, non_retryable_exceptions) at boot. Declare "
                    "the change on @actor(...) instead."
                )

        _warn_retry_configuration(
            actor=effective_name, queue=effective_queue, retry=effective_retry
        )

        return ActorRef(
            name=effective_name,
            queue=effective_queue,
            fn=self._fn,
            is_sync=self.is_sync,
            isolate=self.isolate,
            wants_ctx=self.wants_ctx,
            dependencies=dict(self.dependencies),
            payload_type=self.payload_type,
            result_adapter=self.result_adapter,
            retry=effective_retry,
            result_ttl=effective_result_ttl,
            singleton=effective_singleton,
            max_concurrent=effective_max_concurrent,
            max_pending=effective_max_pending,
            metadata=effective_metadata,
            capacity_owner=effective_capacity_owner,
            unique_for=effective_unique_for,
            unique_states=effective_unique_states,
            start_to_close=effective_start_to_close,
            rate_limits=effective_rate_limits,
            reservations=effective_reservations,
            non_retryable_exceptions=effective_non_retryable,
            retry_classifier=effective_retry_classifier,
            on_retry_exhausted=effective_on_retry_exhausted,
            on_retry_exhausted_timeout=effective_on_retry_exhausted_timeout,
            on_success=effective_on_success,
            on_success_timeout=effective_on_success_timeout,
            on_cancel=effective_on_cancel,
            on_cancel_timeout=effective_on_cancel_timeout,
            priority=effective_priority,
            tags=effective_tags,
        )

    @property
    def config(self) -> ActorConfigLike:
        """This ref, viewed as the per-actor config the consumer reads.

        The registration record and the config are one object here, so
        the property is a named view rather than a second store, it
        exists so callers can say what they need (the retry policy and
        the lifecycle hooks) instead of reaching for the whole ref, and
        so the structural contract is asserted at one place.
        """
        return self

    @property
    def fn(self) -> Callable[..., object]:
        """Return the underlying handler.

        May be sync (``def``) or async (``async def``). Direct
        invocation through :meth:`__call__` is the safer path because
        it handles both shapes and enforces the declared signature.
        """
        return self._fn

    @overload
    async def __call__(self, payload: P, /, **deps: object) -> R: ...
    @overload
    async def __call__(self, payload: P, ctx: "JobContext[P]", /, **deps: object) -> R: ...
    async def __call__(
        self,
        payload: P,
        ctx: "JobContext[P] | None" = None,
        /,
        **deps: object,
    ) -> R:
        """Direct invocation, bypasses enqueue, runs the handler in-process.

        Pass a :class:`JobContext` only when the registered handler
        declared one (when :attr:`wants_ctx` is ``True``); calling with
        a context against a no-ctx handler raises :class:`TypeError`,
        and calling without a context against a ctx handler also
        raises :class:`TypeError`.

        ``deps`` mirrors the keyword arguments the worker's
        dependency-injection pass supplies in production. Tests may
        pass them explicitly; the call site is responsible for
        matching the names recorded in :attr:`dependencies`. Missing
        dependencies surface as a runtime ``TypeError`` from Python's
        argument binding.

        Production callers go through :meth:`JobsClient.enqueue`.
        """
        if self.is_sync:
            actor_kwargs: dict[str, object] = {"payload": payload, **deps}
            if self.wants_ctx:
                if ctx is None:
                    raise TypeError(
                        f"actor {self.name!r} declares 'ctx: JobContext'; "
                        "supply a context to direct invocation"
                    )
                actor_kwargs["ctx"] = ctx
            elif ctx is not None:
                raise TypeError(
                    f"actor {self.name!r} does not declare a context parameter; "
                    "call it with payload only"
                )
            return await asyncio.to_thread(self._fn, **actor_kwargs)  # type: ignore[return-value]  # Why: asyncio.to_thread erases the return type to Any; the caller type-narrows through ActorRef[R].
        if self.wants_ctx:
            if ctx is None:
                raise TypeError(
                    f"actor {self.name!r} declares 'ctx: JobContext'; "
                    "supply a context to direct invocation"
                )
            return await self._fn(payload, ctx, **deps)  # type: ignore[return-value]  # Why: _fn is typed Callable[..., object] (sync or async); caller narrows through ActorRef[R].
        if ctx is not None:
            raise TypeError(
                f"actor {self.name!r} does not declare a context parameter; "
                "call it with payload only"
            )
        return await self._fn(payload, **deps)  # type: ignore[return-value]  # Why: _fn is typed Callable[..., object] (sync or async); caller narrows through ActorRef[R].


# ── Decorator ─────────────────────────────────────────────────────────


@overload
def actor[P: BaseModel, R: BaseModel | None](  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears in the return type of overloaded signatures.
    fn: Callable[Concatenate[P, ...], Awaitable[R]] | Callable[Concatenate[P, ...], R],
    /,
) -> ActorRef[P, R]: ...  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears once in the return type of this overload.
@overload
def actor[P: BaseModel, R: BaseModel | None](  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears in the return type of overloaded signatures.
    *,
    name: str | None = None,
    queue: str = "default",
    retry: RetryPolicy | None = None,
    result_ttl: timedelta | None = None,
    singleton: bool = False,
    max_concurrent: int | Unset | None = UNSET,
    max_pending: int | Unset | None = UNSET,
    metadata: dict[str, object] | None = None,
    capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
    start_to_close: timedelta | None = None,
    rate_limits: list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] | None = None,
    reservations: list[str | KeyedReservationRef | ConcurrencyReservation] | None = None,
    non_retryable_exceptions: tuple[type[BaseException], ...] = (),
    retry_classifier: RetryClassifierHook | None = None,
    on_retry_exhausted: OnRetryExhausted | None = None,
    on_retry_exhausted_timeout: float = 3.0,
    on_success: OnSuccess | None = None,
    on_success_timeout: float = 3.0,
    on_cancel: OnCancel | None = None,
    on_cancel_timeout: float = 3.0,
    priority: int = 0,
    tags: Sequence[str] | None = None,
    isolate: bool = False,
) -> Callable[
    [Callable[Concatenate[P, ...], Awaitable[R]] | Callable[Concatenate[P, ...], R]],
    ActorRef[P, R],
]: ...  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears once in the return type of this overload.
def actor[P: BaseModel, R: BaseModel | None](  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears in the return type of overloaded signatures.
    fn: Callable[..., object] | None = None,
    /,
    *,
    name: str | None = None,
    queue: str = "default",
    retry: RetryPolicy | None = None,
    result_ttl: timedelta | None = None,
    singleton: bool = False,
    max_concurrent: int | Unset | None = UNSET,
    max_pending: int | Unset | None = UNSET,
    metadata: dict[str, object] | None = None,
    capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
    start_to_close: timedelta | None = None,
    rate_limits: list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] | None = None,
    reservations: list[str | KeyedReservationRef | ConcurrencyReservation] | None = None,
    non_retryable_exceptions: tuple[type[BaseException], ...] = (),
    retry_classifier: RetryClassifierHook | None = None,
    on_retry_exhausted: OnRetryExhausted | None = None,
    on_retry_exhausted_timeout: float = 3.0,
    on_success: OnSuccess | None = None,
    on_success_timeout: float = 3.0,
    on_cancel: OnCancel | None = None,
    on_cancel_timeout: float = 3.0,
    priority: int = 0,
    tags: Sequence[str] | None = None,
    isolate: bool = False,
) -> ActorRef[P, R] | Callable[[ActorHandler[P, R]], ActorRef[P, R]]:
    """Register an async handler as a typed :class:`ActorRef`.

    All shapes are supported, declare what you need::

        # Payload only.
        @actor
        async def my_actor(payload: MyPayload) -> MyResult:
            ...

        # Payload + typed context.
        @actor
        async def my_actor(payload: MyPayload, ctx: JobContext[MyPayload]) -> MyResult:
            ...

        # Payload + DI deps (FastAPI-style).
        @actor
        async def my_actor(
            payload: MyPayload,
            *,
            db: DbSession,
            http: HttpClient,
        ) -> MyResult:
            ...

        # Payload + ctx + DI deps.
        @actor(queue="priority")
        async def my_actor(
            payload: MyPayload,
            ctx: JobContext[MyPayload],
            *,
            db: DbSession,
        ) -> MyResult:
            ...

    Pyright infers ``P`` from the first positional parameter and ``R``
    from the return annotation, then propagates them through
    ``ActorRef[P, R]`` to :meth:`JobsClient.enqueue` and
    :class:`JobHandle[R]`.

    Args:
        max_concurrent: Fleet-wide concurrency cap for this actor.
            ``None`` means unbounded, matches the
            ``actor_config.max_concurrent IS NULL`` semantics in the
            dispatch CTE. Allowed values are ``None`` or ``int >= 0``.
            A value of ``0`` means no jobs may run for this actor
            (useful for emergency drain scenarios). Omitting the cap is
            distinct from declaring ``None``: under
            ``capacity_owner="code"`` the startup sync preserves the
            stored cap when omitted and clears it to SQL ``NULL`` when
            declared ``None``.

            max_concurrent may transiently exceed configured value by
            up to (num_active_producers - 1) * max_concurrent per
            actor under heavy contention (or (num_producers - 1) *
            limit_n when limit_n < max_concurrent). For strict
            correctness, use ConcurrencyReservation.

        max_pending: Queue-depth backpressure cap for this actor.
            ``None`` means unbounded, enqueue never rejects on capacity.
            A non-negative ``int`` limits the number of ``pending`` and
            ``scheduled`` jobs allowed before :meth:`JobsClient.enqueue`
            raises ``MaxPendingExceededError``. ``max_pending=0`` means
            never accept any jobs (every enqueue immediately rejects).
            Negative values raise ``ValueError`` at decoration time.

        capacity_owner: Who owns the stored capacity once an
            ``actor_config`` row exists. ``"operator"`` (the default):
            the literal seeds the row on first creation, and the stored
            value wins every conflict after — a changed explicit literal
            logs ``actor-config-capacity-override`` without writing, while
            omitting ``max_concurrent`` or ``max_pending`` preserves the
            stored value with no drift log. ``"code"``: the startup upsert
            converges ``result_ttl`` unconditionally on every boot and
            rewrites ``max_concurrent`` and ``max_pending`` whenever
            explicitly declared (numeric ``N`` writes ``N``, explicit
            ``None`` clears the stored cap to SQL ``NULL``), while omitting
            ``max_concurrent`` or ``max_pending`` preserves whatever value
            is currently stored without emitting drift logs. The queue
            assignment stays operator-owned for both owners (moved by
            ``taskq actor-config move-queue``). Anything other than
            ``"operator"`` or ``"code"`` raises ``ValueError`` at
            decoration time.

        singleton: Enforce at most one active job of this actor across the
            fleet (``False`` by default). When ``True``, the enqueue path
            injects ``metadata.singleton = true`` on the job row, which
            triggers the ``jobs_singleton_uniq`` partial unique index.
            Singleton enforcement is actor-scoped, not identity-scoped:
            different ``identity_key`` values for the same singleton actor
            are still blocked. ``scheduled`` is an active state for
            singleton enforcement, a snoozed singleton job blocks new
            enqueues until it terminates. For per-identity singleton
            semantics use ``max_concurrent=1`` with an ``identity`` key
            instead. The library reserves the ``metadata.singleton``
            JSONB key, callers MUST not set it manually.

        metadata: Arbitrary key-value metadata stored in
            ``actor_config.metadata`` (``jsonb not NULL``). Must be a
            plain ``dict[str, object]``, mapping proxies and
            frozendicts are rejected at decoration time to avoid
            surprises at JSONB serialization time. Pass ``None`` to
            get an empty ``dict`` (the default).

        tags: Job tags declared for this actor, validated with the job-tag
            grammar and deduplicated preserving first-occurrence order, then
            stored as an immutable tuple on :attr:`ActorRef.tags`. A bare
            string is refused rather than iterated into single characters.
            Enqueue paths use them as the actor's default tags, so producers
            do not have to re-declare them on every enqueue.

        unique_states: The set of job statuses a ``unique_for`` window
            matches. Defaults to ``("pending", "scheduled", "running",
            "succeeded")``: the window means "at most one job for this
            identity in this period", and ``succeeded`` is the state that
            says the work already happened, the precise condition the
            window exists to detect. The remaining terminal states
            (``failed``, ``cancelled``, ``crashed``, ``abandoned``) are
            excluded because they mean the work did not happen, so
            matching them would let one failure suppress the identity for
            the rest of the window. To block only concurrent execution,
            pass ``unique_states=("pending", "scheduled", "running")``;
            adding a failure state suppresses re-enqueue after a failure,
            which is rarely intended. Must be a non-empty tuple of known job
            statuses; an empty tuple, bare string, non-tuple, or unknown
            status raises ``ValueError`` at decoration time. Valid even
            without ``unique_for``.

        unique_for: Deduplication window: a positive ``timedelta`` or
            ``None`` (the default, no window). Zero, negative, and
            non-``timedelta`` values raise ``ValueError`` at decoration time.
            A valid window with no ``identity_key`` at enqueue remains a
            warn-once no-op, never an error.

        isolate: Execute this synchronous (``def``) actor inside the worker's
            pre-warmed ``spawn`` child process pool instead of
            ``asyncio.to_thread()`` (``False`` by default). Prevents GIL
            starvation of the worker event loop and enables hard
            ``start_to_close`` / cancellation termination via POSIX process
            groups. Requires a top-level importable sync payload-only handler
            (``def handler(payload: P) -> R | None``); rejects ``async def``,
            ``JobContext``, DI dependencies, lambdas, local closures, and
            ``__main__`` functions with ``ValueError`` (non-``bool`` raises
            ``TypeError``).
    """

    def _wrap(handler: Callable[..., object]) -> ActorRef[P, R]:
        return _build_ref(
            handler,
            name=name,
            queue=queue,
            retry=retry if retry is not None else RetryPolicy(),
            result_ttl=result_ttl,
            singleton=singleton,
            max_concurrent=max_concurrent,
            max_pending=max_pending,
            metadata=metadata,
            capacity_owner=capacity_owner,
            unique_for=unique_for,
            unique_states=unique_states,
            start_to_close=start_to_close,
            rate_limits=rate_limits,
            reservations=reservations,
            non_retryable_exceptions=non_retryable_exceptions,
            retry_classifier=retry_classifier,
            on_retry_exhausted=on_retry_exhausted,
            on_retry_exhausted_timeout=on_retry_exhausted_timeout,
            on_success=on_success,
            on_success_timeout=on_success_timeout,
            on_cancel=on_cancel,
            on_cancel_timeout=on_cancel_timeout,
            priority=priority,
            tags=tags,
            isolate=isolate,
        )

    if fn is not None:
        return _wrap(fn)
    return _wrap


def _resolve_hints(fn: Callable[..., object]) -> dict[str, object]:
    """Resolve ``fn``'s type hints, falling back to raw annotations.

    :func:`typing.get_type_hints` raises :class:`NameError` when a
    forward reference cannot be resolved (a common case when a user
    defines an actor in module ``A`` whose payload model is defined
    in module ``B`` and ``B`` has not yet imported ``A``). The
    fallback to ``__annotations__`` returns the unresolved string
    annotations; downstream validation surfaces a clear error if a
    string slips through where a class was expected.
    """
    try:
        return get_type_hints(fn, include_extras=False)
    except NameError:
        return dict(getattr(fn, "__annotations__", {}))


def _keep_or[T](override: T | KeepOption, current: T) -> T:
    """Return ``current`` when the option is omitted, else the override."""
    return current if isinstance(override, KeepOption) else override


def _validate_actor_options(
    *,
    what: str,
    name: str,
    metadata: dict[str, object] | None,
    max_concurrent: int | Unset | None,
    max_pending: int | Unset | None,
    capacity_owner: CapacityOwner,
    priority: int,
    singleton: bool,
    unique_for: timedelta | None,
    unique_states: tuple[JobStatus, ...],
    start_to_close: timedelta | None,
) -> None:
    """Refuse an invalid actor option declaration.

    Shared by the :func:`actor` decorator and :meth:`ActorRef.with_options`
    so a clone is held to exactly the rules its parent was built under.
    ``what`` names the declaration site in every refusal. The effective
    queue is validated by :meth:`ActorRef.__init__`, which both paths go
    through.
    """
    if not isinstance(name, str) or name.strip() == "":  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker; also keeps the length check below from raising on a non-string.
        raise ValueError(f"{what} name must be a non-empty, non-whitespace string; got {name!r}.")

    # The queue name's btree bound governs the actor name's too: jobs.actor
    # rides the composite btree dispatch probes beside jobs.queue, and an
    # incompressible name past the btree index-item limit (2704 bytes) fails
    # the jobs INSERT with an opaque storage-engine error at enqueue, far
    # from the declaration that caused it. Refused at registration instead,
    # where the fix is one edit.
    if len(name) > _QUEUE_NAME_MAX_CHARS:
        raise ValueError(
            f"{what} name exceeds {_QUEUE_NAME_MAX_CHARS} characters "
            f"(got {len(name)}); the name must fit a btree index item"
        )

    if metadata is not None and not isinstance(metadata, dict):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
        raise TypeError(
            f"{what} metadata must be a dict or None; got {type(metadata).__name__!r}.",
        )

    if metadata is not None and "retention_days" in metadata:
        normalize_retention_days(metadata["retention_days"])

    if (
        not isinstance(max_concurrent, Unset)
        and max_concurrent is not None
        and (
            isinstance(max_concurrent, bool)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: bool is an int subclass; True/False must not pass as 1/0.
            or not isinstance(max_concurrent, int)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
            or max_concurrent < 0
        )
    ):
        raise ValueError(
            f"{what} max_concurrent must be None or a non-negative integer; "
            f"got {max_concurrent!r}.",
        )

    if not isinstance(priority, int):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
        raise TypeError(f"{what} priority must be an int; got {type(priority).__name__!r}.")
    check_priority_domain(priority, what=f"{what} priority")

    if (
        not isinstance(max_pending, Unset)
        and max_pending is not None
        and (isinstance(max_pending, bool) or not isinstance(max_pending, int) or max_pending < 0)  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
    ):
        raise ValueError(
            f"{what} max_pending must be None or a non-negative integer; got {max_pending!r}.",
        )

    validate_capacity_owner(capacity_owner, what=what)

    if start_to_close is not None and start_to_close <= timedelta(0):
        raise ValueError(f"{what} start_to_close must be > 0; got {start_to_close!r}.")

    if unique_for is not None:
        validate_unique_for(unique_for, what=f"{what} unique_for")
    validate_unique_states(unique_states, what=f"{what} unique_states")

    if not isinstance(singleton, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
        raise TypeError(f"{what} singleton must be a bool; got {singleton!r}.")


def _warn_retry_configuration(*, actor: str, queue: str, retry: RetryPolicy) -> None:
    """Warn about declared retry combinations the consumer cannot honour.

    Shared by the decorator and :meth:`ActorRef.with_options` so a clone
    emits the same warnings once, against its effective name, queue and
    policy.
    """
    if retry.kind == "indefinite" and retry.time_budget is None:
        logger.warning(
            "actor-config-indefinite-no-budget",
            actor=actor,
            queue=queue,
        )

    if retry.kind != "indefinite" and retry.time_budget is not None:
        logger.warning(
            "actor-config-time-budget-ignored",
            actor=actor,
            queue=queue,
            retry_kind=retry.kind,
            time_budget=str(retry.time_budget),
        )

    if (
        retry.kind == "indefinite"
        and retry.time_budget is not None
        and retry.time_budget > timedelta(hours=24)
    ):
        logger.warning(
            "actor-config-indefinite-long-budget",
            actor=actor,
            queue=queue,
            time_budget=str(retry.time_budget),
        )


def _build_ref[P: BaseModel, R: BaseModel | None](  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears in the return type of this helper.
    fn: Callable[..., object],
    *,
    name: str | None,
    queue: str,
    retry: RetryPolicy,
    result_ttl: timedelta | None,
    singleton: bool,
    max_concurrent: int | Unset | None = UNSET,
    max_pending: int | Unset | None = UNSET,
    metadata: dict[str, object] | None,
    capacity_owner: CapacityOwner = CAPACITY_OWNER_OPERATOR,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
    start_to_close: timedelta | None = None,
    rate_limits: list[str | KeyedRateLimitRef | TokenBucket | SlidingWindow] | None = None,
    reservations: list[str | KeyedReservationRef | ConcurrencyReservation] | None = None,
    non_retryable_exceptions: tuple[type[BaseException], ...] = (),
    retry_classifier: RetryClassifierHook | None = None,
    on_retry_exhausted: OnRetryExhausted | None = None,
    on_retry_exhausted_timeout: float = 3.0,
    on_success: OnSuccess | None = None,
    on_success_timeout: float = 3.0,
    on_cancel: OnCancel | None = None,
    on_cancel_timeout: float = 3.0,
    priority: int = 0,
    tags: Sequence[str] | None = None,
    isolate: bool = False,
) -> ActorRef[P, R]:  # pyright: ignore[reportInvalidTypeVarUse]  # Why: TypeVars P, R are intentional for variance-free generics; each appears once in the return type of _build_ref.
    """Introspect ``fn``'s annotations and construct an :class:`ActorRef`.

    Accepts both sync (``def``) and async (``async def``) handlers.
    Sync handlers are stored with ``is_sync=True`` and dispatched via
    :func:`asyncio.to_thread` at runtime. All other decoration-time
    validations (payload type, annotations, result type) apply
    identically to both shapes.

    Strict decoration-time validation. All checks raise :class:`TypeError`
    with a message naming the offending handler so the failure mode at
    import time is unambiguous. The runtime checks here mirror the
    pyright contract enforced on call sites of :func:`actor`; they
    catch users who poison the type checker with ``Any`` or who use
    forward references that resolve to non-``BaseModel`` types at
    runtime.

    Parameters past the first are classified by annotation type rather
    than position: a ``JobContext[P]`` annotation (anywhere) becomes
    the context parameter; everything else becomes a DI request
    captured in :attr:`ActorRef.dependencies`.
    """
    is_sync = not inspect.iscoroutinefunction(fn)
    actor_name = fn.__qualname__ if name is None else name

    _validate_actor_options(
        what=f"actor handler {fn.__qualname__!r}",
        name=actor_name,
        metadata=metadata,
        max_concurrent=max_concurrent,
        max_pending=max_pending,
        capacity_owner=capacity_owner,
        priority=priority,
        singleton=singleton,
        unique_for=unique_for,
        unique_states=unique_states,
        start_to_close=start_to_close,
    )

    if not isinstance(isolate, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime guard against callers that bypass the type checker.
        raise TypeError(
            f"actor handler {fn.__qualname__!r} isolate must be a bool; got {isolate!r}."
        )

    if isolate:
        if not is_sync:
            raise ValueError(
                f"actor handler {fn.__qualname__!r} sets isolate=True, but async def "
                "handlers cannot run in the isolated sync process pool; remove "
                "isolate=True or define a sync def handler."
            )
        fn_name = getattr(fn, "__name__", None)
        fn_qualname = getattr(fn, "__qualname__", None)
        fn_module = getattr(fn, "__module__", None)
        if not isinstance(fn_name, str) or fn_name == "<lambda>":
            raise ValueError(
                f"actor handler {fn.__qualname__!r} sets isolate=True, but lambda "
                "functions cannot be imported by isolated worker processes; define a "
                "top-level function."
            )
        if not isinstance(fn_qualname, str) or not fn_qualname or "<locals>" in fn_qualname:
            raise ValueError(
                f"actor handler {fn_qualname!r} sets isolate=True, but local functions "
                "and closures cannot be imported by isolated worker processes; define a "
                "top-level function."
            )
        if not isinstance(fn_module, str) or not fn_module or fn_module == "__main__":
            raise ValueError(
                f"actor handler {fn_qualname!r} sets isolate=True, but its module "
                f"{fn_module!r} cannot be imported by isolated worker processes; define "
                "the actor in an importable module (not '__main__')."
            )

    sig = inspect.signature(fn)
    hints = _resolve_hints(fn)
    params = list(sig.parameters.values())
    if not params:
        raise TypeError(
            f"actor handler {fn.__qualname__!r} must take at least a 'payload' parameter",
        )

    payload_param = params[0]
    if payload_param.name not in hints:
        raise TypeError(
            f"actor handler {fn.__qualname__!r} is missing an annotation "
            f"for its payload parameter {payload_param.name!r}",
        )
    if "return" not in hints:
        raise TypeError(
            f"actor handler {fn.__qualname__!r} is missing a return annotation; "
            "result type cannot be inferred for the JobHandle round-trip",
        )

    payload_annotation = hints[payload_param.name]
    if not (isinstance(payload_annotation, type) and issubclass(payload_annotation, BaseModel)):
        raise TypeError(
            f"actor handler {fn.__qualname__!r} payload parameter "
            f"{payload_param.name!r} must be annotated with a Pydantic "
            f"BaseModel subclass; got {payload_annotation!r}. "
            "Plain dicts, dataclasses, and TypedDicts are not supported "
            "",
        )
    payload_type: type[P] = typing.cast("type[P]", payload_annotation)

    # Walk remaining parameters: classify each as ctx or di by annotation.
    wants_ctx = False
    from taskq._di._utils import origin_is_job_context

    ctx_param_name: str | None = None
    dependencies: dict[str, type[object]] = {}
    for param in params[1:]:
        if param.name not in hints:
            raise TypeError(
                f"actor handler {fn.__qualname__!r} parameter "
                f"{param.name!r} is missing a type annotation; the "
                "DI pass cannot resolve unannotated parameters",
            )
        annotation = hints[param.name]
        if origin_is_job_context(annotation):
            if wants_ctx:
                raise TypeError(
                    f"actor handler {fn.__qualname__!r} declares more than "
                    "one JobContext parameter; only one is allowed.",
                )
            ctx_args = typing.get_args(annotation)
            if ctx_args and ctx_args[0] is not payload_type:
                raise TypeError(
                    f"actor handler {fn.__qualname__!r} declares "
                    f"payload type {payload_type.__name__!r} but parameter "
                    f"{param.name!r} is parameterized on {ctx_args[0]!r}; "
                    "the two payload types must match.",
                )
            wants_ctx = True
            ctx_param_name = param.name
            continue
        # di dependency: annotation must resolve to a concrete type at
        # runtime so the resolver can build a provider graph.
        if not isinstance(annotation, type):
            raise TypeError(
                f"actor handler {fn.__qualname__!r} dependency parameter "
                f"{param.name!r} annotation must be a class for the DI "
                f"resolver; got {annotation!r}.",
            )
        dependencies[param.name] = annotation

    if wants_ctx and ctx_param_name is not None and ctx_param_name in dependencies:
        # Defensive: should be unreachable since the loop ``continue``s
        # on the ctx branch before adding to ``dependencies``.
        del dependencies[ctx_param_name]

    if isolate:
        if wants_ctx:
            raise ValueError(
                f"actor handler {fn.__qualname__!r} sets isolate=True, which does not "
                "support JobContext parameters; isolated sync actors must be payload-only "
                "(def handler(payload: MyPayload) -> MyResult | None)."
            )
        if dependencies:
            offending = ", ".join(sorted(dependencies))
            raise ValueError(
                f"actor handler {fn.__qualname__!r} sets isolate=True, which does not "
                f"support dependency-injected parameter(s): {offending}. Isolated sync "
                "actors must be payload-only."
            )

    result_annotation = hints["return"]
    # Why: Pydantic 2.14+ types TypeAdapter.__init__(type: TypeForm[T]);
    # get_type_hints() yields a runtime annotation object at this reflection seam.
    result_adapter: TypeAdapter[R] = TypeAdapter(cast(Any, result_annotation))

    _warn_retry_configuration(actor=actor_name, queue=queue, retry=retry)

    return ActorRef(
        name=actor_name,
        queue=queue,
        fn=fn,
        is_sync=is_sync,
        isolate=isolate,
        wants_ctx=wants_ctx,
        dependencies=dependencies,
        payload_type=payload_type,
        result_adapter=result_adapter,
        retry=retry,
        result_ttl=result_ttl,
        singleton=singleton,
        max_concurrent=max_concurrent,
        max_pending=max_pending,
        metadata={} if metadata is None else metadata,
        capacity_owner=capacity_owner,
        unique_for=unique_for,
        unique_states=unique_states,
        start_to_close=start_to_close,
        rate_limits=[] if rate_limits is None else rate_limits,
        reservations=[] if reservations is None else reservations,
        non_retryable_exceptions=non_retryable_exceptions,
        retry_classifier=retry_classifier,
        on_retry_exhausted=on_retry_exhausted,
        on_retry_exhausted_timeout=on_retry_exhausted_timeout,
        on_success=on_success,
        on_success_timeout=on_success_timeout,
        on_cancel=on_cancel,
        on_cancel_timeout=on_cancel_timeout,
        priority=priority,
        tags=tags,
    )

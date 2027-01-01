"""JobsClient, the primary entry point for enqueuing, querying, and
cancelling jobs, and managing cron schedules.

Wraps a :class:`~taskq.backend._protocol.Backend` instance and adds the
client-layer behaviours the protocol intentionally omits: payload
serialization through the actor's ``payload_type``, ``CancelResult``
construction in :meth:`cancel`, typed :class:`JobHandle[R]`
wrapping in :meth:`enqueue` / :meth:`get`, and cron schedule management
via :meth:`create_schedule`, :meth:`list_schedules`,
:meth:`update_schedule`, :meth:`delete_schedule`.

The backend is injected at construction so the same client can target
either an :class:`~taskq.testing.in_memory.InMemoryBackend` (tests) or a
:class:`taskq.backend.postgres.PostgresBackend` (production).
"""

import asyncio
import builtins  # Why: the ``list()`` method below would otherwise shadow the builtin in Python 3.14 annotation scope.
import dataclasses
import math
from collections.abc import Awaitable, Callable, Collection, Generator, Iterable, Sequence
from contextlib import AsyncExitStack, contextmanager
from datetime import datetime, timedelta
from itertools import islice
from typing import TYPE_CHECKING, Any, NoReturn, cast, overload
from uuid import UUID

import structlog
from pydantic import BaseModel, TypeAdapter

from taskq._close import CLOSE_TIMEOUT_SECS, close_redis_bounded
from taskq._decisions import DecisionPage, Page
from taskq._dsn import dsn_host
from taskq._json import check_no_nul_str
from taskq.actor import ActorRef
from taskq.backend._cursor import encode_job_cursor
from taskq.backend._protocol import (
    MAX_JOB_LIST_LIMIT,
    Backend,
    BatchFilter,
    BatchLookup,
    BatchRow,
    ConnLike,
    CronOverlap,
    CronScheduleOwner,
    DstStrategy,
    EnqueueArgs,
    IdempotencyKey,
    IdentityKey,
    JobFilter,
    JobId,
    JobPage,
    JobRow,
    QueueName,
    ScheduleConvergenceResult,
    ScheduleCreateArgs,
    ScheduleDisabledBy,
    ScheduleUpdateArgs,
    normalize_orphan_schedule_prune_scope,
    validate_schedule_definition_fields,
    validate_schedule_key,
    validate_schedule_list_args,
)
from taskq.backend._records import (
    _nul_item_payload_error,  # pyright: ignore[reportPrivateUsage]  # Why: the shared per-item jsonb NUL annotation helper, the same contract the streaming boundary re-locates; redefining it here would let client and backend drift
    item_jsonb_param,
    item_tags_jsonb_param,
)
from taskq.backend.clock import Clock, SystemClock
from taskq.batch import MAX_BATCH_SIZE, BatchHandle, BatchSummary, EnqueueItem
from taskq.batch_policy import BatchFailurePolicy
from taskq.client._args import (
    UniqueForNoIdentityWarner,
    apply_actor_snapshot_overrides,
    batch_cap_refs,
    build_batch_args,
    build_enqueue_args,
    build_extras_batch_row,
    build_finalizer_args,
    current_trace_context,
    enqueue_span,
)
from taskq.client._backpressure import read_backpressure
from taskq.client._capacity import (
    DEFAULT_CAPACITY_CACHE_TTL,
    DEFAULT_CAPACITY_READ_TIMEOUT,
    ActorCapacityCache,
)
from taskq.client._enqueuer import current_parent_id, current_root_job_id
from taskq.client._handle import JobHandle
from taskq.client._redis_health import ping_redis_bounded
from taskq.connections import (
    DEFAULT_PG_CONNECT_TIMEOUT,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the one bounded pool checkout (a raw asyncpg pool's release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises over the op's real outcome; context-manager adapters own their release); a local copy in the schedule-seed path would drift from the discipline every backend call already shares.
    _guard_caller_conn,  # pyright: ignore[reportPrivateUsage]  # Why: the one in-flight caller-connection registry, shared with the workflow emit surfaces so cross-surface overlap is refused too.
)
from taskq.constants import (
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    MAX_IDEMPOTENCY_KEY_BYTES,
    validate_acquire_timeout,
)
from taskq.cron import (
    CronScheduleSpec,
    PayloadFactoryCallable,
    _resolve_actor_name,  # pyright: ignore[reportPrivateUsage]  # Why: the declaration-side actor-ref resolver the cron decorator and both schedule clients share; a second copy would let the decorator and the client disagree on what an ActorRef means.
    _resolve_payload_factory_path,  # pyright: ignore[reportPrivateUsage]  # Why: the one callable-to-dotted-path resolver; duplicating its importability rules here would let the decorator accept a factory the client rejects.
    _serialize_static_payload,  # pyright: ignore[reportPrivateUsage]  # Why: the one JSON-safe static-payload projection, shared with cron() so a cron declaration and a create_schedule call store identical payloads.
)
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    ConcurrentConnectionError,
    EmptyFilterError,
    PayloadValidationError,
    SchemaNotMigratedError,
)
from taskq.inspection import (
    DEFAULT_CHILD_LIMIT,
    DEFAULT_DECISION_LIMIT,
    DEFAULT_MAX_ANCESTOR_DEPTH,
    DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_NODES,
    JobInspector,
    JobTreeView,
    LineageNode,
)
from taskq.settings import validate_actor_defaults_mode
from taskq.types import (
    BackpressureSnapshot,
    BulkCancelResult,
    CancelResult,
    QueueSummary,
    WorkerFleetSummary,
)

if TYPE_CHECKING:
    import asyncpg
    import redis.asyncio as redis_async

    from taskq.backend._protocol import ScheduleRecord
    from taskq.cron import ScheduleHandle
    from taskq.settings import TaskQSettings

__all__ = ["JobsClient"]

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


def _validate_durable(durable: object) -> None:
    if not isinstance(durable, bool):
        raise TypeError(f"durable must be a bool, got {type(durable).__name__}")


_NONE_RESULT_ADAPTER: TypeAdapter[None] = TypeAdapter(type(None))
"""Status-only adapter for :meth:`JobsClient.get` when no ``result_adapter`` is supplied.

Why a module singleton: pydantic builds a validator schema on every
``TypeAdapter(...)`` construction, and ``get(result_adapter=None)`` is the
shape of status polling (``wait_for_batch`` and health-check loops), so the
per-call construction was a poll-frequency tax with no per-call variance.
``TypeAdapter`` is immutable and reusable by design (pydantic documents
module-level reuse as the intended pattern).
"""


# ── Streaming boundary: chunk-local → stream-global item indices ────────
#
# enqueue_batch_streaming's chunked arm funnels one caller stream through
# per-chunk calls, and every per-item typed error those calls raise names
# an index into the chunk, the backend's per-call contract, while the
# caller needs an index into the stream: with no caller connection each
# chunk is its own committed transaction, so a later chunk's chunk-local
# index confidently names a stream position that was never attempted
# while the committed prefix stays durable, and a retry guided by the
# wrong index duplicates that prefix.


def _nul_rejected_field(args: EnqueueArgs, idx: int) -> str | None:
    """Which jsonb-bound field of batch item *idx* the shared NUL guard
    rejects (``"payload"`` / ``"metadata"`` / ``"tags"``), or ``None``
    when the item is clean.

    Re-runs the same serialization guard the backend's batch preflight
    ran, the shared helpers in :mod:`taskq.backend._records`, purely to
    LOCATE the rejected item, so the streaming boundary can re-annotate
    it at its stream-global index without parsing the raised message
    apart.
    """
    try:
        item_jsonb_param(args.payload, idx=idx, field="payload", actor=args.actor)
    except PayloadValidationError:
        return "payload"
    try:
        item_jsonb_param(args.metadata, idx=idx, field="metadata", actor=args.actor)
    except PayloadValidationError:
        return "metadata"
    try:
        item_tags_jsonb_param(args.tags, idx=idx, actor=args.actor)
    except PayloadValidationError:
        return "tags"
    return None


def _remap_payload_validation_error(
    exc: Exception,
    chunk_items: Sequence[EnqueueItem[Any]],
    chunk_args: Sequence[EnqueueArgs] | None,
    chunk_offset: int,
) -> NoReturn:
    """Re-run the shared jsonb NUL guard over the chunk's built args to
    locate the rejected item, then re-raise its annotation at the
    stream-global index.

    The backend's batch preflight, PG's build loop and the in-memory
    mirror alike, one shared guard, annotates its rejection with the
    index into the CALL's args list, which on the streaming path is one
    chunk. The annotation is reconstructed through the same helper the
    guard itself uses, so field, actor and wording cannot drift from the
    backend's.
    """
    if chunk_args is None:
        # The args build raised before any args existed. With payload
        # validation unified inside ``build_enqueue_args``, that is a
        # ``PayloadValidationError`` that already carries the stream-global
        # ``item_index`` (``build_batch_args(..., item_index_base=...)``):
        # there is no chunk-local coordinate to shift, so it crosses
        # unchanged rather than guessed-at.
        raise exc
    for i, args in enumerate(chunk_args):
        field = _nul_rejected_field(args, i)
        if field is not None:
            raise _nul_item_payload_error(
                idx=chunk_offset + i, field=field, actor=args.actor
            ) from exc
    raise exc


def _remap_batch_max_pending_error(
    exc: Exception,
    chunk_items: Sequence[EnqueueItem[Any]],
    chunk_args: Sequence[EnqueueArgs] | None,
    chunk_offset: int,
) -> NoReturn:
    """Shift the partition refusal's chunk-local indices to stream-global
    and fold the committed prefix into ``admitted_count``.

    The backend's per-actor partition refusal carries indices into the
    CALL's args list, one chunk on the streaming path; the caller's
    safe-retry contract (retry only the refused items, never the
    committed prefix) needs indices into the CALLER's stream and an
    ``admitted_count`` covering every committed item. Items after the
    refusing chunk were never attempted.
    """
    refused = cast(BatchMaxPendingExceededError, exc)
    raise BatchMaxPendingExceededError(
        refusals=refused.refusals,
        refused_indices={
            actor: [i + chunk_offset for i in indices]
            for actor, indices in refused.refused_indices.items()
        },
        admitted_count=chunk_offset + refused.admitted_count,
    ) from exc


_ItemErrorRemap = Callable[
    [Exception, Sequence[EnqueueItem[Any]], Sequence[EnqueueArgs] | None, int],
    NoReturn,
]
"""One registry member: given the raised per-item error, the chunk's
items and built args, and the chunk's stream-global base (the committed
prefix), re-raise the error annotated at stream-global item indices."""

_ITEM_ERROR_REMAPS: dict[type[Exception], _ItemErrorRemap] = {
    PayloadValidationError: _remap_payload_validation_error,
    BatchMaxPendingExceededError: _remap_batch_max_pending_error,
}
"""The exhaustive registry of per-item error types the streaming boundary
remaps from chunk-local to stream-global indices.

Why a registry instead of except clauses at the call site: the chunked
streaming path once remapped exactly the two types it knew about
(pydantic ``ValidationError`` and the cap partition's
``BatchMaxPendingExceededError``), so a third per-item typed error, the
jsonb NUL guard's ``PayloadValidationError``, silently crossed with its
chunk-local index and confidently named a stream position that was never
attempted, on a path where each chunk is separately committed and a
retry guided by the wrong index duplicates the committed prefix. Payload
validation now raises the already-indexed ``PayloadValidationError``
directly from the args build (its ``chunk_args is None`` arm crosses
unchanged), so no raw pydantic ``ValidationError`` reaches this boundary.
A new typed per-item backend error joins THIS mapping (one entry); the
boundary's except clause is derived from it and never grows a bolt-on
arm. A registered type's subclasses inherit its remap, the dispatch
walks by ``isinstance``, not exact type.
"""

_REMAPPABLE_ITEM_ERROR_TYPES: tuple[type[Exception], ...] = tuple(_ITEM_ERROR_REMAPS)
"""The boundary's except-clause tuple, derived from the registry, never
hand-maintained alongside it, so the boundary catches exactly what the
registry knows and nothing else."""


def _remap_chunk_item_error(
    exc: Exception,
    chunk_items: Sequence[EnqueueItem[Any]],
    chunk_args: Sequence[EnqueueArgs] | None,
    chunk_offset: int,
) -> NoReturn:
    """The streaming boundary's single dispatch: find the raised error's
    registry entry and hand it to that entry's remap.

    First ``isinstance`` match wins, so a registered type's subclasses
    inherit its remap. A non-member crosses unchanged, the boundary's
    except clause admits only registry members, so that arm is reachable
    only from direct (test) calls.
    """
    for error_type, remap in _ITEM_ERROR_REMAPS.items():
        if isinstance(exc, error_type):
            remap(exc, chunk_items, chunk_args, chunk_offset)
    raise exc


def _schedule_pair_from_spec(spec: object) -> tuple[str, str]:
    """Return the ``(actor, name)`` keep-set key for one declared spec.

    Only ``(actor, name)`` is read from a :class:`CronScheduleSpec`;
    definition ownership is orthogonal and governs boot-time convergence, not
    prune keep-set membership. ``isinstance`` only narrows a tuple to an
    untyped one, so the element pair is re-checked here; the shared
    prune-scope normalizer then applies the actor and schedule-name contract
    to the returned key.
    """
    if isinstance(spec, CronScheduleSpec):
        return (spec.actor, spec.name)
    if isinstance(spec, tuple):
        items = cast("tuple[object, ...]", spec)
        if len(items) != 2:
            raise TypeError(
                "specs elements must be CronScheduleSpec or (actor, name) 2-tuples, "
                f"got a {len(items)}-element tuple"
            )
        actor, name = items
        if isinstance(actor, str) and isinstance(name, str):
            return (actor, name)
        raise TypeError(
            "specs elements must declare (actor, name) as strings, "
            f"got ({type(actor).__name__}, {type(name).__name__})"
        )
    raise TypeError(
        "specs elements must be CronScheduleSpec or (actor, name) 2-tuples, "
        f"got {type(spec).__name__}"
    )


def _declared_schedule_pairs(
    specs: Collection[CronScheduleSpec | tuple[str, str]],
) -> list[tuple[str, str]]:
    """Extract the ``(actor, name)`` keep-set keys from *specs*."""
    if isinstance(specs, (str, bytes, bytearray)):
        raise TypeError(
            "specs must be a collection of CronScheduleSpec or (actor, name) pairs, "
            f"not a bare {type(specs).__name__}"
        )
    return [_schedule_pair_from_spec(spec) for spec in specs]


_SCHEDULE_SEED_QUERY_TIMEOUT: float = 2.0
"""Bound for the server-clock query in ``JobsClient._schedule_seed_now``
(``SELECT clock_timestamp()``), deliberately decoupled from
``DEFAULT_CAPACITY_READ_TIMEOUT`` (the fail-open capacity/backpressure read
budget): the schedule seed is fail-closed control-plane work, and the
checkout's pool-acquire half is bounded separately by the connect budget
(``pg_connect_timeout``). A live connection hanging on the one-row read
fails fast at this bound no matter how far the operator raised the connect
budget. Module-level so tests shrink it as a seam (the ``CLOSE_TIMEOUT_SECS``
convention)."""


class JobsClient:
    """Public API for job operations.

    Delegates to the injected :class:`Backend` and wraps results in
    typed :class:`JobHandle[R]` instances. The client owns the
    ``payload``-serialization step that turns a typed ``P`` into the
    ``dict[str, object]`` carried by :class:`EnqueueArgs`; the backend
    sees only erased payloads.
    """

    def __init__(
        self,
        backend: Backend,
        *,
        clock: Clock | None = None,
        settings: "TaskQSettings | None" = None,
        capacity_cache_ttl: float = DEFAULT_CAPACITY_CACHE_TTL,
    ) -> None:
        self._backend = backend
        self._clock = clock if clock is not None else SystemClock()
        self._settings: "TaskQSettings | None" = settings  # noqa: UP037  # Why: TaskQSettings is under TYPE_CHECKING; string annotation avoids runtime import.
        self._redis_client: "redis_async.Redis | None" = None  # type: ignore[type-arg]  # noqa: UP037  # Why: redis_async is under TYPE_CHECKING; string annotation avoids runtime import. type-arg: redis-py stubs expose Redis as an unparameterised generic.
        self._exit_stack: AsyncExitStack = AsyncExitStack()
        self._unique_for_warner = UniqueForNoIdentityWarner()
        self._capacity_cache = ActorCapacityCache(
            backend,
            ttl=capacity_cache_ttl,
            # A bare construction (no settings) invents no knob: strict
            # off, the fail-open posture the note's own tests pin.
            # getattr-with-default: the client-layer tests drive bare
            # stand-in namespaces for settings (the notify_enabled
            # convention), strict defaults False there. env_queues is the
            # two-source rule's second source — this process's own
            # declared set, when it has one (a base-settings client has
            # none; the snapshot is then the only source, the
            # documented web-without-env corner).
            queues_strict=bool(getattr(settings, "queues_strict", False)),
            env_queues=getattr(settings, "queues", None),
            # TASKQ_ACTOR_DEFAULTS, read off the settings object this
            # client is handed (the convention every other
            # client-behaviour knob follows), so env, ``settings={...}``,
            # and a loaded TaskQSettings/WorkerSettings all reach it.
            actor_defaults=validate_actor_defaults_mode(
                getattr(settings, "actor_defaults", "literal")
            ),
        )
        # Why resolved here: every enqueue path in this client validates
        # against one number, and a client built without settings still gets
        # the shipped default rather than a second literal.
        self._idempotency_max_bytes: int = (
            settings.idempotency_key_max_bytes
            if settings is not None
            else MAX_IDEMPOTENCY_KEY_BYTES
        )

    @property
    def backend(self) -> Backend:
        """The underlying :class:`Backend` this client delegates to.

        Exposed so :class:`JobHandle` can read the backend through the
        client without accessing the private ``_backend`` attribute.
        """
        return self._backend

    @property
    def redis_client(self) -> Any | None:
        """The live Redis client, or ``None`` when Redis is unconfigured.

        Whichever producer produced it: a caller-supplied client, the one
        :meth:`_open_redis` built from ``redis_url``, or the credential-
        backed factory client its owner installed through
        :meth:`_adopt_redis_client`. Read-only view; :meth:`close` drops the
        reference. Only the ``redis_url`` handle is closed here - the others
        belong to the caller or to the owner that installed them.
        """
        return self._redis_client

    def _adopt_redis_client(self, redis_client: Any | None) -> None:
        """Install the live Redis handle a :class:`TaskQ` owner supplies.

        The owner-side seam for every handle :class:`TaskQ` does not build
        here: a caller-owned ``redis_client=``, a credential-backed
        factory's client, and the replacement a rotation installs. Those
        clients' lifetime belongs to the caller or to ``TaskQ._owned_redis``
        (which closes each one exactly once), so they are never registered on
        :attr:`_exit_stack` - a stack entry would grow with every rotation and
        close a handle twice.
        """
        self._redis_client = redis_client

    @property
    def redis_configured(self) -> bool:
        """Whether a Redis client is configured on this client.

        Zero I/O: reflects configuration, never broker reachability —
        ``True`` for a caller-supplied ``redis_client``, the one
        :meth:`_open_redis` built from ``redis_url``, and an adopted
        credential-factory client; ``False`` after :meth:`close` drops the
        handle. Callers with optional Redis guard
        with ``if client.redis_configured:``; use :meth:`ping_redis` to
        ask whether the broker is actually reachable.
        """
        return self._redis_client is not None

    @contextmanager
    def _translate_schema_errors(self) -> Generator[None, None, None]:
        """Translate a missing-schema asyncpg error into an actionable one.

        ``asyncpg.exceptions.UndefinedTableError`` surfaces as a raw
        Postgres error (``relation "taskq.jobs" does not exist``) when the
        TaskQ schema hasn't been migrated yet. Wrap it in
        :class:`~taskq.exceptions.SchemaNotMigratedError`, chained via
        ``from exc`` so the original traceback is preserved, with a
        message pointing at ``taskq migrate up`` / ``TASKQ_MIGRATE_ON_START``.
        """
        import asyncpg

        try:
            yield
        except asyncpg.exceptions.UndefinedTableError as exc:
            schema = self._settings.schema_name if self._settings is not None else "taskq"
            raise SchemaNotMigratedError(schema) from exc

    _OPEN_REDIS_TIMEOUT_SECS: float = 30.0
    """Bounds the eager ``initialize()`` in :meth:`_open_redis`. Mirrors
    ``WorkerSettings.reload_factory_timeout``'s default (30.0), the same budget
    the worker gives every first-use redis/factory call (worker/deps.py bounds
    its redis factory identically); the codebase bounds redis operations with
    ``asyncio.wait_for`` (redis-py socket kwargs are configured nowhere in
    src/taskq). The bound is load-bearing for a client whose ``initialize()``
    dials (a single-connection client, a cluster); a pooled client's is a no-op
    that connects on first use, which is the shape TaskQ builds from a URL. A class
    attribute (not a module constant) so the edit stays inside this file's
    Redis-creation region; tests shrink it as a seam through the class, the
    ``CLOSE_TIMEOUT_SECS`` monkeypatch convention."""

    async def _open_redis(
        self, settings: "TaskQSettings", *, eager_initialize: bool = True
    ) -> None:
        """Open a Redis client when ``settings.redis_url`` is not ``None``.

        Called by :class:`TaskQ.open()` after constructing the client.
        The Redis client is registered on :attr:`_exit_stack` for LIFO
        teardown via a bounded-close callback. Uses
        ``decode_responses=False`` (bytes mode) consistent with the
        LOOP-scoped client pattern. ``eager_initialize=False`` skips the
        bounded ``initialize()`` call, leaving the first broker command to
        initialize the handle; ownership and close accounting are unchanged.

        Raises :class:`ImportError` when ``redis_url`` is set but the
        ``[redis]`` extra is not installed.
        """
        if settings.redis_url is not None:
            from taskq._redis_client import build_redis_client

            try:
                client = build_redis_client(
                    str(settings.redis_url),
                    protocol=settings.redis_protocol,
                )
            except ImportError as exc:
                raise ImportError(
                    "redis_url is configured but the [redis] extra is not installed. "
                    "Install it with: pip install 'taskq-py[redis]'"
                ) from exc

            # Why not stack.enter_async_context(client): Redis.__aexit__
            # calls aclose() unbounded, a hung broker would wedge
            # JobsClient.close(). The eager step below keeps
            # __aenter__'s setup semantics for a client whose initialize()
            # dials; the pushed callback bounds the close instead.
            async def _close_client() -> None:
                # Why module-global reads at call time: tests monkeypatch
                # close_redis_bounded / CLOSE_TIMEOUT_SECS as
                # observation and timeout-shrink seams (same convention as
                # taskq.worker.deps).
                await close_redis_bounded(client, "jobs-client", CLOSE_TIMEOUT_SECS)

            # Why push before the eager step: from_url() has already allocated
            # the connection pool, so a failed initialize() (broker down) must
            # still release it; the unwind runs the pushed callback through the
            # bounded close (never raises; aclose() on a never-initialized
            # client is a no-op).
            self._exit_stack.push_async_callback(_close_client)
            if eager_initialize:
                # Why bounded: a client whose initialize() dials (a
                # single-connection client, a cluster) would wedge
                # TaskQ.open() forever against a black-holed broker, and client
                # processes arm no watchdogs. The pushed callback above already
                # bounds the unwind's close.
                try:
                    await asyncio.wait_for(
                        client.initialize(), timeout=self._OPEN_REDIS_TIMEOUT_SECS
                    )
                except TimeoutError as exc:
                    raise TimeoutError(
                        f"Redis client initialize() did not complete within "
                        f"{self._OPEN_REDIS_TIMEOUT_SECS}s, the broker at "
                        f"{dsn_host(settings.redis_url)} is unreachable or black-holed. "
                        "The open fails loudly instead of parking forever."
                    ) from exc
            self._adopt_redis_client(client)
        self._settings = settings

    async def ping_redis(self, *, timeout: float = 2.0) -> bool:  # noqa: ASYNC109  # Why: timeout is part of the public API contract; the probe runs under asyncio.timeout internally
        """Probe broker connectivity with one bounded ``PING``.

        Returns ``bool(result)`` — ``True`` on ``PONG`` — within
        ``timeout`` seconds. Raises :class:`ValueError` for a ``timeout``
        that cannot bound the probe (``bool``, non-numeric, ``nan``,
        ``inf``, ``<= 0``), :class:`RuntimeError` when Redis is
        unconfigured (never ``False``, which would conflate a PG-only
        deployment with a broker outage — guard with
        :attr:`redis_configured` instead), a chained
        :class:`TimeoutError` when the probe exceeds the budget, and
        propagates driver errors and :class:`asyncio.CancelledError`
        unchanged. Never closes or replaces the client, and never calls
        ``initialize()`` itself; a lazily opened handle may initialize on
        this first command through the driver.
        """
        return await ping_redis_bounded(
            self._redis_client, timeout=timeout, source=type(self).__name__
        )

    async def close(self) -> None:
        """Close the Redis client and release resources via the exit stack."""
        self._redis_client = None
        await self._exit_stack.aclose()

    def invalidate_actor_capacity_cache(self) -> None:
        """Drop the cached ``actor_config`` snapshot, including actor defaults.

        The next enqueue refreshes from the backend instead of waiting
        out the TTL. Not needed in normal operation (staleness is
        bounded by ``capacity_cache_ttl``, default 5s); intended for
        tests and for tooling that knows it just changed the table and
        cannot wait out the TTL.
        """
        self._capacity_cache.invalidate()

    # ── Enqueue ────────────────────────────────────────────────────────

    async def enqueue[P: BaseModel, R: BaseModel | None](
        self,
        ref: ActorRef[P, R],
        payload: P,
        *,
        queue: QueueName | None = None,
        durable: bool = True,
        allow_unregistered: bool = False,
        scheduled_at: datetime | None = None,
        priority: int | None = None,
        schedule_to_close: datetime | None = None,
        start_to_close: timedelta | None = None,
        heartbeat_timeout: timedelta | None = None,
        identity_key: IdentityKey | None = None,
        fairness_key: str | None = None,
        idempotency_key: IdempotencyKey | None = None,
        idempotency_scope: str | None = None,
        trace_id: str | None = None,
        span_id: str | None = None,
        metadata: dict[str, object] | None = None,
        tags: builtins.list[str] | None = None,
        connection: "ConnLike | None" = None,
        acquire_timeout: float | None = None,
    ) -> JobHandle[R]:
        """Enqueue a job for the given actor and return a typed handle.

        The payload is serialized through ``ref.payload_type`` so the
        ``EnqueueArgs.payload`` carried over the backend boundary is a
        plain ``dict[str, object]`` ready for the JSONB column. The
        returned :class:`JobHandle[R]` carries ``ref.result_adapter`` so
        :meth:`JobHandle.wait` can validate the stored result back to
        ``R``.

        The actor's name is not validated against the registration table
        here: any :class:`~taskq.actor.ActorRef` is accepted, and a ref
        whose actor no worker fleet declares enqueues successfully and
        then parks (every worker that claims it snoozes it back with
        ``released_reason: "actor-not-found"``, budget-free; the
        stranded-jobs detector surfaces it). If "my job never runs",
        check the actor spelling against the worker's registry and
        ``taskq job show``'s released reason before looking at queues or
        capacity. This is the same defer-to-fire-time doctrine
        :meth:`create_schedule` documents.

        The ``metadata.singleton`` key is reserved by the library for
        singleton enforcement. When ``ref.singleton`` is ``True`` the
        library unconditionally writes ``metadata.singleton = True``,
        overriding any caller-supplied value. Callers MUST not set
        ``metadata.singleton`` manually.

        **priority and tags:**

        - An explicit ``priority=`` always wins, including ``0``. Otherwise
          the actor's effective default applies: a non-NULL stored
          ``actor_config.default_priority`` under
          ``TASKQ_ACTOR_DEFAULTS=stored``, else the ``@actor(priority=...)``
          declaration.
        - The row's tags are the union of the actor's default tags (stored
          ``actor_tags`` under ``stored``, else ``ref.tags``) and the
          per-call ``tags``, first occurrence winning. ``tags=[]`` adds
          nothing rather than suppressing the default.

        **max_pending:**

        - When the actor's effective ``max_pending`` is set, a pre-flight
          count of ``pending`` + ``scheduled`` jobs for the actor is
          compared to the limit. If ``count >= max_pending``,
          :class:`MaxPendingExceededError` is raised synchronously, the
          caller decides whether to retry, fail, or wait; the library
          does not block on capacity.

        - The effective limit is **operator-owned**: a non-NULL stored
          ``actor_config.max_pending`` (set via
          ``taskq actor-config set --max-pending``) wins over the
          ``@actor(max_pending=...)`` literal; a cleared or absent
          stored value falls back to the literal. The client reads the
          stored value through a TTL-bounded cache (default 5s
          staleness; see :class:`taskq.client._capacity.ActorCapacityCache`),
          so an operator change takes effect fleet-wide within seconds
          without any redeploy or restart.

        - Evaluation order at enqueue: ``unique_for`` dedup →
          singleton pre-flight → ``max_pending`` count check →
          ``idempotency_key`` INSERT → job INSERT. A ``unique_for`` hit
          bypasses all remaining checks; a singleton collision fires before
          ``max_pending`` to give the caller the more specific
          ``SingletonCollisionError``.

        - ``idempotency_key`` does **not** bypass ``max_pending``, the
          idempotency ON CONFLICT fires at step 5, after the max_pending
          check at step 3. Re-enqueuing with a duplicate
          ``idempotency_key`` when the queue is full raises
          ``MaxPendingExceededError``, not the deduplicated handle. Only
          ``unique_for`` (step 1) bypasses max_pending.

        **idempotency_key:**

        - ``idempotency_key`` is unique within its ``idempotency_scope``
          (composite ``(idempotency_scope, idempotency_key)`` uniqueness).
          The default scope (``idempotency_scope=None`` or ``""``) preserves
          the prior global-until-prune behavior exactly, so existing callers
          see zero behavior change. Passing an explicit scope (e.g. a
          run/batch/epoch id) lets two enqueues with the same business key
          in different scopes both succeed, decoupling the dedupe horizon
          from ``prune_retention_*``.

        - A non-empty ``idempotency_scope`` with no ``idempotency_key``
          raises :class:`ValueError` before any backend write: the composite
          unique index only fires when a key is present, so the pair would
          look armed while silently disabling idempotency. ``None`` and
          ``""`` scopes remain the global/default scope.

        - Key length is bounded at ``idempotency_key_max_bytes``
          (``TASKQ_IDEMPOTENCY_KEY_MAX_BYTES``, default 1024 UTF-8 bytes) ,
          the bound is the composite unique index's btree entry size, not a
          round number. Empty and whitespace-only keys raise
          :class:`ValueError` at the client boundary before any backend
          write. The same bound applies to ``idempotency_scope``; an empty
          scope (``""``) is valid and equivalent to ``None`` (the
          default/global scope).

        - **No time-based (TTL) dedupe window.** ``idempotency_scope``
          decouples the dedupe horizon from ``prune_retention_*`` by
          namespace, not by time, there is no ``idempotency_ttl`` or
          equivalent "dedupe for the next N seconds" parameter. A key
          within a given scope still dedupes **until pruned**, exactly
          like the pre-scope global behavior, just scoped to that
          namespace. This is a deliberate scope decision, not an
          oversight: a real sliding-window TTL cannot be expressed as a
          single static unique index the way scope can, a sliding
          window would require either abandoning the atomic ``INSERT
          ... ON CONFLICT`` for a check-then-insert lock (weaker
          concurrency guarantee) or encoding time-bucketing into the key
          itself (coarser, edge-artifact-prone semantics). If your use
          case genuinely needs "dedupe for the next hour, not forever,"
          encode the window into the scope yourself (e.g. a
          time-bucketed scope string) until/unless a TTL parameter ships
          as a separate feature.

        - Rolling-deploy note: if this schema is mid-upgrade (the
          ``01.00.03_01_pre_idempotency_scope.sql`` migration applied but
          ``01.00.03_01_post_idempotency_scope_drop_old_index.sql`` not
          yet applied), reusing the same ``idempotency_key`` under two
          *different* ``idempotency_scope`` values raises
          :class:`~taskq.exceptions.ScopedIdempotencyMigrationPendingError`
          rather than silently dedupe against the wrong scope's job. The
          trigger is a key existing under a different scope, in *either*
          direction, an unscoped call reusing a key first written under
          a non-default scope raises it too. Only brand-new keys and
          same-scope repeats are unaffected. See that exception's
          docstring and the migration file's header comment for the full
          rationale.

        **unique_for:**

        - ``unique_for`` deduplication is **serialized**, not best-effort:
          the preflight and the INSERT run under one transaction-scoped
          advisory lock on ``(actor, identity_key)``, so concurrent
          enqueues of the same identity produce exactly one job and every
          caller is handed that job. This holds on pool connections and on
          a caller-supplied connection with no open transaction. On a
          caller-owned OPEN transaction the lock spans that transaction
          instead, so single-flight holds until its commit/rollback, a
          long-lived caller transaction can exhaust another same-identity
          enqueue's bounded wait
          (:class:`~taskq.exceptions.UniqueForLockTimeoutError`) rather
          than dedup against it. The dispatch CTE's ``running_identities``
          filter remains the execution-level guard behind the
          enqueue-level one.

        - When either dedup mechanism matches an existing job,
          ``JobHandle.was_existing`` is ``True``. This field replaces the
          need for callers to inspect the row's ``created_at`` to detect a
          dedup return.

        **durable:**

        - Applies only when an explicit ``queue=`` is given. ``durable=True``
          (the default) writes ``queue_override`` so the job stays pinned to
          that queue for its life; ``durable=False`` keeps the legacy
          first-placement-only behavior. Omitting ``queue`` ignores
          ``durable``, uses ``ref.queue`` for first placement with no override,
          and follows the actor's stored assignment after a re-pend. Must be a
          ``bool``; any other value raises ``TypeError`` before backend I/O.

        **allow_unregistered:**

        - The per-submit escape from ``TASKQ_QUEUES_STRICT``: with strict
          on, a queue no registered actor's assignment routes to raises
          :class:`~taskq.exceptions.UnknownQueueError` before any write;
          ``allow_unregistered=True`` skips that verdict for THIS call —
          for genuinely dynamic queue names (tenant-prefixed, sharded at
          runtime) that no registration can predict. The unserved-queue
          NOTE still fires (the diagnostic sits below the gate), so a
          typo'd name stays visible even on an escaped call. With strict
          off the flag changes nothing. The batch arms carry no per-item
          escape: omitted item queues use the actors' declared routes and
          ``EnqueueItem.queue`` supplies a durable override, with both checked
          against the same snapshot. Use single enqueues for dynamic names
          that need this escape.

        **connection (transactional enqueue):**

        - When ``connection`` is supplied, the job row is inserted on that
          caller-owned ``asyncpg.Connection`` or pool-acquired
          ``PoolConnectionProxy`` via
          :meth:`~taskq.backend._protocol.Backend.enqueue_with_conn`
          instead of checking out a connection from the backend pool.
          One connection carries one in-flight unit of work: an overlapping
          TaskQ write is refused with
          :class:`~taskq.exceptions.ConcurrentConnectionError` before it
          reaches the driver.

        - Inside a caller-managed ``async with conn.transaction():`` block,
          the job INSERT commits or rolls back atomically with the
          caller's domain writes. The PostgreSQL INSERT trigger's wake
          ``NOTIFY`` is transactional: listeners receive the notification
          only after the outer transaction commits, and receive nothing if
          it rolls back.

        - Transaction-scoped advisory locks (``unique_for`` and
          ``max_pending``) span the caller's open transaction until its
          commit or rollback; keep transactional enqueues short to avoid
          holding advisory locks across slow I/O.

        - ``singleton`` collisions (``SingletonCollisionError``) and
          bounded ``idempotency_key`` speculative-lock timeouts
          (``IdempotencyKeyLockTimeoutError``) execute inside a PostgreSQL
          savepoint when ``connection`` is already in a transaction, so a
          caught refusal rolls back only the savepoint and leaves the
          outer transaction usable. Cross-actor
          ``IdempotencyKeyActorMismatchError`` is raised after the
          ``ON CONFLICT`` lookup and likewise preserves the outer
          transaction.

        - When ``connection`` is passed outside an open transaction
          (``not conn.is_in_transaction()``), plain enqueues autocommit
          directly on ``connection`` and transaction-scoped preflight arms
          (``max_pending``, ``unique_for``) open a short internal
          transaction on ``connection`` for the duration of the check and
          INSERT.

        - :class:`~taskq.testing.in_memory.InMemoryBackend` accepts
          ``connection`` through ``enqueue_with_conn`` with full dedup,
          singleton, and mismatch parity (without simulating SQL
          transaction rollback).

        **acquire_timeout:**

        - Bounds the backend pool checkouts for this enqueue, including a cold or
          stale actor-config refresh (finite positive seconds, non-``bool``). Mutually
          exclusive with ``connection=``. Omitted, the backend keeps its existing
          unbounded acquire.
        """
        _validate_durable(durable)
        if connection is not None and acquire_timeout is not None:
            raise ValueError(
                "connection and acquire_timeout are mutually exclusive; "
                "pass one or the other, not both"
            )
        if acquire_timeout is not None:
            validate_acquire_timeout(acquire_timeout)
        resolved_queue = queue if queue is not None else ref.queue
        queue_override = resolved_queue if queue is not None and durable else None
        identity_key_str = str(identity_key) if identity_key is not None else ""

        with enqueue_span(ref.name, resolved_queue, identity_key=identity_key_str) as (
            span,
            extracted_trace_id,
            extracted_span_id,
        ):
            if acquire_timeout is None:
                effective_max_pending = await self._capacity_cache.effective_max_pending(
                    ref.name, ref.max_pending
                )
            else:
                # The capacity read uses the same pool before the insert checkout.
                # Bound it too, or a cold cache waits out the cache's independent
                # read timeout instead of the caller's explicit checkout bound.
                async with asyncio.timeout(acquire_timeout):
                    effective_max_pending = await self._capacity_cache.effective_max_pending(
                        ref.name, ref.max_pending
                    )
            # The actor's effective priority and tag defaults from the same
            # snapshot the cap resolution just warmed (zero extra I/O): the
            # stored columns under TASKQ_ACTOR_DEFAULTS=stored, else the
            # @actor declaration. The builder composes them with the per-call
            # arguments by the shared precedence rule.
            default_priority, default_tags = self._capacity_cache.peek_actor_defaults(
                ref.name, literal_priority=ref.priority, literal_tags=ref.tags
            )
            # Zero-I/O verdict from the snapshot the resolve just refreshed:
            # a queue no stored assignment routes to strands the row
            # silently (pending forever), the note is the enqueue-time
            # signal, warn-once per queue per TTL. Under
            # TASKQ_QUEUES_STRICT this same verdict refuses
            # (UnknownQueueError) instead of warning — unless
            # allow_unregistered=True, the per-submit escape for a
            # genuinely dynamic queue name (the note still fires on an
            # escaped call, so a typo stays visible).
            self._capacity_cache.maybe_warn_unserved_queue(
                resolved_queue, actor=ref.name, allow_unregistered=allow_unregistered
            )
            # An explicit trace_id/span_id overrides the ambient span, per
            # docs/guides/jobs-clients.md: "pass explicitly to override or
            # to propagate an external trace context". Explicit values
            # dropped in favour of the extracted ones leave cross-service
            # propagation silently producing an unlinked
            # consumer span. SubJobEnqueuer.enqueue has no such override and
            # correctly exposes no parameter for one.
            args = build_enqueue_args(
                ref,
                payload,
                queue=queue,
                queue_override=queue_override,
                scheduled_at=scheduled_at,
                priority=priority,
                default_priority=default_priority,
                fairness_key=fairness_key,
                metadata=metadata,
                parent_id=current_parent_id(),
                stamp_root_job_id=current_root_job_id(),
                identity_key=identity_key,
                idempotency_key=idempotency_key,
                idempotency_scope=idempotency_scope,
                trace_id=trace_id if trace_id is not None else extracted_trace_id,
                span_id=span_id if span_id is not None else extracted_span_id,
                schedule_to_close=schedule_to_close,
                start_to_close=start_to_close,
                heartbeat_timeout=heartbeat_timeout,
                max_pending=effective_max_pending,
                tags=tags,
                default_tags=default_tags,
                idempotency_max_bytes=self._idempotency_max_bytes,
            )
            if span.is_recording():
                # Why the guard: on a non-recording span (no SDK, sampling)
                # set_attribute discards the value, so the str() of the job
                # id is paid per enqueue for nothing. Skipped, the exported
                # spans are unchanged: a recording span still gets exactly
                # this attribute.
                span.set_attribute("messaging.message.id", str(args.id))
            if args.unique_for is not None and args.identity_key is None:
                self._unique_for_warner.maybe_warn(
                    actor=ref.name, queue=ref.queue, unique_for=args.unique_for
                )
            async with _guard_caller_conn(connection, refuse=ConcurrentConnectionError):
                with self._translate_schema_errors():
                    if connection is not None:
                        row = await self._backend.enqueue_with_conn(connection, args)
                    elif acquire_timeout is not None:
                        row = await self._backend.enqueue(args, acquire_timeout=acquire_timeout)
                    else:
                        row = await self._backend.enqueue(args)

        if row.id == args.id:
            logger.debug(
                "job_enqueued",
                kind="job_enqueued",
                job_id=str(row.id),
                actor=row.actor,
                queue=row.queue,
                idempotency_key=row.idempotency_key,
            )
        return JobHandle(
            client=self,
            row=row,
            result_adapter=ref.result_adapter,
            was_existing=(row.id != args.id),
            _settings=self._settings,
        )

    async def resolve_actor_queue(self, ref: ActorRef[Any, Any]) -> str:
        """Resolve *ref*'s stored queue strictly from the capacity snapshot.

        Returns the stored ``actor_config.queue`` when the actor has a row,
        and *ref*'s declared queue only when the latest snapshot refresh
        succeeded and no stored row exists yet. Raises
        :class:`~taskq.exceptions.ActorQueueResolutionUnavailableError` when
        the snapshot cannot be confirmed (failed refresh or a backend lacking
        the queue snapshot capabilities), never falling back to a possibly
        retired declared queue during a database outage.
        """
        return await self._capacity_cache.resolve_actor_queue(ref.name, ref.queue)

    async def enqueue_batch[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        *,
        batch_id: UUID | None = None,
        connection: "ConnLike | None" = None,
        failure_policy: BatchFailurePolicy | None = None,
        finalizer: EnqueueItem[Any] | None = None,
    ) -> BatchHandle[R]:
        """Enqueue multiple jobs as one batched operation and return a
        :class:`~taskq.batch.BatchHandle`.

        All ``items`` share a single ``batch_id`` UUID written into each
        job's ``metadata.batch_id`` field (as a string).  When
        ``batch_id`` is not supplied it is auto-generated as a UUIDv7 via
        :func:`~taskq._ids.new_job_id`.

        **failure_policy:**

        When ``failure_policy`` is set (e.g.
        :class:`~taskq.batch_policy.AbortBatchAfter`), a ``batches`` row
        is created with the policy's failure threshold. After each child
        job reaches a terminal state, the
        :func:`~taskq.batch.apply_batch_terminal_outcome` hook inspects
        the outcome: ``succeeded`` resets the consecutive-failure
        counter; ``failed`` increments it and aborts the batch if the
        threshold is reached. Aborting cancels all pending and scheduled
        child jobs and sets the batch row to ``aborted``.

        **finalizer:**

        When ``finalizer`` is set, a finalizer job is enqueued alongside
        the batch. The finalizer is not stamped with ``batch_id``
        metadata (deadlock prevention, if it were, ``wait_for_batch``
        would count it as a child and the finalizer would wait for
        itself). The batch row's ``finalizer_job_id`` column records the
        link, and ``wait_for_batch`` automatically excludes that job
        from counts. The finalizer is dispatched immediately; the
        in-actor ``wait_for_batch`` snooze pattern gates on child-job
        completion.

        **Transactional enqueue:**

        When ``failure_policy`` or ``finalizer`` is set, the entire
        operation (batch row + all child jobs + finalizer) is inserted in
        a single atomic unit via :meth:`Backend.enqueue_batch_atomic`. With
        no ``connection`` the backend owns the transaction. With a
        caller-owned ``connection`` already in an open transaction, the
        writes join it as a nested ``SAVEPOINT`` (PostgreSQL), so a refusal
        rolls back only this call's rows and leaves the caller's outer
        transaction usable. On a bare caller connection the backend opens
        one top-level transaction for the call. If any insert fails, none
        of this call's rows are committed.

        **Validation rules:**

        - ``len(items) == 0`` raises :class:`ValueError`.
        - ``len(items) > MAX_BATCH_SIZE`` raises :class:`ValueError`. Use
          :meth:`enqueue_batch_streaming` for larger batches: it accepts a
          materialized list as well as a generator.
        - ALL item and finalizer payloads are validated before any INSERT.
          A single failure raises
          :class:`~taskq.exceptions.PayloadValidationError` and leaves no
          rows inserted.

        **max_pending:**

        Admission is partitioned per actor.  The backend issues one
        aggregated ``SELECT actor, count(*) … WHERE actor = any($1)
        GROUP BY actor`` for the entire batch, resolves per-actor
        effective limits (operator-owned stored value when set, else the
        ``@actor(...)`` literal, same resolution as :meth:`enqueue`),
        and admits every within-cap actor's items; an over-cap actor's
        items are refused as a whole group (never partially filled up to
        the cap).  When any actor is refused, the within-cap actors'
        items are still enqueued and
        :class:`~taskq.exceptions.BatchMaxPendingExceededError` raises
        afterwards, it names each refused actor, the refused item
        indices into ``items``, and the admitted count, so a retry can
        target only the refused items (or rely on ``idempotency_key``s
        to deduplicate a whole-batch retry).  The exception is
        deliberately not a :class:`~taskq.exceptions.MaxPendingExceededError`
        subclass: handlers for that type assume nothing was enqueued,
        and under this error part of the batch is already stored.

        When ``failure_policy`` or ``finalizer`` is set (the atomic
        path, with or without a caller-owned ``connection``), a cap
        violation keeps the all-or-nothing contract instead: the whole
        atomic unit rolls back and plain
        :class:`~taskq.exceptions.MaxPendingExceededError` raises with
        nothing committed. The partial-admission
        :class:`~taskq.exceptions.BatchMaxPendingExceededError` (with its
        ``refusals`` / ``refused_indices`` / ``admitted_count`` /
        ``admitted_rows`` fields) is only the plain-batch contract.

        On a caller-supplied connection with an open transaction, the
        caller controls the durability of the whole unit: it commits or
        rolls back with that transaction.

        **unique_for (not applied on batch paths):**

        Actor-declared ``unique_for`` is a single-enqueue contract (see
        :meth:`enqueue`). The batch INSERT writes every item without a
        per-identity preflight, the single path's advisory-lock +
        preflight round trips are exactly what bulk throughput exists to
        avoid, so two batch items with the same
        ``(actor, identity_key)`` both insert, and the dispatch CTE's
        identity serialization ensures only one runs at a time.
        ``unique_for`` items are conservatively fully counted toward
        ``max_pending`` (a batch mixing ``unique_for`` retries near the
        cap may refuse loudly rather than admit silently). Deduplicate
        batch items with per-item ``idempotency_key``s, that arbiter IS
        applied, below. Whether the batch tier should honor
        ``unique_for`` is an open design decision; this documents
        current behavior.

        **idempotency_key collisions:**

        Items whose ``idempotency_key`` collides with an existing row
        return the existing :class:`~taskq.client.JobHandle` (same
        semantics as single-item :meth:`enqueue`).
        """
        from taskq._ids import new_job_id

        if len(items) == 0:
            raise ValueError("items must not be empty")
        if len(items) > MAX_BATCH_SIZE:
            raise ValueError(
                f"items must contain at most {MAX_BATCH_SIZE} entries, got {len(items)}; "
                "use enqueue_batch_streaming() for larger batches (materialized lists "
                "and generators are both accepted)"
            )

        # Auto-generate batch_id if not provided (UUIDv7)
        resolved_batch_id = UUID(bytes=new_job_id().bytes) if batch_id is None else batch_id

        # Build every item's args (and the finalizer's) BEFORE any capacity
        # read: payload and idempotency validation run inside
        # build_enqueue_args, so a malformed item or finalizer refuses with
        # zero backend I/O, and the happy path validates each payload
        # exactly once (the validated model is what gets serialized).
        parent_id = current_parent_id()
        root_job_id = current_root_job_id()
        trace_id, span_id = current_trace_context()
        args_list = build_batch_args(
            items,
            resolved_batch_id,
            parent_id=parent_id,
            stamp_root_job_id=root_job_id,
            trace_id=trace_id,
            span_id=span_id,
            idempotency_max_bytes=self._idempotency_max_bytes,
            item_index_base=0,
            allow_queue_override=True,
        )

        queue = items[0].queue if items[0].queue is not None else items[0].actor_ref.queue
        has_batch_extras = failure_policy is not None or finalizer is not None

        # Build finalizer EnqueueArgs (without batch_id stamping, deadlock prevention).
        finalizer_args: EnqueueArgs | None = None
        if finalizer is not None:
            finalizer_args = build_finalizer_args(
                finalizer,
                idempotency_max_bytes=self._idempotency_max_bytes,
                parent_id=parent_id,
                stamp_root_job_id=root_job_id,
                trace_id=trace_id,
                span_id=span_id,
                item_index=len(items),
                allow_queue_override=True,
            )

        # Build BatchRow when failure_policy or finalizer is set (the class law:
        # finalizer-only batches also need a row for list_batches
        # discoverability and finalizer_job_id auto-exclusion in
        # wait_for_batch). When only finalizer is set, failure_threshold=None.
        batch_row: BatchRow | None = None
        if failure_policy is not None or finalizer is not None:
            batch_row = build_extras_batch_row(
                batch_id=resolved_batch_id,
                queue=queue,
                expected_size=len(items),
                failure_policy=failure_policy,
                finalizer_args=finalizer_args,
                created_at=self._clock.now(),
            )

        # Resolve the effective cap per actor (stored operator value when
        # set, else the ``@actor(...)`` literal, same resolution as
        # :meth:`enqueue`) so the per-item args carry it into the backend,
        # whose admission check is the single enforcement point: it counts
        # live (not through this client's TTL cache), discounts idempotency
        # pairs that will dedupe instead of writing, and partitions
        # admission per actor. The old client-side aggregated pre-check
        # raised here for the whole call, one capped actor aborted
        # everyone's items, and its count was strictly less informed than
        # the backend's, so it was removed rather than duplicated.
        # Resolve one deterministic strictest effective cap per actor name
        # (including the finalizer when present) so same-name variants with
        # different declared caps cannot depend on item order, while a stored
        # operator override keeps precedence over every literal.
        cap_refs = batch_cap_refs(items)
        if finalizer is not None:
            cap_refs.extend(batch_cap_refs([finalizer]))
        effective_mp = await self._capacity_cache.resolve_batch_max_pending(cap_refs)

        # Stamp the resolved snapshot onto the already-built args: building
        # first keeps invalid input from paying a backend read, and one
        # shared helper keeps the cap + stored actor-defaults rule in a
        # single place.
        args_list = apply_actor_snapshot_overrides(
            args_list, items, capacity=self._capacity_cache, max_pending_by_actor=effective_mp
        )
        if finalizer_args is not None and finalizer is not None:
            finalizer_args = apply_actor_snapshot_overrides(
                [finalizer_args],
                [finalizer],
                capacity=self._capacity_cache,
                max_pending_by_actor=effective_mp,
            )[0]

        finalizer_row: JobRow | None = None
        if has_batch_extras:
            # Managed batch: one atomic unit on every connection mode. The
            # backend owns the transaction when connection is None, joins an
            # open caller transaction as a nested SAVEPOINT, and opens one
            # top-level transaction on a bare caller connection. A cap refusal
            # rolls back exactly this call's rows and raises plain
            # MaxPendingExceededError. The guard spans the whole unit: its
            # internal writes share one connection and must not collide.
            async with _guard_caller_conn(connection, refuse=ConcurrentConnectionError):
                all_rows = await self._backend.enqueue_batch_atomic(
                    args_list,
                    batch_id=resolved_batch_id,
                    batch_row=batch_row,
                    finalizer_args=finalizer_args,
                    connection=connection,
                )
            rows = all_rows[: len(items)]
            finalizer_row = all_rows[len(items) :][0] if finalizer is not None else None
        else:
            # Plain batch (no failure_policy, no finalizer): the backend's
            # per-actor partition admission and incremental chunking are the
            # documented contract, unchanged. A caller connection shares its
            # transaction; the guard keeps this write one in-flight unit.
            async with _guard_caller_conn(connection, refuse=ConcurrentConnectionError):
                rows = await self._backend.enqueue_batch(args_list, connection=connection)  # type: ignore[call-arg]  # Why: ConnLike is compatible with the protocol's connection parameter at runtime

        # Phase 5: Wrap rows in JobHandles
        handles: list[JobHandle[R]] = []
        for i, row in enumerate(rows):
            args = args_list[i]
            handle: JobHandle[R] = JobHandle(
                client=self,
                row=row,
                result_adapter=items[i].actor_ref.result_adapter,
                was_existing=(row.id != args.id),
                _settings=self._settings,
            )
            handles.append(handle)

        # Build finalizer handle (if any) and append to job_handles for backward compat.
        finalizer_handle: JobHandle[Any] | None = None
        if finalizer is not None and finalizer_row is not None:
            finalizer_handle = JobHandle(
                client=self,
                row=finalizer_row,
                result_adapter=finalizer.actor_ref.result_adapter,
                was_existing=(finalizer_row.id != finalizer_args.id)
                if finalizer_args is not None
                else False,
                _settings=self._settings,
            )
            handles.append(finalizer_handle)

        logger.debug(
            "batch_enqueued",
            kind="batch_enqueued",
            batch_id=str(resolved_batch_id),
            size=len(items),
        )

        return BatchHandle(
            batch_id=resolved_batch_id,
            job_handles=handles,
            size=len(items),
            finalizer_handle=finalizer_handle,
        )

    async def enqueue_batch_streaming[R: BaseModel | None](
        self,
        items: Iterable[EnqueueItem[R]],
        *,
        batch_id: UUID | None = None,
        connection: "ConnLike | None" = None,
        failure_policy: BatchFailurePolicy | None = None,
        finalizer: EnqueueItem[Any] | None = None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
    ) -> BatchHandle[R]:
        """Enqueue jobs from an iterable in chunks, returning a single
        :class:`~taskq.batch.BatchHandle`.

        Unlike :meth:`enqueue_batch`, this method accepts an
        :class:`~collections.abc.Iterable` (including generators) and
        inserts in chunks of ``chunk_size`` (1-MAX_BATCH_SIZE).  All items share
        the same ``batch_id``.  Payloads are validated on the fly as
        each chunk is built.

        When ``failure_policy`` or ``finalizer`` is set, the entire
        operation is delegated to :meth:`Backend.enqueue_batch_atomic` for
        a single atomic unit on every connection mode: with no
        ``connection`` the backend owns the transaction. With a
        caller-supplied connection already in an open transaction, the
        writes join it as a nested ``SAVEPOINT`` (one transaction aggregate,
        the caller owns the boundary). On a bare caller connection the
        backend opens one top-level transaction for the whole call.
        Otherwise, chunks are inserted via
        :meth:`Backend.enqueue_batch`: with a caller-supplied connection
        already in an open transaction, all chunks share that transaction.
        With no connection each chunk is its own pool transaction, and a
        bare caller connection likewise commits each chunk separately, so
        progress is committed incrementally, chunk by chunk.

        **Incremental-commit failure surface (plain batches):** with no
        connection or a bare caller connection, when chunk *N* fails (cap
        refusal, payload validation, a driver error), chunks 1..*N*-1 are
        already durably committed and nothing is returned, the
        ``BatchHandle`` is only constructed after the whole stream
        drains.  A blind retry of the full iterable would duplicate the
        committed prefix.  Retry safely by giving items
        ``idempotency_key``s and reusing the original ``batch_id`` (a
        retry deduplicates against the committed rows and keeps the
        deduplicated prefix and new remainder in one batch), or by
        resuming from the point of failure with the original
        ``batch_id``.  Omitting ``batch_id`` on retry generates a new id
        and splits the committed prefix into a separate batch.

        **Write order (streaming managed batches):** a streaming managed
        batch's final size is unknown until the iterable drains, so the
        ``batches`` row is written after the member chunks (a sized
        managed batch in :meth:`enqueue_batch` writes it first). Because
        the entire unit runs inside one atomic transaction, members and
        the batch row become externally visible together on commit.

        **max_pending:** the atomic path (``failure_policy``/``finalizer``)
        resolves each actor's *effective* caps at call entry
        (operator-stored override when set, else the ``@actor(...)``
        literal, same resolution as :meth:`enqueue`) and keeps
        all-or-nothing: a cap violation rolls back the entire unit and
        raises plain :class:`~taskq.exceptions.MaxPendingExceededError` with
        nothing committed (the live ``pending + scheduled`` counts are still
        enforced by the backend per chunk). Plain batches enforce per chunk
        with the same per-actor partition as :meth:`enqueue_batch`: each
        chunk's items carry their actors' effective caps, the backend
        admits every within-cap actor's items, and an over-cap actor's
        items are refused. On the caller-connection path with an open
        transaction, sequential chunks share one transaction, so per-chunk
        admission accumulates to the true aggregate. On the no-connection path
        and on a bare caller connection, each chunk counts against the rows the
        previous committed chunks wrote, which also accumulates to the true
        aggregate, but the refusal surfaces after the committed
        prefix: :class:`~taskq.exceptions.BatchMaxPendingExceededError`
        raises with STREAM-GLOBAL refused item indices and an
        ``admitted_count`` covering every committed item; items after
        the refusing chunk were never attempted.  Retry only the
        refused items (or rely on ``idempotency_key``s together with the
        original ``batch_id``).

        **unique_for (not applied on batch paths):** actor-declared
        ``unique_for`` is a single-enqueue contract (see
        :meth:`enqueue_batch`'s disclosure), every item writes, items
        sharing an ``(actor, identity_key)`` are not deduplicated, and
        ``unique_for`` items are fully counted toward ``max_pending``.
        This holds on both arms (the per-chunk INSERT and the atomic
        path's chunked INSERT). The ``idempotency_key`` arbiter IS
        applied on both arms: a colliding item returns the existing
        row, exactly as :meth:`enqueue_batch` does.
        """
        if chunk_size < 1 or chunk_size > MAX_BATCH_SIZE:
            raise ValueError(f"chunk_size must be in [1, {MAX_BATCH_SIZE}], got {chunk_size}")

        from taskq._ids import new_job_id

        resolved_batch_id = UUID(bytes=new_job_id().bytes) if batch_id is None else batch_id
        ambient_trace_id, ambient_span_id = current_trace_context()

        # Peek the iterable, empty raises ValueError.
        it = iter(items)
        try:
            first_item = next(it)
        except StopIteration:
            raise ValueError("items must not be empty") from None

        # Re-chain the first item back into the stream.
        def _chain() -> Iterable[EnqueueItem[R]]:
            yield first_item
            yield from it

        has_batch_extras = failure_policy is not None or finalizer is not None

        # Build finalizer args (without batch_id stamping).
        finalizer_args: EnqueueArgs | None = None
        if finalizer is not None:
            finalizer_args = build_finalizer_args(
                finalizer,
                idempotency_max_bytes=self._idempotency_max_bytes,
                parent_id=current_parent_id(),
                stamp_root_job_id=current_root_job_id(),
                trace_id=ambient_trace_id,
                span_id=ambient_span_id,
                allow_queue_override=True,
            )

        # Build a lazy generator of EnqueueArgs. The payload is validated
        # exactly once per item, inside build_enqueue_args, which now raises
        # the sanitized, item-indexed PayloadValidationError directly (the
        # item's stream position is passed in, so no client-side remap is
        # needed). Why not validate upfront and discard the result (the
        # previous shape): that ran pydantic-core twice per batch item on a
        # hot path, and the discarded pass could not be reused because
        # build_enqueue_args re-validates internally.
        # collect per-item (actor_ref, args_id) as a side effect so handles
        # can be paired by index after the backend returns rows. This avoids
        # using a single actor's result_adapter for all handles (mixed-actor
        # batches would get wrong deserialization).
        item_meta: list[tuple[ActorRef[Any, R], JobId]] = []

        # The ambient parent context, read once per call: the
        # generator is consumed lazily, possibly mid-transaction, so the
        # contextvars are read at arm entry, never inside the generator.
        ambient_parent_id = current_parent_id()
        ambient_root_job_id = current_root_job_id()

        # Effective per-actor caps, memoized as actors appear (same
        # resolution as :meth:`enqueue` / :meth:`enqueue_batch`): without
        # it, an operator-stored ``actor_config.max_pending`` on a
        # literal-less actor never reaches the args, the backend's cap
        # groups skip the actor entirely, and the override is silently
        # unenforced. The chunked arm awaits the cache between chunks; the
        # atomic arm pre-warms the snapshot (see below) and peeks it here,
        # synchronously, because the backend consumes this generator
        # mid-transaction where no await is possible.
        effective_mp: dict[str, int | None] = {}

        def _lazy_args(stream: Iterable[EnqueueItem[R]]) -> Iterable[EnqueueArgs]:
            # Resolve caps chunk-by-chunk (matching chunk_size, never
            # materializing the full stream) so same-name variants with
            # different declared caps enforce the strictest cap regardless of
            # item order within a chunk and across chunks.
            stream_iter = iter(stream)
            idx = 0
            while True:
                chunk_items = list(islice(stream_iter, chunk_size))
                if not chunk_items:
                    break
                self._capacity_cache.resolve_batch_max_pending_sync(
                    batch_cap_refs(chunk_items),
                    effective=effective_mp,
                )
                for item in chunk_items:
                    ref = item.actor_ref
                    # The same snapshot the cap resolution above read: the
                    # effective priority and tag defaults (stored columns
                    # under TASKQ_ACTOR_DEFAULTS=stored, else the @actor
                    # declaration).
                    default_priority, default_tags = self._capacity_cache.peek_actor_defaults(
                        ref.name, literal_priority=ref.priority, literal_tags=ref.tags
                    )
                    args = build_enqueue_args(
                        ref,
                        item.payload,
                        queue=item.queue,
                        queue_override=item.queue,
                        scheduled_at=item.scheduled_at,
                        priority=item.priority,
                        default_priority=default_priority,
                        fairness_key=item.fairness_key,
                        identity_key=item.identity_key,
                        idempotency_key=item.idempotency_key,
                        idempotency_scope=item.idempotency_scope,
                        metadata=dict(item.metadata),
                        start_to_close=item.start_to_close,
                        tags=item.tags,
                        default_tags=default_tags,
                        idempotency_max_bytes=self._idempotency_max_bytes,
                        # The strip-then-stamp boundary runs inside
                        # build_enqueue_args: any batch_id on item.metadata
                        # is stripped before the library's own is stamped.
                        stamp_batch_id=str(resolved_batch_id),
                        # Stored operator overrides win over the @actor
                        # literal (same resolution as enqueue /
                        # enqueue_batch); peek is synchronous because the
                        # backend consumes this generator mid-transaction
                        # where no await is possible.
                        max_pending=effective_mp[ref.name],
                        parent_id=ambient_parent_id,
                        stamp_root_job_id=ambient_root_job_id,
                        trace_id=(
                            item.trace_id
                            if item.trace_id is not None
                            else ambient_trace_id
                        ),
                        span_id=(
                            item.span_id
                            if item.span_id is not None
                            else ambient_span_id
                        ),
                        # The item's stream-global position: the atomic arm's
                        # generator enumerates the whole stream, so the raised
                        # PayloadValidationError names the caller's item directly.
                        item_index=idx,
                    )
                    idx += 1
                    item_meta.append((ref, args.id))
                    yield args

        # Determine the batch row's placement label from the first item.
        queue = first_item.queue if first_item.queue is not None else first_item.actor_ref.queue

        # Build BatchRow when failure_policy or finalizer is set (the class law:
        # finalizer-only batches also need a row for list_batches
        # discoverability and finalizer_job_id auto-exclusion in
        # wait_for_batch). When only finalizer is set, failure_threshold=None.
        # expected_size=0 is a sentinel, the backend computes the real count
        # from the iterable (no materialization).
        batch_row: BatchRow | None = None
        if failure_policy is not None or finalizer is not None:
            batch_row = build_extras_batch_row(
                batch_id=resolved_batch_id,
                queue=queue,
                # 0 is a sentinel, the backend computes the real count from
                # the iterable (no materialization).
                expected_size=0,
                failure_policy=failure_policy,
                finalizer_args=finalizer_args,
                created_at=self._clock.now(),
            )

        all_handles: list[JobHandle[R]] = []
        total_count = 0

        if has_batch_extras:
            # Managed batch: one atomic unit on every connection mode. Do not
            # materialize the iterable, pass the lazy generator directly to
            # the backend, which consumes it in chunks inside its transaction.
            # expected_size=0 is a sentinel; the backend computes the real
            # count from the items consumed.  item_meta is populated as a side
            # effect of the generator being consumed, providing per-item
            # actor_refs and args_ids for handle pairing.
            #
            # Warm the capacity snapshot before the backend's transaction
            # starts: _lazy_args is a sync generator consumed mid-transaction,
            # so it cannot await a (possibly stale-triggering) refresh at
            # yield time. One awaited resolution here, for the first item's
            # actor, whose result the generator also reuses, spends the same
            # single refresh-per-call budget enqueue_batch spends; every
            # actor the stream later introduces resolves from that snapshot
            # via the synchronous cap and actor-defaults peeks. A failed
            # refresh fails open to literals, exactly like every other arm.
            pre_refs = batch_cap_refs([first_item])
            if finalizer is not None:
                pre_refs.extend(batch_cap_refs([finalizer]))
            await self._capacity_cache.resolve_batch_max_pending(pre_refs, effective=effective_mp)
            if finalizer is not None and finalizer_args is not None:
                finalizer_args = apply_actor_snapshot_overrides(
                    [finalizer_args],
                    [finalizer],
                    capacity=self._capacity_cache,
                    max_pending_by_actor=effective_mp,
                )[0]
            # The guard spans the whole atomic unit: its internal writes share
            # one connection and must not collide. With no connection the
            # guard is a no-op. The backend joins an open caller transaction
            # as a nested SAVEPOINT and opens one top-level transaction on a
            # bare caller connection, so a refusal rolls back only this call's
            # rows.
            async with _guard_caller_conn(connection, refuse=ConcurrentConnectionError):
                all_rows = await self._backend.enqueue_batch_atomic(
                    _lazy_args(_chain()),
                    batch_id=resolved_batch_id,
                    batch_row=batch_row,
                    finalizer_args=finalizer_args,
                    chunk_size=chunk_size,
                    connection=connection,
                )
            non_finalizer_count = len(all_rows) - (1 if finalizer is not None else 0)
            for i in range(non_finalizer_count):
                row = all_rows[i]
                ref, args_id = item_meta[i]
                all_handles.append(
                    JobHandle(
                        client=self,
                        row=row,
                        result_adapter=ref.result_adapter,
                        was_existing=(row.id != args_id),
                        _settings=self._settings,
                    )
                )
            total_count = non_finalizer_count
            finalizer_row = all_rows[-1] if finalizer is not None else None
        else:
            # Plain batch (no failure_policy, no finalizer): chunks are
            # inserted via Backend.enqueue_batch. A caller connection already
            # in an open transaction shares it across chunks; with no
            # connection or a bare caller connection each chunk commits
            # separately. The guard spans every chunk as ONE in-flight unit:
            # sequential calls on the caller's connection must not self-collide.
            async with _guard_caller_conn(connection, refuse=ConcurrentConnectionError):
                stream = _chain()
                finalizer_row = None

                # Consume chunks. The payload is validated exactly once per item
                # (inside build_enqueue_args, via build_batch_args), and a
                # payload failure names the item's STREAM-GLOBAL index because
                # build_batch_args is handed the committed prefix as
                # item_index_base. The backend's own per-item typed errors (the
                # jsonb NUL guard's PayloadValidationError and the cap
                # partition's BatchMaxPendingExceededError) are still chunk-local
                # and cross the remapping boundary below (_ITEM_ERROR_REMAPS).
                while True:
                    chunk_items = list(islice(stream, chunk_size))
                    if not chunk_items:
                        break
                    # The stream-global base for every per-item error this
                    # chunk can raise, captured before anything is built or
                    # inserted: total_count is exactly the committed prefix
                    # (chunks 1..N-1), so a chunk-local item index plus this
                    # base names the item's position in the caller's stream.
                    chunk_offset = total_count
                    chunk_args: list[EnqueueArgs] | None = None
                    # one boundary for every remappable per-item error: the
                    # registry's members (and their subclasses, via the
                    # isinstance dispatch) re-raise with stream-global item
                    # indices; anything else, driver errors, programming
                    # errors, crosses untouched.
                    try:
                        # Validate this chunk before its resolution and write:
                        # an invalid item fails before any backend I/O for the
                        # chunk, preserving the committed-prefix contract.
                        chunk_args = build_batch_args(
                            chunk_items,
                            resolved_batch_id,
                            parent_id=ambient_parent_id,
                            stamp_root_job_id=ambient_root_job_id,
                            trace_id=ambient_trace_id,
                            span_id=ambient_span_id,
                            idempotency_max_bytes=self._idempotency_max_bytes,
                            item_index_base=chunk_offset,
                            allow_queue_override=True,
                        )
                        # Refresh the snapshot if stale (even when every actor
                        # is already memoized from an earlier chunk), tighten
                        # effective_mp across chunks, and stamp stored actor
                        # defaults so a slow stream never carries expired caps
                        # or defaults forward.
                        await self._capacity_cache.resolve_batch_max_pending(
                            batch_cap_refs(chunk_items),
                            effective=effective_mp,
                        )
                        chunk_args = apply_actor_snapshot_overrides(
                            chunk_args,
                            chunk_items,
                            capacity=self._capacity_cache,
                            max_pending_by_actor=effective_mp,
                        )
                        chunk_rows = await self._backend.enqueue_batch(
                            chunk_args, connection=connection
                        )  # type: ignore[call-arg]  # Why: ConnLike is compatible with the protocol's connection parameter at runtime
                    except _REMAPPABLE_ITEM_ERROR_TYPES as exc:
                        _remap_chunk_item_error(exc, chunk_items, chunk_args, chunk_offset)
                    assert (
                        chunk_args is not None
                    )  # Why: bound inside the try before the backend call; every failure path re-raises above
                    for i, row in enumerate(chunk_rows):
                        all_handles.append(
                            JobHandle(
                                client=self,
                                row=row,
                                result_adapter=chunk_items[i].actor_ref.result_adapter,
                                was_existing=(row.id != chunk_args[i].id),
                                _settings=self._settings,
                            )
                        )
                    total_count += len(chunk_items)

        # Build finalizer handle.
        finalizer_handle: JobHandle[Any] | None = None
        if finalizer is not None and finalizer_row is not None:
            finalizer_handle = JobHandle(
                client=self,
                row=finalizer_row,
                result_adapter=finalizer.actor_ref.result_adapter,
                was_existing=(finalizer_row.id != finalizer_args.id)
                if finalizer_args is not None
                else False,
                _settings=self._settings,
            )
            all_handles.append(finalizer_handle)

        logger.debug(
            "batch-streaming-enqueued",
            kind="batch-streaming-enqueued",
            batch_id=str(resolved_batch_id),
            size=total_count,
        )

        return BatchHandle(
            batch_id=resolved_batch_id,
            job_handles=all_handles,
            size=total_count,
            finalizer_handle=finalizer_handle,
        )

    async def get_batch(self, batch_id: UUID) -> BatchRow | None:
        """Fetch the current batch row by ID.

        Delegates to :meth:`Backend.get_batch`, a primary-key read of the
        ``batches`` table. Returns ``None`` when no current ``batches``
        row exists, which does not prove the batch never existed:

        * A plain batch, enqueued without ``failure_policy`` or
          ``finalizer`` (including every ``enqueue_batch_fast`` call),
          never writes a ``batches`` row, only ``metadata.batch_id`` on
          each job.
        * A managed batch whose row :meth:`Backend.prune_old_batches`
          deleted after completion returns ``None`` too.
        * An id no batch ever used also returns ``None``.

        The read cannot distinguish those cases. For live progress
        prefer the member-facing :meth:`~taskq.batch.BatchHandle.status`
        or :func:`~taskq.batch.wait_for_batch`, which also work for plain
        batches. Use :meth:`list_batches` to page managed batches that
        still have a ``batches`` row.
        """
        return await self._backend.get_batch(batch_id)

    async def lookup_batch(
        self,
        batch_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> BatchLookup:
        """Report what retained evidence exists for *batch_id*.

        Delegates to :meth:`Backend.lookup_batch` under the missing-schema
        translation: the current ``batches`` row (``BatchFound``), live
        member evidence on hot ``jobs`` (``BatchMembersRetained`` with
        ``tier="live"``), archived member evidence on ``jobs_archive``
        (``tier="archive"``), or ``BatchNotRetained`` when no retained
        evidence exists in one snapshot. Unlike :meth:`get_batch`, which
        returns ``None`` for a plain live batch and an unknown id alike,
        the result distinguishes a managed row, retained member evidence,
        and absence of evidence. Absence of evidence never proves the
        batch never existed.

        ``timeout`` seconds bounds pool checkout and each backend statement;
        a non-number, boolean, non-finite, zero, or negative timeout raises
        :class:`ValueError` before any backend access.
        """
        with self._translate_schema_errors():
            return await self._backend.lookup_batch(batch_id, timeout=timeout)

    async def list_batches(
        self,
        filter: BatchFilter,
    ) -> builtins.list[BatchSummary]:
        """List batches matching *filter*, returning :class:`BatchSummary` objects.

        Delegates to :meth:`Backend.list_batches` and maps each
        ``(BatchRow, BatchCounts)`` pair to a :class:`BatchSummary`
        with a :class:`BatchCompletionStatus` derived from the live counts.
        """
        from taskq.batch import BatchCompletionStatus

        pairs = await self._backend.list_batches(filter)
        summaries: list[BatchSummary] = []
        for row, counts in pairs:
            completion = BatchCompletionStatus(
                total=counts.total,
                pending=counts.pending,
                succeeded=counts.succeeded,
                failed=counts.failed,
                cancelled=counts.cancelled,
                crashed=counts.crashed,
                abandoned=counts.abandoned,
            )
            summaries.append(
                BatchSummary(
                    batch_id=row.id,
                    queue=row.queue,
                    status=row.status,
                    expected_size=row.expected_size,
                    consecutive_failures=row.consecutive_failures,
                    failure_threshold=row.failure_threshold,
                    finalizer_job_id=row.finalizer_job_id,
                    originating_actor=row.originating_actor,
                    created_at=row.created_at,
                    completed_at=row.completed_at,
                    completion=completion,
                )
            )
        return summaries

    async def enqueue_batch_fast(
        self,
        items: builtins.list[EnqueueItem[Any]],
        *,
        batch_id: UUID | None = None,
        connection: "ConnLike | None" = None,
    ) -> int:
        """Enqueue jobs via COPY FROM protocol for maximum throughput.

        **WARNING, bulk-import semantics, not general-purpose enqueue:**
        this method does not detect or
        reject idempotency-key collisions (a duplicate key aborts the
        whole batch instead of being treated as "already enqueued"), and
        returns a bare row **count**, not per-job handles, there is no
        way to await, cancel, or otherwise reference an individual job
        from the return value. ``max_pending`` IS enforced, with the same
        per-actor partition admission and the same effective-cap
        resolution (operator-stored override when set, else the
        ``@actor(...)`` literal) as :meth:`enqueue_batch` (see its
        docstring). Use :meth:`enqueue_batch`
        unless you specifically need COPY-level throughput for a one-shot
        bulk import/backfill and have already accounted for these gaps.

        Returns the count of inserted rows, no :class:`~taskq.batch.BatchHandle`,
        no :class:`~taskq.client.JobHandle` instances.

        **Validation rules:**

        - ``len(items) == 0`` raises :class:`ValueError`.
        - ``len(items) > 50_000`` raises :class:`ValueError`.
        - ALL payloads are validated before any INSERT, a single failure
          raises :class:`~taskq.exceptions.PayloadValidationError`.

        **Tradeoffs vs enqueue_batch:**

        - **No idempotency-key collision handling.** A duplicate key
          aborts the entire batch with
          :class:`~taskq.exceptions.DuplicateIdempotencyKeyError`, a
          same-``(idempotency_scope, idempotency_key)`` pair, whether
          repeated within the batch or already stored; nothing is
          written. Callers must pre-deduplicate. One carve-out: during
          the ``01.00.03`` pre→post migration window, a key reused
          across *different* scopes raises
          :class:`~taskq.exceptions.ScopedIdempotencyMigrationPendingError`
          instead, matching the other enqueue paths.
        - **No unique_for preflight.** Actor-declared ``unique_for`` is
          a single-enqueue contract (see :meth:`enqueue_batch`'s
          disclosure): the COPY writes every item, items sharing an
          ``(actor, identity_key)`` are not deduplicated, and
          ``unique_for`` items are fully counted toward ``max_pending``
         , same semantics as the unnest batch tier.
        - **max_pending partition admission.** One aggregated count runs
          before the COPY: within-cap actors' rows are written, and an
          over-cap actor's items are refused, the COPY of the admitted
          rows commits first, then
          :class:`~taskq.exceptions.BatchMaxPendingExceededError` raises
          naming the refused actors and item indices (retry only those,
          or rely on idempotency keys).
        - **No JobHandle instances.** Only the inserted row count is
          returned.  Use ``batch_id`` to query rows post-insert.
        - **All-or-nothing on constraint violations.** The entire COPY
          fails on any constraint violation (duplicate keys, singleton,
          CHECK), only cap admission partitions.

        Use for bulk import / backfill with 1K-50K rows where throughput
        matters more than idempotency guarantees.
        """
        from taskq._ids import new_job_id

        if len(items) == 0:
            raise ValueError("items must not be empty")
        if len(items) > 50_000:
            raise ValueError(f"items must contain at most 50 000 entries, got {len(items)}")

        # Auto-generate batch_id if not provided (UUIDv7)
        resolved_batch_id = UUID(bytes=new_job_id().bytes) if batch_id is None else batch_id
        trace_id, span_id = current_trace_context()

        # Build every item's args (one validation pass per item) before any
        # capacity read, so a malformed payload refuses with zero backend I/O.
        args_list = build_batch_args(
            items,
            resolved_batch_id,
            parent_id=current_parent_id(),
            stamp_root_job_id=current_root_job_id(),
            trace_id=trace_id,
            span_id=span_id,
            idempotency_max_bytes=self._idempotency_max_bytes,
            item_index_base=0,
            allow_queue_override=True,
        )

        # Resolve the strictest effective cap per actor, the same resolution and
        # rationale as enqueue_batch (see the comment there): stored operator
        # overrides and stricter same-name variants must be visible to the
        # backend's cap groups regardless of item order.
        effective_mp = await self._capacity_cache.resolve_batch_max_pending(batch_cap_refs(items))
        args_list = apply_actor_snapshot_overrides(
            args_list, items, capacity=self._capacity_cache, max_pending_by_actor=effective_mp
        )

        # COPY FROM via backend
        async with _guard_caller_conn(connection, refuse=ConcurrentConnectionError):
            count = await self._backend.enqueue_batch_fast(args_list, connection=connection)

        logger.debug(
            "batch_fast_enqueued",
            kind="batch_fast_enqueued",
            batch_id=str(resolved_batch_id),
            count=count,
        )

        return count

    # ── Read ────────────────────────────────────────────────────────────

    async def get[R: BaseModel | None](
        self,
        job_id: JobId,
        *,
        result_adapter: TypeAdapter[R] | None = None,
    ) -> JobHandle[R] | None:
        """Look up a job by id.

        Returns ``None`` when the job does not exist; otherwise wraps
        the row in a :class:`JobHandle[R]`. The lookup reads the hot
        ``jobs`` table first and falls back to ``jobs_archive`` (the
        same jobs-then-archive probe ``taskq job show`` applies), so an
        id whose row a prune moved to the archive returns that row's
        handle with :attr:`JobHandle.archived` ``True`` instead of
        reading as missing; ``None`` still means "in neither tier".
        The caller may supply
        ``result_adapter`` because lookups by id do not carry actor
        identity, typical sources are
        ``my_actor.result_adapter`` (when reuniting with an actor) or
        ``TypeAdapter(type(None))`` (when only row metadata is needed).
        When *result_adapter* is ``None`` it defaults to
        ``TypeAdapter(type(None))``, which is suitable for status-only
        lookups.
        """
        adapter: TypeAdapter[R] = (
            result_adapter if result_adapter is not None else _NONE_RESULT_ADAPTER
        )  # type: ignore[assignment]  # Why: TypeAdapter[None] does not narrow to TypeAdapter[R] under pyright; runtime behaviour is correct because None is assignable to the R bound
        with self._translate_schema_errors():
            row = await self._backend.get(job_id)
        if row is None:
            return None
        return JobHandle(
            client=self,
            row=row,
            result_adapter=adapter,
            was_existing=False,
            _settings=self._settings,
        )

    async def get_row(self, job_id: JobId) -> JobRow | None:
        """Look up a job by id and return the raw :class:`JobRow`.

        Mirrors :meth:`get`'s contract, one ``backend.get`` (hot table
        first, ``jobs_archive`` fallback, an archive hit marked
        ``archived=True``), ``None`` when the job exists in neither
        tier, without the handle machinery or
        result adapter. For callers that never need a
        :class:`JobHandle`, this is the direct form; for the fresh-read
        case that does want a handle, prefer ``get`` plus the handle's
        ``row`` property (no additional backend call).
        """
        with self._translate_schema_errors():
            return await self._backend.get(job_id)

    async def backpressure(
        self,
        queues: Sequence[str],
        *,
        parent_id: JobId | None = None,
    ) -> BackpressureSnapshot:
        """Read the submit path's backpressure state for *queues*.

        A read-only typed read (the design, mirroring the
        reader-method precedent of :meth:`get_row` / :meth:`list`) —
        deliberately not an ``enqueue`` kwarg: ``enqueue`` is generic
        ``JobHandle[R]`` and no flag may flip the reply type.

        Per queue (see :class:`~taskq.types.QueueBackpressure`):

        * ``depth`` — jobs holding a pending slot IN THIS QUEUE
          (pending + scheduled), attributed to the queue that will
          dispatch each row (the effective routing queue: a durable
          override or a re-pended assignment-routed row counts under
          its target, never its placement label), the queue-local ops
          view, one grouped aggregate for the whole call
          (``count_pending_jobs_by_queue``, with selective queue/actor
          access paths). The worker-side leader
          sampler's cache is in-process on the worker and not readable
          cross-process; the depth here is a real count, not a
          pretense. REPORTED, not verdict-bearing - the admission cap
          is per-ACTOR and governs the actor's count across ALL
          queues, so a queue-local count against an actor cap would
          false-OK exactly when an actor's traffic splits across
          queues.
        * ``binding_actor`` / ``admission_load`` /
          ``effective_max_pending`` — the VERDICT's basis: the routing
          actor with the smallest headroom (its own pending+scheduled
          count, ALL queues, from ``count_pending_jobs`` — the
          ``enqueue_max_pending_count`` grouping — against its stored
          cap from the ``ActorCapacityCache`` TTL snapshot). The data
          model has no per-queue depth threshold; the boundary is the
          actor's.
        * ``children_depth`` — when a fan-out parent is in play
          (*parent_id*, or the ambient worker context
          ``current_parent_id()``), the parent's pending children
          OUTSIDE the queue, exact via the ``parent_id`` ledger stamp
          (01.00.23_01) and attributed, like ``depth``, to each child's
          effective routing queue. REPORTED, not verdict-bearing: every
          pending child already counts toward its own actor's cap
          (wherever it sits), which is the number admission enforces -           the fan-out pressure reaches the verdict through the routing
          actors' admission loads, and this field is the
          parent-attributed ledger view of the same rows. Children
          already in the queue are in its ``depth`` and never counted
          twice.
        * ``state`` — ``over`` when any routing actor's own count is at
          or over its cap (the next enqueue for that actor is likely
          refused with ``MaxPendingExceededError``), ``ok`` only when
          every routing actor resolves and none is over (an
          unresolvable actor may be over — claiming ok would be the
          false-ok), ``unknown`` when the verdict could not be computed
          (sick database, the actor-count read missing, no capacity
          snapshot, a cap that lives only in the ``@actor`` literal).
          ``reason`` names the absent half. Fail-open, never a
          fabricated verdict.

        ADVISORY semantics: the race between this check and the later
        enqueue is acceptable (the signal predicts admission, it does
        not reserve it); the snapshot carries ``as_of`` and
        ``cap_age_seconds`` so its own staleness travels with it (the
        cap age is bounded by the TTL, default 5s, and reports the last
        SUCCESS, not the last attempt). Cost: one depth aggregate + one
        actor-count aggregate per call, plus one more only when a
        parent is in play; ``unknown`` on backend trouble — the read
        never raises except for a missing schema
        (:class:`SchemaNotMigratedError`, the actionable setup defect).
        """
        with self._translate_schema_errors():
            await self._capacity_cache.refresh()
            return await read_backpressure(
                self._backend,
                self._capacity_cache,
                list(dict.fromkeys(queues)),
                parent_id=parent_id if parent_id is not None else current_parent_id(),
                read_timeout=DEFAULT_CAPACITY_READ_TIMEOUT,
            )

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> QueueSummary:
        """Read a bounded snapshot of the live queue backlog.

        A read-only typed read (the reader-method precedent of
        :meth:`get_row` / :meth:`list`): per-status fleet totals, the age of
        the oldest due scheduled job, expired running leases, and up to
        *limit* per-queue depth rows ordered paused-first then by queue
        name. ``truncated`` reports whether more queues exist than were
        returned.

        Cost is bounded by the live backlog, never by terminal history: the
        Postgres backend's counts and predicates are index-served over the
        pending/scheduled/running statuses inside one ``REPEATABLE READ READ
        ONLY`` transaction, and the in-memory backend uses the same
        live-status set. ``timeout``
        seconds bounds each server-side statement; an invalid ``limit`` or
        ``timeout`` raises :class:`ValueError` before a connection is
        acquired.
        """
        with self._translate_schema_errors():
            return await self._backend.queue_summary(limit=limit, timeout=timeout)

    async def list_workers(
        self,
        *,
        liveness_seconds: int | None = None,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> WorkerFleetSummary:
        """Read a bounded snapshot of the registered worker fleet.

        A read-only typed read (the reader-method precedent of
        :meth:`get_row` / :meth:`queue_summary`): each returned worker's
        registration facts, its liveness and last-seen age against the
        snapshot instant, whether it holds the ``maintenance_leader`` row, and
        how many jobs it is running now; plus the fleet-wide live/stale counts
        and whether a live leader holds the lease. ``workers`` is ordered
        freshest first and carries at most *limit* rows, with ``truncated``
        reporting whether more workers are registered than were returned. The
        fleet counts and leader verdict describe the whole fleet, not just the
        returned page.

        Cost is bounded by the registered fleet and the live running work,
        never by terminal job history or attempt history: the Postgres read
        answers from one ``REPEATABLE READ READ ONLY`` transaction and reads no
        terminal ``jobs`` row and no ``job_attempts`` row. ``liveness_seconds``
        is the window separating a live worker from a stale registration;
        when omitted or ``None``, it resolves from
        ``settings.admin_worker_liveness_seconds`` (falling back to ``30`` on a
        bare client constructed without settings). ``timeout`` seconds bounds
        each server-side statement. An invalid ``liveness_seconds``, ``limit``
        or ``timeout`` raises :class:`ValueError` before a connection is
        acquired. A backend with no worker registry (the in-memory test
        backend) raises :class:`NotImplementedError` rather than fabricating an
        empty fleet.
        """
        resolved_liveness = (
            liveness_seconds
            if liveness_seconds is not None
            else (
                self._settings.admin_worker_liveness_seconds if self._settings is not None else 30
            )
        )
        with self._translate_schema_errors():
            return await self._backend.list_workers(
                liveness_seconds=resolved_liveness, limit=limit, timeout=timeout
            )

    async def list(self, filter: JobFilter) -> JobPage:
        """List jobs matching *filter*, returning a :class:`JobPage`.

        ``filter.status`` accepts a single :data:`JobStatus` or a
        sequence of statuses (e.g. ``JobFilter(status=["pending",
        "running"])``).

        ``filter.unfinished`` is a meta-filter: ``unfinished=True`` selects
        *non-terminal* statuses (pending, scheduled, running, 'not yet
        finished', not 'currently executing') and ``unfinished=False`` selects
        terminal ones.  See :class:`JobFilter` for full semantics.

        ``next_cursor`` is returned for every ordering, encoded from the
        columns that ordering actually sorts by, and is ``None`` exactly on
        the last page: the backend is asked for one row past the limit, so
        a last page that happens to fill the limit is still known to be the
        last, and a caller paging until the cursor runs out never fetches an
        empty trailing page. ``filter.limit`` is capped at
        :data:`~taskq.backend._protocol.MAX_JOB_LIST_LIMIT` (``ValueError``
        above it); at the ceiling there is no room to look past the limit,
        so a full page there carries a cursor that may lead to one empty
        page.
        """
        if filter.limit > MAX_JOB_LIST_LIMIT:
            raise ValueError(
                f"limit must be <= {MAX_JOB_LIST_LIMIT}, got {filter.limit}; page with cursor "
                "for larger result sets"
            )
        if filter.limit < MAX_JOB_LIST_LIMIT:
            probe = dataclasses.replace(filter, limit=filter.limit + 1)
        else:
            probe = filter
        with self._translate_schema_errors():
            fetched = await self._backend.list_jobs(probe)
        rows = fetched[: filter.limit]
        next_cursor: str | None = None
        if rows and len(fetched) >= probe.limit:
            next_cursor = encode_job_cursor(rows[-1], filter.order_by)
        return JobPage(jobs=rows, next_cursor=next_cursor)

    async def get_job_tree(
        self,
        job_id: JobId | UUID | str,
        *,
        max_ancestor_depth: int = DEFAULT_MAX_ANCESTOR_DEPTH,
        max_depth: int = DEFAULT_MAX_DEPTH,
        max_nodes: int = DEFAULT_MAX_NODES,
    ) -> JobTreeView | None:
        """Delegate to :meth:`JobInspector.get_job_tree` over this client's backend."""
        with self._translate_schema_errors():
            return await JobInspector.from_backend(self._backend).get_job_tree(
                job_id,
                max_ancestor_depth=max_ancestor_depth,
                max_depth=max_depth,
                max_nodes=max_nodes,
            )

    async def list_children(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | UUID | None = None,
        limit: int = DEFAULT_CHILD_LIMIT,
    ) -> Page[LineageNode]:
        """Delegate to :meth:`JobInspector.list_children` over this client's backend."""
        with self._translate_schema_errors():
            return await JobInspector.from_backend(self._backend).list_children(
                job_id, cursor=cursor, limit=limit
            )

    async def list_decisions(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | None = None,
        limit: int = DEFAULT_DECISION_LIMIT,
    ) -> DecisionPage:
        """Delegate to :meth:`JobInspector.list_decisions` over this client's backend."""
        with self._translate_schema_errors():
            return await JobInspector.from_backend(self._backend).list_decisions(
                job_id, cursor=cursor, limit=limit
            )

    # ── Cancel ─────────────────────────────────────────────────────────

    async def cancel(
        self,
        job_id: JobId,
        reason: str | None = None,
    ) -> CancelResult:
        """Request cancellation of a job and return a :class:`CancelResult`.

        Reads the row first via :meth:`Backend.get`, with the hot
        ``jobs`` then ``jobs_archive`` fallback. If the job exists in
        neither retained tier, raises :class:`KeyError` (carrying
        *job_id*), matching Python's stdlib idiom for "asked for an
        entry by id; it isn't there". A typo'd id and an archive-expired
        id are indistinguishable. An archived terminal row still returns
        a :class:`CancelResult` with ``cancellation_initiated=False``.

        Then calls :meth:`Backend.write_cancel_request` and reads the
        row again to capture the new status. The ``previous_status``
        reflects the row at the first read, not atomically at
        write-time: the status can move between the two reads (a TOCTOU
        window inherent to a request-write protocol), so a handler that
        must not race the transition should re-check ``new_status``
        rather than assume ``previous_status``.

        A workflow graph node or ``__flow__`` root is refused with
        :class:`~taskq.exceptions.WorkflowCancellationRequiredError` by
        :meth:`Backend.write_cancel_request`; the message names the run to
        cancel and the verb that owns it. A job is never half-cancelled, the
        refusal lands before any write.

        Metrics: increments ``taskq.cancellation.requested`` exactly once
        per call, regardless of ``cancellation_initiated`` outcome.
        """
        from taskq.obs import record_cancel_requested

        record_cancel_requested()

        with self._translate_schema_errors():
            row = await self._backend.get(job_id)
        if row is None:
            raise KeyError(job_id)

        previous_status = row.status
        with self._translate_schema_errors():
            initiated = await self._backend.write_cancel_request(job_id, reason)
            new_row = await self._backend.get(job_id)
        if new_row is None:
            msg = (
                f"job {job_id} disappeared after write_cancel_request; "
                "the row existed a moment ago and a write was issued against it"
            )
            raise RuntimeError(msg)
        new_status = new_row.status

        result = CancelResult(
            job_id=job_id,
            previous_status=previous_status,
            new_status=new_status,
            cancellation_initiated=initiated,
        )
        logger.debug(
            "cancel_requested",
            kind="cancel_requested",
            job_id=str(job_id),
            previous_status=previous_status,
            cancellation_initiated=initiated,
        )
        return result

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None = None,
        *,
        allow_empty_filter: bool = False,
    ) -> BulkCancelResult:
        """Target every eligible job matching *filter* in bounded committed batches.

        Pending/scheduled jobs are moved straight to terminal 'cancelled'
        (no running actor to cooperate with). Running jobs get
        ``cancel_phase=1`` set (cooperative cancel), the worker's
        heartbeat-driven cancel controller observes the phase change and
        sets the in-process ``cancel_event``.

        Convergence is a bounded fixpoint (currently at most three rounds),
        not absolute: sustained concurrent re-pends can leave a residual
        after a normal return. Re-run the call when full convergence is
        required; see :meth:`taskq.backend.Backend.cancel_where` for the
        residual and re-probe contract.

        **Guardrail:** a filter with no predicates (no queue, status,
        actor, identity_key, batch_id, tags, unfinished, or created_before)
        is rejected with :class:`EmptyFilterError` unless
        ``allow_empty_filter=True`` is passed.

        Workflow graph nodes and ``__flow__`` roots never match: they are
        skipped rather than cancelled, because a run is cancelled as a run
        (via :func:`taskq.workflows.cancel_workflow_run` / ``taskq flows
        cancel``) and not by its parts. ``wf_after_terminal_effect`` leaf
        jobs, and vanilla jobs carrying a coincidental ``metadata.flow_id``,
        are ordinary matches.

        **Filter fields used:** ``queue``, ``status``, ``actor``,
        ``identity_key``, ``batch_id``, ``tags``, ``unfinished`` (or its
        deprecated alias ``active``), and ``created_before``. The ``limit``,
        ``cursor``, and ``order_by`` fields are ignored.

        Returns a :class:`BulkCancelResult` with counts and affected IDs.
        """
        from taskq.obs import record_cancel_requested

        if not allow_empty_filter and not filter.has_predicates():
            raise EmptyFilterError()

        record_cancel_requested()

        with self._translate_schema_errors():
            return await self._backend.cancel_where(filter, reason)

    # ── Dead-letter queue ───────────────────────────────────────────────

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter | None = None,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        """Page open dead letters, newest first, as a :class:`DeadLetterPage`.

        Delegates to :meth:`Backend.list_dead_letters`; *filters* defaults to
        the empty :class:`DeadLetterFilter` (every open entry — the DLQ read
        is open-set scoped, so no empty-filter guard applies). *cursor* is
        the opaque keyset token from the previous page's ``next_cursor``;
        page until it comes back ``None``. Closed episodes are history: read
        them through :meth:`get_dead_letter`.

        Raises :class:`ValueError` when *limit* is negative, or when *cursor*
        is not a token a previous page returned.
        """
        with self._translate_schema_errors():
            return await self._backend.list_dead_letters(
                DeadLetterFilter() if filters is None else filters, limit=limit, cursor=cursor
            )

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        """One dead-letter episode by id, ``None`` when no retained episode has that id.

        The id may be unknown, or its closed episode may have been pruned after
        its retention window. Delegates to :meth:`Backend.get_dead_letter`;
        unlike :meth:`list_dead_letters` this answers closed episodes too, so an
        operator can inspect what happened after a redrive or discard.
        """
        with self._translate_schema_errors():
            return await self._backend.get_dead_letter(dead_letter_id)

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> DeadLetterSummary:
        """Read a bounded summary of the open dead-letter queue.

        The cheap triage read beside :meth:`list_dead_letters`: the queue's
        open depth and the age of its oldest open episode, without paging a
        single row. ``open_count`` is exact up to *sample_cap*; past it the
        true depth is only known to be greater, so ``open_count`` reports the
        sampled floor with ``truncated`` true. Only open episodes count, and
        ``oldest_open_age_seconds`` is ``None`` when nothing is open. Cost is
        bounded by *sample_cap* through the open-episode partial index, never
        by the closed-episode history; *timeout* seconds bounds the server-side
        statement.

        An invalid ``sample_cap`` or ``timeout`` raises :class:`ValueError`
        before a connection is acquired. A schema that predates the
        dead-letter table answers ``installed=False`` (an empty summary); an
        unmigrated schema raises :class:`~taskq.exceptions.SchemaNotMigratedError`
        with the driver's error preserved as the cause.
        """
        with self._translate_schema_errors():
            return await self._backend.dead_letter_summary(sample_cap=sample_cap, timeout=timeout)

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome:
        """Redrive one open entry by cloning its source job.

        Delegates to :meth:`Backend.redrive_dead_letter`: the source row is
        never mutated, the clone starts with ``attempt = 0`` and a fresh
        ceiling, and *request_id* is the caller's idempotency token —
        replaying it against an entry already redriven by that request
        returns ``already_redriven`` with the recorded clone id. Hard
        refusals and fail-closed outcomes (``skipped_workflow_owned``,
        ``skipped_batch_member``, ``skipped_deadline_required``,
        ``skipped_singleton_active``, ``source_unavailable``, ``not_found``,
        ``not_open``) are reported on the returned :class:`RedriveOutcome`,
        never raised and never silently treated as success.

        Raises :class:`ValueError` when *max_attempts* is not an enqueuable
        attempt ceiling or *time_budget* is negative.
        """
        with self._translate_schema_errors():
            return await self._backend.redrive_dead_letter(
                dead_letter_id,
                request_id=request_id,
                actor_by=actor_by,
                max_attempts=max_attempts,
                time_budget=time_budget,
            )

    async def redrive_dead_letters(
        self,
        filters: DeadLetterFilter | None = None,
        *,
        limit: int = 100,
        batch_size: int = 100,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
        dry_run: bool = False,
    ) -> RedriveBatchResult:
        """Redrive up to *limit* open entries matching *filters*.

        Delegates to :meth:`Backend.redrive_dead_letters`; *filters* defaults
        to the empty :class:`DeadLetterFilter` (every open entry). The work
        runs as bounded committed batches of *batch_size*, so a mid-operation
        failure leaves earlier batches committed and raises without an
        aggregate result. A completed call gives every examined entry one
        :class:`RedriveOutcome`. Refused entries stay open and can be selected
        again newest-first; resolve or exclude them before a re-run to reach
        older entries.

        *request_id* is audit provenance recorded on the entries this call
        redrives, not a bulk replay token: one id cannot say which entries an
        earlier filtered run already covered, and a re-run needs none because
        redriven entries have left the open set.

        Raises :class:`ValueError` on a non-positive *limit* or *batch_size*,
        an unenqueuable *max_attempts*, or a negative *time_budget*.
        """
        with self._translate_schema_errors():
            return await self._backend.redrive_dead_letters(
                DeadLetterFilter() if filters is None else filters,
                limit=limit,
                batch_size=batch_size,
                request_id=request_id,
                actor_by=actor_by,
                max_attempts=max_attempts,
                time_budget=time_budget,
                dry_run=dry_run,
            )

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = 100,
        batch_size: int = 100,
        dry_run: bool = False,
    ) -> DiscardBatchResult:
        """Close open entries as discarded, without redriving them.

        Delegates to :meth:`Backend.discard_dead_letters`; *target* is either
        a :class:`DeadLetterFilter` (bulk discard) or an explicit id list,
        and *reason* is operator text recorded on every closed entry.
        ``dry_run`` returns the ids that would be discarded without writing.

        Raises :class:`ValueError` on a non-positive *limit* or *batch_size*.
        """
        with self._translate_schema_errors():
            return await self._backend.discard_dead_letters(
                target,
                reason=reason,
                actor_by=actor_by,
                limit=limit,
                batch_size=batch_size,
                dry_run=dry_run,
            )

    # ── Schedule crud ────────────────────────────────────────────────────

    def _server_clock_pool(self) -> "asyncpg.Pool | None":
        """The pool a server-clock read runs on, or ``None`` when this
        backend is not pool-backed (in-memory tests).

        The :class:`Backend` protocol deliberately does not expose pools
        (they live on ``BackendDeps``); ``PostgresBackend`` carries them
        as private accessors delegating to its deps, so probe the public
        ``BackendDeps`` shape first and the Postgres accessor second.
        """
        for attr in ("worker_pool", "_worker_pool"):
            pool = getattr(self._backend, attr, None)
            if pool is not None:
                # Why: cast, duck-typed probe; only an asyncpg-shaped pool reaches this line in practice.
                return cast("asyncpg.Pool", pool)
        return None

    def _backend_clock(self) -> Clock | None:
        """Return the backend's own :class:`Clock` when it exposes one.

        Pool-less backends (``InMemoryBackend``) own a single clock domain
        shared across schedule creation, convergence, and updates — the
        in-memory counterpart of PostgreSQL's server clock.
        """
        for attr in ("clock", "_clock"):
            candidate = getattr(self._backend, attr, None)
            if isinstance(candidate, Clock):
                return candidate
        return None

    def _schedule_seed_acquire_timeout(self) -> float:
        """The connect budget that bounds the seed checkout's pool acquire.

        ``self._settings`` carries ``pg_connect_timeout`` on every client
        TaskQ opens (``TaskQ.open`` passes the loaded settings through).
        The check is a predicate with a fallback rather than the raising
        :func:`validate_acquire_timeout` discipline for caller-supplied
        arguments: a client built with no settings, or handed one that
        does not expose a positive finite number here, falls back to
        :data:`DEFAULT_PG_CONNECT_TIMEOUT`, read at call time so the
        module constant stays a timeout-shrink test seam (the
        ``CLOSE_TIMEOUT_SECS`` convention).
        """
        candidate: object = None
        if self._settings is not None:
            candidate = getattr(self._settings, "pg_connect_timeout", None)
        if (
            isinstance(candidate, (int, float))
            and not isinstance(candidate, bool)
            and math.isfinite(candidate)
            and candidate > 0
        ):
            return candidate
        return DEFAULT_PG_CONNECT_TIMEOUT

    async def _schedule_seed_now(self) -> datetime:
        """Read the clock that arbitrates a schedule's due-check, for
        seeding ``next_fire_at``.

        The cron loop's due-check is server-side
        (``next_fire_at <= clock_timestamp()``) and its normal-path
        recompute re-anchors on the STORED fire time, only a miss
        beyond ``cron_catch_up_window`` re-anchors on the server clock,
        so the seed fixes the fire chain's phase for the schedule's
        life. Pool-backed (Postgres) clients therefore read the server
        clock first: one row, ``SELECT clock_timestamp()``, mirroring
        the worker bootstrap's schedule seeding. Pool-less clients
        (in-memory tests) read the backend's own injected ``Clock`` so
        create, converge, and update all share one backend-owned clock
        domain (falling back to the client's ``Clock`` only if a custom
        backend exposes none).

        The checkout carries two separate bounds. The pool acquire is
        bounded at the operator's connect budget
        (:meth:`_schedule_seed_acquire_timeout`) as a single total cap:
        asyncpg's ``Pool._acquire(timeout)`` wraps the queue wait,
        ``connect()`` (DNS, TCP, TLS, PostgreSQL startup), and the pool's
        ``init`` hook in one deadline, so a cold connect that
        legitimately outlasts a short read budget completes instead of
        being misread as a wedged pool, while a genuinely exhausted or
        wedged pool blocks this low-frequency control-plane call for at
        most the connect budget (asyncpg offers no race-free way to
        bound queue wait and connect separately). The read itself is
        bounded by :data:`_SCHEDULE_SEED_QUERY_TIMEOUT`: a live
        connection hanging on the one-row SELECT fails fast no matter
        how far the operator raised the connect budget. Every exit path
        releases through :func:`_bounded_checkout`: for a raw asyncpg
        pool that is a bounded reset that never raises over the real
        outcome, while a context-manager-only pool adapter owns its own
        release. Each local deadline expiry surfaces a clear
        :class:`TimeoutError` naming its own budget, and a driver or
        pool ``TimeoutError`` raised before the local deadline expired
        is labelled as such rather than attributed to that budget;
        falling back to the client clock here is deliberately not an
        option, because a skewed seed would phase-shift the fire chain
        for the schedule's life.
        """
        pool = self._server_clock_pool()
        if pool is None:
            backend_clock = self._backend_clock()
            if backend_clock is not None:
                return backend_clock.now()
            return self._clock.now()

        acquire_timeout = self._schedule_seed_acquire_timeout()
        query_timeout = _SCHEDULE_SEED_QUERY_TIMEOUT
        acquired = False
        query_completed = False
        acquire_deadline = asyncio.timeout(acquire_timeout)
        query_deadline: asyncio.Timeout | None = None
        try:
            async with (
                acquire_deadline,
                _bounded_checkout(
                    pool, "schedule_seed_clock", acquire_timeout=acquire_timeout
                ) as conn,
            ):
                # The local acquire deadline has done its job; disable it
                # so the post-acquire read is governed by the query bound.
                acquire_deadline.reschedule(None)
                acquired = True
                query_deadline = asyncio.timeout(query_timeout)
                async with query_deadline:
                    # Why: annotated assignment; clock_timestamp() is non-null in Postgres.
                    seed_now: datetime = await conn.fetchval("SELECT clock_timestamp()")
                query_completed = True
            return seed_now
        except TimeoutError as exc:
            if acquired:
                if query_deadline is not None and query_deadline.expired():
                    raise TimeoutError(
                        f"schedule seed clock read timed out after "  # noqa: S608  # Why: operator error message quoting the fixed statement; the only interpolation is the numeric query budget, never caller input.
                        f"{query_timeout}s executing SELECT clock_timestamp() "
                        "on the acquired connection. Refusing to seed next_fire_at "
                        "from the client clock, that would mix clock domains "
                        "against the server-side due-check."
                    ) from exc
                if query_completed:
                    raise TimeoutError(
                        "schedule seed clock read timed out after SELECT "
                        "clock_timestamp() completed while releasing the pool "
                        "connection: the context-manager adapter's release raised "
                        "TimeoutError. Refusing to seed next_fire_at from the "
                        "client clock, that would mix clock domains against the "
                        "server-side due-check."
                    ) from exc
                raise TimeoutError(
                    "schedule seed clock read timed out executing SELECT "  # noqa: S608  # Why: operator error message quoting the fixed statement; the only interpolation is the numeric query budget, never caller input.
                    f"clock_timestamp() on the acquired connection before the local "
                    f"{query_timeout}s query budget expired: the driver or pool "
                    "raised TimeoutError (for example a shorter command timeout). "
                    "Refusing to seed next_fire_at from the client clock, that "
                    "would mix clock domains against the server-side due-check."
                ) from exc
            if acquire_deadline.expired():
                raise TimeoutError(
                    f"schedule seed clock read timed out after {acquire_timeout}s "
                    "waiting for a pool connection: the pool is exhausted, wedged, "
                    "or unable to open a new connection within the connect budget. "
                    "Refusing to seed next_fire_at from the client clock, that "
                    "would mix clock domains against the server-side due-check."
                ) from exc
            raise TimeoutError(
                "schedule seed clock read timed out waiting for a pool connection "
                f"before the local {acquire_timeout}s connect budget expired: the "
                "driver or pool raised TimeoutError (for example a shorter connect "
                "timeout). Refusing to seed next_fire_at from the client clock, "
                "that would mix clock domains against the server-side due-check."
            ) from exc

    async def _prepare_schedule_create_args(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str,
        dst_strategy: DstStrategy,
        overlap: CronOverlap,
        payload_factory: str | PayloadFactoryCallable | None,
        static_payload: BaseModel | dict[str, object] | None,
        name: str,
        identity_key: IdentityKey | None,
        enabled: bool,
        owner: CronScheduleOwner,
    ) -> ScheduleCreateArgs:
        """Validate schedule definition inputs before reading the seed clock and build args."""
        from taskq.cron import compute_next_fire_after

        validate_schedule_definition_fields(
            cron_expr=cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            owner=owner,
        )
        if payload_factory is not None and static_payload is not None:
            raise ValueError(
                "payload_factory and static_payload are mutually exclusive; "
                "provide one or the other, not both"
            )
        actor_name = _resolve_actor_name(actor)
        factory_path = _resolve_payload_factory_path(payload_factory)

        check_no_nul_str(actor_name, what="actor")
        check_no_nul_str(name, what="name")
        if identity_key is not None:
            check_no_nul_str(identity_key, what="identity_key")

        serialized_payload = _serialize_static_payload(static_payload, actor=actor)
        metadata: dict[str, object] = {}
        if serialized_payload is not None:
            metadata["static_payload"] = serialized_payload

        now = await self._schedule_seed_now()
        next_fire = compute_next_fire_after(cron_expr, timezone, now, dst_strategy=dst_strategy)[0]

        return ScheduleCreateArgs(
            actor=actor_name,
            cron_expr=cron_expr,
            timezone=timezone,
            next_fire_at=next_fire,
            dst_strategy=dst_strategy,
            overlap=overlap,
            payload_factory=factory_path,
            enabled=enabled,
            owner=owner,
            name=name,
            identity_key=identity_key,
            metadata=metadata,
        )

    @overload
    async def create_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: P | dict[str, object],
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> "ScheduleHandle": ...

    @overload
    async def create_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | Callable[[], P | Awaitable[P]],
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> "ScheduleHandle": ...

    @overload
    async def create_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> "ScheduleHandle": ...

    @overload
    async def create_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | None = None,
        static_payload: dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> "ScheduleHandle": ...

    @overload
    async def create_schedule(
        self,
        actor: str,
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> "ScheduleHandle": ...

    async def create_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> "ScheduleHandle":
        """Create a cron schedule.  Raises :class:`ValueError` if both
        *payload_factory* and *static_payload* are provided, or if
        *cron_expr*, *timezone*, *dst_strategy*, *overlap*, or *owner* is
        invalid.

        *actor* is an :class:`~taskq.actor.ActorRef` symbol or a registered
        actor name. With a typed ref, *static_payload* takes that actor's
        payload model (a raw ``dict`` is still accepted) and a
        *payload_factory* callable must return the model or an awaitable of
        it. A payload that does not validate against the actor's model
        raises :class:`~taskq.exceptions.PayloadValidationError` before the
        backend is touched; a valid model is stored in JSON mode, so
        ``Decimal``, enum, and custom serialiser output matches
        :meth:`enqueue`'s.

        *payload_factory* may also be a module-level callable, stored as
        the dotted path the worker imports. A lambda, closure, bound
        method, or callable instance cannot be imported by name and raises
        :class:`ValueError`.

        *owner* declares who owns the schedule's enable/disable lifecycle.
        ``"operator"`` (the default here: a client-created schedule is an
        operator act) records operator ownership from birth, so a schedule
        created disabled carries ``disabled_by='operator'`` and no worker
        boot ever reverts it; ``"code"`` matches a ``@cron`` declaration,
        whose stale auto-disable a boot reverts (see
        :class:`CronScheduleSpec`).

        The ``(actor, name)`` UNIQUE constraint means each ``(actor, name)``
        pair may have at most one schedule; a second ``create_schedule`` for
        the same pair raises ``asyncpg.UniqueViolationError`` (PG) or
        :class:`ValueError` (in-memory).  Pass distinct *name* values to run
        several cron schedules per actor (e.g. a per-property sync).

        When *identity_key* is set, the cron loop propagates it to cron-fired
        jobs so they dedup against on-demand jobs for the same business key.

        Does not validate actor existence at creation time, any string
        actor name is accepted (validation is deferred to fire time).

        The first ``next_fire_at`` is seeded from the clock that
        arbitrates its due-check: on a Postgres-backed client the PG
        server clock is read first (one-row ``SELECT clock_timestamp()``
        via the backend's pool, mirroring the worker bootstrap), so
        app↔DB clock skew cannot shift the fire chain; on a pool-less
        (in-memory) client the seed comes from the client's injected
        Clock. This matters permanently: the cron loop's normal path
        recomputes every subsequent fire from the STORED fire time
        (only a miss beyond ``cron_catch_up_window`` re-anchors on the
        server clock), so the seed, not any per-tick correction ,
        fixes the chain's phase for the schedule's life.

        Args:
            dst_strategy: How to handle DST gaps and overlaps.
                ``skip`` (default) advances past gaps, uses the first
                occurrence in overlaps. ``firstof`` explicitly selects
                the earlier wall-clock time in overlaps. ``allof`` fires at
                both occurrences in overlaps.
            overlap: Whether a due fire is suppressed while a job from the
                same schedule is active. ``allow`` (default) enqueues every
                due fire; ``skip`` suppresses the fire while a job stamped
                with this schedule's id is ``pending``, ``scheduled``, or
                ``running``, advancing ``next_fire_at`` without a strike.
        """
        return await self._create_schedule(
            actor,
            cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            payload_factory=payload_factory,
            static_payload=static_payload,
            name=name,
            identity_key=identity_key,
            enabled=enabled,
            owner=owner,
        )

    async def _create_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str,
        dst_strategy: DstStrategy,
        overlap: CronOverlap,
        payload_factory: str | PayloadFactoryCallable | None,
        static_payload: BaseModel | dict[str, object] | None,
        name: str,
        identity_key: IdentityKey | None,
        enabled: bool,
        owner: CronScheduleOwner,
    ) -> "ScheduleHandle":
        """Create a schedule from already-widened arguments.

        The overloads narrow a caller's payload to its actor model; this
        unoverloaded body is what they and ``TaskQ`` forward to, so the
        delegation never has to satisfy an overload set from a union.
        """
        from taskq.cron import ScheduleHandle

        args = await self._prepare_schedule_create_args(
            actor,
            cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            payload_factory=payload_factory,
            static_payload=static_payload,
            name=name,
            identity_key=identity_key,
            enabled=enabled,
            owner=owner,
        )
        record = await self._backend.create_schedule(args)
        return ScheduleHandle(
            schedule_id=record.id,
            actor=record.actor,
            cron_expr=record.cron_expr,
            timezone=record.timezone,
            dst_strategy=record.dst_strategy,
            overlap=record.overlap,
            enabled=record.enabled,
            next_fire_at=record.next_fire_at,
            name=record.name,
            identity_key=record.identity_key,
            _backend=self._backend,
        )

    @overload
    async def converge_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: P | dict[str, object],
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult: ...

    @overload
    async def converge_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | Callable[[], P | Awaitable[P]],
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult: ...

    @overload
    async def converge_schedule[P: BaseModel, R: BaseModel | None](
        self,
        actor: ActorRef[P, R],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: None = None,
        static_payload: None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult: ...

    @overload
    async def converge_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | None = None,
        static_payload: dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult: ...

    @overload
    async def converge_schedule(
        self,
        actor: str,
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult: ...

    async def converge_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str = "UTC",
        dst_strategy: DstStrategy = "skip",
        overlap: CronOverlap = "allow",
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        name: str = "",
        identity_key: IdentityKey | None = None,
        enabled: bool = True,
        owner: CronScheduleOwner = "operator",
    ) -> ScheduleConvergenceResult:
        """Atomically insert or converge a cron schedule definition by ``(actor, name)``.

        Strictly definition-only on conflict: updates ``cron_expr``,
        ``timezone``, ``dst_strategy``, ``overlap``, ``payload_factory``,
        ``identity_key``, and ``metadata["static_payload"]`` while preserving
        ``enabled``, ``disabled_by``, failure counters, and unrelated metadata
        keys. Recomputes ``next_fire_at`` only when ``cron_expr``,
        ``timezone``, or ``dst_strategy`` actually changed; changing
        ``overlap`` never recomputes timing.

        Actor, payload, and factory ergonomics are :meth:`create_schedule`'s:
        a typed ``ActorRef`` is stored as its name, its payload model is
        validated and stored in JSON mode, and a callable factory is
        resolved to its dotted path.

        Insert-time disabled provenance (when creating a brand-new row with
        ``enabled=False``):

        * ``owner="operator"`` (default): inserts ``disabled_by='operator'``
          (a durable operator pause that worker boot never reverts).
        * ``owner="code"`` (or ``CronScheduleSpec(enabled=False)``): inserts
          ``enabled=False, disabled_by=None`` (an unowned disabled row).
          Flipping a later declaration to ``enabled=True`` does NOT
          auto-enable it because convergence preserves ``enabled`` and
          auto-disable recovery targets only ``disabled_by='auto'`` (or
          legacy failure-fingerprinted rows); enable it explicitly with
          :meth:`update_schedule` (``enabled=True``).
        """
        return await self._converge_schedule(
            actor,
            cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            payload_factory=payload_factory,
            static_payload=static_payload,
            name=name,
            identity_key=identity_key,
            enabled=enabled,
            owner=owner,
        )

    async def _converge_schedule(
        self,
        actor: str | ActorRef[Any, Any],
        cron_expr: str,
        *,
        timezone: str,
        dst_strategy: DstStrategy,
        overlap: CronOverlap,
        payload_factory: str | PayloadFactoryCallable | None,
        static_payload: BaseModel | dict[str, object] | None,
        name: str,
        identity_key: IdentityKey | None,
        enabled: bool,
        owner: CronScheduleOwner,
    ) -> ScheduleConvergenceResult:
        """Converge from already-widened arguments; see :meth:`_create_schedule`."""
        args = await self._prepare_schedule_create_args(
            actor,
            cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            payload_factory=payload_factory,
            static_payload=static_payload,
            name=name,
            identity_key=identity_key,
            enabled=enabled,
            owner=owner,
        )
        return await self._backend.converge_schedule(args)

    async def list_schedules(
        self,
        *,
        actor: str | ActorRef[Any, Any] | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> "builtins.list[ScheduleRecord]":
        """List cron schedules in deterministic ``id ASC`` keyset order.

        Filters compose with literal ``AND``: *actor* matches the actor name
        exactly (an :class:`~taskq.actor.ActorRef` is stored as its name, and
        ``""`` is a legal actor), *enabled* matches the stored flag, and
        *disabled_by* (a :data:`~taskq.ScheduleDisabledBy`) matches the
        provenance (``"auto"`` or ``"operator"``); ``None`` leaves that filter
        unfiltered rather than selecting ``IS NULL`` rows.

        *limit* caps the page (``1..10_000``); ``None`` preserves the unbounded
        read. *cursor* is an exclusive ``id > cursor`` keyset bound given as a
        :class:`~uuid.UUID` or canonical lowercase hyphenated UUID string.
        Callers advance with ``cursor=page[-1].id`` and stop on a short page
        (``len(page) < limit``); an exact multiple costs one trailing empty
        probe, and a cursor-only call returns the unbounded suffix.

        Arguments are validated eagerly before any storage is touched:
        wrong-typed *actor*, *enabled*, *disabled_by*, or *cursor* raise
        :class:`TypeError`; a NUL in *actor*, an unknown *disabled_by*, an
        invalid *limit* (``bool``, non-``int``, below ``1``, or above
        ``10_000``), or a malformed or non-canonical *cursor*
        (``InvalidQueryError``) raise :class:`ValueError`.
        """
        actor_name = None if actor is None else _resolve_actor_name(actor)
        validated = validate_schedule_list_args(
            actor=actor_name,
            enabled=enabled,
            disabled_by=disabled_by,
            limit=limit,
            cursor=cursor,
        )
        with self._translate_schema_errors():
            return await self._backend.list_schedules(
                actor=validated.actor,
                enabled=validated.enabled,
                disabled_by=validated.disabled_by,
                limit=validated.limit,
                cursor=validated.cursor,
            )

    async def get_schedule_by_name[P: BaseModel, R: BaseModel | None](
        self,
        actor: str | ActorRef[P, R],
        name: str = "",
    ) -> "ScheduleRecord | None":
        """Read the schedule keyed by ``(actor, name)``, ``None`` when absent.

        One indexed read of the ``(actor, name)`` unique key, instead of
        listing an actor's schedules and filtering them in the caller.
        ``name=""`` is the canonical default schedule name, not a wildcard.
        Raises :class:`TypeError` for a non-string actor or name and
        :class:`ValueError` for a blank actor or a whitespace-only or
        NUL-containing name, before any storage is touched.
        """
        actor_name = _resolve_actor_name(actor)
        actor_name, schedule_name = validate_schedule_key(actor_name, name)
        return await self._backend.get_schedule_by_name(actor_name, schedule_name)

    async def update_schedule(
        self,
        schedule_id: UUID,
        *,
        cron_expr: str | None = None,
        timezone: str | None = None,
        dst_strategy: DstStrategy | None = None,
        overlap: CronOverlap | None = None,
        enabled: bool | None = None,
        payload_factory: str | PayloadFactoryCallable | None = None,
        static_payload: BaseModel | dict[str, object] | None = None,
        clear_payload_factory: bool = False,
    ) -> "ScheduleRecord":
        """Update a cron schedule. Setting ``enabled=True`` clears
        ``last_fire_error``, resets ``consecutive_failures`` to 0, and clears
        ``disabled_by``.

        ``overlap=None`` leaves the stored suppression mode unchanged.

        Raises :class:`ValueError` if both *payload_factory* and
        *static_payload* are provided, if a callable *payload_factory* is not
        a module-level function the worker can import by name, or if
        *cron_expr*, *timezone*, *dst_strategy*, or *overlap* is invalid.

        *payload_factory* accepts a dotted path or a module-level callable,
        stored as the resolved dotted path. *static_payload* accepts a
        ``BaseModel`` (stored in JSON mode, so ``Decimal``, enum, and custom
        serialiser output matches :meth:`enqueue`'s) or a plain dict (stored
        unchanged). This method is keyed by schedule id, so there is no actor
        model to validate the payload against.

        To explicitly clear ``payload_factory`` (set the column to NULL),
        pass ``clear_payload_factory=True``; ``None`` for ``payload_factory``
        means "don't change this field." Passing *static_payload* replaces the
        stored ``metadata`` map, whereas :meth:`converge_schedule` merges only
        ``metadata['static_payload']`` and preserves unrelated metadata keys.

        When any of *cron_expr*, *timezone*, or *dst_strategy* is provided,
        the backend locks the schedule row atomically and recomputes
        ``next_fire_at`` from its authoritative clock (PG ``clock_timestamp()``
        or the in-memory ``Clock``) only when the effective
        ``(cron_expr, timezone, dst_strategy)`` tuple actually changed. An
        *overlap*-only update never recomputes ``next_fire_at``.
        """
        if payload_factory is not None and static_payload is not None:
            raise ValueError(
                "payload_factory and static_payload are mutually exclusive; "
                "provide one or the other, not both"
            )

        metadata: dict[str, object] | None = None
        if static_payload is not None:
            serialized_payload = _serialize_static_payload(static_payload)
            if serialized_payload is not None:
                metadata = {"static_payload": serialized_payload}

        args = ScheduleUpdateArgs(
            cron_expr=cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            next_fire_at=None,
            enabled=enabled,
            payload_factory=_resolve_payload_factory_path(payload_factory),
            clear_payload_factory=clear_payload_factory,
            metadata=metadata,
        )
        return await self._backend.update_schedule(schedule_id, args)

    async def delete_schedule(self, schedule_id: UUID) -> None:
        """Delete a cron schedule by ID.  Idempotent, no error if missing."""
        await self._backend.delete_schedule(schedule_id)

    async def delete_schedule_by_name[P: BaseModel, R: BaseModel | None](
        self,
        actor: str | ActorRef[P, R],
        name: str = "",
    ) -> bool:
        """Delete the schedule keyed by ``(actor, name)`` in one round trip.

        Returns ``True`` when a row was deleted and ``False`` when none
        existed, so a repeated call reports the second as a no-op rather than
        raising. Raises :class:`TypeError` for a non-string actor or name and
        :class:`ValueError` for a blank actor or a whitespace-only or
        NUL-containing name, before any storage is touched.
        """
        actor_name = _resolve_actor_name(actor)
        actor_name, schedule_name = validate_schedule_key(actor_name, name)
        return await self._backend.delete_schedule_by_name(actor_name, schedule_name)

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Disable all currently-enabled schedules for *actors* with ``disabled_by='auto'``.

        Clears ``consecutive_failures=0`` and ``last_fire_error=None`` on every
        flipped row so bulk lane teardowns stay cleanly distinguishable from
        failure-count auto-disables. Preserves schedules already disabled (including ``disabled_by='operator'``).
        Writing ``'auto'`` is intentional for feature-flagged or disabled
        integration lanes: when the lane is later re-enabled and deployed with
        a code-owned declaration (``owner="code", enabled=True``), worker
        startup (``_register_cron_schedules``) and leader takeover
        (``revert_stale_auto_disables``) automatically recover it;
        dynamic/undeclared schedules recover via
        :meth:`recover_auto_disabled_schedules`.

        Important: because worker boot and leader takeover recover
        ``disabled_by='auto'`` rows matching a live
        ``owner="code", enabled=True`` declaration, this method is NOT a
        durable incident pause for a still-declared live lane. For a durable
        operator pause that survives worker restarts and leader takeovers, call
        ``update_schedule(schedule_id, enabled=False)`` (which stamps
        ``disabled_by='operator'``).

        Drains in bounded per-batch transactions of at most *batch_size* rows
        in one forward-only keyset pass over ``id`` (rows inserted or
        re-enabled concurrently behind the cursor are handled by a rerun);
        on mid-drain failure or cancellation, earlier batches remain committed
        and re-running converges idempotently. Raises :class:`ValueError` if
        *batch_size* is not a positive integer (``>= 1``, rejecting ``bool``)
        or if any actor name contains a NUL byte, and :class:`TypeError` if
        *actors* is a bare ``str``/``bytes`` or contains non-string entries.
        Returns the count of schedules flipped from enabled to disabled.
        """
        return await self._backend.disable_schedules_for_actors(actors, batch_size=batch_size)

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Re-enable schedules for *actors* (optionally scoped by *names*) with ``disabled_by='auto'``.

        Symmetric recovery counterpart to :meth:`disable_schedules_for_actors`
        for dynamic/undeclared schedules (and cron failure-count auto-disables);
        code-declared lanes with ``owner="code", enabled=True`` also recover
        automatically at worker startup (``_register_cron_schedules``) and
        leader takeover (``revert_stale_auto_disables``).

        Preserves ``next_fire_at``, ``disabled_by='operator'``, and
        ``disabled_by IS NULL`` rows. Because ``next_fire_at`` is preserved,
        schedules whose stored ``next_fire_at`` falls inside
        ``cron_catch_up_window`` will fire on the next cron tick, while older
        misses skip forward past the window. Drains in bounded per-batch
        transactions of at most *batch_size* rows in one forward-only keyset
        pass over ``id`` (rows concurrently newly eligible behind the cursor
        are handled by a rerun); on mid-drain failure or
        cancellation, earlier batches remain committed and re-running converges
        idempotently. Raises :class:`ValueError` if *batch_size* is not a
        positive integer (``>= 1``, rejecting ``bool``) or if any actor/name
        contains a NUL byte, and :class:`TypeError` if *actors* or *names* is a
        bare ``str``/``bytes`` or contains non-string entries. Returns the
        exact count of schedules re-enabled.
        """
        return await self._backend.recover_auto_disabled_schedules(
            actors, names=names, batch_size=batch_size
        )

    async def prune_orphan_schedules(
        self,
        specs: Collection[CronScheduleSpec | tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Delete stored cron schedules outside the *specs* keep-set, scoped by actor.

        The explicit post-rollout operation for deployments whose code declares
        its cron schedules. A renamed or removed ``(actor, name)`` declaration
        leaves its row behind, and deleting it at worker boot would race a
        rolling deploy (an old pod restarting would delete a schedule the new
        release just added), so call this after the rollout completes.

        *specs* is the caller's complete current keep-set, not a delta: each
        entry is a :class:`~taskq.cron.CronScheduleSpec` or an ``(actor, name)``
        tuple. Only ``(actor, name)`` is consumed from each
        :class:`~taskq.cron.CronScheduleSpec`; definition convergence is
        separate and occurs at worker boot for ``definition_owner="code"``.

        Keep-set membership ``(actor, name)`` is authoritative for
        *owned_actors*: any stored schedule on an actor in *owned_actors*
        whose ``(actor, name)`` is not in *specs* (including ad-hoc
        operator-created rows on that actor) is deleted, and every stored
        schedule on *removed_actors* is deleted. Rows of actors outside both
        collections are never candidates. To protect ad-hoc operator-created
        rows on an actor, either omit that actor from *owned_actors* or
        include their ``(actor, name)`` pairs in *specs*.

        Deletion is drained in bounded per-batch transactions of at most
        *batch_size* rows, so a mid-drain failure leaves earlier batches
        durably committed and re-running converges idempotently. Returns the
        exact count of deleted rows; the ``cron-orphan-schedules-pruned`` info
        event records the count and the scoped actors. Raises
        :class:`ValueError` for an overlapping scope, a blank actor name, a
        whitespace-only schedule name, a non-positive or ``bool`` *batch_size*,
        an owned actor with no declared pair, or a removed actor that is still
        declared; and :class:`TypeError` for a non-``str`` name, an invalid
        spec entry, or a bare string collection.
        """
        declared = _declared_schedule_pairs(specs)
        scope = normalize_orphan_schedule_prune_scope(
            declared,
            owned_actors=owned_actors,
            removed_actors=removed_actors,
            batch_size=batch_size,
        )
        deleted = await self._backend.prune_orphan_schedules(
            scope.declared,
            owned_actors=scope.owned_actors,
            removed_actors=scope.removed_actors,
            batch_size=scope.batch_size,
        )
        logger.info(
            "cron-orphan-schedules-pruned",
            deleted_count=deleted,
            owned_actors=list(scope.owned_actors),
            removed_actors=list(scope.removed_actors),
        )
        return deleted

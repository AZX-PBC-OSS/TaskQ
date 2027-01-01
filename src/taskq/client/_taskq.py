"""Top-level entry point for non-worker applications.

Provides :class:`TaskQ`, a Postgres-backed client that manages its own
connection pool and exposes job operations (enqueue, get, list, cancel)
directly.

Two lifecycle patterns are supported:

**Async context manager** (scripts, tests)::

    async with TaskQ(dsn="postgresql://user:pw@host/db") as tq:
        handle = await tq.enqueue(my_actor, MyPayload(...))
        result = await handle.wait()

**Explicit open/close** (FastAPI lifespan, long-lived processes)::

    # TASKQ_PG_DSN (or a role-specific DSN) is explicitly configured.
    settings = TaskQSettings.load()
    tq = TaskQ(settings=settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await tq.open()
        yield
        await tq.close()

    @app.post("/tasks")
    async def create_task(payload: MyPayload):
        handle = await tq.enqueue(my_actor, payload)
        return {"job_id": str(handle.job_id)}

Passing an existing pool (e.g. shared with the rest of the application)::

    async with TaskQ(pool=app.state.pool) as tq:
        await tq.cancel(job_id)

Embedding in a host that must not configure itself through process-global
environment variables: pass the settings object (or a mapping of client
field names) to ``settings=``; see :class:`TaskQ` below.
"""

import asyncio
import builtins  # Why: the ``list()`` method below would otherwise shadow the builtin in Python 3.14 annotation scope.
import contextlib
import copy
import math
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any, Final, Literal, overload
from uuid import UUID

import structlog
from pydantic import BaseModel, ConfigDict, TypeAdapter

if TYPE_CHECKING:
    import asyncpg
    import redis.asyncio as redis_async

    from taskq._redis_client import RedisProtocol
    from taskq.auth import PgCredentialProvider, RedisCredentialProvider, ReloadSchedule
    from taskq.backend._protocol import ConnLike
    from taskq.connections import ConnFactory, PoolFactory, RedisFactory
    from taskq.settings import TaskQSettings

from taskq._close import (
    CLOSE_TIMEOUT_SECS,
    close_conn_bounded,
    close_pool_bounded,
    close_provider_bounded,
    close_redis_bounded,
    worst_case_client_close_timeout,
)
from taskq._decisions import DecisionPage, Page
from taskq._forkguard import guarded_connection_class, install_fork_guard
from taskq._json_response import orjson_response_class
from taskq._reaper import reap_cancelled_child
from taskq._redis_client import validate_redis_protocol
from taskq.actor import ActorRef
from taskq.backend._pg_capabilities import (
    PgCapabilities,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.backend._protocol import (
    Backend,
    BatchFilter,
    BatchLookup,
    BatchRow,
    CronOverlap,
    CronScheduleOwner,
    DstStrategy,
    EventRow,
    IdempotencyKey,
    IdentityKey,
    JobFilter,
    JobId,
    JobPage,
    JobRow,
    JobStatus,
    QueueName,
    ScheduleConvergenceResult,
    ScheduleDisabledBy,
    ScheduleRecord,
)
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.batch import BatchHandle, BatchSummary, EnqueueItem
from taskq.batch_policy import BatchFailurePolicy
from taskq.client._actors import ActorsClient
from taskq.client._event_cursor import (
    RetentionGapGate,
    maybe_probe_visibility_risk,
)
from taskq.client._handle import JobHandle
from taskq.client._jobs import JobsClient
from taskq.client._redis_health import ping_redis_bounded
from taskq.client._transport import progress_event_stream
from taskq.connections import (
    DEFAULT_PG_CONNECT_TIMEOUT,
    PoolLifecycleKwargs,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage] # Why: the one implementation of the bounded pool checkout (release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises); a local copy would drift from the discipline it documents.
    bounded_lock_budget_ms,
    direct_tls_kwargs,
    keepalive_conn,
    lock_budget_command_timeout_secs,
    lock_budget_pairs,
    pool_connection_init,
    pool_lifecycle_kwargs,
    pool_size_kwargs,
    resolve_pool_min_size,
    statement_cache_kwargs,
)
from taskq.constants import (
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_CLAIM_LEASE,
    DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
    DEFAULT_EVENT_POLL_LIMIT,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    MAX_RESULT_BYTES,
    RECLAIM_EVENT_VISIBILITY_DELAY,
    progress_channel,
    wake_channel,
)
from taskq.cron import CronScheduleSpec, PayloadFactoryCallable, ScheduleHandle
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.exceptions import ClientNotOpenError
from taskq.inspection import (
    DEFAULT_CHILD_LIMIT,
    DEFAULT_DECISION_LIMIT,
    DEFAULT_MAX_ANCESTOR_DEPTH,
    DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_NODES,
    JobTreeView,
    LineageNode,
)
from taskq.obs import safe_exception_message
from taskq.progress._events import ProgressEvent
from taskq.types import (
    BackpressureSnapshot,
    BulkCancelResult,
    CancelResult,
    QueueSummary,
    WorkerFleetSummary,
)

__all__ = ["ActorsClient", "EventRow", "JobEvent", "TaskQ", "orjson_response_class"]

logger = structlog.get_logger("taskq.client._taskq")

_RELOAD_FACTORY_TIMEOUT_SECS: Final[float] = 30.0
"""Bounds every pool/Redis factory call TaskQ itself makes, ``open()``'s
first build (the AAD first token fetch lives inside the factory) and
:meth:`TaskQ.reload_credentials`'s rotation. Mirrors
``WorkerSettings.reload_factory_timeout``'s default (30.0): the SAME
bound the worker applies to every factory call it makes (bootstrap,
reload, notify reconnect, worker/deps.py), not a second mechanism.
Client processes arm no watchdogs, so an unbounded factory call is a
silent process wedge; a hung token endpoint fails the open (or the
reload, leaving the live resources serving) loudly instead. Module-level so
tests shrink it as a seam (the ``CLOSE_TIMEOUT_SECS`` convention)."""

_PG_STREAM_POLL_INTERVAL_S: Final[float] = 0.5
"""Poll cadence of :meth:`TaskQ.stream` on Postgres alone - the transport's
observation latency, since nothing announces a job's progress or terminal
write over NOTIFY (see ``_stream_pg``). ``poll_timeout`` lowers it, never
raises it: a client that asked for a 30 s safety net on Redis must not get
a 30 s blind spot on Postgres. The transport floors it at
``taskq.client._transport.POLL_INTERVAL_FLOOR_SECS`` and jitters each
wait, so a tiny ``poll_timeout`` cannot hammer the database."""

_CLIENT_POOL_COMMAND_TIMEOUT_SECS: Final[float] = 10.0
"""Per-query bound on every pool TaskQ itself builds for the client, the
DSN pool at :meth:`TaskQ.open` and the ``pg_provider`` sugar's factory
pools. A black-holed Postgres parks the client's first enqueue/get/cancel
forever without it, and client processes arm no watchdogs to convert the
hang into a crash. Caller-supplied ``pool_factory``/``pool`` instances
stay caller-owned (their timeouts are their choice), the same doctrine
the worker applies to caller-supplied pools. Module-level so tests
shrink it as a seam.

Deliberately larger than ``WorkerSettings.dispatcher_command_timeout``'s
default (5.0) and every enqueue-path server-side lock timeout
(``DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS``,
``DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS``,
``DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS``, all 5000.0,
``backend/_enqueue.py``): asyncpg's client-side ``command_timeout`` races
the server-side ``SET LOCAL lock_timeout`` on the same connection, and an
equal budget lets the client-side cancellation fire first, surfacing a
bare ``TimeoutError`` where a caller should see the typed
``MaxPendingLockTimeoutError`` / ``UniqueForLockTimeoutError`` /
``IdempotencyKeyLockTimeoutError``. The margin guarantees the server-side
55P03 always wins the race at every enqueue-path lock timeout's default,
without changing any lock timeout's own default value.

The value here is the FLOOR the bound takes at the shipped lock-budget
defaults; :func:`_client_pool_command_timeout_secs` re-derives it upward
when an operator widens an enqueue lock budget past its default, so the
widened server-side wait still fires before this client-side timer."""

_ENQUEUE_LOCK_BUDGET_FIELDS: Final[tuple[str, ...]] = (
    "max_pending_lock_timeout_ms",
    "unique_for_lock_timeout_ms",
    "idempotency_lock_timeout_ms",
)
"""The ``TaskQSettings`` field names of the three enqueue advisory-lock
budgets, listed once so the env overlay, the pool-bound derivation, and
the clamp below cannot drift onto different spellings."""

_POOL_SETTINGS_FIELDS: Final[tuple[str, ...]] = (
    "pg_direct_tls",
    "pg_is_pooled",
    "pg_pooler_prepared_statements",
    "statement_cache_size",
    "max_cached_statement_lifetime",
    "max_cacheable_statement_size",
    "pool_max_inactive_lifetime",
    "pool_max_queries",
    "pg_connect_timeout",
    "pool_min_size",
    "pg_tcp_keepalive",
)
"""The ``TaskQSettings`` field names ``TaskQ.open()`` folds in from the
environment: the TLS/pooler declarations, the statement-cache tuning, and
the connection-lifecycle knobs. One listing, so a knob the client's own
pool reads cannot be honoured by the worker and silently ignored here."""

_CLIENT_BEHAVIOUR_FIELDS: Final[tuple[str, ...]] = (
    "actor_defaults",
    "idempotency_key_max_bytes",
    "queues_strict",
    "schedule_drain_statement_timeout_ms",
    "admin_worker_liveness_seconds",
)
"""The ``TaskQSettings`` field names the client's own behaviour reads.

``JobsClient`` and ``PostgresBackend`` take these off the settings object they
are handed, so a client built from ``TaskQ(...)`` honours only the values this
overlay folds in: its actor-defaults mode (``TASKQ_ACTOR_DEFAULTS``), its
key-length cap, the strict-queue gate, the foreground schedule bulk-drain
statement timeout, and the default worker-liveness window are the same operator
knobs the worker fleet and admin surfaces read."""

_REDIS_SETTINGS_FIELDS: Final[tuple[str, ...]] = ("redis_url", "redis_protocol")
"""The ``TaskQSettings`` Redis client fields: the broker and its wire protocol."""

_REDIS_PROTOCOL_SETTINGS_FIELDS: Final[tuple[str, ...]] = ("redis_protocol",)
"""The subset a client reading only its wire protocol over an already-known
broker endpoint may take from the environment (see
:func:`_settings_env_overlay`)."""

_CLIENT_SETTINGS_FIELDS: Final[tuple[str, ...]] = (
    "pg_dsn",
    "pg_dsn_direct",
    "pg_dsn_pooled",
    "schema_name",
    *_REDIS_SETTINGS_FIELDS,
    *_ENQUEUE_LOCK_BUDGET_FIELDS,
    *_POOL_SETTINGS_FIELDS,
    *_CLIENT_BEHAVIOUR_FIELDS,
)
"""The ``TaskQSettings`` field names ``TaskQ(settings={...})`` may carry.

The mapping form configures one client, so it admits exactly the knobs that
client consumes: the connection source, the schema, the Redis client
configuration, and the pool/TLS/lock-budget/behaviour fields above. Every
other ``TaskQSettings`` field (``admin_port``, ``health_token``,
``reload_interval``, the SSO and worker-only knobs) belongs to a surface this
constructor does not drive; accepting one would silently ignore it.
"""


def _settings_env_overlay(*, redis_fields: Sequence[str] = ()) -> dict[str, str]:
    """The operator's env-resolved client knobs, as a ``load_from_dict``
    overlay.

    The ``settings is None`` path resolves its settings through
    ``load_from_dict`` so the constructor's own arguments stay authoritative;
    that loader reads the dict and nothing else, so the knobs' documented env
    channel is folded in here. The lookup goes through
    :meth:`TaskQSettings.resolve_cascade_values`: the same layer
    resolution the worker's ``TaskQSettings.load()`` applies (process
    environment, then the ``.env`` cascade, per dotenvmodel's ``override``
    knob), in one dotfile pass for the whole listing. A full
    ``TaskQSettings.load()`` is not an option here: it would validate fields
    the client never reads (a malformed ``TASKQ_ADMIN_PORT`` must not fail an
    embedder's constructor, see ``_resolve_default_schema_name``).

    Covered knobs: the enqueue lock budgets (they feed the derived
    ``command_timeout`` of the client pool), the TLS/pooler declarations,
    the statement-cache tuning, and the connection-lifecycle knobs
    (:data:`_POOL_SETTINGS_FIELDS`), the client's own enqueue behaviour
    (:data:`_CLIENT_BEHAVIOUR_FIELDS`), and the Redis client fields named in
    *redis_fields*: a Redis-less client, and one whose caller, factory, or
    ``enable_redis=False`` owns or suppresses Redis, passes an empty tuple so
    an unrelated malformed env var cannot fail its open(). A client with an
    explicit broker passes :data:`_REDIS_PROTOCOL_SETTINGS_FIELDS`; the
    ``redis_provider`` path, which resolves its broker from this same layer,
    passes :data:`_REDIS_SETTINGS_FIELDS`. ``pg_direct_tls``
    matters because the client opens its own pool and LISTEN connection,
    so it must see the same TLS mode the worker fleet does;
    ``pg_is_pooled`` because the same declaration decides whether the
    capability probe may trust the startup version answer and whether the
    client pool may keep its prepared-statement cache.
    """
    from dotenvmodel import get_env_var_name

    from taskq.settings import TaskQSettings

    fields = TaskQSettings.get_fields()
    overlay_fields = (
        *_ENQUEUE_LOCK_BUDGET_FIELDS,
        *_POOL_SETTINGS_FIELDS,
        *_CLIENT_BEHAVIOUR_FIELDS,
        *redis_fields,
    )
    env_names = [
        get_env_var_name(field_name, fields[field_name][1].alias, TaskQSettings.env_prefix)
        for field_name in overlay_fields
    ]
    return TaskQSettings.resolve_cascade_values(env_names)


def _ambient_client_settings(
    *,
    dsn: str | None,
    schema: str | None,
    redis_url: str | None,
    redis_protocol: "RedisProtocol | None",
    caller_owned_connections: bool,
    ambient_redis_fields: Sequence[str] = (),
) -> "TaskQSettings":
    """The client's settings resolved from the ``.env`` cascade and process env.

    One dict load carrying the operator's env-resolved knobs plus the
    constructor's own arguments (written last, so they stay authoritative).
    Reads exactly the fields this client consumes, so a malformed unrelated
    ``TASKQ_*`` variable cannot fail an embedder's construction
    (see :func:`_settings_env_overlay` and :func:`_resolve_default_schema_name`).

    *ambient_redis_fields* names the Redis fields whose documented env channel
    this resolution reads; every other Redis variable is left unread (see
    :func:`_settings_env_overlay`).
    """
    from taskq.settings import CallerOwnedPoolSettings, TaskQSettings

    load_data = _settings_env_overlay(redis_fields=ambient_redis_fields)
    load_data["TASKQ_SCHEMA_NAME"] = (
        schema if schema is not None else _resolve_default_schema_name()
    )
    if dsn is not None:
        # The endpoint this client dials, so the load validates the TLS mode
        # against the DSN that will actually be opened (a bare DSN with
        # TASKQ_PG_DIRECT_TLS set is refused here, not by a pool builder
        # deeper in).
        load_data["TASKQ_PG_DSN"] = dsn
    if redis_url is not None:
        load_data["TASKQ_REDIS_URL"] = redis_url
    if redis_protocol is not None:
        load_data["TASKQ_REDIS_PROTOCOL"] = str(redis_protocol)
    if caller_owned_connections:
        # A caller-owned pool or pool factory: this process dials no
        # TaskQ-built connection, so the direct-TLS rule has no endpoint to
        # judge. See CallerOwnedPoolSettings.
        return CallerOwnedPoolSettings.load_from_dict(load_data)
    return TaskQSettings.load_from_dict(load_data)


def _mapping_client_settings(
    overrides: Mapping[str, str | None],
    *,
    dsn: str | None,
    schema: str | None,
    redis_url: str | None,
    redis_protocol: "RedisProtocol | None",
    suppress_redis: bool,
    caller_owned_connections: bool,
) -> "TaskQSettings":
    """The client's settings resolved from a programmatic field-value mapping.

    Scoped to the mapping's own keys and the winning explicit constructor
    arguments: the caller stated every value this client gets, so no ambient
    ``TASKQ_*`` variable is consulted and an unrelated malformed one cannot
    fail construction. Explicit values replace their mapping counterparts
    before validation, and explicit connection sources suppress unused mapping
    endpoints, so a lower-precedence raw value cannot reject the configuration
    the client will actually use. *suppress_redis* clears the mapping's Redis
    configuration outright, for a client whose caller supplies the handle, a
    factory supplies it, or ``enable_redis=False`` opts out entirely. A key
    naming a ``TaskQSettings`` field this constructor does not read is refused
    here rather than silently ignored; a key naming no field at all is refused
    by :meth:`TaskQSettings.load_with_overrides`, which owns that message.
    """
    from taskq.settings import CallerOwnedPoolSettings, TaskQSettings

    known_fields = TaskQSettings.get_fields()
    unsupported = sorted(
        name for name in overrides if name in known_fields and name not in _CLIENT_SETTINGS_FIELDS
    )
    if unsupported:
        raise ValueError(
            "TaskQ 'settings' accepts only the settings a client reads; unsupported "
            f"field(s): {', '.join(unsupported)}"
        )
    model = CallerOwnedPoolSettings if caller_owned_connections else TaskQSettings
    load_overrides = dict(overrides)
    if caller_owned_connections:
        # A pool or pool factory owns the dial target, so no mapping DSN is
        # used. Clear all three before validation, including their URL parsing.
        load_overrides.update(pg_dsn=None, pg_dsn_direct=None, pg_dsn_pooled=None)
    elif dsn is not None:
        # Validate the endpoint that will actually be dialled. The explicit
        # source replaces every mapping DSN, including during post_load's TLS
        # check; a split endpoint that is never used cannot reject it.
        load_overrides.update(pg_dsn=dsn, pg_dsn_direct=None, pg_dsn_pooled=None)
    if schema is not None:
        load_overrides["schema_name"] = schema
    if suppress_redis:
        # The Redis configuration is not the mapping's to state: a caller-owned
        # client, a credential-backed factory, or ``enable_redis=False``.
        load_overrides.update(redis_url=None, redis_protocol=None)
    else:
        if redis_url is not None:
            load_overrides["redis_url"] = redis_url
        elif (mapping_redis_url := overrides.get("redis_url")) is not None and not (
            mapping_redis_url.strip()
        ):
            # Optional DSN fields coerce a blank string to None; refuse it here
            # rather than silently disabling Redis behind the caller's back.
            raise ValueError("TaskQ 'settings' redis_url must be a non-empty URL or None")
        if redis_protocol is not None:
            load_overrides["redis_protocol"] = str(redis_protocol)
    return model.load_with_overrides(load_overrides, field_names=())


def _resolve_default_schema_name() -> str:
    """``TASKQ_SCHEMA_NAME`` through the worker's own cascade, validated
    alone.

    :meth:`TaskQSettings.load_field` resolves one leaf exactly as
    ``WorkerSettings.load()`` resolves it (process environment, then the
    ``.env`` cascade, then the model's shipped default) and validates just
    that field, so the only malformed input that can fail here is a
    malformed ``schema_name`` itself. That failure is correct and
    deliberate: the schema is the client's own field, the worker's full
    load fails the same value, and failing soft here would silently enqueue
    into a schema no worker reads. A full ``TaskQSettings.load()`` in the
    constructor instead validated every UNRELATED field too: a malformed
    ``TASKQ_ADMIN_PORT`` (a setting the client never reads) raised in an
    embedder's constructor.
    """
    from taskq.settings import TaskQSettings

    return str(TaskQSettings.load_field("schema_name"))


@dataclass(frozen=True, slots=True, kw_only=True)
class _ResolvedClientSettings:
    """One client's effective settings, dial target, and Redis configuration."""

    settings: "TaskQSettings"
    dsn: str | None
    redis_url: str | None
    redis_protocol: "RedisProtocol | None"


def _resolve_client_settings(
    settings: "TaskQSettings | Mapping[str, str | None] | None",
    *,
    dsn: str | None,
    schema: str | None,
    redis_url: str | None,
    redis_protocol: "RedisProtocol | None",
    suppress_redis: bool,
    caller_owned_connections: bool,
    resolve_redis_from_env: bool = False,
) -> _ResolvedClientSettings:
    """The one place a client's effective settings are derived.

    Called by :meth:`TaskQ.__init__` (both the ``pg_provider`` sugar and the
    pre-``open`` resolution of caller-supplied settings), by
    :meth:`TaskQ.open` for the ``settings is None`` path, and by nothing else,
    so the precedence rules below have one implementation instead of the two
    (``__init__`` vs ``open``) env derivations they replace.

    *settings* is the caller's accepted form:

    - ``None``: the ``.env`` cascade and process environment, resolved at the
      historical point (construction for the provider sugar, ``open``
      otherwise).
    - a loaded :class:`TaskQSettings` (including :class:`WorkerSettings`):
      deep-copied into a detached snapshot at construction. Deep copying
      keeps the runtime subclass, which ``JobsClient`` needs for
      ``queues_strict`` and ``queues``, and costs zero ``os.environ`` or
      dotfile reads - the snapshot's values were validated when the caller
      loaded it. The copy also means the caller's instance is never mutated
      and later mutation or ``reload()`` on it cannot move this client.
    - a ``Mapping`` of field names to raw values: resolved through
      ``load_with_overrides`` scoped to those keys.

    Raises :class:`ValueError` for an unloaded settings instance or an
    unsupported mapping key, and :class:`TypeError` for any other type.

    *suppress_redis* clears any Redis configuration the supplied base carries,
    for a client whose Redis handle comes from elsewhere: a caller-owned
    ``redis_client=``, a ``redis_factory``, or ``enable_redis=False``.

    *resolve_redis_from_env* lets the ``settings=None`` load read the Redis
    fields from the documented env channel. Only the ``redis_provider`` path
    asks for it, because it must resolve a broker endpoint to hand to
    ``make_redis_client_factory``; every other client keeps the historical
    rule that the ambient env configures Redis only when ``redis_url=`` is
    explicit.
    """
    from taskq.settings import TaskQSettings

    if suppress_redis:
        ambient_redis_fields: Sequence[str] = ()
    elif redis_url is not None:
        ambient_redis_fields = _REDIS_PROTOCOL_SETTINGS_FIELDS
    elif resolve_redis_from_env:
        ambient_redis_fields = _REDIS_SETTINGS_FIELDS
    else:
        ambient_redis_fields = ()

    if settings is None:
        base = _ambient_client_settings(
            dsn=dsn,
            schema=schema,
            redis_url=redis_url,
            redis_protocol=redis_protocol,
            caller_owned_connections=caller_owned_connections,
            ambient_redis_fields=ambient_redis_fields,
        )
        if resolve_redis_from_env:
            # The env-resolved broker endpoint and protocol are what the
            # credential-backed factory is built from.
            resolved = _ResolvedClientSettings(
                settings=base,
                dsn=dsn,
                redis_url=str(base.redis_url) if base.redis_url is not None else None,
                redis_protocol=base.redis_protocol,
            )
        else:
            resolved = _ResolvedClientSettings(
                settings=base, dsn=dsn, redis_url=redis_url, redis_protocol=redis_protocol
            )
    else:
        if isinstance(settings, TaskQSettings):
            if not settings.is_loaded:
                raise ValueError(
                    f"TaskQ 'settings' must be a loaded {type(settings).__name__}, but this "
                    "instance never ran a load. Build it with "
                    f"{type(settings).__name__}.load(), .load_from_dict({{...}}), or "
                    ".load_with_overrides({...}) before passing it to TaskQ."
                )
            base = copy.deepcopy(settings)
        elif isinstance(settings, Mapping):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the annotation is caller guidance, not a runtime gate; a non-mapping object must raise the TypeError below rather than an AttributeError from the resolver.
            base = _mapping_client_settings(
                settings,
                dsn=dsn,
                schema=schema,
                redis_url=redis_url,
                redis_protocol=redis_protocol,
                suppress_redis=suppress_redis,
                caller_owned_connections=caller_owned_connections,
            )
        else:
            raise TypeError(
                "TaskQ 'settings' must be a loaded TaskQSettings (including WorkerSettings), "
                "a mapping of client settings field names to values, or None; got "
                f"{type(settings).__name__}"
            )
        resolved = _client_settings_with_overrides(
            base,
            dsn=dsn,
            schema=schema,
            redis_url=redis_url,
            redis_protocol=redis_protocol,
            suppress_redis=suppress_redis,
            caller_owned_connections=caller_owned_connections,
        )

    return resolved


def _client_settings_with_overrides(
    base: "TaskQSettings",
    *,
    dsn: str | None,
    schema: str | None,
    redis_url: str | None,
    redis_protocol: "RedisProtocol | None",
    suppress_redis: bool,
    caller_owned_connections: bool,
) -> _ResolvedClientSettings:
    """Apply one client's explicit arguments over a caller-supplied settings base.

    The precedence is the documented one: an explicit connection source wins
    over the settings' own DSN, an explicit ``schema`` wins over
    ``schema_name``, *suppress_redis* clears the settings' Redis configuration
    (a caller-owned handle, a credential-backed factory, or
    ``enable_redis=False``), and explicit ``redis_url`` / ``redis_protocol``
    win over theirs. The base is the snapshot this client owns, so writing the
    effective values onto it keeps one settings object as the single source
    of truth for everything downstream (the pool builders, ``JobsClient``,
    and the Redis client).
    """
    from taskq.settings import TaskQSettings

    explicit_values = {
        field_name: value
        for field_name, value in (
            ("pg_dsn", dsn),
            ("schema_name", schema),
            ("redis_url", redis_url),
        )
        if value is not None
    }
    validated_explicit = (
        TaskQSettings.load_with_overrides(explicit_values, field_names=())
        if explicit_values
        else None
    )

    effective_dsn = dsn
    if validated_explicit is not None and dsn is not None:
        effective_dsn = str(validated_explicit.pg_dsn)
    if effective_dsn is None and not caller_owned_connections:
        if not base.is_dsn_configured():
            raise ValueError(
                "TaskQ 'settings' declares no Postgres DSN and no 'dsn', 'pool' or "
                "'pool_factory' was given. Set pg_dsn, pg_dsn_direct or pg_dsn_pooled on "
                "the settings, or pass a DSN to TaskQ."
            )
        effective_dsn = str(base.resolved_pg_dsn_pooled)
    if effective_dsn is not None and not caller_owned_connections:
        # The endpoint this client will actually dial (an explicit 'dsn', or
        # the endpoint the settings resolve), never the one the settings were
        # originally written for: the TLS mode has to agree with it.
        direct_tls_kwargs(base.pg_direct_tls, dsn=effective_dsn)

    if schema is not None:
        assert validated_explicit is not None  # schema is in explicit_values above.
        base.schema_name = validated_explicit.schema_name

    if suppress_redis:
        # The settings' URL/protocol must not also build a Redis client
        # alongside the handle (or the opt-out) that owns this client's Redis.
        base.redis_url = None
        base.redis_protocol = None
        effective_redis_url: str | None = None
        effective_redis_protocol: RedisProtocol | None = None
    else:
        if redis_url is not None:
            assert validated_explicit is not None  # redis_url is in explicit_values above.
            base.redis_url = validated_explicit.redis_url
        if redis_protocol is not None:
            base.redis_protocol = redis_protocol
        effective_redis_url = str(base.redis_url) if base.redis_url is not None else None
        effective_redis_protocol = base.redis_protocol

    return _ResolvedClientSettings(
        settings=base,
        dsn=effective_dsn,
        redis_url=effective_redis_url,
        redis_protocol=effective_redis_protocol,
    )


def _validate_credential_rotation(
    *,
    reload_interval: object,
    reload_schedule: object,
    lifecycle_kwargs: object,
    has_provider: bool,
    has_factory: bool,
) -> None:
    """Refuse a rotation configuration this client could not honour.

    Runs at the argument boundary, before any settings resolution or pool
    factory construction: a cadence that cannot bound a timer, a schedule or
    lifecycle hook nothing would read, or an explicit interval with no factory
    to rebuild from is a misconfiguration, and building half a client around it
    would surface it later as a rotation that never fires or never stops.

    *reload_schedule* and *lifecycle_kwargs* are the ``pg_provider`` sugar's
    own doors because they are handed straight to the factory it builds; an
    opaque ``pool_factory`` already closed over both, and declares its own
    schedule for this client to adopt (:func:`taskq.auth.reload_schedule_of`).
    """
    from taskq.auth import ReloadSchedule

    if reload_interval is not None and (
        isinstance(reload_interval, bool)
        or not isinstance(reload_interval, (int, float))
        or not math.isfinite(reload_interval)
        or reload_interval <= 0
    ):
        raise ValueError(
            "TaskQ 'reload_interval' must be a finite positive number of seconds, "
            f"got {reload_interval!r}"
        )
    if reload_schedule is not None and not isinstance(reload_schedule, ReloadSchedule):
        raise TypeError(
            "TaskQ 'reload_schedule' must be a taskq.auth.ReloadSchedule or None, got "
            f"{type(reload_schedule).__name__}"
        )
    if reload_schedule is not None and reload_interval is not None:
        raise ValueError(
            "TaskQ accepts 'reload_interval' or 'reload_schedule', not both: the "
            "schedule carries its own configured interval"
        )
    if reload_schedule is not None and not has_provider:
        raise ValueError(
            "TaskQ 'reload_schedule' requires 'pg_provider': an opaque 'pool_factory' "
            "declares its own schedule, which the client adopts - pass it to "
            "make_pg_pool_factory instead"
        )
    if lifecycle_kwargs is not None and not callable(lifecycle_kwargs):
        raise TypeError(
            "TaskQ 'lifecycle_kwargs' must be a zero-arg callable returning the pool's "
            f"lifecycle kwargs, got {type(lifecycle_kwargs).__name__}"
        )
    if lifecycle_kwargs is not None and not has_provider:
        raise ValueError(
            "TaskQ 'lifecycle_kwargs' requires 'pg_provider': an opaque 'pool_factory' "
            "owns its own pool lifecycle knobs"
        )
    if reload_interval is not None and not has_factory:
        raise ValueError(
            "TaskQ 'reload_interval' requires 'pool_factory', 'pg_provider', "
            "'redis_factory' or 'redis_provider': a pool built from 'dsn' or passed "
            "as 'pool=', and a Redis handle passed as 'redis_client=', have no factory "
            "to rebuild from"
        )


def _client_pool_command_timeout_secs(settings: "TaskQSettings") -> float:
    """Derive the client pool's query bound from its validated settings.

    Includes both the enqueue lock budgets and
    ``schedule_drain_statement_timeout_ms`` so widening any server-side budget
    above its default scales the client pool's ``command_timeout`` above it
    (80 % share) and the server-side refusal fires before asyncpg's client
    timer.
    """
    return lock_budget_command_timeout_secs(
        lock_budget_pairs(
            settings,
            (*_ENQUEUE_LOCK_BUDGET_FIELDS, "schedule_drain_statement_timeout_ms"),
        ),
        floor_secs=_CLIENT_POOL_COMMAND_TIMEOUT_SECS,
    )


class JobEvent(BaseModel):
    """A single event yielded by :meth:`TaskQ.stream`.

    Represents a point-in-time snapshot of a job's observable state.
    Yielded on every status transition or progress update; the final
    event always has ``terminal=True``.

    The ``progress_state`` and ``progress_seq`` fields reflect the last
    values written by the worker. They are ``None`` / ``0`` until the
    worker emits a progress update.

    Serialises cleanly to JSON via ``model_dump()`` for SSE or WebSocket
    fanout, fields are deliberately flat so the caller can forward the
    event without transformation. Both transports below route through
    orjson (:func:`taskq._json.dumps`), never stdlib ``json``::

        # HTTP: drop-in replacement for starlette's stdlib-json JSONResponse
        OrjsonJSONResponse = orjson_response_class()

        @app.get("/tasks/{job_id}/events")
        async def events(job_id: UUID) -> Response:
            event = latest_event(job_id)
            return OrjsonJSONResponse(event.model_dump())

        # WebSocket: send_json uses stdlib json.dumps internally, send the
        # pre-rendered orjson text instead:
        async for event in tq.stream(job_id):
            await websocket.send_text(event.model_dump_json())
    """

    model_config = ConfigDict(frozen=True)

    job_id: JobId
    status: JobStatus
    progress_state: dict[str, object]
    progress_seq: int
    terminal: bool


def _row_to_event(row: JobRow) -> JobEvent:
    """Map a :class:`JobRow` snapshot to a :class:`JobEvent` for streaming."""
    return JobEvent(
        job_id=row.id,
        status=row.status,
        progress_state=row.progress_state,
        progress_seq=row.progress_seq,
        terminal=row.status in TERMINAL_STATUSES,
    )


@dataclass(slots=True)
class _ClientSettings:
    schema_name: str
    # Satisfies the BackendSettings protocol. ``dispatch_oversample`` is unused
    # in client paths (the client never dispatches). ``dispatcher_command_timeout``
    # stays fixed at ``DEFAULT_DISPATCHER_COMMAND_TIMEOUT`` (5.0 s) on client
    # instances because ``TASKQ_DISPATCHER_COMMAND_TIMEOUT`` is a worker-only
    # watchdog-coupled setting; client-side schedule writes (create_schedule,
    # converge_schedule, update_schedule, and schedule bulk drains) use this
    # 5.0 s bound for worker_pool checkout, and update_schedule derives its
    # 5 000 ms lock_timeout / 7 500 ms statement_timeout from it (strictly
    # below _CLIENT_POOL_COMMAND_TIMEOUT_SECS = 10.0 s).
    dispatch_oversample: int = 2
    # The claim cursor's knob, declared on BackendSettings and mirrored
    # at the opt-in default (0 = disabled): a client-built backend never
    # dispatches, and an unconfigured one keeps the disabled posture.
    claim_cursor_reset_seconds: float = 0.0
    dispatcher_command_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT
    # Mirrors WorkerSettings.result_max_bytes' default: the client never
    # writes a terminal result, but the backend's storage-boundary guard
    # reads this off whatever settings object it was handed.
    result_max_bytes: int = MAX_RESULT_BYTES
    # Event-writer knobs declared on BackendSettings: a client-built
    # PostgresBackend reaches the same bounded write paths (cancel_where
    # reads the batch cap; the sweep sizer and per-batch statement timeout
    # follow if the client ever calls them), so the settings object handed
    # to the backend must declare them. Defaults mirror WorkerSettings'
    # (the constants it defaults to, plus its own Field defaults), so a
    # client-built backend behaves exactly as before the contract was
    # declared, the values the backend's old defensive fallbacks supplied.
    event_writer_batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE
    event_writer_statement_timeout_ms: float = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS
    schedule_drain_statement_timeout_ms: float = DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS
    event_writer_reduced_batch_divisor: int = 4
    sweep_breaker_failure_threshold: int = 3
    sweep_breaker_window_secs: float = 600.0
    # Enqueue advisory-lock budgets declared on BackendSettings: the
    # backend's enqueue wrappers read them at the lock use sites
    # (PostgresBackend._enqueue_lock_budgets, its defensive getattr
    # fallbacks stay for settings objects that predate the fields).
    # Carried from the loaded TaskQSettings rather than fixed here: the
    # client is the side that takes these locks, so an operator's
    # TASKQ_*_LOCK_TIMEOUT_MS must reach the backend it builds. The
    # literals are the same field defaults, for the construction sites
    # that pass no settings.
    max_pending_lock_timeout_ms: float = 5000.0
    unique_for_lock_timeout_ms: float = 5000.0
    idempotency_lock_timeout_ms: float = 5000.0
    # The reclaim sweep's backoff ceiling, declared on BackendSettings: a
    # client-built backend that runs the sweep binds this as the delay
    # clamp's $N. The default mirrors WorkerSettings' (24 h), so a
    # client-built backend behaves exactly as an unconfigured worker would.
    max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF
    # The fleet's claim lease, declared on BackendSettings: a client-built
    # backend that runs the reclaim sweep grants a caller-held page this
    # lease instead of re-pending it. It stays at the WorkerSettings default
    # here rather than carrying a loaded value: the knob lives on
    # WorkerSettings, and the reclaim sweep is leader-only (a client never
    # runs it), so the client-side base settings object has nothing to carry.
    lock_lease: float = DEFAULT_CLAIM_LEASE.total_seconds()
    # Whether the operator declared the client's DSN to route through a
    # transaction-mode pooler. Carried from the loaded TaskQSettings so the
    # capability probe (open() and every rotation's re-probe) asks the
    # server instead of trusting the pooler's own startup version answer.
    pg_is_pooled: bool = False


@dataclass(slots=True)
class _ClientDeps:
    settings: _ClientSettings
    worker_pool: "asyncpg.Pool"
    heartbeat_pool: "asyncpg.Pool"
    dispatcher_pool: "asyncpg.Pool | None" = None
    pg_capabilities: PgCapabilities | None = None


def _not_open_error() -> ClientNotOpenError:
    """The not-open error every pre-open/post-close accessor raises."""
    return ClientNotOpenError(
        "TaskQ is not open. Call 'await tq.open()' or use 'async with TaskQ(...) as tq:'"
    )


class TaskQ:
    """Postgres-backed TaskQ client.

    Manages a connection pool and exposes job operations directly. Supports
    both the async context manager pattern and explicit ``open()`` / ``close()``
    for frameworks like FastAPI that manage their own lifecycle.

    Parameters
    ----------
    dsn:
        Postgres DSN string. Mutually exclusive with ``pool``.
    pool:
        An already-open ``asyncpg.Pool``. The caller retains ownership;
        ``close()`` will not close it.
    pool_factory:
        A zero-arg async factory returning an ``asyncpg.Pool`` - the same
        :data:`~taskq.connections.PoolFactory` the worker takes via
        :class:`~taskq.connections.WorkerConnections`. TaskQ invokes it at
        ``open()`` and **owns** the result (``close()`` closes it), and
        :meth:`reload_credentials` re-invokes it to rotate the pool in place.
        This is the client-side equivalent of a ``<role>_pool_factory``:
        pair it with :func:`taskq.auth.make_pg_pool_factory` for a
        rotating-credential deployment. Mutually exclusive with ``dsn`` and
        ``pool``.
    pg_provider:
        A :class:`~taskq.auth.PgCredentialProvider`. Sugar for
        ``pool_factory=make_pg_pool_factory(dsn, pg_provider,
        init_size=min_pool_size, max_size=max_pool_size,
        direct_tls=<TASKQ_PG_DIRECT_TLS>)`` - it is exactly that call and
        nothing more, so the two paths share one mechanism.
        Requires an endpoint: the explicit ``dsn`` or the DSN a supplied
        ``settings`` object resolves. ``reload_schedule`` and
        ``lifecycle_kwargs`` reach this factory call; use ``pool_factory``
        directly when you need its other hooks (``init``, ``server_settings``,
        ``command_timeout``).
    close_pg_provider:
        ``True`` delegates this provider's teardown to the client: ``close()``
        releases it after every pool built through it has drained, and a client
        that never opened still releases it once. Teardown prefers callable
        ``aclose`` and falls back to callable ``close`` (non-coroutine callables
        are offloaded to a worker thread); a provider with neither has nothing
        to release. Requires ``pg_provider`` - ownership is never inferred from
        an opaque ``pool_factory`` - and a ``TypeError`` for a non-``bool``.
        The client then serves exactly one lifecycle: ``open()`` after
        ``close()`` fails closed, because a released credential cannot be
        reopened safely. Defaults to ``False``: the provider stays caller-owned.
    schema:
        TaskQ schema name. When omitted, resolved the way the worker and
        CLI resolve it - a supplied ``settings`` object's ``schema_name``
        first, otherwise ``TASKQ_SCHEMA_NAME`` from the process environment
        or the ``.env`` cascade, with ``"taskq"`` as the final default - so
        a client constructed with no opinion lands in the schema its worker
        fleet is listening on. An explicit value always wins.
    min_pool_size:
        Connections the pool opens up front (asyncpg ``init_size``). Used for
        every pool TaskQ builds itself - from an explicit ``dsn``, a DSN a
        supplied ``settings`` object resolves, or the ``pg_provider`` sugar,
        which all build through the same pool path; a caller-supplied
        ``pool`` / ``pool_factory`` is used as-is. ``TASKQ_POOL_MIN_SIZE``
        resolves the maintained floor (0 for provider-backed pools, 1 for
        static-DSN pools in ``auto``), while idle connections above that
        floor recycle through ``max_inactive_connection_lifetime``.
    max_pool_size:
        Maximum pool connections. Same scope as ``min_pool_size``: every pool
        TaskQ builds itself, never a caller-supplied ``pool`` /
        ``pool_factory``.
    redis_url:
        Redis URL string. Mutually exclusive with ``redis_client``,
        ``redis_factory`` and ``enable_redis=False``. The library creates and
        owns the Redis client; ``close()`` will close it. With
        ``redis_provider``, this endpoint is instead passed to the
        credential-backed factory. When omitted, a supplied ``settings``
        object's ``redis_url`` applies.
    redis_client:
        An already-open ``redis.asyncio.Redis`` client. The caller retains
        ownership; ``close()`` will not close it. Mutually exclusive with
        ``redis_url``, ``redis_factory`` and ``redis_provider``, and it
        suppresses any Redis configuration on a supplied ``settings``
        object.
    redis_factory:
        A zero-arg async factory returning a ``redis.asyncio.Redis`` client -
        the same :data:`~taskq.connections.RedisFactory` the worker takes via
        :class:`~taskq.connections.WorkerConnections`. TaskQ invokes it at
        ``open()``, runs the client's ``initialize()`` eagerly unless
        ``lazy_redis_open=True``, and **owns** the result: ``close()`` closes
        it, and :meth:`reload_credentials` re-invokes the factory and swaps the
        fresh client in. Pair it with
        :func:`taskq.auth.make_redis_client_factory` for a rotating-credential
        broker (an Entra ID token, a Vault lease): its connections re-fetch
        the credential on every reconnect. It is the whole Redis
        configuration, so it suppresses any Redis endpoint or protocol on a
        supplied ``settings`` object. Mutually exclusive with ``redis_url``,
        ``redis_client``, ``redis_provider`` and ``enable_redis=False``.
    redis_provider:
        A :class:`~taskq.auth.RedisCredentialProvider`. Sugar for
        ``redis_factory=make_redis_client_factory(redis_url, redis_provider,
        protocol=<effective redis_protocol>)`` - it is exactly that call and
        nothing more, so the two paths share one mechanism. Requires a broker
        endpoint: the explicit ``redis_url``, the URL a supplied ``settings``
        object resolves, or ``TASKQ_REDIS_URL`` from the process environment
        (or the ``.env`` cascade) when neither is given. Mutually exclusive
        with ``redis_client``, ``redis_factory`` and ``enable_redis=False``.
    close_redis_provider:
        The Redis counterpart of ``close_pg_provider``: ``close()`` releases
        this provider once every Redis client built through it has drained.
        Requires ``redis_provider`` - never inferred from an opaque
        ``redis_factory`` - and cannot be combined with ``enable_redis=False``.
        A ``TypeError`` for a non-``bool``, and the same single-lifecycle rule
        as ``close_pg_provider``. Defaults to ``False``.
    enable_redis:
        ``False`` opts this client out of Redis entirely, so an embedder can
        share one ``TaskQSettings`` (or run in an environment exporting
        ``TASKQ_REDIS_URL``) without carrying a broker it does not want.
        Suppresses ``redis_url`` and ``redis_protocol`` wherever they would
        otherwise come from - a supplied settings object (snapshotted, never
        mutated), a settings mapping, or the ambient environment - and refuses
        any explicit ``redis_url``, ``redis_client``, ``redis_factory``,
        ``redis_provider`` or ``redis_protocol`` with a ``ValueError``, since
        passing one contradicts the opt-out. A non-``bool`` is a
        ``TypeError``. Defaults to ``True``.
    lazy_redis_open:
        ``True`` skips the eager ``initialize()`` :meth:`open` otherwise runs
        on the Redis client TaskQ owns; accepted for every owned shape
        (``redis_url``, a supplied ``settings`` URL, ``redis_factory``,
        ``redis_provider``). TaskQ-built pooled clients (``redis_url``, a
        supplied ``settings`` URL, ``redis_provider``) already connect on first
        command because ``redis-py``'s pooled ``Redis.initialize()`` is a
        no-op, so ``lazy_redis_open=True`` only changes broker-connection
        timing for a custom ``redis_factory`` returning a dialing client (such
        as a single-connection client or a cluster), and a successful
        :meth:`open` is never itself proof of Redis readiness (call
        :meth:`ping_redis` for readiness checks). When a dialing
        ``initialize()`` is skipped, the first broker command initializes the
        handle instead (``redis-py`` does so on ``execute_command``), and
        :meth:`ping_redis` reports an outage without closing or replacing it.
        Requires an owned Redis source: TaskQ never initializes a caller-owned
        ``redis_client``, so opting in beside one is a ``ValueError``, as is
        opting in beside ``enable_redis=False`` or no owned Redis source. A
        ``redis_factory`` (and the credential preflight ``redis_provider``
        builds into it) still runs at ``open()`` under its normal timeout,
        because the handle must exist to be owned. :meth:`reload_credentials`
        always initializes replacement clients eagerly even when
        ``lazy_redis_open=True``, so a rotation never publishes an unverified
        handle. A non-``bool`` is a ``TypeError``. Defaults to ``False``.
    redis_protocol:
        Optional Redis RESP wire protocol version (``2`` for RESP2, ``3`` for
        RESP3) applied to the TaskQ-built or credential-backed Redis client.
        Overrides ``TASKQ_REDIS_PROTOCOL`` and a supplied ``settings``
        object's ``redis_protocol`` when set; ``redis_provider`` passes it to
        the factory it builds. Requires a Redis endpoint the client resolves
        (``redis_url``, a supplied ``settings`` URL, or ``TASKQ_REDIS_URL``
        when ``settings=None``; ``redis_provider`` supplies credentials only
        and still requires a resolved URL) and is mutually exclusive with
        ``redis_client`` and ``redis_factory``.
    pg_conn_factory:
        A zero-arg async factory returning an ``asyncpg.Connection`` for the
        LISTEN/NOTIFY transport used by :meth:`watch_reclaims`. Mutually
        exclusive with ``listen_conn``. Takes precedence over ``dsn`` when
        set. Use this when you have no DSN (e.g. AAD-managed-identity auth)
        but still want the reclaim wake-up. TaskQ owns and closes the
        connection produced by the factory per ``watch_reclaims()`` call.
    listen_conn:
        A pre-constructed ``asyncpg.Connection`` for the LISTEN transport.
        Caller-owned; TaskQ does not close it. Mutually exclusive with
        ``pg_conn_factory``. Takes precedence over ``dsn`` when set. Use
        this to share a dedicated LISTEN conn across callers.
    poll_timeout:
        Maximum seconds to wait between transport wakeups before re-fetching
        job state. Defaults to ``30.0``. :meth:`stream` on Postgres alone
        has no wakeups and polls every ``min(poll_timeout, 0.5)`` seconds
        (never below 0.1 s, jittered ±20%).
    reload_interval:
        Seconds between automatic :meth:`reload_credentials` rebuilds of
        every factory-built resource (``pool_factory`` / ``pg_provider`` /
        ``redis_factory`` / ``redis_provider``); the client-side
        ``TASKQ_RELOAD_INTERVAL``. When ``None`` (the default) the cadence is
        derived from the lease a PG provider grants - a Vault dynamic
        credential is rebuilt at half its lease TTL (see
        :class:`taskq.auth.ReloadSchedule`) - and a factory whose credential
        carries no lease is never rebuilt automatically (token providers
        refresh per connection and need no rebuild, so a Redis-only client
        rotates on ``reload_interval`` alone).
        The rotation runs as a background task for the life of the client;
        a rebuild that fails leaves the live resources serving and is retried
        on the next tick. Without any factory it is **Rejected** (a
        ``ValueError`` at construction): ``dsn=``, ``pool=`` and
        ``redis_client=`` alone have nothing to rebuild from. Mutually
        exclusive with ``reload_schedule``.
    reload_schedule:
        The :class:`~taskq.auth.ReloadSchedule` the ``pg_provider`` sugar's
        factory records each issued credential on, shared verbatim: the
        client reads that exact instance for its rotation cadence instead
        of wrapping it in a second schedule. Requires ``pg_provider`` - an
        opaque ``pool_factory`` declares its own schedule (see
        :func:`taskq.auth.reload_schedule_of`) - and is mutually exclusive with
        ``reload_interval``, because the schedule carries its own ``configured``
        interval. The declaration is adopted when ``reload_interval`` is absent
        or matches its ``configured`` value; a conflicting interval wins and
        warns when it discards a capped ceiling.
        A ``TypeError`` at construction for anything that is not a
        ``ReloadSchedule``.
    lifecycle_kwargs:
        A zero-arg callable returning the pool lifecycle kwargs
        (:func:`taskq.connections.pool_lifecycle_kwargs`), forwarded to the
        ``pg_provider`` sugar's factory and invoked per pool build, so the
        idle-lifetime jitter spreads reloaded replacements instead of
        reusing one draw. Defaults to the settings-derived lifecycle bounds.
        Requires ``pg_provider`` (a ``ValueError`` otherwise) - an opaque
        ``pool_factory`` owns its own pool knobs - and a ``TypeError`` at
        construction when it is not callable.
    reclaim_event_visibility_delay:
        Overrides the margin :meth:`watch_reclaims` and
        :meth:`watch_events` assume between a ``job_events`` writer's
        INSERT and its COMMIT (see
        :data:`taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY`, default
        2s). It is passed through to the constructed backend as the
        default for ``poll_reclaim_events`` (where it also bounds the
        NOTIFY catch-up retry), ``poll_job_events``, and
        ``latest_event_id``. Must match
        whatever margin the worker fleet's sweep-adjacent backend uses:
        the margin's correctness depends on writer transaction duration,
        not reader preference, so a client that widens it alone only
        silences the gap detection on itself.
        ``None`` (the default) uses the shipped constant.
    settings:
        The client's configuration as a loaded
        :class:`~taskq.settings.TaskQSettings` (a
        :class:`~taskq.settings.WorkerSettings` keeps its ``queues`` and
        ``queues_strict`` semantics) or a mapping of client settings field
        names to values, for embedders that must not configure themselves
        through process-global environment variables. Omit it (the default)
        to keep the environment/``.env`` cascade the client has always read.
        A supplied object is snapshotted and validated once at construction -
        an unloaded settings instance (or an argument that is neither a
        settings instance nor a mapping) fails here, and a mapping also
        fails on an unknown field or a field this constructor does not read
        (such as ``admin_port``) - and every later :meth:`open`, retry, and
        reopen reuses that snapshot without reading the environment or
        ``.env`` files again. The caller's instance is never mutated. It
        supplies the connection source (its explicitly configured, resolved
        pooled DSN stands in for ``dsn`` when no explicit source is given;
        otherwise construction refuses the localhost model default), the
        default ``schema``, and the Redis configuration; each explicit
        argument wins over its settings counterpart, and a ``redis_client``,
        a ``redis_factory`` or ``enable_redis=False`` suppresses the
        settings' Redis configuration.
        Non-client fields carried on a loaded instance (such as
        ``admin_port``, ``reload_interval``, and ``pg_credential_provider``)
        are ignored here - pass ``reload_interval=`` and ``pg_provider=``
        for client credential rotation.
    """

    def __init__(
        self,
        *,
        dsn: str | None = None,
        pool: "asyncpg.Pool | None" = None,
        pool_factory: "PoolFactory | None" = None,
        pg_provider: "PgCredentialProvider | None" = None,
        close_pg_provider: bool = False,
        schema: str | None = None,
        min_pool_size: int = 1,
        max_pool_size: int = 5,
        redis_url: str | None = None,
        redis_client: Any | None = None,
        redis_factory: "RedisFactory | None" = None,
        redis_provider: "RedisCredentialProvider | None" = None,
        close_redis_provider: bool = False,
        enable_redis: bool = True,
        lazy_redis_open: bool = False,
        redis_protocol: "RedisProtocol | None" = None,
        pg_conn_factory: "ConnFactory | None" = None,
        listen_conn: "asyncpg.Connection | None" = None,
        poll_timeout: float = 30.0,
        reclaim_event_visibility_delay: timedelta | None = None,
        reload_interval: float | None = None,
        reload_schedule: "ReloadSchedule | None" = None,
        lifecycle_kwargs: "Callable[[], PoolLifecycleKwargs] | None" = None,
        settings: "TaskQSettings | Mapping[str, str | None] | None" = None,
    ) -> None:
        # Ownership and Redis-decision flags first, before any other
        # resolution: a truthy non-bool must never silently transfer a
        # provider's teardown to this client, an opt-in with no provider behind
        # it is a misconfiguration rather than a no-op, and a Redis decision
        # (the opt-out, or deferring the owned open) beside an argument that
        # contradicts it is refused by name.
        if not isinstance(close_pg_provider, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime boundary guard; untyped truthy values must not silently transfer ownership.
            raise TypeError(
                f"TaskQ 'close_pg_provider' must be a bool, got {type(close_pg_provider).__name__}"
            )
        if not isinstance(close_redis_provider, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: runtime boundary guard; untyped truthy values must not silently transfer ownership.
            raise TypeError(
                f"TaskQ 'close_redis_provider' must be a bool, got {type(close_redis_provider).__name__}"
            )
        if not isinstance(enable_redis, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the annotation is caller guidance, not a runtime gate; an untyped ``enable_redis=1`` must be refused rather than silently read as a decision.
            # Why strict: ``enable_redis=1`` or a truthy string would opt in
            # or out silently, and the whole point of the argument is an
            # explicit, reviewable decision.
            raise TypeError(
                f"TaskQ 'enable_redis' must be a bool, got {type(enable_redis).__name__}"
            )
        if not isinstance(lazy_redis_open, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the annotation is caller guidance, not a runtime gate; an untyped ``lazy_redis_open=1`` must be refused rather than silently read as a decision.
            # Why strict: the flag decides whether an unreachable broker can
            # fail the open, which must be an explicit, reviewable decision.
            raise TypeError(
                f"TaskQ 'lazy_redis_open' must be a bool, got {type(lazy_redis_open).__name__}"
            )
        if lazy_redis_open and redis_client is not None:
            # Why refused: TaskQ never initializes a caller-owned handle, so
            # there is no eager step here for the flag to defer.
            raise ValueError(
                "TaskQ 'lazy_redis_open=True' cannot be combined with 'redis_client': "
                "a caller-owned Redis client is never initialized by TaskQ"
            )
        if not enable_redis:
            # The opt-out is exclusive with every other Redis-declaring
            # argument: passing one contradicts the decision, so refusing it
            # here beats silently dropping half the caller's configuration.
            conflicting = [
                name
                for name, value in (
                    ("redis_url", redis_url),
                    ("redis_client", redis_client),
                    ("redis_factory", redis_factory),
                    ("redis_provider", redis_provider),
                    ("redis_protocol", redis_protocol),
                    ("close_redis_provider", True if close_redis_provider else None),
                    ("lazy_redis_open", True if lazy_redis_open else None),
                )
                if value is not None
            ]
            if conflicting:
                raise ValueError(
                    "TaskQ 'enable_redis=False' cannot be combined with "
                    f"{', '.join(conflicting)}: it opts the client out of Redis"
                )
        if close_pg_provider and pg_provider is None:
            raise ValueError("TaskQ 'close_pg_provider=True' requires 'pg_provider'")
        if close_redis_provider and redis_provider is None:
            raise ValueError("TaskQ 'close_redis_provider=True' requires 'redis_provider'")

        has_redis_factory = redis_factory is not None or redis_provider is not None
        _validate_credential_rotation(
            reload_interval=reload_interval,
            reload_schedule=reload_schedule,
            lifecycle_kwargs=lifecycle_kwargs,
            has_provider=pg_provider is not None,
            has_factory=pool_factory is not None or pg_provider is not None or has_redis_factory,
        )
        if pg_provider is not None and pool_factory is not None:
            raise ValueError("TaskQ accepts 'pg_provider' or 'pool_factory', not both")
        if pg_conn_factory is not None and listen_conn is not None:
            raise ValueError("TaskQ accepts 'pg_conn_factory' or 'listen_conn', not both")
        if redis_url is not None and redis_client is not None:
            raise ValueError("TaskQ accepts 'redis_url' or 'redis_client', not both")
        if redis_factory is not None and redis_provider is not None:
            raise ValueError("TaskQ accepts 'redis_factory' or 'redis_provider', not both")
        if redis_factory is not None and redis_client is not None:
            raise ValueError("TaskQ accepts 'redis_factory' or 'redis_client', not both")
        if redis_factory is not None and redis_url is not None:
            raise ValueError("TaskQ accepts 'redis_factory' or 'redis_url', not both")
        if redis_factory is not None and redis_protocol is not None:
            raise ValueError(
                "TaskQ 'redis_protocol' cannot be used with 'redis_factory': the factory "
                "owns the client's wire protocol"
            )
        if redis_provider is not None and redis_client is not None:
            raise ValueError("TaskQ accepts 'redis_provider' or 'redis_client', not both")
        if redis_url is not None and not redis_url.strip():
            # Why: dotenvmodel coerces "" to None for the optional field, so
            # the os.getenv(..., "") anti-pattern would pass the is-not-None
            # guard and silently disable Redis instead of failing at startup.
            raise ValueError("TaskQ 'redis_url' must be a non-empty URL or None")
        validated_redis_protocol = validate_redis_protocol(redis_protocol)
        if validated_redis_protocol is not None and redis_client is not None:
            raise ValueError(
                "TaskQ 'redis_protocol' cannot be used with caller-owned 'redis_client'"
            )

        # True when every connection the client will use came from a pool
        # TaskQ built itself, so its per-query bound is known here. A
        # caller-supplied pool or factory is caller-owned, its timeouts
        # are its choice, the same doctrine the worker applies.
        self._pool_bound_is_ours = pool is None and pool_factory is None
        caller_owned_connections = not self._pool_bound_is_ours

        # ONE resolution path for every accepted ``settings`` form and for the
        # env/.env cascade, shared with ``open()``. A supplied settings object
        # is snapshotted here (detached, zero env/dotfile reads), so every
        # later ``open()``, retry, and reopen reuses the same frozen values;
        # ``settings=None`` keeps its historical lazy resolution.
        # A caller-owned client, a credential-backed factory, and the explicit
        # opt-out all leave the settings' Redis configuration unused, so it
        # must not be validated: a malformed or unwanted endpoint a client
        # will never dial cannot reject it.
        suppress_redis = redis_client is not None or redis_factory is not None or not enable_redis
        # Only the credential-provider sugar resolves its broker endpoint at
        # construction, so only it reads the ambient Redis fields here.
        resolve_redis_from_env = settings is None and redis_provider is not None
        resolved: _ResolvedClientSettings | None = None
        if settings is not None:
            resolved = _resolve_client_settings(
                settings,
                dsn=dsn,
                schema=schema,
                redis_url=redis_url,
                redis_protocol=validated_redis_protocol,
                suppress_redis=suppress_redis,
                caller_owned_connections=caller_owned_connections,
            )
        elif resolve_redis_from_env:
            resolved = _resolve_client_settings(
                None,
                dsn=dsn,
                schema=schema,
                redis_url=redis_url,
                redis_protocol=validated_redis_protocol,
                suppress_redis=suppress_redis,
                caller_owned_connections=caller_owned_connections,
                resolve_redis_from_env=True,
            )
        # Only a caller-supplied settings object is snapshotted. The ambient
        # load above answers the Redis provider's endpoint now and is not
        # frozen, so ``open()`` keeps reading the environment as it always has.
        self._settings_snapshot: TaskQSettings | None = None
        if settings is not None:
            assert resolved is not None  # a supplied settings object always resolves one
            self._settings_snapshot = resolved.settings
        effective_dsn = dsn if resolved is None else resolved.dsn
        # A wire protocol needs a Redis client to configure: the explicit URL,
        # the settings', the credential-backed factory's, or none at all when
        # the client opted out of Redis.
        effective_redis_url = redis_url if resolved is None else resolved.redis_url
        effective_redis_protocol: RedisProtocol | None = (
            validated_redis_protocol if resolved is None else resolved.redis_protocol
        )
        if effective_redis_protocol is not None and effective_redis_url is None:
            raise ValueError(
                "TaskQ 'redis_protocol' requires 'redis_url': there is no Redis client to configure"
            )
        # A lazy open defers a step on a client TaskQ owns, so one must exist.
        # Checked after settings resolution (which is what supplies a supplied
        # object's URL) and before the provider sugar builds anything. A
        # ``redis_provider`` counts as a source here so its own, more specific
        # "requires 'redis_url'" refusal below still wins.
        owns_redis_source = (
            effective_redis_url is not None
            or redis_factory is not None
            or redis_provider is not None
        )
        if lazy_redis_open and not owns_redis_source:
            raise ValueError(
                "TaskQ 'lazy_redis_open=True' requires a Redis client TaskQ owns: pass "
                "'redis_url', configure a Redis URL on 'settings', or pass "
                "'redis_factory' or 'redis_provider'. A client with no Redis client has "
                "no eager open to defer."
            )
        # The endpoint whose TLS mode settings must validate even after the
        # provider sugar replaces the dialled DSN with its factory.
        self._settings_dsn = effective_dsn

        if pg_provider is not None:
            if effective_dsn is None:
                raise ValueError(
                    "TaskQ 'pg_provider' requires 'dsn', the provider issues a credential, "
                    "not a host. Pass 'pool_factory' instead when there is no DSN."
                )
            # Why here and not in open(): the factory is the single mechanism
            # (taskq.auth.make_pg_pool_factory, the same builder
            # build_worker_connections uses); pg_provider is sugar that
            # collapses into it, so everything downstream sees one code path.
            from taskq.auth import ReloadSchedule, make_pg_pool_factory

            # One settings object for every knob this factory needs: the TLS
            # mode, the statement cache the client pool inherits (the same
            # resolver the DSN pool below uses, so TASKQ_PG_IS_POOLED zeroes
            # it on the provider path too) and the lifecycle bounds. A
            # caller-supplied snapshot is that object; otherwise the same env
            # resolution open() runs reads them.
            if self._settings_snapshot is not None:
                overlay_settings = self._settings_snapshot
            else:
                overlay_settings = _resolve_client_settings(
                    None,
                    dsn=effective_dsn,
                    schema=schema,
                    redis_url=None,
                    redis_protocol=None,
                    suppress_redis=False,
                    caller_owned_connections=False,
                ).settings
            stmt_kwargs = statement_cache_kwargs(overlay_settings)
            # The client's rotation cadence and the factory's lease ledger are
            # ONE object: whatever the factory records, this client reads. The
            # caller's schedule (or the explicit interval) is passed down
            # verbatim rather than wrapped afterwards, so a capped schedule
            # keeps capping and a re-armed timer reads the same instance.
            declared_schedule = (
                reload_schedule
                if reload_schedule is not None
                else ReloadSchedule(configured=reload_interval)
            )
            pool_factory = make_pg_pool_factory(
                effective_dsn,
                pg_provider,
                init_size=min_pool_size,
                max_size=max_pool_size,
                # Provider-backed: 'auto' keeps the maintained floor at 0 so
                # idle connections keep rotating onto fresh credentials.
                pool_min_size=resolve_pool_min_size(
                    overlay_settings.pool_min_size, provider_backed=True
                ),
                # Same settings the pool below is built from: the factory and
                # the client must agree on the TLS mode.
                direct_tls=overlay_settings.pg_direct_tls,
                # Derived from the operator's lock budgets, not the bare
                # floor: the derivation reads the same values open()'s pools
                # will see.
                command_timeout=_client_pool_command_timeout_secs(overlay_settings),
                statement_cache_size=stmt_kwargs["statement_cache_size"],
                max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
                max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
                lifecycle_kwargs=(
                    lifecycle_kwargs
                    if lifecycle_kwargs is not None
                    else lambda: pool_lifecycle_kwargs(overlay_settings)
                ),
                init=pool_connection_init(
                    label="client",
                    keepalive=overlay_settings.pg_tcp_keepalive,
                    pooler=overlay_settings.pg_is_pooled,
                    probe_timeout=overlay_settings.pg_connect_timeout,
                ),
                reload_schedule=declared_schedule,
            )
            effective_dsn = None

        if redis_provider is not None:
            if effective_redis_url is None:
                raise ValueError(
                    "TaskQ 'redis_provider' requires 'redis_url': the provider issues a "
                    "credential, not a broker address. Pass 'redis_url' (and "
                    "'redis_protocol' when the broker needs one), set TASKQ_REDIS_URL "
                    "when settings=None, or pass 'redis_factory' when the factory "
                    "resolves its own endpoint."
                )
            from taskq.auth import make_redis_client_factory

            # The same collapse the pg_provider sugar performs: the provider is
            # sugar over the factory the worker fleet also builds, so every
            # downstream path sees one mechanism and the client's rotation has
            # one factory to re-invoke.
            redis_factory = make_redis_client_factory(
                effective_redis_url,
                redis_provider,
                protocol=effective_redis_protocol,
            )
            # The factory is the whole Redis configuration now: keeping the
            # endpoint here would build a second, static client at open().
            effective_redis_url = None

        sources = [
            name
            for name, v in (
                ("dsn", effective_dsn),
                ("pool", pool),
                ("pool_factory", pool_factory),
            )
            if v is not None
        ]
        if not sources:
            raise ValueError("TaskQ requires one of 'dsn', 'pool' or 'pool_factory'")
        if len(sources) > 1:
            raise ValueError(f"TaskQ accepts one of {sources!r}, not both")

        self._dsn = effective_dsn
        self._pool: "asyncpg.Pool | None" = pool  # noqa: UP037  # Why: asyncpg imported under TYPE_CHECKING; quotes required for runtime resolution.
        # Schema resolution keeps one source of truth with the worker and
        # CLI (the ``ui_serve`` idiom): an explicit argument wins, a supplied
        # settings object's ``schema_name`` comes next, otherwise the shared
        # configuration cascade decides: process environment, then the .env
        # cascade, then the model default, the same layers
        # WorkerSettings.load() reads (see _resolve_default_schema_name:
        # the value is validated alone, so an unrelated malformed TASKQ_*
        # var cannot break an embedder's constructor). Hardcoding
        # the default here splits that truth: TASKQ_SCHEMA_NAME honored by
        # the worker fleet but not by the client is a silent job-loss
        # vector (the enqueue succeeds into a schema no worker reads;
        # wait() reports only a bare timeout).
        if resolved is not None:
            self._schema = resolved.settings.schema_name
        elif schema is None:
            self._schema = _resolve_default_schema_name()
        else:
            self._schema = schema
        self._min_pool_size = min_pool_size
        self._max_pool_size = max_pool_size
        # Resolved at open() from the same settings load that sizes the
        # pool: the LISTEN connection must ride the same TLS mode as the
        # pool, never a split. False until open(); watch_reclaims runs
        # only on an opened client.
        self._pg_direct_tls = False
        # Resolved at open() with the TLS mode; the LISTEN connection must
        # carry the same socket policy as the pool.
        self._pg_tcp_keepalive = True
        # The LISTEN connection's per-host handshake bound, resolved at open
        # from the same settings load that sizes the pool.
        self._pg_connect_timeout = DEFAULT_PG_CONNECT_TIMEOUT
        # The per-query bound open() resolved for the pool it built, reused
        # by reload_credentials to bound the rotated pool's capability probe
        # with the same budget the open applied. None for a caller-owned
        # pool, whose timeout is its owner's choice.
        self._pool_command_timeout: float | None = None
        self._redis_url = effective_redis_url
        self._redis_protocol: RedisProtocol | None = effective_redis_protocol
        # The opt-out decision itself, kept because ``redis_configured`` answers
        # False both for an opted-out client and for a Redis-enabled client
        # nobody gave Redis configuration: only this flag tells an intentional
        # Postgres-only deployment apart from a miswiring.
        self._enable_redis: bool = enable_redis
        # Kept on the instance because the deferral is decided per ``open()``:
        # every open of this client (including a reopen after ``close()``)
        # skips the same eager step, while a rotation never does.
        self._lazy_redis_open: bool = lazy_redis_open
        self._redis_client: "redis_async.Redis | None" = redis_client  # type: ignore[type-arg]  # noqa: UP037  # Why: erasure boundary, redis_async is under TYPE_CHECKING; string annotation avoids runtime import. type-arg: redis-py stubs expose Redis as an unparameterised generic. The caller-supplied client is stored here and forwarded to JobsClient without entering it on the exit stack.
        self._redis_factory: RedisFactory | None = redis_factory
        # The live factory-built Redis client this client owns outright: the
        # only handle close() closes and reload_credentials() replaces. Never
        # registered on JobsClient's exit stack, which would grow with every
        # rotation and close the current generation a second time.
        self._owned_redis: redis_async.Redis | None = None  # type: ignore[type-arg]  # Why: erasure boundary, redis_async is under TYPE_CHECKING and redis-py stubs expose Redis as an unparameterised generic.
        self._pg_conn_factory = pg_conn_factory
        self._listen_conn = listen_conn
        self._poll_timeout = poll_timeout
        # Passed through as the constructed PostgresBackend's default for
        # poll_reclaim_events, poll_job_events, and latest_event_id. Must match the worker
        # fleet's margin: correctness depends on writer transaction duration,
        # not reader preference.
        self._reclaim_event_visibility_delay = reclaim_event_visibility_delay
        self._pool_factory = pool_factory
        # A pool TaskQ built (from a DSN or a factory) is TaskQ's to close; a
        # caller-supplied one never is. Same ownership rule as
        # taskq.connections.WorkerConnections.
        self._owns_pool = pool is None
        # Delegated provider teardown: the opted-in providers, deduplicated by
        # identity so one instance serving both stores is released once. The
        # lazy import keeps taskq.auth's provider machinery out of the import
        # graph for the clients that never opt in. A release method is
        # deliberately not required here: close_provider_bounded prefers
        # callable aclose, falls back to callable close, and treats neither as
        # a clean no-op.
        selected: list[object] = []
        if close_pg_provider and pg_provider is not None:
            selected.append(pg_provider)
        if close_redis_provider and redis_provider is not None:
            selected.append(redis_provider)
        if selected:
            from taskq.auth import dedup_providers_by_identity

            providers: tuple[object, ...] = tuple(dedup_providers_by_identity(selected))
        else:
            providers = ()
        self._provider_close_configured: bool = bool(providers)
        # Latched by close() before its first await, so a client that delegated
        # provider teardown serves exactly one lifecycle.
        self._provider_close_started: bool = False
        self._providers_pending_close: tuple[object, ...] = providers
        self._client: JobsClient | None = None
        self._actors_client: ActorsClient | None = None
        # Held so reload_credentials can swap the pool into the live backend
        # without reaching through the JobsClient into PostgresBackend._deps.
        self._deps: _ClientDeps | None = None
        self._reload_schedule = self._make_reload_schedule(
            pool_factory, redis_factory, reload_interval
        )
        self._reload_task: asyncio.Task[None] | None = None
        # Every tracked teardown: current and retired JobsClient, pool and Redis
        # drains, resources rolled back before publication, and provider closes.
        # They stay owned until their bounded close finishes, including when the
        # triggering caller is cancelled.
        self._drain_tasks: set[asyncio.Task[None]] = set()
        # Serializes reload_credentials: the scheduled rotation and an
        # explicit call racing each other would each build a pool and one
        # would close the other's fresh one.
        self._reload_lock = asyncio.Lock()

    @staticmethod
    def _make_reload_schedule(
        pool_factory: "PoolFactory | None",
        redis_factory: "RedisFactory | None",
        reload_interval: float | None,
    ) -> "ReloadSchedule | None":
        """The cadence the factory-built resources are rebuilt on, or ``None``
        when there is no factory to rebuild from.

        The PG factory's declared schedule (:func:`taskq.auth.reload_schedule_of`)
        is the factory's own lease ledger, so the client adopts that exact
        instance whenever it already carries this client's cadence - the
        ``pg_provider`` sugar builds its factory on
        ``ReloadSchedule(configured=reload_interval)`` (or the caller's
        ``reload_schedule=``), so one object serves both ends and no second
        schedule wraps it. An explicit ``reload_interval`` the declared
        schedule does not already carry wins outright instead: the wrapper's
        cadence is that interval alone, so a declared ``cap_by_lease``
        ceiling stops applying - :func:`taskq.auth.override_reload_schedule`
        warns for each discarded ceiling.

        A Redis factory declares no lease ledger of its own (a
        credential-backed client re-fetches its credential on every reconnect),
        so a Redis-only client rotates on ``reload_interval`` alone and a
        Redis-only client with no interval never rotates automatically.
        """
        if pool_factory is None and redis_factory is None:
            return None
        from taskq.auth import override_reload_schedule, reload_schedule_of

        declared = reload_schedule_of(pool_factory) if pool_factory is not None else None
        if declared is not None and (
            reload_interval is None or declared.configured == reload_interval
        ):
            return declared
        return override_reload_schedule(
            (declared,) if declared is not None else (), reload_interval, role="client"
        )

    # ── Lifecycle ──────────────────────────────────────────────────────────

    async def open(self) -> None:
        """Open the connection pool and prepare the client.

        Called automatically by ``__aenter__``. Safe to call explicitly
        for frameworks that manage lifecycle outside an ``async with`` block.
        Raises :class:`RuntimeError` if already open, or if this client
        delegated credential-provider teardown and was already closed: such a
        client serves exactly one lifecycle, because the providers it was given
        are released.

        A failed or cancelled open leaves nothing partially built behind:
        everything this call acquired drains before the providers it opted in to
        close, and the original exception or cancellation still propagates. A
        caller that wraps this in ``try: await client.open() finally: await
        client.close()`` is therefore safe: the second close releases nothing
        twice and joins any drain the cleanup left in flight. A later
        :meth:`open` on a client that delegated provider teardown raises
        :class:`RuntimeError`, because the released credential cannot serve a
        second lifecycle.
        """
        if self._client is not None:
            raise RuntimeError("TaskQ is already open")
        if self._provider_close_started:
            raise RuntimeError(
                "TaskQ cannot be opened after close() when credential-provider teardown "
                "is delegated; construct a new provider and TaskQ instance"
            )

        # Held outside the block below so the failure handler can release a
        # JobsClient that was built but never published: only its own exit stack
        # reaches the resources it opened.
        provisional_client: JobsClient | None = None
        try:
            # The fork guard pins this process as the resource owner before any
            # socket exists: the preload-in-master-then-fork embedding shape
            # (gunicorn --preload, a multiprocessing fork context) leaves every
            # child holding this pool's sockets, and the guard is what turns a
            # child's use of them from silent wire corruption into a typed
            # refusal. Idempotent; a no-op on platforms without fork.
            install_fork_guard()

            # Lazy imports keep the driver and backend plumbing out of the
            # module-level import graph so taskq.testing can be imported without
            # pulling in asyncpg.
            from taskq.auth import rollback_unpublished_lease
            from taskq.backend.clock import SystemClock
            from taskq.backend.postgres import PostgresBackend

            # The settings this client operates on. A caller-supplied settings
            # object was validated and snapshotted at construction, so this is a
            # zero-read lookup and an open/retry/reopen cycle cannot observe an
            # environment that moved underneath it. With no supplied settings the
            # env/.env cascade is resolved here, the historical layer timing, by
            # the same helper the constructor uses.
            if self._settings_snapshot is not None:
                settings = self._settings_snapshot
            else:
                settings = _resolve_client_settings(
                    None,
                    dsn=self._settings_dsn,
                    schema=self._schema,
                    redis_url=self._redis_url,
                    redis_protocol=self._redis_protocol,
                    suppress_redis=(
                        self._redis_client is not None
                        or self._redis_factory is not None
                        or not self._enable_redis
                    ),
                    caller_owned_connections=not self._pool_bound_is_ours,
                ).settings
            # The TLS mode the settings resolved: the pool below and the LISTEN
            # connection watch_reclaims opens must ride it identically, never a
            # split negotiation.
            self._pg_direct_tls = settings.pg_direct_tls
            self._pg_tcp_keepalive = settings.pg_tcp_keepalive
            self._pg_connect_timeout = settings.pg_connect_timeout

            # The per-query bound the enqueue lock budgets must fit inside,
            # derived before the pool is built: at the shipped defaults it is
            # exactly _CLIENT_POOL_COMMAND_TIMEOUT_SECS (the floor), and a
            # budget widened past its default re-derives the bound upward so
            # the widened server-side lock_timeout still fires first, the
            # clamp below then never silently caps an operator's widening.
            # Known only for pools TaskQ builds itself (the DSN pool below and
            # the pg_provider sugar's factory, which __init__ derived the same
            # way); a caller-supplied pool or factory is caller-owned, its
            # timeouts are its choice, and guessing one would clamp a budget
            # against a bound that is not there.
            pool_command_timeout = (
                _client_pool_command_timeout_secs(settings) if self._pool_bound_is_ours else None
            )

            # A pool built here is provisional until ``self._client`` is set below:
            # the open can still refuse it over the PostgreSQL floor, fail on Redis
            # setup, or be cancelled in between. The rejected pool is closed, and the
            # lease its factory recorded is rolled back with it, so a retried open
            # does not inherit a cadence from a pool nothing serves. Nothing is rolled
            # back after publication: the live pool's lease is the one in service.
            with rollback_unpublished_lease(self._pool_factory):
                pool = await self._build_opening_pool(
                    settings=settings, pool_command_timeout=pool_command_timeout
                )
                # The PostgreSQL floor, refused before anything is built on the
                # pool: the client's own statements assume PG 18+ SQL, so an older
                # server must fail the open as the version problem it is, naming
                # the upgrade path, not as the first enqueue's syntax error. The
                # probe costs no round-trip against a direct connection; a pooler
                # either strips the version metadata (costing the fallback one) or,
                # when the operator declared one, is asked outright. It is
                # nevertheless a bounded startup wait, including for a saturated
                # caller-owned pool.
                probe_timeout = (
                    pool_command_timeout
                    if pool_command_timeout is not None
                    else _CLIENT_POOL_COMMAND_TIMEOUT_SECS
                )
                self._pool_command_timeout = pool_command_timeout
                pg_capabilities = await self._probe_pg_floor(
                    pool,
                    prefer_sql=settings.pg_is_pooled,
                    probe_timeout=probe_timeout,
                    operation="open",
                )
                deps = _ClientDeps(
                    settings=_ClientSettings(
                        schema_name=self._schema,
                        # Clamped against the pool's own per-query bound: a budget
                        # the connection will not wait out cannot produce the typed
                        # refusal it exists for (see bounded_lock_budget_ms). The
                        # bound above was derived from these same budgets, so the
                        # clamp is the safety net that keeps the server-side
                        # lock_timeout first, not a silent cap on a widened budget.
                        # Pools the caller supplies keep their own timeouts, so
                        # their budgets stand as configured.
                        max_pending_lock_timeout_ms=bounded_lock_budget_ms(
                            settings.max_pending_lock_timeout_ms, pool_command_timeout
                        ),
                        unique_for_lock_timeout_ms=bounded_lock_budget_ms(
                            settings.unique_for_lock_timeout_ms, pool_command_timeout
                        ),
                        idempotency_lock_timeout_ms=bounded_lock_budget_ms(
                            settings.idempotency_lock_timeout_ms, pool_command_timeout
                        ),
                        schedule_drain_statement_timeout_ms=(
                            settings.schedule_drain_statement_timeout_ms
                        ),
                        pg_is_pooled=settings.pg_is_pooled,
                    ),
                    worker_pool=pool,
                    heartbeat_pool=pool,
                    pg_capabilities=pg_capabilities,
                )
                backend = PostgresBackend(
                    deps,
                    clock=SystemClock(),
                    cancellation_grace_period=timedelta(seconds=30),
                    cleanup_grace_period=timedelta(seconds=10),
                    reclaim_event_visibility_delay=(
                        self._reclaim_event_visibility_delay
                        if self._reclaim_event_visibility_delay is not None
                        else RECLAIM_EVENT_VISIBILITY_DELAY
                    ),
                )
                # The whole generation is built on locals and published below
                # in one await-free block: an observer (redis_client,
                # ping_redis(), redis_configured, pg_pool) sees either the
                # closed client or the complete one, never a half-open
                # generation whose Redis setup is still in flight.
                client = JobsClient(backend, settings=settings)
                provisional_client = client
                if self._redis_client is not None:
                    client._adopt_redis_client(self._redis_client)  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ owns the JobsClient lifecycle; a caller-owned client is adopted rather than opened so it never enters the exit stack close() unwinds.
                elif self._redis_factory is not None:
                    # Stored on self as it is built: close() is the one owner
                    # that releases this open's provisional resources, on the
                    # failure path below as much as on a normal close.
                    self._owned_redis = await self._build_owned_redis(
                        operation="open", eager_initialize=not self._lazy_redis_open
                    )
                    client._adopt_redis_client(self._owned_redis)  # pyright: ignore[reportPrivateUsage]  # Why: the factory client's ownership sits on TaskQ._owned_redis, so it must not enter the exit stack close() unwinds.
                elif self._redis_url is not None:
                    await client._open_redis(  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ owns the JobsClient lifecycle; _open_redis is the canonical hook for the owner to call after construction.
                        settings, eager_initialize=not self._lazy_redis_open
                    )
                actors = ActorsClient(pool, schema=self._schema)
                # Publication: every write here is synchronous, so no task can
                # observe a partially opened client.
                self._deps = deps
                self._actors_client = actors
                self._client = client
                provisional_client = None  # published: close() owns it now
                self._start_credential_rotation()
        except BaseException:
            # __aexit__ never runs when __aenter__ fails, so the failed or
            # cancelled open releases what it built here. An unpublished
            # JobsClient is drained through its own exit stack - a static-URL
            # Redis client it opened lives there and ``self._client`` cannot
            # reach it - and close() then releases every owned resource plus the
            # providers this client opted in to close, in that order. The
            # original exception (or cancellation) is preserved.
            if provisional_client is not None:
                self._spawn_drain(
                    self._close_jobs_client(provisional_client),
                    name="taskq.client.jobs_drain",
                )
            await self.close()
            raise

    async def _build_owned_redis(
        self,
        *,
        operation: Literal["open", "reload_credentials"],
        eager_initialize: bool = True,
    ) -> Any:
        """Build one factory-built Redis client, initialized eagerly by default.

        Bounded at both steps, like the pool factory open: an unbounded
        ``redis_factory()`` (the AAD token fetch lives inside it) or
        ``initialize()`` parks a client process that arms no watchdogs, with
        nothing to report it. ``initialize()`` is a real broker round trip only
        for a client that dials it (a single-connection client, a cluster); a
        pooled client's is a no-op and connects on first use, which is the
        handle shape TaskQ builds from a URL. ``eager_initialize=False`` skips it, the
        step ``open()`` defers for ``lazy_redis_open=True``; a rotation always
        passes ``True`` so a replacement is proven before publication. A client
        that fails its eager setup is closed here, so the caller never holds a
        broken handle; the caller owns the returned client once it returns.
        """
        factory = self._redis_factory
        assert factory is not None  # guarded by every call site
        consequence = (
            "The open fails loudly; nothing was built."
            if operation == "open"
            else "The live client is untouched and still serving."
        )
        bound = _RELOAD_FACTORY_TIMEOUT_SECS
        client: Any = None
        factory_deadline = asyncio.timeout(bound)
        try:
            async with factory_deadline:
                client = await factory()
        except BaseException as exc:
            if factory_deadline.expired():
                raise TimeoutError(
                    f"TaskQ.{operation}(): redis_factory did not return within {bound}s, "
                    "the credential provider behind it (e.g. a token endpoint) is "
                    f"black-holed. {consequence}"
                ) from exc
            raise
        if client is None:
            # Why refused: a factory that resolves to nothing would otherwise
            # be adopted as a configured handle. Eagerly that dies as a bare
            # AttributeError on initialize(); lazily nothing would ever probe
            # it, so the client would serve as if Redis were wired. Name the
            # broken factory contract instead.
            raise TypeError(
                f"TaskQ.{operation}(): redis_factory returned None, expected a "
                "redis.asyncio.Redis client"
            )
        if not eager_initialize:
            return client
        initialize_deadline = asyncio.timeout(bound)
        try:
            async with initialize_deadline:
                await client.initialize()
        except BaseException as exc:
            # Released behind a tracked, shielded drain: this runs on the
            # failure path of a call that may itself be cancelled, and a
            # cancelled caller must not take the close down with it.
            await self._await_drains(
                [
                    self._spawn_drain(
                        close_redis_bounded(client, "client", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.redis_drain",
                    )
                ]
            )
            if initialize_deadline.expired():
                raise TimeoutError(
                    f"TaskQ.{operation}(): the factory-built Redis client's initialize() "
                    f"did not complete within {bound}s, the broker is unreachable or "
                    f"black-holed. {consequence}"
                ) from exc
            raise
        return client

    def _spawn_drain(self, drain: Coroutine[Any, Any, None], *, name: str) -> asyncio.Task[None]:
        """Run one bounded close as a tracked background task.

        Tracked in :attr:`_drain_tasks` so :meth:`close` joins every close a
        cancelled rotation or a refused replacement left behind, and so a
        caller's cancellation never cancels the close itself.
        """
        task = asyncio.create_task(drain, name=name)
        self._drain_tasks.add(task)
        task.add_done_callback(self._drain_tasks.discard)
        return task

    @staticmethod
    async def _close_jobs_client(client: JobsClient) -> None:
        """Close the inner ``JobsClient`` with a log-and-continue teardown boundary.

        Unlike :func:`close_pool_bounded` and :func:`close_redis_bounded`,
        :meth:`JobsClient.close` unwinds its own exit stack and can raise.
        Logging here prevents :meth:`close`'s drain join from turning a
        teardown failure into silent success while keeping remaining drains
        running and preserving outer ``asyncio.CancelledError``.
        """
        try:
            await client.close()
        except Exception as exc:
            logger.warning(
                "client-teardown-close-error",
                error_type=type(exc).__name__,
                error=safe_exception_message(exc) or type(exc).__name__,
            )

    @staticmethod
    async def _await_drains(drains: Sequence[asyncio.Task[None]]) -> None:
        """Wait for tracked drains, shielding them from this caller's cancellation.

        The ordinary failure path does not return before the released
        resources are closed, while a cancelled caller leaves each close
        running and tracked for :meth:`close` to join. Drain exceptions are
        absorbed on purpose: the bounded close helpers report their own
        failures, and a drain must never replace the error that caused it.
        """
        await asyncio.gather(*(asyncio.shield(task) for task in drains), return_exceptions=True)

    async def _build_opening_pool(
        self, *, settings: "TaskQSettings", pool_command_timeout: float | None
    ) -> "asyncpg.Pool":
        """The pool :meth:`open` serves from: the factory's, or one from the DSN.

        Stored on ``self`` before the steps that can still refuse it, so a
        failure between here and publication releases it through :meth:`close`
        (which only closes pools TaskQ owns).
        """
        if self._pool is not None:
            return self._pool

        # Lazy import keeps asyncpg out of the module-level import graph so
        # taskq.testing can be imported without pulling in asyncpg.
        import asyncpg

        if self._pool_factory is not None:
            # Why bounded: this open runs before anything else exists
            # , no pool, no watchdog, so an unbounded factory call
            # (the aad first token fetch lives inside it) wedges the
            # client process forever with no signal.
            # _RELOAD_FACTORY_TIMEOUT_SECS is the same bound the
            # worker applies to its bootstrap factory calls
            # (worker/deps.py), not a second mechanism.
            try:
                self._pool = await asyncio.wait_for(
                    self._pool_factory(), timeout=_RELOAD_FACTORY_TIMEOUT_SECS
                )
            except TimeoutError as exc:
                raise TimeoutError(
                    f"TaskQ.open(): pool_factory did not return within "
                    f"{_RELOAD_FACTORY_TIMEOUT_SECS}s, the credential "
                    "provider behind it (e.g. a token endpoint) is "
                    "black-holed. The open fails loudly; nothing was "
                    "built."
                ) from exc
            return self._pool

        stmt_kwargs = statement_cache_kwargs(settings)
        created = await asyncpg.create_pool(
            dsn=self._dsn,
            command_timeout=pool_command_timeout,
            statement_cache_size=stmt_kwargs["statement_cache_size"],
            max_cached_statement_lifetime=stmt_kwargs["max_cached_statement_lifetime"],
            max_cacheable_statement_size=stmt_kwargs["max_cacheable_statement_size"],
            init=pool_connection_init(
                label="client",
                keepalive=settings.pg_tcp_keepalive,
                pooler=settings.pg_is_pooled,
                probe_timeout=settings.pg_connect_timeout,
            ),
            connection_class=guarded_connection_class(),
            **pool_lifecycle_kwargs(settings),
            **pool_size_kwargs(
                self._min_pool_size,
                self._max_pool_size,
                min_size=resolve_pool_min_size(settings.pool_min_size, provider_backed=False),
            ),
            **direct_tls_kwargs(settings.pg_direct_tls, dsn=self._dsn),
        )
        assert created is not None  # asyncpg returns None only for record_class paths
        self._pool = created
        return created

    def _start_credential_rotation(self) -> None:
        """Run :meth:`reload_credentials` on the client's :class:`ReloadSchedule`.

        Started only when there is a cadence to run: a factory-built resource
        whose schedule has an interval - ``reload_interval``, or a lease
        derived from the credential the PG factory was just granted in
        :meth:`open`. A token provider's pool and a Redis factory have no lease
        and rotate only when :meth:`reload_credentials` is called or an
        interval is configured. The task is owned by the
        client, cancelled in :meth:`close`, and replaced by
        :meth:`_rearm_credential_rotation` when an explicit rotation changes
        the cadence. Every caller stops an armed timer first, so one client
        never owns two.
        """
        schedule = self._reload_schedule
        if schedule is None or schedule.interval is None:
            return
        from taskq._reload_loop import run_reload_schedule

        logger.info(
            "client-credential-rotation-armed",
            reload_interval=schedule.interval,
            derived_from_lease=schedule.derived,
            lease_duration=schedule.lease_duration,
        )
        self._reload_task = asyncio.create_task(
            run_reload_schedule(
                schedule, self.reload_credentials, trigger=asyncio.Event(), role="client"
            ),
            name="taskq.client.credential_rotation",
        )

    async def _stop_credential_rotation(self) -> None:
        """Cancel and reap the scheduled rotation, leaving no timer behind.

        A no-op when nothing is armed, so the rotation's owner can call it on
        every path that ends or re-arms the cadence: :meth:`close` and
        :meth:`_rearm_credential_rotation`.
        """
        reload_task = self._reload_task
        self._reload_task = None
        if reload_task is not None:
            reload_task.cancel()
            await reap_cancelled_child(reload_task)

    async def _rearm_credential_rotation(self, previous_interval: float | None) -> None:
        """Restart the rotation timer when a rebuild changed the cadence.

        The scheduled loop re-reads :attr:`taskq.auth.ReloadSchedule.interval`
        for every wait, so its own rebuild needs nothing here. An explicit
        :meth:`reload_credentials` can install a pool whose lease tightens,
        relaxes, activates or clears the cadence while the loop is already
        parked on the superseded interval; restarting it is what makes the
        next rebuild due on the new one. Called under ``self._reload_lock``,
        so no other rotation can arm in between.
        """
        schedule = self._reload_schedule
        if schedule is None or schedule.interval == previous_interval:
            return
        try:
            await self._stop_credential_rotation()
        finally:
            # Publication already happened. If this caller is cancelled while
            # the old timer reaps, the live replacement still needs its timer.
            self._start_credential_rotation()

    async def close(self) -> None:
        """Close the client and release the resources TaskQ owns.

        Called automatically by ``__aexit__``. Safe to call explicitly.
        No-op once closed; a client that never opened still releases the
        providers whose teardown it was given. Detaches live handles before
        awaiting teardown so cancellation mid-close leaves a coherent closed
        state and, when provider teardown was not delegated, a subsequent
        :meth:`open` cleanly rebuilds owned resources. Every factory-built
        resource (the pool and the Redis client) is closed exactly once here;
        a factory-built pool's active lease is released too,
        so a schedule shared with other clients stops accounting for it.
        Caller-owned resources - a ``pool``, a ``redis_client``, and a
        ``pg_provider`` / ``redis_provider`` object the caller did not opt in
        to - are never closed; every resource TaskQ built (from a DSN, or
        through ``pool_factory`` / ``pg_provider`` / ``redis_factory`` /
        ``redis_provider``) is.

        Providers opted in with ``close_pg_provider`` / ``close_redis_provider``
        are released last, once every current and retired resource has drained,
        so no pool or Redis client still holds a credential the provider is
        about to release. Teardown prefers callable ``aclose`` and falls back
        to callable ``close``, offloading non-coroutine callables to a worker
        thread. Each close is bounded by ``CLOSE_TIMEOUT_SECS`` (which bounds
        the ``await``, not an in-flight synchronous thread call) and a failing
        or hung provider is logged (``provider-teardown-close-error`` /
        ``provider-teardown-close-timeout``, with ``offloaded=True`` when a
        worker-thread call outlived the deadline) rather than raised, without
        blocking its siblings. Repeated and concurrent calls release each
        provider once; cancelling a call leaves the in-flight drains tracked
        for a retry.

        The whole call is modelled by `worst_case_close_timeout` (6.0 s
        at the defaults, 11.0 s when provider teardown is delegated): size a
        host's outer lifespan or shutdown timeout above that with headroom,
        instead of capping it at ``CLOSE_TIMEOUT_SECS``. This is a model, not
        a wall-clock guarantee;
        [`taskq.client.worst_case_client_close_timeout`][taskq.client.worst_case_client_close_timeout]
        lists the exclusions. Calling it again after a failed `open()` already
        closed everything is safe and releases nothing a second time.
        """
        # Latched before any await: a close that is cancelled, and a retry close
        # racing this one, must both leave the client unable to open() again on
        # a released credential.
        if self._provider_close_configured:
            self._provider_close_started = True

        # Cancel the rotation before taking the lock, so a scheduled rebuild
        # already inside reload_credentials is cut instead of holding the lock
        # against this teardown.
        await self._stop_credential_rotation()
        pool: asyncpg.Pool | None = None
        try:
            async with self._reload_lock:
                # A reload that was in flight when the sweep above ran can have
                # re-armed the rotation after publishing its replacement. Stop it
                # before detaching anything; after detachment there is no await
                # until every owned close is tracked.
                await self._stop_credential_rotation()
                client = self._client
                self._client = None
                self._actors_client = None
                self._deps = None
                owned_redis = self._owned_redis
                self._owned_redis = None
                pool = self._pool if self._owns_pool else None
                if self._owns_pool:
                    self._pool = None
                if client is not None:
                    self._spawn_drain(
                        self._close_jobs_client(client),
                        name="taskq.client.jobs_drain",
                    )
                if owned_redis is not None:
                    self._spawn_drain(
                        close_redis_bounded(owned_redis, "client", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.redis_drain",
                    )
                if pool is not None:
                    # Why bounded: an enqueue in flight at close time can stall
                    # Pool.close() indefinitely against a dead PG.
                    self._spawn_drain(
                        close_pool_bounded(pool, "client", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.pool_drain",
                    )
            # One tracked set, two phases: every resource drain - current and
            # retired - settles to completion before a single provider close is
            # started, so no connection still in use loses its credential.
            # Cancelling during phase one leaves the providers pending for a
            # retry; cancelling during phase two leaves their shielded, tracked
            # drains joinable by that retry without a second invocation.
            while True:
                while pending := tuple(task for task in self._drain_tasks if not task.done()):
                    await self._await_drains(pending)
                providers, self._providers_pending_close = self._providers_pending_close, ()
                if not providers:
                    break
                for provider in providers:
                    self._spawn_drain(
                        close_provider_bounded(provider, "client", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.provider_drain",
                    )
        finally:
            if pool is not None:
                # A caller-supplied schedule can outlive this client and serve
                # others; a logically closed pool no longer caps their cadence.
                from taskq.auth import release_active_lease

                release_active_lease(self._pool_factory)

    async def reload_credentials(self) -> None:
        """Rebuild every factory-built resource and swap it in, live.

        The client-side counterpart of
        :func:`taskq.worker.deps.reload_credentials`, and the supported
        replacement for reaching into ``_pool`` / ``_client``: it invokes
        ``pool_factory`` and/or ``redis_factory`` (each fetches a fresh
        credential), atomically points every subsystem that holds one - the
        backend deps behind ``enqueue``/``get``/``list``/``cancel``, the
        :attr:`actors` client, the ``stream()`` poll, and :attr:`redis_client`
        / :meth:`ping_redis` - at the replacements, then closes the old ones
        with the same bounded drains used at ``close()``. An already-open
        ``stream()`` / ``progress_stream()`` Redis subscription follows the
        replacement too: its transport resolves the live handle per read
        cycle, so the retired generation's drain is a transparent
        resubscribe, not the end of the consumer's stream.

        A PG credential pair (a Vault lease) is rotated automatically on the
        client's :class:`~taskq.auth.ReloadSchedule` - ``reload_interval``
        when given, otherwise half the granted lease TTL. A Redis
        credential-backed client refreshes its credential per reconnect, so it
        rotates only on ``reload_interval`` or on this call. Either way this is
        the on-demand path: call it on any signal your issuer gives you, or to
        drop sessions opened under a revoked token. Concurrent calls (the
        scheduled rotation and an explicit one) are serialized.

        Raises :class:`~taskq.exceptions.ClientNotOpenError` (a
        :class:`RuntimeError` subclass) if the client is not open, or
        :class:`RuntimeError` if every resource is caller-owned - TaskQ must
        never close something it does not own, so the caller rotates that one
        itself.

        The rotation is all-or-nothing. If a factory fails, or a replacement
        pool stands in front of a server below TaskQ's PostgreSQL floor, the
        exception propagates and **the current generation is left untouched
        and serving**; the refused replacements are closed and any credential
        lease they recorded is rolled back. A transient token-endpoint outage,
        or a failover target the schema migrations cannot run on, must not turn
        into a client outage.

        An explicit call that installs a pool with a different cadence - the
        granted lease tightened, recovered, appeared or went away - re-arms
        the background rotation immediately, so the next scheduled rebuild is
        due on the new interval rather than the one the timer read before the
        replacement arrived.
        """
        from taskq.auth import rollback_unpublished_lease

        async with self._reload_lock:
            # close() may have won the lock while this call waited. Do not build
            # a replacement for a client that is no longer open.
            client = self._client
            deps = self._deps
            if client is None or deps is None:
                raise ClientNotOpenError(
                    "TaskQ is not open, call open() before reload_credentials()"
                )
            if self._pool_factory is None and self._redis_factory is None:
                raise RuntimeError(
                    "TaskQ.reload_credentials() requires 'pool_factory', 'pg_provider', "
                    "'redis_factory' or 'redis_provider'; a pool passed as 'pool=' or a "
                    "client passed as 'redis_client=' is caller-owned and must be "
                    "rotated by its owner."
                )
            # Old resources reachable by this rotation only: a Redis-only
            # rotation has no pool to replace and must never close the DSN pool
            # serving beside it (and vice versa).
            old_pool = self._pool if self._pool_factory is not None else None
            old_redis = self._owned_redis if self._redis_factory is not None else None
            schedule = self._reload_schedule
            interval_before = schedule.interval if schedule is not None else None
            new_pool: asyncpg.Pool | None = None
            new_redis: Any = None
            capabilities: PgCapabilities | None = None
            actors: ActorsClient | None = None
            # Everything the factories record from here until the replacements
            # are published belongs to resources that may still be refused (the
            # PostgreSQL floor probe) or abandoned (cancellation): roll it back
            # with them, so the serving generation's lease stands. Publication
            # ends the block - a drain of the old resources that is then
            # cancelled must keep the new generation's lease in effect.
            with rollback_unpublished_lease(self._pool_factory):
                try:
                    if self._pool_factory is not None:
                        new_pool, capabilities = await self._build_reloaded_pool(deps)
                    if self._redis_factory is not None:
                        # Eager regardless of ``lazy_redis_open``: a rotation
                        # must prove the replacement before publishing it, and
                        # open() already deferred any first-open validation.
                        new_redis = await self._build_owned_redis(
                            operation="reload_credentials", eager_initialize=True
                        )
                    if new_pool is not None:
                        # Construct every replacement before publication, inside
                        # the rollback boundary: a failure here drains both
                        # provisional resources and leaves the live generation alone.
                        actors = ActorsClient(new_pool, schema=self._schema)
                except BaseException:
                    # A refusal or cancellation before publication leaves the
                    # live generation serving. The provisional replacements
                    # leave behind tracked, shielded drains so a cancelled
                    # caller cannot cancel their close out from under them
                    # (close() joins anything still running).
                    provisional: list[asyncio.Task[None]] = []
                    if new_pool is not None:
                        provisional.append(
                            self._spawn_drain(
                                close_pool_bounded(new_pool, "client-reload", CLOSE_TIMEOUT_SECS),
                                name="taskq.client.pool_drain",
                            )
                        )
                    if new_redis is not None:
                        provisional.append(
                            self._spawn_drain(
                                close_redis_bounded(new_redis, "client-reload", CLOSE_TIMEOUT_SECS),
                                name="taskq.client.redis_drain",
                            )
                        )
                    await self._await_drains(provisional)
                    raise

                # Publication: every write below is synchronous, so a reader
                # observes the old generation or the whole new one.
                if new_pool is not None:
                    assert capabilities is not None  # built with every replacement pool
                    assert actors is not None  # constructed with every replacement pool
                    self._pool = new_pool
                    deps.worker_pool = new_pool
                    deps.heartbeat_pool = new_pool
                    deps.pg_capabilities = capabilities
                    self._actors_client = actors
                if new_redis is not None:
                    # Adopted on the live client rather than by replacing it:
                    # the JobsClient stays the one facade over a shared backend,
                    # so its capacity cache and any static-URL Redis client on
                    # its exit stack keep their owner across a rotation.
                    client._adopt_redis_client(new_redis)  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ owns the JobsClient lifecycle and the factory client it just installed.
                    self._owned_redis = new_redis

            drains: list[asyncio.Task[None]] = []
            # Start the tracked drains before re-arming: cancellation while
            # the old timer reaps must not strand the replaced resources open.
            if old_pool is not None:
                drains.append(
                    self._spawn_drain(
                        close_pool_bounded(old_pool, "client-reload", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.pool_drain",
                    )
                )
            if old_redis is not None:
                drains.append(
                    self._spawn_drain(
                        close_redis_bounded(old_redis, "client-reload", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.redis_drain",
                    )
                )

            # A rotation this client's own timer started re-reads the cadence on
            # its next wait; only an explicit call has to restart a loop parked
            # on the interval it read before the replacement's lease arrived.
            if asyncio.current_task() is not self._reload_task:
                await self._rearm_credential_rotation(interval_before)

            if drains:
                # Why bounded: an enqueue in flight on the old pool, or a wedged
                # broker on the old Redis client, can stall close() indefinitely.
                # Shielded so cancelling the reload cannot orphan them; close()
                # joins any drain still outstanding.
                await self._await_drains(drains)

    async def _build_reloaded_pool(
        self, deps: _ClientDeps
    ) -> tuple["asyncpg.Pool", PgCapabilities]:
        """Build and floor-probe one replacement pool for a rotation.

        Built before anything is swapped, so a factory failure or a server
        below TaskQ's floor leaves the live pool in place (see
        :meth:`reload_credentials`). Why bounded: a hung token endpoint must
        fail the rotation loudly, never wedge the client, the same bound the
        worker's reload applies to its identical factory calls.
        """
        factory = self._pool_factory
        assert factory is not None  # guarded by the call site
        try:
            new_pool = await asyncio.wait_for(factory(), timeout=_RELOAD_FACTORY_TIMEOUT_SECS)
        except TimeoutError as exc:
            raise TimeoutError(
                f"TaskQ.reload_credentials(): pool_factory did not return "
                f"within {_RELOAD_FACTORY_TIMEOUT_SECS}s, the live pool is "
                "untouched and still serving. Check the credential provider "
                "behind TaskQ 'pool_factory'."
            ) from exc

        # The rotated pool may reach a different server (a failover target, a
        # cluster rolled back a major), so its capabilities are re-probed
        # before it is published: the client's statements assume PG 18+ SQL,
        # and the old answer describes the server the OLD pool reached. A
        # refused replacement is closed behind a tracked drain rather than
        # inline, so a cancelled rotation cannot leak it.
        try:
            capabilities = await self._probe_pg_floor(
                new_pool,
                prefer_sql=deps.settings.pg_is_pooled,
                probe_timeout=self._capability_probe_timeout(),
                operation="reload_credentials",
            )
        except BaseException:
            await self._await_drains(
                [
                    self._spawn_drain(
                        close_pool_bounded(new_pool, "client-reload", CLOSE_TIMEOUT_SECS),
                        name="taskq.client.pool_drain",
                    )
                ]
            )
            raise
        return new_pool, capabilities

    async def __aenter__(self) -> "TaskQ":
        await self.open()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    # ── Internal ───────────────────────────────────────────────────────────

    def _capability_probe_timeout(self) -> float:
        """The bound one capability probe waits for its checkout.

        The same budget the pool was built with, so a widened operator
        budget does not leave the probe capped below it; a caller-owned
        pool states no timeout of its own, and the client's floor applies.
        """
        return (
            self._pool_command_timeout
            if self._pool_command_timeout is not None
            else _CLIENT_POOL_COMMAND_TIMEOUT_SECS
        )

    async def _probe_pg_floor(
        self,
        pool: "asyncpg.Pool",
        *,
        prefer_sql: bool,
        probe_timeout: float,
        operation: str,
    ) -> PgCapabilities:
        """Check *pool* out once and refuse a server below TaskQ's floor.

        :param prefer_sql: ask the server for its version instead of reading
            the startup packet's (see ``probe_pg_capabilities``); set when the
            operator declared the DSN to sit behind a pooler.
        :param operation: the failing call's own name for the timeout message,
            so a rotation timeout is not reported as an open failure.
        """
        try:
            async with asyncio.timeout(probe_timeout):
                async with _bounded_checkout(pool, "pg-capabilities") as caps_conn:
                    return require_supported_pg(
                        await probe_pg_capabilities(caps_conn, prefer_sql=prefer_sql)
                    )
        except TimeoutError as exc:
            raise TimeoutError(
                f"TaskQ.{operation}(): PostgreSQL capability probe timed out after "
                f"{probe_timeout}s; check the server or pooler connection, then retry."
            ) from exc

    def _require_open(self) -> JobsClient:
        if self._client is None:
            raise _not_open_error()
        return self._client

    # ── Actor configuration ────────────────────────────────────────────────

    @property
    def actors(self) -> ActorsClient:
        """Actor configuration client, list, get, set capacity, deregister.

        Raises :class:`~taskq.exceptions.ClientNotOpenError` (a
        :class:`RuntimeError` subclass) if called before ``open()`` or outside
        an ``async with`` block.
        """
        if self._actors_client is None:
            raise _not_open_error()
        return self._actors_client

    @property
    def backend(self) -> Backend:
        """The Postgres :class:`Backend` this client built, read-only.

        The seam a host that embeds the admin UI needs: ``create_router``
        takes the backend verbatim (``backend=tq.backend``) so the admin
        portal's backend-mediated mutations (job cancel, job retry,
        schedule run-now) serve from the same backend the trigger app
        enqueues through, instead of the 503 "not configured" the router
        answers when it has none. Raises
        :class:`~taskq.exceptions.ClientNotOpenError` (a :class:`RuntimeError`
        subclass) if called before ``open()`` or outside an ``async with``
        block, like the other accessors.
        """
        return self._require_open().backend

    @property
    def schema(self) -> str:
        """The PostgreSQL schema this client was configured with.

        Readable before ``open()`` (and always): an embedder composes
        the admin UI's schema argument from it before any connection
        exists.
        """
        return self._schema

    @property
    def pg_pool(self) -> "asyncpg.Pool":
        """The live PostgreSQL pool, read-only.

        Returns the pool currently serving: :meth:`reload_credentials`
        swaps ``self._pool`` for the rebuilt one before closing the old
        pool, so a read immediately after rotation observes the
        replacement, never the closed pool. Raises
        :class:`~taskq.exceptions.ClientNotOpenError` (a :class:`RuntimeError`
        subclass) if called before ``open()`` or after ``close()``.
        """
        self._require_open()
        pool = self._pool
        # open() builds the pool before publishing the client and close()
        # clears the client first, so an open client always has one. A guard
        # rather than an assert: under -O an assert would hand back a None
        # typed as Pool (TaskQSettings.resolved_pg_dsn_direct's pattern).
        if pool is None:  # pragma: no cover - an open client always has a pool
            raise RuntimeError(
                "TaskQ.pg_pool read no pool on an open client; open() builds the "
                "pool before publishing the client and close() clears the client "
                "first, so this is a TaskQ lifecycle bug."
            )
        return pool

    @property
    def redis_client(self) -> Any | None:
        """The live Redis client, or ``None`` when Redis is unconfigured.

        Delegates to the open :class:`JobsClient` (no second copy of the
        handle), so it observes a caller-supplied ``redis_client``, the one
        ``open()`` builds from ``redis_url``, and the live client a
        ``redis_factory`` / ``redis_provider`` rotation installed. Raises
        :class:`~taskq.exceptions.ClientNotOpenError` (a :class:`RuntimeError`
        subclass) if called before ``open()`` or after ``close()``.
        """
        return self._require_open().redis_client

    @property
    def redis_configured(self) -> bool:
        """Whether a Redis client is configured on this client.

        Zero I/O, and usable before :meth:`open` (it reads the
        constructor's ``redis_client=`` / ``redis_factory=`` /
        ``redis_provider=`` / ``redis_url=``)
        and after — once open it reflects the live :class:`JobsClient`'s
        configuration. A configuration predicate, not a health check:
        ``True`` does not imply the broker is reachable, and after
        :meth:`close` it still reports the constructor's configuration.
        Use :meth:`ping_redis` for reachability.
        """
        if self._client is not None:
            return self._client.redis_configured
        return (
            self._redis_client is not None
            or self._redis_factory is not None
            or self._redis_url is not None
        )

    @property
    def worst_case_close_timeout(self) -> float:
        """Modelled worst-case tail of `close()`, in seconds.

        ``close()`` drains the resources it built (concurrently), then
        releases the providers whose teardown it was given (concurrently),
        each bounded by ``CLOSE_TIMEOUT_SECS``. The pool's terminate path
        adds the asyncpg maintenance drain on top, so a client that delegated
        no provider teardown models 6.0 s, and one that delegated either or
        both providers models 11.0 s (they close together, so delegating both
        is not a third phase). A caller-supplied ``pool`` is never closed, so
        a client that owns no pool models one second more than its close can
        spend.

        Readable before `open()`, while open, and after `close()`: it
        derives from the constructor's ``close_pg_provider`` /
        ``close_redis_provider`` opt-ins, not from live handles. Size an outer
        lifespan or shutdown timeout at ``worst_case_close_timeout +
        headroom``; any outer cap below this value can cancel the pool
        maintenance drain or the provider phase mid-flight.

        A model, not a wall-clock guarantee: see
        [`taskq.client.worst_case_client_close_timeout`][taskq.client.worst_case_client_close_timeout]
        for the arithmetic (usable before a client exists) and the canonical
        exclusion list, including pre-publication scheduled-rotation cleanup
        (up to one additional pool-close bound before phase one starts if close
        lands mid-rotation), concurrent explicit `reload_credentials()` calls,
        active stream cleanup, and offloaded sync provider closes.
        """
        return worst_case_client_close_timeout(
            close_providers=self._provider_close_configured,
        )

    async def ping_redis(self, *, timeout: float = 2.0) -> bool:  # noqa: ASYNC109  # Why: timeout is part of the public API contract; the probe runs under asyncio.timeout internally
        """Probe broker connectivity with one bounded ``PING``.

        Uses the open :class:`JobsClient`'s Redis handle (no second
        copy), so it observes a caller-supplied ``redis_client``, the one
        :meth:`open` builds from ``redis_url``, and the live client a
        ``redis_factory`` / ``redis_provider`` rotation installed.
        Returns ``bool(result)`` — ``True`` on ``PONG`` —
        within ``timeout`` seconds. Raises :class:`ValueError` for a
        ``timeout`` that cannot bound the probe (``bool``, non-numeric,
        ``nan``, ``inf``, ``<= 0``),
        :class:`~taskq.exceptions.ClientNotOpenError` (a
        :class:`RuntimeError` subclass) if called before :meth:`open` or
        after :meth:`close`, :class:`RuntimeError` when Redis is
        unconfigured (never ``False`` — guard with
        :attr:`redis_configured` instead), a chained
        :class:`TimeoutError` when the probe exceeds the budget, and
        propagates driver errors and :class:`asyncio.CancelledError`
        unchanged. Never closes or replaces the client, and never calls
        ``initialize()`` itself; a lazily opened handle may initialize on
        this first command through the driver.
        """
        return await ping_redis_bounded(
            self._require_open().redis_client, timeout=timeout, source=type(self).__name__
        )

    # ── Job operations ─────────────────────────────────────────────────────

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
        """Enqueue a job and return a typed handle.

        The actor's name is not validated against the registration table
        at enqueue time (any ``ActorRef`` is accepted, the same
        defer-to-fire-time doctrine ``create_schedule`` applies): a
        ref whose actor no worker declares enqueues successfully and the
        job is parked at the snooze cadence by every worker that claims
        it (``released_reason: "actor-not-found"``, the stranded-jobs
        detector surfaces it) rather than being refused here. See
        :meth:`JobsClient.enqueue` for the full enqueue contract:
        dedup, ``max_pending``, and idempotency semantics.

        Pass ``durable=False`` with an explicit ``queue=`` to keep
        first-placement-only semantics instead of a durable queue override.
        Passing a non-``bool`` ``durable`` raises ``TypeError`` before any
        backend I/O; omitting ``queue`` ignores ``durable``.

        Pass ``allow_unregistered=True`` to bypass ``TASKQ_QUEUES_STRICT``
        for a genuinely dynamic queue name on this call (the unserved-queue
        diagnostic warning still fires).

        Pass ``connection=`` (an ``asyncpg.Connection`` or a pool-acquired
        ``PoolConnectionProxy``) to execute the
        job INSERT on that caller-managed connection so the job commits or
        rolls back atomically with surrounding domain writes (and wake
        notifications fire only on COMMIT). One connection carries one
        in-flight unit of work; an overlapping TaskQ write raises
        :class:`~taskq.exceptions.ConcurrentConnectionError`. See
        :meth:`JobsClient.enqueue` for advisory-lock, savepoint, and
        bare-connection details.

        Pass ``acquire_timeout=`` to bound the backend pool checkouts for this
        enqueue, including a cold or stale actor-config refresh (finite positive seconds).
        It is mutually exclusive with ``connection=``.

        ``schedule_to_close`` (absolute datetime) is deprecated, it crosses
        clock domains (the app clock that produced it vs the database clock
        that evaluates it).  Declare ``retry.time_budget`` on the actor
        instead; the interval form is anchored to the database clock.
        """
        return await self._require_open().enqueue(
            ref,
            payload,
            queue=queue,
            durable=durable,
            allow_unregistered=allow_unregistered,
            scheduled_at=scheduled_at,
            priority=priority,
            schedule_to_close=schedule_to_close,
            start_to_close=start_to_close,
            heartbeat_timeout=heartbeat_timeout,
            identity_key=identity_key,
            fairness_key=fairness_key,
            idempotency_key=idempotency_key,
            idempotency_scope=idempotency_scope,
            trace_id=trace_id,
            span_id=span_id,
            metadata=metadata,
            tags=tags,
            connection=connection,
            acquire_timeout=acquire_timeout,
        )

    async def resolve_actor_queue(self, ref: ActorRef[Any, Any]) -> str:
        """Resolve *ref*'s stored queue strictly, failing closed when unavailable.

        Delegates to :meth:`JobsClient.resolve_actor_queue`; see its contract.
        """
        return await self._require_open().resolve_actor_queue(ref)

    async def enqueue_batch[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        *,
        batch_id: UUID | None = None,
        connection: "ConnLike | None" = None,
        failure_policy: BatchFailurePolicy | None = None,
        finalizer: EnqueueItem[Any] | None = None,
    ) -> BatchHandle[R]:
        """Enqueue multiple jobs in a single batched INSERT.

        Delegates to :meth:`JobsClient.enqueue_batch`; see its docstring
        for validation rules and idempotency-key collision semantics.
        """
        return await self._require_open().enqueue_batch(
            items,
            batch_id=batch_id,
            connection=connection,
            failure_policy=failure_policy,
            finalizer=finalizer,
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
        """Enqueue jobs from an iterable in chunks.

        Delegates to :meth:`JobsClient.enqueue_batch_streaming`; see its
        docstring for chunk_size validation and streaming semantics.
        """
        return await self._require_open().enqueue_batch_streaming(
            items,
            batch_id=batch_id,
            connection=connection,
            failure_policy=failure_policy,
            finalizer=finalizer,
            chunk_size=chunk_size,
        )

    async def get_batch(self, batch_id: UUID) -> BatchRow | None:
        """Fetch the current batch row by ID.

        Delegates to :meth:`JobsClient.get_batch`: a primary-key read of
        the ``batches`` table, ``None`` when no current row exists.
        Plain batches never write a row and pruning deletes completed
        rows, so ``None`` does not prove the batch never existed.
        """
        return await self._require_open().get_batch(batch_id)

    async def lookup_batch(
        self,
        batch_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> BatchLookup:
        """Report what retained evidence exists for *batch_id*.

        Delegates to :meth:`JobsClient.lookup_batch`; see it for the full
        contract (the managed row, the live and archive member tiers, the
        not-retained result, and the eager timeout validation).
        """
        return await self._require_open().lookup_batch(batch_id, timeout=timeout)

    async def list_batches(
        self,
        filter: BatchFilter,
    ) -> builtins.list[BatchSummary]:
        """List batches matching *filter*, returning :class:`BatchSummary` objects.

        Delegates to :meth:`JobsClient.list_batches`.
        """
        return await self._require_open().list_batches(filter)

    async def enqueue_batch_fast(
        self,
        items: builtins.list[EnqueueItem[Any]],
        *,
        batch_id: UUID | None = None,
        connection: "ConnLike | None" = None,
    ) -> int:
        """Enqueue jobs via COPY FROM protocol for maximum throughput.

        Delegates to :meth:`JobsClient.enqueue_batch_fast`; see its
        docstring for tradeoffs vs the regular :meth:`enqueue_batch`.
        """
        return await self._require_open().enqueue_batch_fast(
            items,
            batch_id=batch_id,
            connection=connection,
        )

    async def get[R: BaseModel | None](
        self,
        job_id: JobId,
        *,
        result_adapter: TypeAdapter[R] | None = None,
    ) -> JobHandle[R] | None:
        """Look up a job by id. Returns ``None`` when the job does not exist.

        Delegates to :meth:`JobsClient.get` (jobs table first, then the
        archive tier; ``None`` means the id lives in neither). The
        ``result_adapter`` default and its status-only-idiom rationale are
        documented there.
        """
        return await self._require_open().get(job_id, result_adapter=result_adapter)

    async def get_row(self, job_id: JobId) -> JobRow | None:
        """Look up a job by id and return the raw ``JobRow``, no handle.

        Delegates to :meth:`JobsClient.get_row`: one backend read (hot
        ``jobs`` table first, the ``jobs_archive`` fallback with
        ``archived=True`` on an archive hit), ``None`` when the row is
        in neither retained tier, mirroring :meth:`get`'s contract
        without the handle machinery.
        """
        return await self._require_open().get_row(job_id)

    async def list(self, filter: JobFilter) -> JobPage:
        """List jobs matching *filter*, returning a :class:`JobPage`.

        Delegates to :meth:`JobsClient.list`, note ``filter.unfinished``
        selects by terminality ('not yet finished'), not by execution
        status ('currently executing').  See :class:`JobFilter`.
        """
        return await self._require_open().list(filter)

    async def get_job_tree(
        self,
        job_id: JobId | UUID | str,
        *,
        max_ancestor_depth: int = DEFAULT_MAX_ANCESTOR_DEPTH,
        max_depth: int = DEFAULT_MAX_DEPTH,
        max_nodes: int = DEFAULT_MAX_NODES,
    ) -> JobTreeView | None:
        """Return the bounded lineage tree for *job_id* via :class:`JobInspector`."""
        return await self._require_open().get_job_tree(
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
        """Return a bounded page of direct child jobs for *job_id*."""
        return await self._require_open().list_children(job_id, cursor=cursor, limit=limit)

    async def list_decisions(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | None = None,
        limit: int = DEFAULT_DECISION_LIMIT,
    ) -> DecisionPage:
        """Return a bounded page of decision records for *job_id*."""
        return await self._require_open().list_decisions(job_id, cursor=cursor, limit=limit)

    async def backpressure(
        self,
        queues: Sequence[str],
        *,
        parent_id: "JobId | None" = None,
    ) -> BackpressureSnapshot:
        """Read the submit path's backpressure state for *queues*.

        Delegates to :meth:`JobsClient.backpressure`; see it for the
        full contract (the depth/cap/children halves, the fail-open
        ``unknown`` state, the advisory semantics). Returns a
        :class:`~taskq.types.BackpressureSnapshot` — a read-only typed
        read mirroring the reader methods above, deliberately not an
        ``enqueue`` kwarg.
        """
        return await self._require_open().backpressure(queues, parent_id=parent_id)

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> QueueSummary:
        """Read a bounded snapshot of the live queue backlog.

        Delegates to :meth:`JobsClient.queue_summary`; see it for the full
        contract (the per-status totals, due age, expired leases, the
        paused-first per-queue page and its ``truncated`` flag, and the
        live-backlog-only cost bound). Returns a
        :class:`~taskq.types.QueueSummary`.
        """
        return await self._require_open().queue_summary(limit=limit, timeout=timeout)

    async def list_workers(
        self,
        *,
        liveness_seconds: int | None = None,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> WorkerFleetSummary:
        """Read a bounded snapshot of the registered worker fleet.

        Delegates to :meth:`JobsClient.list_workers`; see it for the full
        contract (per-worker liveness against the snapshot instant, default
        resolution from ``admin_worker_liveness_seconds`` when
        ``liveness_seconds`` is ``None``, leader membership, running-job
        counts, the freshest-first page and its ``truncated`` flag, the
        fleet-wide live/stale totals and live-leader verdict, and the
        fleet-and-live-work cost bound). Returns a
        :class:`~taskq.types.WorkerFleetSummary`.
        """
        return await self._require_open().list_workers(
            liveness_seconds=liveness_seconds, limit=limit, timeout=timeout
        )

    async def cancel(
        self,
        job_id: JobId,
        reason: str | None = None,
    ) -> CancelResult:
        """Request cancellation of a job and return a :class:`CancelResult`.

        Delegates to :meth:`JobsClient.cancel`. The result reports
        ``previous_status`` (the row as first read) and ``new_status``
        (the row re-read after the cancel request was written; the two
        are not atomically consistent, a job can move in between), and
        ``cancellation_initiated`` is ``False`` when no cancellation was
        needed (the job was already terminal, or had a cancel request
        recorded).

        Raises :class:`KeyError` carrying *job_id* when the job exists
        in neither ``jobs`` nor ``jobs_archive``. A typo'd id and an
        archive-expired id are indistinguishable. An archived terminal
        row returns ``cancellation_initiated=False``.
        """
        return await self._require_open().cancel(job_id, reason)

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None = None,
        *,
        allow_empty_filter: bool = False,
    ) -> BulkCancelResult:
        """Cancel eligible jobs matching *filter* in bounded committed batches. See :meth:`JobsClient.cancel_where`."""
        return await self._require_open().cancel_where(
            filter, reason, allow_empty_filter=allow_empty_filter
        )

    async def retry_job(self, job_id: JobId) -> bool:
        """Re-pend a job that has come to rest (a terminal status).

        The backend admin operation the admin UI's retry route calls:
        every terminal status is a valid source (an operator re-run is
        "run this again", including after a success), non-terminal
        statuses are refused, and the attempt counter is not reset.

        Workflow rows are re-armed as a run's node, never generically: a
        workflow graph node or ``__flow__`` root raises
        :class:`~taskq.exceptions.WorkflowRetryRequiredError` without writing
        anything, naming the run and the workflow retry door it belongs to.
        That door re-arms only a ``failed`` node in a non-cancelled run; other
        terminal node states, cancelled runs, and roots require a new run.
        ``wf_after_terminal_effect`` leaves, ``loop.escalation`` rows, and
        vanilla jobs carrying a coincidental ``metadata.flow_id`` are retried
        here like any other row.

        Returns ``False`` when the job was not in a retryable state, the
        spent attempt sits at the smallint ceiling, the source already has a
        ``redriven`` dead-letter episode (the redrive clone is the re-run),
        **or the job id does not exist** — those cases are indistinguishable
        here by design (the operation is a single conditional UPDATE); when a
        ``False`` could mean a typo'd id rather than a busy job, check
        existence first with :meth:`get`. The same conflict surfaces as a 409
        on the admin route.
        """
        return await self._require_open().backend.retry_job(job_id)

    # ── Dead-letter queue ──────────────────────────────────────────────────

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter | None = None,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        """Page open dead letters, newest first. See :meth:`JobsClient.list_dead_letters`."""
        return await self._require_open().list_dead_letters(filters, limit=limit, cursor=cursor)

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        """One dead-letter episode by id, open or closed.

        See :meth:`JobsClient.get_dead_letter`; ``None`` when no retained
        episode has that id (unknown, or pruned after closure).
        """
        return await self._require_open().get_dead_letter(dead_letter_id)

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is forwarded to the backend's server-side statement bound.
    ) -> DeadLetterSummary:
        """Read a bounded summary of the open dead-letter queue.

        Delegates to :meth:`JobsClient.dead_letter_summary`; see it for the
        full contract (the sampled open depth and its ``truncated`` flag, the
        oldest open episode's age or ``None``, the ``sample_cap`` cost bound,
        and the pre-``01.00.48`` ``installed=False`` degradation).
        """
        return await self._require_open().dead_letter_summary(
            sample_cap=sample_cap, timeout=timeout
        )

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

        See :meth:`JobsClient.redrive_dead_letter`; *request_id* is the
        idempotency token for replaying this exact redrive.
        """
        return await self._require_open().redrive_dead_letter(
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

        See :meth:`JobsClient.redrive_dead_letters`; the work is bounded and
        committed in batches, and every examined entry is reported.
        """
        return await self._require_open().redrive_dead_letters(
            filters,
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

        See :meth:`JobsClient.discard_dead_letters`; *target* is a filter or
        an explicit id list, and *reason* is recorded on every closed entry.
        """
        return await self._require_open().discard_dead_letters(
            target,
            reason=reason,
            actor_by=actor_by,
            limit=limit,
            batch_size=batch_size,
            dry_run=dry_run,
        )

    # ── Schedule operations ─────────────────────────────────────────────────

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
    ) -> ScheduleHandle: ...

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
    ) -> ScheduleHandle: ...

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
    ) -> ScheduleHandle: ...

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
    ) -> ScheduleHandle: ...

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
    ) -> ScheduleHandle: ...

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
    ) -> ScheduleHandle:
        """Create a cron schedule.  Delegates to :meth:`JobsClient.create_schedule`.

        ``ActorRef`` symbols, typed ``BaseModel`` static payloads, and
        module-level ``payload_factory`` callables are accepted exactly as on
        :meth:`JobsClient.create_schedule`; ``dst_strategy`` controls how DST
        gaps/overlaps are handled, ``overlap`` controls active-job suppression,
        and ``owner`` declares lifecycle ownership. See that method for the
        full semantics.
        """
        return await self._require_open()._create_schedule(  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ's overloads forward their widened arguments to the unoverloaded body; calling the overloaded public method with a union cannot satisfy an overload set.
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

        Converges the definition columns including ``overlap``; changing
        ``overlap`` never recomputes ``next_fire_at``. Preserves ``enabled``,
        ``disabled_by``, failure counters, and unrelated
        metadata on conflict. On a fresh insert with ``enabled=False``,
        ``owner="operator"`` (default) records ``disabled_by='operator'`` while
        ``owner="code"`` inserts an unowned disabled row (``disabled_by=None``)
        that requires an explicit ``update_schedule(..., enabled=True)`` to
        enable. Accepts the same ``ActorRef``, typed payload, and callable
        factory arguments as :meth:`create_schedule`. Delegates to
        :meth:`JobsClient.converge_schedule`.
        """
        return await self._require_open()._converge_schedule(  # pyright: ignore[reportPrivateUsage]  # Why: TaskQ's overloads forward their widened arguments to the unoverloaded body; calling the overloaded public method with a union cannot satisfy an overload set.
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

    async def list_schedules(
        self,
        *,
        actor: str | ActorRef[Any, Any] | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> builtins.list[ScheduleRecord]:
        """List cron schedules in deterministic ``id ASC`` keyset order.

        Delegates to :meth:`JobsClient.list_schedules`, which validates the
        arguments before any storage is touched. Filters compose with literal
        ``AND``; *disabled_by* (a :data:`~taskq.ScheduleDisabledBy`) is
        unfiltered when ``None``, *limit* caps the page (``1..10_000``,
        ``None`` unbounded), and *cursor* is an exclusive ``id > cursor``
        keyset bound. See
        :meth:`JobsClient.list_schedules` for the full ordering, paging, and
        validation contract.
        """
        return await self._require_open().list_schedules(
            actor=actor,
            enabled=enabled,
            disabled_by=disabled_by,
            limit=limit,
            cursor=cursor,
        )

    async def get_schedule_by_name[P: BaseModel, R: BaseModel | None](
        self,
        actor: str | ActorRef[P, R],
        name: str = "",
    ) -> ScheduleRecord | None:
        """Read the schedule keyed by ``(actor, name)``, ``None`` when absent.

        Delegates to :meth:`JobsClient.get_schedule_by_name`, the one indexed
        by-key read. ``name=""`` is the canonical default schedule name, not
        a wildcard.
        """
        return await self._require_open().get_schedule_by_name(actor, name)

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
    ) -> ScheduleRecord:
        """Update a cron schedule.  Delegates to :meth:`JobsClient.update_schedule`.

        ``payload_factory`` accepts a dotted path or a module-level callable;
        ``static_payload`` accepts a ``BaseModel`` or a plain dict.
        ``overlap=None`` leaves the stored suppression mode unchanged, and an
        ``overlap``-only update never recomputes ``next_fire_at``.
        """
        return await self._require_open().update_schedule(
            schedule_id,
            cron_expr=cron_expr,
            timezone=timezone,
            dst_strategy=dst_strategy,
            overlap=overlap,
            enabled=enabled,
            payload_factory=payload_factory,
            static_payload=static_payload,
            clear_payload_factory=clear_payload_factory,
        )

    async def delete_schedule(self, schedule_id: UUID) -> None:
        """Delete a cron schedule.  Delegates to :meth:`JobsClient.delete_schedule`."""
        await self._require_open().delete_schedule(schedule_id)

    async def delete_schedule_by_name[P: BaseModel, R: BaseModel | None](
        self,
        actor: str | ActorRef[P, R],
        name: str = "",
    ) -> bool:
        """Delete the schedule keyed by ``(actor, name)`` in one round trip.

        Returns whether a row was deleted, so a repeated call reports the
        second as a no-op. Delegates to
        :meth:`JobsClient.delete_schedule_by_name`.
        """
        return await self._require_open().delete_schedule_by_name(actor, name)

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Disable enabled cron schedules for *actors* with ``disabled_by='auto'``.

        Clears ``consecutive_failures=0`` and ``last_fire_error=None`` on every
        flipped row so bulk lane teardowns stay cleanly distinguishable from
        failure-count auto-disables. Preserves schedules already disabled (including
        ``disabled_by='operator'``). The ``'auto'`` marker is intentional for
        feature-flagged or disabled integration lanes: when the lane is later
        re-enabled and deployed with a code-owned declaration
        (``owner="code", enabled=True``), worker startup
        (``_register_cron_schedules``) and leader takeover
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

        Drains in bounded batches of at most *batch_size* rows in one
        forward-only keyset pass over ``id`` (rows inserted or re-enabled
        concurrently behind the cursor are handled by a rerun). Raises
        :class:`ValueError` if *batch_size* is not a positive integer (``>= 1``,
        rejecting ``bool``) or if any actor name contains a NUL byte, and
        :class:`TypeError` if *actors* is a bare ``str``/``bytes`` or contains
        non-string entries. Delegates to
        :meth:`JobsClient.disable_schedules_for_actors`.
        """
        return await self._require_open().disable_schedules_for_actors(
            actors, batch_size=batch_size
        )

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Re-enable auto-disabled cron schedules for *actors* (optionally scoped by *names*).

        Symmetric recovery counterpart to :meth:`disable_schedules_for_actors`
        for dynamic/undeclared schedules (and cron failure-count auto-disables);
        code-declared lanes with ``owner="code", enabled=True`` also recover
        automatically at worker startup (``_register_cron_schedules``) and
        leader takeover (``revert_stale_auto_disables``). Preserves
        ``next_fire_at``, ``disabled_by='operator'``, and ``disabled_by IS NULL``
        rows; schedules whose preserved ``next_fire_at`` still falls inside
        ``cron_catch_up_window`` fire on the next cron tick, while older misses
        skip forward past the window.

        Drains in bounded batches of at most *batch_size* rows in one
        forward-only keyset pass over ``id`` (rows concurrently newly eligible
        behind the cursor are handled by a rerun). Raises
        :class:`ValueError` if *batch_size* is not a positive integer (``>= 1``,
        rejecting ``bool``) or if any actor/name contains a NUL byte, and
        :class:`TypeError` if *actors* or *names* is a bare ``str``/``bytes``
        or contains non-string entries. Delegates to
        :meth:`JobsClient.recover_auto_disabled_schedules`.
        """
        return await self._require_open().recover_auto_disabled_schedules(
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

        The explicit post-rollout operation for code-declared schedules: a
        renamed or removed declaration leaves its row behind, and pruning it at
        worker boot would race a rolling deploy. Keep-set membership
        ``(actor, name)`` is authoritative for *owned_actors* (any stored row
        on those actors not in *specs*, including ad-hoc operator-created rows,
        is deleted); *removed_actors* lose every stored row. Only
        ``(actor, name)`` is read from each :class:`~taskq.cron.CronScheduleSpec`.
        Returns the deleted count. Delegates to
        :meth:`JobsClient.prune_orphan_schedules` for the full fail-closed
        semantics.
        """
        return await self._require_open().prune_orphan_schedules(
            specs,
            owned_actors=owned_actors,
            removed_actors=removed_actors,
            batch_size=batch_size,
        )

    # ── Streaming ──────────────────────────────────────────────────────────

    async def stream(self, job_id: JobId) -> AsyncIterator[JobEvent]:
        """Stream live state changes for a job as :class:`JobEvent` objects.

        Yields one event per observable state transition (status change or
        progress update), terminating automatically when the job reaches a
        terminal state. The final event always has ``terminal=True``.

        Latency contract
        ----------------
        The first event is the row as it stands when ``stream()`` is
        called. After that:

        * **Redis configured** - the worker publishes every progress and
          state-change event to the job's Redis channel, so a transition
          is delivered as it happens; the row is re-read from Postgres
          every ``poll_timeout`` seconds (default 30) as the safety net.
          A credential rotation that replaces the client's Redis handle
          is followed transparently: the stream resubscribes on the
          replacement generation, and any event published during the
          swap's brief disconnect is covered by that same safety-net
          re-read, exactly like a dropped pub/sub message.
        * **Postgres only** - nothing announces a job's transitions over
          NOTIFY, so the row is re-read through the client's pool every
          ``min(poll_timeout, 0.5)`` seconds: a terminal write is observed
          within half a second, at the cost of one primary-key read per
          stream per half second. Lower ``poll_timeout`` to tighten it, to
          a floor of 0.1 s; each wait is jittered ±20% so streams opened
          together do not poll in lockstep. No connection is held per
          stream, so this works on a pool-only client as well. A pool or
          connection error on a read is retried on the next poll; reads
          failing for 30 s straight end the stream with
          :class:`~taskq.exceptions.StreamUnavailable`.

        Usage::

            async for event in tq.stream(job_id):
                print(event.status, event.progress_state)
                # loop exits automatically when event.terminal is True

            # Or wire directly into a FastAPI SSE response:
            async def event_generator():
                async for event in tq.stream(job_id):
                    yield f"data: {event.model_dump_json()}\n\n"

        Raises
        ------
        ClientNotOpenError
            Called before ``tq.open()``, after ``tq.close()``, outside an
            ``async with`` block, or if the client closes before the Redis
            subscription opens (subclass of :class:`RuntimeError`).
        KeyError
            The job exists in neither ``jobs`` nor ``jobs_archive`` at
            the opening read or a later poll. A terminal row pruned to
            ``jobs_archive`` still yields the promised terminal event.
        StreamUnavailable
            The Postgres poll could not re-read the row for 30 s straight.
        """
        client = self._require_open()
        row = await client.backend.get(job_id)
        if row is None:
            raise KeyError(job_id)

        event = _row_to_event(row)
        yield event
        if event.terminal:
            return

        redis_client = client.redis_client
        gen: AsyncGenerator[JobEvent, None] = (
            _stream_redis(
                self._schema,
                job_id,
                client,
                self._poll_timeout,
                last_seq=row.progress_seq,
                last_status=row.status,
            )
            if redis_client is not None
            else _stream_pg(
                job_id,
                client,
                self._poll_timeout,
                last_seq=row.progress_seq,
                last_status=row.status,
            )
        )
        async with contextlib.aclosing(gen) as agen:
            async for evt in agen:
                yield evt
                if evt.terminal:
                    return

    async def progress_stream(
        self, job_id: JobId, *, include_children: bool = False
    ) -> AsyncIterator[ProgressEvent]:
        """Stream live :class:`ProgressEvent` objects for a job, or its tree.

        The :class:`ProgressEvent` counterpart of :meth:`stream`: the same
        transports, opening snapshot and failure budget, but the events carry
        the worker's progress fields (``step``, ``percent``, ``detail``,
        ``data``) instead of the raw row. Use it from an HTTP handler that
        forwards progress to a browser; use :meth:`stream` when you want the
        row's status and ``progress_state``.

        The first event is the job's row as it stands when the stream opens -
        the same contract :meth:`stream` keeps - so a caller attaching to an
        already-running or already-finished job does not starve waiting for an
        event that has already happened.

        ``include_children=True`` streams the stamped sub-job fan-out tree
        rooted at *job_id* - the root's own events plus every stamped
        descendant's, at any depth, over one Redis subscription - and ends
        only when Postgres reports that the root is terminal *and* no stamped
        descendant is still live. Pre-stamp descendants (parent-linked rows
        without a canonical ``root_job_id`` marker) and workflow nodes are
        outside tree streaming, so a legacy root with unstamped descendants
        may finish its stream before those descendants complete. Tree mode
        requires Redis and raises :class:`NotImplementedError` without it: a
        descendant set has no bounded Postgres poll fallback. Passing a job
        that is itself a descendant raises :class:`ValueError` (naming its
        root when stamped, or stating that its root cannot be determined for a
        parent-linked row without a canonical ``root_job_id`` marker).

        Raises:
            ClientNotOpenError: called before ``open()``, after ``close()``,
                or if the client closes before the Redis subscription opens
                (subclass of :class:`RuntimeError`).
            KeyError: the job exists in neither ``jobs`` nor
                ``jobs_archive``. Tree mode reads after subscribing and
                releases the subscription before this escapes.
            ValueError: *job_id* is not a valid UUID, or
                ``include_children=True`` was given a sub-job rather than a
                tree root (including a parent-linked row whose root cannot be
                determined).
            NotImplementedError: the backend has no pub/sub, or
                ``include_children=True`` was asked for without Redis.
            ProgressTreeTooLargeError: a tree stream observed more than 4096
                distinct jobs across the stream's lifetime.
            StreamUnavailable: the job row could not be re-read for the
                transport's failure budget.
        """
        client = self._require_open()
        # Single-job mode reads once inside progress_event_stream (raising
        # KeyError promptly when missing_is_error=True); tree mode subscribes
        # to both channels before its root read and releases them on KeyError.
        # aclosing: the transport chain is closed FROM here on every exit that
        # is not its own exhaustion (a consumer ``break``), so no generator is
        # left for the GC's asyncgen finalizer and the pubsub is released
        # inside the call. The Redis client is resolved live from the client
        # per read cycle, so an already-open stream follows a credential
        # rotation onto the replacement handle instead of dying with - or
        # silently outliving - the retired one.
        async with contextlib.aclosing(
            progress_event_stream(
                client.backend,
                job_id,
                resolve_redis_client=lambda: client.redis_client,
                schema_name=self._schema,
                include_children=include_children,
                missing_is_error=True,
            )
        ) as feed:
            async for event in feed:
                yield event

    async def watch_reclaims(
        self,
        after_id: int = 0,
        *,
        poll_timeout: float | None = None,
    ) -> AsyncIterator[EventRow]:
        """Stream fleet-wide crash-reclaim events as :class:`EventRow` objects.

        **Delivery guarantee.** At-least-once, and gap-free *only under a
        bounded writer-transaction assumption*: an event is **silently and
        permanently missed** if a ``job_events`` writer transaction stays
        open longer than ``reclaim_event_visibility_delay`` (default 2s ,
        see :data:`taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY`)
        between its INSERT and its COMMIT.  Ids are allocated at INSERT
        time but transactions commit out of order, so a late-committing
        lower-id row can land *behind* the cursor after the cursor has
        already advanced past its position; no error is raised anywhere.
        Sweep and terminal-write transactions are a handful of
        single-round-trip statements, so 2s is a generous bound under
        normal operation, but it is an assumption enforced by nothing in
        the SQL, not a property the query guarantees.  So this watcher
        does not leave detection to chance: on a slow cadence
        (``_event_cursor.VISIBILITY_RISK_CHECK_INTERVAL``, 60s) it runs the
        backend's ``check_reclaim_visibility_delay_risk`` diagnostic (when
        the backend implements it, PostgresBackend does) and logs a loud
        ``watch-reclaims-visibility-delay-at-risk`` warning for every
        long-open ``job_events`` writer it finds.  That is a proxy
        warning, not proof of an actual miss.

        Yields ``job_events`` rows with ``kind='state_change'`` and
        ``detail['reason']='lock_expired'``, ordered by the monotonic
        ``event_id`` cursor ascending.  ``to_state`` is ``'pending'`` for
        a retried reclaim, ``'crashed'`` or ``'cancelled'`` (cancel was
        in-flight when the worker died) for a terminal one.  ``cause``
        names which deadline fired, ``'lock_expired'`` (the worker's
        global lease) or ``'heartbeat_timeout'`` (the per-job promise)
        for a leader-sweep reclaim, ``'isolate_self'`` for a reclaim a
        worker performed on its own jobs when its heartbeat connection
        died (``isolate_self``), the same channel so a consumer fanning
        out on this feed sees heartbeat-loss self-recovery too.

        Cursor and duplicate semantics
        ------------------------------
        The caller persists the last-seen ``event_id`` and passes it back
        as *after_id* on resumption.  Persist the cursor **after**
        processing each event: a crash between processing and persisting
        re-delivers that event on the next run, delivery is
        at-least-once, so consumers must dedupe on ``event_id``.  The
        cursor is a watermark, not a reference: pruning ``job_events``
        rows at or below it is always safe, but rows pruned *before* the
        consumer reads them are gone for good, only prune rows older
        than your slowest consumer's cursor.  A cursor far behind after
        a long outage drains at query speed (full batches are re-polled
        immediately, not one batch per *poll_timeout*).

        Your own pruning is not the only deleter.  The built-in event
        retention sweep deletes these rows by age alone, cursor position
        irrelevant: the ``lock_expired`` slice is carved out of the
        ordinary ``event_retention_period`` window but only up to
        :data:`~taskq.constants.RECLAIM_OUTBOX_RETENTION_MULTIPLIER`
        times it (100x), after which it is deleted like any other event.
        The terminal-job prune is a second deleter: its cascade removes
        the archived jobs' events with them.  Both deleters record their
        highest deleted event id in the event-prune watermark
        (``job_events_prune_state``, migration 01.00.20_02) in the same
        transaction as the delete, and every delivery path of this
        generator opens on the gap gate: a resumed cursor (a persisted
        cursor, ``after_id > 0``) strictly below the watermark ends the
        stream with :class:`~taskq.exceptions.EventRetentionGapError`
        before anything is delivered.  The signal is conservative (the
        watermark is a union bound across event kinds: it proves the feed
        is incomplete, not which slice lost a row), and it closes the
        silent-loss hole -- a consumer lagging past the horizon
        would otherwise skip to live with no error on either side, free to
        believe it saw everything.  A fresh watcher (``after_id=0``) replays
        from the oldest retained row and never raises at startup - the
        watermark it first reads is its baseline - but a prune that lands
        after the subscription started ends the stream even while its
        cursor is still ``0``, the first post-startup event must not be
        silently skipped; a cursor at or above the watermark never raises,
        every deleted id was at or below a position the consumer had
        already been delivered.  Size the retention
        period against your slowest consumer's worst outage all the same: the
        gate turns an over-long outage into a loud, actionable end, not into a
        recovered feed.

        Shutdown and backpressure
        -------------------------
        This is a pull-based async generator: events are fetched only as
        fast as the consumer iterates, so a slow consumer polls
        slower, no internal buffer grows.  To stop, break out of the
        ``async for`` (or cancel the consuming task); generator cleanup
        removes the LISTEN registration and closes any owned connection.

        Transport
        ---------
        On Postgres with a LISTEN transport source (``dsn``,
        ``pg_conn_factory``, or ``listen_conn``), the method LISTENs on
        ``wake_channel(schema)`` purely as a low-latency wakeup, but
        always polls ``backend.poll_reclaim_events(after_id)`` as the
        durable source of truth, NOTIFY is an optimisation, never the
        only path, and a dropped LISTEN connection degrades to (and
        recovers from) polling automatically.  Without a LISTEN
        transport or on Redis-configured backends, a plain poll loop
        against ``poll_reclaim_events`` runs on ``poll_timeout``.

        Usage::

            cursor = await load_cursor()  # your own durable store
            async for evt in tq.watch_reclaims(after_id=cursor):
                outstanding -= 1          # fan-out completion tracking
                cursor = evt.event_id
                await save_cursor(cursor)  # persist after processing

        Raises
        ------
        RuntimeError
            Called before ``tq.open()`` or outside an ``async with`` block.
        EventRetentionGapError
            The resumed cursor sits behind the event-prune watermark:
            retention deleted undelivered events, the stream ends instead
            of silently skipping to live. See
            :class:`~taskq.exceptions.EventRetentionGapError`.
        """
        client = self._require_open()
        timeout = poll_timeout if poll_timeout is not None else self._poll_timeout

        has_listen_source = (
            self._dsn is not None
            or self._pg_conn_factory is not None
            or self._listen_conn is not None
        )
        if client.redis_client is None and has_listen_source:
            gen: AsyncGenerator[EventRow, None] = _watch_reclaims_pg(
                self._dsn,
                self._schema,
                client,
                timeout,
                after_id=after_id,
                pg_conn_factory=self._pg_conn_factory,
                listen_conn=self._listen_conn,
                direct_tls=self._pg_direct_tls,
                connect_timeout=self._pg_connect_timeout,
                keepalive=self._pg_tcp_keepalive,
                visibility_delay=(
                    self._reclaim_event_visibility_delay
                    if self._reclaim_event_visibility_delay is not None
                    else RECLAIM_EVENT_VISIBILITY_DELAY
                ),
            )
        else:
            gen = _watch_reclaims_poll(client, timeout, after_id=after_id)

        async with contextlib.aclosing(gen) as agen:
            async for evt in agen:
                yield evt

    def watch_events(
        self,
        after_id: int | Literal["latest"] = "latest",
        *,
        kinds: Sequence[str] | None = None,
        actors: Sequence[str] | None = None,
        queues: Sequence[str] | None = None,
        job_ids: Sequence[UUID | str] | UUID | str | None = None,
        poll_interval: float = 1.0,
        batch_size: int = DEFAULT_EVENT_POLL_LIMIT,
        visibility_delay: timedelta | None = None,
    ) -> AsyncIterator[EventRow]:
        """Stream the fleet's job-lifecycle events after *after_id*.

        The general-purpose counterpart of :meth:`watch_reclaims`: this feed
        carries every ``job_events`` row, whatever its ``kind`` (today's
        writers emit state changes, cancel requests, and decisions; the column
        also documents heartbeat misses and progress for future or third-party
        writers), filterable by ``kinds``, ``actors``, ``queues`` and
        ``job_ids``, resumable from a persisted ``event_id``
        (``0`` replays from the oldest retained event; ``"latest"`` anchors
        at the newest event id older than the visibility-delay margin — or
        the prune watermark when higher — so startup may replay up to one
        margin of recent events under the at-least-once contract). Pure
        polling through the client's backend pool - no ``LISTEN``
        connection - with full batches drained immediately.

        Delegates to :func:`taskq.events.watch_events`; see it for the
        delivery, retention-gap and visibility-delay contracts.

        Raises
        ------
        RuntimeError
            Called before ``tq.open()`` or outside an ``async with`` block.
        ValueError
            ``after_id``, ``poll_interval``, ``batch_size`` or
            ``visibility_delay`` is out of range, or ``job_ids`` holds a
            non-``UUID`` value or an unparseable UUID string; raised before
            any polling.
        EventRetentionGapError
            The cursor sits behind the event-prune watermark.
        """
        # Why local: taskq.events imports taskq.client._event_cursor at module
        # scope, so importing it here would re-enter the taskq.client package
        # initialization on a cycle; the stream transports break it the same way.
        from taskq import events

        return events.watch_events(
            self,
            after_id,
            kinds=kinds,
            actors=actors,
            queues=queues,
            job_ids=job_ids,
            poll_interval=poll_interval,
            batch_size=batch_size,
            visibility_delay=visibility_delay,
        )


async def _stream_pg(
    job_id: JobId,
    client: JobsClient,
    poll_timeout: float,
    *,
    last_seq: int = -1,
    last_status: JobStatus | None = None,
) -> AsyncGenerator[JobEvent, None]:
    """Postgres poll transport for :meth:`TaskQ.stream`.

    Re-reads the job row through the client's pool every
    ``min(poll_timeout, _PG_STREAM_POLL_INTERVAL_S)`` seconds and yields a
    :class:`JobEvent` whenever ``status`` or ``progress_seq`` moved on from
    ``last_status`` / ``last_seq`` (the snapshot the caller already
    yielded, so the first read here happens after the first wait, never
    back-to-back with it). Terminates on a terminal status.

    Why a poll and not LISTEN: nothing on Postgres announces a job's
    progress or terminal write - the progress channels are Redis pub/sub,
    and the wake channel is the enqueue signal for workers (every enqueue
    in the schema fires it, none of this job's transitions do). Listening
    there gave each stream a dedicated session and a full row re-read per
    enqueue in the schema, while the writes being streamed for still
    surfaced only at the poll bound. A primary-key read at a fixed cadence
    is the only mechanism that works across processes here: no database
    object announces this job's terminal write to the polling session, and
    an in-process subscription cannot see other workers' completions.
    Holds no connection of its own, so pool-only clients stream
    like any other.
    """
    from taskq.client._transport import pg_poll_event_stream

    async def _fetch_row() -> JobRow:
        row = await client.backend.get(job_id)
        if row is None:
            # stream() promised a terminal event; a row that vanished cannot
            # deliver one, and that is the caller's KeyError, not a quiet end.
            raise KeyError(job_id)
        return row

    # aclosing: this generator is closed FROM upstream on every exit that
    # is not the transport's own exhaustion - TaskQ.stream's terminal
    # ``return`` closes it via GeneratorExit inside its aclosing, never by
    # draining to StopAsyncIteration. A bare ``async for`` would abandon
    # the poll generator suspended at its yield for the GC's asyncgen
    # finalizer to close later, one ``async_generator_athrow`` task per
    # abandoned generator - the residue the loop-leak guard names.
    async with contextlib.aclosing(
        pg_poll_event_stream(
            _fetch_row,
            lambda row, _status_changed: _row_to_event(row),
            job_id=job_id,
            poll_interval=min(poll_timeout, _PG_STREAM_POLL_INTERVAL_S),
            last_seq=last_seq,
            last_status=last_status,
        )
    ) as poll:
        async for event in poll:
            yield event


async def _stream_redis(
    schema: str,
    job_id: JobId,
    client: JobsClient,
    poll_timeout: float,
    *,
    last_seq: int = -1,
    last_status: JobStatus | None = None,
) -> AsyncGenerator[JobEvent, None]:
    """Redis pub/sub transport for :meth:`TaskQ.stream`.

    Subscribes to ``progress_channel(schema, job_id)`` and yields
    :class:`JobEvent` on each received message. The Redis channel publishes
    :class:`~taskq.progress._events.ProgressEvent` JSON (not ``JobEvent``);
    on each message the authoritative row is re-fetched via
    ``backend.get(job_id)`` to produce a ``JobEvent``.

    The client is resolved through *client* per read cycle rather than
    frozen here, so a credential rotation that swaps the client's live
    handle is followed onto the replacement generation instead of ending
    the stream when the retired handle's pubsub is drained.
    """
    from taskq.client._transport import parse_progress_event, redis_event_stream

    def _live_redis_client() -> Any | None:
        return client.redis_client

    channel = progress_channel(schema, job_id)
    state = {"last_seq": last_seq, "last_status": last_status}

    async def _refetch() -> JobEvent | None:
        row = await client.backend.get(job_id)
        if row is None:
            raise KeyError(job_id)
        if row.progress_seq != state["last_seq"] or row.status != state["last_status"]:
            state["last_seq"] = row.progress_seq
            state["last_status"] = row.status
            return _row_to_event(row)
        return None

    async def decode(raw_str: str) -> JobEvent | None:
        if parse_progress_event(raw_str, job_id=job_id) is None:
            return None
        return await _refetch()

    # aclosing: closed FROM upstream on every exit that is not the
    # transport's own exhaustion (TaskQ.stream's terminal ``return`` via
    # GeneratorExit); a bare ``async for`` would abandon redis_event_stream
    # suspended mid-iteration, deferring the pubsub unsubscribe/close to the
    # GC's asyncgen finalizer - an ``async_generator_athrow`` task the
    # loop-leak guard names, and an unbounded delay on the cleanup.
    async with contextlib.aclosing(
        redis_event_stream(
            _live_redis_client,
            channel,
            poll_timeout=poll_timeout,
            decode_message=decode,
            on_timeout=_refetch,
            job_id=job_id,
        )
    ) as feed:
        async for event in feed:
            yield event


async def _watch_reclaims_poll(
    client: JobsClient,
    poll_timeout: float,
    *,
    after_id: int = 0,
) -> AsyncGenerator[EventRow, None]:
    """Poll-only transport for :meth:`TaskQ.watch_reclaims`.

    Repeatedly polls ``backend.poll_reclaim_events(cursor)`` and yields
    events in ascending ``event_id`` order.  Sleeps for *poll_timeout*
    when no new events are available; a non-empty batch is drained
    immediately (no sleep between pages), so a consumer resuming far
    behind catches up at query speed.

    Every poll goes through the subscription's
    :class:`~taskq.client._event_cursor.RetentionGapGate`, so the
    retention-gap gate opens - and closes, against a sweep that commits
    mid-poll - around each scan: a cursor the event-prune watermark has
    passed ends the stream with
    :class:`~taskq.exceptions.EventRetentionGapError` before anything is
    delivered, never a silent skip to live.
    """
    cursor = after_id
    last_risk_probe = asyncio.get_running_loop().time()
    gate = RetentionGapGate(client, stream_name=_RECLAIMS_STREAM_NAME)
    while True:
        events = await gate.poll(cursor, _reclaim_page_reader(client))
        if events:
            for evt in events:
                cursor = evt.event_id
                yield evt
        else:
            await asyncio.sleep(poll_timeout)
        last_risk_probe = await maybe_probe_visibility_risk(
            client, last_risk_probe, stream_name=_RECLAIMS_STREAM_NAME
        )


_RECLAIMS_STREAM_NAME = "watch_reclaims"
"""The ``watch_reclaims`` stream's own name, used by the shared durability
cursor primitives for the retention-gap message and the visibility-probe
log events (``watch-reclaims-visibility-delay-at-risk``)."""


_NOTIFY_CATCHUP_INTERVAL = 0.25
"""Retry cadence for :func:`_catch_up_after_notify`, in seconds."""

_RECONNECT_POLL_INTERVAL = 10
"""Poll iterations between LISTEN-reconnect attempts in
:func:`_watch_reclaims_pg`'s degraded (connection-lost) fallback loop."""

_WATCH_RECLAIMS_BATCH_LIMIT = 100
"""Batch size for ``poll_reclaim_events`` calls in the watch_reclaims
transports.  Passed explicitly (rather than relying on the protocol
default) so a *full* batch can be detected and drained by re-polling
immediately, see :func:`_watch_reclaims_pg`."""


def _reclaim_page_reader(client: JobsClient) -> Callable[[int], Awaitable[list[EventRow]]]:
    """The ``watch_reclaims`` page read, bound for the retention-gap gate's
    poll.

    The limit is passed explicitly (rather than relying on the protocol
    default) so every transport can detect a *full* batch and drain it by
    re-polling immediately.
    """
    return partial(client.backend.poll_reclaim_events, limit=_WATCH_RECLAIMS_BATCH_LIMIT)


async def _catch_up_after_notify(
    client: JobsClient,
    gate: RetentionGapGate,
    cursor: int,
    visibility_delay: timedelta = RECLAIM_EVENT_VISIBILITY_DELAY,
) -> AsyncGenerator[EventRow, None]:
    """Bounded short-interval re-poll after a NOTIFY-driven wake finds
    nothing yet, bridging ``visibility_delay`` without waiting for a full
    (possibly much longer) ``poll_timeout`` cycle.

    Gives up once *visibility_delay* has elapsed since the wake, at that
    point either the event has appeared (yielded already) or the writing
    transaction is taking longer than the margin assumes, in which case
    the caller's normal poll_timeout cadence takes back over.

    *gate* is the caller's subscription gate, shared so the catch-up's
    polls count on the same replay baseline the caller's own polls do.
    *visibility_delay* must match the value used by
    ``backend.poll_reclaim_events`` so the catch-up retries for exactly
    as long as the trailing watermark holds rows back. The default falls
    back to ``RECLAIM_EVENT_VISIBILITY_DELAY`` for standalone use.

    Every retry opens on the same retention-gap gate every other delivery
    path runs, so a NOTIFY wake cannot deliver past a horizon the caller's
    own next iteration would have refused.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + visibility_delay.total_seconds()
    while loop.time() < deadline:
        events = await gate.poll(cursor, _reclaim_page_reader(client))
        if events:
            for evt in events:
                cursor = evt.event_id
                yield evt
            return
        await asyncio.sleep(_NOTIFY_CATCHUP_INTERVAL)


async def _watch_reclaims_pg(
    dsn: str | None,
    schema: str,
    client: JobsClient,
    poll_timeout: float,
    *,
    after_id: int = 0,
    pg_conn_factory: "ConnFactory | None" = None,
    listen_conn: "asyncpg.Connection | None" = None,
    direct_tls: bool = False,
    connect_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
    keepalive: bool = True,
    visibility_delay: timedelta = RECLAIM_EVENT_VISIBILITY_DELAY,
) -> AsyncGenerator[EventRow, None]:
    """PG LISTEN/NOTIFY transport for :meth:`TaskQ.watch_reclaims`.

    Opens a dedicated asyncpg connection, registers a LISTEN callback on
    ``wake_channel(schema)``, and polls ``poll_reclaim_events`` on each
    wakeup or timeout.  NOTIFY is a low-latency optimisation; the
    durable source of truth is the ``poll_reclaim_events`` cursor.  A
    NOTIFY-triggered poll can still come up empty if the event hasn't
    cleared ``poll_reclaim_events``' visibility delay yet, see
    :func:`_catch_up_after_notify`, which bridges that margin on a short
    cadence instead of falling back to a full (possibly much longer)
    ``poll_timeout`` wait.

    Connection sources, in priority order:
    * ``listen_conn``, pre-constructed, caller-owned; not closed here.
    * ``pg_conn_factory``, zero-arg async factory; closed in ``finally``.
    * ``dsn``, ``asyncpg.connect(dsn=...)``; closed in ``finally``. It rides
      the same ``direct_tls`` mode and TCP-keepalive policy (``keepalive``,
      ``TASKQ_PG_TCP_KEEPALIVE``) the client's pool does: a LISTEN connection
      is idle by nature, which is exactly the socket a load balancer or NAT
      drops silently, ending notifications with no error.

    If none of the three is provided, falls back to pure polling via
    :func:`_watch_reclaims_poll` (does not raise, matching
    ``watch_reclaims``'s contract).

    LISTEN-connection-loss detection
    --------------------------------
    asyncpg does not raise into a coroutine that isn't awaiting on the
    connection: when the LISTEN connection dies (``pg_terminate_backend``,
    network drop), notifications stop and nothing in the consume
    loop ever sees an exception.  Connection death is therefore
    *detected*, not caught: a termination listener wakes the loop
    promptly, and ``conn.is_closed()`` is checked every iteration, so
    detection is bounded by *poll_timeout* even if the wakeup is somehow
    missed.  (An earlier revision wrapped ``wake.wait()`` in
    ``except (asyncpg.InterfaceError, OSError)``, unreachable from a
    real LISTEN drop for the reason above, and reachable only from
    ``_catch_up_after_notify``'s *pool* polls, which it misdiagnosed.)

    Once detected:

    * caller-supplied ``listen_conn``, the caller owns the connection's
      lifecycle, so reconnection is impossible; the generator logs one
      ``watch-reclaims-listen-connection-lost`` warning and settles into
      a permanent poll fallback (documented limitation).
    * owned connection (``pg_conn_factory`` / ``dsn``), the generator
      polls as a fallback and, every ``_RECONNECT_POLL_INTERVAL`` poll
      iterations, attempts to re-establish the LISTEN connection via the
      same factory/DSN path (timeboxed at *poll_timeout* so a hanging
      factory/DSN cannot stall delivery).  On success it logs
      ``watch-reclaims-listen-reconnected`` and resumes the LISTEN-driven
      loop.  On failure it keeps polling and retries after the same
      interval; ``watch-reclaims-reconnect-still-failing`` is logged on
      the first failure and every 10th thereafter, a long outage leaves
      evidence without spamming every attempt.

    Backend (pool) errors from ``poll_reclaim_events`` are not swallowed
    or mistaken for LISTEN failure, they propagate to the caller, who
    can resume from the last-seen cursor.

    Backlog draining
    ----------------
    After yielding a *full* batch (``len ==
    _WATCH_RECLAIMS_BATCH_LIMIT``) the loop re-polls immediately instead
    of waiting for NOTIFY/timeout, a crash storm larger than one batch
    would otherwise drain at only ``_WATCH_RECLAIMS_BATCH_LIMIT`` events
    per *poll_timeout* (a minute for 250 events at the 30s default).
    """
    if listen_conn is None and pg_conn_factory is None and dsn is None:
        # aclosing: closed FROM upstream on every exit that is not the poll
        # transport's own exhaustion (the caller's break / cancellation); a
        # bare ``async for`` would abandon _watch_reclaims_poll suspended at
        # its yield for the GC's asyncgen finalizer.
        async with contextlib.aclosing(
            _watch_reclaims_poll(client, poll_timeout, after_id=after_id)
        ) as poll:
            async for evt in poll:
                yield evt
        return

    import asyncpg

    wake = asyncio.Event()
    channel = wake_channel(schema)
    cursor = after_id
    # One gate per subscription: the degraded poll loops and the NOTIFY
    # catch-up below share it, so every delivery path of this generator
    # counts on the same replay baseline.
    gate = RetentionGapGate(client, stream_name=_RECLAIMS_STREAM_NAME)
    owns_conn = listen_conn is None
    last_risk_probe = asyncio.get_running_loop().time()

    def _on_notify(
        conn: asyncpg.Connection,
        pid: int,
        ch: str,
        payload: str,
    ) -> None:
        wake.set()

    def _on_terminate(conn: asyncpg.Connection) -> None:
        # Fires on any termination, server-side kill, network drop, or a
        # deliberate close().  Wake the consume loop so the dead
        # connection is noticed at the next is_closed() check instead of
        # waiting out the full poll_timeout.
        wake.set()

    async def _open_listen_conn() -> asyncpg.Connection:
        if pg_conn_factory is not None:
            return await pg_conn_factory()
        opened = await asyncpg.connect(
            dsn=str(dsn),
            timeout=connect_timeout,
            connection_class=guarded_connection_class(),
            **direct_tls_kwargs(direct_tls, dsn=dsn),
        )
        if keepalive:
            keepalive_conn(opened, label="listen")
        return opened

    if listen_conn is not None:
        conn = listen_conn
    elif pg_conn_factory is not None:
        conn = await pg_conn_factory()
    else:
        conn = await asyncpg.connect(
            dsn=str(dsn),
            timeout=connect_timeout,
            connection_class=guarded_connection_class(),
            **direct_tls_kwargs(direct_tls, dsn=dsn),
        )
        if keepalive:
            keepalive_conn(conn, label="listen")
    try:
        await conn.add_listener(channel, _on_notify)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type, same pattern as _stream_pg
        conn.add_termination_listener(_on_terminate)  # pyright: ignore[reportArgumentType]  # Why: asyncpg stubs over-narrow the callback type, same pattern as add_listener above
        while True:
            last_risk_probe = await maybe_probe_visibility_risk(
                client, last_risk_probe, stream_name=_RECLAIMS_STREAM_NAME
            )
            if conn.is_closed():
                logger.warning("watch-reclaims-listen-connection-lost")
                if not owns_conn:
                    # Caller-supplied connection, cannot reconnect;
                    # permanent poll-fallback is the documented limitation.
                    full_batch = False
                    while True:
                        if not full_batch:
                            await asyncio.sleep(poll_timeout)
                        last_risk_probe = await maybe_probe_visibility_risk(
                            client, last_risk_probe, stream_name=_RECLAIMS_STREAM_NAME
                        )
                        events = await gate.poll(cursor, _reclaim_page_reader(client))
                        if events:
                            for evt in events:
                                cursor = evt.event_id
                                yield evt
                        full_batch = len(events) == _WATCH_RECLAIMS_BATCH_LIMIT
                # Owned connection, poll as fallback while periodically
                # attempting to re-establish the LISTEN connection.
                poll_iters = 0
                failed_attempts = 0
                full_batch = False
                while True:
                    if not full_batch:
                        await asyncio.sleep(poll_timeout)
                    last_risk_probe = await maybe_probe_visibility_risk(
                        client, last_risk_probe, stream_name=_RECLAIMS_STREAM_NAME
                    )
                    events = await gate.poll(cursor, _reclaim_page_reader(client))
                    if events:
                        for evt in events:
                            cursor = evt.event_id
                            yield evt
                    full_batch = len(events) == _WATCH_RECLAIMS_BATCH_LIMIT
                    poll_iters += 1
                    if poll_iters % _RECONNECT_POLL_INTERVAL != 0:
                        continue
                    new_conn = None
                    try:
                        # Timeboxed at poll_timeout: asyncpg.connect()
                        # defaults to 60s and a user pg_conn_factory is
                        # unbounded, a hanging attempt must not stall the
                        # degraded poll loop, the only live delivery path.
                        new_conn = await asyncio.wait_for(_open_listen_conn(), timeout=poll_timeout)
                        await new_conn.add_listener(channel, _on_notify)  # pyright: ignore[reportArgumentType]  # Why: same asyncpg stub narrowing as above
                    except Exception:
                        if new_conn is not None:
                            # Why bounded: a conn that failed LISTEN setup may
                            # be half-dead, and an unbounded close against a
                            # dead PG would wedge the degraded poll loop, the
                            # only live delivery path at this point. Matches
                            # the notify.py reconnect close this pr converted;
                            # the helper never raises.
                            await close_conn_bounded(
                                new_conn,
                                "watch-reclaims-reconnect",
                                CLOSE_TIMEOUT_SECS,
                                family="mid_run",
                            )
                        failed_attempts += 1
                        if failed_attempts == 1 or failed_attempts % 10 == 0:
                            logger.warning(
                                "watch-reclaims-reconnect-still-failing",
                                poll_attempts=poll_iters,
                                failed_attempts=failed_attempts,
                            )
                        continue
                    # Success, swap the dead connection for the new one
                    # and resume the LISTEN-driven outer loop.
                    new_conn.add_termination_listener(_on_terminate)  # pyright: ignore[reportArgumentType]  # Why: same asyncpg stub narrowing as the initial registration
                    # Why bounded: the conn being swapped out was already
                    # diagnosed dead, the sharpest close()-hang case, and
                    # suppress(Exception) cannot stop a call that never
                    # returns (asyncpg passes no close timeout underneath).
                    # Same mid-run class as the failed-reconnect close above
                    # and the notify.py old-conn close this pr converted.
                    await close_conn_bounded(
                        conn, "watch-reclaims-reconnect", CLOSE_TIMEOUT_SECS, family="mid_run"
                    )
                    conn = new_conn
                    wake = asyncio.Event()
                    logger.info(
                        "watch-reclaims-listen-reconnected",
                        poll_attempts=poll_iters,
                    )
                    break
                continue
            events = await gate.poll(cursor, _reclaim_page_reader(client))
            if events:
                for evt in events:
                    cursor = evt.event_id
                    yield evt
            if len(events) == _WATCH_RECLAIMS_BATCH_LIMIT:
                # Full batch, the backlog is likely not drained; re-poll
                # immediately instead of waiting out poll_timeout.
                continue
            woke_via_notify = False
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(wake.wait(), timeout=poll_timeout)
                woke_via_notify = True
            # Clear after the wait, not before the poll: a NOTIFY arriving
            # mid-poll or mid-drain (full-batch loop) is then consumed
            # exactly once here instead of being silently discarded, which
            # would stall a notified event for up to poll_timeout.
            wake.clear()
            if conn.is_closed():
                # Died during the wait (the termination listener woke us,
                # or poll_timeout elapsed), handled at the top of the loop.
                continue
            if woke_via_notify:
                # A NOTIFY fired, but the event that triggered it may
                # not have cleared poll_reclaim_events' configured
                # visibility delay yet (see visibility_delay,
                # threaded through from watch_reclaims), an
                # immediate re-poll (top of the next loop iteration)
                # can still come up empty.  Retry on a short, bounded
                # cadence until it appears, rather than falling back
                # to the full (possibly much longer) poll_timeout ,
                # otherwise the low-latency wakeup this LISTEN
                # transport exists for would be silently defeated by
                # that margin.
                # aclosing: this generator can be closed FROM upstream while
                # suspended in this delegation (the caller's break lands
                # here whenever the reclaim event surfaced through the
                # catch-up path, not the direct poll above); a bare
                # ``async for`` would abandon the catch-up generator
                # suspended at its yield for the GC's asyncgen finalizer.
                async with contextlib.aclosing(
                    _catch_up_after_notify(client, gate, cursor, visibility_delay=visibility_delay)
                ) as catch_up:
                    async for evt in catch_up:
                        cursor = evt.event_id
                        yield evt
    finally:
        # Separate suppress blocks, termination listener first: it is
        # synchronous (cannot fail on the wire), while remove_listener
        # issues an unlisten query that can raise on a live connection
        # dropped mid-teardown, grouping them would skip the removal and
        # leak _on_terminate (closing over this frame) on a caller-owned
        # connection reused across watch_reclaims() calls.
        with contextlib.suppress(Exception):
            conn.remove_termination_listener(_on_terminate)  # pyright: ignore[reportArgumentType]  # Why: same asyncpg stub narrowing as add_termination_listener
        with contextlib.suppress(Exception):
            await conn.remove_listener(channel, _on_notify)  # pyright: ignore[reportArgumentType]  # Why: same pattern as _stream_pg
        if owns_conn:
            # Why bounded: same dead-PG close()-hang class as _stream_pg
            # above, suppress cannot stop a close that never returns.
            await close_conn_bounded(conn, "watch-reclaims", CLOSE_TIMEOUT_SECS)

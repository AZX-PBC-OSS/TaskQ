"""Connection hook points, bring-your-own resources or factories.

TaskQ constructs its asyncpg pools, dedicated connections, and Redis
client internally from DSN strings by default. This module lets you
replace any of those with either:

1. a **pre-constructed, caller-owned** resource (TaskQ uses it but never
   closes it, you close it in your own lifespan), or
2. a **zero-arg async factory** that TaskQ invokes at the right point in
   its lifecycle and closes the result of on teardown (TaskQ-owned).

Fields left ``None`` fall back to the existing DSN construction, so the
hook points are purely additive.

See the managed-identities deployment guide
(docs/guides/managed-identities.md); :mod:`taskq.auth` provides
vendor-neutral credential providers and factory builders, with
provider-specific implementations in :mod:`taskq.aad`, :mod:`taskq.aws`,
and :mod:`taskq.vault`.

Ownership rule
--------------

* **Pre-constructed** objects are **caller-owned**. TaskQ never closes
  them, close them in your own ``finally`` / lifespan.
* **Factory-produced** objects are **TaskQ-owned**. TaskQ closes them on
  teardown via its :class:`~contextlib.AsyncExitStack`.

Passing both a concrete resource and a factory for the same role is a
configuration error (caught in :meth:`WorkerConnections.__post_init__`).
"""

from __future__ import annotations

import asyncio
import os
import random
import socket
import sys
import warnings
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from types import CoroutineType
from typing import TYPE_CHECKING, Any, Final, Protocol, TypedDict, cast, overload
from urllib.parse import parse_qs, unquote, urlparse

if TYPE_CHECKING:
    import asyncpg
    import asyncpg.pool
    import redis.asyncio as redis_async

    from taskq.backend._protocol import ConnLike
    from taskq.settings import TaskQSettings, WorkerSettings

__all__ = [
    "DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE",
    "DEFAULT_MAX_CACHED_STATEMENT_LIFETIME",
    "DEFAULT_PG_CONNECT_TIMEOUT",
    "DEFAULT_POOL_MAX_QUERIES",
    "DEFAULT_STATEMENT_CACHE_SIZE",
    "POOL_MIN_SIZE_AUTO",
    "CheckoutPool",
    "ConnFactory",
    "DirectTlsKwargs",
    "PoolFactory",
    "PoolLifecycleKwargs",
    "PoolSizeKwargs",
    "RedisFactory",
    "StatementCacheKwargs",
    "WorkerConnections",
    "bounded_lock_budget_ms",
    "clamp_pool_min_size",
    "connection_init_hook",
    "direct_tls_kwargs",
    "dispatch_connection_class",
    "dispatcher_command_timeout_secs",
    "force_custom_plan",
    "keepalive_conn",
    "lock_budget_command_timeout_secs",
    "lock_budget_pairs",
    "pool_connection_init",
    "pool_lifecycle_kwargs",
    "pool_size_kwargs",
    "resolve_pool_min_size",
    "role_reaches_pooler",
    "same_pg_endpoint",
    "statement_cache_kwargs",
    "with_connection_init",
]

# ── asyncpg statement-cache defaults ────────────────────────────────────
#
# asyncpg caches prepared statements per connection in an LRU capped by
# ``statement_cache_size`` (asyncpg default: 100 entries) and evicts
# entries older than ``max_cached_statement_lifetime`` seconds (default:
# 300). TaskQ's read paths render far more distinct SQL texts than that:
# ``list_jobs`` emits 384+ filter-combination variants (backend
# ``_filter_sql.py`` + ``_cursor.py``), and the admin pages add more, so a
# client or UI whose filters vary crosses the 100-entry cap and thrashes
# the cache, a measured 90-96% steady-state miss rate, with the eviction
# churn measuring slower than ``statement_cache_size=0`` (1.27 vs
# 0.77 ms/call; ``benchmarks/ab_stmt_cache.py``). Every miss re-pays the
# Parse/Describe round trips: +10-40 ms/call at managed-PG rtt. The write
# hot loop (dispatch, enqueue, terminal updates, sweeps) is textually
# stable and unaffected.
#
# 512 entries covers the rendered-variant space with headroom; the 1-hour
# lifetime keeps long-lived prepared statements from being needlessly
# re-prepared on long-running workers. Role pools pass both; the per-slot
# actor pool caps the entry count at 32 because actor SQL is not a closed
# family. Callers bringing their own pools (``WorkerConnections`` factories)
# should set the same ``create_pool`` kwargs and, for a direct dispatcher,
# the plan-cache protection described below. The standalone provider factory
# keeps asyncpg's cacheable cap by default because it has no role argument.
DEFAULT_STATEMENT_CACHE_SIZE = 512
DEFAULT_MAX_CACHED_STATEMENT_LIFETIME = 3600

#: TaskQ's ``max_cacheable_statement_size``: 128 KiB, ample for the
#: comment-stripped ~20 KB dispatch claims and ~5 KB reclaim sweeps. asyncpg's
#: 15 KiB default had left their larger commented predecessors unprepared
#: (re-parsed and re-planned every round). The memory a raised cap allows is bounded by
#: ``this x statement_cache_size`` per connection. The one path that executes
#: those multi-kilobyte statements repeatedly is the dispatch claim, and
#: direct dispatcher connections pin plan_cache_mode=force_custom_plan in
#: their init hook. A dispatcher behind a prepared-statement-capable
#: transaction pooler keeps asyncpg's 15 KiB cap instead, so the large claim
#: remains an unnamed, custom-planned statement rather than depending on a
#: session GUC surviving a server-connection remap.
DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE: Final[int] = 131072
_ASYNCPG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE: Final[int] = 15360

#: ``TASKQ_POOL_MAX_QUERIES`` default: asyncpg recycles a pooled connection
#: after this many queries, inline on the releasing checkout. asyncpg's own
#: 50 000 pays a TCP connect, a TLS handshake and a credential fetch on a
#: busy worker's hot path every few minutes; a slow hygiene sweep is what a
#: pool with ``max_inactive_connection_lifetime`` already provides.
DEFAULT_POOL_MAX_QUERIES: Final[int] = 1_000_000

#: ``TASKQ_PG_CONNECT_TIMEOUT`` default (seconds): asyncpg's own 60 s per
#: host means a black-holed endpoint costs a minute before the next host is
#: tried.
DEFAULT_PG_CONNECT_TIMEOUT: Final[float] = 10.0

#: The ``TASKQ_POOL_MIN_SIZE`` token that resolves per pool (see
#: :func:`resolve_pool_min_size`).
POOL_MIN_SIZE_AUTO: Final[str] = "auto"


class StatementCacheKwargs(TypedDict):
    """The ``create_pool`` kwargs :func:`statement_cache_kwargs` produces."""

    statement_cache_size: int
    max_cached_statement_lifetime: int
    max_cacheable_statement_size: int


def _pg_endpoint(dsn: object) -> tuple[str, int, str] | None:
    """The canonical ``(host, port, database)`` of one Postgres DSN.

    ``None`` when the DSN does not parse into a network endpoint (a bare
    authority-less string, a multi-host list, a malformed port). Callers must
    read ``None`` as "cannot prove these endpoints differ", never as "they
    are different": the consequence of a false split is a prepared-statement
    cache and a session GUC pointed at a transaction pooler.
    """
    try:
        parsed = urlparse(str(dsn))
        query = parse_qs(parsed.query, keep_blank_values=True)
        # Match asyncpg's own resolver: percent-encoded host and database
        # octets are decoded before the connection is made. Comparing the raw
        # URI spellings would let one encoded PgBouncer DSN masquerade as a
        # different, direct endpoint and re-enable the unsafe cache/plan pin.
        host = unquote(parsed.hostname or "").lower()
        if host in {"127.0.0.1", "::1"}:
            # Loopback has two ordinary spellings; treating them as a split
            # would re-enable pooler-unsafe caching on the same endpoint.
            host = "localhost"
        if not host or "," in host:
            return None
        if parsed.port is not None:
            port = parsed.port
        else:
            # Mirror asyncpg's resolver (``_parse_hostlist``): a host-bearing
            # authority takes the authority port, else ``$PGPORT``, else 5432.
            # A ``?port=`` parameter never names the dialled socket - asyncpg
            # reads it only when no host authority supplies a port list, and
            # ``_parse_hostlist`` always supplies one for a host-bearing DSN.
            # Honouring it here lets a mistyped parameter split one PgBouncer
            # into two endpoints and re-enable the prepared-statement cache
            # this classifier exists to keep off a pooler.
            pgport = os.environ.get("PGPORT")
            if not pgport:
                port = 5432
            elif "," in pgport:
                # A multi-port value cannot name one endpoint.
                return None
            else:
                port = int(pgport)
    except (TypeError, ValueError):
        return None
    if parsed.path and parsed.path != "/":
        database = unquote(parsed.path.lstrip("/"))
    elif "dbname" in query and query["dbname"][-1]:
        database = query["dbname"][-1]
    elif "database" in query and query["database"][-1]:
        database = query["database"][-1]
    else:
        # Unspecified database defaults to $PGDATABASE or the username at
        # connect time; treat as ambiguous so same_pg_endpoint fails closed
        # toward pooler-safe settings rather than falsely splitting one pooler.
        return None
    return host, port, database


def same_pg_endpoint(first: object, second: object) -> bool:
    """Whether two DSNs dial the same server endpoint.

    This is the topology question behind ``TASKQ_PG_IS_POOLED`` with a split
    DSN pair: a pair whose endpoints are equal is not a split at all (an
    operator templating the same PgBouncer URL into both role variables, say),
    so treating it as one would hand the direct roles a prepared-statement
    cache and a session GUC across a pooler that remaps server connections.

    Ambiguity fails closed toward the pooler: a DSN that does not parse as an
    endpoint is reported as the same, because the cost of guessing wrong in
    that direction is a cold statement cache, while the other direction is the
    pooler-incompatible one. Host comparison is case-insensitive and a missing
    port means libpq's default 5432, so two spellings of one server compare
    equal.
    """
    left = _pg_endpoint(first)
    right = _pg_endpoint(second)
    if left is None or right is None:
        return True
    return left == right


def role_reaches_pooler(settings: TaskQSettings, *, direct_role: bool) -> bool:
    """Whether one of TaskQ's pool roles actually terminates at a pooler.

    ``TASKQ_PG_IS_POOLED`` is a deployment-wide declaration, but a
    split-DSN topology gives the direct roles their own non-pooler
    endpoint (``TASKQ_PG_DSN_DIRECT``: dispatcher, heartbeat, the
    per-slot pool, the admin/CLI pools), so the declaration must not strip
    their prepared-statement caches. Where neither role DSN is configured
    independently the roles share ``pg_dsn`` - the DSN the operator declared
    pooled - and every role reaches the pooler. Setting only ``pg_dsn_pooled``
    (with neither ``pg_dsn`` nor ``pg_dsn_direct`` explicitly configured)
    leaves ``pg_dsn_direct`` unset (``None``) and is not a split. Only when
    both roles resolve to distinct endpoints does ``has_separate_direct_dsn``
    report a split: the split is an endpoint question, never a "was the field
    set" one.

    *direct_role* names which family the caller is building: ``True`` for
    a pool dialed from the direct DSN, ``False`` for one dialed from the
    pooled DSN (the worker pool, the client pool).
    """
    if not getattr(settings, "pg_is_pooled", False):
        return False
    if not direct_role:
        return True
    # TaskQSettings (inherited by WorkerSettings) owns has_separate_direct_dsn,
    # so CLI/UI/DDL direct surfaces and worker direct pools share one topology check.
    return not getattr(settings, "has_separate_direct_dsn", False)


def statement_cache_kwargs(
    settings: TaskQSettings | None = None,
    *,
    direct_role: bool = False,
    dispatch_role: bool = False,
    pooler: bool | None = None,
) -> StatementCacheKwargs:
    """The ``create_pool`` kwargs carrying TaskQ's statement-cache tuning.

    Bridges :class:`~taskq.settings.TaskQSettings` to
    ``asyncpg.create_pool``: pass a loaded settings instance to read the
    operator-configured values (``TASKQ_STATEMENT_CACHE_SIZE`` /
    ``TASKQ_MAX_CACHED_STATEMENT_LIFETIME`` /
    ``TASKQ_MAX_CACHEABLE_STATEMENT_SIZE``), or ``None`` for the module
    constants above. The result is the base trio TaskQ pool sites resolve;
    a role with an open-ended statement family (the actor slot pool) may
    lower the entry count at its construction site.

    *direct_role* says whether the pool is dialed from the role family's
    direct DSN (see :func:`role_reaches_pooler`); it only matters under
    ``TASKQ_PG_IS_POOLED``. *dispatch_role* marks the dispatcher itself:
    when a transaction pooler is allowed to keep prepared statements, its
    large claim stays above asyncpg's own cacheable cap (and therefore
    custom-planned) instead of relying on a session GUC across remaps.
    *pooler* overrides the topology derivation for builders whose explicit
    DSN arguments, rather than the loaded settings, determine the endpoint.

    When the pool reaches a transaction-mode pooler
    (``TASKQ_PG_IS_POOLED``) the size/lifetime pair is ``0``/``0``
    regardless of the operator's cache tuning: a pooler that remaps server
    connections between statements can split a prepared statement's Parse
    from its Bind, and asyncpg's per-connection cache has no way to notice
    - the only safe cache size is zero. The knob deliberately wins over
    ``TASKQ_STATEMENT_CACHE_SIZE``: a nonzero cache under a remapping
    pooler is broken by definition, not a tuning trade-off. The exception
    is a pooler configured for prepared statements
    (``TASKQ_PG_POOLER_PREPARED_STATEMENTS``, PgBouncer >= 1.21 with
    ``max_prepared_statements``), where the operator has declared that the
    statements do survive across transactions.

    Call sites with a settings instance in scope resolve through this
    helper and forward the three values as **explicit** ``create_pool``
    kwargs (``statement_cache_size=kwargs["statement_cache_size"]`` …):
    pyright strict rejects a ``dict[str, int]`` splat against
    ``asyncpg.create_pool``'s typed keyword-only parameters, and the
    explicit forwarding keeps the call site type-traced. Sites without a
    settings instance (the testing fixtures) pass the constants directly.
    Returns a fresh dict.
    """
    if settings is None:
        return {
            "statement_cache_size": DEFAULT_STATEMENT_CACHE_SIZE,
            "max_cached_statement_lifetime": DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
            "max_cacheable_statement_size": DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE,
        }
    reaches_pooler = (
        role_reaches_pooler(settings, direct_role=direct_role) if pooler is None else pooler
    )
    if reaches_pooler and not settings.pg_pooler_prepared_statements:
        return {
            "statement_cache_size": 0,
            "max_cached_statement_lifetime": 0,
            "max_cacheable_statement_size": settings.max_cacheable_statement_size,
        }
    cacheable_size = settings.max_cacheable_statement_size
    if reaches_pooler and dispatch_role:
        cacheable_size = min(cacheable_size, _ASYNCPG_DEFAULT_MAX_CACHEABLE_STATEMENT_SIZE)
    return {
        "statement_cache_size": settings.statement_cache_size,
        "max_cached_statement_lifetime": settings.max_cached_statement_lifetime,
        "max_cacheable_statement_size": cacheable_size,
    }


#: Fraction of a connection's per-query bound an enqueue lock budget may
#: occupy. The remainder is what the server's refusal needs to be raised,
#: unwound to the savepoint and written back down the wire before the
#: client-side timer fires; a fifth of the bound is generous for a round
#: trip and still leaves the wait dominated by the budget itself.
_LOCK_BUDGET_COMMAND_TIMEOUT_SHARE = 0.8


# ── asyncpg pool sizing ─────────────────────────────────────────────────
#
# asyncpg 0.32 split the old ``min_size`` in two: ``init_size`` is the
# number of connections opened when the pool is built, and ``min_size`` is
# a floor the pool now *maintains*, replacing closed connections in the
# background and exempting the floor from
# ``max_inactive_connection_lifetime``. The floor is therefore not free:
# it changes which connections recycle. TaskQ resolves it per pool through
# :func:`resolve_pool_min_size` - ``0`` wherever a credential provider is
# active, because a pinned connection never expires and so never
# re-authenticates with a freshly fetched credential, and ``1`` for a
# static-credential pool, where a warm connection is worth more than the
# recycling of that single floor connection.


class PoolSizeKwargs(TypedDict):
    """The ``create_pool`` kwargs :func:`pool_size_kwargs` produces."""

    init_size: int
    min_size: int
    max_size: int


def pool_size_kwargs(init_size: int, max_size: int, *, min_size: int = 0) -> PoolSizeKwargs:
    """The ``create_pool`` sizing kwargs every TaskQ-built pool passes.

    *init_size* is the number of connections the pool opens up front (the
    warm ``max_size`` for the per-slot pool, one for the role pools);
    *max_size* is its ceiling. *min_size* defaults to ``0`` so
    ``max_inactive_connection_lifetime`` keeps recycling idle connections
    and every replacement authenticates with a freshly fetched credential;
    a caller passes :func:`resolve_pool_min_size`'s answer to raise the
    floor deliberately.

    A floor above the ceiling is refused here, naming the setting: asyncpg
    would refuse the same combination with a bare "min_size is greater than
    max_size" that names neither the knob nor the pool it came from. A floor
    above *init_size* raises the warm-up count to meet it (asyncpg requires
    ``init_size >= min_size``), which is what "the pool never drops below N"
    means for a pool that opens smaller.

    Forward the result as keyword arguments (``asyncpg.create_pool(dsn,
    **pool_size_kwargs(1, 4))``): pyright traces a ``TypedDict`` splat
    through ``create_pool``'s typed parameters, where a bare
    ``dict[str, int]`` splat would erase the types.
    """
    if min_size > max_size:
        raise ValueError(
            f"min_size ({min_size}) exceeds max_size ({max_size}): "
            "TASKQ_POOL_MIN_SIZE cannot be larger than the pool it pins"
        )
    return {
        "init_size": max(init_size, min_size),
        "min_size": min_size,
        "max_size": max_size,
    }


def clamp_pool_min_size(floor: int, max_size: int, *, pool_name: str) -> int:
    """Clamp ``TASKQ_POOL_MIN_SIZE`` to a pool whose ceiling is not a setting.

    ``pool_size_kwargs`` refuses a floor above the ceiling, which is right for
    the role pools (``TASKQ_DISPATCHER_POOL_SIZE`` and friends let the operator
    fix the mismatch). Three pools derive their ceiling from something else -
    the supervisor health pool from the health-checked worker count, the slot
    pool from ``max_concurrency``, and the UI admin pool from ``UI_POOL_MAX``
    - so a floor that is valid for the fleet would otherwise abort startup.
    Clamping keeps the operator's floor for those pools while naming, in the
    log, the exact pool, the configured floor and the ceiling it was cut to:
    silently degrading a documented operator pin would leave a warm-connection
    count nobody can explain.
    """
    if floor <= max_size:
        return floor
    from taskq.obs import get_logger

    get_logger(__name__).warning(
        "pool-min-size-clamped",
        pool=pool_name,
        configured_min_size=floor,
        clamped_min_size=max_size,
        max_size=max_size,
    )
    return max_size


def resolve_pool_min_size(
    raw: str | int, *, provider_backed: bool, where: str = "TASKQ_POOL_MIN_SIZE"
) -> int:
    """The asyncpg ``min_size`` floor a pool should be built with.

    *raw* is ``TASKQ_POOL_MIN_SIZE``: ``"auto"`` or a non-negative
    integer. ``"auto"`` resolves to ``0`` for a *provider_backed* pool
    (one built through a credential provider) and ``1`` otherwise.

    Why the two answers differ: asyncpg 0.32's ``min_size`` is a floor the
    pool *maintains* - it spawns background replacements and exempts them
    from ``max_inactive_connection_lifetime``. For a provider-backed pool
    that is exactly wrong: a pinned connection never expires, so it never
    re-authenticates with a freshly fetched credential, and the deployment
    runs on borrowed time after the token expires (#1323). For a pool
    built from a static DSN the floor only costs one idle connection and
    buys a warm one, so a quiet pool does not drain to zero and make the
    next caller - or the first dispatch of a burst - pay connection
    establishment.

    A configured integer is honoured for a static-credential pool. A
    provider-backed pool refuses any nonzero floor: pinning a connection
    would defeat per-connection credential refresh even when the operator
    asked for it explicitly. Raises :class:`ValueError` for anything else,
    naming *where* the value came from.
    """
    text = str(raw).strip().lower()
    if text == POOL_MIN_SIZE_AUTO:
        return 0 if provider_backed else 1
    try:
        floor = int(text)
    except ValueError as exc:
        raise ValueError(
            f"{where} must be '{POOL_MIN_SIZE_AUTO}' or a non-negative integer, got {raw!r}"
        ) from exc
    if floor < 0:
        raise ValueError(
            f"{where} must be '{POOL_MIN_SIZE_AUTO}' or a non-negative integer, got {raw!r}"
        )
    if provider_backed and floor > 0:
        raise ValueError(
            f"{where} must be 0 or '{POOL_MIN_SIZE_AUTO}' when a credential provider "
            "is active: a maintained floor pins a connection that cannot rotate "
            "onto a fresh credential"
        )
    return floor


class PoolLifecycleKwargs(TypedDict):
    """The ``create_pool`` lifecycle kwargs :func:`pool_lifecycle_kwargs`
    produces."""

    max_inactive_connection_lifetime: float
    max_queries: int
    timeout: float


#: How far :func:`pool_lifecycle_kwargs` may move a pool's idle lifetime.
_IDLE_LIFETIME_JITTER = 0.25


def pool_lifecycle_kwargs(settings: TaskQSettings) -> PoolLifecycleKwargs:
    """The connection-lifecycle ``create_pool`` kwargs for one pool.

    ``max_inactive_connection_lifetime`` carries the operator's
    ``TASKQ_POOL_MAX_INACTIVE_LIFETIME`` jittered by up to +/-25% per pool
    build. Without the jitter every pool of a fleet booted together
    recycles its idle connections on the same tick, so a warmed pool (the
    per-slot pool above all, whose connections are all opened at build
    time) hands the database a fleet-wide reconnect burst - each paying a
    TCP connect, a TLS handshake and, on a credential-provider deployment,
    a token fetch - instead of a steady trickle. A lifetime of ``0``
    disables recycling, and is passed through untouched (there is no
    instant to spread).

    ``max_queries`` (``TASKQ_POOL_MAX_QUERIES``) and ``timeout``
    (``TASKQ_PG_CONNECT_TIMEOUT``, asyncpg's per-host connect timeout) are
    forwarded as configured.

    Call this once per pool build - the jitter is the point, so two pools
    built from one settings instance must not share a draw.
    """
    lifetime = settings.pool_max_inactive_lifetime
    if lifetime > 0:
        lifetime *= 1.0 + random.uniform(  # noqa: S311  # Why: uniform is for reconnect-timing jitter, not cryptography; same non-crypto use as the notify reconnect back-off.
            -_IDLE_LIFETIME_JITTER, _IDLE_LIFETIME_JITTER
        )
    return {
        "max_inactive_connection_lifetime": lifetime,
        "max_queries": settings.pool_max_queries,
        "timeout": settings.pg_connect_timeout,
    }


# ── TCP keepalive on PostgreSQL sockets ──────────────────────────────
#
# A load balancer, NAT gateway or managed-PG proxy between a worker and
# its database drops an idle flow without telling either end. Without
# SO_KEEPALIVE the next statement discovers the dead socket mid-round (a
# dispatch round lost to a connection error that looks like a server
# fault), and an idle connection is exactly what a pool holds.

#: Seconds of idleness before the first keepalive probe.
_TCP_KEEPIDLE: Final[int] = 30
#: Seconds between probes once they start.
_TCP_KEEPINTVL: Final[int] = 5
#: Unanswered probes before the kernel reports the connection dead.
_TCP_KEEPCNT: Final[int] = 3


def apply_tcp_keepalive(sock: socket.socket) -> None:
    """Set the keepalive socket options on an established PostgreSQL socket.

    Linux calls the idle option ``TCP_KEEPIDLE``; macOS calls it
    ``TCP_KEEPALIVE``. Windows exposes the Linux names but expects
    milliseconds, unlike the seconds used on POSIX. Interval and probe-count
    options are set when the platform exposes them.
    """
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    if sys.platform == "win32":
        if hasattr(socket, "TCP_KEEPIDLE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, _TCP_KEEPIDLE * 1000)
        if hasattr(socket, "TCP_KEEPINTVL"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, _TCP_KEEPINTVL * 1000)
    else:
        if sys.platform == "darwin":
            if hasattr(socket, "TCP_KEEPALIVE"):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, _TCP_KEEPIDLE)
        elif hasattr(socket, "TCP_KEEPIDLE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, _TCP_KEEPIDLE)
        if hasattr(socket, "TCP_KEEPINTVL"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, _TCP_KEEPINTVL)
    if hasattr(socket, "TCP_KEEPCNT"):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, _TCP_KEEPCNT)


def keepalive_conn(conn: asyncpg.Connection, *, label: str) -> bool:
    """Apply keepalive to an established connection's socket.

    Returns ``True`` when the option was set. A connection double without
    a transport (or a wrapped connection) reports ``False`` and logs
    ``keepalive-skipped`` rather than raising: keepalive is socket hygiene,
    never a reason to fail a connection that otherwise works.
    """
    transport = getattr(
        conn, "_transport", None
    )  # Why: asyncpg exposes _transport for socket access and has no public keepalive API; getattr because a fake/wrapped connection may not have one.
    sock: socket.socket | None = (
        transport.get_extra_info("socket") if transport is not None else None
    )
    from taskq.obs import get_logger

    logger = get_logger(__name__)
    if sock is None:
        logger.info("keepalive-skipped", label=label, reason="socket-not-available")
        return False
    try:
        apply_tcp_keepalive(sock)
    except OSError as exc:
        # A unix-domain socket (a documented sidecar deployment) rejects every
        # TCP-level option, and a restricted sandbox can refuse the syscall.
        # This runs in every pool's ``init`` hook, where a raise fails the pool
        # build outright - keepalive is hygiene, never a connection failure.
        logger.info(
            "keepalive-skipped",
            label=label,
            reason="socket-option-unsupported",
            error=str(exc),
        )
        return False
    logger.info(
        "keepalive-applied",
        label=label,
        keepidle=_TCP_KEEPIDLE,
        keepintvl=_TCP_KEEPINTVL,
        keepcnt=_TCP_KEEPCNT,
    )
    return True


def pool_connection_init(
    *,
    label: str,
    keepalive: bool,
    reconnect_role: str | None = None,
    first_generation_connections: int = 0,
    warm_connections: int | None = None,
    pooler: bool = False,
    probe_timeout: float = DEFAULT_PG_CONNECT_TIMEOUT,
    inner: Callable[[asyncpg.Connection], Awaitable[None]] | None = None,
) -> Callable[[asyncpg.Connection], CoroutineType[Any, Any, None]]:
    """The per-connection hook a TaskQ-built pool installs as ``init=``.

    asyncpg runs ``init`` once for every *physical* connection a pool
    opens - the warm set built with the pool, then every replacement after
    an idle expiry, a ``max_queries`` cycle, a dropped backend or a
    credential reload - which makes it the one place per-connection
    hygiene can live: an option set on a connection after the pool is
    built is silently absent on the replacement, and asyncpg's release path
    runs ``RESET ALL`` besides.

    *first_generation_connections* is the pool's first generation: the
    ``init_size`` warm set plus the lazy growth up to ``max_size``. Those
    physical connections are the pool coming up, not churn, so only an open
    past that count is recorded as a reconnect on *reconnect_role*.
    *warm_connections* is the deprecated spelling of that argument (it meant
    "the warm set" when only the warm set was exempt); it is honoured for
    callers that pass it and resolves to *first_generation_connections*.

    *pooler* declares that the pool's endpoint is a transaction-mode pooler:
    the per-connection PG floor check then queries ``server_version_num`` over
    SQL instead of trusting the startup packet the pooler answered. A direct
    pool keeps the zero-RTT metadata read. *probe_timeout* bounds that check:
    hook after its own connect-timeout scope, so a pooler that accepts the
    handshake and then black-holes the query must not wedge pool creation or
    a replacement. A timeout terminates the suspect socket before the error
    propagates, making asyncpg's init-failure cleanup immediate.

    *inner* is a caller-owned per-connection hook - the registered
    connection's codec/state setup the per-slot pool inherits - and runs
    last, so its failure closes the connection the way asyncpg's own ``init``
    contract says.

    A hook with nothing to do is still returned: the pool keeps one init
    callable whatever its settings say, and the alternative (returning
    ``None`` from some arms) would make every call site branch.
    """
    if warm_connections is not None:
        warnings.warn(
            "pool_connection_init(warm_connections=...) is deprecated; pass "
            "first_generation_connections= (the warm set plus lazy growth to "
            "max_size) instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        first_generation_connections = warm_connections

    opened = 0

    async def _init(conn: asyncpg.Connection) -> None:
        nonlocal opened
        from taskq.backend._pg_capabilities import (
            probe_pg_capabilities,
            require_supported_pg,
        )

        try:
            async with asyncio.timeout(probe_timeout):
                require_supported_pg(await probe_pg_capabilities(conn, prefer_sql=pooler))
        except TimeoutError:
            conn.terminate()
            raise
        opened += 1
        # No await between the increment and this read, so the
        # first-generation/reconnect split is exact even when asyncpg opens
        # the warm set concurrently.
        if reconnect_role is not None and opened > first_generation_connections:
            from taskq.obs import record_pool_reconnect

            record_pool_reconnect(reconnect_role)
        if keepalive:
            keepalive_conn(conn, label=label)
        if inner is not None:
            await inner(conn)

    return _init


async def force_custom_plan(conn: asyncpg.Connection) -> None:
    """Pin one direct dispatcher connection to value-specific query plans.

    This runs in the pool's ``init`` hook for the first checkout;
    :func:`dispatch_connection_class` carries it through later release
    resets in the same reset batch. There is no startup-packet parameter
    and no added round in the claim loop. Callers must not install either
    mechanism on a transaction-pooler connection, where a session GUC need
    not survive the next server-connection remap.
    """
    await conn.execute("SELECT set_config('plan_cache_mode', 'force_custom_plan', false)")


_dispatch_connection_class: type[Any] | None = None


def dispatch_connection_class() -> type[Any]:
    """The direct dispatcher's fork-guarded connection class.

    asyncpg's release reset includes ``RESET ALL``, which would undo the
    init-time plan pin before the second checkout. Its documented
    ``get_reset_query`` extension lets the dispatcher re-apply the pin in
    the SAME reset batch: the driver's advisory-lock/cursor/listener/reset
    work is preserved verbatim and no statement or round trip is added to
    the next dispatch. The class is built once, like the base fork guard.
    """
    from taskq._forkguard import guarded_connection_class

    global _dispatch_connection_class
    if _dispatch_connection_class is not None:
        return _dispatch_connection_class

    _base = guarded_connection_class()

    class DispatchConnection(_base):  # type: ignore[misc, valid-type]  # Why: the base is the runtime fork-guard subclass; see guarded_connection_class.
        def get_reset_query(self) -> str:
            reset_query = cast("str", super().get_reset_query())
            plan_pin = "SET plan_cache_mode = force_custom_plan;"
            if not reset_query:
                return plan_pin
            return f"{reset_query}\n{plan_pin}"

    _dispatch_connection_class = DispatchConnection
    return _dispatch_connection_class


# ── PostgreSQL direct TLS (ALPN) ─────────────────────────────────────────

#: sslmodes asyncpg accepts alongside ``direct_tls=True``. Anything else
#: (``disable``, ``allow``, ``prefer``, or no sslmode at all, which means
#: ``prefer``) negotiates STARTTLS instead, so direct TLS is a
#: configuration conflict rather than a silent fallback.
_DIRECT_TLS_SSLMODES: Final[frozenset[str]] = frozenset({"require", "verify-ca", "verify-full"})


class DirectTlsKwargs(TypedDict, total=False):
    """The ``direct_tls`` kwarg :func:`direct_tls_kwargs` produces."""

    direct_tls: bool


def direct_tls_kwargs(direct_tls: bool, *, dsn: str | None) -> DirectTlsKwargs:
    """The ``direct_tls`` kwarg for a TaskQ-built pool or connection.

    ``TASKQ_PG_DIRECT_TLS`` opts into PostgreSQL direct TLS (TLS from the
    first byte, negotiated by the ``postgresql`` ALPN protocol, PG 17+)
    instead of STARTTLS. Returns ``{"direct_tls": True}`` when *direct_tls*
    is enabled and ``{}`` when it is not, so a disabled setting adds no
    keyword at all: duck-typed ``create_pool`` / ``connect`` doubles keep
    working unchanged.

    Enabled, *dsn* must already carry an explicit ``sslmode`` of
    ``require`` / ``verify-ca`` / ``verify-full``. A missing or weaker
    sslmode raises :class:`ValueError` here, before any socket is opened:
    asyncpg refuses the combination too, but only while parsing connection
    arguments, which is a long way from the operator who set the env var.
    The message names the DSN's sslmode and the remedy.
    """
    if not direct_tls:
        return {}
    sslmode = _dsn_sslmode(dsn)
    if sslmode not in _DIRECT_TLS_SSLMODES:
        rendered = f"sslmode={sslmode}" if sslmode else "no sslmode"
        raise ValueError(
            "direct TLS is enabled (TASKQ_PG_DIRECT_TLS=true) but the connection "
            f"DSN has {rendered}. Direct TLS requires an explicit "
            "sslmode=require, verify-ca or verify-full in TASKQ_PG_DSN "
            "(TASKQ_PG_DSN_DIRECT / TASKQ_PG_DSN_POOLED); set one, or disable "
            "TASKQ_PG_DIRECT_TLS."
        )
    return {"direct_tls": True}


def _dsn_sslmode(dsn: str | None) -> str | None:
    """The ``sslmode`` query parameter of *dsn*, lower-cased, or ``None``.

    ``None`` means "not set", which asyncpg treats as ``prefer``,
    deliberately distinguished from an explicit ``sslmode=disable`` so
    :func:`direct_tls_kwargs` can name which conflict the operator has.
    """
    if dsn is None:
        return None
    query = parse_qs(urlparse(str(dsn)).query, keep_blank_values=True)
    values = query.get("sslmode")
    if not values:
        return None
    # asyncpg's DSN resolver collapses repeated query keys to their last
    # value; match that precedence instead of validating a different mode.
    return values[-1].strip().lower() or None


_UI_POOL_COMMAND_TIMEOUT_SECS: Final[float] = 5.0
"""Per-query bound shared by TaskQ's UI/CLI pools and their lock-budget callers."""


def bounded_lock_budget_ms(budget_ms: float, command_timeout_secs: float | None) -> float:
    """Clamp one enqueue lock budget to fit inside its connection's bound.

    Each of the enqueue path's bounded waits is enforced server-side by a
    ``lock_timeout`` GUC whose expiry is the point: it produces the typed
    refusal (``MaxPendingLockTimeoutError``, ``UniqueForLockTimeoutError``,
    ``IdempotencyKeyLockTimeoutError``) naming which contention the caller
    lost and that retrying is the right response.

    A budget at or above the connection's own per-query timeout can never
    deliver that. asyncpg starts its client-side timer before the
    ``SET LOCAL lock_timeout`` has even executed, so it always fires
    first: the caller gets a bare ``TimeoutError`` naming nothing, the
    warning line never logs, the backpressure counter never moves, and
    the typed refusal is unreachable code. Clamping is what makes the
    configured budget mean what it says, an unclamped budget is not a
    longer wait, it is no verdict at all.

    ``command_timeout_secs`` of ``None`` is a connection with no
    client-side bound, so the budget stands as configured; so does a
    budget of ``0`` or less, which is the operator asking for an
    unbounded wait (the ``lock_timeout`` GUC convention).
    """
    if command_timeout_secs is None or command_timeout_secs <= 0 or budget_ms <= 0:
        return budget_ms
    return min(budget_ms, command_timeout_secs * 1000.0 * _LOCK_BUDGET_COMMAND_TIMEOUT_SHARE)


def lock_budget_command_timeout_secs(
    budgets_ms: Iterable[tuple[float, float]],
    *,
    floor_secs: float,
) -> float:
    """The per-query bound a TaskQ-built pool must carry to deliver its
    configured enqueue lock budgets.

    *floor_secs* is the bound sized for the shipped defaults, at the
    defaults each budget is delivered clamped to the floor's
    :data:`_LOCK_BUDGET_COMMAND_TIMEOUT_SHARE` share by
    :func:`bounded_lock_budget_ms`, so the floor is exactly what the
    pre-knob pool carried and a deployment that sets nothing keeps it.

    Each pair in *budgets_ms* is ``(configured_ms, default_ms)`` for one
    knob. A budget configured ABOVE its shipped default cannot be
    delivered inside the floor, the clamp would silently cap it back ,
    so the bound is re-derived as ``configured / share``: the widened
    budget occupies the same share of a larger bound, the clamp no
    longer bites, and the server-side ``lock_timeout`` still fires
    before the client-side timer (the race the clamp exists to win).
    Budgets at or below their default never move the bound, and neither
    does a non-positive one: an unbounded lock wait cannot fit inside
    any finite bound, and dropping the pool's per-query bound to honor
    one would remove the black-hole guard every other query relies on.
    """
    bound = floor_secs
    for configured_ms, default_ms in budgets_ms:
        if configured_ms > default_ms:
            bound = max(bound, configured_ms / 1000.0 / _LOCK_BUDGET_COMMAND_TIMEOUT_SHARE)
    return bound


#: The ``WorkerSettings`` fields carrying the admission-path lock budgets,
#: listed once so the dispatcher pool's bound derivation cannot drift onto a
#: different spelling.
ADMISSION_LOCK_BUDGET_FIELDS: Final[tuple[str, ...]] = (
    "token_bucket_lock_timeout_ms",
    "sliding_window_lock_timeout_ms",
)


def dispatcher_command_timeout_secs(settings: WorkerSettings) -> float:
    """The dispatcher pool's per-query bound, reconciled across its callers.

    The dispatcher pool serves two bounded workloads whose server-side
    budgets must always fire before asyncpg's client-side timer, or the
    refusal the caller was promised is replaced by a bare ``TimeoutError``:

    * the admission path's enqueue lock waits (``token_bucket_lock_timeout_ms``
      / ``sliding_window_lock_timeout_ms``), whose clamp derives
      ``configured / share`` from the floor (:func:`lock_budget_command_timeout_secs`);
    * the bounded maintenance sweeps, which arm ``statement_timeout`` (and the
      derived cumulative ``transaction_timeout``) from
      ``event_writer_statement_timeout_ms``. A raised batch budget above the
      floor would otherwise trip the client timer first: the sweep would
      report a timeout with no server cancellation behind it, and the breaker
      would count a client-side race instead of the database refusing a
      full-size bite.

    Both are expressed as the same 80 % share of the bound, so the server
    budget plus its unwind round trip fits inside the client's.
    """
    bound = lock_budget_command_timeout_secs(
        lock_budget_pairs(settings, ADMISSION_LOCK_BUDGET_FIELDS),
        floor_secs=settings.dispatcher_command_timeout,
    )
    batch_ms = float(settings.event_writer_statement_timeout_ms)
    if batch_ms > 0:
        bound = max(bound, batch_ms / 1000.0 / _LOCK_BUDGET_COMMAND_TIMEOUT_SHARE)
    return bound


def lock_budget_pairs(
    settings: TaskQSettings, field_names: Iterable[str]
) -> list[tuple[float, float]]:
    """``(configured, shipped default)`` per lock-budget knob named in
    *field_names*, the input :func:`lock_budget_command_timeout_secs`
    derives a TaskQ-built pool's per-query bound from.

    *settings* is the loaded settings model the knobs are read from (the
    client pool reads its enqueue knobs off ``TaskQSettings``; the
    dispatcher pool reads the admission knobs off ``WorkerSettings``);
    *field_names* lists that model's lock-budget field names, spelled once
    by each caller so the derivation cannot drift onto a different knob.
    The defaults are read off the model's field metadata, never restated.
    """
    pairs: list[tuple[float, float]] = []
    fields = type(settings).get_fields()
    for field_name in field_names:
        _field_type, field_info = fields[field_name]
        pairs.append((float(getattr(settings, field_name)), float(field_info.default)))
    return pairs


#: Bound on the pool-release path the retry guard's checkout owns: the
#: release-time ``reset()`` (``pg_advisory_unlock_all(); close all;
#: unlisten *; reset all;``) plus, on the max-queries/generation paths,
#: a graceful close. asyncpg's acquire-context release passes no timeout
#: (the holder falls back to the *acquire* timeout, which is ``None``
#: whenever acquire was unbounded), so a server that dies silently,
#: no fatal, no fin: a frozen/black-holed endpoint, parks that reset
#: forever, wedging the caller's task and ``pool.close()`` (the
#: hang). Five seconds matches the repo-wide teardown bound
#: (``taskq._close.CLOSE_TIMEOUT_SECS``): the reset is sub-millisecond
#: on a live server, so the bound only ever fires against a dead one,
#: where asyncpg's timeout handler terminates the connection and frees
#: the holder, and the pool reopens a fresh connection on the next acquire.
#: Module-level so tests shrink it as a seam (the ``CLOSE_TIMEOUT_SECS``
#: convention).
_POOL_RELEASE_RESET_TIMEOUT_SECS: Final[float] = 5.0


class _RetryGuard:
    """One attempt's pool discipline, handed to the op by
    :func:`_with_fresh_connection_retry`.

    Two channels, one object:

    * :meth:`checkout`: the bounded acquire/release the op runs its
      statements inside. Replaces a bare ``async with pool.acquire()``:
      when *acquire_timeout* is supplied it is forwarded to
      :func:`_bounded_checkout` so pool-exhaustion waits are bounded, while
      omitting it leaves the acquire unbounded (pool backpressure). The
      RELEASE always carries :data:`_POOL_RELEASE_RESET_TIMEOUT_SECS` and never
      raises: a reset that fails or times out is pool hygiene, not part
      of the op's semantics. asyncpg's release path already terminates
      the connection on any reset failure, so swallowing costs nothing
      but a log line, and it buys two fixes at once: an op whose
      work committed but whose release hit a parked/dead connection
      returns its RESULT instead of an error that invites a
      duplicate-on-retry, and a reset sent into a silently-dead server
      times out instead of parking the caller (and ``pool.close()``)
      forever.
    * :meth:`mark_wrote`: the durability flag the retry decision reads.
      The op calls it immediately after the first point at which a write
      has become DURABLE: an autocommit statement's acknowledgement, or
      the transaction COMMIT's acknowledgement (see the wrapper's
      docstring for why after-the-ack, not before-the-write).

    Not thread-safe and not reusable across attempts: the wrapper builds
    a fresh guard per attempt, so a retry's flag starts clear.
    """

    __slots__ = ("_acquire_timeout", "_operation", "_pool", "wrote")

    def __init__(
        self,
        pool: CheckoutPool,
        operation: str,
        *,
        acquire_timeout: float | None = None,
    ) -> None:
        self._pool = pool
        self._operation = operation
        self._acquire_timeout = acquire_timeout
        self.wrote = False

    def mark_wrote(self) -> None:
        """Record that this attempt has made a write durable.

        Idempotent and one-way: once a write is acknowledged, no later
        event in the same attempt can un-commit it.
        """
        self.wrote = True

    def checkout(self) -> AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy]:
        """``async with guard.checkout() as conn:``: acquire, run, bounded
        release.

        The release is bounded and never raises (see the class docstring);
        whatever the body raised or returned is what escapes the context
        manager.
        """
        if self._acquire_timeout is None:
            return _bounded_checkout(self._pool, self._operation)
        return _bounded_checkout(
            cast("asyncpg.Pool", self._pool),
            self._operation,
            acquire_timeout=self._acquire_timeout,
        )


class CheckoutPool(Protocol):
    """The pool surface a bounded checkout needs, and nothing more.

    Satisfied by ``asyncpg.Pool`` (whose ``acquire()`` is both awaitable and
    an async context manager) and by context-manager-only adapters such as
    :class:`taskq.web._pool.BoundedPool`, which own their own acquire bound
    and release discipline. Narrow on purpose: a read seam typed against this
    protocol accepts either, so the standalone admin pages can read through a
    bounded pool without claiming a full pool's write/sweep machinery.

    ``timeout`` mirrors ``asyncpg.Pool.acquire``: a caller that holds its own
    deadline (a sweep arm, a post-commit delivery) passes it here, and an
    adapter that already owns a configured bound falls back to that bound
    when the caller supplies none.
    """

    def acquire(
        self, *, timeout: float | None = None
    ) -> AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy]: ...


async def _bounded_release(
    pool: asyncpg.Pool,
    conn: asyncpg.pool.PoolConnectionProxy,
    operation: str,
) -> None:
    """Release a pool checkout with the reset bound, never raising.

    Shared by :func:`_bounded_checkout` and the dispatch round, which acquires
    explicitly (it times its own wait) but must not let a post-commit release
    error discard claimed rows. Why swallow: the holder's own release path
    terminates the connection on any reset failure (asyncpg pool.py), so the
    pool is already consistent. Raising would either mask the op's real
    outcome with pool hygiene (on the error path) or hand the caller a failure
    for work that committed (on the success path), which is precisely the
    duplicate-invitation this exists to remove.
    """
    try:
        await pool.release(conn, timeout=_POOL_RELEASE_RESET_TIMEOUT_SECS)
    except Exception as exc:
        from taskq.obs import get_logger

        get_logger(__name__).warning(
            "pool-release-failed",
            kind="pool_release_failed",
            operation=operation,
            error=repr(exc),
        )


@overload
def _bounded_checkout(
    pool: CheckoutPool, operation: str, *, acquire_timeout: None = None
) -> AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy]: ...


@overload
def _bounded_checkout(
    pool: asyncpg.Pool, operation: str, *, acquire_timeout: float | None = None
) -> AbstractAsyncContextManager[asyncpg.pool.PoolConnectionProxy]: ...


@asynccontextmanager
async def _bounded_checkout(
    pool: CheckoutPool,
    operation: str,
    *,
    acquire_timeout: float | None = None,
) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy, None]:
    """The bounded acquire/release one attempt's statements run inside:
       :meth:`_RetryGuard.checkout`'s implementation, shared with the read,
       schedule, and batch paths that run no retry wrapper and so have no
    guard of their own sweep).

       Replaces a bare ``async with pool.acquire()``: the acquire is
       unchanged unless *acquire_timeout* is given (a site that already
       bounded its acquire, such as the notify-pool sweeps' dispatcher
       command timeout, keeps that bound verbatim), but the RELEASE carries
       :data:`_POOL_RELEASE_RESET_TIMEOUT_SECS` and never raises: a reset
       that fails or times out is pool hygiene, not part of the op's
       semantics. asyncpg's release path already terminates the connection
       on any reset failure, so swallowing costs nothing but a log line, and
    it buys two fixes at once: an op whose work committed but whose
       release hit a parked/dead connection returns its RESULT instead of an
       error that invites a duplicate-on-retry, and a reset sent into a
       silently-dead server times out instead of parking the caller (and
       ``pool.close()``) forever.

       *operation* names the call site in the ``pool-release-failed``
       WARNING, the operator's one observable trace of the swallowed
       failure.
    """
    # Only a raw asyncpg.Pool provides the awaitable acquire and the release
    # half below; an adapter such as BoundedPool owns both itself, so it takes
    # the context-manager branch and the bound passes straight through to it.
    raw_pool = cast("asyncpg.Pool", pool)
    acquired: object
    if acquire_timeout is None:
        acquired = pool.acquire()
    else:
        acquired = raw_pool.acquire(timeout=acquire_timeout)
    if isinstance(acquired, Awaitable):
        # asyncpg's acquire() is documented as both awaitable and an
        # async context manager; the await form is the one that lets
        # the release below carry its own timeout: the context
        # manager's __aexit__ releases with no timeout, so the holder
        # falls back to the (unbounded) acquire timeout instead.
        conn = await acquired
        try:
            yield conn
        finally:
            await _bounded_release(raw_pool, conn, operation)
    else:
        # A context-manager-only pool adapter or stand-in owns its checkout
        # lifecycle. In production, BoundedPool delegates the raw asyncpg pool
        # back through this helper, so its acquire/release still take the
        # awaitable branch above; a context-only test double has no network
        # release to bound.
        async with acquired as conn:
            yield conn


async def _with_fresh_connection_retry[T](  # pyright: ignore[reportUnusedFunction]  # Why: the shared dead-on-acquire guard, its callers are the enqueue and bulk-cancel modules; private usage is declared at each import site.
    pool: CheckoutPool,
    op: Callable[[_RetryGuard], Awaitable[T]],
    *,
    operation: str,
    acquire_timeout: float | None = None,
) -> T:
    """Run *op* once, retrying once when the pool hands out a just-killed
    connection, and only when no write has become durable yet.

    Shared home for every "acquire from the pool, use immediately" caller,
    the enqueue paths and the bulk-cancel drain, so the recovery
    discipline exists once instead of per call site. *op* receives a
    :class:`_RetryGuard` and must run every pool checkout through
    ``guard.checkout()`` (bounded release, release errors never raised)
    and call ``guard.mark_wrote()`` at its first durability point.

    Why the retry exists: a pooled connection whose backend Postgres has
    terminated (restart, failover, ``pg_terminate_backend``) learns of its
    death in two event-loop steps: the server's FATAL ErrorResponse arrives
    first and, with no in-flight query to attribute it to, parks
    asyncpg's protocol in its error-consume state; only a later
    ``connection_lost`` callback marks the connection closed. In the gap,
    ``Pool.acquire``'s ``is_closed()`` guard still passes, so the pool can
    hand a caller a connection whose first statement fails locally with
    ``asyncpg.InternalClientError``: the driver reports a **protocol desync**
    (its message numbers an internal connection state and says another
    operation is in progress, which tells a reader nothing about the cause).
    That error matches no except clause written against the database's own
    error types, yet the condition behind it is physically a dropped
    connection. The
    boundary treats that first-statement failure as what it is, a
    transient connection loss, and retries once. The retry always lands
    on a genuinely fresh connection: releasing the poisoned one cannot
    complete (its reset hits the same parked state), the release path
    terminates it, and the next acquire reconnects.

    When the retry is REFUSED (``guard.wrote``): an ``InternalClientError``
    raised by the op *after* the attempt marked a write durable means the
    connection died between that write's acknowledgement and a LATER
    statement of the same attempt (a post-INSERT read, a savepoint
    RELEASE, a COMMIT-adjacent restore). Re-running the op would re-issue
    the write with the same identity against a fresh connection, so the
    error propagates instead. What that re-run actually produces (the
    enqueue table's ``id`` is the primary key, and the op's args carry
    their id): a ``UniqueViolationError`` for an enqueue that already
    committed and will run: an error handed back for work that
    SUCCEEDED, which is the first half of that harm. The second half is
    the invitation that error creates: a caller that retries it generates
    a fresh id (a new enqueue call does), and THAT row lands: the actual
    job-runs-twice route, and why idempotency keys remain the dedup
    channel for the retry the caller chooses. The marker is set after the
    write's acknowledgement, not before the write is issued, on purpose:
    the dead-on-acquire case this wrapper exists for can strike the write
    statement itself (the plain enqueue arm's INSERT is its first
    statement), and a locally-poisoned protocol rejects that statement
    before anything reaches the server, unmarked, so the retry runs and
    nothing can conflict. Marking before the write would refuse that
    retry and regress the wrapper's whole purpose; the only marking point
    that is correct for both orderings is the acknowledgement.

    What the retry does not have to gate: a release-time failure after the
    op's body finished. The guard's checkout bounds the release and never
    raises it (asyncpg terminates the connection either way), so the op's
    result stands: a caller whose enqueue committed gets its row, not an
    error inviting a re-enqueue. Only errors raised by the op's own
    statements reach this wrapper's catch.

    An ``InternalClientError`` from the retry is a real driver state bug,
    not this race, and propagates.

    The MIGRATION PREPARED-CACHE aftermath rides the same boundary: a
    long-lived pool whose prepared statement a DDL change invalidated
    (a column type widened, an arbiter replaced) fails its next statement
    with ``asyncpg.InvalidCachedStatementError`` — asyncpg aborts the
    block, clears its cache, and the re-prepare on the NEXT drive
    succeeds. The same one-bounded-re-drive and the same no-durable-write
    rule apply: retry only when ``guard.wrote`` is false (the failed
    statement wrote nothing), never after a committed/ambiguous write,
    and never for the schema errors the re-prepare would honestly raise
    again (a real schema fault is not a cache artifact; its second raise
    propagates).
    """
    # Why deferred: this module is import-light by design (no asyncpg or
    # taskq runtime imports at module scope), and both names serve only
    # this cold path, the same discipline ``with_connection_init``
    # follows for its close helper.
    from asyncpg.exceptions import InternalClientError, InvalidCachedStatementError

    guard = _RetryGuard(pool, operation, acquire_timeout=acquire_timeout)
    try:
        return await op(guard)
    except (InternalClientError, InvalidCachedStatementError) as exc:
        if guard.wrote:
            # A write from this attempt is already acknowledged; re-running
            # op would re-issue it with the same identity: against the
            # enqueue table's primary key that is a UniqueViolationError
            # for work that succeeded, and the error invites the caller's
            # fresh-id retry that does run the job twice. The
            # driver error for a committed write is ambiguous, but never
            # that invitation; idempotency keys remain the caller's dedup
            # channel for the retry they choose to issue.
            raise
        from taskq.obs import get_logger

        get_logger(__name__).warning(
            "pool-conn-dead-on-acquire"
            if isinstance(exc, InternalClientError)
            else "pool-prepared-statement-invalidated",
            kind="pool_conn_dead_on_acquire"
            if isinstance(exc, InternalClientError)
            else "pool_prepared_statement_invalidated",
            operation=operation,
            error=repr(exc),
        )
        # The single bounded re-drive: asyncpg's own cache invalidation /
        # re-prepare owns the next statement. A genuine schema fault
        # re-raises on this drive and propagates — no retry loop hides it.
        return await op(_RetryGuard(pool, operation, acquire_timeout=acquire_timeout))


def unwrap_physical_conn(conn: object) -> object:
    """Return the underlying asyncpg ``Connection`` behind a pool proxy, or *conn* itself.

    ``asyncpg`` mints a per-acquire ``PoolConnectionProxy`` whose ``_con``
    attribute references the weak-referenceable physical ``Connection``.
    Raw connections have no ``_con`` and return themselves; a detached proxy
    whose ``_con`` is ``None`` falls back to *conn* so callers never key on
    ``None``.
    """
    underlying: object = getattr(conn, "_con", None)
    return conn if underlying is None else underlying


# ── Caller-owned connection write discipline ──────────────────────────
#
# asyncpg runs one operation per connection at a time, and a connection
# carrying transaction state is one unit of work: two overlapping writes
# surface as a raw ``InterfaceError`` on a healthy connection and can
# strand the caller's open transaction. The transactional-enqueue paths
# (taskq.client) and the workflow emit/cursor paths (taskq.workflows)
# share this registry so overlap WITHIN and ACROSS those surfaces on one
# connection is refused up front with the surface's own typed error
# instead.

_ACTIVE_CALLER_CONNS: set[int] = set()
"""``id()`` of every connection currently carrying an in-flight
caller-owned TaskQ write."""


@asynccontextmanager
async def _guard_caller_conn(
    conn: ConnLike | None,
    *,
    refuse: Callable[[str], Exception],
) -> AsyncGenerator[None, None]:
    """Reject overlapping caller-owned TaskQ writes on one connection.

    *refuse* builds the refusing surface's own typed error from the
    message (``EmitTransactionError`` for the workflow surfaces,
    ``ConcurrentConnectionError`` for the enqueue surfaces). ``conn=None``
    (the pool-checkout paths and the in-memory buffered path, which
    never touches a connection) is a no-op.
    """
    if conn is None:
        yield
        return
    key = id(conn)
    if key in _ACTIVE_CALLER_CONNS:
        raise refuse(
            "connection= already carries an in-flight TaskQ write (enqueue or "
            "workflow emit); a connection that carries transaction state is "
            "one unit of work - give each concurrent unit its own connection."
        )
    _ACTIVE_CALLER_CONNS.add(key)
    try:
        yield
    finally:
        _ACTIVE_CALLER_CONNS.discard(key)


# ── Factory type aliases (PEP 695) ─────────────────────────────────────
#
# Zero-arg async factories, closures that capture whatever they need
# (DSN, sizing, credentials). The worker invokes them at the right point
# in its startup sequence and closes the result via AsyncExitStack.
# Returning the concrete ``asyncpg`` / ``redis`` types keeps pyright strict
# happy end-to-end. The aliases are lazily resolved by pyright; at runtime
# they are opaque ``TypeAliasType`` objects (never resolved by application code).

type PoolFactory = Callable[[], Awaitable[asyncpg.Pool]]
type ConnFactory = Callable[[], Awaitable[asyncpg.Connection]]
type RedisFactory = Callable[[], Awaitable[redis_async.Redis]]  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; matches WorkerDeps.redis_client typing.


# ── Inheritable per-connection init hooks ────────────────────────────
#
# A connection built by a bare factory is opaque: anything applied to it
# after connect, a ``set_type_codec`` registration, a prepared-statement
# warmup, lives in the driver's per-connection state, which exposes no
# read-back, so a second connection the worker builds for the same role
# cannot replay it. The per-slot transaction pool is exactly such a
# second connection family: it shadows the loop-registered
# ``asyncpg.Connection`` once ``max_concurrency > 1``
# (``taskq.worker._bootstrap._maybe_open_slot_pool``). A registration
# whose hook is declared on the factory, though, is replayable: the
# worker reads the hook off the registration and installs it as the
# slot pool's ``init``, so the codec the application registered decodes
# identically at every concurrency. ``with_connection_init`` is the
# declaring wrapper for a hand-rolled factory;
# :func:`taskq.auth.make_dedicated_conn_factory` declares its ``setup``
# hook the same way.

#: Attribute a factory sets to declare the per-connection init hook it
#: applies. Private on purpose: the name is an implementation detail
#: shared by the writers (``with_connection_init``,
#: ``make_dedicated_conn_factory``) and the single reader below, apps
#: declare hooks through those, never by setting the attribute directly.
_CONNECTION_INIT_HOOK_ATTR: Final[str] = "taskq_connection_init_hook"


def with_connection_init(
    factory: ConnFactory,
    init: Callable[[asyncpg.Connection], Awaitable[None]],
) -> ConnFactory:
    """Wrap a connection factory so *init* runs on every connection it
    opens, and so the worker's per-slot pool can inherit the same hook.

    *init* is applied to each produced connection exactly once, right
    after the factory returns it, the ``setup=`` hook position in
    ``asyncpg.connect``. This is the channel through which per-connection
    setup (registering type codecs, preparing statements) reaches the
    connections an actor actually runs on: when the wrapped factory
    provides the LOOP-scope ``asyncpg.Connection`` registration and the
    worker activates its per-slot transaction pool, the worker reads the
    declared hook off the registration and passes it as the slot pool's
    ``init``, so every slot connection gets the same setup. Applied
    directly to one live connection instead, the same setup is invisible
    to the slot pool (the driver exposes no read-back) and silently
    absent above ``max_concurrency = 1``.

    Declare the hook here, not inside *factory* as well: the wrapper
    applies it, so a factory that also applies it would run it twice on
    the LOOP-scope connection. If *init* raises, the produced connection
    is closed (bounded) before the error propagates, a failed hook
    means no usable connection, matching asyncpg's own hook contract.
    """

    # Why no return annotation: di registers factories like this one and
    # resolves type hints at registration time (``_collect_dep_edges``),
    # and this module keeps asyncpg under TYPE_CHECKING, a runtime-
    # evaluated ``-> asyncpg.Connection`` would raise NameError there.
    # The declared ``ConnFactory`` return type of this wrapper keeps the
    # boundary typed; pyright infers the body.
    async def _wrapped():
        conn = await factory()
        try:
            await init(conn)
        except BaseException:
            # Why deferred: this module is import-light by design (no
            # taskq runtime imports above), and the failure path is cold.
            # Why bounded: a hook failure during di bootstrap must not
            # leak the connection, and a dead PG must not turn that
            # cleanup into a wedge. The helper never raises, so the
            # hook's own error is always the one that propagates.
            from taskq._close import CLOSE_TIMEOUT_SECS, close_conn_bounded

            await close_conn_bounded(conn, "with-connection-init", CLOSE_TIMEOUT_SECS)
            raise
        return conn

    setattr(_wrapped, _CONNECTION_INIT_HOOK_ATTR, init)
    return _wrapped


def connection_init_hook(
    factory: object,
) -> Callable[[asyncpg.Connection], Awaitable[None]] | None:
    """The init hook *factory* declares, if it declares one.

    The read half of the inheritance channel, public so an application
    that hand-rolls its factories can verify its declaration is visible
    the way the worker sees it. Returns the hook exactly as declared (so
    the slot pool installs the very callable the LOOP-scope connection
    got), or ``None`` when the factory carries no declaration, a bare
    closure, a raw ``asyncpg.connect`` partial, in which case nothing
    about its per-connection setup is recoverable.
    """
    hook = getattr(factory, _CONNECTION_INIT_HOOK_ATTR, None)
    if not callable(hook):
        return None
    # Why the string form: asyncpg is TYPE_CHECKING-only in this module,
    # and cast() evaluates its type argument at runtime. The attribute is
    # write-only from the two typed declaring sites above; getattr erases
    # that, so the cast restores the declared contract.
    return cast("Callable[[asyncpg.Connection], Awaitable[None]]", hook)


@dataclass(slots=True)
class WorkerConnections:
    """Per-role connection overrides for the worker.

    Each role has a ``<role>`` (pre-constructed, caller-owned) and a
    ``<role>_factory`` (zero-arg async factory, TaskQ-owned) slot.
    Leave both ``None`` for DSN-based construction (the default).

    A factory can declare the credential provider it builds through (see
    :func:`taskq.auth.credential_provider_of`), and that provider is
    TaskQ-owned too: the worker closes every provider declared across these
    factories once, after every pool, connection and Redis client built
    through it, on normal exit and on a startup failure after ownership
    transfers to the worker.  One provider therefore serves exactly one worker
    run: it must not be shared with a
    :class:`taskq.TaskQ` client (which keeps providers caller-owned unless
    ``close_pg_provider`` / ``close_redis_provider`` opts in) and must not be
    reused by a second worker run.

    Example, AAD-managed-identity worker::

        from azure.identity.aio import DefaultAzureCredential
        from taskq.aad import EntraIdProvider
        from taskq.auth import make_pg_pool_factory
        from taskq.connections import WorkerConnections

        cred = DefaultAzureCredential()
        provider = EntraIdProvider(cred)

        connections = WorkerConnections(
            dispatcher_pool_factory=make_pg_pool_factory(
                settings.pg_dsn_direct, provider, max_size=settings.dispatcher_pool_size,
            ),
            heartbeat_pool_factory=make_pg_pool_factory(
                settings.pg_dsn_direct, provider,
                max_size=settings.heartbeat_pool_size,
                command_timeout=settings.heartbeat_command_timeout,
            ),
            worker_pool_factory=make_pg_pool_factory(
                settings.pg_dsn_pooled, provider, max_size=settings.worker_pool_size,
            ),
        )

    Example, share an app-wide pool (caller-owned)::

        connections = WorkerConnections(worker_pool=app_state.pg_pool)
    """

    # ── Postgres pools ───────────────────────────────────────────────
    dispatcher_pool: asyncpg.Pool | None = None
    """Dispatcher pool (pg_dsn_direct role). Caller-owned if set."""
    dispatcher_pool_factory: PoolFactory | None = None
    """Factory for the dispatcher pool. TaskQ-owned."""

    heartbeat_pool: asyncpg.Pool | None = None
    """Heartbeat pool (pg_dsn_direct, heartbeat_command_timeout). Caller-owned."""
    heartbeat_pool_factory: PoolFactory | None = None
    """Factory for the heartbeat pool. TaskQ-owned. ``command_timeout`` is
    your responsibility when overriding, set it on ``create_pool``."""

    worker_pool: asyncpg.Pool | None = None
    """Worker pool (pg_dsn_pooled role). Caller-owned."""
    worker_pool_factory: PoolFactory | None = None
    """Factory for the worker pool. TaskQ-owned."""

    # ── Postgres dedicated connections ───────────────────────────────
    notify_conn: asyncpg.Connection | None = None
    """Dedicated LISTEN connection. Caller-owned. TaskQ still issues LISTEN."""
    notify_conn_factory: ConnFactory | None = None
    """Factory for the LISTEN connection. TaskQ-owned."""

    leader_conn: asyncpg.Connection | None = None
    """Dedicated advisory-lock connection. Caller-owned."""
    leader_conn_factory: ConnFactory | None = None
    """Factory for the advisory-lock connection. TaskQ-owned."""

    # ── Redis ────────────────────────────────────────────────────────
    redis_client: redis_async.Redis | None = None  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; matches WorkerDeps.redis_client typing.
    """Redis client for progress fanout / rate limiting. Caller-owned."""
    redis_client_factory: RedisFactory | None = None
    """Factory for the Redis client. TaskQ-owned.

    Factories created via :func:`taskq.auth.make_redis_client_factory`
    inherit TaskQ's shared resilience defaults automatically via
    :func:`taskq._redis_client.build_redis_resilience_kwargs`
    (``health_check_interval=30``, ``socket_keepalive=True`` on TCP URLs,
    5s ``socket_timeout`` and ``socket_connect_timeout``, a 1-attempt
    exponential-backoff ``Retry`` with ``retry_on_error=[ConnectionError,
    TimeoutError]``, and optional RESP ``protocol``). A custom non-TaskQ
    factory replaces the TaskQ-built client and must apply these kwargs
    itself — without them an idle-closed broker connection surfaces as a
    raw ``ConnectionError`` in the progress-stream pubsub and as
    rate-limiter warning noise (see ``docs/guides/managed-identities.md``).
    A credential-backed factory also fetches and validates one credential
    before it returns the client, so building it is bounded network I/O
    rather than a pure constructor."""

    def __post_init__(self) -> None:
        """Reject concrete + factory for the same role (configuration error)."""
        for concrete, factory in (
            ("dispatcher_pool", "dispatcher_pool_factory"),
            ("heartbeat_pool", "heartbeat_pool_factory"),
            ("worker_pool", "worker_pool_factory"),
            ("notify_conn", "notify_conn_factory"),
            ("leader_conn", "leader_conn_factory"),
            ("redis_client", "redis_client_factory"),
        ):
            if getattr(self, concrete) is not None and getattr(self, factory) is not None:
                raise ValueError(
                    f"WorkerConnections: provide either {concrete!r} or "
                    f"{factory!r}, not both (role would be ambiguous)."
                )

    def has_any(self) -> bool:
        """True if any override (concrete or factory) is set."""
        return any(
            getattr(self, name) is not None
            for name in (
                "dispatcher_pool",
                "dispatcher_pool_factory",
                "heartbeat_pool",
                "heartbeat_pool_factory",
                "worker_pool",
                "worker_pool_factory",
                "notify_conn",
                "notify_conn_factory",
                "leader_conn",
                "leader_conn_factory",
                "redis_client",
                "redis_client_factory",
            )
        )

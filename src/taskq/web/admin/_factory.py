"""Admin UI router factory: Jinja2 setup, auth hook, route registration.

Importing this module requires the ``taskq[fastapi]`` optional extra.
"""

import asyncio
import hashlib
import importlib
import pkgutil
import re
import secrets
import time
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast
from urllib.parse import urlsplit

import asyncpg
import structlog
from fastapi import APIRouter, Depends, HTTPException, Request, params
from fastapi.responses import RedirectResponse, Response
from fastapi.routing import APIRoute
from jinja2 import Environment, PackageLoader
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.gzip import GZipMiddleware as _GZipMiddleware
from starlette.routing import BaseRoute
from starlette.types import ASGIApp, Receive, Scope, Send

from taskq._fire_policy import ActorFirePolicyLike
from taskq.backend._protocol import Backend
from taskq.backend.postgres import PostgresBackend
from taskq.constants import (
    _IDENT_RE,  # pyright: ignore[reportPrivateUsage]  # Why: canonical identifier regex; reusing the shared validation pattern rather than redefining it.
    DEFAULT_PROGRESS_MAX_SSE_CONNECTIONS,
)
from taskq.obs._redact_exc import mask_credentials, mask_credentials_only
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.registry import registry as _rl_singleton
from taskq.settings import TaskQSettings
from taskq.web._client_wiring import resolve_client_schema
from taskq.web._pool import BoundedPool
from taskq.web._settings import resolve_router_settings
from taskq.web._stream_broker import ResolverKind
from taskq.web.admin import _static
from taskq.web.admin._auth_redirect import AuthRedirects, request_route_path
from taskq.web.admin._bounded_read import (
    _SET_STATEMENT_TIMEOUT,  # pyright: ignore[reportPrivateUsage]  # Why: reusing the admin's shared transaction-local statement_timeout setup SQL.
)
from taskq.web.admin._constants import (
    BADGE_CHIP_BASE,
    STATUS_CHIP_CLASSES,
    STATUS_TEXT_CLASSES,
)
from taskq.web.admin._error_handling import (
    AdminErrorBoundaryRoute,
    HostApplication,
    apply_dynamic_cache_control,
    apply_framing_headers,
    framing_policy,
    install_admin_error_handlers,
    uninstall_admin_error_handlers,
)
from taskq.web.admin._fleet_memo import FleetSnapshotMemo
from taskq.web.admin._pool_backend import (
    AdminMutationBackend,
    AdminReadBackend,
    read_backend_over_pool,
)
from taskq.web.admin._route_table import iter_route_names
from taskq.web.admin._state import (
    _ADMIN_STATE_ATTRS,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical key inventory this module's setup/teardown pair writes and deletes.
    admin_pool_ready,
    dedicated_stream_pool,
    get_or_create_admin_runtime_state,
    is_namespaced_admin_state,
    resolve_live_admin_acquire_timeout,
    resolve_live_backend,
    resolve_live_pg_pool,
    resolve_live_redis_client,
    resolve_live_settings,
    resolve_live_stream_pool,
    resolve_state_attr,
    resolve_state_optional,
)
from taskq.web.admin.auth._session import ascii_tokens_match, current_sso_logout_token

if TYPE_CHECKING:
    # Why: the admin package must stay importable without the TaskQ client (and
    # the worker it builds), so the client is named for typing only.
    from taskq.client._taskq import TaskQ

logger = structlog.get_logger("taskq.web.admin")


# ── GZip middleware (static assets only, not HTML) ──────────────────────


class GZipStaticOnly(_GZipMiddleware):
    """GZip only static assets (/static/*), not HTML or JSON responses."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            path: str = scope.get("path", "")
            if "/static/" not in path:
                await self.app(scope, receive, send)
                return
        await super().__call__(scope, receive, send)


# ── Jinja2 filter: humanized relative timestamps ────────────────────────
#
# Every timestamp the admin UI renders was written by the database clock
# (`clock_timestamp()`), so the age of a row belongs to the database's clock
# domain. Answering "how stale is this?" by subtracting from this process's
# `datetime.now()` makes every rendered age wrong by exactly the app-to-database
# skew, ntp drift, a paused vm, a container clock, WSL2's documented stepping ,
# and that question is asked during an incident, when the wrong answer costs the
# most. The rest of this branch removes mixed-domain arithmetic by pushing it
# into SQL; a Jinja filter cannot issue a query, so it uses the next best thing:
# a periodically measured offset between the two clocks, so the subtraction is
# performed in the database's domain even though it runs in Python.
#
# Better still, a query can do the arithmetic server-side, the
# `col >= clock_timestamp()` / `clock_timestamp() - make_interval(...)`
# comparisons `_LEADER_SQL` (workers.py) uses for `watchdog_healthy`, so no
# clock participates at all. That is the preferred form for new queries; it
# renders the answer itself, not through this filter.

_CLOCK_OFFSET_TTL: float = 30.0
_CLOCK_PROBE_STATEMENT_TIMEOUT: str = "1000ms"
_CLOCK_PROBE_DEADLINE_S: float = 1.5


def _app_now() -> datetime:
    """This process's wall clock: the one read of the app time domain here."""
    return datetime.now(UTC)


@dataclass
class _DbClockOffset:
    """One admin app's measured ``database_now - app_now``, in seconds."""

    seconds: float = 0.0
    expires_at: float = 0.0

    def invalidate(self) -> None:
        """Forget the measurement, so the next read re-probes the database."""
        self.seconds = 0.0
        self.expires_at = 0.0


async def refresh_db_clock_offset(offset: _DbClockOffset, pool: BoundedPool) -> None:
    """Reuse a fresh *offset* for its TTL before re-measuring.

    The offset belongs to one admin app, so an app whose probe fails keeps its
    own previous measurement and its own back-off: another app mounted in the
    same process keeps rendering its ages from its own probe. The probe runs
    inside a short ``READ ONLY`` transaction with a transaction-local
    ``statement_timeout`` and an outer ``asyncio.timeout`` deadline, and claims
    the back-off window before awaiting Postgres so concurrent requests cannot
    stampede pool slots while a probe is stalled. A failed or timed-out probe
    is logged, once per back-off window, as ``admin-clock-offset-probe-failed``:
    a clock probe must never take down a page, and a slightly stale offset is
    still far closer to the truth than ignoring skew entirely - but every
    relative age on every page renders against it, so a probe that keeps
    failing has to be visible rather than silently ageing what the operator
    reads.
    """
    now = time.monotonic()
    if now < offset.expires_at:
        return
    # Advance the expiry before awaiting the database so concurrent requests
    # arriving while a probe is slow or stalled reuse the previous offset
    # instead of piling onto pool checkouts.
    offset.expires_at = now + _CLOCK_OFFSET_TTL
    try:
        before = _app_now()
        async with (
            pool.acquire() as conn,
            asyncio.timeout(_CLOCK_PROBE_DEADLINE_S),
            conn.transaction(readonly=True),
        ):
            await conn.execute(_SET_STATEMENT_TIMEOUT, _CLOCK_PROBE_STATEMENT_TIMEOUT)
            db_now: datetime = await conn.fetchval("SELECT clock_timestamp()")
        after = _app_now()
    except Exception as exc:
        # Back off for a full TTL rather than probing on every request; the
        # back-off is also what bounds this warning to one per window.
        offset.expires_at = time.monotonic() + _CLOCK_OFFSET_TTL
        logger.warning(
            "admin-clock-offset-probe-failed",
            error_type=type(exc).__name__,
            error=str(exc),
            retry_in_seconds=_CLOCK_OFFSET_TTL,
            kept_offset_seconds=offset.seconds,
        )
        return
    # Why the midpoint: the round trip happens between the two local reads, so
    # the server's instant is best compared against the middle of that window
    # rather than either end, the same correction ntp applies. On a local
    # database this is sub-millisecond, but it costs nothing and keeps the
    # measurement honest over a slow link.
    app_now = before + (after - before) / 2
    offset.seconds = (db_now - app_now).total_seconds()
    offset.expires_at = time.monotonic() + _CLOCK_OFFSET_TTL


def _db_now(offset: _DbClockOffset) -> datetime:
    """This process's best estimate of the database's current instant."""
    return _app_now() + timedelta(seconds=offset.seconds)


def _time_ago(ts: Any, offset: _DbClockOffset) -> str:
    """Return a human-readable relative time string via humanize (e.g. '2 minutes ago').

    Takes a database-written timestamp, which is aged against the database
    clock of the admin app whose *offset* this filter is bound to, rather than
    against this process's clock. Anything that is not a timestamp is
    stringified unchanged.
    """
    if ts is None or ts == "":
        return "—"
    try:
        import humanize

        if isinstance(ts, str):
            dt = datetime.fromisoformat(ts)
        elif isinstance(ts, datetime):
            dt = ts
        else:
            return str(ts)

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)

        return humanize.naturaltime(_db_now(offset) - dt)
    except Exception:
        return str(ts) if ts else "—"


def _iso_attr(ts: Any) -> str:
    """Return ISO timestamp for tooltip title attribute."""
    if ts is None:
        return ""
    if isinstance(ts, datetime):
        return ts.isoformat()
    if isinstance(ts, str):
        return ts
    return str(ts)


def _mask_error_message(value: Any) -> str:
    """Credential-mask a legacy ``error_message`` column for template render.

    Rows written before the durable error columns were scrubbed (or by an
    external writer) can still carry raw credentials, and the page renders
    them: this is the template-side half of that defense in depth. Delegates
    to the vetted redact chain (:func:`taskq.obs._redact_exc.mask_credentials`),
    which also drops Postgres ``DETAIL:`` lines -- the durable ``error_message``
    column's own contract. Returns a plain ``str`` (never ``Markup``) and
    ``""`` for ``None``, so Jinja autoescaping stays active on the output.
    """
    return "" if value is None else mask_credentials(str(value))


def _mask_traceback_credentials(value: Any) -> str:
    """Credential-mask a legacy ``error_traceback`` for render, keeping DETAIL.

    The traceback's twin of :func:`_mask_error_message`, minus the ``DETAIL:``
    drop: the row values Postgres puts on ``DETAIL:`` lines are the operator's
    diagnostic on this authenticated page, and the durable traceback's
    retention policy (reliability-and-storage.md) keeps them inside the trust
    boundary while credentials stay masked unconditionally.
    """
    return "" if value is None else mask_credentials_only(str(value))


# ------------------------------------------------------------------
# Redis health cache
#
# One entry per admin app, so a broken Redis on one app never decides the
# mode another app in the same process renders. Accessed only from asyncio
# coroutines on a single event loop , no mutex is needed (asyncio is
# cooperative, not preemptive). A harmless double-ping can occur when two
# coroutines of the same app both see a stale entry simultaneously;
# last-writer-wins, both results valid.
# ------------------------------------------------------------------

_CACHE_TTL: float = 5.0


@dataclass
class _RedisHealthCache:
    """One admin app's cached Redis reachability verdict."""

    ok: bool = False
    expires_at: float = 0.0

    def invalidate(self) -> None:
        """Forget the verdict, so the next read re-pings Redis."""
        self.ok = False
        self.expires_at = 0.0


async def get_realtime_mode(
    redis_client: Any | None,
    health_cache: _RedisHealthCache,
) -> tuple[str, str]:
    """Return ``(realtime_mode, mode_label)`` using *health_cache* (5 s TTL).

    realtime_mode ∈ {"realtime", "polling", "polling-degraded"}.
    """
    if redis_client is None:
        return "polling", "polling mode"
    now = asyncio.get_running_loop().time()
    if now < health_cache.expires_at:
        ok = health_cache.ok
    else:
        try:
            await asyncio.wait_for(redis_client.ping(), timeout=0.5)
            ok = True
        except Exception:
            ok = False
        health_cache.ok = ok
        health_cache.expires_at = now + _CACHE_TTL
    if ok:
        return "realtime", "real-time mode"
    return "polling-degraded", "polling mode (Redis unavailable)"


_STATIC_DIR: Path = Path(__file__).resolve().parent.parent / "static"


def get_pg_pool(request: Request) -> asyncpg.Pool:
    """Dependency: the live asyncpg pool from ``app.state``.

    Resolved on every request, so a pool the host binds in
    ``setup_admin_state`` after mounting, a ``pg_pool=`` override the host
    swaps, or one a ``TaskQ`` client rotates, is the one serving. A client's
    lifecycle is checked first: a closed client refuses even while a live
    ``pg_pool=`` override sits beside it. Raises
    :class:`~taskq.web.admin.AdminPoolUnavailableError` when the client
    is closed or no pool was ever bound; the error boundary renders that as
    the ``503 postgres_unavailable`` outage.

    The raw pool - for the streams and library calls that manage their own
    checkouts. Request handlers that run queries take :class:`BoundedPool`
    through :func:`get_admin_pool` instead, whose every checkout is
    bounded.
    """
    return resolve_live_pg_pool(request.app.state)


def _is_admin_pool_ready(request: Request) -> bool:
    """Whether the admin's live primary pool can still back a running stream."""
    return admin_pool_ready(request.app.state)


def get_settings(request: Request) -> TaskQSettings:
    """Dependency: yields the TaskQSettings from ``app.state``.

    Delegates to the shared live-settings resolution in the admin state leaf so
    direct routes, backend mutations, the bounded read adapter, and the shared
    SAML replay store read one settings-selection rule.
    """
    settings = resolve_live_settings(request.app.state)
    if settings is not None:
        return settings
    raise AttributeError(
        "TaskQ admin settings not found on app.state.taskq_settings "
        "(call setup_admin_state(app, bundle) before serving admin requests)"
    )


def get_admin_pool(
    pool: asyncpg.Pool = Depends(get_pg_pool),
    settings: TaskQSettings = Depends(get_settings),
) -> BoundedPool:
    """Dependency: the admin pool with bounded checkouts (see :class:`BoundedPool`)."""
    return BoundedPool(pool, acquire_timeout=settings.admin_acquire_timeout, role="admin")


def get_stream_pool(request: Request) -> asyncpg.Pool:
    """Dependency: the pool a LISTEN stream takes its dedicated connection from.

    The host's dedicated ``stream_pool`` when it wired one, otherwise the live
    primary pool (the ``pg_pool=`` override when the host supplied one
    alongside ``client=``). Resolved on every call, so the LISTEN consumers
    (the admin state feed, the holds feed, the flow progress stream) move onto
    a replacement pool at their next reconnect — whether the host swapped
    ``app.state.taskq_stream_pool`` or the primary pool rotated under shared
    mode. Raises :class:`~taskq.web.admin.AdminPoolUnavailableError` when no
    pool is live.
    """
    return resolve_live_stream_pool(request.app.state)


def has_dedicated_stream_pool(request: Request) -> bool:
    """Whether the host dedicated a separate pool to LISTEN streams.

    Derived from the normalized ``app.state.taskq_stream_pool`` lookup shared
    with :func:`get_stream_pool` (``setup_admin_state`` stores ``None`` when
    the streams share the primary pool), never from the pool's own shape.
    """
    return dedicated_stream_pool(request.app.state) is not None


def live_admin_pool_resolver(request: Request) -> Callable[[], BoundedPool]:
    """The per-iteration :class:`BoundedPool` resolver a long-lived stream uses.

    A stream outlives the request that opened it, so it cannot capture that
    request's pool: ``TaskQ.reload_credentials()`` (and ``taskq ui serve``'s
    own rotation) replaces the primary pool, and a stream that kept polling the
    captured one would poll a closed pool for the rest of its life. Each call
    resolves the live pool and wraps it in the same bounded checkout every
    admin handler gets.
    """
    settings = get_settings(request)
    state = request.app.state

    def _resolve() -> BoundedPool:
        return BoundedPool(
            resolve_live_pg_pool(state),
            acquire_timeout=settings.admin_acquire_timeout,
            role="admin",
        )

    return _resolve


_CACHES_NOT_PUBLISHED: str = (
    "admin app caches are not published on this request: the admin router's "
    "cache dependency did not run for this route"
)


def _app_caches_dependency(
    clock_offset: _DbClockOffset | None,
    health_cache: _RedisHealthCache | None,
    fleet_snapshot_memo: FleetSnapshotMemo | None,
    workflows_enabled: bool,
) -> Callable[..., Awaitable[None]]:
    """Build the router-level dependency that scopes one app's UI caches.

    It publishes the active bundle's cache instances on the request, so every
    route - the DLQ bulk POSTs included - resolves the exact objects the Jinja
    ``time_ago`` filter, the mode badge, and the fleet snapshot read. Repeated
    ``setup_admin_state`` calls may rebuild those objects under an
    already-included router, so the published set takes precedence; legacy
    manual wiring has no published set and uses the constructing bundle's
    objects. A router compiled by :func:`compile_admin_router` passes ``None``
    fallbacks, so its routes capture no per-app cache: a request before setup
    leaves the cache slots empty (the readers fail closed) and skips the clock
    probe. Read methods then keep the clock offset fresh for the
    (synchronous) filter; the Redis verdict is resolved on demand where it is
    rendered, and the fleet memo is reused where a snapshot is taken.

    Mutation responses are redirects, JSON, or the timestamp-free error page,
    so they need no clock offset - except the two DLQ bulk POST routes, which
    re-render the list page and call :func:`refresh_admin_clock_offset`
    explicitly at their render site. Skipping the probe on POST also keeps
    each route's own input validation ahead of every database checkout.

    Two routes decline the pool dependency itself, rather than skipping only
    the checkout after resolving it: a disabled holds topic must reach its 404
    without touching PostgreSQL, and the flow progress stream's initial session
    gate must run before any database work. The stream renders no relative
    timestamps, so it has no clock probe to do. Path parameters are already
    populated when FastAPI runs dependencies.
    """

    def _clock_probe_pool(request: Request) -> BoundedPool | None:
        if "flow_id" in request.path_params and request_route_path(request).endswith(
            "/progress/stream"
        ):
            return None
        if not workflows_enabled and request.path_params.get("topic") == "holds":
            return None
        return get_admin_pool(pool=get_pg_pool(request), settings=get_settings(request))

    async def _publish(
        request: Request,
        pool: BoundedPool | None = Depends(_clock_probe_pool),
    ) -> None:
        published_offset: Any = getattr(request.app.state, "taskq_db_clock_offset", None)
        request_offset = (
            published_offset if isinstance(published_offset, _DbClockOffset) else clock_offset
        )
        published_health: Any = getattr(request.app.state, "taskq_redis_health_cache", None)
        request_health = (
            published_health if isinstance(published_health, _RedisHealthCache) else health_cache
        )
        published_memo: Any = getattr(request.app.state, "taskq_fleet_snapshot_memo", None)
        if isinstance(published_memo, FleetSnapshotMemo):
            request_memo = published_memo
        elif is_namespaced_admin_state(request.app.state):
            # Once TaskQ state is installed, its lifecycle-owned memo is
            # authoritative. A missing one must fail the fleet route closed
            # rather than resurrecting the captured bundle fallback.
            request_memo = None
        else:
            # Legacy manual wiring publishes no TaskQ namespaced state at all;
            # its bundle remains the owner of the memo shared by its requests.
            request_memo = fleet_snapshot_memo
        request.state.taskq_db_clock_offset = request_offset
        request.state.taskq_redis_health_cache = request_health
        request.state.taskq_fleet_snapshot_memo = request_memo
        if pool is None or request_offset is None or request.method not in {"GET", "HEAD"}:
            return
        await refresh_db_clock_offset(request_offset, pool)

    return _publish


async def refresh_admin_clock_offset(request: Request, pool: BoundedPool) -> None:
    """Re-measure this app's clock offset before a POST re-renders ages.

    The router-level cache dependency skips mutation methods; a mutation that
    answers with a rendered page (the DLQ bulk redrive/discard) calls this so
    the ages it renders come from the same, currently fresh offset the
    ``time_ago`` filter uses.
    """
    offset = getattr(request.state, "taskq_db_clock_offset", None)
    if not isinstance(offset, _DbClockOffset):
        raise RuntimeError(_CACHES_NOT_PUBLISHED)
    await refresh_db_clock_offset(offset, pool)


def get_realtime_health_cache(request: Request) -> _RedisHealthCache:
    """Dependency: this app's Redis health cache, published by the router.

    A route that reaches this without the router-level cache dependency is a
    wiring bug: a freshly built cache would render a verdict no other route of
    the app shares.
    """
    cache = getattr(request.state, "taskq_redis_health_cache", None)
    if not isinstance(cache, _RedisHealthCache):
        raise RuntimeError(_CACHES_NOT_PUBLISHED)
    return cache


def get_fleet_snapshot_memo(request: Request) -> FleetSnapshotMemo:
    """Dependency: this app's fleet snapshot memo, published by the router.

    Fail-closed on purpose: a route that reached this without the router-level
    cache dependency would build a memo no other request shares (so every view
    would run its own six-read snapshot) and that no lifespan owns. The
    published instance is the one ``teardown_admin_state`` invalidates.
    """
    memo = getattr(request.state, "taskq_fleet_snapshot_memo", None)
    if not isinstance(memo, FleetSnapshotMemo):
        raise RuntimeError(_CACHES_NOT_PUBLISHED)
    return memo


def get_backend(request: Request) -> AdminMutationBackend | None:
    """Dependency: the backend this app serves mutations through, if any.

    Resolved live: a ``TaskQ`` client brings its own backend (the one the
    trigger app enqueues through), and raw wiring uses the host-supplied one.
    Concrete :class:`PostgresBackend` instances are wrapped in a narrow
    :class:`~taskq.backend.postgres.PostgresMutationView` whose every checkout
    is bounded by ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``; non-PostgreSQL backends
    (such as :class:`~taskq.testing.InMemoryBackend` or test doubles) pass
    through verbatim.
    """
    state = request.app.state
    configured = resolve_live_backend(state)
    if configured is None:
        return None
    if isinstance(configured, PostgresBackend):
        return configured.bounded_mutation_view(
            lambda p: BoundedPool(
                p,
                acquire_timeout=resolve_live_admin_acquire_timeout(state),
                role="admin-mutation",
            )
        )
    return configured


# ``ActorFirePolicyLike`` (the structural fire-policy contract the run-now
# path reads) lives in the neutral ``taskq._fire_policy`` module beside the
# concrete ``ActorFirePolicy`` and the shared builder, so the admin package
# never has to name a ``taskq.worker`` type.


def get_actor_fire_policies(request: Request) -> Mapping[str, ActorFirePolicyLike] | None:
    """Dependency: the host's actor fire policies, if it supplied any.

    ``setup_admin_state`` always sets the namespaced key; the fallback keeps
    hand-assembled ``app.state`` setups working identically.
    """
    return resolve_state_optional(
        request.app.state, "taskq_actor_fire_policies", "actor_fire_policies", None
    )


def get_rl_registry(request: Request) -> RateLimitRegistry:
    """Dependency: yields the RateLimitRegistry from ``app.state``.

    ``setup_admin_state`` always sets the namespaced key (bundle instance or
    singleton). The fallback keeps hand-assembled ``app.state`` setups working
    with the module singleton. Internal, deliberately not exported.
    """
    rl: RateLimitRegistry | None = resolve_state_optional(
        request.app.state, "taskq_rate_limit_registry", "rate_limit_registry", None
    )
    return rl if rl is not None else _rl_singleton


def get_schema(request: Request) -> str:
    """Dependency: yields the schema name from ``app.state``.

    Re-validates against :data:`_IDENT_RE` as defence-in-depth, the schema
    was validated at ``create_router`` construction time, but this ensures a
    runtime mutation of ``app.state.taskq_schema`` (or legacy
    ``app.state.schema``) cannot reach SQL interpolation.
    """
    s: str = resolve_state_attr(request.app.state, "taskq_schema", "schema")
    if not _IDENT_RE.match(s):
        raise HTTPException(status_code=500, detail="invalid schema configuration")
    return s


def get_read_backend(
    request: Request,
    schema: str = Depends(get_schema),
) -> AdminReadBackend:
    """Dependency: the read backend this router's read pages read through.

    Non-PostgreSQL backends (such as :class:`~taskq.testing.InMemoryBackend` or
    custom test doubles) pass through verbatim. Pool-only mounts
    (``backend=None``) and concrete :class:`PostgresBackend` deployments
    (``backend=...`` or ``client=...``) route through the shared PostgreSQL
    read adapter over the live admin pool so every read checkout is bounded by
    ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``.

    The adapter borrows this app's pool and owns nothing, so it is built once
    and cached on ``app.state.taskq_pool_backend`` (invalidated whenever
    ``setup_admin_state`` installs or replaces a bundle). It resolves both the
    live admin pool and the current ``admin_acquire_timeout`` on every checkout
    rather than capturing them: credential rotations and settings updates take
    effect on the next read. A first-request race builds two equivalent
    adapters and the last writer wins, which is harmless (neither holds a
    resource).
    """
    state = request.app.state
    configured = resolve_live_backend(state)
    if configured is not None and not isinstance(configured, PostgresBackend):
        return configured
    cached: AdminReadBackend | None = resolve_state_optional(
        state, "taskq_pool_backend", "pool_backend", None
    )
    if cached is not None:
        return cached
    built = read_backend_over_pool(
        lambda: resolve_live_pg_pool(state),
        schema=schema,
        acquire_timeout=lambda: resolve_live_admin_acquire_timeout(state),
    )
    state.taskq_pool_backend = built
    return built


def get_workflow_app(request: Request) -> Any | None:
    """Dependency: the host's WorkflowApp (the typed door), or None.

    Falls back to ``None`` when no workflow definitions were mounted — the
    doors answer their honest 501 residual.
    """
    return resolve_state_optional(request.app.state, "taskq_workflow_app", "workflow_app", None)


def get_redis_client(request: Request) -> Any | None:
    """Dependency: the live Redis client, or ``None`` when none is configured.

    A ``TaskQ`` client answers with whichever handle it holds, caller-supplied
    or opened from ``redis_url``, so both deployment shapes reach the same
    routes.
    """
    return resolve_live_redis_client(request.app.state)


def get_session_verifier(request: Request) -> Callable[[Request], Awaitable[bool]] | None:
    """Dependency: the SSE session re-check from ``app.state`` .

    Long-lived SSE streams re-invoke it before the first frame and at each
    surface's poll/keepalive cadence so a revoked session stops receiving frames.
    ``getattr`` with a ``None`` default rather than an attribute read: a host
    that mounted the router without calling ``setup_admin_state`` -- the state
    the other page dependencies already require -- gets an unrechecked stream
    (authenticate-once) rather than a 500 on every ``/sse`` route.
    """
    verifier: Any = getattr(request.app.state, "taskq_session_verifier", None)
    return verifier


def get_templates(request: Request) -> Environment:
    """Dependency: yields the Jinja2 Environment from ``app.state``."""
    env: Environment = resolve_state_attr(request.app.state, "taskq_templates", "templates")
    return env


async def get_realtime_ctx(
    redis_client: Any = Depends(get_redis_client),
    health_cache: _RedisHealthCache = Depends(get_realtime_health_cache),
) -> tuple[str, str]:
    """Dependency: returns (realtime_mode, mode_label) for template rendering."""
    return await get_realtime_mode(redis_client, health_cache)


def get_base_path(request: Request) -> str:
    """Dependency: yields the admin UI base path from ``app.state``."""
    s: str = resolve_state_attr(request.app.state, "taskq_base_path", "base_path")
    return s


_CSRF_COOKIE_NAME: str = "taskq_csrf_token"


def get_csrf_token(request: Request) -> str:
    """Dependency: returns the CSRF token.

    Prefers the token set by ``_CsrfRoute`` via ``request.state``
    so the form hidden field and the cookie always carry the same value.
    Falls back to the cookie (present from a prior GET), then generates
    a fresh token.
    """
    token = getattr(request.state, "_csrf_token", None)
    if token is not None:
        return token
    return request.cookies.get(_CSRF_COOKIE_NAME) or secrets.token_hex(32)


async def validate_csrf(request: Request) -> None:
    """Dependency: validates the synchronizer-token CSRF on POST requests.

    Compares the ``taskq_csrf_token`` cookie against the submitted
    ``csrf_token`` form field and raises a 403 when either half is missing or
    they disagree. CSRF protection only: it performs no authentication (pair
    it with the host's own auth dependency) and consults no configuration
    gate. A refusal's detail names the remedy — the two token halves drift
    when the page sat while the session rotated, so reloading the page and
    submitting again is the fix — keeping the 403 from reading as a bug.
    """
    cookie_token = request.cookies.get(_CSRF_COOKIE_NAME)
    if not cookie_token:
        raise HTTPException(
            status_code=403,
            detail="CSRF token missing from cookies — the page's token is "
            "stale or the cookie was lost — reload the page and submit again",
        )
    form = await request.form()
    form_token = form.get("csrf_token")
    if not isinstance(form_token, str) or not form_token:
        raise HTTPException(
            status_code=403,
            detail="CSRF token missing from form — the page's token is stale "
            "— reload the page and submit again",
        )
    # Minted tokens are ASCII hex; ascii_tokens_match rejects non-ASCII input
    # before compare_digest so malformed caller cookies return 403, not 500.
    if not ascii_tokens_match(form_token, cookie_token):
        raise HTTPException(
            status_code=403,
            detail="CSRF token mismatch — the page's token is stale — reload "
            "the page and submit again",
        )


# The refusal detail every disabled mutation route answers with: it names
# the knob, so the operator (or the deployment reviewer reading the 403 in
# a log) knows exactly what flips the route on - "Admin actions are
# disabled" alone reads as a failure, not a configuration state.
_ACTIONS_DISABLED_DETAIL: str = (
    "Actions are disabled on this deployment (TASKQ_ADMIN_ACTIONS_ENABLED=false)"
)

# The second opt-in a redrive carries (it re-queues failed work, unlike the
# other mutations): the same one-string rule as the banner above, so a page
# and a 403 never tell two stories about the knob.
_DLQ_REDRIVE_DISABLED_DETAIL: str = (
    "Dead-letter redrive is disabled on this deployment (TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE=false)"
)

# The second opt-in a bulk cancel carries (it writes many rows from one
# confirmed action): same one-string rule as the two above.
_BULK_CANCEL_DISABLED_DETAIL: str = (
    "Bulk cancel is disabled on this deployment (TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL=false)"
)


async def require_actions_enabled(
    settings: TaskQSettings = Depends(get_settings),
) -> None:
    """Dependency: refuses mutations on a deployment that disabled them.

    Declared before ``validate_csrf`` on every mutation route (FastAPI
    resolves dependencies in declaration order): whether actions are
    enabled is a configuration state, safe to answer before any token
    validation -- an operator who POSTs to a disabled deployment gets the
    actionable config message, never a CSRF error that reads as a bug.
    The token still guards every route when actions ARE enabled (the
    enabled-check is a precondition, not a replacement).
    """
    if not settings.admin_actions_enabled:
        raise HTTPException(status_code=403, detail=_ACTIONS_DISABLED_DETAIL)


async def require_dlq_redrive_enabled(
    settings: TaskQSettings = Depends(get_settings),
) -> None:
    """Dependency: refuses dead-letter redrives unless the deployment opted in.

    Declared after ``require_actions_enabled`` and before ``validate_csrf`` on
    the redrive routes: both opt-ins are configuration states, safe to answer
    before any token validation, so an operator POSTing to a deployment that
    never enabled redrive gets the actionable config message rather than a
    CSRF error that reads as a bug. The token still guards every route when
    both gates are on (the enabled-checks are preconditions, not replacements).
    """
    if not settings.admin_ui_allow_dlq_redrive:
        raise HTTPException(status_code=403, detail=_DLQ_REDRIVE_DISABLED_DETAIL)


async def require_bulk_cancel_enabled(
    settings: TaskQSettings = Depends(get_settings),
) -> None:
    """Dependency: refuses the bulk-cancel surface unless the deployment opted in.

    Declared after ``require_actions_enabled`` and before ``validate_csrf`` on
    both bulk-cancel routes, the same order the redrive routes use: both
    opt-ins are configuration states, safe to answer before any token
    validation, so an operator who reaches a deployment that never enabled
    bulk cancel gets the actionable config message instead of a CSRF error
    that reads as a bug. The token still guards the POST when both gates are on
    (the enabled-checks are preconditions, not replacements). The GET review
    page carries both gates too: a page that could only ever answer 403 is
    worse than no page.
    """
    if not settings.admin_ui_allow_bulk_cancel:
        raise HTTPException(status_code=403, detail=_BULK_CANCEL_DISABLED_DETAIL)


def _frame_http_exception(exc: StarletteHTTPException, *, frame_ancestors: str) -> None:
    """Carry framing into the host handler when no admin renderer answers."""
    headers = {
        name: value
        for name, value in (exc.headers or {}).items()
        if name.lower() != "x-frame-options"
    }
    csp, x_frame_options = framing_policy(frame_ancestors)
    for name in headers:
        if name.lower() == "content-security-policy":
            # A dict cannot hold a second CSP field; comma-joining preserves
            # both policies just as repeated CSP header fields do.
            headers[name] = f"{headers[name]}, {csp}"
            break
    else:
        headers["Content-Security-Policy"] = csp
    headers["X-Frame-Options"] = x_frame_options
    exc.headers = headers


class _FramingHeadersRoute(AdminErrorBoundaryRoute):
    """An admin route that refuses to be framed, on every response.

    Derives from :class:`AdminErrorBoundaryRoute` so an admin route's failure
    renders the admin's error surface from inside the route, before a host's
    more specific exception handler can claim it.

    Framing is the policy every response through this route class carries -
    pages, fragments, JSON envelopes, and the static assets an unauthenticated
    error page still has to load - so it lives in the base class rather than in
    the CSRF-aware class the dynamic routes use. The policy resolves per
    request from the app's live TaskQ settings, with the fail-closed ``"none"``
    default when no TaskQ settings are present.
    """

    def _apply_framing_headers(self, response: Response, *, frame_ancestors: str) -> None:
        """Refuse framing on every response through this route class.

        Both headers, deliberately. ``frame-ancestors`` is the current
        standard and obsoletes ``X-Frame-Options``, but OWASP's clickjacking
        guidance is explicit that the mechanisms are independent and that more
        than one should be deployed where possible; XFO is what a browser too
        old for CSP Level 2 still honours, and a browser that supports both
        ignores XFO, so there is no conflict to resolve.

        The CSP carries ``frame-ancestors`` and nothing else on purpose: the
        content policy belongs to the host, and the admin pages are built to
        live under a strict one. Every executable script loads from the served
        ``/static`` directory and the vendored Alpine build is the CSP variant,
        so a host ``script-src 'self'`` — no ``'unsafe-inline'``, no
        ``'unsafe-eval'`` — runs the pages unchanged. No server-rendered page
        carries a ``<style>`` element either: the chrome's rules ship in the
        compiled ``/static/admin.css`` and the base layout's ``htmx-config`` meta stops
        HTMX injecting its indicator styles at runtime. Non-workflow pages
        therefore run under ``style-src 'self'`` with
        ``style-src-attr 'unsafe-inline'`` for the progress bars' inline
        ``style="width: ..."`` attributes. Workflow detail pages that render
        Mermaid additionally need ``style-src-elem 'self' 'unsafe-inline'`` —
        Mermaid draws with inline ``<style>`` elements, and keeping ``'self'``
        in the list is what lets the ``<link rel="stylesheet">`` load.

        When a host application already put a ``Content-Security-Policy`` on
        the response (a custom route on ``bundle.router`` returning its own
        ``Response``, or a dependency's header on a route FastAPI serializes
        — a host *middleware* stamps the response outside the route, after
        this runs, so it never reaches this seam), the header is appended
        rather than overwritten: under CSP3 a browser enforcing multiple
        headers applies every policy, so the host's ``script-src``/
        ``style-src`` and TaskQ's ``frame-ancestors`` hold together, each
        without weakening the other. Assigning instead would silently strip
        the host's directives from every admin response.

        Applied to every response through this route class, not only
        ``text/html``: a content-type test is one refactor away from a page
        that quietly loses the header, and the directive is inert on a JSON or
        static response.
        """
        apply_framing_headers(response, frame_ancestors=frame_ancestors)

    def get_route_handler(self) -> Callable[..., Any]:
        original_handler = super().get_route_handler()

        async def framing_handler(request: Request) -> Response:
            settings = resolve_live_settings(request.app.state)
            frame_ancestors = settings.admin_ui_frame_ancestors if settings is not None else "none"
            try:
                response = await original_handler(request)
            except StarletteHTTPException as exc:
                _frame_http_exception(exc, frame_ancestors=frame_ancestors)
                raise
            self._apply_framing_headers(response, frame_ancestors=frame_ancestors)
            return response

        return framing_handler


class _CsrfRoute(_FramingHeadersRoute):
    """The route class for the admin's dynamic routes: framing plus a CSRF cookie.

    Uses the *synchronizer-token* pattern: the cookie is ``HttpOnly`` (JS
    cannot read it), and the server embeds the same token value in a hidden
    form field via the ``get_csrf_token`` dependency.  On POST, the server
    compares the two values using ``validate_csrf``.

    * ``httponly=True`` , prevents XSS-driven token theft
    * ``secure``        , the app's configured ``secure_cookies``; see below
    * ``samesite=strict``, cookie never sent on cross-site requests

    Why ``secure`` is configured rather than derived from
    ``request.url.scheme``: behind a TLS-terminating edge (Azure Application
    Gateway, App Service) TLS ends at the gateway and the app sees plain
    ``http``, so the derived flag silently evaporated on exactly the
    deployments that most need it, while the session cookie, which already
    used a configured flag, kept it. The two cookies disagreeing about the
    same connection is the bug. Deployments that want the scheme to be
    observed accurately should run uvicorn with ``--proxy-headers`` so
    ``X-Forwarded-Proto`` is honoured; the warning below fires when the
    configured value and the observed scheme disagree. The policy resolves per
    request from the app's live TaskQ settings, defaulting to ``True`` when no
    TaskQ settings are present.
    """

    def _warn_on_scheme_mismatch(self, request: Request, *, secure_cookies: bool) -> None:
        """Warn once per app when the cookie policy contradicts the wire.

        Mirrors the loud ``admin-ui-no-auth`` warning: a misconfiguration that
        weakens the deployment should not be silent. Once per app, not per
        request, a per-request warning is a log flood that gets filtered out,
        which is the same as being silent. The latch lives on the app's
        runtime state so a router shared across apps keeps independent
        warnings.
        """
        if secure_cookies:
            return
        try:
            scheme = request.url.scheme
        except UnicodeDecodeError:
            scheme = str(request.scope.get("scheme") or "")
        if scheme != "https":
            return
        runtime = get_or_create_admin_runtime_state(request.app.state)
        if runtime.cookie_scheme_mismatch_warned:
            return
        runtime.cookie_scheme_mismatch_warned = True
        logger.warning(
            "admin-ui-cookie-scheme-mismatch",
            scheme=scheme,
            secure_cookies=secure_cookies,
            detail=(
                "TASKQ_ADMIN_UI_SECURE_COOKIES is false but this request "
                "arrived over HTTPS, so the admin UI's CSRF cookie is being "
                "issued without the Secure flag on a TLS connection: any "
                "plaintext request to the same host leaks it. Set "
                "TASKQ_ADMIN_UI_SECURE_COOKIES=true (the default) unless this "
                "is local http-only development. Note the inverse case needs "
                "no change: behind a TLS-terminating gateway the app sees "
                "http even though the browser used https, which is why this "
                "flag is configured rather than inferred - run uvicorn with "
                "--proxy-headers if you also want the observed scheme to be "
                "accurate."
            ),
        )

    def get_route_handler(self) -> Callable[..., Any]:
        framing_handler = super().get_route_handler()

        async def csrf_aware_handler(request: Request) -> Response:
            settings = resolve_live_settings(request.app.state)
            secure_cookies = settings.admin_ui_secure_cookies if settings is not None else True
            token: str | None = None
            if request.method == "GET":
                token = getattr(request.state, "_csrf_token", None)
                if token is None:
                    token = request.cookies.get(_CSRF_COOKIE_NAME) or secrets.token_hex(32)
                    request.state._csrf_token = token
            response = await framing_handler(request)
            # Dynamic admin responses are revalidated, never reused blind. Only
            # non-public storage-forbidding or private-revalidation policies
            # (``no-store``, ``private, no-cache``) survive intact; weaker or
            # public directives are replaced with ``no-cache`` so a shared cache
            # cannot store an authenticated response carrying a CSRF cookie.
            apply_dynamic_cache_control(response)
            self._warn_on_scheme_mismatch(request, secure_cookies=secure_cookies)
            # The cookie is the CSRF token's second half, so it is minted for
            # the response a form is rendered into, and nothing else: a
            # redirect, an error page, or an empty 204 carries no form to
            # submit, and a token minted there would ride along with a cache
            # directive that forbids storing the response at all.
            if (
                token is not None
                and 200 <= response.status_code < 300
                and response.status_code != 204
            ):
                response.set_cookie(
                    _CSRF_COOKIE_NAME,
                    token,
                    httponly=True,
                    secure=secure_cookies,
                    samesite="strict",
                )
            return response

        return csrf_aware_handler


class AdminRouter(APIRouter):
    """The admin router, carrying the resolved configuration its route modules register against.

    A route module registers itself from ``register(router)`` and has no other
    handle on the bundle's resolved configuration, so the answers that decide
    what a route serves are read from here rather than from the raw settings.

    ``workflows_enabled`` is the workflow surface switch: an explicit
    ``enable_workflows`` passed to :func:`create_router` overrides
    ``admin_ui_workflows_enabled``, and every consumer must see that resolved
    answer.

    ``index_route_name`` is the mount-stable name the router's own ``GET /``
    route registers under. The fleet console module registers that route, so the
    name has to exist on the router before the route modules run; the error
    boundary also resolves the router's app-internal mount prefix from it.

    ``extra_form_fields`` is the host's declared set of additional ``POST`` form
    field names. A route module fixes its strict form-field allowlist when it
    registers, so the declaration lives on the router rather than on the app's
    ``app.state``: it then holds however the host wires the app (the legacy
    manual ``app.state`` wiring included), and no second mount can replace it.

    After :meth:`_freeze`, every public route-registration and lifecycle
    mutator (``add_api_route``, ``include_router``, ``add_route``,
    ``add_websocket_route``, ``add_api_websocket_route``, ``mount``, ``host``,
    ``frontend`` where the installed FastAPI has it, and
    ``add_event_handler``) raises :class:`RuntimeError`, so a router compiled
    once by :func:`compile_admin_router` stays read-only across the apps that
    share it.
    """

    def __init__(
        self,
        *,
        workflows_enabled: bool,
        index_route_name: str,
        extra_form_fields: frozenset[str] = frozenset(),
        **router_kwargs: Any,
    ) -> None:
        super().__init__(**router_kwargs)
        self.workflows_enabled = workflows_enabled
        self.index_route_name = index_route_name
        self.extra_form_fields = extra_form_fields
        self._frozen = False

    def _freeze(self) -> None:
        """Refuse any later route registration on this compiled router."""
        self._frozen = True

    def _refuse_when_frozen(self) -> None:
        if self._frozen:
            raise RuntimeError(
                "this admin router was compiled once by compile_admin_router() and "
                "is shared read-only across bound apps: register host routes on a "
                "separate APIRouter, or use create_router() for an app-local "
                "mutable router"
            )

    def add_api_route(self, path: str, endpoint: Callable[..., Any], **kwargs: Any) -> None:
        self._refuse_when_frozen()
        super().add_api_route(path, endpoint, **kwargs)

    def include_router(self, router: APIRouter, **kwargs: Any) -> None:
        self._refuse_when_frozen()
        super().include_router(router, **kwargs)

    # The remaining overrides close every other public mutation entry point
    # FastAPI and Starlette expose on an APIRouter: every HTTP and WebSocket
    # path-operation decorator delegates to one of the guarded methods above,
    # so guarding the base mutators (rather than each decorator) covers them
    # all without duplicating wrapper signatures. `mount` and `host` append
    # Mount/Host routes straight to `self.routes`, `frontend` serves static
    # files through `_frontend_routes`/`_low_priority_routes`, and
    # `add_event_handler` (behind the deprecated `@on_event`) mutates the
    # `on_startup`/`on_shutdown` lists `APIRouter.include_router` copies onto
    # every app that later includes this router.
    def add_route(
        self,
        path: str,
        endpoint: Callable[..., Any],
        methods: Collection[str] | None = None,
        name: str | None = None,
        include_in_schema: bool = True,
    ) -> None:
        self._refuse_when_frozen()
        super().add_route(
            path, endpoint, methods=methods, name=name, include_in_schema=include_in_schema
        )

    def add_websocket_route(
        self,
        path: str,
        endpoint: Callable[..., Any],
        name: str | None = None,
    ) -> None:
        self._refuse_when_frozen()
        super().add_websocket_route(path, endpoint, name=name)

    def add_api_websocket_route(
        self,
        path: str,
        endpoint: Callable[..., Any],
        name: str | None = None,
        **kwargs: Any,
    ) -> None:
        self._refuse_when_frozen()
        super().add_api_websocket_route(path, endpoint, name=name, **kwargs)

    def mount(self, path: str, app: ASGIApp, name: str | None = None) -> None:
        self._refuse_when_frozen()
        super().mount(path, app, name=name)

    def host(self, host: str, app: ASGIApp, name: str | None = None) -> None:
        self._refuse_when_frozen()
        super().host(host, app, name=name)

    def add_event_handler(self, event_type: str, func: Callable[[], Any]) -> None:
        self._refuse_when_frozen()
        super().add_event_handler(event_type, func)

    # `frontend` joined APIRouter after this package's FastAPI floor
    # (>=0.140.0), so the guard exists only where the method does; an older
    # FastAPI must not gain a frontend method it cannot serve.
    if hasattr(APIRouter, "frontend"):

        def frontend(self, path: str, **kwargs: Any) -> None:
            self._refuse_when_frozen()
            super().frontend(path, **kwargs)


@dataclass
class AdminBundle:
    """Returned by ``create_router()``; contains the router and all app.state values.

    Pass this to ``setup_admin_state(app, bundle)`` in your lifespan before
    the first request, then mount ``bundle.router`` via ``app.include_router``.

    ``rate_limit_registry`` scopes the registry the rate-limit/reservation
    pages read; ``None`` resolves to the module singleton (the default ,
    same-process behavior is unchanged).

    ``db_clock_offset`` and ``redis_health_cache`` are this bundle's own
    cache instances. ``setup_admin_state`` publishes them on ``app.state``
    so a host can inspect the live state; while this is the app's active
    bundle, its routes render from those same objects, never copies.

    ``pg_pool`` is the pool the bundle was constructed with, when it had one;
    a bundle built before its lifespan (the deferred shape) keeps ``None``, and
    ``setup_admin_state`` publishes readiness-time resource bindings on
    ``app.state`` without writing them back here. A construction-time alias
    matching the client's live pool at setup time normalizes to ``None`` on both
    ``bundle`` and ``app.state`` so later rotation and teardown never resurrect
    it as a distinct override. Callers who want shared mode should omit
    ``pg_pool=``; passing a snapshot of ``client.pg_pool`` only normalizes when
    it matches the client's live pool at setup time.
    When the host wired a :class:`TaskQ`
    client at construction, ``client`` is that client; one passed to
    ``setup_admin_state`` lives only on ``app.state``. In either shape the
    live pool, backend, and Redis client are read from it on every request.
    A ``pg_pool`` given *alongside* a client is the admin primary pool
    override: backend-mediated mutations run through the client's pool, while
    admin reads, pool-mediated mutations, audit rows, cancel-event folds, and
    the shared SAML replay store run through the read-write override. The
    client keeps owning the schema, the lifecycle, and the rotating Redis
    handle. Passing the client's own pool as the override is the same wiring as
    no override at all and normalizes to the client's pool.

    Operator snooze is the one mutation that is neither shape: its
    ``/jobs/{id}/snooze`` route opens one transaction on the admin primary pool
    and drives the backend's caller-supplied-connection form on it, so the job
    row, its ``job_events`` row and its ``admin_audit`` row commit together on
    that pool. On a ``client=`` mount with a dedicated ``pg_pool=``, the
    deferral therefore runs on the override (never split across the client's
    pool and the override), and the same holds on a standalone mount.

    ``settings`` is the resolved :class:`~taskq.settings.TaskQSettings` this
    bundle serves from: the instance the host injected, or the environment
    cascade when it injected none. ``setup_admin_state`` publishes it as
    ``app.state.taskq_settings``, and the nested progress router mounted
    inside ``router`` enforces the same instance.

    ``stream_pool`` is the dedicated pool for long-lived LISTEN streams
    supplied at construction, or ``None`` when they share the primary pool;
    one passed to ``setup_admin_state`` lives only on ``app.state``. A
    construction-time alias matching the live primary pool at setup time
    normalizes to ``None`` on both ``bundle`` and ``app.state``, so shared mode
    survives rotation and teardown. Callers who want shared mode should omit
    ``stream_pool=``. TaskQ never closes it.

    ``login_url``, ``login_next_param`` and ``home_url`` are the host's own
    routes a refused caller may be handed to; ``setup_admin_state`` forwards
    them to the error handlers, which are their only consumer. ``None`` keeps
    the mount's own refusal page, and all three are meaningless to a mount
    with no ``auth_dependency`` because nothing is pre-auth there.

    ``index_route_name`` is the name of this router's own ``"/"`` route, stable
    for its browser-visible mount and registered workflow surface. The error
    handlers resolve the router's app-internal mount prefix from it, so
    ``parent.mount("/admin", sub_app)`` and
    ``app.include_router(bundle.router, prefix="/admin")`` classify and render
    admin requests identically.

    ``workflows_enabled`` is the resolved workflow surface switch: an explicit
    ``enable_workflows`` or the settings' ``admin_ui_workflows_enabled``,
    whichever the factory took. It is the value the router's own route modules
    registered against and the value templates receive as the
    ``workflows_enabled`` global.
    """

    router: AdminRouter
    templates: Environment
    pg_pool: asyncpg.Pool | None
    schema: str
    redis_client: Any | None
    settings: TaskQSettings
    base_path: str
    # The mount-stable name of this router's own "/" index route. The error
    # boundary resolves where the router is mounted *inside* its app from it
    # (see ``resolve_app_mount_prefix``). The name is namespaced away from a
    # host's conventional ``index`` route and stable across a same-surface
    # bundle rebuild, whose already-mounted router must remain resolvable.
    index_route_name: str
    # The bundle's UI caches. The Jinja `time_ago` filter renders against
    # `db_clock_offset`, the mode badge's 5 s Redis verdict lives in
    # `redis_health_cache`, and the fleet snapshot's 5 s single-flight document
    # cache is `fleet_snapshot_memo`. All three are owned by this bundle: apps
    # bound to distinct bundles (including per-app `AdminBlueprint.bind()`)
    # never share a measurement, a failure, or a snapshot, while a legacy
    # `create_router()` bundle mounted on multiple apps shares its bundle
    # caches. `setup_admin_state` publishes them and `teardown_admin_state`
    # invalidates them, so nothing measured in one lifespan survives into the
    # next.
    db_clock_offset: _DbClockOffset
    redis_health_cache: _RedisHealthCache
    fleet_snapshot_memo: FleetSnapshotMemo
    # The resolved workflow surface switch (an explicit enable_workflows wins
    # over settings.admin_ui_workflows_enabled). Every workflow consumer reads
    # it: the router's route modules at registration, and the pages as the
    # ``workflows_enabled`` template global.
    workflows_enabled: bool = True
    backend: Backend | None = None
    rate_limit_registry: RateLimitRegistry | None = None
    # The actor fire policies (``taskq._fire_policy.ActorFirePolicy``,
    # structurally typed) the run-now fire path projects: singleton,
    # max_pending, priority and tags while their stored columns are NULL,
    # start_to_close and the indefinite retry budget. None keeps the residual:
    # a registry-less host cannot know the code declaration, so the fire uses
    # the stored row alone (the admin-ui-no-actor-fire-policies startup warning
    # names it whenever
    # run-now is actually reachable, i.e. a Backend is configured).
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None
    # The host's WorkflowApp (the authoring surface), when the host
    # process has the workflow definitions (the demo app, the worker).
    # The typed deliver/resolve doors validate through its bound gates;
    # None is the honest residual: the doors answer 501 (no untyped
    # deliver surface ships), never a silent untyped write.
    workflow_app: Any = None
    # The SSE session re-check , derived from auth_dependency when the
    # factory was not given one explicitly; setup_admin_state publishes it on
    # app.state where the /sse/{topic} endpoint resolves it per request.
    session_verifier: Callable[[Request], Awaitable[bool]] | None = None
    # The TaskQ client this bundle was built with, when the host wired one at
    # construction; a client passed to setup_admin_state lives only on
    # app.state. Its live pool, backend, and Redis client are resolved per
    # request, so the client's credential rotation needs no re-wiring here.
    client: "TaskQ | None" = None
    # The dedicated pool for LISTEN streams this bundle was built with, or None
    # when the streams share the primary pool; one passed to setup_admin_state
    # lives only on app.state. TaskQ never closes it: the host owns it.
    stream_pool: asyncpg.Pool | None = None
    # Whether this mount authenticates at all, derived once at construction from
    # the presence of an ``auth_dependency``. The error handlers read it to tell
    # a refusal shown before authentication completed from one shown after: only
    # the former is answered to an anonymous caller, so only it gets minimal
    # chrome.
    auth_required: bool = False
    # Where a pre-auth refusal sends the caller: the host's login route (with
    # the caller's own page appended under ``login_next_param``) and the host's
    # home page. Both are validated same-origin paths, and ``None`` means the
    # mount renders its own refusal page instead of an escape hatch.
    login_url: str | None = None
    login_next_param: str | None = "next"
    home_url: str | None = None
    # Set once the Redis-absent startup warning was emitted for this bundle,
    # so a repeated setup_admin_state never duplicates it.
    _redis_warning_emitted: bool = False
    # The run-now policy warning has the same once-per-bundle lifecycle. Eager
    # backends disclose at construction; deferred and client backends at setup.
    _actor_fire_policy_warning_emitted: bool = False


def _legacy_taskq_keys_being_shadowed(state: Any, bundle: AdminBundle) -> list[str]:
    """The un-namespaced ``app.state`` attributes that carry TaskQ-typed
    values and are about to be shadowed by ``setup_admin_state``.

    Type-narrowed per key, never name-only: a host's own settings object,
    its own pool, or its own registry on a legacy key is foreign state the
    admin never reads and must not warn about — only attributes that are
    actually TaskQ's (or that duplicate an optional the bundle does not
    carry) are the host's old manual wiring, silently ignored once the
    ``taskq_*`` keys are written.
    """
    shadowed: list[str] = []
    if isinstance(getattr(state, "settings", None), TaskQSettings):
        shadowed.append("settings")
    if isinstance(getattr(state, "backend", None), Backend):
        shadowed.append("backend")
    if isinstance(getattr(state, "rate_limit_registry", None), RateLimitRegistry):
        shadowed.append("rate_limit_registry")
    if getattr(state, "actor_fire_policies", None) is not None and (
        bundle.actor_fire_policies is None
    ):
        shadowed.append("actor_fire_policies")
    if getattr(state, "workflow_app", None) is not None and bundle.workflow_app is None:
        shadowed.append("workflow_app")
    return shadowed


def _resolve_wiring_schema(schema: str | None, client: "TaskQ | None", settings_schema: str) -> str:
    """Resolve and validate the wiring schema via the shared client-wiring helper."""
    return resolve_client_schema(schema, client, settings_schema)


def _reject_client_resource_conflicts(
    *,
    client: "TaskQ | None",
    backend: Backend | None,
    redis_client: Any | None,
    where: str,
) -> None:
    """Refuse a client wired together with resources it already owns.

    Both would be live at once with no rule for which one wins: the client's
    rotation would move half the surface and leave the other half on the
    caller's handle. Spelled out at construction and readiness time so a host
    learns at startup, not from a page that reads a different database than
    the one its mutations write. A pool is not in this family: ``pg_pool=``
    alongside a client is the supported admin primary pool override.
    """
    if client is None:
        return
    supplied = [
        name
        for name, value in (
            ("backend", backend),
            ("redis_client", redis_client),
        )
        if value is not None
    ]
    if supplied:
        raise ValueError(
            f"{where}: client= supplies its own {', '.join(supplied)}, so passing "
            "them together would leave two live resources competing for the same "
            "admin surface; drop the conflicting argument(s)"
        )


def _reject_backend_schema_mismatch(
    backend: Backend | None,
    schema: str,
    *,
    where: str,
) -> None:
    """Refuse a concrete :class:`PostgresBackend` targeting a different schema.

    Admin read pages and pool-backed adapters query *schema* while mutations
    delegate to *backend*; failing fast at construction and readiness prevents
    reads and writes from silently targeting different schemas.
    """
    if isinstance(backend, PostgresBackend) and backend.schema != schema:
        raise ValueError(
            f"{where}: the backend's schema {backend.schema!r} does not match "
            f"the admin schema {schema!r}; pass a matching schema= or build "
            "the backend against the same schema"
        )


def _warn_if_actor_fire_policies_unwired(bundle: AdminBundle, *, backend_configured: bool) -> None:
    """Disclose backend-mediated run-now fires that lack declared policies."""
    if bundle._actor_fire_policy_warning_emitted:  # pyright: ignore[reportPrivateUsage]  # Why: this module owns the bundle's warning bookkeeping.
        return
    if not backend_configured or bundle.actor_fire_policies is not None:
        return
    bundle._actor_fire_policy_warning_emitted = True  # pyright: ignore[reportPrivateUsage]  # Why: as above; one emission per bundle.
    logger.warning(
        "admin-ui-no-actor-fire-policies",
        detail=(
            "this router enables run-now (a Backend is configured) but "
            "carries no actor fire policies, so every run-now fire uses "
            "the stored actor_config row alone: no declared singleton "
            "stamp, max_pending fallback, start_to_close, or "
            "schedule_to_close_interval (priority and tags still come from "
            "the stored row once its actor defaults are synced)"
        ),
        remedy=(
            "project the host's actor registry into the router: "
            "create_router(actor_fire_policies={name: "
            "project_actor_fire_policy(ref) for name, ref in "
            "actors.items()}) or AdminBlueprint.bind("
            "actor_fire_policies={...})"
        ),
    )


def _warn_if_redis_unwired(
    bundle: AdminBundle, redis_client: Any | None, *, client: "TaskQ | None"
) -> None:
    """Disclose an admin surface that lost its Redis client, once per bundle.

    TaskQ configured Redis but the final wiring carries no client, so the
    portal renders polling mode and the progress stream answers 503
    ``redis_not_configured``: live SSE progress is silently absent while the
    dashboard keeps working, a degradation the operator otherwise discovers
    only by staring at the mode badge. A deployment with no TaskQ Redis
    configured at all is the legitimate polling mode; only the gap is loud.

    A wired client that was explicitly built with ``enable_redis=False`` is
    the other legitimate polling mode: it has no client to wire and nothing
    is missing. That case does not latch the disclosure, so a bundle torn
    down and rebound later to a Redis-enabled client nobody configured still
    warns once.
    """
    # Why the ignore: the flag is this module's own bookkeeping on its own
    # dataclass; pyright scopes a leading underscore to the declaring class,
    # not the module that declares the class.
    if bundle._redis_warning_emitted:  # pyright: ignore[reportPrivateUsage]
        return
    if bundle.settings.redis_url is None or redis_client is not None:
        return
    # Why getattr: the admin package stays importable without the TaskQ client
    # (whose module builds the worker), so the flag is read off the instance
    # rather than named by an isinstance check, and the client keeps the
    # decision private with no public surface carrying it. Only an explicit
    # False opts out; a missing attribute or any other value is a Redis-enabled
    # client.
    if client is not None and getattr(client, "_enable_redis", True) is False:
        return
    bundle._redis_warning_emitted = True  # pyright: ignore[reportPrivateUsage]  # Why: as above; one emission per bundle across repeated setup calls.
    consequence = (
        "the per-job progress stream answers 503 redis_not_configured and "
        "every job page polls Postgres instead of streaming"
    )
    if client is None:
        remedy = (
            "TaskQ has Redis configured (TASKQ_REDIS_URL is set) but the "
            "admin wiring carries no client: pass it as "
            "create_router(redis_client=...), "
            "AdminBlueprint.bind(redis_client=...), or "
            "setup_admin_state(app, bundle, redis_client=...), or wire a "
            "TaskQ client with create_router(client=...) or "
            f"AdminBlueprint.bind(client=...); without it {consequence}"
        )
    else:
        # The host already wired a client, so the remedy names what that
        # client is missing instead of telling it to wire one it has.
        remedy = (
            "this router is wired to a TaskQ client with no Redis "
            "configuration, so the client opened none: rebuild the client "
            "with the shared settings or an explicit redis_url, or with "
            "enable_redis=False if Postgres-only progress is intended; "
            f"without it {consequence}"
        )
    logger.warning(
        "admin-ui-no-redis-client",
        detail=(
            "the admin portal has no Redis client: live SSE progress "
            "is unavailable, the dashboard falls back to polling"
        ),
        remedy=remedy,
    )


# The deterministic admin index route naming: a fixed prefix (namespaced away
# from a host's conventional ``index`` route), a digest of the mount's base
# path, and a suffix that encodes the route surface the router registered.
_ADMIN_INDEX_ROUTE_NAME_PREFIX: str = "taskq_admin_index_"
_ADMIN_INDEX_ROUTE_NAME_DISABLED_SUFFIX: str = "_without_workflows"


def _admin_index_route_name(base_path: str, workflows_enabled: bool) -> str:
    """Name one mount's index route, including its fixed route surface.

    The enabled spelling stays compatible with existing mounts. Encoding the
    surface lets the rebuild guard read a still-mounted router's registration
    from the route table even after per-lifespan state has been torn down.
    """
    mount_digest = hashlib.sha256(base_path.encode("utf-8")).hexdigest()[:16]
    suffix = "" if workflows_enabled else _ADMIN_INDEX_ROUTE_NAME_DISABLED_SUFFIX
    return f"{_ADMIN_INDEX_ROUTE_NAME_PREFIX}{mount_digest}{suffix}"


def _mounted_admin_workflow_surfaces(routes: Sequence[BaseRoute]) -> set[bool]:
    """The distinct workflow surfaces admin routers under *routes* registered.

    Walks the route table collecting every admin index route name, so routers
    are found wherever they sit and whatever ``base_path`` they were built
    for. Names are read through ``iter_route_names``, which reaches through
    the lazy wrappers ``include_router`` leaves in an app's route list and
    through ``Mount``/``Host`` children without compiling unrelated routers.
    The route table is the one source that still describes the mounted routers
    after a lifespan teardown deleted every ``taskq_*`` attribute; each index
    name's suffix carries the surface its router fixed at construction.
    """
    return {
        not name.endswith(_ADMIN_INDEX_ROUTE_NAME_DISABLED_SUFFIX)
        for name in iter_route_names(routes)
        if name.startswith(_ADMIN_INDEX_ROUTE_NAME_PREFIX)
    }


def setup_admin_state(
    app: HostApplication,
    bundle: AdminBundle,
    *,
    pg_pool: asyncpg.Pool | None = None,
    backend: Backend | None = None,
    redis_client: Any | None = None,
    client: "TaskQ | None" = None,
    stream_pool: asyncpg.Pool | None = None,
) -> None:
    """Populate TaskQ-namespaced ``app.state`` attributes from *bundle*.

    Call this in your FastAPI lifespan after creating the bundle and before
    the first request arrives. All attributes are stored under ``taskq_*``
    names (such as ``app.state.taskq_settings`` and ``app.state.taskq_pg_pool``)
    so embedding TaskQ admin inside a host FastAPI app never clobbers generic
    host state like ``app.state.settings`` or ``app.state.templates``.

    This is the readiness boundary: a bundle constructed before its host's
    lifespan (``create_router()`` with no pool) binds its live resources here,
    and readiness-time bindings live on ``app.state`` alone - never written
    back onto *bundle* - so the same bundle can be set up again by the app's
    next lifespan. A construction-time alias matching the client's current pool
    (or the live primary pool for ``stream_pool``) at setup time is the one
    normalization written back to *bundle*: clearing it on both *bundle* and
    ``app.state`` keeps later rotation and teardown from resurrecting a retired
    pool as a distinct override or dedicated stream pool. Callers who want
    shared mode should omit ``pg_pool=`` / ``stream_pool=``; passing a snapshot
    of ``client.pg_pool`` only normalizes when it matches the live pool at
    setup time. A repeated
    ``setup_admin_state(app, bundle)`` for the bundle the
    app is already serving with no arguments keeps serving the live bindings.
    When a host rotates live handles directly on ``app.state``
    (``taskq_pg_pool``, ``taskq_stream_pool``, ``taskq_redis_client``, or
    ``taskq_backend``) and later re-runs ``setup_admin_state(app, bundle)``
    with no replacement arguments for the same active bundle, the live handles
    already published on ``app.state`` are preserved and adopted rather than
    overwritten with retired handles; an explicitly cleared handle (a live
    ``None`` on ``taskq_pg_pool``, ``taskq_stream_pool``, ``taskq_backend``, or
    ``taskq_redis_client``) is adopted as that value, never replaced by a
    retired construction-time one. ``client=`` wiring serves
    from a :class:`TaskQ` client (its own pool, backend, and Redis client,
    resolved live on every request); the client must be open. A bundle that
    still has no PostgreSQL pool when this returns refuses to start rather
    than serving a router with nothing to read.

    ``pg_pool`` is the admin primary pool: every admin read (pages, clock
    probes, the bounded read adapter behind ``/dead-letters``, nested progress,
    workflow polls) and every pool-mediated write (schedule/queue/actor/rate-limit
    mutations, audit rows, cancel-event folds, and the shared SAML replay store)
    goes through it, so it must be read-write on the schema this admin serves.
    Alongside ``client=`` it is the supported override: backend-mediated
    mutations other than operator snooze (job cancel/retry, bulk cancel,
    schedule run-now, dead-letter redrive/discard) run through the client's
    pool while admin reads, pool-mediated mutations, audit rows, cancel-event
    folds, and the shared SAML replay store run through the read-write override. Snooze
    instead runs its one caller-supplied-connection transaction on the override
    so the job row, event, and audit commit together. The client stays
    authoritative for the schema, the lifecycle, and the rotating Redis handle.
    Passing ``pg_pool=None`` on a repeated call is omission (keeping the active
    override), not retirement; to retire an override and return to the client's
    live pool, assign ``app.state.taskq_pg_pool = None`` or build a new bundle.
    Attaching ``client=`` to an active pool-only raw bundle promotes that raw
    pool to the override.
    A closed client fails the whole surface closed even while that pool is
    open, and reopening it restores service without re-wiring; TaskQ never
    closes the pool. Passing the client's live pool as the override is the same
    wiring as no override at all and is normalized to shared mode so later
    rotation keeps flowing through; omit ``pg_pool=`` when you want shared mode
    rather than passing a snapshot of ``client.pg_pool``. ``backend=`` and
    ``redis_client=`` remain
    refused alongside a client: those are resources it owns.
    Rebinding an already-bound bundle to a *different* pool or client is a
    wiring bug and raises ``ValueError``; installing a different, rebuilt
    bundle replaces the app's bundle-owned state - templates, settings,
    the clock/Redis/fleet caches, error handlers, session verifier, and
    readiness bindings - while the app's
    ``app.state.taskq_runtime_state`` is adopted, not replaced: the
    cookie, progress, and run-now fire-policy warning latches survive
    bundle replacement, and the nested progress SSE semaphore is reused
    when the new limit matches or replaced with a fresh one when it
    changes, in-flight streams finishing and releasing their permits on
    the old semaphore (so old and new streams can briefly overlap during
    a limit change). ``teardown_admin_state`` removes the runtime state
    so the next lifespan starts fresh. The one construction-time
    exception is ``enable_workflows``: changing its resolved value while the
    previous router remains mounted raises ``ValueError`` before any state is
    replaced, because the mounted route table cannot change with the bundle.
    Mount the rebuilt router in a fresh host application instead. Changing the
    value before the old router has been included is safe.

    Pair this with :func:`teardown_admin_state` in the lifespan's shutdown
    half when the same app may run another lifespan.

    ``stream_pool`` publishes ``app.state.taskq_stream_pool``: the host's
    dedicated pool for the long-lived LISTEN connections behind the admin SSE
    feeds and the flow progress stream. Omitting it — or passing the live
    primary pool itself — publishes ``None``, which means the streams share
    the primary pool under its half-capacity LISTEN budget; a dedicated pool
    may use its whole ``max_size``. The same conflict rule as ``pg_pool``
    applies: a bundle already bound to one ``stream_pool`` cannot be rebound
    to a different one. Naming the client's own pool as the stream pool while
    a distinct ``pg_pool`` override serves the pages is refused: the client's
    rotation would strand the override and LISTEN would spend the client
    pool's full dedicated budget. TaskQ never closes a host-supplied
    ``stream_pool``.

    When *app.state* already carries TaskQ-typed values on the legacy
    un-namespaced keys (a host upgraded from the old manual wiring — see
    ``docs/guides/upgrading.md``), one structured startup warning names the
    shadowed keys: the admin routes read only the ``taskq_*`` names, so
    writes to the legacy keys after this call silently do nothing. Foreign
    host state on the same key names never warns — only TaskQ-typed values
    do.

    This also installs the admin error handlers on the host app:
    the Postgres-connection failure family becomes a 503 (the JSON
    envelope ``{"detail": "postgres_unavailable"}`` with ``Retry-After``
    for the machine routes, a branded self-retrying HTML page for the
    operator routes) and the HTML-wanting 4xxs (a missing job's 404, a
    refused filter's 400, an unparseable parameter's 422) render the
    error page instead of a JSON wall, preserving any headers the
    exception carries (``Allow`` on a 405, ``Retry-After`` on a 503). The
    API-ish routes (``/api/*``, ``/jobs/api/*``, ``/jobs/count``,
    ``/sse/*``) always keep JSON. A refusal rendered before the bundle's auth
    stage completed carries minimal chrome (no admin navigation, no sign-out
    control, no link back into the mount), and a ``401`` or pre-auth ``403``
    is answered ``Cache-Control: no-store``. Those handlers answer only requests
    inside the admin base path: outside it the host's own exception
    handlers stay in force - including ones it registers after this call,
    answered with Starlette's own lookup order (a superclass ``OSError``
    handler still answers a ``TimeoutError``) - and an exception the host
    does not handle reaches ``ServerErrorMiddleware`` as a 500. Admin routes
    render their own errors before that app-level dispatch, so even a host
    handler for a more specific subclass (FastAPI's ``HTTPException``,
    an asyncpg connection subclass) cannot pre-empt the admin surface inside
    the mount.

    Calling this again (a rebuilt bundle, a new base path, a re-run
    lifespan) updates the active base path, templates, and handlers in
    place: the wrappers already installed read them at dispatch time, so
    host middleware state is never reconstructed. If the host overwrote
    one of the admin's exception keys and rebuilt ``app.middleware_stack``
    itself, this call reclaims that slot for the admin mount (rebuilding
    the stack once); ``app.state.taskq_exception_handlers`` is that
    installation's internal bookkeeping (active base path, admin
    renderers, installed wrappers, and the host handlers those slots
    displaced), not a supported host configuration surface.
    """
    same_bundle = getattr(app.state, "taskq_db_clock_offset", None) is bundle.db_clock_offset
    # Route registration is fixed at construction, so a rebuilt bundle whose
    # enable_workflows disagrees with any admin router still mounted on this
    # app must be refused before state is replaced: the route table - not the
    # per-lifespan attributes a teardown deletes, and not names derived from
    # the incoming bundle's base_path, which never name a router mounted
    # elsewhere - is what still describes the routers this app is serving.
    mounted_surfaces = _mounted_admin_workflow_surfaces(getattr(app, "routes", None) or ())
    if any(surface != bundle.workflows_enabled for surface in mounted_surfaces):
        raise ValueError(
            "enable_workflows cannot change beneath an already-mounted router: "
            "its route registration is fixed at construction. Mount the rebuilt "
            "router in a fresh host application instead."
        )
    # What this app is already serving from. For the active bundle the live
    # handles on app.state outrank the construction-time ones, so a repeated
    # setup with no arguments - or after the host swapped a handle there, a
    # credential rotation included - keeps serving them; a bundle the app has
    # not set up yet (the deferred shape) has only what it was built with.
    existing_client: TaskQ | None = (
        getattr(app.state, "taskq_client", None) if same_bundle else None
    )
    if existing_client is None:
        existing_client = bundle.client
    # A live ``None`` is a value here, not an absence: a host that set one of
    # these to ``None`` retired that handle, and re-running setup must not
    # resurrect the construction-time one.
    existing_pool: asyncpg.Pool | None = bundle.pg_pool
    if same_bundle and hasattr(app.state, "taskq_pg_pool"):
        existing_pool = app.state.taskq_pg_pool
    existing_stream_pool: asyncpg.Pool | None = bundle.stream_pool
    if same_bundle and hasattr(app.state, "taskq_stream_pool"):
        existing_stream_pool = app.state.taskq_stream_pool
    existing_backend: Backend | None = bundle.backend
    if same_bundle and hasattr(app.state, "taskq_backend"):
        existing_backend = app.state.taskq_backend
    existing_redis_client: Any | None = bundle.redis_client
    if same_bundle and hasattr(app.state, "taskq_redis_client"):
        existing_redis_client = app.state.taskq_redis_client

    if existing_client is not None and client is not None and client is not existing_client:
        raise ValueError(
            "setup_admin_state: this bundle already serves from a TaskQ client; "
            "rebinding it to a different client would leave the router split "
            "between two clients - build a new bundle instead"
        )
    if existing_pool is not None and pg_pool is not None and pg_pool is not existing_pool:
        raise ValueError(
            "setup_admin_state: this bundle is already bound to a PostgreSQL pool; "
            "rebinding it to a different pool would leave the router split between "
            "two pools - build a new bundle instead"
        )
    if (
        existing_stream_pool is not None
        and stream_pool is not None
        and stream_pool is not existing_stream_pool
    ):
        raise ValueError(
            "setup_admin_state: this bundle is already bound to a stream pool; "
            "rebinding it to a different one would leave the LISTEN streams split "
            "between two pools - build a new bundle instead"
        )
    resolved_client = client if client is not None else existing_client
    if resolved_client is not None and resolved_client.schema != bundle.schema:
        # The bundle's SQL, templates, and app.state schema are fixed at
        # construction; serving them from a client on another schema would read
        # one schema and write another.
        raise ValueError(
            f"setup_admin_state: the client's schema {resolved_client.schema!r} "
            f"does not match this bundle's schema {bundle.schema!r}; build the "
            "bundle with create_router(client=...) or "
            "AdminBlueprint.bind(client=...) so both halves agree"
        )
    _reject_client_resource_conflicts(
        client=resolved_client,
        # The adopted live handles, not the construction-time fields: attaching
        # ``client=`` to an active raw bundle that readiness bound a backend or
        # Redis client on would leave two live resources split across the mount.
        backend=backend if backend is not None else existing_backend,
        redis_client=redis_client if redis_client is not None else existing_redis_client,
        where="setup_admin_state",
    )

    bound_pool: asyncpg.Pool | None
    bound_backend: Backend | None
    bound_redis_client: Any | None
    live_pg_pool: asyncpg.Pool
    client_pool: asyncpg.Pool | None = None
    if resolved_client is not None:
        # Readiness: reading the live resources is what proves the client is
        # open (an unopened client raises its own ClientNotOpenError naming open()).
        # They are not stored on the bundle - every request resolves them from
        # the client, so its credential rotation needs no re-wiring here.
        client_pool = resolved_client.pg_pool
        resolved_redis_client = resolved_client.redis_client
        # A distinct pool alongside the client is the admin primary pool
        # override; the client's live pool is the same wiring as no override
        # and is normalized away so the client's rotation keeps flowing through.
        resolved_override = pg_pool if pg_pool is not None else existing_pool
        if resolved_override is client_pool and bundle.pg_pool is resolved_override:
            # Construction-input normalization: clearing the alias on the bundle
            # as well as app.state prevents later rotation and teardown from
            # resurrecting the retired pool as a distinct override, whether the
            # client was wired at construction or arrives at readiness.
            bundle.pg_pool = None
        bound_pool = (
            None
            if resolved_override is None or resolved_override is client_pool
            else resolved_override
        )
        live_pg_pool = client_pool if bound_pool is None else bound_pool
        bound_backend = None
        bound_redis_client = None
    else:
        # Re-running setup for the already-active bundle with no replacement
        # argument keeps the live binding resolved above (a credential
        # rotation's replacement included) instead of a retired handle.
        resolved_pool = pg_pool if pg_pool is not None else existing_pool
        if resolved_pool is None:
            raise RuntimeError(
                "setup_admin_state: this bundle has no PostgreSQL pool. Pass "
                "pg_pool=... here, pass it to create_router or "
                "AdminBlueprint.bind, or wire a TaskQ client with "
                "create_router(client=...) or AdminBlueprint.bind(client=...); "
                "the admin routes have nothing to read without one."
            )
        live_pg_pool = resolved_pool
        resolved_redis_client = redis_client if redis_client is not None else existing_redis_client
        bound_backend = backend if backend is not None else existing_backend
        _reject_backend_schema_mismatch(bound_backend, bundle.schema, where="setup_admin_state")
        bound_pool = resolved_pool
        bound_redis_client = resolved_redis_client

    # Shared mode is the absence of a dedicated pool, however it was spelled:
    # the same object as the live primary pool is not a second pool, and the
    # LISTEN budget (plus every consumer's dedicated flag) reads one value.
    resolved_stream_pool: asyncpg.Pool | None = (
        stream_pool if stream_pool is not None else existing_stream_pool
    )
    if resolved_stream_pool is live_pg_pool:
        if bundle.stream_pool is resolved_stream_pool:
            # Construction-input normalization: clearing the alias on the bundle
            # keeps shared mode intact across rotation and teardown, whether the
            # client was wired at construction or arrives at readiness.
            bundle.stream_pool = None
        resolved_stream_pool = None
    if client_pool is not None and bound_pool is not None and resolved_stream_pool is client_pool:
        raise ValueError(
            "setup_admin_state: stream_pool=client.pg_pool is unsafe with a distinct "
            "pg_pool= override: client rotation would strand it and LISTEN would receive "
            "the client pool's full dedicated budget; pass a separate stream_pool or "
            "omit it to share pg_pool"
        )

    # Why app.state is the only store: a bundle built before its lifespan is
    # typically built once, at module scope, and set up again by every
    # lifespan of that app (a host that runs two ASGI lifespans, a test client
    # entered twice). Writing this lifespan's resources back onto the bundle
    # would make the second lifespan's fresh pool look like a rebinding of an
    # already-bound bundle and refuse to start. The bindings are per lifespan,
    # so the app's state is where they live - and where teardown removes them.
    app.state.taskq_client = resolved_client
    app.state.taskq_pg_pool = bound_pool
    app.state.taskq_stream_pool = resolved_stream_pool
    app.state.taskq_backend = bound_backend
    app.state.taskq_redis_client = bound_redis_client

    shadowed = _legacy_taskq_keys_being_shadowed(app.state, bundle)
    if shadowed:
        logger.warning(
            "admin-state-legacy-keys-shadowed",
            keys=shadowed,
            detail=(
                "app.state carries TaskQ values on un-namespaced legacy keys that "
                "the taskq_* keys now shadow: the admin routes read only the "
                "taskq_* names, so updates written to the legacy keys from here "
                "on silently do nothing. Wire the values through create_router(...), "
                "AdminBlueprint.bind(...), and setup_admin_state and read "
                "app.state.taskq_* instead "
                "(docs/guides/upgrading.md has both migration directions)."
            ),
        )

    _warn_if_redis_unwired(bundle, resolved_redis_client, client=resolved_client)
    _warn_if_actor_fire_policies_unwired(
        bundle, backend_configured=resolved_client is not None or bound_backend is not None
    )
    app.state.taskq_schema = bundle.schema
    app.state.taskq_runtime_state = get_or_create_admin_runtime_state(app.state)
    app.state.taskq_templates = bundle.templates
    app.state.taskq_settings = bundle.settings
    app.state.taskq_workflows_enabled = bundle.workflows_enabled
    app.state.taskq_base_path = bundle.base_path
    app.state.taskq_db_clock_offset = bundle.db_clock_offset
    app.state.taskq_redis_health_cache = bundle.redis_health_cache
    retired_fleet_memo: Any = getattr(app.state, "taskq_fleet_snapshot_memo", None)
    if isinstance(retired_fleet_memo, FleetSnapshotMemo) and (
        retired_fleet_memo is not bundle.fleet_snapshot_memo
    ):
        # The mounted router retains its original dependency closure. Retire the
        # replaced memo explicitly so its entries do not pin the old pool there.
        retired_fleet_memo.invalidate()
    app.state.taskq_fleet_snapshot_memo = bundle.fleet_snapshot_memo
    app.state.taskq_rate_limit_registry = (
        bundle.rate_limit_registry if bundle.rate_limit_registry is not None else _rl_singleton
    )
    app.state.taskq_actor_fire_policies = bundle.actor_fire_policies
    app.state.taskq_session_verifier = bundle.session_verifier
    app.state.taskq_workflow_app = bundle.workflow_app
    # The read adapter caches the schema it was built for, so it must not
    # outlive the bundle that built it; the next read rebuilds it.
    app.state.taskq_pool_backend = None
    install_admin_error_handlers(
        app,
        base_path=bundle.base_path,
        templates=bundle.templates,
        auth_required=bundle.auth_required,
        login_url=bundle.login_url,
        login_next_param=bundle.login_next_param,
        home_url=bundle.home_url,
        frame_ancestors=bundle.settings.admin_ui_frame_ancestors,
        index_route_name=bundle.index_route_name,
    )


def teardown_admin_state(app: HostApplication) -> None:
    """Remove the admin wiring *app* carries, leaving the host's own intact.

    The shutdown-boundary counterpart of :func:`setup_admin_state`: every
    present attribute in the admin's canonical ``app.state`` inventory is
    deleted, the per-app caches (the clock offset, the Redis health verdict, the
    fleet snapshot memo) are invalidated first (so a request or a bundle still
    holding one cannot serve a measurement, or a snapshot, from the lifespan
    that just ended), and the admin's exception handlers are uninstalled,
    returning the host's own dispatch table. Un-namespaced ``app.state``
    attributes are never touched.

    It never closes a pool, client, backend, or Redis handle: those belong to
    the host, which closes them itself (``taskq ui serve`` closes its pool and
    Redis client first, then calls this, because both its shutdown close and a
    pending credential rotation resolve them from ``app.state``).

    Idempotent and safe after a partial or failed setup: only inventory keys
    that are present are deleted, so calling it twice, or on an app that never
    ran ``setup_admin_state``, does nothing. A sync function on purpose - it is
    bookkeeping on ``app.state`` with no I/O to await.
    """
    clock_offset: Any = getattr(app.state, "taskq_db_clock_offset", None)
    if isinstance(clock_offset, _DbClockOffset):
        clock_offset.invalidate()
    health_cache: Any = getattr(app.state, "taskq_redis_health_cache", None)
    if isinstance(health_cache, _RedisHealthCache):
        health_cache.invalidate()
    fleet_memo: Any = getattr(app.state, "taskq_fleet_snapshot_memo", None)
    if isinstance(fleet_memo, FleetSnapshotMemo):
        fleet_memo.invalidate()
    # Before deleting the record it needs: uninstall reads the installation
    # from app.state to know which slots it may restore.
    uninstall_admin_error_handlers(app)
    for attr in _ADMIN_STATE_ATTRS:
        if hasattr(app.state, attr):
            delattr(app.state, attr)


def _capture_principal_dependency(
    auth_dependency: Callable[..., Any] | None,
) -> Callable[..., Any]:
    """Build the router-level dependency that resolves the request's principal.

    A bare router-level ``Depends`` discards the dependency's return value:
    it runs purely for its side effect (raise
    or pass), so no handler can see WHOSE fingers are on the keyboard
    and the admin UI's mutations would have no audit trail. This wrapper keeps
    the same router-level placement (auth still runs before every page)
    but stores the returned principal on ``request.state.principal``;
    handlers read it through :func:`get_principal`.

    With ``auth_dependency=None`` (dev deployments only; the factory fails
    closed otherwise) the stored principal is ``None``: the audit writer
    resolves that to the explicit ``anonymous`` subject rather than
    crashing the mutation, and the auth stage still counts as completed - a
    mount with no auth dependency never renders a "pre-auth" page.

    Both branches set ``request.state._taskq_auth_passed`` once the auth stage
    has finished. That sentinel is the one answer to "did authentication
    complete?" - a principal can be absent for a host dependency that
    authenticates out-of-band, and a refusal's detail says nothing about who
    sent it, so neither is a proxy for it.
    """
    if auth_dependency is None:

        async def _capture_anonymous(request: Request) -> None:
            request.state.principal = None
            request.state._taskq_auth_passed = True

        return _capture_anonymous

    async def _capture_authenticated(
        request: Request,
        claims: Any = Depends(auth_dependency),
    ) -> None:
        request.state.principal = claims
        # Set only after the dependency returned: an auth failure raises out of
        # ``Depends`` and this line never runs.
        request.state._taskq_auth_passed = True

    return _capture_authenticated


def get_principal(request: Request) -> Any:
    """Dependency: the principal the auth dependency returned for this request.

    An :class:`~taskq.web.admin.auth.IdentityClaims` for the shipped SSO
    dependencies, whatever a host's custom ``auth_dependency`` returns, or
    ``None`` on the no-auth dev path (resolved to ``anonymous`` at the
    audit boundary). Mutation handlers pass it straight through to the shared
    admin audit trail that records every mutation.
    """
    return getattr(request.state, "principal", None)


def _validate_redirect_base_path(base_path: str) -> str:
    """Validate *base_path* as a safe relative same-origin mount prefix.

    Rejects scheme-bearing URLs, protocol-relative ``//host`` prefixes,
    backslashes, query/fragment delimiters, control/whitespace characters, and
    trailing slashes so bare-prefix redirects can never produce an open
    redirect or header injection.
    """
    if (
        not base_path.startswith("/")
        or base_path.startswith("//")
        or base_path.endswith("/")
        or "\\" in base_path
        or "?" in base_path
        or "#" in base_path
        or "://" in base_path
        or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in base_path)
    ):
        raise ValueError(
            f"invalid base_path for redirect_bare_prefix: {base_path!r} "
            "(must be a relative path starting with a single '/' and no trailing '/')"
        )
    parsed = urlsplit(base_path)
    if parsed.scheme or parsed.netloc or parsed.path != base_path:
        raise ValueError(
            f"invalid base_path for redirect_bare_prefix: {base_path!r} "
            "(must be a relative same-origin path)"
        )
    return base_path


#: What a bare-prefix redirect must refuse in a query string: a raw CR/LF (a
#: header-injection spelling that only survives in the raw scope bytes, because
#: Starlette's ``URL`` strips it) or its percent-encoded form. Only the encoded
#: form reaches the ``Location`` header, and ``%`` is in Starlette's redirect
#: safe set, so the source is the only place to stop it.
_UNSAFE_REDIRECT_QUERY_RE: Final[re.Pattern[bytes]] = re.compile(rb"[\r\n]|%0[adAD]")

_INVALID_REDIRECT_QUERY_DETAIL: Final[str] = "invalid query string"


def _register_bare_prefix_redirect(
    router: APIRouter,
    *,
    safe_prefix: str,
    route_class: type[APIRoute],
) -> None:
    """Answer ``safe_prefix`` itself with a 307 to ``safe_prefix`` + ``/``.

    *safe_prefix* has already passed :func:`_validate_redirect_base_path`, and
    *route_class* must be the framing-only class: the response carries the
    admin's framing policy but mints no CSRF cookie, because a redirect has no
    form to submit.

    Callers register this before the router's dynamic dependencies are added,
    so FastAPI snapshots none onto the route: moving a browser one trailing
    slash must not authenticate, run the host's post-auth guards, or check out
    a database connection.
    """

    async def bare_prefix_redirect(request: Request) -> Response:
        target = f"{safe_prefix}/"
        raw_query = request.scope.get("query_string") or b""
        if raw_query:
            try:
                query = raw_query.decode("utf-8")
            except UnicodeDecodeError:
                raise HTTPException(
                    status_code=400, detail=_INVALID_REDIRECT_QUERY_DETAIL
                ) from None
            if _UNSAFE_REDIRECT_QUERY_RE.search(raw_query):
                raise HTTPException(status_code=400, detail=_INVALID_REDIRECT_QUERY_DETAIL)
            target = f"{target}?{query}"
        return RedirectResponse(url=target, status_code=307)

    router.add_api_route(
        "",
        bare_prefix_redirect,
        methods=["GET"],
        route_class_override=route_class,
    )


def _validated_post_auth_dependencies(
    dependencies: Sequence[params.Depends] | None,
) -> tuple[params.Depends, ...]:
    """Snapshot the host's post-auth dependencies, validating every entry.

    ``fastapi.Security(...)`` builds a ``params.Depends`` subclass instance,
    so the ``isinstance`` check accepts both spellings while refusing a bare
    callable, a string, or any other object that would otherwise surface as a
    confusing routing error on the first request. The tuple snapshot keeps a
    caller's later mutation of the sequence they passed from changing routing.
    """
    if dependencies is None:
        return ()
    if not isinstance(dependencies, Sequence) or isinstance(dependencies, (str, bytes)):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the runtime guard is the boundary: a caller ignoring the annotation (a bare string or non-sequence) must fail here with a clear message, not at routing.
        raise TypeError(
            "dependencies must be a sequence of fastapi.Depends(...) or "
            f"fastapi.Security(...) entries, got {type(dependencies).__name__}"
        )
    for entry in dependencies:
        if not isinstance(entry, params.Depends):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: same boundary guard: a bare callable or object entry is refused at construction.
            raise TypeError(
                "every dependencies entry must be fastapi.Depends(...) or "
                f"fastapi.Security(...), got {type(entry).__name__}"
            )
    return tuple(dependencies)


def _validated_extra_form_fields(
    extra_form_fields: Iterable[str] | None,
) -> frozenset[str]:
    """Snapshot the host's additional form field names into one frozen set.

    One pass over the caller's iterable serves both halves of the contract: a
    generator works, since it is consumed here and never again, and a caller's
    later mutation of a list or set they passed cannot change which submissions
    the router accepts. Names outside the public field-name contract are the
    host's configuration bug and are refused before a router exists: empty
    names and names carrying whitespace or control characters would otherwise
    silently widen the strict allowlists with invalid declarations.
    """
    if extra_form_fields is None:
        return frozenset()
    if isinstance(extra_form_fields, (str, bytes)):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: the runtime guard is the boundary: a bare string would otherwise iterate into single-character field names.
        raise TypeError(
            "extra_form_fields must be a collection of form field names, not a bare "
            f"{type(extra_form_fields).__name__} (pass e.g. ('csrf_token',))"
        )
    try:
        names_iterator = iter(extra_form_fields)
    except TypeError as exc:
        raise TypeError(
            "extra_form_fields must be an iterable of form field names, got "
            f"{type(extra_form_fields).__name__}"
        ) from exc
    # Consumption is outside the guard: a host iterator's own failure is not
    # evidence that the declaration was non-iterable.
    names = list(names_iterator)
    for name in names:
        if not isinstance(name, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: same boundary guard: a non-string entry cannot be a form field name.
            raise TypeError(
                "every extra_form_fields entry must be a string form field name, got "
                f"{type(name).__name__}"
            )
        # Empty names, whitespace (an ASCII space counts as printable), and
        # control characters are all refused by the public field-name contract.
        if not name or any(not ch.isprintable() or ch.isspace() for ch in name):
            raise ValueError(
                "extra_form_fields names must be non-empty printable text with no "
                f"whitespace or control characters, got {name!r}"
            )
    return frozenset(names)


def _admin_progress_acquire_timeout(request: Request) -> float:
    return resolve_live_admin_acquire_timeout(request.app.state)


def _admin_progress_sse_budget(request: Request) -> asyncio.Semaphore:
    state = request.app.state
    runtime = get_or_create_admin_runtime_state(state)
    settings = resolve_live_settings(state)
    limit = (
        settings.progress_max_sse_connections
        if settings is not None
        else DEFAULT_PROGRESS_MAX_SSE_CONNECTIONS
    )
    return runtime.progress_sse_semaphore(limit)


def _mark_admin_progress_degraded_mode_logged(request: Request) -> bool:
    runtime = get_or_create_admin_runtime_state(request.app.state)
    if runtime.progress_degraded_mode_logged:
        return False
    runtime.progress_degraded_mode_logged = True
    return True


def _mark_admin_progress_not_reinvocable_logged(request: Request, kind: ResolverKind) -> bool:
    runtime = get_or_create_admin_runtime_state(request.app.state)
    if kind in runtime.progress_not_reinvocable_logged:
        return False
    runtime.progress_not_reinvocable_logged.add(kind)
    return True


def _frame_admin_progress_http_exception(request: Request, exc: HTTPException) -> None:
    """Frame a pool-readiness exception translated outside the admin route."""
    settings = resolve_live_settings(request.app.state)
    frame_ancestors = settings.admin_ui_frame_ancestors if settings is not None else "none"
    _frame_http_exception(exc, frame_ancestors=frame_ancestors)


def _admin_progress_session_verifier(
    captured_verifier: Callable[[Request], Awaitable[bool]] | None,
) -> Callable[[Request], Callable[[Request], Awaitable[bool]] | None]:
    def _resolve(request: Request) -> Callable[[Request], Awaitable[bool]] | None:
        state = request.app.state
        if is_namespaced_admin_state(state) or hasattr(state, "taskq_session_verifier"):
            verifier: Any = getattr(state, "taskq_session_verifier", None)
            return verifier
        return captured_verifier

    return _resolve


def _resolve_bind_settings(
    settings: TaskQSettings | Mapping[str, str | None] | None,
    *,
    schema: str | None,
    client: "TaskQ | None",
) -> TaskQSettings:
    """Resolve the settings one factory call or blueprint bind serves from."""
    settings_to_resolve = settings
    if isinstance(settings, Mapping) and (schema is not None or client is not None):
        # The explicit or client schema wins before the unused mapping and
        # ambient values are validated, matching the other factory surfaces.
        mapping_settings = dict(settings)
        mapping_settings["schema_name"] = None
        settings_to_resolve = mapping_settings
    return resolve_router_settings(settings_to_resolve)


def _enforce_admin_auth_gate(
    resolved_settings: TaskQSettings,
    auth_dependency: Callable[..., Any] | None,
) -> None:
    """Refuse an unauthenticated admin router outside the dev carve-out."""
    if auth_dependency is not None:
        return
    is_dev_env = resolved_settings.is_dev_environment
    if not is_dev_env and resolved_settings.admin_ui_require_auth:
        raise RuntimeError(
            "admin UI requires auth_dependency in non-dev environments "
            "(set TASKQ_ADMIN_UI_REQUIRE_AUTH=false when loading the router settings "
            "to disable)"
        )
    # Why this warning sits outside the environment test that governs the
    # RuntimeError above: a dev-labeled process is the only configuration
    # that actually serves an unauthenticated admin UI, so it is the one
    # that most needs a log line. Keeping the warning inside the non-dev
    # branch meant the silent case was the dangerous one.
    suppressed_by = (
        "TASKQ_ENVIRONMENT is a dev environment, so the fail-closed startup check did not run"
        if is_dev_env
        else "TASKQ_ADMIN_UI_REQUIRE_AUTH is false, so the fail-closed startup check was suppressed"
    )
    logger.warning(
        "admin-ui-no-auth",
        environment=resolved_settings.environment,
        detail=(
            "admin UI is being served with no authentication: "
            f"{suppressed_by}. Every admin route is reachable by anyone "
            "who can reach this port. This is unsafe if the process is "
            "actually serving production traffic: a production "
            "deployment mislabeled as dev disables this check and the "
            "health/metrics token check (TASKQ_HEALTH_REQUIRE_TOKEN) at "
            "the same time. Pass auth_dependency to create_router or "
            "compile_admin_router, or set TASKQ_ENVIRONMENT to the real "
            "environment when loading the router settings so startup "
            "fails closed."
        ),
    )


def _resolve_session_verifier(
    auth_dependency: Callable[..., Any] | None,
    session_verifier: Callable[[Request], Awaitable[bool]] | None,
) -> Callable[[Request], Awaitable[bool]] | None:
    """Resolve the explicit or auth-derived SSE session re-check."""
    if session_verifier is None and auth_dependency is not None:
        derived_verifier: Any = getattr(auth_dependency, "session_verifier", None)
        session_verifier = cast("Callable[[Request], Awaitable[bool]] | None", derived_verifier)
    return session_verifier


def _warn_missing_session_verifier(
    auth_dependency: Callable[..., Any] | None,
    session_verifier: Callable[[Request], Awaitable[bool]] | None,
) -> None:
    """Warn once per factory call or blueprint bind when auth has no SSE re-check."""
    if auth_dependency is None or session_verifier is not None:
        return
    logger.warning(
        "admin-sse-no-session-verifier",
        detail=(
            "auth_dependency exposes no session_verifier re-check, so the "
            "admin SSE streams authenticate once at subscribe and keep "
            "delivering frames after a session is revoked. Pass a "
            "session_verifier to create_router or "
            "AdminBlueprint.bind(...), or build the dependency with "
            "taskq's create_auth_dependency/token_auth, which attach one."
        ),
    )
    from taskq.web.progress import (  # pyright: ignore[reportPrivateUsage]  # Why: sharing the progress router's one session-verifier warning wording keeps standalone and embedded mounts honest together.
        _warn_progress_no_session_verifier,  # pyright: ignore[reportPrivateUsage]
    )

    _warn_progress_no_session_verifier()


def _build_templates(
    *,
    settings: TaskQSettings,
    base_path: str,
    workflows_enabled: bool,
    clock_offset: _DbClockOffset,
) -> Environment:
    """Build one app's Jinja2 environment bound to its settings and clock offset."""
    env = Environment(
        autoescape=True,
        loader=PackageLoader("taskq.web", "templates"),
    )
    env.globals["base_path"] = base_path  # pyright: ignore[reportArgumentType]  # Why: Jinja2 Environment.globals accepts arbitrary values for template globals; str is valid.
    env.globals["workflows_enabled"] = workflows_enabled  # pyright: ignore[reportArgumentType]  # Why: Jinja2 Environment.globals accepts arbitrary values for template globals; bool is valid.
    poll_interval_ms = int(settings.admin_ui_polling_interval_seconds * 1000)
    env.globals["poll_interval_ms"] = poll_interval_ms  # pyright: ignore[reportArgumentType]  # Why: Jinja2 Environment.globals accepts arbitrary values for template globals; int is valid.
    # Why a callable rather than a plain value: the token is per request (the
    # auth dependency arms it from the live sso session cookie), so it cannot
    # be baked into the environment at startup. The chrome calls it to decide
    # whether the Sign out control renders at all.
    env.globals["sso_logout_token"] = current_sso_logout_token  # pyright: ignore[reportArgumentType]  # Why: Jinja2 Environment.globals accepts arbitrary values for template globals; a zero-arg callable is valid.
    # One source for the disabled-actions banner text: the same string the
    # mutation routes' 403 detail carries (require_actions_enabled), so a
    # page and a refusal never tell two different stories about the knob.
    env.globals["admin_actions_banner"] = _ACTIONS_DISABLED_DETAIL  # pyright: ignore[reportArgumentType]  # Why: Jinja2 Environment.globals accepts arbitrary values for template globals; str is valid.
    env.globals["dlq_redrive_banner"] = _DLQ_REDRIVE_DISABLED_DETAIL  # pyright: ignore[reportArgumentType]  # Why: same as above; str is a valid template global.
    # The status colors' single source (see _constants.STATUS_CHIP_CLASSES):
    # the server renders badges from it and the page emits it as the JSON
    # blob admin.js derives its maps from.
    env.globals["status_chip_classes"] = STATUS_CHIP_CLASSES  # pyright: ignore[reportArgumentType]  # Why: Jinja2 Environment.globals accepts arbitrary values for template globals.
    env.globals["status_text_classes"] = STATUS_TEXT_CLASSES  # pyright: ignore[reportArgumentType]  # Why: same as above.
    env.globals["badge_chip_base"] = BADGE_CHIP_BASE  # pyright: ignore[reportArgumentType]  # Why: same as above.
    # Bound to this bundle's clock offset: the filter is synchronous and cannot
    # query, so it renders ages from the offset the router-level dependency
    # keeps fresh - the same instance, never a second copy.
    env.filters["time_ago"] = partial(_time_ago, offset=clock_offset)
    env.filters["iso_attr"] = _iso_attr
    # Legacy-row defense in depth on every template that renders error text:
    # both return a plain str (never Markup), so autoescape stays active on
    # the masked output, and both map None to "".
    env.filters["mask_credentials"] = _mask_error_message
    env.filters["mask_traceback_credentials"] = _mask_traceback_credentials
    return env


def _allocate_admin_caches() -> tuple[_DbClockOffset, _RedisHealthCache, FleetSnapshotMemo]:
    """Allocate one bundle's per-app caches."""
    # One memo per bundle, like the two caches above: a snapshot is a per-app
    # measurement, and its entries hold the pool they were read through.
    return _DbClockOffset(), _RedisHealthCache(), FleetSnapshotMemo(clock=time.monotonic)


def _compile_router_surface(
    *,
    auth_dependency: Callable[..., Any] | None,
    host_dependencies: Sequence[params.Depends],
    extra_form_fields: frozenset[str],
    base_path: str,
    workflows_enabled: bool,
    include_in_schema: bool,
    redirect_bare_prefix: bool,
    fallback_clock_offset: _DbClockOffset | None,
    fallback_health_cache: _RedisHealthCache | None,
    fallback_fleet_snapshot_memo: FleetSnapshotMemo | None,
    captured_session_verifier: Callable[[Request], Awaitable[bool]] | None,
) -> AdminRouter:
    """Compile one structural admin route table from its compile-time inputs.

    ``create_router`` and ``compile_admin_router`` both build their route table
    here, so route order, paths, methods, names, and schema inclusion cannot
    drift between the factory and a blueprint. The fallback caches and captured
    verifier serve ``create_router``'s legacy manual wiring; a blueprint passes
    ``None`` for all four so no compiled route holds a per-app closure.
    """
    from taskq.web.progress import (  # pyright: ignore[reportPrivateUsage]  # Why: the admin mount wires the shared progress builder with state-backed hooks.
        _build_progress_router,  # pyright: ignore[reportPrivateUsage]
    )

    # Why a mount-stable name rather than the function's own: a host route
    # named "index" (the conventional name for "/") would otherwise answer
    # ``url_path_for`` first. Rebuilding a bundle for the same mount and route
    # surface keeps the name, so its already-mounted router remains the
    # resolution source. Route names are app-scoped, so equal base paths in
    # separate apps do not collide. The fleet console registers its ``GET /``
    # under this name, so it is resolved before the route modules run.
    index_route_name = _admin_index_route_name(base_path, workflows_enabled)

    # Built without dependencies on purpose: FastAPI snapshots the router's
    # dependency list onto each route as it is added, so the two routes
    # registered next keep none. A static asset is what an unauthenticated
    # 401/403 error page needs in order to render at all, and it carries no
    # CSRF token: running the dependencies above on it leaves the error page
    # unable to load its own stylesheet and mints a cookie beside
    # ``Cache-Control: public``. The bare-prefix redirect is the same kind of
    # answer - it moves a browser one trailing slash and reads nothing - so it
    # must not authenticate, run a host guard, or check out a connection
    # either. Everything registered after the extend below inherits them,
    # custom host routes included.
    router = AdminRouter(
        workflows_enabled=workflows_enabled,
        index_route_name=index_route_name,
        extra_form_fields=extra_form_fields,
        route_class=_CsrfRoute,
        include_in_schema=include_in_schema,
    )
    # One class for both dependency-free routes: framing is the whole policy
    # either of them carries, and `_static.register` documents the same reason.
    _static.register(
        router,
        _STATIC_DIR,
        route_class=_FramingHeadersRoute,
    )
    if redirect_bare_prefix and base_path:
        _register_bare_prefix_redirect(
            router,
            safe_prefix=_validate_redirect_base_path(base_path),
            route_class=_FramingHeadersRoute,
        )
    # Why router-level: the relative-time filter is synchronous and cannot
    # query, so the app-to-database clock offset it needs has to be refreshed
    # by something that can. Admin pages serve timestamps, so the
    # dependency belongs on the router rather than being repeated per page --
    # and repeating it per page is how one page would end up telling a
    # different story about staleness than the next. Read requests reuse each
    # measurement for _CLOCK_OFFSET_TTL instead of querying on every request.
    #
    # The same dependency publishes the active bundle's cache instances on the
    # request, so a route handler resolves exactly the objects the filter and
    # the badge read. Apps with distinct bundles never share them, while a
    # legacy `create_router()` bundle mounted on multiple apps publishes that
    # bundle's shared cache instances.
    #
    # The principal capture sits first (where the bare auth dependency used
    # to be): it wraps that same dependency, keeps it running before every
    # dynamic route, and stores its return value on request.state.principal so
    # the mutation routes can attribute their audit rows. It also marks
    # ``request.state._taskq_auth_passed`` once the auth stage completes, which
    # is what the error handlers read to choose minimal chrome for a refusal
    # shown to a caller who never got through authentication.
    router.dependencies.extend(
        [
            Depends(_capture_principal_dependency(auth_dependency)),
            # The host's post-auth dependencies, exactly where they belong:
            # after authentication (a failure here renders authenticated
            # chrome, because ``_taskq_auth_passed`` is already set) and before
            # the caches (so a guard refuses before any pool checkout).
            # Registered after the two dependency-free routes above, the
            # spliced entries never run for ``/static/*`` or the bare-prefix
            # redirect.
            *host_dependencies,
            Depends(
                _app_caches_dependency(
                    fallback_clock_offset,
                    fallback_health_cache,
                    fallback_fleet_snapshot_memo,
                    workflows_enabled,
                )
            ),
        ]
    )

    _discover_and_register(router)

    # The admin UI's realtime.js connects to the nested progress routes for
    # live progress streaming. Mount at /jobs so the paths become
    #   /jobs/api/job/{job_id}/progress/stream   (SSE)
    #   /jobs/api/job/{job_id}/state             (poll-state JSON)
    #
    # The nested progress routes enforce the same configuration contract as
    # the standalone progress factory, but resolve every mutable per-app
    # value from the request's app state through hooks: one admin router can
    # then serve multiple isolated apps without sharing latches, budgets, or
    # captured settings. The legacy non-namespaced captured-verifier fallback
    # keeps manual wiring without setup_admin_state working.
    progress_router = _build_progress_router(
        pg_pool=None,
        redis_client=None,
        effective_schema=None,
        auth_dependency=auth_dependency,
        authorize_job=None,
        sse_heartbeat_interval=timedelta(seconds=15),
        resolve_pg_pool=get_pg_pool,
        pool_readiness=_is_admin_pool_ready,
        resolve_schema=get_schema,
        resolve_redis_client=get_redis_client,
        include_in_schema=include_in_schema,
        # The progress routes share the admin mount, so they share its error
        # boundary and add the admin framing policy: a host handler for a more
        # specific exception class must not answer an admin progress request
        # before the admin's surface, and every response stays unframeable.
        route_class=_FramingHeadersRoute,
        resolve_acquire_timeout=_admin_progress_acquire_timeout,
        resolve_session_verifier=_admin_progress_session_verifier(captured_session_verifier),
        resolve_sse_budget=_admin_progress_sse_budget,
        mark_degraded_mode_logged=_mark_admin_progress_degraded_mode_logged,
        mark_not_reinvocable_logged=_mark_admin_progress_not_reinvocable_logged,
        frame_http_exception=_frame_admin_progress_http_exception,
    )
    router.include_router(
        progress_router,
        prefix="/jobs",
        include_in_schema=include_in_schema,
    )
    return router


def _bind_admin_bundle(
    *,
    router: AdminRouter,
    auth_dependency: Callable[..., Any] | None,
    workflows_enabled: bool,
    base_path: str,
    settings: TaskQSettings,
    pg_pool: asyncpg.Pool | None,
    schema: str | None,
    redis_client: Any | None,
    backend: Backend | None,
    rate_limit_registry: RateLimitRegistry | None,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None,
    session_verifier: Callable[[Request], Awaitable[bool]] | None,
    workflow_app: Any,
    login_url: str | None,
    login_next_param: str | None,
    home_url: str | None,
    client: "TaskQ | None",
    stream_pool: asyncpg.Pool | None,
    clock_offset: _DbClockOffset,
    health_cache: _RedisHealthCache,
    fleet_snapshot_memo: FleetSnapshotMemo,
    where: str,
) -> AdminBundle:
    """Validate the bind-time inputs and allocate one app's isolated bundle.

    Shared by ``create_router`` and ``AdminBlueprint.bind`` so the 14 bind-time
    parameters enforce the same schema, client, backend, redirect, stream-pool,
    workflow, and fail-closed auth contracts on both paths.
    """
    if not workflows_enabled and workflow_app is not None:
        raise ValueError(
            "enable_workflows=False (or TASKQ_ADMIN_UI_WORKFLOWS_ENABLED=false) "
            "removes the workflow admin surface, but workflow_app was supplied: "
            "an app whose pages and action routes are never registered can never "
            "be reached. Pass workflow_app only when the workflow surface is enabled."
        )
    resolved_schema = _resolve_wiring_schema(schema, client, settings.schema_name)
    _reject_client_resource_conflicts(
        client=client,
        backend=backend,
        redis_client=redis_client,
        where=where,
    )
    _reject_backend_schema_mismatch(backend, resolved_schema, where=where)
    # Refused here, before a request exists: a value that is not a safe
    # same-origin path is the host's configuration bug, and the error handlers
    # would otherwise turn it into an open redirect aimed at the host's own
    # users. The handlers re-validate for their own fail-closed boundary.
    AuthRedirects.validated(
        login_url=login_url,
        login_next_param=login_next_param,
        home_url=home_url,
        base_path=base_path,
    )
    normalized_stream_pool = stream_pool
    if (
        normalized_stream_pool is not None
        and pg_pool is not None
        and normalized_stream_pool is pg_pool
    ):
        # A "dedicated" pool that is the primary pool is shared mode under
        # another name: normalize so the LISTEN budget (and every consumer's
        # dedicated flag) reads one normalized value.
        normalized_stream_pool = None
    _enforce_admin_auth_gate(settings, auth_dependency)
    from taskq.web.progress import (  # pyright: ignore[reportPrivateUsage]  # Why: the admin mount wires the shared progress router's fail-closed auth gate.
        _enforce_progress_auth_gate,  # pyright: ignore[reportPrivateUsage]
    )

    _enforce_progress_auth_gate(settings, auth_dependency)
    _warn_missing_session_verifier(auth_dependency, session_verifier)
    env = _build_templates(
        settings=settings,
        base_path=base_path,
        workflows_enabled=workflows_enabled,
        clock_offset=clock_offset,
    )
    bundle = AdminBundle(
        router=router,
        templates=env,
        pg_pool=pg_pool,
        schema=resolved_schema,
        redis_client=redis_client,
        settings=settings,
        base_path=base_path,
        index_route_name=router.index_route_name,
        db_clock_offset=clock_offset,
        redis_health_cache=health_cache,
        fleet_snapshot_memo=fleet_snapshot_memo,
        backend=backend,
        rate_limit_registry=rate_limit_registry,
        actor_fire_policies=actor_fire_policies,
        session_verifier=session_verifier,
        workflows_enabled=workflows_enabled,
        workflow_app=workflow_app,
        client=client,
        stream_pool=normalized_stream_pool,
        auth_required=auth_dependency is not None,
        login_url=login_url,
        login_next_param=login_next_param,
        home_url=home_url,
    )
    # An eager backend can disclose here without touching a client's live
    # resources. Deferred and client backends disclose at readiness instead.
    _warn_if_actor_fire_policies_unwired(bundle, backend_configured=backend is not None)
    return bundle


@dataclass(frozen=True)
class AdminBlueprint:
    """A compiled admin route table that binds isolated per-app state.

    Build one with :func:`compile_admin_router` from the seven compile-time
    parameters, then call :meth:`bind` once per app to allocate that app's
    settings, templates, caches, and auth bindings from the fourteen bind-time
    parameters. Every bind returns a fresh :class:`AdminBundle` whose ``router``
    is this blueprint's one frozen :class:`AdminRouter`, so any number of apps
    in one process can share the compiled route table while keeping their
    per-app state isolated on ``app.state``.

    The router is private: a caller cannot obtain a mountable router without
    passing through :meth:`bind`, which enforces the fail-closed admin and
    progress auth gates and validates every runtime input. The router is
    frozen, so an accidental ``@bundle.router.get(...)`` cannot add routes
    shared across apps; register host routes on a separate ``APIRouter``, or
    use :func:`create_router` for an app-local mutable router.

    ``auth_required`` reports whether the blueprint carries an
    ``auth_dependency``. ``workflows_enabled``, ``base_path``,
    ``index_route_name``, ``include_in_schema``, ``redirect_bare_prefix``, and
    ``extra_form_fields`` expose the structural choices the route table fixed
    at compile time.
    """

    _router: AdminRouter = field(repr=False, compare=False)
    _auth_dependency: Callable[..., Any] | None = field(repr=False, compare=False)
    base_path: str
    workflows_enabled: bool
    index_route_name: str
    include_in_schema: bool
    redirect_bare_prefix: bool
    extra_form_fields: frozenset[str]

    @property
    def auth_required(self) -> bool:
        """Whether this blueprint's route table requires authentication."""
        return self._auth_dependency is not None

    def bind(
        self,
        pg_pool: asyncpg.Pool | None = None,
        *,
        schema: str | None = None,
        redis_client: Any | None = None,
        backend: Backend | None = None,
        rate_limit_registry: RateLimitRegistry | None = None,
        actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None,
        session_verifier: Callable[[Request], Awaitable[bool]] | None = None,
        workflow_app: Any = None,
        login_url: str | None = None,
        login_next_param: str | None = "next",
        home_url: str | None = None,
        client: "TaskQ | None" = None,
        stream_pool: asyncpg.Pool | None = None,
        settings: TaskQSettings | Mapping[str, str | None] | None = None,
    ) -> AdminBundle:
        """Allocate one app's isolated bundle from this shared route table.

        Accepts the same fourteen runtime parameters as :func:`create_router`
        and enforces the same validations, fail-closed admin and progress auth
        gates, session verifier derivation and warnings, and workflow surface
        refusal. Each call allocates fresh templates, clock offset, Redis health
        cache, fleet snapshot memo, and bundle warning latches; the blueprint
        itself never mutates and needs no mount or setup here.
        """
        resolved_settings = _resolve_bind_settings(settings, schema=schema, client=client)
        resolved_verifier = _resolve_session_verifier(self._auth_dependency, session_verifier)
        clock_offset, health_cache, fleet_snapshot_memo = _allocate_admin_caches()
        return _bind_admin_bundle(
            router=self._router,
            auth_dependency=self._auth_dependency,
            workflows_enabled=self.workflows_enabled,
            base_path=self.base_path,
            settings=resolved_settings,
            pg_pool=pg_pool,
            schema=schema,
            redis_client=redis_client,
            backend=backend,
            rate_limit_registry=rate_limit_registry,
            actor_fire_policies=actor_fire_policies,
            session_verifier=resolved_verifier,
            workflow_app=workflow_app,
            login_url=login_url,
            login_next_param=login_next_param,
            home_url=home_url,
            client=client,
            stream_pool=stream_pool,
            clock_offset=clock_offset,
            health_cache=health_cache,
            fleet_snapshot_memo=fleet_snapshot_memo,
            where="AdminBlueprint.bind",
        )


def compile_admin_router(
    *,
    enable_workflows: bool,
    auth_dependency: Callable[..., Any] | None = None,
    dependencies: Sequence[params.Depends] | None = None,
    extra_form_fields: Iterable[str] | None = None,
    base_path: str = "",
    include_in_schema: bool = False,
    redirect_bare_prefix: bool = False,
) -> AdminBlueprint:
    """Compile the admin route table once from its structural parameters.

    The seven keyword-only parameters are the structural choices that decide
    which routes exist and how they are shaped: ``enable_workflows`` is
    required because compilation never reads settings or the environment, so
    the workflow surface must be stated explicitly. ``auth_dependency``,
    ``dependencies``, ``extra_form_fields``, ``base_path``,
    ``include_in_schema``, and ``redirect_bare_prefix`` match the parameters of
    the same name on :func:`create_router`.

    Compilation reads no :class:`~taskq.settings.TaskQSettings` and no
    environment variable, emits no startup warning, and does not run the admin
    or progress auth gates. The returned :class:`AdminBlueprint` is frozen and
    lets any number of apps call :meth:`AdminBlueprint.bind` to allocate their
    own isolated state cheaply.

    ``dependencies`` entries must be ``fastapi.Depends(...)`` or
    ``fastapi.Security(...)``; ``extra_form_fields`` names are validated with
    the same field-name contract as ``create_router``; and
    ``redirect_bare_prefix=True`` with a non-empty ``base_path`` validates the
    prefix as a safe relative same-origin path.
    """
    host_dependencies = _validated_post_auth_dependencies(dependencies)
    resolved_extra_form_fields = _validated_extra_form_fields(extra_form_fields)
    router = _compile_router_surface(
        auth_dependency=auth_dependency,
        host_dependencies=host_dependencies,
        extra_form_fields=resolved_extra_form_fields,
        base_path=base_path,
        workflows_enabled=enable_workflows,
        include_in_schema=include_in_schema,
        redirect_bare_prefix=redirect_bare_prefix,
        fallback_clock_offset=None,
        fallback_health_cache=None,
        fallback_fleet_snapshot_memo=None,
        captured_session_verifier=None,
    )
    router._freeze()  # pyright: ignore[reportPrivateUsage]  # Why: this module owns the freeze guard compiled blueprints carry.
    return AdminBlueprint(
        _router=router,
        _auth_dependency=auth_dependency,
        base_path=base_path,
        workflows_enabled=enable_workflows,
        index_route_name=router.index_route_name,
        include_in_schema=include_in_schema,
        redirect_bare_prefix=redirect_bare_prefix,
        extra_form_fields=resolved_extra_form_fields,
    )


def create_router(
    pg_pool: asyncpg.Pool | None = None,
    *,
    schema: str | None = None,
    redis_client: Any
    | None = None,  # Why: redis is an optional dependency (taskq[redis]); only runtime use is `is not None` boolean check, erasure boundary documented per erasure-boundary policy
    auth_dependency: Callable[..., Any] | None = None,
    dependencies: Sequence[params.Depends] | None = None,
    extra_form_fields: Iterable[str] | None = None,
    base_path: str = "",
    backend: Backend | None = None,
    rate_limit_registry: RateLimitRegistry | None = None,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None,
    session_verifier: Callable[[Request], Awaitable[bool]] | None = None,
    enable_workflows: bool | None = None,
    workflow_app: Any = None,
    include_in_schema: bool = False,
    redirect_bare_prefix: bool = False,
    login_url: str | None = None,
    login_next_param: str | None = "next",
    home_url: str | None = None,
    client: "TaskQ | None" = None,
    stream_pool: asyncpg.Pool | None = None,
    settings: TaskQSettings | Mapping[str, str | None] | None = None,
) -> AdminBundle:
    """Create the admin UI FastAPI router.

    Route handlers access shared resources (pool, schema, redis, settings,
    templates) via ``Depends(get_pg_pool)`` etc., which read from
    ``request.app.state``.  Call ``setup_admin_state(app, bundle)`` in your
    lifespan to populate those keys, then mount ``bundle.router`` at your
    chosen prefix via ``app.include_router``.

    A host that builds several admin apps in one process can compile the route
    table once with :func:`compile_admin_router` and call
    :meth:`AdminBlueprint.bind` once per app instead of calling this factory
    for each app.

    ``pg_pool`` may be omitted: a host whose pool only exists inside its
    lifespan, or that would rather serve from a :class:`TaskQ` client, builds
    the router before anything is open and binds the live resources in
    ``setup_admin_state``. The router reads them per request, so nothing is
    captured here. Alongside ``client`` it is the admin primary pool override:
    backend-mediated mutations other than operator snooze (job cancel/retry,
    bulk cancel, schedule run-now, dead-letter redrive/discard) run through the
    client's pool, while admin reads, pool-mediated mutations, audit rows,
    cancel-event folds, and the shared SAML replay store run through the
    read-write override. Snooze runs its one caller-supplied-connection
    transaction on the override so the job row, event, and audit commit
    together. The client keeps owning the schema, the lifecycle, and the
    rotating Redis handle. The override must be read-write on the schema the
    admin serves, and TaskQ never closes it.

    ``client`` wires the admin UI to ``TaskQ``: its schema is inherited (pass
    ``schema`` only to confirm it), and its live backend and Redis client serve
    every route, following ``reload_credentials()`` with no re-wiring. Its pool
    serves admin reads unless a distinct ``pg_pool`` override is given.
    Constructing with a client touches ``client.schema`` only, so
    this may be called before ``TaskQ.open()``; the client must be open by
    ``setup_admin_state``. Combining ``client`` with ``backend`` or
    ``redis_client`` raises ``ValueError``: those are resources it owns.

    ``stream_pool`` dedicates a separate pool to the long-lived LISTEN
    connections behind the admin SSE feeds and the workflow progress stream,
    so they cannot consume the primary pool's capacity. A dedicated pool may
    use its whole ``max_size`` for LISTEN streams; the shared primary pool
    keeps half of its ``max_size`` for page renders. It may be combined with
    ``client``, and TaskQ never closes it; it belongs to the host. Passing
    the primary pool itself (``stream_pool is pg_pool``) normalizes to shared
    mode. Naming the client's own pool while a distinct ``pg_pool`` override
    serves the pages is refused by ``setup_admin_state``: the client's
    rotation would strand the override and LISTEN would consume the client
    pool's whole dedicated budget.

    ``base_path`` is the browser-visible prefix the admin is served under
    (``"/admin"``). It is injected as a Jinja2 global so templates can build
    prefix-safe URLs with ``{{ base_path }}/queues`` etc., and it is the prefix
    a reverse proxy exposes, which is not always the prefix the router is
    mounted at inside this app. Two topologies are supported:

    - ``app.include_router(bundle.router, prefix=base_path)`` embeds the
      router in the host app; pass the same ``base_path``.
    - a dedicated sub-application, ``sub_app.include_router(bundle.router)``
      then ``parent.mount(base_path, sub_app)``. Call
      ``setup_admin_state(sub_app, bundle)``: the admin routes resolve their
      resources from the app they are served by, and a mounted app's lifespan
      does not run, so the host's lifespan performs the setup. ``base_path``
      stays the browser-visible prefix.

    Either way a reverse proxy may expose the mount under one more prefix; the
    request's ASGI ``root_path`` carries that, and the admin derives the
    router's app-internal mount prefix from its own route table rather than
    assuming ``base_path``.

    ``settings`` is where this router's configuration comes from: a loaded
    :class:`~taskq.settings.TaskQSettings` (used as given, with no
    ``os.environ`` or dotfile reads, so an embedded host decides what the
    admin enforces), a mapping of settings field names to raw values (resolved
    through ``load_with_overrides``, so unknown field names raise
    ``ValueError`` and a field the mapping does not name keeps its ambient
    value), or ``None`` (default) for the ``.env`` cascade and process
    environment. The resolved instance is published on ``AdminBundle.settings``
    and ``app.state.taskq_settings``, drives the fail-closed auth gate, the
    template's polling interval, the CSRF cookie and framing policy, and is
    propagated to the nested progress router this one mounts. The schema
    resolves as ``schema=`` (or the ``client``'s when one is wired) and
    otherwise this instance's ``schema_name``.

    Every call returns a bundle that owns its own DB clock offset and Redis
    health cache, so two admin apps served from one process never render
    each other's measured skew or each other's Redis verdict.

    ``rate_limit_registry`` is an optional owned :class:`RateLimitRegistry`
    the admin pages read configured primitives from (e.g. the API-process
    instance in a multi-process deployment).  Default ``None`` resolves to
    the module singleton, same-process behavior is unchanged.

    ``actor_fire_policies`` is an optional mapping from actor name to the
    fire policy that actor's ``@actor(...)`` declaration carries, the same
    mapping the worker bootstrap hands the cron tick (build it with
    :func:`~taskq.project_actor_fire_policy`). The run-now fire path
    projects every one of its fields: the stored ``actor_config`` row stays
    authoritative for the queue, attempts, retry kind and curve, the stored
    ``max_pending`` cap and ``result_ttl``. Stored ``default_priority`` and
    ``actor_tags`` are likewise authoritative when non-NULL; the policy
    supplies what only the declaration knows -- ``singleton``, the
    ``max_pending`` fallback, priority and tags while those columns are NULL,
    ``start_to_close`` and the indefinite retry budget's schedule-to-close
    interval. ``None`` keeps the residual: a registry-less host cannot know
    those code-declared values, and its
    run-now fires use the stored row alone rather than inventing defaults
    (a backend-enabled router announces exactly that with the
    ``admin-ui-no-actor-fire-policies`` startup warning; with admin actions
    enabled but no Backend, the mutation routes answer 503 instead).

    ``session_verifier`` is the optional async re-check long-lived SSE streams
    re-invoke  -- ``Callable[[Request], Awaitable[bool]]`` returning
    whether the session that opened the stream is still valid. When omitted,
    it is derived from the ``session_verifier`` attribute the taskq auth
    dependencies (``create_auth_dependency``, ``token_auth``) attach to the
    callable they return. A host supplying its own ``auth_dependency``
    without that attribute MUST pass ``session_verifier`` explicitly to keep
    the re-check; otherwise the admin SSE streams (``/sse/{topic}``, the
    nested per-job progress stream, the flow progress stream, and the workflow
    run stream) authenticate once at subscribe with no mid-stream re-check, and
    a one-per-router ``admin-sse-no-session-verifier`` warning fires at startup.

    ``dependencies`` are the host's own FastAPI dependencies for every dynamic
    admin route - HTML, JSON, and SSE, plus the nested per-job progress
    routes - run strictly after authentication (so ``request.state.principal``
    and ``_taskq_auth_passed`` are already set; a tenant or role check reads
    the principal via :func:`get_principal`) and before the admin cache
    dependencies, in the order given. ``/static/*`` and the opt-in
    bare-prefix redirect run none of them: a failed check never takes down
    the stylesheet an error page needs, and canonicalizing a bare prefix
    never runs host guards. Every
    entry must be ``fastapi.Depends(...)`` or ``fastapi.Security(...)``;
    anything else raises ``TypeError`` here, before a router exists. For a
    lazy-binding host, a failure one of these dependencies raises on the very
    first request - before ``setup_admin_state(app, bundle)`` has ever run -
    is handled by the host's own FastAPI exception handling, because
    ``app.state.taskq_exception_handlers`` is not installed until that call.

    ``extra_form_fields`` names additional ``POST`` form fields the host submits
    to the three admin routes whose allowlists are strict
    (``/jobs/bulk-cancel``, ``/dead-letters/redrive``, and
    ``/dead-letters/discard``, which refuse any field they do not declare;
    ``GET`` list and review routes still reject unknown query parameters). Name
    a host session-bound CSRF hidden field or a middleware-added marker here and
    those submissions are accepted; the operations read only their own declared
    fields, so a configured host-only field's value is ignored (never parsed
    into a target, rendered back, logged, or written to ``admin_audit``), while
    its configured name still appears in the ``accepted:`` list of unknown-field
    ``400`` responses so submission typos remain clear. TaskQ's own
    ``csrf_token`` check runs unchanged: naming it (or any other declared field)
    in this set preserves that field's normal parse, target, bound, render, and
    audit semantics, and a configured name does not stand in for the token.
    Prefer a host-namespaced name so a future TaskQ release adding an operation
    field cannot collide with it. The admin renders its own hidden fields (the
    CSRF token among them) and offers no template override, so the host's field
    arrives from the host's own page script or from an ASGI middleware, and a
    middleware that reads the form body is responsible for replaying it
    downstream. Pass any iterable of names: the router snapshots it into a
    ``frozenset`` here, so a generator works and mutating the container or
    reassigning ``bundle.router.extra_form_fields`` afterwards has no effect
    because routes fix their allowlists at registration time. A bare string, a
    non-string entry, or a name that is outside the accepted field-name contract
    (empty, or carrying whitespace or a control character) raises
    ``TypeError``/``ValueError`` here, before a router exists.

    ``enable_workflows`` is the workflow surface switch. ``None`` (the
    default) follows the resolved settings' ``admin_ui_workflows_enabled``
    (``TASKQ_ADMIN_UI_WORKFLOWS_ENABLED``, default ``True``); an explicit
    boolean wins over the settings in both directions. When it resolves
    ``False`` the router serves no workflow surface at all: the Workflows tab
    and the ``/workflows*`` pages, ``/api/runs/*``, the flow progress stream
    (``/api/flow/{flow_id}/progress/stream``), and the ``/sse/holds`` feed all
    answer ``404``. The unmounted paths refuse directly; the registered holds
    route runs its normal auth dependencies and then refuses before taking any
    SSE or LISTEN permit, while the pages that name a workflow run render its
    id without a link. The
    per-job progress routes (``/jobs/api/job/{job_id}/progress/stream`` and
    ``/jobs/api/job/{job_id}/state``) are not workflow surface and stay
    registered, as do the workflow-row safety guards: a workflow-owned row
    still refuses the generic cancel, retry, and redrive verbs. Passing
    ``workflow_app`` together with a resolved ``False`` raises ``ValueError``
    here, because the app whose surface is switched off could never be
    reached. Route registration is fixed at construction, so a rebuilt bundle
    with a different resolved value is refused by ``setup_admin_state`` while
    the previous router remains mounted; use a fresh host application for the
    rebuilt router instead of mixing old routes with new templates.

    ``include_in_schema`` (default ``False``) controls whether this router's
    routes appear in the host app's OpenAPI schema. It covers the admin
    routes and the nested progress routes this router mounts; the SSO
    routes are governed by the same parameter on ``create_oidc_auth()`` /
    ``create_saml_auth()``. Streaming endpoints make poor codegen targets
    (the SSE wire shape is not expressible as a JSON schema, and the GET/HEAD
    route pairs emit duplicate-operation warnings in some tooling), so the
    default keeps the schema clean; pass ``True`` only when an API explorer
    needs to discover the routes. The standalone ``taskq ui serve`` passes no
    override, so its admin and SSO routes stay out of the schema.

    ``redirect_bare_prefix`` (default ``False``) registers a GET route on
    the empty sub-path so a request for the bare mount prefix itself
    (``/admin`` with no trailing slash, which Starlette would otherwise
    404 because the router's own root route only serves ``/admin/``)
    answers a 307 redirect to ``{base_path}/`` that preserves the query
    string. Requires ``base_path`` to be set, and the prefix is validated
    (same-origin relative path) before any redirect is built from it.

    The redirect is registered ahead of the router's dynamic dependencies, so
    canonicalizing a URL never authenticates, runs a host post-auth guard, or
    checks out a database connection; it carries the admin's framing policy
    and can still answer with the admin's own refusal surface. A query string
    is refused with a 400 when it carries a raw CR/LF, a percent-encoded CR/LF
    (``%0d``/``%0a``), or bytes that are not UTF-8.

    ``login_url`` and ``home_url`` are the host's own same-origin routes a
    refused caller is handed to: an unauthenticated browser navigation is
    redirected to ``login_url`` (with the caller's page appended under
    ``login_next_param``, ``None`` to append nothing), and a pre-auth ``403``
    offers ``home_url`` as its escape hatch. Both are validated at
    construction: anything but a single-slash same-origin path raises
    ``ValueError``, as does a ``login_url`` naming the mount root itself (a
    guaranteed redirect loop) or one whose query already carries
    ``login_next_param``. Without them the mount renders its own refusal page;
    they only matter to a mount that authenticates (``auth_dependency``).
    """
    resolved_settings = _resolve_bind_settings(settings, schema=schema, client=client)
    # One resolved answer for the whole surface. An explicit ``enable_workflows``
    # wins over the settings field, so an embedded host can switch the workflow
    # UI off without touching the environment cascade; every consumer below
    # reads this value, never the raw setting, so an override cannot leave the
    # routes enabled while the pages render as disabled.
    workflows_enabled = (
        resolved_settings.admin_ui_workflows_enabled
        if enable_workflows is None
        else enable_workflows
    )
    # Refused here, before a request exists: a non-Depends entry is the host's
    # configuration bug, and at routing time it would surface as a confusing
    # dependency-resolution error instead of this constructor failure.
    host_dependencies = _validated_post_auth_dependencies(dependencies)
    # Refused here for the same reason: a bare string would iterate into
    # single-character names, and an invalid declaration would silently widen
    # the strict allowlists.
    resolved_extra_form_fields = _validated_extra_form_fields(extra_form_fields)
    resolved_session_verifier = _resolve_session_verifier(auth_dependency, session_verifier)
    clock_offset, health_cache, fleet_snapshot_memo = _allocate_admin_caches()
    router = _compile_router_surface(
        auth_dependency=auth_dependency,
        host_dependencies=host_dependencies,
        extra_form_fields=resolved_extra_form_fields,
        base_path=base_path,
        workflows_enabled=workflows_enabled,
        include_in_schema=include_in_schema,
        redirect_bare_prefix=redirect_bare_prefix,
        fallback_clock_offset=clock_offset,
        fallback_health_cache=health_cache,
        fallback_fleet_snapshot_memo=fleet_snapshot_memo,
        captured_session_verifier=resolved_session_verifier,
    )
    return _bind_admin_bundle(
        router=router,
        auth_dependency=auth_dependency,
        workflows_enabled=workflows_enabled,
        base_path=base_path,
        settings=resolved_settings,
        pg_pool=pg_pool,
        schema=schema,
        redis_client=redis_client,
        backend=backend,
        rate_limit_registry=rate_limit_registry,
        actor_fire_policies=actor_fire_policies,
        session_verifier=resolved_session_verifier,
        workflow_app=workflow_app,
        login_url=login_url,
        login_next_param=login_next_param,
        home_url=home_url,
        client=client,
        stream_pool=stream_pool,
        clock_offset=clock_offset,
        health_cache=health_cache,
        fleet_snapshot_memo=fleet_snapshot_memo,
        where="create_router",
    )


def _discover_and_register(
    router: AdminRouter,
) -> None:
    """Iterate sibling submodules and call their ``register()`` if present.

    Pages add a ``register()`` function to their own submodule, they
    never edit this file.  This follows the "decompose by composition, not
    accumulation" principle.
    """
    import taskq.web.admin as pkg

    for module_info in pkgutil.iter_modules(pkg.__path__):
        if module_info.name.startswith("_"):
            continue
        mod = importlib.import_module(f"taskq.web.admin.{module_info.name}")
        register_fn: Any = getattr(mod, "register", None)
        if callable(register_fn):
            register_fn(router)

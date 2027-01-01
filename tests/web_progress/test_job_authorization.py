"""Behavioral tests for per-job authorization on ``taskq.web.progress``."""

import asyncio
import functools
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

import structlog.testing
from fastapi import FastAPI, HTTPException, Request
from starlette.exceptions import HTTPException as StarletteHTTPException

import taskq.obs._structlog as obs_structlog
import taskq.web.progress as progress_mod
from taskq._ids import new_uuid
from taskq.constants import progress_channel
from taskq.progress._events import ProgressEvent
from taskq.web._sse_limit import SlotLease
from taskq.web.progress import (
    JobAuthorizer,
    _authorize_job_request,  # pyright: ignore[reportPrivateUsage]  # Why: direct unit test of request-entry cancellation propagation.
    _event_generator,  # pyright: ignore[reportPrivateUsage]  # Why: generator-level tests exercise the real production streaming loop with an injected clock.
    create_router,
)
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests.web_progress.conftest import asgi_client

pytestmark = [pytest.mark.fastapi]

_TEST_SCHEMA = "taskq"
_EXC_SCRUB_PROCESSORS = [
    obs_structlog._scrub_exception_fields,  # pyright: ignore[reportPrivateUsage]  # Why: exercises TaskQ's production exception-scrubbing processor chain in log-capture assertions.
    obs_structlog._render_exc_info_safe,  # pyright: ignore[reportPrivateUsage]  # Why: exercises TaskQ's production exc_info renderer in log-capture assertions.
]


# ── Deterministic test doubles ───────────────────────────────────────────


class _ManualClock:
    """Controllable monotonic clock for deterministic cadence tests."""

    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


class _NullTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


class _RecordingConn:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row

    def transaction(self, *, readonly: bool = False) -> _NullTransaction:
        return _NullTransaction()

    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        _ = (query, args)
        return self._row


class _RecordingAcquire:
    def __init__(self, pool: "_RecordingPool") -> None:
        self._pool = pool

    async def __aenter__(self) -> _RecordingConn:
        self._pool.acquire_calls += 1
        if self._pool.on_acquire is not None:
            self._pool.on_acquire()
        return _RecordingConn(self._pool.row)

    async def __aexit__(self, *args: object) -> None:
        _ = args


class _RecordingPool:
    def __init__(
        self,
        row: dict[str, Any] | None = None,
        *,
        on_acquire: Callable[[], None] | None = None,
    ) -> None:
        self.row = row
        self.acquire_calls = 0
        self.on_acquire = on_acquire

    def acquire(self, *, timeout: float | None = None) -> _RecordingAcquire:
        _ = timeout
        return _RecordingAcquire(self)

    def get_size(self) -> int:
        return 1

    def get_idle_size(self) -> int:
        return 1


class _ScriptedPubSub:
    """Deterministic PubSub double executing scripted steps with zero sleeps."""

    def __init__(
        self,
        steps: list[Callable[[], dict[str, Any] | None] | dict[str, Any] | None],
        *,
        on_subscribe: Callable[[], None] | None = None,
    ) -> None:
        self._steps = list(steps)
        self._index = 0
        self._on_subscribe = on_subscribe
        self.subscribed_channels: list[str] = []
        self.unsubscribed = False
        self.closed = False

    async def subscribe(self, channel: str) -> None:
        self.subscribed_channels.append(channel)
        if self._on_subscribe is not None:
            self._on_subscribe()

    async def get_message(
        self,
        *,
        ignore_subscribe_messages: bool = True,
        timeout: float = 0,  # noqa: ASYNC109  # Why: mirrors redis-py PubSub.get_message signature.
    ) -> dict[str, Any] | None:
        _ = (ignore_subscribe_messages, timeout)
        if self._index < len(self._steps):
            step = self._steps[self._index]
            self._index += 1
            return step() if callable(step) else step
        raise AssertionError("scripted pubsub exhausted without closing stream")

    async def unsubscribe(self, channel: str) -> None:
        _ = channel
        self.unsubscribed = True

    async def aclose(self) -> None:
        self.closed = True


class _RecordingRedis:
    def __init__(self, pubsub: _ScriptedPubSub) -> None:
        self._pubsub = pubsub
        self.pubsub_calls = 0

    def pubsub(self) -> _ScriptedPubSub:
        self.pubsub_calls += 1
        return self._pubsub


def _pg_row(
    *,
    status: str = "running",
    progress_seq: int = 5,
    progress_state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "progress_seq": progress_seq,
        "progress_state": progress_state or {"step": 1},
    }


def _redis_event_message(job_id: UUID, *, seq: int, terminal: bool = False) -> dict[str, Any]:
    event = ProgressEvent(
        v=1,
        kind="state_change" if terminal else "progress",
        job_id=job_id,
        actor="worker_actor",
        ts=datetime(2026, 1, 1, tzinfo=UTC),
        seq=seq,
        status="succeeded" if terminal else "running",
        step=seq,
        terminal=terminal,
    )
    return {
        "type": "message",
        "channel": progress_channel(_TEST_SCHEMA, job_id).encode(),
        "data": event.model_dump_json(exclude_none=True).encode(),
    }


def _make_app(
    *,
    pool: _RecordingPool,
    redis_client: _RecordingRedis | None,
    authorize_job: JobAuthorizer | None,
    auth_dependency: Callable[..., Any] | None = None,
    heartbeat: timedelta = timedelta(seconds=15),
    max_sse_connections: int | None = None,
) -> FastAPI:
    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client,
        schema=_TEST_SCHEMA,
        auth_dependency=auth_dependency,
        authorize_job=authorize_job,
        sse_heartbeat_interval=heartbeat,
        max_sse_connections=max_sse_connections,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    return app


def _asgi_stream_scope(
    job_id: UUID, *, headers: list[tuple[bytes, bytes]] | None = None
) -> dict[str, Any]:
    path = f"/jobs/api/job/{job_id}/progress/stream"
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(b"host", b"test"), *(headers or [])],
        "client": ("testclient", 1234),
        "server": ("testserver", 80),
    }


# ── Public API exports & startup auth gate independence ──────────────────


def test_progress_module_exports_job_authorizer_and_create_router() -> None:
    """``taskq.web.progress`` publicly exports ``JobAuthorizer`` and ``create_router``."""
    for name in ("JobAuthorizer", "create_router"):
        assert name in progress_mod.__all__
        assert getattr(progress_mod, name) is not None
    assert callable(progress_mod.create_router)


def test_authorize_job_does_not_bypass_auth_dependency_startup_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Passing ``authorize_job`` without ``auth_dependency`` outside dev still fails closed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")

    async def _allow(request: Request, job_id: UUID) -> bool:
        _ = (request, job_id)
        return True

    with pytest.raises(RuntimeError, match="auth_dependency"):
        create_router(
            _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            None,
            auth_dependency=None,
            authorize_job=_allow,
        )


def _sync_authorizer(request: Request, job_id: UUID) -> bool:
    _ = (request, job_id)
    return True


def _sync_authorizer_with_tenant(tenant_id: str, request: Request, job_id: UUID) -> bool:
    _ = (tenant_id, request, job_id)
    return True


class _SyncCallableAuthorizer:
    def __call__(self, request: Request, job_id: UUID) -> bool:
        _ = (request, job_id)
        return True


class _AsyncCallableAuthorizer:
    def __init__(self, *, wait_event: asyncio.Event | None = None) -> None:
        self._wait_event = wait_event

    async def __call__(self, request: Request, job_id: UUID) -> bool:
        _ = (request, job_id)
        if self._wait_event is not None:
            await self._wait_event.wait()
        return True


class _AsyncMethodAuthorizer:
    def __init__(self, *, wait_event: asyncio.Event | None = None) -> None:
        self._wait_event = wait_event

    async def check(self, request: Request, job_id: UUID) -> bool:
        _ = (request, job_id)
        if self._wait_event is not None:
            await self._wait_event.wait()
        return True


@pytest.mark.parametrize(
    "invalid_authorizer",
    [
        _sync_authorizer,
        functools.partial(_sync_authorizer_with_tenant, "tenant-a"),
        _SyncCallableAuthorizer(),
        _AsyncCallableAuthorizer,
        "not-a-callable",
        42,
    ],
    ids=[
        "sync_function",
        "partial_sync_function",
        "sync_callable_instance",
        "uninstantiated_async_callable_class",
        "string",
        "int",
    ],
)
def test_create_router_rejects_sync_and_non_callable_authorize_job(
    invalid_authorizer: object,
) -> None:
    """``create_router`` rejects non-callables and synchronous callables with ``TypeError``."""
    with pytest.raises(TypeError, match=r"authorize_job.*async def"):
        create_router(
            _RecordingPool(_pg_row()),  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
            None,
            authorize_job=invalid_authorizer,  # pyright: ignore[reportArgumentType]  # Why: intentionally passing invalid authorizers to verify construction-time validation.
        )


@pytest.mark.parametrize(
    "form",
    [
        "async_function",
        "partial_async_function",
        "async_callable_instance",
        "partial_async_callable_instance",
        "bound_async_method",
    ],
)
async def test_create_router_accepts_async_callable_forms_and_enforces_timeout(
    monkeypatch: pytest.MonkeyPatch,
    form: str,
) -> None:
    """Valid async callable forms succeed on authorized requests and respect the timeout bound."""
    monkeypatch.setattr(progress_mod, "_JOB_AUTHORIZATION_TIMEOUT_SECS", 0.02)

    async def _async_fn(
        request: Request, job_id: UUID, *, wait_event: asyncio.Event | None = None
    ) -> bool:
        _ = (request, job_id)
        if wait_event is not None:
            await wait_event.wait()
        return True

    async def _async_partial_target(
        tenant_id: str,
        request: Request,
        job_id: UUID,
        *,
        wait_event: asyncio.Event | None = None,
    ) -> bool:
        _ = (tenant_id, request, job_id)
        if wait_event is not None:
            await wait_event.wait()
        return True

    class _AsyncPartialCallable:
        async def __call__(
            self,
            tenant_id: str,
            request: Request,
            job_id: UUID,
            *,
            wait_event: asyncio.Event | None = None,
        ) -> bool:
            _ = (tenant_id, request, job_id)
            if wait_event is not None:
                await wait_event.wait()
            return True

    def _build(wait_event: asyncio.Event | None) -> JobAuthorizer:
        if form == "async_function":

            async def _fn(request: Request, job_id: UUID) -> bool:
                return await _async_fn(request, job_id, wait_event=wait_event)

            return _fn
        if form == "partial_async_function":
            return functools.partial(_async_partial_target, "tenant-a", wait_event=wait_event)
        if form == "async_callable_instance":
            return _AsyncCallableAuthorizer(wait_event=wait_event)
        if form == "partial_async_callable_instance":
            return functools.partial(_AsyncPartialCallable(), "tenant-a", wait_event=wait_event)
        return _AsyncMethodAuthorizer(wait_event=wait_event).check

    job_id = new_uuid()
    pool = _RecordingPool(_pg_row(status="running", progress_seq=2))

    # Fast authorized invocation succeeds.
    ok_app = _make_app(pool=pool, redis_client=None, authorize_job=_build(None))
    async with asgi_client(ok_app) as client:
        ok_resp = await client.get(f"/jobs/api/job/{job_id}/state")
    assert ok_resp.status_code == 200
    assert ok_resp.json()["progress_seq"] == 2

    # Hanging invocation of the same async callable form trips TaskQ's timeout bound.
    never = asyncio.Event()
    hung_app = _make_app(pool=pool, redis_client=None, authorize_job=_build(never))
    async with asgi_client(hung_app) as client:
        timed_out_resp = await client.get(f"/jobs/api/job/{job_id}/state")
    assert timed_out_resp.status_code == 503
    assert timed_out_resp.headers.get("retry-after") == "2"
    assert timed_out_resp.json() == {"detail": "job authorization unavailable"}


@pytest.mark.parametrize(
    "endpoint_suffix",
    ["progress/stream", "state"],
    ids=["stream", "state"],
)
async def test_auth_dependency_request_state_flows_into_authorize_job(
    endpoint_suffix: str,
) -> None:
    """``auth_dependency`` populates ``request.state`` before ``authorize_job`` enforces ownership."""
    owned_job_id = new_uuid()
    foreign_job_id = new_uuid()
    job_owners = {owned_job_id: "tenant-alpha", foreign_job_id: "tenant-beta"}

    async def _require_tenant(request: Request) -> None:
        tenant_id = request.headers.get("x-tenant-id")
        if not tenant_id:
            raise HTTPException(status_code=401, detail="missing tenant credentials")
        request.state.tenant_id = tenant_id

    authorizer_calls: list[tuple[str, UUID]] = []

    async def _authorize_by_state(request: Request, target_job_id: UUID) -> bool:
        tenant_id = str(request.state.tenant_id)
        authorizer_calls.append((tenant_id, target_job_id))
        return job_owners.get(target_job_id) == tenant_id

    pool = _RecordingPool(_pg_row(status="succeeded", progress_seq=9))
    pubsub = _ScriptedPubSub([])
    redis = _RecordingRedis(pubsub)
    app = _make_app(
        pool=pool,
        redis_client=redis,
        auth_dependency=_require_tenant,
        authorize_job=_authorize_by_state,
    )

    async with asgi_client(app) as client:
        unauthenticated = await client.get(f"/jobs/api/job/{owned_job_id}/{endpoint_suffix}")
        assert unauthenticated.status_code == 401
        assert authorizer_calls == []
        assert pool.acquire_calls == 0

        forbidden = await client.get(
            f"/jobs/api/job/{foreign_job_id}/{endpoint_suffix}",
            headers={"X-Tenant-Id": "tenant-alpha"},
        )
        assert forbidden.status_code == 403
        assert forbidden.json() == {"detail": "job not authorized"}
        assert authorizer_calls == [("tenant-alpha", foreign_job_id)]
        assert pool.acquire_calls == 0

        async with settled_sse_shutdown_watcher():
            allowed = await client.get(
                f"/jobs/api/job/{owned_job_id}/{endpoint_suffix}",
                headers={"X-Tenant-Id": "tenant-alpha"},
            )
        assert allowed.status_code == 200
        assert authorizer_calls == [
            ("tenant-alpha", foreign_job_id),
            ("tenant-alpha", owned_job_id),
        ]
        assert pool.acquire_calls == 1


# ── Pre-resource ordering on progress_stream ─────────────────────────────


async def test_stream_denial_precedes_pg_redis_and_sse_slot_acquisition() -> None:
    """Denied stream requests never touch PG, never subscribe to Redis, and never consume SSE slots."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row(status="succeeded", progress_seq=3))
    pubsub = _ScriptedPubSub([])
    redis = _RecordingRedis(pubsub)

    allowed = False

    async def _authorizer(request: Request, target_job_id: UUID) -> bool:
        _ = request
        assert target_job_id == job_id
        return allowed

    app = _make_app(
        pool=pool,
        redis_client=redis,
        authorize_job=_authorizer,
        max_sse_connections=1,
    )

    async with asgi_client(app) as client:
        # Repeated denials well beyond max_sse_connections=1 must keep returning 403, never 429.
        for _ in range(5):
            resp = await client.get(f"/jobs/api/job/{job_id}/progress/stream")
            assert resp.status_code == 403
            assert resp.json() == {"detail": "job not authorized"}

        assert pool.acquire_calls == 0
        assert redis.pubsub_calls == 0
        assert pubsub.subscribed_channels == []

        # Once authorized, the single SSE slot is still completely free and serves the stream.
        allowed = True
        async with settled_sse_shutdown_watcher():
            ok_resp = await client.get(f"/jobs/api/job/{job_id}/progress/stream")
        assert ok_resp.status_code == 200
        assert "event: terminal" in ok_resp.text
        assert pool.acquire_calls == 1
        assert redis.pubsub_calls == 1


async def test_stream_denial_precedes_redis_none_503_and_invalid_cursor_400() -> None:
    """Unauthorized callers get 403 even when Redis is None or Last-Event-ID is invalid."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row())

    async def _deny(request: Request, target_job_id: UUID) -> bool:
        _ = (request, target_job_id)
        return False

    app = _make_app(pool=pool, redis_client=None, authorize_job=_deny)
    with structlog.testing.capture_logs() as logs:
        async with asgi_client(app) as client:
            resp_header = await client.get(
                f"/jobs/api/job/{job_id}/progress/stream",
                headers={"Last-Event-ID": "not-a-number"},
            )
            resp_query = await client.get(
                f"/jobs/api/job/{job_id}/progress/stream",
                params={"last_event_id": "-1"},
            )

    assert resp_header.status_code == 403
    assert resp_header.json() == {"detail": "job not authorized"}
    assert resp_query.status_code == 403
    assert resp_query.json() == {"detail": "job not authorized"}
    assert pool.acquire_calls == 0
    assert not any(entry.get("event") == "progress-stream-polling-degraded" for entry in logs)


# ── State endpoint gating ────────────────────────────────────────────────


async def test_state_denial_precedes_pg_checkout_and_conditional_304() -> None:
    """Denied state requests never check out PG and never return 304 for matching If-None-Match."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row(status="running", progress_seq=7))
    allowed = False

    async def _authorizer(request: Request, target_job_id: UUID) -> bool:
        _ = request
        assert target_job_id == job_id
        return allowed

    app = _make_app(pool=pool, redis_client=None, authorize_job=_authorizer)
    async with asgi_client(app) as client:
        denied = await client.get(
            f"/jobs/api/job/{job_id}/state",
            headers={"If-None-Match": '"running:7"'},
        )
        assert denied.status_code == 403
        assert denied.json() == {"detail": "job not authorized"}
        assert pool.acquire_calls == 0

        allowed = True
        not_modified = await client.get(
            f"/jobs/api/job/{job_id}/state",
            headers={"If-None-Match": '"running:7"'},
        )
        assert not_modified.status_code == 304
        assert pool.acquire_calls == 1

        fresh = await client.get(f"/jobs/api/job/{job_id}/state")
        assert fresh.status_code == 200
        assert fresh.json()["progress_seq"] == 7
        assert pool.acquire_calls == 2


@pytest.mark.parametrize(
    "endpoint_suffix",
    ["progress/stream", "state"],
    ids=["stream", "state"],
)
async def test_deferred_pool_resolver_unavailable_returns_503_before_authorize_job(
    endpoint_suffix: str,
) -> None:
    """Deferred ``resolve_pg_pool`` returning ``None`` answers 503 before ``authorize_job``; once resolved, ``authorize_job`` precedes PG/Redis resource work."""
    job_id = new_uuid()
    events: list[str] = []
    live_pool: _RecordingPool | None = None
    allow_job = False

    def _resolve_pool(request: Request) -> Any:
        _ = request
        events.append("resolve_pg_pool")
        return live_pool

    def _resolve_redis(request: Request) -> Any:
        _ = request
        events.append("resolve_redis_client")
        return redis

    async def _authorizer(request: Request, target_job_id: UUID) -> bool:
        _ = request
        assert target_job_id == job_id
        events.append("authorize_job")
        return allow_job

    pool = _RecordingPool(
        _pg_row(status="succeeded", progress_seq=4),
        on_acquire=lambda: events.append("pg_acquire"),
    )
    pubsub = _ScriptedPubSub([], on_subscribe=lambda: events.append("redis_subscribe"))
    redis = _RecordingRedis(pubsub)

    router = create_router(
        resolve_pg_pool=_resolve_pool,
        resolve_redis_client=_resolve_redis,
        schema=_TEST_SCHEMA,
        authorize_job=_authorizer,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    async with asgi_client(app) as client:
        # Phase 1: deferred pool resolver returns None -> 503 before authorize_job runs.
        unavailable = await client.get(f"/jobs/api/job/{job_id}/{endpoint_suffix}")
        assert unavailable.status_code == 503
        assert unavailable.headers.get("retry-after") == "2"
        assert unavailable.json() == {"detail": "postgres_unavailable"}
        assert "authorize_job" not in events
        assert pool.acquire_calls == 0
        if endpoint_suffix == "progress/stream":
            assert redis.pubsub_calls == 0

        # Phase 2: deferred pool resolves, authorizer denies -> 403 before PG/Redis resource work.
        events.clear()
        live_pool = pool
        denied = await client.get(f"/jobs/api/job/{job_id}/{endpoint_suffix}")
        assert denied.status_code == 403
        assert denied.json() == {"detail": "job not authorized"}
        assert events.index("resolve_pg_pool") < events.index("authorize_job")
        assert pool.acquire_calls == 0
        if endpoint_suffix == "progress/stream":
            assert redis.pubsub_calls == 0

        # Phase 3: deferred pool resolves and authorizer allows -> authorize_job precedes PG/Redis work.
        events.clear()
        allow_job = True
        async with settled_sse_shutdown_watcher():
            allowed = await client.get(f"/jobs/api/job/{job_id}/{endpoint_suffix}")
        assert allowed.status_code == 200
        assert events.index("resolve_pg_pool") < events.index("authorize_job")
        assert events.index("authorize_job") < events.index("pg_acquire")
        if endpoint_suffix == "progress/stream":
            assert events.index("authorize_job") < events.index("redis_subscribe")
            assert events.index("redis_subscribe") < events.index("pg_acquire")
            assert "event: terminal" in allowed.text
        else:
            assert allowed.json()["progress_seq"] == 4


# ── Request-time fail-closed outcome table ───────────────────────────────


@pytest.mark.parametrize(
    "endpoint_suffix",
    ["progress/stream", "state"],
    ids=["stream", "state"],
)
@pytest.mark.parametrize(
    "bad_return",
    [False, None, 1, "yes"],
    ids=["false", "none", "int_one", "str_yes"],
)
async def test_non_true_authorizer_return_fails_closed_with_403(
    endpoint_suffix: str,
    bad_return: object,
) -> None:
    """Only an exact ``True`` return authorizes access; truthy non-booleans return 403."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row())
    redis = _RecordingRedis(_ScriptedPubSub([]))

    async def _authorizer(request: Request, target_job_id: UUID) -> Any:
        _ = (request, target_job_id)
        return bad_return

    app = _make_app(pool=pool, redis_client=redis, authorize_job=_authorizer)
    async with asgi_client(app) as client:
        resp = await client.get(f"/jobs/api/job/{job_id}/{endpoint_suffix}")

    assert resp.status_code == 403
    assert resp.json() == {"detail": "job not authorized"}
    assert pool.acquire_calls == 0
    if endpoint_suffix == "progress/stream":
        assert redis.pubsub_calls == 0


@pytest.mark.parametrize(
    "endpoint_suffix",
    ["progress/stream", "state"],
    ids=["stream", "state"],
)
@pytest.mark.parametrize(
    ("style", "expected_status", "expected_detail"),
    [
        ("default_false", 403, "job not authorized"),
        ("anti_enumeration_404", 404, "job not found"),
    ],
    ids=["default_403", "host_404"],
)
async def test_authorizer_denying_foreign_and_unknown_jobs_produces_identical_responses(
    endpoint_suffix: str,
    style: str,
    expected_status: int,
    expected_detail: str,
) -> None:
    """Foreign-tenant and unknown job IDs denied by the authorizer yield identical responses before PG/Redis."""
    foreign_job_id = new_uuid()
    unknown_job_id = new_uuid()
    ownership_table = {foreign_job_id: "tenant-beta"}
    pool = _RecordingPool(_pg_row())
    redis = _RecordingRedis(_ScriptedPubSub([]))

    async def _authorizer(request: Request, target_job_id: UUID) -> bool:
        _ = request
        if ownership_table.get(target_job_id) == "tenant-alpha":
            return True
        if style == "anti_enumeration_404":
            raise HTTPException(status_code=404, detail="job not found")
        return False

    app = _make_app(pool=pool, redis_client=redis, authorize_job=_authorizer)
    async with asgi_client(app) as client:
        foreign_resp = await client.get(f"/jobs/api/job/{foreign_job_id}/{endpoint_suffix}")
        unknown_resp = await client.get(f"/jobs/api/job/{unknown_job_id}/{endpoint_suffix}")

    assert foreign_resp.status_code == expected_status
    assert unknown_resp.status_code == expected_status
    assert foreign_resp.json() == {"detail": expected_detail}
    assert unknown_resp.json() == {"detail": expected_detail}
    assert pool.acquire_calls == 0
    if endpoint_suffix == "progress/stream":
        assert redis.pubsub_calls == 0


@pytest.mark.parametrize(
    "endpoint_suffix",
    ["progress/stream", "state"],
    ids=["stream", "state"],
)
@pytest.mark.parametrize(
    "exc_cls",
    [HTTPException, StarletteHTTPException],
    ids=["fastapi_http_exception", "starlette_http_exception"],
)
async def test_host_http_exception_propagates_unchanged(
    endpoint_suffix: str,
    exc_cls: type[StarletteHTTPException],
) -> None:
    """Host FastAPI and Starlette ``HTTPException`` instances propagate unchanged."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row())
    redis = _RecordingRedis(_ScriptedPubSub([]))

    async def _raise_not_found(request: Request, target_job_id: UUID) -> bool:
        _ = (request, target_job_id)
        raise exc_cls(
            status_code=404,
            detail="job not found",
            headers={"X-Tenant-Boundary": "hidden"},
        )

    app = _make_app(pool=pool, redis_client=redis, authorize_job=_raise_not_found)
    with structlog.testing.capture_logs() as logs:
        async with asgi_client(app) as client:
            resp = await client.get(f"/jobs/api/job/{job_id}/{endpoint_suffix}")

    assert resp.status_code == 404
    assert resp.json() == {"detail": "job not found"}
    assert resp.headers.get("x-tenant-boundary") == "hidden"
    assert pool.acquire_calls == 0
    if endpoint_suffix == "progress/stream":
        assert redis.pubsub_calls == 0
    assert not any(entry.get("event") == "progress-job-authorization-failed" for entry in logs)


@pytest.mark.parametrize(
    ("endpoint_suffix", "expected_endpoint"),
    [("progress/stream", "progress_stream"), ("state", "job_state")],
    ids=["stream", "state"],
)
async def test_request_authorizer_timeout_returns_503_with_retry_after_and_clean_log(
    monkeypatch: pytest.MonkeyPatch,
    endpoint_suffix: str,
    expected_endpoint: str,
) -> None:
    """An authorizer exceeding the bound returns 503 + Retry-After: 2 and logs low-cardinality fields."""
    monkeypatch.setattr(progress_mod, "_JOB_AUTHORIZATION_TIMEOUT_SECS", 0.02)
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row())
    redis = _RecordingRedis(_ScriptedPubSub([]))
    never = asyncio.Event()

    async def _hang(request: Request, target_job_id: UUID) -> bool:
        _ = (request, target_job_id)
        await never.wait()
        return True

    app = _make_app(pool=pool, redis_client=redis, authorize_job=_hang)
    with structlog.testing.capture_logs() as logs:
        async with asgi_client(app) as client:
            resp = await client.get(
                f"/jobs/api/job/{job_id}/{endpoint_suffix}",
                headers={
                    "Authorization": "Bearer super-secret-jwt",
                    "Cookie": "session=secret-cookie-value",
                },
            )

    assert resp.status_code == 503
    assert resp.headers.get("retry-after") == "2"
    assert resp.json() == {"detail": "job authorization unavailable"}
    assert pool.acquire_calls == 0
    if endpoint_suffix == "progress/stream":
        assert redis.pubsub_calls == 0

    matches = [
        entry for entry in logs if entry.get("event") == "progress-job-authorization-timeout"
    ]
    assert len(matches) == 1
    entry = matches[0]
    assert entry["job_id"] == str(job_id)
    assert entry["endpoint"] == expected_endpoint
    assert entry["timeout_seconds"] == 0.02
    serialized = repr(entry)
    assert "super-secret-jwt" not in serialized
    assert "secret-cookie-value" not in serialized


@pytest.mark.parametrize(
    ("endpoint_suffix", "expected_endpoint"),
    [("progress/stream", "progress_stream"), ("state", "job_state")],
    ids=["stream", "state"],
)
async def test_request_authorizer_unexpected_exception_returns_500_without_leaking_secrets(
    endpoint_suffix: str,
    expected_endpoint: str,
) -> None:
    """Unexpected exceptions fail closed with 500 and log scrubbed cause/traceback without secrets."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row())
    redis = _RecordingRedis(_ScriptedPubSub([]))

    async def _explode(request: Request, target_job_id: UUID) -> bool:
        _ = (request, target_job_id)
        raise RuntimeError(
            "ownership lookup failed on postgresql://app:s3cr3tpass@db.internal:5432/app "
            "with Authorization: Bearer tok3n-secret-42"
        )

    app = _make_app(pool=pool, redis_client=redis, authorize_job=_explode)
    with structlog.testing.capture_logs(processors=_EXC_SCRUB_PROCESSORS) as logs:
        async with asgi_client(app) as client:
            resp = await client.get(
                f"/jobs/api/job/{job_id}/{endpoint_suffix}",
                headers={
                    "Authorization": "Bearer header-secret-token-99",
                    "Cookie": "session=cookie-secret-99",
                },
            )

    assert resp.status_code == 500
    assert resp.json() == {"detail": "job authorization failed"}
    assert "ownership lookup failed" not in resp.text
    assert "s3cr3tpass" not in resp.text
    assert "tok3n-secret-42" not in resp.text
    assert "header-secret-token-99" not in resp.text
    assert pool.acquire_calls == 0
    if endpoint_suffix == "progress/stream":
        assert redis.pubsub_calls == 0

    matches = [entry for entry in logs if entry.get("event") == "progress-job-authorization-failed"]
    assert len(matches) == 1
    entry = matches[0]
    assert entry["job_id"] == str(job_id)
    assert entry["endpoint"] == expected_endpoint
    assert entry["error_type"] == "RuntimeError"
    assert "exc_info" not in entry
    assert entry["exception.type"] == "RuntimeError"
    assert "ownership lookup failed" in str(entry["exception.message"])
    assert "db.internal:5432/app" in str(entry["exception.message"])
    assert "_explode" in str(entry["exception.stacktrace"])
    serialized = repr(entry)
    assert "s3cr3tpass" not in serialized
    assert "tok3n-secret-42" not in serialized
    assert "header-secret-token-99" not in serialized
    assert "cookie-secret-99" not in serialized


@pytest.mark.parametrize(
    ("endpoint_suffix", "expected_endpoint"),
    [("progress/stream", "progress_stream"), ("state", "job_state")],
    ids=["stream", "state"],
)
async def test_request_host_raised_timeout_error_classified_as_failure_not_taskq_bound(
    endpoint_suffix: str,
    expected_endpoint: str,
) -> None:
    """A host-raised ``TimeoutError`` is logged and answered as a failure, not TaskQ's 5 s bound."""
    job_id = new_uuid()
    pool = _RecordingPool(_pg_row())
    redis = _RecordingRedis(_ScriptedPubSub([]))

    async def _host_pool_timeout(request: Request, target_job_id: UUID) -> bool:
        _ = (request, target_job_id)
        raise TimeoutError("host IdP pool timed out after 0.5s")

    app = _make_app(pool=pool, redis_client=redis, authorize_job=_host_pool_timeout)
    with structlog.testing.capture_logs(processors=_EXC_SCRUB_PROCESSORS) as logs:
        async with asgi_client(app) as client:
            resp = await client.get(f"/jobs/api/job/{job_id}/{endpoint_suffix}")

    assert resp.status_code == 500
    assert resp.json() == {"detail": "job authorization failed"}
    assert "host IdP pool timed out" not in resp.text
    assert pool.acquire_calls == 0
    if endpoint_suffix == "progress/stream":
        assert redis.pubsub_calls == 0

    assert not any(entry.get("event") == "progress-job-authorization-timeout" for entry in logs)
    matches = [entry for entry in logs if entry.get("event") == "progress-job-authorization-failed"]
    assert len(matches) == 1
    entry = matches[0]
    assert entry["job_id"] == str(job_id)
    assert entry["endpoint"] == expected_endpoint
    assert entry["error_type"] == "TimeoutError"
    assert entry["exception.type"] == "TimeoutError"
    assert "host IdP pool timed out" in str(entry["exception.message"])
    assert "_host_pool_timeout" in str(entry["exception.stacktrace"])


async def test_request_authorizer_propagates_cancelled_error() -> None:
    """``asyncio.CancelledError`` propagates unchanged instead of turning into 500."""
    job_id = new_uuid()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def _waiting_authorizer(request: Request, target_job_id: UUID) -> bool:
        _ = (request, target_job_id)
        started.set()
        await gate.wait()
        return True

    request = Request({"type": "http", "method": "GET", "path": "/", "headers": []})
    task = asyncio.create_task(
        _authorize_job_request(
            _waiting_authorizer,
            request,
            job_id,
            endpoint="progress_stream",
        )
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ── Heartbeat-bounded mid-stream rechecks (injected clock, zero sleeps) ──


async def test_fast_connect_and_subscribe_performs_exactly_one_authorizer_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Normal fast setup (< effective heartbeat) performs only the initial request-entry check."""
    clock = _ManualClock(100.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)

    job_id = new_uuid()
    auth_calls = 0

    async def _authorizer(request: Request, target_job_id: UUID) -> bool:
        nonlocal auth_calls
        _ = (request, target_job_id)
        auth_calls += 1
        return True

    # Setup takes 5 ms (< 15 s heartbeat).
    pool = _RecordingPool(
        _pg_row(status="succeeded", progress_seq=3),
        on_acquire=lambda: clock.advance(0.005),
    )
    pubsub = _ScriptedPubSub([])
    redis = _RecordingRedis(pubsub)

    app = _make_app(
        pool=pool,
        redis_client=redis,
        authorize_job=_authorizer,
        heartbeat=timedelta(seconds=15),
    )
    async with (
        settled_sse_shutdown_watcher(),
        asgi_client(app) as client,
    ):
        resp = await client.get(f"/jobs/api/job/{job_id}/progress/stream")

    assert resp.status_code == 200
    assert "event: terminal" in resp.text
    assert "event: done" in resp.text
    assert auth_calls == 1
    assert pubsub.unsubscribed and pubsub.closed


async def test_slow_setup_exceeding_heartbeat_rechecks_before_first_frame_and_aborts_if_revoked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If subscribe + PG snapshot read exceeds heartbeat_secs, recheck runs before frame 1."""
    clock = _ManualClock(100.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)

    job_id = new_uuid()
    auth_calls = 0

    async def _revoke_on_second_call(request: Request, target_job_id: UUID) -> bool:
        nonlocal auth_calls
        _ = (request, target_job_id)
        auth_calls += 1
        return auth_calls == 1

    # Simulate slow PG snapshot checkout consuming 15.0 s (>= 15 s heartbeat).
    pool = _RecordingPool(
        _pg_row(status="running", progress_seq=3),
        on_acquire=lambda: clock.advance(15.0),
    )
    pubsub = _ScriptedPubSub([])
    redis = _RecordingRedis(pubsub)

    app = _make_app(
        pool=pool,
        redis_client=redis,
        authorize_job=_revoke_on_second_call,
        heartbeat=timedelta(seconds=15),
        max_sse_connections=1,
    )
    with structlog.testing.capture_logs() as logs:
        async with (
            settled_sse_shutdown_watcher(),
            asgi_client(app) as client,
        ):
            resp = await client.get(f"/jobs/api/job/{job_id}/progress/stream")

    assert resp.status_code == 200
    assert resp.text == ""
    assert "event: progress" not in resp.text
    assert "event: done" not in resp.text
    assert auth_calls == 2
    assert pubsub.unsubscribed and pubsub.closed
    revocations = [e for e in logs if e.get("event") == "sse-job-authorization-revoked"]
    assert len(revocations) == 1
    assert revocations[0]["stream_phase"] == "initial"
    assert revocations[0]["job_id"] == str(job_id)


async def test_unseeded_authorization_gate_checks_immediately_and_closes_without_frames() -> None:
    """An unseeded gate (``last_authorized_at=None``) invokes the authorizer immediately and closes after one call."""
    clock = _ManualClock(700.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    auth_calls = 0

    async def _deny() -> bool:
        nonlocal auth_calls
        auth_calls += 1
        return False

    pubsub = _ScriptedPubSub([])
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)

    with structlog.testing.capture_logs() as logs:
        gen = _event_generator(
            pubsub=pubsub,
            channel=channel,
            job_id=job_id,
            is_terminal=False,
            progress_seq=1,
            progress_data="{}",
            resolved_last_event_id=None,
            heartbeat_secs=15.0,
            sse_slot_semaphore=lease,
            job_authorizer=_deny,
            last_authorized_at=None,
            clock=clock,
        )
        events = [ev async for ev in gen]

    assert events == []
    assert auth_calls == 1
    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False
    revocations = [e for e in logs if e.get("event") == "sse-job-authorization-revoked"]
    assert len(revocations) == 1
    assert revocations[0]["job_id"] == str(job_id)
    assert revocations[0]["channel"] == channel
    assert revocations[0]["stream_phase"] == "initial"


async def test_direct_generator_defaults_to_module_monotonic_clock_when_clock_omitted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct ``_event_generator`` callers omitting ``clock`` observe ``progress._monotonic_clock``."""
    clock = _ManualClock(800.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)

    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    auth_calls = 0

    async def _allow_once_then_revoke() -> bool:
        nonlocal auth_calls
        auth_calls += 1
        return auth_calls == 1

    def _within_window() -> dict[str, Any]:
        clock.advance(5.0)
        return _redis_event_message(job_id, seq=2)

    def _past_window() -> dict[str, Any]:
        clock.advance(10.0)
        return _redis_event_message(job_id, seq=3)

    pubsub = _ScriptedPubSub([_within_window, _past_window])
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)

    gen = _event_generator(
        pubsub=pubsub,
        channel=channel,
        job_id=job_id,
        is_terminal=False,
        progress_seq=1,
        progress_data="{}",
        resolved_last_event_id=None,
        heartbeat_secs=15.0,
        sse_slot_semaphore=lease,
        job_authorizer=_allow_once_then_revoke,
        last_authorized_at=None,
    )
    events = [ev async for ev in gen]

    assert auth_calls == 2
    assert [(ev.event, ev.id) for ev in events] == [("progress", "1"), ("progress", "2")]
    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False


async def test_burst_within_heartbeat_window_triggers_zero_extra_authorizer_calls() -> None:
    """High-frequency progress bursts inside one heartbeat window do not storm the authorizer."""
    clock = _ManualClock(200.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    recheck_calls = 0

    async def _authorizer() -> bool:
        nonlocal recheck_calls
        recheck_calls += 1
        return True

    steps: list[Callable[[], dict[str, Any] | None]] = []
    for seq in range(2, 11):
        is_last = seq == 10

        def _next_msg(s: int = seq, term: bool = is_last) -> dict[str, Any]:
            clock.advance(1.0)  # 9 events total = 9 s < 15 s heartbeat
            return _redis_event_message(job_id, seq=s, terminal=term)

        steps.append(_next_msg)

    pubsub = _ScriptedPubSub(steps)
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease_released = False

    def _on_release() -> None:
        nonlocal lease_released
        lease_released = True

    lease = SlotLease(sem, on_release=_on_release)
    gen = _event_generator(
        pubsub=pubsub,
        channel=channel,
        job_id=job_id,
        is_terminal=False,
        progress_seq=1,
        progress_data="{}",
        resolved_last_event_id=None,
        heartbeat_secs=15.0,
        sse_slot_semaphore=lease,
        job_authorizer=_authorizer,
        last_authorized_at=clock.now,
        clock=clock,
    )
    events = [ev async for ev in gen]

    assert recheck_calls == 0
    assert [ev.event for ev in events] == ["progress"] * 9 + ["terminal", "done"]
    assert pubsub.unsubscribed and pubsub.closed
    assert lease_released is True
    assert sem.locked() is False


async def test_crossing_heartbeat_between_terminal_and_done_withholds_done() -> None:
    """Job revocation after the terminal frame still suppresses the completion."""
    clock = _ManualClock(300.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    auth_calls = 0

    async def _authorizer() -> bool:
        nonlocal auth_calls
        auth_calls += 1
        return auth_calls == 1

    pubsub = _ScriptedPubSub([])
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)
    gen = _event_generator(
        pubsub=pubsub,
        channel=channel,
        job_id=job_id,
        is_terminal=True,
        progress_seq=1,
        progress_data="{}",
        resolved_last_event_id=None,
        heartbeat_secs=15.0,
        sse_slot_semaphore=lease,
        job_authorizer=_authorizer,
        last_authorized_at=None,
        clock=clock,
    )
    events = []
    async for event in gen:
        events.append(event)
        clock.advance(15.0)

    assert auth_calls == 2
    assert [event.event for event in events] == ["terminal"]
    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False


async def test_crossing_heartbeat_on_live_event_rechecks_and_revokes_without_done() -> None:
    """Crossing heartbeat_secs on a live event rechecks before yielding and revokes cleanly."""
    clock = _ManualClock(300.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    recheck_results = [True, False]
    recheck_calls = 0

    async def _authorizer() -> bool:
        nonlocal recheck_calls
        result = recheck_results[recheck_calls]
        recheck_calls += 1
        return result

    def _event_within_first_window() -> dict[str, Any]:
        clock.advance(5.0)  # t=305 (delta=5 < 15): no recheck
        return _redis_event_message(job_id, seq=2)

    def _event_crossing_first_window() -> dict[str, Any]:
        clock.advance(10.0)  # t=315 (delta=15 >= 15): recheck #1 -> True, last_authorized_at=315
        return _redis_event_message(job_id, seq=3)

    def _event_within_second_window() -> dict[str, Any]:
        clock.advance(14.9)  # t=329.9 (delta=14.9 < 15): no recheck
        return _redis_event_message(job_id, seq=4)

    def _event_crossing_second_window() -> dict[str, Any]:
        clock.advance(0.1)  # t=330.0 (delta=15 >= 15): recheck #2 -> False, revoke before yield
        return _redis_event_message(job_id, seq=5, terminal=True)

    pubsub = _ScriptedPubSub(
        [
            _event_within_first_window,
            _event_crossing_first_window,
            _event_within_second_window,
            _event_crossing_second_window,
        ]
    )
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)

    with structlog.testing.capture_logs() as logs:
        gen = _event_generator(
            pubsub=pubsub,
            channel=channel,
            job_id=job_id,
            is_terminal=False,
            progress_seq=1,
            progress_data="{}",
            resolved_last_event_id=None,
            heartbeat_secs=15.0,
            sse_slot_semaphore=lease,
            job_authorizer=_authorizer,
            last_authorized_at=clock.now,
            clock=clock,
        )
        events = [ev async for ev in gen]

    assert recheck_calls == 2
    assert [(ev.event, ev.id) for ev in events] == [
        ("progress", "1"),
        ("progress", "2"),
        ("progress", "3"),
        ("progress", "4"),
    ]
    assert not any(ev.event in ("terminal", "done") for ev in events)
    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False
    revocations = [e for e in logs if e.get("event") == "sse-job-authorization-revoked"]
    assert len(revocations) == 1
    assert revocations[0]["job_id"] == str(job_id)
    assert revocations[0]["channel"] == channel
    assert revocations[0]["stream_phase"] == "streaming"


async def test_crossing_heartbeat_on_keepalive_tick_revokes_before_yielding_keepalive() -> None:
    """Crossing heartbeat_secs on a quiet channel rechecks before yielding keepalive and tears down."""
    clock = _ManualClock(400.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    recheck_calls = 0

    async def _revoke() -> bool:
        nonlocal recheck_calls
        recheck_calls += 1
        return False

    def _keepalive_before_window() -> None:
        clock.advance(10.0)  # t=410 (delta=10 < 15): emit keepalive without recheck
        return None

    def _keepalive_at_window() -> None:
        clock.advance(5.0)  # t=415 (delta=15 >= 15): recheck fires and revokes before keepalive
        return None

    pubsub = _ScriptedPubSub([_keepalive_before_window, _keepalive_at_window])
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)

    with structlog.testing.capture_logs() as logs:
        gen = _event_generator(
            pubsub=pubsub,
            channel=channel,
            job_id=job_id,
            is_terminal=False,
            progress_seq=1,
            progress_data="{}",
            resolved_last_event_id=None,
            heartbeat_secs=15.0,
            sse_slot_semaphore=lease,
            job_authorizer=_revoke,
            last_authorized_at=clock.now,
            clock=clock,
        )
        events = [ev async for ev in gen]

    assert recheck_calls == 1
    assert len(events) == 2
    assert events[0].event == "progress"
    assert events[1].comment == "keepalive"
    assert not any(ev.event == "done" for ev in events)
    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False
    revocations = [e for e in logs if e.get("event") == "sse-job-authorization-revoked"]
    assert len(revocations) == 1
    assert revocations[0]["stream_phase"] == "streaming"


@pytest.mark.parametrize(
    ("mode", "expected_log_event"),
    [
        ("truthy_int", "sse-job-authorization-revoked"),
        ("truthy_str", "sse-job-authorization-revoked"),
        ("none", "sse-job-authorization-revoked"),
        ("http_404", "sse-job-authorization-http-error"),
        ("starlette_http_404", "sse-job-authorization-http-error"),
        ("http_503", "sse-job-authorization-http-error"),
        ("timeout", "sse-job-authorization-timeout"),
        ("host_timeout", "sse-job-authorization-failed"),
        ("runtime_error", "sse-job-authorization-failed"),
    ],
    ids=[
        "truthy_int",
        "truthy_str",
        "none",
        "http_404",
        "starlette_http_404",
        "http_503",
        "timeout",
        "host_timeout",
        "runtime_error",
    ],
)
async def test_mid_stream_recheck_non_true_and_failure_modes_fail_closed_and_release_resources(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    expected_log_event: str,
) -> None:
    """Every mid-stream non-True outcome, HTTPException, timeout, or error closes cleanly and releases resources."""
    monkeypatch.setattr(progress_mod, "_JOB_AUTHORIZATION_TIMEOUT_SECS", 0.02)
    clock = _ManualClock(500.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    never = asyncio.Event()

    async def _authorizer() -> Any:
        if mode == "truthy_int":
            return 1
        if mode == "truthy_str":
            return "yes"
        if mode == "none":
            return None
        if mode == "http_404":
            raise HTTPException(status_code=404, detail="secret-detail-must-not-log")
        if mode == "starlette_http_404":
            raise StarletteHTTPException(
                status_code=404,
                detail="secret-starlette-detail-must-not-log",
            )
        if mode == "http_503":
            raise HTTPException(status_code=503, detail="secret-upstream-outage-detail")
        if mode == "timeout":
            await never.wait()
            return True
        if mode == "host_timeout":
            raise TimeoutError("host IdP pool timed out after 0.5s")
        raise RuntimeError(
            "recheck lookup failed on postgresql://app:s3cr3tpass@db.internal:5432/app "
            "with Authorization: Bearer tok3n-secret-42"
        )

    def _due_event() -> dict[str, Any]:
        clock.advance(15.0)
        return _redis_event_message(job_id, seq=2)

    pubsub = _ScriptedPubSub([_due_event])
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)

    with structlog.testing.capture_logs(processors=_EXC_SCRUB_PROCESSORS) as logs:
        gen = _event_generator(
            pubsub=pubsub,
            channel=channel,
            job_id=job_id,
            is_terminal=False,
            progress_seq=1,
            progress_data="{}",
            resolved_last_event_id=None,
            heartbeat_secs=15.0,
            sse_slot_semaphore=lease,
            job_authorizer=_authorizer,
            last_authorized_at=clock.now,
            clock=clock,
        )
        events = [ev async for ev in gen]

    assert [ev.event for ev in events] == ["progress"]
    assert not any(ev.event == "done" for ev in events)
    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False

    matched = [e for e in logs if e.get("event") == expected_log_event]
    assert len(matched) == 1
    entry = matched[0]
    assert entry["job_id"] == str(job_id)
    assert entry["channel"] == channel
    assert entry["stream_phase"] == "streaming"
    if mode in ("http_404", "starlette_http_404"):
        assert entry["log_level"] == "warning"
        assert entry["status_code"] == 404
        assert not any(e.get("event") == "sse-job-authorization-revoked" for e in logs)
        assert not any(e.get("event") == "sse-job-authorization-failed" for e in logs)
    if mode == "http_503":
        assert entry["log_level"] == "warning"
        assert entry["status_code"] == 503
        assert not any(e.get("event") == "sse-job-authorization-revoked" for e in logs)
        assert not any(e.get("event") == "sse-job-authorization-failed" for e in logs)
    if mode == "timeout":
        assert entry["timeout_seconds"] == 0.02
    if mode == "host_timeout":
        assert not any(e.get("event") == "sse-job-authorization-timeout" for e in logs)
        assert entry["error_type"] == "TimeoutError"
        assert entry["exception.type"] == "TimeoutError"
        assert "host IdP pool timed out" in str(entry["exception.message"])
        assert "_authorizer" in str(entry["exception.stacktrace"])
    if mode == "runtime_error":
        assert entry["error_type"] == "RuntimeError"
        assert "exc_info" not in entry
        assert entry["exception.type"] == "RuntimeError"
        assert "recheck lookup failed" in str(entry["exception.message"])
        assert "db.internal:5432/app" in str(entry["exception.message"])
        assert "_authorizer" in str(entry["exception.stacktrace"])
    serialized = repr(entry)
    assert "secret-detail-must-not-log" not in serialized
    assert "secret-starlette-detail-must-not-log" not in serialized
    assert "secret-upstream-outage-detail" not in serialized
    assert "s3cr3tpass" not in serialized
    assert "tok3n-secret-42" not in serialized


async def test_mid_stream_recheck_cancellation_propagates_and_releases_resources() -> None:
    """Cancelling a stream while a mid-stream recheck is awaiting releases pubsub and SSE slot."""
    clock = _ManualClock(600.0)
    job_id = new_uuid()
    channel = progress_channel(_TEST_SCHEMA, job_id)
    in_authorizer = asyncio.Event()
    never = asyncio.Event()

    async def _blocking_authorizer() -> bool:
        in_authorizer.set()
        await never.wait()
        return True

    def _due_tick() -> None:
        clock.advance(15.0)
        return None

    pubsub = _ScriptedPubSub([_due_tick])
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    lease = SlotLease(sem)

    gen = _event_generator(
        pubsub=pubsub,
        channel=channel,
        job_id=job_id,
        is_terminal=False,
        progress_seq=1,
        progress_data="{}",
        resolved_last_event_id=None,
        heartbeat_secs=15.0,
        sse_slot_semaphore=lease,
        job_authorizer=_blocking_authorizer,
        last_authorized_at=clock.now,
        clock=clock,
    )

    async def _consume() -> None:
        async for _ev in gen:
            pass

    task = asyncio.create_task(_consume())
    await in_authorizer.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert pubsub.unsubscribed and pubsub.closed
    assert sem.locked() is False


async def test_asgi_stream_revocation_clamped_heartbeat_releases_slot_and_refuses_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end ASGI stream respects the 60 s heartbeat cap, ends without done, releases resources, and refuses reconnect."""
    clock = _ManualClock(1000.0)
    monkeypatch.setattr(progress_mod, "_monotonic_clock", clock)

    job_id = new_uuid()
    authorized = True
    auth_calls = 0

    async def _authorizer(request: Request, target_job_id: UUID) -> bool:
        nonlocal auth_calls
        _ = request
        assert target_job_id == job_id
        auth_calls += 1
        return authorized

    def _in_window_event() -> dict[str, Any]:
        clock.advance(30.0)  # t=1030 (< 60 s cap): no recheck
        return _redis_event_message(job_id, seq=2)

    def _after_cap_event() -> dict[str, Any]:
        nonlocal authorized
        authorized = False
        clock.advance(30.0)  # t=1060 (>= 60 s cap despite 1 h configured): recheck -> False
        return _redis_event_message(job_id, seq=3)

    pubsub = _ScriptedPubSub([_in_window_event, _after_cap_event])
    redis = _RecordingRedis(pubsub)
    pool = _RecordingPool(_pg_row(status="running", progress_seq=1))

    app = _make_app(
        pool=pool,
        redis_client=redis,
        authorize_job=_authorizer,
        heartbeat=timedelta(hours=1),  # clamped to 60 s
        max_sse_connections=1,
    )

    received: list[bytes] = []
    disconnect = asyncio.Event()

    async def _receive() -> dict[str, Any]:
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def _send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.body":
            received.append(message.get("body", b""))

    async with settled_sse_shutdown_watcher():
        await app(_asgi_stream_scope(job_id), _receive, _send)

    wire = b"".join(received).decode("utf-8")
    assert "id: 1\n" in wire
    assert "id: 2\n" in wire
    assert "id: 3\n" not in wire
    assert "event: done" not in wire
    assert auth_calls == 2
    assert pubsub.unsubscribed and pubsub.closed

    # Reconnect after revocation is refused at the door with 403.
    async with asgi_client(app) as client:
        reconnect = await client.get(f"/jobs/api/job/{job_id}/progress/stream")
        assert reconnect.status_code == 403

        # Re-authorizing confirms the single SSE slot was released and can admit a new stream.
        authorized = True
        pool.row = _pg_row(status="succeeded", progress_seq=3)
        async with settled_sse_shutdown_watcher():
            admitted = await client.get(f"/jobs/api/job/{job_id}/progress/stream")
        assert admitted.status_code == 200
        assert "event: terminal" in admitted.text
        assert "event: done" in admitted.text


async def test_admin_router_embedded_progress_remains_functional_without_authorize_job() -> None:
    """``taskq.web.admin.create_router`` continues to mount progress without ``authorize_job``."""
    from taskq.web.admin import create_router as create_admin_router
    from taskq.web.admin import setup_admin_state

    job_id = new_uuid()
    pool = _RecordingPool(_pg_row(status="running", progress_seq=4, progress_state={"step": 4}))

    async def _auth() -> None:
        return None

    admin_bundle = create_admin_router(
        pool,  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool double.
        redis_client=None,
        schema=_TEST_SCHEMA,
        auth_dependency=_auth,
    )
    app = FastAPI()
    setup_admin_state(app, admin_bundle)
    app.include_router(admin_bundle.router, prefix="/admin")

    async with asgi_client(app) as client:
        resp = await client.get(f"/admin/jobs/api/job/{job_id}/state")

    assert resp.status_code == 200
    assert resp.json()["progress_seq"] == 4

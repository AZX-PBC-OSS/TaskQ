"""Tests for the SSE endpoint and template scaffold in taskq.web.admin.sse."""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import taskq.web._sse_limit as _sse_limit_mod
import taskq.web.admin.sse as _sse_mod
from taskq.web._sse_limit import ADMIN_SSE_BUDGET_KEY
from taskq.web.admin import create_router
from taskq.web.admin.sse import _sse_generator
from tests._import_discipline import couples_to_at_import_time, has_future_annotations

from . import _StubPool

# Signature mirrors taskq.web.admin.sse._sse_generator exactly - a double that
# outlives the real signature stops standing in for anything.
pytestmark = [pytest.mark.fastapi]


async def _finite_sse_generator(
    semaphore: asyncio.Semaphore,
    resolve_pool: Callable[[], object | None],
    schema: str | None,
    session_verifier: Callable[[], object] | None = None,
    topic: str = "",
) -> AsyncIterator[str]:
    try:
        sentinel_data = '{"status": "awaiting_progress_backend"}'
        yield f"event: status\ndata: {sentinel_data}\n\n"
    finally:
        semaphore.release()


# ── SSE endpoint: route discovery ────────────────────────────────────────


def test_sse_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /sse/{topic} route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/sse/{topic}" in route_paths  # pyright: ignore[reportUnknownVariableType]


# ── SSE sentinel event ─────────────────────────────────────────────────


async def test_sse_generator_yields_sentinel() -> None:
    """The SSE async generator yields the sentinel event as its first output."""
    sem = asyncio.Semaphore(1)
    gen = _sse_generator(sem, lambda: None, None)
    first = await gen.__anext__()
    assert first == 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
    await gen.aclose()


async def test_sse_generator_releases_semaphore_on_close() -> None:
    """The generator releases the semaphore when closed (connection drop).

    The endpoint handler acquires the semaphore before creating the generator,
    and the generator releases it in its ``finally`` block.  The test must
    pre-acquire to simulate the real call path.
    """
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    assert sem._value == 0  # pyright: ignore[reportPrivateUsage]  # Why: no public API to read semaphore value; needed to verify permit state.
    gen = _sse_generator(sem, lambda: None, None)
    await gen.__anext__()
    await gen.aclose()
    assert sem._value == 1  # pyright: ignore[reportPrivateUsage]  # Why: same as above.


# ── SSE response headers and content type ───────────────────────────────


def test_sse_endpoint_returns_event_stream_content_type(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /sse/{topic} returns text/event-stream content type.

    The infinite-hold generator is replaced with a finite one so TestClient
    can read the full response without hanging.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(_sse_mod, "_sse_generator", _finite_sse_generator)
    client = make_app()
    response = client.get("/sse/queues")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/event-stream" in ct


def test_sse_endpoint_sets_cache_control_no_cache(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """SSE response includes Cache-Control: no-cache header."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(_sse_mod, "_sse_generator", _finite_sse_generator)
    client = make_app()
    response = client.get("/sse/queues")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.headers.get("cache-control") == "no-cache"  # pyright: ignore[reportUnknownVariableType]


def test_sse_endpoint_sets_x_accel_buffering_no(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """SSE response includes X-Accel-Buffering: no header."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(_sse_mod, "_sse_generator", _finite_sse_generator)
    client = make_app()
    response = client.get("/sse/queues")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.headers.get("x-accel-buffering") == "no"  # pyright: ignore[reportUnknownVariableType]


def test_sse_endpoint_sentinel_in_response_body(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """SSE response body contains the sentinel event."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(_sse_mod, "_sse_generator", _finite_sse_generator)
    client = make_app()
    response = client.get("/sse/queues")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert "event: status" in response.text  # pyright: ignore[reportUnknownVariableType]
    assert "awaiting_progress_backend" in response.text  # pyright: ignore[reportUnknownVariableType]


# ── SSE 503 on global semaphore exhaustion ─────────────────────────────


async def test_sse_503_when_global_budget_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /sse/{topic} returns HTTP 503 with Retry-After when the global admin
    SSE connection budget is exhausted across topics."""
    import httpx
    from fastapi import FastAPI

    from taskq.web.admin import setup_admin_state

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]  # Why: isolate process-global semaphore registry.
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    bundle = create_router(_StubPool())  # pyright: ignore[reportArgumentType]
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    semaphore = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 1)  # pyright: ignore[reportPrivateUsage]  # Why: hold the sole permit to simulate an active stream on another topic.
    await semaphore.acquire()
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/sse/queues")
            assert response.status_code == 503
            assert response.headers.get("retry-after") == "2"
            other_topic = await client.get("/sse/jobs")
            assert other_topic.status_code == 503
            assert other_topic.headers.get("retry-after") == "2"
    finally:
        semaphore.release()
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]


# ── SSE template scaffold ──────────────────────────────────────────────


def test_sse_console_partial_is_deleted_not_bundled(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """The sse_console partial is DELETED (the D1 finding): it was never
    included by any page and advertised a console that cannot work - a
    resurrection is the regression."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    from jinja2 import TemplateNotFound

    with pytest.raises(TemplateNotFound):
        env.loader.get_source(env, "_partials/sse_console.html")  # pyright: ignore[reportOptionalMemberAccess]  # Why: the PackageLoader's get_source is not None for the bundled tree; the pin is the deletion itself.


# ── SSE module: no worker imports, no future annotations ───────────────


def test_sse_no_worker_import() -> None:
    """sse.py must not couple to taskq.worker at import time. Parsed rather
    than grepped: a substring check also matches the name in a comment or a
    docstring, and cannot tell a module-level import from a lazy one."""
    assert couples_to_at_import_time(_sse_mod, "taskq.worker") == []


def test_sse_no_future_annotations() -> None:
    """FastAPI resolves handler annotations at runtime; PEP 563 stringifies
    them and breaks dependency injection."""
    assert has_future_annotations(_sse_mod) is False


# ── SSE generator: keepalive-only path (no PG pool/schema) ──────────────


async def test_sse_generator_keepalive_when_no_pg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no pool/schema the generator emits keepalive comments after the sentinel."""
    monkeypatch.setattr(_sse_mod, "_KEEPALIVE_INTERVAL", 0.05)
    sem = asyncio.Semaphore(1)
    await sem.acquire()  # simulate the endpoint's pre-acquire
    gen = _sse_generator(sem, lambda: None, None)
    first = await gen.__anext__()
    assert "awaiting_progress_backend" in first
    second = await gen.__anext__()
    assert second == ": keepalive\n\n"
    await gen.aclose()
    assert sem._value == 1  # pyright: ignore[reportPrivateUsage]  # Why: verify permit released on close.


# ── SSE generator: PG LISTEN path (state_change + keepalive) ────────────


async def test_sse_generator_pg_path_emits_state_change_and_keepalive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With pool+schema the generator forwards payloads as state_change events."""

    async def _fake_listen(
        resolve_pool: Callable[[], object], channel: str, **kw: object
    ) -> AsyncIterator[str | None]:
        yield '{"job_id":"123","status":"running"}'
        yield None  # keepalive signal

    monkeypatch.setattr(_sse_mod, "listen_with_reconnect", _fake_listen)
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    pool = object()
    gen = _sse_generator(sem, lambda: pool, "taskq")
    first = await gen.__anext__()
    assert "awaiting_progress_backend" in first
    second = await gen.__anext__()
    assert second.startswith("event: state_change")
    assert "running" in second
    assert "\n\n" in second
    third = await gen.__anext__()
    assert third == ": keepalive\n\n"
    await gen.aclose()
    assert sem._value == 1  # pyright: ignore[reportPrivateUsage]  # Why: verify permit released on close.


# ── SSE endpoint: unknown topic → 400 ───────────────────────────────────


def test_sse_endpoint_unknown_topic_returns_400(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /sse/{unknown_topic} returns HTTP 400."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/sse/bogus_topic")  # pyright: ignore[reportUnknownMemberType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 400  # pyright: ignore[reportUnknownMemberType]
    assert "unknown SSE topic" in response.text  # pyright: ignore[reportUnknownMemberType]


# ── Global admin SSE budget & pool starvation guards ────────────────────


async def test_global_sse_budget_caps_across_topics_and_releases_on_disconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A single global budget bounds concurrent admin SSE connections across all
    topics, rejects excess connections with 503 + Retry-After, and releases
    slots cleanly when streams close."""
    import httpx
    from fastapi import FastAPI

    from taskq.web.admin import setup_admin_state

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "2")

    started = asyncio.Event()
    release_gate = asyncio.Event()
    opened_count = 0

    async def _gated_gen(
        semaphore: asyncio.Semaphore,
        resolve_pool: Callable[[], object | None],
        schema: str | None,
        session_verifier: Callable[[], object] | None = None,
        topic: str = "",
    ) -> AsyncIterator[str]:
        nonlocal opened_count
        try:
            opened_count += 1
            if opened_count >= 2:
                started.set()
            yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
            await release_gate.wait()
        finally:
            semaphore.release()
            from taskq.obs import record_sse_connection_closed

            record_sse_connection_closed("admin", topic)

    monkeypatch.setattr(_sse_mod, "_sse_generator", _gated_gen)

    bundle = create_router(_StubPool())  # pyright: ignore[reportArgumentType]
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            t1 = asyncio.create_task(client.get("/sse/queues"))
            t2 = asyncio.create_task(client.get("/sse/jobs"))
            await asyncio.wait_for(started.wait(), timeout=2.0)

            # Third stream on a DIFFERENT topic must fail fast with 503.
            overflow = await client.get("/sse/workers")
            assert overflow.status_code == 503
            assert overflow.headers.get("retry-after") == "2"

            # Release the two open streams; slots must return cleanly.
            release_gate.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert r1.status_code == 200
            assert r2.status_code == 200

            # Subsequent stream succeeds once slots are released.
            after = await client.get("/sse/history")
            assert after.status_code == 200
    finally:
        release_gate.set()
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]


async def test_global_sse_budget_is_shared_with_workflow_and_flow_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Workflow run stream and flow progress stream draw from the same global
    admin SSE budget as /sse/{topic}, failing fast with 503 when exhausted."""
    import httpx
    from fastapi import FastAPI

    from taskq._ids import new_uuid
    from taskq.web.admin import setup_admin_state

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")

    pool = _StubPool()
    pool.scripts["SELECT 1 FROM"] = 1
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    sem = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 1)  # pyright: ignore[reportPrivateUsage]
    await sem.acquire()
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            run_id = new_uuid()

            flow_resp = await client.get(f"/api/flow/{run_id}/progress/stream")
            assert flow_resp.status_code == 503
            assert flow_resp.headers.get("retry-after") == "2"

            wf_resp = await client.get(f"/api/runs/{run_id}/stream")
            assert wf_resp.status_code == 503
            assert wf_resp.headers.get("retry-after") == "2"
    finally:
        sem.release()
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]


class _SizedPool(_StubPool):
    """Pool duck-type exposing asyncpg's get_max_size / get_size / get_idle_size."""

    def __init__(self, *, max_size: int, size: int = 1, idle: int = 1) -> None:
        super().__init__()
        self._max_size = max_size
        self._size = size
        self._idle = idle

    def get_max_size(self) -> int:
        return self._max_size

    def get_size(self) -> int:
        return self._size

    def get_idle_size(self) -> int:
        return self._idle


async def test_pool_aware_listen_budget_reserves_capacity_for_page_renders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a modest pool (max_size=4), at most max_size // 2 = 2 dedicated
    LISTEN streams are admitted even when admin_max_sse_connections is high;
    further streams fail fast with 503 + Retry-After and release global slots."""
    import httpx
    from fastapi import FastAPI

    from taskq.web.admin import setup_admin_state

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "50")

    two_open = asyncio.Event()
    release_gate = asyncio.Event()
    active = 0

    async def _gated_gen(
        semaphore: asyncio.Semaphore,
        resolve_pool: Callable[[], object | None],
        schema: str | None,
        session_verifier: Callable[[], object] | None = None,
        topic: str = "",
    ) -> AsyncIterator[str]:
        nonlocal active
        try:
            active += 1
            if active >= 2:
                two_open.set()
            yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
            await release_gate.wait()
        finally:
            semaphore.release()
            from taskq.obs import record_sse_connection_closed

            record_sse_connection_closed("admin", topic)

    monkeypatch.setattr(_sse_mod, "_sse_generator", _gated_gen)

    pool = _SizedPool(max_size=4, size=2, idle=2)
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            t1 = asyncio.create_task(client.get("/sse/queues"))
            t2 = asyncio.create_task(client.get("/sse/jobs"))
            await asyncio.wait_for(two_open.wait(), timeout=2.0)

            # Pool max_size=4 reserves 2 slots for page renders: 3rd LISTEN stream 503s.
            third = await client.get("/sse/workers")
            assert third.status_code == 503
            assert third.headers.get("retry-after") == "2"

            # Global SSE semaphore must not have leaked the rejected 3rd permit.
            global_sem = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 50)  # pyright: ignore[reportPrivateUsage]
            assert global_sem._value == 48  # pyright: ignore[reportPrivateUsage]

            release_gate.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert r1.status_code == 200
            assert r2.status_code == 200
            assert global_sem._value == 50  # pyright: ignore[reportPrivateUsage]

            # LISTEN slot released cleanly too; new stream succeeds.
            reopened = await client.get("/sse/workers")
            assert reopened.status_code == 200
    finally:
        release_gate.set()
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("max_size", "size", "idle"),
    [
        (4, 4, 0),  # saturated pool: zero idle connections at max_size
        (1, 1, 1),  # single-connection pool: cannot dedicate a LISTEN slot
    ],
    ids=["saturated_pool", "single_connection_pool"],
)
def test_sse_fails_fast_503_on_saturated_or_tiny_pool_without_leaking_slot(
    max_size: int,
    size: int,
    idle: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the pool is saturated or too small for LISTEN, /sse/{topic} returns
    503 + Retry-After immediately and releases the global SSE slot."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.web.admin import setup_admin_state

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")

    pool = _SizedPool(max_size=max_size, size=size, idle=idle)
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)

    try:
        client = TestClient(app)
        first = client.get("/sse/jobs")
        assert first.status_code == 503
        assert first.headers.get("retry-after") == "2"

        # Slot must have been returned (not leaked on early refusal).
        sem = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 1)  # pyright: ignore[reportPrivateUsage]
        assert sem._value == 1  # pyright: ignore[reportPrivateUsage]
    finally:
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]


async def test_sse_generator_terminates_after_bounded_pool_exhaustion_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When pool.acquire() repeatedly times out (pool exhaustion), _sse_generator
    stops after bounded retries instead of spinning on keepalives indefinitely,
    and releases its semaphore slot."""
    monkeypatch.setattr(_sse_mod, "_RECONNECT_BACKOFF_INITIAL", 0.005)
    monkeypatch.setattr(_sse_mod, "_RECONNECT_BACKOFF_MAX", 0.01)
    monkeypatch.setattr(_sse_mod, "_MAX_LISTEN_FAILURES", 3)

    attempts = 0

    class _ExhaustedPool:
        async def acquire(self) -> object:
            nonlocal attempts
            attempts += 1
            raise TimeoutError("pool exhausted")

    sem = asyncio.Semaphore(1)
    await sem.acquire()
    pool = _ExhaustedPool()
    gen = _sse_generator(sem, lambda: pool, "taskq", topic="jobs")  # pyright: ignore[reportArgumentType]

    frames: list[str] = []
    async with asyncio.timeout(2.0):
        async for frame in gen:
            frames.append(frame)

    assert attempts == 3
    # Sentinel + at most 2 keepalives before the 3rd failure terminates the stream.
    assert frames[0].startswith("event: status")
    assert len(frames) == 3
    assert sem._value == 1  # pyright: ignore[reportPrivateUsage]


async def test_holds_generator_terminates_after_bounded_pool_exhaustion_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When HitlListener cannot acquire a connection from an exhausted pool,
    _holds_generator terminates after bounded retries instead of spinning on
    keepalives forever, and releases its semaphore slot."""
    import taskq.workflows.api._hitl_listen as hitl_mod
    from taskq.web.admin.sse import _holds_generator

    monkeypatch.setattr(_sse_mod, "_MAX_LISTEN_FAILURES", 2)
    monkeypatch.setattr(_sse_mod, "_KEEPALIVE_INTERVAL", 0.05)

    attempts = 0

    class _ExhaustedPool:
        async def acquire(self) -> object:
            nonlocal attempts
            attempts += 1
            raise TimeoutError("pool exhausted")

    real_cls = hitl_mod.HitlListener

    def _fast_backoff_listener(pool: Any, schema: str, **kwargs: Any) -> Any:
        kwargs.setdefault("backoff_initial", 0.005)
        kwargs.setdefault("backoff_max", 0.01)
        return real_cls(pool, schema=schema, **kwargs)

    monkeypatch.setattr(hitl_mod, "HitlListener", _fast_backoff_listener)

    sem = asyncio.Semaphore(1)
    await sem.acquire()
    pool = _ExhaustedPool()
    gen = _holds_generator(sem, lambda: pool, "taskq", topic="holds")  # pyright: ignore[reportArgumentType]

    frames: list[str] = []
    async with asyncio.timeout(2.0):
        async for frame in gen:
            frames.append(frame)

    assert attempts == 2
    assert sem._value == 1  # pyright: ignore[reportPrivateUsage]


async def test_wf_run_stream_terminates_cleanly_on_pool_exhaustion_without_spin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_stream_generator exits cleanly on repeated PostgresConnectionError or
    BoundedPool 503 timeout instead of spinning indefinitely on keepalives."""
    from contextlib import asynccontextmanager

    import asyncpg
    from fastapi import HTTPException

    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)

    class _FailingPool:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc
            self.calls = 0
            self.pool = self

        @asynccontextmanager
        async def acquire(self) -> AsyncGenerator[Any]:
            self.calls += 1
            raise self._exc
            yield  # pragma: no cover

    # 1. BoundedPool 503 checkout timeout terminates immediately on first tick.
    pool_503 = _FailingPool(HTTPException(status_code=503, detail="pool exhausted"))
    memo1 = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]
    frames_503: list[str] = []
    async with asyncio.timeout(2.0):
        async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
            pool_503,  # pyright: ignore[reportArgumentType]
            "taskq",
            new_uuid(),
            0,
            memo=memo1,
        ):
            frames_503.append(frame)
    assert pool_503.calls == 1
    assert frames_503 == []

    # 2. Repeated PostgresConnectionError terminates after bounded retries.
    pool_pg = _FailingPool(asyncpg.exceptions.PostgresConnectionError("lost"))
    memo2 = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]
    frames_pg: list[str] = []
    async with asyncio.timeout(2.0):
        async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
            pool_pg,  # pyright: ignore[reportArgumentType]
            "taskq",
            new_uuid(),
            0,
            memo=memo2,
        ):
            frames_pg.append(frame)
    assert pool_pg.calls == 3
    assert frames_pg == [": keepalive\n\n", ": keepalive\n\n"]

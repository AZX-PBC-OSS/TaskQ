"""Tests for the admin SSE surfaces and their shared stream budget.

Covers ``taskq.web.admin.sse`` (the state/holds feeds), the flow progress and
run-state streams the admin router carries, and the LISTEN/SSE lease machinery
they share: the global SSE cap, the pool-aware LISTEN budget (shared and
host-dedicated pools), per-reconnect and per-poll pool rotation, the
Postgres-unavailable degradation and clean termination paths, and the
``AdminPoolUnavailableError`` end-of-stream behaviour.
"""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from typing import Any

import asyncpg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import taskq.web._sse_limit as _sse_limit_mod
import taskq.web.admin.sse as _sse_mod
from taskq.testing.assertions import wait_for_condition
from taskq.web._sse_limit import ADMIN_SSE_BUDGET_KEY, SlotLease
from taskq.web.admin import create_router
from taskq.web.admin._state import AdminPoolUnavailableError
from taskq.web.admin.sse import _sse_generator
from tests._sse_asgi import (
    abort_before_first_chunk as _abort_before_first_chunk,
)
from tests._sse_asgi import (
    open_sse_stream as _open_stream_status,
)
from tests._sse_asgi import (
    settled_sse_shutdown_watcher,
)

from . import _StubPool, bounded

# Signature mirrors taskq.web.admin.sse._sse_generator exactly - a double that
# outlives the real signature stops standing in for anything.
pytestmark = [pytest.mark.fastapi]


async def _finite_sse_generator(
    semaphore: asyncio.Semaphore | SlotLease,
    resolve_pool: Callable[[], object | None],
    schema: str | None,
    session_verifier: Callable[[], object] | None = None,
    topic: str = "",
    admin_ready: Callable[[], bool] | None = None,
) -> AsyncIterator[str]:
    try:
        sentinel_data = '{"status": "awaiting_progress_backend"}'
        yield f"event: status\ndata: {sentinel_data}\n\n"
    finally:
        # The lease (production) owns the gauge step; releasing here hands
        # the slot back exactly as the real generator's finally does.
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

    from tests.web_admin._fixtures import admin_app

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]  # Why: isolate process-global semaphore registry.
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    app = admin_app(_StubPool(), schema="taskq")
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
    """The sse_console partial is DELETED: it was never
    included by any page and advertised a console that cannot work - a
    resurrection is the regression."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    from jinja2 import TemplateNotFound

    with pytest.raises(TemplateNotFound):
        env.loader.get_source(env, "_partials/sse_console.html")  # pyright: ignore[reportOptionalMemberAccess]  # Why: the PackageLoader's get_source is not None for the bundled tree; the pin is the deletion itself.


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

    from tests.web_admin._fixtures import admin_app

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "2")

    started = asyncio.Event()
    release_gate = asyncio.Event()
    opened_count = 0

    async def _gated_gen(
        semaphore: asyncio.Semaphore | SlotLease,
        resolve_pool: Callable[[], object | None],
        schema: str | None,
        session_verifier: Callable[[], object] | None = None,
        topic: str = "",
        admin_ready: Callable[[], bool] | None = None,
    ) -> AsyncIterator[str]:
        nonlocal opened_count
        try:
            opened_count += 1
            if opened_count >= 2:
                started.set()
            yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
            await release_gate.wait()
        finally:
            # The lease (production) owns the gauge step; releasing here hands
            # the slot back exactly as the real generator's finally does.
            semaphore.release()

    monkeypatch.setattr(_sse_mod, "_sse_generator", _gated_gen)

    app = admin_app(_StubPool(), schema="taskq")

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

    from taskq._ids import new_uuid
    from tests.web_admin._fixtures import admin_app

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")

    pool = _StubPool()
    pool.scripts["SELECT 1 FROM"] = 1
    app = admin_app(pool, schema="taskq")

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

    import taskq.obs._otel as otel_mod
    from tests.web_admin._fixtures import admin_app

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "50")
    monkeypatch.setattr(otel_mod, "_sse_listen_cache", {})
    rejections: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        _sse_limit_mod,
        "record_sse_rejection",
        lambda surface, topic, *, reason="sse_cap": rejections.append((surface, topic, reason)),
    )

    two_open = asyncio.Event()
    release_gate = asyncio.Event()
    active = 0

    async def _gated_gen(
        semaphore: asyncio.Semaphore | SlotLease,
        resolve_pool: Callable[[], object | None],
        schema: str | None,
        session_verifier: Callable[[], object] | None = None,
        topic: str = "",
        admin_ready: Callable[[], bool] | None = None,
    ) -> AsyncIterator[str]:
        nonlocal active
        try:
            active += 1
            if active >= 2:
                two_open.set()
            yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
            await release_gate.wait()
        finally:
            # The lease (production) owns the gauge step; releasing here hands
            # the slot back exactly as the real generator's finally does.
            semaphore.release()

    monkeypatch.setattr(_sse_mod, "_sse_generator", _gated_gen)

    pool = _SizedPool(max_size=4, size=2, idle=2)
    app = admin_app(pool, schema="taskq")

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            t1 = asyncio.create_task(client.get("/sse/queues"))
            t2 = asyncio.create_task(client.get("/sse/jobs"))
            await asyncio.wait_for(two_open.wait(), timeout=2.0)
            assert otel_mod._sse_listen_cache == {"queues": 1, "jobs": 1}  # pyright: ignore[reportPrivateUsage]  # Why: route-driven proof that admitted streams publish their LISTEN occupancy.

            # Pool max_size=4 reserves 2 slots for page renders: 3rd LISTEN stream 503s.
            third = await client.get("/sse/workers")
            assert third.status_code == 503
            assert third.headers.get("retry-after") == "2"
            assert rejections == [("admin", "workers", "listen_cap")]

            # Global SSE semaphore must not have leaked the rejected 3rd permit.
            global_sem = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 50)  # pyright: ignore[reportPrivateUsage]
            assert global_sem._value == 48  # pyright: ignore[reportPrivateUsage]

            release_gate.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert r1.status_code == 200
            assert r2.status_code == 200
            assert global_sem._value == 50  # pyright: ignore[reportPrivateUsage]
            assert otel_mod._sse_listen_cache == {}  # pyright: ignore[reportPrivateUsage]  # Why: the closed streams must also remove their occupancy series.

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
    from fastapi.testclient import TestClient

    from tests.web_admin._fixtures import admin_app

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")

    rejections: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        _sse_limit_mod,
        "record_sse_rejection",
        lambda surface, topic, *, reason="sse_cap": rejections.append((surface, topic, reason)),
    )

    pool = _SizedPool(max_size=max_size, size=size, idle=idle)
    app = admin_app(pool, schema="taskq")

    try:
        client = TestClient(app)
        first = client.get("/sse/jobs")
        assert first.status_code == 503
        assert first.headers.get("retry-after") == "2"
        assert rejections == [("admin", "jobs", "pool_saturated")]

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
    monkeypatch.setattr(_sse_mod, "MAX_STREAM_CONSECUTIVE_FAILURES", 3)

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

    monkeypatch.setattr(_sse_mod, "MAX_STREAM_CONSECUTIVE_FAILURES", 2)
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


async def test_wf_run_stream_terminates_cleanly_on_a_bounded_pool_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A BoundedPool checkout that never arrives (its 503) ends the stream on
    the first tick instead of spinning on keepalives."""
    from fastapi import HTTPException

    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)

    pool_503 = _FailingPool(HTTPException(status_code=503, detail="pool exhausted"))
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: the memo under test; a zero TTL disables its sharing so every poll reaches the pool.
    frames: list[str] = []
    async with asyncio.timeout(2.0):
        async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
            pool_503,  # pyright: ignore[reportArgumentType]  # Why: test duck-type bounded pool.
            "taskq",
            new_uuid(),
            0,
            memo=memo,
        ):
            frames.append(frame)
    assert pool_503.calls == 1
    assert frames == []


# ── Pre-first-chunk ASGI disconnect, HEAD, and pool rotation budget ─────


async def test_pre_first_chunk_disconnect_releases_sse_and_listen_slots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Aborts before the first streamed chunk must release both global SSE and
    pool LISTEN permits as well as the open-connections gauge."""
    import taskq.obs._otel as otel_mod
    from tests.web_admin._fixtures import admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "2")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    monkeypatch.setattr(otel_mod, "_sse_connections_cache", {})

    app = admin_app(_SizedPool(max_size=4, size=1, idle=1), schema="taskq")

    # Three pre-first-chunk aborts exceed both the global limit (2) and the
    # pool LISTEN limit (max_size // 2 == 2).
    for _ in range(3):
        await _abort_before_first_chunk(app, "/sse/queues")

    # Both budgets must remain full: two concurrent streams are admitted
    # simultaneously (catching even a single leaked permit), and no stale
    # open-connection gauge entries remain after they close.
    hold = asyncio.Event()
    opened_1 = asyncio.Event()
    opened_2 = asyncio.Event()
    t1 = asyncio.create_task(
        _open_stream_status(app, "/sse/queues", hold_until=hold, opened=opened_1)
    )
    t2 = asyncio.create_task(
        _open_stream_status(app, "/sse/jobs", hold_until=hold, opened=opened_2)
    )
    try:
        await asyncio.wait_for(asyncio.gather(opened_1.wait(), opened_2.wait()), timeout=2.0)
    finally:
        hold.set()
        statuses = await asyncio.wait_for(asyncio.gather(t1, t2), timeout=2.0)
    assert statuses == [200, 200], (
        f"pre-first-chunk disconnects leaked SSE or LISTEN capacity: {statuses}"
    )

    assert otel_mod._sse_connections_cache == {}  # pyright: ignore[reportPrivateUsage]  # Why: confirms open-connection gauge decremented on every aborted request.


async def test_sibling_admin_sse_streams_release_slots_on_pre_first_chunk_abort_and_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sibling admin SSE endpoints (flow progress EventSourceResponse and
    workflow-run StreamingResponse) must release permits on HEAD and on
    pre-first-chunk ASGI disconnects."""
    import httpx

    from taskq._ids import new_uuid
    from tests.web_admin._fixtures import admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    pool = _SizedPool(max_size=2, size=1, idle=1)
    pool.scripts["SELECT 1 FROM"] = 1
    app = admin_app(pool, schema="taskq")
    run_id = new_uuid()

    # 1. HEAD on EventSourceResponse (/api/flow/{id}/progress/stream) short-circuits
    #    without iterating its body generator; both SSE and LISTEN slots must still release.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        head_resp = await client.head(f"/api/flow/{run_id}/progress/stream")
        assert head_resp.status_code == 200

    assert await asyncio.wait_for(_open_stream_status(app, "/sse/queues"), timeout=2.0) == 200, (
        "HEAD on flow_progress_stream leaked global SSE or pool LISTEN capacity"
    )

    # 2. Pre-first-chunk abort on /api/flow/{id}/progress/stream must release both slots.
    await _abort_before_first_chunk(app, f"/api/flow/{run_id}/progress/stream")
    assert await asyncio.wait_for(_open_stream_status(app, "/sse/queues"), timeout=2.0) == 200, (
        "pre-first-chunk abort on flow_progress_stream leaked SSE or LISTEN capacity"
    )

    # 3. Pre-first-chunk abort on /api/runs/{id}/stream must release the global SSE slot.
    await _abort_before_first_chunk(app, f"/api/runs/{run_id}/stream")
    assert await asyncio.wait_for(_open_stream_status(app, "/sse/queues"), timeout=2.0) == 200, (
        "pre-first-chunk abort on workflow run_stream leaked global SSE capacity"
    )

    # 4. HEAD on the two StreamingResponse endpoints short-circuits the body
    #    (the base class would stream it forever, wedging the permits until
    #    the client hangs up); the SSE — and on /sse/{topic} the pool LISTEN —
    #    permits must still release, or the follow-up stream 503s.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        head_state_feed = await client.head("/sse/queues")
        assert head_state_feed.status_code == 200
        head_run_stream = await client.head(f"/api/runs/{run_id}/stream")
        assert head_run_stream.status_code == 200
    assert await asyncio.wait_for(_open_stream_status(app, "/sse/queues"), timeout=2.0) == 200, (
        "HEAD on the StreamingResponse endpoints leaked global SSE or pool LISTEN capacity"
    )


async def test_pool_rotation_preserves_listen_budget_across_live_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rotating app.state.taskq_pg_pool to a new pool with the same max_size
    must not mint a second LISTEN semaphore while surviving streams still hold
    permits (which would exceed max_size // 2 once they reconnect)."""
    import httpx

    from tests.web_admin._fixtures import admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "10")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    monkeypatch.setattr(_sse_mod, "_RECONNECT_BACKOFF_INITIAL", 0.005)
    monkeypatch.setattr(_sse_mod, "_RECONNECT_BACKOFF_MAX", 0.01)

    app = admin_app(_SizedPool(max_size=4, size=1, idle=1), schema="taskq")
    hold = asyncio.Event()
    opened_1 = asyncio.Event()
    opened_2 = asyncio.Event()

    t1 = asyncio.create_task(
        _open_stream_status(app, "/sse/queues", hold_until=hold, opened=opened_1)
    )
    t2 = asyncio.create_task(
        _open_stream_status(app, "/sse/jobs", hold_until=hold, opened=opened_2)
    )
    try:
        await asyncio.wait_for(asyncio.gather(opened_1.wait(), opened_2.wait()), timeout=2.0)

        # Rotate the live pool to a replacement with the same max_size (limit=2).
        app.state.taskq_pg_pool = _SizedPool(max_size=4, size=1, idle=1)

        # Both LISTEN permits are still held by the two live streams; a 3rd
        # stream must fail fast with 503 instead of oversubscribing the new pool.
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            overflow = await client.get("/sse/workers")
            assert overflow.status_code == 503, (
                "pool rotation minted a fresh LISTEN budget while 2 live streams held permits"
            )
            assert overflow.headers.get("retry-after") == "2"
    finally:
        hold.set()
        statuses = await asyncio.wait_for(asyncio.gather(t1, t2), timeout=2.0)
        assert statuses == [200, 200]

    # Once the surviving streams close, the shared LISTEN budget releases cleanly.
    reopened = await asyncio.wait_for(_open_stream_status(app, "/sse/workers"), timeout=2.0)
    assert reopened == 200


def _flow_progress_frames_double(
    monkeypatch: pytest.MonkeyPatch,
    *,
    hold_first: bool = False,
) -> Callable[[], Any]:
    """Replace the flow progress stream's bounded poll with a stub double.

    Every stream yields one frame and completes, except the first when
    *hold_first* is set: it keeps yielding frames until its client
    disconnects (a live stream holding its LISTEN permit). Returns a
    zero-argument callable counting the streams the route served."""
    import taskq.workflows._progress_read as progress_read_mod

    served = {"n": 0}

    async def _frames(
        pool: Any,
        wsql: str,
        *,
        flow_id: Any,
        last_event_id: int,
        listener: Any = None,
        resolve_pool: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        served["n"] += 1
        if hold_first and served["n"] == 1:
            yield {"event": "progress", "id": "1", "data": "{}"}
            await asyncio.Event().wait()  # hold until the client disconnects
        yield {"event": "progress", "id": "2", "data": "{}"}

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _frames)
    return lambda: served["n"]


async def test_flow_progress_stream_degrades_to_polling_loudly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A flow progress stream on a pool with no capacity for a dedicated
    LISTEN connection degrades to bounded polling loudly: the structured
    warning and the degradation counter fire, and no rejection is recorded
    — the stream still serves, so a refusal counter would misread a
    slowdown as a refusal."""
    import httpx
    import structlog.testing

    import taskq.web._sse_limit as sse_limit_mod
    from tests.web_admin._fixtures import admin_app

    served = _flow_progress_frames_double(monkeypatch)
    degradations: list[tuple[str, str]] = []
    rejections: list[tuple[str, str]] = []
    monkeypatch.setattr(
        sse_limit_mod,
        "record_sse_listen_degraded",
        lambda topic, *, reason: degradations.append((topic, reason)),
    )
    monkeypatch.setattr(
        sse_limit_mod,
        "record_sse_rejection",
        lambda surface, topic, **_: rejections.append((surface, topic)),
    )

    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "10")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    # Saturated (size at max_size, nothing idle): no LISTEN capacity to spare.
    app = admin_app(_SizedPool(max_size=4, size=4, idle=0), schema="taskq")

    with structlog.testing.capture_logs() as logs:
        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            from taskq._ids import new_uuid

            response = await client.get(f"/api/flow/{new_uuid()}/progress/stream")

    assert response.status_code == 200
    assert "text/event-stream" in response.headers.get("content-type", "")
    assert served() == 1
    assert degradations == [("flow-progress-stream", "pool_saturated")], (
        f"the degraded stream must count exactly one listen degradation, got {degradations}"
    )
    assert rejections == [], "a degraded stream still serves; no rejection may be counted"
    degraded = [e for e in logs if e["event"] == "admin-sse-listen-degraded-to-polling"]
    assert degraded and degraded[0]["topic"] == "flow-progress-stream"
    assert degraded[0]["reason"] == "pool_saturated"


async def test_flow_progress_stream_holds_its_listen_slot_for_the_streams_life(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flow progress stream's dedicated LISTEN permit is held for the
    stream's life and handed back exactly when it ends: a second
    concurrent stream degrades to polling while the first is live, and a
    stream opened after the first ended takes the LISTEN permit again —
    no second degradation."""
    import httpx

    import taskq.workflows.api._progress_listen as progress_listen_mod
    from tests.web_admin._fixtures import admin_app

    served = _flow_progress_frames_double(monkeypatch, hold_first=True)

    class _IdleProgressListener:
        """A listener double: the pin is the LISTEN permit's lifecycle, not
        the pump's (the real listener has its own coverage)."""

        def __init__(self, *args: object, **kwargs: object) -> None:
            return None

        async def start(self) -> None:
            return None

        async def stop(self) -> None:
            return None

    monkeypatch.setattr(progress_listen_mod, "ProgressListener", _IdleProgressListener)

    degradations: list[str] = []
    import taskq.web._sse_limit as sse_limit_mod

    monkeypatch.setattr(
        sse_limit_mod,
        "record_sse_listen_degraded",
        lambda topic, *, reason: degradations.append(reason),
    )

    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "10")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    # max_size=2 -> a LISTEN budget of exactly one permit.
    app = admin_app(_SizedPool(max_size=2, size=1, idle=1), schema="taskq")
    from taskq._ids import new_uuid

    path = f"/api/flow/{new_uuid()}/progress/stream"
    hold = asyncio.Event()
    opened = asyncio.Event()
    first = asyncio.create_task(_open_stream_status(app, path, hold_until=hold, opened=opened))
    try:
        await asyncio.wait_for(opened.wait(), timeout=2.0)

        # The live stream holds the sole LISTEN permit: a concurrent stream
        # must degrade rather than oversubscribe the pool.
        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            degraded = await client.get(path)
            assert degraded.status_code == 200
        assert degradations == ["listen_cap"], (
            f"the concurrent stream must degrade on the held LISTEN budget, got {degradations}"
        )
    finally:
        hold.set()
        assert await asyncio.wait_for(first, timeout=2.0) == 200

    # The ended stream handed its permit back: the next stream takes the
    # LISTEN budget again instead of degrading a second time.
    async with (
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        admitted = await client.get(path)
    assert admitted.status_code == 200
    assert served() == 3
    assert degradations == ["listen_cap"], "the reclaimed LISTEN permit must serve the next stream"


async def test_flow_progress_stream_terminates_when_the_bounded_pool_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the bounded poll behind the flow progress stream cannot check a
    connection out (BoundedPool's 503), the stream terminates with a
    warning instead of spinning on keepalives forever, and hands its SSE
    permit back — the next stream is admitted."""
    import httpx
    import structlog.testing
    from fastapi import HTTPException

    import taskq.workflows._progress_read as progress_read_mod
    from tests.web_admin._fixtures import admin_app

    async def _pool_exhausted(
        pool: Any,
        wsql: str,
        *,
        flow_id: Any,
        last_event_id: int,
        listener: Any = None,
        resolve_pool: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        raise HTTPException(status_code=503, detail="pool exhausted")
        yield  # pragma: no cover  # Why: the double raises before the first frame; the yield makes it the generator the route awaits.

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _pool_exhausted)

    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    app = admin_app(_SizedPool(max_size=4, size=4, idle=0), schema="taskq")
    from taskq._ids import new_uuid

    path = f"/api/flow/{new_uuid()}/progress/stream"
    with structlog.testing.capture_logs() as logs:
        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            terminated = await client.get(path)
            assert terminated.status_code == 200
            assert terminated.text == "", (
                "the exhausted-pool stream must end without frames, not hang"
            )

            # The terminated stream handed its (sole) SSE permit back.
            admitted = await client.get(path)
            assert admitted.status_code == 200, (
                f"the pool-exhausted stream leaked its SSE permit; follow-up got "
                f"{admitted.status_code}"
            )

    assert any(e["event"] == "flow-progress-stream-pool-exhausted" for e in logs), (
        "the pool-exhausted termination must warn, never spin silently"
    )


# ── The dedicated stream pool: LISTEN isolation, rotation, and reads ────


class _GatedStreamPool(_SizedPool):
    """A sized pool that records closes and can hold admitted streams open."""

    def __init__(self, *, max_size: int, size: int = 1, idle: int = 1) -> None:
        super().__init__(max_size=max_size, size=size, idle=idle)
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1


def _hold_open_generators(monkeypatch: pytest.MonkeyPatch) -> tuple[asyncio.Event, asyncio.Event]:
    """Replace both admin SSE generators with streams that park until released.

    Returns ``(two_open, release)``: the first fires once two streams are being
    served, the second lets them finish (each releases its own lease, exactly
    as the real generators' ``finally`` does)."""
    two_open = asyncio.Event()
    release = asyncio.Event()
    active = 0

    async def _gated_gen(
        semaphore: asyncio.Semaphore | SlotLease,
        resolve_pool: Callable[[], object | None],
        schema: str | None,
        session_verifier: Callable[[], object] | None = None,
        topic: str = "",
        admin_ready: Callable[[], bool] | None = None,
    ) -> AsyncIterator[str]:
        nonlocal active
        try:
            active += 1
            if active >= 2:
                two_open.set()
            yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
            await release.wait()
        finally:
            semaphore.release()

    monkeypatch.setattr(_sse_mod, "_sse_generator", _gated_gen)
    monkeypatch.setattr(_sse_mod, "_holds_generator", _gated_gen)
    return two_open, release


async def test_a_dedicated_stream_pool_carries_the_admin_listen_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A host-supplied ``stream_pool`` moves the admin SSE feeds' LISTEN
    connections off the primary pool and onto its own whole ``max_size``
    budget: two streams are admitted on a ``max_size=2`` dedicated pool while
    the primary pool is saturated (where shared mode refuses every LISTEN
    stream outright), pages still render on the primary pool, the permits come
    back when the streams close, and the host's pool is never closed."""
    import httpx

    from tests.web_admin._fixtures import admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "50")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    two_open, release = _hold_open_generators(monkeypatch)

    primary = _GatedStreamPool(max_size=4, size=4, idle=0)  # saturated: no LISTEN headroom
    dedicated = _GatedStreamPool(max_size=2, size=1, idle=1)
    app = admin_app(primary, schema="taskq", stream_pool=dedicated)
    assert app.state.taskq_stream_pool is dedicated
    assert app.state.taskq_pg_pool is primary

    shared_app = admin_app(_GatedStreamPool(max_size=4, size=4, idle=0), schema="taskq")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=shared_app), base_url="http://test"
    ) as shared_client:
        shared = await shared_client.get("/sse/queues")
    assert shared.status_code == 503, "the saturated primary pool has no shared LISTEN headroom"

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            t1 = asyncio.create_task(client.get("/sse/queues"))
            t2 = asyncio.create_task(client.get("/sse/jobs"))
            await asyncio.wait_for(two_open.wait(), timeout=2.0)

            # The dedicated pool's whole max_size (2) is the LISTEN budget: a
            # third stream is refused, and the refusal is the LISTEN cap rather
            # than the saturated primary pool.
            third = await client.get("/sse/workers")
            assert third.status_code == 503
            assert third.headers.get("retry-after") == "2"

            # Page renders keep serving from the saturated primary pool while
            # the dedicated LISTEN streams are live: the budgets are separate.
            page = await client.get("/queues")
            assert page.status_code == 200

            release.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert (r1.status_code, r2.status_code) == (200, 200)

            # The permits returned: a fresh stream is admitted again.
            reopened = await client.get("/sse/workers")
            assert reopened.status_code == 200
    finally:
        release.set()

    assert dedicated.close_calls == 0, "the admin must never close the host's stream pool"
    assert primary.close_calls == 0


async def test_manual_taskq_stream_pool_wiring_gets_full_listen_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual ``app.state.taskq_stream_pool`` wiring (without
    ``setup_admin_state``) resolves the dedicated pool with its full
    ``max_size`` LISTEN budget, while an un-namespaced ``app.state.stream_pool``
    is ignored rather than half-budgeted."""
    import httpx
    from fastapi import FastAPI

    from taskq.settings import TaskQSettings
    from taskq.web.admin import create_router

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "50")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    two_open, release = _hold_open_generators(monkeypatch)

    saturated_primary = _GatedStreamPool(max_size=4, size=4, idle=0)
    dedicated = _GatedStreamPool(max_size=2, size=1, idle=1)

    bundle = create_router(saturated_primary, schema="taskq")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    app.state.pg_pool = saturated_primary
    app.state.schema = "taskq"
    app.state.settings = TaskQSettings.load()
    app.state.templates = bundle.templates
    app.state.base_path = ""
    # Un-namespaced stream_pool must be ignored (falls back to saturated primary -> 503).
    app.state.stream_pool = dedicated
    app.include_router(bundle.router)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        unnamespaced = await client.get("/sse/queues")
        assert unnamespaced.status_code == 503, (
            "an un-namespaced app.state.stream_pool must not be captured by the admin SSE route"
        )

        # Switching to the canonical namespaced attribute grants the full max_size (2) budget.
        app.state.taskq_stream_pool = dedicated
        try:
            t1 = asyncio.create_task(client.get("/sse/queues"))
            t2 = asyncio.create_task(client.get("/sse/jobs"))
            await asyncio.wait_for(two_open.wait(), timeout=2.0)

            third = await client.get("/sse/workers")
            assert third.status_code == 503
            assert third.headers.get("retry-after") == "2"

            release.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert (r1.status_code, r2.status_code) == (200, 200)
        finally:
            release.set()


class _StubWorkflowReadDatabase:
    """One stub database: the object whose identity names it, the checkout a
    ``bounded()`` wrapper drives, and the reads it answers (matched by
    *statement object* against the real
    :class:`~taskq.workflows._sql.WorkflowSql`, so a query rewrite cannot
    silently route a read to the wrong answer here)."""

    def __init__(
        self,
        wsql: Any,
        *,
        nodes: list[dict[str, Any]] | None = None,
        events: list[dict[str, Any]] | None = None,
        oldest: int | None = None,
    ) -> None:
        self._wsql = wsql
        self._nodes = nodes or []
        self._events = events or []
        self._oldest = oldest
        self.acquire_calls = 0
        self.replay_cursors: list[int] = []

    def acquire(self, timeout: float | None = None) -> Any:  # the raw pool's own signature
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _checkout() -> AsyncGenerator[_StubWorkflowReadDatabase]:
            self.acquire_calls += 1
            yield self

        return _checkout()

    async def fetch(self, query: Any, *args: Any) -> list[dict[str, Any]]:
        if query is self._wsql.workflow_nodes:
            return self._nodes
        if query is self._wsql.progress_state_read_run:
            return []
        if query is self._wsql.progress_replay_run:
            self.replay_cursors.append(int(args[0]))
            return self._events
        raise AssertionError(f"unscripted progress read: {query!r}")

    async def fetchval(self, query: Any, *args: Any) -> int | None:
        if query is self._wsql.progress_ring_oldest_run:
            return self._oldest
        raise AssertionError(f"unscripted progress read: {query!r}")


async def test_the_progress_stream_resolves_the_pool_for_its_initial_display() -> None:
    """A rotation before the body's first iteration must use the live pool and
    reset a reconnect cursor that belongs to the replaced pool's sequence space."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    replaced = _StubWorkflowReadDatabase(wsql, nodes=[{"id": "old-node", "status": "running"}])
    live = _StubWorkflowReadDatabase(
        wsql,
        nodes=[{"id": "live-node", "status": "running"}],
        events=[
            {
                "seq": 1,
                "node_id": "live-node",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 10},
                "emitted_at": None,
            }
        ],
    )
    gen = progress_stream_generator(
        bounded(replaced),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        last_event_id=5,
        resolve_pool=lambda: bounded(live),  # pyright: ignore[reportArgumentType]  # Why: as above.
    )
    try:
        first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)

        assert (first["event"], first["id"]) == ("display", "0")
        assert "live-node" in first["data"]
        assert replaced.acquire_calls == 0, "the initial display used the replaced pool"

        replayed = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert (replayed["event"], replayed["id"]) == ("progress", "1")
        assert live.replay_cursors == [0], "the replacement inherited the old pool's cursor"
    finally:
        await gen.aclose()


async def test_the_progress_stream_ends_when_its_listener_has_stopped() -> None:
    """If the dedicated LISTEN pool dies while primary reads stay healthy, the
    listener's bounded exit ends the whole stream instead of leaving it polling
    forever with its LISTEN lease still held."""
    from unittest.mock import AsyncMock, MagicMock

    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.api._progress_listen import ProgressListener
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    database = _StubWorkflowReadDatabase(wsql)
    stream_pool = MagicMock()
    stream_pool.acquire = AsyncMock(
        side_effect=asyncpg.exceptions.InterfaceError("the stream pool is closed")
    )
    listener = ProgressListener(
        stream_pool,
        "taskq",
        flow_id=flow_id,
        max_consecutive_failures=1,
        wsql=wsql,
    )
    await listener.start()
    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        poll_s=0.01,
        listener=listener,
    )
    try:
        first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert first["event"] == "display"
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(gen.__anext__(), timeout=1.0)
    finally:
        await gen.aclose()
        await listener.stop()


async def test_the_progress_stream_rebuilds_its_display_and_cursor_on_pool_replacement() -> None:
    """A replacement pool (a credential rotation, or a failover target) answers
    from its own database: the stream re-emits the ``display`` frame with the
    cursor reset to 0 before the tail resumes, and stops acquiring from the old
    pool. A cursor carried over would name a seq the new database never had."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    database_a = _StubWorkflowReadDatabase(
        wsql,
        nodes=[{"id": "node-a", "status": "running"}],
        events=[
            {
                "seq": 6,
                "node_id": "node-a",
                "flow_id": str(flow_id),
                "class": "auto",
                "kind": "wf.node.terminal",
                "payload": {"outcome": "succeeded"},
                "emitted_at": None,
            }
        ],
    )
    database_b = _StubWorkflowReadDatabase(
        wsql,
        nodes=[{"id": "node-b", "status": "pending"}],
        events=[
            {
                "seq": 1,
                "node_id": "node-b",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 10},
                "emitted_at": None,
            }
        ],
    )
    current = [database_a]
    stop = asyncio.Event()

    def _resolve() -> Any:
        # The production shape: the live resolver builds a fresh bounded wrapper
        # around the current raw pool on every call, so a wrapper's identity
        # says nothing about which database the read targets.
        return bounded(current[0])

    gen = progress_stream_generator(
        _resolve(),
        wsql,
        flow_id=flow_id,
        last_event_id=5,
        poll_s=0.01,
        stop=stop,
        resolve_pool=_resolve,
    )
    try:
        first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert (first["event"], first["id"]) == ("display", "5")
        replayed = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert (replayed["event"], replayed["id"]) == ("progress", "6")

        # The next poll re-resolves a *fresh* bounded wrapper around the same
        # database: a wrapper is not a new pool, so the tail continues instead
        # of the display frame restarting.
        same_database = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert same_database["event"] == "progress", (
            "a fresh wrapper around the same pool re-sent the display frame"
        )

        acquires_at_rotation = database_a.acquire_calls
        current[0] = database_b
        redisplayed = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert (redisplayed["event"], redisplayed["id"]) == ("display", "0"), (
            "a replacement pool must re-send the display frame with its own fresh cursor"
        )
        assert "node-b" in redisplayed["data"], "the display frame must come from the new pool"

        # The next replay read starts over at the new pool's own baseline: the
        # old cursor (6) never governed the replacement's seq space.
        next_frame = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert next_frame["event"] == "progress"
        assert database_b.replay_cursors[0] == 0, (
            f"the replacement pool was read at cursor {database_b.replay_cursors[0]}, "
            "not its own baseline"
        )
        assert database_a.acquire_calls == acquires_at_rotation, (
            "the stream kept reading the replaced pool"
        )
    finally:
        stop.set()
        await gen.aclose()


def _capture_flow_progress_wiring(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[tuple[Any, Any]], list[tuple[Any, Any]]]:
    """Replace the flow progress stream's LISTEN consumer and poll machine with
    recorders returning ``(listener_calls, generator_calls)``.

    Each entry is ``(pool, resolve_pool)`` as the route supplied it — the two
    ends whose pools must differ under a dedicated ``stream_pool``."""
    import taskq.workflows._progress_read as progress_read_mod
    import taskq.workflows.api._progress_listen as progress_listen_mod

    listener_calls: list[tuple[Any, Any]] = []
    generator_calls: list[tuple[Any, Any]] = []

    class _RecordingListener:
        def __init__(self, pool: Any, schema: str, **kwargs: Any) -> None:
            listener_calls.append((pool, kwargs.get("resolve_pool")))

        async def start(self) -> None:
            return None

        async def stop(self) -> None:
            return None

    async def _one_frame(
        pool: Any,
        wsql: Any,
        *,
        flow_id: Any,
        last_event_id: int,
        listener: Any = None,
        resolve_pool: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        generator_calls.append((pool, resolve_pool))
        yield {"event": "progress", "id": "1", "data": "{}"}

    monkeypatch.setattr(progress_listen_mod, "ProgressListener", _RecordingListener)
    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _one_frame)
    return listener_calls, generator_calls


async def test_the_flow_progress_stream_splits_its_listen_transport_from_its_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With a dedicated ``stream_pool`` the LISTEN consumer is that pool's
    (its ``max_size`` is the whole LISTEN budget, while the saturated primary
    pool could spare no shared LISTEN slot at all) and follows a host swapping
    it; the poll's short-lived reads stay on the primary pool and follow *its*
    rotation instead. Neither pool's rotation moves the other end."""
    from taskq._ids import new_uuid
    from tests.web_admin._fixtures import admin_app

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "10")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    listener_calls, generator_calls = _capture_flow_progress_wiring(monkeypatch)

    primary = _SizedPool(max_size=4, size=4, idle=0)  # no shared LISTEN headroom
    dedicated = _SizedPool(max_size=1, size=1, idle=1)  # dedicated: one LISTEN slot
    replacement_stream = _SizedPool(max_size=1, size=1, idle=1)
    replacement_primary = _SizedPool(max_size=4, size=4, idle=0)
    app = admin_app(primary, schema="taskq", stream_pool=dedicated)

    status = await _open_stream_status(app, f"/api/flow/{new_uuid()}/progress/stream")
    assert status == 200

    assert len(listener_calls) == 1, "the dedicated stream pool owes the LISTEN consumer a budget"
    listener_pool, listener_resolve = listener_calls[0]
    assert listener_pool is dedicated
    assert listener_resolve() is dedicated

    read_pool, read_resolve = generator_calls[0]
    assert read_pool.pool is primary

    # A host swapping its stream pool moves only the LISTEN transport.
    app.state.taskq_stream_pool = replacement_stream
    assert listener_resolve() is replacement_stream
    assert read_resolve().pool is primary

    # A primary-pool rotation moves only the reads.
    app.state.taskq_pg_pool = replacement_primary
    assert read_resolve().pool is replacement_primary
    assert listener_resolve() is replacement_stream


class _QuietRunPool:
    """A pool whose revision and run-root reads both answer no rows.

    Every poll therefore sees the same revision string (``"0"``) on every
    pool, which is exactly the case a replacement pool must not be confused
    with "nothing changed"."""

    def __init__(self) -> None:
        self.acquire_calls = 0
        self.pool = self

    def acquire(self, timeout: float | None = None) -> Any:  # the raw pool's own signature
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _checkout() -> AsyncGenerator[_QuietRunPool]:
            self.acquire_calls += 1
            yield self

        return _checkout()

    async def fetchrow(self, query: str, *args: Any) -> None:
        return None


class _FailingPool:
    """A pool whose every checkout raises *exc* (the failing-boundary double)."""

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc
        self.calls = 0
        self.pool = self

    def acquire(self) -> Any:
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _checkout() -> AsyncGenerator[Any]:
            self.calls += 1
            raise self._exc
            yield  # pragma: no cover

        return _checkout()


@pytest.mark.parametrize(
    "exc",
    [
        asyncpg.exceptions.PostgresConnectionError("connection was closed"),
        asyncpg.exceptions.InterfaceError("connection is closed"),
        TimeoutError(),
        asyncpg.exceptions.CannotConnectNowError("the database system is starting up"),
        asyncpg.exceptions.TooManyConnectionsError("no connection slots"),
    ],
    ids=[
        "connection-lost",
        "interface-error",
        "timeout",
        "cannot-connect-now",
        "too-many-connections",
    ],
)
async def test_the_run_stream_degrades_across_the_postgres_unavailable_family(
    monkeypatch: pytest.MonkeyPatch, exc: BaseException
) -> None:
    """Every member of the Postgres-unavailable family — not just a lost
    connection — degrades with keepalive/backoff and then ends the stream,
    rather than escaping into the ASGI call after the headers are sent."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)
    pool = _FailingPool(exc)
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: the memo under test; a zero TTL disables its sharing so every poll reaches the pool.

    frames: list[str] = []
    async with asyncio.timeout(5.0):
        async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
            pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type bounded pool.
            "taskq",
            new_uuid(),
            0,
            memo=memo,
        ):
            frames.append(frame)

    assert pool.calls == 3, "the stream must stop after the bounded consecutive failures"
    assert frames == [": keepalive\n\n", ": keepalive\n\n"]


async def test_the_run_stream_propagates_a_sql_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SQL bug is not a database outage: a syntax error must reach the
    caller instead of being degraded into keepalives that never end."""
    import asyncpg

    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)
    pool = _FailingPool(asyncpg.exceptions.PostgresSyntaxError("syntax error at or near"))
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    with pytest.raises(asyncpg.exceptions.PostgresSyntaxError):
        async with asyncio.timeout(5.0):
            async for _frame_text in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
                pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type bounded pool.
                "taskq",
                new_uuid(),
                0,
                memo=memo,
            ):
                pass


async def test_the_run_stream_ends_cleanly_when_no_pool_is_live() -> None:
    """A closed client (``AdminPoolUnavailableError``) is terminal for the
    stream: it ends with no frames and no exception escaping into ASGI."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid
    from taskq.web.admin._state import AdminPoolUnavailableError

    pool = _FailingPool(AdminPoolUnavailableError("the TaskQ client is not open"))
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    frames: list[str] = []
    async with asyncio.timeout(5.0):
        async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
            pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type bounded pool.
            "taskq",
            new_uuid(),
            0,
            memo=memo,
        ):
            frames.append(frame)

    assert frames == []


async def test_the_run_stream_refetches_when_the_pool_is_replaced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replacement pool answers from its own database: even with the same
    revision string, the next poll runs a fresh ``fetch_run_view`` (here the
    "run has no rows yet" frame) instead of trusting the old pool's baseline —
    and the replaced pool is not polled again."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)
    pool_a = _QuietRunPool()
    pool_b = _QuietRunPool()
    current = [pool_a]
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    gen = wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
        bounded(pool_a),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        "taskq",
        new_uuid(),
        0,
        memo=memo,
        # The production shape: a fresh bounded wrapper per poll around the live
        # raw pool, so the wrapper's identity never stands for the database's.
        resolve_pool=lambda: bounded(current[0]),  # pyright: ignore[reportArgumentType]  # Why: as above.
    )
    try:
        first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
        assert '"status":"unknown"' in first, "the not-yet-populated run frame"

        # The quiet polls that follow re-resolve a *fresh* bounded wrapper
        # around the same database: a wrapper is not a new pool, so none of
        # them may emit a frame. The rotation lands only after several such
        # polls have completed, so a spurious reset would already have resolved
        # the pending frame.
        acquires_before_rotation = pool_a.acquire_calls
        refreshed_task = asyncio.create_task(gen.__anext__())
        await wait_for_condition(
            lambda: refreshed_task.done() or pool_a.acquire_calls >= acquires_before_rotation + 3,
            description="three quiet polls completed on the unchanged pool",
        )
        assert not refreshed_task.done(), (
            "a fresh wrapper around the same pool restarted the stream's baseline"
        )
        acquires_at_rotation = pool_a.acquire_calls
        current[0] = pool_b
        refreshed = await asyncio.wait_for(refreshed_task, timeout=5.0)
        assert '"seq":2' in refreshed, (
            "the replacement pool's identical revision string suppressed the fresh read"
        )
        assert pool_b.acquire_calls > 0
        assert pool_a.acquire_calls == acquires_at_rotation, (
            "the stream kept polling the replaced pool"
        )
    finally:
        await gen.aclose()


async def test_the_run_stream_wires_a_resolver_that_follows_the_primary_pool_rotation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The route hands the stream a resolver over the live primary pool, not a
    captured one: a credential rotation between polls must move the reads."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid
    from tests.web_admin._fixtures import admin_app

    recorded: dict[str, Any] = {}

    async def _empty_stream(
        pool: Any,
        schema: str,
        run_id: Any,
        cursor: int,
        session_verifier: Any = None,
        *,
        memo: Any,
        resolve_pool: Any = None,
    ) -> AsyncGenerator[str, None]:
        recorded["resolve_pool"] = resolve_pool
        return
        yield  # pragma: no cover  # Why: the double is an async generator; The yield makes it one.

    monkeypatch.setattr(wf_actions, "_stream_generator", _empty_stream)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    primary = _StubPool()
    primary.scripts['SELECT 1 FROM "taskq".jobs'] = 1  # the run-exists probe
    replacement = _StubPool()
    app = admin_app(primary, schema="taskq")

    status = await _open_stream_status(app, f"/api/runs/{new_uuid()}/stream")
    assert status == 200

    resolve = recorded["resolve_pool"]
    assert resolve is not None
    assert resolve().pool is primary

    app.state.taskq_pg_pool = replacement
    assert resolve().pool is replacement


async def test_the_admin_state_feed_connects_its_listen_transport_to_the_live_stream_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The feed's LISTEN transport is the stream pool — the dedicated one when
    the host wired it — and it is re-resolved per (re)connect, so a host
    swapping ``app.state.taskq_stream_pool`` moves the feed while a
    primary-pool rotation (which only serves the reads here) does not."""
    import httpx

    from tests.web_admin._fixtures import admin_app

    primary = _SizedPool(max_size=4, size=1, idle=1)
    dedicated = _SizedPool(max_size=2, size=1, idle=1)
    replacement_stream = _SizedPool(max_size=2, size=1, idle=1)
    replacement_primary = _SizedPool(max_size=4, size=1, idle=1)
    app = admin_app(primary, schema="taskq", stream_pool=dedicated)
    resolved_pools: list[Any] = []

    async def _feed(
        resolve_pool: Callable[[], Any], channel: str, **kwargs: Any
    ) -> AsyncIterator[str]:
        resolved_pools.append(resolve_pool())
        # The host swaps both pools while the stream is live; the reconnect
        # resolves again.
        app.state.taskq_stream_pool = replacement_stream
        app.state.taskq_pg_pool = replacement_primary
        resolved_pools.append(resolve_pool())
        yield '{"job_id":"1","status":"running"}'

    monkeypatch.setattr(_sse_mod, "listen_with_reconnect", _feed)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/sse/queues")

    assert response.status_code == 200
    assert resolved_pools == [dedicated, replacement_stream], (
        "the LISTEN transport must follow the stream pool, never the primary pool"
    )


@pytest.mark.parametrize(
    "exc_type",
    [
        pytest.param(asyncpg.exceptions.InterfaceError, id="closed-pool"),
        pytest.param(AdminPoolUnavailableError, id="closed-client"),
    ],
)
async def test_the_flow_progress_stream_ends_cleanly_when_the_database_goes_away(
    monkeypatch: pytest.MonkeyPatch, exc_type: type[Exception]
) -> None:
    """A database that disappears under a started flow progress stream ends it
    cleanly — no frames, no exception escaping into ASGI after the headers —
    and the stream's SSE permit is handed back for the next one."""
    import httpx
    import structlog.testing

    import taskq.workflows._progress_read as progress_read_mod
    from taskq._ids import new_uuid
    from tests.web_admin._fixtures import admin_app

    async def _failing(
        pool: Any,
        wsql: Any,
        *,
        flow_id: Any,
        last_event_id: int,
        listener: Any = None,
        resolve_pool: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        raise exc_type("the database is gone")
        yield  # pragma: no cover  # Why: the double raises before the first frame; the yield makes it a generator.

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _failing)
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    app = admin_app(_SizedPool(max_size=4, size=4, idle=0), schema="taskq")
    path = f"/api/flow/{new_uuid()}/progress/stream"

    with structlog.testing.capture_logs() as logs:
        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            terminated = await client.get(path)
            assert terminated.status_code == 200
            assert terminated.text == "", "the lost-database stream must end without frames"

            admitted = await client.get(path)
            assert admitted.status_code == 200, (
                f"the ended stream leaked its SSE permit; follow-up got {admitted.status_code}"
            )

    assert any(
        e["event"] in {"flow-progress-stream-no-pool", "flow-progress-stream-degraded"}
        for e in logs
    ), "the clean termination must be visible to the operator, never silent"


@pytest.mark.parametrize(
    ("generator", "expected_frames"),
    [
        pytest.param("_sse_generator", 1, id="state-feed"),
        pytest.param("_holds_generator", 0, id="holds-feed"),
    ],
)
async def test_the_admin_feeds_end_cleanly_when_no_pool_is_live(
    generator: str, expected_frames: int
) -> None:
    """A closed client (or an unbound deferred wiring) discovered after the
    headers are sent ends the feed instead of raising into the ASGI call, and
    the SSE slot is handed back."""
    sem = asyncio.Semaphore(1)
    await sem.acquire()

    def _unavailable_pool() -> None:
        raise AdminPoolUnavailableError("the TaskQ client is not open")

    gen = getattr(_sse_mod, generator)(sem, _unavailable_pool, "taskq")
    frames: list[str] = []
    async with asyncio.timeout(2.0):
        async for frame in gen:
            frames.append(frame)

    assert len(frames) == expected_frames
    assert sem._value == 1  # pyright: ignore[reportPrivateUsage]  # Why: no public API reads a semaphore's permit count; the release pin needs it.

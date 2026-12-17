"""Tests for ``taskq.web.admin.sse`` (the state/holds feeds) and shared SSE/LISTEN budgets.

Covers the ``/sse/{topic}`` state and holds feeds, the global SSE cap, the
pool-aware LISTEN budget (shared and host-dedicated pools), per-reconnect pool
rotation, rebuilt-bundle schema changes, and ``AdminPoolUnavailableError``
end-of-stream behaviour. Workflow progress and run-state stream tests live in
``test_workflow_streams.py``.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import taskq.web._sse_limit as _sse_limit_mod
import taskq.web.admin.sse as _sse_mod
from taskq.web._sse_limit import ADMIN_SSE_BUDGET_KEY, SlotLease
from taskq.web.admin import AdminPoolUnavailableError, create_router
from taskq.web.admin.sse import _sse_generator
from tests._sse_asgi import (
    abort_before_first_chunk as _abort_before_first_chunk,
)
from tests._sse_asgi import (
    open_sse_stream as _open_stream_status,
)

from . import _SizedPool, _StubPool

# Signature mirrors taskq.web.admin.sse._sse_generator exactly - a double that
# outlives the real signature stops standing in for anything.
pytestmark = [pytest.mark.fastapi]

# Generous barrier timeout for in-process ASGI stream setup: healthy runs finish
# in milliseconds, while a 2-vCPU CI runner under xdist co-tenancy can stall for
# more than 2s before scheduling two concurrent httpx ASGI tasks.
_SSE_BARRIER_TIMEOUT_S: float = 10.0


async def _drain_stream_tasks(release: asyncio.Event, *tasks: asyncio.Task[Any]) -> None:
    """Release and settle background stream tasks so failures never leak them."""
    release.set()
    pending = [task for task in tasks if not task.done()]
    if not pending:
        return
    try:
        await asyncio.wait_for(
            asyncio.gather(*pending, return_exceptions=True),
            timeout=_SSE_BARRIER_TIMEOUT_S,
        )
    except TimeoutError:
        for task in pending:
            if not task.done():
                task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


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


# ── SSE endpoint: the holds feed rides the workflow surface ────────────


async def test_a_disabled_holds_topic_is_a_404_that_takes_no_pool_or_sse_permit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A workflows-disabled mount registers no hold feed, so ``/sse/holds``
    refuses as absent (404) rather than opening a stream that ends at once.
    The refusal precedes every pool checkout (a pool whose checkouts all fail
    still answers 404) and every permit (the one-permit budget below is still
    there for a topic that exists). An unknown topic keeps its own 400."""
    import httpx

    from tests.web_admin._fixtures import AlwaysExhaustedPool, admin_app

    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_mod, "_sse_generator", _finite_sse_generator)

    semaphore = _sse_limit_mod._semaphore(ADMIN_SSE_BUDGET_KEY, 1)  # pyright: ignore[reportPrivateUsage]  # Why: holding the sole permit makes any disabled-topic acquisition observable as a 503.
    await semaphore.acquire()
    try:
        exhausted = AlwaysExhaustedPool()
        unavailable = admin_app(exhausted, schema="taskq", enable_workflows=False)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=unavailable), base_url="http://test"
        ) as client:
            assert (await client.get("/sse/holds")).status_code == 404
        assert exhausted.timeouts == [], "the disabled topic must not check out PostgreSQL"

        unavailable.state.taskq_pg_pool = None
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=unavailable), base_url="http://test"
        ) as client:
            assert (await client.get("/sse/holds")).status_code == 404

        app = admin_app(_StubPool(), schema="taskq", enable_workflows=False)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            refused = await client.get("/sse/holds")
            assert refused.status_code == 404
            assert "TASKQ_ADMIN_UI_WORKFLOWS_ENABLED" in refused.json()["detail"]
            assert (await client.get("/sse/bogus_topic")).status_code == 400
    finally:
        semaphore.release()
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]

    # The released permit still serves a topic that exists (the SSE drive
    # helper owns the library's watcher lifecycle).
    assert await _open_stream_status(app, "/sse/jobs") == 200


@pytest.mark.parametrize(
    ("override", "expected_status"),
    [
        pytest.param(None, 404, id="settings-disabled"),
        pytest.param(True, 200, id="explicit-enable-overrides-settings"),
    ],
)
def test_holds_topic_follows_the_resolved_workflow_setting(
    monkeypatch: pytest.MonkeyPatch,
    make_app: Callable[..., Any],
    override: bool | None,
    expected_status: int,
) -> None:
    """The environment switch and its explicit override reach the SSE vocabulary."""
    _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setenv("TASKQ_ADMIN_UI_WORKFLOWS_ENABLED", "false")
    monkeypatch.setattr(_sse_mod, "_holds_generator", _finite_sse_generator)
    try:
        client = make_app(enable_workflows=override)
        assert client.get("/sse/holds").status_code == expected_status
    finally:
        _sse_limit_mod._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]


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
            try:
                await asyncio.wait_for(started.wait(), timeout=_SSE_BARRIER_TIMEOUT_S)

                # Third stream on a DIFFERENT topic must fail fast with 503.
                overflow = await client.get("/sse/workers")
                assert overflow.status_code == 503
                assert overflow.headers.get("retry-after") == "2"

                # Release the two open streams; slots must return cleanly.
                release_gate.set()
                r1, r2 = await asyncio.gather(t1, t2)
                assert r1.status_code == 200
                assert r2.status_code == 200
            finally:
                await _drain_stream_tasks(release_gate, t1, t2)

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
            try:
                await asyncio.wait_for(two_open.wait(), timeout=_SSE_BARRIER_TIMEOUT_S)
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
            finally:
                await _drain_stream_tasks(release_gate, t1, t2)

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
        await asyncio.wait_for(
            asyncio.gather(opened_1.wait(), opened_2.wait()), timeout=_SSE_BARRIER_TIMEOUT_S
        )
    finally:
        hold.set()
        statuses = await asyncio.wait_for(asyncio.gather(t1, t2), timeout=_SSE_BARRIER_TIMEOUT_S)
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

    assert (
        await asyncio.wait_for(
            _open_stream_status(app, "/sse/queues"), timeout=_SSE_BARRIER_TIMEOUT_S
        )
        == 200
    ), "HEAD on flow_progress_stream leaked global SSE or pool LISTEN capacity"

    # 2. Pre-first-chunk abort on /api/flow/{id}/progress/stream must release both slots.
    await _abort_before_first_chunk(app, f"/api/flow/{run_id}/progress/stream")
    assert (
        await asyncio.wait_for(
            _open_stream_status(app, "/sse/queues"), timeout=_SSE_BARRIER_TIMEOUT_S
        )
        == 200
    ), "pre-first-chunk abort on flow_progress_stream leaked SSE or LISTEN capacity"

    # 3. Pre-first-chunk abort on /api/runs/{id}/stream must release the global SSE slot.
    await _abort_before_first_chunk(app, f"/api/runs/{run_id}/stream")
    assert (
        await asyncio.wait_for(
            _open_stream_status(app, "/sse/queues"), timeout=_SSE_BARRIER_TIMEOUT_S
        )
        == 200
    ), "pre-first-chunk abort on workflow run_stream leaked global SSE capacity"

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
    assert (
        await asyncio.wait_for(
            _open_stream_status(app, "/sse/queues"), timeout=_SSE_BARRIER_TIMEOUT_S
        )
        == 200
    ), "HEAD on the StreamingResponse endpoints leaked global SSE or pool LISTEN capacity"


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
    # The stub pool cannot carry a LISTEN connection, so the state feed's
    # retries fail and, at the shipped bound, the stream gives up and releases
    # its permits within milliseconds. This test is about the budget key
    # outliving a pool rotation, not about the give-up policy, so the retries
    # are kept alive for the test's duration instead of racing them.
    monkeypatch.setattr(_sse_mod, "MAX_STREAM_CONSECUTIVE_FAILURES", 10_000)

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
        await asyncio.wait_for(
            asyncio.gather(opened_1.wait(), opened_2.wait()), timeout=_SSE_BARRIER_TIMEOUT_S
        )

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
        statuses = await asyncio.wait_for(asyncio.gather(t1, t2), timeout=_SSE_BARRIER_TIMEOUT_S)
        assert statuses == [200, 200]

    # Once the surviving streams close, the shared LISTEN budget releases cleanly.
    reopened = await asyncio.wait_for(
        _open_stream_status(app, "/sse/workers"), timeout=_SSE_BARRIER_TIMEOUT_S
    )
    assert reopened == 200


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
            try:
                await asyncio.wait_for(two_open.wait(), timeout=_SSE_BARRIER_TIMEOUT_S)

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
            finally:
                await _drain_stream_tasks(release, t1, t2)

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
        t1 = asyncio.create_task(client.get("/sse/queues"))
        t2 = asyncio.create_task(client.get("/sse/jobs"))
        try:
            await asyncio.wait_for(two_open.wait(), timeout=_SSE_BARRIER_TIMEOUT_S)

            third = await client.get("/sse/workers")
            assert third.status_code == 503
            assert third.headers.get("retry-after") == "2"

            release.set()
            r1, r2 = await asyncio.gather(t1, t2)
            assert (r1.status_code, r2.status_code) == (200, 200)
        finally:
            await _drain_stream_tasks(release, t1, t2)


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
    # Verify permit release behaviorally: acquiring the sole permit succeeds immediately.
    await asyncio.wait_for(sem.acquire(), timeout=0.1)
    sem.release()


@pytest.mark.parametrize("topic", ["queues", "holds"])
async def test_open_admin_feeds_terminate_cleanly_when_rebuilt_bundle_changes_schema(
    monkeypatch: pytest.MonkeyPatch,
    topic: str,
) -> None:
    """When ``setup_admin_state`` installs a rebuilt bundle with a different
    schema, open state and holds SSE feeds terminate cleanly instead of staying
    open on the retired schema's channel, release their SSE and LISTEN permits,
    and never attach to the replacement pool on the retired schema."""
    from fastapi import FastAPI

    from taskq.web.admin import setup_admin_state

    class _ListenConn:
        def __init__(self, *, closed: asyncio.Event) -> None:
            self._closed = closed
            self.listened: list[str] = []

        async def execute(self, sql: str, *args: object) -> None:
            self.listened.append(sql)

        async def add_listener(self, channel: str, cb: object) -> None:
            return None

        async def remove_listener(self, channel: str, cb: object) -> None:
            return None

        async def fetch(self, sql: str, *args: object) -> list[dict[str, Any]]:
            return []

        def is_closed(self) -> bool:
            return self._closed.is_set()

    class _ListenPool(_SizedPool):
        def __init__(self, *, max_size: int = 2) -> None:
            super().__init__(max_size=max_size, size=1, idle=1)
            self.closed_flag = asyncio.Event()
            self.acquired = asyncio.Event()
            self.acquire_count = 0

        async def acquire(self, timeout: float | None = None) -> _ListenConn:  # type: ignore[override]  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
            self.acquire_count += 1
            self.acquired.set()
            return _ListenConn(closed=self.closed_flag)

        async def release(self, conn: object, timeout: float | None = None) -> None:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.release signature.
            return None

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    monkeypatch.setattr(_sse_mod, "_KEEPALIVE_INTERVAL", 0.05)

    pool_v1 = _ListenPool(max_size=2)
    pool_v2 = _ListenPool(max_size=2)
    bundle_v1 = create_router(pool_v1, schema="schema_one")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    bundle_v2 = create_router(pool_v2, schema="schema_two")  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.

    app = FastAPI()
    setup_admin_state(app, bundle_v1)
    app.include_router(bundle_v1.router)

    hold = asyncio.Event()
    opened = asyncio.Event()
    stream_task = asyncio.create_task(
        _open_stream_status(
            app,
            f"/sse/{topic}",
            hold_until=hold,
            opened=opened,
            timeout=15.0,
        )
    )
    try:
        await asyncio.wait_for(pool_v1.acquired.wait(), timeout=5.0)
        await asyncio.wait_for(opened.wait(), timeout=5.0)

        # Install the rebuilt bundle with a new schema and retire the old pool.
        setup_admin_state(app, bundle_v2)
        pool_v1.closed_flag.set()

        # The open stream must terminate cleanly on its own (hold stays unset),
        # never attaching to pool_v2 for the retired schema.
        status = await asyncio.wait_for(stream_task, timeout=3.0)
        assert status == 200
        assert pool_v2.acquire_count == 0, (
            f"retired {topic} feed attached to the replacement pool on the old schema"
        )

        # Both SSE and LISTEN permits were released: a fresh stream on the
        # rebuilt schema is admitted cleanly.
        reopened = await asyncio.wait_for(_open_stream_status(app, f"/sse/{topic}"), timeout=3.0)
        assert reopened == 200
        assert pool_v2.acquire_count >= 1
    finally:
        hold.set()
        if not stream_task.done():
            stream_task.cancel()
        await asyncio.gather(stream_task, return_exceptions=True)

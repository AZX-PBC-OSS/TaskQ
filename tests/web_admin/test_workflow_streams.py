"""Tests for the workflow progress and run-state SSE streams carried by the admin router.

Covers ``flow_progress_stream``, ``progress_stream_generator``,
``ProgressListener`` degradation to bounded polling, and the workflow run
stream (``/api/runs/{run_id}/stream``): LISTEN-slot reservation and release,
pool-rotation display/cursor rebuilds, split LISTEN vs. primary read pools,
and clean termination on database unavailability.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Callable
from typing import Any

import asyncpg
import pytest
from structlog.testing import capture_logs

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

import taskq.web._sse_limit as _sse_limit_mod
from taskq.testing.assertions import wait_for_condition
from taskq.web.admin import AdminPoolUnavailableError
from tests._sse_asgi import (
    open_sse_stream as _open_stream_status,
)
from tests._sse_asgi import (
    settled_sse_shutdown_watcher,
)

from . import _SizedPool, _StubPool, bounded

pytestmark = [pytest.mark.fastapi]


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
            cursor = int(args[0])
            limit = int(args[2])
            self.replay_cursors.append(cursor)
            return [event for event in self._events if int(event["seq"]) > cursor][:limit]
        raise AssertionError(f"unscripted progress read: {query!r}")

    async def fetchval(self, query: Any, *args: Any) -> int | None:
        if query is self._wsql.progress_ring_oldest_run:
            return self._oldest
        raise AssertionError(f"unscripted progress read: {query!r}")


def _progress_event(seq: int, flow_id: Any) -> dict[str, Any]:
    return {
        "seq": seq,
        "node_id": "node-1",
        "flow_id": str(flow_id),
        "class": "user",
        "kind": "wf.node.progress",
        "payload": {"pct": seq},
        "emitted_at": None,
    }


class _SizedWorkflowReadDatabase(_StubWorkflowReadDatabase):
    """A stub workflow database that also exposes asyncpg's capacity surface.

    The route's LISTEN budget reads ``get_max_size``/``get_size``/
    ``get_idle_size`` off the live pool; a stream on a shared pool takes a
    LISTEN permit only while that pool has headroom."""

    def __init__(
        self,
        wsql: Any,
        *,
        max_size: int = 2,
        size: int = 1,
        idle: int = 1,
        **kwargs: Any,
    ) -> None:
        super().__init__(wsql, **kwargs)
        self._max_size = max_size
        self._size = size
        self._idle = idle

    def get_max_size(self) -> int:
        return self._max_size

    def get_size(self) -> int:
        return self._size

    def get_idle_size(self) -> int:
        return self._idle


class _RevokingWorkflowReadDatabase(_SizedWorkflowReadDatabase):
    """A stub database that revokes the stream's session on its first replay
    read, so the next poll tick deterministically observes the revocation."""

    def __init__(self, wsql: Any, session: dict[str, bool], **kwargs: Any) -> None:
        super().__init__(wsql, **kwargs)
        self.wsql = wsql
        self.session = session

    async def fetch(self, query: Any, *args: Any) -> list[dict[str, Any]]:
        rows = await super().fetch(query, *args)
        if query is self.wsql.progress_replay_run:
            self.session["valid"] = False
        return rows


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
        on_listener_closed: Any = None,
        should_continue: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        served["n"] += 1
        if hold_first and served["n"] == 1:
            yield {"event": "progress", "id": "1", "data": "{}"}
            await asyncio.Event().wait()  # hold until the client disconnects
        yield {"event": "progress", "id": "2", "data": "{}"}

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _frames)
    return lambda: served["n"]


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
        on_listener_closed: Any = None,
        should_continue: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        generator_calls.append((pool, resolve_pool))
        yield {"event": "progress", "id": "1", "data": "{}"}

    monkeypatch.setattr(progress_listen_mod, "ProgressListener", _RecordingListener)
    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _one_frame)
    return listener_calls, generator_calls


def _record_listener_lifecycle(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Replace ``ProgressListener`` with a double recording its lifecycle.

    The real pump has its own coverage; this records ``created``/``started``/
    ``stopped`` so a test can prove the route never opens a LISTEN consumer for
    a refused session, and stops the one it did open on every exit.
    """
    import taskq.workflows.api._progress_listen as progress_listen_mod

    lifecycle: list[str] = []

    class _RecordingListener:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            lifecycle.append("created")
            self.closed = False

        async def start(self) -> None:
            lifecycle.append("started")

        async def wait(self, timeout: float) -> bool:  # noqa: ASYNC109  # Why: mirrors ProgressListener.wait's signature.
            await asyncio.sleep(timeout)
            return False

        async def stop(self) -> None:
            lifecycle.append("stopped")

    monkeypatch.setattr(progress_listen_mod, "ProgressListener", _RecordingListener)
    return lifecycle


def _drive_the_real_generator_at_a_fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the real progress generator but shorten its poll cadence.

    The route passes no ``poll_s`` (production's one second); revocation is
    enforced at the poll tick, so the tests shorten the cadence instead of
    waiting wall-clock seconds for it."""
    import taskq.workflows._progress_read as progress_read_mod

    real_generator = progress_read_mod.progress_stream_generator

    def _fast_poll(*args: Any, **kwargs: Any) -> Any:
        kwargs["poll_s"] = 0.01
        return real_generator(*args, **kwargs)

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _fast_poll)


def _assert_flow_stream_permits_released(app: Any) -> None:
    """Both single-permit budgets must be fully released after teardown."""
    sse_semaphore = _sse_limit_mod._SEMAPHORES[(_sse_limit_mod.ADMIN_SSE_BUDGET_KEY, 1)]  # pyright: ignore[reportPrivateUsage]  # Why: the budget's permit count is the release the assertion names, and it has no public reader.
    assert sse_semaphore.locked() is False, "the ended stream leaked its SSE permit"
    listen_limit, listen_semaphore = app.state.taskq_listen_budget
    assert (listen_limit, listen_semaphore.locked()) == (1, False), (
        "the ended stream leaked its LISTEN permit"
    )


_SESSION_DENIAL_EVENTS = (
    "flow-progress-session-revoked",
    "flow-progress-session-recheck-timeout",
    "wf-run-sse-session-revoked",
    "wf-run-sse-session-recheck-timeout",
    "sse-session-verifier-error",
)


def _assert_one_session_denial(
    logs: list[dict[str, Any]],
    *,
    expected_event: str,
    stream_phase: str,
    surface_field: str = "flow_id",
) -> None:
    """Exactly one verifier-denial line, of the outcome's own kind.

    The gate owns denial logging, so a revocation, a re-check timeout, and a
    verifier crash are mutually exclusive events: two of them for one denial
    is the contradictory double-report this test module guards against.
    """
    denials = [entry for entry in logs if entry["event"] in _SESSION_DENIAL_EVENTS]
    assert [entry["event"] for entry in denials] == [expected_event], (
        f"one denial must be named once, as {expected_event!r}, got {denials!r}"
    )
    assert denials[0]["stream_phase"] == stream_phase
    assert denials[0][surface_field], f"the denial must name the stream it ended: {denials[0]!r}"
    if expected_event == "sse-session-verifier-error":
        assert denials[0]["log_level"] == "error"
        assert denials[0]["error_type"] == "RuntimeError", (
            f"the crash must keep its cause, got {denials[0]!r}"
        )


# ── Flow progress stream: LISTEN degradation, leases, and poll fallback ──


async def test_flow_progress_stream_degrades_to_polling_loudly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A flow progress stream on a pool with no capacity for a dedicated
    LISTEN connection degrades to bounded polling loudly: the structured
    warning and the degradation counter fire, and no rejection is recorded
    — the stream still serves, so a refusal counter would misread a
    slowdown as a refusal."""
    import httpx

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

    with capture_logs() as logs:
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


async def test_flow_progress_stream_does_not_offload_its_state_lookups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Entering ``flow_progress_stream`` adds no threadpool dependency offloads
    beyond what the shared admin router itself runs.

    Observed at the ``anyio.to_thread.run_sync`` boundary against a minimal
    async route on the same router so both direct lookups and async ``Depends``
    aliases pass while any synchronous ``Depends`` on the flow route fails.
    """
    import httpx
    from anyio import to_thread
    from fastapi import FastAPI

    from taskq._ids import new_uuid
    from taskq.web.admin import create_router, setup_admin_state

    served = _flow_progress_frames_double(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "10")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    bundle = create_router(_SizedPool(max_size=4, size=4, idle=0), schema="taskq")

    @bundle.router.get("/_baseline-async-route")
    async def _baseline_async_route() -> dict[str, bool]:  # pyright: ignore[reportUnusedFunction, reportUntypedFunctionDecorator]  # Why: registered via FastAPI route decorator on the test bundle.
        return {"ok": True}

    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=bundle.base_path)

    offloaded: list[object] = []
    real_run_sync = to_thread.run_sync

    async def _recording_run_sync(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        offloaded.append(func)
        return await real_run_sync(func, *args, **kwargs)

    monkeypatch.setattr(to_thread, "run_sync", _recording_run_sync)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        baseline_resp = await client.get("/_baseline-async-route")
    assert baseline_resp.status_code == 200
    baseline_offloads = list(offloaded)
    offloaded.clear()

    status = await _open_stream_status(app, f"/api/flow/{new_uuid()}/progress/stream")

    assert status == 200
    assert served() == 1
    assert len(offloaded) <= len(baseline_offloads), (
        "flow_progress_stream offloaded route-level dependency lookups to the threadpool: "
        f"stream={offloaded!r} vs router_baseline={baseline_offloads!r}"
    )


async def test_flow_progress_stream_holds_its_listen_slot_for_the_streams_life(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flow progress stream's dedicated LISTEN permit is held for the
    stream's life and handed back exactly when it ends: a second
    concurrent stream degrades to polling while the first is live, and a
    client disconnect stops its listener before a following stream reuses
    the LISTEN permit."""
    import httpx

    import taskq.workflows.api._progress_listen as progress_listen_mod
    from tests.web_admin._fixtures import admin_app

    served = _flow_progress_frames_double(monkeypatch, hold_first=True)
    listener_stops = 0

    class _IdleProgressListener:
        """A listener double: the pin is the LISTEN permit's lifecycle, not
        the pump's (the real listener has its own coverage)."""

        def __init__(self, *args: object, **kwargs: object) -> None:
            return None

        async def start(self) -> None:
            return None

        async def stop(self) -> None:
            nonlocal listener_stops
            listener_stops += 1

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
        await asyncio.wait_for(opened.wait(), timeout=5.0)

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
        assert await asyncio.wait_for(first, timeout=5.0) == 200
    assert listener_stops == 1, "the client disconnect did not stop the stream's listener"

    # The ended stream handed its permit back: the next stream takes the
    # LISTEN budget again instead of degrading a second time.
    async with (
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        admitted = await client.get(path)
    assert admitted.status_code == 200
    assert served() == 3
    assert listener_stops == 2, "the following stream did not stop its listener on completion"
    assert degradations == ["listen_cap"], "the reclaimed LISTEN permit must serve the next stream"


async def test_flow_progress_stream_terminates_when_the_bounded_pool_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the bounded poll behind the flow progress stream cannot check a
    connection out (BoundedPool's 503), the stream terminates with a
    warning instead of spinning on keepalives forever, and hands its SSE
    permit back — the next stream is admitted."""
    import httpx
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
        on_listener_closed: Any = None,
        should_continue: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        raise HTTPException(status_code=503, detail="pool exhausted")
        yield  # pragma: no cover  # Why: the double raises before the first frame; the yield makes it the generator the route awaits.

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _pool_exhausted)

    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    app = admin_app(_SizedPool(max_size=4, size=4, idle=0), schema="taskq")
    from taskq._ids import new_uuid

    path = f"/api/flow/{new_uuid()}/progress/stream"
    with capture_logs() as logs:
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


async def test_the_progress_stream_checks_liveness_before_resolving_the_poll_pool() -> None:
    """A revocation observed after the initial display ends the first poll
    before its pool resolver or replay read runs."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    database = _StubWorkflowReadDatabase(wsql)
    resolve_calls = 0
    liveness_checks = 0

    def _resolve() -> Any:
        nonlocal resolve_calls
        resolve_calls += 1
        return bounded(database)  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.

    async def _revoked() -> bool:
        nonlocal liveness_checks
        liveness_checks += 1
        return False

    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=JobId(new_uuid()),
        resolve_pool=_resolve,
        should_continue=_revoked,
    )
    try:
        first = await asyncio.wait_for(gen.__anext__(), timeout=2.0)
        assert first["event"] == "display"

        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(gen.__anext__(), timeout=2.0)

        assert liveness_checks == 1
        assert resolve_calls == 1, "the revoked poll re-resolved its database pool"
        assert database.replay_cursors == [], "the revoked poll issued a replay read"
    finally:
        await gen.aclose()


async def test_the_progress_stream_drains_full_replay_pages_without_idling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replay page that fills the page limit is re-read immediately at the
    advanced cursor, so a consumer far behind catches up at query speed; the
    idle sleep runs only once the replay is caught up, and the pool is still
    re-resolved between pages."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    database = _StubWorkflowReadDatabase(
        wsql, events=[_progress_event(seq, flow_id) for seq in (1, 2, 3)]
    )
    stop = asyncio.Event()
    poll_s = 37.5
    slept: list[float] = []
    resolve_calls = 0

    async def _fake_sleep(delay: float) -> None:
        slept.append(delay)
        stop.set()

    def _resolve() -> Any:
        nonlocal resolve_calls
        resolve_calls += 1
        return bounded(database)  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.

    monkeypatch.setattr(asyncio, "sleep", _fake_sleep)
    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        last_event_id=0,
        page_limit=2,
        poll_s=poll_s,
        stop=stop,
        resolve_pool=_resolve,
    )
    frames: list[tuple[str, str]] = []
    try:
        async for frame in gen:
            frames.append((frame["event"], frame["id"]))
    finally:
        await gen.aclose()

    assert [event for event, _ in frames] == ["display", "progress", "progress", "progress"]
    assert [frame_id for event, frame_id in frames if event == "progress"] == ["1", "2", "3"]
    assert database.replay_cursors == [0, 2], (
        "a full page did not re-read immediately at the advanced cursor"
    )
    assert slept == [poll_s], "the idle sleep must run only once the replay is caught up"
    assert resolve_calls == 3, "the pool was not re-resolved between full pages"


async def test_the_progress_stream_drains_full_replay_pages_past_a_listener_without_waiting() -> (
    None
):
    """With a listener wired, a full replay page also re-reads immediately
    without calling ``listener.wait``; the idle wait runs only once caught up."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    database = _StubWorkflowReadDatabase(
        wsql, events=[_progress_event(seq, flow_id) for seq in (1, 2, 3)]
    )
    stop = asyncio.Event()
    poll_s = 37.5

    class _RecordingWaitListener:
        closed = False

        def __init__(self, stop: asyncio.Event) -> None:
            self.waits: list[float] = []
            self._stop = stop

        async def wait(self, timeout: float) -> bool:  # noqa: ASYNC109  # Why: mirrors ProgressListener.wait's signature.
            self.waits.append(timeout)
            self._stop.set()
            return False

    listener: Any = _RecordingWaitListener(stop)
    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        last_event_id=0,
        page_limit=2,
        poll_s=poll_s,
        stop=stop,
        listener=listener,
    )
    frames: list[tuple[str, str]] = []
    try:
        async for frame in gen:
            frames.append((frame["event"], frame["id"]))
    finally:
        await gen.aclose()

    assert [event for event, _ in frames] == ["display", "progress", "progress", "progress"]
    assert database.replay_cursors == [0, 2]
    assert listener.waits == [poll_s], (
        "the listener wait must run only once the replay is caught up"
    )


async def test_a_full_replay_page_checks_liveness_before_the_next_replay_read() -> None:
    """Continuing immediately after a full page still runs the caller's
    liveness check before the next replay read."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    database = _StubWorkflowReadDatabase(
        wsql, events=[_progress_event(seq, flow_id) for seq in (1, 2, 3)]
    )
    stop = asyncio.Event()
    liveness_checks = 0

    async def _revoked_after_first_page() -> bool:
        nonlocal liveness_checks
        liveness_checks += 1
        return liveness_checks == 1

    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        last_event_id=0,
        page_limit=2,
        poll_s=30.0,
        stop=stop,
        should_continue=_revoked_after_first_page,
    )

    async def _collect() -> list[tuple[str, str]]:
        return [(frame["event"], frame["id"]) async for frame in gen]

    try:
        frames = await asyncio.wait_for(_collect(), timeout=2.0)
    finally:
        await gen.aclose()

    assert frames == [("display", "0"), ("progress", "1"), ("progress", "2")]
    assert liveness_checks == 2, "the liveness check did not run after the full page"
    assert database.replay_cursors == [0], "a revoked session still issued the next read"


async def test_a_full_replay_page_honors_stop_before_the_next_replay_read() -> None:
    """A stop set while the tail of a full page is being delivered ends the
    stream before the immediate re-read."""
    from taskq._ids import new_uuid
    from taskq.backend._protocol import JobId
    from taskq.workflows._progress_read import progress_stream_generator
    from taskq.workflows.engine import render_workflow_sql

    wsql = render_workflow_sql("taskq")
    flow_id = JobId(new_uuid())
    database = _StubWorkflowReadDatabase(
        wsql, events=[_progress_event(seq, flow_id) for seq in (1, 2, 3)]
    )
    stop = asyncio.Event()
    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        last_event_id=0,
        page_limit=2,
        poll_s=30.0,
        stop=stop,
    )
    try:
        assert (await asyncio.wait_for(gen.__anext__(), timeout=2.0))["event"] == "display"
        assert (await asyncio.wait_for(gen.__anext__(), timeout=2.0))["id"] == "1"
        assert (await asyncio.wait_for(gen.__anext__(), timeout=2.0))["id"] == "2"
        stop.set()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(gen.__anext__(), timeout=2.0)
    finally:
        await gen.aclose()

    assert database.replay_cursors == [0], "stop did not end the stream before the next read"


async def test_the_progress_stream_degrades_to_polling_when_its_listener_stops() -> None:
    """When a granted ``ProgressListener`` exhausts its reconnect budget, the
    stream drops the dead listener, invokes ``on_listener_closed`` so the route
    can release its LISTEN lease immediately, logs a structured warning, and
    continues serving progress frames on the bounded poll cadence."""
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
    released = asyncio.Event()
    release_calls = 0

    async def _on_listener_closed() -> None:
        nonlocal release_calls
        release_calls += 1
        released.set()

    await listener.start()
    stop = asyncio.Event()
    gen = progress_stream_generator(
        bounded(database),  # pyright: ignore[reportArgumentType]  # Why: the production wrapper around a test duck-type pool.
        wsql,
        flow_id=flow_id,
        poll_s=0.01,
        stop=stop,
        listener=listener,
        on_listener_closed=_on_listener_closed,
    )
    try:
        with capture_logs() as logs:
            first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
            assert first["event"] == "display"

            # Wait for the listener to exhaust its budget, then verify the next
            # poll delivers new progress frames without ending the stream.
            await wait_for_condition(
                lambda: listener.closed,
                description="listener exhausted its reconnect budget",
                timeout=2.0,
            )
            database._events.append(  # pyright: ignore[reportPrivateUsage]  # Why: test injects a post-degradation progress row into its own stub database.
                {
                    "seq": 1,
                    "node_id": "node-1",
                    "flow_id": str(flow_id),
                    "class": "user",
                    "kind": "wf.node.progress",
                    "payload": {"pct": 50},
                    "emitted_at": None,
                }
            )
            polled = await asyncio.wait_for(gen.__anext__(), timeout=2.0)

        assert (polled["event"], polled["id"]) == ("progress", "1")
        assert released.is_set(), "on_listener_closed must run to release the LISTEN lease"
        assert release_calls == 1
        assert any(
            entry["event"] == "progress-stream-listener-degraded-to-polling" for entry in logs
        )

        # A second progress update proves polling continues with no listener.
        database._events.append(  # pyright: ignore[reportPrivateUsage]  # Why: same stub injection.
            {
                "seq": 2,
                "node_id": "node-1",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 100},
                "emitted_at": None,
            }
        )
        second = await asyncio.wait_for(gen.__anext__(), timeout=2.0)
        assert (second["event"], second["id"]) == ("progress", "2")
        assert release_calls == 1
    finally:
        stop.set()
        await gen.aclose()
        await listener.stop()


async def test_flow_progress_stream_releases_listen_slot_and_keeps_polling_when_listener_exhausts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At the HTTP route boundary, when a flow progress stream's granted
    ``ProgressListener`` stops mid-stream, the route immediately releases its
    LISTEN lease (so a concurrent stream acquires it without degradation) while
    the first stream continues emitting progress frames over polling."""
    import taskq.web.admin.jobs as jobs_mod
    import taskq.workflows._progress_read as progress_read_mod
    import taskq.workflows.api._progress_listen as progress_listen_mod
    from taskq._ids import new_uuid
    from taskq.workflows.engine import render_workflow_sql
    from tests.web_admin._fixtures import admin_app

    wsql = render_workflow_sql("taskq")
    flow_id = new_uuid()
    primary = _SizedWorkflowReadDatabase(wsql)
    dedicated = _SizedPool(max_size=1, size=1, idle=1)

    listener_created = 0
    listener_stopped = asyncio.Event()

    class _ExhaustingOnceListener:
        def __init__(self, *args: object, **kwargs: object) -> None:
            nonlocal listener_created
            listener_created += 1
            self._index = listener_created
            self._closed = False

        @property
        def closed(self) -> bool:
            return self._closed

        async def start(self) -> None:
            if self._index == 1:
                self._closed = True

        async def wait(self, timeout: float) -> bool:  # noqa: ASYNC109  # Why: mirrors ProgressListener.wait signature.
            await asyncio.sleep(timeout)
            return False

        async def stop(self) -> None:
            if self._index == 1:
                listener_stopped.set()

    orig_gen = progress_read_mod.progress_stream_generator

    def _fast_poll_gen(*args: Any, **kwargs: Any) -> Any:
        kwargs["poll_s"] = 0.01
        return orig_gen(*args, **kwargs)

    degradations: list[tuple[str, str]] = []
    monkeypatch.setattr(progress_listen_mod, "ProgressListener", _ExhaustingOnceListener)
    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _fast_poll_gen)
    monkeypatch.setattr(
        _sse_limit_mod,
        "record_sse_listen_degraded",
        lambda topic, *, reason: degradations.append((topic, reason)),
    )
    monkeypatch.setattr(
        jobs_mod,
        "record_sse_listen_degraded",
        lambda topic, *, reason: degradations.append((topic, reason)),
    )
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "10")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    app = admin_app(primary, schema="taskq", stream_pool=dedicated)
    path = f"/api/flow/{flow_id}/progress/stream"
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    first = asyncio.create_task(
        _open_stream_status(app, path, hold_until=hold, opened=opened, frames=frames, timeout=10.0)
    )
    try:
        await asyncio.wait_for(opened.wait(), timeout=5.0)
        await asyncio.wait_for(listener_stopped.wait(), timeout=5.0)

        # The sole LISTEN permit on dedicated (max_size=1) was released as soon
        # as the dead listener dropped: a second stream acquires it with zero
        # pool-side degradation while the first stream records listener_stopped
        # and keeps emitting progress frames over polling.
        second_status = await _open_stream_status(app, path, timeout=5.0)
        assert second_status == 200
        assert listener_created == 2, "second stream should have acquired the released LISTEN slot"
        assert degradations == [("flow-progress-stream", "listener_stopped")], (
            f"expected only listener_stopped degradation, got {degradations}"
        )

        primary._events.append(  # pyright: ignore[reportPrivateUsage]  # Why: test injects a post-degradation progress row.
            {
                "seq": 1,
                "node_id": "node-1",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 75},
                "emitted_at": None,
            }
        )
        await wait_for_condition(
            lambda: any("event: progress" in chunk for chunk in frames),
            description="first stream continued emitting progress frames over polling",
            timeout=5.0,
        )
    finally:
        hold.set()
        assert await asyncio.wait_for(first, timeout=5.0) == 200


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
        database_a._events.append(  # pyright: ignore[reportPrivateUsage]  # Why: test injects the next event on the same stub database.
            {
                "seq": 7,
                "node_id": "node-a",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 90},
                "emitted_at": None,
            }
        )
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
        # old cursor (7) never governed the replacement's seq space.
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


@pytest.mark.parametrize(
    ("exc_type", "expected_event"),
    [
        pytest.param(
            asyncpg.exceptions.InterfaceError,
            "flow-progress-stream-degraded",
            id="closed-pool",
        ),
        pytest.param(
            asyncpg.exceptions.QueryCanceledError,
            "flow-progress-stream-degraded",
            id="query-canceled",
        ),
        pytest.param(
            AdminPoolUnavailableError,
            "flow-progress-stream-no-pool",
            id="closed-client",
        ),
    ],
)
async def test_the_flow_progress_stream_ends_cleanly_when_the_database_goes_away(
    monkeypatch: pytest.MonkeyPatch,
    exc_type: type[Exception],
    expected_event: str,
) -> None:
    """A database that disappears under a started flow progress stream ends it
    cleanly — no frames, no exception escaping into ASGI after the headers —
    and the stream's SSE permit is handed back for the next one."""
    import httpx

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
        on_listener_closed: Any = None,
        should_continue: Any = None,
    ) -> AsyncGenerator[dict[str, Any], None]:
        raise exc_type("the database is gone")
        yield  # pragma: no cover  # Why: the double raises before the first frame; the yield makes it a generator.

    monkeypatch.setattr(progress_read_mod, "progress_stream_generator", _failing)
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    app = admin_app(_SizedPool(max_size=4, size=4, idle=0), schema="taskq")
    path = f"/api/flow/{new_uuid()}/progress/stream"

    with capture_logs() as logs:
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

    assert any(e["event"] == expected_event for e in logs), (
        f"expected operator event {expected_event!r}, got {[e['event'] for e in logs]!r}"
    )


# ── Flow progress stream: the session re-check ───────────────────────────


@pytest.mark.parametrize(
    "denial",
    ["denied", "unverifiable", "timeout"],
    ids=["denied", "verifier-error", "verifier-timeout"],
)
async def test_flow_progress_stream_refuses_a_revoked_session_before_opening(
    monkeypatch: pytest.MonkeyPatch, denial: str
) -> None:
    """A session already revoked — or one the verifier cannot answer for — is
    refused before the stream opens: no frame, no ``ProgressListener``, no
    progress generator (hence no ``run_display``), no PostgreSQL checkout, and
    both permits stay in their budgets for the next connection."""
    import httpx

    from taskq._ids import new_uuid
    from taskq.workflows.engine import render_workflow_sql
    from tests.web_admin._fixtures import admin_app

    session: dict[str, Any] = {"valid": False, "failure": denial}

    async def _verifier(request: Any) -> bool:
        if session["failure"] == "unverifiable":
            raise RuntimeError("the session store is unreachable")
        if session["failure"] == "timeout":
            await asyncio.Event().wait()
        return bool(session["valid"])

    if denial == "timeout":
        monkeypatch.setattr(_sse_limit_mod, "SESSION_RECHECK_TIMEOUT_SECS", 0.01)

    served = _flow_progress_frames_double(monkeypatch)
    lifecycle = _record_listener_lifecycle(monkeypatch)
    degradations: list[tuple[str, str]] = []
    monkeypatch.setattr(
        _sse_limit_mod,
        "record_sse_listen_degraded",
        lambda topic, *, reason: degradations.append((topic, reason)),
    )

    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})
    # A shared pool with headroom for exactly one LISTEN stream: a refusal that
    # kept its permit would degrade the stream that follows it. Count every
    # checkout too: the session gate must precede the router's clock probe, not
    # merely the progress reads.
    database = _SizedWorkflowReadDatabase(render_workflow_sql("taskq"), max_size=2, size=1, idle=1)
    app = admin_app(database, schema="taskq", session_verifier=_verifier)
    path = f"/api/flow/{new_uuid()}/progress/stream"

    with capture_logs() as logs:
        async with (
            settled_sse_shutdown_watcher(),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            refused = await client.get(path)
            assert refused.status_code == 200
            assert refused.text == "", "a refused session must not receive a frame"
            assert served() == 0, "the progress generator ran for a refused session"
            assert lifecycle == [], "a LISTEN consumer was opened for a refused session"
            assert database.acquire_calls == 0, "a refused session caused a PostgreSQL checkout"

            session.update(valid=True, failure="")
            admitted = await client.get(path)
            assert admitted.status_code == 200, (
                f"the refused stream leaked its SSE permit; the next got {admitted.status_code}"
            )

    assert served() == 1
    assert lifecycle == ["created", "started", "stopped"], (
        f"the admitted stream must open and stop its LISTEN consumer, got {lifecycle}"
    )
    assert degradations == [], (
        f"the refused stream kept its LISTEN permit; the next stream degraded: {degradations}"
    )
    _assert_one_session_denial(
        logs,
        expected_event={
            "denied": "flow-progress-session-revoked",
            "unverifiable": "sse-session-verifier-error",
            "timeout": "flow-progress-session-recheck-timeout",
        }[denial],
        stream_phase="initial",
    )


@pytest.mark.parametrize(
    "failure",
    ["", "error", "timeout"],
    ids=["revoked", "verifier-error", "verifier-timeout"],
)
async def test_flow_progress_stream_ends_when_the_session_is_revoked_mid_stream(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """An active flow stream — frames already delivered — ends at its next poll
    tick once the session is revoked or cannot be verified, stops its
    ``ProgressListener`` deterministically, and returns both permits; the
    client never disconnects it.

    The verifier is wired the way an SSO host wires it: derived from the auth
    dependency's ``session_verifier`` attribute, published by
    ``setup_admin_state``, and read back by the route."""
    from fastapi import HTTPException

    from taskq._ids import new_uuid
    from taskq.workflows.engine import render_workflow_sql
    from tests.web_admin._fixtures import admin_app

    session: dict[str, Any] = {"valid": True, "failure": ""}

    async def _auth_dependency() -> dict[str, str]:
        if not session["valid"]:
            raise HTTPException(status_code=401, detail="session revoked")
        return {"sub": "ops"}

    async def _verifier(request: Any) -> bool:
        if session["failure"] == "error":
            raise RuntimeError("the session store is unreachable")
        if session["failure"] == "timeout":
            await asyncio.Event().wait()
        return bool(session["valid"])

    _auth_dependency.session_verifier = _verifier  # pyright: ignore[reportFunctionMemberAccess]  # Why: the attribute create_auth_dependency attaches; an arbitrary host dependency carries it the same way.

    if failure == "timeout":
        monkeypatch.setattr(_sse_limit_mod, "SESSION_RECHECK_TIMEOUT_SECS", 0.01)
    _drive_the_real_generator_at_a_fast_poll(monkeypatch)
    lifecycle = _record_listener_lifecycle(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    wsql = render_workflow_sql("taskq")
    flow_id = new_uuid()
    database = _SizedWorkflowReadDatabase(
        wsql,
        nodes=[{"id": "node-1", "status": "running"}],
        events=[
            {
                "seq": seq,
                "node_id": "node-1",
                "flow_id": str(flow_id),
                "class": "user",
                "kind": "wf.node.progress",
                "payload": {"pct": 10 * seq},
                "emitted_at": None,
            }
            for seq in (1, 2)
        ],
    )
    app = admin_app(database, schema="taskq", auth_dependency=_auth_dependency)
    path = f"/api/flow/{flow_id}/progress/stream"
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    stream = asyncio.create_task(
        _open_stream_status(app, path, hold_until=hold, opened=opened, frames=frames, timeout=10.0)
    )
    with capture_logs() as logs:
        try:
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            await wait_for_condition(
                lambda: sum("event: progress" in chunk for chunk in frames) >= 2,
                description="the active stream delivered its replayed progress frames",
                timeout=5.0,
            )

            session.update(valid=False, failure=failure)
            # The stream ends on its own: the client never disconnects it.
            assert await asyncio.wait_for(stream, timeout=5.0) == 200
        finally:
            hold.set()
            if not stream.done():
                stream.cancel()
                with contextlib.suppress(BaseException):
                    await stream

    assert lifecycle.count("started") == 1
    assert lifecycle.count("stopped") == 1, (
        f"the revoked stream's LISTEN consumer was not stopped deterministically: {lifecycle}"
    )
    _assert_flow_stream_permits_released(app)
    _assert_one_session_denial(
        logs,
        expected_event={
            "": "flow-progress-session-revoked",
            "error": "sse-session-verifier-error",
            "timeout": "flow-progress-session-recheck-timeout",
        }[failure],
        stream_phase="streaming",
    )


async def test_flow_progress_stream_enforces_revocation_on_an_idle_flow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A quiet flow emits no frames, so only the poll tick can enforce a
    revocation: the tick that observes it issues no further progress read and
    the stream ends on its own with both permits back."""
    from taskq._ids import new_uuid
    from taskq.workflows.engine import render_workflow_sql
    from tests.web_admin._fixtures import admin_app

    session = {"valid": True}

    async def _verifier(request: Any) -> bool:
        return bool(session["valid"])

    _drive_the_real_generator_at_a_fast_poll(monkeypatch)
    lifecycle = _record_listener_lifecycle(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_MAX_SSE_CONNECTIONS", "1")
    monkeypatch.setattr(_sse_limit_mod, "_SEMAPHORES", {})

    wsql = render_workflow_sql("taskq")
    flow_id = new_uuid()
    database = _RevokingWorkflowReadDatabase(
        wsql, session, nodes=[{"id": "node-1", "status": "running"}]
    )
    app = admin_app(database, schema="taskq", session_verifier=_verifier)
    path = f"/api/flow/{flow_id}/progress/stream"
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    stream = asyncio.create_task(
        _open_stream_status(app, path, hold_until=hold, opened=opened, frames=frames, timeout=10.0)
    )
    with capture_logs() as logs:
        try:
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            assert await asyncio.wait_for(stream, timeout=5.0) == 200, (
                "a quiet flow kept its stream open after the session was revoked"
            )
        finally:
            hold.set()
            if not stream.done():
                stream.cancel()
                with contextlib.suppress(BaseException):
                    await stream

    body = "".join(frames)
    assert "event: display" in body, "the stream must open with its display frame"
    assert "event: progress" not in body, f"the idle flow delivered frames: {body!r}"
    assert database.replay_cursors == [0], (
        f"a revoking tick was followed by further progress reads: {database.replay_cursors!r}"
    )
    assert lifecycle.count("stopped") == 1, (
        f"the idle stream's LISTEN consumer was not stopped: {lifecycle}"
    )
    _assert_flow_stream_permits_released(app)
    _assert_one_session_denial(
        logs, expected_event="flow-progress-session-revoked", stream_phase="streaming"
    )


# ── Workflow run stream: degradation, rotation, and clean termination ────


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


@pytest.mark.parametrize(
    "exc",
    [
        asyncpg.exceptions.PostgresConnectionError("connection was closed"),
        asyncpg.exceptions.InterfaceError("connection is closed"),
        asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout"),
        TimeoutError(),
        OSError("broken pipe"),
        asyncpg.exceptions.CannotConnectNowError("the database system is starting up"),
        asyncpg.exceptions.TooManyConnectionsError("no connection slots"),
    ],
    ids=[
        "connection-lost",
        "interface-error",
        "query-canceled",
        "timeout",
        "os-error",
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


@pytest.mark.parametrize(
    "failure",
    ["", "error", "timeout"],
    ids=["revoked", "verifier-error", "verifier-timeout"],
)
async def test_the_run_stream_reports_each_session_denial_once(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """A run generator refused by its session gate emits no frame, starts no
    poll, and names the one outcome it reached: a revocation, a re-check
    timeout, or a verifier crash, never two of them for one incident."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)
    if failure == "timeout":
        monkeypatch.setattr(_sse_limit_mod, "SESSION_RECHECK_TIMEOUT_SECS", 0.01)

    async def _verifier() -> bool:
        if failure == "error":
            raise RuntimeError("the session store is unreachable")
        if failure == "timeout":
            await asyncio.Event().wait()
        return False

    pool = _FailingPool(RuntimeError("the refused stream must not poll"))
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: a zero TTL disables memo sharing so any read reaches the pool.

    frames: list[str] = []
    with capture_logs() as logs:
        async with asyncio.timeout(5.0):
            async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]  # Why: direct generator test exercises the production stream machine.
                pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type bounded pool.
                "taskq",
                new_uuid(),
                0,
                _verifier,
                memo=memo,
            ):
                frames.append(frame)

    assert frames == [], f"a denied session must receive no frame, got {frames!r}"
    assert pool.calls == 0, "a denied session caused a PostgreSQL poll"
    _assert_one_session_denial(
        logs,
        expected_event={
            "": "wf-run-sse-session-revoked",
            "error": "sse-session-verifier-error",
            "timeout": "wf-run-sse-session-recheck-timeout",
        }[failure],
        # The first check runs before any frame, so the stream is still at its door.
        stream_phase="initial",
        surface_field="run_id",
    )


async def test_the_run_stream_verifier_error_after_a_frame_stops_before_the_next_poll(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A verifier crash after a delivered run frame ends the stream before another read."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    monkeypatch.setattr(wf_actions, "_STREAM_POLL_S", 0.005)
    checks = 0

    async def _verifier() -> bool:
        nonlocal checks
        checks += 1
        if checks > 1:
            raise RuntimeError("the session store is unreachable")
        return True

    pool = _QuietRunPool()
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: a zero TTL disables memo sharing so any read reaches the pool.
    frames: list[str] = []
    reads_after_first_frame: int | None = None
    with capture_logs() as logs:
        async with asyncio.timeout(5.0):
            async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]  # Why: direct generator test exercises the production stream machine.
                pool,  # pyright: ignore[reportArgumentType]  # Why: test duck-type bounded pool.
                "taskq",
                new_uuid(),
                0,
                _verifier,
                memo=memo,
            ):
                frames.append(frame)
                if len(frames) == 1:
                    reads_after_first_frame = pool.acquire_calls

    assert len(frames) == 1 and '"status":"unknown"' in frames[0]
    assert reads_after_first_frame is not None
    assert pool.acquire_calls == reads_after_first_frame, (
        "the failed re-check was followed by another PostgreSQL read"
    )
    _assert_one_session_denial(
        logs,
        expected_event="sse-session-verifier-error",
        stream_phase="streaming",
        surface_field="run_id",
    )


async def test_the_run_stream_ends_cleanly_when_no_pool_is_live() -> None:
    """A closed client (``AdminPoolUnavailableError``) is terminal for the
    stream: it ends with no frames and no exception escaping into ASGI."""
    import taskq.web.admin._wf_actions as wf_actions
    from taskq._ids import new_uuid

    pool = _FailingPool(AdminPoolUnavailableError("the TaskQ client is not open"))
    memo = wf_actions._RevisionMemo(ttl=0.0, clock=lambda: 0.0)  # pyright: ignore[reportPrivateUsage]  # Why: as above.

    frames: list[str] = []
    async with asyncio.timeout(5.0):
        async for frame in wf_actions._stream_generator(  # pyright: ignore[reportPrivateUsage]
            pool,  # pyright: ignore[reportArgumentType]  # Why: as above.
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

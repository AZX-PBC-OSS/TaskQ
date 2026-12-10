"""Every SSE endpoint must cap concurrent connections.

Each SSE connection pins server resources for as long as the client keeps it
open: an asyncio task, a Postgres LISTEN connection or a Redis pubsub
subscription, and a file descriptor. The admin endpoints share a global
budget; the per-job progress bridge has its own independent budget.

Uncapped, any principal who can reach the route opens streams until the
process runs out of Redis connections, event-loop tasks or descriptors -- on
the app hosting the ingestion pipeline.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Iterator
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
from fastapi import HTTPException

from taskq.web import _sse_limit
from tests._sse_asgi import settled_sse_shutdown_watcher

pytestmark = [pytest.mark.fastapi]

_JOB_ID = UUID("00000000-0000-0000-0000-000000000001")

# A terminal PG row: the stream serves the snapshot + done and ends on its
# own, so TestClient can read the whole response without hanging.
_TERMINAL_ROW: dict[str, Any] = {
    "status": "succeeded",
    "progress_seq": 5,
    "progress_state": {"step": 1},
}


class _SwitchablePool:
    """asyncpg.Pool duck-type whose fetchrow result can be flipped at runtime.

    Lets one mounted router serve both the missing-job (404) requests and the
    following valid (200) request that proves the slot came back.
    """

    def __init__(self) -> None:
        self.row: dict[str, Any] | None = None

    def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
        return _AcquireCtx(self)


class _AcquireCtx:
    def __init__(self, pool: _SwitchablePool) -> None:
        self._pool = pool

    async def __aenter__(self) -> _PoolConn:
        return _PoolConn(self._pool)

    async def __aexit__(self, *args: object) -> None:
        pass


class _PoolConn:
    def __init__(self, pool: _SwitchablePool) -> None:
        self._pool = pool

    async def fetchrow(self, query: str, *args: object) -> dict[str, Any] | None:
        return self._pool.row


class _StubPubSub:
    """redis pubsub duck-type; set ``subscribe_error`` to drive the 503 path."""

    def __init__(self) -> None:
        self.subscribe_error: Exception | None = None
        self.unsubscribed = False
        self.closed = False

    async def subscribe(self, channel: str | bytes) -> None:
        if self.subscribe_error is not None:
            raise self.subscribe_error

    async def unsubscribe(self, channel: str | bytes) -> None:
        self.unsubscribed = True

    async def aclose(self) -> None:
        self.closed = True


class _StubRedis:
    def __init__(self, pubsub: _StubPubSub) -> None:
        self._pubsub = pubsub

    def pubsub(self) -> _StubPubSub:
        return self._pubsub


def _progress_app(pool: Any, redis: _StubRedis) -> Any:
    """Mount the real progress router with a one-connection cap."""
    from fastapi import FastAPI

    from taskq.web.progress import create_router

    router = create_router(
        pool,
        redis,
        schema="taskq",
        sse_heartbeat_interval=timedelta(milliseconds=50),
        max_sse_connections=1,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    return app


def _progress_client(pool: _SwitchablePool, redis: _StubRedis) -> Any:
    """Return a TestClient over the real progress router
    (same app shape as tests/web_progress/test_unit.py)."""
    from fastapi.testclient import TestClient

    return TestClient(_progress_app(pool, redis), raise_server_exceptions=False)


class _ParkedPool(_SwitchablePool):
    """Pool double whose first checkout parks until cancelled, so the request
    that owns the only SSE permit stays live.

    The route takes the permit before the checkout, so parking here holds the
    cap for as long as the request lives.
    """

    def __init__(self) -> None:
        super().__init__()
        self.row = _TERMINAL_ROW
        self.checkout_entered = asyncio.Event()
        self._checkouts = 0

    def acquire(self, *, timeout: float | None = None) -> Any:
        self._checkouts += 1
        if self._checkouts == 1:
            return _ParkedAcquireCtx(self.checkout_entered)
        return super().acquire(timeout=timeout)


class _ParkedAcquireCtx:
    """Checkout context whose ``__aenter__`` parks until cancelled."""

    def __init__(self, entered: asyncio.Event) -> None:
        self._entered = entered

    async def __aenter__(self) -> Any:
        self._entered.set()
        await asyncio.Event().wait()  # parks until the cancellation lands
        raise AssertionError("unreachable: the stop above only ends by cancellation")

    async def __aexit__(self, *args: object) -> None:
        pass


@pytest.fixture(autouse=True)
def _clear_semaphores() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture, invoked by pytest not by name.
    """Isolate the process-global slot registry, on both sides of every test.

    Clearing only on the way in leaks whatever the last test in this module
    acquired - these tests deliberately take slots and never release them - into
    every other module sharing the worker process. `_semaphore()` returns an
    existing key's semaphore regardless of the limit asked for, so a leaked
    exhausted budget refuses slots a later test expects.
    Harmless in file order, where a non-acquiring test happens to run last;
    under `pytest-randomly` (which the CI gate runs with) it is a coin toss.
    The progress route no longer draws from this registry (each mount owns its
    budget), so this isolation covers the registry-level and admin tests only.
    """
    _sse_limit._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]  # Why: process-global registry; the only handle tests have to stop slots leaking between modules.
    yield
    _sse_limit._SEMAPHORES.clear()  # pyright: ignore[reportPrivateUsage]  # Why: same as above - clear on exit too.


async def test_slots_are_granted_up_to_the_limit() -> None:
    held = [await _sse_limit.acquire_sse_slot("t", 3) for _ in range(3)]
    assert len(held) == 3


async def test_exhausted_limit_returns_429_rather_than_queueing() -> None:
    """A queueing client would hold the request open waiting for a slot,
    which is the exhaustion being prevented."""
    for _ in range(2):
        await _sse_limit.acquire_sse_slot("t", 2)

    with pytest.raises(HTTPException) as excinfo:
        await _sse_limit.acquire_sse_slot("t", 2)
    assert excinfo.value.status_code == 429


async def test_release_frees_a_slot_for_the_next_client() -> None:
    first = await _sse_limit.acquire_sse_slot("t", 1)
    with pytest.raises(HTTPException):
        await _sse_limit.acquire_sse_slot("t", 1)
    first.release()
    # Must now succeed.
    await _sse_limit.acquire_sse_slot("t", 1)


async def test_event_loop_stall_does_not_refuse_an_available_slot() -> None:
    """A slow loop must not turn a completed acquire into a capacity refusal.

    The permit is available; only the acquisition's completion exceeds the old
    1 ms wait. That is routine event-loop load, not SSE saturation.
    """

    class _StallingSemaphore:
        def __init__(self) -> None:
            self._semaphore = asyncio.Semaphore(1)

        def locked(self) -> bool:
            return self._semaphore.locked()

        def acquire(self) -> asyncio.Task[bool]:
            async def _delayed_completion() -> bool:
                # Deterministic stand-in for the loop not scheduling the
                # acquisition before the old 1 ms deadline.
                await asyncio.sleep(0.005)
                return await self._semaphore.acquire()

            return asyncio.create_task(_delayed_completion())

        def release(self) -> None:
            self._semaphore.release()

    semaphore = _StallingSemaphore()
    _sse_limit._SEMAPHORES[("event-loop-stall", 1)] = semaphore  # pyright: ignore[reportPrivateUsage]  # Why: install the controlled scheduling boundary at the real registry seam.

    slot = await _sse_limit.acquire_sse_slot("event-loop-stall", 1)
    slot.release()


async def test_keys_have_independent_budgets() -> None:
    await _sse_limit.acquire_sse_slot("a", 1)
    # A different endpoint must not be starved by another's usage.
    await _sse_limit.acquire_sse_slot("b", 1)
    with pytest.raises(HTTPException):
        await _sse_limit.acquire_sse_slot("a", 1)


async def test_a_limit_change_gets_its_own_budget_not_the_first_mounts() -> None:
    """One process can mount the same endpoint family at several limits (the
    test suite does; a misconfigured process could): a later mount must
    enforce the limit it was given, not silently inherit the first mount's
    budget. Keying the budget by family alone made mount order decide the
    cap - a wide first mount silently unfenced a tight later one, and a
    tight first mount 429'd streams the wide one was configured to allow."""
    # First mount of family "t": wide limit, one slot held.
    await _sse_limit.acquire_sse_slot("t", 50)
    # Second mount of the same family, configured tight: its third
    # concurrent stream must be refused by its own limit...
    await _sse_limit.acquire_sse_slot("t", 2)
    await _sse_limit.acquire_sse_slot("t", 2)
    with pytest.raises(HTTPException) as excinfo:
        await _sse_limit.acquire_sse_slot("t", 2)
    assert excinfo.value.status_code == 429
    # ...while the wide budget still has room - proving the refusal came
    # from the tight budget, not from a shared exhausted one.
    await _sse_limit.acquire_sse_slot("t", 50)


async def test_managed_response_frees_the_slot_when_the_stream_ends() -> None:
    """A `ManagedStreamingResponse` hands its lease back when the stream
    ends normally: the response's finalizer owns the release, and a second
    release call (the belt every streaming exit also carries) must be an
    idempotent no-op — a double release would hand back a permit the cap
    never granted, and the next two clients would both be admitted past a
    limit of one."""
    semaphore = await _sse_limit.acquire_sse_slot("t", 1)
    lease = _sse_limit.SlotLease(semaphore)

    async def _gen() -> AsyncGenerator[str, None]:
        yield "a"
        yield "b"

    response = _sse_limit.ManagedStreamingResponse(_gen(), leases=(lease,))
    body = await _drive_asgi_get(response)

    assert b"".join(body) == b"ab"
    lease.release()  # the finalizer already released; a second call must not inflate capacity
    # The slot came back exactly once: one client is re-admitted at the
    # limit of one, and a second is refused.
    await _sse_limit.acquire_sse_slot("t", 1)
    with pytest.raises(HTTPException):
        await _sse_limit.acquire_sse_slot("t", 1)


async def test_managed_response_frees_the_slot_on_mid_stream_disconnect() -> None:
    """A send failure mid-stream (the client-disconnect exit) must still
    release the lease: the finalizer closes the generator — running its
    finally — and releases what it did not, so the slot returns even when
    the stream never completed."""
    semaphore = await _sse_limit.acquire_sse_slot("t", 1)
    lease = _sse_limit.SlotLease(semaphore)

    async def _gen() -> AsyncGenerator[str, None]:
        yield "a"
        yield "never"

    response = _sse_limit.ManagedStreamingResponse(_gen(), leases=(lease,))

    with pytest.raises(BaseException):  # noqa: B017  # Why: Starlette surfaces the send failure as OSError or ClientDisconnect depending on the spec-version arm; the release is what is tested.
        await _drive_asgi_get(response, fail_on_chunk=1)

    await _sse_limit.acquire_sse_slot("t", 1)


async def test_managed_event_source_head_never_starts_the_stream() -> None:
    """HEAD completes without iterating the SSE body, including on
    sse-starlette versions whose base response has no HEAD short-circuit."""
    from sse_starlette.event import ServerSentEvent

    semaphore = await _sse_limit.acquire_sse_slot("t", 1)
    lease = _sse_limit.SlotLease(semaphore)
    body_started = False
    close_calls = 0

    async def _gen() -> AsyncGenerator[ServerSentEvent, None]:
        nonlocal body_started
        body_started = True
        raise AssertionError("HEAD started the SSE body")
        yield ServerSentEvent(data="unreachable")  # pragma: no cover

    async def _on_close() -> None:
        nonlocal close_calls
        close_calls += 1

    response = _sse_limit.ManagedEventSourceResponse(_gen(), leases=(lease,), on_close=_on_close)
    messages: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    async with asyncio.timeout(1.0):
        await response(
            {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.4"},
                "http_version": "1.1",
                "method": "HEAD",
                "scheme": "http",
                "path": "/",
                "raw_path": b"/",
                "query_string": b"",
                "root_path": "",
                "headers": [(b"host", b"test")],
                "client": ("127.0.0.1", 1234),
                "server": ("test", 80),
            },
            receive,
            send,
        )

    assert not body_started
    assert close_calls == 1
    assert [message["type"] for message in messages] == [
        "http.response.start",
        "http.response.body",
    ]
    assert messages[-1]["body"] == b""
    await _sse_limit.acquire_sse_slot("t", 1)


async def test_unstarted_response_close_callback_survives_cancellation() -> None:
    """Cancelling body close must not skip pre-acquired resource cleanup."""
    close_started = asyncio.Event()
    allow_close = asyncio.Event()
    close_calls = 0

    class _BlockingBody:
        async def aclose(self) -> None:
            close_started.set()
            await allow_close.wait()

    async def _on_close() -> None:
        nonlocal close_calls
        close_calls += 1

    finalizer = asyncio.create_task(
        _sse_limit._finalize_managed_stream(  # pyright: ignore[reportPrivateUsage]  # Why: direct cancellation seam for the managed response's unstarted-body cleanup contract.
            _BlockingBody(),
            _sse_limit._BodyStarted(),  # pyright: ignore[reportPrivateUsage]  # Why: the unstarted state is the behaviour under test.
            _on_close,
            (),
        )
    )
    try:
        await asyncio.wait_for(close_started.wait(), timeout=1.0)
        finalizer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await finalizer
        assert close_calls == 1
    finally:
        allow_close.set()
        await asyncio.sleep(0)


async def _drive_asgi_get(response: Any, *, fail_on_chunk: int | None = None) -> list[bytes]:
    """Drive one managed streaming response through a minimal ASGI GET.

    *fail_on_chunk* names the body chunk index whose send raises OSError —
    the mid-stream client-disconnect exit. Returns the body chunks that
    were accepted (before any failure).
    """
    import starlette.responses

    body: list[bytes] = []
    chunk_index = -1

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        nonlocal chunk_index
        if message["type"] != "http.response.body" or not message.get("more_body"):
            return
        chunk_index += 1
        if fail_on_chunk is not None and chunk_index == fail_on_chunk:
            raise OSError("client disconnected")
        body.append(bytes(message["body"]))

    await response(
        {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/",
            "raw_path": b"/",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"test")],
            "client": ("127.0.0.1", 1234),
            "server": ("test", 80),
        },
        receive,
        send,
    )
    assert isinstance(response, starlette.responses.StreamingResponse)
    return body


# ── Route-level: slot release on every early exit, 429 at the cap ──────────
#
# Headline failure mode: "a run of requests for missing jobs would
# exhaust the cap without a single stream ever opening." The caps are taken
# in the route handler but live in the streaming generator, so every early
# exit between acquire and generator hand-off has to give the slot back.
# These tests drive the mounted routers through TestClient (stub PG pool and
# Redis pubsub duck-types, the same seams as tests/web_progress/test_unit.py)
# so the release is observed as admission behavior, not source text.


def test_missing_job_404s_do_not_exhaust_the_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With max_sse_connections=1, two missing-job requests must each give
    the slot back (the second would be 429 if the first leaked it) and a
    following valid stream must still be admitted."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    pool = _SwitchablePool()  # row is None → job not found
    client = _progress_client(pool, _StubRedis(_StubPubSub()))

    first = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert first.status_code == 404, first.text

    second = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert second.status_code == 404, (
        f"a 404 must release its slot: the second missing-job request got "
        f"{second.status_code} - the cap was exhausted without a single "
        f"stream ever opening"
    )

    pool.row = _TERMINAL_ROW
    admitted = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert admitted.status_code == 200, admitted.text
    assert "text/event-stream" in admitted.headers.get("content-type", "")


def test_subscribe_failure_503s_do_not_exhaust_the_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 503 subscribe-failure early exit runs after the slot is taken; a
    run of them must not exhaust the cap, and a healthy request afterwards
    must still be admitted."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    pool = _SwitchablePool()
    pool.row = _TERMINAL_ROW  # PG is fine; the failure is at subscribe time
    pubsub = _StubPubSub()
    pubsub.subscribe_error = ConnectionError("broker down")
    client = _progress_client(pool, _StubRedis(pubsub))

    first = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert first.status_code == 503, first.text
    assert first.headers.get("retry-after") == "2"

    second = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert second.status_code == 503, (
        f"a 503 subscribe-failure must release its slot: the second request "
        f"got {second.status_code} - the cap was exhausted without a single "
        f"stream ever opening"
    )

    pubsub.subscribe_error = None
    admitted = client.get(f"/jobs/api/job/{_JOB_ID}/progress/stream")
    assert admitted.status_code == 200, admitted.text
    assert "text/event-stream" in admitted.headers.get("content-type", "")


async def test_progress_stream_rejects_with_429_at_the_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request through the real route must get 429, not queue, while the
    mount's only permit is held by a live stream."""
    import contextlib

    import httpx

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    pool = _ParkedPool()
    app = _progress_app(pool, _StubRedis(_StubPubSub()))
    url = f"/jobs/api/job/{_JOB_ID}/progress/stream"

    async with (
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        live = asyncio.create_task(client.get(url))
        try:
            await asyncio.wait_for(pool.checkout_entered.wait(), timeout=5.0)
            rejected = await client.get(url)
        finally:
            live.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await live

    assert rejected.status_code == 429, rejected.text
    assert "progress-stream" in rejected.text


async def test_progress_stream_head_and_pre_first_chunk_abort_release_slot_and_pubsub(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HEAD requests and pre-first-chunk ASGI aborts on progress_stream must
    release both the SSE connection permit and the subscribed Redis pubsub."""
    import httpx
    from fastapi import FastAPI

    from taskq.web.progress import create_router

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    pool = _SwitchablePool()
    pool.row = _TERMINAL_ROW

    created_pubsubs: list[_StubPubSub] = []

    class _TrackingRedis:
        def pubsub(self) -> _StubPubSub:
            ps = _StubPubSub()
            created_pubsubs.append(ps)
            return ps

    router = create_router(
        pool,  # pyright: ignore[reportArgumentType]
        _TrackingRedis(),
        schema="taskq",
        sse_heartbeat_interval=timedelta(milliseconds=50),
        max_sse_connections=1,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")

    path = f"/jobs/api/job/{_JOB_ID}/progress/stream"

    async with (
        settled_sse_shutdown_watcher(),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        # 1. HEAD short-circuits inside EventSourceResponse.__call__ without
        #    starting _event_generator; both slot and pubsub must still be released.
        head_resp = await client.head(path)
        assert head_resp.status_code == 200
        assert len(created_pubsubs) == 1
        assert created_pubsubs[0].unsubscribed is True, "HEAD leaked the Redis pubsub subscription"
        assert created_pubsubs[0].closed is True, "HEAD failed to close the Redis pubsub"

        # Follow-up GET must be admitted (200), not rejected with 429.
        after_head = await client.get(path)
        assert after_head.status_code == 200, (
            f"HEAD leaked the progress SSE slot; follow-up GET got {after_head.status_code}"
        )

        # 2. Pre-first-chunk ASGI send failure on GET must also release slot and pubsub.
        abort_first = True

        async def abort_receive() -> dict[str, Any]:
            nonlocal abort_first
            if abort_first:
                abort_first = False
                return {"type": "http.request", "body": b"", "more_body": False}
            return {"type": "http.disconnect"}

        async def abort_send(message: dict[str, Any]) -> None:
            raise OSError("client disconnected")

        scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode("ascii"),
            "query_string": b"",
            "root_path": "",
            "headers": [(b"host", b"test")],
            "client": ("127.0.0.1", 1234),
            "server": ("test", 80),
        }
        with pytest.raises(BaseException):  # noqa: B017  # Why: abort error type varies by ASGI transport; resource release is asserted below.
            await app(scope, abort_receive, abort_send)

        assert created_pubsubs[-1].unsubscribed is True, "pre-first-chunk abort leaked pubsub"
        assert created_pubsubs[-1].closed is True, "pre-first-chunk abort failed to close pubsub"

        # Follow-up GET must still be admitted (200), not 429.
        after_abort = await client.get(path)
        assert after_abort.status_code == 200, (
            f"pre-first-chunk abort leaked the progress SSE slot; follow-up GET got "
            f"{after_abort.status_code}"
        )

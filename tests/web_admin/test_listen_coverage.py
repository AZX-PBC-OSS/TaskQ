"""Coverage tests for taskq.web.admin._listen (LISTEN/NOTIFY with reconnect).

Unit tests use a mocked pool to drive the reconnection, backoff, and cleanup
branches deterministically. Integration tests exercise the happy path,
keepalive loop, and connection cleanup against a real Postgres container.
"""

import asyncio
import contextlib
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from taskq.web.admin._listen import (  # Why: importorskip guard must precede.
    listen_with_reconnect,
)
from taskq.workflows.api._listen_pump import make_notify_callback

# ── make_notify_callback (the shared pump's session callback) ───────────


pytestmark = [pytest.mark.fastapi]


def _open_conn() -> AsyncMock:
    """A LISTEN connection double that reports itself open.

    ``is_closed`` is synchronous on asyncpg; left as an AsyncMock attribute
    it would return a (truthy) coroutine and the generator would treat the
    healthy connection as terminated on every keepalive.
    """
    conn = AsyncMock()
    conn.is_closed = MagicMock(return_value=False)
    return conn


async def test_make_notify_callback_puts_nonempty_payload() -> None:
    """A non-empty NOTIFY payload is enqueued."""
    queue: asyncio.Queue[object] = asyncio.Queue()
    cb = make_notify_callback(queue)
    cb(None, 1, "chan", "hello")  # pyright: ignore[reportArgumentType]  # Why: connection arg unused by callback.
    assert queue.qsize() == 1
    assert queue.get_nowait() == "hello"


async def test_make_notify_callback_skips_empty_payload() -> None:
    """An empty payload string is not enqueued (falsy)."""
    queue: asyncio.Queue[object] = asyncio.Queue()
    cb = make_notify_callback(queue)
    cb(None, 1, "chan", "")  # pyright: ignore[reportArgumentType]  # Why: connection arg unused by callback.
    assert queue.empty()


async def test_make_notify_callback_skips_none_payload() -> None:
    """A None payload is not enqueued (falsy)."""
    queue: asyncio.Queue[object] = asyncio.Queue()
    cb = make_notify_callback(queue)
    cb(None, 1, "chan", None)  # pyright: ignore[reportArgumentType]  # Why: connection arg unused by callback.
    assert queue.empty()


# ── listen_with_reconnect: reconnection (mocked pool) ───────────────────


async def test_listen_reconnect_on_postgres_connection_error() -> None:
    """A PostgresConnectionError on acquire yields a keepalive, then reconnects."""
    pool = MagicMock()
    good_conn = _open_conn()
    pool.acquire = AsyncMock(side_effect=[asyncpg.PostgresConnectionError("lost"), good_conn])
    pool.release = AsyncMock()

    gen = listen_with_reconnect(
        lambda: pool,
        "chan",
        keepalive_interval=0.05,
        backoff_initial=0.01,
        backoff_max=0.05,
    )
    first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    assert first is None  # reconnect signal from the connection-lost branch
    second = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    assert second is None  # keepalive from the reconnected good connection
    await gen.aclose()

    assert pool.acquire.call_count == 2
    pool.release.assert_awaited_with(good_conn)


async def test_listen_reconnect_on_generic_exception() -> None:
    """A generic Exception on acquire yields a keepalive, then reconnects."""
    pool = MagicMock()
    good_conn = _open_conn()
    pool.acquire = AsyncMock(side_effect=[RuntimeError("boom"), good_conn])
    pool.release = AsyncMock()

    gen = listen_with_reconnect(
        lambda: pool,
        "chan",
        keepalive_interval=0.05,
        backoff_initial=0.01,
        backoff_max=0.05,
    )
    first = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    assert first is None  # reconnect signal from the generic-exception branch
    second = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    assert second is None  # keepalive from the reconnected good connection
    await gen.aclose()

    assert pool.acquire.call_count == 2
    pool.release.assert_awaited_with(good_conn)


async def test_listen_backoff_doubles_up_to_max() -> None:
    """Backoff doubles on consecutive connection failures, capped at backoff_max."""
    pool = MagicMock()
    good_conn = _open_conn()
    # Three failures then success: forces backoff to double twice.
    pool.acquire = AsyncMock(
        side_effect=[
            asyncpg.PostgresConnectionError("e1"),
            asyncpg.PostgresConnectionError("e2"),
            asyncpg.PostgresConnectionError("e3"),
            good_conn,
        ]
    )
    pool.release = AsyncMock()

    gen = listen_with_reconnect(
        lambda: pool,
        "chan",
        keepalive_interval=0.05,
        backoff_initial=0.01,
        backoff_max=0.02,
    )
    # Consume three reconnect signals then one keepalive from the good connection.
    for _ in range(3):
        assert await asyncio.wait_for(gen.__anext__(), timeout=5.0) is None
    assert await asyncio.wait_for(gen.__anext__(), timeout=5.0) is None
    await gen.aclose()

    assert pool.acquire.call_count == 4
    pool.release.assert_awaited_with(good_conn)


async def test_listen_finally_releases_connection_on_close() -> None:
    """aclose() triggers the finally block which releases the connection."""
    pool = MagicMock()
    good_conn = _open_conn()
    pool.acquire = AsyncMock(return_value=good_conn)
    pool.release = AsyncMock()

    gen = listen_with_reconnect(
        lambda: pool,
        "chan",
        keepalive_interval=0.05,
        backoff_initial=0.01,
        backoff_max=0.05,
    )
    # Step once so a connection is acquired and the generator is mid-listen.
    payload = await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    assert payload is None  # keepalive
    await gen.aclose()

    pool.release.assert_awaited_with(good_conn)
    good_conn.remove_listener.assert_awaited()
    good_conn.execute.assert_awaited()  # unlisten


# ── listen_with_reconnect: real Postgres (integration) ──────────────────


@pytest.mark.integration
@pytest.mark.xdist_group(name="listen")
async def test_listen_delivers_payload(pg_dsn: str) -> None:
    """A NOTIFY payload from another connection is delivered to the listener."""
    pool = await asyncpg.create_pool(pg_dsn, min_size=2, max_size=4)
    try:
        channel = "test_listen_payload"
        gen = listen_with_reconnect(lambda: pool, channel, keepalive_interval=5.0)

        async def notify() -> None:
            # Bounded poll until the listener's LISTEN registration is
            # visible server-side: listen_with_reconnect issues
            # LISTEN "<channel>" on its pool conn, so pg_stat_activity is
            # the exact observable. A fixed 0.4s sleep races the
            # generator's startup under load, and a NOTIFY sent before
            # the registration lands is missed entirely - the first yield
            # below would then wait out the 5s keepalive and time out.
            # The deadline sits under that 5s wait so this assert, with
            # its precise message, fires first.
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 4.0
            async with pool.acquire() as c:
                while True:
                    listening = await c.fetchval(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE query LIKE '%LISTEN%' "
                        "AND query LIKE '%' || $1 || '%' "
                        "AND datname = current_database() "
                        "AND pid != pg_backend_pid()",
                        channel,
                    )
                    if listening:
                        break
                    assert loop.time() < deadline, (
                        f"listen_with_reconnect never registered LISTEN on {channel!r}"
                    )
                    await asyncio.sleep(0.02)
                await c.execute("SELECT pg_notify($1, $2)", channel, "hello-payload")

        async with asyncio.TaskGroup() as tg:
            tg.create_task(notify())
            payload = await asyncio.wait_for(gen.__anext__(), timeout=5.0)

        assert payload == "hello-payload"
        await gen.aclose()
    finally:
        await pool.close()


@pytest.mark.integration
@pytest.mark.xdist_group(name="listen")
async def test_listen_keepalive_yields_none(pg_dsn: str) -> None:
    """With no NOTIFY, the generator yields None after the keepalive interval."""
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    try:
        gen = listen_with_reconnect(lambda: pool, "test_listen_keepalive", keepalive_interval=0.2)
        payload = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
        assert payload is None
        await gen.aclose()
    finally:
        await pool.close()


@pytest.mark.integration
@pytest.mark.xdist_group(name="listen")
async def test_listen_cleanup_releases_connection(pg_dsn: str) -> None:
    """Closing the generator releases its connection back to the pool.

    Uses ``max_size=1`` so a failure to release would block the subsequent
    ``pool.acquire()`` and trip the timeout.
    """
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
    try:
        gen = listen_with_reconnect(lambda: pool, "test_listen_cleanup", keepalive_interval=0.1)
        payload = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
        assert payload is None  # keepalive: the sole connection is held by the generator
        await gen.aclose()

        conn = await asyncio.wait_for(pool.acquire(), timeout=3.0)
        try:
            assert await conn.fetchval("SELECT 1") == 1
        finally:
            await pool.release(conn)
    finally:
        await pool.close()


async def test_a_cancelled_close_still_releases_the_connection() -> None:
    """A cancellation delivered into ``aclose()`` mid-cleanup must not strand
    the connection.

    This is the shape the consumer's bounded close produces: its
    ``asyncio.wait_for`` timeout cancels the close task while the feed's
    cleanup is still running. Unshielded, the ``CancelledError`` lands at
    whatever cleanup step is awaiting (``suppress(Exception)`` does not hold
    it) and ``pool.release`` is skipped -- and the generator, abandoned
    inside its own finally, can never be closed again: the connection
    strands against the pool cap with no GC revival. The cleanup must
    detach and finish, while the cancellation still propagates to the
    closer.
    """
    pool = MagicMock()
    conn = _open_conn()
    pool.acquire = AsyncMock(return_value=conn)

    cleanup_started = asyncio.Event()
    release_gate = asyncio.Event()
    released = asyncio.Event()

    async def gated_release(c: object) -> None:
        cleanup_started.set()
        await release_gate.wait()
        released.set()

    pool.release = gated_release

    gen = listen_with_reconnect(lambda: pool, "chan", keepalive_interval=0.05)
    payload = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
    assert payload is None  # keepalive: the feed frame is parked at its yield

    close_task = asyncio.create_task(gen.aclose())
    await cleanup_started.wait()  # the cleanup is mid-flight
    close_task.cancel()  # the wait_for-timeout shape: the close is cancelled
    with pytest.raises(asyncio.CancelledError):
        await close_task

    release_gate.set()
    await asyncio.wait_for(released.wait(), timeout=3.0)


async def test_cancellation_as_pool_acquire_completes_releases_the_connection() -> None:
    """Cancellation racing a successful pool acquire must not orphan its connection."""
    pool = MagicMock()
    conn = _open_conn()
    requester: asyncio.Task[object] | None = None
    cancel_requested = False

    async def _return_connection() -> object:
        return conn

    def _cancel_after_acquire(_: asyncio.Task[object]) -> None:
        nonlocal cancel_requested
        cancel_requested = True
        assert requester is not None
        requester.cancel()

    def _acquire() -> asyncio.Task[object]:
        acquisition = asyncio.create_task(_return_connection())
        acquisition.add_done_callback(_cancel_after_acquire)
        return acquisition

    pool.acquire = _acquire
    pool.release = AsyncMock()
    gen = listen_with_reconnect(lambda: pool, "chan", keepalive_interval=0.05)
    requester = asyncio.create_task(gen.__anext__())

    with contextlib.suppress(asyncio.CancelledError):
        await requester

    assert cancel_requested
    pool.release.assert_awaited_once_with(conn)


async def test_listen_reconnect_is_reported_with_its_cause() -> None:
    """An SSE feed that keeps failing to LISTEN (a pool that cannot connect,
    a bouncer that rejects session commands) degrades to keepalives only;
    the operator must be able to see why from the logs, so each reconnect
    is a warning naming the channel and the failure, not a debug line."""
    pool = MagicMock()
    good_conn = _open_conn()
    pool.acquire = AsyncMock(
        side_effect=[asyncpg.PostgresConnectionError("lost"), RuntimeError("boom"), good_conn]
    )
    pool.release = AsyncMock()

    gen = listen_with_reconnect(
        lambda: pool,
        "chan",
        keepalive_interval=0.05,
        backoff_initial=0.01,
        backoff_max=0.05,
    )
    with structlog.testing.capture_logs() as logs:
        for _ in range(3):
            await asyncio.wait_for(gen.__anext__(), timeout=5.0)
    await gen.aclose()

    reconnects = [log for log in logs if log["event"] == "listen-reconnect"]
    assert [log["error_type"] for log in reconnects] == [
        "PostgresConnectionError",
        "RuntimeError",
    ]
    assert all(log["log_level"] == "warning" and log["channel"] == "chan" for log in reconnects)


async def test_listen_gives_up_after_bounded_consecutive_failures_with_a_terminal_warning() -> None:
    """The terminal failure ends the feed with its own warning: after
    max_consecutive_failures consecutive failures the stream stops (no
    backoff will be slept), and the last failure reports as
    ``listen-give-up`` naming the channel, the attempt count and the
    cause — never as one more ``listen-reconnect`` carrying a backoff
    that never happens, which would read as a recovering feed exactly
    when it died."""
    pool = MagicMock()
    pool.acquire = AsyncMock(side_effect=asyncpg.PostgresConnectionError("lost"))
    pool.release = AsyncMock()

    gen = listen_with_reconnect(
        lambda: pool,
        "chan",
        keepalive_interval=0.05,
        backoff_initial=0.01,
        backoff_max=0.05,
        max_consecutive_failures=3,
    )
    with structlog.testing.capture_logs() as logs, pytest.raises(StopAsyncIteration):
        while True:
            await asyncio.wait_for(gen.__anext__(), timeout=5.0)

    assert pool.acquire.call_count == 3
    give_up = [log for log in logs if log["event"] == "listen-give-up"]
    assert len(give_up) == 1
    assert give_up[0]["log_level"] == "warning"
    assert give_up[0]["channel"] == "chan"
    assert give_up[0]["attempts"] == 3
    assert give_up[0]["error_type"] == "PostgresConnectionError"
    assert "backoff" not in give_up[0], "the give-up is not a reconnect; no backoff is slept"
    reconnects = [log for log in logs if log["event"] == "listen-reconnect"]
    assert len(reconnects) == 2, (
        f"only the recoverable failures may log a reconnect; the terminal one "
        f"must not — saw {len(reconnects)}"
    )


def test_fanout_end_displaces_oldest_event_when_subscriber_queue_is_full() -> None:
    """A slow subscriber with a full queue must still observe termination.

    Backfill or a notification burst can fill the bounded queue before the pump
    gives up. The terminal sentinel must displace the oldest queued event just
    as normal fan-out overflow does; otherwise the subscriber waits forever.
    """
    from taskq.workflows.api._listen_pump import _FanOut  # pyright: ignore[reportPrivateUsage]  # Why: direct unit seam for the subscriber-queue termination contract.

    fanout = _FanOut[str](maxsize=1)
    queue = fanout.subscribe()
    fanout.emit("stale-backlog")

    fanout.end()

    assert queue.get_nowait() is None
    assert queue.empty()

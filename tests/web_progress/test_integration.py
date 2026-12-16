"""Integration and negative tests for the SSE progress bridge (§3.7, §10.3).

Runs against real Postgres (testcontainers) and real
Redis (testcontainers).  SSE streams are consumed via ``httpx.AsyncClient``
with ASGI transport and ``aiter_lines()``.

Pattern notes
-------------
- Session-scoped PG container from ``tests/conftest.py`` (``pg_container``,
  ``pg_dsn``).
- Per-test PRIVATE Dragonfly from ``private_redis_url`` (a disposable
  ``killable_redis_container``): these pins assert pub/sub FANOUT TIMING and
  probe broker state (``PUBSUB NUMSUB``), so they must never share the
  invocation's shared pair - see ``taskq.testing.fixtures.redis_url``'s
  tenancy contract and the ``redis_client`` fixture's note below.
- Per-test ``pool`` fixture: drops schema CASCADE, applies migrations, yields
  an asyncpg pool.
- ``httpx.AsyncClient(transport=httpx.ASGITransport(app=app))`` for async
  HTTP requests.
- ``client.stream("GET", url)`` + ``async for line in resp.aiter_lines()`` to
  read SSE lines to exhaustion (never ``break`` - an abandoned ``aiter_lines``
  chain finalizes as loop tasks one wave per generator after the test ends;
  under ``ASGITransport`` the body is buffered, so terminal streams reach EOF
  on their own and non-terminating ones are bounded by ``overall_timeout``).
- A ``_make_app(pool, redis_client)`` factory that calls
  ``create_router(pool, redis_client, schema=SCHEMA_LABEL)``, then mounts the
  router at prefix ``/jobs``, yielding a FastAPI ``app`` object.
"""

import asyncio
import gc
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest
import pytest_asyncio

pytest.importorskip("fastapi")
pytest.importorskip("sse_starlette")

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from taskq._ids import new_base62, new_job_id, new_uuid
from taskq.constants import progress_channel, progress_root_channel
from taskq.migrate import apply_pending
from taskq.progress._events import ProgressEvent
from taskq.testing.assertions import wait_for
from taskq.testing.fixtures import TEST_REDIS_CONNECT_TIMEOUT_SECS
from taskq.testing.pg import setup_running_job
from taskq.web.progress import create_router
from tests._sse_asgi import parse_sse_frames, settle_sse_library_watcher

pytestmark = [pytest.mark.fastapi]
pytestmark = [pytest.mark.integration, pytest.mark.redis]

SCHEMA_LABEL = f"twp_{new_base62()}".lower()


# ── App factory ────────────────────────────────────────────────────────────


def _make_app(
    pool: asyncpg.Pool,
    redis_client: Any | None,
    *,
    auth_dependency: Any | None = None,
    sse_heartbeat_interval: timedelta = timedelta(seconds=15),
) -> FastAPI:
    router = create_router(
        pool,
        redis_client,
        schema=SCHEMA_LABEL,
        auth_dependency=auth_dependency,
        sse_heartbeat_interval=sse_heartbeat_interval,
    )
    app = FastAPI()
    app.include_router(router, prefix="/jobs")
    return app


# ── Per-test pool fixture ──────────────────────────────────────────────────


@pytest_asyncio.fixture
async def pool(pg_dsn: str) -> AsyncIterator[asyncpg.Pool]:
    setup_conn = await asyncpg.connect(pg_dsn)
    try:
        await setup_conn.execute(f'DROP SCHEMA IF EXISTS "{SCHEMA_LABEL}" CASCADE')
        await apply_pending(setup_conn, schema=SCHEMA_LABEL)
    finally:
        await setup_conn.close()

    pg_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=4)
    assert pg_pool is not None
    try:
        yield pg_pool
    finally:
        await pg_pool.close()


# ── Per-test redis_client fixture ──────────────────────────────────────────


@pytest_asyncio.fixture
async def redis_client(private_redis_url: str) -> AsyncIterator[aioredis.Redis]:
    # private broker (killable_redis_container + redis_url_for, db 0), not the
    # shared pair: these pins assert pub/sub fanout timing - stream frames
    # delivered within bounded windows (overall_timeout, the disconnect
    # probe's pubsub numsub settle). The shared pair's co-tenancy stall band
    # lands on exactly that surface: a sibling test's broker-wide stretch
    # delays the fanout past the window and reds the pin with no defect in
    # the code under test (the historical weather class: subscriber wake,
    # then the ping pins, then attack478's client pause - each fixed a
    # single test and the band found the next). A per-test disposable
    # Dragonfly (~1s boot) ends the class by construction: no co-tenants.
    # socket_timeout explicit: redis-py 8's 5s default fires on a fresh
    # connection's handshake read under a loaded runner; the scenario's
    # real bounds are the tests' own overall_timeouts.
    # socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS: the same
    # loader's dns/connect band (one observed red on Python 3.13's connect band) - redis-py's 5s
    # connect default fired mid-getaddrinfo on this fixture's first
    # publish; the connect phase is setup weather, not a pin's subject.
    client = aioredis.from_url(
        private_redis_url,
        socket_timeout=None,
        socket_connect_timeout=TEST_REDIS_CONNECT_TIMEOUT_SECS,
    )
    try:
        yield client
    finally:
        await client.aclose()


# ── Seed helpers ───────────────────────────────────────────────────────────


async def _seed_running_job(
    pool: asyncpg.Pool,
    *,
    progress_seq: int = 0,
    progress_state: dict[str, Any] | None = None,
    status: str = "running",
    metadata: dict[str, Any] | None = None,
) -> uuid.UUID:
    job_id = new_job_id()
    expires_at = datetime.now(UTC) + timedelta(seconds=300)
    ps = progress_state if progress_state is not None else {}
    md = metadata if metadata is not None else {}
    async with pool.acquire() as conn:
        await conn.execute(
            f"""INSERT INTO {SCHEMA_LABEL}.jobs (
                id, actor, queue, payload, metadata, max_attempts, retry_kind,
                status, priority, attempt, scheduled_at, schedule_to_close,
                locked_by_worker, lock_expires_at, started_at, last_heartbeat_at,
                progress_state, progress_seq
            ) VALUES (
                $1, $2, $3, $4::jsonb, $5::jsonb, $6, $7,
                $8, 0, 1, now(), now() + interval '300 seconds',
                $9, $10, now(), now(),
                $11::jsonb, $12
            )""",
            job_id,
            "test_actor",
            "default",
            "{}",
            _json_dumps(md),
            3,
            "transient",
            status,
            new_uuid(),
            expires_at,
            _json_dumps(ps),
            progress_seq,
        )
    return job_id


def _json_dumps(obj: Any) -> str:
    from taskq._json import dumps_str

    return dumps_str(obj)


def _progress_event(
    *,
    job_id: uuid.UUID,
    seq: int,
    terminal: bool = False,
    status: str = "running",
    step: int | None = None,
    root_job_id: uuid.UUID | None = None,
) -> ProgressEvent:
    return ProgressEvent(
        v=1,
        kind="state_change" if terminal else "progress",
        job_id=job_id,
        root_job_id=root_job_id,
        actor="test_actor",
        ts=datetime.now(UTC),
        seq=seq,
        status="succeeded" if terminal else status,
        step=step,
        terminal=terminal,
    )


# ── SSE stream consumer helpers ────────────────────────────────────────────


async def _reap_stream_teardown_tasks(
    baseline: frozenset[asyncio.Task[object]],
    *,
    reap_timeout: float = 5.0,
) -> None:
    """Reap every task the SSE interaction minted, inside the call phase.

    Streaming one SSE response over ``httpx.ASGITransport`` leaves loop
    tasks the test cannot hold a reference to:

    - sse-starlette's shutdown watcher: minted by raw
      ``loop.create_task`` the first time an ``EventSourceResponse``
      streams and dropped (no reference survives), it parks until the
      application-exit signal no in-process test sends on its own. It is
      ended FIRST, through the library's public application-exit
      contract (:func:`tests._sse_asgi.settle_sse_library_watcher`), so
      the wave loop below never waits behind a task that cannot complete
      and no private implementation detail is tracked to recognize it.
    - the abandoned-``aiter_lines`` finalization cascade: ``break`` out
      of ``resp.aiter_lines()`` leaves the httpx generator chain
      (aiter_lines → aiter_text → aiter_bytes → aiter_raw → the response
      stream) suspended; CPython finalizes each abandoned generator
      through the loop's asyncgen hook, which mints an
      ``async_generator_athrow`` task per generator. Closing one
      generator releases the next, so the cascade lands as consecutive
      waves - measured here: one wave per loop turn for four waves, and
      a wave minted only after the previous one's unwind ran.

    Neither kind can be awaited by reference, so the work is a set diff
    against *baseline* (everything pending when the interaction began:
    fixture-owned tasks, the caller's TaskGroup workers): the settle
    ends the watcher under the public flag, and the remaining cascade is
    driven to quiescence with ``gc.collect()`` forcing each wave's
    finalization deterministically and every outcome retrieved - a
    finalizer that died with a real exception is a finding, never a
    silent give-up.

    A finalizer task is AWAITED, never cancelled. Its coroutine throws
    ``GeneratorExit`` into the suspended generator and the unwind is
    await-free, so the task completes within a loop turn - but
    cancelling it aborts the unwind mid-way, the released generator
    stays suspended, and the cascade re-mints one wave later (measured:
    the cancelled variant left the fourth wave pending at pytest
    teardown, exactly the residue the guard names).
    """
    loop = asyncio.get_running_loop()
    current = asyncio.current_task()
    # The shutdown watcher parks until the application-exit signal; end
    # it through the public contract before the wave loop, so no wave
    # waits behind a task that cannot complete on its own.
    await settle_sse_library_watcher(baseline)
    deadline = loop.time() + reap_timeout

    async def _reap_one_wave(wave: list[asyncio.Task[object]]) -> None:
        """Await one cascade wave to completion, outcomes retrieved.

        Lives one frame below the driver loop ON PURPOSE: every task
        reference this function holds (including the completed finalizer
        tasks, whose coroutine pins the generator it just closed) dies
        when this frame returns, so the driver's next ``gc.collect()``
        sees the chain's next generator actually garbage.
        """
        done, pending = await asyncio.wait(wave, timeout=max(deadline - loop.time(), 0.001))
        crashes: list[str] = []
        for task in done:
            if task.cancelled():
                continue  # a cancelled task's outcome is its cancellation; nothing here cancels
            exc = task.exception()
            if exc is not None:
                crashes.append(f"  - task {task.get_name()!r} died with: {exc!r}")
        if pending or crashes:
            lines = [
                f"SSE stream teardown left {len(pending)} task(s) pending after "
                f"{reap_timeout:.0f}s - the module loop is not clean at the end of "
                "the stream interaction. Live tasks:"
            ]
            lines.extend(f"  - task {t.get_name()!r} still pending: {t!r}" for t in pending)
            lines.extend(crashes)
            raise AssertionError("\n".join(lines))

    while True:
        # Release the previous wave's task references first: a completed
        # finalizer task still pins the generator it closed, and a
        # generator still reachable cannot be finalized, so a collect run
        # under it mints nothing and the loop would report a quiescence
        # one wave short of the real cascade.
        wave: list[asyncio.Task[object]] = []
        # Deterministic asyncgen finalization for this wave: without it the
        # abandoned generators are finalized whenever the next collection
        # happens, which must be inside the call, not at some later test's
        # gc pause.
        gc.collect()
        wave = [
            task
            for task in asyncio.all_tasks(loop) - baseline
            if not task.done() and task is not current
        ]
        if not wave:
            return
        await _reap_one_wave(wave)


async def _collect_sse_lines(
    app: ASGIApp,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    max_lines: int = 200,
    read_timeout: float = 10.0,
    overall_timeout: float = 30.0,
    connected: asyncio.Event | None = None,
) -> list[str]:
    lines: list[str] = []

    async def _observe_connection(scope: Scope, receive: Receive, send: Send) -> None:
        async def _send(message: Message) -> None:
            if message["type"] == "http.response.start":
                assert connected is not None
                # The handler has subscribed and read its opening snapshot.
                connected.set()
            await send(message)

        await app(scope, receive, _send)

    # Everything pending before the interaction is not this interaction's
    # leak (the reap's own task is excluded by identity, not by the baseline).
    baseline: frozenset[asyncio.Task[object]] = frozenset(asyncio.all_tasks())

    async def _read() -> None:
        nonlocal lines
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(
                    app=app if connected is None else _observe_connection
                ),
                base_url="http://test",
            ) as client,
            client.stream("GET", path, headers=headers, timeout=read_timeout) as resp,
        ):
            # Read to exhaustion, never ``break``: breaking out of
            # ``aiter_lines()`` abandons the suspended httpx generator chain
            # (aiter_lines → aiter_text → aiter_bytes → aiter_raw → the
            # stream), which CPython then finalizes through the loop's
            # asyncgen hook one wave per generator - a cascade of
            # ``async_generator_athrow`` tasks that lands after this helper
            # returns and cannot be fully reaped from inside the call (the
            # last waves mint only once the test's own frame dies). Consumed
            # to exhaustion the chain closes itself: aiter_raw's tail
            # ``await self.aclose()`` runs, every generator ends closed, no
            # finalization task is ever minted. Under ``ASGITransport`` the
            # body is fully buffered before the response is returned, so a
            # terminal stream always reaches EOF (immediately after
            # ``event: done``) and a non-terminating one never does - that
            # case is this function's ``overall_timeout``, whose
            # cancellation is the simulated client disconnect.
            async for line in resp.aiter_lines():
                lines.append(line)
                if len(lines) >= max_lines:
                    break

    try:
        await asyncio.wait_for(_read(), timeout=overall_timeout)
    finally:
        # Every exit path owes the module loop a clean teardown. The
        # exhausted-consumption path above mints nothing; the timeout path
        # (cancellation mid-stream) leaves the watcher plus the abandoned
        # chain's finalization cascade, reaped here - bounded, outcomes
        # retrieved. See the helper.
        await _reap_stream_teardown_tasks(baseline)
    return lines


async def _get_json(app: FastAPI, path: str) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        return await client.get(path)


# ── Full round-trip per acceptance definition ───────────────────────


@pytest.mark.asyncio
async def test_full_round_trip(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """Full round-trip - connect mid-stream with last_event_id, verify catch-up + duplicate filter + terminal."""
    job_id = await _seed_running_job(pool, progress_seq=5, progress_state={"step": 5})

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))

    channel = progress_channel(SCHEMA_LABEL, job_id)

    async def _publish_events() -> None:
        await asyncio.sleep(0.5)
        # Duplicate events (seq <= 5) should be filtered by last_emitted_seq
        await redis_client.publish(
            channel,
            _progress_event(job_id=job_id, seq=4, step=4).model_dump_json(exclude_none=True),
        )
        await redis_client.publish(
            channel,
            _progress_event(job_id=job_id, seq=5, step=5).model_dump_json(exclude_none=True),
        )
        # Terminal event (seq=6) should pass through
        await _update_progress(
            pool, job_id, progress_seq=6, progress_state={"step": 6}, status="succeeded"
        )
        await redis_client.publish(
            channel,
            _progress_event(job_id=job_id, seq=6, terminal=True).model_dump_json(exclude_none=True),
        )

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_publish_events())
        lines = await _collect_sse_lines(
            app,
            f"/jobs/api/job/{job_id}/progress/stream?last_event_id=2",
            overall_timeout=15.0,
        )

    frames = parse_sse_frames(lines)

    catch_up = [f for f in frames if f.get("id") == "5" and f.get("event") == "progress"]
    assert len(catch_up) == 1, (
        f"Expected exactly one catch-up event id=5, got {len(catch_up)}: {frames}"
    )

    # Duplicate events seq=4,5 must be filtered out
    seq_4_frames = [f for f in frames if f.get("id") == "4"]
    assert len(seq_4_frames) == 0, (
        f"Duplicate seq=4 should be filtered, got {len(seq_4_frames)} frames"
    )

    terminal_frames = [f for f in frames if f.get("event") == "terminal"]
    done_frames = [f for f in frames if f.get("event") == "done"]
    assert len(terminal_frames) == 1, (
        f"Expected exactly one terminal event, got {len(terminal_frames)}: {frames}"
    )
    assert len(done_frames) == 1, (
        f"Expected exactly one done event, got {len(done_frames)}: {frames}"
    )


# ── A seeded snapshot reaches both real consumers ───────────────────


@pytest.mark.asyncio
async def test_seeded_progress_snapshot_serves_poll_state_and_replays_before_live_tail(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """One ``setup_running_job`` seed feeds the poll snapshot and the replay.

    The poll endpoint answers the exact state, sequence, and ETag the helper
    wrote. An SSE reconnect carrying an older cursor replays that snapshot
    once and then drops the live frame whose sequence the replayed state
    already covers, so a reconnecting client never renders the same progress
    twice.
    """
    seeded_state = {"step": 3, "pct": 75}
    async with pool.acquire() as conn:
        _, job_id = await setup_running_job(
            conn,
            SCHEMA_LABEL,
            actor="test_actor",
            queue="default",
            progress_state=seeded_state,
            progress_seq=3,
        )

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))

    state = await _get_json(app, f"/jobs/api/job/{job_id}/state")
    assert state.status_code == 200
    assert state.headers["etag"] == '"3"'
    assert state.json() == {
        "status": "running",
        "progress_state": seeded_state,
        "progress_seq": 3,
    }

    channel = progress_channel(SCHEMA_LABEL, job_id)
    replay_emitted = asyncio.Event()
    observed_chunks = bytearray()

    async def _observe_replay(scope: Scope, receive: Receive, send: Send) -> None:
        async def _send(message: Message) -> None:
            if message["type"] == "http.response.body":
                body = message.get("body", b"")
                if body:
                    observed_chunks.extend(body)
                    parsed = parse_sse_frames(
                        observed_chunks.decode("utf-8", "replace").splitlines()
                    )
                    if any(
                        frame.get("event") == "progress"
                        and frame.get("id") == "3"
                        and "data" in frame
                        for frame in parsed
                    ):
                        replay_emitted.set()
            await send(message)

        await app(scope, receive, _send)

    async def _publish_tail() -> None:
        # The route subscribes before reading the opening snapshot. Waiting
        # for the replay itself keeps the terminal update behind that read.
        await wait_for(
            replay_emitted,
            timeout=5.0,
            description="the seeded snapshot was replayed",
        )
        # At the cursor the replay already emitted: must be dropped.
        await redis_client.publish(
            channel,
            _progress_event(job_id=job_id, seq=3, step=3).model_dump_json(exclude_none=True),
        )
        # Ahead of the cursor: delivered, and its terminal frame closes the stream.
        await _update_progress(pool, job_id, progress_seq=4, status="succeeded")
        await redis_client.publish(
            channel,
            _progress_event(job_id=job_id, seq=4, terminal=True).model_dump_json(exclude_none=True),
        )

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_publish_tail())
        lines = await _collect_sse_lines(
            _observe_replay,
            f"/jobs/api/job/{job_id}/progress/stream",
            headers={"Last-Event-ID": "1"},
            overall_timeout=15.0,
        )

    frames = parse_sse_frames(lines)
    replayed = [frame for frame in frames if frame.get("event") == "progress"]
    assert len(replayed) == 1, f"expected exactly one replayed snapshot, got: {frames}"
    assert replayed[0]["id"] == "3"
    assert json.loads(replayed[0]["data"]) == seeded_state
    assert [frame.get("id") for frame in frames if frame.get("event") == "terminal"] == ["4"]
    assert [frame["event"] for frame in frames if "event" in frame] == [
        "progress",
        "terminal",
        "done",
    ]


# ── Reconnect replay via Last-Event-ID header ──────────────────────


@pytest.mark.asyncio
async def test_reconnect_replay_via_header(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """Reconnect with Last-Event-ID header receives catch-up before live events.

    Seeds a terminal job (progress_seq=6) and connects with
    ``Last-Event-ID: 5``.  The SSE bridge emits a terminal catch-up event
    (id=6) then done, verifying that the ``Last-Event-ID`` header triggers
    catch-up from the PG snapshot.  A non-running job is used so the SSE
    stream terminates naturally (httpx.ASGITransport collects the full
    response before returning).
    """
    job_id = await _seed_running_job(
        pool, progress_seq=6, progress_state={"step": 6}, status="succeeded"
    )

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))

    # Reconnect with Last-Event-ID header - progress_seq=6 > 5, so catch-up fires
    lines = await _collect_sse_lines(
        app,
        f"/jobs/api/job/{job_id}/progress/stream",
        headers={"Last-Event-ID": "5"},
        overall_timeout=10.0,
    )
    frames = parse_sse_frames(lines)

    catch_up = [f for f in frames if f.get("id") == "6"]
    assert len(catch_up) == 1, (
        f"Expected exactly one catch-up event id=6 after reconnect, got {len(catch_up)}: {frames}"
    )


# ── Client disconnect cancels Redis subscription ────────────────────


@pytest.mark.asyncio
async def test_client_disconnect_cancels_subscription(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """After client disconnect, PUBSUB NUMSUB returns 0 on the channel.

    Opens an SSE stream with a short ``asyncio.wait_for`` deadline that
    cancels the read coroutine mid-stream, simulating a client disconnect.
    The ``CancelledError`` propagates into the ``_event_generator``'s
    ``finally`` block, which unsubscribes and closes the pubsub.
    After cleanup, the Redis channel should have 0 subscribers.
    """
    job_id = await _seed_running_job(pool, progress_seq=1)

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))
    channel = progress_channel(SCHEMA_LABEL, job_id)

    # Open the SSE stream and let it be cancelled mid-stream.
    # httpx.ASGITransport buffers the full response, so we cannot read
    # individual lines from a non-terminating stream.  Instead we rely on
    # the overall_timeout to cancel the read coroutine, which triggers
    # cleanup via the generator's finally block.
    with pytest.raises((TimeoutError, asyncio.CancelledError)):
        await _collect_sse_lines(
            app,
            f"/jobs/api/job/{job_id}/progress/stream",
            overall_timeout=2.0,
        )

    await asyncio.sleep(0.5)

    result = await redis_client.execute_command("PUBSUB", "NUMSUB", channel)
    numsub = result[1] if isinstance(result, (list, tuple)) and len(result) >= 2 else result
    assert numsub == 0, f"Expected 0 subscribers after disconnect, got {numsub}"


# ── Terminal stream closes ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_terminal_stream_closes(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """Terminal job emits event:terminal then event:done; stream ends cleanly."""
    job_id = await _seed_running_job(pool, progress_seq=1, progress_state={"step": 1})

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))

    channel = progress_channel(SCHEMA_LABEL, job_id)

    async def _publish_terminal() -> None:
        await asyncio.sleep(0.3)
        await _update_progress(
            pool, job_id, progress_seq=2, progress_state={"step": 2}, status="succeeded"
        )
        await redis_client.publish(
            channel,
            _progress_event(job_id=job_id, seq=2, terminal=True).model_dump_json(exclude_none=True),
        )

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_publish_terminal())
        lines = await _collect_sse_lines(
            app,
            f"/jobs/api/job/{job_id}/progress/stream",
            overall_timeout=15.0,
        )

    frames = parse_sse_frames(lines)

    event_types = [f.get("event") for f in frames]
    assert "terminal" in event_types, f"Expected terminal event, got: {event_types}"
    assert "done" in event_types, f"Expected done event, got: {event_types}"

    done_idx = event_types.index("done")
    remaining = event_types[done_idx + 1 :]
    assert remaining == [], f"No events after done, got: {remaining}"


# ── A dropped terminal publish reconciles on the keepalive tick ─────


def _frames_with_events(frames: list[dict[str, str]]) -> list[dict[str, str]]:
    """The frames that carry an ``event:`` field, in delivery order."""
    return [frame for frame in frames if "event" in frame]


@pytest.mark.asyncio
async def test_dropped_terminal_publish_reconciles_from_the_live_row(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """A terminal write with no publish closes the stream from the durable row.

    The terminal write's seq expression is ``greatest(progress_seq, ...)``, so
    the row can go terminal while ``progress_seq`` stands still at the seq the
    stream already emitted. Redis never carries the event; the keepalive tick
    reads the row and ends the stream with the durable terminal frame.
    """
    job_id = await _seed_running_job(pool, progress_seq=3, progress_state={"step": 3})
    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=1))
    connected = asyncio.Event()

    async def _finish_without_publishing() -> None:
        # The opening read has already captured the running row. Updating now
        # leaves the dropped publish for the keepalive read to discover.
        await asyncio.wait_for(connected.wait(), timeout=10.0)
        await _update_progress(
            pool, job_id, progress_seq=3, progress_state={"step": 4}, status="succeeded"
        )

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_finish_without_publishing())
        lines = await _collect_sse_lines(
            app,
            f"/jobs/api/job/{job_id}/progress/stream",
            overall_timeout=15.0,
            connected=connected,
        )

    frames = parse_sse_frames(lines)
    events = _frames_with_events(frames)
    assert [frame["event"] for frame in events] == ["progress", "terminal", "done"], (
        f"the keepalive tick must close the stream from the durable row: {frames}"
    )
    assert events[1]["id"] == "3", "the terminal frame carries the durable row's own seq"
    assert json.loads(events[1]["data"]) == {"step": 4}


@pytest.mark.asyncio
async def test_dropped_terminal_publish_reconciles_from_the_archive(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """A job pruned to ``jobs_archive`` mid-stream still closes the stream.

    The row leaves ``jobs`` for the retention archive with no publish at all:
    the tick's live read misses and the archive read answers the terminal row,
    so a pruned job never looks like an outage.
    """
    job_id = await _seed_running_job(pool, progress_seq=3, progress_state={"step": 3})
    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=1))
    connected = asyncio.Event()

    async def _prune_without_publishing() -> None:
        await asyncio.wait_for(connected.wait(), timeout=10.0)
        await _prune_to_archive(
            pool, job_id, status="succeeded", progress_seq=3, progress_state={"step": 5}
        )

    async with asyncio.TaskGroup() as tg:
        tg.create_task(_prune_without_publishing())
        lines = await _collect_sse_lines(
            app,
            f"/jobs/api/job/{job_id}/progress/stream",
            overall_timeout=15.0,
            connected=connected,
        )

    frames = parse_sse_frames(lines)
    events = _frames_with_events(frames)
    assert [frame["event"] for frame in events] == ["progress", "terminal", "done"], (
        f"a pruned terminal job must close the stream, not look like an outage: {frames}"
    )
    assert events[1]["id"] == "3"
    assert json.loads(events[1]["data"]) == {"step": 5}


# ── Root-tree streaming against real PostgreSQL and Redis ──────────


@pytest.mark.asyncio
async def test_tree_stream_stays_open_until_real_descendants_finish(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """A real root row plus a live descendant keeps the tree stream open.

    The root finishes first; the stream must wait for the descendant's own
    terminal transition, which the authoritative ``has_active_descendants``
    read sees go to rest before ``event: done``.
    """
    root_id = await _seed_running_job(pool, progress_seq=1, progress_state={"step": 1})
    child_id = await _seed_running_job(
        pool,
        progress_seq=1,
        progress_state={"step": 1},
        metadata={"root_job_id": str(root_id)},
    )
    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=5))
    root_channel = progress_channel(SCHEMA_LABEL, root_id)
    tree_channel = progress_root_channel(SCHEMA_LABEL, root_id)
    response_started = asyncio.Event()
    root_terminal_seen = asyncio.Event()
    post_root_child_progress_seen = asyncio.Event()
    disconnect = asyncio.Event()
    request_delivered = False
    messages: list[dict[str, Any]] = []
    baseline = frozenset(asyncio.all_tasks())

    async def _receive() -> dict[str, Any]:
        nonlocal request_delivered
        if not request_delivered:
            request_delivered = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def _send(message: dict[str, Any]) -> None:
        messages.append(message)
        if message["type"] == "http.response.start":
            response_started.set()
        elif message["type"] == "http.response.body":
            body = message.get("body", b"")
            if b"event: terminal" in body and str(root_id).encode() in body:
                root_terminal_seen.set()
            if (
                b"event: progress" in body
                and str(child_id).encode() in body
                and b'"step":3' in body
            ):
                post_root_child_progress_seen.set()

    async def _publish() -> None:
        # Response headers follow subscription and the opening snapshot, so
        # every publish below has a live subscriber without a sleep.
        await wait_for(response_started, description="tree response started")
        await redis_client.publish(
            tree_channel,
            _progress_event(job_id=child_id, seq=2, step=2, root_job_id=root_id).model_dump_json(
                exclude_none=True
            ),
        )
        await _update_progress(pool, root_id, progress_seq=2, status="succeeded")
        await redis_client.publish(
            root_channel,
            _progress_event(job_id=root_id, seq=2, terminal=True).model_dump_json(
                exclude_none=True
            ),
        )
        # Wait for the root terminal frame, then send one more non-terminal
        # descendant progress frame and wait for it to be delivered. Observing
        # that frame proves the generator completed its post-root-terminal
        # ``_tree_drained`` check while the descendant was still running and
        # kept the stream open, eliminating any race with the child's terminal
        # database update below.
        await wait_for(
            root_terminal_seen,
            description="root terminal frame observed with a live descendant",
        )
        await redis_client.publish(
            tree_channel,
            _progress_event(job_id=child_id, seq=3, step=3, root_job_id=root_id).model_dump_json(
                exclude_none=True
            ),
        )
        await wait_for(
            post_root_child_progress_seen,
            description="descendant progress delivered after root terminal",
        )
        await _update_progress(pool, child_id, progress_seq=4, status="succeeded")
        await redis_client.publish(
            tree_channel,
            _progress_event(
                job_id=child_id, seq=4, terminal=True, root_job_id=root_id
            ).model_dump_json(exclude_none=True),
        )

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": f"/jobs/api/job/{root_id}/progress/stream",
        "raw_path": f"/jobs/api/job/{root_id}/progress/stream".encode(),
        "query_string": b"include_children=true",
        "root_path": "",
        "headers": [(b"host", b"test")],
        "client": ("127.0.0.1", 1234),
        "server": ("test", 80),
    }
    try:
        async with asyncio.timeout(15.0), asyncio.TaskGroup() as tg:
            tg.create_task(_publish())
            await app(scope, _receive, _send)
    finally:
        disconnect.set()
        await _reap_stream_teardown_tasks(baseline)

    status = next(
        message["status"] for message in messages if message["type"] == "http.response.start"
    )
    assert status == 200
    body = b"".join(
        message.get("body", b"") for message in messages if message["type"] == "http.response.body"
    )
    frames = parse_sse_frames(body.decode().splitlines())
    data_frames = [frame for frame in frames if "event" in frame]
    assert [frame.get("id") for frame in data_frames] == [None] * len(data_frames)
    event_types = [frame["event"] for frame in data_frames]
    assert event_types[-1] == "done", f"stream must close with done, got: {event_types}"
    child_terminals = [
        frame
        for frame in data_frames
        if frame["event"] == "terminal" and json.loads(frame["data"]).get("job_id") == str(child_id)
    ]
    assert len(child_terminals) == 1, f"descendant terminal not delivered: {data_frames}"
    assert event_types.index("done") > event_types.index("terminal")


@pytest.mark.asyncio
async def test_tree_stream_refuses_a_real_descendant_row(
    pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    """A real row stamped with ``metadata.root_job_id`` is refused, naming its root."""
    root_id = await _seed_running_job(pool)
    child_id = await _seed_running_job(pool, metadata={"root_job_id": str(root_id)})
    app = _make_app(pool, redis_client)

    response = await _get_json(
        app, f"/jobs/api/job/{child_id}/progress/stream?include_children=true"
    )

    assert response.status_code == 400, response.text
    assert str(root_id) in response.json()["detail"]


# ── 404 on unknown job_id ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_404_on_unknown_job_id(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """GET /jobs/api/job/<random-uuid>/progress/stream returns HTTP 404."""
    app = _make_app(pool, redis_client)
    unknown = new_uuid()
    resp = await _get_json(app, f"/jobs/api/job/{unknown}/progress/stream")
    assert resp.status_code == 404
    assert "application/json" in resp.headers.get("content-type", "")


# ── 503 when Redis unavailable ────────────────────────────────────


@pytest.mark.asyncio
async def test_503_when_redis_unavailable(pool: asyncpg.Pool) -> None:
    """When redis_client=None, endpoint returns HTTP 503 with Retry-After: 2."""
    app = _make_app(pool, None)
    job_id = await _seed_running_job(pool, progress_seq=1)
    resp = await _get_json(app, f"/jobs/api/job/{job_id}/progress/stream")
    assert resp.status_code == 503
    assert resp.headers.get("retry-after") == "2"
    body = resp.json()
    assert body == {"error": "redis_not_configured"}


# ── Auth dependency enforced ────────────────────────────────────────


@pytest.mark.asyncio
async def test_auth_dependency_enforced(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """Auth dependency that raises HTTPException(401) blocks all routes."""

    def _reject() -> None:
        raise HTTPException(status_code=401, detail="Unauthorized")

    app = _make_app(pool, redis_client, auth_dependency=_reject)
    job_id = await _seed_running_job(pool, progress_seq=1)

    sse_resp = await _get_json(app, f"/jobs/api/job/{job_id}/progress/stream")
    assert sse_resp.status_code == 401

    state_resp = await _get_json(app, f"/jobs/api/job/{job_id}/state")
    assert state_resp.status_code == 401


# ── Invalid job_id format (non-UUID) ────────────────────────────────


@pytest.mark.asyncio
async def test_invalid_job_id_format(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """Non-UUID job_id returns HTTP 422 from FastAPI path validation."""
    app = _make_app(pool, redis_client)
    resp = await _get_json(app, "/jobs/api/job/not-a-uuid/progress/stream")
    assert resp.status_code == 422


# ── Missing job_id segment ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_missing_job_id_segment(pool: asyncpg.Pool, redis_client: aioredis.Redis) -> None:
    """GET /jobs/api/job/ (missing job_id) returns HTTP 404 from routing."""
    app = _make_app(pool, redis_client)
    resp = await _get_json(app, "/jobs/api/job/")
    assert resp.status_code == 404


# ── Negative last_event_id ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_negative_last_event_id_is_rejected_with_400(
    pool: asyncpg.Pool,
    redis_client: aioredis.Redis,
) -> None:
    """``?last_event_id=-1`` gets the same 400 the Last-Event-ID header gets.

    Every id this stream issues is a non-negative integer sequence number,
    so a negative cursor cannot have come from it - it is rejected at the
    boundary (naming the query parameter) instead of being read as "no
    cursor" or silently clamped: a cursor the stream never issued would
    poison the generator's dedup and strand the connection as a blackhole.
    """
    job_id = await _seed_running_job(
        pool, progress_seq=3, progress_state={"step": 3}, status="succeeded"
    )

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))

    resp = await _get_json(app, f"/jobs/api/job/{job_id}/progress/stream?last_event_id=-1")
    assert resp.status_code == 400
    assert "last_event_id" in resp.json()["detail"]


@pytest.mark.asyncio
async def test_in_domain_last_event_id_query_param_catches_up(
    pool: asyncpg.Pool,
    redis_client: aioredis.Redis,
) -> None:
    """A well-formed query cursor still catches up on the real wire.

    Seeds a terminal job (progress_seq=3) so the SSE stream terminates
    naturally after the catch-up + done events.  ``last_event_id=1`` is
    inside the int4 domain, so ``progress_seq=3 > 1`` triggers the
    catch-up event.
    """
    job_id = await _seed_running_job(
        pool, progress_seq=3, progress_state={"step": 3}, status="succeeded"
    )

    app = _make_app(pool, redis_client, sse_heartbeat_interval=timedelta(seconds=2))

    lines = await _collect_sse_lines(
        app,
        f"/jobs/api/job/{job_id}/progress/stream?last_event_id=1",
        overall_timeout=10.0,
    )
    frames = parse_sse_frames(lines)

    catch_up = [f for f in frames if f.get("id") == "3"]
    assert len(catch_up) == 1, (
        f"Expected exactly one catch-up event id=3 (progress_seq > 1), got {len(catch_up)}: {frames}"
    )


# ── Internal helpers ────────────────────────────────────────────────────────


async def _update_progress(
    pool: asyncpg.Pool,
    job_id: uuid.UUID,
    *,
    progress_seq: int,
    progress_state: dict[str, Any] | None = None,
    status: str = "running",
) -> None:
    ps = progress_state if progress_state is not None else {}
    async with pool.acquire() as conn:
        if status != "running":
            await conn.execute(
                f'UPDATE "{SCHEMA_LABEL}".jobs SET progress_seq = $1, progress_state = $2::jsonb, '
                "status = $3, finished_at = now() WHERE id = $4",
                progress_seq,
                _json_dumps(ps),
                status,
                job_id,
            )
        else:
            await conn.execute(
                f'UPDATE "{SCHEMA_LABEL}".jobs SET progress_seq = $1, progress_state = $2::jsonb '
                f"WHERE id = $3",
                progress_seq,
                _json_dumps(ps),
                job_id,
            )


async def _prune_to_archive(
    pool: asyncpg.Pool,
    job_id: uuid.UUID,
    *,
    status: str,
    progress_seq: int,
    progress_state: dict[str, Any] | None = None,
) -> None:
    """Move a job from ``jobs`` to ``jobs_archive`` the way retention does."""
    ps = progress_state if progress_state is not None else {}
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            f'INSERT INTO "{SCHEMA_LABEL}".jobs_archive ('
            "id, actor, queue, payload, metadata, status, max_attempts, retry_kind, "
            "progress_state, progress_seq, finished_at, archived_at, expire_at) "
            f'SELECT id, actor, queue, payload, metadata, $2::"{SCHEMA_LABEL}".job_status, '
            "max_attempts, retry_kind, $3::jsonb, $4, now(), now(), "
            "now() + interval '30 days' "
            f'FROM "{SCHEMA_LABEL}".jobs WHERE id = $1',
            job_id,
            status,
            _json_dumps(ps),
            progress_seq,
        )
        await conn.execute(f'DELETE FROM "{SCHEMA_LABEL}".jobs WHERE id = $1', job_id)

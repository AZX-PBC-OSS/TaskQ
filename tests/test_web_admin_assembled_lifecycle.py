"""Assembled admin lifecycle integration tests against real PostgreSQL and Redis.

Drives the host's real assembly: a :class:`~taskq.TaskQ` client, a FastAPI app
whose lifespan opens it and binds the bundle via :func:`setup_admin_state`,
real PostgreSQL pools rotated via :meth:`~taskq.TaskQ.reload_credentials`, a
dedicated host ``stream_pool``, and a real Redis broker. Every request reaches
the production entry points with no hand-assembled ``app.state`` and no
doubled internal collaborators.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

import asyncpg
import httpx
import pytest
from pydantic import BaseModel

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
import pytest_asyncio
from fastapi import Depends, FastAPI, Request
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import PlainTextResponse

from taskq import TaskQ
from taskq._ids import new_base62, new_job_id, new_uuid
from taskq._json import dumps_str
from taskq.actor import actor
from taskq.constants import progress_channel
from taskq.migrate import apply_pending
from taskq.progress import ProgressEvent
from taskq.settings import TaskQSettings
from taskq.testing.assertions import wait_for_condition
from taskq.web.admin import (
    AdminBundle,
    compile_admin_router,
    create_router,
    get_csrf_token,
    get_pg_pool,
    get_redis_client,
    setup_admin_state,
    teardown_admin_state,
    validate_csrf,
)
from taskq.web.admin._state import _ADMIN_STATE_ATTRS  # pyright: ignore[reportPrivateUsage]  # Why: teardown's canonical state inventory is the contract under test.
from taskq.web.progress import create_router as create_progress_router
from tests._sse_asgi import (
    abort_before_first_chunk as _abort_before_first_admin_chunk,
)
from tests._sse_asgi import (
    open_sse_stream as _drive_admin_stream,
)
from tests._sse_asgi import (
    parse_sse_frames as _parse_sse_frames,
)
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests.web_admin._fixtures import live_lifespan

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_SCHEMA_LABEL = f"twa_life_{new_base62()}".lower()


@pytest.fixture(autouse=True)
def _dev_environment(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture consumed by test runner, not called directly.
    """Exercise assembled lifecycle wiring without requiring auth boilerplate."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")


@pytest_asyncio.fixture
async def pool(pg_dsn: str) -> AsyncIterator[asyncpg.Pool]:
    """Fresh migrated schema + asyncpg pool per test."""
    setup = await asyncpg.connect(pg_dsn)
    try:
        await setup.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA_LABEL}" CASCADE')
        await apply_pending(setup, schema=_SCHEMA_LABEL)
    finally:
        await setup.close()

    pg_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=4)
    assert pg_pool is not None
    try:
        yield pg_pool
    finally:
        await pg_pool.close()


async def _seed_running_job(
    conn: asyncpg.Connection,
    *,
    queue: str,
    worker_id: uuid.UUID,
    schema: str = _SCHEMA_LABEL,
) -> uuid.UUID:
    jid = new_job_id()
    expires_at = datetime.now(UTC) + timedelta(seconds=60)
    await conn.execute(
        f"""INSERT INTO {schema}.jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, attempt, scheduled_at, schedule_to_close,
            locked_by_worker, lock_expires_at, started_at, last_heartbeat_at
        ) VALUES (
            $1, $2, $3, $4::jsonb, 3, 'transient',
            'running', 0, 1, now(), now() + interval '60 seconds',
            $5, $6, now(), now()
        )""",  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
        jid,
        "test_actor",
        queue,
        '{"key": "value"}',
        worker_id,
        expires_at,
    )
    return jid


class _AssembledPayload(BaseModel):
    value: int = 1


@actor(name="assembled_admin_actor")
async def _assembled_actor(_payload: _AssembledPayload) -> None:
    pass


def _rotating_client(
    pg_dsn: str,
    *,
    schema: str = _SCHEMA_LABEL,
    max_size: int = 2,
    redis_url: str | None = None,
    redis_client: Any | None = None,
    redis_factory: Callable[[], Awaitable[Any]] | None = None,
) -> tuple[TaskQ, list[asyncpg.Pool]]:
    """A TaskQ client whose pool factory builds the real pools it rotates to."""
    built: list[asyncpg.Pool] = []

    async def _build_pool() -> asyncpg.Pool:
        pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=max_size)
        assert pool is not None
        built.append(pool)
        return pool

    client = TaskQ(
        pool_factory=_build_pool,
        schema=schema,
        redis_url=redis_url,
        redis_client=redis_client,
        redis_factory=redis_factory,
    )
    return client, built


def _client_wired_admin_app(
    tq: TaskQ,
    *,
    pg_pool: asyncpg.Pool | None = None,
    stream_pool: asyncpg.Pool | None = None,
    mount_progress: bool = False,
    host_routes: Callable[[AdminBundle], None] | None = None,
) -> tuple[FastAPI, AdminBundle]:
    """The host's assembly: router and bundle built before the lifespan opens
    anything, with the live resources bound by ``setup_admin_state`` at startup.

    A ``pg_pool`` is the admin primary pool override beside the client; without
    one every read resolves the client's own pool.
    """
    bundle = create_router(client=tq, pg_pool=pg_pool, base_path="/admin", stream_pool=stream_pool)
    app = FastAPI()
    if host_routes is not None:
        host_routes(bundle)
    app.include_router(bundle.router, prefix="/admin")
    if mount_progress:
        app.include_router(
            create_progress_router(
                schema=tq.schema,
                resolve_pg_pool=get_pg_pool,
                resolve_redis_client=get_redis_client,
            ),
            prefix="/jobs",
        )

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        await tq.open()
        try:
            setup_admin_state(application, bundle)
            yield
        finally:
            await tq.close()

    app.router.lifespan_context = lifespan
    return app, bundle


@asynccontextmanager
async def _admin_client(
    app: FastAPI, *, base_url: str = "http://test"
) -> AsyncGenerator[httpx.AsyncClient]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url=base_url
    ) as client:
        yield client


@asynccontextmanager
async def _migrated_schema(pg_dsn: str, schema: str) -> AsyncGenerator[None]:
    """Create a migrated throwaway schema and drop it on every exit."""
    setup = await asyncpg.connect(pg_dsn)
    try:
        await setup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(setup, schema=schema)
    finally:
        await setup.close()
    try:
        yield
    finally:
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


def _blueprint_admin_app(
    bundle: AdminBundle,
    tq: TaskQ,
    *,
    host_handlers: Mapping[Any, Any] | None = None,
    host_routes: Callable[[FastAPI], None] | None = None,
) -> FastAPI:
    """Mount one blueprint-bound app whose lifespan owns the client and admin wiring."""
    app = FastAPI()
    if host_handlers is not None:
        for exc_type, handler in host_handlers.items():
            app.add_exception_handler(exc_type, handler)
    if host_routes is not None:
        host_routes(app)
    app.include_router(bundle.router, prefix=bundle.base_path)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        await tq.open()
        try:
            setup_admin_state(application, bundle)
            yield
        finally:
            try:
                await tq.close()
            finally:
                teardown_admin_state(application)

    app.router.lifespan_context = lifespan
    return app


def _app_settings(schema: str, **values: str) -> TaskQSettings:
    """A loaded dev settings instance for one app schema."""
    return TaskQSettings.load_from_dict(
        {
            "TASKQ_ENVIRONMENT": "dev",
            "TASKQ_SCHEMA_NAME": schema,
            **values,
        }
    )


@pytest.mark.asyncio
@pytest.mark.redis
@pytest.mark.parametrize("redis_shape", ["url", "client"])
async def test_client_wired_admin_serves_the_assembled_host_from_real_services(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, redis_shape: str
) -> None:
    """A router built before the lifespan serves the host's pages, JSON, Redis
    views, and DLQ reads from the real client once ``setup_admin_state`` binds
    it - both for a Redis URL the client opens and a caller-supplied handle.

    ``pool`` only migrates and seeds this test's schema; every admin read below
    goes through the client's own pool.
    """
    supplied_redis: Any | None = None
    if redis_shape == "client":
        import redis.asyncio as redis_async

        supplied_redis = redis_async.from_url(redis_url)
    tq, built = _rotating_client(
        pg_dsn,
        redis_url=redis_url if redis_shape == "url" else None,
        redis_client=supplied_redis,
    )
    app, bundle = _client_wired_admin_app(tq)
    try:
        async with (
            live_lifespan(app),
            _admin_client(app) as client,
        ):
            assert bundle.client is tq
            assert app.state.taskq_client is tq
            assert app.state.taskq_stream_pool is None, "no dedicated stream pool was wired"
            assert len(built) == 1
            assert await tq.ping_redis() is True, (
                "warm the lazy Redis connection before get_realtime_mode()'s 0.5s badge probe"
            )

            queues = await client.get("/admin/queues")
            assert queues.status_code == 200, queues.text[:200]
            assert "real-time mode" in queues.text, (
                "the client's Redis handle must reach the rendered mode badge"
            )

            empty = await client.get("/admin/jobs/count")
            assert empty.status_code == 200
            assert empty.json() == {"count": 0, "capped": False}

            await tq.enqueue(_assembled_actor, _AssembledPayload(value=1))
            counted = await client.get("/admin/jobs/count")
            assert counted.status_code == 200
            assert counted.json() == {"count": 1, "capped": False}, (
                "the page's live pool must see the job the same client enqueued"
            )

            dead_letters = await client.get("/admin/dead-letters")
            assert dead_letters.status_code == 200, dead_letters.text[:200]

            mode = await client.get("/admin/sse/mode")
            assert mode.status_code == 200
            assert mode.json() == {"realtime": True}
    finally:
        if supplied_redis is not None:
            await supplied_redis.aclose()


async def _seed_progress_job(
    pool: asyncpg.Pool,
    *,
    progress_seq: int,
    schema: str = _SCHEMA_LABEL,
) -> uuid.UUID:
    """One running job carrying a progress snapshot the nested router serves."""
    async with pool.acquire() as conn:
        job_id = await _seed_running_job(conn, queue="default", worker_id=new_uuid(), schema=schema)
        await conn.execute(
            f"UPDATE {schema}.jobs SET progress_seq = $2, progress_state = $3::jsonb "  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
            "WHERE id = $1",
            job_id,
            progress_seq,
            dumps_str({"step": progress_seq}),
        )
    return job_id


async def _set_job_progress(
    pool: asyncpg.Pool,
    job_id: uuid.UUID,
    *,
    progress_seq: int,
    status: str,
    progress_state: dict[str, object],
    schema: str = _SCHEMA_LABEL,
) -> None:
    """Move one seeded job's durable row, the way a consumer's flush would."""
    async with pool.acquire() as conn:
        await conn.execute(
            f"UPDATE {schema}.jobs SET status = $2, progress_seq = $3, "  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
            "progress_state = $4::jsonb WHERE id = $1",
            job_id,
            status,
            progress_seq,
            dumps_str(progress_state),
        )


def _recording_redis_factory(redis_url: str, built: list[Any]) -> Callable[[], Awaitable[Any]]:
    """A Redis factory that records every handle it builds, so a rotation is observable."""

    async def _build() -> Any:
        import redis.asyncio as redis_async

        client = redis_async.from_url(redis_url)
        built.append(client)
        return client

    return _build


async def _publish_progress(
    redis_client: Any,
    *,
    channel: str,
    job_id: uuid.UUID,
    seq: int,
    status: str = "running",
    terminal: bool = False,
) -> None:
    """Publish one progress envelope the way a running consumer does."""
    event = ProgressEvent(
        kind="state_change" if terminal else "progress",
        job_id=job_id,
        actor="assembled_progress_actor",
        ts=datetime.now(UTC),
        seq=seq,
        status=status,
        terminal=terminal,
    )
    await redis_client.publish(channel, event.model_dump_json(exclude_none=True))


def _event_frames(frames: list[str]) -> list[dict[str, str]]:
    """The event frames a drive collected, keepalive comments dropped."""
    return [frame for frame in _parse_sse_frames("".join(frames).splitlines()) if "event" in frame]


def _keepalive_count(frames: list[str]) -> int:
    """How many keepalive comments a drive has collected so far."""
    return sum(1 for frame in frames if ": keepalive" in frame)


def _configure_fast_progress_heartbeat(monkeypatch: pytest.MonkeyPatch, *, cap_secs: float) -> None:
    """Shorten the SSE progress heartbeat cap while widening broker-read grace.

    Live credential rotations build and close real asyncpg/Redis pools on the
    same event loop as the open SSE stream. Keeping the short heartbeat cap
    lets keepalive ticks settle promptly, while a 2.0s broker-read grace
    prevents scheduling jitter on loaded runners from firing the outer
    ``sse-redis-read-timeout`` deadline alongside the inner read timeout.
    """
    import taskq.web._stream_broker as broker_module
    import taskq.web.progress as progress_module

    monkeypatch.setattr(progress_module, "_SSE_HEARTBEAT_CAP_SECS", cap_secs)
    monkeypatch.setattr(broker_module, "BROKER_READ_GRACE_SECS", 2.0)


async def _wait_for_rotated_subscription(
    frames: list[str], *, settled: int, description: str
) -> None:
    """Wait until the stream has completed two read cycles on its new subscription.

    A keepalive follows a full broker read cycle, and a cycle begins by settling
    the live Redis generation. Two keepalives past the count observed when the
    rotation returned therefore cannot be a frame that was already in flight:
    the stream has resubscribed on the replacement handle and is reading from it.
    Publishing only after this point keeps a fire-and-forget publish from racing
    the resubscribe, which would drop the event rather than prove anything.
    """
    await wait_for_condition(
        lambda: _keepalive_count(frames) >= settled + 2,
        description=description,
        timeout=15.0,
    )


@pytest.mark.asyncio
@pytest.mark.redis
async def test_client_wiring_follows_rotation_across_pages_dead_letters_and_nested_progress(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str
) -> None:
    """A mid-flight ``reload_credentials()`` moves every read the admin serves
    onto the replacement pool, with the old pool closed before the first
    post-rotation request.

    The admin router and the nested progress router both resolve the client's
    live pool per request, so a read that still used the closed original would
    fail rather than quietly answer from a captured handle.
    """
    tq, built = _rotating_client(pg_dsn, max_size=4, redis_url=redis_url)
    app, _bundle = _client_wired_admin_app(tq, mount_progress=True)
    async with live_lifespan(app), _admin_client(app) as client:
        job_id = await _seed_progress_job(tq.pg_pool, progress_seq=1)

        before = await client.get(f"/jobs/api/job/{job_id}/state")
        assert before.status_code == 200, before.text[:200]
        assert before.json()["progress_seq"] == 1

        await tq.reload_credentials()

        assert built[0].is_closing(), "the rotation must close the pool it replaced"
        assert tq.pg_pool is built[1]
        assert app.state.taskq_client is tq

        async with tq.pg_pool.acquire() as conn:
            await conn.execute(
                f"UPDATE {_SCHEMA_LABEL}.jobs SET progress_seq = $2, "  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
                "progress_state = $3::jsonb WHERE id = $1",
                job_id,
                2,
                dumps_str({"step": 2}),
            )

        rotated = await client.get(f"/jobs/api/job/{job_id}/state")
        assert rotated.status_code == 200, rotated.text[:200]
        assert rotated.json()["progress_seq"] == 2, (
            "the nested progress router must read the replacement pool"
        )

        pages = await client.get("/admin/queues")
        assert pages.status_code == 200, pages.text[:200]
        dead_letters = await client.get("/admin/dead-letters")
        assert dead_letters.status_code == 200, dead_letters.text[:200]
        assert app.state.taskq_stream_pool is None


@pytest.mark.asyncio
@pytest.mark.redis
async def test_shared_streams_follow_rotation_and_keep_their_listen_budget(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In shared mode a live state feed reconnects onto the replacement pool
    after ``reload_credentials()`` and still draws on the same bounded LISTEN
    budget: one surviving stream leaves room for exactly one more, not a fresh
    full allowance from a second semaphore."""
    import taskq.client._taskq as taskq_client_module
    import taskq.web._sse_limit as sse_limit_module
    import taskq.web.admin.sse as sse_module

    # The rotation waits out an acquired LISTEN connection before terminating
    # the pool; tests shrink that bound at its declared seam. The feed notices a
    # silently terminated LISTEN session at its keepalive tick, so the tick is
    # shrunk to the test's scale too.
    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(sse_module, "_KEEPALIVE_INTERVAL", 0.2)
    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    max_size = 4
    tq, built = _rotating_client(pg_dsn, max_size=max_size, redis_url=redis_url)
    app, _bundle = _client_wired_admin_app(tq)
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()

    async with live_lifespan(app), _admin_client(app):
        async with built[0].acquire() as seed_conn:
            running_job = await _seed_running_job(seed_conn, queue="default", worker_id=new_uuid())
        survivor = asyncio.create_task(
            _drive_admin_stream(
                app, "/admin/sse/queues", hold_until=hold, opened=opened, frames=frames
            )
        )
        await asyncio.wait_for(opened.wait(), timeout=5.0)
        # Wait until the feed genuinely checks out a LISTEN connection from the
        # retiring pool so rotation proves reconnection rather than starting
        # directly on the replacement pool.
        await wait_for_condition(
            lambda: built[0].get_size() - built[0].get_idle_size() >= 1,
            description="the live feed checked out its LISTEN connection on the retiring pool",
            timeout=10.0,
        )

        await tq.reload_credentials()
        assert built[0].is_closing()
        assert tq.pg_pool is built[1]

        # The pump notices the terminated LISTEN session at its keepalive and
        # reconnects through the replacement pool; once that connection is
        # checked out, a real cancel reaches the surviving feed.
        await wait_for_condition(
            lambda: built[1].get_size() - built[1].get_idle_size() >= 1,
            description="the surviving feed reconnected to the replacement pool",
            timeout=10.0,
        )
        await tq.cancel(running_job)
        await wait_for_condition(
            lambda: any("state_change" in frame for frame in frames),
            description="the rotated feed delivered the fleet's cancel event",
            timeout=5.0,
        )

        second_hold = asyncio.Event()
        second_opened = asyncio.Event()
        second = asyncio.create_task(
            _drive_admin_stream(
                app, "/admin/sse/jobs", hold_until=second_hold, opened=second_opened
            )
        )
        await asyncio.wait_for(second_opened.wait(), timeout=5.0)

        refused = await asyncio.wait_for(
            _drive_admin_stream(app, "/admin/sse/workers", timeout=5.0), timeout=10.0
        )
        assert refused == 503, (
            "the rotation minted a second LISTEN budget: a third stream was admitted "
            f"over the shared pool's limit of {max_size // 2}; got {refused}"
        )

        hold.set()
        second_hold.set()
        statuses = await asyncio.wait_for(asyncio.gather(survivor, second), timeout=10.0)
        assert statuses == [200, 200]

    assert len(built) == 2


async def _assert_dedicated_stream_budget_available(app: FastAPI) -> None:
    """Open both permits of a dedicated pool's whole-max-size budget and
    release them, proving the previous stream left no permit behind."""
    holds = [asyncio.Event(), asyncio.Event()]
    opened = [asyncio.Event(), asyncio.Event()]
    drives = [
        asyncio.create_task(
            _drive_admin_stream(
                app, topic, hold_until=holds[index], opened=opened[index], timeout=5.0
            )
        )
        for index, topic in enumerate(("/admin/sse/queues", "/admin/sse/jobs"))
    ]
    try:
        for event in opened:
            await asyncio.wait_for(event.wait(), timeout=5.0)
    finally:
        for hold in holds:
            hold.set()
        statuses = await asyncio.wait_for(asyncio.gather(*drives), timeout=10.0)
    assert statuses == [200, 200], f"a leaked stream permit refused one of two streams: {statuses}"


@pytest.mark.asyncio
@pytest.mark.redis
async def test_dedicated_stream_pool_carries_the_whole_max_size_budget_while_pages_render(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A host-dedicated ``stream_pool`` spends its whole ``max_size`` on LISTEN
    streams while page renders keep the (tiny) primary pool, and a primary
    rotation leaves the isolated streams untouched - they keep receiving
    events, and the host's pool is never closed by TaskQ.
    """
    import taskq.client._taskq as taskq_client_module
    import taskq.web._sse_limit as sse_limit_module
    import taskq.web.admin.sse as sse_module

    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(sse_module, "_KEEPALIVE_INTERVAL", 0.2)
    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    stream_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    assert stream_pool is not None
    tq, built = _rotating_client(pg_dsn, max_size=1, redis_url=redis_url)
    app, bundle = _client_wired_admin_app(tq, stream_pool=stream_pool)
    frames: list[str] = []
    holds = [asyncio.Event(), asyncio.Event()]
    opened = [asyncio.Event(), asyncio.Event()]
    drives: list[asyncio.Task[int]] = []
    try:
        async with live_lifespan(app), _admin_client(app) as client:
            assert bundle.stream_pool is stream_pool
            assert app.state.taskq_stream_pool is stream_pool
            async with built[0].acquire() as seed_conn:
                running_job = await _seed_running_job(
                    seed_conn, queue="default", worker_id=new_uuid()
                )

            for index, topic in enumerate(("/admin/sse/queues", "/admin/sse/jobs")):
                drives.append(
                    asyncio.create_task(
                        _drive_admin_stream(
                            app,
                            topic,
                            hold_until=holds[index],
                            opened=opened[index],
                            frames=frames if index == 0 else None,
                        )
                    )
                )
            for event in opened:
                await asyncio.wait_for(event.wait(), timeout=5.0)

            page = await client.get("/admin/queues")
            assert page.status_code == 200, (
                "the page render must stay on the primary pool while the dedicated "
                f"pool's whole budget is in LISTEN streams; got {page.status_code}"
            )

            refused = await _drive_admin_stream(app, "/admin/sse/workers", timeout=5.0)
            assert refused == 503, (
                f"the dedicated pool admitted a third stream over max_size=2: {refused}"
            )

            await tq.reload_credentials()
            assert built[0].is_closing(), "the primary rotation must close the pool it replaced"

            # The stream's LISTEN session lives on the host's pool, so a real
            # cancel published through the rotated primary still reaches it.
            await wait_for_condition(
                lambda: stream_pool.get_size() - stream_pool.get_idle_size() >= 2,
                description="both dedicated LISTEN sessions are checked out",
                timeout=10.0,
            )
            await tq.cancel(running_job)
            await wait_for_condition(
                lambda: any("state_change" in frame for frame in frames),
                description="the isolated LISTEN stream received the fleet's cancel event",
                timeout=5.0,
            )
            rotated_page = await client.get("/admin/queues")
            assert rotated_page.status_code == 200, (
                "page reads must follow the rotated primary while the LISTEN streams stay put"
            )
            assert not stream_pool.is_closing(), "TaskQ must never close the host's stream pool"

        for hold in holds:
            hold.set()
        assert await asyncio.wait_for(asyncio.gather(*drives), timeout=10.0) == [200, 200]
        assert not stream_pool.is_closing(), (
            "TaskQ must leave the host's stream pool open after the admin teardown"
        )
    finally:
        for hold in holds:
            hold.set()
        for drive in drives:
            if not drive.done():
                drive.cancel()
        await asyncio.gather(*drives, return_exceptions=True)
        await stream_pool.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_dedicated_stream_permits_are_released_on_every_exit(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Normal completion, HEAD, a pre-first-chunk disconnect, and cancellation
    each hand both the SSE and LISTEN permits back to the dedicated pool's
    whole-max_size budget."""
    import taskq.web._sse_limit as sse_limit_module

    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    stream_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    assert stream_pool is not None
    tq, _built = _rotating_client(pg_dsn, max_size=1, redis_url=redis_url)
    app, _bundle = _client_wired_admin_app(tq, stream_pool=stream_pool)
    try:
        async with live_lifespan(app):
            assert await _drive_admin_stream(app, "/admin/sse/queues") == 200
            await _assert_dedicated_stream_budget_available(app)

            assert await _drive_admin_stream(app, "/admin/sse/queues", method="HEAD") == 200
            await _assert_dedicated_stream_budget_available(app)

            await _abort_before_first_admin_chunk(app, "/admin/sse/queues")
            await _assert_dedicated_stream_budget_available(app)

            hold = asyncio.Event()
            opened = asyncio.Event()
            cancelled = asyncio.create_task(
                _drive_admin_stream(app, "/admin/sse/queues", hold_until=hold, opened=opened)
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            cancelled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled
            await _assert_dedicated_stream_budget_available(app)
    finally:
        await stream_pool.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_host_render_pool_serves_reads_and_survives_a_client_rotation(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The three-pool assembly: a real client owns the schema, the backend, and
    the rotating Redis handle, a host ``render_pool`` serves every admin read
    and pool-mediated write, and a host ``stream_pool`` carries LISTEN.

    The render pool is created with ``min_size=0``, so a connection existing
    on it after the first page is proof the page read through it. The client's
    ``reload_credentials()`` rotates its own pool and Redis handle while both
    host pools stay the same open objects, an admin mutation still lands
    through the rotated client, and ``TaskQ.close()`` ends an active stream
    without closing either host pool. The mutation's audit-row ride on the
    render pool is pinned in the stub-pool suite
    (``tests/web_admin/test_embedded_mount.py``), where the two pools are
    distinguishable; this assembly's two pools share one database, so pool
    attribution is not observable here.
    """
    import taskq.client._taskq as taskq_client_module
    import taskq.web._sse_limit as sse_limit_module
    import taskq.web.admin.sse as sse_module

    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(sse_module, "_KEEPALIVE_INTERVAL", 0.2)
    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    redis_clients: list[Any] = []

    async def _build_redis() -> Any:
        import redis.asyncio as redis_async

        built_redis = redis_async.from_url(redis_url)
        redis_clients.append(built_redis)
        return built_redis

    render_pool = await asyncpg.create_pool(pg_dsn, min_size=0, max_size=4)
    stream_pool = await asyncpg.create_pool(pg_dsn, min_size=0, max_size=4)
    assert render_pool is not None
    assert stream_pool is not None
    tq, built = _rotating_client(pg_dsn, max_size=4, redis_factory=_build_redis)
    app, bundle = _client_wired_admin_app(
        tq, pg_pool=render_pool, stream_pool=stream_pool, mount_progress=True
    )
    job_id = await _seed_progress_job(pool, progress_seq=5)
    hold = asyncio.Event()
    opened = asyncio.Event()
    survivor: asyncio.Task[int] | None = None
    try:
        async with live_lifespan(app), _admin_client(app) as client:
            assert bundle.pg_pool is render_pool
            assert app.state.taskq_pg_pool is render_pool
            assert app.state.taskq_stream_pool is stream_pool
            assert app.state.taskq_client is tq
            assert render_pool.get_size() == 0, "the host render pool starts with no connections"
            assert await tq.ping_redis() is True

            page = await client.get("/admin/queues")
            assert page.status_code == 200, page.text[:200]
            assert "real-time mode" in page.text
            assert render_pool.get_size() >= 1, (
                "the page's reads must have opened a connection on the host render pool"
            )

            await tq.enqueue(_assembled_actor, _AssembledPayload(value=1))
            counted = await client.get("/admin/jobs/count")
            assert counted.status_code == 200, counted.text[:200]
            assert counted.json() == {"count": 2, "capped": False}, (
                "the render pool must see the seeded job and the job the client enqueued"
            )

            progress = await client.get(f"/admin/jobs/api/job/{job_id}/state")
            assert progress.status_code == 200, progress.text[:200]
            assert progress.json()["progress_seq"] == 5

            dead_letters = await client.get("/admin/dead-letters")
            assert dead_letters.status_code == 200, dead_letters.text[:200]

            redis_before = tq.redis_client
            await tq.reload_credentials()

            assert built[0].is_closing(), "the rotation closes the pool it replaced"
            assert tq.pg_pool is built[1]
            assert tq.redis_client is not redis_before, "the client's Redis handle rotates too"
            assert len(redis_clients) == 2
            assert app.state.taskq_pg_pool is render_pool, "a rotation never moves the override"
            assert app.state.taskq_stream_pool is stream_pool
            assert not render_pool.is_closing()
            assert not stream_pool.is_closing()
            assert await tq.ping_redis() is True

            rotated_page = await client.get("/admin/queues")
            assert rotated_page.status_code == 200, rotated_page.text[:200]
            assert "real-time mode" in rotated_page.text
            rotated_progress = await client.get(f"/admin/jobs/api/job/{job_id}/state")
            assert rotated_progress.status_code == 200, rotated_progress.text[:200]
            assert rotated_progress.json()["progress_seq"] == 5

            token = client.cookies.get("taskq_csrf_token")
            assert token is not None, "the page render minted the CSRF cookie"
            cancelled = await client.post(
                f"/admin/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "rotation check"},
                follow_redirects=False,
            )
            assert cancelled.status_code == 303, cancelled.text[:200]
            async with render_pool.acquire() as conn:
                stamped = await conn.fetchval(
                    f"SELECT cancel_requested_at FROM {_SCHEMA_LABEL}.jobs WHERE id = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the job id is $1-bound.
                    job_id,
                )
            assert stamped is not None, (
                "the backend-mediated mutation must land in the client's schema"
            )

            survivor = asyncio.create_task(
                _drive_admin_stream(
                    app, "/admin/sse/queues", hold_until=hold, opened=opened, timeout=30.0
                )
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            await wait_for_condition(
                lambda: stream_pool.get_size() - stream_pool.get_idle_size() >= 1,
                description="the host stream pool carries the LISTEN connection",
                timeout=10.0,
            )

            await tq.close()

            assert await asyncio.wait_for(survivor, timeout=8.0) == 200, (
                "closing the client must end the active stream cleanly"
            )
            assert not stream_pool.is_closing(), "TaskQ must never close the host stream pool"
            assert not render_pool.is_closing(), "TaskQ must never close the host render pool"
            assert built[1].is_closing()

            closed_page = await client.get("/admin/queues", headers={"Accept": "text/html"})
            assert closed_page.status_code == 503, closed_page.text[:200]

            await tq.open()
            assert (await client.get("/admin/queues")).status_code == 200, (
                "reopening the client restores service on the untouched host pools"
            )

            # The surface reads the host render pool and nothing else: closing it
            # while the client is open fails the pages closed rather than
            # quietly rerouting them onto the client's own pool.
            await render_pool.close()
            orphaned = await client.get("/admin/queues", headers={"Accept": "text/html"})
            assert orphaned.status_code == 503, orphaned.text[:200]
    finally:
        hold.set()
        if survivor is not None and not survivor.done():
            survivor.cancel()
            await asyncio.gather(survivor, return_exceptions=True)
        await render_pool.close()
        await stream_pool.close()


@pytest.mark.asyncio
@pytest.mark.redis
@pytest.mark.parametrize("dedicated", [False, True], ids=["shared", "dedicated"])
@pytest.mark.parametrize("stream_topic", ["queues", "holds"])
async def test_closing_the_client_fails_closed_and_leaves_the_host_stream_pool_open(
    pool: asyncpg.Pool,
    pg_dsn: str,
    redis_url: str,
    dedicated: bool,
    stream_topic: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TaskQ.close()`` under a live app fails every admin surface closed -
    branded HTML outage, machine envelope, DLQ, nested progress, and the
    active stream - in both wiring modes, and a reopened client serves again,
    proving the close left no lease stranded.

    The dedicated ``stream_pool`` isolates LISTEN capacity, not the client
    lifecycle: its streams end with the admin surface, hand back their LISTEN
    connections, and the host's pool is never closed.
    """
    import taskq.client._taskq as taskq_client_module
    import taskq.web._sse_limit as sse_limit_module
    import taskq.web.admin.sse as sse_module

    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(sse_module, "_KEEPALIVE_INTERVAL", 0.2)
    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    stream_pool: asyncpg.Pool | None = None
    if dedicated:
        stream_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=4)
        assert stream_pool is not None
    tq, _built = _rotating_client(pg_dsn, max_size=4, redis_url=redis_url)
    app, _bundle = _client_wired_admin_app(tq, stream_pool=stream_pool, mount_progress=True)
    job_id = await _seed_progress_job(pool, progress_seq=1)
    hold = asyncio.Event()
    opened = asyncio.Event()
    survivor: asyncio.Task[int] | None = None
    try:
        async with live_lifespan(app), _admin_client(app) as client:
            survivor = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/admin/sse/{stream_topic}",
                    hold_until=hold,
                    opened=opened,
                    timeout=30.0,
                )
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)

            await tq.close()

            page = await client.get("/admin/queues", headers={"Accept": "text/html"})
            assert page.status_code == 503, page.text[:200]
            assert page.headers["retry-after"] == "5"

            envelope = await client.get("/admin/jobs/count")
            assert envelope.status_code == 503
            assert envelope.json() == {"detail": "postgres_unavailable"}
            assert envelope.headers["retry-after"] == "2"

            dead_letters = await client.get("/admin/dead-letters")
            assert dead_letters.status_code == 503, dead_letters.text[:200]

            nested = await client.get(f"/jobs/api/job/{job_id}/state")
            assert nested.status_code == 503, nested.text[:200]
            assert nested.json() == {"detail": "postgres_unavailable"}
            assert nested.headers["retry-after"] == "2"

            flow_stream = await _drive_admin_stream(
                app, f"/admin/api/flow/{new_uuid()}/progress/stream", timeout=5.0
            )
            assert flow_stream == 503, (
                "the flow progress stream must be refused before headers, not opened empty"
            )

            # A drive that never ended would fall back to its own 30 s deadline;
            # the client close must end it long before that in both modes.
            assert await asyncio.wait_for(survivor, timeout=8.0) == 200, (
                "a closed client must end the active stream cleanly in both wiring modes"
            )
            if stream_pool is not None:
                await wait_for_condition(
                    lambda: stream_pool.get_size() - stream_pool.get_idle_size() == 0,
                    description="the ended stream released its dedicated LISTEN connection",
                    timeout=10.0,
                )
                assert not stream_pool.is_closing(), "TaskQ must never close the host's stream pool"

            # A new stream is refused before it can take a permit.
            assert await _drive_admin_stream(app, "/admin/sse/queues", timeout=5.0) == 503

            # The closed client's leases were released: a reopened client serves
            # a fresh stream instead of 503.
            await tq.open()
            assert await _drive_admin_stream(app, "/admin/sse/queues") == 200
            assert (await client.get("/admin/queues")).status_code == 200
    finally:
        hold.set()
        if survivor is not None and not survivor.done():
            survivor.cancel()
            await asyncio.gather(survivor, return_exceptions=True)
        if stream_pool is not None:
            await stream_pool.close()


@pytest.mark.asyncio
@pytest.mark.redis
@pytest.mark.parametrize("redis_shape", ["client", "url"], ids=["caller-owned", "client-owned"])
async def test_closing_client_ends_nested_progress_stream(
    pool: asyncpg.Pool,
    pg_dsn: str,
    redis_url: str,
    redis_shape: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closing the client ends an active nested progress stream for either
    Redis ownership mode, without relying on the broker handle being closed."""
    import redis.asyncio as redis_async

    _configure_fast_progress_heartbeat(monkeypatch, cap_secs=0.05)
    supplied_redis = redis_async.from_url(redis_url) if redis_shape == "client" else None
    tq, _built = _rotating_client(
        pg_dsn,
        redis_url=redis_url if redis_shape == "url" else None,
        redis_client=supplied_redis,
    )
    app, _bundle = _client_wired_admin_app(tq)
    job_id = await _seed_progress_job(pool, progress_seq=1)
    hold = asyncio.Event()
    opened = asyncio.Event()
    drive: asyncio.Task[int] | None = None
    try:
        async with live_lifespan(app):
            drive = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/admin/jobs/api/job/{job_id}/progress/stream",
                    hold_until=hold,
                    opened=opened,
                    timeout=30.0,
                )
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)

            await tq.close()

            assert await asyncio.wait_for(drive, timeout=5.0) == 200
    finally:
        hold.set()
        if drive is not None:
            if not drive.done():
                drive.cancel()
            await asyncio.gather(drive, return_exceptions=True)
        if supplied_redis is not None:
            await supplied_redis.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_standalone_client_router_follows_rotation_and_client_lifecycle(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A standalone ``create_router(client=tq)`` built before ``open()`` answers
    503 until the client opens, keeps an active single-job stream alive across
    a real rotation of both the PostgreSQL pool and the Redis client, ends a
    second stream without ``event: done`` when the client closes, and serves
    again when it reopens without re-wiring.

    The opening read goes through the client's live pool, and the post-rotation
    event is published through the client's replacement Redis handle. The
    rotation closes both handles the stream opened on, so the frames before
    ``done`` are what prove the stream followed them.
    """
    _configure_fast_progress_heartbeat(monkeypatch, cap_secs=0.2)

    redis_clients: list[Any] = []
    tq, built = _rotating_client(
        pg_dsn,
        max_size=4,
        redis_factory=_recording_redis_factory(redis_url, redis_clients),
    )
    app = FastAPI()
    app.include_router(create_progress_router(client=tq), prefix="/jobs")
    first_job = await _seed_progress_job(pool, progress_seq=1)
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    second_frames: list[str] = []
    second_hold = asyncio.Event()
    second_opened = asyncio.Event()
    drive: asyncio.Task[int] | None = None
    closing_drive: asyncio.Task[int] | None = None
    try:
        async with _admin_client(app) as client:
            unopened = await client.get(f"/jobs/api/job/{first_job}/state")
            assert unopened.status_code == 503, unopened.text[:200]
            assert unopened.json() == {"detail": "postgres_unavailable"}
            assert unopened.headers["retry-after"] == "2"

            await tq.open()
            ready = await client.get(f"/jobs/api/job/{first_job}/state")
            assert ready.status_code == 200, ready.text[:200]
            assert ready.json()["progress_seq"] == 1

            drive = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/jobs/api/job/{first_job}/progress/stream",
                    hold_until=hold,
                    opened=opened,
                    frames=frames,
                    timeout=60.0,
                )
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            retired_pool = built[0]
            retired_redis = tq.redis_client

            await tq.reload_credentials()

            assert retired_pool.is_closing(), "the rotation must close the pool it replaced"
            assert tq.pg_pool is built[1]
            assert tq.redis_client is not retired_redis
            assert redis_clients == [retired_redis, tq.redis_client]

            channel = progress_channel(_SCHEMA_LABEL, first_job)
            keepalives = _keepalive_count(frames)
            await _wait_for_rotated_subscription(
                frames,
                settled=keepalives,
                description="the stream resubscribed on the replacement Redis handle",
            )
            await _publish_progress(tq.redis_client, channel=channel, job_id=first_job, seq=2)
            await wait_for_condition(
                lambda: any("event: progress" in frame and '"seq":2' in frame for frame in frames),
                description="the rotated stream delivered the post-rotation progress event",
                timeout=15.0,
            )

            await _set_job_progress(
                tq.pg_pool,
                first_job,
                progress_seq=3,
                status="succeeded",
                progress_state={"step": 3},
            )
            await _publish_progress(
                tq.redis_client,
                channel=channel,
                job_id=first_job,
                seq=3,
                status="succeeded",
                terminal=True,
            )
            await wait_for_condition(
                lambda: any("event: done" in frame for frame in frames),
                description="the rotated stream completed after its terminal event",
                timeout=15.0,
            )
            assert await asyncio.wait_for(drive, timeout=10.0) == 200
            drive = None

            first_events = _event_frames(frames)
            assert [frame["event"] for frame in first_events] == [
                "progress",
                "progress",
                "terminal",
                "done",
            ], first_events

            second_job = await _seed_progress_job(tq.pg_pool, progress_seq=1)
            closing_drive = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/jobs/api/job/{second_job}/progress/stream",
                    hold_until=second_hold,
                    opened=second_opened,
                    frames=second_frames,
                    timeout=60.0,
                )
            )
            await asyncio.wait_for(second_opened.wait(), timeout=5.0)

            await tq.close()

            assert await asyncio.wait_for(closing_drive, timeout=10.0) == 200
            closing_drive = None
            assert [frame["event"] for frame in _event_frames(second_frames)] == ["progress"], (
                "closing the client must end the stream without event: done"
            )

            closed = await client.get(f"/jobs/api/job/{second_job}/state")
            assert closed.status_code == 503, closed.text[:200]
            assert closed.json() == {"detail": "postgres_unavailable"}

            await tq.open()
            reopened = await client.get(f"/jobs/api/job/{second_job}/state")
            assert reopened.status_code == 200, reopened.text[:200]
            assert (
                await _drive_admin_stream(
                    app, f"/jobs/api/job/{second_job}/progress/stream", timeout=10.0
                )
                == 200
            ), "reopening the client must restore the stream on the same router"
    finally:
        hold.set()
        second_hold.set()
        for pending in (drive, closing_drive):
            if pending is not None and not pending.done():
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
        await tq.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_nested_admin_tree_stream_reconciles_on_the_replacement_pool(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A nested admin tree stream follows a real credential rotation on both
    stores: a live progress event arrives through the replacement Redis handle,
    and a root that goes terminal only in the replacement PostgreSQL pool, with
    no terminal publish, is caught by the heartbeat reconciliation.

    The reconciliation answer is the frame whose payload is the row's
    ``progress_state``, so a terminal frame carrying the new step proves the
    stream read the replacement pool rather than a published message.
    """
    _configure_fast_progress_heartbeat(monkeypatch, cap_secs=0.2)

    redis_clients: list[Any] = []
    tq, built = _rotating_client(
        pg_dsn,
        max_size=4,
        redis_factory=_recording_redis_factory(redis_url, redis_clients),
    )
    app, _bundle = _client_wired_admin_app(tq)
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    drive: asyncio.Task[int] | None = None
    try:
        async with live_lifespan(app), _admin_client(app):
            root_job = await _seed_progress_job(tq.pg_pool, progress_seq=1)
            drive = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/admin/jobs/api/job/{root_job}/progress/stream?include_children=true",
                    hold_until=hold,
                    opened=opened,
                    frames=frames,
                    timeout=60.0,
                )
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            retired_redis = tq.redis_client

            await tq.reload_credentials()

            assert built[0].is_closing(), "the rotation must close the pool it replaced"
            assert tq.pg_pool is built[1]
            assert tq.redis_client is not retired_redis
            assert redis_clients == [retired_redis, tq.redis_client]

            keepalives = _keepalive_count(frames)
            await _wait_for_rotated_subscription(
                frames,
                settled=keepalives,
                description="the tree stream resubscribed on the replacement Redis handle",
            )
            await _publish_progress(
                tq.redis_client,
                channel=progress_channel(_SCHEMA_LABEL, root_job),
                job_id=root_job,
                seq=2,
            )
            await wait_for_condition(
                lambda: any('"seq":2' in frame for frame in frames),
                description="the tree stream delivered an event from the replacement Redis client",
                timeout=15.0,
            )

            await _set_job_progress(
                tq.pg_pool,
                root_job,
                progress_seq=3,
                status="succeeded",
                progress_state={"step": 3},
            )
            await wait_for_condition(
                lambda: any("event: done" in frame for frame in frames),
                description="reconciliation read the replacement pool and closed the tree",
                timeout=15.0,
            )
            assert await asyncio.wait_for(drive, timeout=10.0) == 200
            drive = None

            events = _event_frames(frames)
            kinds = [frame["event"] for frame in events]
            assert kinds[-1] == "done", kinds
            assert kinds.count("terminal") == 1, kinds
            published = [
                position
                for position, frame in enumerate(events)
                if frame["event"] == "progress" and '"seq":2' in frame["data"]
            ]
            assert len(published) == 1, kinds
            assert published[0] < kinds.index("terminal"), (
                "the event from the replacement Redis client must arrive before the reconciled terminal"
            )
            terminal = next(frame for frame in events if frame["event"] == "terminal")
            assert json.loads(terminal["data"]) == {"step": 3}, (
                "the terminal frame must carry the row the replacement pool read"
            )
    finally:
        hold.set()
        if drive is not None and not drive.done():
            drive.cancel()
            await asyncio.gather(drive, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.redis
async def test_stacked_host_pool_override_survives_rotation_and_follows_a_swap(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The three-source admin stack: the client rotates its own pool and Redis
    handle while a host ``pg_pool=`` override keeps serving the nested tree
    stream.

    The stream follows the client's replacement Redis client, keeps reading the
    override across the rotation, moves onto a replacement override the host
    assigns, and ends cleanly on ``TaskQ.close()`` without TaskQ closing either
    host pool.
    """
    _configure_fast_progress_heartbeat(monkeypatch, cap_secs=0.2)

    redis_clients: list[Any] = []
    render_one = await asyncpg.create_pool(pg_dsn, min_size=0, max_size=4)
    render_two = await asyncpg.create_pool(pg_dsn, min_size=0, max_size=4)
    assert render_one is not None
    assert render_two is not None
    tq, built = _rotating_client(
        pg_dsn,
        max_size=4,
        redis_factory=_recording_redis_factory(redis_url, redis_clients),
    )
    app, bundle = _client_wired_admin_app(tq, pg_pool=render_one)
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    second_frames: list[str] = []
    second_hold = asyncio.Event()
    second_opened = asyncio.Event()
    drive: asyncio.Task[int] | None = None
    try:
        async with live_lifespan(app), _admin_client(app):
            assert bundle.pg_pool is render_one
            assert app.state.taskq_pg_pool is render_one
            root_job = await _seed_progress_job(tq.pg_pool, progress_seq=1)
            drive = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/admin/jobs/api/job/{root_job}/progress/stream?include_children=true",
                    hold_until=hold,
                    opened=opened,
                    frames=frames,
                    timeout=60.0,
                )
            )
            await asyncio.wait_for(opened.wait(), timeout=5.0)
            assert render_one.get_size() >= 1, (
                "the opening read must go through the host's primary pool override"
            )

            retired_redis = tq.redis_client
            await tq.reload_credentials()

            assert built[0].is_closing(), "the rotation must close the pool it replaced"
            assert tq.redis_client is not retired_redis
            assert redis_clients == [retired_redis, tq.redis_client]
            assert app.state.taskq_pg_pool is render_one, (
                "a credential rotation must not move the host's primary pool override"
            )
            assert not render_one.is_closing()
            assert render_two.get_size() == 0, (
                "no read may reach the swapped-in pool before the host assigns it"
            )

            keepalives = _keepalive_count(frames)
            await _wait_for_rotated_subscription(
                frames,
                settled=keepalives,
                description="the stacked tree stream resubscribed on the replacement Redis handle",
            )
            await _publish_progress(
                tq.redis_client,
                channel=progress_channel(_SCHEMA_LABEL, root_job),
                job_id=root_job,
                seq=2,
            )
            await wait_for_condition(
                lambda: any('"seq":2' in frame for frame in frames),
                description="the stacked tree stream followed the client's Redis rotation",
                timeout=15.0,
            )

            app.state.taskq_pg_pool = render_two
            await _set_job_progress(
                built[1],
                root_job,
                progress_seq=3,
                status="succeeded",
                progress_state={"step": 3},
            )
            await wait_for_condition(
                lambda: (
                    render_two.get_size() >= 1 and any("event: done" in frame for frame in frames)
                ),
                description="the tree stream reconciled on the swapped-in pool and closed",
                timeout=20.0,
            )
            assert await asyncio.wait_for(drive, timeout=10.0) == 200
            drive = None
            assert [frame["event"] for frame in _event_frames(frames)][-2:] == [
                "terminal",
                "done",
            ], _event_frames(frames)
            assert not render_one.is_closing()
            assert not render_two.is_closing()

            still_running = await _seed_progress_job(built[1], progress_seq=1)
            drive = asyncio.create_task(
                _drive_admin_stream(
                    app,
                    f"/admin/jobs/api/job/{still_running}/progress/stream?include_children=true",
                    hold_until=second_hold,
                    opened=second_opened,
                    frames=second_frames,
                    timeout=60.0,
                )
            )
            await asyncio.wait_for(second_opened.wait(), timeout=5.0)

            await tq.close()

            assert await asyncio.wait_for(drive, timeout=10.0) == 200, (
                "closing the client must end the active tree stream cleanly"
            )
            drive = None
            assert "done" not in [frame["event"] for frame in _event_frames(second_frames)]
            assert not render_one.is_closing(), "TaskQ must never close a host primary pool"
            assert not render_two.is_closing(), "TaskQ must never close the swapped-in host pool"
            for host_pool in (render_one, render_two):
                async with host_pool.acquire() as conn:
                    assert await conn.fetchval("SELECT 1") == 1
    finally:
        hold.set()
        second_hold.set()
        if drive is not None and not drive.done():
            drive.cancel()
            await asyncio.gather(drive, return_exceptions=True)
        await render_one.close()
        await render_two.close()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_deferred_raw_wiring_binds_live_resources_and_follows_a_host_rotation(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str
) -> None:
    """The deferred raw shape a host builds before its lifespan: the readiness
    boundary publishes the pool and Redis handle, DLQ reads go through the
    live-pool read adapter, and a host rotation of ``taskq_pg_pool`` (the
    ``taskq ui serve`` shape) is followed without re-wiring."""
    import redis.asyncio as redis_async

    redis_client = redis_async.from_url(redis_url)
    bundle = create_router(schema=_SCHEMA_LABEL, base_path="/admin")
    assert bundle.pg_pool is None, "construction must not invent a pool"
    app = FastAPI()
    app.include_router(bundle.router, prefix="/admin")
    replacement: asyncpg.Pool | None = None

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncGenerator[None]:
        setup_admin_state(application, bundle, pg_pool=pool, redis_client=redis_client)
        yield

    app.router.lifespan_context = lifespan
    try:
        async with live_lifespan(app), _admin_client(app) as client:
            assert app.state.taskq_pg_pool is pool
            assert app.state.taskq_redis_client is redis_client
            assert app.state.taskq_client is None

            dead_letters = await client.get("/admin/dead-letters")
            assert dead_letters.status_code == 200, dead_letters.text[:200]

            replacement = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
            assert replacement is not None
            app.state.taskq_pg_pool = replacement
            await pool.close()

            assert (await client.get("/admin/dead-letters")).status_code == 200, (
                "the read adapter must resolve the live pool, not the closed original"
            )
            assert (await client.get("/admin/queues")).status_code == 200
    finally:
        if replacement is not None:
            await replacement.close()
        await redis_client.aclose()


@pytest.mark.asyncio
@pytest.mark.redis
async def test_custom_csrf_form_route_runs_on_a_client_wired_admin_app(
    pool: asyncpg.Pool, pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A host's custom GET→POST form registered on ``bundle.router`` uses the
    public ``get_csrf_token``/``validate_csrf`` surface through the real
    assembled app, independent of the admin's own actions gate."""
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "false")

    def _register_broadcast(bundle: AdminBundle) -> None:
        @bundle.router.get("/host/broadcast")
        def broadcast_form(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
            token: Annotated[str, Depends(get_csrf_token)],
        ) -> dict[str, str]:
            return {"token": token}

        @bundle.router.post("/host/broadcast")
        async def broadcast(  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
            _csrf: Annotated[None, Depends(validate_csrf)],
        ) -> dict[str, bool]:
            return {"accepted": True}

    tq, _built = _rotating_client(pg_dsn, max_size=2, redis_url=redis_url)
    app, _bundle = _client_wired_admin_app(tq, host_routes=_register_broadcast)
    async with live_lifespan(app), _admin_client(app) as client:
        form = await client.get("/admin/host/broadcast")
        assert form.status_code == 200, form.text[:200]
        token = form.json()["token"]
        assert client.cookies.get("taskq_csrf_token") == token

        accepted = await client.post("/admin/host/broadcast", data={"csrf_token": token})
        assert accepted.status_code == 200, accepted.text[:200]
        assert accepted.json() == {"accepted": True}

        refused = await client.post("/admin/host/broadcast", data={"csrf_token": "stale"})
        assert refused.status_code == 403


@pytest.mark.integration
@pytest.mark.saml
def test_saml_replay_store_is_shared_through_client_wired_admin_replicas(
    pool: asyncpg.Pool, pg_dsn: str
) -> None:
    """Two admin replicas wired through their own ``TaskQ`` clients share the
    Postgres SAML replay store: an assertion replica A consumed is refused on
    replica B, and the consumed rows are visible in the schema A wrote."""
    pytest.importorskip("onelogin.saml2.auth")
    from fastapi.testclient import TestClient

    from taskq.web.admin.auth.saml import create_saml_auth
    from tests._sso_saml_crypto import build_saml_response
    from tests.test_sso_saml import (
        _TEST_BASE_URL,  # pyright: ignore[reportPrivateUsage]  # Why: shared fixture constant, the base URL the fixture crypto is built for.
        _correlation_cookie,  # pyright: ignore[reportPrivateUsage]  # Why: shared helper, the same capture semantics as the single-bundle suites.
        _do_login,  # pyright: ignore[reportPrivateUsage]  # Why: shared helper (spies OneLogin's login to return the issued request ID).
    )

    def _replica() -> TestClient:
        tq = TaskQ(dsn=pg_dsn, schema=_SCHEMA_LABEL)
        app, _bundle = _client_wired_admin_app(tq)
        sso = create_saml_auth(_saml_config(), base_path="/admin")
        app.include_router(sso.router, prefix="/admin")
        return TestClient(app, base_url=_TEST_BASE_URL)

    with _replica() as client_a, _replica() as client_b:
        request_id = _do_login(client_a)
        correlation_cookie = _correlation_cookie(client_a)
        response = build_saml_response(nameid="shared-replay-user", in_response_to=request_id)

        accepted = client_a.post(
            "/admin/callback", data={"SAMLResponse": response}, follow_redirects=False
        )
        assert accepted.headers.get("location") == "/admin", (
            "the honest login must be accepted; the repro is void otherwise"
        )
        assert "taskq_session=" in accepted.headers.get("set-cookie", "")

        client_b.cookies.set("taskq_saml_request", correlation_cookie)
        replayed = client_b.post(
            "/admin/callback", data={"SAMLResponse": response}, follow_redirects=False
        )

    assert "error=authentication+failed" in replayed.headers.get("location", ""), (
        "the sibling replica must refuse the assertion the first replica consumed; "
        f"got redirect to {replayed.headers.get('location')!r}"
    )
    assert "taskq_session=" not in replayed.headers.get("set-cookie", "")
    assert asyncio.run(_saml_replay_rows(pg_dsn, _SCHEMA_LABEL)) > 0, (
        "the replay gate must have written its shared Postgres rows"
    )


async def _saml_replay_rows(dsn: str, schema: str) -> int:
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".saml_replay_store'  # noqa: S608  # Why: fixture-owned schema identifier; the query binds no values.
        )
    finally:
        await conn.close()
    return int(rows or 0)


def _saml_config() -> Any:
    """The fixture IdP's SAML service-provider config.

    Imported lazily and typed ``Any`` at the optional-extra boundary: the
    ``saml`` extra is not a base dependency, so importing the config class at
    module scope would make this whole integration module require it. The
    owning tests guard with ``importorskip``.
    """
    from taskq.web.admin.auth.saml import SAMLAuthConfig
    from tests._sso_saml_crypto import (
        ACS_URL,
        IDP_CERT_PEM,
        IDP_ENTITY_ID,
        SP_ENTITY_ID,
    )

    return SAMLAuthConfig(
        entity_id=SP_ENTITY_ID,
        acs_url=ACS_URL,
        idp_entity_id=IDP_ENTITY_ID,
        idp_sso_url="https://idp.test.invalid/sso",
        idp_x509_cert=IDP_CERT_PEM,
        session_secret="s" * 32,
        secure_cookie=False,
    )


async def _issue_saml_login(client: httpx.AsyncClient) -> str:
    """Start a SAML login and return the AuthnRequest ID it issued."""
    from onelogin.saml2.auth import OneLogin_Saml2_Auth

    issued: list[str] = []
    original_login = OneLogin_Saml2_Auth.login

    def spy_login(self: Any, *args: Any, **kwargs: Any) -> Any:
        url = original_login(self, *args, **kwargs)
        request_id = self.get_last_request_id()
        if isinstance(request_id, str):
            issued.append(request_id)
        return url

    OneLogin_Saml2_Auth.login = spy_login
    try:
        response = await client.get("/admin/login", follow_redirects=False)
        assert response.status_code == 302
    finally:
        OneLogin_Saml2_Auth.login = original_login
    assert issued, "/admin/login issued no AuthnRequest ID"
    return issued[-1]


@pytest.mark.asyncio
@pytest.mark.saml
async def test_saml_callback_refuses_a_session_after_the_client_closes(
    pool: asyncpg.Pool, pg_dsn: str
) -> None:
    """A client-wired SAML callback discovered after ``TaskQ.close()`` answers
    the auth-failure redirect and mints no session: it refuses rather than
    falling back to process-local replay state."""
    pytest.importorskip("onelogin.saml2.auth")
    from taskq.web.admin.auth.saml import create_saml_auth
    from tests._sso_saml_crypto import build_saml_response
    from tests.test_sso_saml import _TEST_BASE_URL  # pyright: ignore[reportPrivateUsage]  # Why: the ACS URL the fixture crypto is built for.

    tq = TaskQ(dsn=pg_dsn, schema=_SCHEMA_LABEL)
    app, _bundle = _client_wired_admin_app(tq)
    app.include_router(create_saml_auth(_saml_config(), base_path="/admin").router, prefix="/admin")

    async with live_lifespan(app), _admin_client(app, base_url=_TEST_BASE_URL) as client:
        request_id = await _issue_saml_login(client)
        response = build_saml_response(nameid="closed-client-user", in_response_to=request_id)

        await tq.close()
        refused = await client.post(
            "/admin/callback",
            data={"SAMLResponse": response},
            follow_redirects=False,
        )

    assert refused.status_code == 302, refused.text[:200]
    assert refused.headers["location"].startswith("/admin?error="), (
        "a closed client must refuse the callback through the auth-failure redirect"
    )
    assert "taskq_session=" not in refused.headers.get("set-cookie", ""), (
        "no session may be minted on a replay store that could not resolve a live pool"
    )


@pytest.mark.asyncio
@pytest.mark.saml
async def test_saml_replay_store_follows_pool_rotation(pool: asyncpg.Pool, pg_dsn: str) -> None:
    """The SAML callback resolves the shared replay store from the client's
    live pool: an honest login accepted before ``reload_credentials()`` and a
    second one accepted after it both mint a session, so the callback is not
    pinned to the closed original pool."""
    pytest.importorskip("onelogin.saml2.auth")
    from taskq.web.admin.auth.saml import create_saml_auth
    from tests._sso_saml_crypto import build_saml_response
    from tests.test_sso_saml import _TEST_BASE_URL  # pyright: ignore[reportPrivateUsage]  # Why: the ACS URL the fixture crypto is built for.

    tq, built = _rotating_client(pg_dsn, max_size=4)
    app, _bundle = _client_wired_admin_app(tq)
    app.include_router(create_saml_auth(_saml_config(), base_path="/admin").router, prefix="/admin")

    async with live_lifespan(app), _admin_client(app, base_url=_TEST_BASE_URL) as client:

        async def _login_and_callback(name_id: str) -> httpx.Response:
            request_id = await _issue_saml_login(client)
            response = build_saml_response(nameid=name_id, in_response_to=request_id)
            return await client.post(
                "/admin/callback",
                data={"SAMLResponse": response},
                follow_redirects=False,
            )

        first = await _login_and_callback("before-rotation")
        assert first.headers.get("location") == "/admin", (
            "the honest login must be accepted before the rotation"
        )

        await tq.reload_credentials()
        assert built[0].is_closing(), "the rotation must close the pool it replaced"

        second = await _login_and_callback("after-rotation")

    assert second.headers.get("location") == "/admin", (
        "the callback must resolve the replacement pool's replay store; got "
        f"{second.headers.get('location')!r}"
    )
    assert "taskq_session=" in second.headers.get("set-cookie", "")


@pytest.mark.asyncio
async def test_flow_progress_stream_rebuilds_its_display_after_primary_rotation(
    pool: asyncpg.Pool, pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The flow progress stream re-resolves its primary pool on every poll:
    after ``reload_credentials()`` it emits the replacement pool's fresh
    ``display`` frame (identity change resets the baseline) instead of polling
    the closed original."""
    import taskq.client._taskq as taskq_client_module
    import taskq.web._sse_limit as sse_limit_module

    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    tq, built = _rotating_client(pg_dsn, max_size=4)
    app, _bundle = _client_wired_admin_app(tq)
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    async with live_lifespan(app), _admin_client(app):
        drive = asyncio.create_task(
            _drive_admin_stream(
                app,
                f"/admin/api/flow/{new_uuid()}/progress/stream",
                hold_until=hold,
                opened=opened,
                frames=frames,
                timeout=40.0,
            )
        )
        await asyncio.wait_for(opened.wait(), timeout=5.0)
        await wait_for_condition(
            lambda: sum("event: display" in frame for frame in frames) >= 1,
            description="the flow progress stream sent its first display frame",
            timeout=10.0,
        )

        await tq.reload_credentials()
        assert built[0].is_closing()

        await wait_for_condition(
            lambda: sum("event: display" in frame for frame in frames) >= 2,
            description="the flow progress stream rebuilt its display on the replacement pool",
            timeout=10.0,
        )

        hold.set()
        assert await asyncio.wait_for(drive, timeout=10.0) == 200


@pytest.mark.asyncio
async def test_holds_feed_rebackfills_after_primary_rotation(
    pool: asyncpg.Pool, pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The holds feed's ``HitlListener`` reconnects onto the client's
    replacement pool and re-runs its backfill after ``reload_credentials()``,
    proving the LISTEN+backfill transport follows rotation, not a captured
    pool."""
    import taskq.client._taskq as taskq_client_module
    import taskq.web._sse_limit as sse_limit_module
    import taskq.web.admin.sse as sse_module

    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(sse_module, "_KEEPALIVE_INTERVAL", 0.2)
    monkeypatch.setattr(sse_limit_module, "_SEMAPHORES", {})

    tq, _built = _rotating_client(pg_dsn, max_size=4)
    app, _bundle = _client_wired_admin_app(tq)
    frames: list[str] = []
    hold = asyncio.Event()
    opened = asyncio.Event()
    async with live_lifespan(app), _admin_client(app):
        drive = asyncio.create_task(
            _drive_admin_stream(
                app,
                "/admin/sse/holds",
                hold_until=hold,
                opened=opened,
                frames=frames,
                timeout=60.0,
            )
        )
        await asyncio.wait_for(opened.wait(), timeout=5.0)
        await wait_for_condition(
            lambda: sum("backfilled" in frame for frame in frames) >= 1,
            description="the holds feed sent its first backfill snapshot",
            timeout=10.0,
        )
        backfills = sum("backfilled" in frame for frame in frames)

        await tq.reload_credentials()

        await wait_for_condition(
            lambda: sum("backfilled" in frame for frame in frames) > backfills,
            description="the holds feed re-backfilled on the replacement pool",
            timeout=20.0,
        )

        hold.set()
        assert await asyncio.wait_for(drive, timeout=10.0) == 200


@pytest.mark.asyncio
@pytest.mark.redis
async def test_shared_blueprint_bound_apps_serve_isolated_live_data_headers_and_mutations(
    pg_dsn: str, redis_url: str
) -> None:
    """One compiled blueprint bound to two apps with separate clients, schemas,
    and settings serves each app's own live data, framing, cookies, and mutations."""
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    first_schema = f"{_SCHEMA_LABEL}_data_a"
    second_schema = f"{_SCHEMA_LABEL}_data_b"
    async with _migrated_schema(pg_dsn, first_schema), _migrated_schema(pg_dsn, second_schema):
        first_client, _ = _rotating_client(
            pg_dsn, schema=first_schema, max_size=4, redis_url=redis_url
        )
        second_client, _ = _rotating_client(
            pg_dsn, schema=second_schema, max_size=4, redis_url=redis_url
        )
        first_settings = _app_settings(
            first_schema,
            TASKQ_ADMIN_ACTIONS_ENABLED="true",
            TASKQ_ADMIN_UI_FRAME_ANCESTORS="self",
            TASKQ_ADMIN_UI_SECURE_COOKIES="true",
            TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="7.5",
        )
        second_settings = _app_settings(
            second_schema,
            TASKQ_ADMIN_ACTIONS_ENABLED="true",
            TASKQ_ADMIN_UI_FRAME_ANCESTORS="none",
            TASKQ_ADMIN_UI_SECURE_COOKIES="false",
            TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="1.5",
        )
        first_bundle = blueprint.bind(client=first_client, settings=first_settings)
        second_bundle = blueprint.bind(client=second_client, settings=second_settings)
        assert first_bundle.router is second_bundle.router
        first_app = _blueprint_admin_app(first_bundle, first_client)
        second_app = _blueprint_admin_app(second_bundle, second_client)

        async with (
            live_lifespan(first_app),
            live_lifespan(second_app),
            _admin_client(first_app, base_url="https://alpha") as first_http,
            _admin_client(second_app, base_url="http://beta") as second_http,
        ):
            assert await first_client.ping_redis() is True
            assert await second_client.ping_redis() is True
            assert first_app.state.taskq_templates.globals["poll_interval_ms"] == 7500
            assert second_app.state.taskq_templates.globals["poll_interval_ms"] == 1500

            async with first_client.pg_pool.acquire() as conn:
                first_job = await _seed_running_job(
                    conn, queue="alpha", worker_id=new_uuid(), schema=first_schema
                )
            async with second_client.pg_pool.acquire() as conn:
                second_job = await _seed_running_job(
                    conn, queue="beta", worker_id=new_uuid(), schema=second_schema
                )
                second_other_job = await _seed_running_job(
                    conn, queue="beta", worker_id=new_uuid(), schema=second_schema
                )

            first_count = await first_http.get("/admin/jobs/count")
            second_count = await second_http.get("/admin/jobs/count")
            assert first_count.status_code == 200, first_count.text
            assert second_count.status_code == 200, second_count.text
            assert first_count.json() == {"count": 1, "capped": False}
            assert second_count.json() == {"count": 2, "capped": False}
            assert (await first_http.get(f"/admin/jobs/{first_job}")).status_code == 200
            assert (await first_http.get(f"/admin/jobs/{second_job}")).status_code == 404
            assert (await second_http.get(f"/admin/jobs/{first_job}")).status_code == 404
            assert (await second_http.get(f"/admin/jobs/{second_job}")).status_code == 200

            first_page = await first_http.get("/admin/queues")
            second_page = await second_http.get("/admin/queues")
            assert first_page.status_code == 200, first_page.text[:200]
            assert second_page.status_code == 200, second_page.text[:200]
            assert first_page.headers["x-frame-options"] == "SAMEORIGIN"
            assert first_page.headers["content-security-policy"] == "frame-ancestors 'self'"
            assert second_page.headers["x-frame-options"] == "DENY"
            assert second_page.headers["content-security-policy"] == "frame-ancestors 'none'"

            def csrf_cookie_attributes(response: httpx.Response) -> list[str]:
                line = next(
                    cookie
                    for cookie in response.headers.get_list("set-cookie")
                    if cookie.lower().startswith("taskq_csrf_token=")
                )
                return [part.strip().lower() for part in line.split(";")]

            assert "secure" in csrf_cookie_attributes(first_page)
            assert "secure" not in csrf_cookie_attributes(second_page)

            first_token = first_http.cookies.get("taskq_csrf_token")
            assert first_token
            first_cancel = await first_http.post(
                f"/admin/jobs/{first_job}/cancel",
                data={"csrf_token": first_token, "reason": "first app only"},
                follow_redirects=False,
            )
            assert first_cancel.status_code == 303, first_cancel.text[:200]
            async with first_client.pg_pool.acquire() as first_conn:
                first_stamped = await first_conn.fetchval(
                    f"SELECT cancel_requested_at FROM {first_schema}.jobs WHERE id = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the job id is $1-bound.
                    first_job,
                )
            async with second_client.pg_pool.acquire() as second_conn:
                second_untouched = await second_conn.fetchval(
                    f"SELECT cancel_requested_at FROM {second_schema}.jobs WHERE id = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the job id is $1-bound.
                    second_job,
                )
                second_other_untouched = await second_conn.fetchval(
                    f"SELECT cancel_requested_at FROM {second_schema}.jobs WHERE id = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the job id is $1-bound.
                    second_other_job,
                )
            assert first_stamped is not None
            assert second_untouched is None
            assert second_other_untouched is None

            cross_cancel = await first_http.post(
                f"/admin/jobs/{second_job}/cancel",
                data={"csrf_token": first_token, "reason": "cross app"},
                follow_redirects=False,
            )
            assert cross_cancel.status_code == 404
            second_token = second_http.cookies.get("taskq_csrf_token")
            assert second_token
            second_cancel = await second_http.post(
                f"/admin/jobs/{second_job}/cancel",
                data={"csrf_token": second_token, "reason": "second app only"},
                follow_redirects=False,
            )
            assert second_cancel.status_code == 303, second_cancel.text[:200]
            async with second_client.pg_pool.acquire() as second_conn:
                second_stamped = await second_conn.fetchval(
                    f"SELECT cancel_requested_at FROM {second_schema}.jobs WHERE id = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the job id is $1-bound.
                    second_job,
                )
                second_other_still = await second_conn.fetchval(
                    f"SELECT cancel_requested_at FROM {second_schema}.jobs WHERE id = $1",  # noqa: S608  # Why: fixture-owned schema identifier; the job id is $1-bound.
                    second_other_job,
                )
            assert second_stamped is not None
            assert second_other_still is None


@pytest.mark.asyncio
@pytest.mark.redis
async def test_shared_blueprint_nested_progress_streams_keep_independent_budgets_and_revocation(
    pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each bound app enforces its own nested progress cap and verifier against
    real PostgreSQL and Redis, releasing permits on close, abort, and revocation."""
    _configure_fast_progress_heartbeat(monkeypatch, cap_secs=0.1)
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    first_schema = f"{_SCHEMA_LABEL}_sse_a"
    second_schema = f"{_SCHEMA_LABEL}_sse_b"
    allow_first = {"value": True}

    async def first_verifier(_request: Request) -> bool:
        return allow_first["value"]

    async def second_verifier(_request: Request) -> bool:
        return True

    async with _migrated_schema(pg_dsn, first_schema), _migrated_schema(pg_dsn, second_schema):
        first_client, _ = _rotating_client(
            pg_dsn, schema=first_schema, max_size=4, redis_url=redis_url
        )
        second_client, _ = _rotating_client(
            pg_dsn, schema=second_schema, max_size=4, redis_url=redis_url
        )
        first_bundle = blueprint.bind(
            client=first_client,
            session_verifier=first_verifier,
            settings=_app_settings(first_schema, TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="1"),
        )
        second_bundle = blueprint.bind(
            client=second_client,
            session_verifier=second_verifier,
            settings=_app_settings(second_schema, TASKQ_PROGRESS_MAX_SSE_CONNECTIONS="2"),
        )
        first_app = _blueprint_admin_app(first_bundle, first_client)
        second_app = _blueprint_admin_app(second_bundle, second_client)

        holds: list[asyncio.Event] = []
        drives: list[asyncio.Task[int]] = []
        try:
            async with (
                live_lifespan(first_app),
                live_lifespan(second_app),
                settled_sse_shutdown_watcher(),
            ):
                first_job = await _seed_progress_job(
                    first_client.pg_pool, progress_seq=1, schema=first_schema
                )
                second_job = await _seed_progress_job(
                    second_client.pg_pool, progress_seq=1, schema=second_schema
                )
                first_path = f"/admin/jobs/api/job/{first_job}/progress/stream"
                second_path = f"/admin/jobs/api/job/{second_job}/progress/stream"

                first_hold = asyncio.Event()
                first_opened = asyncio.Event()
                holds.append(first_hold)
                first_drive = asyncio.create_task(
                    _drive_admin_stream(
                        first_app,
                        first_path,
                        hold_until=first_hold,
                        opened=first_opened,
                        timeout=60.0,
                        settle_watcher=False,
                    )
                )
                drives.append(first_drive)
                await asyncio.wait_for(first_opened.wait(), timeout=5.0)
                assert (
                    await _drive_admin_stream(
                        first_app, first_path, timeout=5.0, settle_watcher=False
                    )
                    == 429
                )

                second_holds = [asyncio.Event(), asyncio.Event()]
                second_opened = [asyncio.Event(), asyncio.Event()]
                holds.extend(second_holds)
                second_drives = [
                    asyncio.create_task(
                        _drive_admin_stream(
                            second_app,
                            second_path,
                            hold_until=second_holds[index],
                            opened=second_opened[index],
                            timeout=60.0,
                            settle_watcher=False,
                        )
                    )
                    for index in range(2)
                ]
                drives.extend(second_drives)
                for opened in second_opened:
                    await asyncio.wait_for(opened.wait(), timeout=5.0)
                assert (
                    await _drive_admin_stream(
                        second_app, second_path, timeout=5.0, settle_watcher=False
                    )
                    == 429
                )

                first_hold.set()
                assert await asyncio.wait_for(first_drive, timeout=10.0) == 200
                assert (
                    await _drive_admin_stream(
                        first_app, first_path, timeout=10.0, settle_watcher=False
                    )
                    == 200
                )
                await _abort_before_first_admin_chunk(first_app, first_path, settle_watcher=False)
                assert (
                    await _drive_admin_stream(
                        first_app, first_path, timeout=10.0, settle_watcher=False
                    )
                    == 200
                )

                for hold in second_holds:
                    hold.set()
                assert await asyncio.wait_for(asyncio.gather(*second_drives), timeout=10.0) == [
                    200,
                    200,
                ]

                first_frames: list[str] = []
                second_frames: list[str] = []
                live_holds = [asyncio.Event(), asyncio.Event()]
                live_opened = [asyncio.Event(), asyncio.Event()]
                holds.extend(live_holds)
                live_first = asyncio.create_task(
                    _drive_admin_stream(
                        first_app,
                        first_path,
                        hold_until=live_holds[0],
                        opened=live_opened[0],
                        frames=first_frames,
                        timeout=60.0,
                        settle_watcher=False,
                    )
                )
                live_second = asyncio.create_task(
                    _drive_admin_stream(
                        second_app,
                        second_path,
                        hold_until=live_holds[1],
                        opened=live_opened[1],
                        frames=second_frames,
                        timeout=60.0,
                        settle_watcher=False,
                    )
                )
                drives.extend([live_first, live_second])
                for opened in live_opened:
                    await asyncio.wait_for(opened.wait(), timeout=5.0)

                await _publish_progress(
                    first_client.redis_client,
                    channel=progress_channel(first_schema, first_job),
                    job_id=first_job,
                    seq=2,
                )
                await _publish_progress(
                    second_client.redis_client,
                    channel=progress_channel(second_schema, second_job),
                    job_id=second_job,
                    seq=2,
                )
                await wait_for_condition(
                    lambda: any('"seq":2' in frame for frame in first_frames),
                    description="the first app's nested stream received a live Redis event",
                    timeout=15.0,
                )
                await wait_for_condition(
                    lambda: any('"seq":2' in frame for frame in second_frames),
                    description="the second app's nested stream received a live Redis event",
                    timeout=15.0,
                )

                allow_first["value"] = False
                assert await asyncio.wait_for(live_first, timeout=10.0) == 200
                assert not live_second.done()
                await _publish_progress(
                    second_client.redis_client,
                    channel=progress_channel(second_schema, second_job),
                    job_id=second_job,
                    seq=3,
                )
                await wait_for_condition(
                    lambda: any('"seq":3' in frame for frame in second_frames),
                    description="the second app's stream kept receiving live Redis events after revocation",
                    timeout=15.0,
                )

                revoked_frames: list[str] = []
                assert (
                    await _drive_admin_stream(
                        first_app,
                        first_path,
                        frames=revoked_frames,
                        timeout=5.0,
                        settle_watcher=False,
                    )
                    == 200
                )
                assert "data:" not in "".join(revoked_frames)
                live_holds[1].set()
                assert await asyncio.wait_for(live_second, timeout=10.0) == 200
        finally:
            for hold in holds:
                hold.set()
            for drive in drives:
                if not drive.done():
                    drive.cancel()
            await asyncio.gather(*drives, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.redis
async def test_shared_blueprint_bound_apps_rotate_streams_and_teardown_independently(
    pg_dsn: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One blueprinted app rotates its pools and live stream, tears every admin
    state key and host handler down, and re-enters a lifespan while its sibling
    bound to the same router keeps serving and streaming on its own resources."""
    import taskq.client._taskq as taskq_client_module

    monkeypatch.setattr(taskq_client_module, "CLOSE_TIMEOUT_SECS", 0.2)
    _configure_fast_progress_heartbeat(monkeypatch, cap_secs=0.1)
    blueprint = compile_admin_router(enable_workflows=True, base_path="/admin")
    first_schema = f"{_SCHEMA_LABEL}_life_a"
    second_schema = f"{_SCHEMA_LABEL}_life_b"
    async with _migrated_schema(pg_dsn, first_schema), _migrated_schema(pg_dsn, second_schema):
        first_redis_clients: list[Any] = []
        second_redis_clients: list[Any] = []
        first_client, first_pools = _rotating_client(
            pg_dsn,
            schema=first_schema,
            max_size=4,
            redis_factory=_recording_redis_factory(redis_url, first_redis_clients),
        )
        second_client, second_pools = _rotating_client(
            pg_dsn,
            schema=second_schema,
            max_size=4,
            redis_factory=_recording_redis_factory(redis_url, second_redis_clients),
        )
        first_settings = _app_settings(
            first_schema,
            TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="7.5",
            TASKQ_ADMIN_UI_SECURE_COOKIES="false",
        )
        second_settings = _app_settings(
            second_schema,
            TASKQ_ADMIN_UI_POLLING_INTERVAL_SECONDS="1.5",
            TASKQ_ADMIN_UI_SECURE_COOKIES="false",
        )
        first_bundle = blueprint.bind(client=first_client, settings=first_settings)
        second_bundle = blueprint.bind(client=second_client, settings=second_settings)
        assert first_bundle.router is second_bundle.router

        def host_http_handler(_request: Request, exc: StarletteHTTPException) -> PlainTextResponse:
            return PlainTextResponse("host handler", status_code=exc.status_code)

        def register_host_route(app: FastAPI) -> None:
            @app.get("/host-teapot")
            def host_teapot() -> None:  # pyright: ignore[reportUnusedFunction]  # Why: registered via FastAPI decorator.
                raise StarletteHTTPException(status_code=418, detail="teapot")

        first_app = _blueprint_admin_app(
            first_bundle,
            first_client,
            host_handlers={StarletteHTTPException: host_http_handler},
            host_routes=register_host_route,
        )
        second_app = _blueprint_admin_app(second_bundle, second_client)
        host_handlers_before = dict(first_app.exception_handlers)
        assert host_handlers_before[StarletteHTTPException] is host_http_handler

        second_scope = AsyncExitStack()
        first_scope: AsyncExitStack | None = None
        first_scope_again: AsyncExitStack | None = None
        sse_scope: AsyncExitStack | None = None
        first_hold: asyncio.Event | None = None
        second_hold: asyncio.Event | None = None
        first_stream: asyncio.Task[int] | None = None
        second_stream: asyncio.Task[int] | None = None
        try:
            await second_scope.enter_async_context(live_lifespan(second_app))
            async with (
                _admin_client(first_app) as first_http,
                _admin_client(second_app) as second_http,
            ):
                first_scope = AsyncExitStack()
                await first_scope.enter_async_context(live_lifespan(first_app))
                sse_scope = AsyncExitStack()
                await sse_scope.enter_async_context(settled_sse_shutdown_watcher())

                assert first_app.state.taskq_settings is first_settings
                assert second_app.state.taskq_settings is second_settings
                assert first_app.state.taskq_schema == first_schema
                assert second_app.state.taskq_schema == second_schema
                assert first_app.state.taskq_templates.globals["poll_interval_ms"] == 7500
                assert second_app.state.taskq_templates.globals["poll_interval_ms"] == 1500
                first_runtime = first_app.state.taskq_runtime_state
                second_runtime = second_app.state.taskq_runtime_state
                assert first_runtime is not second_runtime
                assert first_app.exception_handlers[StarletteHTTPException] is not host_http_handler

                first_job = await _seed_progress_job(
                    first_client.pg_pool, progress_seq=1, schema=first_schema
                )
                second_job = await _seed_progress_job(
                    second_client.pg_pool, progress_seq=1, schema=second_schema
                )
                first_path = f"/admin/jobs/api/job/{first_job}/progress/stream"
                second_path = f"/admin/jobs/api/job/{second_job}/progress/stream"
                first_state = await first_http.get(f"/admin/jobs/api/job/{first_job}/state")
                second_state = await second_http.get(f"/admin/jobs/api/job/{second_job}/state")
                assert first_state.status_code == 200
                assert second_state.status_code == 200
                assert first_state.json()["progress_seq"] == 1
                assert second_state.json()["progress_seq"] == 1

                first_frames: list[str] = []
                second_frames: list[str] = []
                first_hold = asyncio.Event()
                second_hold = asyncio.Event()
                first_opened = asyncio.Event()
                second_opened = asyncio.Event()
                first_stream = asyncio.create_task(
                    _drive_admin_stream(
                        first_app,
                        first_path,
                        hold_until=first_hold,
                        opened=first_opened,
                        frames=first_frames,
                        timeout=60.0,
                        settle_watcher=False,
                    )
                )
                second_stream = asyncio.create_task(
                    _drive_admin_stream(
                        second_app,
                        second_path,
                        hold_until=second_hold,
                        opened=second_opened,
                        frames=second_frames,
                        timeout=60.0,
                        settle_watcher=False,
                    )
                )
                await asyncio.wait_for(first_opened.wait(), timeout=5.0)
                await asyncio.wait_for(second_opened.wait(), timeout=5.0)

                retired_first_pool = first_pools[0]
                retired_first_redis = first_client.redis_client
                retired_second_pool = second_pools[0]
                retired_second_redis = second_client.redis_client
                assert retired_first_redis is not None
                assert retired_second_redis is not None

                await first_client.reload_credentials()

                assert retired_first_pool.is_closing()
                assert first_client.pg_pool is first_pools[1]
                assert first_client.redis_client is not retired_first_redis
                assert first_redis_clients == [retired_first_redis, first_client.redis_client]
                assert not retired_second_pool.is_closing()
                assert second_client.pg_pool is retired_second_pool
                assert second_client.redis_client is retired_second_redis
                assert second_redis_clients == [retired_second_redis]

                await _set_job_progress(
                    first_pools[1],
                    first_job,
                    progress_seq=2,
                    status="running",
                    progress_state={"step": 2},
                    schema=first_schema,
                )
                rotated_first_state = await first_http.get(f"/admin/jobs/api/job/{first_job}/state")
                assert rotated_first_state.status_code == 200
                assert rotated_first_state.json()["progress_seq"] == 2
                unchanged_second_state = await second_http.get(
                    f"/admin/jobs/api/job/{second_job}/state"
                )
                assert unchanged_second_state.status_code == 200
                assert unchanged_second_state.json()["progress_seq"] == 1

                keepalives = _keepalive_count(first_frames)
                await _wait_for_rotated_subscription(
                    first_frames,
                    settled=keepalives,
                    description="the first app's open stream resubscribed on its replacement Redis handle",
                )
                await _publish_progress(
                    first_client.redis_client,
                    channel=progress_channel(first_schema, first_job),
                    job_id=first_job,
                    seq=3,
                )
                await wait_for_condition(
                    lambda: any('"seq":3' in frame for frame in first_frames),
                    description="the rotated first stream delivered a replacement Redis event",
                    timeout=15.0,
                )
                await _set_job_progress(
                    first_pools[1],
                    first_job,
                    progress_seq=4,
                    status="running",
                    progress_state={"step": 4},
                    schema=first_schema,
                )
                await wait_for_condition(
                    lambda: any(
                        frame.get("event") == "progress"
                        and json.loads(frame.get("data", "null")) == {"step": 4}
                        for frame in _event_frames(first_frames)
                    ),
                    description="the rotated first stream reconciled through the replacement PostgreSQL pool",
                    timeout=15.0,
                )

                assert not second_stream.done()
                await _publish_progress(
                    second_client.redis_client,
                    channel=progress_channel(second_schema, second_job),
                    job_id=second_job,
                    seq=2,
                )
                await wait_for_condition(
                    lambda: any('"seq":2' in frame for frame in second_frames),
                    description="the second app's stream stayed on its own live Redis resources",
                    timeout=15.0,
                )
                assert not retired_second_pool.is_closing()
                assert second_client.redis_client is retired_second_redis

                first_hold.set()
                assert await asyncio.wait_for(first_stream, timeout=10.0) == 200

                assert first_scope is not None
                await first_scope.aclose()
                first_scope = None
                assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(first_app.state, attr)]
                assert not hasattr(first_app.state, "taskq_runtime_state")
                assert first_app.exception_handlers == host_handlers_before
                assert first_app.exception_handlers[StarletteHTTPException] is host_http_handler
                assert first_pools[1].is_closing()

                teapot = await first_http.get("/host-teapot")
                assert teapot.status_code == 418
                assert teapot.text == "host handler"

                assert second_app.state.taskq_runtime_state is second_runtime
                assert (await second_http.get("/admin/jobs/count")).status_code == 200
                assert not second_stream.done()
                await _publish_progress(
                    second_client.redis_client,
                    channel=progress_channel(second_schema, second_job),
                    job_id=second_job,
                    seq=3,
                )
                await wait_for_condition(
                    lambda: any('"seq":3' in frame for frame in second_frames),
                    description="the second app kept streaming through the first app's teardown",
                    timeout=15.0,
                )

                first_scope_again = AsyncExitStack()
                await first_scope_again.enter_async_context(live_lifespan(first_app))
                assert hasattr(first_app.state, "taskq_runtime_state")
                assert first_app.state.taskq_runtime_state is not first_runtime
                assert first_app.state.taskq_settings is first_settings
                assert first_app.state.taskq_schema == first_schema
                assert first_app.state.taskq_templates.globals["poll_interval_ms"] == 7500
                assert first_app.exception_handlers[StarletteHTTPException] is not host_http_handler
                assert len(first_pools) == 3
                assert first_client.pg_pool is first_pools[2]
                assert not first_pools[2].is_closing()
                assert len(first_redis_clients) == 3
                assert first_client.redis_client is first_redis_clients[2]
                reopened_state = await first_http.get(f"/admin/jobs/api/job/{first_job}/state")
                assert reopened_state.status_code == 200
                assert reopened_state.json()["progress_seq"] == 4
                assert (await first_http.get("/admin/jobs/count")).json() == {
                    "count": 1,
                    "capped": False,
                }
                assert (
                    await _drive_admin_stream(
                        first_app, first_path, timeout=10.0, settle_watcher=False
                    )
                    == 200
                )

                assert second_app.state.taskq_runtime_state is second_runtime
                assert not second_stream.done()
                await _publish_progress(
                    second_client.redis_client,
                    channel=progress_channel(second_schema, second_job),
                    job_id=second_job,
                    seq=4,
                )
                await wait_for_condition(
                    lambda: any('"seq":4' in frame for frame in second_frames),
                    description="the second app kept streaming through the first app's lifespan re-entry",
                    timeout=15.0,
                )

                second_hold.set()
                assert await asyncio.wait_for(second_stream, timeout=10.0) == 200
                second_stream = None
        finally:
            if first_hold is not None:
                first_hold.set()
            if second_hold is not None:
                second_hold.set()
            for stream in (first_stream, second_stream):
                if stream is not None and not stream.done():
                    stream.cancel()
                    await asyncio.gather(stream, return_exceptions=True)
            if sse_scope is not None:
                await sse_scope.aclose()
            if first_scope is not None:
                await first_scope.aclose()
            if first_scope_again is not None:
                await first_scope_again.aclose()
            await second_scope.aclose()
            await first_client.close()
            await second_client.close()

"""Behavioural tests for the FastAPI example app's host assembly.

Two tiers, because the app has two:

* **Hermetic** - the production app factory, with the application's client
  swapped through ``get_tq`` for a ``JobsClient`` over ``InMemoryBackend`` and
  ``FakeClock``. No Docker, no PostgreSQL, no sleeps: the fake clock advances
  the scheduled job into the queue. The AAD scaffold's enqueue route and shared
  reload schedule wiring are covered here without Azure.
* **Integration** - the real lifespan over a template-cloned database: settings
  load, ``TaskQ`` opens, the dedicated LISTEN pool and every producer surface
  bind, and a live worker runs an HTTP-enqueued job. The admin's bearer auth
  and CSRF gate, the progress bridge's per-job authorization, the per-surface
  bearer tokens, the runs router's fork path, and the worker-attached health
  and metrics mounts are asserted through the real app.

The module is guarded with ``importorskip`` so CI legs without ``fastapi`` and
minimal environments without ``httpx`` still collect it cleanly. The
``redis``-marked integration tier runs in legs that install both extras; the
worker-attached health and metrics cases are marked ``prometheus`` without
``redis`` and use a PostgreSQL-only fixture so they run in the prometheus leg
without Redis.
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
import types
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import asyncpg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import examples.fastapi_app.main as fastapi_app_main
import httpx
from examples._demo_runtime import DemoEnvironment, running_worker, wait_until
from examples.fastapi_app import aad
from examples.fastapi_app.access import (
    DEMO_AUTH_ENV,
    DEMO_TENANT,
    ENQUEUE_AUTH_ENV,
    HEALTH_AUTH_ENV,
    RUNS_AUTH_ENV,
    build_surface_auth,
)
from examples.fastapi_app.actors import ItemPayload, ProcessResult, process_item
from examples.fastapi_app.main import create_app
from examples.fastapi_app.routes import get_tq
from examples.fastapi_app.workflows import WORKFLOW_NAME, workflow_app
from fastapi import Depends, FastAPI

from taskq import FakeClock, TaskQ, WorkerConnections
from taskq._ids import new_base62
from taskq._reaper import reap_cancelled_child
from taskq.auth import reload_schedule_of
from taskq.client import JobsClient
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.web.admin import AdminBundle
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the key inventory is what the teardown contract sweeps.
    _ADMIN_STATE_ATTRS,
)
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.run import worker_main_async
from taskq.workflows import FlowRunner, RunReview, RunReviewer
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests._template_db_fixtures import _TemplateHarness
from tests.web_admin._fixtures import live_lifespan, set_admin_test_env

pytestmark = pytest.mark.fastapi

#: Distinct bearer tokens this suite configures for every web surface.
ADMIN_TOKEN = "example-operator-token"
ENQUEUE_TOKEN = "example-enqueue-token"
RUNS_TOKEN = "example-runs-token"
HEALTH_TOKEN = "example-health-token"

#: A UUID that names no job in either tier.
_MISSING_JOB_ID = "00000000-0000-0000-0000-000000000000"


# ── Hermetic: the application's own routes over a fake clock ──────────────


async def test_stream_pool_close_terminates_the_pool_when_caller_is_cancelled() -> None:
    """Cancelling a stuck shutdown cannot leave the LISTEN pool open."""
    close_started = asyncio.Event()

    class _Pool:
        terminated = False

        async def close(self) -> None:
            close_started.set()
            await asyncio.Event().wait()

        def terminate(self) -> None:
            self.terminated = True

    pool = _Pool()
    task = asyncio.create_task(fastapi_app_main._close_stream_pool(pool))  # type: ignore[arg-type]  # Why: the test double implements the pool close boundary.
    await close_started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert pool.terminated


async def test_in_memory_client_serves_the_job_api_without_postgres() -> None:
    """Enqueue, read, clock advancement, and cancel work with no database.

    The factory dials nothing, and the app's routes take their only dependency
    from ``get_tq``, so the override is the whole wiring a request needs. The
    scheduled enqueue is moved into the queue by ``run_until_drained``, which
    advances the ``FakeClock`` to its ``scheduled_at`` - the zero-sleep
    alternative to waiting out the schedule.
    """
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    app = create_app()
    app.dependency_overrides[get_tq] = lambda: client
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            created = await http.post("/jobs")
            assert created.status_code == 201
            job_id = created.json()["job_id"]

            pending = await http.get(f"/jobs/{job_id}")
            assert pending.json() == {"job_id": job_id, "status": "pending", "result": None}

            runs_at = clock.now() + timedelta(seconds=30)
            scheduled = await client.enqueue(
                process_item,
                ItemPayload(name="later", steps=1),
                scheduled_at=runs_at,
            )
            scheduled_read = await http.get(f"/jobs/{scheduled.job_id}")
            assert scheduled_read.json()["status"] == "scheduled"

            backend.register_stub(
                process_item,
                lambda payload, ctx: {
                    "name": payload["name"],
                    "steps_completed": payload["steps"],
                },
            )
            await backend.run_until_drained()

            assert clock.now() == runs_at, (
                "run_until_drained must advance the fake clock to the earliest scheduled_at"
            )
            assert (await http.get(f"/jobs/{job_id}")).json() == {
                "job_id": job_id,
                "status": "succeeded",
                "result": {"name": "widget", "steps_completed": 3},
            }
            assert (await http.get(f"/jobs/{scheduled.job_id}")).json()["status"] == "succeeded"

            missing = await http.get(f"/jobs/{_MISSING_JOB_ID}")
            assert missing.status_code == 404
            assert (await http.delete(f"/jobs/{_MISSING_JOB_ID}")).status_code == 404

            # A terminal job answers with what actually happened rather than a
            # success envelope that hides a no-op cancellation.
            cancelled = await http.delete(f"/jobs/{job_id}")
            assert cancelled.json() == {
                "job_id": job_id,
                "previous_status": "succeeded",
                "new_status": "succeeded",
                "cancellation_initiated": False,
            }
    finally:
        app.dependency_overrides.pop(get_tq, None)


async def test_dotenv_configured_token_reaches_the_auth_gate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A token in ``.env`` reaches the bearer gate via TaskQ's dotenv cascade."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.delenv(DEMO_AUTH_ENV, raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    (tmp_path / ".env").write_text(
        f"TASKQ_PG_DSN=postgresql://taskq:taskq@dotenv-host:5432/taskq\n"
        f"{DEMO_AUTH_ENV}=from-dotenv\n",
        encoding="utf-8",
    )

    settings = TaskQSettings.load()
    assert "dotenv-host:5432" in str(settings.pg_dsn)
    dep = build_surface_auth(settings, health_mounted=False).admin
    assert dep is not None

    gated_app = FastAPI()

    @gated_app.get("/protected", dependencies=[Depends(dep)])
    async def _protected() -> dict[str, str]:
        return {"ok": "yes"}

    transport = httpx.ASGITransport(app=gated_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        allowed = await http.get("/protected", headers={"Authorization": "Bearer from-dotenv"})
        assert allowed.status_code == 200
        assert allowed.json() == {"ok": "yes"}

        wrong = await http.get("/protected", headers={"Authorization": "Bearer wrong-token"})
        assert wrong.status_code == 401

        missing = await http.get("/protected")
        assert missing.status_code == 401


def test_surface_auth_rejects_a_shared_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """One bearer credential cannot open two surfaces."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv(DEMO_AUTH_ENV, ADMIN_TOKEN)
    monkeypatch.setenv(ENQUEUE_AUTH_ENV, ENQUEUE_TOKEN)
    monkeypatch.setenv(RUNS_AUTH_ENV, RUNS_TOKEN)
    monkeypatch.setenv(HEALTH_AUTH_ENV, ENQUEUE_TOKEN)

    settings = TaskQSettings.load()

    with pytest.raises(RuntimeError, match="distinct") as exc_info:
        build_surface_auth(settings)

    message = str(exc_info.value)
    assert ENQUEUE_AUTH_ENV in message
    assert HEALTH_AUTH_ENV in message
    assert ENQUEUE_TOKEN not in message


@pytest.mark.parametrize(
    "missing_env",
    [DEMO_AUTH_ENV, ENQUEUE_AUTH_ENV, RUNS_AUTH_ENV, HEALTH_AUTH_ENV],
    ids=["admin", "enqueue", "runs", "health"],
)
def test_surface_auth_fails_closed_outside_dev_when_a_token_is_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, missing_env: str
) -> None:
    """Every surface fails closed outside dev when its bearer token is missing."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    tokens = {
        DEMO_AUTH_ENV: ADMIN_TOKEN,
        ENQUEUE_AUTH_ENV: ENQUEUE_TOKEN,
        RUNS_AUTH_ENV: RUNS_TOKEN,
        HEALTH_AUTH_ENV: HEALTH_TOKEN,
    }
    for env_name, token in tokens.items():
        if env_name == missing_env:
            monkeypatch.delenv(env_name, raising=False)
        else:
            monkeypatch.setenv(env_name, token)

    settings = TaskQSettings.load()

    with pytest.raises(RuntimeError, match=missing_env):
        build_surface_auth(settings)


def test_surface_auth_allows_missing_tokens_in_dev(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Development mode starts without tokens; the routers warn instead."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    for env_name in (DEMO_AUTH_ENV, ENQUEUE_AUTH_ENV, RUNS_AUTH_ENV, HEALTH_AUTH_ENV):
        monkeypatch.delenv(env_name, raising=False)

    auth = build_surface_auth(TaskQSettings.load())

    assert auth.admin is None
    assert auth.runs is None
    assert auth.health is None


async def test_aad_enqueue_route_requires_auth_and_creates_a_process_item_job() -> None:
    """The AAD web scaffold fails unauthenticated writes and enqueues the real actor."""
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://u:p@localhost/db",
            "TASKQ_ENVIRONMENT": "production",
            "TASKQ_ENQUEUE_TOKEN": ENQUEUE_TOKEN,
        }
    )
    app = aad._build_app(client, settings=settings)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        body = {"name": "aad-widget", "steps": 2}
        assert (await http.post("/enqueue", json=body)).status_code == 401
        assert (
            await http.post("/enqueue", json=body, headers={"Authorization": "Bearer wrong"})
        ).status_code == 401
        created = await http.post(
            "/enqueue",
            json=body,
            headers={"Authorization": f"Bearer {ENQUEUE_TOKEN}"},
        )

    assert created.status_code == 201, created.text
    job_id = created.json()["job_id"]
    row = await client.get_row(UUID(job_id))
    assert row is not None
    assert row.actor == "process_item"
    assert row.queue == "examples"
    assert row.payload == {"name": "aad-widget", "steps": 2}


def test_aad_enqueue_route_fails_closed_without_a_token_outside_dev() -> None:
    """The AAD write surface refuses production startup without its bearer token."""
    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://u:p@localhost/db",
            "TASKQ_ENVIRONMENT": "production",
        }
    )
    client = JobsClient(InMemoryBackend(clock=FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))))

    with pytest.raises(RuntimeError, match="TASKQ_ENQUEUE_TOKEN"):
        aad._build_app(client, settings=settings)


def test_aad_worker_mode_wires_process_item_and_a_shared_reload_schedule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The AAD worker mode registers the actor and one capped ReloadSchedule."""
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://u:p@localhost/db",
            "TASKQ_SCHEMA_NAME": "public",
            "TASKQ_RELOAD_INTERVAL": "60",
        }
    )
    captured: dict[str, Any] = {}

    class _StubCredential:
        pass

    azure_aio = types.ModuleType("azure.identity.aio")
    azure_aio.DefaultAzureCredential = _StubCredential  # type: ignore[attr-defined]  # Why: the stub module stands in for the optional azure package.
    azure_pkg = types.ModuleType("azure")
    azure_identity = types.ModuleType("azure.identity")
    monkeypatch.setitem(sys.modules, "azure", azure_pkg)
    monkeypatch.setitem(sys.modules, "azure.identity", azure_identity)
    monkeypatch.setitem(sys.modules, "azure.identity.aio", azure_aio)

    def _fake_worker_main(*args: Any, **kwargs: Any) -> int:
        captured["args"] = args
        captured.update(kwargs)
        return 0

    monkeypatch.setattr(aad, "WorkerSettings", types.SimpleNamespace(load=lambda: settings))
    monkeypatch.setattr(aad, "worker_main", _fake_worker_main)
    monkeypatch.setattr(sys, "argv", ["aad.py", "worker"])

    with pytest.raises(SystemExit) as exited:
        aad.main()

    assert exited.value.code == 0
    assert captured["actor_registry"] == {"process_item": process_item}
    connections = captured["connections"]
    assert isinstance(connections, WorkerConnections)
    factories = [
        connections.dispatcher_pool_factory,
        connections.heartbeat_pool_factory,
        connections.worker_pool_factory,
        connections.notify_conn_factory,
        connections.leader_conn_factory,
    ]
    schedules = [reload_schedule_of(factory) for factory in factories if factory is not None]
    assert len(schedules) == 5
    schedule = schedules[0]
    assert schedule is not None
    assert all(item is schedule for item in schedules)
    assert schedule.configured == 60.0
    assert schedule.cap_by_lease is True


# ── Integration fixtures: one template-cloned database per test ───────────


@pytest.fixture
def admin_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {ADMIN_TOKEN}"}


@pytest.fixture
def enqueue_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {ENQUEUE_TOKEN}"}


@pytest.fixture
def runs_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {RUNS_TOKEN}"}


@pytest.fixture
def health_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {HEALTH_TOKEN}"}


def _configure_example_env(
    monkeypatch: pytest.MonkeyPatch, *, dsn: str, redis_url: str | None
) -> None:
    set_admin_test_env(monkeypatch)
    monkeypatch.setenv("TASKQ_PG_DSN", dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "taskq")
    if redis_url is not None:
        monkeypatch.setenv("TASKQ_REDIS_URL", redis_url)
    else:
        monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    monkeypatch.setenv(DEMO_AUTH_ENV, ADMIN_TOKEN)
    monkeypatch.setenv(ENQUEUE_AUTH_ENV, ENQUEUE_TOKEN)
    monkeypatch.setenv(RUNS_AUTH_ENV, RUNS_TOKEN)
    monkeypatch.setenv(HEALTH_AUTH_ENV, HEALTH_TOKEN)


@pytest.fixture
async def example_db(
    templates: _TemplateHarness, monkeypatch: pytest.MonkeyPatch, redis_url: str
) -> str:
    """A migrated database clone with Redis and every surface token configured."""
    dsn = await templates.clone(f"tq_fastapi_{new_base62().lower()}")
    _configure_example_env(monkeypatch, dsn=dsn, redis_url=redis_url)
    return dsn


@pytest.fixture
async def postgres_only_db(templates: _TemplateHarness, monkeypatch: pytest.MonkeyPatch) -> str:
    """A migrated database clone configured without Redis for metrics/health legs."""
    dsn = await templates.clone(f"tq_fastapi_pg_{new_base62().lower()}")
    _configure_example_env(monkeypatch, dsn=dsn, redis_url=None)
    return dsn


@pytest.fixture
async def example_app(example_db: str) -> AsyncIterator[FastAPI]:
    """The production app, booted in a server's order and held open."""
    app = create_app()
    async with live_lifespan(app):
        yield app


@contextlib.asynccontextmanager
async def _running_worker(example_db: str, redis_url: str) -> AsyncGenerator[asyncio.Task[int]]:
    """A real worker on the app's database and queue, reaped inside the test body.

    Started and stopped in the call phase on purpose: the worker mints waiter
    tasks as it runs, and a worker still live at the call-end snapshot would
    hand the suite's leaked-task guard residue it cannot tell from a test leak.
    """
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": example_db,
            "schema_name": "taskq",
            "redis_url": redis_url,
            "queues": ["examples"],
            "health_socket_path": unique_health_sock_path("fastapi_example"),
        }
    )
    ready = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            settings,
            actor_registry={"process_item": process_item},
            cron_registry=[],
            ready_event=ready,
        )
    )
    try:
        await wait_for_condition(
            lambda: ready.is_set() or worker.done(),
            description="the worker signalled readiness",
            timeout=120.0,
        )
        if worker.done():
            pytest.fail(f"the worker exited with {worker.result()!r} before signalling readiness")
        yield worker
    finally:
        if not worker.done():
            worker.cancel()
            await reap_cancelled_child(worker)


@contextlib.asynccontextmanager
async def _worker_deps(dsn: str) -> AsyncGenerator[WorkerDeps]:
    """Real WorkerDeps on the test database, with no Redis configured."""
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": dsn,
            "schema_name": "taskq",
            "health_pg_ping_timeout": "2.0",
            "health_socket_path": unique_health_sock_path("fastapi_example_health"),
        }
    )
    async with open_worker_deps(settings) as deps:
        yield deps


# ── Integration: the lifespan, the live worker, and the mounted surfaces ──


@pytest.mark.integration
@pytest.mark.redis
async def test_lifespan_binds_a_dedicated_stream_pool_and_tears_state_down(
    example_db: str,
) -> None:
    """The mounted admin gets its own LISTEN pool, and shutdown is symmetric."""
    app = create_app()
    async with live_lifespan(app):
        client = app.state.taskq_client
        assert isinstance(client, TaskQ)
        stream_pool = app.state.taskq_stream_pool
        assert stream_pool is not None
        assert stream_pool is not client.pg_pool, (
            "the admin's LISTEN connections must not share the client's pool"
        )
        assert stream_pool.get_min_size() == 0, "the dedicated LISTEN pool must not pin idle conns"
        assert stream_pool.get_size() == 1, "startup should open only one initial LISTEN connection"
        assert stream_pool.get_max_size() == app.state.taskq_settings.admin_max_sse_connections, (
            "the dedicated LISTEN pool ceiling must align with admin_max_sse_connections"
        )
        primary_pool = client.pg_pool
        assert client.redis_client is not None, "the example configures Redis from TASKQ_REDIS_URL"

    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]
    assert not hasattr(app.state, "tq"), "shutdown must clear app.state.tq"
    assert primary_pool.is_closing(), "the client's pool must close on shutdown"
    assert stream_pool.is_closing(), "the host-owned LISTEN pool must close on shutdown"


@pytest.mark.integration
@pytest.mark.redis
@pytest.mark.parametrize(
    "fail_at",
    ["stream_pool", "admin_setup"],
    ids=["stream_pool_create_fails", "admin_setup_fails"],
)
async def test_partial_startup_failure_closes_opened_resources_and_clears_admin_state(
    example_db: str,
    monkeypatch: pytest.MonkeyPatch,
    fail_at: Literal["stream_pool", "admin_setup"],
) -> None:
    """A failure after ``tq.open()`` closes opened pools and leaves no ``taskq_*`` state."""
    captured_primary: asyncpg.Pool | None = None
    captured_stream: asyncpg.Pool | None = None
    real_create_pool = fastapi_app_main.asyncpg.create_pool
    real_setup = fastapi_app_main.setup_admin_state

    if fail_at == "stream_pool":
        create_calls = 0

        async def _create_pool_fail_second(*args: Any, **kwargs: Any) -> asyncpg.Pool | None:
            nonlocal captured_primary, create_calls
            create_calls += 1
            if create_calls == 1:
                pool = await real_create_pool(*args, **kwargs)
                captured_primary = pool
                return pool
            raise RuntimeError("simulated stream pool creation failure")

        monkeypatch.setattr(fastapi_app_main.asyncpg, "create_pool", _create_pool_fail_second)
    else:

        def _failing_setup(target_app: FastAPI, bundle: AdminBundle) -> None:
            nonlocal captured_primary, captured_stream
            captured_primary = target_app.state.tq.pg_pool
            captured_stream = bundle.stream_pool
            real_setup(target_app, bundle)
            assert hasattr(target_app.state, "taskq_client")
            raise RuntimeError("simulated admin setup failure")

        monkeypatch.setattr(fastapi_app_main, "setup_admin_state", _failing_setup)

    app = create_app()
    with pytest.raises((RuntimeError, BaseExceptionGroup)) as exc_info:
        async with live_lifespan(app):
            pytest.fail("lifespan should have failed during startup")

    failure: BaseException = exc_info.value
    if isinstance(failure, BaseExceptionGroup):
        assert len(failure.exceptions) == 1
        failure = failure.exceptions[0]
    expected_msg = (
        "simulated stream pool creation failure"
        if fail_at == "stream_pool"
        else "simulated admin setup failure"
    )
    assert isinstance(failure, RuntimeError)
    assert str(failure) == expected_msg

    assert captured_primary is not None and captured_primary.is_closing(), (
        "partial startup failure must close the client's primary pool"
    )
    if fail_at == "admin_setup":
        assert captured_stream is not None and captured_stream.is_closing(), (
            "partial startup failure after stream_pool creation must close stream_pool"
        )
    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)], (
        "partial startup failure must leave no taskq_* admin state attributes"
    )
    mounted_paths = [
        path
        for route in app.routes
        if isinstance(path := getattr(route, "path", None), str)
        and path.startswith(("/admin", "/progress", "/v1"))
    ]
    assert mounted_paths == [], (
        f"partial startup failure must leave no surface routes mounted: {mounted_paths}"
    )
    assert not hasattr(app.state, "tq"), (
        "partial startup failure must not leave a closed client on app.state"
    )


@pytest.mark.integration
@pytest.mark.redis
async def test_restarted_lifespan_reloads_client_tokens_and_body_limit(
    example_db: str,
    monkeypatch: pytest.MonkeyPatch,
    admin_headers: dict[str, str],
    enqueue_headers: dict[str, str],
    runs_headers: dict[str, str],
) -> None:
    """Restarting the same app rotates surface tokens, client state, and router limits."""
    app = create_app()
    large_body = {
        "actor": "process_item",
        "payload": {"name": "x" * 140, "steps": 1},
    }
    small_body = {
        "actor": "process_item",
        "payload": {"name": "ok", "steps": 1},
    }
    async with live_lifespan(app):
        owned = await app.state.tq.enqueue(
            process_item, ItemPayload(name="owned", steps=1), metadata={"tenant": DEMO_TENANT}
        )
        first_route_count = len(app.routes)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            accepted_before = await http.post("/v1/jobs", json=large_body, headers=enqueue_headers)
            assert accepted_before.status_code == 201, accepted_before.text

    assert not hasattr(app.state, "tq")

    rotated_admin_token = "rotated-operator-token"
    rotated_enqueue_token = "rotated-enqueue-token"
    rotated_runs_token = "rotated-runs-token"
    rotated_admin_headers = {"Authorization": f"Bearer {rotated_admin_token}"}
    rotated_enqueue_headers = {"Authorization": f"Bearer {rotated_enqueue_token}"}
    rotated_runs_headers = {"Authorization": f"Bearer {rotated_runs_token}"}

    monkeypatch.setenv(DEMO_AUTH_ENV, rotated_admin_token)
    monkeypatch.setenv(ENQUEUE_AUTH_ENV, rotated_enqueue_token)
    monkeypatch.setenv(RUNS_AUTH_ENV, rotated_runs_token)
    monkeypatch.setenv("TASKQ_ENQUEUE_MAX_BODY_BYTES", "128")

    async with live_lifespan(app):
        assert len(app.routes) == first_route_count
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            assert (await http.get("/admin/jobs", headers=admin_headers)).status_code == 401
            assert (
                await http.get(f"/progress/api/job/{owned.job_id}/state", headers=admin_headers)
            ).status_code == 401
            assert (
                await http.post("/v1/jobs", json=small_body, headers=enqueue_headers)
            ).status_code == 401
            assert (await http.get("/v1/runs", headers=runs_headers)).status_code == 401

            admin_page = await http.get("/admin/jobs", headers=rotated_admin_headers)
            progress = await http.get(
                f"/progress/api/job/{owned.job_id}/state", headers=rotated_admin_headers
            )
            too_large = await http.post(
                "/v1/jobs", json=large_body, headers=rotated_enqueue_headers
            )
            enqueued = await http.post("/v1/jobs", json=small_body, headers=rotated_enqueue_headers)
            runs = await http.get("/v1/runs", headers=rotated_runs_headers)

        assert too_large.status_code == 413, too_large.text
        assert enqueued.status_code == 201, enqueued.text
        fresh_row = await app.state.tq.get_row(UUID(enqueued.json()["job_id"]))
        assert fresh_row is not None
        assert fresh_row.actor == "process_item"

    assert admin_page.status_code == 200
    assert admin_page.cookies.get("taskq_csrf_token"), (
        "admin page after restart must render normally and mint a CSRF cookie"
    )
    assert progress.status_code == 200
    assert progress.json()["status"] == "pending"
    assert runs.status_code == 200


@pytest.mark.integration
@pytest.mark.redis
async def test_producer_only_lifespan_mounts_enqueue_and_runs_without_health_routes(
    example_db: str,
    admin_headers: dict[str, str],
    enqueue_headers: dict[str, str],
    runs_headers: dict[str, str],
    health_headers: dict[str, str],
) -> None:
    """Producer-only mode mounts /v1 enqueue and runs, with no health or metrics routes."""
    app = create_app()
    async with live_lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            for path in ("/jobs/health/live", "/jobs/health/ready", "/jobs/health/metrics"):
                absent = await http.get(path, headers=health_headers)
                assert absent.status_code == 404, f"{path} must not mount without worker_deps"

            body = {"actor": "process_item", "payload": {"name": "via-v1", "steps": 1}}
            assert (await http.post("/v1/jobs", json=body)).status_code == 401
            for wrong_headers in (admin_headers, runs_headers, health_headers):
                denied = await http.post("/v1/jobs", json=body, headers=wrong_headers)
                assert denied.status_code == 401

            created = await http.post("/v1/jobs", json=body, headers=enqueue_headers)
            assert created.status_code == 201, created.text
            created_body = created.json()
            assert created_body["actor"] == "process_item"
            assert created_body["queue"] == "examples"
            assert created_body["status"] == "pending"
            job_id = created_body["job_id"]

            row = await app.state.tq.get_row(UUID(job_id))
            assert row is not None
            assert row.actor == "process_item"
            assert row.queue == "examples"
            assert row.payload == {"name": "via-v1", "steps": 1}

            read = await http.get(f"/jobs/{job_id}")
            assert read.status_code == 200
            assert read.json()["status"] == "pending"

            assert (await http.get("/v1/runs")).status_code == 401
            for wrong_headers in (admin_headers, enqueue_headers, health_headers):
                denied = await http.get("/v1/runs", headers=wrong_headers)
                assert denied.status_code == 401

            listed = await http.get("/v1/runs", headers=runs_headers)
            assert listed.status_code == 200, listed.text
            assert listed.json()["items"] == []


@pytest.mark.integration
@pytest.mark.redis
async def test_runs_router_forks_a_terminal_run_with_the_runs_token(
    example_db: str,
    monkeypatch: pytest.MonkeyPatch,
    admin_headers: dict[str, str],
    runs_headers: dict[str, str],
) -> None:
    """The runs mount enforces its own token, lists runs without N+1 probes, and forks."""
    app = create_app()
    async with live_lifespan(app):
        runner = FlowRunner(workflow_app.get(WORKFLOW_NAME), app.state.tq.pg_pool, "taskq")
        claim = await runner.create_flow(input={"name": "widget", "steps": 2})
        assert claim.created
        assert await runner.drive(claim.flow_id) == "terminal"
        source_id = claim.flow_id

        second_claim = await runner.create_flow(input={"name": "second-widget", "steps": 1})
        assert second_claim.created
        assert await runner.drive(second_claim.flow_id) == "terminal"
        second_id = second_claim.flow_id

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            assert (await http.get(f"/v1/runs/{source_id}")).status_code == 401
            wrong = await http.get(f"/v1/runs/{source_id}", headers=admin_headers)
            assert wrong.status_code == 401
            assert (await http.get(f"/v1/runs/{_MISSING_JOB_ID}")).status_code == 401
            assert (
                await http.get(f"/v1/runs/{_MISSING_JOB_ID}", headers=admin_headers)
            ).status_code == 401

            detail = await http.get(f"/v1/runs/{source_id}", headers=runs_headers)
            assert detail.status_code == 200, detail.text
            detail_body = detail.json()
            assert detail_body["run_id"] == str(source_id)
            assert detail_body["workflow"] == WORKFLOW_NAME

            missing = await http.get(f"/v1/runs/{_MISSING_JOB_ID}", headers=runs_headers)
            assert missing.status_code == 404

            get_row_calls = 0
            real_get_row = app.state.tq.get_row

            async def _counting_get_row(*args: Any, **kwargs: Any) -> Any:
                nonlocal get_row_calls
                get_row_calls += 1
                return await real_get_row(*args, **kwargs)

            monkeypatch.setattr(app.state.tq, "get_row", _counting_get_row)
            listed = await http.get("/v1/runs", headers=runs_headers)
            assert listed.status_code == 200, listed.text
            assert {item["run_id"] for item in listed.json()["items"]} == {
                str(source_id),
                str(second_id),
            }
            assert get_row_calls == 0, (
                f"listing runs must not issue per-row tq.get_row queries (saw {get_row_calls})"
            )

            fork_body = {"overrides": {"draft": {"name": "forked", "steps": 5}}}
            denied_fork = await http.post(
                f"/v1/runs/{source_id}/forks",
                headers={**admin_headers, "Idempotency-Key": "fork-1"},
                json=fork_body,
            )
            assert denied_fork.status_code == 401

            created = await http.post(
                f"/v1/runs/{source_id}/forks",
                headers={**runs_headers, "Idempotency-Key": "fork-1"},
                json=fork_body,
            )
            assert created.status_code == 201, created.text
            created_body = created.json()
            assert created_body["source_run_id"] == str(source_id)
            assert created_body["overridden_steps"] == ["draft"]
            assert created_body["pending_steps"] == ["finish"]
            fork_id = created_body["run_id"]
            assert fork_id != str(source_id)

            fork_detail = await http.get(f"/v1/runs/{fork_id}", headers=runs_headers)
            assert fork_detail.status_code == 200, fork_detail.text
            assert fork_detail.json()["forked_from_run_id"] == str(source_id)


@pytest.mark.integration
async def test_producer_only_lifespan_does_not_require_a_health_token(
    postgres_only_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unmounted health surface imposes no credential on producer-only mode."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.delenv(HEALTH_AUTH_ENV)
    app = create_app()

    async with live_lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            assert (await http.get("/jobs/health/live")).status_code == 404
            assert (await http.get("/jobs/health/metrics")).status_code == 404


@pytest.mark.integration
@pytest.mark.redis
async def test_documented_worker_executes_fastapi_workflow_runs(
    example_db: str,
    redis_url: str,
    tmp_path: Path,
) -> None:
    """The documented worker registers and executes the mounted run workflow."""
    app = create_app()
    async with live_lifespan(app):
        runner = FlowRunner(workflow_app.get(WORKFLOW_NAME), app.state.tq.pg_pool, "taskq")
        claim = await runner.create_flow(input={"name": "worker-widget", "steps": 2})
        reviewer = RunReviewer(app.state.tq.pg_pool, "taskq", workflow_app=workflow_app)
        environment = DemoEnvironment(dsn=example_db, schema="taskq")

        async with running_worker(
            environment,
            worker_module="examples.worker",
            worker_label_prefix="fastapi-example",
            scenario="workflow",
            queues=["examples"],
            workflows_enabled=True,
            log_path=tmp_path / "worker.log",
            extra_env={"TASKQ_REDIS_URL": redis_url},
        ) as worker:

            async def _terminal_run() -> RunReview | None:
                run = await reviewer.get_run(claim.flow_id)
                if run is None or run.root_status not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                    "crashed",
                    "abandoned",
                }:
                    return None
                return run

            completed = await wait_until(
                "the FastAPI example workflow to reach a terminal state",
                _terminal_run,
                budget_seconds=15.0,
                worker=worker,
            )

        assert completed.root_status == "succeeded", completed.error_message
        result = ProcessResult.model_validate(await runner.result(claim.flow_id))
        assert result == ProcessResult(name="worker-widget", steps_completed=2)


@pytest.mark.integration
@pytest.mark.prometheus
async def test_worker_deps_mode_mounts_authenticated_health_routes(
    postgres_only_db: str,
    admin_headers: dict[str, str],
    enqueue_headers: dict[str, str],
    runs_headers: dict[str, str],
    health_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real WorkerDeps mounts authenticated health routes with no Redis client."""
    pytest.importorskip("opentelemetry.exporter.prometheus")

    async def _healthy_live() -> tuple[bool, str]:
        return True, "ok"

    # The router resolves check_live from its module at call time; a stubbed
    # verdict keeps this route/auth test off the real event-loop timer.
    monkeypatch.setattr("taskq.web.health.check_live", _healthy_live)
    async with _worker_deps(postgres_only_db) as deps:
        app = create_app(worker_deps=deps)
        async with live_lifespan(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
                assert (await http.get("/jobs/health/live")).status_code == 401
                for wrong_headers in (admin_headers, enqueue_headers, runs_headers):
                    denied = await http.get("/jobs/health/live", headers=wrong_headers)
                    assert denied.status_code == 401

                live = await http.get("/jobs/health/live", headers=health_headers)
                assert live.status_code == 200, live.text
                assert live.json() == {"status": "ok"}

                ready = await http.get("/jobs/health/ready", headers=health_headers)
                assert ready.status_code == 200, ready.text
                ready_body = ready.json()
                assert ready_body["ready"] is True
                assert ready_body["redis_configured"] is False


@pytest.mark.integration
@pytest.mark.prometheus
async def test_worker_deps_mode_mounts_authenticated_metrics_route(
    postgres_only_db: str,
    admin_headers: dict[str, str],
    health_headers: dict[str, str],
) -> None:
    """Real WorkerDeps mounts the lazily imported Prometheus metrics route."""
    pytest.importorskip("opentelemetry.exporter.prometheus")
    async with _worker_deps(postgres_only_db) as deps:
        app = create_app(worker_deps=deps)
        async with live_lifespan(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
                assert (await http.get("/jobs/health/metrics")).status_code == 401
                denied = await http.get("/jobs/health/metrics", headers=admin_headers)
                assert denied.status_code == 401

                metrics = await http.get("/jobs/health/metrics", headers=health_headers)
                assert metrics.status_code == 200, metrics.text
                assert metrics.headers["content-type"].startswith("text/plain")
                assert "# HELP" in metrics.text


@pytest.mark.integration
@pytest.mark.redis
async def test_http_enqueue_runs_on_a_live_worker_and_the_terminal_stream_closes(
    example_app: FastAPI,
    example_db: str,
    redis_url: str,
    admin_headers: dict[str, str],
) -> None:
    """An HTTP enqueue executes on a real worker and reads back its result.

    The terminal progress stream is a terminating SSE response, so
    ``ASGITransport``'s buffering returns the whole body: the terminal frame
    and ``done`` arrive and the stream closes on its own.
    """
    transport = httpx.ASGITransport(app=example_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        created = await http.post("/jobs", json={"name": "widget", "steps": 1})
        assert created.status_code == 201
        job_id = created.json()["job_id"]

        async with _running_worker(example_db, redis_url):

            async def _succeeded() -> bool:
                read = await http.get(f"/jobs/{job_id}")
                return bool(read.json()["status"] == "succeeded")

            await wait_for_condition(
                _succeeded,
                description=f"job {job_id} to succeed on the live worker",
                timeout=60.0,
            )

            read = await http.get(f"/jobs/{job_id}")
            assert read.json() == {
                "job_id": job_id,
                "status": "succeeded",
                "result": {"name": "widget", "steps_completed": 1},
            }

            async with settled_sse_shutdown_watcher():
                stream = await http.get(
                    f"/progress/api/job/{job_id}/progress/stream", headers=admin_headers
                )
            assert stream.status_code == 200
            assert "event: terminal" in stream.text
            assert "event: done" in stream.text


@pytest.mark.integration
@pytest.mark.redis
async def test_admin_requires_bearer_auth_and_a_csrf_token_for_mutations(
    example_app: FastAPI,
    admin_headers: dict[str, str],
) -> None:
    """A real admin mutation is refused without CSRF material and applied with it."""
    transport = httpx.ASGITransport(app=example_app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", follow_redirects=False
    ) as http:
        created = await http.post("/jobs", json={"steps": 1})
        assert created.status_code == 201
        job_id = created.json()["job_id"]
        cancel_url = f"/admin/jobs/{job_id}/cancel"

        refused = await http.get("/admin/jobs", headers={"Accept": "text/html"})
        assert refused.status_code == 302
        assert refused.headers["location"] == "/login?next=%2Fadmin%2Fjobs"

        page = await http.get("/admin/jobs", headers=admin_headers)
        assert page.status_code == 200
        csrf_token = page.cookies.get("taskq_csrf_token")
        assert csrf_token, "an authenticated admin page must mint the CSRF cookie"

        without_token = await http.post(cancel_url, headers=admin_headers)
        assert without_token.status_code == 403
        assert "CSRF token missing from form" in without_token.text

        cancelled = await http.post(
            cancel_url, headers=admin_headers, data={"csrf_token": csrf_token}
        )
        assert cancelled.status_code == 303
        assert cancelled.headers["location"] == f"/admin/jobs/{job_id}"

        # The mutation reached PostgreSQL, not just the redirect.
        row = await http.get(f"/jobs/{job_id}")
        assert row.json()["status"] == "cancelled"


@pytest.mark.integration
@pytest.mark.redis
async def test_the_admin_mounts_login_and_home_targets_resolve(example_app: FastAPI) -> None:
    """The host routes the admin mount is configured with are served, not dead links.

    ``login_url="/login"`` is where an unauthenticated browser is sent and
    ``home_url="/"`` is what the refusal page offers; a mount pointed at a
    route the host never registered strands the caller.
    """
    transport = httpx.ASGITransport(app=example_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        login_page = await http.get("/login")
        assert login_page.status_code == 200
        assert "TASKQ_DEMO_AUTH_TOKEN" in login_page.text

        home = await http.get("/")
        assert home.status_code == 200
        assert home.json()["admin"] == "/admin"


@pytest.mark.integration
@pytest.mark.redis
@pytest.mark.parametrize(
    "supplied_metadata",
    [None, {"tenant": "tenant-b", "request_id": "request-1"}],
    ids=["metadata-omitted", "foreign-tenant-claim"],
)
async def test_v1_enqueue_assigns_the_server_owned_tenant_for_progress(
    example_app: FastAPI,
    enqueue_headers: dict[str, str],
    admin_headers: dict[str, str],
    supplied_metadata: dict[str, str] | None,
) -> None:
    """Versioned enqueues remain readable through the tenant-authorized progress API."""
    body: dict[str, object] = {
        "actor": "process_item",
        "payload": {"name": "via-v1", "steps": 1},
    }
    if supplied_metadata is not None:
        body["metadata"] = supplied_metadata

    transport = httpx.ASGITransport(app=example_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        created = await http.post("/v1/jobs", json=body, headers=enqueue_headers)
        assert created.status_code == 201, created.text
        job_id = created.json()["job_id"]

        row = await example_app.state.tq.get_row(UUID(job_id))
        assert row is not None
        assert row.metadata["tenant"] == DEMO_TENANT
        if supplied_metadata is not None:
            assert row.metadata["request_id"] == "request-1"

        progress = await http.get(f"/progress/api/job/{job_id}/state", headers=admin_headers)
        assert progress.status_code == 200, progress.text
        assert progress.json()["status"] == "pending"


@pytest.mark.integration
@pytest.mark.redis
async def test_progress_authorize_job_denies_a_job_from_another_tenant(
    example_app: FastAPI,
    admin_headers: dict[str, str],
) -> None:
    """``authorize_job`` allows this tenant's job and refuses foreign and missing jobs alike."""
    tq: TaskQ = example_app.state.tq
    owned = await tq.enqueue(
        process_item, ItemPayload(name="owned", steps=1), metadata={"tenant": DEMO_TENANT}
    )
    foreign = await tq.enqueue(
        process_item, ItemPayload(name="foreign", steps=1), metadata={"tenant": "tenant-b"}
    )

    transport = httpx.ASGITransport(app=example_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        authorized = await http.get(
            f"/progress/api/job/{owned.job_id}/state", headers=admin_headers
        )
        assert authorized.status_code == 200
        assert set(authorized.json()) == {"status", "progress_state", "progress_seq"}
        assert authorized.json()["status"] == "pending"

        denied = await http.get(f"/progress/api/job/{foreign.job_id}/state", headers=admin_headers)
        assert denied.status_code == 403
        assert denied.json() == {"detail": "job not authorized"}

        missing = await http.get(
            f"/progress/api/job/{_MISSING_JOB_ID}/state", headers=admin_headers
        )
        assert missing.status_code == 403
        assert missing.json() == {"detail": "job not authorized"}

        anonymous = await http.get(f"/progress/api/job/{owned.job_id}/state")
        assert anonymous.status_code == 401

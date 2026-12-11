"""Behavioural tests for the FastAPI example app's host assembly.

Two tiers, because the app has two:

* **Hermetic** - the production app factory, with the application's client
  swapped through ``get_tq`` for a ``JobsClient`` over ``InMemoryBackend`` and
  ``FakeClock``. No Docker, no PostgreSQL, no sleeps: the fake clock advances
  the scheduled job into the queue.
* **Integration** - the real lifespan over a template-cloned database: settings
  load, ``TaskQ`` opens, the dedicated LISTEN pool and the admin/progress mounts
  bind, and a live worker runs an HTTP-enqueued job. The admin's bearer auth
  and CSRF gate and the progress bridge's per-job authorization are asserted
  through the mounted surfaces.

The module is guarded with ``importorskip`` so CI legs without ``fastapi`` and
minimal environments without ``httpx`` still collect it cleanly. The
integration tests are also marked ``redis``: the ``fastapi`` extra-leg installs
no ``redis`` package, so its selection (``fastapi and not redis``) runs the
hermetic test only and the integration tier runs in the redis leg, which
installs both extras.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import asyncpg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

import examples.fastapi_app.main as fastapi_app_main
import httpx
from examples.fastapi_app.access import DEMO_AUTH_ENV, DEMO_TENANT, build_auth_dependency
from examples.fastapi_app.actors import ItemPayload, process_item
from examples.fastapi_app.main import create_app
from examples.fastapi_app.routes import get_tq
from fastapi import Depends, FastAPI

from taskq import FakeClock, TaskQ
from taskq._ids import new_base62
from taskq._reaper import reap_cancelled_child
from taskq.client import JobsClient
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.web.admin import AdminBundle
from taskq.web.admin._state import (  # pyright: ignore[reportPrivateUsage]  # Why: the key inventory is what the teardown contract sweeps.
    _ADMIN_STATE_ATTRS,
)
from taskq.worker.run import worker_main_async
from tests._sse_asgi import settled_sse_shutdown_watcher
from tests._template_db_fixtures import _TemplateHarness
from tests.web_admin._fixtures import live_lifespan, set_admin_test_env

pytestmark = pytest.mark.fastapi

#: The bearer token this suite configures for the admin and progress mounts.
AUTH_TOKEN = "example-operator-token"

#: A UUID that names no job in either tier.
_MISSING_JOB_ID = "00000000-0000-0000-0000-000000000000"


# ── Hermetic: the application's own routes over a fake clock ──────────────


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
    monkeypatch.delenv(DEMO_AUTH_ENV, raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    (tmp_path / ".env").write_text(
        f"TASKQ_PG_DSN=postgresql://taskq:taskq@dotenv-host:5432/taskq\n"
        f"{DEMO_AUTH_ENV}=from-dotenv\n",
        encoding="utf-8",
    )

    assert "dotenv-host:5432" in str(TaskQSettings.load().pg_dsn)
    dep = build_auth_dependency()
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


# ── Integration fixtures: one template-cloned database per test ───────────


@pytest.fixture
def auth_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {AUTH_TOKEN}"}


@pytest.fixture
async def example_db(
    templates: _TemplateHarness, monkeypatch: pytest.MonkeyPatch, redis_url: str
) -> str:
    """A migrated database clone and the environment the example reads."""
    dsn = await templates.clone(f"tq_fastapi_{new_base62().lower()}")
    set_admin_test_env(monkeypatch)
    monkeypatch.setenv("TASKQ_PG_DSN", dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", "taskq")
    monkeypatch.setenv("TASKQ_REDIS_URL", redis_url)
    monkeypatch.setenv("TASKQ_DEMO_AUTH_TOKEN", AUTH_TOKEN)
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
    assert not hasattr(app.state, "taskq_example_routers_mounted")


@pytest.mark.integration
@pytest.mark.redis
async def test_restarted_lifespan_serves_admin_and_progress_from_its_fresh_client(
    example_db: str,
    auth_headers: dict[str, str],
) -> None:
    """A second lifespan must serve both admin and progress from its fresh client."""
    app = create_app()
    async with live_lifespan(app):
        owned = await app.state.tq.enqueue(
            process_item, ItemPayload(name="owned", steps=1), metadata={"tenant": DEMO_TENANT}
        )

    async with live_lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
            admin_page = await http.get("/admin/jobs", headers=auth_headers)
            progress = await http.get(
                f"/progress/api/job/{owned.job_id}/state", headers=auth_headers
            )

        assert admin_page.status_code == 200
        assert admin_page.cookies.get("taskq_csrf_token"), (
            "admin page after restart must render normally and mint a CSRF cookie"
        )
        assert progress.status_code == 200
        assert progress.json()["status"] == "pending"


@pytest.mark.integration
@pytest.mark.redis
async def test_http_enqueue_runs_on_a_live_worker_and_the_terminal_stream_closes(
    example_app: FastAPI,
    example_db: str,
    redis_url: str,
    auth_headers: dict[str, str],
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
                    f"/progress/api/job/{job_id}/progress/stream", headers=auth_headers
                )
            assert stream.status_code == 200
            assert "event: terminal" in stream.text
            assert "event: done" in stream.text


@pytest.mark.integration
@pytest.mark.redis
async def test_admin_requires_bearer_auth_and_a_csrf_token_for_mutations(
    example_app: FastAPI,
    auth_headers: dict[str, str],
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

        page = await http.get("/admin/jobs", headers=auth_headers)
        assert page.status_code == 200
        csrf_token = page.cookies.get("taskq_csrf_token")
        assert csrf_token, "an authenticated admin page must mint the CSRF cookie"

        without_token = await http.post(cancel_url, headers=auth_headers)
        assert without_token.status_code == 403
        assert "CSRF token missing from form" in without_token.text

        cancelled = await http.post(
            cancel_url, headers=auth_headers, data={"csrf_token": csrf_token}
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
async def test_progress_authorize_job_denies_a_job_from_another_tenant(
    example_app: FastAPI,
    auth_headers: dict[str, str],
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
        authorized = await http.get(f"/progress/api/job/{owned.job_id}/state", headers=auth_headers)
        assert authorized.status_code == 200
        assert set(authorized.json()) == {"status", "progress_state", "progress_seq"}
        assert authorized.json()["status"] == "pending"

        denied = await http.get(f"/progress/api/job/{foreign.job_id}/state", headers=auth_headers)
        assert denied.status_code == 403
        assert denied.json() == {"detail": "job not authorized"}

        missing = await http.get(f"/progress/api/job/{_MISSING_JOB_ID}/state", headers=auth_headers)
        assert missing.status_code == 403
        assert missing.json() == {"detail": "job not authorized"}

        anonymous = await http.get(f"/progress/api/job/{owned.job_id}/state")
        assert anonymous.status_code == 401

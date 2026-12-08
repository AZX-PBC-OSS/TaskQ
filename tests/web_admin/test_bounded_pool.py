"""Behavioural coverage for bounded admin pool checkouts.

A handler or backend mutation that awaits ``pool.acquire()`` without a bound
hangs for as long as the pool has no connection to hand out. These tests
verify :class:`taskq.web._pool.BoundedPool` and the admin UI's direct query,
read-adapter, and backend-mutation paths answer ``503`` with ``Retry-After``
and attribute the saturated pool role once ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``
expires.
"""

from __future__ import annotations

import asyncio
import inspect
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import asyncpg
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs
from taskq.backend.postgres import PostgresBackend, PostgresMutationView
from taskq.constants import DEFAULT_ADMIN_ACQUIRE_TIMEOUT
from taskq.settings import TaskQSettings
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.web._pool import BoundedPool
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin._factory import get_backend, get_settings
from taskq.web.admin._state import (
    resolve_live_admin_acquire_timeout,
    resolve_live_settings,
)
from tests._dlq_fixtures import enqueue_and_claim, ensure_worker, failed_job, fresh_worker_id

from . import StubPool
from ._fixtures import (
    AlwaysExhaustedPool,
    FailAfterNCheckoutsPool,
    admin_app,
    admin_client,
    admin_csrf_token,
    postgres_backend_for_pool,
)

pytestmark = [pytest.mark.fastapi]


# ── The bound itself ─────────────────────────────────────────────────────


class _AcquireCtx:
    def __init__(self, pool: _Pool) -> None:
        self._pool = pool

    async def __aenter__(self) -> Any:
        if self._pool.hang:
            raise TimeoutError
        return self._pool.conn

    async def __aexit__(self, *_: object) -> None:
        return None


class _Conn:
    async def fetch(self, *_: object) -> list[Any]:
        return []

    async def fetchval(self, *_: object) -> Any:
        return None

    async def fetchrow(self, *_: object) -> Any:
        return None

    async def execute(self, *_: object) -> str:
        return "OK"


class _Pool:
    """A pool that either hands out a connection or times out the checkout."""

    def __init__(self, *, hang: bool) -> None:
        self.hang = hang
        self.conn = _Conn()
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
        self.timeouts.append(timeout)
        return _AcquireCtx(self)

    def get_size(self) -> int:
        return 4

    def get_idle_size(self) -> int:
        return 0


async def test_a_checkout_that_never_arrives_is_a_503_with_retry_after() -> None:
    pool = _Pool(hang=True)
    bounded = BoundedPool(pool, acquire_timeout=0.25, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    with structlog.testing.capture_logs() as logs, pytest.raises(HTTPException) as info:
        async with bounded.acquire():
            pytest.fail("no connection can be handed out")
    assert info.value.status_code == 503
    assert info.value.headers is not None and info.value.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in str(info.value.detail)
    assert pool.timeouts == [0.25]
    entry = next(e for e in logs if e["event"] == "pool-acquire-timeout")
    assert entry["role"] == "test"
    assert entry["pool_size"] == 4 and entry["pool_idle"] == 0


async def test_a_timeout_inside_the_checkout_is_the_handlers_own() -> None:
    """A TimeoutError raised by the handler's work while it holds the
    connection propagates as itself, never as a 503 blaming the checkout."""
    bounded = BoundedPool(_Pool(hang=False), acquire_timeout=1.0, role="test")  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    with pytest.raises(TimeoutError):
        async with bounded.acquire():
            await asyncio.wait_for(asyncio.sleep(1), timeout=0.01)


def test_queue_overview_answers_503_when_the_pool_is_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One route end to end: a checkout that times out is a 503 with a
    clear body, and the timeout it waited is the admin setting."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.5")
    pool = _Pool(hang=True)
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: duck-typed pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    client = TestClient(app, raise_server_exceptions=False)

    with structlog.testing.capture_logs() as logs:
        response = client.get("/queues")

    assert response.status_code == 503, response.text
    assert response.headers["retry-after"] == "2"
    assert "no database connection became available" in response.text
    assert 0.5 in pool.timeouts
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin"
        and e.get("acquire_timeout") == 0.5
        for e in logs
    )


async def test_cached_read_adapter_observes_in_place_timeout_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mutating ``app.state.taskq_settings.admin_acquire_timeout`` in place
    takes effect on the next request through an already-cached read adapter
    without rebuilding or invalidating ``app.state.taskq_pool_backend``."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    exhausted = AlwaysExhaustedPool()
    app = admin_app(cast("Any", exhausted), "taskq")
    app.state.taskq_db_clock_offset.expires_at = time.monotonic() + 300.0

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            first = await client.get("/dead-letters")
            assert first.status_code == 503
            assert first.headers["Retry-After"] == "2"
            cached_adapter = app.state.taskq_pool_backend
            assert cached_adapter is not None

            app.state.taskq_settings.admin_acquire_timeout = 0.75

            second = await client.get("/dead-letters")

    assert second.status_code == 503
    assert second.headers["Retry-After"] == "2"
    assert app.state.taskq_pool_backend is cached_adapter
    assert exhausted.timeouts == [0.25, 0.75]
    timeout_logs = [e for e in logs if e.get("event") == "pool-acquire-timeout"]
    assert [(e["role"], e["acquire_timeout"]) for e in timeout_logs] == [
        ("admin-read", 0.25),
        ("admin-read", 0.75),
    ]


def test_settings_selection_is_consistent_across_mixed_namespaced_and_legacy_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``get_settings`` and ``resolve_live_admin_acquire_timeout`` share one
    settings-selection rule across namespaced, legacy, and mixed state shapes."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "30.0")
    legacy_settings = TaskQSettings.load(read_dotfiles=False)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "1.25")
    namespaced_settings = TaskQSettings.load(read_dotfiles=False)

    # Mixed namespaced pool/schema + legacy TaskQSettings (no taskq_settings):
    # both accessors must agree rather than splitting 30.0 vs default 5.0.
    mixed_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        settings=legacy_settings,
    )
    mixed_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=mixed_state)))
    assert resolve_live_settings(mixed_state) is legacy_settings
    assert get_settings(mixed_req) is legacy_settings
    assert resolve_live_admin_acquire_timeout(mixed_state) == 30.0

    # When taskq_settings is present alongside legacy settings, taskq_settings wins.
    both_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        taskq_settings=namespaced_settings,
        settings=legacy_settings,
    )
    both_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=both_state)))
    assert resolve_live_settings(both_state) is namespaced_settings
    assert get_settings(both_req) is namespaced_settings
    assert resolve_live_admin_acquire_timeout(both_state) == 1.25

    # Foreign host app.state.settings is never misread as TaskQSettings.
    foreign_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        settings=SimpleNamespace(admin_acquire_timeout=99.0),
    )
    foreign_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=foreign_state)))
    assert resolve_live_settings(foreign_state) is None
    with pytest.raises(AttributeError, match="taskq_settings"):
        get_settings(foreign_req)
    assert resolve_live_admin_acquire_timeout(foreign_state) == DEFAULT_ADMIN_ACQUIRE_TIMEOUT

    # Explicit taskq_settings=None does not fall back to legacy app.state.settings.
    explicit_none_state = SimpleNamespace(
        taskq_pg_pool=object(),
        taskq_schema="taskq",
        taskq_settings=None,
        settings=legacy_settings,
    )
    explicit_none_req = cast("Any", SimpleNamespace(app=SimpleNamespace(state=explicit_none_state)))
    assert resolve_live_settings(explicit_none_state) is None
    with pytest.raises(AttributeError, match="taskq_settings"):
        get_settings(explicit_none_req)
    assert resolve_live_admin_acquire_timeout(explicit_none_state) == DEFAULT_ADMIN_ACQUIRE_TIMEOUT


# ── Backend-mediated admin mutations ────────────────────────────────────


@pytest.mark.integration
async def test_job_cancel_bounds_write_cancel_request_after_preflight(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/{id}/cancel`` bounds both the preflight ``get`` and the
    subsequent ``write_cancel_request`` checkout to ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.3")
    schema = module_pg_schema.schema_name
    job_id = new_job_id()
    await clean_jobs_app.backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="bounded-cancel",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=datetime.now(UTC),
        )
    )

    # Checkout #1 is preflight backend.get(job_id); checkout #2 is write_cancel_request.
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "operator cancel"},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert backend_pool.timeouts == [0.3, 0.3]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.3
        for e in logs
    )


@pytest.mark.integration
async def test_job_cancel_post_commit_notify_timeout_still_redirects_and_logs(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When ``write_cancel_request`` commits the cancel flag and only its
    post-commit ``pg_notify`` checkout times out, the route still returns 303
    while logging both ``pool-acquire-timeout`` and ``cancel-request-notify-failed``."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.25")
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(clean_jobs_app.backend, worker_id)
    job_id = await enqueue_and_claim(clean_jobs_app.backend, worker_id)

    # Checkout #1: backend.get; #2: write_cancel_request UPDATE+COMMIT; #3: pg_notify checkout.
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=3)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/cancel",
                data={"csrf_token": token, "reason": "notify timeout test"},
            )

    assert resp.status_code == 303
    assert resp.headers["location"] == f"/jobs/{job_id}"
    assert backend_pool.timeouts == [0.25, 0.25, 0.25]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.25
        for e in logs
    )
    assert any(e.get("event") == "cancel-request-notify-failed" for e in logs)
    stored = await clean_jobs_app.backend.get(job_id)
    assert stored is not None and stored.cancel_phase == 1


@pytest.mark.integration
async def test_job_retry_bounds_retry_job_after_preflight(
    clean_jobs_app: JobsApp,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``POST /jobs/{id}/retry`` bounds the ``retry_job`` checkout after the
    preflight ``get`` succeeds."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.35")
    schema = module_pg_schema.schema_name
    worker_id = fresh_worker_id()
    await ensure_worker(clean_jobs_app.backend, worker_id)
    job_id = await failed_job(clean_jobs_app.backend, worker_id)

    # Checkout #1 is preflight backend.get(job_id); checkout #2 is retry_job.
    backend_pool = FailAfterNCheckoutsPool(module_pg_pool, fail_on=2)
    backend = postgres_backend_for_pool(backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/jobs/{job_id}/retry",
                data={"csrf_token": token},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert backend_pool.timeouts == [0.35, 0.35]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.35
        for e in logs
    )


@pytest.mark.integration
async def test_schedule_run_now_bounds_enqueue_on_saturated_backend_pool(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With a healthy admin pool and a saturated backend pool,
    ``POST /schedules/{id}/run`` bounds ``backend.enqueue`` to
    ``TASKQ_ADMIN_ACQUIRE_TIMEOUT``."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.4")
    schema = module_pg_schema.schema_name
    schedule_id = new_uuid()
    actor = "bounded-schedule-actor"
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue, max_attempts, retry_kind) '  # noqa: S608  # Why: fixture-owned schema identifier; actor is $1-bound.
        "VALUES ($1, 'default', 3, 'transient') ON CONFLICT (actor) DO NOTHING",
        actor,
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".cron_schedules '  # noqa: S608  # Why: fixture-owned schema identifier; values are $N-bound.
        "(id, actor, cron_expr, enabled, next_fire_at) "
        "VALUES ($1, $2, '*/5 * * * *', true, clock_timestamp() + interval '5 minutes')",
        schedule_id,
        actor,
    )

    exhausted_backend_pool = AlwaysExhaustedPool()
    backend = postgres_backend_for_pool(exhausted_backend_pool, schema)
    token = await admin_csrf_token(module_pg_pool, schema)
    app = admin_app(module_pg_pool, schema, backend=backend)

    with structlog.testing.capture_logs() as logs:
        async with admin_client(app) as client:
            client.cookies.set("taskq_csrf_token", token)
            resp = await client.post(
                f"/schedules/{schedule_id}/run",
                data={"csrf_token": token},
            )

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in resp.json()["detail"]
    assert exhausted_backend_pool.timeouts == [0.4]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.4
        for e in logs
    )


async def test_admin_mutation_view_never_mutates_caller_postgres_backend(
    stub_pool: StubPool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wrapping a caller's ``PostgresBackend`` in ``PostgresMutationView`` leaves
    the original backend's pool and direct checkout semantics untouched, and
    both surfaces preserve explicit DLQ method signatures."""
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "0.2")
    exhausted = AlwaysExhaustedPool()
    original = postgres_backend_for_pool(exhausted, "taskq")

    app = admin_app(stub_pool, "taskq", backend=original)
    view = get_backend(cast("Any", SimpleNamespace(app=app)))
    assert isinstance(view, PostgresMutationView)
    assert view is not original

    # View checkouts map TimeoutError to HTTPException(503) using admin_acquire_timeout
    # and attribute saturation to the admin-mutation role.
    with structlog.testing.capture_logs() as logs, pytest.raises(HTTPException) as exc_info:
        await view.get(new_job_id())
    assert exc_info.value.status_code == 503
    assert exhausted.timeouts == [0.2]
    assert any(
        e.get("event") == "pool-acquire-timeout"
        and e.get("role") == "admin-mutation"
        and e.get("acquire_timeout") == 0.2
        for e in logs
    )

    # Original backend still uses its own unwrapped pool directly (raw TimeoutError, timeout=None).
    with pytest.raises(TimeoutError):
        await original.get(new_job_id())
    assert exhausted.timeouts == [0.2, None]

    # Public DLQ methods on both PostgresBackend and PostgresMutationView expose
    # explicit keyword signatures (never opaque **kwargs) and agree on defaults.
    for method_name in ("redrive_dead_letter", "redrive_dead_letters", "discard_dead_letters"):
        backend_sig = inspect.signature(getattr(PostgresBackend, method_name))
        view_sig = inspect.signature(getattr(PostgresMutationView, method_name))
        assert backend_sig == view_sig
        assert all(
            p.kind is not inspect.Parameter.VAR_KEYWORD for p in backend_sig.parameters.values()
        )
    with pytest.raises(TypeError, match="redrive_dead_letters"):
        await cast("Any", original).redrive_dead_letters(object(), unknown_option=True)

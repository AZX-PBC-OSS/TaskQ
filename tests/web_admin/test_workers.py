"""Tests for workers, leader, watchdog, and their admin templates."""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import re
import uuid
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.
from fastapi.testclient import TestClient

from taskq._ids import new_uuid
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import (  # Why: importorskip guard must precede.
    create_router,
    setup_admin_state,
)
from taskq.web.admin.workers import (
    _WORKER_RECENT_ATTEMPTS_LIMIT,  # pyright: ignore[reportPrivateUsage]  # Why: the pin asserts the served page's own bound.
    _WORKER_RUNNING_JOBS_LIMIT,  # pyright: ignore[reportPrivateUsage]  # Why: same.
)

from . import StubRecord, _StubPool  # Why: importorskip guard must precede.

# ── Workers routes: discovery and registration ─────────────────────────


pytestmark = [pytest.mark.fastapi]


def test_workers_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /workers route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/workers" in route_paths  # pyright: ignore[reportUnknownVariableType]


def test_workers_page_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /workers returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/workers")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


def test_leader_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /leader route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/leader" in route_paths  # pyright: ignore[reportUnknownVariableType]


def test_leader_page_returns_html_when_no_leader(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /leader returns 200 with text/html even when no leader is elected."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/leader")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


# ── Workers template ───────────────────────────────────────────────────


def test_workers_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: workers.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "workers.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_workers_template_renders_worker_data(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """workers.html renders hostname, pid, queues, last_seen_at, and leader indicator."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("workers.html")
    html = template.render(
        workers=[
            {
                "hostname": "worker-1",
                "pid": 1234,
                "queues": "default,emails",
                "last_seen_at": "2025-01-01T00:00:00+00:00",
                "is_leader": True,
            },
            {
                "hostname": "worker-2",
                "pid": 5678,
                "queues": "default",
                "last_seen_at": "2025-01-01T00:00:01+00:00",
                "is_leader": False,
            },
        ]
    )
    assert "worker-1" in html
    assert "1234" in html
    assert "worker-2" in html
    assert "Leader" in html


def test_workers_template_empty_workers(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """workers.html shows 'No workers registered' when list is empty."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("workers.html")
    html = template.render(workers=[])
    assert "No workers registered" in html


# ── Leader template ────────────────────────────────────────────────────


def test_leader_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: leader.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "leader.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_leader_template_no_leader_elected(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """leader.html shows 'No leader elected' when leader is None."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("leader.html")
    html = template.render(leader=None, watchdog_healthy=None)
    assert "No leader elected" in html


def test_leader_template_renders_leader_info(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """leader.html renders hostname, pid, elected_at, last_seen_at, worker_last_seen, watchdog."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("leader.html")
    html = template.render(
        leader={
            "hostname": "leader-1",
            "pid": 9999,
            "elected_at": "2025-01-01T00:00:00+00:00",
            "last_seen_at": "2025-01-01T00:00:10+00:00",
            "worker_last_seen": "2025-01-01T00:00:10+00:00",
        },
        watchdog_healthy=True,
    )
    assert "leader-1" in html
    assert "9999" in html
    assert "Healthy" in html


def test_leader_template_renders_lease_expiry(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """leader.html shows the lease's expires_at - the instant the fleet
    will act on if the holder stops renewing; an operator reading the
    leader page needs it to reason about failover."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("leader.html")
    html = template.render(
        leader={
            "hostname": "leader-1",
            "pid": 9999,
            "elected_at": "2025-01-01T00:00:00+00:00",
            "expires_at": "2025-01-01T00:00:40+00:00",
            "last_seen_at": "2025-01-01T00:00:10+00:00",
            "worker_last_seen": "2025-01-01T00:00:10+00:00",
        },
        watchdog_healthy=True,
    )
    assert "Lease Expires" in html
    assert "2025-01-01T00:00:40+00:00" in html


def test_leader_template_renders_dash_when_holder_has_no_lease(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """leader.html renders the em-dash fallback when expires_at is NULL -
    a row written by a release that predates the lease column carries none,
    and the page must say so instead of rendering 'None'."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("leader.html")
    html = template.render(
        leader={
            "hostname": "leader-1",
            "pid": 9999,
            "elected_at": "2025-01-01T00:00:00+00:00",
            "expires_at": None,
            "last_seen_at": "2025-01-01T00:00:10+00:00",
            "worker_last_seen": "2025-01-01T00:00:10+00:00",
        },
        watchdog_healthy=True,
    )
    assert "Lease Expires" in html
    assert "None" not in html
    assert "—" in html


def test_leader_template_unhealthy_watchdog(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """leader.html shows 'Unhealthy' badge when watchdog_healthy is False."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("leader.html")
    html = template.render(
        leader={
            "hostname": "leader-1",
            "pid": 9999,
            "elected_at": "2025-01-01T00:00:00+00:00",
            "last_seen_at": "2025-01-01T00:00:10+00:00",
            "worker_last_seen": "2025-01-01T00:00:10+00:00",
        },
        watchdog_healthy=False,
    )
    assert "Unhealthy" in html


# ── XSS prevention: workers and leader templates ──────────────────────


def test_workers_template_autoescapes_hostname(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Workers page auto-escapes user-derived fields."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("workers.html")
    xss = '<script>alert("xss")</script>'
    html = template.render(
        workers=[
            {"hostname": xss, "pid": 1, "queues": "default", "last_seen_at": "", "is_leader": False}
        ]
    )
    assert "&lt;script&gt;" in html
    assert '<script>alert("xss")</script>' not in html


def test_leader_template_autoescapes_hostname(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Leader page auto-escapes user-derived fields."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("leader.html")
    xss = '<script>alert("xss")</script>'
    html = template.render(
        leader={
            "hostname": xss,
            "pid": 1,
            "elected_at": "",
            "last_seen_at": "",
            "worker_last_seen": "",
        },
        watchdog_healthy=True,
    )
    assert "&lt;script&gt;" in html
    assert '<script>alert("xss")</script>' not in html


# ── Leader route: the watchdog badge is decided by SQL, not Python ───────


def test_leader_watchdog_badge_comes_from_sql_not_python_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """D5 pin: the Healthy/Unhealthy badge is computed by the LEADER SQL
    (``watchdog_healthy``) - the same single-arbiter shape as queues.py's
    worker-liveness predicates.  A row the SERVER calls healthy
    (watchdog_healthy=True)
    must render Healthy even when this process's Python clock would call
    its last_seen_at stale: mixing the app clock into a server-written
    timestamp's freshness verdict breaks under app↔DB skew.  A route that
    recomputes freshness in Python renders Unhealthy."""
    row = StubRecord(
        worker_id="00000000-0000-0000-0000-000000000001",
        hostname="leader-1",
        pid=9999,
        elected_at=datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC),
        # Stale by the local Python clock - the SQL verdict is what counts.
        last_seen_at=datetime.now(UTC) - timedelta(hours=1),
        worker_last_seen=datetime.now(UTC) - timedelta(hours=1),
        watchdog_healthy=True,
    )
    client = _build_workers_app(_FetchRowPool(_FetchRowConn(row)), monkeypatch)
    response = client.get("/leader")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "leader-1" in text
    assert "Healthy" in text
    assert "Unhealthy" not in text


def test_leader_watchdog_badge_follows_an_unhealthy_verdict_on_a_fresh_looking_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The mirror image, and the half a Python recomputation would get wrong
    in the other direction: a row the SERVER calls stale
    (``watchdog_healthy=False``) must render Unhealthy even though its
    ``last_seen_at`` is seconds old by this process's Python clock - which is
    exactly what a clock ahead of the database's produces.  Recomputing
    locally would render Healthy and hide a dead leader."""
    now = datetime.now(UTC)
    row = StubRecord(
        worker_id="00000000-0000-0000-0000-000000000001",
        hostname="leader-1",
        pid=9999,
        elected_at=now - timedelta(hours=1),
        # Fresh by the local Python clock - the SQL verdict is what counts.
        last_seen_at=now,
        worker_last_seen=now,
        watchdog_healthy=False,
    )
    client = _build_workers_app(_FetchRowPool(_FetchRowConn(row)), monkeypatch)
    response = client.get("/leader")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "leader-1" in text
    assert "Unhealthy" in text


# ── Leader route: leader-present branch (lines 97-105) ──────────────────


class _FetchRowConn:
    """Connection returning a single preset fetchrow result."""

    def __init__(self, row: StubRecord | None) -> None:
        self._row = row

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        return []

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        return self._row

    async def execute(self, query: str, *args: object) -> str:
        return ""


class _FetchRowAcquireCtx:
    def __init__(self, conn: _FetchRowConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FetchRowConn:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        pass


class _FetchRowPool:
    def __init__(self, conn: _FetchRowConn) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _FetchRowAcquireCtx:
        return _FetchRowAcquireCtx(self._conn)


def _build_workers_app(pool: object, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """Build a TestClient with the admin router backed by *pool*."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return TestClient(app)


def _leader_row(watchdog_healthy: bool | None) -> StubRecord:
    """Leader row as the SQL returns it - the freshness verdict
    (``watchdog_healthy``) is computed server-side, so the stub carries it
    instead of the route recomputing it from last_seen_at."""
    return StubRecord(
        worker_id="00000000-0000-0000-0000-000000000001",
        hostname="leader-1",
        pid=9999,
        elected_at=datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC),
        last_seen_at=datetime.now(UTC) - timedelta(seconds=5),
        worker_last_seen=datetime(2025, 1, 1, 0, 0, 10, tzinfo=UTC),
        watchdog_healthy=watchdog_healthy,
    )


def test_leader_page_renders_when_leader_exists_healthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /leader renders leader details with a Healthy badge when the SQL
    verdict is healthy."""
    row = _leader_row(watchdog_healthy=True)
    client = _build_workers_app(_FetchRowPool(_FetchRowConn(row)), monkeypatch)
    response = client.get("/leader")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "leader-1" in text
    assert "9999" in text
    assert "Healthy" in text


def test_leader_page_renders_when_leader_exists_unhealthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /leader renders an Unhealthy badge when the SQL verdict says the
    leader ping is stale."""
    row = _leader_row(watchdog_healthy=False)
    client = _build_workers_app(_FetchRowPool(_FetchRowConn(row)), monkeypatch)
    response = client.get("/leader")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    text = response.text  # pyright: ignore[reportUnknownMemberType]
    assert "leader-1" in text
    assert "Unhealthy" in text


def test_leader_page_renders_unknown_watchdog_when_verdict_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /leader shows Unknown watchdog when the SQL verdict is NULL
    (the leader has never recorded a ping)."""
    row = _leader_row(watchdog_healthy=None)
    client = _build_workers_app(_FetchRowPool(_FetchRowConn(row)), monkeypatch)
    response = client.get("/leader")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "Unknown" in response.text  # pyright: ignore[reportUnknownMemberType]


# ── Workers overview: metadata decode_jsonb loop (lines 60-61) ──────────


class _FetchListConn:
    """Connection returning a preset list from ``fetch``."""

    def __init__(self, rows: list[StubRecord]) -> None:
        self._rows = rows

    async def fetch(self, query: str, *args: object) -> list[StubRecord]:
        return self._rows

    async def fetchrow(self, query: str, *args: object) -> StubRecord | None:
        return None

    async def execute(self, query: str, *args: object) -> str:
        return ""


def test_workers_page_decodes_dict_metadata_notify_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /workers decodes jsonb metadata and surfaces notify_enabled=True."""
    rows = [
        StubRecord(
            hostname="worker-1",
            pid=1234,
            queues="default",
            last_seen_at=datetime.now(UTC),
            is_leader=True,
            metadata='{"notify_enabled": true}',
        )
    ]
    client = _build_workers_app(_FetchRowPool(_FetchListConn(rows)), monkeypatch)
    response = client.get("/workers")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "worker-1" in response.text  # pyright: ignore[reportUnknownMemberType]


def test_workers_page_non_dict_metadata_defaults_notify_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-dict metadata (None) falls back to notify_enabled=False."""
    rows = [
        StubRecord(
            hostname="worker-2",
            pid=5678,
            queues="default",
            last_seen_at=datetime.now(UTC),
            is_leader=False,
            metadata=None,
        )
    ]
    client = _build_workers_app(_FetchRowPool(_FetchListConn(rows)), monkeypatch)
    response = client.get("/workers")  # pyright: ignore[reportUnknownMemberType]
    assert response.status_code == 200  # pyright: ignore[reportUnknownMemberType]
    assert "worker-2" in response.text  # pyright: ignore[reportUnknownMemberType]


# ── Workers page: running / max column (real PG) ────────────────────────
#
# The workers page's own behavior pins run the real router over the
# module's real pool (the tests/test_web_admin_integration.py pattern):
# the rows the page reads are seeded with real worker/job inserts, so the
# rendered running counts, capacity badges and stall tallies are the
# database's answers computed by the page's own SQL, not a script's.


async def _seed_running_jobs(
    conn: asyncpg.Connection, schema: str, worker_id: uuid.UUID, count: int = 1
) -> list[uuid.UUID]:
    """*count* running rows locked by *worker_id*, newest-started first."""
    job_ids = [new_uuid() for _ in range(count)]
    await conn.executemany(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind,
                status, priority, attempt, scheduled_at, schedule_to_close,
                locked_by_worker, lock_expires_at, started_at, last_heartbeat_at)
            VALUES ($1, 'test_actor', 'default', '{{}}'::jsonb, 3, 'transient',
                'running', 0, 1, now(), now() + interval '60 seconds',
                $2, now() + interval '60 seconds',
                now() - make_interval(secs => $3), now())""",
        [(jid, worker_id, float(started_ago)) for started_ago, jid in enumerate(job_ids)],
    )
    return job_ids


async def _seed_worker_with_running_jobs(
    conn: asyncpg.Connection,
    schema: str,
    *,
    metadata: str,
    running_jobs: int = 0,
    hostname: str | None = None,
    last_seen_ago_seconds: float = 0.0,
) -> uuid.UUID:
    """One registered worker with *metadata* and *running_jobs* running rows."""
    wid = new_uuid()
    await conn.execute(
        f"""INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata, last_seen_at)
            VALUES ($1, $2, $3, $4::text[], $5::jsonb, now() - make_interval(secs => $6))""",
        wid,
        hostname or f"worker-{str(wid)[:8]}",
        1234,
        ["default"],
        metadata,
        last_seen_ago_seconds,
    )
    await _seed_running_jobs(conn, schema, wid, running_jobs)
    return wid


def _admin_app(
    pool: asyncpg.Pool,
    schema: str,
    *,
    base_path: str = "",
    router_prefix: str = "",
) -> FastAPI:
    bundle = create_router(pool, schema=schema, base_path=base_path)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix=router_prefix)
    return app


async def _render_workers_page(pool: asyncpg.Pool, schema: str) -> str:
    app = _admin_app(pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workers")
    assert resp.status_code == 200
    return resp.text


async def test_workers_page_renders_running_over_max(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The workers table renders the per-worker running row count against the
    registered max_concurrency: the same population the
    taskq.worker.active_jobs metric counts per process. The count is the
    page's own SQL (the lateral count over the worker's running rows) over
    real rows."""
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(
        clean_pg_conn,
        schema,
        metadata='{"notify_enabled": true, "max_concurrency": 4}',
        running_jobs=2,
    )
    html = await _render_workers_page(module_pg_pool, schema)
    assert "2 / 4" in html
    # Not at capacity: the neutral badge, not the amber one.
    assert "bg-amber-100" not in html


async def test_workers_page_flags_a_saturated_worker(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker whose running rows reach its registered max renders the
    at-capacity badge: the saturation signal the scaling playbook's first
    row reads."""
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(
        clean_pg_conn,
        schema,
        metadata='{"notify_enabled": true, "max_concurrency": 4}',
        running_jobs=4,
    )
    html = await _render_workers_page(module_pg_pool, schema)
    assert "4 / 4" in html
    assert "bg-amber-100" in html


async def test_workers_page_renders_a_dash_when_metadata_lacks_capacity(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A workers row whose metadata carries no max_concurrency (an older
    registration) still shows its running count, with a dash for the max."""
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}", running_jobs=1)
    html = await _render_workers_page(module_pg_pool, schema)
    assert "1 /" in html
    assert "bg-amber-100" not in html


class _WorkersStatementRecordingPool:
    """Recording proxy over the real pool: it records the SQL the workers
    pages' statements run (both the overview's ``fetch`` and the detail
    page's ``fetchrow``) and lets the real read proceed untouched - COUNT,
    DON'T ANSWER (the house pattern of
    tests/test_cancel_where_bounded.py::_StatementRecordingPool)."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.statements: list[str] = []

    @asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[Any, None]:
        async with self._pool.acquire(**kwargs) as conn:  # type: ignore[call-overload]  # Why: the real pool's acquire timeout kwarg is passed through untouched.
            outer = self

            class _Recorder:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                async def fetch(self, sql: str, *args: object) -> Any:
                    outer.statements.append(sql)
                    return await self._inner.fetch(sql, *args)

                async def fetchrow(self, sql: str, *args: object) -> Any:
                    outer.statements.append(sql)
                    return await self._inner.fetchrow(sql, *args)

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            yield _Recorder(conn)


async def test_workers_query_counts_running_rows_through_the_partial_index(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The workers overview's running count rides the
    jobs_locked_by_worker_running_idx partial index (locked_by_worker +
    status = 'running'), not a scan of the jobs table. The statement is
    captured from the real pool, not re-spelled here: a rewritten
    implementation must stay measured."""
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}")
    recording = _WorkersStatementRecordingPool(module_pg_pool)
    app = _admin_app(recording, schema)  # pyright: ignore[reportArgumentType]  # Why: the recording proxy satisfies the pool surface the router checks out through.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workers")
    assert resp.status_code == 200
    page_sql = [s for s in recording.statements if "LEFT JOIN LATERAL" in s and "running_jobs" in s]
    assert page_sql, (
        f"the workers overview never ran the running-count query: {recording.statements}"
    )
    sql = page_sql[0]
    assert "locked_by_worker = w.id" in sql
    assert "status = 'running'" in sql
    assert "count(*)" in sql


# ── Workers page: stall hotspots column ──────────────────────────────


async def _hotspot_html(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    metadata: str,
) -> str:
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata=metadata)
    return await _render_workers_page(module_pg_pool, schema)


async def test_workers_page_renders_stall_hotspots_hottest_first(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The workers overview renders the stall tally the heartbeat merged
    into the row metadata, hottest actor first, with kind counts."""
    html = await _hotspot_html(
        clean_pg_conn,
        module_pg_pool,
        module_pg_schema,
        '{"notify_enabled": true, "max_concurrency": 4, "loop_stalls": '
        '{"resize_image": {"blocking_call": 2, "gil_held": 1}, '
        '"send_email": {"gil_held": 12}}}',
    )
    # Hottest first: send_email's 12 beats resize_image's 3.
    assert html.index("send_email x12 (gil_held)") < html.index(
        "resize_image x3 (blocking_call 2, gil_held 1)"
    )


async def test_workers_page_hotspots_empty_when_no_tally(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A worker that attributed no stalls shows the empty marker, and a
    worker registered before the tally existed (no key at all) too."""
    html = await _hotspot_html(
        clean_pg_conn,
        module_pg_pool,
        module_pg_schema,
        '{"notify_enabled": true, "max_concurrency": 4}',
    )
    assert "x12" not in html
    assert "Stall hotspots" in html


async def test_workers_page_carries_the_tally_definition_note(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The page states what the column counts and what it does not: the
    tally counts ATTRIBUTED stalls, the Running / Max column counts
    running rows."""
    html = await _hotspot_html(clean_pg_conn, module_pg_pool, module_pg_schema, "{}")
    assert "attributed event-loop stalls" in html
    assert "Running / Max column counts running rows" in html


async def test_workers_page_survives_a_malformed_tally(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A stale worker's metadata shape (a tally that is not a dict, bad
    counts - jsonb admits it) renders as empty rather than taking down the
    page. Seeded as a real jsonb row: the column holds whatever jsonb
    accepts, which is exactly the drift the render must survive."""
    html = await _hotspot_html(
        clean_pg_conn,
        module_pg_pool,
        module_pg_schema,
        '{"notify_enabled": true, "max_concurrency": 4, "loop_stalls": ["not", "a", "dict"]}',
    )
    assert "Stall hotspots" in html
    assert "x12" not in html


# ── Worker liveness: the server's verdict, never a Python-clock guess ───
#
# /workers and /workers/{worker_id} render Live/Stale from the row's
# is_alive. The rendered pins below seed last_seen_at relative to the
# database's now() and read the served page, which pins the verdict for a
# given last_seen_at - but they cannot tell WHERE the verdict was computed:
# a route that recomputed it in Python against this process's clock would
# pass them on the same host. The statement-recording pin captures the SQL
# both routes actually run and asserts is_alive is computed against
# statement_timestamp(), so that regression is caught in the statement
# itself.


async def test_workers_page_marks_a_worker_seen_inside_the_window_live(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", hostname="live-worker", last_seen_ago_seconds=5
    )
    html = await _render_workers_page(module_pg_pool, schema)
    assert "live-worker" in html
    assert "</span> Live" in html
    assert "Stale" not in html


async def test_workers_page_marks_a_worker_that_stopped_pinging_stale(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The other side of the window: a last_seen_at far outside
    admin_worker_liveness_seconds renders Stale, so the badge distinguishes
    the two verdicts instead of always reading the same."""
    schema = module_pg_schema.schema_name
    await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", hostname="silent-worker", last_seen_ago_seconds=3600
    )
    html = await _render_workers_page(module_pg_pool, schema)
    assert "silent-worker" in html
    assert "</span> Stale" in html
    assert "</span> Live" not in html


async def test_worker_liveness_verdicts_are_computed_against_the_database_clock(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both worker pages' is_alive must be computed by the database
    (statement_timestamp(), the clock that wrote last_seen_at), never the
    admin process's own: the liveness statements are captured from the real
    pool - one per route, the detail page's through its fetchrow - while the
    rendered pages carry the expected Live/Stale verdicts."""
    schema = module_pg_schema.schema_name
    live_wid = await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", hostname="live-worker", last_seen_ago_seconds=5
    )
    await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", hostname="silent-worker", last_seen_ago_seconds=3600
    )
    recording = _WorkersStatementRecordingPool(module_pg_pool)
    app = _admin_app(recording, schema)  # pyright: ignore[reportArgumentType]  # Why: the recording proxy satisfies the pool surface the router checks out through.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        overview = await client.get("/workers")
        detail = await client.get(f"/workers/{live_wid}")
    assert overview.status_code == 200
    assert detail.status_code == 200

    liveness_sql = [s for s in recording.statements if " AS is_alive" in s]
    assert len(liveness_sql) == 2, (
        f"expected one liveness statement per worker page, got: {recording.statements}"
    )
    for sql in liveness_sql:
        assert "statement_timestamp() - make_interval(secs => $1)" in sql, (
            f"the liveness verdict must be computed against the database clock: {sql}"
        )
    assert any("WHERE w.id = $2" in s for s in liveness_sql), (
        f"the detail page's fetchrow liveness statement was not recorded: {recording.statements}"
    )

    assert "live-worker" in overview.text
    assert "</span> Live" in overview.text
    assert "</span> Stale" in overview.text
    assert "</span> Live" in detail.text


async def test_worker_pages_use_the_configured_liveness_window(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The configured window, not a hardcoded default, decides both badges."""
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", last_seen_ago_seconds=45
    )

    for window, expected, unexpected in ((10, "Stale", "Live"), (120, "Live", "Stale")):
        monkeypatch.setenv("TASKQ_ADMIN_WORKER_LIVENESS_SECONDS", str(window))
        app = _admin_app(module_pg_pool, schema)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            overview = await client.get("/workers")
            detail = await client.get(f"/workers/{wid}")
        for response in (overview, detail):
            assert response.status_code == 200
            assert f"</span> {expected}" in response.text
            assert f"</span> {unexpected}" not in response.text


async def test_workers_page_links_each_hostname_to_its_worker_page(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}")
    html = await _render_workers_page(module_pg_pool, schema)
    assert f'href="/workers/{wid}"' in html


async def _worker_page_response(
    pool: asyncpg.Pool,
    schema: str,
    worker_id: object,
    *,
    params: dict[str, str] | None = None,
) -> httpx.Response:
    app = _admin_app(pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        return await client.get(f"/workers/{worker_id}", params=params)


async def _seed_attempt(
    conn: asyncpg.Connection,
    schema: str,
    *,
    worker_id: uuid.UUID,
    attempts: int = 1,
) -> list[uuid.UUID]:
    """One job per attempt row on *worker_id*, freshest first (the ids are
    returned in the order the rows were seeded, newest started_at first)."""
    job_ids = [new_uuid() for _ in range(attempts)]
    for index, jid in enumerate(job_ids):
        started_ago = float(index)
        await conn.execute(
            f"""INSERT INTO "{schema}".jobs (
                    id, actor, queue, payload, max_attempts, retry_kind, status,
                    attempt, scheduled_at, started_at, finished_at)
                VALUES ($1, 'test_actor', 'default', '{{}}'::jsonb, 3, 'transient',
                    'succeeded', 1, now() - make_interval(secs => $2),
                    now() - make_interval(secs => $2),
                    now() - make_interval(secs => $2) + interval '2 seconds')""",
            jid,
            started_ago,
        )
        await conn.execute(
            f"""INSERT INTO "{schema}".job_attempts (
                    job_id, attempt, started_at, finished_at, outcome,
                    duration_ms, worker_id)
                VALUES ($1, 1, now() - make_interval(secs => $2),
                    now() - make_interval(secs => $2) + interval '2 seconds',
                    'succeeded', 2000, $3)""",
            jid,
            started_ago,
            worker_id,
        )
    return job_ids


async def test_worker_detail_renders_identity_running_jobs_and_recent_attempts(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """GET /workers/{id} shows the worker's identity, the jobs it holds, and
    the attempts it executed, each linking to the page that owns it."""
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(
        clean_pg_conn,
        schema,
        metadata=(
            '{"notify_enabled": true, "max_concurrency": 4, '
            '"loop_stalls": {"send_email": {"gil_held": 12}}}'
        ),
        hostname="detail-worker",
        last_seen_ago_seconds=5,
    )
    running_ids = await _seed_running_jobs(clean_pg_conn, schema, wid, 2)
    # A running row can carry no lease (the jobs list renders the dash for the
    # same shape): the page must render the empty marker, never the string
    # "None".
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET lock_expires_at = NULL WHERE id = $1', running_ids[1]
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".maintenance_leader (worker_id) VALUES ($1)', wid
    )
    attempt_job_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs (
                id, actor, queue, payload, max_attempts, retry_kind, status,
                attempt, scheduled_at, started_at, finished_at)
            VALUES ($1, 'send_email', 'default', '{{}}'::jsonb, 3, 'transient',
                'succeeded', 1, now() - interval '5 minutes',
                now() - interval '5 minutes', now() - interval '4 minutes')""",
        attempt_job_id,
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".job_attempts (
                job_id, attempt, started_at, finished_at, outcome, error_class,
                duration_ms, worker_id)
            VALUES ($1, 1, now() - interval '5 minutes',
                now() - interval '4 minutes', 'succeeded', NULL, 60000, $2)""",
        attempt_job_id,
        wid,
    )

    resp = await _worker_page_response(module_pg_pool, schema, wid)
    assert resp.status_code == 200
    html = resp.text
    assert "detail-worker" in html
    assert str(wid) in html
    assert "pid 1234" in html
    assert 'href="/queues/default"' in html
    # The worker holds the maintenance lease: its own header says so, not
    # merely the ever-present Leader navigation link.
    header = html[html.index("<h2") : html.index("<section>")]
    assert "Leader" in header
    # The nav highlights the Workers tab, and only it.
    nav = html[html.find("<nav") : html.find("</nav>")]
    active_nav = [
        href
        for href, classes in re.findall(r'<a href="([^"]+)"\s+class="([^"]*)"', nav)
        if "border-blue-400" in classes
    ]
    assert active_nav == ["/workers"]
    # The running jobs it holds, linked to their job pages.
    assert "Running Jobs" in html
    for jid in running_ids:
        assert f'href="/jobs/{jid}"' in html
    # The attempts it executed, linked to their job pages.
    assert "Recent Attempts" in html
    assert f'href="/jobs/{attempt_job_id}"' in html
    # The attempts table is labelled as the live table's rows only.
    assert "live <code>job_attempts</code> table only" in html
    assert "attempts archived with their job are not included here" in html
    # Registered metadata the page renders.
    assert "2 / 4" in html
    assert "Enabled" in html
    assert "send_email x12 (gil_held)" in html
    assert "None" not in html


async def test_worker_detail_marks_a_silent_worker_stale(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", last_seen_ago_seconds=3600
    )
    resp = await _worker_page_response(module_pg_pool, schema, wid)
    assert resp.status_code == 200
    assert "</span> Stale" in resp.text
    assert "</span> Live" not in resp.text
    assert re.search(r">\d+s ago</span>", resp.text), "the database-computed heartbeat age"


async def test_worker_detail_caps_running_jobs_and_says_so(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The running-jobs table stops at its bound and states it: a worker
    holding more rows than the page renders must not read as the whole
    population."""
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}")
    job_ids = await _seed_running_jobs(clean_pg_conn, schema, wid, _WORKER_RUNNING_JOBS_LIMIT + 1)

    resp = await _worker_page_response(module_pg_pool, schema, wid)
    assert resp.status_code == 200
    assert f'href="/jobs/{job_ids[0]}"' in resp.text
    assert f'href="/jobs/{job_ids[-1]}"' not in resp.text
    assert resp.text.count('href="/jobs/') == _WORKER_RUNNING_JOBS_LIMIT
    assert f"Showing the {_WORKER_RUNNING_JOBS_LIMIT} most recently started running jobs" in (
        resp.text
    )


async def test_worker_detail_bounds_recent_attempts_to_the_freshest_page(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The recent-attempts table is the freshest bounded page: a deep
    attempt history must not render unbounded, and the row that fell past
    the bound must not appear."""
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}")
    job_ids = await _seed_attempt(
        clean_pg_conn, schema, worker_id=wid, attempts=_WORKER_RECENT_ATTEMPTS_LIMIT + 1
    )
    freshest, oldest = job_ids[0], job_ids[-1]

    resp = await _worker_page_response(module_pg_pool, schema, wid)
    assert resp.status_code == 200
    assert f'href="/jobs/{freshest}"' in resp.text
    assert f'href="/jobs/{oldest}"' not in resp.text
    assert resp.text.count('href="/jobs/') == _WORKER_RECENT_ATTEMPTS_LIMIT


async def test_worker_detail_excludes_archived_attempts(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A newer archived attempt does not leak into the live-table-only list."""
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}")
    archived_job_id = new_uuid()
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".jobs_archive (
                id, actor, queue, payload, status, max_attempts, retry_kind, expire_at)
            VALUES ($1, 'test_actor', 'default', '{{}}'::jsonb, 'succeeded', 3,
                'transient', now() + interval '1 day')""",
        archived_job_id,
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".job_attempts_archive (
                job_id, attempt, started_at, finished_at, outcome, worker_id)
            VALUES ($1, 1, now(), now(), 'succeeded', $2)""",
        archived_job_id,
        wid,
    )

    resp = await _worker_page_response(module_pg_pool, schema, wid)

    assert resp.status_code == 200
    assert "No attempts recorded for this worker" in resp.text
    assert str(archived_job_id) not in resp.text


async def test_worker_detail_unknown_worker_is_an_honest_404(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A lease reference whose worker row is gone (the prune sweep removed a
    dead worker) answers with the real reason, not a blank page."""
    resp = await _worker_page_response(module_pg_pool, module_pg_schema.schema_name, new_uuid())
    assert resp.status_code == 404
    assert "worker no longer registered — stale lease reference" in resp.text


async def test_worker_detail_invalid_uuid_is_a_clean_422(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    resp = await _worker_page_response(module_pg_pool, module_pg_schema.schema_name, "not-a-uuid")
    assert resp.status_code == 422


async def test_worker_detail_refuses_undeclared_query_parameters(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A parameter the page does not declare is refused, never silently
    dropped: the served page must not read as the answer to an ask it
    ignored."""
    resp = await _worker_page_response(
        module_pg_pool, module_pg_schema.schema_name, new_uuid(), params={"bogus": "1"}
    )
    assert resp.status_code == 400
    assert "bogus" in resp.text


async def test_workers_page_refuses_undeclared_query_parameters(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    app = _admin_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/workers", params={"bogus": "1"})
    assert resp.status_code == 400
    assert "bogus" in resp.text


async def test_worker_links_stay_inside_the_mount_prefix(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Under a non-root mount every worker link the pages emit carries the
    base_path: a hostname link without it resolves outside the admin mount."""
    schema = module_pg_schema.schema_name
    wid = await _seed_worker_with_running_jobs(clean_pg_conn, schema, metadata="{}")
    running_ids = await _seed_running_jobs(clean_pg_conn, schema, wid, 1)
    attempt_ids = await _seed_attempt(clean_pg_conn, schema, worker_id=wid)
    prefix = "/taskq/admin"

    app = _admin_app(module_pg_pool, schema, base_path=prefix, router_prefix="/admin")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, root_path="/taskq"),
        base_url="http://test",
    ) as client:
        overview = await client.get(f"{prefix}/workers")
        detail = await client.get(f"{prefix}/workers/{wid}")
    assert overview.status_code == 200
    assert detail.status_code == 200
    assert f'href="{prefix}/workers/{wid}"' in overview.text
    assert f'href="{prefix}/jobs/{running_ids[0]}"' in detail.text
    assert f'href="{prefix}/jobs/{attempt_ids[0]}"' in detail.text
    assert f'href="{prefix}/queues/default"' in detail.text


async def test_worker_pages_escape_a_hostile_hostname(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The hostname is worker-supplied text rendered as markup: both pages
    escape it instead of emitting a live script tag."""
    schema = module_pg_schema.schema_name
    hostile = '<script>alert("xss")</script>'
    wid = await _seed_worker_with_running_jobs(
        clean_pg_conn, schema, metadata="{}", hostname=hostile
    )
    overview = await _render_workers_page(module_pg_pool, schema)
    detail = (await _worker_page_response(module_pg_pool, schema, wid)).text
    for html in (overview, detail):
        assert "&lt;script&gt;" in html
        assert hostile not in html

"""Integration and negative tests for the built-in admin UI router.

Runs against real Postgres (testcontainers) with seeded data.
"""

import asyncio
import re
import signal
import socket
import subprocess
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import asyncpg
import httpx
import pytest
from asyncpg.exceptions import QueryCanceledError

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
import pytest_asyncio
from fastapi import FastAPI

from taskq._fire_policy import project_actor_fire_policy
from taskq._ids import new_base62, new_job_id, new_uuid
from taskq._json import dumps_str, loads
from taskq.actor import actor
from taskq.actor_config_ops import ActorQueueMoveResult, move_actor_queue
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import (
    DEFAULT_CLAIM_LEASE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_MAX_RETRY_BACKOFF,
    MAX_RESULT_BYTES,
)
from taskq.migrate import apply_pending
from taskq.retry import RetryPolicy
from taskq.testing.actor import EmptyPayload
from taskq.web.admin import (
    create_router,
    setup_admin_state,
)
from tests._pg_locks import held_row_lock
from tests.web_admin import queue_overview_row

pytestmark = [pytest.mark.fastapi, pytest.mark.integration]

_SCHEMA_LABEL = f"twa_{new_base62()}".lower()
# Bind-and-release port selection loses a toctou race now and then under
# parallel load; a child that exits early with "address already in use" gets
# this many total attempts, each on a fresh port.
_UI_SERVE_MAX_BIND_ATTEMPTS = 3


@pytest.fixture(autouse=True)
def _dev_environment(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture consumed by test runner, not called directly.
    """This file deliberately builds unauthenticated admin routers and
    exercises write actions (cancel, retry, run-now) to test UI structure and
    behavior, not the security gates themselves (see test_admin_security_fixes.py
    for that). TASKQ_ENVIRONMENT=dev bypasses create_router's fail-closed
    admin_ui_require_auth default so these tests don't need their own
    auth_dependency; TASKQ_ADMIN_ACTIONS_ENABLED=true bypasses the separate
    admin_actions_enabled gate (default False) on write-action routes."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    # TASKQ_ADMIN_UI_SECURE_COOKIES=false because httpx, like a browser, will not
    # store a Secure cookie delivered over http://testserver; with the production
    # default the CSRF cookie never reaches the jar and every POST here 403s.
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")


@dataclass
class _TestBackendSettings:
    """Satisfies the declared ``BackendSettings`` protocol.

    The admin routes this double feeds never dispatch, write terminal
    results or run bounded sweeps, but the protocol the backend is typed
    against declares those knobs - a double that omits them only passes
    because the tests execution environment disables argument-type
    reporting, and it breaks loudly the first time a route starts reading
    one. Defaults mirror ``WorkerSettings``'.
    """

    schema_name: str = _SCHEMA_LABEL
    dispatch_oversample: int = 2
    claim_cursor_reset_seconds: float = 0.0
    dispatcher_command_timeout: float = 5.0
    result_max_bytes: int = MAX_RESULT_BYTES
    event_writer_batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE
    event_writer_statement_timeout_ms: float = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS
    schedule_drain_statement_timeout_ms: float = 4000.0
    event_writer_reduced_batch_divisor: int = 4
    sweep_breaker_failure_threshold: int = 3
    sweep_breaker_window_secs: float = 600.0
    # Enqueue advisory-lock budgets declared on BackendSettings - same
    # doctrine as every other knob above: the double must declare the
    # contract, not pass by luck. Defaults mirror WorkerSettings' (5000.0
    # each, the module constants the backend's defensive getattr
    # fallbacks supply).
    max_pending_lock_timeout_ms: float = 5000.0
    unique_for_lock_timeout_ms: float = 5000.0
    idempotency_lock_timeout_ms: float = 5000.0
    # Reclaim-sweep backoff ceiling declared on BackendSettings - same
    # doctrine as every knob above. Default mirrors WorkerSettings'
    # (24 h, the module constant).
    max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF
    # The claim lease the reclaim sweep uses for a caller-held page.
    lock_lease: float = DEFAULT_CLAIM_LEASE.total_seconds()
    # The pooler declaration the capability probe reads - same doctrine.
    # Default mirrors WorkerSettings' (False: direct connections).
    pg_is_pooled: bool = False


@dataclass
class _TestBackendDeps:
    settings: _TestBackendSettings
    worker_pool: asyncpg.Pool
    heartbeat_pool: asyncpg.Pool
    dispatcher_pool: asyncpg.Pool | None = None


def _make_backend(pool: asyncpg.Pool) -> PostgresBackend:
    deps = _TestBackendDeps(
        settings=_TestBackendSettings(),
        worker_pool=pool,
        heartbeat_pool=pool,
    )
    return PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=5),
        cleanup_grace_period=timedelta(seconds=5),
    )


# ── Shared PG (session-scoped, via tests/conftest.py's pg_dsn) ────────────
#
# This module shares the session Postgres (the module-scoped pg_dsn
# fixture gives this file its own database on the
# one shared container) - a second long-lived session Postgres for the run
# would be strictly worse isolation for more containers.
# same-container-same-database setup.


# ── App factory ────────────────────────────────────────────────────────────
#
# Tests pass a pg_pool that was created inside the same event loop. The
# lifespan mounts the router and populates app.state so route handlers can
# resolve their dependencies. It does not create a new pool - the caller
# owns the pool lifecycle.


def _make_app(
    pool: asyncpg.Pool,
    *,
    redis_client: Any | None = None,
    auth_dependency: Any | None = None,
    actor_fire_policies: Mapping[str, Any] | None = None,
) -> FastAPI:
    backend = _make_backend(pool)
    bundle = create_router(
        pool,
        schema=_SCHEMA_LABEL,
        redis_client=redis_client,
        auth_dependency=auth_dependency,
        base_path="/admin",
        backend=backend,
        actor_fire_policies=actor_fire_policies,
    )
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return app


# ── Per-test pool and schema ───────────────────────────────────────────────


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


@pytest_asyncio.fixture
async def conn(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    """Seeding connection that shares the same pool (and event loop)."""
    async with pool.acquire() as c:
        yield c  # type: ignore[misc]  # Why: pyright misc diagnostic on yield inside async context manager in pytest-asyncio fixture


# ── Seed helpers ───────────────────────────────────────────────────────────


async def _seed_jobs(
    conn: asyncpg.Connection,
    *,
    queue: str,
    count: int,
    actor: str = "test_actor",
    status: str = "pending",
    payload: str = '{"key": "value"}',
    scheduled_at_base: datetime | None = None,
) -> list[uuid.UUID]:
    """Seed *count* jobs; with *scheduled_at_base*, one per minute from it.

    Explicit instants (instead of the all-identical ``now()`` default) give
    the keyset walk a deterministic scheduled_at ordering to traverse, so a
    page turn that binds the wrong instant skips or duplicates visibly.
    """
    ids: list[uuid.UUID] = []
    for i in range(count):
        jid = new_job_id()
        ids.append(jid)
        sa = (
            scheduled_at_base + timedelta(minutes=i)
            if scheduled_at_base is not None
            else datetime.now(UTC)
        )
        stc = sa + timedelta(seconds=60)
        await conn.execute(
            f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind,
                status, priority, scheduled_at, schedule_to_close
            ) VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, 0, $8, $9)""",
            jid,
            actor,
            queue,
            payload,
            3,
            "transient",
            status,
            sa,
            stc,
        )
    return ids


async def _seed_running_job(
    conn: asyncpg.Connection, *, queue: str, worker_id: uuid.UUID
) -> uuid.UUID:
    jid = new_job_id()
    expires_at = datetime.now(UTC) + timedelta(seconds=60)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, attempt, scheduled_at, schedule_to_close,
            locked_by_worker, lock_expires_at, started_at, last_heartbeat_at
        ) VALUES (
            $1, $2, $3, $4::jsonb, 3, 'transient',
            'running', 0, 1, now(), now() + interval '60 seconds',
            $5, $6, now(), now()
        )""",
        jid,
        "test_actor",
        queue,
        '{"key": "value"}',
        worker_id,
        expires_at,
    )
    return jid


async def _seed_worker(
    conn: asyncpg.Connection, *, hostname: str = "worker-host-1", queues: list[str] | None = None
) -> uuid.UUID:
    wid = new_uuid()
    await conn.execute(
        f"INSERT INTO {_SCHEMA_LABEL}.workers (id, hostname, pid, queues) VALUES ($1, $2, $3, $4)",
        wid,
        hostname,
        12345,
        queues if queues is not None else ["default"],
    )
    return wid


# ── HTTP helper using ASGI transport (stays in the same event loop) ────────


async def _get(app: FastAPI, path: str) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        return await client.get(path)


async def _post(app: FastAPI, path: str) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        return await client.post(path)


class _RecordingConnection:
    def __init__(
        self, inner: asyncpg.Connection, calls: list[tuple[str, str, tuple[object, ...]]]
    ) -> None:
        self._inner = inner
        self._calls = calls

    async def fetch(self, query: str, *args: object) -> list[asyncpg.Record]:
        self._calls.append(("fetch", query, args))
        return await self._inner.fetch(query, *args)

    async def fetchrow(self, query: str, *args: object) -> asyncpg.Record | None:
        self._calls.append(("fetchrow", query, args))
        return await self._inner.fetchrow(query, *args)

    async def fetchval(self, query: str, *args: object) -> object:
        self._calls.append(("fetchval", query, args))
        return await self._inner.fetchval(query, *args)

    async def execute(self, query: str, *args: object) -> str:
        self._calls.append(("execute", query, args))
        return await self._inner.execute(query, *args)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


class _RecordingPool:
    def __init__(self, inner: asyncpg.Pool) -> None:
        self._inner = inner
        self.calls: list[tuple[str, str, tuple[object, ...]]] = []

    @asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's timeout parameter.
    ) -> AsyncGenerator[_RecordingConnection]:
        async with self._inner.acquire(timeout=timeout) as conn:
            yield _RecordingConnection(conn, self.calls)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


# ── Queue overview correct counts ──────────────────────────────────


@pytest.mark.asyncio
async def test_queue_overview_correct_counts(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Queue overview shows correct pending and running counts."""
    import re

    await _seed_jobs(conn, queue="default", count=3, status="pending")
    worker_id = await _seed_worker(conn)
    await _seed_running_job(conn, queue="default", worker_id=worker_id)

    resp = await _get(_make_app(pool), "/admin/queues")

    assert resp.status_code == 200
    html = resp.text
    assert "default" in html

    # Locate the <tr> that carries the "default" queue link (the header row is
    # a <tr> too, so match row blocks and pick the one with the link) and check
    # the counts in that row.
    row = next(
        (
            block
            for block in re.findall(r"<tr\b.*?</tr>", html, re.DOTALL)
            if "/queues/default" in block
        ),
        None,
    )
    assert row is not None, "Row for 'default' queue not found"
    headers = [
        re.sub(r"<[^>]+>", "", h).strip()
        for h in re.findall(r"<th[^>]*>(.*?)</th>", html, re.DOTALL)
    ]
    cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.DOTALL)
    # Cells are resolved by header label, never by position: the table gains
    # columns (the State column is the newest), and a positional assertion
    # would fail on every future addition rather than on a broken count.
    assert len(cells) == len(headers), f"Expected {len(headers)} cells in row, got {cells}"
    # Cell content may contain inner HTML (span, a tags); extract the visible number
    cell_text = {
        header: re.sub(r"<[^>]+>", "", cells[index]).strip() for index, header in enumerate(headers)
    }
    assert "Running" in cell_text["State"], (
        f"state expected the 'Running' badge for an unpaused queue, got {cell_text['State']!r}"
    )
    assert cell_text["Pending"] == "3", f"pending_count expected 3, got {cell_text['Pending']!r}"
    assert cell_text["Running"] == "1", f"running_count expected 1, got {cell_text['Running']!r}"


@pytest.mark.asyncio
async def test_queue_pages_use_effective_routing_and_show_retirement(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """Overview, orphan banner, stranded counts, detail listings and job
    detail all use the effective routing target for live rows
    (pending/scheduled/running), while terminal history stays on the
    placement label; the retiring queue renders its read-only badge,
    blockers and full detail."""
    now = datetime.now(UTC)
    await conn.execute(
        f"INSERT INTO {_SCHEMA_LABEL}.actor_config (actor, max_concurrent, max_pending, queue) "
        "VALUES ('home_actor', NULL, NULL, 'home_q')"
    )

    async def _insert_job(
        *,
        label: str,
        override: str | None,
        assignment_routed: bool,
        status: str,
        scheduled_at: datetime,
        finished_at: datetime | None = None,
    ) -> uuid.UUID:
        jid = new_job_id()
        await conn.execute(
            f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
                    id, actor, queue, queue_override, assignment_routed,
                    payload, max_attempts, retry_kind, status, priority,
                    scheduled_at, finished_at, schedule_to_close
                ) VALUES ($1, 'home_actor', $2, $3, $4, '{{}}'::jsonb, 3, 'transient',
                          $5::{_SCHEMA_LABEL}.job_status, 0, $6::timestamptz, $7::timestamptz,
                          $6::timestamptz + interval '1 hour')""",
            jid,
            label,
            override,
            assignment_routed,
            status,
            scheduled_at,
            finished_at,
        )
        return jid

    override_job = await _insert_job(
        label="placement_label",
        override="override_q",
        assignment_routed=False,
        status="pending",
        scheduled_at=now - timedelta(minutes=1),
    )
    assignment_job = await _insert_job(
        label="placement_label",
        override=None,
        assignment_routed=True,
        status="pending",
        scheduled_at=now - timedelta(minutes=1),
    )
    await _insert_job(
        label="placement_label",
        override="override_q",
        assignment_routed=False,
        status="scheduled",
        scheduled_at=now + timedelta(hours=1),
    )
    override_running_job = await _insert_job(
        label="placement_label",
        override="override_q",
        assignment_routed=False,
        status="running",
        scheduled_at=now - timedelta(minutes=1),
    )
    assignment_running_job = await _insert_job(
        label="placement_label",
        override=None,
        assignment_routed=True,
        status="running",
        scheduled_at=now - timedelta(minutes=1),
    )
    retiring_job = await _insert_job(
        label="placement_label",
        override="retiring_q",
        assignment_routed=False,
        status="pending",
        scheduled_at=now - timedelta(minutes=1),
    )
    await _insert_job(
        label="failed_placement",
        override=None,
        assignment_routed=True,
        status="failed",
        scheduled_at=now - timedelta(minutes=2),
        finished_at=now - timedelta(minutes=1),
    )
    await conn.execute(
        f"INSERT INTO {_SCHEMA_LABEL}.queues (name, retiring_at) "
        "VALUES ('retiring_q', clock_timestamp())"
    )

    app = _make_app(pool)
    overview = await _get(app, "/admin/queues")

    assert overview.status_code == 200, overview.text
    html = overview.text
    override_row = queue_overview_row(html, "override_q")
    home_row = queue_overview_row(html, "home_q")
    retiring_row = queue_overview_row(html, "retiring_q")
    failed_row = queue_overview_row(html, "failed_placement")
    assert (override_row["Pending"], override_row["Scheduled"], override_row["Running"]) == (
        "1",
        "1",
        "1",
    )
    assert override_row["Stranded"] == "2"
    assert (home_row["Pending"], home_row["Running"]) == ("1", "1")
    assert (retiring_row["Pending"], retiring_row["Stranded"]) == ("1", "1")
    assert "Retiring" in retiring_row["Retirement"]
    assert "1 blocker" in retiring_row["Retirement"]
    assert failed_row["Failed"] == "1"
    assert 'href="/admin/queues/placement_label"' not in html
    assert "<em>placement_label</em>" not in html
    assert "<em>override_q</em>" in html

    override_detail = await _get(app, "/admin/queues/override_q?status=pending")
    home_detail = await _get(app, "/admin/queues/home_q?status=pending")
    placement_detail = await _get(app, "/admin/queues/placement_label?status=pending")
    assert str(override_job) in override_detail.text
    assert str(assignment_job) not in override_detail.text
    assert str(assignment_job) in home_detail.text
    assert str(override_job) not in home_detail.text
    assert str(override_job) not in placement_detail.text
    assert str(assignment_job) not in placement_detail.text
    assert "still accepts new placements" in override_detail.text
    assert "taskq queues retire override_q" in override_detail.text
    assert "safe to stop consumers" not in override_detail.text.lower()

    # The running tab agrees with the overview's running count: the override
    # row runs under its target, the assignment-routed row under the actor's
    # stored queue, and neither appears under the placement label.
    override_running = await _get(app, "/admin/queues/override_q?status=running")
    home_running = await _get(app, "/admin/queues/home_q?status=running")
    placement_running = await _get(app, "/admin/queues/placement_label?status=running")
    assert str(override_running_job) in override_running.text
    assert str(assignment_running_job) not in override_running.text
    assert str(assignment_running_job) in home_running.text
    assert str(override_running_job) not in home_running.text
    assert str(override_running_job) not in placement_running.text
    assert str(assignment_running_job) not in placement_running.text

    retiring_detail = await _get(app, "/admin/queues/retiring_q")
    assert retiring_detail.status_code == 200, retiring_detail.text
    detail_html = retiring_detail.text
    assert "Retiring since" in detail_html
    assert "1 blocker" in detail_html
    assert "Overrides pending or scheduled" in detail_html
    assert "taskq actor-config move-queue ACTOR NEW_QUEUE" in detail_html
    assert "taskq queues retarget-overrides --from retiring_q --to NEW" in detail_html
    assert "taskq queues retirement-status retiring_q" in detail_html

    job_detail = await _get(app, f"/admin/jobs/{override_job}")
    assert job_detail.status_code == 200, job_detail.text
    assert "Queue override" in job_detail.text
    assert "override_q" in job_detail.text
    assert str(retiring_job) in retiring_detail.text


@pytest.mark.asyncio
async def test_admin_has_no_queue_retirement_mutation_routes(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    await conn.execute(f"INSERT INTO {_SCHEMA_LABEL}.queues (name) VALUES ('readonly_retire_q')")
    app = _make_app(pool)

    for path in (
        "/admin/queues/readonly_retire_q/retire",
        "/admin/queues/readonly_retire_q/unretire",
        "/admin/queues/retarget-overrides",
    ):
        response = await _post(app, path)
        assert response.status_code == 405, (path, response.status_code, response.text)

    row = await conn.fetchrow(
        f"SELECT retiring_at FROM {_SCHEMA_LABEL}.queues WHERE name = 'readonly_retire_q'"
    )
    assert row is not None and row["retiring_at"] is None


@pytest.mark.asyncio
async def test_queue_overview_retirement_read_query_count_is_constant_and_capped(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """The retirement read executes once per overview request regardless of
    how many retiring queues render, and the page caps that queue set at
    ``_QUEUE_ROW_CAP``."""
    from taskq.web.admin.queues import _QUEUE_ROW_CAP

    async def _seed_retiring_batch(first: int, last: int) -> None:
        await conn.execute(
            f"INSERT INTO {_SCHEMA_LABEL}.queues (name) "
            "SELECT 'rq_' || lpad(g::text, 3, '0') FROM generate_series($1::int, $2::int) AS g",
            first,
            last,
        )
        await conn.execute(
            f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
                    id, actor, queue, queue_override, payload, max_attempts,
                    retry_kind, status, priority, scheduled_at
                )
                SELECT uuidv7(), 'test_actor', 'rq_' || lpad(g::text, 3, '0'),
                       'rq_' || lpad(g::text, 3, '0'), '{{}}'::jsonb, 3, 'transient',
                       'pending', 0, now()
                FROM generate_series($1::int, $2::int) AS g""",
            first,
            last,
        )
        await conn.execute(
            f"UPDATE {_SCHEMA_LABEL}.queues SET retiring_at = clock_timestamp() "
            "WHERE name LIKE 'rq_%' AND retiring_at IS NULL"
        )

    async def _recorded_overview() -> tuple[list[tuple[str, tuple[object, ...]]], str]:
        recording_pool = _RecordingPool(pool)
        response = await _get(_make_app(recording_pool), "/admin/queues")  # type: ignore[arg-type]  # Why: duck-typed recording pool forwards asyncpg.Pool's surface.
        assert response.status_code == 200, response.text
        fetches = [
            (query, args) for method, query, args in recording_pool.calls if method == "fetch"
        ]
        return fetches, response.text

    await _seed_retiring_batch(1, 1)
    one_fetches, one_html = await _recorded_overview()
    one_status = [(query, args) for query, args in one_fetches if "AS actor_assignments" in query]
    assert len(one_status) == 1
    assert len(one_status[0][1][0]) == 1  # type: ignore[arg-type]  # Why: by-names grouped read binds the queue list as $1.

    await _seed_retiring_batch(2, _QUEUE_ROW_CAP + 5)
    many_fetches, many_html = await _recorded_overview()
    many_status = [(query, args) for query, args in many_fetches if "AS actor_assignments" in query]
    assert len(many_status) == 1
    rendered_names = many_status[0][1][0]
    assert isinstance(rendered_names, list)
    assert len(rendered_names) == _QUEUE_ROW_CAP
    assert len(many_fetches) == len(one_fetches), (
        "the overview's query count must stay constant as retiring queues grow"
    )
    assert 'href="/admin/queues/rq_001"' in one_html
    assert 'href="/admin/queues/rq_001"' in many_html


# ── Job detail attempt history ─────────────────────────────────────


@pytest.mark.asyncio
async def test_job_detail_attempt_history(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Job detail renders attempt history with error_message from attempt 1."""
    worker_id = await _seed_worker(conn)
    [jid] = await _seed_jobs(conn, queue="default", count=1)
    now = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.job_attempts
            (job_id, attempt, started_at, finished_at, outcome,
             error_class, error_message, duration_ms, worker_id)
            VALUES ($1, 1, $2, $3, 'failed', 'ValueError',
                    'first-attempt-error', 500, $4)""",
        jid,
        now - timedelta(minutes=5),
        now - timedelta(minutes=4),
        worker_id,
    )
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.job_attempts
            (job_id, attempt, started_at, finished_at, outcome, duration_ms, worker_id)
            VALUES ($1, 2, $2, $3, 'succeeded', 300, $4)""",
        jid,
        now - timedelta(minutes=2),
        now - timedelta(minutes=1),
        worker_id,
    )

    resp = await _get(_make_app(pool), f"/admin/jobs/{jid}")

    assert resp.status_code == 200
    html = resp.text
    assert "first-attempt-error" in html
    assert html.count("<tr") >= 3  # header + 2 data rows


# ── Job detail renders event log ──────────────────────────────────


@pytest.mark.asyncio
async def test_job_detail_event_log(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Job detail renders event log with kind value."""
    [jid] = await _seed_jobs(conn, queue="default", count=1)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.job_events (job_id, kind, detail)
            VALUES ($1, 'enqueued', '{{"source": "test"}}'::jsonb)""",
        jid,
    )

    resp = await _get(_make_app(pool), f"/admin/jobs/{jid}")

    assert resp.status_code == 200
    assert "enqueued" in resp.text


# ── Schedules page returns 200 when cron_schedules missing ─────────


@pytest.mark.asyncio
async def test_schedules_page_no_cron_table(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Schedules page returns 200 with notice when cron_schedules is absent."""
    await conn.execute(f'DROP TABLE IF EXISTS "{_SCHEMA_LABEL}".cron_schedules CASCADE')

    resp = await _get(_make_app(pool), "/admin/schedules")

    assert resp.status_code == 200
    assert "cron scheduling not installed" in resp.text


# ── Schedules page returns 200 when overlap_policy missing ────────


@pytest.mark.asyncio
async def test_schedules_page_no_overlap_column(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """Schedules page returns 200 with notice on a pre-01.00.59 schema."""
    await conn.execute(f'ALTER TABLE "{_SCHEMA_LABEL}".cron_schedules DROP COLUMN overlap_policy')

    resp = await _get(_make_app(pool), "/admin/schedules")

    assert resp.status_code == 200
    assert "cron scheduling not installed" in resp.text


# ── Schedules page renders cron_schedules columns ─────────────────


@pytest.mark.asyncio
async def test_schedules_page_renders_columns(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Schedules page renders stored columns and an old writer's default overlap mode."""
    sid = new_uuid()
    next_fire = datetime.now(UTC) + timedelta(minutes=5)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.cron_schedules
            (id, actor, cron_expr, timezone, enabled, next_fire_at,
             consecutive_failures, last_fire_error, metadata)
            VALUES ($1, $2, $3, 'UTC', true, $4, 2, 'test error', $5::jsonb)""",
        sid,
        "my_cron_actor",
        "*/5 * * * *",
        next_fire,
        dumps_str({"name": "My Cron"}),
    )

    resp = await _get(_make_app(pool), "/admin/schedules")

    assert resp.status_code == 200
    html = resp.text
    assert "my_cron_actor" in html
    # This insert deliberately omits overlap_policy, as an old writer does
    # during a rolling deploy; the database default must read as Allow.
    assert ">Allow</span>" in html
    # consecutive_failures renders inside a <td class="..."> with inner span tag
    assert re.search(r"<td[^>]*>.*?2.*?</td>", html, re.DOTALL), (
        "consecutive_failures=2 not found in table cell"
    )
    assert "test error" in html


# ── Schedules page renders overlap mode ─────────────────────────────


@pytest.mark.asyncio
async def test_schedules_page_renders_overlap_mode(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """Schedules page shows each schedule's overlap mode as badge text.

    The badge is the only overlap surface on the page: the setting is a
    definition field changed through update_schedule and convergence, so
    no form may target it here.
    """
    await _seed_schedule(conn, actor="overlap_allow_actor")
    await _seed_schedule(conn, actor="overlap_skip_actor", overlap_policy="skip")

    resp = await _get(_make_app(pool), "/admin/schedules")

    assert resp.status_code == 200
    html = resp.text
    assert "Overlap" in html

    def _row(actor_name: str) -> str:
        matches = [row for row in html.split("<tr") if actor_name in row]
        assert len(matches) == 1, f"expected exactly one row for {actor_name}"
        return matches[0]

    # The badge is a <span>; the skip action's button never matches, so the
    # assertion pins the mode display per row, not the action column.
    allow_row = _row("overlap_allow_actor")
    skip_row = _row("overlap_skip_actor")
    assert ">Allow</span>" in allow_row and ">Skip</span>" not in allow_row
    assert ">Skip</span>" in skip_row and ">Allow</span>" not in skip_row

    form_actions = re.findall(r'<form[^>]*action="([^"]*)"', html)
    assert not any("overlap" in action for action in form_actions), (
        "the schedules page must expose no mutation form for overlap"
    )


# ── SSE endpoint returns text/event-stream ─────────────────────────


@pytest.mark.asyncio
async def test_sse_endpoint_returns_event_stream(
    pool: asyncpg.Pool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SSE endpoint returns text/event-stream with sentinel event.

    The infinite keep-alive generator is replaced with a finite one so the
    request completes instead of hanging (same approach as the unit test suite
    in tests/web_admin/test_sse.py).
    """
    import asyncio as _asyncio
    from collections.abc import AsyncIterator as AsyncIteratorStr
    from collections.abc import Awaitable, Callable

    import taskq.web.admin.sse as _sse_mod

    # Signature mirrors taskq.web.admin.sse._sse_generator exactly - a double
    # that outlives the real signature stops standing in for anything.
    async def _finite_generator(
        semaphore: _asyncio.Semaphore,
        resolve_pool: Callable[[], Any],
        schema: str | None,
        session_verifier: Callable[[], Awaitable[bool]] | None = None,
        topic: str = "",
        admin_ready: Callable[[], bool] | None = None,
    ) -> AsyncIteratorStr[str]:
        try:
            yield 'event: status\ndata: {"status":"awaiting_progress_backend"}\n\n'
        finally:
            semaphore.release()

    monkeypatch.setattr(_sse_mod, "_sse_generator", _finite_generator)

    resp = await _get(_make_app(pool), "/admin/sse/queues")

    assert resp.status_code == 200
    assert "text/event-stream" in resp.headers["content-type"]
    assert b"awaiting_progress_backend" in resp.content


# ── Workers page shows seeded worker ───────────────────────────────


@pytest.mark.asyncio
async def test_workers_page_shows_worker(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Workers page shows seeded worker hostname."""
    await _seed_worker(conn, hostname="integration-test-host")

    resp = await _get(_make_app(pool), "/admin/workers")

    assert resp.status_code == 200
    assert "integration-test-host" in resp.text


# ── Rate-limits page shows PG bucket ───────────────────────────────


@pytest.mark.asyncio
async def test_rate_limits_page_shows_bucket(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Rate-limits page shows inserted rate_limit_buckets row."""
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.rate_limit_buckets (bucket_name, kind, state)
            VALUES ('test-bucket', 'sliding_window', '{{}}'::jsonb)"""
    )

    resp = await _get(_make_app(pool), "/admin/rate-limits")

    assert resp.status_code == 200
    assert "test-bucket" in resp.text


# ── Reservations page shows slot summary ───────────────────────────


@pytest.mark.asyncio
async def test_reservations_page_shows_summary(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """Reservations page shows correct held/free counts."""
    import re

    job_ids = await _seed_jobs(conn, queue="default", count=2)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.reservation_slots (bucket_name, slot_index, job_id)
            VALUES ('res-bucket', 0, $1), ('res-bucket', 1, $2), ('res-bucket', 2, NULL)""",
        job_ids[0],
        job_ids[1],
    )

    resp = await _get(_make_app(pool), "/admin/reservations")

    assert resp.status_code == 200
    html = resp.text
    assert "res-bucket" in html
    # held_count=2 and free_count=1 render inside <td class="..."> with inner tags
    assert re.search(r"<td[^>]*>.*?2.*?</td>", html, re.DOTALL), "held_count=2 not found"
    assert re.search(r"<td[^>]*>.*?1.*?</td>", html, re.DOTALL), "free_count=1 not found"


# ── Relative time filter is measured by the database clock ─────────


@pytest.mark.asyncio
async def test_jobs_relative_time_filter_is_measured_by_the_server_clock(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """``?time_range=1h`` keeps rows the SERVER considers recent and drops the
    rest, with the ages set relative to ``clock_timestamp()`` and never to this
    process's clock - created_at is server-written, so an app-anchored window
    would shift by the app-to-database skew."""
    recent, stale = new_uuid(), new_uuid()
    for jid, age_secs in ((recent, 600.0), (stale, 18_000.0)):
        await conn.execute(
            f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
                id, actor, queue, payload, max_attempts, retry_kind,
                status, priority, scheduled_at, schedule_to_close, created_at
            ) VALUES ($1, $2, 'default', '{{}}'::jsonb, 3, 'transient',
                      'pending', 0, clock_timestamp(),
                      clock_timestamp() + interval '60 seconds',
                      clock_timestamp() - make_interval(secs => $3))""",  # Why: schema label is a module constant; values are $1/$2/$3-bound
            jid,
            f"actor_{jid.hex[:8]}",
            age_secs,
        )

    resp = await _get(_make_app(pool), "/admin/jobs?time_range=1h")

    assert resp.status_code == 200
    assert str(recent) in resp.text
    assert str(stale) not in resp.text


# ── Leader page returns 200 with no leader ─────────────────────────


@pytest.mark.asyncio
async def test_leader_page_no_leader(pool: asyncpg.Pool) -> None:
    """Leader page returns 200 showing 'no leader elected'."""
    resp = await _get(_make_app(pool), "/admin/leader")

    assert resp.status_code == 200
    assert "No leader elected" in resp.text or "no leader" in resp.text.lower()


# ── Leader watchdog badge is the database's freshness verdict ──────
#
# last_seen_at is written by the server, so only the server can measure its
# age without mixing the admin process's clock into the comparison.  These
# two tests move the heartbeat relative to the server clock and read the
# badge back off the rendered page; the admin process's own clock is never
# consulted, and nothing here depends on how the predicate is spelled.


async def _seed_leader(conn: asyncpg.Connection, worker_id: uuid.UUID, *, age_secs: int) -> None:
    """Elect *worker_id* leader with a heartbeat *age_secs* old by PG's clock."""
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.maintenance_leader
                (worker_id, elected_at, last_seen_at)
            VALUES ($1, clock_timestamp(), clock_timestamp() - make_interval(secs => $2))""",
        worker_id,
        float(age_secs),
    )


@pytest.mark.asyncio
async def test_leader_page_shows_healthy_for_a_server_fresh_heartbeat(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """A heartbeat the SERVER considers fresh renders the Healthy badge."""
    await _seed_leader(conn, await _seed_worker(conn, hostname="leader-host"), age_secs=0)

    resp = await _get(_make_app(pool), "/admin/leader")

    assert resp.status_code == 200
    assert "leader-host" in resp.text
    assert "Healthy" in resp.text
    assert "Unhealthy" not in resp.text


@pytest.mark.asyncio
async def test_leader_page_shows_unhealthy_for_a_server_stale_heartbeat(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """A heartbeat the SERVER considers stale renders the Unhealthy badge -
    the verdict flips on the server-measured age of last_seen_at alone."""
    await _seed_leader(conn, await _seed_worker(conn, hostname="leader-host"), age_secs=300)

    resp = await _get(_make_app(pool), "/admin/leader")

    assert resp.status_code == 200
    assert "leader-host" in resp.text
    assert "Unhealthy" in resp.text


# ── taskq ui serve starts and responds ─────────────────────────────


@pytest_asyncio.fixture
async def _migrated_schema_for_ui_serve(pg_dsn: str) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: pytest fixture consumed by test runner via parameter injection
    """Ensure the test schema exists (subprocess test needs a real schema)."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA_LABEL}" CASCADE')
        await apply_pending(conn, schema=_SCHEMA_LABEL)
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_taskq_ui_serve_starts(pg_dsn: str, _migrated_schema_for_ui_serve: None) -> None:
    """taskq ui serve starts and responds to GET /admin/queues.

    The port is chosen bind-and-release (TOCTOU window: another process can
    win it before the child binds), so a child that exits early with
    "address already in use" is retried on a fresh port, up to
    ``_UI_SERVE_MAX_BIND_ATTEMPTS`` attempts.
    """
    import asyncio
    import os
    import sys

    # TASKQ_ENVIRONMENT=dev: this subprocess doesn't run under pytest, so the
    # _dev_environment autouse fixture's monkeypatch (parent-process only)
    # doesn't reach it - without this, create_router's admin_ui_require_auth
    # and _ui_serve's health_require_token fail-closed checks (both suppressed
    # in a dev environment) would make the process exit immediately instead
    # of binding to the port, and this test would only ever see the generic
    # "did not respond within 20s" timeout.
    subprocess_env = {**os.environ, "TASKQ_ENVIRONMENT": "dev"}

    async def _stop(p: subprocess.Popen[bytes]) -> None:
        """SIGINT, escalate to SIGKILL on timeout. No-op if already exited."""
        if p.poll() is None:
            p.send_signal(signal.SIGINT)
            try:
                # Why: proc.wait blocks for the whole shutdown handshake - off-loop.
                await asyncio.to_thread(p.wait, timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
                # Why: same blocking wait after SIGKILL - off-loop.
                await asyncio.to_thread(p.wait)

    async def _poll_until_ready(proc: subprocess.Popen[bytes], port: int, deadline: float) -> bool:
        async with httpx.AsyncClient(timeout=2.0) as client:
            while time.time() < deadline:
                if proc.poll() is not None:
                    return False  # early exit - the caller classifies from stderr
                try:
                    resp = await client.get(f"http://127.0.0.1:{port}/admin/queues")
                    if resp.status_code == 200:
                        return True
                except Exception:  # noqa: S110  # Why: connection errors during server startup are expected; we retry silently
                    pass
                await asyncio.sleep(0.5)
        return False

    for attempt in range(1, _UI_SERVE_MAX_BIND_ATTEMPTS + 1):
        # Grab an ephemeral port; release before the subprocess binds to it.
        with socket.socket() as _s:
            _s.bind(("127.0.0.1", 0))
            port = _s.getsockname()[1]

        proc = subprocess.Popen(  # noqa: S603, ASYNC220  # Why: S603 - trusted args; ASYNC220 - Popen is intentional here, subprocess test requires a real separate process
            [
                sys.executable,
                "-m",
                "taskq.cli",
                "ui",
                "serve",
                f"--pg-dsn={pg_dsn}",
                f"--schema={_SCHEMA_LABEL}",
                "--host=127.0.0.1",
                f"--port={port}",
            ],
            env=subprocess_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            ready = await _poll_until_ready(proc, port, time.time() + 20)
            if ready:
                return  # server responded - test passed
            if proc.poll() is not None:
                # Child exited early, so its stderr is at EOF and read()
                # cannot block.
                stderr = proc.stderr.read().decode() if proc.stderr else ""
                if (
                    "address already in use" in stderr.lower()
                    and attempt < _UI_SERVE_MAX_BIND_ATTEMPTS
                ):
                    # Lost the bind race - close the dead child's pipes
                    # (stderr is drained above; stdout was never read),
                    # then retry on a fresh port with a fresh child.
                    if proc.stdout is not None:
                        proc.stdout.close()
                    if proc.stderr is not None:
                        proc.stderr.close()
                    continue
                raise AssertionError(
                    f"taskq ui serve exited during startup on port {port} "
                    f"(rc={proc.returncode}).\nstderr: {stderr[:500]}"
                )
            # Still running but not responding: terminate it first so stderr
            # reaches EOF, then attach the drained logs to the failure -
            # reading from a live child's stderr would block.
            await _stop(proc)
            # Why: stderr.read() blocks until EOF - off-loop.
            stderr = (await asyncio.to_thread(proc.stderr.read)).decode() if proc.stderr else ""
            raise AssertionError(
                f"Server did not respond on port {port} within 20s "
                f"(process was still running; terminated to collect logs).\n"
                f"stderr: {stderr[:500]}"
            )
        finally:
            await _stop(proc)


# ── Queue detail pagination ───────────────────────────────────────


@pytest.mark.asyncio
async def test_queue_detail_pagination(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Queue detail paginates 150 jobs - page 1 shows 100, page 2 shows 50."""
    import re
    from urllib.parse import unquote

    await _seed_jobs(conn, queue="bulk", count=150, status="pending")

    app = _make_app(pool)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp1 = await client.get("/admin/queues/bulk?status=pending")
        assert resp1.status_code == 200
        html1 = resp1.text

        # 100 data rows + 1 header row = ≥ 101 <tr> tags
        assert html1.count("<tr") >= 101, f"Expected >=101 <tr, got {html1.count('<tr')}"
        assert "cursor_at=" in html1 or "Next page" in html1

        cursor_match = re.search(r"cursor_at=([^&\"]+)&(?:amp;)?cursor_id=([^&\"]+)", html1)
        assert cursor_match, "Next-page cursor link not found"
        cursor_at = unquote(cursor_match.group(1))
        cursor_id = unquote(cursor_match.group(2).rstrip('"'))

        # Pass as params dict so httpx re-encodes properly (avoids '+' misparse)
        resp2 = await client.get(
            "/admin/queues/bulk",
            params={"status": "pending", "cursor_at": cursor_at, "cursor_id": cursor_id},
        )
        assert resp2.status_code == 200
        html2 = resp2.text

    # Page 2: 50 data rows + header ≥ 51 <tr>; strictly fewer than page 1's 101
    assert html2.count("<tr") >= 51
    assert html2.count("<tr") < html1.count("<tr")

    # Verify the two pages are disjoint: extract job UUIDs from each page.
    uuid_re = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    ids1 = set(uuid_re.findall(html1))
    ids2 = set(uuid_re.findall(html2))
    overlap = ids1 & ids2
    assert not overlap, f"Pages share {len(overlap)} job IDs - pagination is not disjoint"


async def _new_york_session(conn: asyncpg.Connection) -> None:
    """Pool init callback: put every pooled connection in a non-UTC zone."""
    await conn.execute("SET TIME ZONE 'America/New_York'")


# The cursor the page renders is always UTC-aware (asyncpg decodes
# timestamptz to UTC), but a caller can also hand-craft a cursor: a
# bookmarked or shared URL carries whatever spelling produced it. Those are
# the spellings the keyset bind must survive - naive (no offset) and an
# explicit non-UTC offset - here against a session zone that is not UTC.
_QUEUE_WALK_QUEUE = "nywalk"
_QUEUE_WALK_COUNT = 150
_QUEUE_WALK_BASE = datetime(2026, 9, 20, 12, 0, tzinfo=UTC)
_QUEUE_WALK_PAGE_SIZE = 100


def _next_page_href(html: str) -> str | None:
    """The rendered Next-page anchor's href, or None when the walk is done.

    Prev and Next anchors both carry cursor_at; only the Prev anchor spells
    cursor_dir=prev, so the Next href is the cursor link without it.
    """
    import html as html_lib
    import re

    hrefs = re.findall(r'href="([^"]*cursor_at=[^"]*)"', html)
    next_hrefs = [html_lib.unescape(h) for h in hrefs if "cursor_dir=prev" not in h]
    return next_hrefs[0] if next_hrefs else None


async def _walk_queue_pages(
    app: FastAPI, *, first_path: str, first_params: Mapping[str, str]
) -> list[set[str]]:
    """Follow the rendered Next-page links from the first page, collecting
    each page's job-id set.

    Cursor params are re-driven through a params dict (never the raw href)
    so httpx re-encodes '+' correctly, the same idiom the two-page walk
    above uses.
    """
    import re
    from urllib.parse import parse_qs, urlsplit

    uuid_re = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
    pages: list[set[str]] = []
    path, params = first_path, first_params
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        while path is not None:
            assert len(pages) < 10, "queue pagination did not terminate within 10 pages"
            resp = await client.get(path, params=params)
            assert resp.status_code == 200, f"{path} returned {resp.status_code}"
            pages.append(set(uuid_re.findall(resp.text)))
            href = _next_page_href(resp.text)
            path = None
            params = {}
            if href is not None:
                path = str(urlsplit(href).path)
                params = {k: v[0] for k, v in parse_qs(urlsplit(href).query).items()}
    return pages


@pytest.mark.asyncio
async def test_queue_detail_keyset_walk_survives_non_utc_zones(
    pg_dsn: str, conn: asyncpg.Connection
) -> None:
    """The queue detail walk covers every row exactly once when neither the
    session nor the serving process runs in UTC.

    Two zones bite a keyset cursor bind against the TIMESTAMPTZ column:
    the pooled connections' session zone (SET TIME ZONE) and the serving
    process's local zone, which asyncpg uses for a naive datetime bind.
    A cursor parsed without an explicit UTC read keys the wrong seam on
    any non-UTC host - page 2 silently skips or re-serves rows. The walk
    here runs with BOTH zones on America/New_York and asserts the pages
    partition the seeded rows; hand-crafted cursors exercise naive and
    explicit-offset spellings directly.
    """
    if not hasattr(time, "tzset"):
        pytest.skip("process-zone control (time.tzset) requires POSIX")
    # A raw MonkeyPatch owns the env write and undoes it on every exit; the
    # process zone itself is restored beside the undo because tzset() has no
    # teardown hook of its own.
    zone = pytest.MonkeyPatch()
    zone.setenv("TZ", "America/New_York")
    time.tzset()
    ny_pool: asyncpg.Pool | None = None
    try:
        assert datetime.now(UTC).astimezone().utcoffset() != timedelta(0), (
            "the process zone must actually be non-UTC for this pin to bite"
        )
        ny_pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2, init=_new_york_session)
        async with ny_pool.acquire() as session_connection:
            assert await session_connection.fetchval("SHOW TIME ZONE") == "America/New_York"

        ids = await _seed_jobs(
            conn,
            queue=_QUEUE_WALK_QUEUE,
            count=_QUEUE_WALK_COUNT,
            scheduled_at_base=_QUEUE_WALK_BASE,
        )
        seeded = {str(jid) for jid in ids}
        app = _make_app(ny_pool)

        # The rendered-cursor walk: two pages, disjoint, covering all rows.
        pages = await _walk_queue_pages(
            app,
            first_path=f"/admin/queues/{_QUEUE_WALK_QUEUE}",
            first_params={"status": "pending"},
        )
        assert len(pages) == 2, f"150 rows over a 100-row page must walk 2 pages, got {len(pages)}"
        seen = pages[0] & seeded
        assert len(pages[0] & seeded) == _QUEUE_WALK_PAGE_SIZE, (
            "page 1 must show exactly the page size"
        )
        for page in pages[1:]:
            overlap = seen & (page & seeded)
            assert not overlap, f"pages share {len(overlap)} rows - pagination is not disjoint"
            seen |= page & seeded
        assert seen == seeded, (
            f"the walk missed {len(seeded - seen)} rows - keyset pagination skipped rows"
        )

        # Hand-crafted cursors for one instant, each spelling it a different
        # way; every spelling must serve the same seam (rows after it).
        seam_instant = _QUEUE_WALK_BASE + timedelta(minutes=_QUEUE_WALK_PAGE_SIZE - 1)
        seam_id = str(ids[_QUEUE_WALK_PAGE_SIZE - 1])
        expected_after_seam = {str(jid) for jid in ids[_QUEUE_WALK_PAGE_SIZE:]}
        spellings = {
            "naive": seam_instant.replace(tzinfo=None).isoformat(),
            "utc": seam_instant.astimezone(UTC).isoformat(),
            "non-utc-offset": seam_instant.astimezone(
                timezone(timedelta(hours=5, minutes=30))
            ).isoformat(),
        }
        for spelling, cursor_at in spellings.items():
            pages = await _walk_queue_pages(
                app,
                first_path=f"/admin/queues/{_QUEUE_WALK_QUEUE}",
                first_params={
                    "status": "pending",
                    "cursor_at": cursor_at,
                    "cursor_id": seam_id,
                },
            )
            got = pages[0] & seeded
            assert got == expected_after_seam, (
                f"the {spelling} cursor spelled seam served {len(got)} rows, "
                f"expected {len(expected_after_seam)}"
            )

        # A naive backward cursor returns the complete first page, whose
        # rendered Next link then walks forward over the same UTC seam.
        second_page_id = ids[_QUEUE_WALK_PAGE_SIZE]
        second_page_at = _QUEUE_WALK_BASE + timedelta(minutes=_QUEUE_WALK_PAGE_SIZE)
        round_trip = await _walk_queue_pages(
            app,
            first_path=f"/admin/queues/{_QUEUE_WALK_QUEUE}",
            first_params={
                "status": "pending",
                "cursor_at": second_page_at.replace(tzinfo=None).isoformat(),
                "cursor_id": str(second_page_id),
                "cursor_dir": "prev",
            },
        )
        assert len(round_trip) == 2
        assert round_trip[0] & seeded == {str(jid) for jid in ids[:_QUEUE_WALK_PAGE_SIZE]}
        assert round_trip[1] & seeded == expected_after_seam
    finally:
        try:
            if ny_pool is not None:
                await ny_pool.close()
        finally:
            # Restore the process zone even if pool teardown fails: TZ is
            # process-wide state shared by every later test in this worker.
            zone.undo()
            time.tzset()


# ── Polling badge with no Redis ───────────────────────────────────


@pytest.mark.asyncio
async def test_polling_badge_no_redis(pool: asyncpg.Pool) -> None:
    """Polling badge and meta-refresh tag present when redis_client=None."""
    resp = await _get(_make_app(pool, redis_client=None), "/admin/queues")

    assert resp.status_code == 200
    html = resp.text
    assert "polling mode" in html
    assert '<meta http-equiv="refresh" content="2">' in html


# ── Real-time badge with Redis ────────────────────────────────────
#
# The badge's server-side probe (``get_realtime_mode``'s 0.5 s
# ``wait_for(ping())``) races the shared, co-tenanted broker: under
# ``-n 2`` leg load a ping that loses the race renders
# "polling-degraded" and the "real-time mode" assertion reds. The mode
# logic is therefore tested through its two deterministic seams - the
# 5 s health cache and the client's own ``ping`` - never through the
# shared broker's latency. Each app owns its cache, so a test seeds the
# cache of the app it builds and leaves every other app in the run alone.


class _RedisPingStub:
    """Redis-client double whose ping outcome (and call count) the test owns.

    ``get_realtime_mode`` only does ``is not None`` on the client and
    awaits ``ping()`` under a 0.5 s ``wait_for``, so the double needs
    exactly one method; the stub answers (or fails) instantly - no
    broker, no network, no race.
    """

    def __init__(self, *, fail: bool = False) -> None:
        self.ping_calls = 0
        self._fail = fail

    async def ping(self) -> bool:
        self.ping_calls += 1
        if self._fail:
            raise ConnectionError("stub: redis unreachable")
        return True


@pytest.mark.asyncio
@pytest.mark.redis
async def test_realtime_badge_with_redis(pool: asyncpg.Pool, redis_url: str) -> None:
    """Real-time badge present and no meta-refresh when redis_client is set.

    The app's health cache is pre-warmed with ``ok=True`` and a far-future
    ``expires_at``, so the route skips the live ping entirely and the
    badge renders from the cache deterministically - the shared
    broker's latency cannot reach the assertion. The real client
    construction is kept: the route's premise is a redis_client that is
    not None.
    """
    import redis.asyncio as aioredis

    redis_client = aioredis.from_url(redis_url, socket_timeout=None)
    app = _make_app(pool, redis_client=redis_client)
    app.state.taskq_redis_health_cache.ok = True
    app.state.taskq_redis_health_cache.expires_at = float("inf")
    try:
        resp = await _get(app, "/admin/queues")
    finally:
        await redis_client.aclose()

    assert resp.status_code == 200
    html = resp.text
    assert "real-time mode" in html
    assert '<meta http-equiv="refresh"' not in html


@pytest.mark.asyncio
async def test_realtime_badge_degrades_when_ping_raises(
    pool: asyncpg.Pool,
) -> None:
    """A client whose ping RAISES renders 'polling mode (Redis unavailable)'
    with the meta-refresh fallback present - instantly, deterministically.

    The stub's ping fails without touching a broker, so the probe cannot
    lose the 0.5 s race against leg load: this pins the probe's
    except-arm directly. The app's cache starts expired (its dataclass
    default) so the live probe - and only the except-arm - runs.
    """
    stub = _RedisPingStub(fail=True)

    resp = await _get(_make_app(pool, redis_client=stub), "/admin/queues")

    assert resp.status_code == 200
    html = resp.text
    assert "polling mode (Redis unavailable)" in html
    assert '<meta http-equiv="refresh" content="2">' in html
    assert stub.ping_calls == 1, "the expired cache must probe exactly once"


@pytest.mark.asyncio
async def test_realtime_badge_repings_once_after_cache_expiry(
    pool: asyncpg.Pool,
) -> None:
    """A cached-ok badge whose expires_at has passed re-pings on the next
    request - exactly once - then serves the second request from the
    re-warmed cache without another ping.
    """
    stub = _RedisPingStub()
    app = _make_app(pool, redis_client=stub)
    # Cached-ok but expired: the stale ok=True must not short-circuit -
    # expiry forces the probe to run again.
    app.state.taskq_redis_health_cache.ok = True
    app.state.taskq_redis_health_cache.expires_at = 0.0

    first = await _get(app, "/admin/queues")
    assert first.status_code == 200
    assert "real-time mode" in first.text
    assert stub.ping_calls == 1, "an expired cache must re-ping exactly once"

    second = await _get(app, "/admin/queues")
    assert second.status_code == 200
    assert "real-time mode" in second.text
    assert stub.ping_calls == 1, "the probe's own cache write must serve the next request"


# ── Valid auth_dependency returns 200 ─────────────────────────────


@pytest.mark.asyncio
async def test_auth_dependency_accept_path(pool: asyncpg.Pool) -> None:
    """auth_dependency that does not raise returns HTTP 200."""

    def _accept() -> None:
        pass

    resp = await _get(_make_app(pool, auth_dependency=_accept), "/admin/queues")
    assert resp.status_code == 200


# ── POST to queue route returns 405 ────────────────────────────────


@pytest.mark.asyncio
async def test_post_queues_returns_405(pool: asyncpg.Pool) -> None:
    """POST to /admin/queues returns HTTP 405 Method Not Allowed."""
    resp = await _post(_make_app(pool), "/admin/queues")
    assert resp.status_code == 405


# ── POST to job detail returns 405 ─────────────────────────────────


@pytest.mark.asyncio
async def test_post_job_detail_returns_405(pool: asyncpg.Pool) -> None:
    """POST to /admin/jobs/{id} returns HTTP 405 Method Not Allowed."""
    resp = await _post(_make_app(pool), f"/admin/jobs/{new_uuid()}")
    assert resp.status_code == 405


# ── Autoescape prevents XSS ────────────────────────────────────────


@pytest.mark.asyncio
async def test_autoescape_prevents_xss(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Jinja2 autoescape is globally enabled and escapes HTML in rendered output.

    Two-layer check:
    1. The Environment object has autoescape=True (structural guarantee).
    2. A payload containing <script> is escaped to &lt;script&gt; in the HTTP response
       (behavioral guarantee - output to the browser is safe).
    """
    # Structural: autoescape must be unconditionally enabled on the env.
    bundle = create_router(pool, schema=_SCHEMA_LABEL)
    env = bundle.templates
    assert env.autoescape, "Jinja2 autoescape must be True to prevent XSS"

    # Behavioral: rendered HTML must not contain the raw tag.
    [jid] = await _seed_jobs(
        conn,
        queue="default",
        count=1,
        payload='{"xss": "<script>alert(1)</script>"}',
    )

    resp = await _get(_make_app(pool), f"/admin/jobs/{jid}")

    assert resp.status_code == 200
    html = resp.text
    assert "&lt;script&gt;" in html
    assert "<script>alert(1)</script>" not in html


# ── Queue overview performance smoke test ──────────────────────────


@pytest.mark.asyncio
async def test_queue_overview_performance(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Queue overview page loads in < 500ms with 100 pending jobs."""
    import warnings

    await _seed_jobs(conn, queue="perf", count=100, status="pending")

    app = _make_app(pool)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/admin/queues")  # warm-up; cold-start excluded per spec

        start = time.perf_counter()
        resp = await client.get("/admin/queues")
        elapsed_ms = (time.perf_counter() - start) * 1000

    assert resp.status_code == 200
    if elapsed_ms >= 500:
        warnings.warn(
            f"queue overview took {elapsed_ms:.0f}ms (>= 500ms threshold)",
            stacklevel=2,
        )


# ── Cancel helpers ─────────────────────────────────────────────────────────


async def _post_cancel(
    app: FastAPI,
    job_id: uuid.UUID,
    *,
    follow_redirects: bool = True,
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=follow_redirects,
    ) as client:
        get_resp = await client.get(f"/admin/jobs/{job_id}")
        csrf_token = get_resp.cookies.get("taskq_csrf_token", "")
        return await client.post(
            f"/admin/jobs/{job_id}/cancel",
            data={"csrf_token": csrf_token},
        )


async def _seed_scheduled_job(
    conn: asyncpg.Connection,
    *,
    queue: str,
    delay: timedelta = timedelta(hours=1),
) -> uuid.UUID:
    """Seed a deferred job with scheduled_at in the future (status='scheduled')."""
    jid = new_job_id()
    sa = datetime.now(UTC) + delay
    stc = sa + timedelta(hours=1)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, schedule_to_close
        ) VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, 0, $8, $9)""",
        jid,
        "test_actor",
        queue,
        '{"key": "value"}',
        3,
        "transient",
        "scheduled",
        sa,
        stc,
    )
    return jid


# ── Cancel pending job via admin ──────────────────────────────────


@pytest.mark.asyncio
async def test_cancel_pending_job(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """POST /admin/jobs/{id}/cancel transitions a pending job to cancelled."""
    [jid] = await _seed_jobs(conn, queue="default", count=1, status="pending")

    app = _make_app(pool)
    resp = await _post_cancel(app, jid)

    assert resp.status_code == 200  # followed redirect to job detail
    assert "cancelled" in resp.text

    row = await conn.fetchrow(f'SELECT status FROM "{_SCHEMA_LABEL}".jobs WHERE id = $1', jid)
    assert row is not None
    assert row["status"] == "cancelled"


# ── Cancel deferred (scheduled) job via admin ─────────────────────


@pytest.mark.asyncio
async def test_cancel_scheduled_job(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """POST /admin/jobs/{id}/cancel transitions a deferred job to cancelled."""
    jid = await _seed_scheduled_job(conn, queue="default")

    app = _make_app(pool)
    resp = await _post_cancel(app, jid)

    assert resp.status_code == 200
    assert "cancelled" in resp.text

    row = await conn.fetchrow(
        f'SELECT status, finished_at FROM "{_SCHEMA_LABEL}".jobs WHERE id = $1', jid
    )
    assert row is not None
    assert row["status"] == "cancelled"
    assert row["finished_at"] is not None


# ── Cancel running job sets cancel_phase=1 ────────────────────────


@pytest.mark.asyncio
async def test_cancel_running_job_sets_phase(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """POST /admin/jobs/{id}/cancel on a running job sets cancel_phase=1."""
    worker_id = await _seed_worker(conn)
    jid = await _seed_running_job(conn, queue="default", worker_id=worker_id)

    app = _make_app(pool)
    resp = await _post_cancel(app, jid)

    assert resp.status_code == 200

    row = await conn.fetchrow(
        f'SELECT status, cancel_phase, cancel_requested_at FROM "{_SCHEMA_LABEL}".jobs WHERE id = $1',
        jid,
    )
    assert row is not None
    assert row["status"] == "running"  # still running; worker must observe the phase
    assert row["cancel_phase"] == 1
    assert row["cancel_requested_at"] is not None


# ── Cancel already-terminal job returns 409 ────────────────────────


@pytest.mark.asyncio
async def test_cancel_terminal_job_returns_409(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/jobs/{id}/cancel on a terminal job returns HTTP 409."""
    [jid] = await _seed_jobs(conn, queue="default", count=1, status="succeeded")

    app = _make_app(pool)
    resp = await _post_cancel(app, jid, follow_redirects=False)

    assert resp.status_code == 409


# ── Cancel button shown/hidden based on job status ─────────────────


@pytest.mark.asyncio
async def test_cancel_button_visibility(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Cancel button appears for non-terminal jobs and is absent for terminal ones."""
    [pending_jid] = await _seed_jobs(conn, queue="default", count=1, status="pending")
    [done_jid] = await _seed_jobs(conn, queue="default", count=1, status="succeeded")

    app = _make_app(pool)

    pending_resp = await _get(app, f"/admin/jobs/{pending_jid}")
    assert pending_resp.status_code == 200
    assert "Cancel Job" in pending_resp.text

    done_resp = await _get(app, f"/admin/jobs/{done_jid}")
    assert done_resp.status_code == 200
    assert "Cancel Job" not in done_resp.text


# ── Retry a succeeded/abandoned job through the real admin HTTP route ──
#
# tests/test_retry_job_source_states_parity.py already pins the backend
# contract (Backend.retry_job accepts succeeded/abandoned) against both
# PostgresBackend and InMemoryBackend directly. No other test in this suite
# drives a POST to /admin/jobs/{id}/retry against real Postgres
# for any source state - not even the already-supported 'failed' case -
# so the admin route's own precheck (job.status not in _TERMINAL_STATUSES)
# and its delegation to backend.retry_job were only ever exercised through
# a StubBackend in tests/web_admin/test_backend_delegation.py, which never
# asserts on a real row afterward. This closes that gap for the two
# source states the route supports.


async def _post_retry(
    app: FastAPI,
    job_id: uuid.UUID,
    *,
    follow_redirects: bool = True,
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=follow_redirects,
    ) as client:
        get_resp = await client.get(f"/admin/jobs/{job_id}")
        csrf_token = get_resp.cookies.get("taskq_csrf_token", "")
        return await client.post(
            f"/admin/jobs/{job_id}/retry",
            data={"csrf_token": csrf_token},
        )


@pytest.mark.asyncio
async def test_retry_succeeded_job_via_admin_http(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/jobs/{id}/retry re-pends a succeeded job and clears its result.

    Exercises the real route (job_retry in web/admin/ops.py), the real
    _TERMINAL_STATUSES-derived precheck, and the real retry_job SQL
    statement against Postgres -- not a stub. A caller reading the handle
    after a re-run must not see the previous run's stale result.
    """
    jid = new_job_id()
    sa = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, attempt, scheduled_at, schedule_to_close,
            finished_at, result
        ) VALUES (
            $1, $2, $3, $4::jsonb, 3, 'transient',
            'succeeded', 0, 1, $5::timestamptz, $5::timestamptz + interval '60 seconds',
            $5::timestamptz, $6::jsonb
        )""",
        jid,
        "test_actor",
        "default",
        '{"key": "value"}',
        sa,
        '{"ok": true}',
    )

    app = _make_app(pool)
    resp = await _post_retry(app, jid)

    assert resp.status_code == 200  # followed redirect to job detail

    row = await conn.fetchrow(
        f'SELECT status, result, finished_at FROM "{_SCHEMA_LABEL}".jobs WHERE id = $1', jid
    )
    assert row is not None
    assert row["status"] in ("pending", "scheduled"), (
        f"admin retry of a succeeded job must re-pend it, got {row['status']!r}"
    )
    assert row["finished_at"] is None
    assert row["result"] is None, (
        "the previous run's stored result must not survive an admin-triggered retry"
    )


@pytest.mark.asyncio
async def test_retry_abandoned_job_via_admin_http(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/jobs/{id}/retry re-pends an abandoned job.

    'abandoned' is the state called out as most likely to need
    a manual re-run (a deploy interrupted the job, it did not fail), and
    it is the state that most needs the real HTTP route proven, not just
    the backend method.
    """
    jid = new_job_id()
    sa = datetime.now(UTC)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, attempt, scheduled_at, schedule_to_close,
            finished_at
        ) VALUES (
            $1, $2, $3, $4::jsonb, 3, 'transient',
            'abandoned', 0, 1, $5::timestamptz, $5::timestamptz + interval '60 seconds',
            $5::timestamptz
        )""",
        jid,
        "test_actor",
        "default",
        '{"key": "value"}',
        sa,
    )

    app = _make_app(pool)
    resp = await _post_retry(app, jid)

    assert resp.status_code == 200

    row = await conn.fetchrow(
        f'SELECT status, finished_at FROM "{_SCHEMA_LABEL}".jobs WHERE id = $1', jid
    )
    assert row is not None
    assert row["status"] in ("pending", "scheduled"), (
        f"admin retry of an abandoned job must re-pend it, got {row['status']!r}"
    )
    assert row["finished_at"] is None


@pytest.mark.asyncio
async def test_retry_running_job_via_admin_http_returns_409(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/jobs/{id}/retry on a live attempt returns 409 and leaves it alone.

    The complement to the two widenings above: retry_job's one real
    exclusion (a job a worker is executing right now) must still be
    enforced by the admin route against real Postgres, not just the
    backend method the StubBackend tests exercise.
    """
    worker_id = await _seed_worker(conn)
    jid = await _seed_running_job(conn, queue="default", worker_id=worker_id)

    app = _make_app(pool)
    resp = await _post_retry(app, jid, follow_redirects=False)

    assert resp.status_code == 409

    row = await conn.fetchrow(f'SELECT status FROM "{_SCHEMA_LABEL}".jobs WHERE id = $1', jid)
    assert row is not None
    assert row["status"] == "running"


# ── Admin UI archive fallback ──────────────────────────────────────


@pytest.mark.asyncio
async def test_admin_archive_fallback(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """GET /admin/jobs/{id} falls back to jobs_archive and renders Archived badge."""
    jid = new_job_id()
    now = datetime.now(UTC)
    archived_at_val = now - timedelta(hours=1)
    expire_at_val = now + timedelta(days=365)

    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.jobs_archive (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at, schedule_to_close,
            archived_at, expire_at
        ) VALUES (
            $1, $2, $3, $4::jsonb, $5, $6,
            'succeeded', 0, $7, $8,
            $9, $10
        )""",
        jid,
        "archived_actor",
        "default",
        '{"key": "value"}',
        3,
        "transient",
        now,
        now + timedelta(seconds=60),
        archived_at_val,
        expire_at_val,
    )

    worker_id = await _seed_worker(conn)
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.job_attempts_archive
            (job_id, attempt, started_at, finished_at, outcome, duration_ms, worker_id)
            VALUES ($1, 1, $2, $3, 'succeeded', 100, $4)""",
        jid,
        now - timedelta(minutes=5),
        now - timedelta(minutes=4),
        worker_id,
    )

    resp = await _get(_make_app(pool), f"/admin/jobs/{jid}")

    assert resp.status_code == 200
    html = resp.text
    assert "Archived" in html
    assert archived_at_val.isoformat() in html
    assert "archived_actor" in html


# ── Admin UI 404 for unknown job ────────────────────────────────────


@pytest.mark.asyncio
async def test_admin_unknown_job_404(pool: asyncpg.Pool) -> None:
    """GET /admin/jobs/{unknown_uuid} returns 404 when absent from both tables."""
    unknown_id = new_uuid()
    resp = await _get(_make_app(pool), f"/admin/jobs/{unknown_id}")
    assert resp.status_code == 404


# ── Schedule action helpers ─────────────────────────────────────────────────


async def _seed_schedule(
    conn: asyncpg.Connection,
    *,
    actor: str = "schedule_actor",
    cron_expr: str = "*/5 * * * *",
    enabled: bool = True,
    consecutive_failures: int = 0,
    last_fire_error: str | None = None,
    static_payload: dict[str, object] | None = None,
    overlap_policy: str = "allow",
) -> uuid.UUID:
    sid = new_uuid()
    next_fire = datetime.now(UTC) + timedelta(minutes=5)
    metadata: dict[str, object] = {}
    if static_payload is not None:
        metadata["static_payload"] = static_payload
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.cron_schedules
            (id, actor, cron_expr, timezone, enabled, next_fire_at,
             consecutive_failures, last_fire_error, metadata, overlap_policy)
            VALUES ($1, $2, $3, 'UTC', $4, $5, $6, $7, $8::jsonb, $9)""",
        sid,
        actor,
        cron_expr,
        enabled,
        next_fire,
        consecutive_failures,
        last_fire_error,
        dumps_str(metadata),
        overlap_policy,
    )
    return sid


async def _seed_actor_config(
    conn: asyncpg.Connection,
    *,
    actor: str = "schedule_actor",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: str = "transient",
    max_pending: int | None = None,
    retry_base: timedelta | None = None,
    retry_cap: timedelta | None = None,
    retry_backoff: str | None = None,
    retry_jitter: float | None = None,
    result_ttl: timedelta | None = None,
) -> None:
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.actor_config
            (actor, queue, max_attempts, retry_kind, max_pending, retry_base,
             retry_cap, retry_backoff, retry_jitter, result_ttl)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (actor) DO NOTHING""",
        actor,
        queue,
        max_attempts,
        retry_kind,
        max_pending,
        retry_base,
        retry_cap,
        retry_backoff,
        retry_jitter,
        # ``actor_config.result_ttl`` is a column of seconds.
        result_ttl.total_seconds() if result_ttl is not None else None,
    )


def _metadata_dict(value: object) -> dict[str, object]:
    """A job row's jsonb metadata as a dict (asyncpg hands jsonb back as text)."""
    return value if isinstance(value, dict) else loads(str(value))


async def _post_schedule_action(
    app: FastAPI,
    schedule_id: uuid.UUID,
    action: str,
    *,
    follow_redirects: bool = False,
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=follow_redirects,
    ) as client:
        get_resp = await client.get("/admin/schedules")
        csrf_token = get_resp.cookies.get("taskq_csrf_token", "")
        return await client.post(
            f"/admin/schedules/{schedule_id}/{action}",
            data={"csrf_token": csrf_token},
        )


# ── Enable schedule resets failures ────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_enable_resets_failures(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/schedules/{id}/enable resets consecutive_failures and last_fire_error."""
    sid = await _seed_schedule(
        conn,
        enabled=False,
        consecutive_failures=3,
        last_fire_error="something broke",
    )

    app = _make_app(pool)
    resp = await _post_schedule_action(app, sid, "enable", follow_redirects=True)

    assert resp.status_code == 200
    row = await conn.fetchrow(
        f'SELECT enabled, consecutive_failures, last_fire_error FROM "{_SCHEMA_LABEL}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row is not None
    assert row["enabled"] is True
    assert row["consecutive_failures"] == 0
    assert row["last_fire_error"] is None


# ── Disable schedule sets enabled=false ──────────────────────────────


@pytest.mark.asyncio
async def test_schedule_disable_sets_enabled_false(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/schedules/{id}/disable sets enabled=false."""
    sid = await _seed_schedule(conn, enabled=True)

    app = _make_app(pool)
    resp = await _post_schedule_action(app, sid, "disable", follow_redirects=True)

    assert resp.status_code == 200
    row = await conn.fetchrow(
        f'SELECT enabled FROM "{_SCHEMA_LABEL}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row is not None
    assert row["enabled"] is False


# ── Skip next advances next_fire_at ──────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_skip_advances_next_fire_at(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/schedules/{id}/skip advances next_fire_at by one period; job count unchanged."""
    from croniter import croniter

    sid = await _seed_schedule(conn, cron_expr="0 * * * *")

    row_before = await conn.fetchrow(
        f'SELECT next_fire_at FROM "{_SCHEMA_LABEL}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row_before is not None
    next_before: datetime = row_before["next_fire_at"]

    app = _make_app(pool)
    resp = await _post_schedule_action(app, sid, "skip", follow_redirects=True)

    assert resp.status_code == 200
    row_after = await conn.fetchrow(
        f'SELECT next_fire_at FROM "{_SCHEMA_LABEL}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row_after is not None
    next_after: datetime = row_after["next_fire_at"]
    assert next_after > next_before

    expected = croniter("0 * * * *", next_before).get_next(datetime)
    assert next_after == expected

    job_count = await conn.fetchval(f'SELECT count(*) FROM "{_SCHEMA_LABEL}".jobs')
    assert job_count == 0


# ── Run now enqueues job ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_run_now_enqueues_job(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """POST /admin/schedules/{id}/run enqueues a job with correct actor and payload; next_fire_at and consecutive_failures unchanged."""
    sid = await _seed_schedule(
        conn,
        static_payload={"key": "val"},
        consecutive_failures=2,
    )
    await _seed_actor_config(conn)

    row_before = await conn.fetchrow(
        f'SELECT next_fire_at, consecutive_failures FROM "{_SCHEMA_LABEL}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row_before is not None
    next_before: datetime = row_before["next_fire_at"]
    cf_before: int = row_before["consecutive_failures"]

    app = _make_app(pool)
    resp = await _post_schedule_action(app, sid, "run", follow_redirects=True)

    assert resp.status_code == 200

    job = await conn.fetchrow(
        f"SELECT actor, payload, status, scheduled_at, clock_timestamp() AS server_now "
        f'FROM "{_SCHEMA_LABEL}".jobs ORDER BY created_at DESC LIMIT 1',
    )
    assert job is not None
    assert job["actor"] == "schedule_actor"
    payload = job["payload"]
    if isinstance(payload, dict):
        assert payload.get("key") == "val"
    else:
        from taskq._json import loads

        parsed = loads(str(payload))
        assert parsed.get("key") == "val"

    # "Run now" is immediate: the row lands pending with a server-stamped
    # scheduled_at (scheduled_at=None at enqueue → the backend's clock
    # stamps and decides), never an app-clock stamp.
    assert job["status"] == "pending", (
        f"run-now job must be dispatchable immediately, got status={job['status']!r}"
    )
    # Single-statement clock+value read (the suite's timing-test idiom): the
    # stamp's age must be non-negative (never in the server's future) and
    # bounded (stamped during this request). The bound absorbs parallel-run
    # latency through the shared PG container - a sub-second bound assumed
    # an unloaded request path, which is not the contract under test - while
    # still failing stale or future stamps (the wrong-domain regressions
    # this assertion exists for, which drift by whole seconds to minutes).
    age = (job["server_now"] - job["scheduled_at"]).total_seconds()
    assert 0.0 <= age < 60.0, f"run-now scheduled_at age {age:.2f}s off the server clock"

    row_after = await conn.fetchrow(
        f'SELECT next_fire_at, consecutive_failures FROM "{_SCHEMA_LABEL}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row_after is not None
    assert row_after["next_fire_at"] == next_before
    assert row_after["consecutive_failures"] == cf_before


# ── Run now preserves the actor's fire defaults ──────────────────────


async def _enqueued_fire_row(conn: asyncpg.Connection, actor_name: str) -> asyncpg.Record:
    """The job row a run-now fire enqueued for *actor_name*."""
    row = await conn.fetchrow(
        f"SELECT status, queue, priority, max_attempts, retry_kind, retry_base_seconds, "
        f"retry_cap_seconds, retry_backoff, retry_jitter, start_to_close, "
        f"schedule_to_close, result_expires_at, scheduled_at, metadata "
        f'FROM "{_SCHEMA_LABEL}".jobs WHERE actor = $1',
        actor_name,
    )
    assert row is not None, f"run-now enqueued no job for {actor_name!r}"
    return row


@pytest.mark.asyncio
async def test_run_now_preserves_actor_fire_defaults_when_policy_wired(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """A run-now fire on a router wired with the actor registry's fire
    policies lands the actor's complete declared contract: priority, the
    per-attempt timeout, the indefinite retry budget's schedule-to-close
    interval and the singleton stamp, on top of every stored override
    (attempts, retry curve, ``result_ttl``) and the schedule provenance.
    """

    @actor(
        name="schedule_actor",
        singleton=True,
        max_pending=5,
        priority=7,
        start_to_close=timedelta(minutes=3),
        retry=RetryPolicy(kind="indefinite", time_budget=timedelta(hours=2)),
    )
    async def schedule_actor(payload: EmptyPayload) -> None:
        pass

    result_ttl = timedelta(seconds=900)
    await _seed_actor_config(
        conn,
        max_attempts=5,
        retry_kind="indefinite",
        retry_base=timedelta(seconds=600),
        retry_cap=timedelta(seconds=7200),
        retry_backoff="fixed",
        retry_jitter=0.0,
        result_ttl=result_ttl,
    )
    sid = await _seed_schedule(conn, static_payload={"key": "val"})

    app = _make_app(
        pool,
        actor_fire_policies={"schedule_actor": project_actor_fire_policy(schedule_actor)},
    )
    resp = await _post_schedule_action(app, sid, "run", follow_redirects=False)
    assert resp.status_code == 303

    job = await _enqueued_fire_row(conn, "schedule_actor")
    assert job["status"] == "pending"
    assert job["priority"] == 7
    assert job["max_attempts"] == 5
    assert job["retry_kind"] == "indefinite"
    assert job["retry_base_seconds"] == 600.0
    assert job["retry_cap_seconds"] == 7200.0
    assert job["retry_backoff"] == "fixed"
    assert job["retry_jitter"] == 0.0
    assert job["start_to_close"] == timedelta(minutes=3)
    assert job["schedule_to_close"] is not None, (
        "the declared schedule-to-close interval never reached the row"
    )
    assert job["result_expires_at"] is not None, "the stored result TTL never reached the row"
    # Both deadlines are anchored to the enqueue statement's own clock, so the
    # assertion holds whatever the app<->database skew is.
    deadline_tolerance = timedelta(seconds=1)
    assert (
        abs((job["schedule_to_close"] - job["scheduled_at"]) - timedelta(hours=2))
        <= deadline_tolerance
    )
    assert abs((job["result_expires_at"] - job["scheduled_at"]) - result_ttl) <= deadline_tolerance
    assert _metadata_dict(job["metadata"]) == {
        "cron_schedule_id": str(sid),
        "singleton": True,
    }


@pytest.mark.asyncio
async def test_run_now_without_registry_uses_only_stored_defaults(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """A registry-less host (``actor_fire_policies=None`` on a
    backend-enabled router -- the deployment the run-now residual actually
    describes) has only the stored ``actor_config`` row to go on: the fire
    uses it faithfully and invents none of the code-only defaults -- no
    priority, no deadlines, no singleton stamp -- rather than guessing
    values only the declaration knows.
    """
    result_ttl = timedelta(seconds=900)
    await _seed_actor_config(
        conn,
        queue="registry_less_queue",
        max_attempts=5,
        retry_kind="indefinite",
        retry_base=timedelta(seconds=600),
        retry_cap=timedelta(seconds=7200),
        retry_backoff="fixed",
        retry_jitter=0.0,
        result_ttl=result_ttl,
    )
    sid = await _seed_schedule(conn, static_payload={"key": "val"})

    app = _make_app(pool)
    resp = await _post_schedule_action(app, sid, "run", follow_redirects=False)
    assert resp.status_code == 303

    job = await _enqueued_fire_row(conn, "schedule_actor")
    assert job["status"] == "pending"
    assert job["queue"] == "registry_less_queue"
    assert job["max_attempts"] == 5
    assert job["retry_kind"] == "indefinite"
    assert job["retry_base_seconds"] == 600.0
    assert job["retry_cap_seconds"] == 7200.0
    assert job["retry_backoff"] == "fixed"
    assert job["retry_jitter"] == 0.0
    assert job["result_expires_at"] is not None, "the stored result TTL never reached the row"
    assert abs((job["result_expires_at"] - job["scheduled_at"]) - result_ttl) <= timedelta(
        seconds=1
    )
    # The code-only fields the declaration would have supplied stay empty.
    assert job["priority"] == 0
    assert job["start_to_close"] is None
    assert job["schedule_to_close"] is None
    assert _metadata_dict(job["metadata"]) == {"cron_schedule_id": str(sid)}


# ── Skip unknown schedule returns 404 ─────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_skip_unknown_returns_404(pool: asyncpg.Pool) -> None:
    """POST /admin/schedules/{unknown}/skip returns 404."""
    app = _make_app(pool)
    resp = await _post_schedule_action(app, new_uuid(), "skip")
    assert resp.status_code == 404


# ── Run unknown schedule returns 404 ──────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_run_unknown_returns_404(pool: asyncpg.Pool) -> None:
    """POST /admin/schedules/{unknown}/run returns 404."""
    app = _make_app(pool)
    resp = await _post_schedule_action(app, new_uuid(), "run")
    assert resp.status_code == 404


# ── Redirect URLs encode special characters ───────────────────────────


@pytest.mark.asyncio
async def test_run_now_redirect_url_encodes_special_chars(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """POST /admin/schedules/{id}/run URL-encodes actor name with special chars in error redirect."""
    from urllib.parse import parse_qs, urlparse

    sid = await _seed_schedule(conn, actor="my actor&co")

    app = _make_app(pool)
    resp = await _post_schedule_action(app, sid, "run", follow_redirects=False)

    assert resp.status_code == 303
    location = resp.headers["location"]
    parsed = urlparse(location)
    params = parse_qs(parsed.query)
    error_val = params.get("error", [None])[0]
    assert error_val is not None
    assert "my actor&co" in error_val


# ── Error query parameter rendered in schedules page ────────────────


@pytest.mark.asyncio
async def test_run_now_error_rendered_in_schedules_page(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """Run-now on a schedule with missing actor_config redirects with ?error=... and the error message appears in the rendered HTML body."""
    sid = await _seed_schedule(conn, actor="missing_actor")

    app = _make_app(pool)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=True,
    ) as client:
        get_resp = await client.get("/admin/schedules")
        csrf_token = get_resp.cookies.get("taskq_csrf_token", "")
        resp = await client.post(
            f"/admin/schedules/{sid}/run",
            data={"csrf_token": csrf_token},
        )

    assert resp.status_code == 200
    html = resp.text
    assert "missing_actor" in html
    # The error message is rendered inside a div with bg-red-50 styling,
    # not as a "notice error" CSS class. Check for the error text instead.
    assert "not configured" in html


@pytest.mark.asyncio
async def test_error_query_param_rendered_with_autoescape(
    pool: asyncpg.Pool, conn: asyncpg.Connection
) -> None:
    """?error=<script>... on /admin/schedules is escaped in the rendered HTML."""
    await _seed_schedule(conn)
    await _seed_actor_config(conn)

    app = _make_app(pool)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=True,
    ) as client:
        resp = await client.get("/admin/schedules", params={"error": "<script>alert(1)</script>"})

    assert resp.status_code == 200
    html = resp.text
    assert "&lt;script&gt;" in html
    assert "<script>alert(1)</script>" not in html


# ── Worker-liveness window is configurable ────────────────────────────────


async def _seed_stale_worker(conn: asyncpg.Connection, *, age_seconds: int) -> uuid.UUID:
    wid = new_uuid()
    await conn.execute(
        f"INSERT INTO {_SCHEMA_LABEL}.workers (id, hostname, pid, queues, last_seen_at) "
        f"VALUES ($1, $2, $3, $4, clock_timestamp() - make_interval(secs => $5))",
        wid,
        "stale-host",
        4242,
        ["default"],
        age_seconds,
    )
    return wid


@pytest.mark.asyncio
async def test_orphan_queue_liveness_window_is_configurable(
    pool: asyncpg.Pool, conn: asyncpg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TASKQ_ADMIN_WORKER_LIVENESS_SECONDS decides whether a queue looks orphaned.

    One worker, last seen 45 s ago, and pending jobs on its queue. A 10 s
    window must call the queue orphaned; a 120 s window must not. With a
    hardcoded 30 s threshold the second assertion cannot hold.
    """
    await _seed_jobs(conn, queue="default", count=1)
    await _seed_stale_worker(conn, age_seconds=45)

    banner = "no alive worker"

    monkeypatch.setenv("TASKQ_ADMIN_WORKER_LIVENESS_SECONDS", "10")
    resp = await _get(_make_app(pool), "/admin/queues")
    assert resp.status_code == 200
    assert banner in resp.text, "45 s-old worker counted as alive inside a 10 s window"

    monkeypatch.setenv("TASKQ_ADMIN_WORKER_LIVENESS_SECONDS", "120")
    resp = await _get(_make_app(pool), "/admin/queues")
    assert resp.status_code == 200
    assert banner not in resp.text, "45 s-old worker counted as dead inside a 120 s window"


# ── Assembled actor queue moves and the queues overview ─────────────
#
# The operator workflow the two fixes must deliver together: move_actor_queue
# runs through its real production entry point against the migrated schema
# (including a mid-drain abort and two concurrent moves), then /admin/queues
# renders the resulting state through the real FastAPI admin router and the
# rewritten overview SQL, so the page an operator opens after the move tells
# the truth about where the backlog sits.


_MOVE_ACTOR = "overview_move_actor"
# The orphan banner's one invariant phrase (the live-worker column's empty
# state deliberately capitalizes differently, so this string only matches the
# banner).
_ORPHAN_BANNER = "has pending or scheduled jobs but no alive worker"


async def _pending_rows_by_queue(conn: asyncpg.Connection) -> dict[str, int]:
    """The actor's pending rows, keyed by the queue whose label they carry."""
    rows = await conn.fetch(
        f"SELECT queue, count(*) AS n FROM {_SCHEMA_LABEL}.jobs "
        "WHERE actor = $1 AND status = 'pending' GROUP BY queue",
        _MOVE_ACTOR,
    )
    return {str(row["queue"]): int(row["n"]) for row in rows}


@pytest.mark.asyncio
async def test_aborted_move_then_retarget_overview_shows_only_the_served_target(
    pool: asyncpg.Pool, conn: asyncpg.Connection, pg_dsn: str
) -> None:
    """A move aborted mid-drain (one batch already committed onto the
    abandoned target), followed by a move to another target with a live
    worker subscribed: the follow-up move drains the abandoned target's
    committed rows along with the source backlog, and the rendered overview
    agrees - every pending job on the served target, zero stranded, no
    orphan banner, and no trace of the abandoned queue anywhere on the page.
    """
    await _seed_actor_config(conn, actor=_MOVE_ACTOR, queue="source_q")
    await _seed_jobs(conn, queue="source_q", count=12, actor=_MOVE_ACTOR)
    by_id = await conn.fetch(
        f"SELECT id FROM {_SCHEMA_LABEL}.jobs WHERE actor = $1 ORDER BY id", _MOVE_ACTOR
    )

    move_conn = await asyncpg.connect(pg_dsn)
    try:
        async with held_row_lock(
            pg_dsn,
            f"SELECT id FROM {_SCHEMA_LABEL}.jobs WHERE id = $1 FOR UPDATE",
            by_id[6]["id"],
        ):
            # The blocker holds the drain's second batch until its own
            # statement timeout cancels it; the first batch has already
            # committed onto the abandoned target.
            with pytest.raises(QueryCanceledError):
                await move_actor_queue(
                    move_conn,
                    _MOVE_ACTOR,
                    "abandoned_q",
                    schema=_SCHEMA_LABEL,
                    batch_size=5,
                    statement_timeout_ms=1000,
                )
        assert await _pending_rows_by_queue(conn) == {
            "source_q": 7,
            "abandoned_q": 5,
        }, "the abort must leave its first committed batch on the abandoned target"

        result = await move_actor_queue(move_conn, _MOVE_ACTOR, "target_q", schema=_SCHEMA_LABEL)
    finally:
        await move_conn.close()

    assert result.to_queue == "target_q"
    assert result.jobs_moved == 12, "the follow-up move drains the source and the abandoned target"
    assert result.pending_jobs_on_old_queue == 0
    assert await _pending_rows_by_queue(conn) == {"target_q": 12}

    await _seed_worker(conn, queues=["target_q"])
    html = (await _get(_make_app(pool), "/admin/queues")).text
    assert _ORPHAN_BANNER not in html, "a served target queue must not raise the orphan banner"
    row = queue_overview_row(html, "target_q")
    assert row["Pending"] == "12"
    assert row["Stranded"] == "0"
    assert row["Live Workers"] == "1"
    assert "abandoned_q" not in html, "the drained abandoned queue must not render or warn"
    assert "source_q" not in html, "the drained source queue must not render or warn"


@pytest.mark.asyncio
async def test_concurrent_move_loser_leaves_the_backlog_on_the_winning_target_only(
    pool: asyncpg.Pool, conn: asyncpg.Connection, pg_dsn: str
) -> None:
    """Two concurrent moves to different targets serialize under the
    per-actor move lock: the loser wakes to a changed assignment and refuses
    before writing, so every pending row lives on the winning target. While
    only the losing target has a live worker, the overview names the winning
    target in the orphan banner and strands its whole backlog; once a worker
    heartbeats on the winning target, both clear and the backlog stays.
    """
    await _seed_actor_config(conn, actor=_MOVE_ACTOR, queue="source_q")
    await _seed_jobs(conn, queue="source_q", count=30, actor=_MOVE_ACTOR)

    conn_a = await asyncpg.connect(pg_dsn)
    conn_b = await asyncpg.connect(pg_dsn)
    try:
        outcomes = await asyncio.gather(
            move_actor_queue(conn_a, _MOVE_ACTOR, "target_a", schema=_SCHEMA_LABEL),
            move_actor_queue(conn_b, _MOVE_ACTOR, "target_b", schema=_SCHEMA_LABEL),
            return_exceptions=True,
        )
    finally:
        await conn_a.close()
        await conn_b.close()

    winners = [outcome for outcome in outcomes if isinstance(outcome, ActorQueueMoveResult)]
    losers = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
    assert len(winners) == 1
    loser = losers[0]
    assert len(losers) == 1 and isinstance(loser, ValueError)
    assert "changed" in str(loser), (
        "the loser must refuse because the assignment changed while it waited, "
        "the refusal that proves it wrote nothing"
    )
    winner_q = winners[0].to_queue
    loser_q = "target_b" if winner_q == "target_a" else "target_a"
    assert await _pending_rows_by_queue(conn) == {winner_q: 30}, (
        "every pending row must live on the winning target; the loser holds none"
    )

    await _seed_worker(conn, queues=[loser_q])
    app = _make_app(pool)
    html = (await _get(app, "/admin/queues")).text
    assert _ORPHAN_BANNER in html, "an unserved winning target must raise the orphan banner"
    assert f"<em>{winner_q}</em>" in html, "the banner must name the winning target"
    winner_row = queue_overview_row(html, winner_q)
    assert winner_row["Pending"] == "30"
    assert winner_row["Stranded"] == "30", "the unserved winner's whole backlog is stranded"
    assert winner_row["Live Workers"] == "0"
    assert f"/queues/{loser_q}" not in html, "the losing target holds no rows and renders nowhere"

    await _seed_worker(conn, queues=[winner_q])
    html = (await _get(app, "/admin/queues")).text
    assert _ORPHAN_BANNER not in html, "a served winning target must clear the orphan banner"
    winner_row = queue_overview_row(html, winner_q)
    assert winner_row["Pending"] == "30"
    assert winner_row["Stranded"] == "0"
    assert winner_row["Live Workers"] == "1"

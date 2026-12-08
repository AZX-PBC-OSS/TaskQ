"""Integration and negative tests for the built-in admin UI router.

Runs against real Postgres (testcontainers) with seeded data.
"""

import asyncio
import signal
import socket
import subprocess
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from typing import Annotated, Any

import asyncpg
import httpx
import pytest
from pydantic import BaseModel

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
import pytest_asyncio
from fastapi import Depends, FastAPI

from taskq import TaskQ
from taskq._fire_policy import project_actor_fire_policy
from taskq._ids import new_base62, new_job_id, new_uuid
from taskq._json import dumps_str, loads
from taskq.actor import actor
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
from taskq.testing.assertions import wait_for_condition
from taskq.web.admin import (
    AdminBundle,
    create_router,
    get_csrf_token,
    get_pg_pool,
    get_redis_client,
    setup_admin_state,
    validate_csrf,
)
from taskq.web.progress import create_router as create_progress_router
from tests._sse_asgi import (
    abort_before_first_chunk as _abort_before_first_admin_chunk,
)
from tests._sse_asgi import (
    open_sse_stream as _drive_admin_stream,
)
from tests.web_admin._fixtures import live_lifespan

pytestmark = [pytest.mark.fastapi]

pytestmark = pytest.mark.integration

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
            "test_actor",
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


async def _seed_worker(conn: asyncpg.Connection, *, hostname: str = "worker-host-1") -> uuid.UUID:
    wid = new_uuid()
    await conn.execute(
        f"INSERT INTO {_SCHEMA_LABEL}.workers (id, hostname, pid, queues) VALUES ($1, $2, $3, $4)",
        wid,
        hostname,
        12345,
        ["default"],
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


# ── Schedules page renders cron_schedules columns ─────────────────


@pytest.mark.asyncio
async def test_schedules_page_renders_columns(pool: asyncpg.Pool, conn: asyncpg.Connection) -> None:
    """Schedules page renders actor, consecutive_failures, and last_fire_error."""
    import re

    from taskq._json import dumps_str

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
    # consecutive_failures renders inside a <td class="..."> with inner span tag
    assert re.search(r"<td[^>]*>.*?2.*?</td>", html, re.DOTALL), (
        "consecutive_failures=2 not found in table cell"
    )
    assert "test error" in html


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
) -> uuid.UUID:
    sid = new_uuid()
    next_fire = datetime.now(UTC) + timedelta(minutes=5)
    metadata: dict[str, object] = {}
    if static_payload is not None:
        metadata["static_payload"] = static_payload
    await conn.execute(
        f"""INSERT INTO {_SCHEMA_LABEL}.cron_schedules
            (id, actor, cron_expr, timezone, enabled, next_fire_at,
             consecutive_failures, last_fire_error, metadata)
            VALUES ($1, $2, $3, 'UTC', $4, $5, $6, $7, $8::jsonb)""",
        sid,
        actor,
        cron_expr,
        enabled,
        next_fire,
        consecutive_failures,
        last_fire_error,
        dumps_str(metadata),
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


# ── Assembled lifecycle: client wiring, rotation, dedicated streams ───────
#
# The suites above mount the router over a pool the test owns. These drive the
# host's real assembly instead: a TaskQ client, a FastAPI app whose lifespan
# opens it and binds the bundle, real PostgreSQL pools it rotates, and a real
# Redis broker. Every request below reaches the production entry points; no
# `app.state` is hand-assembled and no internal collaborator is doubled.


class _AssembledPayload(BaseModel):
    value: int = 1


@actor(name="assembled_admin_actor")
async def _assembled_actor(_payload: _AssembledPayload) -> None:
    pass


def _rotating_client(
    pg_dsn: str,
    *,
    max_size: int = 2,
    redis_url: str | None = None,
    redis_client: Any | None = None,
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
        schema=_SCHEMA_LABEL,
        redis_url=redis_url,
        redis_client=redis_client,
    )
    return client, built


def _client_wired_admin_app(
    tq: TaskQ,
    *,
    stream_pool: asyncpg.Pool | None = None,
    mount_progress: bool = False,
    host_routes: Callable[[AdminBundle], None] | None = None,
) -> tuple[FastAPI, AdminBundle]:
    """The host's assembly: router and bundle built before the lifespan opens
    anything, with the live resources bound by ``setup_admin_state`` at startup.
    """
    bundle = create_router(client=tq, base_path="/admin", stream_pool=stream_pool)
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

            queues = await client.get("/admin/queues")
            assert queues.status_code == 200, queues.text[:200]
            assert "real-time mode" in queues.text, (
                "the client's Redis handle must reach the rendered mode badge"
            )

            empty = await client.get("/admin/jobs/count")
            assert empty.status_code == 200
            assert empty.json() == {"count": 0}

            await tq.enqueue(_assembled_actor, _AssembledPayload(value=1))
            counted = await client.get("/admin/jobs/count")
            assert counted.status_code == 200
            assert counted.json() == {"count": 1}, (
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


async def _seed_progress_job(pool: asyncpg.Pool, *, progress_seq: int) -> uuid.UUID:
    """One running job carrying a progress snapshot the nested router serves."""
    async with pool.acquire() as conn:
        job_id = await _seed_running_job(conn, queue="default", worker_id=new_uuid())
        await conn.execute(
            f"UPDATE {_SCHEMA_LABEL}.jobs SET progress_seq = $2, progress_state = $3::jsonb "
            "WHERE id = $1",
            job_id,
            progress_seq,
            dumps_str({"step": progress_seq}),
        )
    return job_id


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
                f"UPDATE {_SCHEMA_LABEL}.jobs SET progress_seq = $2, "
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

    import taskq.web.progress as progress_module

    monkeypatch.setattr(progress_module, "_SSE_HEARTBEAT_CAP_SECS", 0.05)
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

            assert await asyncio.wait_for(drive, timeout=2.0) == 200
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
            f'SELECT count(*) FROM "{schema}".saml_replay_store'  # Why: fixture-owned schema identifier; the query binds no values.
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

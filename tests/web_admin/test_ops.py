"""Tests for schedules, rate-limits, reservations routes/templates, Redis bucket fetch, and XSS escaping."""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import asyncio
import contextlib
import json
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx
import pytest
import structlog.testing

pytest.importorskip("fastapi")
pytest.importorskip("jinja2")

from fastapi import FastAPI  # Why: importorskip guard must precede.

from taskq._ids import new_base62, new_uuid
from taskq.constants import (
    QUEUE_PARTITION_CONCURRENCY_PREFIX,
    normalize_fairness_key,
    queue_partition_bucket_name,
)
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin.ops import (
    _HELD_SLOTS_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the plan oracle pins the exact production statements the reservations page runs, never a copy that could drift from them.
    _RESERVATIONS_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same.
    _fetch_redis_rl_state,
)
from tests._dispatch_explain import plan_nodes, plan_tree
from tests._pg_locks import wait_for_lock_waiter

from . import StubBackend, StubPipelinedRedis, _stub_job_row, _StubPool

# ── Schedules, rate-limits, reservations routes: discovery ───────────────


pytestmark = [pytest.mark.fastapi]

# ── the real-PG tier ─────────────────────────────────────────────────────
#
# The ops pages' row-driven arms run the real router over the module's real
# pool (the tests/test_web_admin_integration.py pattern): the schedule,
# bucket and slot rows the routes read are seeded with real inserts and the
# mutations are read back from the database. The pre-migration arms point
# the router at a schema no migration has touched - an honest un-migrated
# deployment, where Postgres itself raises UndefinedTableError. The arms
# that stay monkeypatched (a registry peek failing, a slot sync failing)
# are the fault injections the patch registry records.


def _ops_app(pool: asyncpg.Pool, schema: str, **router_kwargs: object) -> FastAPI:
    bundle = create_router(pool, schema=schema, base_path="", **router_kwargs)
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router)
    return app


async def _ops_csrf_token(pool: asyncpg.Pool, schema: str) -> str:
    """Mint a real CSRF cookie the way the page does: one GET /queues."""
    app = _ops_app(pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        await client.get("/queues")
        token = client.cookies.get("taskq_csrf_token", "")
    assert token, "the schedules page never minted a CSRF cookie"
    return token


async def _seed_schedule(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    cron_expr: str = "* * * * *",
    enabled: bool = True,
    payload_factory: str | None = None,
    next_fire_at: datetime | None = None,
    metadata: str = "{}",
) -> Any:
    """One cron_schedules row as the schedules page's own writes produce."""
    sid: Any = new_uuid()
    await conn.execute(
        f"""INSERT INTO "{schema}".cron_schedules (
                id, actor, cron_expr, timezone, dst_strategy, payload_factory,
                enabled, next_fire_at, metadata)
            VALUES ($1, $2, $3, 'UTC', 'skip', $4, $5, $6, $7::jsonb)""",
        sid,
        actor,
        cron_expr,
        payload_factory,
        enabled,
        next_fire_at if next_fire_at is not None else datetime.now(UTC),
        metadata,
    )
    return sid


async def _seed_rl_bucket(
    conn: asyncpg.Connection,
    schema: str,
    *,
    name: str,
    kind: str = "token_bucket",
    state: str = '{"tokens": 5}',
) -> None:
    await conn.execute(
        f"""INSERT INTO "{schema}".rate_limit_buckets (bucket_name, kind, state)
            VALUES ($1, $2, $3::jsonb)""",
        name,
        kind,
        state,
    )


async def _seed_reservation_slots(
    conn: asyncpg.Connection, schema: str, *, bucket: str, held: int, free: int
) -> None:
    """*held* live-lease slots and *free* empty slots for one bucket."""
    now = datetime.now(UTC)
    for i in range(held):
        await conn.execute(
            f"""INSERT INTO "{schema}".reservation_slots
                    (bucket_name, slot_index, job_id, held_by_worker_id,
                     acquired_at, lease_expires_at)
                VALUES ($1, $2, $3, $4, $5, $6)""",
            bucket,
            i,
            new_uuid(),
            new_uuid(),
            now,
            now + timedelta(seconds=30),
        )
    for i in range(held, held + free):
        await conn.execute(
            f"""INSERT INTO "{schema}".reservation_slots
                    (bucket_name, slot_index, job_id, held_by_worker_id,
                     acquired_at, lease_expires_at)
                VALUES ($1, $2, NULL, NULL, NULL, NULL)""",
            bucket,
            i,
        )


def test_schedules_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /schedules route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/schedules" in route_paths  # pyright: ignore[reportUnknownVariableType]


def test_rate_limits_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /rate-limits route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/rate-limits" in route_paths  # pyright: ignore[reportUnknownVariableType]


def test_reservations_route_registered_via_discovery(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """GET /reservations route is present after create_router."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    route_paths = [getattr(r, "path", None) for r in bundle.router.routes]  # pyright: ignore[reportUnknownVariableType]  # Why: APIRouter.routes is not fully typed.
    assert "/reservations" in route_paths  # pyright: ignore[reportUnknownVariableType]


# ── Schedules page returns HTML ────────────────────────────────────────


def test_schedules_page_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /schedules returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/schedules")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


def test_rate_limits_page_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /rate-limits returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/rate-limits")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


def test_reservations_page_returns_html(
    monkeypatch: pytest.MonkeyPatch, make_app: Callable[..., Any]
) -> None:
    """GET /reservations returns 200 with text/html content type."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    client = make_app()
    response = client.get("/reservations")  # pyright: ignore[reportUnknownVariableType]  # Why: TestClient.get return type is Any.
    assert response.status_code == 200  # pyright: ignore[reportUnknownVariableType]
    ct = response.headers.get("content-type", "")  # pyright: ignore[reportUnknownVariableType]
    assert "text/html" in ct


# ── Schedules template ──────────────────────────────────────────────────


def test_schedules_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: schedules.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "schedules.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_schedules_template_renders_data(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """schedules.html renders cron schedule rows when cron_installed is True."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("schedules.html")
    html = template.render(
        cron_installed=True,
        schedules=[
            {
                "actor": "cleanup",
                "cron_expr": "0 3 * * *",
                "timezone": "UTC",
                "next_fire_at": "2025-01-02T03:00:00+00:00",
                "enabled": True,
                "overlap_policy": "allow",
                "last_fired_at": None,
                "last_fire_error": None,
                "consecutive_failures": 0,
            },
        ],
    )
    assert "cleanup" in html
    assert "0 3 * * *" in html
    assert "UTC" in html
    assert "0" in html


def test_schedules_template_masks_credentials_in_legacy_failure_text(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    template = bundle.templates.get_template("schedules.html")
    html = template.render(
        cron_installed=True,
        schedules=[
            {
                "actor": "cleanup",
                "cron_expr": "0 3 * * *",
                "timezone": "UTC",
                "next_fire_at": "2025-01-02T03:00:00+00:00",
                "enabled": True,
                "overlap_policy": "allow",
                "last_fired_at": None,
                "last_fire_error": "connection failed at pg://operator:canary-secret@db.internal",
                "consecutive_failures": 1,
            },
        ],
    )
    assert "canary-secret" not in html
    assert "operator:***" in html


def test_schedules_template_renders_overlap_mode(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """schedules.html shows each schedule's overlap mode as badge text.

    The mode is visible text, never color alone, and the skip badge is a
    span so it stays distinct from the skip action's submit button.
    """
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("schedules.html")

    def _schedule(overlap_policy: str) -> dict[str, object]:
        return {
            "actor": f"{overlap_policy}_actor",
            "cron_expr": "*/5 * * * *",
            "timezone": "UTC",
            "next_fire_at": "2025-01-02T03:00:00+00:00",
            "enabled": True,
            "overlap_policy": overlap_policy,
            "last_fired_at": None,
            "last_fire_error": None,
            "consecutive_failures": 0,
        }

    html = template.render(
        cron_installed=True,
        schedules=[_schedule("allow"), _schedule("skip")],
    )

    assert "Overlap" in html

    def _row(actor_name: str) -> str:
        matches = [row for row in html.split("<tr") if actor_name in row]
        assert len(matches) == 1, f"expected exactly one row for {actor_name}"
        return matches[0]

    # The badge is a <span>; the skip action's button never matches, so the
    # assertion pins the mode display per row, not the action column.
    allow_row = _row("allow_actor")
    skip_row = _row("skip_actor")
    assert ">Allow</span>" in allow_row and ">Skip</span>" not in allow_row
    assert ">Skip</span>" in skip_row and ">Allow</span>" not in skip_row

    allow_badge = re.search(r'<span class="([^"]*)">Allow</span>', allow_row)
    assert allow_badge is not None
    allow_classes = allow_badge.group(1).split()
    # Small badge text needs WCAG AA contrast in both color schemes; the
    # lighter slate-500/slate-400 pairing used elsewhere falls below 4.5:1.
    assert "text-slate-700" in allow_classes
    assert "dark:text-slate-300" in allow_classes


def test_schedules_template_not_installed_notice(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """schedules.html shows 'cron scheduling not installed' notice when cron_installed is False."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("schedules.html")
    html = template.render(
        cron_installed=False,
        schedules=[],
        notice_text="cron scheduling not installed - run taskq migrate up to enable",
    )
    assert "cron scheduling not installed" in html


def test_schedules_template_empty_schedules(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """schedules.html shows 'No cron schedules configured' when cron_installed but list is empty."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("schedules.html")
    html = template.render(cron_installed=True, schedules=[])
    assert "No cron schedules configured" in html


# ── Rate-limits template ────────────────────────────────────────────────


def test_rate_limits_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: rate_limits.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "rate_limits.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_rate_limits_template_renders_configured_bucket(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html renders configured bucket with backend and config summary."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": "api:global",
                "kind": "token_bucket",
                "backend": "redis",
                "config_summary": "capacity=3, refill=1.0/s",
                "pg_state": '{"tokens":100}',
                "updated_at": "2025-01-01T00:00:00+00:00",
            },
        ],
        ratelimit_installed=True,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
    )
    assert "api:global" in html
    assert "tb" in html
    assert "redis" in html
    assert "capacity=3" in html


def test_rate_limits_template_redis_state(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html renders Redis state column when redis_available is True."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": "api:global",
                "kind": "token_bucket",
                "backend": "redis",
                "config_summary": "capacity=3, refill=1.0/s",
                "pg_state": "",
                "updated_at": "",
            },
        ],
        ratelimit_installed=True,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state={"api:global": {"tokens": "95", "last_refill": "2025-01-01T00:00:01"}},
        redis_available=True,
        redis_configured=True,
    )
    assert "Redis State" in html
    assert "95" in html


def test_rate_limits_template_redis_unavailable_notice(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html shows Redis-unavailable notice when redis was configured but failed."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": "api:global",
                "kind": "token_bucket",
                "backend": "redis",
                "config_summary": "capacity=3, refill=1.0/s",
                "pg_state": "",
                "updated_at": "",
            },
        ],
        ratelimit_installed=True,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state=None,
        redis_available=False,
        redis_configured=True,
    )
    assert "Redis state unavailable" in html


def test_rate_limits_template_no_redis_notice_when_not_configured(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html omits Redis-unavailable notice when Redis was never configured."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": "api:global",
                "kind": "token_bucket",
                "backend": "redis",
                "config_summary": "capacity=3, refill=1.0/s",
                "pg_state": "",
                "updated_at": "",
            },
        ],
        ratelimit_installed=True,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
    )
    assert "Redis state unavailable" not in html


def test_rate_limits_template_empty(monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool) -> None:
    """rate_limits.html shows 'No rate limit buckets registered' when list is empty."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        buckets=[],
        ratelimit_installed=True,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
    )
    assert "No rate limit buckets registered" in html


def test_rate_limits_template_not_installed_notice(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html shows 'rate limiting not installed' notice when ratelimit_installed is False."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        buckets=[],
        ratelimit_installed=False,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
    )
    assert "rate limiting not installed" in html


def test_rate_limits_template_shows_memory_backend(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html renders memory-backed bucket with em-dash for PG state."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": "local-limiter",
                "kind": "sliding_window",
                "backend": "memory",
                "config_summary": "limit=2, window=0:00:10, style=log",
                "pg_state": "",
                "updated_at": "",
            },
        ],
        ratelimit_installed=True,
        notice_text="",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
    )
    assert "local-limiter" in html
    assert "memory" in html
    assert "limit=2" in html


def test_rate_limits_template_shows_memory_notice(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """rate_limits.html shows in-memory notice when has_memory_buckets is True."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": "local-limiter",
                "kind": "sliding_window",
                "backend": "memory",
                "config_summary": "limit=2, window=0:00:10, style=log",
                "pg_state": "",
                "updated_at": "",
            },
        ],
        ratelimit_installed=True,
        notice_text="",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
        has_memory_buckets=True,
    )
    assert "backend='memory'" in html
    assert "not queryable from this page" in html


# ── Reservations template ──────────────────────────────────────────────


def test_reservations_template_extends_base(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """DoD: reservations.html extends _base.html."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    source = env.loader.get_source(env, "reservations.html")[0]  # pyright: ignore[reportOptionalMemberAccess, reportUnknownMemberType]  # Why: loader is set by create_router.
    assert 'extends "_base.html"' in source


def test_reservations_template_renders_slot_counts(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """reservations.html renders configured slots, lease, held/free/total counts per bucket."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("reservations.html")
    html = template.render(
        reservations=[
            {
                "bucket_name": "premium-api",
                "configured_slots": 5,
                "lease": "0:00:30",
                "held_count": 3,
                "free_count": 2,
                "total_slots": 5,
            },
        ],
        reservations_installed=True,
        notice_text="reservations not installed - run taskq migrate up to enable",
    )
    assert "premium-api" in html
    assert "5" in html
    assert "0:00:30" in html
    assert "3" in html
    assert "2" in html


def test_reservations_template_held_slots_with_job_links(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """reservations.html renders held slots with job_id as a link to job detail."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("reservations.html")
    html = template.render(
        reservations=[
            {
                "bucket_name": "premium-api",
                "configured_slots": 5,
                "lease": "0:00:30",
                "held_count": 1,
                "free_count": 4,
                "total_slots": 5,
            },
        ],
        reservations_installed=True,
        notice_text="",
        held_slots=[
            {
                "bucket_name": "premium-api",
                "slot_index": 0,
                "job_id": "abc-123",
                "held_by_worker_id": "worker-1",
                "lease_expires_at": "2025-01-01T00:01:00+00:00",
            },
        ],
    )
    assert "abc-123" in html
    assert "/jobs/abc-123" in html
    assert "worker-1" in html


@pytest.mark.parametrize(
    ("router_kwargs", "run_link_expected"),
    [
        pytest.param({}, True, id="workflow-surface-enabled"),
        pytest.param({"enable_workflows": False}, False, id="workflow-surface-disabled"),
    ],
)
def test_reservations_template_renders_run_coupled_hold_metadata(
    monkeypatch: pytest.MonkeyPatch,
    stub_pool: _StubPool,
    router_kwargs: dict[str, object],
    run_link_expected: bool,
) -> None:
    """reservations.html renders a root-coupled hold with the workflow, the root
    status, the acquisition age, and the run label — the fields the ops page
    hands it for a seat a whole workflow run owns — and it links the run only
    while the deployment serves the workflow surface."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool, **router_kwargs)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("reservations.html")
    acquired = datetime.now(UTC) - timedelta(minutes=3)
    html = template.render(
        reservations=[
            {
                "bucket_name": "tenant-lock",
                "configured_slots": 1,
                "lease": "0:00:30",
                "held_count": 1,
                "free_count": 0,
                "total_slots": 1,
            },
        ],
        reservations_installed=True,
        notice_text="",
        held_slots=[
            {
                "bucket_name": "tenant-lock",
                "slot_index": 0,
                "job_id": "run-42",
                "held_by_worker_id": None,
                "acquired_at": acquired,
                "lease_expires_at": None,
                "workflow": "tenant_ingest",
                "root_status": "running",
                "root_coupled": True,
            },
        ],
    )
    assert "run-42" in html
    assert ("/workflows/run-42" in html) is run_link_expected
    if not run_link_expected:
        assert '<span class="font-mono text-xs">run-42</span>' in html
    assert "/jobs/run-42" not in html
    assert "tenant_ingest" in html
    assert "root running" in html
    assert "workflow run (root-coupled)" in html
    assert "minutes ago" in html


def test_reservations_template_empty(monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool) -> None:
    """reservations.html shows 'No reservation buckets registered' when list is empty."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("reservations.html")
    html = template.render(
        reservations=[],
        reservations_installed=True,
        notice_text="reservations not installed - run taskq migrate up to enable",
    )
    assert "No reservation buckets registered" in html


def test_reservations_template_not_installed_notice(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """reservations.html shows 'reservations not installed' notice when reservations_installed is False."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("reservations.html")
    html = template.render(
        reservations=[],
        reservations_installed=False,
        notice_text="reservations not installed - run taskq migrate up to enable",
    )
    assert "reservations not installed" in html


# ── XSS prevention: schedules, rate-limits, reservations ────────────────


def test_schedules_template_autoescapes_name(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Schedules page auto-escapes user-derived fields."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("schedules.html")
    xss = '<script>alert("xss")</script>'
    html = template.render(
        cron_installed=True,
        schedules=[
            {
                "actor": xss,
                "cron_expr": "* * * * *",
                "timezone": "UTC",
                "next_fire_at": "",
                "enabled": True,
                "last_fired_at": None,
                "last_fire_error": None,
                "consecutive_failures": 0,
            }
        ],
    )
    assert "&lt;script&gt;" in html
    assert '<script>alert("xss")</script>' not in html


def test_rate_limits_template_autoescapes_bucket_name(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Rate-limits page auto-escapes user-derived fields (bucket_name from user input could contain XSS)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("rate_limits.html")
    xss = '<script>alert("xss")</script>'
    html = template.render(
        live_states={},
        buckets=[
            {
                "bucket_name": xss,
                "kind": "token_bucket",
                "backend": "redis",
                "config_summary": "",
                "pg_state": "",
                "updated_at": "",
            }
        ],
        ratelimit_installed=True,
        notice_text="rate limiting not installed - run taskq migrate up to enable",
        redis_state=None,
        redis_available=False,
        redis_configured=False,
    )
    assert "&lt;script&gt;" in html
    assert '<script>alert("xss")</script>' not in html


def test_reservations_template_autoescapes_bucket_name(
    monkeypatch: pytest.MonkeyPatch, stub_pool: _StubPool
) -> None:
    """Reservations page auto-escapes user-derived fields."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    bundle = create_router(stub_pool)  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool.
    env = bundle.templates
    template = env.get_template("reservations.html")
    xss = '<script>alert("xss")</script>'
    html = template.render(
        reservations=[
            {
                "bucket_name": xss,
                "configured_slots": 5,
                "lease": "0:00:30",
                "held_count": 0,
                "free_count": 5,
                "total_slots": 5,
            }
        ],
        reservations_installed=True,
        notice_text="reservations not installed - run taskq migrate up to enable",
    )
    assert "&lt;script&gt;" in html
    assert '<script>alert("xss")</script>' not in html


# ── Redis rate-limit state fetch helper ──────────────────────────────────


async def test_fetch_redis_rl_state_returns_none_when_no_redis() -> None:
    """_fetch_redis_rl_state returns None when redis_client is None."""
    result = await _fetch_redis_rl_state(None, "taskq", [], read_timeout=1.0)
    assert result is None


async def test_fetch_redis_rl_state_returns_state() -> None:
    """_fetch_redis_rl_state returns dict of Redis state when successful."""

    class _FakeRedis(StubPipelinedRedis):
        def __init__(self, data: dict[str, dict[str, str]]) -> None:
            self._data = data

        async def hgetall(self, key: str) -> dict[str, str]:
            return self._data.get(key, {})

    names = [("api:global", "token_bucket")]
    redis = _FakeRedis({"taskq:taskq:rl:tb:{api:global}": {"tokens": "95"}})
    result = await _fetch_redis_rl_state(redis, "taskq", names, read_timeout=1.0)
    assert result is not None
    assert "api:global" in result
    assert result["api:global"]["tokens"] == "95"


async def test_fetch_redis_rl_state_returns_none_on_failure() -> None:
    """_fetch_redis_rl_state returns None when Redis raises."""

    class _BrokenRedis(StubPipelinedRedis):
        # The reader raising means the pipeline's single execute() round
        # trip raises - the transport's failure seam - so the fetch's
        # degrade-to-None guard is exercised at the round trip itself.
        async def hgetall(self, key: str) -> dict[str, str]:
            raise ConnectionError("redis down")

    names = [("api:global", "token_bucket")]
    result = await _fetch_redis_rl_state(_BrokenRedis(), "taskq", names, read_timeout=1.0)
    assert result is None


async def test_fetch_redis_rl_state_uses_sliding_window_key() -> None:
    """_fetch_redis_rl_state uses taskq:{schema}:sw:{name} for sliding_window_log kind."""

    class _FakeRedis(StubPipelinedRedis):
        def __init__(self, data: dict[str, int]) -> None:
            self._data = data

        async def zcard(self, key: str) -> int:
            return self._data.get(key, 0)

    names = [("my_window", "sliding_window_log")]
    redis = _FakeRedis({"taskq:myschema:sw:{my_window}": 2})
    result = await _fetch_redis_rl_state(redis, "myschema", names, read_timeout=1.0)
    assert result is not None
    assert "my_window" in result
    assert result["my_window"]["count"] == "2"


async def test_fetch_redis_rl_state_decodes_bytes() -> None:
    """_fetch_redis_rl_state decodes bytes keys/values from Redis."""

    class _FakeRedis(StubPipelinedRedis):
        async def hgetall(self, key: str) -> list[tuple[bytes, bytes]]:
            return [(b"tokens", b"10"), (b"last_refill", b"2025-01-01")]

    names = [("api:global", "token_bucket")]
    result = await _fetch_redis_rl_state(_FakeRedis(), "taskq", names, read_timeout=1.0)
    assert result is not None
    assert result["api:global"]["tokens"] == "10"


# ── _fetch_redis_rl_state: gcra kind ─────────────────────────────────────


async def test_fetch_redis_rl_state_gcra() -> None:
    """_fetch_redis_rl_state returns tat for sliding_window_gcra kind."""

    class _FakeRedis(StubPipelinedRedis):
        async def get(self, key: str) -> str | None:
            return "1234567890.0"

    names = [("my_gcra", "sliding_window_gcra")]
    result = await _fetch_redis_rl_state(_FakeRedis(), "myschema", names, read_timeout=1.0)
    assert result is not None
    assert "my_gcra" in result
    assert result["my_gcra"]["tat"] == "1234567890.0"


# ── Route handler tests: configurable stub pool ─────────────────────────


@pytest.fixture()
def clean_rl_registry() -> Any:
    """Save/restore the global rate-limit registry around each test."""
    from taskq.ratelimit.registry import registry as rl_registry

    saved_rl = dict(rl_registry._rate_limits)  # pyright: ignore[reportPrivateUsage]
    saved_res = dict(rl_registry._reservations)  # pyright: ignore[reportPrivateUsage]
    rl_registry._rate_limits.clear()  # pyright: ignore[reportPrivateUsage]
    rl_registry._reservations.clear()  # pyright: ignore[reportPrivateUsage]
    yield rl_registry
    rl_registry._rate_limits.clear()  # pyright: ignore[reportPrivateUsage]
    rl_registry._reservations.clear()  # pyright: ignore[reportPrivateUsage]
    rl_registry._rate_limits.update(saved_rl)  # pyright: ignore[reportPrivateUsage]
    rl_registry._reservations.update(saved_res)  # pyright: ignore[reportPrivateUsage]


# ── Schedule enable ─────────────────────────────────────────────────────


async def test_schedule_enable_redirects_on_success(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/enable returns 303 and the row's enabled flag
    actually flips - read back from the database the UPDATE hit."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(clean_pg_conn, schema, actor="enable_me", enabled=False)
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/enable", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    enabled = await clean_pg_conn.fetchval(
        f'SELECT enabled FROM "{schema}".cron_schedules WHERE id = $1', sid
    )
    assert enabled is True


async def test_schedule_enable_returns_404_when_not_found(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/enable returns 404 when no row is updated."""
    schema = module_pg_schema.schema_name
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(f"/schedules/{new_uuid()}/enable", data={"csrf_token": token})
    assert resp.status_code == 404


async def test_schedule_enable_redirects_when_table_missing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/enable redirects with error when cron_schedules
    is missing: the router points at a schema no migration has applied, so
    Postgres itself raises UndefinedTableError."""
    schema = module_pg_schema.schema_name
    unmigrated = f"unmigrated_{new_base62()}".lower()
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, unmigrated)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{new_uuid()}/enable", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert "cron+scheduling+not+installed" in resp.headers.get("location", "")


# ── Schedule disable ────────────────────────────────────────────────────


async def test_schedule_disable_redirects_on_success(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/disable returns 303 and the row's enabled flag
    actually flips - read back from the database the UPDATE hit."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(clean_pg_conn, schema, actor="disable_me", enabled=True)
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/disable", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    row = await clean_pg_conn.fetchrow(
        f'SELECT enabled, disabled_by FROM "{schema}".cron_schedules WHERE id = $1', sid
    )
    assert row is not None and row["enabled"] is False and row["disabled_by"] == "operator"


async def test_schedule_disable_returns_404_when_not_found(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/disable returns 404 when no row is updated."""
    schema = module_pg_schema.schema_name
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(f"/schedules/{new_uuid()}/disable", data={"csrf_token": token})
    assert resp.status_code == 404


async def test_schedule_disable_redirects_when_table_missing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/disable redirects with error when cron_schedules
    is missing: the router points at a schema no migration has applied, so
    Postgres itself raises UndefinedTableError."""
    schema = module_pg_schema.schema_name
    unmigrated = f"unmigrated_{new_base62()}".lower()
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, unmigrated)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{new_uuid()}/disable", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert "cron+scheduling+not+installed" in resp.headers.get("location", "")


# ── Schedule skip ───────────────────────────────────────────────────────


async def test_schedule_skip_redirects_on_success(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/skip advances next_fire_at strictly past the
    database clock's now (7565d3f: the advance loop compares against db_now
    from the row fetch, so a lagging app clock cannot write a value PG
    already considers past) and returns 303 to the schedules page. The
    written value is read back from the database the UPDATE hit."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(
        clean_pg_conn,
        schema,
        actor="skip_me",
        next_fire_at=datetime.now(UTC) - timedelta(minutes=30),
    )
    db_before = await clean_pg_conn.fetchval("SELECT clock_timestamp()")
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/skip", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert resp.headers["location"].endswith("/schedules")
    written_next = await clean_pg_conn.fetchval(
        f'SELECT next_fire_at FROM "{schema}".cron_schedules WHERE id = $1', sid
    )
    assert isinstance(written_next, datetime)
    assert written_next > db_before


async def test_schedule_skip_serializes_with_concurrent_timing_update(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/skip locks the schedule row with FOR UPDATE so it
    serializes behind a concurrent timing change and computes the skipped fire
    from the newly committed expression rather than overwriting it."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(
        clean_pg_conn,
        schema,
        actor="skip_race",
        cron_expr="0 * * * *",
        next_fire_at=datetime.now(UTC) + timedelta(minutes=30),
    )
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)

    holder = await asyncpg.connect(module_pg_schema.pg_dsn)
    skip_task: asyncio.Task[httpx.Response] | None = None
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            client.cookies.set("taskq_csrf_token", token)
            async with holder.transaction():
                await holder.execute(
                    f'UPDATE "{schema}".cron_schedules SET cron_expr = $2 WHERE id = $1',
                    sid,
                    "37 9 * * *",
                )
                skip_task = asyncio.create_task(
                    client.post(
                        f"/schedules/{sid}/skip",
                        data={"csrf_token": token},
                        follow_redirects=False,
                    )
                )
                try:
                    await wait_for_lock_waiter(
                        holder,
                        query_fragment=("FOR UPDATE", "cron_schedules"),
                        schema=schema,
                    )
                except BaseException:
                    skip_task.cancel()
                    raise
            resp = await skip_task
    finally:
        if skip_task is not None:
            if not skip_task.done():
                skip_task.cancel()
            with contextlib.suppress(BaseException):
                await skip_task
        await holder.close()

    assert resp.status_code == 303
    row = await clean_pg_conn.fetchrow(
        f'SELECT cron_expr, next_fire_at FROM "{schema}".cron_schedules WHERE id = $1',
        sid,
    )
    assert row is not None
    assert row["cron_expr"] == "37 9 * * *"
    assert row["next_fire_at"].astimezone(UTC).strftime("%H:%M") == "09:37"


async def test_schedule_skip_returns_404_when_not_found(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/skip returns 404 when the schedule does not exist."""
    schema = module_pg_schema.schema_name
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(f"/schedules/{new_uuid()}/skip", data={"csrf_token": token})
    assert resp.status_code == 404


async def test_schedule_skip_redirects_when_table_missing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/skip redirects with error when cron_schedules
    is missing: the router points at a schema no migration has applied, so
    Postgres itself raises UndefinedTableError."""
    schema = module_pg_schema.schema_name
    unmigrated = f"unmigrated_{new_base62()}".lower()
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, unmigrated)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{new_uuid()}/skip", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert "cron+scheduling+not+installed" in resp.headers.get("location", "")


# ── Schedule run now ────────────────────────────────────────────────────


async def test_schedule_run_now_enqueues_job(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/run enqueues a job via the backend and returns 303.
    The schedule row and the actor_config row it reads are real rows."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(
        clean_pg_conn,
        schema,
        actor="test_actor",
        metadata='{"static_payload": {"x": 1}}',
    )
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema, backend=backend)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert len(backend.enqueue_calls) == 1


async def test_schedule_run_now_returns_404_when_not_found(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/run returns 404 when the schedule does not exist."""
    schema = module_pg_schema.schema_name
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema, backend=backend)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(f"/schedules/{new_uuid()}/run", data={"csrf_token": token})
    assert resp.status_code == 404


async def test_schedule_run_now_redirects_when_table_missing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/run redirects with error when cron_schedules
    is missing: the router points at a schema no migration has applied, so
    Postgres itself raises UndefinedTableError."""
    schema = module_pg_schema.schema_name
    unmigrated = f"unmigrated_{new_base62()}".lower()
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, unmigrated, backend=backend)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{new_uuid()}/run", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert "cron+scheduling+not+installed" in resp.headers.get("location", "")


async def test_schedule_run_now_redirects_on_payload_type_error(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/run redirects when the payload factory returns a
    non-dict type. The stored factory is a real row's text - os.getpid
    genuinely returns an int when the handler resolves and calls it."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(
        clean_pg_conn, schema, actor="test_actor", payload_factory="os.getpid"
    )
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema, backend=backend)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert "factory+returned+unexpected+type" in resp.headers.get("location", "")


async def test_schedule_run_now_redirects_on_payload_factory_error(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/run redirects when the payload factory import
    fails. The stored factory names a module no install provides - a row an
    operator can absolutely write (a typo'd dotted path), not an
    injection."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(
        clean_pg_conn, schema, actor="test_actor", payload_factory="nonexistent_pkg_xyz.func"
    )
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema, backend=backend)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert len(backend.enqueue_calls) == 0


async def test_schedule_run_now_redirects_when_actor_not_configured(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """POST /schedules/{id}/run redirects when the actor is not in actor_config."""
    schema = module_pg_schema.schema_name
    sid = await _seed_schedule(clean_pg_conn, schema, actor="unconfigured_actor")
    backend = StubBackend(job_row=_stub_job_row(new_uuid()))
    token = await _ops_csrf_token(module_pg_pool, schema)
    app = _ops_app(module_pg_pool, schema, backend=backend)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            f"/schedules/{sid}/run", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303
    assert "not+configured" in resp.headers.get("location", "")
    assert len(backend.enqueue_calls) == 0


# ── Rate limits page with registered primitives ─────────────────────────


async def test_rate_limits_page_with_registered_primitives(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """GET /rate-limits renders TokenBucket and SlidingWindow from the registry,
    with the PG-persisted state row the acquisition path wrote merged in."""
    from taskq.ratelimit.sliding_window import SlidingWindow
    from taskq.ratelimit.token_bucket import TokenBucket

    clean_rl_registry.register(
        TokenBucket("api:tb", capacity=10, refill_per_second=1, backend="memory")
    )
    clean_rl_registry.register(
        SlidingWindow(
            "api:sw", limit=5, window=timedelta(seconds=10), backend="memory", style="log"
        )
    )
    await _seed_rl_bucket(clean_pg_conn, module_pg_schema.schema_name, name="api:tb")
    app = _ops_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/rate-limits")
    assert resp.status_code == 200
    body = resp.text
    assert "api:tb" in body
    assert "api:sw" in body


async def test_rate_limits_page_table_missing(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """GET /rate-limits shows 'not installed' notice when rate_limit_buckets is
    missing: the router points at a schema no migration has applied, so the
    page's read raises UndefinedTableError for real."""
    from taskq.ratelimit.token_bucket import TokenBucket

    clean_rl_registry.register(
        TokenBucket("api:tb", capacity=10, refill_per_second=1, backend="memory")
    )
    unmigrated = f"unmigrated_{new_base62()}".lower()
    app = _ops_app(module_pg_pool, unmigrated)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/rate-limits")
    assert resp.status_code == 200
    assert "rate limiting not installed" in resp.text


async def test_rate_limits_page_with_pg_state_and_redis(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """GET /rate-limits renders PG state, live states, and PG-only buckets with
    Redis. Both bucket rows are real rows - the registry-backed one and a
    worker-published bucket this process's registry has never heard of."""
    from taskq.ratelimit.token_bucket import TokenBucket

    clean_rl_registry.register(
        TokenBucket("api:global", capacity=10, refill_per_second=1, backend="redis")
    )
    schema = module_pg_schema.schema_name
    await _seed_rl_bucket(clean_pg_conn, schema, name="api:global")
    await _seed_rl_bucket(clean_pg_conn, schema, name="orphan-bucket", state='{"tokens": 2}')

    class _FakeRedis(StubPipelinedRedis):
        async def hmget(self, key: object, fields: object) -> list[object]:
            return [None, None]

        async def ping(self) -> bool:
            return True

    app = _ops_app(module_pg_pool, schema, redis_client=_FakeRedis())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/rate-limits")
    assert resp.status_code == 200
    body = resp.text
    assert "api:global" in body
    assert "orphan-bucket" in body


async def test_rate_limits_page_shows_materialized_keyed_bucket(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """A lazily materialized keyed bucket (registered into the registry on
    first acquisition, long after worker startup) appears on the
    rate-limits admin page - an operator debugging a tenant throttle must
    see that a limiter exists. The buckets table is the real one, empty:
    nothing has published a row yet."""
    from pydantic import BaseModel

    from taskq.ratelimit.refs import KeyedRateLimitRef

    class _TenantPayload(BaseModel):
        tenant_id: str

    ref = KeyedRateLimitRef.typed(
        _TenantPayload,
        base_name="api-per-tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=5,
        refill_per_second=0.5,
        backend="memory",
    )
    # Materialize as the dispatch path does (pg_pool=None: no publish).
    await clean_rl_registry._resolve_rate_limit_name(  # pyright: ignore[reportPrivateUsage]
        ref, _TenantPayload(tenant_id="acme"), settings=None
    )
    try:
        app = _ops_app(module_pg_pool, module_pg_schema.schema_name)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            resp = await client.get("/rate-limits")
        assert resp.status_code == 200
        assert "api-per-tenant:acme" in resp.text
    finally:
        clean_rl_registry._keyed_rate_limit_last_used.pop(  # pyright: ignore[reportPrivateUsage]
            "api-per-tenant:acme", None
        )


async def test_rate_limits_page_fetches_redis_state_for_pg_only_keyed_buckets(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """Standalone topology: a keyed bucket the worker published to PG
    (absent from the admin process's registry) is included in the
    live-Redis state fetch, so its per-key token state is visible. The
    published row is a real row; the Redis read stays a pipelined stub - no
    PG sibling can own a Redis read."""
    schema = module_pg_schema.schema_name
    # The registry stays empty - the bucket exists only as a PG row.
    await _seed_rl_bucket(clean_pg_conn, schema, name="api-per-tenant:acme")

    fetched_keys: list[str] = []

    class _FakeRedis(StubPipelinedRedis):
        async def hmget(self, key: object, fields: object) -> list[object]:
            return [None, None]

        # The pipeline's execute() resolves queued reads through this
        # reader, so a key recorded here is a key the live-Redis fetch
        # actually read in its one round trip.
        async def hgetall(self, key: str) -> dict[str, str]:
            fetched_keys.append(str(key))
            return {}

        async def ping(self) -> bool:
            return True

    app = _ops_app(module_pg_pool, schema, redis_client=_FakeRedis())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/rate-limits")
    assert resp.status_code == 200
    assert "api-per-tenant:acme" in resp.text
    assert any("api-per-tenant:acme" in key for key in fetched_keys), (
        f"PG-only keyed bucket was not included in the live-Redis fetch: {fetched_keys}"
    )


# ── Rate limit reset ────────────────────────────────────────────────────


async def test_rate_limit_reset_forbidden_by_default(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """POST /rate-limits/{bucket}/reset returns 403 when allow_reset is False."""
    from taskq.ratelimit.token_bucket import TokenBucket

    clean_rl_registry.register(
        TokenBucket("api:tb", capacity=10, refill_per_second=1, backend="memory")
    )
    token = await _ops_csrf_token(module_pg_pool, module_pg_schema.schema_name)
    app = _ops_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post("/rate-limits/api:tb/reset", data={"csrf_token": token})
    assert resp.status_code == 403


async def test_rate_limit_reset_success_when_allowed(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    clean_rl_registry: Any,
) -> None:
    """POST /rate-limits/{bucket}/reset returns 303 when allow_reset is True."""
    from taskq.ratelimit.token_bucket import TokenBucket

    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_RATE_LIMIT_RESET", "true")
    clean_rl_registry.register(
        TokenBucket("api:tb", capacity=10, refill_per_second=1, backend="memory")
    )
    token = await _ops_csrf_token(module_pg_pool, module_pg_schema.schema_name)
    app = _ops_app(module_pg_pool, module_pg_schema.schema_name)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        client.cookies.set("taskq_csrf_token", token)
        resp = await client.post(
            "/rate-limits/api:tb/reset", data={"csrf_token": token}, follow_redirects=False
        )
    assert resp.status_code == 303


# ── Reservations page ───────────────────────────────────────────────────


async def test_reservations_page_with_configured_reservations(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """GET /reservations renders configured and PG-only reservation buckets.
    The slot rows are real rows - the configured reservation's slots live in
    the module schema the page filters the registry by, and the orphan
    bucket's rows exist with no registry primitive at all."""
    from taskq.ratelimit.reservation import ConcurrencyReservation

    schema = module_pg_schema.schema_name
    clean_rl_registry.register(
        ConcurrencyReservation("premium-api", slots=5, lease=timedelta(seconds=30), schema=schema)
    )
    await _seed_reservation_slots(clean_pg_conn, schema, bucket="premium-api", held=3, free=2)
    await _seed_reservation_slots(clean_pg_conn, schema, bucket="orphan-bucket", held=1, free=1)
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/reservations")
    assert resp.status_code == 200
    body = resp.text
    assert "premium-api" in body
    assert "orphan-bucket" in body
    # The counts are the real slots' roll-up: 3 held / 2 free of 5 for the
    # configured reservation, rendered in the held/free count chips.
    held_chip = re.search(r"bg-yellow-100 text-yellow-700[^>]*>(\d+)</span>", body)
    assert held_chip is not None and held_chip.group(1) == "3", (
        f"the held-slot count chip must carry the real held roll-up: {held_chip and held_chip.group(1)!r}"
    )
    free_chip = re.search(r"bg-green-100 text-green-700[^>]*>(\d+)</span>", body)
    assert free_chip is not None and free_chip.group(1) == "2", (
        f"the free-slot count chip must carry the real free roll-up: {free_chip and free_chip.group(1)!r}"
    )


async def test_reservations_page_does_not_offer_a_free_draining_slot_as_capacity(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """A free row marked draining is retired capacity, never an available slot.

    During a rolling deploy an older worker can release a marked row without
    deleting it, leaving exactly this persisted shape until the new leader
    reconciles it. The page's free count must agree with the acquire path.
    """
    schema = module_pg_schema.schema_name
    bucket = f"draining-orphan-{new_base62()}".lower()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, draining) VALUES ($1, 0, NULL, true)",
        bucket,
    )
    app = _ops_app(module_pg_pool, schema)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/reservations")

    assert resp.status_code == 200
    body = resp.text
    assert bucket in body
    free_chip = re.search(r"bg-red-100 text-red-700[^>]*>(\d+)</span>", body)
    assert free_chip is not None and free_chip.group(1) == "0", (
        "a free draining row was offered as acquirable capacity"
    )
    held_chip = re.search(r"bg-yellow-100 text-yellow-700[^>]*>(\d+)</span>", body)
    assert held_chip is not None and held_chip.group(1) == "1", (
        "held and free must remain complementary counts of the stored rows"
    )


async def test_reservations_page_names_a_root_coupled_run_hold(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A run-coupled hold (a whole run's exclusion) reads as what it is: the run
    id linked to the run page, its workflow and root status, and the hold's own
    acquisition age — never the page's `None`/`None` worker-lease shape. An
    ordinary worker-held slot in the same bucket keeps rendering as a job link."""
    schema = module_pg_schema.schema_name
    bucket = f"run-coupled-{new_base62()}".lower()
    run_id = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, step_key, metadata, max_attempts, retry_kind) "
        "VALUES ($1, 'wf', 'default', '{}'::jsonb, 'running', '__flow__', $2::jsonb, 1, "
        "'transient')",
        run_id,
        '{"workflow": "tenant_ingest"}',
    )
    now = datetime.now(UTC)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, lease_expires_at) "
        "VALUES ($1, 0, $2, NULL, $3, NULL)",
        bucket,
        run_id,
        now - timedelta(minutes=2),
    )
    worker_slot_job = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, lease_expires_at) "
        "VALUES ($1, 1, $2, $3, $4, $5)",
        bucket,
        worker_slot_job,
        new_uuid(),
        now,
        now + timedelta(seconds=30),
    )
    app = _ops_app(module_pg_pool, schema)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/reservations")

    assert resp.status_code == 200
    body = resp.text
    assert f"/workflows/{run_id}" in body, "the run-coupled hold is not linked to its run"
    assert f"/jobs/{run_id}" not in body, "a run-coupled hold was linked as a job"
    assert "tenant_ingest" in body
    assert "root running" in body
    assert "workflow run (root-coupled)" in body
    # The hold age is the acquired_at stamp rendered against the database clock.
    assert re.search(r"\d+ minutes? ago", body), "the hold's age never rendered"
    # The ordinary worker-held slot beside it is unchanged: a job link, its worker.
    assert f"/jobs/{worker_slot_job}" in body


async def test_reservations_page_excludes_tenant_partition_buckets(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The dynamic per-partition tenant buckets are absent from both reads.

    Admission materialises one bucket per admitted fairness key, so the
    namespace grows with tenants rather than with configuration. Listing it
    here would crowd the queue caps and user-declared reservations this page
    exists for off its bounded page (and put a held slot of a tenant partition
    in the held-slot listing). Partitions are inspected on the queue pages.
    """
    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.ratelimit.reservation import ConcurrencyReservation

    schema = module_pg_schema.schema_name
    rl_registry = RateLimitRegistry()
    rl_registry.register(
        ConcurrencyReservation("premium-api", slots=2, lease=timedelta(seconds=30), schema=schema)
    )
    await _seed_reservation_slots(clean_pg_conn, schema, bucket="premium-api", held=1, free=1)
    partition_bucket = queue_partition_bucket_name("tenants", normalize_fairness_key("acme"))
    rl_registry._install_partition_reservation(  # pyright: ignore[reportPrivateUsage]  # Why: seed the registry state admission publishes after its fenced slot write; the page's handling of that state is the behavior under test.
        ConcurrencyReservation(
            partition_bucket, slots=3, lease=timedelta(seconds=30), schema=schema, keyed=True
        )
    )
    assert partition_bucket in rl_registry.reservations, "the registry-driven case must be set up"
    await _seed_reservation_slots(clean_pg_conn, schema, bucket=partition_bucket, held=2, free=1)
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".reservation_slots SET keyed = true WHERE bucket_name = $1',  # Why: fixture-derived schema; keyed is the admission-materialised mark.
        partition_bucket,
    )
    app = _ops_app(module_pg_pool, schema, rate_limit_registry=rl_registry)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/reservations")

    assert resp.status_code == 200
    body = resp.text
    assert "premium-api" in body, "the user-declared reservation must still render"
    assert partition_bucket not in body, "a tenant partition bucket reached the bucket summary"
    assert partition_bucket.rsplit(":", 1)[-1][:12] not in body, (
        "a tenant partition's digest reached the page"
    )


# The declared-reservation population the page exists for, against a tenant
# partition population hundreds of times larger. The gap is what makes "walked
# the partition rows and discarded them" a categorical plan property rather
# than a timing measurement.
_DECLARED_BUCKETS = 6
_DECLARED_SLOTS = 4
_PARTITION_BUCKETS = 4_000
_PARTITION_SLOTS = 2
_NON_PARTITION_INDEX = "reservation_slots_non_partition_idx"


async def _seed_partition_heavy_slot_population(conn: asyncpg.Connection, schema: str) -> int:
    """Seed declared and tenant-partition slot rows; return the declared count.

    One declared bucket name sorts after the reserved partition namespace, so
    the corpus also covers the worst key order for an ordered read: an index
    that cannot skip the partition rows has to walk all of them to reach the
    last declared bucket.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index) '
        "SELECT 'declared_' || g::text, s FROM generate_series(1, $1::int) AS g "
        "CROSS JOIN generate_series(0, $2::int - 1) AS s",
        _DECLARED_BUCKETS - 1,
        _DECLARED_SLOTS,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".reservation_slots (bucket_name, slot_index) '
        "SELECT $1, s FROM generate_series(0, $2::int - 1) AS s",
        "webhooks",
        _DECLARED_SLOTS,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".reservation_slots '
        "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
        "lease_expires_at, keyed) "
        "SELECT $1 || 'tenants:' || md5(g::text), s, gen_random_uuid(), "
        "gen_random_uuid(), clock_timestamp(), "
        "clock_timestamp() + interval '10 minutes', true "
        "FROM generate_series(1, $2::int) AS g "
        "CROSS JOIN generate_series(0, $3::int - 1) AS s",
        QUEUE_PARTITION_CONCURRENCY_PREFIX,
        _PARTITION_BUCKETS,
        _PARTITION_SLOTS,
    )
    await conn.execute(f'VACUUM (ANALYZE) "{schema}".reservation_slots')
    return _DECLARED_BUCKETS * _DECLARED_SLOTS


async def _explain_reservations_read(conn: asyncpg.Connection, sql: str) -> dict[str, Any]:
    """EXPLAIN ANALYZE a rendered reservations statement into its root plan."""
    rows = await conn.fetch(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}")
    raw = rows[0]["QUERY PLAN"]
    document: Any = json.loads(raw) if isinstance(raw, str) else raw
    plan: dict[str, Any] = document[0]["Plan"]
    return plan


async def test_reservations_page_reads_stay_bounded_under_partition_load(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Both reservations-page reads seek the declared rows, never the partitions.

    The partition namespace grows with tenants rather than with configuration,
    so a page that renders at most 200 declared buckets must not pay for the
    tenant population it excludes. The exclusion is a complement predicate,
    and only a partial index keyed on the surviving rows turns it into an
    index condition; with a plain key-space walk every view reads and discards
    each partition row as a post-scan filter.
    """
    schema = module_pg_schema.schema_name
    declared_rows = await _seed_partition_heavy_slot_population(clean_pg_conn, schema)

    for read_name, sql in (
        ("bucket summary", _RESERVATIONS_SQL),
        ("held slots", _HELD_SLOTS_SQL),
    ):
        plan = await _explain_reservations_read(clean_pg_conn, sql.format(schema=schema))
        slot_nodes = [node for node in plan_nodes(plan) if node.relation == "reservation_slots"]
        assert slot_nodes, f"the {read_name} read plans no reservation_slots access at all"
        examined = sum((node.rows + node.rows_removed) * node.loops for node in slot_nodes)
        assert examined <= declared_rows, (
            f"the {read_name} read examined {examined:.0f} reservation_slots rows to "
            f"render {declared_rows} declared slots: the read walks the tenant "
            "partition rows it excludes, so its cost grows with tenant cardinality. "
            f"Nodes: {[(n.label, n.rows, n.rows_removed, n.loops) for n in slot_nodes]}"
        )
        index_names = {
            str(node.get("Index Name"))
            for node in plan_tree(plan)
            if node.get("Relation Name") == "reservation_slots"
        }
        assert _NON_PARTITION_INDEX in index_names, (
            f"the {read_name} read is not served by {_NON_PARTITION_INDEX} "
            f"(indexes: {sorted(index_names)}): the statement must repeat the "
            "index's partial predicate verbatim to be served by it"
        )


async def test_reservations_page_table_missing(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
) -> None:
    """GET /reservations shows 'not installed' notice when reservation_slots is
    missing: the router points at a schema no migration has applied, so the
    page's read raises UndefinedTableError for real."""
    from taskq.ratelimit.reservation import ConcurrencyReservation

    clean_rl_registry.register(
        ConcurrencyReservation(
            "premium-api",
            slots=5,
            lease=timedelta(seconds=30),
            schema=f"unmigrated_{new_base62()}".lower(),
        )
    )
    unmigrated = f"unmigrated_{new_base62()}".lower()
    app = _ops_app(module_pg_pool, unmigrated)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/reservations")
    assert resp.status_code == 200
    assert "reservations not installed" in resp.text


# ── A degraded page never looks like an empty healthy one ─────────────────


async def test_rate_limits_page_reports_a_failed_live_peek(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    clean_rl_registry: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the live peek across the registry fails, the page says so - a
    warning naming the error type, and a visible degraded notice - rather
    than rendering every bucket with no live state as if none were busy.
    The broken peek is fault injection (a broker failure mid-request); the
    page's PG read is the real pool's."""
    from taskq.ratelimit.token_bucket import TokenBucket

    clean_rl_registry.register(
        TokenBucket("api:tb", capacity=10, refill_per_second=1, backend="postgres")
    )

    async def _broken_peek(*_: object, **__: object) -> dict[str, object]:
        raise ConnectionResetError("pg gone")

    monkeypatch.setattr(clean_rl_registry, "peek_all", _broken_peek)
    app = _ops_app(module_pg_pool, module_pg_schema.schema_name)
    with structlog.testing.capture_logs() as logs:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            resp = await client.get("/rate-limits")
    assert resp.status_code == 200
    assert "live state unavailable" in resp.text.lower()
    assert "ConnectionResetError" in resp.text
    entry = next(e for e in logs if e["event"] == "ratelimit-peek-all-failed")
    assert entry["log_level"] == "warning"
    assert entry["error_type"] == "ConnectionResetError"


async def test_reservations_page_reports_a_failed_slot_sync(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
    clean_rl_registry: Any,
) -> None:
    """A slot sync that fails leaves the page on the rows it read before
    the sync, and says so: a warning with the error type and a visible
    degraded notice, never a silently stale table. The failed sync is fault
    injection (a wedged store the timeout must cut); the rows read before
    it are the real table's."""
    from taskq.ratelimit.reservation import ConcurrencyReservation

    schema = module_pg_schema.schema_name
    clean_rl_registry.register(
        ConcurrencyReservation("premium-api", slots=5, lease=timedelta(seconds=30), schema=schema)
    )

    async def _broken_sync(*_: object, **__: object) -> None:
        raise TimeoutError

    monkeypatch.setattr("taskq.ratelimit.reservation.sync_slots", _broken_sync)
    await _seed_reservation_slots(clean_pg_conn, schema, bucket="premium-api", held=2, free=3)
    app = _ops_app(module_pg_pool, schema)
    with structlog.testing.capture_logs() as logs:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            resp = await client.get("/reservations")
    assert resp.status_code == 200
    assert "slot sync failed" in resp.text.lower()
    assert "TimeoutError" in resp.text
    entry = next(e for e in logs if e["event"] == "reservation-sync-failed")
    assert entry["log_level"] == "warning"
    assert entry["error_type"] == "TimeoutError"

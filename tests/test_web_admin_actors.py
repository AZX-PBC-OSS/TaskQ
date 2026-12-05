"""Tests for the admin UI actors page and deregister route.

Follows the pattern of tests/test_web_admin_integration.py: a per-test
asyncpg pool on the module's migrated schema, a FastAPI app built via
create_router + setup_admin_state + include_router, and httpx.AsyncClient
with ASGITransport.

CSRF uses the synchronizer-token pattern: GET sets the taskq_csrf_token
cookie; POST must include it as the csrf_token form field.
"""

from typing import Any

import asyncpg
import httpx
import pytest

pytest.importorskip("fastapi", reason="requires taskq[fastapi]")
from fastapi import FastAPI

import taskq.web.admin.actors as actors_module
from taskq.actor_config import ActorConfig
from taskq.backend._dispatch import QueueState, QueueStateCache
from taskq.testing.fixtures import ModulePgSchema
from taskq.web.admin import create_router, setup_admin_state
from taskq.web.admin._audit import record_admin_action
from taskq.worker.startup import sync_actor_config
from tests.web_admin._fixtures import get_csrf_then_post as _get_csrf_then_post

pytestmark = [pytest.mark.fastapi]

pytestmark = [pytest.mark.asyncio, pytest.mark.integration]


def _make_admin_app(
    pool: asyncpg.Pool,
    schema: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    admin_actions_enabled: bool,
) -> FastAPI:
    # setenv must precede create_router - it calls TaskQSettings.load() internally
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true" if admin_actions_enabled else "false")
    # TASKQ_ADMIN_UI_SECURE_COOKIES=false because httpx, like a browser, will not
    # store a Secure cookie delivered over http://testserver; with the production
    # default the CSRF cookie never reaches the jar and every POST here 403s.
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    bundle = create_router(pool, schema=schema, base_path="/admin")
    app = FastAPI()
    setup_admin_state(app, bundle)
    app.include_router(bundle.router, prefix="/admin")
    return app


async def _seed_actor_config(
    conn: asyncpg.Connection,
    schema: str,
    actor: str,
    queue: str = "default",
) -> None:
    await sync_actor_config(
        conn,
        [ActorConfig(actor=actor, max_concurrent=1, queue=queue)],
        schema=schema,
    )


async def test_actors_stats_include_live_terminal_rows_and_respect_the_window(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The actors-page failure view counts the live terminal population,
    not the archive alone: a terminal row stays in ``jobs`` for its
    whole prune retention before the prune sweep moves it, so an
    archive-only read shows a clean actor for exactly as long as its
    fresh failures matter most. the stale-failure bullet, pinned
    end-to-end: the fresh failure renders on the page and in the stats
    JSON at the default and in a 24h window, and the window bound
    excludes the older archived row.
    """
    from taskq._ids import new_uuid

    schema = module_pg_schema.schema_name
    actor = "live-fire-actor"
    # A fresh live failed row (still inside its prune retention) and an
    # older archived succeeded row for the same actor.
    live_failed = new_uuid()
    archived_succeeded = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # Why: schema is a test-fixture identifier, validated by the fixtures upstream.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, "
        " started_at, finished_at, error_class, error_message) "
        f"VALUES ($1, $2, 'default', '{{}}'::jsonb, 'failed'::\"{schema}\".job_status, "
        "3, 'transient', clock_timestamp() - interval '4 seconds', "
        "clock_timestamp(), 'ValueError', 'boom')",
        live_failed,
        actor,
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs_archive '  # Why: schema is a test-fixture identifier, validated by the fixtures upstream.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, "
        " started_at, finished_at, archived_at, expire_at) "
        f"VALUES ($1, $2, 'default', '{{}}'::jsonb, 'succeeded'::\"{schema}\".job_status, "
        "3, 'transient', clock_timestamp() - interval '3 days 10 seconds', "
        "clock_timestamp() - interval '3 days', clock_timestamp(), "
        "clock_timestamp() + interval '30 days')",
        archived_succeeded,
        actor,
    )

    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        all_time = await client.get("/admin/api/history/stats")
        windowed = await client.get("/admin/api/history/stats?window=24h")
        page_all = await client.get("/admin/actors")
        page_window = await client.get("/admin/actors?window=24h")

    assert all_time.status_code == 200
    assert windowed.status_code == 200
    all_time_rows = [r for r in all_time.json()["actors"] if r["actor"] == actor]
    windowed_rows = [r for r in windowed.json()["actors"] if r["actor"] == actor]
    assert len(all_time_rows) == 1
    assert len(windowed_rows) == 1

    # All-time: both rows, the live failure and the archived success.
    assert all_time_rows[0]["total"] == 2
    assert all_time_rows[0]["failed"] == 1
    assert all_time_rows[0]["succeeded"] == 1
    assert all_time_rows[0]["last_error_class"] == "ValueError"
    # The 24h window keeps the fresh live failure and drops the archived
    # row: the bound applies to both sides of the union.
    assert windowed_rows[0]["total"] == 1
    assert windowed_rows[0]["failed"] == 1
    assert windowed_rows[0]["succeeded"] == 0
    assert windowed_rows[0]["last_error_class"] == "ValueError"

    # The page renders the fresh failure in both views, the exact
    # regression an archive-only read had: the 24h view of a crashing
    # actor showed nothing until the prune moved the rows.
    assert page_all.status_code == 200
    assert "live-fire-actor" in page_all.text
    assert "ValueError" in page_all.text
    assert "1 (50.0%)" in page_all.text, "all-time view: 1 failure of 2 total"
    assert page_window.status_code == 200
    assert "live-fire-actor" in page_window.text
    assert "ValueError" in page_window.text
    assert "1 (100.0%)" in page_window.text, "24h view: 1 failure of 1 total"


async def test_actors_page_rejects_unknown_window(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown window value is a clean 400, not a silent all-time read."""
    schema = module_pg_schema.schema_name
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/admin/actors?window=ludicrous")

    assert resp.status_code == 400
    assert "ludicrous" in resp.text


async def test_actors_page_lists_actor_config_rows(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "test-actor-1", queue="default")
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/admin/actors")

    assert resp.status_code == 200
    assert "test-actor-1" in resp.text
    assert "default" in resp.text


async def test_actors_page_shows_deregister_form(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "button-actor", queue="default")
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/admin/actors")

    assert resp.status_code == 200
    # Targeted assertions - check for the specific form action and form fields,
    # not just the word "Deregister" which could appear anywhere.
    assert 'action="/admin/actors/button-actor/deregister"' in resp.text
    assert 'name="force"' in resp.text
    assert 'name="purge_queue"' in resp.text


async def test_deregister_route_returns_403_when_admin_actions_disabled(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "disabled-actor", queue="default")
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=False)

    resp = await _get_csrf_then_post(
        app, "/admin/actors", "/admin/actors/disabled-actor/deregister"
    )

    assert resp.status_code == 403
    count = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".actor_config WHERE actor = $1',
        "disabled-actor",
    )
    assert count == 1


async def test_deregister_route_succeeds_for_clean_actor(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "clean-deregister-actor", queue="default")
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(
        app, "/admin/actors", "/admin/actors/clean-deregister-actor/deregister"
    )

    assert resp.status_code == 303
    assert "/actors" in resp.headers["location"]

    count = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".actor_config WHERE actor = $1',
        "clean-deregister-actor",
    )
    assert count == 0


async def test_deregister_route_returns_409_when_actor_has_active_jobs(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST deregister with an active job returns 409 Conflict."""
    from taskq._ids import new_uuid

    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "blocked-actor", queue="default")
    # Insert a pending job so force=False deregistration refuses.
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, retry_kind) '
        f"VALUES ($1, 'blocked-actor', 'default', '{{}}'::jsonb, 'pending'::\"{schema}\".job_status, 3, 'transient')",
        new_uuid(),
    )
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(app, "/admin/actors", "/admin/actors/blocked-actor/deregister")

    assert resp.status_code == 409
    assert "non-terminal" in resp.text
    # Row must still exist - deregistration was refused.
    count = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".actor_config WHERE actor = $1',
        "blocked-actor",
    )
    assert count == 1


async def test_deregister_route_with_force_cancels_pending_job(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST deregister with force=true cancels pending jobs through the admin route."""
    from taskq._ids import new_job_id

    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "force-admin-actor", queue="default")
    job_id = new_job_id()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, status, max_attempts, retry_kind) '
        f"VALUES ($1, 'force-admin-actor', 'default', '{{}}'::jsonb, 'pending'::\"{schema}\".job_status, 3, 'transient')",
        job_id,
    )
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(
        app,
        "/admin/actors",
        "/admin/actors/force-admin-actor/deregister",
        data={"force": "true"},
    )

    assert resp.status_code == 303
    # Job should be cancelled
    status = await clean_pg_conn.fetchval(
        f'SELECT status::text FROM "{schema}".jobs WHERE id = $1', job_id
    )
    assert status == "cancelled"
    # Actor config should be gone
    count = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".actor_config WHERE actor = $1', "force-admin-actor"
    )
    assert count == 0


async def test_deregister_route_returns_404_for_unknown_actor(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST deregister for a non-existent actor returns 404, not 409."""
    schema = module_pg_schema.schema_name
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(
        app, "/admin/actors", "/admin/actors/nonexistent-actor/deregister"
    )

    assert resp.status_code == 404
    assert "no stored actor_config row" in resp.text


async def test_deregister_route_rejects_a_nul_in_the_actor_name_with_400(
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A %00 in the path's actor name is a clean 400, not the asyncpg
    22021 (CharacterNotInRepertoireError) 500 the text bind raises."""
    schema = module_pg_schema.schema_name
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(app, "/admin/actors", "/admin/actors/bad%00name/deregister")

    assert resp.status_code == 400
    assert "NUL" in resp.text


async def test_actors_page_shows_notice_after_deregister(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /actors?notice=... renders the notice banner."""
    schema = module_pg_schema.schema_name
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/admin/actors?notice=deregistered")

    assert resp.status_code == 200
    assert "Actor deregistered successfully" in resp.text
    # The notice should be in a styled banner div, not just in the page somewhere
    assert "bg-green" in resp.text


async def test_deregister_route_returns_409_for_enabled_schedules(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST deregister with an enabled schedule returns 409 Conflict."""
    from taskq._ids import new_uuid

    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "sched-409-actor", queue="default")
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".cron_schedules (id, actor, cron_expr, enabled, next_fire_at) '
        f"VALUES ($1, 'sched-409-actor', '*/5 * * * *', true, now())",
        new_uuid(),
    )
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(
        app, "/admin/actors", "/admin/actors/sched-409-actor/deregister"
    )

    assert resp.status_code == 409
    assert "enabled cron schedule" in resp.text
    count = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".actor_config WHERE actor = $1',
        "sched-409-actor",
    )
    assert count == 1


async def test_deregister_route_with_purge_queue_deletes_queue_and_invalidates_mode(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The outer audit transaction cannot leave a stale mode refill behind."""
    schema = module_pg_schema.schema_name
    queue = "admin-purge-queue"
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2)',
        queue,
        "round_robin",
    )
    await _seed_actor_config(clean_pg_conn, schema, "admin-purge-actor", queue=queue)
    cache = QueueStateCache()
    cache.store({queue: QueueState(mode="round_robin", paused=False)})

    # The route's outer transaction commits after deregister_actor's inner
    # one. Refill while recording the audit to model a resolve that landed in
    # that window; the route's post-commit invalidation must discard it.
    async def record_and_refill(
        conn: asyncpg.Connection,
        *,
        schema: str,
        principal: Any,
        action: str,
        target_type: str,
        target_id: str,
        reason: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        await record_admin_action(
            conn,
            schema=schema,
            principal=principal,
            action=action,
            target_type=target_type,
            target_id=target_id,
            reason=reason,
            detail=detail,
        )
        cache.store({queue: QueueState(mode="round_robin", paused=False)})

    monkeypatch.setattr(actors_module, "record_admin_action", record_and_refill)
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    resp = await _get_csrf_then_post(
        app,
        "/admin/actors",
        "/admin/actors/admin-purge-actor/deregister",
        data={"purge_queue": "true"},
    )

    assert resp.status_code == 303
    queue_count = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".queues WHERE name = $1',
        queue,
    )
    assert queue_count == 0
    assert cache.resolved_states([queue]) is None, (
        "the outer transaction's commit must invalidate a state refilled "
        "after deregister_actor's inner transaction ended"
    )


async def test_deregister_route_returns_403_without_csrf_token(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST without CSRF token returns 403."""
    schema = module_pg_schema.schema_name
    await _seed_actor_config(clean_pg_conn, schema, "csrf-test-actor", queue="default")
    app = _make_admin_app(module_pg_pool, schema, monkeypatch, admin_actions_enabled=True)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.post("/admin/actors/csrf-test-actor/deregister")

    assert resp.status_code == 403

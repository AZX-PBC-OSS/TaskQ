"""Integration parity tests for the admin run-now fire path (real PG).

Run-now (``POST /schedules/{id}/run``) is a fire path for a schedule: it
resolves the schedule's payload and enqueues a job for its actor.  The
docs (``docs/guides/cron.md``) state that cron fires honor the actor's
``max_pending`` cap exactly like client enqueues, and every other fire
path stamps ``metadata["cron_schedule_id"]`` provenance (the tick's
``_plan_fire`` does; the twin-coverage walk and per-schedule attribution
read it back).  Run-now did neither: it passed ``max_pending=None`` (the
single-enqueue path enforces only the CARRIED cap, so the operator's
stored ``actor_config.max_pending`` was silently bypassed) and an empty
metadata dict (the job was unattributable to its schedule).

These pins drive the real FastAPI route against a real Postgres schema
through httpx's ASGI transport (one event loop for the pool and the app,
no TestClient loop split).

The actor-defaults pins cover the third stored field family the same way: a
run-now fire stamps the stored `default_priority` and `actor_tags` even when
the router carries no `actor_fire_policies` mapping (the standalone Admin UI
deployment), and falls back to the declaration when the columns are NULL.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from uuid import UUID

import asyncpg
import httpx
import pytest

from taskq._fire_policy import ActorFirePolicyLike, project_actor_fire_policy
from taskq.actor import actor
from taskq.actor_config import actor_config_from_ref
from taskq.cron import _factory_cache
from taskq.testing.actor import EmptyPayload
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.startup import sync_actor_config

from .test_rt_cron_harness import (
    cron_settings,
    pool_backend,
    seed_schedule,
    server_hour_floor,
)

pytestmark = pytest.mark.integration

_ACTOR = "rt_runnow_actor"


@pytest.fixture(autouse=True)
def _dev_env(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture consumed implicitly by the test runner via parameter injection.
    """The web_admin suite's env (its autouse is path-gated to that directory)."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")


@asynccontextmanager
async def _admin_client(
    module_pg_schema: ModulePgSchema,
    *,
    actor_fire_policies: Mapping[str, ActorFirePolicyLike] | None = None,
) -> AsyncGenerator[httpx.AsyncClient]:
    """The admin app wired to a real pool and a real pool-backed backend."""
    settings = cron_settings(module_pg_schema.schema_name)
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn)
    try:
        from fastapi import FastAPI

        from taskq.web.admin import create_router, setup_admin_state

        backend = pool_backend(settings, pool)
        bundle = create_router(
            pool,
            schema=module_pg_schema.schema_name,
            backend=backend,
            actor_fire_policies=actor_fire_policies,
        )
        app = FastAPI()
        setup_admin_state(app, bundle)
        app.include_router(bundle.router)
        transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver", follow_redirects=False
        ) as client:
            await client.get("/queues")  # arms the CSRF cookie
            yield client
    finally:
        await pool.close()


async def _run_now(client: httpx.AsyncClient, schedule_id: UUID) -> httpx.Response:
    token = client.cookies.get("taskq_csrf_token", "")
    return await client.post(f"/schedules/{schedule_id}/run", data={"csrf_token": token})


def _declared_fire_policies() -> dict[str, ActorFirePolicyLike]:
    """The real producer of a fire policy: one ``@actor(...)`` declaration
    projected the way the worker bootstrap wires its registry."""

    @actor(name=_ACTOR, singleton=True, priority=5, tags=["declared"])
    async def declared(payload: EmptyPayload) -> None:
        pass

    return {_ACTOR: project_actor_fire_policy(declared)}


async def _seed_runnow_schedule(
    conn: asyncpg.Connection,
    schema: str,
    *,
    max_pending: int | None = None,
    default_priority: int | None = None,
    actor_tags: tuple[str, ...] | None = None,
) -> UUID:
    """One schedule on an actor whose stored row (if any) has *max_pending*,
    *default_priority* and *actor_tags*."""
    await conn.execute(
        f'INSERT INTO "{schema}".actor_config '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "(actor, queue, max_attempts, retry_kind, max_pending, default_priority, actor_tags) "
        "VALUES ($1, 'rt_queue', 5, 'transient', $2, $3, $4)",
        _ACTOR,
        max_pending,
        default_priority,
        None if actor_tags is None else list(actor_tags),
    )
    return await _seed_due_runnow_schedule(conn, schema)


async def _seed_due_runnow_schedule(conn: asyncpg.Connection, schema: str) -> UUID:
    """One due run-now schedule for :data:`_ACTOR`, whose actor_config row the
    caller has already produced (a boot sync or a direct INSERT)."""
    due = await server_hour_floor(conn)
    return await seed_schedule(
        conn,
        schema,
        actor=_ACTOR,
        name="runnow",
        cron_expr="0 * * * *",
        next_fire_at=due,
    )


class TestRunNowMaxPendingParity:
    """The stored ``actor_config.max_pending`` cap bounds run-now too."""

    async def test_run_now_respects_the_stored_max_pending_cap(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """A stored cap of 0 (the emergency drain) refuses run-now.

        The client enqueue path and the cron tick both honor the stored
        cap (resolved over the registry literal); run-now resolved
        nothing, so before the fix an operator pressing run-now during a
        drain landed a job past their own cap.
        """
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(clean_pg_conn, schema, max_pending=0)
        async with _admin_client(module_pg_schema) as client:
            resp = await _run_now(client, schedule_id)
        assert resp.status_code == 303, f"run-now must redirect, got {resp.status_code}"
        assert "max_pending" in resp.headers.get("location", ""), (
            f"the redirect must name the cap refusal, got {resp.headers.get('location')!r}"
        )
        jobs = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            _ACTOR,
        )
        assert jobs == 0, f"the drain cap must keep run-now from landing a job, got {jobs}"

    async def test_run_now_within_cap_fires_normally(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """No stored cap: run-now still fires (guard against overfix)."""
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(clean_pg_conn, schema, max_pending=None)
        async with _admin_client(module_pg_schema) as client:
            resp = await _run_now(client, schedule_id)
        assert resp.status_code == 303
        assert "error" not in resp.headers.get("location", "")
        job = await clean_pg_conn.fetchrow(
            f"SELECT queue, max_attempts, metadata->>'cron_schedule_id' AS provenance "  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            f'FROM "{schema}".jobs WHERE actor = $1',
            _ACTOR,
        )
        assert job is not None, "run-now must land exactly one job"
        assert job["queue"] == "rt_queue"
        assert job["max_attempts"] == 5


class TestRunNowActorDefaults:
    """Run-now stamps the actor's enqueue defaults from the stored row.

    A standalone Admin UI deployment has no actor registry to project, so the
    row workers synced is its only source for priority and tags; and where
    the row holds a value it is authoritative over the declaration, exactly
    as it is for every other stored column a fire inherits.
    """

    async def test_run_now_uses_stored_actor_defaults_without_a_registry(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """No `actor_fire_policies` mapping: the fire still lands with the
        stored priority and tags instead of the enqueue defaults."""
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(
            clean_pg_conn,
            schema,
            default_priority=6,
            actor_tags=("nightly", "billing"),
        )
        async with _admin_client(module_pg_schema) as client:
            resp = await _run_now(client, schedule_id)

        assert resp.status_code == 303
        assert "error" not in resp.headers.get("location", "")
        job = await clean_pg_conn.fetchrow(
            f'SELECT priority, tags FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            _ACTOR,
        )
        assert job is not None, "run-now must land exactly one job"
        assert job["priority"] == 6
        assert job["tags"] == ["nightly", "billing"]

    async def test_run_now_carries_the_worker_synced_defaults_when_the_router_has_no_registry(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The assembled path: one real declaration, written by the real boot
        sync, is the only source a registry-less run-now has, and the fired job
        carries it.

        No ``actor_fire_policies`` mapping reaches the router here, so the row
        the worker boot synced is the only place the defaults can come from. A
        fire that ignored it would land priority 0 with no tags.
        """
        schema = module_pg_schema.schema_name

        @actor(name=_ACTOR, queue="rt_queue", priority=4, tags=["billing", "nightly"])
        async def synced(payload: EmptyPayload) -> None:
            pass

        await sync_actor_config(clean_pg_conn, [actor_config_from_ref(synced)], schema=schema)
        schedule_id = await _seed_due_runnow_schedule(clean_pg_conn, schema)

        async with _admin_client(module_pg_schema) as client:
            resp = await _run_now(client, schedule_id)

        assert resp.status_code == 303
        assert "error" not in resp.headers.get("location", "")
        job = await clean_pg_conn.fetchrow(
            f"SELECT priority, tags, metadata->>'cron_schedule_id' AS provenance "  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            f'FROM "{schema}".jobs WHERE actor = $1',
            _ACTOR,
        )
        assert job is not None, "run-now must land exactly one job"
        assert job["priority"] == 4
        assert job["tags"] == ["billing", "nightly"]
        assert job["provenance"] == str(schedule_id)

    async def test_run_now_of_a_singleton_actor_stamps_the_stored_defaults(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """With a registry wired the two sources cover disjoint fields: the
        singleton stamp comes from the declaration, priority and tags from the
        stored row, and both land on the one fired job."""
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(
            clean_pg_conn, schema, default_priority=6, actor_tags=("nightly",)
        )
        async with _admin_client(
            module_pg_schema, actor_fire_policies=_declared_fire_policies()
        ) as client:
            resp = await _run_now(client, schedule_id)

        assert resp.status_code == 303
        job = await clean_pg_conn.fetchrow(
            f"SELECT priority, tags, metadata->>'singleton' AS singleton "  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            f'FROM "{schema}".jobs WHERE actor = $1',
            _ACTOR,
        )
        assert job is not None
        assert job["priority"] == 6
        assert job["tags"] == ["nightly"]
        assert job["singleton"] == "true"

    async def test_run_now_with_null_stored_defaults_uses_the_declared_policy(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The other half of the precedence: a row that predates the defaults
        sync keeps the declaration's priority and tags."""
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(clean_pg_conn, schema)
        async with _admin_client(
            module_pg_schema, actor_fire_policies=_declared_fire_policies()
        ) as client:
            resp = await _run_now(client, schedule_id)

        assert resp.status_code == 303
        job = await clean_pg_conn.fetchrow(
            f'SELECT priority, tags FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            _ACTOR,
        )
        assert job is not None
        assert job["priority"] == 5
        assert job["tags"] == ["declared"]

    async def test_run_now_stored_zero_priority_and_empty_tags_win_over_the_policy(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """Stored ``0`` and ``()`` are answers, not absences: an operator who
        reset an actor's defaults must not have the declaration silently
        reinstated by the fire path."""
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(
            clean_pg_conn, schema, default_priority=0, actor_tags=()
        )
        async with _admin_client(
            module_pg_schema, actor_fire_policies=_declared_fire_policies()
        ) as client:
            resp = await _run_now(client, schedule_id)

        assert resp.status_code == 303
        job = await clean_pg_conn.fetchrow(
            f'SELECT priority, tags FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            _ACTOR,
        )
        assert job is not None
        assert job["priority"] == 0
        assert job["tags"] == []


class TestRunNowProvenance:
    """A run-now job is attributable to its schedule."""

    async def test_run_now_stamps_cron_schedule_id_provenance(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
    ) -> None:
        """The job's metadata carries ``cron_schedule_id`` like every other
        fire of a schedule: the tick stamps it (``_plan_fire``), the
        ``allof`` twin-coverage walk scopes delivered instants by it, and
        per-schedule attribution reads it.  An empty metadata dict made
        the run-now job invisible to all three.
        """
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(clean_pg_conn, schema, max_pending=None)
        async with _admin_client(module_pg_schema) as client:
            resp = await _run_now(client, schedule_id)
        assert resp.status_code == 303
        provenance = await clean_pg_conn.fetchval(
            f"SELECT metadata->>'cron_schedule_id' FROM \"{schema}\".jobs "  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            "WHERE actor = $1",
            _ACTOR,
        )
        assert provenance == str(schedule_id), (
            f"the run-now job must carry its schedule id as provenance, got {provenance!r}"
        )


class TestRunNowRacingDisable:
    """The enabled pre-check is a pre-check: the write arbiter is the
    enqueue, which carries no schedule conjunct to filter on."""

    async def test_disable_committing_during_payload_resolution_lets_the_fire_land_once(
        self,
        clean_pg_conn: asyncpg.Connection,
        module_pg_schema: ModulePgSchema,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Deterministic interleave: the run-now request resolves a payload
        factory that parks until a disable has committed on a second
        connection.  Same contract as the tick's in-flight fire (pinned in
        ``test_rt_cron_disable_fire_race.py``): the fire lands exactly
        once and the disable survives - run-now writes nothing to the
        schedule row, so there is even less to resurrect.
        """
        schema = module_pg_schema.schema_name
        schedule_id = await _seed_runnow_schedule(clean_pg_conn, schema, max_pending=None)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".cron_schedules SET payload_factory = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
            schedule_id,
            "tests.test_rt_runnow_fire_parity.wedge_factory",
        )

        entered = asyncio.Event()
        gate = asyncio.Event()

        async def wedge_factory() -> dict[str, object]:
            entered.set()
            await gate.wait()
            return {"wedged": True}

        monkeypatch.setitem(
            _factory_cache, "tests.test_rt_runnow_fire_parity.wedge_factory", wedge_factory
        )

        async with _admin_client(module_pg_schema) as client:
            request = asyncio.create_task(_run_now(client, schedule_id))
            await asyncio.wait_for(entered.wait(), timeout=10)

            operator = await asyncpg.connect(module_pg_schema.pg_dsn)
            try:
                await operator.execute(
                    f'UPDATE "{schema}".cron_schedules SET enabled = false WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
                    schedule_id,
                )
            finally:
                await operator.close()
            gate.set()
            resp = await asyncio.wait_for(request, timeout=10)

        assert resp.status_code == 303
        assert "error" not in resp.headers.get("location", "")
        jobs = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; actor is $-bound.
            _ACTOR,
        )
        assert jobs == 1, f"the in-flight run-now fire lands exactly once, got {jobs}"
        enabled = await clean_pg_conn.fetchval(
            f'SELECT enabled FROM "{schema}".cron_schedules WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; id is $-bound.
            schedule_id,
        )
        assert enabled is False, "the disable must survive the in-flight run-now"

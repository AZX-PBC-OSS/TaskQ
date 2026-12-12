"""Behavioural tests for the actor-seeding and real-dispatch test helpers.

``seed_actors``/``reset_schema`` accept :class:`~taskq.actor.ActorRef` entries,
so an ``@actor(queue="billing")`` ref seeds its declared queue without
hand-written SQL, and ``enqueue_and_dispatch_pg`` records the queue its worker
row consumes. The assembled test at the end drives the DI harness, actor
seeding, real dispatch, and the OTel meter as one flow over PostgreSQL.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq.actor import actor
from taskq.di import ProviderRegistry, Scope
from taskq.testing import (
    create_pending_job,
    di_test_harness,
    enqueue_and_dispatch_memory,
    enqueue_and_dispatch_pg,
    reset_schema,
    seed_actors,
    truncate_schema,
    wait_for_condition,
    wait_for_job_status,
)
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend


class DispatchPayload(BaseModel):
    key: str = "value"


class DispatchBudget:
    """LOOP-scoped provider the assembled actor receives, recording its work."""

    def __init__(self) -> None:
        self.handled: list[DispatchPayload] = []


@actor(name="billing_actor", queue="billing")
async def billing_actor(payload: DispatchPayload) -> None:
    """Billing-queue actor. Never executed here: only its declared queue is under test."""
    del payload


@actor(name="di_billing_actor", queue="billing_di")
async def di_billing_actor(payload: DispatchPayload, budget: DispatchBudget) -> None:
    """Billing-queue actor that needs one DI provider."""
    budget.handled.append(payload)


class _NoSqlConn:
    """Connection double that fails on any attribute access.

    Proves the invalid-input checks raise before the helper issues SQL.
    """

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"unexpected DB call: {name}")


async def _actor_config_rows(conn: asyncpg.Connection, schema: str) -> list[tuple[str, str]]:
    rows = await conn.fetch(
        f'SELECT actor, queue FROM "{schema}".actor_config ORDER BY actor'  # noqa: S608  # Why: validated fixture schema identifier; no values interpolated.
    )
    return [(str(row["actor"]), str(row["queue"])) for row in rows]


@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
@pytest.mark.parametrize(
    ("actors", "match"),
    [
        pytest.param("billing", "not a single str", id="bare-str"),
        pytest.param(b"billing", "not a single bytes", id="bare-bytes"),
    ],
)
async def test_actor_seeding_helpers_reject_invalid_actor_arguments_before_any_sql(
    helper: Callable[..., Awaitable[None]],
    actors: object,
    match: str,
) -> None:
    conn: Any = _NoSqlConn()
    with pytest.raises(TypeError, match=match):
        await helper(conn, "valid_schema", actors=actors)


@pytest.mark.parametrize(
    "helper",
    [seed_actors, reset_schema],
    ids=["seed_actors", "reset_schema"],
)
async def test_actor_seeding_helpers_reject_conflicting_queues_for_one_actor_before_any_sql(
    helper: Callable[..., Awaitable[None]],
) -> None:
    conn: Any = _NoSqlConn()
    with pytest.raises(ValueError, match=r"billing_actor.*conflicting queues"):
        await helper(conn, "valid_schema", actors=[billing_actor, billing_actor.name])


async def test_enqueue_and_dispatch_memory_keeps_the_requested_retry_kind(
    memory_jobs: InMemoryBackend,
) -> None:
    job_id, worker_id = await enqueue_and_dispatch_memory(
        memory_jobs, queue="billing", retry_kind="indefinite"
    )

    row = await memory_jobs.get(job_id)
    assert row is not None
    assert row.retry_kind == "indefinite"
    assert row.queue == "billing"
    assert row.status == "running"
    assert row.locked_by_worker == worker_id


@pytest.mark.integration
async def test_seed_actors_seeds_actor_ref_queues_alongside_default_named_actors(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await truncate_schema(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: validated fixture schema identifier.
        "keep_me",
        "custom_q",
    )

    await seed_actors(
        clean_pg_conn,
        schema,
        actors=["plain_actor", billing_actor, billing_actor, "keep_me"],
    )

    assert await _actor_config_rows(clean_pg_conn, schema) == [
        ("billing_actor", "billing"),
        ("keep_me", "custom_q"),
        ("plain_actor", "default"),
    ]


@pytest.mark.integration
async def test_reset_schema_seeds_actor_ref_queues_after_truncating(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await create_pending_job(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".actor_config (actor, queue) VALUES ($1, $2)',  # noqa: S608  # Why: validated fixture schema identifier.
        "stale_actor",
        "custom_q",
    )

    await reset_schema(clean_pg_conn, schema, actors=[billing_actor, "plain_actor"])

    jobs_remaining = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert jobs_remaining == 0
    assert await _actor_config_rows(clean_pg_conn, schema) == [
        ("billing_actor", "billing"),
        ("plain_actor", "default"),
    ]


@pytest.mark.integration
async def test_reset_schema_with_no_actors_truncates_and_seeds_nothing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    await seed_actors(clean_pg_conn, schema, actors=["stale_actor"])
    await create_pending_job(clean_pg_conn, schema)

    await reset_schema(clean_pg_conn, schema, actors=[])

    jobs_remaining = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs'  # noqa: S608  # Why: validated fixture schema identifier.
    )
    assert jobs_remaining == 0
    assert await _actor_config_rows(clean_pg_conn, schema) == []


@pytest.mark.integration
async def test_enqueue_and_dispatch_pg_registers_its_worker_on_the_dispatched_queue(
    clean_jobs_app: JobsApp,
) -> None:
    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name
    async with deps.worker_pool.acquire() as conn:
        await seed_actors(conn, schema, actors=[billing_actor])

    job_id, worker_id = await enqueue_and_dispatch_pg(
        backend, actor=billing_actor.name, queue=billing_actor.queue
    )

    async with deps.worker_pool.acquire() as conn:
        worker_row = await conn.fetchrow(
            f'SELECT queues FROM "{schema}".workers WHERE id = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            worker_id,
        )
        job_row = await conn.fetchrow(
            f'SELECT queue, status, locked_by_worker FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: validated fixture schema identifier.
            job_id,
        )

    assert worker_row is not None
    assert list(worker_row["queues"]) == ["billing"]
    assert job_row is not None
    assert job_row["queue"] == "billing"
    assert job_row["status"] == "running"
    assert job_row["locked_by_worker"] == worker_id


@pytest.mark.integration
async def test_the_testing_utilities_assemble_over_real_postgres_otel_and_di(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One flow through all four testing slices, each at its real boundary.

    A custom-queue actor is resolved from a real scope chain
    (``di_test_harness``), seeded as an ``ActorRef`` (``seed_actors``), claimed
    by a worker bound to its queue (``enqueue_and_dispatch_pg``), observed on
    the production instruments (``setup_meter``), and confirmed through the
    bounded waits. An optional extra is skipped inside the body rather than at
    module scope so the rest of this file still collects without it.
    """
    pytest.importorskip("opentelemetry.sdk")

    from taskq.testing.otel import histogram_points, setup_meter

    deps, backend = clean_jobs_app
    schema = deps.settings.schema_name

    budget = DispatchBudget()
    registry = ProviderRegistry()
    registry.register_value(DispatchBudget, Scope.LOOP, budget)

    async with di_test_harness(registry, actors=[di_billing_actor]) as harness:
        kwargs = await harness.resolve(di_billing_actor)
        assert kwargs == {"budget": budget}
        await di_billing_actor(DispatchPayload(key="resolved"), **kwargs)
    assert [payload.key for payload in budget.handled] == ["resolved"]

    reader = setup_meter(monkeypatch)

    async with deps.worker_pool.acquire() as conn:
        await seed_actors(conn, schema, actors=[di_billing_actor])

    job_id, worker_id = await enqueue_and_dispatch_pg(
        backend, actor=di_billing_actor.name, queue=di_billing_actor.queue
    )

    row = await wait_for_job_status(backend, job_id, "running")
    assert row.queue == di_billing_actor.queue
    assert row.locked_by_worker == worker_id
    await wait_for_condition(
        lambda: bool(histogram_points(reader, "taskq.dispatch.pool_acquire_duration")),
        description="the claim recorded its dispatcher pool-acquire duration",
    )

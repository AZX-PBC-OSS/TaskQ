"""Behavioural tests for the one-job dispatch helpers and assembled testing stack.

``enqueue_and_dispatch_memory`` and ``enqueue_and_dispatch_pg`` enqueue and
claim a job through each backend's real dispatch path, recording the worker's
queue and surfacing a clear diagnostic if PostgreSQL's ``actor_config``
prerequisite is missing. The assembled test at the end drives the DI harness,
actor seeding, real dispatch, and the OTel meter as one flow over PostgreSQL.
"""

from __future__ import annotations

import pytest
from pydantic import BaseModel

from taskq.actor import actor
from taskq.di import ProviderRegistry, Scope
from taskq.testing import (
    di_test_harness,
    enqueue_and_dispatch_memory,
    enqueue_and_dispatch_pg,
    seed_actors,
    wait_for_condition,
    wait_for_job_status,
)
from taskq.testing.fixtures import JobsApp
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
async def test_enqueue_and_dispatch_pg_reports_missing_actor_config_with_seeding_hint(
    clean_jobs_app: JobsApp,
) -> None:
    """When actor_config has no row for the actor, the claim returns 0 rows
    and the helper fails naming the actor, queue, count, and seed_actors."""
    _, backend = clean_jobs_app

    with pytest.raises(
        AssertionError,
        match=(
            r"actor 'unseeded_billing_actor'.*queue 'billing'.*got 0 dispatched"
            r".*actor_config.*seed_actors"
        ),
    ):
        await enqueue_and_dispatch_pg(
            backend,
            actor="unseeded_billing_actor",
            queue="billing",
        )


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

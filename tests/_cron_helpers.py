"""Shared test support helpers for cron convergence, bulk drain, and bootstrap suites."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import asyncpg
import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

from taskq.backend._protocol import Backend, ScheduleRecord
from taskq.backend.postgres import PostgresBackend
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.deps import WorkerDeps

START_TIME = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

PARITY_BACKEND_PARAMS: tuple[object, ...] = (
    "in_memory",
    pytest.param("postgres", marks=pytest.mark.integration),
)


def make_parity_backend(request: pytest.FixtureRequest) -> Backend:
    """Build either an in-memory backend or the module-scoped PostgreSQL backend.

    Used by schedule parity fixtures so the ``in_memory`` leg always runs in the
    fast unit tier while the ``postgres`` leg reuses ``clean_jobs_app`` without
    re-migrating per test.
    """
    if request.param == "in_memory":
        return InMemoryBackend(clock=FakeClock(START_TIME))
    clean_jobs_app: JobsApp = request.getfixturevalue("clean_jobs_app")
    return clean_jobs_app.backend


async def cleanup_tasks(tasks: Sequence[asyncio.Task[Any]]) -> None:
    """Cancel and await spawned tasks so none are orphaned when a barrier raises."""
    for task in tasks:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task


def worker_deps_for(settings: WorkerSettings, pool: asyncpg.Pool) -> WorkerDeps:
    """Build the minimal ``WorkerDeps`` graph shared by cron bootstrap/recovery tests."""
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


async def fetch_schedule(
    backend: Backend,
    actor: str,
    name: str = "",
) -> ScheduleRecord:
    """Return the unique schedule matching ``(actor, name)``."""
    rows = [r for r in await backend.list_schedules(actor=actor) if r.name == name]
    assert len(rows) == 1, f"expected 1 schedule for ({actor!r}, {name!r}), got {len(rows)}"
    return rows[0]


def counter_points(
    reader: InMemoryMetricReader,
    metric_name: str,
) -> list[tuple[dict[str, object], int]]:
    """Collect ``(attributes, int_value)`` points for a counter metric."""
    data = reader.get_metrics_data()
    if data is None:
        return []
    return [
        (dict(p.attributes or {}), int(p.value))
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics
        if m.name == metric_name
        for p in m.data.data_points
        if isinstance(p, NumberDataPoint)
    ]


def now_for_backend(backend: Backend) -> datetime:
    """Return a current timestamp in *backend*'s clock domain."""
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()
    return datetime.now(UTC)


async def authoritative_now(backend: Backend) -> datetime:
    """Return the backend's authoritative clock timestamp."""
    if isinstance(backend, InMemoryBackend):
        return backend._clock.now()
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        now = await conn.fetchval("SELECT clock_timestamp()")
    assert isinstance(now, datetime)
    return now


async def seed_last_fired_at(backend: Backend, schedule_id: UUID, ts: datetime) -> None:
    """Stamp ``last_fired_at`` directly on a stored schedule for parity checks."""
    if isinstance(backend, InMemoryBackend):
        backend._schedules[schedule_id] = backend._schedules[schedule_id].model_copy(
            update={"last_fired_at": ts}
        )
        return
    assert isinstance(backend, PostgresBackend)
    async with backend._worker_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{backend._schema_name}".cron_schedules SET last_fired_at = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a validated test-fixture identifier; values are $-bound.
            schedule_id,
            ts,
        )

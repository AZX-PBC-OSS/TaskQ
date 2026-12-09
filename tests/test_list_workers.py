"""Behavioural tests for ``Backend.list_workers`` where no worker registry exists.

The backends that keep no worker registry must fail clear rather than answer,
every face must validate its bounds before touching a connection, and the two
client faces must reach the backend read. The Postgres implementation and its
real-engine oracles live in ``tests/test_list_workers_pg.py``.
"""

from __future__ import annotations

import math
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import WorkerFleetSummary, WorkerInfo
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client import JobsClient, TaskQ
from taskq.exceptions import ClientNotOpenError, SchemaNotMigratedError
from taskq.testing import FakeBackend, FakeClock, InMemoryBackend

_NOW = datetime(2026, 1, 1, tzinfo=UTC)


async def test_in_memory_list_workers_fails_clear() -> None:
    """No worker registry means no answer, not an empty fleet.

    An empty snapshot is indistinguishable from a healthy fleet whose workers
    are all reported stale, which is exactly the failure this seam refuses to
    fabricate.
    """
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with pytest.raises(
        NotImplementedError, match="list_workers requires a Postgres-backed worker registry"
    ):
        await backend.list_workers()


_INVALID_BOUNDS = [
    {"liveness_seconds": 0},
    {"liveness_seconds": -5},
    {"liveness_seconds": True},
    {"liveness_seconds": 1.5},
    {"limit": 0},
    {"limit": -1},
    {"limit": True},
    {"limit": 1.5},
    {"timeout": 0},
    {"timeout": -1},
    {"timeout": math.inf},
    {"timeout": math.nan},
    {"timeout": True},
]
_INVALID_BOUND_IDS = [
    "liveness_zero",
    "liveness_negative",
    "liveness_bool",
    "liveness_float",
    "limit_zero",
    "limit_negative",
    "limit_bool",
    "limit_float",
    "timeout_zero",
    "timeout_negative",
    "timeout_inf",
    "timeout_nan",
    "timeout_bool",
]


@pytest.mark.parametrize("bounds", _INVALID_BOUNDS, ids=_INVALID_BOUND_IDS)
async def test_in_memory_list_workers_rejects_invalid_bounds(
    bounds: dict[str, object],
) -> None:
    """A bad request is refused as ``ValueError`` here too, so a caller sees the
    same boundary contract whichever backend is behind the client."""
    backend = InMemoryBackend(clock=FakeClock(_NOW))

    with pytest.raises(ValueError):
        await backend.list_workers(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


class _RefusingPool:
    """Pool stand-in that fails loudly if the read touches it at all."""

    def acquire(self, *_: object, **__: object) -> object:
        raise AssertionError("list_workers acquired a connection before validating its bounds")

    async def close(self) -> None:
        raise AssertionError("list_workers closed the pool")


class _BackendDeps:
    """The minimal deps surface ``PostgresBackend`` reads at construction."""

    def __init__(self, pool: object) -> None:
        self.settings = SimpleNamespace(schema_name="taskq")
        self.worker_pool = pool
        self.heartbeat_pool = pool
        self.dispatcher_pool = None


def _postgres_backend(pool: object) -> PostgresBackend:
    return PostgresBackend(
        _BackendDeps(pool),  # pyright: ignore[reportArgumentType]  # Why: the protocol double declares exactly the fields this constructor reads.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=5),
        cleanup_grace_period=timedelta(seconds=5),
    )


@pytest.mark.parametrize("bounds", _INVALID_BOUNDS, ids=_INVALID_BOUND_IDS)
async def test_postgres_list_workers_rejects_invalid_bounds_before_pool_checkout(
    bounds: dict[str, object],
) -> None:
    """Postgres validation runs before the pool is touched, so a rejected
    request cannot leak or park a connection."""
    backend = _postgres_backend(_RefusingPool())

    with pytest.raises(ValueError):
        await backend.list_workers(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


def test_worker_fleet_dtos_are_frozen_with_immutable_sequences() -> None:
    """The snapshot is a value: neither the summary nor a worker row can be
    mutated after the read, and the collections are tuples rather than lists a
    caller could append to."""
    worker = WorkerInfo(
        worker_id=new_uuid(),
        hostname="worker-a",
        pid=1234,
        queues=("default",),
        started_at=_NOW,
        last_seen_at=_NOW,
        last_seen_age_seconds=0.0,
        is_alive=True,
        is_leader=False,
        running_jobs=2,
        worker_label=None,
    )
    summary = WorkerFleetSummary(
        captured_at=_NOW,
        workers=(worker,),
        active_count=1,
        stale_count=0,
        has_live_leader=False,
        liveness_window_seconds=30,
        truncated=False,
    )

    assert isinstance(summary.workers, tuple)
    assert isinstance(worker.queues, tuple)
    with pytest.raises(FrozenInstanceError):
        summary.active_count = 2  # type: ignore[misc]  # Why: the immutability refusal is the assertion.
    with pytest.raises(FrozenInstanceError):
        worker.is_alive = False  # type: ignore[misc]  # Why: the immutability refusal is the assertion.


async def test_jobs_client_list_workers_wires_the_backend_read() -> None:
    """``JobsClient`` reaches the backend and returns its snapshot, echoing the
    caller's liveness window."""
    client = JobsClient(FakeBackend())

    summary = await client.list_workers(liveness_seconds=15, limit=10, timeout=2.0)

    assert summary.workers == ()
    assert summary.active_count == 0
    assert summary.stale_count == 0
    assert summary.has_live_leader is False
    assert summary.liveness_window_seconds == 15
    assert summary.truncated is False


async def test_jobs_client_list_workers_translates_a_missing_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pre-worker-registry schema is reported as the actionable setup error,
    with the driver's error preserved as the cause."""
    backend = FakeBackend()

    async def missing_schema(**_: object) -> WorkerFleetSummary:
        raise asyncpg.exceptions.UndefinedTableError('relation "taskq.workers" does not exist')

    monkeypatch.setattr(backend, "list_workers", missing_schema)
    client = JobsClient(backend)

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await client.list_workers()

    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)


async def test_taskq_list_workers_requires_an_open_client() -> None:
    taskq = TaskQ(dsn="postgresql://localhost/taskq")

    with pytest.raises(ClientNotOpenError):
        await taskq.list_workers()

"""Static conformance of ``Backend`` and ``Clock`` implementations under pyright and ty.

Run:  uv run --no-sync python tests/typeprobe/_gate.py

``Backend`` and ``Clock`` are the structural ports every backend and clock
consumer programs against: the production ``PostgresBackend``/``SystemClock``
pair and the test-double ``InMemoryBackend``/``FakeClock`` pair must both
satisfy them statically, so a protocol drift breaks the implementations here
rather than at every injection site. The unit-test suite cannot hold this line
— the root pyproject's ``tests`` executionEnvironment sets
``reportArgumentType = false``, which mutes exactly these checks — so the
conformance assignments live here, where the typeprobe's strict config re-arms
them on both pinned checkers.
"""

from __future__ import annotations

from uuid import UUID

from taskq.backend import Backend
from taskq.backend._protocol import EnqueueArgs, JobRow, ScheduleDisabledBy, ScheduleRecord
from taskq.backend.clock import Clock, SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend


def accepts_backend(backend: Backend) -> None:
    """A backend consumer's injection point: anything satisfying the protocol is accepted."""
    _ = backend


async def enqueue_accepts_acquire_timeout(backend: Backend, args: EnqueueArgs) -> JobRow:
    """The protocol's enqueue carries the optional keyword-only checkout bound."""
    return await backend.enqueue(args, acquire_timeout=1.5)


async def list_schedules_accepts_pagination_keywords(
    backend: Backend,
    *,
    cursor: UUID | str,
    disabled_by: ScheduleDisabledBy,
) -> list[ScheduleRecord]:
    """The protocol's schedule list carries the keyword-only pagination contract."""
    return await backend.list_schedules(
        actor="test_actor",
        enabled=True,
        disabled_by=disabled_by,
        limit=10,
        cursor=cursor,
    )


def reads_elapsed_time(clock: Clock) -> float:
    """A clock consumer: ``monotonic()`` is the protocol's elapsed-time seam."""
    return clock.monotonic()


def in_memory_backend_satisfies_backend(backend: InMemoryBackend) -> None:
    """The canonical unit-test backend fills a ``Backend`` parameter."""
    accepts_backend(backend)


def postgres_backend_satisfies_backend(backend: PostgresBackend) -> None:
    """The production backend fills a ``Backend`` parameter."""
    accepts_backend(backend)


def system_clock_satisfies_clock(clock: SystemClock) -> None:
    """The production clock fills a ``Clock`` parameter and drives ``monotonic()``."""
    reads_elapsed_time(clock)


def fake_clock_satisfies_clock(clock: FakeClock) -> None:
    """The test-double clock fills a ``Clock`` parameter and drives ``monotonic()``."""
    reads_elapsed_time(clock)

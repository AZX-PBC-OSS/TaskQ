"""Schedule ``next_fire_at`` must seed in the due-check's clock domain.

The cron loop's due-check is server-side (``next_fire_at <=
clock_timestamp()``) and its NORMAL path recomputes every subsequent
fire from the STORED fire time - only a miss beyond
``cron_catch_up_window`` re-anchors on the server clock. A Python-clock
seed therefore phase-shifts every fire for the schedule's LIFE whenever
|app↔DB skew| stays inside the catch-up window (default 1h): a
"03:00 daily" schedule fires persistently at 03:00±skew.

These tests shim ``taskq.client._jobs.datetime`` with a skewed app clock
(the repo's skew-injection pattern - cf. ``_SkewedCronDatetime`` in
test_cron_integration.py, TI9-TI12) and drive the REAL public client
methods. The persisted ``next_fire_at`` must be anchored to the server
clock (pool-backed clients) or the client's injected Clock (in-memory
clients) - never to the skewed Python clock.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from typing import ClassVar
from uuid import UUID

import pytest
import structlog.testing

import taskq.client._jobs as jobs_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import (
    ScheduleConvergenceResult,
    ScheduleCreateArgs,
    ScheduleDisabledBy,
    ScheduleRecord,
    ScheduleUpdateArgs,
)
from taskq.client import JobsClient
from taskq.cron import compute_next_fire_after
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend

# 12:01 - the next */5 fire from the server clock is 12:05; from the
# app clock skewed +10m (12:11) it is 12:15. The two domains are
# distinguishable at a glance, which is the point.
_SERVER_NOW = datetime(2026, 1, 1, 12, 1, tzinfo=UTC)
_APP_SKEWED_NOW = _SERVER_NOW + timedelta(minutes=10)


class _FixedJobsDatetime:
    """Shim for ``taskq.client._jobs.datetime`` - ``now()`` returns a
    FIXED skewed app-clock time, so whichever clock domain seeded
    ``next_fire_at`` is observable in the persisted value."""

    def __init__(self, now: datetime) -> None:
        self._now = now

    def now(self, tz: object = None) -> datetime:
        return self._now


class _SkewedJobsDatetime:
    """Shim offsetting ``now()`` by *skew* off the real clock (the
    end-to-end PG variant, where the server clock is real)."""

    def __init__(self, skew: timedelta) -> None:
        self._skew = skew

    def now(self, tz: object = None) -> datetime:
        return datetime.now(tz if tz is not None else UTC) + self._skew


class _FakeConn:
    """Connection stand-in answering ``SELECT clock_timestamp()``."""

    def __init__(self, server_now: datetime) -> None:
        self._server_now = server_now
        self.queries: list[str] = []

    async def fetchval(self, sql: str, *args: object) -> datetime:
        self.queries.append(sql)
        return self._server_now


class _AcquireCtx:
    """``async with pool.acquire()`` context for the fake pool."""

    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> _AcquireCtx:
        # timeout is accepted to mirror asyncpg.Pool.acquire and ignored:
        # this stand-in hands out its one connection instantly, so there is
        # no wait for a bound to cut off.
        return _AcquireCtx(self._conn)


class _DualSurfaceAcquire:
    """asyncpg ``PoolAcquireContext`` in miniature: awaitable and a context
    manager. Production's raw-pool checkout takes the awaitable path; the
    context-manager surface models what asyncpg exposes."""

    def __init__(self, pool: _DualSurfacePool) -> None:
        self._pool = pool
        self._conn: _FakeConn | None = None

    def __await__(self) -> Generator[object, None, _FakeConn]:
        return self._acquire().__await__()

    async def _acquire(self) -> _FakeConn:
        self._conn = self._pool.conn
        self._pool.in_use = True
        self._pool.acquires += 1
        return self._conn

    async def __aenter__(self) -> _FakeConn:
        return await self

    async def __aexit__(self, *exc_info: object) -> bool:
        if self._conn is not None:
            # asyncpg's context-manager release passes no timeout.
            await self._pool.release(self._conn, timeout=None)
        return False


class _DualSurfacePool:
    """Pool stand-in exposing asyncpg's awaitable acquire and holder release."""

    def __init__(self, conn: _FakeConn, *, release_error: Exception | None = None) -> None:
        self.conn = conn
        self.release_error = release_error
        self.acquires = 0
        self.releases = 0
        self.in_use = False
        self.acquire_timeouts: list[float | None] = []
        self.release_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _DualSurfaceAcquire:
        self.acquire_timeouts.append(timeout)
        return _DualSurfaceAcquire(self)

    async def release(
        self,
        conn: _FakeConn,
        *,
        # Why: the parameter models asyncpg's Pool.release(timeout=...) signature: the bound-delivery channel under test, not a cancel scope.
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> None:
        assert conn is self.conn
        self.releases += 1
        self.release_timeouts.append(timeout)
        self.in_use = False
        if self.release_error is not None:
            raise self.release_error


class _WedgedAcquireCtx:
    """``async with pool.acquire()`` context whose enter never completes -
    the shape an exhausted or wedged asyncpg pool presents."""

    def __init__(self, timeout: float | None) -> None:
        self._timeout = timeout

    async def __aenter__(self) -> object:
        # Enforces the caller-supplied bound exactly as asyncpg.Pool._acquire
        # does, so a bounded checkout surfaces its TimeoutError from inside
        # the stand-in too; with no bound the wedge itself is unbounded.
        if self._timeout is None:
            await asyncio.sleep(3600)
        else:
            await asyncio.wait_for(asyncio.sleep(3600), timeout=self._timeout)
        raise AssertionError("unreachable")

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


class _WedgedPool:
    """Pool stand-in whose acquire never yields a connection."""

    def __init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _WedgedAcquireCtx:
        self.acquire_timeouts.append(timeout)
        return _WedgedAcquireCtx(timeout)


class _ColdConnectAcquireCtx:
    """``async with pool.acquire()`` context modeling a cold connection setup."""

    def __init__(self, pool: _ColdConnectPool, timeout: float | None) -> None:
        self._pool = pool
        self._timeout = timeout
        self._acquired = False

    async def __aenter__(self) -> _FakeConn:
        self._pool.connect_started.set()
        if self._timeout is not None:
            await asyncio.wait_for(self._pool.connect_ready.wait(), timeout=self._timeout)
        else:
            await self._pool.connect_ready.wait()
        self._pool.size = 1
        self._pool.in_use = True
        self._pool.acquires += 1
        self._acquired = True
        return self._pool.conn

    async def __aexit__(self, *exc_info: object) -> bool:
        if self._acquired:
            self._pool.in_use = False
            self._pool.releases += 1
        return False


class _ColdConnectPool:
    """Cold pool stand-in whose first connect awaits a gate.

    ``acquire()`` opens a new connection rather than waiting on an
    exhausted pool, and records the forwarded acquire budget so tests can
    assert the bound directly.
    """

    def __init__(self, conn: _FakeConn) -> None:
        self.conn = conn
        self.connect_started = asyncio.Event()
        self.connect_ready = asyncio.Event()
        self.size = 0
        self.in_use = False
        self.acquires = 0
        self.releases = 0
        self.acquire_timeouts: list[float | None] = []

    def get_idle_size(self) -> int:
        return self.size - (1 if self.in_use else 0)

    def acquire(self, *, timeout: float | None = None) -> _ColdConnectAcquireCtx:
        self.acquire_timeouts.append(timeout)
        return _ColdConnectAcquireCtx(self, timeout)


class _HungQueryConn(_FakeConn):
    """Connection stand-in whose clock read never completes - a live
    connection wedged on the query itself, past a prompt acquire."""

    def __init__(self) -> None:
        super().__init__(_SERVER_NOW)
        self.query_started = asyncio.Event()

    async def fetchval(self, sql: str, *args: object) -> datetime:
        self.query_started.set()
        await asyncio.sleep(3600)
        raise AssertionError("unreachable")


class _FailingQueryConn(_FakeConn):
    """Connection stand-in whose clock read fails after a prompt acquire."""

    async def fetchval(self, sql: str, *args: object) -> datetime:
        self.queries.append(sql)
        raise RuntimeError("clock read failed")


class _TimeoutQueryConn(_FakeConn):
    """Connection stand-in whose clock read raises the driver's own
    TimeoutError before the local query budget expires, the shape a
    caller-supplied pool with a shorter command_timeout produces."""

    async def fetchval(self, sql: str, *args: object) -> datetime:
        self.queries.append(sql)
        raise TimeoutError("driver command timeout")


class _DriverTimeoutAcquireCtx:
    """Acquire context raising the driver's own TimeoutError immediately,
    the shape a caller-supplied pool with a shorter connect timeout
    produces before the local acquire budget expires."""

    async def __aenter__(self) -> object:
        raise TimeoutError("driver connect timeout")

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


class _DriverTimeoutPool:
    """Pool stand-in whose acquire raises TimeoutError before the local
    acquire budget expires, recording the forwarded budget."""

    def __init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _DriverTimeoutAcquireCtx:
        self.acquire_timeouts.append(timeout)
        return _DriverTimeoutAcquireCtx()


class _FakePgBackend:
    """Pool-backed stand-in driving the REAL JobsClient schedule path.

    Exposes ``worker_pool`` - the attribute shape JobsClient probes for
    its server-clock read - and records every create/update args it
    receives, so the test asserts on the value that would be persisted.
    Only the schedule surface the client touches is implemented.
    """

    supports_transactional_simulation: ClassVar[bool] = False

    def __init__(self, server_now: datetime) -> None:
        self.conn = _FakeConn(server_now)
        self.worker_pool = _FakePool(self.conn)
        self.created: list[ScheduleCreateArgs] = []
        self.updated: list[tuple[UUID, ScheduleUpdateArgs]] = []
        self._schedule_id = new_uuid()
        self._records: dict[UUID, ScheduleRecord] = {}

    async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord:
        self.created.append(args)
        record = ScheduleRecord(
            id=self._schedule_id,
            actor=args.actor,
            name=args.name,
            cron_expr=args.cron_expr,
            timezone=args.timezone,
            dst_strategy=args.dst_strategy,
            payload_factory=args.payload_factory,
            identity_key=args.identity_key,
            enabled=args.enabled,
            last_fired_at=None,
            last_fire_error=None,
            consecutive_failures=0,
            next_fire_at=args.next_fire_at,
            metadata=dict(args.metadata),
        )
        self._records[record.id] = record
        return record

    async def converge_schedule(self, args: ScheduleCreateArgs) -> ScheduleConvergenceResult:
        record = await self.create_schedule(args)
        return ScheduleConvergenceResult(schedule=record, created=True)

    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> list[ScheduleRecord]:
        return list(self._records.values())

    async def update_schedule(
        self,
        schedule_id: UUID,
        args: ScheduleUpdateArgs,
    ) -> ScheduleRecord:
        self.updated.append((schedule_id, args))
        existing = self._records[schedule_id]
        record = existing.model_copy(
            update={
                "cron_expr": args.cron_expr or existing.cron_expr,
                "next_fire_at": args.next_fire_at or existing.next_fire_at,
            }
        )
        self._records[schedule_id] = record
        return record


def _expected(expr: str, after: datetime) -> datetime:
    return compute_next_fire_after(expr, "UTC", after)[0]


async def test_create_schedule_surfaces_bounded_error_when_pool_wedges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pool whose acquire never completes must surface a CLEAR timeout
    error within the connect budget, not hang ``create_schedule``
    indefinitely.

    ``_schedule_seed_now`` bounds its pool checkout at the connect
    budget: asyncpg acquire has no default timeout, so a
    wedged/exhausted pool would block schedule creation forever. On
    timeout the error must be explicit and name the acquire phase,
    because silently falling back to the client clock would reintroduce
    the clock-skew domain mixing the server-clock seed exists to
    eliminate.
    """
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _WedgedPool()
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: deliberately wedged pool shape - the connection (and thus the server clock) is never reached.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "DEFAULT_PG_CONNECT_TIMEOUT", 0.05)

    with pytest.raises(
        TimeoutError,
        match=r"schedule seed clock read timed out.*waiting for a pool connection",
    ):
        # Hang-guard, deliberately above the shrunk connect budget: without
        # the bound this await blocks forever and the guard's bare
        # TimeoutError fails the match - exactly the failure this test
        # exists to catch. With the bound, the acquire always fires first.
        await asyncio.wait_for(client.create_schedule("wedged_actor", "*/5 * * * *"), timeout=5.0)

    assert pool.acquire_timeouts == [0.05], (
        "the resolved connect budget must reach the pool's acquire call"
    )


@pytest.mark.parametrize("operation", ["create_schedule", "converge_schedule"])
async def test_cold_connect_slower_than_schedule_seed_query_budget_seeds_from_server_clock(
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    """A cold pool connection whose setup outlasts the shrunk schedule-seed
    query budget must still finish connecting (the query budget starts only
    after acquire), seed ``next_fire_at`` from ``SELECT clock_timestamp()``,
    and release the connection.
    """
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _ColdConnectPool(backend.conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a cold pool stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "_SCHEDULE_SEED_QUERY_TIMEOUT", 0.05)
    monkeypatch.setattr(jobs_mod, "DEFAULT_PG_CONNECT_TIMEOUT", 2.0)
    monkeypatch.setattr(jobs_mod, "datetime", _FixedJobsDatetime(_APP_SKEWED_NOW))

    coro = (
        client.create_schedule("cold_actor", "*/5 * * * *")
        if operation == "create_schedule"
        else client.converge_schedule("cold_actor", "*/5 * * * *")
    )
    task = asyncio.create_task(coro)
    try:
        await asyncio.wait_for(pool.connect_started.wait(), timeout=2.0)
        done, _pending = await asyncio.wait({task}, timeout=0.25)
        pool.connect_ready.set()
        outcome = await asyncio.wait_for(task, timeout=2.0)
    finally:
        pool.connect_ready.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert task not in done, (
        "cold connection setup must not trip the schedule-seed query timeout "
        "before the connection becomes ready"
    )
    expected_next_fire = _expected("*/5 * * * *", _SERVER_NOW)
    assert expected_next_fire != _expected("*/5 * * * *", _APP_SKEWED_NOW)
    assert backend.created, "the backend schedule write must have been reached"
    assert backend.created[0].next_fire_at == expected_next_fire
    next_fire_at = (
        outcome.schedule.next_fire_at
        if isinstance(outcome, ScheduleConvergenceResult)
        else outcome.next_fire_at
    )
    assert next_fire_at == expected_next_fire
    assert any("clock_timestamp()" in q for q in backend.conn.queries)
    assert pool.acquire_timeouts == [2.0], (
        "the connect budget, not the query budget, must bound the acquire"
    )
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.get_idle_size() == 1


async def test_custom_connect_budget_settings_override_the_module_default_on_cold_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settings-supplied ``pg_connect_timeout`` governs the seed
    checkout's acquire bound: a cold connect held past a shrunk module
    default but inside the settings budget must complete and seed from
    the server clock.
    """
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _ColdConnectPool(backend.conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a cold pool stand-in instead of the instant fake pool.
    settings = TaskQSettings.load_from_dict({"TASKQ_PG_CONNECT_TIMEOUT": "1.0"})
    client = JobsClient(backend, settings=settings)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "DEFAULT_PG_CONNECT_TIMEOUT", 0.05)
    monkeypatch.setattr(jobs_mod, "datetime", _FixedJobsDatetime(_APP_SKEWED_NOW))

    task = asyncio.create_task(client.create_schedule("custom_budget_actor", "*/5 * * * *"))
    try:
        await asyncio.wait_for(pool.connect_started.wait(), timeout=2.0)
        # The connect stays in flight past the shrunk module default (0.05s)
        # while fitting the settings-supplied budget (1.0s).
        done, _pending = await asyncio.wait({task}, timeout=0.3)
        pool.connect_ready.set()
        outcome = await asyncio.wait_for(task, timeout=2.0)
    finally:
        pool.connect_ready.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert task not in done, (
        "the acquire must run on the settings budget, not the module "
        "default: a cold connect inside the configured budget must not time out"
    )
    assert _expected("*/5 * * * *", _APP_SKEWED_NOW) != _expected("*/5 * * * *", _SERVER_NOW)
    assert backend.created, "the backend schedule write must have been reached"
    assert backend.created[0].next_fire_at == _expected("*/5 * * * *", _SERVER_NOW)
    assert outcome.next_fire_at == _expected("*/5 * * * *", _SERVER_NOW)
    assert pool.acquire_timeouts == [1.0], (
        "the settings connect budget must reach the pool's acquire call"
    )
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.get_idle_size() == 1


async def test_wedged_pool_times_out_at_the_settings_connect_budget() -> None:
    """A wedged pool under a settings-configured client surfaces the
    acquire-phase timeout at the SETTINGS budget, not the module
    default, and hands that budget to the pool's acquire."""
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _WedgedPool()
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: deliberately wedged pool shape - the connection (and thus the server clock) is never reached.
    settings = TaskQSettings.load_from_dict({"TASKQ_PG_CONNECT_TIMEOUT": "1.0"})
    # Why: the shipped settings floor is 1.0s; shrink the loaded value so the
    # wedged-pool test waits out the settings budget without a full second of
    # real time, while still exercising a settings-supplied budget distinct
    # from the module default.
    settings.pg_connect_timeout = 0.05
    client = JobsClient(backend, settings=settings)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.

    with pytest.raises(
        TimeoutError,
        match=r"schedule seed clock read timed out after 0\.05s waiting for a pool connection",
    ):
        # Hang-guard above the settings budget: a regression to the module
        # default (10s) parks the call and the guard's bare TimeoutError
        # fails the match.
        await asyncio.wait_for(
            client.create_schedule("wedged_settings_actor", "*/5 * * * *"), timeout=5.0
        )

    assert pool.acquire_timeouts == [0.05], (
        "the settings connect budget must reach the pool's acquire call"
    )


async def test_hung_clock_read_times_out_at_the_query_budget_and_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once the checkout is acquired, a clock read that hangs is cut off
    by the dedicated query budget with query-phase context, never falls
    back to the client clock, and deterministically releases the
    connection.
    """
    backend = _FakePgBackend(_SERVER_NOW)
    conn = _HungQueryConn()
    pool = _ColdConnectPool(conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a hung-query stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "_SCHEDULE_SEED_QUERY_TIMEOUT", 0.05)

    task = asyncio.create_task(client.create_schedule("hung_read_actor", "*/5 * * * *"))
    try:
        await asyncio.wait_for(pool.connect_started.wait(), timeout=2.0)
        pool.connect_ready.set()
        await asyncio.wait_for(conn.query_started.wait(), timeout=2.0)
        with pytest.raises(
            TimeoutError,
            match=r"schedule seed clock read timed out after 0\.05s executing SELECT clock_timestamp",
        ):
            # Hang-guard: without the query budget the hung read parks the
            # call and the guard's bare TimeoutError fails the match.
            await asyncio.wait_for(task, timeout=5.0)
    finally:
        pool.connect_ready.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert not backend.created, (
        "a timed-out seed must not reach the schedule write; falling back "
        "to the client clock would reintroduce clock-domain mixing"
    )
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.get_idle_size() == 1


async def test_cancelled_clock_read_propagates_cancellation_and_releases() -> None:
    """Cancelling the caller while the clock read is in flight propagates
    CancelledError (never masked as success or a timeout) and still
    releases the acquired connection.
    """
    backend = _FakePgBackend(_SERVER_NOW)
    conn = _HungQueryConn()
    pool = _ColdConnectPool(conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a hung-query stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.

    task = asyncio.create_task(client.create_schedule("cancelled_read_actor", "*/5 * * * *"))
    try:
        await asyncio.wait_for(pool.connect_started.wait(), timeout=2.0)
        pool.connect_ready.set()
        await asyncio.wait_for(conn.query_started.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        pool.connect_ready.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert not backend.created, "a cancelled seed must not reach the schedule write"
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.get_idle_size() == 1


async def test_failed_clock_read_propagates_error_and_releases() -> None:
    """A driver error from the clock read crosses unchanged, never reaches
    the schedule write, and still releases the acquired connection."""
    backend = _FakePgBackend(_SERVER_NOW)
    conn = _FailingQueryConn(_SERVER_NOW)
    pool = _ColdConnectPool(conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a failing-query stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    pool.connect_ready.set()

    with pytest.raises(RuntimeError, match="clock read failed"):
        await client.create_schedule("failed_read_actor", "*/5 * * * *")

    assert not backend.created
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.get_idle_size() == 1


async def test_driver_query_timeout_is_not_attributed_to_the_local_query_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A driver TimeoutError raised before the local query deadline expires
    must not be diagnosed as the local query budget elapsing."""
    backend = _FakePgBackend(_SERVER_NOW)
    conn = _TimeoutQueryConn(_SERVER_NOW)
    pool = _ColdConnectPool(conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a timeout-query stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    pool.connect_ready.set()
    monkeypatch.setattr(jobs_mod, "_SCHEDULE_SEED_QUERY_TIMEOUT", 5.0)

    with pytest.raises(
        TimeoutError,
        match=r"before the local 5\.0s query budget expired: the driver or pool raised TimeoutError",
    ) as exc_info:
        await client.create_schedule("driver_query_timeout_actor", "*/5 * * * *")

    assert isinstance(exc_info.value.__cause__, TimeoutError)
    assert not backend.created
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.get_idle_size() == 1


async def test_driver_acquire_timeout_is_not_attributed_to_the_local_connect_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A driver TimeoutError raised while acquiring before the local acquire
    deadline expires must not be diagnosed as the local connect budget elapsing."""
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _DriverTimeoutPool()
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a timeout-acquire stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "DEFAULT_PG_CONNECT_TIMEOUT", 5.0)

    with pytest.raises(
        TimeoutError,
        match=r"before the local 5\.0s connect budget expired: the driver or pool raised TimeoutError",
    ) as exc_info:
        await client.create_schedule("driver_acquire_timeout_actor", "*/5 * * * *")

    assert isinstance(exc_info.value.__cause__, TimeoutError)
    assert pool.acquire_timeouts == [5.0]
    assert not backend.created


async def test_raw_pool_checkout_releases_with_bounded_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The raw asyncpg checkout path (awaitable acquire + holder release)
    must release with :data:`_POOL_RELEASE_RESET_TIMEOUT_SECS`, leaving the
    connection idle."""
    from taskq import connections as connections_mod

    release_bound = 0.25
    monkeypatch.setattr(connections_mod, "_POOL_RELEASE_RESET_TIMEOUT_SECS", release_bound)
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _DualSurfacePool(backend.conn)
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a dual-surface pool stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "datetime", _FixedJobsDatetime(_APP_SKEWED_NOW))

    handle = await client.create_schedule("bounded_release_actor", "*/5 * * * *")

    expected_next_fire = _expected("*/5 * * * *", _SERVER_NOW)
    assert handle.next_fire_at == expected_next_fire
    assert backend.created[0].next_fire_at == expected_next_fire
    assert pool.acquires == 1
    assert pool.releases == 1
    assert pool.release_timeouts == [release_bound], (
        "the raw-pool release must carry the bounded reset timeout"
    )
    assert not pool.in_use


async def test_raw_pool_release_failure_does_not_mask_schedule_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A release failure is logged under the schedule-seed operation name
    and swallowed so the schedule creation still returns its outcome."""
    from taskq import connections as connections_mod

    release_bound = 0.25
    monkeypatch.setattr(connections_mod, "_POOL_RELEASE_RESET_TIMEOUT_SECS", release_bound)
    backend = _FakePgBackend(_SERVER_NOW)
    pool = _DualSurfacePool(backend.conn, release_error=RuntimeError("reset failed"))
    backend.worker_pool = pool  # pyright: ignore[reportAttributeAccessIssue, reportIncompatibleVariableOverride]  # Why: test exercises a dual-surface pool stand-in instead of the instant fake pool.
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    monkeypatch.setattr(jobs_mod, "datetime", _FixedJobsDatetime(_APP_SKEWED_NOW))

    with structlog.testing.capture_logs() as logs:
        handle = await client.create_schedule("release_failure_actor", "*/5 * * * *")

    expected_next_fire = _expected("*/5 * * * *", _SERVER_NOW)
    assert handle.next_fire_at == expected_next_fire
    assert backend.created[0].next_fire_at == expected_next_fire
    assert pool.releases == 1
    assert pool.release_timeouts == [release_bound]
    assert not pool.in_use
    warnings = [entry for entry in logs if entry.get("event") == "pool-release-failed"]
    assert len(warnings) == 1, "the swallowed release failure must be logged"
    assert warnings[0]["operation"] == "schedule_seed_clock"
    assert warnings[0]["kind"] == "pool_release_failed"


async def test_create_seeds_next_fire_from_server_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """create_schedule on a pool-backed client seeds ``next_fire_at``
    from the SERVER clock, not the (skewed) Python clock."""
    backend = _FakePgBackend(_SERVER_NOW)
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: deliberately not a full Backend - only the schedule surface the client touches is implemented, and the guardrails under test fire before any other backend call.
    monkeypatch.setattr(jobs_mod, "datetime", _FixedJobsDatetime(_APP_SKEWED_NOW))

    handle = await client.create_schedule("seeded_actor", "*/5 * * * *")

    assert _expected("*/5 * * * *", _APP_SKEWED_NOW) != _expected("*/5 * * * *", _SERVER_NOW), (
        "test precondition: the two clock domains must be distinguishable"
    )
    assert backend.created, "the backend create must have been reached"
    assert backend.created[0].next_fire_at == _expected("*/5 * * * *", _SERVER_NOW), (
        "the PERSISTED next_fire_at must be anchored to the server clock - "
        "a skewed app clock must not phase-shift the fire chain"
    )
    assert handle.next_fire_at == _expected("*/5 * * * *", _SERVER_NOW)
    assert any("clock_timestamp()" in q for q in backend.conn.queries), (
        "the server clock must actually have been read from the pool"
    )


async def test_update_delegates_seed_clock_to_backend_without_scanning() -> None:
    """update_schedule delegates next_fire_at recomputation to the backend
    without calling list_schedules() or reading the seed clock client-side."""
    backend = _FakePgBackend(_SERVER_NOW)
    client = JobsClient(backend)  # type: ignore[arg-type]  # Why: see test_create_seeds_next_fire_from_server_clock.
    handle = await client.create_schedule("seeded_actor", "0 3 * * *")
    queries_after_create = len(backend.conn.queries)

    async def fail_list(*_args: object, **_kwargs: object) -> list[ScheduleRecord]:
        raise AssertionError("update_schedule must not scan list_schedules()")

    object.__setattr__(backend, "list_schedules", fail_list)

    await client.update_schedule(handle.schedule_id, cron_expr="*/5 * * * *")

    assert len(backend.updated) == 1
    assert backend.updated[0][1].cron_expr == "*/5 * * * *"
    assert backend.updated[0][1].next_fire_at is None
    assert len(backend.conn.queries) == queries_after_create, (
        "JobsClient.update_schedule must not issue a separate client-side clock read"
    )


async def test_in_memory_seeds_from_client_injected_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On the in-memory backend there is no second clock domain: the seed
    comes from the client's injected Clock (wired to the backend's clock
    in tests), and a skewed module-level ``datetime`` must not move it."""
    clock = FakeClock(_SERVER_NOW)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend, clock=clock)
    monkeypatch.setattr(jobs_mod, "datetime", _FixedJobsDatetime(_APP_SKEWED_NOW))

    handle = await client.create_schedule("mem_actor", "*/5 * * * *")

    assert handle.next_fire_at == _expected("*/5 * * * *", clock.now()), (
        "the in-memory seed must come from the client's injected Clock, "
        "not the skewed module-level datetime"
    )

    updated = await client.update_schedule(handle.schedule_id, cron_expr="*/10 * * * *")
    assert updated.next_fire_at == _expected("*/10 * * * *", clock.now()), (
        "in-memory update_schedule must recompute next_fire_at from the backend's injected Clock"
    )


async def test_schedule_writes_share_one_clock_domain() -> None:
    """Create, converge, and update on a pool-less InMemoryBackend all anchor on
    the backend's own Clock even when JobsClient uses its default SystemClock."""
    t0 = datetime(2025, 6, 1, 12, 0, tzinfo=UTC)
    t1 = datetime(2025, 6, 5, 12, 0, tzinfo=UTC)
    backend = InMemoryBackend(clock=FakeClock(t0))
    client = JobsClient(backend)  # default SystemClock

    handle = await client.create_schedule("clk_actor", "0 3 * * *")
    assert handle.next_fire_at.astimezone(UTC) == datetime(2025, 6, 2, 3, 0, tzinfo=UTC), (
        f"create seeded from a foreign clock: {handle.next_fire_at.isoformat()}"
    )

    converged = await client.converge_schedule("clk_actor_conv", "0 3 * * *")
    assert converged.created is True
    assert converged.schedule.next_fire_at.astimezone(UTC) == datetime(2025, 6, 2, 3, 0, tzinfo=UTC)

    backend.advance_clock_to(t1)
    updated = await client.update_schedule(handle.schedule_id, cron_expr="0 4 * * *")
    assert updated.next_fire_at.astimezone(UTC) == datetime(2025, 6, 6, 4, 0, tzinfo=UTC)

    converged_after = await client.converge_schedule("clk_actor_conv", "0 4 * * *")
    assert converged_after.created is False
    assert converged_after.schedule.next_fire_at.astimezone(UTC) == datetime(
        2025, 6, 6, 4, 0, tzinfo=UTC
    )


@pytest.mark.integration
async def test_pg_create_seeds_from_server_clock(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end on real Postgres: a Python clock skewed +10 minutes
    cannot move the persisted ``next_fire_at`` - it is anchored to
    ``clock_timestamp()`` read through the backend's pool.

    The expectation is bracketed by server-clock reads taken before and
    after the create (a */5 boundary can be crossed mid-test); the
    skewed seed would land strictly after both brackets, so membership
    in the bracket excludes it.
    """

    async def _server_now() -> datetime:
        async with clean_jobs_app.deps.worker_pool.acquire() as conn:
            now: datetime = await conn.fetchval("SELECT clock_timestamp()")
            return now

    client = JobsClient(clean_jobs_app.backend)
    monkeypatch.setattr(jobs_mod, "datetime", _SkewedJobsDatetime(timedelta(minutes=10)))

    before = await _server_now()
    handle = await client.create_schedule("pg_seed_actor", "*/5 * * * *")
    after = await _server_now()

    bracket = (
        _expected("*/5 * * * *", before),
        _expected("*/5 * * * *", after),
    )
    assert handle.next_fire_at in bracket, (
        f"next_fire_at {handle.next_fire_at!r} must be anchored to the PG "
        f"server clock (bracket {bracket!r}); a Python clock skewed +10m "
        "would seed a later */5 slot"
    )


@pytest.mark.integration
async def test_pg_update_seeds_from_server_clock(
    clean_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end on real Postgres: update_schedule recomputes ``next_fire_at``
    from PG ``clock_timestamp()`` inside the atomic FOR UPDATE transaction."""

    async def _server_now() -> datetime:
        async with clean_jobs_app.deps.worker_pool.acquire() as conn:
            now: datetime = await conn.fetchval("SELECT clock_timestamp()")
            return now

    client = JobsClient(clean_jobs_app.backend)
    handle = await client.create_schedule("pg_update_seed_actor", "0 3 * * *")
    monkeypatch.setattr(jobs_mod, "datetime", _SkewedJobsDatetime(timedelta(minutes=10)))

    before = await _server_now()
    updated = await client.update_schedule(handle.schedule_id, cron_expr="*/5 * * * *")
    after = await _server_now()

    bracket = (
        _expected("*/5 * * * *", before),
        _expected("*/5 * * * *", after),
    )
    assert updated.next_fire_at in bracket, (
        f"updated next_fire_at {updated.next_fire_at!r} must be anchored to the PG "
        f"server clock (bracket {bracket!r})"
    )

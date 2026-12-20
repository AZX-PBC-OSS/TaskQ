"""Daily retention fires missed by a short leadership flap are caught up.

A prune or archive-expiry leader arms its next daily fire before sleeping.
If leadership is lost across that fire and the same pod is re-elected inside
the leader failover window, the loop catches the fire up immediately, logs the
INFO catch-up event with the originating fire and delay, and attempts the
sweep. The old missed-fire warning is gone.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime
from typing import Any, cast

import pytest
import structlog

import taskq.worker._leader_sweeps as sweeps
from taskq._ids import new_uuid
from taskq.backend.clock import SystemClock
from taskq.testing.assertions import wait_for_condition
from taskq.testing.settings import make_integration_settings
from taskq.worker._leader_shared import SweepContext
from taskq.worker._leader_sweeps import _archive_expiry_loop, _prune_loop
from taskq.worker.deps import LeaderFlag, WorkerDeps


class _FakeLiveness:
    def forget(self, name: str) -> None:
        return None

    def tick(self, name: str, *, period: float) -> None:
        return None


class _FakePruneConn:
    """Pool conn stub: counts advisory-lock attempts and reports contention."""

    def __init__(self) -> None:
        self.lock_attempts = 0

    async def fetchval(self, sql: str, *args: object) -> bool:
        self.lock_attempts += 1
        return False

    async def execute(self, *args: object, **kwargs: object) -> str:
        return "OK"


class _FakeAcquire:
    def __init__(self, conn: _FakePruneConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakePruneConn:
        return self._conn

    async def __aexit__(self, *args: object) -> bool:
        return False


class _FakePool:
    def __init__(self) -> None:
        self.conn = _FakePruneConn()

    def acquire(self, timeout: float | None = None) -> _FakeAcquire:
        del timeout
        return _FakeAcquire(self.conn)


class _FakeDeps:
    """The WorkerDeps subset the retention loops touch, on fakes."""

    def __init__(self, settings: Any) -> None:
        self.settings = settings
        self.is_leader = LeaderFlag()
        self.liveness = _FakeLiveness()
        self.dispatcher_pool = _FakePool()
        self.leader_term = None

    def leading(self) -> bool:
        return bool(WorkerDeps.leading(cast(WorkerDeps, self)))


class _FakeBackend:
    async def prune_old_batches(self, cutoff: object, **_bounds: object) -> int:
        return 0


@pytest.mark.parametrize(
    ("loop_fn", "kind", "cron_attr", "catchup_event"),
    [
        pytest.param(_prune_loop, "prune", "prune_cron_expr", "prune-fire-catchup", id="prune"),
        pytest.param(
            _archive_expiry_loop,
            "archive_expiry",
            "archive_expiry_cron_expr",
            "archive-expiry-fire-catchup",
            id="archive-expiry",
        ),
    ],
)
async def test_short_leadership_flap_across_fire_catches_up_immediately(
    monkeypatch: pytest.MonkeyPatch,
    loop_fn: Any,
    kind: str,
    cron_attr: str,
    catchup_event: str,
) -> None:
    settings = make_integration_settings(
        "postgresql://user:pass@localhost:5432/tlrt_no_pg",  # unused: the pool is a fake
        schema_name="tlrt_prune_miss",
        prune_cron_expr="0 3 * * *",
        archive_expiry_cron_expr="0 3 * * *",
    )
    setattr(settings, cron_attr, "0 3 * * *")
    fake_deps = _FakeDeps(settings)
    worker_id = new_uuid()
    ctx = SweepContext(
        deps=fake_deps,  # type: ignore[arg-type]  # Why: duck-typed deps - only settings/is_leader/liveness/dispatcher_pool are touched by the loop.
        backend=_FakeBackend(),  # type: ignore[arg-type]  # Why: duck-typed backend - prune_old_batches is never reached (the lock fake reports contention).
        clock=SystemClock(),
        worker_id=worker_id,
    )
    now = {"value": datetime(2026, 1, 2, 2, 59, 57, tzinfo=UTC)}
    monkeypatch.setattr(sweeps, "_utc_now", lambda: now["value"])

    real_sleep = sweeps._sleep_until_next_attempt
    real_park = sweeps._park_while_not_leading
    sleep_entered = asyncio.Event()
    park_entered = asyncio.Event()

    async def announce_sleep(
        shutdown: asyncio.Event,
        next_fire: datetime,
        retry_backoff: float | None,
        *,
        tick_period_secs: float | None = None,
        demoted: asyncio.Event | None = None,
    ) -> bool:
        sleep_entered.set()
        return await real_sleep(
            shutdown,
            next_fire,
            retry_backoff,
            tick_period_secs=tick_period_secs,
            demoted=demoted,
        )

    async def announce_park(
        deps: WorkerDeps,
        shutdown: asyncio.Event,
        *,
        liveness_name: str | None = None,
    ) -> None:
        park_entered.set()
        await real_park(deps, shutdown, liveness_name=liveness_name)

    monkeypatch.setattr(sweeps, "_sleep_until_next_attempt", announce_sleep)
    monkeypatch.setattr(sweeps, "_park_while_not_leading", announce_park)

    shutdown = asyncio.Event()
    fake_deps.is_leader.set()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(loop_fn(ctx, shutdown), name="retention-leader-flap")
        try:
            await asyncio.wait_for(sleep_entered.wait(), timeout=2.0)

            now["value"] = datetime(2026, 1, 2, 2, 59, 59, tzinfo=UTC)
            fake_deps.is_leader.clear()
            await asyncio.wait_for(park_entered.wait(), timeout=2.0)

            now["value"] = datetime(2026, 1, 2, 3, 0, 5, tzinfo=UTC)
            fake_deps.is_leader.set()
            await wait_for_condition(
                lambda: fake_deps.dispatcher_pool.conn.lock_attempts > 0,
                description="the missed daily fire must be caught up immediately",
                timeout=2.0,
            )
        finally:
            shutdown.set()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=2.0)

    assert fake_deps.dispatcher_pool.conn.lock_attempts > 0, (
        "the catch-up turn must attempt the sweep instead of only logging the miss"
    )
    events = [event.get("event") for event in captured]
    assert not any(str(name).endswith("-fire-missed-leaderless") for name in events)
    catchups = [event for event in captured if event.get("event") == catchup_event]
    assert len(catchups) == 1, f"expected one {catchup_event}; events were {events!r}"
    catchup = catchups[0]
    assert catchup["kind"] == kind
    assert catchup["worker_id"] == str(worker_id)
    assert catchup["scheduled_fire"] == "2026-01-02T03:00:00+00:00"
    assert catchup["delay_secs"] == 5.0

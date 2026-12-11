"""The rebuild loop behind a ReloadSchedule (taskq._reload_loop).

Driven with a fake clock: the loop's only contact with time is the
``sleep`` seam, so a recording sleeper pins *when* a rebuild is scheduled
relative to the lease the factory was granted, not merely that one
eventually happens.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import structlog.testing

from taskq._reaper import cancel_and_reap_tasks, reap_cancelled_child
from taskq._reload_loop import run_reload_schedule
from taskq.auth import ReloadSchedule, make_pg_pool_factory
from taskq.testing.clock import FakeClock
from tests._lease_provider import LeaseProvider

_T0 = datetime(2026, 1, 1, tzinfo=UTC)


class _FakeSleeper:
    """A ``sleep`` that advances a FakeClock instead of waiting.

    Records the instant each sleep was due to end - the rebuild the loop
    scheduled - and parks after *release_after* sleeps so the test can
    inspect state without the loop spinning.
    """

    def __init__(self, clock: FakeClock, *, release_after: int) -> None:
        self.clock = clock
        self.due_at: list[datetime] = []
        self._remaining = release_after
        self.parked = asyncio.Event()

    async def __call__(self, seconds: float) -> None:
        if self._remaining == 0:
            self.parked.set()
            await asyncio.Event().wait()  # parked until cancelled
        self._remaining -= 1
        due = self.clock.now() + timedelta(seconds=seconds)
        self.due_at.append(due)
        self.clock.move_to(due)


async def _drain(task: asyncio.Task[None]) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_rebuild_is_scheduled_at_half_the_granted_lease() -> None:
    """A lease issued at T schedules the rebuild at T + TTL/2, and crossing
    that boundary takes exactly one more credential from the provider."""
    clock = FakeClock(start=_T0)
    provider = LeaseProvider(lease_duration=3600)
    schedule = ReloadSchedule()
    factory = make_pg_pool_factory("postgresql://h/db", provider, reload_schedule=schedule)
    sleeper = _FakeSleeper(clock, release_after=1)

    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=lambda **_: MagicMock())):
        await factory()  # the first build, at T
        assert provider.fetch_calls == 1
        assert schedule.interval == 1800.0

        async def rebuild() -> None:
            await factory()

        task = asyncio.create_task(
            run_reload_schedule(
                schedule, rebuild, trigger=asyncio.Event(), role="test", sleep=sleeper
            )
        )
        await asyncio.wait_for(sleeper.parked.wait(), timeout=5.0)
        await _drain(task)

    assert sleeper.due_at[0] == _T0 + timedelta(seconds=1800)
    assert provider.fetch_calls == 2
    assert clock.now() == _T0 + timedelta(seconds=1800)


async def test_a_shorter_lease_on_rebuild_tightens_the_next_wait() -> None:
    """The interval is re-read on every wait: a lease that comes back
    shorter (Vault capping it at the token's remaining TTL) shortens the
    wait from the next tick on."""
    clock = FakeClock(start=_T0)
    provider = LeaseProvider(lease_duration=3600)
    schedule = ReloadSchedule()
    factory = make_pg_pool_factory("postgresql://h/db", provider, reload_schedule=schedule)
    sleeper = _FakeSleeper(clock, release_after=2)

    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=lambda **_: MagicMock())):
        await factory()

        async def rebuild() -> None:
            provider.lease_duration = 600
            await factory()

        task = asyncio.create_task(
            run_reload_schedule(
                schedule, rebuild, trigger=asyncio.Event(), role="test", sleep=sleeper
            )
        )
        await asyncio.wait_for(sleeper.parked.wait(), timeout=5.0)
        await _drain(task)

    assert [d - _T0 for d in sleeper.due_at] == [
        timedelta(seconds=1800),
        timedelta(seconds=1800 + 300),
    ]


async def test_a_capped_schedule_relaxes_and_tightens_the_wait_as_leases_change() -> None:
    """A capped schedule is re-read on every wait: a lease that recovers above
    the configured interval relaxes the cadence back up, and a later short
    grant tightens it again, without restarting the loop."""
    clock = FakeClock(start=_T0)
    provider = LeaseProvider(lease_duration=600)
    schedule = ReloadSchedule(configured=10_000.0, cap_by_lease=True)
    factory = make_pg_pool_factory("postgresql://h/db", provider, reload_schedule=schedule)
    sleeper = _FakeSleeper(clock, release_after=3)
    next_leases = iter([7200, 30])

    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=lambda **_: MagicMock())):
        await factory()

        async def rebuild() -> None:
            provider.lease_duration = next(next_leases)
            await factory()

        task = asyncio.create_task(
            run_reload_schedule(
                schedule, rebuild, trigger=asyncio.Event(), role="test", sleep=sleeper
            )
        )
        await asyncio.wait_for(sleeper.parked.wait(), timeout=5.0)
        await _drain(task)

    assert [d - _T0 for d in sleeper.due_at] == [
        timedelta(seconds=300),
        timedelta(seconds=300 + 3600),
        timedelta(seconds=300 + 3600 + 15),
    ]


async def test_no_interval_means_trigger_only() -> None:
    """With nothing configured and no lease known there is no timer: the
    loop rebuilds on the trigger alone, and the trigger coalesces - N
    requests during one rebuild yield exactly one follow-up."""
    schedule = ReloadSchedule()
    trigger = asyncio.Event()
    in_rebuild = asyncio.Event()
    release = asyncio.Event()
    calls = 0
    sleeper = MagicMock(side_effect=AssertionError("no interval, so no sleep"))

    async def rebuild() -> None:
        nonlocal calls
        calls += 1
        in_rebuild.set()
        await release.wait()

    task = asyncio.create_task(
        run_reload_schedule(schedule, rebuild, trigger=trigger, role="test", sleep=sleeper)
    )
    trigger.set()
    await asyncio.wait_for(in_rebuild.wait(), timeout=5.0)
    trigger.set()
    trigger.set()
    in_rebuild.clear()
    release.set()
    await asyncio.wait_for(in_rebuild.wait(), timeout=5.0)
    await asyncio.sleep(0)
    assert calls == 2
    await _drain(task)
    sleeper.assert_not_called()


async def test_a_failed_rebuild_is_reported_and_the_loop_continues() -> None:
    """A rebuild that raises leaves the loop running (the old pool is still
    serving) and is reported with its cause; the next tick retries."""
    schedule = ReloadSchedule(configured=10.0)
    clock = FakeClock(start=_T0)
    sleeper = _FakeSleeper(clock, release_after=2)
    outcomes: list[str] = []

    async def rebuild() -> None:
        outcomes.append("called")
        if len(outcomes) == 1:
            raise RuntimeError("token endpoint down")

    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(
            run_reload_schedule(
                schedule, rebuild, trigger=asyncio.Event(), role="test", sleep=sleeper
            )
        )
        await asyncio.wait_for(sleeper.parked.wait(), timeout=5.0)
        await _drain(task)

    assert outcomes == ["called", "called"]
    failed = [e for e in logs if e["event"] == "credentials-reload-failed"]
    assert len(failed) == 1
    assert failed[0]["error_type"] == "RuntimeError"
    assert failed[0]["cause"] == "schedule"
    assert failed[0]["role"] == "test"
    reloaded = [e for e in logs if e["event"] == "credentials-reloaded"]
    assert len(reloaded) == 1
    assert reloaded[0]["next_interval"] == 10.0


async def test_a_trigger_is_reported_as_the_cause() -> None:
    schedule = ReloadSchedule()
    trigger = asyncio.Event()
    done = asyncio.Event()

    async def rebuild() -> None:
        done.set()

    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(
            run_reload_schedule(schedule, rebuild, trigger=trigger, role="test")
        )
        trigger.set()
        await asyncio.wait_for(done.wait(), timeout=5.0)
        await asyncio.sleep(0)
        await _drain(task)
    reloaded: list[Any] = [e for e in logs if e["event"] == "credentials-reloaded"]
    assert reloaded and reloaded[0]["cause"] == "trigger"


# ── cancel_and_reap_tasks: the shared multi-waiter teardown ──────────


async def test_cancel_and_reap_tasks_settles_every_waiter() -> None:
    """Every pending waiter is cancelled and reaped - none is left
    un-awaited on the loop - and a waiter that already finished passes
    through untouched."""
    settled = asyncio.create_task(asyncio.sleep(0))
    await settled  # already done before the teardown runs
    parked_1 = asyncio.create_task(asyncio.Event().wait())
    parked_2 = asyncio.create_task(asyncio.Event().wait())

    await cancel_and_reap_tasks([settled, parked_1, parked_2])

    assert parked_1.cancelled() and parked_1.done()
    assert parked_2.cancelled() and parked_2.done()
    assert settled.done() and not settled.cancelled()


async def test_cancel_and_reap_tasks_preserves_the_callers_own_cancellation() -> None:
    """A cancellation of the caller arriving mid-reap is preserved - it
    propagates out of the teardown - but only after every waiter has been
    settled, so the shutdown's own cut can never orphan the remaining
    waiters on its way out."""
    victim: asyncio.Task[None] | None = None

    async def first_waiter() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # The caller's shutdown cut, landing while the first waiter is
            # being reaped.
            assert victim is not None
            victim.cancel()
            raise

    async def second_waiter() -> None:
        await asyncio.Event().wait()

    first = asyncio.create_task(first_waiter())
    second = asyncio.create_task(second_waiter())
    await asyncio.sleep(0)  # both waiters parked before the teardown starts

    victim = asyncio.create_task(cancel_and_reap_tasks([first, second]))

    with pytest.raises(asyncio.CancelledError):
        await victim

    assert first.cancelled() and first.done(), "the first waiter was orphaned mid-reap"
    assert second.cancelled() and second.done(), "the own cancellation skipped the second reap"


async def test_reap_cancelled_child_distinguishes_stale_and_fresh_caller_cancellation() -> None:
    """A pre-existing ``cancelling() > 0`` count on the caller does not
    misclassify the child's cancellation, while a fresh cancellation arriving
    mid-reap still propagates."""
    import contextlib

    async def caller_with_stale_count() -> None:
        me = asyncio.current_task()
        assert me is not None
        me.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(0)
        assert me.cancelling() == 1

        child = asyncio.create_task(asyncio.Event().wait())
        await asyncio.sleep(0)
        child.cancel()
        await reap_cancelled_child(child)
        assert child.cancelled() and child.done()

    await asyncio.create_task(caller_with_stale_count())

    reap_target: asyncio.Task[None] | None = None

    async def child_that_cancels_caller() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            assert reap_target is not None
            reap_target.cancel()
            raise

    async def caller_cancelled_again_mid_reap() -> None:
        me = asyncio.current_task()
        assert me is not None
        me.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(0)
        assert me.cancelling() == 1

        child = asyncio.create_task(child_that_cancels_caller())
        await asyncio.sleep(0)
        child.cancel()
        await reap_cancelled_child(child)

    reap_target = asyncio.create_task(caller_cancelled_again_mid_reap())
    with pytest.raises(asyncio.CancelledError):
        await reap_target

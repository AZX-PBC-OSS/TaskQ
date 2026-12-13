"""The heartbeat-cadence pin (the HB-deltas instrument, permanent).

The behavior this pin settles: "every task sits idle yet timers fire
7x late, ALTERNATING". The 2026-10-08 investigation measured the cadence
in FIVE regimes on the probe box and could not reproduce the pathology —
the numbers, every one captured in ``.measurements/``:

| regime | HB max delta | bare-timer max lateness |
|---|---|---|
| quiet, independent process, idle tasks | — | 1ms |
| 32 CPU hogs (full co-tenancy), independent | — | 4ms |
| beside a real -n 8 PG-heavy battery | — | 2ms |
| in-process ``_main``, solo | 1.006x interval | 1.7ms |
| in-process ``_main``, during the battery | 1.006x interval | 1.4ms |
| contended single core (runner+PG+hog on core 0) | 1.01x interval | 1.7ms |

The structural suspects were each probed and cleared:

- the SCHEDULING MATH: the wait anchors to ``tick_start`` —
  ``remaining = interval - (loop.time() - tick_start)`` — the FOLLOW form
  (each beat's anchor is the last tick's start). A beat can never
  accumulate drift: an overrun tick waits zero and re-enters, and the
  follow-form is the SAFE one for a lease model — a blocked beat never
  produces a compensating double-fire. The no-drift law is pinned below
  by injecting one sync block on the loop and asserting the next beat
  returns to ~interval: the block shows up as one long delta, never a
  run of shifted ones.
- the SYNC-PG-CALL SUSPECT: every statement in the tick path is an
  ``await`` (BEGIN, the liveness write, the gated renewal, the
  reservation-lease write, the probes, the hook, COMMIT, the post-tx
  drain) — no sync round trip exists on the loop to block it.
- the EXPORTER SUSPECT: the OTel wiring goes through the SDK's
  ``_initialize_components`` — batch processors, off-loop threads.
- the CO-TENANCY SUSPECT: the bare-timer probe beside a real battery and
  under a full-core CPU storm stays within 4ms — the scheduler absorbs
  the co-tenancy; it does not reach an asyncio timer's fire time.

The HB records' deltas are tapped at
``record_lock_expires_in_seconds`` — called exactly once per successful
tick after the first (the same samples the lock-expiry alert reads), so
its call times ARE the heartbeat's beat times. The deltas' distribution
answers bimodal/alternating directly.

The measured envelope's worst beat across all five regimes is 1.01x
interval. The tap is a coarser instrument than a bare timer: it fires at
the end of the tick, so a beat-to-beat gap is the anchor interval plus
the difference between two ticks' durations. With the follow-form anchor
the starts stay on the grid, and a tick that runs long shows up as one
long gap followed by a compensating short one, never as a shifted
schedule. A worker doing real Postgres round trips spends more of its
ticks that way: measured on a real-Postgres worker, the worst healthy
gap is 1.33x with a median of 1.0x.

So the pin judges the distribution two ways. The MEDIAN gap must be the
interval (within 1.2x): a schedule shifted as a whole, the reported
7x-alternating pathology among them, moves the middle of the
distribution. The WORST gap outside the pinned block's window must stay
under 2x: the documented ``heartbeat_timeout >= 2x interval`` floor,
past which a live worker's lease is no longer guaranteed. That is 3.5x
below the reported 7x pathology and 1.5x above the worst healthy gap, so
tick-duration jitter cannot red it. The raw deltas ride the failure
message, so a red names the distribution, not just the count. The pin
carries the load_sensitive marker: its subject is a wall-clock cadence,
so it runs in the exclusive lane where its measurement is trustworthy.
"""

import asyncio
import contextlib
import statistics
import time

import pytest
from pydantic import BaseModel

from taskq._reaper import reap_cancelled_child
from taskq.actor import actor
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker import heartbeat as hb_mod
from taskq.worker._bootstrap import _main

pytestmark = pytest.mark.load_sensitive

#: The probe interval: short enough to build a useful interval distribution,
#: slow enough that a PG round trip (a few ms quiet) stays far under the
#: worst-gap bound.
_INTERVAL = 0.25
_RUN_SECS = 4.0
#: The worst single beat gap, as a fraction of the interval: the
#: documented ``heartbeat_timeout >= 2x interval`` floor, past which a live
#: worker's lease is no longer guaranteed. Healthy runs stay well clear of
#: it and the reported pathology is 7x (see the module docstring).
_CADENCE_BOUND_FRACTION = 2.0
#: The median beat gap, as a fraction of the interval: catches a schedule
#: shifted as a whole, which a worst-gap bound alone would miss.
_CADENCE_MEDIAN_BOUND_FRACTION = 1.2
#: The injected block: one second of sync work on the loop (the GIL-held
#: model) — unmistakable at a 0.25s interval, small in the pin's wall clock.
_INJECTED_BLOCK_SECS = 1.0
#: The measurement window opens on the second beat. The interval before it
#: carries the first beats after startup, whose tick durations are still
#: settling (cold pools, actor sync, leader election); that interval is not
#: the steady-state cadence this pin measures, and judging it turns every
#: run into a measure of warm-up variation.
_WARMUP_BEATS = 2
#: A worker that has not beaten twice in this long did not come up; without
#: a bound the wait for its first beats would hang the lane instead of
#: failing it.
_STARTUP_TIMEOUT_SECS = 30.0
#: The floor on measured intervals. The two sleeps plus the injected block
#: give about twenty intervals at this cadence. Eight is a deliberately low
#: floor that allows scheduling variation while failing loudly when the beat
#: record collapses or the instrument misses the run.
_MIN_MEASURED_INTERVALS = 8


async def test_heartbeat_cadence_holds_the_bound_and_does_not_drift(
    pg_dsn: str, module_pg_schema: ModulePgSchema
) -> None:
    """The cadence law and the no-drift law, measured on the real loop.

    Two laws over the same beat record:

    1. the CADENCE: the median beat gap is the interval, and every
       measured gap outside the injected block's window stays under the
       lease-safe floor - red on the 7x-late pathology, with the raw
       deltas in the failure message (the distribution, not just the
       count).
    2. no DRIFT ACCUMULATION: the beat immediately after the block-widened
       gap is back inside the floor. The follow-form anchor guarantees
       it; a scheduler that accumulated drift (next-fire anchored to the
       WRONG instant, or a catch-up burst) would show a run of shifted
       deltas — exactly the alternating signature — and reds here.

    The window opens on the second beat rather than on task creation: the
    interval before it is the first beats after startup, still settling,
    not the steady-state cadence, and the block is injected at the window's
    midpoint so it can never land during startup either.
    """
    schema = module_pg_schema.schema_name

    beat_times: list[float] = []
    # Set once the loop has beaten enough times for the window to open.
    beating = asyncio.Event()
    real_record = hb_mod.record_lock_expires_in_seconds  # pyright: ignore[reportPrivateImportUsage]  # Why: the tap patches the heartbeat module's own binding of the obs instrument - the call site's name, the seam the hb deltas flow through.

    def _tap(worker_id: str, remaining: float) -> None:
        beat_times.append(time.monotonic())
        if len(beat_times) >= _WARMUP_BEATS:
            beating.set()
        real_record(worker_id, remaining)

    hb_mod.record_lock_expires_in_seconds = _tap  # pyright: ignore[reportPrivateImportUsage]
    try:

        class _Idle(BaseModel):
            pass

        @actor(name="cadence_probe_actor")
        async def cadence_probe_actor(payload: _Idle) -> None:
            await asyncio.sleep(0)

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": pg_dsn,
                "TASKQ_SCHEMA_NAME": schema,
                "TASKQ_HEARTBEAT_INTERVAL": str(_INTERVAL),
                "TASKQ_LOCK_LEASE": "60",
                # The loop-lag watchdog is the fix's tripwire, not this
                # pin's instrument: its budgets stay at their defaults in
                # production. Here the injected block would trip a tight
                # tier-2 into a force exit mid-measurement, and a tier-1
                # dump would drown the probe's own signal — both silenced
                # for the measurement window only.
                "TASKQ_LOOP_LAG_WARN_BUDGET": "9999",
                "TASKQ_LOOP_LAG_BUDGET": "9999",
            },
            validate=False,
        )

        async def _runner() -> None:
            with contextlib.suppress(asyncio.CancelledError):
                await _main(settings, actor_registry={"cadence_probe_actor": cadence_probe_actor})

        # The block's window, in wall clock, recorded by the blocker.
        block_window: list[float] = []

        async def _measure_cadence() -> None:
            # The window opens on the steady beat; the two sleeps below are
            # the window's halves, not waits for the worker. Block the loop
            # squarely mid-window with one second of sync work in this
            # coroutine body, on the loop's own thread. That is the GIL-held
            # model: the loop cannot schedule anything (the heartbeat's timer
            # included) until the block releases.
            try:
                async with asyncio.timeout(_STARTUP_TIMEOUT_SECS):
                    await beating.wait()
            except TimeoutError as exc:
                raise AssertionError(
                    f"the heartbeat recorded {len(beat_times)} beats in "
                    f"{_STARTUP_TIMEOUT_SECS}s, so the worker never reached "
                    f"the cadence this pin measures"
                ) from exc
            await asyncio.sleep(_RUN_SECS / 2)
            block_start = time.monotonic()
            block_window.append(block_start)
            while time.monotonic() < block_start + _INJECTED_BLOCK_SECS:
                pass
            block_window.append(time.monotonic())
            await asyncio.sleep(_RUN_SECS / 2)

        worker_task = asyncio.create_task(_runner())
        try:
            await _measure_cadence()
            # Close the window before teardown: beats recorded while the
            # worker shuts down are not part of the measured cadence.
            window_end = time.monotonic()
        finally:
            worker_task.cancel()
            await reap_cancelled_child(worker_task)
    finally:
        hb_mod.record_lock_expires_in_seconds = real_record  # pyright: ignore[reportPrivateImportUsage]

    # Deltas fully inside the window, keyed by the index of the beat they
    # start from; the first one starts at the warm-up beat.
    first_window_beat = _WARMUP_BEATS - 1
    deltas = {
        index: beat_times[index + 1] - beat_times[index]
        for index in range(first_window_beat, len(beat_times) - 1)
        if beat_times[index + 1] <= window_end
    }
    assert len(deltas) >= _MIN_MEASURED_INTERVALS, (
        f"the heartbeat tap measured {len(deltas)} intervals in the nominal "
        f"{_RUN_SECS + _INJECTED_BLOCK_SECS}s window at {_INTERVAL}s interval (at least "
        f"{_MIN_MEASURED_INTERVALS} expected) - the loop's own cadence "
        f"collapsed. Raw deltas: {[round(d, 3) for d in deltas.values()]}"
    )

    # A delta is block-owned when the interval it spans overlaps the block's
    # recorded window, widened by one interval on each side: the block can
    # land inside a tick that is already in flight.
    block_start = block_window[0] - _INTERVAL
    block_end = block_window[-1] + _INTERVAL

    def _spans_the_block(index: int) -> bool:
        return beat_times[index + 1] >= block_start and beat_times[index] <= block_end

    steady_gaps = [delta for index, delta in deltas.items() if not _spans_the_block(index)]
    assert len(steady_gaps) >= _MIN_MEASURED_INTERVALS, (
        f"only {len(steady_gaps)} steady-state intervals remained outside the "
        f"injected block out of {len(deltas)} measured (at least "
        f"{_MIN_MEASURED_INTERVALS} expected) - the steady cadence sample "
        f"collapsed. Raw deltas: {[round(d, 3) for d in deltas.values()]}"
    )
    median_gap = statistics.median(steady_gaps)
    median_lower_bound = _INTERVAL / _CADENCE_MEDIAN_BOUND_FRACTION
    median_upper_bound = _INTERVAL * _CADENCE_MEDIAN_BOUND_FRACTION
    assert median_lower_bound <= median_gap <= median_upper_bound, (
        f"the median beat gap is {median_gap / _INTERVAL:.2f}x interval "
        f"(outside {median_lower_bound / _INTERVAL:.2f}x to "
        f"{median_upper_bound / _INTERVAL:.2f}x): the loop's cadence is "
        f"shifted as a whole or hot-spinning, not merely jittered. "
        f"Raw deltas (x interval): "
        f"{[round(d / _INTERVAL, 2) for d in deltas.values()]}"
    )

    bound = _INTERVAL * _CADENCE_BOUND_FRACTION
    late_outside_block = [
        (index, round(delta / _INTERVAL, 2))
        for index, delta in deltas.items()
        if delta > bound and not _spans_the_block(index)
    ]
    assert not late_outside_block, (
        f"heartbeat cadence degraded: {len(late_outside_block)} beat(s) beyond "
        f"{_CADENCE_BOUND_FRACTION}x interval OUTSIDE the injected block "
        f"({[x for _, x in late_outside_block]}x) — the reported "
        f"7x-late-alternating class. Raw deltas (x interval): "
        f"{[round(d / _INTERVAL, 2) for d in deltas.values()]}"
    )
    # The block must show up in the record, or the assertions below would be
    # vacuous: one interval of a window this long always spans the block.
    gap_index, gap = max(deltas.items(), key=lambda item: item[1])
    assert gap > bound, (
        f"the widest measured interval is {gap:.3f}s, under the {bound:.3f}s "
        f"bound: the {_INJECTED_BLOCK_SECS}s block the loop blocked for never "
        f"reached the beat record, so this run measured nothing"
    )
    # The beat immediately after the block-widened gap is back inside the
    # bound (the anchor followed the tick, the schedule did not stay shifted).
    following = deltas.get(gap_index + 1)
    assert following is not None, (
        f"the window closed before the beat that follows the {gap:.2f}s gap, "
        f"so the no-drift law went unmeasured"
    )
    assert following <= bound, (
        f"drift accumulated: the beat after the {gap:.2f}s gap ran at "
        f"{following / _INTERVAL:.2f}x interval (>{_CADENCE_BOUND_FRACTION}x) "
        f"- the schedule stayed shifted, the anchor did not follow the tick. "
        f"Deltas (x interval): "
        f"{[round(d / _INTERVAL, 2) for d in deltas.values()]}"
    )

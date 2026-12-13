"""Integration tests for heartbeat live-loop fail-point recovery, isolation
cadence, claim-crash races, and event-loop stall degradation.

The fake-pool scenarios run on the virtual clock (``tests/_virtual_clock``):
the loop's clock only moves when the loop has nothing left to run, so every
timeline asserted here is exact. No wall-clock sleep, no tolerance window, and
no dependence on CI load; a pacing regression fails on the instant it shifts.
The real-clock proofs live where the real clock is the subject:
``tests/test_heartbeat_cadence.py`` measures the beat cadence against real
Postgres under real scheduling, and
test_the_isolate_decision_fits_the_validator_floor_and_beats_the_lease below
keeps its cascade on real time against a real lease.

These tests verify behavior across the seams of the heartbeat loop:

1. Beat-gap bounds. Across every tick failure point (pool acquire timeout,
   instant acquire error, mid-tick SQL command failure inside the transaction,
   in-transaction cancel hook failure, and post-transaction drain failure) and
   subsequent recovery, the worst failed cycle must stay within
   ``heartbeat_interval + heartbeat_command_timeout`` (the worst beat gap
   ``_lease_renewal_threshold`` sizes the renewal gate against), the worst
   renewal-to-renewal span within ``2 * (interval + command_timeout)``, and
   the renewal after a fast failed tick must land within
   ``(1 + _FAILED_TICK_RETRY_FRACTION) * interval`` so a single transient blip
   is tolerated under the ``heartbeat_timeout >= 2 * interval`` floor.

2. Isolation cadence against the settings validator floor (real Postgres).
   Self-isolation must fire on exactly the ``(max_heartbeat_failures + 1)``-th
   consecutive failure, its observed wall-clock duration must fit within the
   validator's cascade floor, and the running job's lease must still be valid
   at the isolation instant so the worker releases its own rows before reclaim.

3. Claim-registration vs. crash-stamp races. Forced interleavings around the
   interrupt-origin stamp window must leave zero phantom operator cancels,
   zero lost interrupts, and every job in a single legal state.

4. Event-loop starvation. When the loop thread is held for a stretch (CPU
   contention, a GIL-holding body) while every tick still succeeds, the
   failure counter must not advance, the live worker must never self-isolate,
   and the beat that was held must be the only late one: the next beat is
   anchored to the tick's start, so the cadence returns to the interval.
"""

import asyncio
import contextlib
import time
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from typing import TYPE_CHECKING
from unittest.mock import MagicMock
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.settings import WorkerSettings
from taskq.testing.assertions import pg_now, wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.jobs import make_job_row
from taskq.worker._bootstrap import (  # pyright: ignore[reportPrivateUsage]  # Why: the crash site under test is the spawner's own guard; this test drives it through the real spawner.
    _make_sibling_spawner,
    _stamp_interrupt_origins,
)
from taskq.worker._consumer import consume_one_job
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import JobDmlWindow, WorkerDeps
from taskq.worker.heartbeat import heartbeat_loop
from tests._virtual_clock import VirtualClockLoop, run_virtual
from tests.conftest import (  # type: ignore[attr-defined]  # Why: the consumer harness's fakes live in conftest.
    EmptyPayload,
    FakeBackend,
    as_backend,
    default_actor_config,
)

if TYPE_CHECKING:
    from taskq.testing.actor import FakeBackend as _FakeBackend

_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()

# Tick timing for the fake-pool runs. On the virtual clock these are exact
# spans, so any values work; they stay at settings-plausible magnitudes so
# the arithmetic under assertion reads like production.
_I = 0.5  # heartbeat_interval (the settings floor)
_C = 0.15  # heartbeat_command_timeout

#: The only tolerance the migrated timelines allow: the float representation
#: of the sums they assert (0.1 + 0.2 style drift), never scheduling slack.
_FLOAT_EPS = 1e-6
#: The worst failed cycle, tick start to tick start: the pool acquire bounded
#: by the interval, plus the one command budget its statement sequence and its
#: teardown share (see _lease_renewal_threshold).
_CYCLE_BOUND = _I + _C + _FLOAT_EPS
#: The worst renewal-to-renewal span one failed tick can leave between two good
#: beats: the last good beat's tail plus one failed cycle.
_RENEWAL_BOUND = 2 * (_I + _C) + _FLOAT_EPS
#: The prompt-retry promise: after a fast failed tick, the next renewal lands
#: within this span of the last one. 0.25 is _FAILED_TICK_RETRY_FRACTION in the
#: loop; it is spelled out here on purpose, so a change to the retry pacing
#: fails these timelines instead of moving the expectation with it.
_RECOVERY_BOUND = (1 + 0.25) * _I + _FLOAT_EPS
#: The fraction of the interval a ``max_cost`` tick's stalled-but-successful
#: pool create burns: just under the acquire's own timeout, which is what makes
#: it the worst tick the enforced budget admits.
_MAX_COST_ACQUIRE_FRACTION = 0.9
#: The stretch of loop-thread starvation the ``loop_stalled`` tick shape models.
#: It stays under the interval so the held beat is late but still catches up on
#: the grid; a longer stall models a tick that overruns its own interval.
_STALLED_LOOP_SECONDS = 0.3


# ── The scripted-tick harness ────────────────────────────────────────────

#: Tick shapes. Every point the loop can fail, and the recovery that
#: follows, is one of these:
#: - ``ok``: a clean tick (liveness write, renewal, commit).
#: - ``acquire_error``: the acquire raises a transient error instantly
#:   (a refused connection).
#: - ``acquire_timeout``: the acquire burns its whole timeout
#:   (``heartbeat_loop`` acquires with ``timeout=interval``).
#: - ``max_cost``: the compound-brownout tick the enforced budget admits:
#:   the acquire succeeds slowly (a stalled pool create, just under its
#:   own timeout), the tick's command sequence stalls and is cut at the
#:   budget, and the teardown's bounded close stalls to its bound before
#:   terminating. The tick's duration is the enforced worst case.
#: - ``mid_command_2`` / ``mid_command_3``: the tick's command sequence
#:   dies on the 2nd / 3rd statement (inside the transaction, after the
#:   liveness write / after the jobs-lock renewal).
#: - ``hook_fail``: the in-tx cancel hook raises (its own carve-out).
#: - ``post_tx_fail``: the tick commits, then the post-ledger post-tx
#:   drain raises - the last failure point before the wait block.
#: - ``loop_stalled``: the tick itself is clean, but the loop thread is
#:   held for ``_STALLED_LOOP_SECONDS`` while it runs (a GIL-holding body,
#:   CPU contention), so the clock moves without any task running.
OK = "ok"
_ACQUIRE_ERROR = "acquire_error"
_ACQUIRE_TIMEOUT = "acquire_timeout"
_MAX_COST = "max_cost"
_HOOK_FAIL = "hook_fail"
_POST_TX_FAIL = "post_tx_fail"
_LOOP_STALLED = "loop_stalled"


class _ScriptedConn:
    """A fake heartbeat connection: clean statements, scripted commit,
    optionally a mid-sequence command failure (call N raises) or a
    stalled sequence (every statement hangs until the budget cuts it)."""

    def __init__(
        self,
        commits: list[float],
        fail_on_call: int = 0,
        stall: bool = False,
    ) -> None:
        self._commits = commits
        self._fail_on_call = fail_on_call
        self._stall = stall
        self._calls = 0

    async def execute(self, _sql: str, *_args: object) -> str:
        self._calls += 1
        if self._fail_on_call and self._calls == self._fail_on_call:
            raise asyncpg.PostgresConnectionError("simulated: mid-tick command lost")
        if self._stall:
            # The browned-out server: accepts the connection, answers
            # nothing. The tick's single command budget cuts this.
            await asyncio.sleep(30)
        return "UPDATE 1"

    async def fetchrow(self, sql: str, *_args: object) -> dict[str, object]:
        """The lock-first jobs renewal's facts row."""
        assert "lock_expires_at = clock_timestamp() + $2" in sql, (
            f"_ScriptedConn models the lock-renewal statement only; got {sql[:120]!r}"
        )
        self._calls += 1
        if self._fail_on_call and self._calls == self._fail_on_call:
            raise asyncpg.PostgresConnectionError("simulated: mid-tick command lost")
        if self._stall:
            await asyncio.sleep(30)
        return {
            "renewed_count": 1,
            "skipped_count": 0,
            "skipped_at_risk_count": 0,
            "skipped_safe_count": 0,
            "skipped_min_remaining_s": None,
        }

    async def fetch(self, _sql: str, *_args: object) -> list[dict[str, object]]:
        if self._stall:
            await asyncio.sleep(30)
        return []

    async def close(self) -> None:
        if self._stall:
            # A graceful close on a hung server stalls: the bounded close
            # consumes whatever budget it was given, then terminates.
            await asyncio.sleep(30)
        return None

    def terminate(self) -> None:
        return None

    def transaction(self) -> "_ScriptedTx":
        return _ScriptedTx(self._commits, self._stall)


class _ScriptedTx:
    def __init__(self, commits: list[float], stall: bool = False) -> None:
        self._commits = commits
        self._stall = stall

    async def start(self) -> None:
        return None

    async def commit(self) -> None:
        # The good-beat observation point: the moment the tick's renewal
        # became durable. The lease arithmetic's beat gap is measured
        # between these, on the loop clock the loop itself paces by.
        self._commits.append(asyncio.get_running_loop().time())

    async def rollback(self) -> None:
        # The teardown's rollback round trip on a hung server: it stalls
        # into whatever budget remainder it was given.
        if self._stall:
            await asyncio.sleep(30)
        return None


class _ScriptedController:
    """Cancel-controller double scripting ``hook_fail`` / ``post_tx_fail``.

    One script entry per tick: ``run_in_tx`` pops the tick's shape (or,
    when the acquire itself failed and ``run_in_tx`` never ran,
    ``run_post_tx`` pops it) so the pool's and the controller's scripts
    stay aligned tick for tick."""

    def __init__(self, script: list[str]) -> None:
        self._script = list(script)
        self._current: str | None = None

    def _pop(self) -> str:
        if self._current is not None:
            shape = self._current
            self._current = None
            return shape
        return self._script.pop(0) if self._script else OK

    async def run_in_tx(self, _conn: object) -> None:
        self._current = self._script.pop(0) if self._script else OK
        if self._current == _HOOK_FAIL:
            raise OSError("cancel-poll statement lost its connection")

    async def run_post_tx(self) -> None:
        if self._pop() == _POST_TX_FAIL:
            raise OSError("post-tx drain lost its connection")


class _ScriptedPool:
    """One scripted shape per acquire: one tick of the loop per entry.

    After the script runs out, ticks succeed (the recovery the scenarios
    end on). Records every acquire and every commit so a scenario can read
    the tick timeline off the loop clock, and sets ``script_done`` when the
    last scripted tick's connection is released, so the driver stops the loop
    at the end of the scenario instead of polling for it.
    """

    def __init__(self, script: list[str]) -> None:
        self._script = list(script)
        self._scripted = bool(script)
        self.commits: list[float] = []
        self.starts: list[float] = []
        #: Set by the last scripted tick's acquire exit (or by the driver when
        #: the loop ends or isolates early): the scenario has been observed.
        self.script_done = asyncio.Event()
        #: One entry per started tick, so a scenario can hand the loop its
        #: inter-tick wakeup one tick at a time instead of sleeping.
        self.tick_started: asyncio.Queue[None] = asyncio.Queue()

    @property
    def acquires(self) -> int:
        """How many ticks have started: the isolate record and the assertions
        both count ticks, so they read the start timeline rather than a
        counter that could drift from it."""
        return len(self.starts)

    @contextlib.asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[_ScriptedConn]:
        loop = asyncio.get_running_loop()
        self.starts.append(loop.time())
        self.tick_started.put_nowait(None)
        caller_timeout = timeout if timeout is not None else _I
        shape = self._script.pop(0) if self._script else OK
        is_last_scripted_tick = self._scripted and not self._script
        try:
            if shape == _ACQUIRE_ERROR:
                raise asyncpg.PostgresConnectionError("simulated: instant connection blip")
            if shape == _ACQUIRE_TIMEOUT:
                # Burn the caller's whole acquire allowance: the caller
                # acquires with timeout=interval, so a sleep just past that
                # raises TimeoutError (a TRANSIENT_PG_ERRORS member) at
                # exactly the bound the lease arithmetic sizes against.
                await asyncio.wait_for(asyncio.sleep(_I * 10), timeout=caller_timeout)
            if shape == _MAX_COST:
                # The compound-brownout acquire: a stalled pool create that
                # still succeeds, just under the caller's timeout (a failover
                # gray window: accepts connections, answers nothing).
                await asyncio.sleep(_MAX_COST_ACQUIRE_FRACTION * _I)
            if shape == _LOOP_STALLED:
                # The loop thread is held while this tick runs: the clock moves
                # and no task gets to run in between, which a wall-clock sleep
                # cannot reproduce deterministically.
                assert isinstance(loop, VirtualClockLoop), (
                    "the loop_stalled shape needs run_virtual's clock"
                )
                loop.inject_stall(_STALLED_LOOP_SECONDS)
            stall = shape == _MAX_COST
            fail_on_call = 0
            if shape.startswith("mid_command_"):
                fail_on_call = int(shape.rsplit("_", 1)[1])
            yield _ScriptedConn(self.commits, fail_on_call, stall)
        finally:
            if is_last_scripted_tick:
                self.script_done.set()


def _settings(max_heartbeat_failures: int = 5) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "taskq_test",
            "TASKQ_HEARTBEAT_INTERVAL": str(_I),
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": str(_C),
            # The lease must cover the cascade floor the settings validator
            # enforces (see WorkerSettings' lock_lease invariant):
            # max(I, c) + (F+1) * (I + c) at F=5 is 0.5 + 6 * 0.65 = 4.4, and
            # the lag-watchdog knobs must sit inside the lease beside it.
            "TASKQ_LOCK_LEASE": "18.0",
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "1.2",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",  # Must satisfy check_interval < warn_budget to prevent warning storms.
            "TASKQ_MAX_HEARTBEAT_FAILURES": str(max_heartbeat_failures),
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
        }
    )


def _deps(pool: _ScriptedPool, max_heartbeat_failures: int) -> MagicMock:
    deps = MagicMock(spec=WorkerDeps)
    deps.settings = _settings(max_heartbeat_failures)
    deps.heartbeat_pool = pool  # type: ignore[assignment]
    # The real registry, not a Mock child: the tick's claim-loss reconciliation
    # query reads active_jobs.held_ids()/queued_ids() as the renewal's
    # exclusion array; a Mock child's return value fails that query with
    # AttributeError before commit.
    deps.active_jobs = ActiveJobRegistry()
    deps.disowned_jobs = set()
    deps.job_dml_window = JobDmlWindow()
    deps.heartbeat_failures = 0
    deps.is_leader = asyncio.Event()
    deps.liveness = MagicMock()
    deps.stall_tally = MagicMock()
    deps.stall_tally.metadata_value.return_value = {}
    # The idle-fraction window, the stall tally's sibling seam: the tick
    # drains it once per tick and merges a None drain as a no-op (the
    # honest quiet window - no samples, nothing published). A Mock child
    # left at the spec default makes every beat die an AttributeError
    # death before its commit.
    deps.loop_idle = MagicMock()
    deps.loop_idle.drain.return_value = None
    deps.progress_buffers = {}
    deps.shutdown_started_at = None
    deps.producer_stop_event = asyncio.Event()
    deps.shutdown_phase = 0
    return deps


async def _drive(
    pool: _ScriptedPool,
    *,
    max_heartbeat_failures: int = 5,
    controller: _ScriptedController | None = None,
    isolate_sink: list[int] | None = None,
    isolate_times: list[float] | None = None,
) -> MagicMock:
    """Run the heartbeat loop through the pool's script, then shut it down.

    The loop runs until the last scripted tick has been observed (or it
    isolates, or it ends on its own), and every observation is stamped on the
    loop clock, so the caller reads an exact virtual timeline. Isolation is
    recorded, never run.
    """
    import taskq.worker.heartbeat as hb_mod

    loop = asyncio.get_running_loop()
    deps = _deps(pool, max_heartbeat_failures)
    shutdown = asyncio.Event()

    async def _recording_isolate(
        _deps: WorkerDeps, _worker_id: object, _shutdown: asyncio.Event
    ) -> None:
        if isolate_sink is not None:
            isolate_sink.append(pool.acquires)
        if isolate_times is not None:
            isolate_times.append(loop.time())
        _shutdown.set()
        pool.script_done.set()

    saved = hb_mod.isolate_self
    hb_mod.isolate_self = _recording_isolate  # type: ignore[method-assign]
    task = asyncio.create_task(
        heartbeat_loop(deps, _WORKER_ID, shutdown, cancel_controller=controller)
    )
    # A loop that ends before the script does (an isolate, an unexpected
    # death) ends the scenario too: waiting on the script alone would park the
    # virtual clock and hide how the loop finished.
    task.add_done_callback(lambda _task: pool.script_done.set())
    try:
        await pool.script_done.wait()
    finally:
        shutdown.set()
        try:
            await task
        finally:
            hb_mod.isolate_self = saved  # type: ignore[method-assign]
    return deps


def _gaps(beats: list[float]) -> list[float]:
    return [b - a for a, b in pairwise(beats)]


def _run_script(
    script: list[str],
    *,
    max_heartbeat_failures: int = 5,
    isolate_sink: list[int] | None = None,
    isolate_times: list[float] | None = None,
) -> tuple[_ScriptedPool, MagicMock]:
    """Run one scripted tick scenario to the end of its script.

    Builds the pool and the cancel-controller double from the same script, so
    the hook script can never drift out of step with the pool's ticks, and
    returns the pool (whose ``starts`` and ``commits`` are the timeline) with
    the deps (whose failure ledger the tests read).
    """
    pool = _ScriptedPool(script)
    deps = run_virtual(
        lambda: _drive(
            pool,
            max_heartbeat_failures=max_heartbeat_failures,
            controller=_ScriptedController(script),
            isolate_sink=isolate_sink,
            isolate_times=isolate_times,
        )
    )
    return pool, deps


# ── 1. Beat-gap bounds across failure and recovery transitions ──────────
#
# A tick's whole timeline is a function of its own awaits, so each script
# below has one exact answer, in virtual seconds from the first tick's start.
# A fast failure (an instant acquire error, a statement that dies instantly,
# the cancel hook, the post-tx drain) costs nothing and then waits the
# quarter-interval prompt retry; an acquire that burns its whole interval
# allowance overruns the interval and retries at once, so all three fail-point
# families land on different timelines.


@pytest.mark.parametrize(
    ("shape", "expected_starts", "expected_commits", "recovery_bound"),
    [
        # A fast failure costs nothing, then waits the quarter-interval retry.
        pytest.param(
            _ACQUIRE_ERROR,
            [0.0, 0.5, 0.625, 1.125],
            [0.0, 0.625, 1.125],
            _RECOVERY_BOUND,
            id=_ACQUIRE_ERROR,
        ),
        # An acquire that burns its whole allowance overruns the interval, so
        # the renewal after it lands a full interval later instead.
        pytest.param(
            _ACQUIRE_TIMEOUT,
            [0.0, 0.5, 1.0, 1.5],
            [0.0, 1.0, 1.5],
            2 * _I + _FLOAT_EPS,
            id=_ACQUIRE_TIMEOUT,
        ),
        pytest.param(
            "mid_command_2",
            [0.0, 0.5, 0.625, 1.125],
            [0.0, 0.625, 1.125],
            _RECOVERY_BOUND,
            id="mid_command_2",
        ),
        pytest.param(
            "mid_command_3",
            [0.0, 0.5, 0.625, 1.125],
            [0.0, 0.625, 1.125],
            _RECOVERY_BOUND,
            id="mid_command_3",
        ),
        pytest.param(
            _HOOK_FAIL,
            [0.0, 0.5, 0.625, 1.125],
            [0.0, 0.625, 1.125],
            _RECOVERY_BOUND,
            id=_HOOK_FAIL,
        ),
        # The post-tx failure lands after the tick committed, so this tick
        # contributes a beat as well as a failure and leaves no gap to recover.
        pytest.param(
            _POST_TX_FAIL,
            [0.0, 0.5, 0.625, 1.125],
            [0.0, 0.5, 0.625, 1.125],
            _I + _FLOAT_EPS,
            id=_POST_TX_FAIL,
        ),
    ],
)
def test_every_fail_point_recovers_inside_the_beat_gap_bound(
    shape: str,
    expected_starts: list[float],
    expected_commits: list[float],
    recovery_bound: float,
) -> None:
    """Fail at every point the loop can fail, recover at that point, and
    hold every bound on the exact virtual timeline: the failed cycle is
    within interval + command_timeout (what _lease_renewal_threshold sizes
    the renewal gate against), renewals stay within
    2 * (interval + command_timeout), and the recovery gap stays inside the
    bound for its shape: (1 + retry fraction) * interval after a fast
    failure, 2 * interval after a full acquire timeout, and interval after
    a committed post-tx failure.

    The exact starts and commits are the regression pin: a full-interval
    sleep after a fast failure pushes the recovery beat to 1.0s, and a hot
    spin (no retry backoff at all) pulls it to 0.5s. Neither can pass here.
    """
    script = [OK, shape, OK, OK]
    pool, deps = _run_script(script)

    assert pool.starts == pytest.approx(expected_starts, abs=_FLOAT_EPS), (
        f"[{shape}] the tick starts landed at {pool.starts!r}, not the exact "
        f"timeline {expected_starts!r} the loop's pacing produces"
    )
    assert pool.commits == pytest.approx(expected_commits, abs=_FLOAT_EPS), (
        f"[{shape}] the renewals landed at {pool.commits!r}, not the exact "
        f"timeline {expected_commits!r} the loop's pacing produces"
    )

    cycle_gaps = _gaps(pool.starts)
    assert max(cycle_gaps) <= _CYCLE_BOUND, (
        f"[{shape}] tick cycle gap of {max(cycle_gaps):.3f}s exceeded the "
        f"lease arithmetic's worst failed cycle {_I + _C}s "
        f"(cycle gaps={cycle_gaps!r}) - the renewal gate's floor no longer "
        "covers what the loop can actually gap"
    )
    renewal_gaps = _gaps(pool.commits)
    assert max(renewal_gaps) <= _RENEWAL_BOUND, (
        f"[{shape}] renewal-to-renewal gap of {max(renewal_gaps):.3f}s exceeded "
        f"the enforced worst renewal span {2 * (_I + _C)}s "
        f"(gaps={renewal_gaps!r}) - the lease is consumed faster between good "
        "renewals than the floor arithmetic accounts for"
    )
    assert pool.commits[1] - pool.commits[0] <= recovery_bound, (
        f"[{shape}] the renewal after the failed tick landed "
        f"{pool.commits[1] - pool.commits[0]:.3f}s after the last good one, past "
        f"the pacing promise {recovery_bound:.3f}s (commits={pool.commits!r}) - a "
        "failed tick is not a beat, it must not also consume the inter-beat "
        "wait the promise exists to spare it"
    )
    assert deps.heartbeat_failures == 0, (
        "the recovery beat must reset the ledger - the scenario ends healthy"
    )


def test_a_failure_chain_holds_the_bound_at_every_link() -> None:
    """One run, every fail point in sequence, each followed by its
    recovery: every consecutive good-beat gap holds the bound, on an exact
    timeline, so a link that over-waits or hot-spins cannot hide behind an
    average."""
    script = [
        OK,
        _ACQUIRE_ERROR,
        OK,
        "mid_command_3",
        OK,
        _POST_TX_FAIL,
        OK,
        _ACQUIRE_TIMEOUT,
        OK,
        _HOOK_FAIL,
        OK,
    ]
    pool, deps = _run_script(script)

    assert pool.starts == pytest.approx(
        [0.0, 0.5, 0.625, 1.125, 1.25, 1.75, 1.875, 2.375, 2.875, 3.375, 3.5],
        abs=_FLOAT_EPS,
    ), f"the failure chain ran the ticks at {pool.starts!r}"
    assert pool.commits == pytest.approx(
        [0.0, 0.625, 1.25, 1.75, 1.875, 2.875, 3.5], abs=_FLOAT_EPS
    ), f"the failure chain landed its renewals at {pool.commits!r}"

    worst_cycle = max(_gaps(pool.starts))
    assert worst_cycle <= _CYCLE_BOUND, (
        f"failure chain tick cycle gap of {worst_cycle:.3f}s exceeded the worst "
        f"failed cycle {_I + _C}s (starts={pool.starts!r}) - the bound must hold "
        "at every link, not on average"
    )
    worst_renewal = max(_gaps(pool.commits))
    assert worst_renewal <= _RENEWAL_BOUND, (
        f"failure chain renewal-to-renewal gap of {worst_renewal:.3f}s exceeded "
        f"the enforced worst renewal span {2 * (_I + _C)}s "
        f"(commits={pool.commits!r})"
    )
    assert deps.heartbeat_failures == 0


def test_consecutive_fast_failures_still_hold_the_bound() -> None:
    """Two consecutive fast failed ticks between good beats: the failed
    cycles stack, each with its own prompt retry, and the bound must still
    hold across the whole outage."""
    script = [OK, _ACQUIRE_ERROR, "mid_command_2", OK, OK]
    pool, deps = _run_script(script)

    assert pool.starts == pytest.approx([0.0, 0.5, 0.625, 0.75, 1.25], abs=_FLOAT_EPS), (
        f"two consecutive fast failures ran the ticks at {pool.starts!r}"
    )
    assert pool.commits == pytest.approx([0.0, 0.75, 1.25], abs=_FLOAT_EPS), (
        f"two consecutive fast failures landed the renewals at {pool.commits!r}"
    )

    worst_cycle = max(_gaps(pool.starts))
    assert worst_cycle <= _CYCLE_BOUND, (
        f"two consecutive fast failures cycled {worst_cycle:.3f}s past the worst "
        f"failed cycle {_I + _C}s (starts={pool.starts!r})"
    )
    worst_renewal = max(_gaps(pool.commits))
    assert worst_renewal <= _RENEWAL_BOUND, (
        f"two consecutive fast failures gapped {worst_renewal:.3f}s past the "
        f"enforced worst renewal span {2 * (_I + _C)}s "
        f"(commits={pool.commits!r})"
    )
    assert deps.heartbeat_failures == 0


# ── 2. Ledger honesty and the enforced worst-cost tick ──────────────────


def test_the_prompt_retry_counts_a_blip_exactly_once() -> None:
    """One failed tick followed by its prompt-retried recovery: the blip
    counts exactly once (the recovery resets the ledger to zero), the retry
    lands one quarter interval after the failure, and the beat after it is
    back on the interval grid."""
    pool, deps = _run_script([_ACQUIRE_ERROR, OK, OK])

    assert pool.starts == pytest.approx([0.0, 0.125, 0.625], abs=_FLOAT_EPS), (
        f"the retried tick started at {pool.starts!r}, not one quarter interval "
        "after the failed tick on the grid of the good beat before it"
    )
    assert pool.commits == pytest.approx([0.125, 0.625], abs=_FLOAT_EPS), (
        f"the recovery beat and its successor committed at {pool.commits!r}"
    )
    assert deps.heartbeat_failures == 0, (
        "prompt retry double-counted the blip - the failed tick "
        "incremented and its retry left the counter non-zero, so repeated "
        "blips would consume the isolate budget twice as fast as documented"
    )


def test_post_tx_failures_count_toward_the_isolate_threshold() -> None:
    """A post-ledger pre-sleep failure (the post-tx drain raising on an
    otherwise-committed tick) is a failed tick: F consecutive ones must
    isolate on the (F+1)-th, exactly like any other failure point."""
    isolate_sink: list[int] = []
    pool, _ = _run_script([_POST_TX_FAIL] * 3, max_heartbeat_failures=2, isolate_sink=isolate_sink)

    assert pool.starts == pytest.approx([0.0, 0.125, 0.25], abs=_FLOAT_EPS), (
        f"each committed-then-failed tick retried a quarter interval later: {pool.starts!r}"
    )
    assert isolate_sink == [3], (
        f"post-tx failures isolated at ticks {isolate_sink!r}, expected tick 3 "
        "(the (F+1)-th consecutive failure) - the ledger missed the last "
        "failure point before the wait block"
    )


def test_a_max_cost_brownout_tick_holds_the_renewal_span() -> None:
    """The compound-brownout blip - a stalled-but-successful acquire, a
    budget-cut command sequence, a teardown close that stalls to its
    bound - is the worst tick the ENFORCED budget admits. One such blip
    between two good beats must gap the renewals by at most the last
    good beat's tail plus the blip's own enforced cost: two
    (interval + command_timeout) spans."""
    pool, _ = _run_script([OK, _MAX_COST, OK])

    # The blip's own enforced cost: the stalled-but-successful acquire and the
    # one command budget its sequence and its teardown share.
    blip_ends = _I + _MAX_COST_ACQUIRE_FRACTION * _I + _C
    assert pool.commits == pytest.approx([0.0, blip_ends], abs=_FLOAT_EPS), (
        f"the recovery beat committed at {pool.commits!r}, not at {_I} + "
        f"{_MAX_COST_ACQUIRE_FRACTION} * {_I} + {_C} (the interval to the blip's "
        "start, its stalled acquire, and one command budget it shares with its "
        "own teardown) - a longer span means the teardown found a second budget "
        "to spend, a shorter one means the sequence was not cut"
    )
    assert pool.starts == pytest.approx([0.0, _I, blip_ends], abs=_FLOAT_EPS)
    renewal_gap = pool.commits[1] - pool.commits[0]
    assert renewal_gap <= _RENEWAL_BOUND, (
        f"one max-cost brownout tick gapped renewals by "
        f"{renewal_gap:.3f}s - past the enforced worst renewal span "
        f"{2 * (_I + _C)}s (the last good beat's tail + the blip's own "
        "acquire + budget + teardown)"
    )


def test_the_max_cost_cascade_fits_the_validator_floor() -> None:
    """F+1 max-cost failed ticks (the validator's own worst cascade, each
    term enforced) from the last good renewal: the isolate decision must
    land inside the cascade floor the settings validator computes from
    the same settings - the lease the validator accepts must outlive the
    cascade its own arithmetic describes. Measured, not modelled: the
    loop runs the real pacing against the scripted worst-case ticks and
    the decision's loop-clock time is compared to the floor."""
    max_failures = 2
    isolate_times: list[float] = []
    isolate_sink: list[int] = []
    pool, _ = _run_script(
        [OK, _MAX_COST, _MAX_COST, _MAX_COST],
        max_heartbeat_failures=max_failures,
        isolate_sink=isolate_sink,
        isolate_times=isolate_times,
    )

    assert pool.starts == pytest.approx([0.0, 0.5, 1.1, 1.7], abs=_FLOAT_EPS), (
        f"the worst-cost cascade ran its ticks at {pool.starts!r}, not back to "
        "back at the enforced cost with no wait to reclaim"
    )
    assert isolate_sink == [max_failures + 2], (
        f"cascade isolated at tick {isolate_sink!r}; with the seed "
        f"beat first, the (F+1)-th = {max_failures + 1} consecutive failure "
        f"is tick {max_failures + 2}"
    )
    # The last good renewal (the seed tick's commit) -> the isolate decision.
    cascade = isolate_times[0] - pool.commits[0]
    assert cascade == pytest.approx(
        _I + (max_failures + 1) * (_MAX_COST_ACQUIRE_FRACTION * _I + _C), abs=_FLOAT_EPS
    ), (
        f"the max-cost cascade took {cascade:.3f}s, not the seed beat's tail "
        f"plus {max_failures + 1} enforced failed cycles"
    )
    # The settings validator's own floor math, mirrored from post_load:
    # the last good beat's tail plus (F+1) enforced failed cycles
    # (acquire + one budget, the sequence and its teardown sharing it).
    floor = max(_I, _C) + (max_failures + 1) * (_I + _C)
    assert cascade <= floor + _FLOAT_EPS, (
        f"observed max-cost cascade took {cascade:.3f}s from the "
        f"last good renewal to the isolate decision, past the settings "
        f"validator's own floor {floor:.3f}s - the validator accepts a "
        "lease equal to this floor, so the lease could expire before the "
        "worker isolates and the reclaim sweep could steal a live worker's "
        "rows."
    )


def test_a_wake_storm_never_advances_the_ledger() -> None:
    """A cancel-NOTIFY storm wakes every inter-tick wait early, one tick at
    a time: the ticks all succeed without ever waiting out the interval, the
    ledger never advances, and a healthy worker is never isolated by the wake
    path."""
    stormed_beats = 5

    async def scenario() -> tuple[_ScriptedPool, MagicMock, list[int]]:
        import taskq.worker.heartbeat as hb_mod

        pool = _ScriptedPool([])  # every tick succeeds, nothing scripted
        deps = _deps(pool, max_heartbeat_failures=2)
        shutdown = asyncio.Event()
        wake = asyncio.Event()
        isolate_sink: list[int] = []

        async def _recording_isolate(
            _deps: WorkerDeps, _worker_id: object, _shutdown: asyncio.Event
        ) -> None:
            isolate_sink.append(pool.acquires)
            _shutdown.set()

        async def _wake_each_tick(ticks: int) -> None:
            # One wake per tick, handed over on the tick that just started:
            # the wake lands after the loop cleared the previous one, so each
            # round buys exactly the next beat and no round is lost.
            for _ in range(ticks):
                await pool.tick_started.get()
                wake.set()

        saved = hb_mod.isolate_self
        hb_mod.isolate_self = _recording_isolate  # type: ignore[method-assign]
        storm = asyncio.create_task(_wake_each_tick(stormed_beats))
        task = asyncio.create_task(
            heartbeat_loop(deps, _WORKER_ID, shutdown, cancel_wake_event=wake)
        )
        try:
            await storm
        finally:
            shutdown.set()
            try:
                await task
            finally:
                hb_mod.isolate_self = saved  # type: ignore[method-assign]
        return pool, deps, isolate_sink

    pool, deps, isolate_sink = run_virtual(scenario)

    assert not isolate_sink, "wake storm isolated a healthy worker"
    assert deps.heartbeat_failures == 0, (
        "wake storm advanced the failure ledger without any failed tick"
    )
    assert pool.acquires >= stormed_beats, (
        f"expected at least {stormed_beats} heartbeat ticks during the wake "
        f"storm, got {pool.acquires}"
    )
    assert pool.starts == pytest.approx([0.0] * pool.acquires, abs=_FLOAT_EPS), (
        f"every storm-woken beat must land on the instant the wake fired, with "
        f"no interval wait in between; got {pool.starts!r}"
    )


# ── 3. The isolate cadence against the validator's own floor math ────────

# Real-PG numbers: F=2, I=0.5, c=0.1 -> the validator's cascade floor is
# max(I, c) + (F+1) * (I + c) = 0.5 + 3 * 0.6 = 2.3s, and the lease is set
# to exactly that floor (the validator allows equality): the cascade must
# fit inside the lease with nothing to spare but the validator's own math.
_PG_I = 0.5
_PG_C = 0.1
_PG_F = 2
_PG_LEASE = max(_PG_I, _PG_C) + (_PG_F + 1) * (_PG_I + _PG_C)


async def _pg_setup(pg_dsn: str, overrides: dict[str, str]) -> tuple[object, WorkerDeps, str]:
    from taskq.migrate import apply_pending
    from taskq.testing.settings import make_integration_settings
    from taskq.worker.deps import open_worker_deps

    merged: dict[str, str] = {
        "HEARTBEAT_INTERVAL": str(_PG_I),
        "HEARTBEAT_COMMAND_TIMEOUT": str(_PG_C),
        "MAX_HEARTBEAT_FAILURES": str(_PG_F),
        "CANCELLATION_GRACE_PERIOD": "0.0",
        "CLEANUP_GRACE_PERIOD": "0.0",
    }
    merged.update(overrides)
    settings = make_integration_settings(pg_dsn, **merged)
    schema = settings.schema_name
    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()
    from contextlib import AsyncExitStack

    stack = AsyncExitStack()
    deps: WorkerDeps = await stack.enter_async_context(open_worker_deps(settings))
    return stack, deps, schema


@pytest.mark.integration
@pytest.mark.load_sensitive  # Why: races real wall-clock isolation cascade against a 2.3s Postgres lock lease at the exact validator floor.
async def test_the_isolate_decision_fits_the_validator_floor_and_beats_the_lease(
    pg_dsn: str,
) -> None:
    """Real PG, the lease at EXACTLY the validator's cascade floor: every
    acquire fails, the isolate decision fires on exactly the (F+1)-th
    consecutive failure, its observed wall clock fits the floor the
    validator computes from the same settings, and at the decision
    instant the running job's lease is still VALID - the reclaim sweep's
    deadline never beat the cascade, the isolate's own guarded UPDATE is
    what transitions the row."""
    from taskq.testing.pg import create_running_job, create_worker

    stack, deps, schema = await _pg_setup(pg_dsn, {"LOCK_LEASE": str(_PG_LEASE)})
    try:
        assert deps.settings.pg_dsn_direct is not None
        worker_id = new_uuid()
        real_pool = deps.heartbeat_pool

        async with real_pool.acquire() as conn:
            await create_worker(conn, schema, worker_id)
            job_id = await create_running_job(
                conn,
                schema,
                worker_id,
                # Seeded from the server's own clock: the lease is compared
                # against PG's clock_timestamp(), so a host clock skewed from
                # the container's would silently move the deadline the test
                # means to pin.
                lock_expires_at=await pg_now(conn) + timedelta(seconds=_PG_LEASE),
            )

        class _DeadPool:
            """Every acquire fails instantly with a transient error."""

            def __init__(self) -> None:
                self.acquires = 0

            def acquire(self, *, timeout: float | None = None) -> object:
                del timeout
                self.acquires += 1
                raise asyncpg.PostgresConnectionError("simulated: PG is unavailable")

            async def close(self) -> None:
                return None

        dead_pool = _DeadPool()
        deps.heartbeat_pool = dead_pool  # type: ignore[assignment]

        import taskq.worker.heartbeat as hb_mod

        observed: dict[str, object] = {}
        observed_row: dict[str, object] | None = None
        real_isolate = hb_mod.isolate_self

        async def _spy_isolate(
            spy_deps: WorkerDeps, spy_worker_id: UUID, spy_shutdown: asyncio.Event
        ) -> None:
            # The observation point: the isolate decision's wall clock,
            # and the row's state at that instant - before isolate's own
            # writes move it.
            nonlocal observed_row
            observed["elapsed"] = time.monotonic() - started
            async with real_pool.acquire() as conn:
                observed_row = dict(
                    await conn.fetchrow(
                        f"SELECT status::text AS status, "  # noqa: S608
                        f"locked_by_worker, "
                        f"lock_expires_at > clock_timestamp() AS lease_valid "
                        f'FROM "{schema}".jobs WHERE id = $1',
                        job_id,
                    )  # type: ignore[arg-type]
                )
            await real_isolate(spy_deps, spy_worker_id, spy_shutdown)

        hb_mod.isolate_self = _spy_isolate  # type: ignore[method-assign]
        shutdown = asyncio.Event()
        started = time.monotonic()
        task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
        try:
            await asyncio.wait_for(shutdown.wait(), timeout=15.0)
            await asyncio.wait_for(task, timeout=5.0)
        finally:
            hb_mod.isolate_self = real_isolate  # type: ignore[method-assign]

        assert dead_pool.acquires == _PG_F + 1, (
            f"isolate decision fired after {dead_pool.acquires} failed "
            f"ticks, expected exactly the (F+1)-th = {_PG_F + 1}"
        )
        elapsed = float(observed["elapsed"])
        floor = max(_PG_I, _PG_C) + (_PG_F + 1) * (_PG_I + _PG_C)
        assert elapsed <= floor + 0.5, (
            f"cascade took {elapsed:.3f}s to reach the isolate "
            f"decision, past the settings validator's own floor math "
            f"({floor}s) + scheduling slack - the observed cascade no longer "
            "fits the invariant the validator enforces"
        )
        row = observed_row
        assert row is not None, "isolate spy never captured the job row"
        assert row["status"] == "running", (
            f"at the isolate decision the job was {row['status']!r} - a "
            "reclaim beat the cascade to the lease, the worker never got the "
            "chance to hand its own rows back"
        )
        assert row["lease_valid"], (
            "lease had already expired at the isolate decision - the "
            "cascade's wall clock exceeded the lease the validator sizes at "
            "max(interval, command_timeout) + (F+1) * (interval + command_timeout)"
        )
        # The isolate completed its own transitions: the job (transient,
        # attempt 1 of 3) is re-pended for the fleet.
        async with real_pool.acquire() as conn:
            final = await conn.fetchval(
                f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',  # noqa: S608
                job_id,
            )
        assert final == "pending", f"after isolate_self the re-pend arm left the job {final!r}"
    finally:
        await stack.aclose()  # type: ignore[attr-defined]


# ── 4. The stamp window under contention ─────────────────────────────────


def _crash_deps(settings: WorkerSettings, registry: ActiveJobRegistry) -> MagicMock:
    deps = MagicMock(spec=WorkerDeps)
    deps.settings = settings
    deps.disowned_jobs = set()
    deps.progress_buffers = {}
    deps.worker_pool = None
    deps.redis_client = None
    deps.shutdown_started_at = None
    deps.active_jobs = registry
    return deps


def _crash_settings() -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_SCHEMA_NAME": "taskq_test",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.4",
            "TASKQ_TERMINATION_GRACE_PERIOD": "20.0",
        }
    )


@pytest.mark.parametrize("gate_at", ["pre_stamp", "post_stamp"])
async def test_a_crash_racing_fresh_claims_never_phantom_cancels(gate_at: str) -> None:
    """Looped, forced interleavings: a pre-registered job and a fresh
    claim whose registration completes around the crash's stamp - the
    stamp-to-delivery gap - must both end in exactly one legal state,
    with zero phantom cancels and zero lost interrupts, whatever order
    the registration, the stamp, and the group's cancellation sweep land
    in."""
    for i in range(15):
        backend: _FakeBackend = FakeBackend()
        settings = _crash_settings()
        registry = ActiveJobRegistry()
        deps = _crash_deps(settings, registry)
        job = make_job_row()  # the pre-registered job the crash interrupts
        racing = make_job_row()  # the fresh claim racing the stamp
        crash_go = asyncio.Event()
        shutdown_event = asyncio.Event()
        stamped = asyncio.Event()
        claim_gate = asyncio.Event()
        real_register = registry.register

        async def gated_register(
            job_id: object,
            task: object,
            ctx: object,
            *,
            routing_queue: str | None = None,
        ) -> object:
            # Only the racing claim is parked: until the test's chosen
            # instant in the stamp window, then a scheduling breath, then
            # the real registration. The pre-registered job passes through.
            # The signature mirrors ActiveJobRegistry.register's
            # (job_id, task, ctx, *, routing_queue=...) so a mismatched arity
            # cannot fail consumer registration and make the test pass vacuously.
            if job_id == racing.id:
                await claim_gate.wait()
                await asyncio.sleep(0)
            return await real_register(job_id, task, ctx, routing_queue=routing_queue)  # type: ignore[arg-type]

        registry.register = gated_register  # type: ignore[method-assign]

        async def body(_running: object, _ctx: object) -> object:
            await asyncio.sleep(3600)
            return {"unreachable": True}

        async def consumer(target: object) -> None:
            await consume_one_job(
                as_backend(backend),
                target,  # type: ignore[arg-type]
                _WORKER_ID,
                deps=deps,  # type: ignore[arg-type]
                run_actor=body,  # type: ignore[arg-type]
                actor_config=default_actor_config(),
                payload_type=EmptyPayload,
                clock=FakeClock(_NOW),
                active_jobs=registry,
            )

        async def crashing() -> None:
            await crash_go.wait()
            if gate_at == "pre_stamp":
                # Release the racing claim before the stamp: it must be
                # registered (and so stamped) before the group cancels.
                claim_gate.set()
                await wait_for_condition(
                    lambda: registry.get(racing.id) is not None,
                    description="the racing claim's registration",
                    timeout=5.0,
                )
            _stamp_interrupt_origins(deps)
            stamped.set()
            if gate_at == "post_stamp":
                # Release the racing claim inside the stamp-to-delivery
                # gap: the stamp has run, the group's cancellation sweep
                # has not reached this consumer yet.
                claim_gate.set()
            shutdown_event.set()
            raise RuntimeError("leader sweep hit a dead PG")

        try:
            async with asyncio.TaskGroup() as tg:
                spawn = _make_sibling_spawner(tg, shutdown_event, deps)
                spawn(consumer(job))
                spawn(consumer(racing))
                spawn(crashing())
                await wait_for_condition(
                    lambda: registry.get(job.id) is not None,
                    description="the first consumer's registration",
                    timeout=5.0,
                )
                crash_go.set()
        except BaseExceptionGroup:
            pass

        cancelled = list(backend.mark_cancelled_calls)  # type: ignore[union-attr]
        interrupted = list(backend.mark_interrupted_calls)  # type: ignore[union-attr]
        assert not cancelled, (
            f"iter {i} ({gate_at}): a claim racing the crash terminalised "
            f"as a cancel - a phantom operator cancel no operator issued "
            f"({cancelled!r})"
        )
        for target in (job, racing):
            its_cancels = [c for c in cancelled if c["job_id"] == target.id]  # type: ignore[union-attr]
            its_interrupts = [c for c in interrupted if c["job_id"] == target.id]  # type: ignore[union-attr]
            assert not its_cancels, (
                f"iter {i} ({gate_at}): job {target.id} terminalised as a "
                "cancel - a phantom operator cancel no operator issued"
            )
            assert len(its_interrupts) <= 1, (
                f"iter {i} ({gate_at}): job {target.id} wrote more than "
                "one interrupt - not exactly one legal state"
            )
            if registry.get(target.id) is not None:
                assert its_interrupts, (
                    f"iter {i} ({gate_at}): job {target.id} was registered "
                    "when the crash tore the group down but was never released "
                    "to the fleet - a lost interrupt"
                )
        assert interrupted, (
            f"iter {i} ({gate_at}): no job was released to the fleet - "
            "the pre-registered job's interrupt was lost"
        )


# ── 5. Event-loop starvation: a held loop thread is a slow beat, not a ───
# ── failed one ──────────────────────────────────────────────────────────


def test_a_stalled_loop_never_isolates_a_live_worker() -> None:
    """When the loop thread is held long enough to starve the beat, every
    tick still SUCCEEDS: the ledger never advances and no isolate fires.

    The stall is injected into the loop clock while a tick is in flight, which
    is what CPU contention does to the loop: time passes and no task runs. The
    stalled beat is late by exactly the injected stall, and the next beat is
    anchored to its start, so the cadence catches up on the interval grid
    instead of drifting. The real-clock form of this claim (scheduling lag
    against real Postgres) lives in ``tests/test_heartbeat_cadence.py``.
    """
    isolate_sink: list[int] = []
    pool, deps = _run_script(
        [OK, _LOOP_STALLED, OK, OK], max_heartbeat_failures=2, isolate_sink=isolate_sink
    )

    assert pool.starts == pytest.approx([0.0, 0.5, 1.0, 1.5], abs=_FLOAT_EPS), (
        f"the stalled loop ran its ticks at {pool.starts!r}, not on the interval grid"
    )
    beat_gaps = _gaps(pool.commits)
    assert beat_gaps == pytest.approx(
        [_I + _STALLED_LOOP_SECONDS, _I - _STALLED_LOOP_SECONDS, _I], abs=_FLOAT_EPS
    ), (
        f"the held beat gapped the renewals by {beat_gaps!r}: it must be "
        f"late by exactly the injected stall {_STALLED_LOOP_SECONDS}s, and the beat "
        "after it must be anchored to the stalled beat's start, so the cadence "
        "catches up on the interval grid instead of the stall being added to every "
        "following beat"
    )
    assert not isolate_sink, "a held loop thread isolated a live worker"
    assert deps.heartbeat_failures == 0, (
        "starvation advanced the failure ledger though every tick succeeded - "
        "slow beats are not failed beats"
    )

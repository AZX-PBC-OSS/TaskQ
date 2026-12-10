"""The sweep loop's ``job_events`` retention wiring.

The retention seam itself (``sweep_expired_events`` - one bounded,
committed batch per call, the crash-reclaim outbox slice carved out) is
pinned against real Postgres by ``tests/test_job_retention_sweep.py``
and ``tests/test_denial_and_retention_bounds.py``. What those files
cannot see is the LEADER LOOP's driving of the seam: the block inside
``_sweep_loop`` must run one batch per tick with the operator's
configured window and batch size under the prune family's per-batch
server-side bound, and the settings-level disable
sentinel (``timedelta(0)``) must keep the tick from invoking the sweep
at all - the wiring contract, the same tier as
``tests/test_leader_sweep_reclaim_drain_wiring.py`` pins for the
pending-reclaim drain.
"""

import asyncio
from collections import deque
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.backend.clock import Clock
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.worker._leader_shared import SweepContext
from taskq.worker._leader_sweeps import _prune_statement_timeout_ms
from taskq.worker.deps import WorkerDeps


class _FakeConn:
    """The deps' connection shell (close/is_closed only).

    FAIL CLOSED (the house rule): no statement may
    flow through this double — the loop's statement-bearing paths are
    either intercepted by the backend/registry doubles above or converted
    to the real fixture (tests/test_leader_sweep_wiring_pg.py). A
    statement reaching this class is a wiring drift; the raise names it.
    """

    async def execute(self, sql: str, *args: object) -> str:
        raise AssertionError(
            f"no statement may reach the wiring pack's conn shell: {sql!r} - "
            "the statement-bearing paths converted to "
            "tests/test_leader_sweep_wiring_pg.py"
        )

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        raise AssertionError(f"no statement may reach the wiring pack's conn shell: {sql!r}")

    async def fetchval(self, sql: str, *args: object) -> object:
        raise AssertionError(f"no statement may reach the wiring pack's conn shell: {sql!r}")

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        raise AssertionError(f"no statement may reach the wiring pack's conn shell: {sql!r}")

    async def close(self) -> None:
        pass

    def is_closed(self) -> bool:
        return False


class _FakePool:
    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[_FakeConn, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        yield _FakeConn()


class _RetentionBackend:
    """Backend double exposing the PG-only sweep surface the leader
    section gates on, recording every ``sweep_expired_events`` call.

    ``reclaim_expired_locks`` / ``deadline_sweep`` return 0 so no drain
    runs; the PG-only sweeps (``sweep_leaked_reservation_slots`` /
    ``sweep_expired_results``) exist so the ``hasattr`` gate around the
    retention block is entered, and return 0 for the same reason.

    ``statement_timeout_ms`` is required, not defaulted: the real
    ``PostgresBackend`` signature has a default, so a double that mirrors it
    would let a loop that stopped passing the bound keep passing this file
    with the very value the default happens to equal (80% of the default
    ``dispatcher_command_timeout`` is 4000 ms, the prune family's constant).
    The wiring test also uses a non-default dispatcher timeout, so hardcoding
    the prune constant cannot stand in for deriving the configured bound.
    """

    def __init__(self, outcomes: list[int | Exception] | None = None) -> None:
        self.retention_calls: list[dict[str, object]] = []
        self.leaked_slots_calls = 0
        self._outcomes: deque[int | Exception] = deque(outcomes or ())

    async def reclaim_expired_locks(self, cancel_grace: timedelta, cleanup_grace: timedelta) -> int:
        return 0

    async def deadline_sweep(self) -> int:
        return 0

    async def sweep_leaked_reservation_slots(
        self, conn: object, *, schema: str, batch_size: int
    ) -> int:
        self.leaked_slots_calls += 1
        return 0

    async def sweep_expired_results(
        self, conn: object, *, schema: str, batch_size: int, workflows_enabled: bool = True
    ) -> int:
        return 0

    async def prune_closed_dead_letters(self, retention: timedelta, *, batch_size: int) -> int:
        return 0

    async def sweep_expired_events(
        self,
        conn: object,
        *,
        schema: str,
        retention: timedelta,
        batch_size: int,
        statement_timeout_ms: int,
    ) -> int:
        self.retention_calls.append(
            {
                "schema": schema,
                "retention": retention,
                "batch_size": batch_size,
                "statement_timeout_ms": statement_timeout_ms,
            }
        )
        if self._outcomes:
            outcome = self._outcomes.popleft()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        return 0


def _deps(
    event_retention_period: str,
    *,
    extra: dict[str, str] | None = None,
) -> WorkerDeps:
    raw = {
        "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
        "TASKQ_SWEEP_INTERVAL": "0.01",
        "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "6",
        "TASKQ_EVENT_RETENTION_PERIOD": event_retention_period,
    }
    if extra:
        raw.update(extra)
    settings = WorkerSettings.load_from_dict(raw, validate=False)
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]  # Why: test double for asyncpg.Pool
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    # The retention block lives in the leader-gated section of the tick.
    deps.is_leader.set()
    return deps


def _ctx(deps: WorkerDeps, backend: _RetentionBackend) -> SweepContext:
    clock: Clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    return SweepContext(
        deps=deps,
        backend=backend,  # type: ignore[arg-type]  # Why: test double for the Backend protocol
        clock=clock,
        worker_id=new_uuid(),
        rate_limit_registry=None,
    )


async def _run_loop_until(ctx: SweepContext, done: Callable[[], bool]) -> None:
    import taskq.worker._leader_sweeps as sweeps_mod
    from tests._loop_control import managed_loop

    async with managed_loop(lambda shutdown: sweeps_mod._sweep_loop(ctx, shutdown)):
        for _ in range(200):
            if done():
                break
            await asyncio.sleep(0.01)


async def test_sweep_loop_drives_event_retention_with_configured_window() -> None:
    """One leader tick invokes the retention sweep once, on the dispatcher
    pool, with the operator's configured window, batch size and the prune
    family's per-batch server-side bound - the wiring that turns
    ``sweep_expired_events`` into the retention drain (one committed batch
    per tick, deliberately not a ``_drain_bounded`` drain)."""
    deps = _deps(event_retention_period="3d")
    backend = _RetentionBackend()
    ctx = _ctx(deps, backend)

    await _run_loop_until(ctx, lambda: bool(backend.retention_calls))

    assert backend.retention_calls, (
        "the leader tick did not invoke sweep_expired_events - the retention "
        "seam exists but nothing drives it, so job_events rows older than the "
        "horizon are never reclaimed by the drain tick"
    )
    call = backend.retention_calls[0]
    assert call["retention"] == deps.settings.event_retention_period, (
        "the tick must drive the sweep with the configured "
        "event_retention_period, not a hardcoded window"
    )
    assert call["batch_size"] == deps.settings.event_retention_batch_size, (
        "the tick must drive the sweep with the configured "
        "event_retention_batch_size - the bound that keeps one tick's DELETE "
        "constant-size against any backlog"
    )
    assert call["schema"] == deps.settings.schema_name
    forwarded_timeout_ms = call["statement_timeout_ms"]
    assert isinstance(forwarded_timeout_ms, int), "the batch bound must ride as an int"
    assert forwarded_timeout_ms == _prune_statement_timeout_ms(
        deps.settings.dispatcher_command_timeout
    ), (
        "the tick must forward the prune family's per-batch server-side bound - "
        "without it the sweep runs unbounded, and a DELETE that merely runs slow "
        "holds its transaction open past the pool's client-side deadline"
    )
    assert forwarded_timeout_ms < deps.settings.dispatcher_command_timeout * 1000, (
        "the server-side abort must land strictly inside the pool's client-side "
        "command timeout, which otherwise fires first as an opaque TimeoutError"
    )


async def test_disabled_event_retention_never_invokes_the_sweep() -> None:
    """``timedelta(0)`` is the settings-level disable sentinel: the tick
    must not invoke the retention sweep at all (a disabled sweep acquires
    no connection and deletes nothing), while the rest of the leader
    section - proven by the sibling sweep on the same gate - keeps
    running."""
    deps = _deps(event_retention_period="0")
    backend = _RetentionBackend()
    ctx = _ctx(deps, backend)

    # Two full leader-section passes (the leaked-slots sweep shares the
    # retention block's hasattr gate, so its calls prove the gate was
    # entered and evaluated).
    await _run_loop_until(ctx, lambda: backend.leaked_slots_calls >= 2)

    assert backend.leaked_slots_calls >= 2, (
        "fixture broken: the loop did not run the leader section's gated block"
    )
    assert not backend.retention_calls, (
        "a disabled retention sweep (event_retention_period=timedelta(0)) "
        "must never invoke sweep_expired_events - zero is the documented "
        "disable sentinel, and a sweep that ran anyway would delete every "
        "event older than 'now'"
    )


async def test_event_retention_latches_reduced_batch_size_after_deadline_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated deadline cancellations latch ``job_events_retention`` to the
    reduced batch tier and publish label-matched used/configured gauges.

    Non-deadline transient errors must not count toward the breaker, and once
    latched the reduced tier persists across subsequent successful ticks.
    """
    import taskq.worker._leader_sweeps as sweeps_mod

    async def _noop_sweep(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(otel_mod, "_otel_enabled", True)
    monkeypatch.setattr(sweeps_mod, "cleanup_stale_workers", _noop_sweep)
    monkeypatch.setattr(sweeps_mod, "complete_stale_batches", _noop_sweep)
    deps = _deps(
        event_retention_period="3d",
        extra={
            "TASKQ_EVENT_RETENTION_BATCH_SIZE": "1000",
            "TASKQ_EVENT_WRITER_REDUCED_BATCH_DIVISOR": "4",
            "TASKQ_SWEEP_BREAKER_FAILURE_THRESHOLD": "2",
            "TASKQ_WORKFLOWS_ENABLED": "false",
        },
    )
    backend = _RetentionBackend(
        outcomes=[
            # Non-deadline transient errors must not latch the breaker.
            asyncpg.ConnectionDoesNotExistError("connection lost"),
            asyncpg.ConnectionDoesNotExistError("connection lost"),
            # Two consecutive deadline cancellations reach threshold=2 and latch.
            asyncpg.QueryCanceledError("canceling statement due to statement timeout"),
            asyncpg.QueryCanceledError("canceling statement due to statement timeout"),
            # Subsequent ticks run at the latched reduced tier (1000 // 4 = 250)
            # and stay reduced even after succeeding.
            250,
            0,
        ]
    )
    ctx = _ctx(deps, backend)

    await _run_loop_until(ctx, lambda: len(backend.retention_calls) >= 6)

    observed_sizes = [call["batch_size"] for call in backend.retention_calls[:6]]
    assert observed_sizes == [1000, 1000, 1000, 1000, 250, 250], (
        "non-deadline errors must leave the batch at 1000; two consecutive "
        "deadline timeouts must latch the reduced tier (250) for subsequent ticks"
    )
    assert otel_mod._sweep_batch_size_cache["job_events_retention"] == 250  # pyright: ignore[reportPrivateUsage]  # Why: asserting the gauge cache that backs TaskQSweepDegraded.
    assert otel_mod._sweep_batch_size_configured_cache["job_events_retention"] == 1000  # pyright: ignore[reportPrivateUsage]  # Why: asserting the label-matched configured gauge cache.

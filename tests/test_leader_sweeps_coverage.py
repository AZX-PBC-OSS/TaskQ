"""Coverage for ``taskq.worker._leader_sweeps`` loop functions.

Exercises branches not covered by ``test_leader.py``:

- ``_sweep_loop``: ``NotImplementedError`` paths for
  ``reclaim_expired_locks`` and ``deadline_sweep`` (the ``_err`` helper).
- ``_sweep_loop``: the ``sweep_leaked_reservation_slots`` /
  ``sweep_expired_results`` / ``cleanup_stale_workers`` block and its
  connection-error handlers.
- ``_archive_expiry_loop``: lock-not-acquired warning, and the
  ``continue`` when not leader after a cron timeout.
- ``_queue_depth_loop`` / ``_reservation_slots_loop``: success, sampling
  failure, and invalid-schema early return.
- ``_stranded_jobs_loop``: invalid-schema early return and the warning
  path for pending jobs with no actor_config.
"""

import asyncio
import contextlib
import time
from collections import deque
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog

from taskq._ids import new_uuid
from taskq.backend.clock import Clock
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import LeaderTerm, WorkerDeps
from taskq.worker.leader import MaintenanceLeader
from tests._ns_patch import module_ns_proxy

# ── Test doubles ─────────────────────────────────────────────────────────


class _FakeTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


class FakeConn:
    """asyncpg.Connection stand-in with configurable fetch/fetchval/execute."""

    def __init__(
        self,
        *,
        fetchval_result: object = None,
        fetch_rows: list[dict[str, object]] | None = None,
        fetchrow_result: Mapping[str, object] | None = None,
        execute_result: str = "DELETE 0",
        fetch_exc: BaseException | None = None,
    ) -> None:
        self._fetchval_result = fetchval_result
        self._fetch_rows = fetch_rows
        self._fetchrow_result = fetchrow_result
        self._execute_result = execute_result
        self._fetch_exc = fetch_exc
        self.fetchval_calls: list[tuple[str, tuple[object, ...]]] = []
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []
        self.fetchrow_calls: list[tuple[str, tuple[object, ...]]] = []

    async def fetchval(self, sql: str, *args: object) -> object:
        self.fetchval_calls.append((sql, args))
        return self._fetchval_result

    async def execute(self, sql: str, *args: object) -> str:
        self.execute_calls.append((sql, args))
        return self._execute_result

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.fetch_calls.append((sql, args))
        if self._fetch_exc is not None:
            raise self._fetch_exc
        return self._fetch_rows if self._fetch_rows is not None else []

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        self.fetchrow_calls.append((sql, args))
        return self._fetchrow_result

    async def close(self) -> None:
        pass

    def is_closed(self) -> bool:
        return False

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()


class _WorkflowCapableBackend:
    """The one capability marker the sampler's workflow gate reads (the other
    leader arms are not exercised by these loop units)."""

    workflow_sweeps_capable = True


class FakePool:
    """asyncpg.Pool stand-in yielding FakeConn instances."""

    def __init__(self, conn: FakeConn | None = None) -> None:
        self._fixed_conn = conn
        self._conns: list[FakeConn] = []
        self.acquire_count = 0

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        self.acquire_count += 1
        if self._fixed_conn is not None:
            yield self._fixed_conn
        else:
            conn = FakeConn()
            self._conns.append(conn)
            yield conn


# ── Factories ─────────────────────────────────────────────────────────────


def _worker_settings(**overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"TASKQ_PG_DSN": "postgresql://x:x@localhost/x"}
    for key, value in overrides.items():
        data[f"TASKQ_{key}"] = value
    return WorkerSettings.load_from_dict(data, validate=False)


def _make_deps(
    *,
    dispatcher_pool: FakePool | None = None,
    worker_pool: FakePool | None = None,
    is_leader: bool = False,
    heartbeat_interval: float = 0.5,
    sweep_interval: float | None = None,
    pg_is_pooled: bool = False,
) -> WorkerDeps:
    overrides: dict[str, str] = {
        "HEARTBEAT_INTERVAL": str(heartbeat_interval),
        # 3.0 + the tiny command timeout satisfies the cascade
        # floor: 4 * (0.5 + 2 * 0.1) = 2.8 <= 3.0.
        "HEARTBEAT_COMMAND_TIMEOUT": "0.1",
        "LOCK_LEASE": "3.0",
        "WATCHDOG_LOOP_LAG_BUDGET": "1.2",
        "WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
        "WATCHDOG_CHECK_INTERVAL": "0.25",  # the lag lattice: check < warn (the F6 storm refusal)
        "MAX_HEARTBEAT_FAILURES": "3",
        "CANCELLATION_GRACE_PERIOD": "0.0",
        "CLEANUP_GRACE_PERIOD": "0.0",
    }
    if sweep_interval is not None:
        overrides["SWEEP_INTERVAL"] = str(sweep_interval)
    if pg_is_pooled:
        overrides["PG_IS_POOLED"] = "true"
    settings = _worker_settings(**overrides)
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=dispatcher_pool or FakePool(),  # type: ignore[arg-type]  # Why: FakePool drop-in for asyncpg.Pool in unit tests.
        heartbeat_pool=worker_pool or FakePool(),  # type: ignore[arg-type]
        worker_pool=worker_pool or FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=FakeConn(),  # type: ignore[arg-type]
    )
    if is_leader:
        deps.is_leader.set()
    return deps


def _mem_backend() -> InMemoryBackend:
    """InMemoryBackend wired to the standard FakeClock start time."""
    return InMemoryBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))


def _make_leader(
    *,
    backend: object,
    deps: WorkerDeps | None = None,
    clock: Clock | None = None,
) -> MaintenanceLeader:
    clk = clock or FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    d = deps or _make_deps()
    return MaintenanceLeader(d, new_uuid(), backend, clock=clk)  # type: ignore[arg-type]  # Why: backend is a test double satisfying the Backend protocol at runtime.


async def _stop_loop(
    task: asyncio.Task[object], shutdown: asyncio.Event, delay: float = 0.0
) -> None:
    """Optionally wait *delay* seconds, set shutdown, cancel, and suppress
    CancelledError.

    The default is a single deterministic yield: a nonzero default would
    be a hope-sleep - every caller that needs the loop to have done work
    first must wait for that work's own observable instead.
    """
    await asyncio.sleep(delay)
    shutdown.set()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_emit_marker_sweep_declares_the_dispatchers_pooler_topology(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The maintenance stamp gets the same stale-render protection as runners.

    ``sweep_emit_markers`` adopts capacity inside per-flow transactions on the
    dispatcher pool. On a declared pooler its WorkflowSql must verify a PG 19
    metadata claim before writing; the direct default would re-open the 42601
    caller-transaction defect outside FlowRunner.
    """
    from dataclasses import replace

    from taskq.workflows import _emit

    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: isolate the production table's marker entry without running unrelated sweeps.

    def _marker_only_spec(*args: object, **kwargs: object) -> object:
        spec = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name != "wf_emit_marker_sweep":  # pyright: ignore[reportAttributeAccessIssue]  # Why: real_spec constructs the production SweepSpec.
            return replace(spec, gated_on=("_not_the_marker_sweep",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _marker_only_spec)
    called = asyncio.Event()
    seen: list[bool] = []

    async def _capture(pool: object, wsql: object) -> int:
        seen.append(wsql.prefer_sql)  # pyright: ignore[reportAttributeAccessIssue]  # Why: the production call supplies WorkflowSql.
        called.set()
        return 0

    monkeypatch.setattr(_emit, "sweep_emit_markers", _capture)

    class _WorkflowBackend:
        workflow_sweeps_capable = True

    deps = _make_deps(is_leader=True, sweep_interval=0.01, pg_is_pooled=True)
    ctx = SweepContext(
        deps=deps,
        backend=_WorkflowBackend(),  # type: ignore[arg-type]  # Why: every non-marker spec is gated off above; the marker needs only this capability attribute.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await asyncio.wait_for(called.wait(), timeout=2)
    finally:
        await _stop_loop(task, shutdown)

    assert seen == [True]


async def test_wf_join_rederive_call_counts_a_cancelled_parent_batch_as_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``wf_join_rederive_call`` must report a cancelled-parent batch as work.

    The sweep terminalizes one bounded batch of unreachable joins per
    statement, so a burst deeper than ``event_writer_batch_size`` only clears
    within one tick if the drain sees it. ``roots_updated`` cannot stand in:
    a run whose unreachable join sits beside live work has no root to
    terminalize, so the count is the only signal that the pass did anything.
    An omitted field leaves every join past the first batch waiting for the
    next ``sweep_interval``.

    The sweep itself is stubbed (the arithmetic is what this unit owns); its
    real writes are covered against PostgreSQL by
    ``tests/test_wf_sweep_terminal_accounting.py`` and the batch-progress
    probes.
    """
    from dataclasses import replace

    from taskq.workflows import _sweep, engine

    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: isolate the production table's join-rederive entry without running unrelated sweeps.

    def _join_rederive_only_spec(*args: object, **kwargs: object) -> object:
        spec = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name != "wf_join_rederive":  # pyright: ignore[reportAttributeAccessIssue]  # Why: real_spec constructs the production SweepSpec.
            return replace(spec, gated_on=("_not_the_join_rederive",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _join_rederive_only_spec)
    monkeypatch.setattr(engine, "render_workflow_sql", engine.WorkflowSql.build)

    calls: list[int] = []

    async def _rederive_stub(
        pool: object,
        wsql: object,
        *,
        batch_size: int = 0,
        orphan_blocking_reason: str = "",
        failed_parent_blocking_reason: str = "",
        flow_dead_blocking_reason: str = "",
    ) -> object:
        # The whole call's arguments are modelled so this double cannot drift from
        # the real signature; the pass's own shape is what the assertions read.
        del pool, wsql, orphan_blocking_reason, failed_parent_blocking_reason
        del flow_dead_blocking_reason
        calls.append(batch_size)
        # The first pass terminalizes one unreachable join; the drain's second
        # pass finds nothing left — the batch shape a deep burst produces.
        return _sweep.SweepResult(
            blocked=0,
            reconciled=0,
            firable=0,
            cancelled_parent=1 if len(calls) == 1 else 0,
        )

    monkeypatch.setattr(_sweep, "sweep_join_rederive", _rederive_stub)

    # A long interval so a second call can only be the in-tick drain: one
    # call per ``sweep_interval`` would clear the burst a minute at a time.
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = SweepContext(
        deps=deps,
        backend=_WorkflowCapableBackend(),  # type: ignore[arg-type]  # Why: every other spec is gated off above; the join arm needs only this capability attribute.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(calls) >= 2,
            description=(
                "a cancelled-parent batch must engage the in-tick drain: the "
                "returned work count must include summary.cancelled_parent"
            ),
            timeout=2.0,
        )
    finally:
        await _stop_loop(task, shutdown)

    assert calls == [deps.settings.event_writer_batch_size] * 2, (
        "expected the initial pass plus exactly one drain pass (both at the "
        "configured batch bound), got "
        f"{calls} — a return value omitting summary.cancelled_parent clears one "
        "batch per sweep_interval instead of one tick"
    )


class _InstantCroniter:
    """Croniter stub that always fires ~50 ms in the future."""

    def __init__(self, expr: str, start_time: object) -> None:
        pass

    def get_next(self, dt_type: type[datetime]) -> datetime:
        return datetime.now(UTC) + timedelta(seconds=0.05)


# ── _sweep_loop: NotImplementedError paths ────────────────────────────────


class _NotImplBackend:
    """Backend whose reclaim/deadline sweeps raise NotImplementedError.

    Records each attempt so tests can bounded-wait for the sweeps to
    actually run instead of sleeping and hoping the loop reached them.
    """

    def __init__(self) -> None:
        self.reclaim_calls = 0
        self.deadline_calls = 0

    async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
        self.reclaim_calls += 1
        raise NotImplementedError("reclaim not implemented")

    async def deadline_sweep(self) -> int:
        self.deadline_calls += 1
        raise NotImplementedError("deadline not implemented")


async def test_sweep_loop_not_implemented_paths_do_not_crash() -> None:
    """reclaim_expired_locks and deadline_sweep raising NotImplementedError
    triggers ``_err`` once each (warned guard) and the loop continues."""
    backend = _NotImplBackend()
    leader = _make_leader(backend=backend, deps=_make_deps(is_leader=True))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    # Wait for the first iteration's two sweep attempts (each raises; the
    # loop must survive both) - never a sleep hoping the iteration ran,
    # which would let the "does not crash" pin pass vacuously.
    await wait_for_condition(
        lambda: backend.reclaim_calls >= 1 and backend.deadline_calls >= 1,
        description="the sweep loop must attempt both unimplemented sweeps",
    )
    await _stop_loop(task, shutdown, delay=0.0)
    # No exception escaped - the task completed via cancellation, not error.
    assert task.done()


async def test_sweep_loop_not_implemented_warns_only_once() -> None:
    """The ``warned`` guard ensures ``_err`` is called only once per sweep
    kind even across multiple iterations."""
    import taskq.worker._leader_sweeps as sweeps_mod

    err_calls: list[str] = []

    def _spy_err(ev: str, ki: str, wi: UUID, ex: Exception) -> None:
        err_calls.append(ev)

    backend = _NotImplBackend()
    # Short interval so several iterations actually run - with the default
    # 30s interval only one iteration fits in any bounded window and the
    # "only once across iterations" pin would pass vacuously.
    leader = _make_leader(backend=backend, deps=_make_deps(is_leader=True, sweep_interval=0.01))
    shutdown = asyncio.Event()
    # Patch the module-level _err to count calls.
    original_err = sweeps_mod._err
    sweeps_mod._err = _spy_err  # type: ignore[method-assign]  # Why: test-only instrumentation.
    try:
        task = asyncio.create_task(leader._sweep_loop(shutdown))
        # Wait for at least two iterations of both sweeps, then assert the
        # warned guard fired at most once per kind across them.
        await wait_for_condition(
            lambda: backend.reclaim_calls >= 2 and backend.deadline_calls >= 2,
            description="the warned guard must hold across multiple sweep iterations",
        )
        await _stop_loop(task, shutdown, delay=0.0)
    finally:
        sweeps_mod._err = original_err  # type: ignore[method-assign]

    assert "sweep_expired_locks_unimplemented" in err_calls
    assert "sweep_deadline_exceeded_unimplemented" in err_calls
    # Each warning fires at most once thanks to the warned flags.
    assert err_calls.count("sweep_expired_locks_unimplemented") <= 1
    assert err_calls.count("sweep_deadline_exceeded_unimplemented") <= 1


# ── _sweep_loop: unexpected-error backstop ────────────────────────────────


async def test_sweep_loop_backstop_tolerates_then_goes_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Behavioral: a non-transient sweep error (a bug shape - e.g. the
    constraint-violation class that crashes the reclaim sweep unguarded) is
    ridden out loudly for a few consecutive iterations, then the loop dies
    deliberately: never an instant silent leader teardown (which leaves
    the cluster with no sweeper and orphans 'running' forever), never an
    infinite silent retry. Unguarded, the first error escapes straight into
    MaintenanceLeader.run's TaskGroup and tore down the worker."""
    import structlog.testing

    from taskq.worker import _transient as transient_mod

    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)

    calls = 0

    class _BuggySweepBackend:
        async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
            nonlocal calls
            calls += 1
            raise ValueError("this is a bug, not a PG moment")

        async def deadline_sweep(self) -> int:
            return 0

    leader = _make_leader(
        backend=_BuggySweepBackend(),
        deps=_make_deps(is_leader=True, sweep_interval=0.01),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    try:
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(ValueError, match="this is a bug"),
        ):
            await asyncio.wait_for(task, timeout=15.0)
    finally:
        shutdown.set()

    unexpected = [e for e in captured if e.get("event") == "loop-unexpected-error"]
    assert [e.get("consecutive") for e in unexpected] == [1, 2, 3]
    # The guard tolerated (cap - 1) failing iterations before re-raising:
    # unguarded the loop dies on the first, with calls == 1 and no logs.
    assert calls == 3


class _ScriptedSweepBackend:
    """Backend whose two base sweeps follow a per-iteration script.

    Each leader iteration consumes one script entry - ``(reclaim_exc,
    deadline_exc)``, an exception to raise or ``None`` to succeed.
    ``reclaim_expired_locks`` is the first call of every iteration, so it
    owns the cursor: when it raises, ``deadline_sweep`` never runs and
    the entry's deadline half is moot. Iterations past the script's end
    repeat the last entry, so a trailing clean entry keeps overruns
    log-free.
    """

    def __init__(self, script: list[tuple[BaseException | None, BaseException | None]]) -> None:
        self._script = script
        self._iter = -1
        self.reclaim_outcomes: list[str] = []

    def _current(self) -> tuple[BaseException | None, BaseException | None]:
        idx = min(self._iter, len(self._script) - 1)
        return self._script[idx]

    async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
        self._iter += 1
        exc = self._current()[0]
        self.reclaim_outcomes.append("ok" if exc is None else type(exc).__name__)
        if exc is not None:
            raise exc
        return 0

    async def deadline_sweep(self) -> int:
        exc = self._current()[1]
        if exc is not None:
            raise exc
        return 0


async def test_sweep_loop_mixed_fault_iteration_does_not_reset_streak() -> None:
    """Only a fully clean iteration resets the unexpected-error streak.

    An iteration that partially succeeds - reclaim clean while
    ``deadline_sweep`` transiently fails - must not reset the guard's
    streak: every except clause in the work block clears
    ``iteration_clean`` precisely so a transient failure cannot buy an
    unexpected fault more time (a reset would let a persistent bug ride
    the streak forever at below-cap counts). Pinned by the observable
    ``consecutive`` sequence: unexpected → mixed → unexpected → clean →
    unexpected must log ``[1, 2, 1]``. If the mixed iteration reset the
    streak (an except clause missing its clear), the third log would
    read 1; if nothing ever reset (``guard.ok()`` unwired), the last
    would read 3.
    """
    import structlog.testing

    backend = _ScriptedSweepBackend(
        [
            (ValueError("bug one"), None),  # unexpected → consecutive 1
            (None, OSError(111, "Connect call failed")),  # mixed: reclaim ok, deadline transient
            (
                ValueError("bug two"),
                None,
            ),  # unexpected → consecutive 2 (streak survived the mixed iteration)
            (None, None),  # fully clean → reset
            (ValueError("bug three"), None),  # unexpected → consecutive 1 (proves the reset)
            (None, None),  # repeat-safe clean tail for iteration overruns
        ]
    )
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    ctx = SweepContext(
        deps=deps,
        backend=backend,  # type: ignore[arg-type]  # Why: scripted stand-in satisfying only the called methods.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        # Bounded poll on the captured entries (a capture_logs list is
        # append-only state - no event exists to wait on).
        await wait_for_condition(
            lambda: sum(1 for e in captured if e.get("event") == "loop-unexpected-error") >= 3,
            description="the scripted sweep script must log three unexpected-error events",
        )
        await _stop_loop(task, shutdown, delay=0.0)

    unexpected = [e for e in captured if e.get("event") == "loop-unexpected-error"]
    assert [e.get("consecutive") for e in unexpected] == [1, 2, 1], (
        "the mixed (partially successful, transiently failing) iteration must not "
        f"reset the streak: got {[e.get('consecutive') for e in unexpected]}"
    )
    # The mixed iteration genuinely ran mixed, not accidentally clean:
    # its reclaim succeeded while its deadline sweep raised transiently.
    assert backend.reclaim_outcomes[:5] == ["ValueError", "ok", "ValueError", "ok", "ValueError"]
    assert any(e.get("event") == "sweep-deadline-exceeded-failed" for e in captured), (
        "the mixed iteration's transient deadline failure must have fired its warning"
    )


# ── _sweep_loop: sweep_leaked_reservation_slots block ────────────────────


class _PgSweepBackend:
    """Backend with the PG-only sweep methods, recording calls."""

    def __init__(
        self,
        *,
        leaked_exc: BaseException | None = None,
        results_exc: BaseException | None = None,
    ) -> None:
        self.leaked_calls: list[dict[str, object]] = []
        self.results_calls: list[dict[str, object]] = []
        self._leaked_exc = leaked_exc
        self._results_exc = results_exc

    async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
        return 0

    async def deadline_sweep(self) -> int:
        return 0

    async def sweep_leaked_reservation_slots(
        self, conn: object, *, schema: str, batch_size: int = 100
    ) -> int:
        self.leaked_calls.append({"schema": schema, "batch_size": batch_size})
        if self._leaked_exc is not None:
            raise self._leaked_exc
        # First call reports a non-empty bounded batch so the loop's drain
        # engages; the next reports an empty window so the drain stops after
        # exactly one drain call - the same drain-stopping shape the
        # results sweep fake below produces, because both sweeps now drain
        # to zero within the tick.
        return 5 if len(self.leaked_calls) == 1 else 0

    async def sweep_expired_results(
        self, conn: object, *, schema: str, batch_size: int = 100
    ) -> int:
        self.results_calls.append({"schema": schema, "batch_size": batch_size})
        if self._results_exc is not None:
            raise self._results_exc
        # First call reports a non-empty bounded batch so the loop's drain
        # engages; the next reports an empty window so the drain stops after
        # exactly one drain call - the shape a real bounded sweep produces
        # when the remainder fits in one more batch.
        return 3 if len(self.results_calls) == 1 else 0


async def test_sweep_loop_runs_pg_sweep_block() -> None:
    """When the backend has ``sweep_leaked_reservation_slots``, the PG-only
    sweep block runs leaked-slots, expired-results, and stale-worker sweeps;
    the leaked-slots and results sweeps each drain within the tick (initial
    bounded call + one drain call that sees an empty window) and carry the
    configured batch cap."""
    backend = _PgSweepBackend()
    # cleanup_stale_workers parses "DELETE N" from conn.execute.
    conn = FakeConn(execute_result="DELETE 2")
    pool = FakePool(conn=conn)
    leader = _make_leader(backend=backend, deps=_make_deps(dispatcher_pool=pool, is_leader=True))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    # Wait for both sweeps' initial call and their drain-stopping call (the
    # fakes report a non-empty batch, then an empty window), so the call
    # counts are read after the drains have deterministically stopped.
    await wait_for_condition(
        lambda: len(backend.leaked_calls) >= 2 and len(backend.results_calls) >= 2,
        description="the PG sweep block must run and drain the leaked-slots and results sweeps",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    assert len(backend.leaked_calls) == 2, (
        "one tick is the initial bounded call plus drain calls until an empty "
        f"window; got {len(backend.leaked_calls)}"
    )
    assert backend.leaked_calls[0]["schema"] == leader._deps.settings.schema_name  # type: ignore[reportPrivateUsage]  # Why: test reads the deps the leader was constructed with.
    assert backend.leaked_calls[0]["batch_size"] == (  # type: ignore[reportPrivateUsage]  # Why: see above.
        leader._deps.settings.event_writer_batch_size
    ), "the leader must pass the configured event-writer batch cap to the leaked-slots sweep"
    assert len(backend.results_calls) == 2, (
        "one tick is the initial bounded call plus drain calls until an empty "
        f"window; got {len(backend.results_calls)}"
    )
    assert backend.results_calls[0]["schema"] == leader._deps.settings.schema_name  # type: ignore[reportPrivateUsage]  # Why: see above.
    assert backend.results_calls[0]["batch_size"] == (  # type: ignore[reportPrivateUsage]  # Why: see above.
        leader._deps.settings.event_writer_batch_size
    ), "the leader must pass the configured event-writer batch cap to the results sweep"
    # cleanup_stale_workers executed on the same conn.
    stale_calls = [sql for sql, _ in conn.execute_calls if "workers" in sql]
    assert stale_calls, "cleanup_stale_workers should have run"


async def test_sweep_loop_leaked_slots_error_continues_to_results() -> None:
    """A connection error in sweep_leaked_reservation_slots logs a warning
    and the loop proceeds to sweep_expired_results (and its drain) rather
    than aborting."""
    backend = _PgSweepBackend(leaked_exc=asyncpg.PostgresConnectionError("lost"))
    conn = FakeConn(execute_result="DELETE 0")
    pool = FakePool(conn=conn)
    leader = _make_leader(backend=backend, deps=_make_deps(dispatcher_pool=pool, is_leader=True))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    await wait_for_condition(
        lambda: len(backend.results_calls) >= 2,
        description="the results sweep must still run and drain after the leaked-slots error",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    # leaked raised on its initial call (no rows reported → no drain), but
    # results still ran - and drained.
    assert len(backend.leaked_calls) == 1
    assert len(backend.results_calls) == 2


async def test_sweep_loop_results_error_continues_to_stale_workers() -> None:
    """A connection error in sweep_expired_results logs a warning and the
    loop proceeds to cleanup_stale_workers."""
    backend = _PgSweepBackend(results_exc=TimeoutError("timed out"))
    conn = FakeConn(execute_result="DELETE 0")
    pool = FakePool(conn=conn)
    leader = _make_leader(backend=backend, deps=_make_deps(dispatcher_pool=pool, is_leader=True))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    await wait_for_condition(
        lambda: any("workers" in sql for sql, _ in conn.execute_calls),
        description="cleanup_stale_workers must run after the results error",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    assert len(backend.results_calls) == 1
    stale_calls = [sql for sql, _ in conn.execute_calls if "workers" in sql]
    assert stale_calls, "cleanup_stale_workers should run after results error"


async def test_sweep_loop_drains_reclaim_and_deadline_within_one_tick() -> None:
    """The incident sites' drain wiring: when sweep 1 (expired-locks
    reclaim) or sweep 2 (deadline) returns a non-empty bounded batch, the
    loop must call it again WITHIN the same TICK - the shared
    ``_drain_bounded`` helper is unit-tested, and the results sweep's
    wiring is loop-tested, but the ``rows_1``/``rows_2`` call sites are
    the ones the livelock lived on.  A scripted backend returning 3-then-0
    must be called exactly twice per sweep before the loop sleeps: one
    call per tick would leave a big backlog draining one batch per
    ``sweep_interval`` - the slow-motion version of the original stall."""

    class _DrainScriptBackend:
        def __init__(self) -> None:
            self.reclaim_calls = 0
            self.deadline_calls = 0

        async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
            self.reclaim_calls += 1
            # First call reports a full batch so the drain engages; the
            # second reports an empty window so the drain stops there.
            return 3 if self.reclaim_calls == 1 else 0

        async def deadline_sweep(self) -> int:
            self.deadline_calls += 1
            return 2 if self.deadline_calls == 1 else 0

    backend = _DrainScriptBackend()
    # A long interval so that a second tick cannot be the source of the
    # second call: two calls before the interval elapses can only be the
    # initial bounded call plus the drain.
    leader = _make_leader(backend=backend, deps=_make_deps(is_leader=True, sweep_interval=60.0))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    try:
        await wait_for_condition(
            lambda: backend.reclaim_calls >= 2 and backend.deadline_calls >= 2,
            description="sweeps 1 and 2 must each drain within one tick",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert backend.reclaim_calls == 2, (
        "sweep 1's non-empty batch must engage the in-tick drain: expected the "
        "initial call plus one drain call before the loop slept, got "
        f"{backend.reclaim_calls} - a missing `if rows_1 and ...` wiring drains "
        "the crash backlog one batch per sweep_interval instead of one tick"
    )
    assert backend.deadline_calls == 2, (
        "sweep 2's non-empty batch must engage the in-tick drain: expected 2 "
        f"calls, got {backend.deadline_calls}"
    )


async def test_sweep_loop_stale_workers_drain_engages_and_respects_the_tick_cap() -> None:
    """The fourth drain-wiring call site (``rows_sr`` → ``_drain_bounded``).

    Sweeps 1/2 and the results sweep have loop-level drain tests; the
    stale-workers site - the one that matters in a whole-fleet crash - did
    not.  A conn whose every DELETE reports 2 rows keeps the stale set
    non-empty, so the drain must re-invoke the sweep within the same tick
    and stop at the per-tick cap: exactly ``sweep_drain_batches`` calls
    (1 initial + 7 drain), never one batch per ``sweep_interval``."""
    backend = _PgSweepBackend()
    conn = FakeConn(execute_result="DELETE 2")  # every call reports a non-empty batch
    pool = FakePool(conn=conn)
    # Long interval: a second tick cannot be the source of extra calls, so
    # the call count within the first tick is attributable to the drain alone.
    leader = _make_leader(
        backend=backend, deps=_make_deps(dispatcher_pool=pool, is_leader=True, sweep_interval=60.0)
    )
    expected = leader._deps.settings.sweep_drain_batches  # type: ignore[reportPrivateUsage]  # Why: the cap under test is the leader's own configured setting.
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    try:
        await wait_for_condition(
            lambda: len([sql for sql, _ in conn.execute_calls if "workers" in sql]) >= expected,
            description="the stale-worker drain must reach the per-tick cap",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    stale_calls = [sql for sql, _ in conn.execute_calls if "workers" in sql]
    assert len(stale_calls) == expected, (
        f"a non-empty stale-worker batch must drain within the tick and stop at "
        f"the cap: expected exactly {expected} calls (1 initial + "
        f"{expected - 1} drain), got {len(stale_calls)} - fewer means the "
        "`if rows_sr and ...` wiring is missing; more means the cap is not "
        "reaching the drain"
    )


async def test_sweep_loop_stale_workers_error_is_warned() -> None:
    """An OSError in cleanup_stale_workers logs a warning and the loop
    survives (does not crash the TaskGroup)."""
    backend = _PgSweepBackend()

    # Additive event on the double: set exactly where the failing stale
    # sweep is entered, so the test waits for the error path instead of
    # sleeping and hoping the iteration reached it.
    stale_attempted = asyncio.Event()

    class _StaleFailsConn(FakeConn):
        async def execute(self, sql: str, *args: object) -> str:
            if "workers" in sql:
                stale_attempted.set()
                raise OSError(104, "Connection reset by peer")
            return await super().execute(sql, *args)

    conn = _StaleFailsConn(execute_result="DELETE 0")
    pool = FakePool(conn=conn)
    leader = _make_leader(backend=backend, deps=_make_deps(dispatcher_pool=pool, is_leader=True))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._sweep_loop(shutdown))
    await wait_for(stale_attempted)
    await _stop_loop(task, shutdown, delay=0.0)
    # Task is done (via cancellation), not crashed.
    assert task.done()
    assert backend.leaked_calls  # the block was entered


# ── _sweep_loop: the tick table (order, gates, tolerance) ─────────────────
#
# The tick is one table of `_SweepSpec` rows run by one runner. These tests
# drive the production table through its real construction point and observe
# the runner: each row's awaited `call` is doubled (or sibling rows gated
# off) at that seam, so the order, the per-row tolerance fields, the hasattr
# and period gates, and the sample discipline under test are the shipped
# ones. No test here matches SQL text.

#: The legacy (non-workflow) rows, in execution order.
_LEGACY_SWEEPS: tuple[str, ...] = (
    "expired_locks",
    "deadline_exceeded",
    "leaked_slots",
    "expired_results",
    "job_events_retention",
    "keyed_row_reclaim",
    "stale_workers",
    "stale_batches",
)

#: The rows whose non-empty batch re-invokes them within the same tick.
_DRAINED_SWEEPS = frozenset(
    {
        "expired_locks",
        "deadline_exceeded",
        "leaked_slots",
        "expired_results",
        "stale_workers",
        "stale_batches",
    }
)

#: The workflow rows admitted at the default settings, in table order. The
#: five flow-history retention arms (`wf_edge_retention`,
#: `wf_join_fire_retention`, `wf_step_ledger_retention`,
#: `wf_signals_retention`, `wf_node_progress_retention`) default to a
#: `timedelta(0)` period, so the runner's zero-means-off gate skips them.
#: A new arm appended to the table belongs at the end of this list.
_WORKFLOW_SWEEP_ARMS: tuple[str, ...] = (
    "wf_join_rederive",
    "wf_outbox_drain",
    "wf_signal_sweep",
    "wf_child_join_wake",
    "wf_hold_stamp_reconcile",
    "wf_emit_intent_drain",
    "wf_emit_marker_sweep",
    "wf_outbox_retention",
    "wf_loop_budget",
    "wf_phantom_reap",
    "wf_cancelled_claims",
    "wf_run_reservation_reclaim",
    "wf_nodeless_root_reap",
    "wf_progress_ring_prune",
    "wf_step_cache_retention",
)

#: Each row's transient-failure warning event (what an operator alerts on).
_FAULT_WARN_EVENTS: Mapping[str, str] = {
    "expired_locks": "sweep-expired-locks-failed",
    "deadline_exceeded": "sweep-deadline-exceeded-failed",
    "leaked_slots": "sweep-leaked-slots-failed",
    "expired_results": "sweep-expired-results-failed",
    "job_events_retention": "sweep-job-events-retention-failed",
    "keyed_row_reclaim": "sweep-keyed-row-reclaim-failed",
    "stale_workers": "cleanup-stale-workers-failed",
    "stale_batches": "stale-batches-sweep-failed",
}

#: The structured kind beside each warning event.
_FAULT_WARN_KINDS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_failed",
    "deadline_exceeded": "sweep_deadline_exceeded_failed",
    "leaked_slots": "sweep_leaked_slots_failed",
    "expired_results": "sweep_expired_results_failed",
    "job_events_retention": "sweep_job_events_retention_failed",
    "keyed_row_reclaim": "sweep_keyed_row_reclaim_failed",
    "stale_workers": "cleanup_stale_workers_failed",
    "stale_batches": "batch",
}

#: The two rows whose absence a backend signals with NotImplementedError.
_UNIMPLEMENTED_EVENTS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_unimplemented",
    "deadline_exceeded": "sweep_deadline_exceeded_unimplemented",
}
_UNIMPLEMENTED_KINDS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_backend_unimplemented",
    "deadline_exceeded": "sweep_deadline_exceeded_backend_unimplemented",
}

#: Each row's success-path debug line (the schema an operator reads at 3am).
#: ``stale_batches`` has none: its success-path record is the completion info
#: line instead (pinned beside the tick order).
_TICK_EVENTS: Mapping[str, str] = {
    "expired_locks": "sweep_expired_locks_tick",
    "deadline_exceeded": "sweep_deadline_exceeded_tick",
    "leaked_slots": "sweep_leaked_slots_tick",
    "expired_results": "sweep_expired_results_tick",
    "job_events_retention": "job_events_retention_tick",
    "keyed_row_reclaim": "keyed_row_reclaim_tick",
    "stale_workers": "cleanup_stale_workers_tick",
}


class _GatedBackend:
    """Declares exactly the capability attributes the legacy rows' hasattr
    gates probe. Every row's call is doubled in the table tests, so reaching
    one of these methods means a gate admitted a row it should not have."""

    async def sweep_leaked_reservation_slots(self, *args: object, **kwargs: object) -> int:
        raise AssertionError("the sweep's call is doubled in this test")

    async def sweep_expired_events(self, *args: object, **kwargs: object) -> int:
        raise AssertionError("the sweep's call is doubled in this test")

    async def sweep_idle_keyed_rows(self, *args: object, **kwargs: object) -> int:
        raise AssertionError("the sweep's call is doubled in this test")


class _WorkflowCapableGatedBackend(_GatedBackend):
    """The same double declaring the workflow rows' own admission marker."""

    workflow_sweeps_capable = True


def _record_sweep_stream(monkeypatch: pytest.MonkeyPatch) -> list[tuple[object, ...]]:
    """Record the sweep runner's observable events.

    The stream carries each row call, its duration/rows metric samples, its
    success/timeout stamps, and the one-shot error events — the sample
    discipline and fault handling a test reads, without any connection or
    SQL in the way.
    """
    events: list[tuple[object, ...]] = []
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_duration",
        lambda name, _start: events.append(("metric_duration", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "_metric_rows",
        lambda name, count: events.append(("metric_rows", name, count)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_success",
        lambda name, **_kwargs: events.append(("success", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "record_sweep_timeout",
        lambda name: events.append(("timeout", name)),
    )
    monkeypatch.setattr(
        _leader_sweeps,
        "_err",
        lambda event, kind, _worker, _exc: events.append(("err", event, kind)),
    )
    return events


def _calls(events: list[tuple[object, ...]]) -> list[str]:
    return [str(event[1]) for event in events if event[0] == "call"]


def _scripted_specs(
    monkeypatch: pytest.MonkeyPatch,
    scripts: Mapping[str, Sequence[int | BaseException]],
    events: list[tuple[object, ...]],
) -> list[str]:
    """Double every sweep row's awaited call, keeping the row's own contract.

    The production table is built as usual (order, hasattr gates, period
    gates, tolerance fields, drain discipline); only the callable that
    performs a row's work is replaced by a scripted stub, so a test drives a
    chosen fault or row count per sweep and observes the runner's response.
    Each script is consumed per call and repeats its last entry. Returns the
    list the table's construction order is recorded into (populated when the
    loop starts, before its first tick).
    """
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: the production table's row type is module-private; this test observes its construction.
    table_order: list[str] = []

    def _scripted(*args: object, **kwargs: object) -> Any:
        spec: Any = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        table_order.append(spec.name)
        script = deque[int | BaseException](scripts.get(spec.name, (0,)))

        async def call() -> int:
            events.append(("call", spec.name))
            item = script[0] if len(script) == 1 else script.popleft()
            if isinstance(item, BaseException):
                raise item
            return item

        return replace(spec, call=call)

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _scripted)
    return table_order


def _isolate_specs(monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    """Gate every sweep row except *names* off, so a loop test drives exactly
    those rows through their real call closures."""
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: the production table's row type is module-private.

    def _isolated(*args: object, **kwargs: object) -> Any:
        spec: Any = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name not in names:
            return replace(spec, gated_on=("_not_the_swept_arm",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _isolated)


def _sweep_context(deps: WorkerDeps, backend: object) -> SweepContext:
    return SweepContext(
        deps=deps,
        backend=backend,  # type: ignore[arg-type]  # Why: the doubles declare only the capability attributes the gates probe.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )


def _leader_passes(events: list[tuple[object, ...]]) -> int:
    """Leader passes observed in the stream.

    The ring-prune row runs on every pass and its zero-row stub never engages
    a drain, so its duration sample is exactly one per pass — the pass marker
    the cadence pins count.
    """
    return sum(1 for event in events if event == ("metric_duration", "wf_progress_ring_prune"))


def _expected_legacy_calls() -> list[str]:
    """The legacy tick's call sequence when every row reports one batch."""
    return [name for name in _LEGACY_SWEEPS for _ in range(2 if name in _DRAINED_SWEEPS else 1)]


async def test_sweep_loop_runs_the_legacy_tick_table_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The legacy rows run in table order, each drain row re-invoked once.

    A non-empty batch re-invokes a drain row within the tick (until an empty
    batch), so the observed sequence is the table order with each drain row
    repeated — the order the hand-unrolled blocks ran, which a row reorder
    would silently change. Every row also samples duration AND (because its
    call returned) rows + success.
    """
    events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (7, 0)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    expected = _expected_legacy_calls()
    import structlog.testing

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: len(_calls(events)) >= len(expected),
                description="the legacy tick table must run every row",
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert _calls(events) == expected
    for name in _LEGACY_SWEEPS:
        call_count = 2 if name in _DRAINED_SWEEPS else 1
        assert events.count(("metric_duration", name)) == call_count
        # stale_batches drains inside its try, so its drain's zero-row
        # sample precedes the initial batch's finally sample.
        if name == "stale_batches":
            row_counts = (0, 7)
        elif name in _DRAINED_SWEEPS:
            row_counts = (7, 0)
        else:
            row_counts = (7,)
        assert [event for event in events if event[:2] == ("metric_rows", name)] == [
            ("metric_rows", name, rows) for rows in row_counts
        ]
        assert events.count(("success", name)) == call_count
    # The one row carrying an `on_rows` callback logs its completion — the
    # operator's evidence that lost batch completions were recovered.
    assert any(
        entry.get("event") == "stale-batches-completed"
        and entry.get("kind") == "batch"
        and entry.get("count") == 7
        for entry in captured
    )
    # Every row's success path publishes its own debug line with its own kind
    # (the deadline row predates the shared shape and spells its kind out).
    logged = {entry.get("event"): entry for entry in captured}
    for name, event in _TICK_EVENTS.items():
        assert event in logged, f"{name}'s success path must publish its {event!r} line"
        expected_kind = "deadline_exceeded_sweep" if name == "deadline_exceeded" else event
        assert logged[event].get("kind") == expected_kind
        count_field = "count" if name == "deadline_exceeded" else "rows_affected"
        assert logged[event].get(count_field) == 7


async def test_sweep_loop_appends_the_workflow_arms_after_the_legacy_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the capability marker the workflow rows run after the legacy block.

    They are pure appends: the legacy sequence is unchanged, every workflow
    row follows it in table order, and each samples the same discipline
    (duration always; rows + success when the call returned).
    """
    events = _record_sweep_stream(monkeypatch)
    table_order = _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (7, 0)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableGatedBackend())
    shutdown = asyncio.Event()
    legacy_calls = _expected_legacy_calls()
    total = len(legacy_calls) + len(_WORKFLOW_SWEEP_ARMS)
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(_calls(events)) >= total,
            description="the workflow rows must run after the legacy block",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    # The table itself is the legacy block followed by nothing but workflow
    # rows — the arms are appended entries, never interleaved.
    assert table_order[: len(_LEGACY_SWEEPS)] == list(_LEGACY_SWEEPS)
    assert all(name.startswith("wf_") for name in table_order[len(_LEGACY_SWEEPS) :])
    calls = _calls(events)
    assert calls[: len(legacy_calls)] == legacy_calls
    assert calls[len(legacy_calls) :] == list(_WORKFLOW_SWEEP_ARMS), (
        "the workflow rows must follow the legacy block in table order with no "
        "duplicates; got "
        f"{calls[len(legacy_calls) :]}"
    )
    for name in _WORKFLOW_SWEEP_ARMS:
        assert events.count(("metric_duration", name)) == 1
        assert events.count(("metric_rows", name, 0)) == 1
        assert events.count(("success", name)) == 1


async def test_sweep_loop_keeps_the_workflow_arms_off_without_the_capability_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A backend without the workflow marker runs no workflow row.

    The rows are admitted through their own capability attribute — the same
    hasattr seam the legacy rows use — so a legacy-only backend's observable
    tick is exactly the legacy table, unchanged by the arms' registration.
    """
    events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(_calls(events)) >= len(_LEGACY_SWEEPS),
            description="the legacy tick table must run every row",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert [name for name in _calls(events) if name.startswith("wf_")] == []
    assert ("metric_duration", "wf_join_rederive") not in events


async def test_sweep_loop_keeps_the_pg_only_rows_off_an_in_memory_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hasattr gate keeps the PG-only rows off an in-memory backend.

    ``InMemoryBackend`` implements only the two base sweeps; the maintenance
    rows must be skipped rather than attempted (an attempt would raise into
    the unexpected-error backstop and kill the loop).
    """
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _mem_backend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len([e for e in events if e[0] == "metric_duration"]) >= 2,
            description="the two base sweeps must run against the in-memory backend",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert [e[1] for e in events if e[0] == "metric_duration"] == [
        "expired_locks",
        "deadline_exceeded",
    ]


async def test_sweep_loop_zero_period_disables_the_period_gated_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``timedelta(0)`` turns a period-gated row off outright.

    The retention rows' setting is a window whose zero means "disabled" (a
    brand-new deletion loop's safe misconfiguration): the row is skipped by
    the runner's period gate, so it runs no call and samples no metric.
    """
    events = _record_sweep_stream(monkeypatch)
    _scripted_specs(monkeypatch, dict.fromkeys(_LEGACY_SWEEPS, (0,)), events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.event_retention_period = timedelta(0)
    deps.settings.keyed_row_reclaim_period = timedelta(0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    enabled = [
        name for name in _LEGACY_SWEEPS if name not in {"job_events_retention", "keyed_row_reclaim"}
    ]
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(_calls(events)) >= len(enabled),
            description="the untimed tick table must run its remaining rows",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert _calls(events) == enabled
    assert ("metric_duration", "job_events_retention") not in events
    assert ("metric_duration", "keyed_row_reclaim") not in events


@pytest.mark.parametrize(
    ("faulted", "exc", "tolerated"),
    [
        # The deadline family: a timeout stamp + warn, the tick continues.
        ("expired_locks", TimeoutError(), True),
        ("deadline_exceeded", asyncpg.QueryCanceledError("q"), True),
        ("leaked_slots", TimeoutError(), True),
        ("expired_results", asyncpg.QueryCanceledError("q"), True),
        ("job_events_retention", TimeoutError(), True),
        ("keyed_row_reclaim", asyncpg.QueryCanceledError("q"), True),
        ("stale_workers", asyncpg.DeadlockDetectedError("d"), True),
        ("stale_batches", asyncpg.DeadlockDetectedError("d"), True),
        # The pre-migration tolerance is per-row: only the rows that declare
        # an extra exception tolerate it ...
        ("keyed_row_reclaim", asyncpg.exceptions.UndefinedColumnError("col"), True),
        ("stale_batches", asyncpg.exceptions.UndefinedTableError("tbl"), True),
        # ... and it does not leak into a sibling: these escape into the
        # unexpected-error backstop, aborting the tick.
        ("expired_locks", asyncpg.exceptions.UndefinedColumnError("col"), False),
        ("leaked_slots", asyncpg.exceptions.UndefinedTableError("tbl"), False),
        ("expired_results", asyncpg.exceptions.UndefinedColumnError("col"), False),
        ("job_events_retention", asyncpg.exceptions.UndefinedTableError("tbl"), False),
        ("stale_workers", asyncpg.exceptions.UndefinedColumnError("col"), False),
        # NotImplementedError is the one-shot warn for the two base rows only.
        ("expired_locks", NotImplementedError("ni"), True),
        ("deadline_exceeded", NotImplementedError("ni"), True),
        ("leaked_slots", NotImplementedError("ni"), False),
        # A raw bug is never tolerated, by any row.
        ("expired_results", ValueError("bug"), False),
        ("stale_batches", ValueError("bug"), False),
    ],
)
async def test_sweep_loop_tolerates_or_fails_each_rows_fault_as_declared(
    monkeypatch: pytest.MonkeyPatch,
    faulted: str,
    exc: BaseException,
    tolerated: bool,
) -> None:
    """Each row's fault handling is its own, not one generic catch.

    A tolerated fault is warned (with the row's own event), stamped as a
    timeout when it is the deadline family, and the tick carries on; a fault
    outside the row's tolerance reaches the unexpected-error backstop and
    aborts the tick. Either way the failed call records duration only — never
    a rows sample or success stamp for work that did not complete.
    """
    import structlog.testing

    from taskq.worker import _transient as transient_mod

    events = _record_sweep_stream(monkeypatch)
    scripts: dict[str, Sequence[int | BaseException]] = dict.fromkeys(_LEGACY_SWEEPS, (0,))
    scripts[faulted] = (exc,)
    _scripted_specs(monkeypatch, scripts, events)
    if not tolerated:
        # One strike: the guard's fatal arm is the first unexpected fault, so
        # the aborting tick is the only tick this case needs.
        monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 1)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            if tolerated:
                await wait_for_condition(
                    lambda: len(_calls(events)) >= len(_LEGACY_SWEEPS),
                    description=f"a tolerated {faulted} fault must not abort the tick",
                )
            else:
                with pytest.raises(type(exc)):
                    await asyncio.wait_for(task, timeout=5.0)
        finally:
            shutdown.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    assert ("metric_duration", faulted) in events
    assert not [e for e in events if e[0] == "metric_rows" and e[1] == faulted]
    assert ("success", faulted) not in events
    if not tolerated:
        assert _calls(events)[-1] == faulted, (
            f"the untolerated {faulted} fault must abort the tick at that row"
        )
        assert ("timeout", faulted) not in events
        assert not any(
            entry.get("event") == _FAULT_WARN_EVENTS[faulted] and entry.get("error") == repr(exc)
            for entry in captured
        ), "a fatal bug must not also masquerade as a tolerated sweep fault"
        return

    assert _calls(events) == list(_LEGACY_SWEEPS)
    if isinstance(exc, NotImplementedError):
        assert (
            "err",
            _UNIMPLEMENTED_EVENTS[faulted],
            _UNIMPLEMENTED_KINDS[faulted],
        ) in events
    else:
        warn_entry = next(
            (
                entry
                for entry in captured
                if entry.get("event") == _FAULT_WARN_EVENTS[faulted]
                and entry.get("error") == repr(exc)
            ),
            None,
        )
        assert warn_entry is not None, (
            f"the tolerated {faulted} fault must warn with {_FAULT_WARN_EVENTS[faulted]!r}"
        )
        assert warn_entry.get("kind") == _FAULT_WARN_KINDS[faulted]
        # One row's warning predates the worker_id convention and omits the
        # field; every other row's names the worker.
        if faulted == "stale_batches":
            assert "worker_id" not in warn_entry
        else:
            assert warn_entry.get("worker_id")
    if isinstance(exc, (TimeoutError, asyncpg.QueryCanceledError)):
        assert ("timeout", faulted) in events
    else:
        assert ("timeout", faulted) not in events


async def test_stale_batches_tolerates_undefined_table_during_drain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stale-batch pre-migration tolerance covers its drain, not just batch one.

    This is the unique ``drain_in_try`` contract: a rolling deploy can remove
    the old table between committed batches, and that fault is a warned,
    tolerated tick rather than an unexpected-error strike.
    """
    events = _record_sweep_stream(monkeypatch)
    scripts: dict[str, Sequence[int | BaseException]] = dict.fromkeys(_LEGACY_SWEEPS, (0,))
    scripts["stale_batches"] = (1, asyncpg.exceptions.UndefinedTableError("tbl"))
    _scripted_specs(monkeypatch, scripts, events)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _GatedBackend())
    shutdown = asyncio.Event()
    import structlog.testing

    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: _calls(events).count("stale_batches") >= 2,
                description="the stale-batch drain must reach its second batch",
            )
        finally:
            await _stop_loop(task, shutdown)

    assert _calls(events) == [*list(_LEGACY_SWEEPS), "stale_batches"]
    warning = next(
        (entry for entry in captured if entry.get("event") == "stale-batches-sweep-failed"),
        None,
    )
    assert warning is not None, "the drain's UndefinedTableError must be tolerated and warned"
    assert warning.get("kind") == "batch"
    assert "worker_id" not in warning
    assert ("metric_rows", "stale_batches", 1) in events
    assert ("timeout", "stale_batches") not in events


async def test_wf_run_reservation_reclaim_drains_bounded_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reclaim backlog larger than one window drains within the tick, each
    call bounded by the configured batch size and pool-checkout timeout."""
    import taskq.workflows._run_reservations as run_reservations

    calls: list[tuple[object, object]] = []
    results = deque([1, 0])

    async def scripted_reclaim(*_args: object, **kwargs: object) -> int:
        calls.append((kwargs.get("batch_size"), kwargs.get("acquire_timeout")))
        return results.popleft()

    monkeypatch.setattr(run_reservations, "reclaim_dead_run_slots", scripted_reclaim)
    _isolate_specs(monkeypatch, "wf_run_reservation_reclaim")
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    deps.settings.event_writer_batch_size = 3
    deps.settings.dispatcher_command_timeout = 2.5
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(calls) >= 2,
            description="a non-empty reclaim batch must engage the in-tick drain",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert calls == [(3, 2.5), (3, 2.5)]


async def test_wf_run_reservation_reclaim_timeout_has_no_false_row_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed reclaim batch emits duration and its timeout, never a zero-row
    or success sample for a statement that did not commit."""
    import structlog.testing

    import taskq.workflows._run_reservations as run_reservations

    async def timed_out_reclaim(*_args: object, **_kwargs: object) -> int:
        raise TimeoutError("reclaim checkout timed out")

    monkeypatch.setattr(run_reservations, "reclaim_dead_run_slots", timed_out_reclaim)
    _isolate_specs(monkeypatch, "wf_run_reservation_reclaim")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    name = "wf_run_reservation_reclaim"
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
        try:
            await wait_for_condition(
                lambda: ("metric_duration", name) in events,
                description="the failed reclaim batch must still sample its duration",
            )
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    assert ("timeout", name) in events
    assert not [e for e in events if e[0] == "metric_rows" and e[1] == name]
    assert ("success", name) not in events
    assert any(
        entry.get("event") == "sweep-wf-run-reservation-reclaim-failed" for entry in captured
    )


async def test_wf_hold_stamp_reconcile_drains_within_its_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hold-stamp reconcile clears a burst wider than one batch in a tick.

    A dead hold stamp is the only thing the fleet's dispatch fence never
    claims, so this arm is its only repair: a backlog clears through the
    bounded drain inside the tick, never one batch per ``sweep_interval``.

    The batch size at the wiring is pinned too: the arm passes
    ``event_writer_batch_size`` (100 at the defaults) rather than
    ``sweep_hold_stamps``' own signature default (200), so the production
    per-tick ceiling is ``event_writer_batch_size * sweep_drain_batches`` =
    800 — the number both the arm's docstring and the runbook publish.
    """
    import taskq.workflows._sweep as wf_sweep

    script = deque([3, 0])
    seen: list[int] = []
    batch_sizes: list[object] = []

    async def scripted(*_args: object, **kwargs: object) -> int:
        rows = script.popleft() if script else 0
        seen.append(rows)
        batch_sizes.append(kwargs.get("batch_size"))
        return rows

    monkeypatch.setattr(wf_sweep, "sweep_hold_stamps", scripted)
    _isolate_specs(monkeypatch, "wf_hold_stamp_reconcile")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=60.0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: len(seen) >= 2,
            description="a non-empty reconcile batch must engage the in-tick drain",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert seen == [3, 0], (
        f"the reconcile ran {seen} in one tick: a non-empty batch must engage the "
        "in-tick drain until a pass clears nothing"
    )
    assert ("metric_rows", "wf_hold_stamp_reconcile", 3) in events
    assert set(batch_sizes) == {100}, (
        f"the reconcile's batches were {batch_sizes}, not the production "
        "event_writer_batch_size (100): an arm whose only repair path this is "
        "must run the knob production runs, not the function's own default"
    )


async def test_wf_step_cache_retention_honors_its_period_as_a_cadence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``workflow_step_cache_sweep_period`` is how often the prune RUNS.

    Read as a zero-means-off sentinel alone, the arm would ride every
    ``sweep_interval`` tick (30 s at the defaults) instead of hourly. The
    elapsed-time gate runs it on the first eligible pass, then skips until the
    period has passed — while a row-age window
    (``workflow_edge_retention_period``) is still read as a window, so its arm
    keeps its per-pass cadence rather than being throttled to the window.
    """
    import taskq.workflows._sweep as wf_sweep

    events = _record_sweep_stream(monkeypatch)
    fake_clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    monkeypatch.setattr(
        _leader_sweeps,
        "time",
        module_ns_proxy(time, monotonic=fake_clock.monotonic),
    )
    step_cache_runs: list[float] = []
    passes_at_run: list[int] = []
    edge_runs: list[int] = []

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(fake_clock.monotonic())
        passes_at_run.append(_leader_passes(events))
        return 0

    async def _edge(*_args: object, **_kwargs: object) -> int:
        edge_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "prune_wf_edge", _edge)
    monkeypatch.setattr(wf_sweep, "prune_wf_edge_rootless", _edge)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(
        monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune", "wf_edge_retention"
    )
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(seconds=1)
    deps.settings.workflow_edge_retention_period = timedelta(hours=1)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs),
            description="the step-cache arm's first run (the first eligible pass)",
        )
        # Advance just shy of the 1 s period and wait for five further passes:
        # no matter how many passes run under scheduler load, the fake clock
        # stays below the period until the test explicitly crosses it.
        fake_clock.advance(timedelta(milliseconds=900))
        passes_before_cadence_hold = _leader_passes(events)
        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_cadence_hold + 5,
            description="five leader passes inside the step-cache cadence period",
        )
        assert passes_at_run[0] == 1, (
            f"the arm first ran on pass {passes_at_run[0]} — a fresh leader owes its "
            "first eligible pass, never a period of waiting on a predecessor's clock"
        )
        assert len(step_cache_runs) == 1, (
            f"the arm ran {len(step_cache_runs)} times inside its "
            "workflow_step_cache_sweep_period — it is riding the sweep_interval "
            "tick, not the period"
        )
        assert len(edge_runs) >= 5, (
            f"the flow-history retention arm ran {len(edge_runs)} times across the "
            "passes — a row-age window was misread as an execution cadence"
        )
        fake_clock.advance(timedelta(milliseconds=100))
        await wait_for_condition(
            lambda: len(step_cache_runs) >= 2,
            description="the arm's second run once its period has passed",
            timeout=10.0,
        )
        assert step_cache_runs[1] - step_cache_runs[0] >= 1.0, (
            f"the arm's second run came {step_cache_runs[1] - step_cache_runs[0]:.2f}s "
            "after the first — the period is a cadence, not a per-pass recurrence"
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)


async def test_wf_step_cache_retention_stays_off_at_a_zero_period(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``timedelta(0)`` disables the arm outright.

    The deletion-sweep family's zero-means-off sentinel: passes run whose
    cadence gate admits nothing, and the prune is never called.
    """
    import taskq.workflows._sweep as wf_sweep

    step_cache_runs: list[int] = []

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(0)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: _leader_passes(events) >= 4,
            description="four leader passes with the arm disabled",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert step_cache_runs == [], (
        "the arm ran with workflow_step_cache_sweep_period = 0 — the "
        "zero-means-off sentinel is broken"
    )


async def test_wf_step_cache_retention_reruns_on_a_regained_leadership_term(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A demote/re-elect cycle starts a fresh cadence term in the same loop.

    The first term runs once and then honours its long period; after an
    observed non-leader pass the next leader pass owes the prune again rather
    than inheriting the predecessor term's monotonic stamp.
    """
    import taskq.workflows._sweep as wf_sweep

    leadership = [True]
    leading_reads: list[bool] = []
    step_cache_runs: list[int] = []
    outer_sleeps: list[float] = []

    def _leading(_deps: WorkerDeps) -> bool:
        leading_reads.append(leadership[0])
        return leadership[0]

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    real_sleep_interruptible = _leader_sweeps._sleep_interruptible  # pyright: ignore[reportPrivateUsage]  # Why: the loop's one sleep per outer pass is the boundary that distinguishes it from drain-internal leading() reads.

    async def _record_outer_sleep(shutdown: asyncio.Event, interval: float) -> None:
        outer_sleeps.append(interval)
        await real_sleep_interruptible(shutdown, interval)

    monkeypatch.setattr(WorkerDeps, "leading", _leading)
    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _record_outer_sleep)
    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(hours=1)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs) and _leader_passes(events) >= 3,
            description="the first term's run and two gated leader passes",
        )
        passes_before_demotion = _leader_passes(events)
        sleeps_before_demotion = len(outer_sleeps)
        leadership[0] = False
        await wait_for_condition(
            lambda: len(outer_sleeps) >= sleeps_before_demotion + 2 and not leading_reads[-1],
            description="the sweep loop's completed non-leader outer pass",
        )
        assert len(step_cache_runs) == 1, "a non-leader pass ran the leader-gated prune"
        leadership[0] = True
        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_demotion + 2,
            description="two leader passes after re-election",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert len(step_cache_runs) == 2, (
        "the regained leader inherited the prior term's cadence stamp and skipped "
        "the first eligible pass of its new leadership term"
    )


async def test_wf_step_cache_retention_detects_a_new_term_without_a_follower_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A demote/re-elect between leader reads still starts a fresh term.

    The loop can be asleep or inside another arm while the election machinery
    drops and regains leadership. No follower pass is observable in that
    interleaving; the election timestamp, which renewals preserve, distinguishes
    the new term without re-arming the prune on every renewal.
    """
    import taskq.workflows._sweep as wf_sweep

    step_cache_runs: list[int] = []
    deps_seen: list[WorkerDeps] = []
    leading_verdicts: list[bool] = []
    initial_term = LeaderTerm(
        elected_at=datetime(2025, 1, 1, tzinfo=UTC),
        trusted_until=float("inf"),
    )
    real_leading = WorkerDeps.leading

    def _leading(deps: WorkerDeps) -> bool:
        if not deps_seen:
            deps.lead(initial_term)
            deps_seen.append(deps)
        verdict = real_leading(deps)
        leading_verdicts.append(verdict)
        return verdict

    async def _step_cache(*_args: object, **_kwargs: object) -> int:
        step_cache_runs.append(1)
        return 0

    async def _ring(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(WorkerDeps, "leading", _leading)
    monkeypatch.setattr(wf_sweep, "prune_expired_step_cache", _step_cache)
    monkeypatch.setattr(wf_sweep, "sweep_progress_ring_prune", _ring)
    _isolate_specs(monkeypatch, "wf_step_cache_retention", "wf_progress_ring_prune")
    events = _record_sweep_stream(monkeypatch)
    deps = _make_deps(is_leader=True, sweep_interval=0.02)
    deps.settings.workflow_step_cache_sweep_period = timedelta(hours=1)
    ctx = _sweep_context(deps, _WorkflowCapableBackend())
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(step_cache_runs) and _leader_passes(events) >= 3,
            description="the initial term's run and two gated leader passes",
        )
        # A renewal replaces the term object but preserves its election fence;
        # it must not be mistaken for a fresh leadership term.
        deps_seen[0].lead(
            LeaderTerm(
                elected_at=initial_term.elected_at,
                trusted_until=float("inf"),
            )
        )
        passes_before_reelection = _leader_passes(events)
        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_reelection + 2,
            description="two leader passes after a renewal",
        )
        assert len(step_cache_runs) == 1, "a lease renewal re-armed the hourly prune"
        passes_before_reelection = _leader_passes(events)

        # No await between the transitions: the sweep loop cannot observe a
        # follower pass, exactly the election-between-reads boundary.
        deps_seen[0].stop_leading()
        deps_seen[0].lead(
            LeaderTerm(
                elected_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
                trusted_until=float("inf"),
            )
        )

        await wait_for_condition(
            lambda: _leader_passes(events) >= passes_before_reelection + 2,
            description="two leader passes in the regained term",
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)

    assert all(leading_verdicts), "the probe accidentally observed a follower pass"
    assert len(step_cache_runs) == 2, (
        "the new leadership term inherited the old term's cadence stamp because "
        "no follower pass happened to be observed"
    )


# ── _archive_expiry_loop: lock-not-acquired and not-leader continue ──────


async def test_archive_expiry_loop_skips_when_lock_not_acquired(
    monkeypatch: Any,
) -> None:
    """``pg_try_advisory_lock`` returning False logs a warning and skips the
    archive expiry sweep (no candidate fetch)."""
    import taskq.worker._leader_sweeps as sweeps_mod

    monkeypatch.setattr(sweeps_mod.cr, "croniter", _InstantCroniter)

    conn = FakeConn(fetchval_result=False)
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._archive_expiry_loop(shutdown))
    await wait_for_condition(
        lambda: any("pg_try_advisory_lock" in sql for sql, _ in conn.fetchval_calls),
        description="the archive expiry loop must attempt its advisory lock",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    lock_calls = [sql for sql, _ in conn.fetchval_calls if "pg_try_advisory_lock" in sql]
    assert lock_calls, "advisory lock attempt should fire"
    # No expired-archive fetch ran because lock was not acquired.
    fetch_calls = [sql for sql, _ in conn.fetch_calls]
    assert not any("expired" in sql for sql in fetch_calls), "sweep must not run without lock"


async def test_archive_expiry_loop_continues_when_not_leader(monkeypatch: Any) -> None:
    """After a cron timeout fires, a non-leader ``continue``s without
    acquiring the advisory lock."""
    import taskq.worker._leader_sweeps as sweeps_mod

    monkeypatch.setattr(sweeps_mod.cr, "croniter", _InstantCroniter)

    conn = FakeConn(fetchval_result=True)
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=False),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._archive_expiry_loop(shutdown))
    # Let the cron timeout fire once (50 ms) so the not-leader continue runs.
    await asyncio.sleep(0.12)
    await _stop_loop(task, shutdown, delay=0.0)

    # Because is_leader is False, no advisory lock is ever acquired.
    lock_calls = [sql for sql, _ in conn.fetchval_calls if "pg_try_advisory_lock" in sql]
    assert not lock_calls, "non-leader must not acquire the advisory lock"


# ── _queue_depth_loop ────────────────────────────────────────────────────


async def test_queue_depth_loop_success_updates_cache() -> None:
    """A successful fetch builds the queue-depth cache and updates it."""
    rows = [{"queue": "default", "count": 3}, {"queue": "priority", "count": 1}]
    conn = FakeConn(fetch_rows=rows)
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_depth_loop(shutdown))
    await wait_for_condition(
        lambda: bool(conn.fetch_calls),
        description="the queue-depth sampler must fetch when leader",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    assert conn.fetch_calls, "queue-depth fetch should run when leader"
    assert "jobs" in conn.fetch_calls[0][0]


async def test_queue_depth_loop_sampling_failure_is_warned() -> None:
    """A fetch error logs a warning and the loop survives."""
    conn = FakeConn(fetch_exc=asyncpg.PostgresConnectionError("lost"))
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_depth_loop(shutdown))
    # Wait for the failing fetch to have been attempted (the fake records
    # the call before raising) - never a sleep hoping a tick ran.
    await wait_for_condition(
        lambda: bool(conn.fetch_calls),
        description="the queue-depth sampler must attempt its fetch despite the error",
    )
    await _stop_loop(task, shutdown, delay=0.0)
    # Task ended via cancellation, not via propagated exception.
    assert task.done()


async def test_queue_depth_loop_invalid_schema_returns_early() -> None:
    """An invalid schema identifier causes the loop to return immediately."""
    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_depth_loop(shutdown))
    # The loop returns before ever entering its while body - awaiting the
    # task is the bounded wait for that return (a bare sleep + done-assert
    # races under load and would pass even if the loop died of an error).
    await asyncio.wait_for(task, timeout=2.0)


async def test_queue_depth_loop_invalid_schema_logs_error_disabled() -> None:
    """An invalid schema permanently mutes the queue-depth sampler for the
    process lifetime while the worker keeps running normally - a silent
    loss of a safety net, not a skipped tick, so it must log at ERROR with
    a ``*-disabled`` event (same rationale as the stranded-jobs detector),
    not a warn-level skip."""
    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader._queue_depth_loop(shutdown))
        # Same task-completion wait as the sibling test above.
        await asyncio.wait_for(task, timeout=2.0)

    disabled = [e for e in captured if e["event"] == "queue-depth-sampler-disabled"]
    assert disabled, "invalid schema must log an error-level sampler-disabled event"
    assert disabled[0]["log_level"] == "error"
    assert disabled[0]["schema"] == "bad;schema"
    assert not any(e["event"] == "invalid-schema-skipped" for e in captured), (
        "warn-level invalid-schema-skipped must no longer be used for this case"
    )


# ── _reservation_slots_loop ──────────────────────────────────────────────


async def test_reservation_slots_loop_success_updates_cache() -> None:
    """A successful fetch builds the reservation-slots cache and updates it."""
    rows = [{"bucket_name": "gpu", "count": 2}]
    conn = FakeConn(fetch_rows=rows)
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._reservation_slots_loop(shutdown))
    await wait_for_condition(
        lambda: bool(conn.fetch_calls),
        description="the reservation-slots sampler must fetch when leader",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    assert conn.fetch_calls, "reservation-slots fetch should run when leader"
    assert "reservation_slots" in conn.fetch_calls[0][0]
    assert not conn.fetchrow_calls, (
        "the run-coupled backlog read must stay off a backend without the "
        "workflow_sweeps_capable marker"
    )


async def test_reservation_slots_loop_publishes_the_run_hold_split() -> None:
    """On a workflow-capable backend the same leader tick publishes the
    live-vs-reclaimable run-hold split and the oldest-due age: the series that
    separate legitimately held seats from a reclaim that is not landing."""
    import taskq.obs._otel as otel_mod

    rows = [{"bucket_name": "gpu", "count": 2}]
    backlog = {
        "live_holds": 3,
        "reclaimable_holds": 1,
        "oldest_reclaimable_age_seconds": 42.0,
    }
    conn = FakeConn(fetch_rows=rows, fetchrow_result=backlog)
    pool = FakePool(conn=conn)
    backend = _WorkflowCapableBackend()
    leader = _make_leader(backend=backend, deps=_make_deps(dispatcher_pool=pool, is_leader=True))
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._reservation_slots_loop(shutdown))
    await wait_for_condition(
        lambda: bool(conn.fetchrow_calls),
        description="the run-coupled backlog read must run on a workflow-capable backend",
    )
    await _stop_loop(task, shutdown, delay=0.0)

    assert "reservation_slots" in conn.fetchrow_calls[0][0]
    assert otel_mod._run_reservations_cache == {  # pyright: ignore[reportPrivateUsage]  # Why: the gauge cache is the observable the loop publishes; the callbacks read this exact global.
        "live": 3.0,
        "reclaimable": 1.0,
        "oldest_age": 42.0,
    }


async def test_reservation_slots_loop_sampling_failure_is_warned() -> None:
    """A fetch error logs a warning and the loop survives."""
    conn = FakeConn(fetch_exc=OSError(104, "reset"))
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._reservation_slots_loop(shutdown))
    # Wait for the failing fetch to have been attempted (the fake records
    # the call before raising) - never a sleep hoping a tick ran.
    await wait_for_condition(
        lambda: bool(conn.fetch_calls),
        description="the reservation-slots sampler must attempt its fetch despite the error",
    )
    await _stop_loop(task, shutdown, delay=0.0)
    assert task.done()


async def test_reservation_slots_loop_invalid_schema_returns_early() -> None:
    """An invalid schema identifier causes the loop to return immediately."""
    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._reservation_slots_loop(shutdown))
    # Awaiting the task is the bounded wait for its immediate return.
    await asyncio.wait_for(task, timeout=2.0)


async def test_reservation_slots_loop_invalid_schema_logs_error_disabled() -> None:
    """An invalid schema permanently mutes the reservation-slots sampler for
    the process lifetime - same error-level ``*-disabled`` rationale as the
    queue-depth sampler and the stranded-jobs detector."""
    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader._reservation_slots_loop(shutdown))
        # Same task-completion wait as the sibling test above.
        await asyncio.wait_for(task, timeout=2.0)

    disabled = [e for e in captured if e["event"] == "reservation-slots-sampler-disabled"]
    assert disabled, "invalid schema must log an error-level sampler-disabled event"
    assert disabled[0]["log_level"] == "error"
    assert disabled[0]["schema"] == "bad;schema"
    assert not any(e["event"] == "invalid-schema-skipped" for e in captured), (
        "warn-level invalid-schema-skipped must no longer be used for this case"
    )


# ── _stranded_jobs_loop ──────────────────────────────────────────────────


async def test_stranded_jobs_loop_invalid_schema_returns_early() -> None:
    """An invalid schema identifier causes the loop to return immediately."""
    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._stranded_jobs_loop(shutdown))
    # Awaiting the task is the bounded wait for its immediate return.
    await asyncio.wait_for(task, timeout=2.0)


async def test_stranded_jobs_loop_warns_for_pending_without_actor_config() -> None:
    """Pending jobs whose actor has no actor_config row produce a warning."""
    rows = [
        {
            "actor": "orphan_actor",
            "cnt": 7,
            "no_actor_config_cnt": 7,
            "unserved_queue_cnt": 0,
            "unserved_queues": [],
            "workflow_root_missing_cnt": 0,
            "root_missing_flow_ids": [],
            "stamp_unresolved_cnt": 0,
            "stamp_unresolved_flow_ids": [],
        }
    ]
    conn = FakeConn(fetch_rows=rows)
    pool = FakePool(conn=conn)
    deps = _make_deps(worker_pool=pool, is_leader=True)
    deps.settings.stranded_jobs_interval = 0.01
    leader = _make_leader(backend=_mem_backend(), deps=deps)

    import taskq.worker._leader_sweeps as sweeps_mod

    warned_actors: list[str] = []

    def _spy_warning(event: str, **kwargs: object) -> None:
        if event == "stranded-jobs-no-actor-config":
            warned_actors.append(str(kwargs.get("actor")))

    sweeps_mod.log.warning = _spy_warning  # type: ignore[method-assign]  # Why: test-only instrumentation.
    try:
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader._stranded_jobs_loop(shutdown))
        await wait_for_condition(
            lambda: bool(warned_actors),
            description="the stranded-jobs detector must warn for a pending actor without actor_config",
        )
        await _stop_loop(task, shutdown, delay=0.0)
    finally:
        del sweeps_mod.log.warning  # type: ignore[method-assign]  # Why: removing the instance attribute restores the lazy proxy's class-level dispatch - re-assigning the saved bound method would pin a stale chain and freeze the proxy against later config swaps (e.g. structlog.testing.capture_logs).

    assert "orphan_actor" in warned_actors


async def test_stranded_jobs_loop_fetch_error_continues() -> None:
    """A fetch error in the stranded loop is swallowed (``continue``) and
    the loop survives."""
    conn = FakeConn(fetch_exc=asyncpg.PostgresConnectionError("lost"))
    pool = FakePool(conn=conn)
    deps = _make_deps(worker_pool=pool, is_leader=True)
    deps.settings.stranded_jobs_interval = 0.01
    leader = _make_leader(backend=_mem_backend(), deps=deps)

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._stranded_jobs_loop(shutdown))
    # Wait for the failing fetch to have been attempted (the fake records
    # the call before raising) - never a sleep hoping a tick ran.
    await wait_for_condition(
        lambda: bool(conn.fetch_calls),
        description="the stranded-jobs loop must attempt its fetch despite the error",
    )
    await _stop_loop(task, shutdown, delay=0.0)
    # The task ended via cancellation, not via a propagated fetch exception.
    assert task.done()
    assert conn.fetch_calls, "the stranded fetch should have been attempted"


async def test_stranded_jobs_loop_skips_when_not_leader(monkeypatch: Any) -> None:
    """When not leader, the loop ``continue``s without fetching."""
    conn = FakeConn(
        fetch_rows=[
            {
                "actor": "x",
                "cnt": 1,
                "no_actor_config_cnt": 1,
                "unserved_queue_cnt": 0,
                "unserved_queues": [],
                "workflow_root_missing_cnt": 0,
                "root_missing_flow_ids": [],
                "stamp_unresolved_cnt": 0,
                "stamp_unresolved_flow_ids": [],
            }
        ]
    )
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(worker_pool=pool, is_leader=False),
    )

    original_sleep = asyncio.sleep

    async def _fast_sleep(_seconds: float) -> None:
        await original_sleep(0)

    import taskq.worker._leader_sweeps as sweeps_mod

    # Patch where the name is looked up - the sweeps module's own ``asyncio``
    # binding - so the test's own real `asyncio.sleep(0.05)` quiescence wait
    # below keeps its real timing instead of collapsing into the fake
    # (tests/_ns_patch.py).
    monkeypatch.setattr(sweeps_mod, "asyncio", module_ns_proxy(asyncio, sleep=_fast_sleep))

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._stranded_jobs_loop(shutdown))
    await asyncio.sleep(0.05)
    await _stop_loop(task, shutdown, delay=0.0)

    # No fetch because is_leader is False.
    assert not conn.fetch_calls, "non-leader must not fetch stranded jobs"


# ── Interval sleeps are shutdown-interruptible ────────────────────────────


@pytest.mark.parametrize(
    ("loop_name", "interval_setting"),
    [
        ("_sweep_loop", "sweep_interval"),
        ("_queue_depth_loop", "queue_depth_interval"),
        ("_reservation_slots_loop", "reservation_slots_interval"),
        ("_stranded_jobs_loop", "stranded_jobs_interval"),
    ],
)
async def test_loop_interval_sleep_is_shutdown_interruptible(
    loop_name: str, interval_setting: str
) -> None:
    """SIGTERM must not wait out an in-flight interval sleep.

    ``MaintenanceLeader.run``'s TaskGroup waits for its children on exit,
    so a bare ``asyncio.sleep(interval)`` keeps the worker hanging for the
    full in-flight sleep after shutdown - with an operator-configured
    interval (e.g. ``TASKQ_STRANDED_JOBS_INTERVAL=3600``) that is an
    hour-long shutdown hang. Every loop's interval sleep must return as
    soon as shutdown is set.
    """
    deps = _make_deps()  # is_leader=False: loops skip work and go straight to the sleep.
    setattr(deps.settings, interval_setting, 3600.0)
    ctx = SweepContext(
        deps=deps,
        backend=_mem_backend(),  # type: ignore[arg-type]  # Why: InMemoryBackend satisfies the Backend protocol at runtime.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )

    class _WitnessedShutdown(asyncio.Event):
        """Reports the park: *parked* sets the moment a waiter enters
        ``wait()`` — the loop's own ``shutdown.wait()`` is the witness that
        it reached the interval sleep, no fixed sleep-and-hope."""

        def __init__(self) -> None:
            super().__init__()
            self.parked = asyncio.Event()

        async def wait(self) -> bool:  # pyright: ignore[reportIncompatibleMethodOverride]  # Why: the witness's wait returns whatever super() hands back; the override exists only to set the park witness.
            self.parked.set()
            return await super().wait()

    shutdown = _WitnessedShutdown()
    loop_fn = getattr(_leader_sweeps, loop_name)

    task = asyncio.create_task(loop_fn(ctx, shutdown))
    # The parked-event witness: the loop is inside the interval wait.
    await wait_for_condition(
        shutdown.parked.is_set,
        description="the loop must reach its interval park before shutdown",
    )
    shutdown.set()
    # The shutdown-exit assert: must return promptly - unguarded this
    # sleeps the full 3600s.
    await asyncio.wait_for(task, timeout=2.0)


# ── Transient PG errors must not escape the sweep loops ────────────────────


class _DeadPgSweepsBackend:
    """Backend whose reclaim/deadline sweeps raise transient PG errors
    (the dead-PG class: DNS/connect failure, not NotImplementedError).

    Records each attempt so tests can bounded-wait for the sweeps to
    actually run instead of sleeping and hoping the loop reached them.
    """

    def __init__(self) -> None:
        self.reclaim_calls = 0
        self.deadline_calls = 0

    async def reclaim_expired_locks(self, cg: timedelta, ug: timedelta) -> int:
        self.reclaim_calls += 1
        raise OSError(111, "Connect call failed")

    async def deadline_sweep(self) -> int:
        self.deadline_calls += 1
        raise OSError(111, "Connect call failed")


async def test_sweep_loop_survives_transient_pg_errors() -> None:
    """Transient PG failures from ``reclaim_expired_locks`` / ``deadline_sweep``
    must not escape into ``MaintenanceLeader.run``'s TaskGroup.

    Regression: those two calls caught only ``NotImplementedError`` while
    every sibling block in the same loop guards
    ``(TimeoutError, PostgresConnectionError, InterfaceError, OSError)`` -
    a transient PG failure raised into the TaskGroup, which cancelled every
    worker sibling and hung the worker's shutdown.
    """
    deps = _make_deps(is_leader=True)
    deps.settings.sweep_interval = 0.01
    backend = _DeadPgSweepsBackend()
    ctx = SweepContext(
        deps=deps,
        backend=backend,  # type: ignore[arg-type]  # Why: stub satisfying only the called methods.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    # Wait for the first iteration's two sweep attempts (each raises;
    # the loop must survive both) - a fixed window can contain zero
    # ticks under scheduler starvation, which would let the survival
    # assert pass without the dead-PG path having run at all.
    await wait_for_condition(
        lambda: backend.reclaim_calls >= 1 and backend.deadline_calls >= 1,
        description="the sweep loop must attempt both sweeps against the dead PG",
    )
    assert not task.done(), "sweep loop died on a transient PG error"
    await _stop_loop(task, shutdown, delay=0.0)


# ── _stranded_jobs_loop: repeat visibility (regression) ────────────────────
#
# The detector exists to catch jobs that can never be dispatched: the dispatch
# CTE derives candidates from `per_actor_capacity`, which is
# `FROM actor_config`, so a job whose actor has no row there is stranded
# forever. It warned exactly once per actor per process lifetime, from a
# `warned: set[str]` that was only ever added to, and emitted no metric. An
# operator got one warn line at onset -- the moment nobody is looking -- and
# nothing thereafter, while the backlog grew unboundedly.


async def _run_stranded_loop_collecting(
    rows_sequence: list[list[dict[str, object]]],
    *,
    ticks: int,
) -> tuple[list[dict[str, object]], list[dict[tuple[str, str], int]]]:
    """Drive the loop over a scripted sequence of query results.

    Row shape mirrors the detector SQL's per-shape breakdown (see
    ``_stranded_row`` below); the spies collect both strand events, so a
    test pins which shape warned, not just that something did.
    """
    import taskq.worker._leader_sweeps as sweeps_mod

    class _ScriptedConn:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch(self, *_a: object, **_k: object) -> list[dict[str, object]]:
            idx = min(self.calls, len(rows_sequence) - 1)
            self.calls += 1
            return rows_sequence[idx]

    conn = _ScriptedConn()
    pool = FakePool(conn=conn)  # type: ignore[arg-type]  # Why: structural stand-in for an asyncpg pool.
    deps = _make_deps(worker_pool=pool, is_leader=True)
    deps.settings.stranded_jobs_interval = 0.01
    leader = _make_leader(backend=_mem_backend(), deps=deps)

    warnings: list[dict[str, object]] = []
    gauge_updates: list[dict[tuple[str, str], int]] = []
    original_update = sweeps_mod.update_stranded_jobs_cache

    def _spy_warning(event: str, **kwargs: object) -> None:
        if event in ("stranded-jobs-no-actor-config", "stranded-jobs-unserved-queue"):
            warnings.append({"event": event, **kwargs})

    def _spy_update(data: Mapping[tuple[str, str], int]) -> None:
        gauge_updates.append(dict(data))

    sweeps_mod.log.warning = _spy_warning  # type: ignore[method-assign]  # Why: test-only instrumentation.
    sweeps_mod.update_stranded_jobs_cache = _spy_update  # type: ignore[assignment]  # Why: test-only instrumentation.
    try:
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader._stranded_jobs_loop(shutdown))
        await wait_for_condition(
            lambda: len(gauge_updates) >= ticks,
            description="the stranded-jobs loop must publish the gauge every tick",
            timeout=10.0,
        )
        await _stop_loop(task, shutdown, delay=0.0)
    finally:
        del sweeps_mod.log.warning  # type: ignore[method-assign]  # Why: removing the instance attribute restores the lazy proxy's class-level dispatch - re-assigning the saved bound method would pin a stale chain and freeze the proxy against later config swaps (e.g. structlog.testing.capture_logs).
        sweeps_mod.update_stranded_jobs_cache = original_update  # type: ignore[assignment]
    return warnings, gauge_updates


def _stranded_row(
    actor: str,
    cnt: int,
    *,
    no_config: int = 0,
    unserved: int = 0,
    root_missing: int = 0,
    stamp_unresolved: int = 0,
    queues: list[str] | None = None,
) -> dict[str, object]:
    """One detector-SQL row: the actor's stranded total plus the
    per-shape breakdown the warning events key on."""
    return {
        "actor": actor,
        "cnt": cnt,
        "no_actor_config_cnt": no_config,
        "unserved_queue_cnt": unserved,
        "unserved_queues": queues or [],
        # The third leg's own keys (the detector SQL's new columns): the
        # two-reason fixtures exercise the dispatch-invisible subset —
        # root-missing zero by default.
        "workflow_root_missing_cnt": root_missing,
        "root_missing_flow_ids": [],
        "stamp_unresolved_cnt": stamp_unresolved,
        "stamp_unresolved_flow_ids": [],
    }


async def test_stranded_jobs_publishes_a_gauge_every_tick() -> None:
    """The condition must be visible in metrics, not only in one log line."""
    _, gauges = await _run_stranded_loop_collecting(
        [[_stranded_row("orphan", 7, no_config=7)]], ticks=3
    )
    assert len(gauges) >= 3
    assert all(g == {("orphan", "no_actor_config"): 7} for g in gauges[:3])


async def test_stranded_jobs_rewarns_when_the_backlog_grows() -> None:
    """A growing backlog must not be silenced by the first warning."""
    warnings, _ = await _run_stranded_loop_collecting(
        [
            [_stranded_row("orphan", 5, no_config=5)],
            [_stranded_row("orphan", 5, no_config=5)],
            [_stranded_row("orphan", 50, no_config=50)],
        ],
        ticks=4,
    )
    counts = [w["pending_count"] for w in warnings]
    assert 5 in counts, "onset must warn"
    assert 50 in counts, "growth must re-warn -- unguarded this is silent forever"
    # The unchanged middle tick must not re-warn (that would be per-tick noise).
    assert counts.count(5) == 1


async def test_stranded_jobs_clears_and_rewarns_on_recurrence() -> None:
    """Recovery clears the gauge, and a recurrence warns again."""
    warnings, gauges = await _run_stranded_loop_collecting(
        [
            [_stranded_row("orphan", 3, no_config=3)],
            [],
            [_stranded_row("orphan", 3, no_config=3)],
        ],
        ticks=4,
    )
    assert {} in gauges, "recovery must clear the gauge"
    first_seen_flags = [w["first_seen"] for w in warnings if w["actor"] == "orphan"]
    assert first_seen_flags.count(True) >= 2, (
        "a recurrence must warn again; unguarded the actor stayed in `warned` forever"
    )


# ── _stranded_jobs_loop: the unserved-queue strand shape ──────────────────
#
# A pending row with an actor_config row on a queue no worker serves is as
# permanently undispatchable as the no-actor_config shape: dispatch probes
# only the queues in a worker's subscription (the candidates lateral
# annihilates every other pair), and with no schedule_to_close the deadline
# sweep cannot fail the row either. The gauge must carry it, and its warning
# must say which condition held - an operator who sees a no-actor-config
# event and finds the actor_config row present concludes the detector lies,
# which is the exact failure a per-shape event prevents.


async def test_stranded_jobs_unserved_queue_shape_counts_in_gauge_and_names_queue() -> None:
    """The unserved-queue strand publishes to the gauge and warns with its
    own event naming the queues - never the no-actor-config event, whose
    remediation (create the actor_config row) would not fix this strand."""
    warnings, gauges = await _run_stranded_loop_collecting(
        [[_stranded_row("orphan_actor_q", 1, unserved=1, queues=["no-worker-queue"])]],
        ticks=2,
    )
    assert gauges[0] == {("orphan_actor_q", "unserved_queue"): 1}, (
        "the gauge must carry the unserved-queue shape under its own reason"
    )
    unserved_events = [w for w in warnings if w["event"] == "stranded-jobs-unserved-queue"]
    assert unserved_events, "the unserved-queue strand must warn"
    assert unserved_events[0]["queues"] == ["no-worker-queue"], (
        "the queue names are the actionable payload: subscribe a worker or re-route"
    )
    assert unserved_events[0]["pending_count"] == 1
    assert not [w for w in warnings if w["event"] == "stranded-jobs-no-actor-config"], (
        "a row whose actor_config EXISTS must not fire the no-actor-config event"
    )


async def test_stranded_jobs_both_shapes_on_one_actor_fire_both_events() -> None:
    """An actor reported under both reasons publishes one gauge series per
    reason and fires both events - each names its own condition and its
    own count. (The detector SQL makes the two shapes exclusive per row;
    per actor they can coexist across rows.)"""
    warnings, gauges = await _run_stranded_loop_collecting(
        [[_stranded_row("solo_b", 2, no_config=1, unserved=1, queues=["default"])]],
        ticks=2,
    )
    assert gauges[0] == {("solo_b", "no_actor_config"): 1, ("solo_b", "unserved_queue"): 1}, (
        "each reason is its own series"
    )
    events = {w["event"] for w in warnings}
    assert events == {
        "stranded-jobs-no-actor-config",
        "stranded-jobs-unserved-queue",
    }
    by_event = {w["event"]: w for w in warnings}
    assert by_event["stranded-jobs-no-actor-config"]["pending_count"] == 1
    assert by_event["stranded-jobs-unserved-queue"]["pending_count"] == 1


async def test_stranded_jobs_unserved_shape_rewarns_on_growth_like_the_legacy_shape() -> None:
    """The rewarn bookkeeping (grow or slow cadence) is per ACTOR over the
    stranded total, so the unserved shape inherits it - a growing
    unserved backlog is not silenced after its first warning."""
    warnings, _ = await _run_stranded_loop_collecting(
        [
            [_stranded_row("orphan_actor_q", 2, unserved=2, queues=["no-worker-queue"])],
            [_stranded_row("orphan_actor_q", 2, unserved=2, queues=["no-worker-queue"])],
            [_stranded_row("orphan_actor_q", 9, unserved=9, queues=["no-worker-queue"])],
        ],
        ticks=4,
    )
    counts = [
        w["pending_count"]
        for w in warnings
        if w["event"] == "stranded-jobs-unserved-queue" and w["actor"] == "orphan_actor_q"
    ]
    assert counts.count(2) == 1, "onset warns once, the unchanged tick stays quiet"
    assert 9 in counts, "growth must re-warn"


async def test_stranded_jobs_detector_disabled_logs_at_error() -> None:
    """The invalid-schema path disables the detector for the whole process
    lifetime while the worker keeps running -- a silent loss of a safety net."""
    import taskq.worker._leader_sweeps as sweeps_mod

    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.

    events: list[str] = []

    def _spy_error(event: str, **kwargs: object) -> None:
        events.append(event)

    sweeps_mod.log.error = _spy_error  # type: ignore[method-assign]  # Why: test-only instrumentation.
    try:
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader._stranded_jobs_loop(shutdown))
        # Awaiting the task is the bounded wait for its immediate return
        # (the disabled detector returns before entering its while body).
        await asyncio.wait_for(task, timeout=2.0)
    finally:
        del sweeps_mod.log.error  # type: ignore[method-assign]  # Why: un-pins the lazy proxy (see the warning-spy restores above).

    assert "stranded-jobs-detector-disabled" in events


async def test_sweep_loop_acquire_has_timeout() -> None:
    """The sweep loop's ``pool.acquire()`` calls must pass ``timeout=`` -
    without it, pool exhaustion (acquire blocking forever, e.g. the pool is
    fully checked out) hangs the sweep indefinitely instead of timing out
    and recovering on the next iteration."""
    import taskq.worker._leader_sweeps as sweeps_mod

    warn_calls: list[str] = []
    saw_leaked_slots_failure = asyncio.Event()

    def _spy_warning(event: str, **kw: object) -> None:
        warn_calls.append(event)
        if event == "sweep-leaked-slots-failed":
            saw_leaked_slots_failure.set()

    class _HangingPool:
        """Pool whose acquire() mirrors asyncpg: with a timeout it raises
        TimeoutError once exhausted; with no timeout it blocks forever."""

        def __init__(self) -> None:
            self.acquire_count = 0

        @asynccontextmanager
        async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
            self.acquire_count += 1
            if timeout is None:
                # Unbounded exhaustion: nothing ever wakes this up.
                await asyncio.Event().wait()
            else:
                await asyncio.sleep(timeout)
                raise TimeoutError("pool exhausted")
            yield FakeConn()  # pragma: no cover  # unreachable: both branches above exit first

    backend = _PgSweepBackend()
    pool = _HangingPool()
    settings = _worker_settings(
        HEARTBEAT_INTERVAL="0.5",
        # 3.0 + the tiny command timeout satisfies the cascade floor:
        # 4 * (0.5 + 2 * 0.1) = 2.8 <= 3.0.
        HEARTBEAT_COMMAND_TIMEOUT="0.1",
        LOCK_LEASE="3.0",
        WATCHDOG_LOOP_LAG_BUDGET="1.2",
        WATCHDOG_LOOP_LAG_WARN_BUDGET="0.5",
        WATCHDOG_CHECK_INTERVAL="0.25",  # the lag lattice: check < warn (the F6 storm refusal)
        MAX_HEARTBEAT_FAILURES="3",
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
    )
    settings.dispatcher_command_timeout = 0.05  # bypasses the ge=1.0 field constraint by hand
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]  # Why: _HangingPool is a deliberate asyncpg.Pool stand-in.
        heartbeat_pool=FakePool(),  # type: ignore[arg-type]
        worker_pool=FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=FakeConn(),  # type: ignore[arg-type]
    )
    deps.is_leader.set()
    leader = _make_leader(backend=backend, deps=deps)
    shutdown = asyncio.Event()

    sweeps_mod.log.warning = _spy_warning  # type: ignore[method-assign]  # Why: test-only instrumentation, mirrors the _err spy pattern above.
    try:
        task = asyncio.create_task(leader._sweep_loop(shutdown))
        try:
            async with asyncio.timeout(2.0):
                await saw_leaked_slots_failure.wait()
        finally:
            await _stop_loop(task, shutdown, delay=0.0)
    finally:
        del sweeps_mod.log.warning  # type: ignore[method-assign]  # Why: removing the instance attribute restores the lazy proxy's class-level dispatch - re-assigning the saved bound method would pin a stale chain and freeze the proxy against later config swaps (e.g. structlog.testing.capture_logs).

    assert "sweep-leaked-slots-failed" in warn_calls, (
        "acquire() without timeout= hangs forever - the sweep never times out "
        f"and recovers: {warn_calls}"
    )
    assert pool.acquire_count >= 1


def test_sweep_loop_acquire_calls_pass_timeout_ast() -> None:
    """Structural backstop: every ``pool.acquire()`` call inside a
    ``*_loop`` function in ``_leader_sweeps.py`` must pass a ``timeout=``
    keyword argument.

    This is deliberately AST-based (not source-text matching), so it is
    robust to reformatting - unlike the previous version of this test,
    which scanned for the literal substring ``pool.acquire()`` on a single
    physical line and would silently stop catching violations the moment
    a call was wrapped onto multiple lines (as every current call site
    already is). It exists alongside the behavioural test above because a
    behavioural test only proves one call site is guarded; a future call
    site added without ``timeout=`` would hang just the same, and this
    catches that shape mechanically across every loop in the module
    without needing a dedicated behavioural test per call site.
    """
    import ast

    import taskq.worker._leader_sweeps as sweeps_mod

    source = ast.parse(Path(sweeps_mod.__file__).read_text())
    violations: list[str] = []

    for node in ast.walk(source):
        if not (isinstance(node, ast.AsyncFunctionDef) and node.name.endswith("_loop")):
            continue
        for call in ast.walk(node):
            if not isinstance(call, ast.Call):
                continue
            func = call.func
            if not (isinstance(func, ast.Attribute) and func.attr == "acquire"):
                continue
            has_timeout = any(kw.arg == "timeout" for kw in call.keywords)
            if not has_timeout:
                violations.append(f"{node.name}: line {call.lineno}")

    assert not violations, f"pool.acquire() call(s) missing timeout=: {violations}"


def test_bootstrap_dispatcher_pool_acquire_calls_pass_timeout_ast() -> None:
    """Structural backstop: every ``dispatcher_pool.acquire()`` call in
    ``taskq.worker._bootstrap`` must pass a ``timeout=`` keyword argument.

    This invariant has recurred three times: eight sites were fixed in
    one sweep, a ninth was found during a later merge in
    ``_leader_sweeps.py``, and two more turned up in ``_bootstrap.py``
    -- a file that earlier sweep never touched.
    Module-scope rather than restricted to functions named ``*_loop``
    (like the sibling check above): bootstrap's acquire sites live inside
    one large ``_main`` startup function, not per-concern loop functions,
    so scoping by function-name suffix would miss them entirely.
    """
    import ast

    import taskq.worker._bootstrap as bootstrap_mod

    source = ast.parse(Path(bootstrap_mod.__file__).read_text())
    violations: list[str] = []

    for node in ast.walk(source):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Attribute) and func.attr == "acquire"):
            continue
        target = func.value
        if not (isinstance(target, ast.Attribute) and target.attr == "dispatcher_pool"):
            continue
        has_timeout = any(kw.arg == "timeout" for kw in node.keywords)
        if not has_timeout:
            violations.append(f"line {node.lineno}")

    assert not violations, f"dispatcher_pool.acquire() call(s) missing timeout=: {violations}"

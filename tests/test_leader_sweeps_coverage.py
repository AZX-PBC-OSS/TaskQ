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

The tick table's own contract (row order, hasattr/period gates, the
per-row tolerance matrix, and the cadence arms) lives in
``test_leader_sweep_tick_table.py``; the doubles and drivers both modules
share live in ``tests/_leader_sweep_fixtures.py``.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog

from taskq._ids import new_uuid
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.worker import _leader_sweeps
from taskq.worker import _transient as transient_mod
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import LeaderTerm, WorkerDeps
from tests._leader_sweep_fixtures import (
    FakeConn,
    FakePool,
    RetentionLoopObserver,
    _make_deps,
    _make_leader,
    _mem_backend,
    _run_stranded_loop_collecting,
    _stop_loop,
    _stranded_row,
    _worker_settings,
    _WorkflowCapableBackend,
)
from tests._ns_patch import module_ns_proxy


async def test_emit_marker_sweep_declares_the_dispatchers_pooler_topology(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The maintenance stamp gets the same stale-render protection as runners.

    ``sweep_emit_markers`` adopts capacity inside per-flow transactions on the
    dispatcher pool. On a declared pooler its WorkflowSql must verify a PG 19
    metadata claim before writing; the direct default would re-open the 42601
    caller-transaction defect outside FlowRunner.
    """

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

    async def _capture(pool: object, wsql: object, *, acquire_timeout: float | None = None) -> int:
        del acquire_timeout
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


@pytest.mark.parametrize(
    "counted_field",
    [
        pytest.param("cancelled_parent", id="unreachable-joins"),
        pytest.param("barriers_cancelled_source", id="cancelled-source-barriers"),
    ],
)
async def test_wf_join_rederive_call_counts_a_terminalizing_batch_as_work(
    monkeypatch: pytest.MonkeyPatch, counted_field: str
) -> None:
    """``wf_join_rederive_call`` must report a terminalizing batch as work.

    Each arm resolves one bounded batch per statement, so a burst deeper than
    ``event_writer_batch_size`` only clears within one tick if the drain sees
    it. ``roots_updated`` cannot stand in: a run whose terminalized row sits
    beside live work has no root to terminalize, so the count is the only
    signal that the pass did anything. An omitted field leaves every row past
    the first batch waiting for the next ``sweep_interval``.

    The sweep itself is stubbed (the arithmetic is what this unit owns); its
    real writes are covered against PostgreSQL by
    ``tests/test_wf_sweep_terminal_accounting.py``, the batch-progress probes,
    and the cancelled-source barrier's own runtime test.
    """

    from taskq.workflows import _sweep, engine

    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: isolate the production table's join-rederive entry without running unrelated sweeps.

    def _join_rederive_only_spec(*args: object, **kwargs: object) -> object:
        spec = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name != "wf_join_rederive":  # pyright: ignore[reportAttributeAccessIssue]  # Why: real_spec constructs the production SweepSpec.
            return replace(spec, gated_on=("_not_the_join_rederive",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _join_rederive_only_spec)
    monkeypatch.setattr(engine, "render_workflow_sql", engine.WorkflowSql.build)

    calls: list[tuple[int, float | None]] = []

    async def _rederive_stub(
        pool: object,
        wsql: object,
        *,
        batch_size: int = 0,
        orphan_blocking_reason: str = "",
        failed_parent_blocking_reason: str = "",
        flow_dead_blocking_reason: str = "",
        acquire_timeout: float | None = None,
    ) -> object:
        # The whole call's arguments are modelled so this double cannot drift from
        # the real signature; the pass's own shape is what the assertions read.
        del pool, wsql, orphan_blocking_reason, failed_parent_blocking_reason
        del flow_dead_blocking_reason
        calls.append((batch_size, acquire_timeout))
        # The first pass terminalizes one batch; the drain's second pass finds
        # nothing left — the shape a deep burst produces.
        return _sweep.SweepResult(
            blocked=0,
            reconciled=0,
            firable=0,
            **{counted_field: 1 if len(calls) == 1 else 0},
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
                "a terminalizing batch must engage the in-tick drain: the "
                f"returned work count must include summary.{counted_field}"
            ),
            timeout=2.0,
        )
    finally:
        await _stop_loop(task, shutdown)

    assert (
        calls
        == [(deps.settings.event_writer_batch_size, deps.settings.dispatcher_command_timeout)] * 2
    ), (
        "expected the initial pass plus exactly one drain pass (both at the "
        "configured batch bound and pool-checkout timeout), got "
        f"{calls} — a return value omitting summary.{counted_field} clears one "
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

    async def prune_closed_dead_letters(
        self, retention: timedelta, *, batch_size: int = 1000
    ) -> int:
        # The dead-letter prune is a cross-backend arm, so the scripted
        # double carries it; it always reports an empty window here so the
        # script's own faults stay the only thing the streak observes.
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
        self,
        conn: object,
        *,
        schema: str,
        batch_size: int = 100,
        workflows_enabled: bool = True,
    ) -> int:
        self.results_calls.append({"schema": schema, "batch_size": batch_size})
        if self._results_exc is not None:
            raise self._results_exc
        # First call reports a non-empty bounded batch so the loop's drain
        # engages; the next reports an empty window so the drain stops after
        # exactly one drain call - the shape a real bounded sweep produces
        # when the remainder fits in one more batch.
        return 3 if len(self.results_calls) == 1 else 0

    async def prune_closed_dead_letters(
        self, retention: timedelta, *, batch_size: int = 1000
    ) -> int:
        # The dead-letter prune is a cross-backend arm, so this PG-only
        # double carries it and reports an empty window: these tests drive
        # the PG block, not the prune (tests/test_dlq_leader_observability.py
        # owns that behaviour).
        return 0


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


async def test_archive_expiry_loop_parks_silently_when_not_leader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-leader parks without acquiring the advisory lock or logging a
    missed-fire warning."""
    import structlog.testing

    import taskq.worker._leader_sweeps as sweeps_mod

    monkeypatch.setattr(sweeps_mod.cr, "croniter", _InstantCroniter)
    observer = RetentionLoopObserver(monkeypatch)

    conn = FakeConn(fetchval_result=True)
    pool = FakePool(conn=conn)
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=False),
    )
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader._archive_expiry_loop(shutdown))
        try:
            await observer.wait_park_calls(1)
        finally:
            await _stop_loop(task, shutdown, delay=0.0)

    lock_calls = [sql for sql, _ in conn.fetchval_calls if "pg_try_advisory_lock" in sql]
    assert not lock_calls, "non-leader must not acquire the advisory lock"
    assert pool.acquire_count == 0, "a parked follower must not check out a connection"
    events = [event.get("event") for event in captured]
    assert not any(str(name).endswith("-fire-missed-leaderless") for name in events)
    assert "archive-expiry-fire-catchup" not in events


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


async def test_queue_depth_loop_isolates_paused_read_failure_from_depth_gauges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure fetching paused queue state must be isolated so it does not
    skip updating the established queue-depth gauge on that tick."""
    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    obs_mod.update_queue_depth_cache({})
    seen_paused = False

    class _PerQueryConn:
        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            nonlocal seen_paused
            if "AS paused_age_seconds" in sql:  # the paused-queue sampler's own projection
                seen_paused = True
                raise RuntimeError("queues read failed")
            if "j.status, count(*)" in sql:  # the depth read's by-status split
                return [{"queue": "default", "status": "pending", "count": 4}]
            if "FROM" in sql and ".workers" in sql:
                return [{"queue": "default", "count": 1}]
            if "actor_capacity" in sql:  # the routed-actor capacity read
                return [{"queue": "default", "actor_capacity": 4}]
            if "scheduled_at <=" in sql:  # due-now depth
                return [{"queue": "default", "count": 4}]
            # The depth read itself: jobs grouped by the effective routing
            # queue through the routed-actor lateral join (which also names
            # actor_config, so this must stay the last .jobs-shaped match).
            if ".jobs" in sql and "GROUP BY" in sql:
                return [{"queue": "default", "count": 4}]
            return []

        async def fetchval(self, sql: str, *args: object) -> int:
            return 0

    async def _stop_after_one_tick(shutdown_ev: asyncio.Event, _seconds: float) -> None:
        shutdown_ev.set()

    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _stop_after_one_tick)

    pool = FakePool(conn=_PerQueryConn())  # type: ignore[arg-type]  # Why: per-query test double for _queue_depth_loop.
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    try:
        await asyncio.wait_for(leader._queue_depth_loop(shutdown), timeout=2.0)
        assert seen_paused, "expected the tick to attempt the paused-queue fetch"
        assert otel_mod._queue_depth_cache == {"default": 4}, (
            "a failure in the paused-queue fetch aborted the tick and prevented "
            f"queue-depth gauge updates; got cache={otel_mod._queue_depth_cache!r}"
        )
    finally:
        obs_mod.update_queue_depth_cache({})


async def test_queue_depth_loop_populates_the_paused_gauges_from_its_own_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The paused supplier's rows reach both gauges in the tick that read them,
    and a running row's NULL age is excluded from the age series (a 0 there
    would read as "just paused")."""
    import taskq.obs as obs_mod
    import taskq.obs._otel as otel_mod

    obs_mod.update_queue_paused_cache({})
    obs_mod.update_queue_paused_age_cache({})

    class _PerQueryConn:
        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            if "AS paused_age_seconds" in sql:  # the paused-queue sampler's own projection
                return [
                    {"name": "held", "paused": 1, "paused_age_seconds": 600.0},
                    {"name": "running", "paused": 0, "paused_age_seconds": None},
                ]
            return []

        async def fetchval(self, sql: str, *args: object) -> int:
            return 0

    async def _stop_after_one_tick(shutdown_ev: asyncio.Event, _seconds: float) -> None:
        shutdown_ev.set()

    monkeypatch.setattr(_leader_sweeps, "_sleep_interruptible", _stop_after_one_tick)

    pool = FakePool(conn=_PerQueryConn())  # type: ignore[arg-type]  # Why: per-query test double for _queue_depth_loop.
    leader = _make_leader(
        backend=_mem_backend(),
        deps=_make_deps(dispatcher_pool=pool, is_leader=True),
    )
    shutdown = asyncio.Event()
    try:
        await asyncio.wait_for(leader._queue_depth_loop(shutdown), timeout=2.0)
        assert otel_mod._queue_paused_cache == {"held": 1, "running": 0}, (
            "a configured running queue must report 0 (absent would read as unconfigured), "
            f"got {otel_mod._queue_paused_cache!r}"
        )
        assert otel_mod._queue_paused_age_cache == {"held": 600.0}, (
            f"only paused queues carry an age, got {otel_mod._queue_paused_age_cache!r}"
        )
    finally:
        obs_mod.update_queue_paused_cache({})
        obs_mod.update_queue_paused_age_cache({})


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


async def test_queue_caps_loop_records_duration_and_timeout_on_the_failure_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deadline abort records duration AND the timeout counter - never a row
    sample that would read as an empty batch.

    The ``finally`` placement is the contract: the failure path is the one an
    operator has to see, and a duration sampled on the line after the awaited
    work would never be reached.
    """
    events: list[tuple[str, str, int]] = []
    monkeypatch.setattr(
        _leader_sweeps, "_metric_duration", lambda n, s: events.append(("duration", n, 0))
    )
    monkeypatch.setattr(_leader_sweeps, "_metric_rows", lambda n, c: events.append(("rows", n, c)))
    monkeypatch.setattr(
        _leader_sweeps, "record_sweep_success", lambda n, **k: events.append(("success", n, 0))
    )
    monkeypatch.setattr(
        _leader_sweeps, "record_sweep_timeout", lambda n: events.append(("timeout", n, 0))
    )

    async def _timed_out(*_args: object, **_kwargs: object) -> tuple[int, str]:
        raise asyncpg.QueryCanceledError("canceling statement due to statement timeout")

    monkeypatch.setattr(_leader_sweeps, "reconcile_drifted_queue_caps", _timed_out)

    leader = _make_leader(
        backend=_mem_backend(), deps=_make_deps(is_leader=True, sweep_interval=0.01)
    )
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader._queue_caps_loop(shutdown))
        try:
            await wait_for_condition(
                lambda: events.count(("timeout", "queue_caps", 0)) >= 2,
                description="a timed-out batch must be counted and the leader kept alive",
                timeout=15.0,
            )
        finally:
            await _stop_loop(task, shutdown)

    assert ("duration", "queue_caps", 0) in events
    assert ("rows", "queue_caps", 0) not in events, (
        "a timed-out batch must not report a row sample: 0 would read as an empty sweep"
    )
    assert ("success", "queue_caps", 0) not in events
    warnings = [entry for entry in captured if entry.get("event") == "sweep-queue-caps-failed"]
    assert len(warnings) >= 2
    assert warnings[0].get("kind") == "sweep_queue_caps_failed"
    assert warnings[0].get("worker_id") == str(leader._worker_id)  # pyright: ignore[reportPrivateUsage]  # Why: the warning's worker attribution is part of the pinned log schema.


async def test_queue_caps_loop_backstop_tolerates_then_goes_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-transient error is tolerated briefly, then kills the loop on purpose.

    A bug (not a PG moment) must never retry forever into a leader that keeps
    ticking and reconciles nothing, and it must never tear the worker down on
    the first hit either.
    """
    monkeypatch.setattr(transient_mod, "DEFAULT_MAX_CONSECUTIVE_UNEXPECTED", 3)
    calls = 0

    async def _buggy(*_args: object, **_kwargs: object) -> tuple[int, str]:
        nonlocal calls
        calls += 1
        raise ValueError("this is a bug, not a PG moment")

    monkeypatch.setattr(_leader_sweeps, "reconcile_drifted_queue_caps", _buggy)
    leader = _make_leader(
        backend=_mem_backend(), deps=_make_deps(is_leader=True, sweep_interval=0.01)
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_caps_loop(shutdown))
    try:
        with (
            structlog.testing.capture_logs() as captured,
            pytest.raises(ValueError, match="this is a bug"),
        ):
            await asyncio.wait_for(task, timeout=15.0)
    finally:
        shutdown.set()

    unexpected = [entry for entry in captured if entry.get("event") == "loop-unexpected-error"]
    assert [entry.get("consecutive") for entry in unexpected] == [1, 2, 3]
    assert calls == 3
    assert "leader.queue_caps" not in leader._deps.liveness.ages()  # pyright: ignore[reportPrivateUsage]  # Why: the arm's liveness entry must be released on the fatal exit too.


async def test_queue_caps_leadership_cut_does_not_reset_error_streak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full batch whose drain is cut by re-election leaves the streak intact."""
    calls = 0
    deps = _make_deps(is_leader=True, sweep_interval=0.01)

    async def _fault_around_leadership_cut(*_args: object, **_kwargs: object) -> tuple[int, str]:
        nonlocal calls
        calls += 1
        if calls == 2:
            deps.stop_leading()
            deps.lead(
                LeaderTerm(
                    elected_at=datetime(2025, 1, 1, tzinfo=UTC),
                    trusted_until=float("inf"),
                )
            )
            return 1, "queue"
        raise ValueError(f"bug-{calls}")

    monkeypatch.setattr(
        _leader_sweeps, "reconcile_drifted_queue_caps", _fault_around_leadership_cut
    )
    leader = _make_leader(backend=_mem_backend(), deps=deps)
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader._queue_caps_loop(shutdown))  # pyright: ignore[reportPrivateUsage]  # Why: drive the real post-batch leadership fence.
        try:
            await wait_for_condition(
                lambda: (
                    sum(event.get("event") == "loop-unexpected-error" for event in captured) >= 2
                ),
                description="unexpected, leadership-cut, then unexpected queue-cap ticks",
                timeout=2.0,
            )
        finally:
            await _stop_loop(task, shutdown)

    unexpected = [event for event in captured if event.get("event") == "loop-unexpected-error"]
    assert [event.get("consecutive") for event in unexpected[:2]] == [1, 2]


async def test_queue_caps_drain_ticks_its_own_liveness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A multi-batch queue-cap drain must not age out its own watchdog entry."""
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    leader = _make_leader(backend=_mem_backend(), deps=deps)
    shutdown = asyncio.Event()
    calls = 0

    async def _reconcile(*_args: object, **_kwargs: object) -> tuple[int, str]:
        nonlocal calls
        calls += 1
        if calls == 2:
            shutdown.set()
            return 0, "queue"
        return 1, "queue"

    ticks: list[str] = []
    real_tick = deps.liveness.tick

    def _record_tick(name: str, *, period: float) -> None:
        ticks.append(name)
        real_tick(name, period=period)

    monkeypatch.setattr(_leader_sweeps, "reconcile_drifted_queue_caps", _reconcile)
    monkeypatch.setattr(deps.liveness, "tick", _record_tick)

    await asyncio.wait_for(leader._queue_caps_loop(shutdown), timeout=15.0)

    assert calls == 2
    assert ticks == ["leader.queue_caps", "leader.queue_caps"], (
        "ticking another loop leaves leader.queue_caps stale during a long drain"
    )


async def test_queue_caps_loop_is_leader_gated_and_forgets_its_liveness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A follower does no queue-cap work and leaves no stale liveness entry."""
    calls: list[int] = []

    async def _reconcile(*_args: object, **_kwargs: object) -> tuple[int, str]:
        calls.append(1)
        return 0, ""

    monkeypatch.setattr(_leader_sweeps, "reconcile_drifted_queue_caps", _reconcile)
    deps = _make_deps(is_leader=False, sweep_interval=0.01)
    leader = _make_leader(backend=_mem_backend(), deps=deps)
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_caps_loop(shutdown))
    try:
        await wait_for_condition(
            lambda: "leader.queue_caps" in deps.liveness.ages(),
            description="the follower's arm must reach its tick without doing work",
        )
    finally:
        await _stop_loop(task, shutdown)

    assert calls == []
    assert "leader.queue_caps" not in deps.liveness.ages(), (
        "a loop that ticked must forget its detector-2 entry when it exits"
    )


async def test_queue_caps_loop_does_not_start_a_batch_after_shutdown_begins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The early stop signal closes the initial-batch gate even before the
    election loop has asynchronously cleared the leadership flag."""
    calls: list[int] = []

    async def _reconcile(*_args: object, **_kwargs: object) -> tuple[int, str]:
        calls.append(1)
        return 0, ""

    monkeypatch.setattr(_leader_sweeps, "reconcile_drifted_queue_caps", _reconcile)
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    deps.shutdown_start_event.set()
    leader = _make_leader(backend=_mem_backend(), deps=deps)
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._queue_caps_loop(shutdown))
    try:
        await wait_for_condition(
            lambda: "leader.queue_caps" in deps.liveness.ages(),
            description="the stopping queue-cap loop must reach its first tick",
        )
    finally:
        await _stop_loop(task, shutdown)

    assert calls == []


async def test_queue_caps_loop_invalid_schema_logs_error_disabled() -> None:
    """An invalid schema permanently mutes the queue-cap backstop.

    Same error-level ``*-disabled`` rationale as the sibling samplers: the
    worker keeps running normally with no writer reconciling direct SQL edits,
    which is a silent loss of a safety net, not a skipped tick.
    """
    leader = _make_leader(backend=_mem_backend(), deps=_make_deps(is_leader=True))
    leader._deps.settings.schema_name = "bad;schema"  # type: ignore[reportPrivateUsage]  # Why: test mutates the deps the leader was constructed with.
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(leader._queue_caps_loop(shutdown))
        await asyncio.wait_for(task, timeout=2.0)

    disabled = [e for e in captured if e["event"] == "queue-caps-reconcile-disabled"]
    assert disabled, "an invalid schema must log an error-level reconcile-disabled event"
    assert disabled[0]["log_level"] == "error"
    assert disabled[0]["schema"] == "bad;schema"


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


# ── _drain_bounded stop and leadership-token fences ───────────────────────


async def test_drain_stops_between_batches_when_shutdown_starts() -> None:
    """The pre-shutdown stop signal ends the drain at the next batch boundary."""
    calls: list[int] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    ctx = SweepContext(
        deps=deps,
        backend=object(),  # type: ignore[arg-type]  # Why: the drain touches only its callable.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )

    async def _call() -> int:
        calls.append(1)
        deps.shutdown_start_event.set()
        return 5

    clean = await _leader_sweeps._drain_bounded(  # pyright: ignore[reportPrivateUsage]  # Why: the drain's between-batches gate is the surface under test.
        ctx,
        asyncio.Event(),
        sweep_name="expired_locks",
        call=_call,
        warn_event="sweep-expired-locks-failed",
        warn_kind="sweep_expired_locks_failed",
    )

    assert clean is True, "a stop-paused drain is a pause, not a failure"
    assert calls == [1], "shutdown_start_event must stop the drain before the next batch"


async def test_drain_stops_between_batches_after_demote_then_reelect() -> None:
    """A demote-then-re-elect mid-drain is caught by the leadership token."""
    calls: list[int] = []
    deps = _make_deps(is_leader=True, sweep_interval=0.01)
    deps.lead(LeaderTerm(elected_at=datetime(2025, 1, 1, tzinfo=UTC), trusted_until=float("inf")))
    ctx = SweepContext(
        deps=deps,
        backend=object(),  # type: ignore[arg-type]  # Why: the drain touches only its callable.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )

    async def _call() -> int:
        calls.append(1)
        deps.stop_leading()
        deps.lead(
            LeaderTerm(
                elected_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
                trusted_until=float("inf"),
            )
        )
        return 5

    clean = await _leader_sweeps._drain_bounded(  # pyright: ignore[reportPrivateUsage]  # Why: the drain's between-batches gate is the surface under test.
        ctx,
        asyncio.Event(),
        sweep_name="expired_locks",
        call=_call,
        warn_event="sweep-expired-locks-failed",
        warn_kind="sweep_expired_locks_failed",
    )

    assert clean is True
    assert calls == [1], (
        "the drain kept running under a new leadership term after demote-then-re-elect"
    )

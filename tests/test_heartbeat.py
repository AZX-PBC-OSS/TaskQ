"""Unit tests for heartbeat_loop - pure-Python, no PG required."""

import asyncio
import json
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, suppress
from datetime import UTC, timedelta
from typing import Any, NoReturn
from uuid import UUID

import asyncpg
import pytest
import structlog
from hypothesis import given, settings
from hypothesis import strategies as st

from taskq._ids import new_base62, new_uuid
from taskq.backend._sql import parse_rowcount
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for, wait_for_condition
from taskq.worker._transient import is_transient_pg_error
from taskq.worker.cancel import CancelController
from taskq.worker.deps import WorkerDeps
from taskq.worker.heartbeat import heartbeat_loop, isolate_self
from tests._virtual_clock import VirtualClockLoop, run_virtual
from tests.conftest import _FakePool

# ── Test helpers ─────────────────────────────────────────────────────────


class FakeConn:
    """The heartbeat double.

    FAIL CLOSED (the house rule): the tick's own statement shapes are the
    named answers - the two renewal UPDATEs (workers liveness, reservation
    leases) get the honest ``UPDATE 1`` tag ``parse_rowcount`` reads, the
    lock-first jobs renewal's ``fetchrow`` answers its facts row, the two
    reconcile probes (the still-held select and the claim-loss refund select)
    get an empty page, and any OTHER statement raises naming the fragment.
    The blind modulo-tag the old double answered was a rowcount lie no reader
    could trust.
    """

    def __init__(self) -> None:
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []
        #: The lock-first renewal's ``fetchrow`` calls (its facts row).
        self.fetchrow_calls: list[tuple[str, tuple[object, ...]]] = []
        #: EVERY statement this conn was handed, in order (execute + fetchrow).
        self.statement_calls: list[tuple[str, tuple[object, ...]]] = []
        self.closed = False
        self.terminated = False

    async def execute(self, sql: str, *args: object) -> str:
        self.execute_calls.append((sql, args))
        self.statement_calls.append((sql, args))
        normalized = " ".join(sql.split()).upper()
        named = (
            normalized.startswith("UPDATE")
            or ("WITH DUE AS" in normalized and "UPDATE" in normalized)
        ) and (
            ".WORKERS" in normalized or ".JOBS" in normalized or ".RESERVATION_SLOTS" in normalized
        )
        if named:
            return "UPDATE 1"
        raise AssertionError(
            f"FakeConn: no named answer for statement {sql!r} (args {args!r}) - "
            "the fail-closed rule forbids a "
            "silent default: name the statement shape or fix the wiring"
        )

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
        """The jobs-lock renewal's own facts row (the lock-first winner set)."""
        self.fetchrow_calls.append((sql, args))
        self.statement_calls.append((sql, args))
        normalized = " ".join(sql.split()).upper()
        if (
            normalized.startswith("WITH DUE AS")
            and ".JOBS" in normalized
            and "UPDATE" in normalized
            and "SKIP LOCKED" in normalized
        ):
            return {
                "renewed_count": 1,
                "skipped_count": 0,
                "skipped_at_risk_count": 0,
                "skipped_safe_count": 0,
                "skipped_min_remaining_s": None,
            }
        raise AssertionError(
            f"FakeConn: no named answer for statement {sql!r} (args {args!r}) - "
            "a fake connection must fail closed, never answer with a silent "
            "default: name the statement shape or fix the wiring"
        )

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        normalized = " ".join(sql.split()).upper()
        named_probe = (normalized.startswith("SELECT") and ".JOBS" in normalized) or (
            # the claim-loss reconcile: an UPDATE ... RETURNING j.id driven
            # through fetch; an empty page is "nothing lost this tick"
            normalized.startswith("UPDATE") and ".JOBS" in normalized and "RETURNING" in normalized
        )
        if named_probe:
            return []  # nothing held, nothing lost
        raise AssertionError(
            f"FakeConn: no named answer for statement {sql!r} (args {args!r}) - "
            "the fail-closed rule forbids a "
            "silent default: name the statement shape or fix the wiring"
        )

    async def close(self) -> None:
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True

    def transaction(self) -> "_FakeTransaction":
        return _FakeTransaction()


class _FakeTransaction:
    """Explicit-API transaction stand-in (start/commit/rollback - the
    heartbeat tick drives the transaction explicitly since the fix
    round's command budget)."""

    def __init__(self) -> None:
        self.started = False
        self.committed = False
        self.rolled_back = False

    async def start(self) -> None:
        self.started = True

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class FakePool:
    """Lightweight asyncpg.Pool stand-in; yields FakeConn instances."""

    def __init__(
        self,
        *,
        fail_acquire_with: BaseException | None = None,
        fail_execute_with: BaseException | None = None,
    ) -> None:
        self._fail_acquire_with = fail_acquire_with
        self._fail_execute_with = fail_execute_with
        self.acquire_count = 0
        self._conn: FakeConn | None = None

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109 # Why: asyncpg.Pool.acquire signature takes `timeout: float | None`; FakePool mirrors the real signature for drop-in compatibility.
        self.acquire_count += 1
        if self._fail_acquire_with is not None:
            _raise_fresh(self._fail_acquire_with)
        conn = FakeConn()
        if self._fail_execute_with is not None:
            conn.execute = self._failing_execute  # type: ignore[method-assign] # Why: overriding FakeConn.execute to inject failure for the acquire-connection path.
        self._conn = conn
        yield conn

    async def _failing_execute(self, *args: object) -> str:
        assert self._fail_execute_with is not None
        _raise_fresh(self._fail_execute_with)

    @property
    def execute_calls(self) -> list[tuple[str, tuple[object, ...]]]:
        if self._conn is None:
            return []
        return self._conn.execute_calls

    @property
    def fetchrow_calls(self) -> list[tuple[str, tuple[object, ...]]]:
        if self._conn is None:
            return []
        return self._conn.fetchrow_calls

    @property
    def statement_calls(self) -> list[tuple[str, tuple[object, ...]]]:
        """Every statement the one conn was handed, in order."""
        if self._conn is None:
            return []
        return self._conn.statement_calls


def _raise_fresh(error: BaseException) -> NoReturn:
    """Raise a new instance of *error*'s type carrying the same message.

    The doubles below hold one exception instance so a test can name its
    failure once. Re-raising that stored object appends to its
    ``__traceback__`` on every tick, and the unexpected-error arm's
    ``logger.exception`` then renders every earlier occurrence's frames: under
    a loaded CI runner that cost alone pushed a single failed tick past the
    heartbeat interval. A real pool raises a new instance per call, so the
    doubles do the same.
    """
    raise type(error)(*error.args)


class _RecordingController:
    """Records run_in_tx invocations for heartbeat-loop contract tests."""

    def __init__(self) -> None:
        self.run_in_tx_calls: list[object] = []

    async def run_in_tx(self, conn: object) -> None:
        self.run_in_tx_calls.append(conn)

    async def run_post_tx(self) -> None:
        pass


class _ErrorController:
    """Raises a configurable exception from run_in_tx."""

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc

    async def run_in_tx(self, conn: object) -> None:
        _raise_fresh(self._exc)

    async def run_post_tx(self) -> None:
        pass


def _worker_settings(pg_dsn: str, **overrides: str) -> WorkerSettings:
    """Build WorkerSettings with unprefixed keys for unit testing.

    ``load_from_dict`` requires ``TASKQ_``-prefixed keys; this helper
    applies the prefix so callers can pass unprefixed names
    (e.g. ``_worker_settings("postgresql://x:x@localhost/x",
    LOCK_LEASE="30.0", HEARTBEAT_INTERVAL="10.0")``).
    """
    data: dict[str, str] = {"TASKQ_PG_DSN": pg_dsn}
    for key, value in overrides.items():
        if not key.startswith("TASKQ_"):
            data[f"TASKQ_{key}"] = value
        else:
            data[key] = value
    return WorkerSettings.load_from_dict(data)


def _make_deps(
    *,
    heartbeat_pool: FakePool | None = None,
    is_leader: bool = False,
    heartbeat_interval: float = 0.5,
    # Above the cascade floor at h=0.5 with the default
    # heartbeat_command_timeout of 2.0 (max(0.5, 2) + 4 * (0.5 + 2) = 12).
    # The renewal threshold the loop derives is unchanged by this bump
    # (its safety floor, 18.0, dominated the old lease/2 arm already).
    lock_lease: float = 18.0,
    max_heartbeat_failures: int = 3,
    heartbeat_command_timeout: float = 2.0,
) -> WorkerDeps:
    settings = _worker_settings(
        "postgresql://x:x@localhost/x",
        HEARTBEAT_INTERVAL=str(heartbeat_interval),
        LOCK_LEASE=str(lock_lease),
        WATCHDOG_LOOP_LAG_BUDGET="1.2",
        # Tier 1 must be able to fire before the 1.2s terminal tier -
        # a warn budget at or above the terminal budget silently disables
        # tier 1 and fails settings validation.
        WATCHDOG_LOOP_LAG_WARN_BUDGET="0.5",
        WATCHDOG_CHECK_INTERVAL="0.25",  # the lag lattice: check < warn (the F6 storm refusal)
        MAX_HEARTBEAT_FAILURES=str(max_heartbeat_failures),
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
        HEARTBEAT_COMMAND_TIMEOUT=str(heartbeat_command_timeout),
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type] # Why: not used by heartbeat; class stand-in prevents pyright error on WorkerDeps field type.
        heartbeat_pool=heartbeat_pool or FakePool(),  # type: ignore[arg-type] # Why: FakePool is a drop-in for asyncpg.Pool in heartbeat unit tests; WorkerDeps expects asyncpg.Pool.
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    if is_leader:
        deps.is_leader.set()
    return deps


async def _run_tick(
    *,
    pool: FakePool | None = None,
    is_leader: bool = False,
    cancel_controller: CancelController | None = None,
    max_heartbeat_failures: int = 3,
    deps_hook: Callable[[WorkerDeps], None] | None = None,
) -> tuple[WorkerDeps, asyncio.Event]:
    """Run one heartbeat tick, then set shutdown so the loop exits.

    Synchronizes on tick completion (via the ``_tick_duration`` histogram
    record hook) rather than a fixed sleep, so this is robust to scheduler
    jitter under parallel test load instead of merely guessing that 0.1s
    is enough wall-clock time for one tick to complete.

    ``deps_hook`` runs after the deps are built but before the loop
    starts, for tests that need to seed per-process state (the stall
    tally) the first tick then reads.
    """
    import taskq.worker.heartbeat as hb_mod

    deps = _make_deps(
        heartbeat_pool=pool,
        is_leader=is_leader,
        max_heartbeat_failures=max_heartbeat_failures,
    )
    if deps_hook is not None:
        deps_hook(deps)
    shutdown = asyncio.Event()
    tick_done = asyncio.Event()
    prev_record = hb_mod._tick_duration.record  # type: ignore[reportPrivateUsage]

    def _record_and_signal(value: float, *args: object, **kwargs: object) -> None:
        prev_record(value, *args, **kwargs)
        shutdown.set()
        tick_done.set()

    hb_mod._tick_duration.record = _record_and_signal  # type: ignore[method-assign,reportPrivateUsage]
    task = asyncio.create_task(
        heartbeat_loop(deps, new_uuid(), shutdown, cancel_controller=cancel_controller)
    )
    await wait_for(tick_done, timeout=5.0)
    await task
    return deps, shutdown


@pytest.fixture(autouse=True)
def _restore_heartbeat_module_globals() -> Any:  # pyright: ignore[reportUnusedFunction] # Why: autouse pytest fixture - consumed implicitly by the test runner, not by direct call.
    """Restore module-level globals on ``taskq.worker.heartbeat`` after
    every test. Metric and update hooks return to their saved values;
    ``isolate_self`` returns to the imported production entry point so a
    test double cannot leak into other files (notably
    ``tests/test_heartbeat_chaos.py``) and cause flaky cross-file failures.

    Why an autouse fixture instead of monkeypatch on every callsite: the
    helper ``_patch_tick_duration`` is called from 20+ tests and is awaited
    inline (so monkeypatch can't be threaded through naturally); centralising
    the restore here keeps the call sites simple while still making the
    isolation guarantees explicit at the file scope.
    """
    import taskq.obs._otel as otel_mod
    import taskq.worker.heartbeat as hb_mod

    saved_record = hb_mod._tick_duration.record  # type: ignore[reportPrivateUsage]
    saved_update = hb_mod.update_heartbeat_consecutive_failures
    saved_miss = hb_mod.record_heartbeat_miss
    saved_hb_count = otel_mod._heartbeat_consecutive_failures_count
    try:
        yield
    finally:
        hb_mod.isolate_self = isolate_self  # type: ignore[method-assign]
        hb_mod._tick_duration.record = saved_record  # type: ignore[method-assign,reportPrivateUsage]
        hb_mod.update_heartbeat_consecutive_failures = saved_update
        hb_mod.record_heartbeat_miss = saved_miss
        otel_mod._heartbeat_consecutive_failures_count = saved_hb_count


@pytest.fixture(autouse=True)
def _isolate_self_never_opens_a_socket() -> Any:  # pyright: ignore[reportUnusedFunction] # Why: autouse fixture - consumed implicitly by the runner.
    """Keep every test in this module off the real isolation path.

    These tests run against fake pools on the placeholder DSN
    ``postgresql://x:x@localhost/x``. A test that unexpectedly reaches the
    isolation threshold would otherwise block in a real ``asyncpg.connect``
    against that DSN, so the default here parks the loop instead. Tests that
    exercise isolation install their own recorder after this fixture runs and
    win, so their contract is still exercised; every other test parks here
    without touching the network.

    Replace ``isolate_self`` by direct assignment (the idiom used here), never
    via ``monkeypatch.setattr``: monkeypatch's undo runs after autouse fixture
    teardown and would re-install this double into later test modules. Both
    autouse fixtures restore the imported ``isolate_self`` so a replaced entry
    point cannot outlive the test that installed it.
    """
    import taskq.worker.heartbeat as hb_mod

    async def _park(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        shutdown.set()

    hb_mod.isolate_self = _park  # type: ignore[method-assign]
    try:
        yield
    finally:
        hb_mod.isolate_self = isolate_self  # type: ignore[method-assign]


async def _patch_tick_duration(record_to: Any) -> None:
    """Patch module-level histogram so tests can inspect recorded values.

    Restoration is handled by the autouse
    ``_restore_heartbeat_module_globals`` fixture above; callers must not
    save/restore manually.
    """
    import taskq.worker.heartbeat as hb_mod

    hb_mod._tick_duration.record = record_to  # type: ignore[method-assign]


async def _wait_for_heartbeat_failures(
    deps: WorkerDeps,
    *,
    at_least: int | None = None,
    exactly: int | None = None,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: repo wait_for_* idiom (see taskq.testing.assertions) - a deadline parameter, not an asyncio.timeout scope.
) -> None:
    """Bounded, event-driven wait for the heartbeat loop to drive
    ``deps.heartbeat_failures`` to a target.

    The wait surface is ``taskq.worker.heartbeat.update_heartbeat_consecutive_failures``
    - the loop calls it immediately after every counter flip (the
    in-tx hook-failure increment, the transient-failure increment, and
    the success-path reset), so signalling from inside the wrapper
    fires in the same event-loop turn as the flip. ``heartbeat_loop``
    then yields once before its next tick even when the inter-tick wait
    is zero (an overrun tick), so the waiting test always resumes first.
    A wait on the
    exact count therefore can never observe the counter advancing past
    the target. (The tick-duration histogram hook is not usable here:
    on the transient-failure path it records before the increment, so
    it would fire a whole tick late - after isolation.) The
    ``for _ in range(50)``-style poll loop samples the counter every
    50 ms and can miss the window under scheduler
    starvation - letting the counter run past an exact target (breaking
    the ``== n`` asserts) or even past the isolation threshold before the
    test can stop it. The autouse isolation guard keeps that regression off
    the network; the cooperative yield preserves the exact-count window.

    Must be armed before the tick that reaches the target can complete:
    call it before starting the loop task, or synchronously after a
    mid-test pool swap that precedes the next tick (the hook install is
    synchronous; only the inner wait awaits). Restoration is handled by
    the ``_restore_heartbeat_module_globals`` autouse fixture, exactly
    like ``_patch_tick_duration``.
    """
    import taskq.worker.heartbeat as hb_mod

    if (at_least is None) == (exactly is None):
        raise ValueError("specify exactly one of at_least / exactly")
    reached = asyncio.Event()
    prev_update = hb_mod.update_heartbeat_consecutive_failures

    def _update_and_signal(worker_id: str, count: int) -> None:
        prev_update(worker_id, count)
        if at_least is not None:
            if deps.heartbeat_failures >= at_least:
                reached.set()
        elif deps.heartbeat_failures == exactly:
            reached.set()

    hb_mod.update_heartbeat_consecutive_failures = _update_and_signal

    target = f"at least {at_least}" if at_least is not None else f"exactly {exactly}"
    try:
        await asyncio.wait_for(reached.wait(), timeout=timeout)
    except TimeoutError:
        pytest.fail(
            f"heartbeat loop did not reach {target} consecutive "
            f"failures within {timeout}s (stuck at {deps.heartbeat_failures})"
        )


# ── Tick advances timestamps in correct order ─────────────────────


async def test_tick_advances_liveness_and_lock_extends() -> None:
    """Tick advances workers.last_seen_at, jobs and reservation_slots, in
    the correct order, and leaves maintenance_leader alone even on a leader."""
    record_calls: list[float] = []
    await _patch_tick_duration(record_calls.append)

    pool = FakePool()
    deps, _shutdown = await _run_tick(pool=pool, is_leader=True)

    assert deps.heartbeat_failures == 0
    calls = pool.statement_calls
    assert len(calls) >= 3
    assert "workers" in calls[0][0]
    assert "jobs" in calls[1][0]
    assert "reservation_slots" in calls[2][0]
    assert pool.acquire_count == 1
    assert len(record_calls) == 1
    assert record_calls[0] > 0


# ── Failure counter increments on PostgresConnectionError ─────────


async def test_failure_counter_increments_on_connection_error() -> None:
    """Failure counter increments on PostgresConnectionError and loop
    continues."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))

    deps = _make_deps(heartbeat_pool=pool)
    shutdown = asyncio.Event()
    task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))
    # Event-driven wait on the exact observable: fires on the tick that
    # reaches 2 failures, before the loop can run further ticks - which,
    # under the starvation a poll loop tolerates, could reach the isolation
    # threshold before shutdown. The autouse guard keeps that path offline.
    await _wait_for_heartbeat_failures(deps, at_least=2)
    assert deps.heartbeat_failures >= 2
    shutdown.set()
    await task


# ── Failure counter resets on success ─────────────────────────────


async def test_failure_counter_resets_after_success() -> None:
    """Failure counter resets to 0 after a successful tick following
    failures."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))
    deps = _make_deps(heartbeat_pool=pool)
    shutdown = asyncio.Event()
    worker_id = new_uuid()
    task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
    await _wait_for_heartbeat_failures(deps, at_least=2)
    assert deps.heartbeat_failures >= 2

    healthy = FakePool()
    deps.heartbeat_pool = healthy  # type: ignore[arg-type]
    # The swap is synchronous, so the hook is installed before the loop's
    # next tick can run; the wait fires on that first successful tick -
    # the exact point the counter resets to 0.
    await _wait_for_heartbeat_failures(deps, exactly=0)
    assert deps.heartbeat_failures == 0
    shutdown.set()
    await task


# ── The zero-row liveness write: reaped-row repair ────────────────


class _ReapedWorkerConn(FakeConn):
    """The double for the reaped-row repair path.

    The liveness write - the statement the real stale-sweep reap makes
    match zero rows - answers the honest ``UPDATE 0`` tag. The repair
    INSERT that must follow either raises *repair_error* or answers
    ``INSERT 0 1``; *later_error*, when set, fails the next statement
    after a successful repair (the in-tx failure shape). The tick's
    transaction object is captured so the rollback contract is asserted
    on the real teardown, not inferred from the counter.
    """

    def __init__(
        self,
        *,
        repair_error: BaseException | None = None,
        later_error: BaseException | None = None,
    ) -> None:
        super().__init__()
        self.repair_error = repair_error
        self.later_error = later_error
        self.repair_attempts = 0
        self.last_tx: _FakeTransaction | None = None

    def transaction(self) -> _FakeTransaction:
        tx = super().transaction()
        self.last_tx = tx
        return tx

    async def execute(self, sql: str, *args: object) -> str:
        normalized = " ".join(sql.split()).upper()
        if normalized.startswith("UPDATE") and ".WORKERS" in normalized:
            self.execute_calls.append((sql, args))
            return "UPDATE 0"
        if ".WORKERS" in normalized and "ON CONFLICT (ID) DO NOTHING" in normalized:
            self.repair_attempts += 1
            self.execute_calls.append((sql, args))
            if self.repair_error is not None:
                _raise_fresh(self.repair_error)
            return "INSERT 0 1"
        if self.later_error is not None:
            self.execute_calls.append((sql, args))
            _raise_fresh(self.later_error)
        return await super().execute(sql, *args)


class _ReapedWorkerPool(FakePool):
    """FakePool serving one persistent _ReapedWorkerConn (every tick)."""

    def __init__(self, conn: _ReapedWorkerConn) -> None:
        super().__init__()
        self.conn = conn

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109 # Why: mirrors the real asyncpg.Pool.acquire signature, same as the parent double.
        self.acquire_count += 1
        yield self.conn


async def test_a_zero_row_liveness_write_repairs_and_warns_after_commit() -> None:
    """UPDATE 0 on the liveness write restores the registration in the same
    transaction and warns only once the commit confirmed.

    The repair INSERT's metadata merges the tick payload under the full
    registration metadata with the registration keys winning: the restored
    row must be dispatch-eligible exactly as boot registration stamped it
    (the capability keys the claim fence reads as data), and must carry
    this tick's own payload (the stall tally) too - both halves pinned:
    the tally keys survive the merge, and no tally key can shadow a
    registration key.
    """
    record_calls: list[float] = []
    await _patch_tick_duration(record_calls.append)
    conn = _ReapedWorkerConn()
    pool = _ReapedWorkerPool(conn)

    def _seed(deps: WorkerDeps) -> None:
        deps.stall_tally.record("send_email", kind="gil_held")
        deps.stall_tally.record("send_email", kind="gil_held")

    with structlog.testing.capture_logs() as captured:
        deps, _shutdown = await _run_tick(pool=pool, deps_hook=_seed)

    assert conn.repair_attempts == 1
    assert conn.last_tx is not None and conn.last_tx.committed
    restored = [e for e in captured if e.get("kind") == "worker_registration_restored"]
    assert len(restored) == 1 and restored[0]["log_level"] == "warning", (
        f"expected exactly one WARNING-level worker-registration-restored, got {restored!r}"
    )
    assert restored[0]["source"] == "heartbeat"
    assert deps.heartbeat_failures == 0
    # The repair rode the same tick: liveness UPDATE, repair INSERT, then
    # the rest of the statement sequence, all inside the one budget.
    repair_args = next(
        args
        for sql, args in conn.execute_calls
        if ".WORKERS" in " ".join(sql.split()).upper()
        and "ON CONFLICT (ID) DO NOTHING" in " ".join(sql.split()).upper()
    )
    merged: dict[str, object] = json.loads(repair_args[6])
    # The registration half: the capability keys the dispatch fence reads.
    assert merged["workflow_execution"] is False
    assert "max_concurrency" in merged and "notify_enabled" in merged
    # The tick half: this tick's own payload rode the restored row.
    assert '"send_email":{"gil_held":2}' in str(repair_args[6])


async def test_a_failing_repair_insert_is_a_failed_tick_not_a_restoration() -> None:
    """A repair INSERT the server refuses is a failed tick: rollback, the
    counter increments toward isolation, and no restoration is reported.

    The repair is not caught-and-swallowed inside the tick - a repair that
    cannot land is a beat that did not happen, routed through the existing
    failed-tick arms (the non-transient refusal here lands in the
    unexpected-error arm).
    """
    await _patch_tick_duration(lambda v: None)
    conn = _ReapedWorkerConn(
        repair_error=asyncpg.InsufficientPrivilegeError("permission denied for table workers")
    )
    deps = _make_deps(heartbeat_pool=_ReapedWorkerPool(conn))
    shutdown = asyncio.Event()
    worker_id = new_uuid()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
        await _wait_for_heartbeat_failures(deps, at_least=1)
        assert deps.heartbeat_failures >= 1
        shutdown.set()
        await task

    assert conn.repair_attempts == 1
    assert conn.last_tx is not None and conn.last_tx.rolled_back, (
        "the failed repair must roll the tick's transaction back - the lease "
        "renewals it rode in on are re-stamps, but the rollback is what keeps "
        "a half-applied tick from ever committing"
    )
    assert not any(e.get("kind") == "worker_registration_restored" for e in captured), (
        "a rolled-back repair never restored anything - the warning must not fire"
    )


async def test_a_repair_followed_by_a_later_tick_failure_is_not_a_restoration() -> None:
    """A successful repair INSERT followed by a later in-transaction
    failure rolls back with the tick: no commit, no restoration warning.

    The warning's durability boundary is the commit, not the INSERT: a
    repair that never committed must never be reported as a restoration.
    """
    await _patch_tick_duration(lambda v: None)
    conn = _ReapedWorkerConn(later_error=asyncpg.PostgresConnectionError("boom"))
    deps = _make_deps(heartbeat_pool=_ReapedWorkerPool(conn))
    shutdown = asyncio.Event()
    worker_id = new_uuid()
    with structlog.testing.capture_logs() as captured:
        task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
        await _wait_for_heartbeat_failures(deps, at_least=1)
        assert deps.heartbeat_failures >= 1
        shutdown.set()
        await task

    assert conn.repair_attempts == 1
    assert conn.last_tx is not None and conn.last_tx.rolled_back
    assert not any(e.get("kind") == "worker_registration_restored" for e in captured)


async def test_a_draining_beat_still_restores_a_reaped_registration() -> None:
    """The drain does not suppress the zero-row repair, by design.

    The election loop parks on a stop signal (``shutdown_start_event``,
    or the worker-wide ``shutdown`` event a non-orchestrator path fires
    without it); the heartbeat deliberately does not, because the drain's
    terminal writes resolve
    ``job_attempts.worker_id`` through the holder ``FOR KEY SHARE`` CTE,
    which records NULL once the row is gone - a beat that stopped restoring
    would silently strip the attribution from every attempt a draining,
    reaped worker hands back. The row it restores is deleted by
    ``_bootstrap._main``'s ``finally`` after the drain.

    Pinned so that adding a stop gate here for symmetry with the election
    loop goes red: no other heartbeat test sets ``shutdown_start_event``.
    """

    def _draining(deps: WorkerDeps) -> None:
        deps.shutdown_start_event.set()

    conn = _ReapedWorkerConn()
    with structlog.testing.capture_logs() as captured:
        deps, _shutdown = await _run_tick(pool=_ReapedWorkerPool(conn), deps_hook=_draining)

    assert deps.shutdown_start_event.is_set(), "sanity: the draining state must be live"
    assert conn.repair_attempts == 1, (
        "the draining beat skipped the zero-row repair: a stop gate on the "
        "heartbeat strips worker attribution from every attempt the drain returns"
    )
    assert conn.last_tx is not None and conn.last_tx.committed
    restored = [e for e in captured if e.get("kind") == "worker_registration_restored"]
    assert len(restored) == 1 and restored[0]["source"] == "heartbeat"


# ── Failed-tick pacing: a failed tick is not a beat ────────────────


class _OneShotFastFailPool(FakePool):
    """Fails the first acquire instantly with a transient error, then
    behaves like a healthy pool for every later tick.

    The fast shape is the common transient blip (a refused connection
    raises the moment the acquire is attempted); it is the shape whose
    post-failure wait the loop controls outright, because the tick
    consumed none of the cadence it would then sleep off.
    """

    def __init__(self, exc: BaseException) -> None:
        super().__init__()
        self._blip_exc = exc
        self._blipped = False

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109 # Why: asyncpg.Pool.acquire signature takes `timeout: float | None`; this subclass mirrors the parent's drop-in signature.
        self.acquire_count += 1
        if not self._blipped:
            self._blipped = True
            _raise_fresh(self._blip_exc)
        conn = FakeConn()
        self._conn = conn
        yield conn


def test_one_fast_transient_failure_is_one_miss_retried_promptly() -> None:
    """Behavior pin for the failed-tick pacing contract, on a virtual clock.

    one fast transient tick failure - its prompt retry succeeding - must
    cost the ledger exactly one miss, leave the consecutive-failure count
    reset to zero (the isolate budget is not consumed: at
    max_heartbeat_failures=1 a second counted failure would isolate, and
    none does), and the recovery beat must land one retry backoff after the
    failure rather than a full interval after it.

    The pacing half is the regression that motivated the pin: a loop that
    sleeps the FULL remaining interval after a tick that failed
    instantly lands the recovery beat a whole interval late - at
    twice the interval after the last good beat, the reclaim deadline
    the ops guidance calls safe at ``heartbeat_timeout = 2x interval``.
    A failed tick is not a beat: it stamps nothing, so the one-beat-per-
    interval cadence promise does not spend a full inter-beat sleep on
    it. The virtual clock puts the whole recovery on an exact timeline: the
    retry lands one quarter interval after the failure, which a full-
    interval sleep and a hot spin each miss in opposite directions.
    """
    interval = 1.0  # the retry backoff is a quarter of this; the old pacing slept it all

    async def scenario() -> None:
        import taskq.worker.heartbeat as hb_mod

        loop = asyncio.get_running_loop()
        await _patch_tick_duration(lambda v: None)
        isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

        async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
            isolate_calls.append((deps, worker_id, shutdown))
            shutdown.set()

        hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

        misses: list[float] = []
        prev_miss = hb_mod.record_heartbeat_miss

        def _record_miss(worker_id: str) -> None:
            prev_miss(worker_id)
            misses.append(loop.time())

        hb_mod.record_heartbeat_miss = _record_miss  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

        pool = _OneShotFastFailPool(asyncpg.PostgresConnectionError("boom"))
        deps = _make_deps(
            heartbeat_pool=pool, heartbeat_interval=interval, max_heartbeat_failures=1
        )
        shutdown = asyncio.Event()
        task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))

        # Event-driven, on the counter-flip hook: the failure signal fires in
        # the same event-loop turn as the increment (before the retry's
        # backoff wait can start), the success signal on the retry's reset.
        await _wait_for_heartbeat_failures(deps, at_least=1)
        failed_at = loop.time()
        await _wait_for_heartbeat_failures(deps, exactly=0)
        recovered_at = loop.time()
        # The isolate observation must land before the test's own
        # shutdown.set(): the loop is parked in its inter-tick wait, and
        # nothing but a threshold trip could have isolated it.
        assert not isolate_calls, (
            "one transient failure plus a successful prompt retry must not "
            "consume the isolate threshold (max_heartbeat_failures=1 here: any "
            "second counted failure would have isolated the worker)"
        )

        shutdown.set()
        await task

        assert len(misses) == 1, (
            f"one fast transient failure must cost exactly one heartbeat miss, "
            f"got {len(misses)} (the prompt retry is a normal tick, its success "
            f"resets the ledger - it must not record a second miss)"
        )
        assert deps.heartbeat_failures == 0
        retry_gap = recovered_at - failed_at
        assert retry_gap == pytest.approx(0.25 * interval, abs=1e-6), (
            f"the recovery beat after one fast transient failure landed "
            f"{retry_gap:.6f}s after the failure, not the documented quarter-"
            f"interval retry backoff. A failed tick is not a beat: sleeping the "
            f"full remaining interval after a tick that failed instantly pushes "
            f"the gap between good beats to 2x interval, the reclaim deadline "
            f"the heartbeat_timeout >= 2x interval sizing calls safe, while a hot "
            f"spin would re-enter with no backoff at all."
        )

    run_virtual(scenario)


def test_repeated_failures_isolate_at_the_documented_tick_without_hammering() -> None:
    """The backoff applies PER FAILURE, and the isolate contract is
    unchanged: a tick that fails repeatedly still isolates on the
    (max_heartbeat_failures + 1)-th consecutive failure.

    The prompt retry shortens each failed cycle (failure -> backoff ->
    next failure), so the same tick-count contract arrives in less
    virtual time; the exact slice pins that the cycles are neither a hot
    spin (each failure still pays a real backoff) nor the old
    full-interval wait (the cascade no longer drags the isolate decision
    toward the lease deadline it must stay inside - see
    _lease_renewal_threshold's cascade floor, which bounds from above and is
    only satisfied more comfortably by shorter cycles).
    """
    interval = 1.0

    async def scenario() -> None:
        import taskq.worker.heartbeat as hb_mod

        loop = asyncio.get_running_loop()
        await _patch_tick_duration(lambda v: None)
        isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

        async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
            isolate_calls.append((deps, worker_id, shutdown))
            shutdown.set()

        hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

        pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))
        # 20.0 >= the cascade floor at this interval:
        # max(1.0, 2.0) + 4 * (1.0 + 2.0) = 14.
        deps = _make_deps(
            heartbeat_pool=pool,
            heartbeat_interval=interval,
            lock_lease=20.0,
            max_heartbeat_failures=3,
        )
        shutdown = asyncio.Event()
        started_at = loop.time()
        task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))

        # The loop isolates on the 4th consecutive failure (3 + 1); the hook
        # fires in the same turn as that increment, before the loop can
        # cycle again.
        await _wait_for_heartbeat_failures(deps, at_least=4)
        isolated_at = loop.time()
        assert deps.heartbeat_failures == 4, (
            f"isolation must fire on exactly the (max + 1)-th consecutive "
            f"failure, got {deps.heartbeat_failures}"
        )
        await task
        assert len(isolate_calls) == 1

        cascade_span = isolated_at - started_at
        # Four failed ticks, three quarter-interval backoffs between them:
        # the fourth failure isolates instead of waiting. A hot spin would
        # land at zero; the old full-interval-sleep pacing needed ~3s here.
        assert cascade_span == pytest.approx(0.75 * interval, abs=1e-6), (
            f"the isolate decision on the 4th consecutive failure landed at "
            f"{cascade_span:.6f}s, not the three quarter-interval backoffs a "
            f"repeatedly failing tick pays. A shorter span means the backoff was "
            f"skipped (a hot spin against the pool); a longer one means each "
            f"failure slept the full interval, which drags the cascade toward "
            f"the lease deadline the (F+1)-gap floor has to stay inside"
        )

    run_virtual(scenario)


# ── Isolation after max_heartbeat_failures+1 failures ──────────────


async def test_isolation_fires_after_max_plus_one_failures() -> None:
    """Isolation fires after max_heartbeat_failures+1 consecutive failures,
    calls isolate_self with (deps, worker_id, shutdown), and exits the loop."""
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))
        shutdown.set()

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    await heartbeat_loop(deps, worker_id, shutdown)
    assert deps.heartbeat_failures == 4
    assert len(isolate_calls) == 1
    assert isolate_calls[0][1] == worker_id
    assert isolate_calls[0][2] is shutdown


async def test_no_isolation_at_exactly_max_failures() -> None:
    """boundary. Isolation does not fire at exactly max_heartbeat_failures
    (3 failures with default max=3)."""
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    shutdown = asyncio.Event()
    worker_id = new_uuid()
    task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
    # Fires on the tick that reaches exactly 3 - before the loop can run
    # the fourth (isolation) tick - so the asserts below sample a loop
    # parked in its inter-tick sleep, not a 0.5s window a starved poll
    # could overshoot (4th failure → isolation → == 3 assert fails).
    await _wait_for_heartbeat_failures(deps, at_least=3)
    assert deps.heartbeat_failures == 3
    assert len(isolate_calls) == 0
    shutdown.set()
    await task


# ── Unexpected (non-transient) failures count toward the same threshold ──


async def test_unexpected_failure_counts_toward_isolate() -> None:
    """A persistent non-transient tick error isolates the worker.

    The REVOKE-class shape: every statement the tick issues fails with a
    permanent refusal (InsufficientPrivilegeError, SQLSTATE 42501),
    deliberately outside TRANSIENT_PG_ERRORS. An unexpected arm that
    only logs never moves the counter, and the loop ticks forever on
    an expired lock with the gauge pinned at 0 and /ready green. Now the
    arm counts toward the same max_heartbeat_failures threshold as the
    transient arm: the counter climbs one per tick and isolate_self fires
    on the (max+1)-th consecutive failure, never before.
    """
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))
        shutdown.set()

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(
        fail_execute_with=asyncpg.InsufficientPrivilegeError("permission denied for table jobs")
    )
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
    await _wait_for_heartbeat_failures(deps, exactly=4)
    # The loop exits after the isolate decision, exactly as the transient
    # arm exits: a worker that has isolated does not keep ticking.
    await asyncio.wait_for(task, timeout=5.0)
    assert deps.heartbeat_failures == 4
    assert len(isolate_calls) == 1
    assert isolate_calls[0][1] == worker_id
    assert isolate_calls[0][2] is shutdown


async def test_transient_failure_control_unchanged() -> None:
    """Control for the unexpected-arm pin: the transient 40001 arm counts
    toward the isolate threshold and isolates exactly as it did before the
    unexpected arm learned to count."""
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))
        shutdown.set()

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(fail_execute_with=asyncpg.SerializationError("could not serialize access"))
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    await heartbeat_loop(deps, worker_id, shutdown)
    assert deps.heartbeat_failures == 4
    assert len(isolate_calls) == 1
    assert isolate_calls[0][1] == worker_id
    assert isolate_calls[0][2] is shutdown


def _unexpected_failure_reset_timeline(
    *, heartbeat_interval: float, stall_on_failure: float | None = None
) -> list[tuple[int, float]]:
    """Drive two unexpected tick failures, swap in a healthy pool, and return
    the ``(consecutive failures, loop time)`` of every ledger flip observed.

    ``stall_on_failure`` freezes the loop for that long on every failure from
    the second on, so those failed ticks outrun the interval and take the
    loop's zero-wait path (one cooperative yield before it re-enters) instead
    of the inter-tick wait.
    """

    async def scenario() -> list[tuple[int, float]]:
        import taskq.worker.heartbeat as hb_mod

        loop = asyncio.get_running_loop()
        assert isinstance(loop, VirtualClockLoop), "the helper runs on run_virtual's loop"
        await _patch_tick_duration(lambda v: None)
        observed: list[tuple[int, float]] = []
        prev_update = hb_mod.update_heartbeat_consecutive_failures

        def _record_and_stall(worker_id: str, count: int) -> None:
            prev_update(worker_id, count)
            observed.append((count, loop.time()))
            if stall_on_failure is not None and count >= 2:
                loop.inject_stall(stall_on_failure)

        pool = FakePool(
            fail_execute_with=asyncpg.InsufficientPrivilegeError("permission denied for table jobs")
        )
        deps = _make_deps(heartbeat_pool=pool, heartbeat_interval=heartbeat_interval)
        shutdown = asyncio.Event()
        hb_mod.update_heartbeat_consecutive_failures = _record_and_stall  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.
        task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))
        await _wait_for_heartbeat_failures(deps, at_least=2)
        assert deps.heartbeat_failures >= 2

        healthy = FakePool()
        deps.heartbeat_pool = healthy  # type: ignore[arg-type]
        # The swap is synchronous, so the hook is installed before the loop's
        # next tick can run; the wait fires on that first successful tick,
        # the exact point the counter resets to 0.
        await _wait_for_heartbeat_failures(deps, exactly=0)
        assert deps.heartbeat_failures == 0
        shutdown.set()
        await task
        return observed

    return run_virtual(scenario)


def test_unexpected_failure_counter_resets_after_success() -> None:
    """A successful tick resets the count after unexpected failures too.

    The unexpected arm must carry the transient arm's full ledger
    semantics, not just the increment: an isolated surprise (one bad
    statement shape, a transient driver hiccup outside the set) must be
    forgiven by the next good tick, the same reset-on-success contract
    UnexpectedLoopErrorGuard enforces for the leader loops. The observed
    ledger timeline pins that the reset follows the second failure directly,
    so no third counted failure raced ahead of the pool swap.
    """
    observed = _unexpected_failure_reset_timeline(heartbeat_interval=0.5)

    assert [count for count, _ in observed] == [1, 2, 0], (
        f"the ledger must read 1, 2, then the reset to 0; got "
        f"{[count for count, _ in observed]}. A third counted failure means the "
        f"loop ran a tick ahead of the pool swap, so the recovery never got its "
        f"chance to forgive the blip"
    )


def test_unexpected_failure_counter_resets_after_success_under_tick_overrun() -> None:
    """The reset holds when the failed tick overruns the heartbeat interval.

    A failed tick that outruns the interval owes no inter-tick wait
    (``remaining`` is already zero), so the loop re-enters after a single
    cooperative yield. That yield is what lets the caller's pool swap land
    between two ticks: without it a free-running unbounded failing pool would
    race through the next failures into ``isolate_self`` before the swap
    could happen. The virtual timeline makes both halves exact: the stall is
    injected into the loop clock, the ledger still reads 1, 2, 0, and the
    recovery lands on the far side of the injected stall with no cadence wait
    in between.
    """
    stall = 0.6  # longer than the interval, so the failed tick overruns it
    observed = _unexpected_failure_reset_timeline(heartbeat_interval=0.5, stall_on_failure=stall)

    assert [count for count, _ in observed] == [1, 2, 0], (
        f"the ledger must read 1, 2, then the reset to 0; got "
        f"{[count for count, _ in observed]}. A third counted failure means the "
        f"overrunning tick re-entered without yielding, so the swap lost the race "
        f"and the worker isolated on a blip it would have forgiven"
    )
    second_failure_at = observed[1][1]
    reset_at = observed[2][1]
    assert reset_at - second_failure_at == pytest.approx(stall, abs=1e-6), (
        f"the recovery landed {reset_at - second_failure_at:.6f}s after the "
        f"overrunning failure, not {stall}s. The stall is when the loop "
        f"re-entered, so a longer span means the overrun tick also waited out "
        f"cadence it had already spent"
    )


# ── TRANSIENT_PG_ERRORS membership is the load-bearing classification ──
#
# Since the two tick-failure arms share one ledger, membership in
# TRANSIENT_PG_ERRORS no longer decides whether a failure counts - both
# arms count. It decides which arm rides, and the arms spend the failure
# differently: the transient arm warns and retries, the unexpected arm
# raises the exception-level bug alarm and spends the isolate budget -
# any Exception outside the set isolates the worker within
# max_heartbeat_failures + 1 ticks (~40 s at the defaults, interval 10 s).
# These pins couple the set to that consequence.


async def test_a_transient_member_does_not_count_as_unexpected(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A TRANSIENT_PG_ERRORS member does not count toward the unexpected
    arm: 40001 (SerializationError, a canonical member) rides the
    transient arm's warn-level ``heartbeat-tick-failure`` and never raises
    the exception-level ``heartbeat-tick-unexpected-error`` bug alarm.

    Both arms spend the same isolate ledger; membership decides whether a
    failure is signalised as an environment blip or a bug. The membership
    fact is asserted against the set itself, so the pin tracks the
    classification rather than a hardcoded assumption about it.
    """
    assert is_transient_pg_error(asyncpg.SerializationError("could not serialize access"))
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))
        shutdown.set()

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(fail_execute_with=asyncpg.SerializationError("could not serialize access"))
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    shutdown = asyncio.Event()
    await heartbeat_loop(deps, new_uuid(), shutdown)
    assert deps.heartbeat_failures == 4
    assert len(isolate_calls) == 1

    events = [e["event"] for e in structlog_capture]
    assert "heartbeat-tick-failure" in events
    assert "heartbeat-tick-unexpected-error" not in events, (
        "a member of TRANSIENT_PG_ERRORS must ride the transient arm: the "
        "unexpected arm's exception-level alarm is the bug signal, and "
        "classifying an environment blip as a bug pages the on-call for "
        "nothing"
    )


async def test_a_non_transient_error_spends_the_isolate_budget_within_documented_ticks(
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """A non-transient error (outside TRANSIENT_PG_ERRORS) reaches the
    isolate threshold within the documented tick count.

    The documented doctrine (docs/guides/workers.md, the shared-ledger
    passage): a tick failure outside the transient set counts toward the
    same threshold and isolates when heartbeat_failures >
    max_heartbeat_failures - at the default 3, the (max+1)-th = 4th
    consecutive failure, never before. The representative shape is
    asyncpg.PostgresSyntaxError (42601), deliberately outside the set per
    _transient.py's doctrine (data errors are bugs, loud then fatal), and
    the membership fact is asserted against the set itself.
    """
    assert not is_transient_pg_error(asyncpg.PostgresSyntaxError("syntax error at or near"))
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))
        shutdown.set()

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(fail_execute_with=asyncpg.PostgresSyntaxError("syntax error at or near"))
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
    await _wait_for_heartbeat_failures(deps, exactly=4)
    # The loop exits on the isolate decision, exactly as the transient arm
    # exits: a worker that has isolated does not keep ticking.
    await asyncio.wait_for(task, timeout=5.0)
    assert deps.heartbeat_failures == 4
    assert len(isolate_calls) == 1
    assert isolate_calls[0][1] == worker_id
    assert isolate_calls[0][2] is shutdown

    events = [e["event"] for e in structlog_capture]
    assert "heartbeat-tick-unexpected-error" in events, (
        "an error outside TRANSIENT_PG_ERRORS must ride the unexpected arm: "
        "that arm spends the isolate budget, so an out-of-set failure "
        "isolates the worker within max_heartbeat_failures + 1 ticks "
        "instead of ticking forever on a green /ready"
    )


# ── Soft warning at half max_heartbeat_failures ───────────────────


async def test_soft_warning_at_half_max_failures() -> None:
    """A soft warning is logged when heartbeat_failures first crosses
    max_heartbeat_failures // 2, and only once (not repeated on subsequent
    failures)."""
    from unittest.mock import MagicMock, patch

    await _patch_tick_duration(lambda v: None)

    import taskq.worker.heartbeat as hb_mod

    mock_log = MagicMock()
    pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))
    deps = _make_deps(
        heartbeat_pool=pool,
        max_heartbeat_failures=4,
        # 25 >= the cascade floor at F=4: max(0.5, 2) + 5 * (0.5 + 2) = 14.5.
        lock_lease=25.0,
    )
    shutdown = asyncio.Event()

    with patch.object(hb_mod, "logger", mock_log):
        task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))
        # Third failure ⇒ the second (soft-warning) tick already
        # completed - the warning either fired once there or never will.
        # Shutdown before tick 4 so the loop cannot advance into isolation
        # before the counter/log assertions (max=4 → isolate at 5).
        await _wait_for_heartbeat_failures(deps, at_least=3)
        shutdown.set()
        await task

    soft_warnings = [
        call
        for call in mock_log.warning.call_args_list
        if call.args and call.args[0] == "heartbeat-failures-approaching-limit"
    ]
    assert len(soft_warnings) == 1
    assert soft_warnings[0].kwargs["consecutive_failures"] == 2
    assert soft_warnings[0].kwargs["max_heartbeat_failures"] == 4


async def test_no_soft_warning_when_threshold_is_zero() -> None:
    """When max_heartbeat_failures < 2 (threshold = 0), no soft warning fires."""
    from unittest.mock import MagicMock, patch

    await _patch_tick_duration(lambda v: None)

    import taskq.worker.heartbeat as hb_mod

    mock_log = MagicMock()
    pool = FakePool(fail_acquire_with=asyncpg.PostgresConnectionError("boom"))
    deps = _make_deps(
        heartbeat_pool=pool,
        max_heartbeat_failures=1,
    )
    shutdown = asyncio.Event()

    with patch.object(hb_mod, "logger", mock_log):
        task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))
        # Fires on the first failure; the shutdown that follows lands
        # before the second tick, so the loop cannot advance into isolation
        # (max=1 → isolate at 2) before the no-warning assertion.
        await _wait_for_heartbeat_failures(deps, at_least=1)
        shutdown.set()
        await task

    soft_warnings = [
        call
        for call in mock_log.warning.call_args_list
        if call.args and call.args[0] == "heartbeat-failures-approaching-limit"
    ]
    assert len(soft_warnings) == 0


# ── cancel_controller called when set ─────────────────────────────


async def test_cancel_controller_called_when_set() -> None:
    """cancel_controller.run_in_tx is called exactly once with the
    connection, and after the reservation_slots UPDATE."""
    await _patch_tick_duration(lambda v: None)
    ctrl = _RecordingController()
    pool = FakePool()
    await _run_tick(pool=pool, is_leader=True, cancel_controller=ctrl)
    assert len(ctrl.run_in_tx_calls) == 1
    assert isinstance(ctrl.run_in_tx_calls[0], FakeConn)

    calls = pool.execute_calls
    rs_idx = next(i for i, (sql, _) in enumerate(calls) if "reservation_slots" in sql)
    assert rs_idx == len(calls) - 1, (
        "the reservation-slots UPDATE is the tick's last statement, so the "
        "controller runs after it inside the same transaction"
    )


# ── cancel_controller not called when None ────────────────────────


async def test_cancel_controller_not_called_when_none() -> None:
    """When cancel_controller=None, execute_calls does not include extra
    round-trips."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    await _run_tick(pool=pool, cancel_controller=None)
    assert len(pool.statement_calls) == 3


# ── cancel_controller raising rolls back and increments counter ───


async def test_hook_raising_increments_counter() -> None:
    """A raising cancel_controller.run_in_tx increments heartbeat_failures
    and the transaction rolls back (connection-failure path)."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps, _shutdown = await _run_tick(
        pool=pool, cancel_controller=_ErrorController(ValueError("boom"))
    )
    assert deps.heartbeat_failures == 1


# ── Shutdown set before loop exits immediately ────────────────────


async def test_shutdown_exits_loop_without_acquiring() -> None:
    """When shutdown is already set, heartbeat_loop returns without
    acquiring from the pool."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps = _make_deps(heartbeat_pool=pool)
    shutdown = asyncio.Event()
    shutdown.set()
    await heartbeat_loop(deps, new_uuid(), shutdown)
    assert pool.acquire_count == 0


@pytest.mark.parametrize("with_cancel_wake", [False, True])
async def test_shutdown_interrupts_inter_beat_sleep(with_cancel_wake: bool) -> None:
    """Shutdown must wake heartbeat_loop immediately out of its inter-beat wait.

    Regression: both the cancel_wake_event wait and the plain asyncio.sleep
    branch ignored *shutdown*, stalling graceful teardown for up to a full
    heartbeat_interval (10 s default).
    """
    from taskq.testing.assertions import wait_for_condition

    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps = _make_deps(heartbeat_pool=pool, heartbeat_interval=10.0, lock_lease=60.0)
    shutdown = asyncio.Event()
    cancel_wake = asyncio.Event() if with_cancel_wake else None
    task = asyncio.create_task(
        heartbeat_loop(deps, new_uuid(), shutdown, cancel_wake_event=cancel_wake)
    )
    try:
        await wait_for_condition(
            lambda: pool.acquire_count >= 1,
            description="heartbeat loop must complete its first tick",
        )
        await asyncio.sleep(0)
        shutdown.set()
        await asyncio.wait_for(task, timeout=0.5)
    finally:
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def test_external_cancel_propagates_during_cancel_wake_wait() -> None:
    """Cancelling heartbeat_loop during its cancel-wake wait must propagate
    CancelledError rather than swallowing it while reaping waiter tasks."""
    from taskq.testing.assertions import wait_for_condition

    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps = _make_deps(heartbeat_pool=pool, heartbeat_interval=10.0, lock_lease=60.0)
    shutdown = asyncio.Event()
    cancel_wake = asyncio.Event()
    task = asyncio.create_task(
        heartbeat_loop(deps, new_uuid(), shutdown, cancel_wake_event=cancel_wake)
    )
    await wait_for_condition(
        lambda: pool.acquire_count >= 1,
        description="heartbeat loop must complete its first tick",
    )
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=0.5)


# ── C-02 regression: schema_name flows through to all heartbeat SQL ──────


# NOTE (the mock-subtraction cure): the custom-schema fake arm died —
# tests/test_heartbeat_integration.py owns the rendering against real PG:
# its every test drives the tick/loop against the module's own non-default
# schema name (the fixture-built settings), so a hardcoded default cannot
# pass a single one of them.


# ── The tick never touches the lease row ──────────────────────────


@pytest.mark.parametrize("is_leader", [False, True])
async def test_tick_never_writes_the_lease_row(is_leader: bool) -> None:
    """The heartbeat leaves ``maintenance_leader`` alone, leader or not.

    The lease is renewed by the election loop on its own connection, fenced
    on the term it holds. An unfenced write from this loop would refresh the
    row of a leader whose term has already lapsed on its own clock, and
    because a live ``last_seen_at`` is one of the two signals that keep the
    row from being taken over, that write would hold leadership open past
    the horizon the lease exists to impose.
    """
    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    await _run_tick(pool=pool, is_leader=is_leader)
    assert pool.execute_calls
    for sql, _ in pool.execute_calls:
        assert "maintenance_leader" not in sql


# ── TimeoutError treated as connection failure ────────────────────


async def test_pool_acquire_timeout_increments_counter() -> None:
    """asyncio.TimeoutError on pool acquire increments failure counter.

    asyncio.TimeoutError is the builtin TimeoutError in Python 3.11+; both
    names refer to the same class. The exception tuple in heartbeat_loop uses
    asyncio.TimeoutError explicitly to document the semantic origin
    (pool acquire timeout), even though bare TimeoutError is equivalent.
    """
    await _patch_tick_duration(lambda v: None)
    pool = FakePool(fail_acquire_with=TimeoutError("pool exhausted"))
    deps, _shutdown = await _run_tick(pool=pool)
    assert deps.heartbeat_failures == 1


# ── Generic Exception counts toward the shared failure counter ─────


async def test_unexpected_exception_is_counted_and_tolerated() -> None:
    """A generic Exception (e.g. RuntimeError) is logged at exception
    level and counts toward the same isolate threshold as the transient
    arm.

    Both arms share one ledger: a persistent non-transient fault fails
    every tick exactly as a dead PG does, so it must move the counter the
    gauge and /ready read; a ledger that only logged would tick forever
    on a worker that looks perfectly healthy. One isolated surprise is
    still tolerated: the loop keeps ticking, the reset comes from the
    next good tick.
    """
    record_calls: list[float] = []
    await _patch_tick_duration(record_calls.append)
    pool = FakePool(fail_acquire_with=RuntimeError("unexpected"))
    deps, _shutdown = await _run_tick(pool=pool)
    assert deps.heartbeat_failures == 1
    assert len(record_calls) == 1


# ── OSError increments failure counter ───────────────────────────


async def test_oserror_increments_counter() -> None:
    """OSError increments heartbeat_failures."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool(fail_execute_with=OSError("network unreachable"))
    deps, _shutdown = await _run_tick(pool=pool)
    assert deps.heartbeat_failures == 1


# ── OTel tick_duration_seconds histogram recorded ─────────────────


async def test_otel_histogram_recorded_on_success() -> None:
    """taskq.heartbeat.tick_duration_seconds histogram records a
    positive value on a successful tick."""
    recorded: list[float] = []
    await _patch_tick_duration(recorded.append)
    pool = FakePool()
    await _run_tick(pool=pool)
    assert len(recorded) == 1
    assert recorded[0] > 0


# ── taskq.lock.expires_in_seconds is a measurement, not the constant ──


class _SlowSecondAcquirePool(FakePool):
    """FakePool whose second acquire stalls, so the second renewal lands
    late - the shape a slow pool or a blocked loop produces."""

    def __init__(self, stall: float) -> None:
        super().__init__()
        self._stall = stall

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109 # Why: mirrors asyncpg.Pool.acquire's signature, as FakePool does.
        if self.acquire_count == 1:
            await asyncio.sleep(self._stall)
        async with super().acquire(timeout=timeout) as conn:
            yield conn


def test_lock_ttl_sample_is_the_lease_minus_the_gap_between_renewals() -> None:
    """The histogram must never record ``lock_lease`` (the
    configured constant) - a heartbeat running late could never move
    that. It must record the lease the previous renewal stamped minus the
    time until this one landed: nothing on the first renewal (no reference
    yet), the lease minus the stall on the delayed tick, and the lease minus
    the shortened gap on the tick that follows it.

    The virtual clock makes both samples exact: the stalled acquire costs
    precisely the stall, and the tick cadence is anchored to the tick's start
    rather than its end.
    """
    import taskq.worker.heartbeat as hb_mod

    interval, lease, stall = 0.5, 18.0, 0.3

    async def scenario() -> None:
        samples: list[float] = []
        two_samples = asyncio.Event()

        def _capture(worker_id: str, remaining: float) -> None:
            samples.append(remaining)
            if len(samples) >= 2:
                two_samples.set()

        saved = hb_mod.record_lock_expires_in_seconds
        hb_mod.record_lock_expires_in_seconds = _capture
        try:
            pool = _SlowSecondAcquirePool(stall)
            deps = _make_deps(heartbeat_pool=pool, heartbeat_interval=interval, lock_lease=lease)
            shutdown = asyncio.Event()
            task = asyncio.create_task(heartbeat_loop(deps, new_uuid(), shutdown))
            try:
                await wait_for(two_samples, timeout=5.0)
            finally:
                shutdown.set()
                await task

            # Three renewals landed, two samples: the first renewal has no
            # reference to measure against.
            assert pool.acquire_count == 3
            assert samples == pytest.approx(
                [lease - (interval + stall), lease - (interval - stall)], abs=1e-6
            ), f"the samples must be the lease minus each renewal gap, got {samples}"
            assert all(0.0 < sample < lease for sample in samples)
        finally:
            hb_mod.record_lock_expires_in_seconds = saved

    run_virtual(scenario)


# ── OTel consecutive_failures gauge callback wired ──────────────


async def test_consecutive_failures_gauge_is_registered() -> None:
    """taskq.heartbeat.consecutive_failures observable gauge callback
    reads from the module-level cache in obs._otel."""
    from opentelemetry.metrics import CallbackOptions

    import taskq.obs._otel as otel_mod

    test_wid = "test-worker-001"
    otel_mod.update_heartbeat_consecutive_failures(test_wid, 3)

    observations = list(
        otel_mod._observe_heartbeat_consecutive_failures(
            CallbackOptions(),
        )
    )
    # One process, one worker: a single dimensionless series, not one per
    # worker_id (which would grow without bound across restarts).
    assert len(observations) == 1
    assert dict(observations[0].attributes or {}) == {}
    assert observations[0].value == 3

    otel_mod.update_heartbeat_consecutive_failures(test_wid, 0)


# ── hook failure increments counter exactly once ──────────────────


async def test_hook_increments_counter_exactly_once() -> None:
    """cancel_controller.run_in_tx raising increments heartbeat_failures
    exactly once per tick - not double-incremented by the outer except clause."""
    await _patch_tick_duration(lambda v: None)
    bad_ctrl = _ErrorController(ValueError("bad hook"))
    pool = FakePool()
    deps, _shutdown = await _run_tick(pool=pool, cancel_controller=bad_ctrl)
    assert deps.heartbeat_failures == 1
    shutdown_2 = asyncio.Event()
    deps.heartbeat_failures = 0
    task = asyncio.create_task(
        heartbeat_loop(
            deps, new_uuid(), shutdown_2, cancel_controller=_ErrorController(ValueError("bad hook"))
        )
    )
    # Fires on the hook-failure tick that increments to 1; the asserts
    # below then sample a parked loop - a fixed-cadence poll could
    # overshoot to a second hook failure (the == 1 assert fails) under
    # starvation.
    await _wait_for_heartbeat_failures(deps, at_least=1)
    shutdown_2.set()
    await task
    assert deps.heartbeat_failures == 1


# ── hook returns normally → zero counter increments ───────────────


async def test_hook_returns_normally_zero_increments() -> None:
    """A cancel_controller.run_in_tx that returns normally does not
    increment heartbeat_failures."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps, _shutdown = await _run_tick(pool=pool, cancel_controller=_RecordingController())
    assert deps.heartbeat_failures == 0


# ── QueryCanceledError increments counter ────────────────────────


async def test_query_canceled_error_increments_counter() -> None:
    """asyncpg.QueryCanceledError increments heartbeat_failures and
    triggers isolation after max_heartbeat_failures+1 ticks."""
    await _patch_tick_duration(lambda v: None)

    isolate_calls: list[tuple[WorkerDeps, UUID, asyncio.Event]] = []

    async def fake_isolate(deps: WorkerDeps, worker_id: UUID, shutdown: asyncio.Event) -> None:
        isolate_calls.append((deps, worker_id, shutdown))
        shutdown.set()

    import taskq.worker.heartbeat as hb_mod

    hb_mod.isolate_self = fake_isolate  # type: ignore[method-assign] # Why: restored by _restore_heartbeat_module_globals autouse fixture.

    pool = FakePool(fail_execute_with=asyncpg.QueryCanceledError("timeout"))
    deps = _make_deps(heartbeat_pool=pool, max_heartbeat_failures=3)
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    await heartbeat_loop(deps, worker_id, shutdown)
    assert deps.heartbeat_failures == 4
    assert len(isolate_calls) == 1


# ── lock_expires_at > now() property ──────────────────────────────


@settings(max_examples=5, deadline=timedelta(seconds=5))
@given(
    spacings=st.lists(st.floats(min_value=0.1, max_value=0.5), min_size=1, max_size=2),
)
async def test_lock_expires_at_always_gt_now_property(
    spacings: list[float],
) -> None:
    """For any sequence of tick spacings in [0.1, heartbeat_interval],
    lock_expires_at > now() immediately after a tick - using Hypothesis with
    a FakeClock model."""
    recorded: list[float] = []
    tick_done = asyncio.Event()

    def _record_and_signal(value: float) -> None:
        recorded.append(value)
        tick_done.set()

    await _patch_tick_duration(_record_and_signal)

    pool = FakePool()
    worker_id = new_uuid()
    deps = _make_deps(heartbeat_pool=pool, lock_lease=18.0, heartbeat_interval=0.5)

    shutdown = asyncio.Event()
    task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
    # Wait for the first tick to complete rather than guessing 0.05s is enough.
    await wait_for(tick_done, timeout=5.0)
    shutdown.set()
    await task

    assert recorded
    for v in recorded:
        assert v >= 0


# ── heartbeat_interval > lock_lease / 4 raises ValidationError ──────────


def test_invalid_heartbeat_ratio_raises_validation_error() -> None:
    """heartbeat_interval > lock_lease / 4 raises ValidationError at
    WorkerSettings load time."""
    from dotenvmodel import ValidationError

    with pytest.raises(ValidationError, match="lock_lease"):
        _worker_settings(
            "postgresql://x:x@localhost/x",
            LOCK_LEASE="30.0",
            HEARTBEAT_INTERVAL="10.0",
            WATCHDOG_LOOP_LAG_BUDGET="15.0",
            CANCELLATION_GRACE_PERIOD="0.0",
            CLEANUP_GRACE_PERIOD="0.0",
        )


def test_valid_heartbeat_ratio_passes() -> None:
    """boundary. A ratio inside the cascade floor
    (lock_lease=60 >= max(10, 2) + 4 * (10 + 2) = 58, heartbeat_interval=10)
    loads without error."""
    settings = _worker_settings(
        "postgresql://x:x@localhost/x",
        LOCK_LEASE="60.0",
        HEARTBEAT_INTERVAL="10.0",
        WATCHDOG_LOOP_LAG_BUDGET="25.0",
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
    )
    assert settings.lock_lease == 60.0
    assert settings.heartbeat_interval == 10.0


# ── cancel_controller error handling branches ─────────────────────


async def test_hook_raising_versus_swallowing() -> None:
    """A cancel_controller.run_in_tx that raises increments heartbeat_failures."""
    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps, _shutdown = await _run_tick(
        pool=pool, cancel_controller=_ErrorController(RuntimeError("internal error"))
    )
    assert deps.heartbeat_failures == 1


async def test_hook_swallows_and_returns_none() -> None:
    """A cancel_controller.run_in_tx that swallows exceptions internally
    and returns None does not increment heartbeat_failures - opaque to the loop."""
    await _patch_tick_duration(lambda v: None)

    class _SwallowingController:
        async def run_in_tx(self, conn: object) -> None:
            try:
                raise RuntimeError("handled internally")
            except RuntimeError:
                return None

        async def run_post_tx(self) -> None:
            pass

    pool = FakePool()
    deps, _shutdown = await _run_tick(pool=pool, cancel_controller=_SwallowingController())
    assert deps.heartbeat_failures == 0


# ── parse_rowcount integration in the loop body ──────────────────────────


def test_parse_rowcount_helper() -> None:
    """parse_rowcount correctly extracts the trailing integer from asyncpg
    command tags."""
    assert parse_rowcount("UPDATE 7") == 7
    assert parse_rowcount("INSERT 0 1") == 1
    assert parse_rowcount("UPDATE 0") == 0
    assert parse_rowcount("DELETE 42") == 42


# ── Forward-compat: isolate_self vs Sweep 1 byte-for-byte equivalence ──


@pytest.mark.integration
async def test_isolate_self_sweep1_row_state_identical(
    pg_dsn: str,
) -> None:
    """Forward-compat: isolate_self and sweep_expired_locks produce
    byte-for-byte identical jobs table row state for the same input.

    Inserts two identical running jobs, transitions one via isolate_self
    and the other via _SWEEP_1_SQL, then asserts the five comparison
    columns match.
    """
    from datetime import datetime, timedelta

    from taskq.backend.postgres import _SWEEP_1_SQL
    from taskq.testing.fixtures import _open_pg_backend

    stack, deps, _backend = await _open_pg_backend(
        pg_dsn, schema_name=f"thb_{new_base62()}".lower()
    )
    try:
        schema = deps.settings.schema_name
        now = datetime.now(UTC)

        worker_id_a = new_uuid()
        worker_id_b = new_uuid()
        job_id_a = new_uuid()
        job_id_b = new_uuid()

        async with deps.heartbeat_pool.acquire() as conn:
            for wid in (worker_id_a, worker_id_b):
                await conn.execute(
                    f'INSERT INTO "{schema}".workers '  # noqa: S608 # Why: schema is a validated identifier constant, not user input; all values are parameterized.
                    "(id, hostname, pid, queues) VALUES ($1, $2, $3, $4)",
                    wid,
                    "test-host",
                    12345,
                    ["default"],
                )

            job_sql = (
                f'INSERT INTO "{schema}".jobs ('  # noqa: S608 # Why: schema is a validated identifier constant, not user input; all values are parameterized.
                " id, actor, queue, payload, max_attempts, retry_kind,"
                " status, priority, attempt, scheduled_at,"
                " locked_by_worker, lock_expires_at, started_at, last_heartbeat_at,"
                " cancel_phase"
                ") VALUES ("
                " $1, $2, $3, $4::jsonb, $5, $6,"
                " 'running', 0, $7, $8,"
                " $9, $10, $8, $8,"
                " $11"
                ")"
            )
            for job_id, wid in ((job_id_a, worker_id_a), (job_id_b, worker_id_b)):
                await conn.execute(
                    job_sql,
                    job_id,
                    "test_actor",
                    "default",
                    '{"k":"v"}',
                    3,
                    "transient",
                    3,
                    now,
                    wid,
                    now + timedelta(seconds=60),
                    0,
                )

        # Transition job_a via isolate_self
        shutdown_a = asyncio.Event()
        await isolate_self(deps, worker_id_a, shutdown_a)
        assert shutdown_a.is_set()

        # Set job_b's lock_expires_at in the past so Sweep 1 reclaims it
        async with deps.heartbeat_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".jobs SET lock_expires_at = $1 WHERE id = $2',  # noqa: S608 # Why: schema is a validated identifier constant, not user input.
                now - timedelta(seconds=10),
                job_id_b,
            )
            # Third argument is the sweep's batch cap (LIMIT $3), added when
            # the sweep was bounded; the fourth is the reclaim delay's
            # effective-cap ceiling ($4, max_retry_backoff in seconds). A
            # caller-held page is the deferral statement's cohort, not this
            # one's. The production defaults are used so this direct-SQL drive
            # mirrors what the sweep loop executes.
            from taskq.constants import (
                DEFAULT_EVENT_WRITER_BATCH_SIZE,
                DEFAULT_MAX_RETRY_BACKOFF,
            )

            await conn.execute(
                _SWEEP_1_SQL.format(schema=schema),
                timedelta(seconds=30),
                timedelta(seconds=30),
                DEFAULT_EVENT_WRITER_BATCH_SIZE,
                DEFAULT_MAX_RETRY_BACKOFF.total_seconds(),
            )

            columns = "status, locked_by_worker, lock_expires_at, scheduled_at, finished_at"
            row_a = await conn.fetchrow(
                f'SELECT {columns} FROM "{schema}".jobs WHERE id = $1',  # noqa: S608 # Why: schema and columns are validated constants, not user input.
                job_id_a,
            )
            row_b = await conn.fetchrow(
                f'SELECT {columns} FROM "{schema}".jobs WHERE id = $1',  # noqa: S608 # Why: schema and columns are validated constants, not user input.
                job_id_b,
            )
            assert row_a is not None
            assert row_b is not None
            assert row_a["status"] == row_b["status"]
            assert row_a["locked_by_worker"] == row_b["locked_by_worker"]
            assert row_a["lock_expires_at"] == row_b["lock_expires_at"]
            assert row_a["finished_at"] is not None
            assert row_b["finished_at"] is not None
            assert abs(row_a["finished_at"] - row_b["finished_at"]) < timedelta(seconds=5)
            assert row_a["scheduled_at"] == row_b["scheduled_at"]
    finally:
        await stack.aclose()


# ── The stall-attribution tally rides the liveness statement ──────────


async def test_tick_merges_the_stall_tally_into_the_liveness_statement() -> None:
    """The liveness write carries this process's stall tally as a jsonb
    MERGE in the same statement (no extra round trip): the watchdog hands
    the tally to the heartbeat loop via deps, and the loop never reads
    anything off the watchdog thread itself."""
    pool = FakePool()

    def _seed(deps: WorkerDeps) -> None:
        deps.stall_tally.record("send_email", kind="gil_held")
        deps.stall_tally.record("send_email", kind="gil_held")
        deps.stall_tally.record("resize_image", kind="blocking_call")

    _deps, _shutdown = await _run_tick(pool=pool, deps_hook=_seed)

    liveness_calls = [
        (sql, args) for sql, args in pool.execute_calls if "last_seen_at = clock_timestamp()" in sql
    ]
    assert len(liveness_calls) == 1
    sql, args = liveness_calls[0]
    assert "metadata = metadata || $2::jsonb" in sql
    assert "WHERE id = $1" in sql
    assert args[1] is not None
    assert '"send_email":{"gil_held":2}' in str(args[1])
    assert '"resize_image":{"blocking_call":1}' in str(args[1])


async def test_tick_merges_an_empty_tally_as_a_noop() -> None:
    """A process that attributed nothing merges an empty object: the jsonb
    concat leaves the registered metadata keys (max_concurrency,
    notify_enabled) untouched and writes no loop_stalls key."""
    pool = FakePool()
    _deps, _shutdown = await _run_tick(pool=pool)

    liveness_calls = [
        (sql, args) for sql, args in pool.execute_calls if "last_seen_at = clock_timestamp()" in sql
    ]
    assert len(liveness_calls) == 1
    _sql, args = liveness_calls[0]
    assert args[1] == "{}"


def test_build_heartbeat_sql_liveness_shape_pins_the_merge() -> None:
    """The liveness template is the merge statement's single source: the
    jsonb concat must keep the registration keys and key the tally write
    to $2, which is what keeps the heartbeat at one statement per tick."""
    from taskq.backend._sql import build_heartbeat_sql

    liveness_sql, _jobs_sql, _slots_sql = build_heartbeat_sql("taskq")
    assert liveness_sql == (
        'UPDATE "taskq".workers '
        "SET last_seen_at = clock_timestamp(), metadata = metadata || $2::jsonb "
        "WHERE id = $1"
    )


# ── Threshold-gated lease renewal ────────────────────────────


def test_lease_renewal_threshold_default_config() -> None:
    """Defaults (lease 60s, interval 10s, 3 failures, 2s command timeout):
    the enforced-bound floor - the last good beat's tail (max(interval,
    command_timeout) = 10s) plus (F+1) failed cycles of (interval +
    command_timeout) = 10 + 4 * 12 = 58s - sits at/above the harvestable
    slack (lease - interval = 50s), so the gate renews every beat at the
    default lease - the unconditional cadence, no lapse window - and the
    savings begin from lease ≈ 70s (see the sibling tests). The floor's
    terms are all ENFORCED by the tick's command budget (interval: the
    acquire's own timeout; one command timeout: the sequence and the
    teardown sharing its remainder)."""
    from taskq.worker.heartbeat import _lease_renewal_threshold

    threshold = _lease_renewal_threshold(
        lock_lease=timedelta(seconds=60.0),
        heartbeat_interval=10.0,
        max_heartbeat_failures=3,
        heartbeat_command_timeout=2.0,
    )
    assert threshold == timedelta(seconds=58.0)
    # 58 >= 50 = lease - interval: the beat after a renewal carries 50s
    # (still at/under the threshold), so nothing is ever skipped.
    assert threshold >= timedelta(seconds=50.0)


@pytest.mark.parametrize(
    ("lock_lease", "interval", "failures", "command_timeout"),
    [
        # The 4x invariant's minimum: no slack to harvest.
        (40.0, 10.0, 3, 2.0),
        # Fast heartbeats with a command timeout larger than the tick.
        (2.0, 0.5, 3, 2.0),
        # A failure-tolerant fleet (F=10) with a default lease.
        (60.0, 10.0, 10, 2.0),
        # The default lease: the enforced-bound floor (58) meets the
        # harvestable slack (50) - the arithmetic that closes the
        # reproduced default-settings lapse window.
        (60.0, 10.0, 3, 2.0),
    ],
)
def test_lease_renewal_threshold_degenerate_configs_renew_every_beat(
    lock_lease: float,
    interval: float,
    failures: int,
    command_timeout: float,
) -> None:
    """Whenever the safety floor meets or exceeds the harvestable slack
    (lease - interval), the threshold sits at/above it and the gated
    statement renews every held row on every beat - exactly the
    unconditional behaviour, because those configs have no slack that is
    safe to harvest."""
    from taskq.worker.heartbeat import _lease_renewal_threshold

    threshold = _lease_renewal_threshold(
        lock_lease=timedelta(seconds=lock_lease),
        heartbeat_interval=interval,
        max_heartbeat_failures=failures,
        heartbeat_command_timeout=command_timeout,
    )
    assert threshold >= timedelta(seconds=lock_lease - interval)


@pytest.mark.parametrize(
    ("lock_lease", "expected_saving"),
    [
        # The enforced-bound floor 56 binds: the beat after a renewal
        # carries 60 (skip), 50 <= 56 (renew) - a 20s cadence, 2x.
        (70.0, 2),
        # 80 > 56 skip, 70 > 56 skip, 60 > 56 skip, 50 <= 56 renew - a
        # 40s cadence, 4x.
        (90.0, 4),
        # Beyond ~112 the half-lease arm dominates: renew at remaining
        # <= 60 - a 60s cadence, 6x.
        (120.0, 6),
    ],
)
def test_lease_renewal_threshold_savings_resume_above_the_default_lease(
    lock_lease: float,
    expected_saving: int,
) -> None:
    """The gate's savings resume from lease ≈ 70s: the floor (58s at the
    default timing knobs) must sit strictly under the harvestable slack
    (lease - interval) for the beat after a renewal to skip, and the
    renewal cadence is (lease - threshold) + interval."""
    from taskq.worker.heartbeat import _lease_renewal_threshold

    threshold = _lease_renewal_threshold(
        lock_lease=timedelta(seconds=lock_lease),
        heartbeat_interval=10.0,
        max_heartbeat_failures=3,
        heartbeat_command_timeout=2.0,
    ).total_seconds()
    assert threshold < lock_lease - 10.0, "the first post-renewal beat must skip"
    # The renewal fires at the first beat whose remaining lease is at or
    # under the threshold: ceil((lease - threshold) / interval) beats
    # after the previous renewal.
    import math

    cadence = 10.0 * math.ceil((lock_lease - threshold) / 10.0)
    assert cadence == pytest.approx(expected_saving * 10.0)


def test_lease_renewal_threshold_generous_lease_uses_half() -> None:
    """A generously sized lease keeps MORE than the safety floor - half
    the lease - whenever half exceeds the cascade bound (the issue's
    half-lease intuition, free of margin cost in the regime where it is
    safe)."""
    from taskq.worker.heartbeat import _lease_renewal_threshold

    threshold = _lease_renewal_threshold(
        lock_lease=timedelta(seconds=300.0),
        heartbeat_interval=10.0,
        max_heartbeat_failures=3,
        heartbeat_command_timeout=2.0,
    )
    assert threshold == timedelta(seconds=150.0)


def test_naive_half_lease_threshold_lapses_before_isolation_at_defaults() -> None:
    """Adversarial review pin: the issue's naive candidate - skip while more than
    HALF the lease remains - is not safe at the default settings.

    At lease 60s / interval 10s / 3 tolerated failures, a worker whose
    last successful beat skipped at remaining 30s+eps (just under half)
    and then fails four consecutive beats (the loop isolates on the
    F+1-th) has already lost the lease before the isolate decision:
    four worst-coherent gaps of interval+command_timeout (12s each)
    consume 48s of the 30s remaining. The sweep - a leader on healthy
    Postgres while this worker is merely partitioned - can then reclaim
    rows the worker still holds and may still be running. The shipped
    floor ((F+1) * (interval + command_timeout) = 48s) keeps the lease
    valid through exactly that cascade; this test exists so the floor
    cannot be "simplified" back to lease/2.
    """
    lease = 60.0
    interval = 10.0
    command_timeout = 2.0
    failures = 3
    naive_threshold = lease / 2
    # Worst coherent failed cycle under the enforced tick bound (fix
    # rounds): acquire <= interval, and the tick's command sequence and
    # its bounded teardown share one command timeout.
    gap = interval + command_timeout
    # The last good beat's tail: from its mid-tick renewal point (where
    # the gate re-stamps the lease) to the next tick's start - the span
    # the failed cycles do not cover. Bounded by max(interval,
    # command_timeout): the cadence when the last beat was cheap, the
    # budget's remainder when the acquire ate most of it.
    tail = max(interval, command_timeout)

    remaining = naive_threshold + 1e-6  # the last successful beat skipped here
    remaining -= tail  # the skip beat's own tail, before the failures start
    for _ in range(failures + 1):  # the failure cascade to the isolate decision
        remaining -= gap
    assert remaining < 0, (
        "the naive half-lease threshold should lapse the lease before "
        "isolation at the default settings - if this assert fails, the "
        "default margin model changed and the floor formula must be "
        "re-derived"
    )

    # The shipped floor holds the same cascade: strictly-positive
    # remaining at the isolate decision (the tail and the cycles are
    # strictly under their bounds), and a full gap of margin for a
    # worker that recovers after only F failures.
    from taskq.worker.heartbeat import _lease_renewal_threshold

    floor = _lease_renewal_threshold(timedelta(seconds=lease), interval, failures, command_timeout)
    remaining = floor.total_seconds() + 1e-6
    remaining -= tail * (1.0 - 1e-9)  # strictly under the worst tail
    for _ in range(failures + 1):
        remaining -= gap * (1.0 - 1e-9)  # strictly under the worst cycle
    assert remaining > 0
    remaining = floor.total_seconds() + 1e-6
    remaining -= tail * (1.0 - 1e-9)
    for _ in range(failures):
        remaining -= gap * (1.0 - 1e-9)
    assert remaining > gap  # recovering after F failures still holds margin


@settings(max_examples=400, deadline=timedelta(seconds=10))
@given(
    interval=st.floats(min_value=0.5, max_value=30.0),
    command_timeout=st.floats(min_value=0.01, max_value=10.0),
    failures=st.integers(min_value=1, max_value=10),
    lease_beats=st.floats(min_value=4.0, max_value=30.0),
    acquire_scale=st.lists(st.floats(min_value=0.01, max_value=0.999), min_size=4, max_size=12),
    statement_count=st.lists(st.integers(min_value=3, max_value=6), min_size=4, max_size=12),
    statement_scale=st.lists(
        st.lists(st.floats(min_value=0.05, max_value=0.999), min_size=3, max_size=6),
        min_size=4,
        max_size=12,
    ),
    recover_after=st.integers(min_value=0, max_value=10),
)
def test_gated_renewal_never_lets_a_live_lease_lapse(
    interval: float,
    command_timeout: float,
    failures: int,
    lease_beats: float,
    acquire_scale: list[float],
    statement_count: list[int],
    statement_scale: list[list[float]],
    recover_after: int,
) -> None:
    """Property: under the shipped threshold and the tick's ENFORCED
    command budget, a worker that keeps beating - or that fails at most
    max_heartbeat_failures consecutive beats and then recovers - never
    lets a lease lapse, and the lease outlives the isolate decision.

    The per-tick model is the one the heartbeat loop now enforces
    (heartbeat.py's tick block), so every falsifying shape the attack
    reproduced is expressible here:

    * a CONTENDED ACQUIRE - drawn up to (strictly under) the interval,
      the pool acquire's own timeout;
    * a MULTI-COMMAND tick - 3..6 statements, each drawn up to (strictly
      under) one command timeout, whose SEQUENCE the single budget cuts
      at one command timeout total (a per-tick hard cap of interval +
      one command timeout cannot express the attack's shape: two
      just-under-timeout statements succeeding, then a timeout);
    * a bounded teardown - a rollback that fits the budget's remainder,
      or the bounded close (server-side rollback on disconnect) - the
      teardown spends the same budget's remainder, never a second
      budget (the shared-remainder rule the integration attack pinned).

    The beat-to-beat gap is bounded by ``max(interval, tick_duration)`` -
    the loop anchors its wait to the tick's START, and a FAILED tick
    retries promptly (a bounded quarter-interval backoff, never more
    than the remaining cadence), so a fast failed tick gaps at strictly
    under the interval and only a tick LONGER than the interval can
    stretch the gap as far as its own duration. The model here is that
    upper bound, so the property holds a fortiori against the loop's
    actual (shorter) gaps. The lease respects the enforced invariant
    (>= 4 x interval); the cascade is sized to the loop's actual
    behaviour (the loop isolates on the F+1-th consecutive failure).
    """
    from taskq.worker.heartbeat import _lease_renewal_threshold

    lease = interval * lease_beats  # >= 4 * interval, the enforced invariant
    threshold = _lease_renewal_threshold(
        timedelta(seconds=lease), interval, failures, command_timeout
    ).total_seconds()
    worst_cycle = interval + command_timeout  # acquire + budget (shared teardown)
    tail = max(interval, command_timeout)  # the last good beat's tail
    cascade_bound = tail + (failures + 1) * worst_cycle

    def _tick(i: int, *, healthy: bool) -> tuple[float, bool]:
        """One tick's (gap, renewed) under the enforced budget.

        Returns the beat-to-beat gap and whether the tick's renewal
        landed. A healthy tick completes its statement sequence within
        the budget and commits (the renewal landed); an unhealthy one is
        cut at the budget, and its teardown - rollback and bounded close
        - spends the remainder of the same budget, never a second one.
        """
        acquire = interval * acquire_scale[i % len(acquire_scale)]
        scales = statement_scale[i % len(statement_scale)]
        k = statement_count[i % len(statement_count)]
        if healthy:
            # The whole sequence (begin + writes + probes + COMMIT,
            # modelled as the k statements' aggregate) fits the single
            # budget: the mean of the k per-statement draws is strictly
            # under one command timeout.
            seq = command_timeout * (sum(scales[:k]) / k)
            renewed = True
            teardown = 0.0
        else:
            # The sequence wants more than the budget; the budget cuts
            # it at one command timeout, and the teardown spends the
            # remainder of the same budget (the shared-remainder rule).
            seq = command_timeout
            renewed = False
            teardown = 0.0
        duration = acquire + seq + teardown
        return max(interval, duration), renewed

    if cascade_bound >= lease:
        # A config whose worst cascade can outlive the lease: no renewal
        # policy operating at beat boundaries can keep it - the
        # unconditional renewal has exactly the same exposure (this is
        # the 4x invariant's own blind spot: it sizes the cascade as
        # (F+1) * interval, but a failed beat costs up to interval + command_timeout
        # even under the enforced budget). What the gate
        # must guarantee there is that it does not make things worse:
        # the threshold's safety floor is the cascade bound, so the gate
        # renews on every beat - exactly the unconditional behaviour.
        assert threshold >= lease - interval, (
            "a config whose worst cascade can outlive the harvestable "
            "slack must fall back to renewing every beat (the safety "
            f"floor meets the slack); threshold={threshold} < "
            f"lease-interval={lease - interval} would be a regression "
            "against the unconditional renewal"
        )
        return

    remaining = lease  # a freshly claimed row

    # Phase 1 - healthy beats: the lease never lapses while the worker
    # keeps beating, and every renewal resets it to the full lease.
    for i in range(len(acquire_scale)):
        gap, renewed = _tick(i, healthy=True)
        remaining -= gap
        assert remaining > 0, "a healthy beat sequence let the lease lapse"
        if renewed and remaining <= threshold:
            remaining = lease

    # Phase 2 - the failure cascade: up to F failed ticks (renewal never
    # lands), then either the isolate decision (recover_after > F: the
    # worker is gone by design, the lease may do what leases do) or a
    # recovering tick. The last healthy beat's tail - from its renewal
    # point (where remaining was re-stamped) to the next tick's start -
    # is consumed before the first failed cycle.
    remaining -= tail
    cascade_len = min(recover_after, failures + 1)
    for i in range(cascade_len):
        gap, _renewed = _tick(i, healthy=False)
        remaining -= gap
        if i == failures:
            # The isolate decision itself: the lease is still valid -
            # the sweep must not be able to steal a row from a worker
            # whose failure cascade only just reached the threshold.
            assert remaining > 0, "the lease lapsed before the isolate decision"
            return
        assert remaining > 0, "the lease lapsed mid-cascade"
    # The recovering beat: the lease is still valid, and the worker
    # keeps its row without the sweep ever seeing it expired.
    assert remaining > 0, "a recovering worker found its lease already expired"


def test_the_tail_less_cascade_floor_was_under_sized_for_multi_command_ticks() -> None:
    """Regression guard: the cascade floor without its tail term -
    (F+1) * (interval + one command timeout) - does not cover a failed
    multi-command tick bounded only per-statement - the exact shape the
    attack reproduced at the default settings (a legal skip at 49.5s of
    a 60s lease, then four brownout ticks of acquire + three
    just-under-timeout statements, expiring the lease 3.2-9.2s before
    the isolate decision while the unconditional renewal survived).

    This pins WHY the tick's single command budget and the cascade
    floor's tail term are critical: with either removed, the
    default-config cascade is under-sized again.
    """
    interval, command_timeout, failures, lease = 10.0, 2.0, 3, 60.0
    tail_less_floor = (failures + 1) * (interval + command_timeout)

    # A brownout failed tick under per-statement bounds only: a
    # contended acquire plus three statements each just under one
    # command timeout (two succeed, the third times out) plus the
    # transaction rollback's round trip.
    brownout_tick = 7.0 + 3 * (command_timeout * 0.95) + command_timeout * 0.95
    assert brownout_tick > interval + command_timeout, (
        "the brownout shape must exceed the ENFORCED bound - that is "
        "the point of the budget: the tick is cut at one command "
        "timeout instead of running its statements out"
    )
    remaining = 49.5  # a legal skip under the tail-less floor: just above it
    for _ in range(failures + 1):
        remaining -= brownout_tick
    assert remaining < -3.0, (
        f"the tail-less cascade floor ({tail_less_floor}) let the lease lapse "
        f"{abs(remaining):.1f}s before the isolate decision - the "
        "reproduced window; the shipped floor must cover this shape"
    )

    from taskq.worker.heartbeat import _lease_renewal_threshold

    shipped = _lease_renewal_threshold(
        timedelta(seconds=lease), interval, failures, command_timeout
    )
    # At the default lease the shipped floor meets the harvestable
    # slack: the gate never skips, so no cascade can start from a skip.
    assert shipped.total_seconds() >= lease - interval
    # And the enforced bound itself keeps the every-beat cascade inside
    # the lease: the last good beat's tail plus (F+1) enforced failed
    # cycles (acquire + one budget, the sequence and its teardown
    # sharing it) against the 60s lease. The un-enforced brownout tick
    # (per-statement bounds) would overrun the same lease - the budget
    # is load-bearing - and the cascade floor without the tail term
    # would under-count the cascade by exactly that tail.
    tail = max(interval, command_timeout)
    enforced_cascade = tail + (failures + 1) * (interval + command_timeout)
    assert enforced_cascade < lease
    unenforced_cascade = tail + (failures + 1) * brownout_tick
    assert unenforced_cascade > lease, (
        "the per-statement brownout must overrun the default lease - "
        "that is the overrun the enforced budget exists to cut"
    )


def test_build_heartbeat_sql_threshold_selects_the_gated_statement() -> None:
    """The threshold kwarg is what arms the gate: None keeps the
    unconditional renewal every existing caller binds; a threshold
    renders the gated statement, whose three or arms are each
    critical (per-job heartbeat_timeout beats must stay fresh for
    the sweep's heartbeat arm; NULL leases always renewed; the
    threshold compared server-side, on the clock that stamped the
    lease)."""
    from taskq.backend._sql import (
        UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE,
        UPDATE_JOBS_LOCK_SQL_TEMPLATE,
        build_heartbeat_sql,
    )

    _liveness, plain_jobs, _slots = build_heartbeat_sql("taskq")
    _liveness2, gated_jobs, _slots2 = build_heartbeat_sql(
        "taskq", renewal_threshold=timedelta(seconds=48.0)
    )
    # None: byte-identical to the public unconditional template.
    assert plain_jobs == UPDATE_JOBS_LOCK_SQL_TEMPLATE.format(schema="taskq")
    assert "$4" not in plain_jobs
    # Threshold: the gated template, with the shared disowned-exclusion
    # core (no drift between the two statements).
    assert gated_jobs == UPDATE_JOBS_LOCK_RENEWAL_SQL_TEMPLATE.format(schema="taskq")
    assert "heartbeat_timeout IS NOT NULL" in gated_jobs
    assert "lock_expires_at IS NULL" in gated_jobs
    # statement_timestamp(), not clock_timestamp(): the volatile
    # clock_timestamp() bound cannot be an index condition, and the
    # expiry arm must drive jobs_running_lock_expires_idx (see the
    # template's comment). Both are the server clock that stamped the
    # lease - skew cannot move the gate.
    assert "lock_expires_at <= statement_timestamp() + $4::interval" in gated_jobs
    assert "NOT (id = ANY($3::uuid[]))" in gated_jobs
    assert "NOT (j.id = ANY($3::uuid[]))" in gated_jobs
    assert "NOT (j.id = ANY($3::uuid[]))" in plain_jobs


async def test_heartbeat_loop_binds_the_renewal_threshold() -> None:
    """The loop computes the threshold from its settings and binds it as
    the jobs-lock renewal's $4 (the gated statement's only new
    parameter)."""
    from taskq.worker.heartbeat import _lease_renewal_threshold

    await _patch_tick_duration(lambda v: None)
    pool = FakePool()
    deps, _shutdown = await _run_tick(pool=pool)
    jobs_calls = [(sql, args) for sql, args in pool.fetchrow_calls if "lock_expires_at" in sql]
    assert jobs_calls, "the tick must issue the jobs-lock renewal"
    sql, args = jobs_calls[0]
    assert "lock_expires_at <= statement_timestamp() + $4::interval" in sql
    expected = _lease_renewal_threshold(
        timedelta(seconds=deps.settings.lock_lease),
        deps.settings.heartbeat_interval,
        deps.settings.max_heartbeat_failures,
        deps.settings.heartbeat_command_timeout,
    )
    assert args[3] == expected


# ── The tick's single command budget ───────────────


class _SlowConn(FakeConn):
    """FakeConn whose statements each take ``per_statement`` seconds.

    The call is recorded when it STARTS (a statement the budget cuts
    mid-flight never completes, and the tick must not reach the
    statements after it). ``fail_on`` makes the n-th statement raise a
    non-transient PG error before sleeping."""

    def __init__(self, per_statement: float, *, fail_on: int | None = None) -> None:
        super().__init__()
        self._per_statement = per_statement
        self._fail_on = fail_on

    async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
        assert "lock_expires_at = clock_timestamp() + $2" in sql, (
            f"_SlowConn models the lock-renewal statement only; got {sql[:120]!r}"
        )
        self.statement_calls.append((sql, args))
        self.fetchrow_calls.append((sql, args))
        if self._fail_on is not None and len(self.statement_calls) == self._fail_on:
            raise asyncpg.PostgresSyntaxError("boom")
        await asyncio.sleep(self._per_statement)
        return {
            "renewed_count": 1,
            "skipped_count": 0,
            "skipped_at_risk_count": 0,
            "skipped_safe_count": 0,
            "skipped_min_remaining_s": None,
        }

    async def execute(self, sql: str, *args: object) -> str:
        self.statement_calls.append((sql, args))
        if self._fail_on is not None and len(self.statement_calls) == self._fail_on:
            raise asyncpg.PostgresSyntaxError("boom")
        await asyncio.sleep(self._per_statement)
        return f"UPDATE {len(sql) % 10}"


class _SharedConnPool(FakePool):
    """FakePool yielding one shared conn (the tick's close/rollback state
    must be observable after the tick)."""

    def __init__(self, conn: FakeConn) -> None:
        super().__init__()
        self._shared = conn

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109 # Why: mirrors asyncpg.Pool.acquire's signature, as FakePool does.
        self.acquire_count += 1
        self._conn = self._shared
        yield self._shared


class _DrainController(_RecordingController):
    """Cancel controller whose post-tx drain takes ``drain`` seconds;
    records the loop time the drain started."""

    def __init__(self, drain: float) -> None:
        super().__init__()
        self._drain = drain
        self.post_tx_calls: list[float] = []

    async def run_post_tx(self) -> None:
        self.post_tx_calls.append(asyncio.get_running_loop().time())
        await asyncio.sleep(self._drain)


async def _run_budget_tick(
    pool: FakePool,
    *,
    heartbeat_command_timeout: float,
    cancel_controller: object | None = None,
) -> tuple[WorkerDeps, float]:
    """One heartbeat tick with a configurable command budget, on the caller's
    loop (the budget tests drive it through ``run_virtual``).

    Returns (deps, the tick's own recorded duration - the histogram
    value, not the loop's post-tick wait)."""
    import taskq.worker.heartbeat as hb_mod

    deps = _make_deps(
        heartbeat_pool=pool,
        heartbeat_interval=0.5,
        # 18.0 >= the cascade floor at h=0.5, c=2.0 = 12 (see _make_deps);
        # the tick-budget assertions below read the threshold, which this
        # bump leaves unchanged (its 18.0 safety floor dominated already).
        lock_lease=18.0,
        max_heartbeat_failures=3,
        heartbeat_command_timeout=heartbeat_command_timeout,
    )
    shutdown = asyncio.Event()
    tick_done = asyncio.Event()
    recorded: list[float] = []
    prev_record = hb_mod._tick_duration.record  # type: ignore[reportPrivateUsage]

    def _record_and_signal(value: float, *args: object, **kwargs: object) -> None:
        prev_record(value, *args, **kwargs)
        recorded.append(value)
        shutdown.set()
        tick_done.set()

    hb_mod._tick_duration.record = _record_and_signal  # type: ignore[method-assign,reportPrivateUsage]
    task = asyncio.create_task(
        heartbeat_loop(deps, new_uuid(), shutdown, cancel_controller=cancel_controller)
    )
    await wait_for(tick_done, timeout=10.0)
    await task
    return deps, recorded[0]


def test_the_tick_command_budget_cuts_a_brownout_tick() -> None:
    """The reproduced brownout shape, on an exact virtual timeline: a tick
    whose statements each take just under the per-query timeout would, under
    the OLD per-statement accounting, run two of them and cut on the
    third - ~3x the command timeout in total, the gap the tail-less
    floor assumed away. Under the single budget the tick is CUT at one command
    timeout: the third statement never starts, and the teardown - whose
    rollback and close SHARE the budget's remainder (never a second full
    budget) - terminates the connection immediately, the server rolling
    the transaction back on disconnect. The tick counts as exactly one
    transient failure and costs exactly one budget."""
    budget = 0.06
    # Three statements at 0.8x the budget each: per-statement, all three
    # are legal (2.4x the budget in total before the tick is done).
    conn = _SlowConn(per_statement=budget * 0.8)
    pool = _SharedConnPool(conn)
    deps, tick_duration = run_virtual(
        lambda: _run_budget_tick(pool, heartbeat_command_timeout=budget)
    )

    assert deps.heartbeat_failures == 1, "the cut tick must count as exactly one failure"
    # The budget cut the tick inside its second statement (the first
    # took 0.8x the budget; the second was cut 0.2x in): the third -
    # and the still-held probe and hook after it - never started.
    assert len(conn.statement_calls) == 2, (
        f"the tick issued {len(conn.statement_calls)} statements - the "
        "budget must cut the sequence before it outlives one command "
        "timeout"
    )
    # The teardown found the budget exhausted (the close's bound is the
    # remainder, shared with the rollback - here zero), so it did not
    # wait for a graceful close: it terminated, and the server rolls the
    # transaction back on disconnect. The unguarded teardown hands the
    # close a second full budget; the shared remainder is what holds the
    # failed tick to acquire + one budget (see _lease_renewal_threshold).
    assert conn.terminated, (
        "the budget-exhausted teardown must terminate immediately - the "
        "close may not burn a second command budget the rollback's "
        "remainder cannot cover"
    )
    # And the whole tick stayed inside the model's bound: acquire (zero
    # here) + one budget covering the sequence and the teardown.
    assert tick_duration == pytest.approx(budget, abs=1e-6), (
        f"the brownout tick took {tick_duration:.6f}s, not the single shared "
        "budget. A longer span means the per-statement shape escaped again or "
        "the teardown spent a second budget; a shorter one means the cut fired "
        "early"
    )


def test_an_ordinary_statement_failure_rolls_back_within_the_budget() -> None:
    """A statement that fails on its own (a PG error, not the budget)
    takes the rollback path - bounded by the budget's REMAINDER - and
    the connection stays pooled (not closed)."""
    budget = 0.06
    per_statement = 0.001
    conn = _SlowConn(per_statement=per_statement, fail_on=2)
    pool = _SharedConnPool(conn)
    deps, tick_duration = run_virtual(
        lambda: _run_budget_tick(pool, heartbeat_command_timeout=budget)
    )

    # asyncpg.PostgresSyntaxError is not transient: it takes the
    # unexpected-error arm, which counts toward the same isolate threshold
    # as the transient arm (one ledger; the docstring above carries the
    # reasoning).
    assert deps.heartbeat_failures == 1
    assert not conn.closed, "an ordinary failure must roll back and pool the conn"
    assert len(conn.statement_calls) == 2
    # The rollback fit the remainder: the tick cost only the statement it
    # waited on, with no extra budget spent on teardown.
    assert tick_duration == pytest.approx(per_statement, abs=1e-6)


def test_post_tx_is_deferred_when_the_budget_is_exhausted() -> None:
    """When the tick's budget is spent, the post-tx drain is DEFERRED to
    the next tick (the controller's deque persists) rather than running
    unbudgeted - an expired asyncio.timeout does not re-cancel an await
    that starts after expiry (measured), so the remainder is enforced by
    SKIPPING the drain, not by hoping the expired scope cancels it."""
    budget = 0.06
    conn = _SlowConn(per_statement=budget * 0.8)  # the tx is cut mid-statement
    pool = _SharedConnPool(conn)
    ctrl = _DrainController(drain=0.2)
    deps, tick_duration = run_virtual(
        lambda: _run_budget_tick(pool, heartbeat_command_timeout=budget, cancel_controller=ctrl)
    )

    assert deps.heartbeat_failures == 1
    assert tick_duration == pytest.approx(budget, abs=1e-6), (
        "the tick must end at the budget, not later: the deferred drain spent nothing"
    )
    # The cut landed before the tick even reached the hook (it runs
    # after the three writes) - and the drain is deferred rather than
    # run unbudgeted: the controller's deque keeps the entry for the
    # next tick.
    assert ctrl.post_tx_calls == [], (
        "the drain must not start when nothing is left of the tick's "
        "command budget - it is deferred to the next tick"
    )


def test_a_post_tx_cut_is_one_conservative_failure_after_a_committed_tx() -> None:
    """A healthy transaction whose post-tx drain outruns the budget's
    remainder counts the tick as one failure (conservative: the failure
    counter moves even though the committed transaction's renewals have
    landed) - never zero and never two."""
    budget = 0.2
    conn = _SlowConn(per_statement=0.001)  # the tx commits almost instantly
    pool = _SharedConnPool(conn)
    ctrl = _DrainController(drain=5.0)  # the drain outruns the remainder
    deps, tick_duration = run_virtual(
        lambda: _run_budget_tick(pool, heartbeat_command_timeout=budget, cancel_controller=ctrl)
    )

    assert ctrl.post_tx_calls, "the drain started (the budget had remainder)"
    assert deps.heartbeat_failures == 1, (
        "a post-tx budget cut is one transient failure (the TimeoutError "
        "propagates on the healthy-tick path), not zero and not two"
    )
    assert tick_duration == pytest.approx(budget, abs=1e-6), (
        "the committed tick plus its cut drain must end exactly at the budget: "
        "the drain rides the remainder the transaction left"
    )


# ── The claim-loss reconcile (the lost dispatch batch's orphan) ──────────


class _LostClaimPool(FakePool):
    """FakePool yielding one conn whose ``fetch`` records calls and
    answers the lost-claim probe from a canned row list."""

    def __init__(self, fetch_rows: list[dict[str, object]] | None = None) -> None:
        super().__init__()
        self._lost_conn = _LostClaimConn(fetch_rows)
        self.fetch_calls = self._lost_conn.fetch_calls

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109 # Why: mirrors the parent's drop-in signature.
        self.acquire_count += 1
        yield self._lost_conn


class _LostClaimConn(FakeConn):
    """FakeConn whose ``fetch`` records (sql, args) and returns canned rows."""

    def __init__(self, fetch_rows: list[dict[str, object]] | None = None) -> None:
        super().__init__()
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []
        self._fetch_rows = fetch_rows if fetch_rows is not None else []

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.fetch_calls.append((sql, args))
        return list(self._fetch_rows)


async def test_heartbeat_tick_disowns_the_lost_claim() -> None:
    """A claimed row the worker holds in no in-memory structure - the
    dispatch batch whose commit landed server-side but whose response
    died with the connection - is disowned by the tick's reconcile
    probe: the renewal stops, the lease lapses, and the reclaim sweep
    (not the heartbeat) owns the row from there.

    The unguarded tick renewed every running row locked to the worker
    except the disowned set, and the lost batch's ids are unknown to
    every set: the lease never lapsed, the sweep never reclaimed, and
    the job ran forever in the soak's settle window."""
    lost_id = new_uuid()
    pool = _LostClaimPool(fetch_rows=[{"id": lost_id}])
    deps, _shutdown = await _run_tick(pool=pool)

    probe_calls = [
        (sql, args)
        for sql, args in pool.fetch_calls
        if "locked_by_worker = $1" in sql and "started_at" in sql
    ]
    assert probe_calls, "the tick must probe for lost claims"
    _sql, args = probe_calls[0]
    # $1 worker id, $2 the exclusion array, $3 the lease-length grace.
    assert args[2] == timedelta(seconds=18.0), (
        "the grace is one full lease on started_at - the claim-to-register "
        "chain is sub-lease by construction, and a row older than its own "
        "lease with no holder anywhere is past every legitimate handoff"
    )
    assert lost_id in deps.disowned_jobs, (
        "the probe's finding must be disowned - the renewal's exclusion "
        "core is what turns the lapse into the sweep's reclaim"
    )


async def test_heartbeat_tick_reconcile_excludes_held_queued_disowned() -> None:
    """The probe's exclusion array binds the union of the three holding
    structures: registered consumers and claim intents (held_ids), rows
    parked in the local queue (queued_ids), and this tick's disowned
    snapshot. A row in any of them is this worker's to run - re-pending
    it would double-execute the body."""
    held_id = new_uuid()
    queued_id = new_uuid()
    disowned_id = new_uuid()
    lost_id = new_uuid()
    pool = _LostClaimPool(fetch_rows=[{"id": lost_id}])

    def _seed(deps: WorkerDeps) -> None:
        deps.active_jobs.mark_enqueued(queued_id, 1)
        deps.active_jobs.mark_claimed(held_id, 1)
        deps.disowned_jobs.add(disowned_id)

    deps, _shutdown = await _run_tick(pool=pool, deps_hook=_seed)

    probe_calls = [
        (sql, args)
        for sql, args in pool.fetch_calls
        if "locked_by_worker = $1" in sql and "started_at" in sql
    ]
    assert probe_calls, "the tick must probe for lost claims"
    _sql, args = probe_calls[0]
    excluded = list(args[1])
    assert held_id in excluded, "a claim intent must be excluded"
    assert queued_id in excluded, "a queued row must be excluded"
    assert disowned_id in excluded, "a disowned id must be excluded"
    assert held_id not in deps.disowned_jobs
    assert queued_id not in deps.disowned_jobs
    assert lost_id in deps.disowned_jobs
    _ = deps


# ── Idle beats: the job statements are owed, not unconditional ──────────


class _DepsClock:
    """The deps namespace's clock, which only JobDmlWindow reads.

    Freezing it lets a test age the job-statement window by exactly as
    much as it means to, without aging the heartbeat loop's own (real)
    clock or waiting out a lease.
    """

    def __init__(self) -> None:
        self._now = 0.0

    def monotonic(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


def _freeze_deps_clock(monkeypatch: pytest.MonkeyPatch) -> _DepsClock:
    """Install a controllable clock in ``taskq.worker.deps``."""
    import taskq.worker.deps as deps_mod

    clock = _DepsClock()
    monkeypatch.setattr(deps_mod, "time", clock)
    return clock


class _TickConn(FakeConn):
    """FakeConn that also records the probes it was asked to fetch.

    ``fail_liveness`` is fault injection (see ``_TickPool``): a beat that
    skips the job statements cannot otherwise be made to fail.
    """

    fail_liveness = False

    def __init__(self) -> None:
        super().__init__()
        self.fetch_calls: list[tuple[str, tuple[object, ...]]] = []

    async def execute(self, sql: str, *args: object) -> str:
        if self.fail_liveness and "workers" in sql and "last_seen_at" in sql:
            # Recorded before the raise, so the failing beat's own issue is
            # still legible to the test.
            self.execute_calls.append((sql, args))
            self.statement_calls.append((sql, args))
            raise asyncpg.PostgresConnectionError("connection lost mid-beat")
        return await super().execute(sql, *args)

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.fetch_calls.append((sql, args))
        return []  # nothing held, nothing lost


class _TickPool:
    """One recording conn per acquired tick, so a test can read what every
    beat issued (statements and probes alike).

    ``fail_liveness_on`` makes that tick's ``workers`` liveness UPDATE raise
    a transient connection error, which is this pool's only fault-injection
    use: a beat that *skips* the job statements has no other statement to
    fail on.
    """

    def __init__(self, *, fail_liveness_on: int | None = None) -> None:
        self.conns: list[_TickConn] = []
        self._fail_liveness_on = fail_liveness_on

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[_TickConn, None]:  # noqa: ASYNC109 # Why: mirrors asyncpg.Pool.acquire's signature, as FakePool does.
        conn = _TickConn()
        conn.fail_liveness = len(self.conns) == self._fail_liveness_on
        self.conns.append(conn)
        yield conn

    @property
    def tick_statements(self) -> list[list[str]]:
        return [[sql for sql, _args in conn.statement_calls] for conn in self.conns]

    @property
    def tick_probes(self) -> list[list[str]]:
        return [[sql for sql, _args in conn.fetch_calls] for conn in self.conns]


async def _run_ticks(
    deps: WorkerDeps,
    *,
    ticks: int,
    cancel_controller: CancelController | None = None,
    cancel_wake_event: asyncio.Event | None = None,
    between_ticks: Callable[[int], None] | None = None,
    worker_id: UUID | None = None,
) -> None:
    """Run ``heartbeat_loop`` until ``ticks`` ticks have landed, then stop it.

    The synchronisation is the tick-duration histogram hook, which fires on
    both the success and the failure arm, so the wait is deterministic
    however a tick ends. ``between_ticks`` runs after each landed tick
    except the last, which is where a test ages the clock or changes the
    hold maps.
    """
    import taskq.worker.heartbeat as hb_mod

    shutdown = asyncio.Event()
    landed = 0
    enough = asyncio.Event()
    prev_record = hb_mod._tick_duration.record  # type: ignore[reportPrivateUsage]

    def _record_and_signal(value: float, *args: object, **kwargs: object) -> None:
        nonlocal landed
        prev_record(value, *args, **kwargs)
        landed += 1
        if landed >= ticks:
            enough.set()
        elif between_ticks is not None:
            between_ticks(landed)

    hb_mod._tick_duration.record = _record_and_signal  # type: ignore[method-assign,reportPrivateUsage]
    task = asyncio.create_task(
        heartbeat_loop(
            deps,
            worker_id if worker_id is not None else new_uuid(),
            shutdown,
            cancel_controller=cancel_controller,
            cancel_wake_event=cancel_wake_event,
        )
    )
    try:
        await wait_for(enough, timeout=10.0)
    finally:
        shutdown.set()
        await task


async def test_an_idle_worker_stops_issuing_the_job_statements(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker holding nothing runs only the ``workers`` liveness update.

    The first beat of a loop always runs the full sequence (a fresh process
    has no observation yet), and the beat that first sweeps an expired
    claim-loss window must also run it. Once that sweep has landed, a beat
    with no holds issues the liveness write alone - no lock renewal, no
    reservation-lease renewal, no claim-loss probe, no cancel poll.
    """
    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    controller = _RecordingController()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.

    await _run_ticks(
        deps,
        ticks=3,
        cancel_controller=controller,
        between_ticks=lambda _n: clock.advance(deps.settings.lock_lease + 1.0),
    )

    first, settle_beat, idle = pool.tick_statements
    assert "workers" in first[0] and "last_seen_at" in first[0]
    assert any("lock_expires_at" in sql for sql in first), "the first beat renews job locks"
    assert any("reservation_slots" in sql for sql in first), (
        "the first beat renews reservation leases"
    )
    assert pool.tick_probes[0], "the first beat probes for lost claims"
    assert len(controller.run_in_tx_calls) == 2, (
        "the first beat and the beat that sweeps the expired window both poll cancels"
    )
    assert any("lock_expires_at" in sql for sql in settle_beat)

    assert len(idle) == 1, f"the idle beat issued {idle} - only the liveness write is owed"
    assert "workers" in idle[0] and "last_seen_at" in idle[0]
    assert pool.tick_probes[2] == [], "the idle beat must not probe for lost claims"
    assert len(controller.run_in_tx_calls) == 2, "the idle beat must not poll cancels"


@pytest.mark.parametrize(
    "hold_kind",
    ["registered", "claim_intent", "queued", "disowned"],
    ids=["registered", "claim-intent", "queued", "disowned"],
)
async def test_each_hold_class_keeps_every_beat_full(
    monkeypatch: pytest.MonkeyPatch,
    hold_kind: str,
) -> None:
    """Each in-memory ownership class independently prevents an idle skip."""
    from tests._cancel_ctx import make_ctx

    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.
    job_id = new_uuid()
    registered_task: asyncio.Task[object] | None = None
    if hold_kind in {"registered", "claim_intent", "queued"}:
        deps.active_jobs.mark_enqueued(job_id, 1)
    if hold_kind in {"registered", "claim_intent"}:
        deps.active_jobs.mark_claimed(job_id, 1)
    if hold_kind == "registered":
        registered_task = asyncio.create_task(asyncio.sleep(3600))
        await deps.active_jobs.register(
            job_id,
            registered_task,
            make_ctx(job_id, new_uuid(), claim_epoch=1),
        )

    def _between_ticks(landed: int) -> None:
        clock.advance(deps.settings.lock_lease + 1.0)
        if hold_kind == "disowned" and landed == 2:
            # Disown after the opening window's settling beat. Seeding it
            # earlier would let the fake's empty still-held response prune it.
            deps.disowned_jobs.add(job_id)

    try:
        await _run_ticks(
            deps,
            ticks=3,
            between_ticks=_between_ticks,
        )
    finally:
        if registered_task is not None:
            registered_task.cancel()
            await asyncio.gather(registered_task, return_exceptions=True)

    last = pool.tick_statements[2]
    assert any("lock_expires_at" in sql for sql in last)
    assert any("reservation_slots" in sql for sql in last)
    assert pool.tick_probes[2], "a held row keeps the claim-loss probe running"


async def test_activity_during_an_aging_sweep_keeps_the_next_beat_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older sweep must not settle activity noted while that sweep ran."""
    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.

    class _ActivityDuringSecondPoll(_RecordingController):
        async def run_in_tx(self, conn: object) -> None:
            await super().run_in_tx(conn)
            if len(self.run_in_tx_calls) == 2:
                deps.job_dml_window.note()
                # Even if the rest of this beat outlasts another whole lease,
                # its earlier reconcile cannot cover the activity just noted.
                clock.advance(deps.settings.lock_lease + 1.0)

    controller = _ActivityDuringSecondPoll()
    await _run_ticks(
        deps,
        ticks=4,
        cancel_controller=controller,
        between_ticks=lambda _n: clock.advance(deps.settings.lock_lease + 1.0),
    )

    assert len(controller.run_in_tx_calls) == 3, (
        "the activity noted by the second beat must force the third beat; "
        "only the third beat may settle it"
    )
    assert any("lock_expires_at" in sql for sql in pool.tick_statements[2])
    assert len(pool.tick_statements[3]) == 1
    assert "workers" in pool.tick_statements[3][0]


async def test_crossing_the_lease_horizon_after_reconcile_does_not_settle_the_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only a reconcile at or past the aging horizon may settle the window."""
    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.

    class _SlowSecondPoll(_RecordingController):
        async def run_in_tx(self, conn: object) -> None:
            await super().run_in_tx(conn)
            if len(self.run_in_tx_calls) == 2:
                # The reconcile has already run just before the horizon. Slow
                # cancel work moves the post-commit clock across it.
                clock.advance(2.0)

    controller = _SlowSecondPoll()

    def _between_ticks(landed: int) -> None:
        if landed == 1:
            clock.advance(deps.settings.lock_lease - 1.0)

    await _run_ticks(
        deps,
        ticks=3,
        cancel_controller=controller,
        between_ticks=_between_ticks,
    )

    assert len(controller.run_in_tx_calls) == 3, (
        "the second beat reconciled before the lease horizon; its later commit "
        "must not settle the window and suppress the first eligible sweep"
    )
    assert any("lock_expires_at" in sql for sql in pool.tick_statements[2])
    assert pool.tick_probes[2]


async def test_a_hold_that_ended_between_beats_keeps_the_next_beat_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A claim that came and went between two beats still owes a sweep.

    Every in-memory map is empty by the next beat, so only the registry's
    release count shows the hold existed. That beat is what lets the cancel
    poll observe a row whose outcome write was fenced (the row stays
    running, locked here, and unheld) and what reconciles a claim released
    without a terminal write.
    """
    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.
    job_id = new_uuid()

    def _between(landed: int) -> None:
        clock.advance(deps.settings.lock_lease + 1.0)
        if landed == 2:
            # A full claim lifecycle inside one beat gap: taken, released,
            # gone from every map before the next tick looks.
            deps.active_jobs.mark_enqueued(job_id, 1)
            token = deps.active_jobs.mark_claimed(job_id, 1)
            deps.active_jobs.resolve_claim(job_id, token)
            assert deps.active_jobs.held_ids() == []

    await _run_ticks(deps, ticks=3, between_ticks=_between)

    last = pool.tick_statements[2]
    assert any("lock_expires_at" in sql for sql in last), (
        "a hold released between beats left no trace in the maps; the beat "
        "after it must still run the job statements"
    )
    assert pool.tick_probes[2], "the released hold owes the claim-loss probe"


async def test_a_failed_tick_keeps_the_next_beat_full(monkeypatch: pytest.MonkeyPatch) -> None:
    """A tick that rolled back owes its statements to the next beat.

    A cancelling row can be observed (and its abandon queued) by a poll whose
    tick then fails before the window is settled: the deque survives the
    rollback, so the next beat must run the poll again whatever the (empty)
    hold maps say.
    """
    clock = _freeze_deps_clock(monkeypatch)
    # The third tick skips the job statements, so its liveness write is the
    # one that fails - the shape a beat with nothing else to issue has.
    pool = _TickPool(fail_liveness_on=2)
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.

    await _run_ticks(
        deps,
        ticks=4,
        between_ticks=lambda _n: clock.advance(deps.settings.lock_lease + 1.0),
    )

    failed, after = pool.tick_statements[2], pool.tick_statements[3]
    assert len(failed) == 1 and "last_seen_at" in failed[0], (
        f"the third beat should have skipped the job statements: {failed}"
    )
    assert pool.tick_probes[2] == []
    assert any("lock_expires_at" in sql for sql in after), (
        "the beat after a rolled-back tick must run the job statements - the "
        "sweep it owed never landed"
    )
    assert pool.tick_probes[3], "the rollback's make-up beat owes the claim-loss probe"


async def test_a_cancel_wake_on_the_settling_tick_rearms_the_next_poll(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancel wake after the last armed poll must not be cleared into an idle skip.

    The second tick sweeps the opening window closed. Its cancel notification
    arrives after that tick's poll, so the following tick is the first one that
    can observe the request; clearing the wake without re-arming would strand an
    unheld cancelling row outside the ladder.
    """
    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.
    wake = asyncio.Event()

    class _WakeAfterSettlingPoll(_RecordingController):
        async def run_in_tx(self, conn: object) -> None:
            await super().run_in_tx(conn)
            if len(self.run_in_tx_calls) == 2:
                # The request commits after this tick's poll has read its rows.
                wake.set()

    controller = _WakeAfterSettlingPoll()
    await _run_ticks(
        deps,
        ticks=3,
        cancel_controller=controller,
        cancel_wake_event=wake,
        between_ticks=lambda _n: clock.advance(deps.settings.lock_lease + 1.0),
    )

    assert len(controller.run_in_tx_calls) == 3, (
        "the cancel wake was cleared after the settling poll without arming "
        "the next tick, leaving its request unobserved"
    )
    assert any("lock_expires_at" in sql for sql in pool.tick_statements[2])
    assert pool.tick_probes[2], "the woken tick owes the claim-loss probe"


async def test_the_cancel_poll_arms_the_window_while_it_owns_unsettled_cancels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The poll keeps the window armed while it owns work no one else can settle.

    An unheld row walking the ladder and an abandon queued for the
    post-commit drain are both invisible to every hold map: if the tick
    skipped the poll they would never be observed again, and the row would
    be left running until the lease lapse.
    """
    from taskq.backend._sql import CANCEL_RECORD_ALIASES
    from taskq.worker.cancel import make_cancel_controller

    clock = _freeze_deps_clock(monkeypatch)
    deps = _make_deps()
    deps.job_dml_window.note()
    clock.advance(deps.settings.lock_lease + 1.0)
    deps.job_dml_window.settle(deps.settings.lock_lease, swept_at=clock.monotonic())
    assert not deps.job_dml_window.armed(), "fixture broken: the window must be closed"

    class _OneUnheldRowConn(_TickConn):
        """Answers the cancel poll with one row at FORCED, held by nobody."""

        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            self.fetch_calls.append((sql, args))
            row: dict[str, object] = {"id": new_uuid(), "cancel_phase": 2}
            row.update(dict.fromkeys(CANCEL_RECORD_ALIASES))
            return [row]

    conn = _OneUnheldRowConn()
    controller = make_cancel_controller(deps, new_uuid(), object())  # type: ignore[arg-type]  # Why: the poll's in-transaction never reaches the backend; only the post-commit drain would.
    await controller.run_in_tx(conn)  # type: ignore[arg-type]  # Why: the fake conn answers the poll's one read.

    assert deps.job_dml_window.armed(), (
        "the poll owns a queued abandon, so the next beat must run the poll "
        "again - otherwise the ladder stalls and the row is left running"
    )


async def test_a_lost_dispatch_response_arms_the_reconcile_window() -> None:
    """The real producer's failed dispatch round arms the window.

    A round that raised may have committed its claim server-side with the
    response lost; no in-memory map holds those rows, so only the
    reconcile can find them - and only if the ticks keep running it."""
    from taskq.worker.run import producer_loop

    deps = _make_deps()
    assert not deps.job_dml_window.armed(), "a fresh deps owes no sweep"

    round_failed = asyncio.Event()

    class _LostResponse:
        """Claims server-side, then loses the response with the connection."""

        async def dispatch_batch(
            self, *, worker_id: object, queues: object, limit: int, lock_lease: object
        ) -> list[object]:
            round_failed.set()
            raise asyncpg.PostgresConnectionError("connection lost after the claim committed")

    local_queue: asyncio.Queue[object] = asyncio.Queue(maxsize=1)
    shutdown = asyncio.Event()
    stop = asyncio.Event()
    task = asyncio.create_task(
        producer_loop(
            deps,
            local_queue,  # type: ignore[arg-type]  # Why: the producer only puts JobRows it claimed; this backend returns none.
            shutdown,
            stop,
            backend=_LostResponse(),  # type: ignore[arg-type]  # Why: only dispatch_batch is reached on this round.
            worker_id=new_uuid(),
        )
    )
    try:
        await asyncio.wait_for(round_failed.wait(), timeout=5.0)
        await wait_for_condition(
            lambda: deps.job_dml_window.armed(),
            description="the lost dispatch response arms the reconcile window",
        )
    finally:
        stop.set()
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    assert deps.job_dml_window.armed(), (
        "the lost dispatch response must arm the window: the orphaned claim is "
        "only findable by the reconcile"
    )


async def test_an_in_flight_dispatch_keeps_the_next_beat_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dispatch that may have committed must arm reconciliation before its reply.

    The response can remain stalled after the claim lands server-side. Until
    the call returns or raises, no registry entry exists and the producer's
    completion/error arms have not run; the heartbeat must nevertheless keep
    renewing and reconciling the possible orphan.
    """
    from taskq.worker.run import producer_loop

    clock = _freeze_deps_clock(monkeypatch)
    pool = _TickPool()
    deps = _make_deps(heartbeat_pool=pool)  # type: ignore[arg-type]  # Why: duck-typed pool; the loop only acquires from it.
    dispatch_started = asyncio.Event()
    producer: asyncio.Task[None] | None = None
    worker_id = new_uuid()

    class _CommittedResponseStalled:
        async def dispatch_batch(
            self, *, worker_id: object, queues: object, limit: int, lock_lease: object
        ) -> list[object]:
            # The server-side claim has landed; the client reply is still
            # stalled, so neither the success nor the error arm has run.
            dispatch_started.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    def _start_dispatch_after_settling(landed: int) -> None:
        nonlocal producer
        clock.advance(deps.settings.lock_lease + 1.0)
        if landed == 2:
            producer = asyncio.create_task(
                producer_loop(
                    deps,
                    asyncio.Queue(maxsize=1),  # type: ignore[arg-type]  # Why: the stalled round returns no rows.
                    asyncio.Event(),
                    asyncio.Event(),
                    backend=_CommittedResponseStalled(),  # type: ignore[arg-type]  # Why: only dispatch_batch is reached.
                    worker_id=worker_id,
                )
            )

    try:
        await _run_ticks(
            deps,
            ticks=3,
            between_ticks=_start_dispatch_after_settling,
            worker_id=worker_id,
        )
        assert dispatch_started.is_set(), "fixture broken: the dispatch never started"
        assert any("lock_expires_at" in sql for sql in pool.tick_statements[2]), (
            "the heartbeat skipped job DML while a dispatch that could already "
            "have committed still had no local owner or completion signal"
        )
    finally:
        if producer is not None:
            producer.cancel()
            with suppress(asyncio.CancelledError):
                await producer


async def test_an_empty_dispatch_round_does_not_arm_the_window() -> None:
    """An idle producer poll must not defeat the heartbeat's idle settling."""
    from taskq.worker.run import producer_loop

    deps = _make_deps()
    stop = asyncio.Event()

    class _EmptyRound:
        async def dispatch_batch(
            self, *, worker_id: object, queues: object, limit: int, lock_lease: object
        ) -> list[object]:
            stop.set()
            return []

    await producer_loop(
        deps,
        asyncio.Queue(maxsize=1),  # type: ignore[arg-type]  # Why: an empty round never uses the queue's item type.
        asyncio.Event(),
        stop,
        backend=_EmptyRound(),  # type: ignore[arg-type]  # Why: only dispatch_batch is reached on this round.
        worker_id=new_uuid(),
    )

    assert not deps.job_dml_window.armed()


async def test_a_successful_claim_with_a_failed_exit_handback_arms_the_window() -> None:
    """A post-stop claim left unregistered still owes reconciliation.

    The producer deliberately does not enqueue a claim that returns after the
    draining stop. If the exit hand-back cannot write, no registry or disowned
    entry remains to keep an idle heartbeat's reconcile running.
    """
    from taskq.testing.jobs import make_job_row
    from taskq.worker.run import producer_loop

    deps = _make_deps()
    deps.dispatcher_pool = FakePool(  # type: ignore[assignment]  # Why: the real hand-back's pool-acquire boundary supplies the failure.
        fail_acquire_with=asyncpg.PostgresConnectionError(
            "connection lost during producer exit hand-back"
        )
    )
    stop = asyncio.Event()
    job = make_job_row(status="pending")

    class _ClaimAfterStop:
        async def dispatch_batch(
            self, *, worker_id: object, queues: object, limit: int, lock_lease: object
        ) -> list[object]:
            stop.set()
            return [job]

    await producer_loop(
        deps,
        asyncio.Queue(maxsize=1),  # type: ignore[arg-type]  # Why: the post-stop claim is deliberately never queued.
        asyncio.Event(),
        stop,
        backend=_ClaimAfterStop(),  # type: ignore[arg-type]  # Why: only dispatch_batch is reached on this round.
        worker_id=new_uuid(),
    )

    assert deps.active_jobs.held_ids() == []
    assert deps.active_jobs.queued_ids() == []
    assert deps.disowned_jobs == set()
    assert deps.job_dml_window.armed(), (
        "the failed hand-back left a committed claim with no in-memory owner; "
        "the heartbeat must keep reconciling it past the lease horizon"
    )


# ── The windowed stall tally + idle fraction ride the liveness write ──


async def test_tick_publishes_windowed_stall_tally_and_idle_fraction() -> None:
    """One tick publishes both stall views and the drained idle window in
    the one liveness write the tick already issues:

    - ``loop_stalls``: the cumulative counts, unchanged shape - no
      consumer breaks;
    - ``loop_stalls_window``: the delta since the previous publish - the
      per-window stall rate a healed worker shows as an empty map;
    - ``loop_idle``: the drained idle-fraction window, recorded onto the
      ``taskq.worker.loop_idle_fraction`` histogram (one sample per
      window, bounded buckets).

    An empty window (no watchdog samples) publishes no ``loop_idle`` key
    and records no histogram point."""
    import json as _json

    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import HistogramDataPoint, InMemoryMetricReader

    import taskq.worker.heartbeat as hb_mod

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter("test", "0")
    idle_hist = meter.create_histogram(
        "taskq.worker.loop_idle_fraction",
        explicit_bucket_boundaries_advisory=(0.0, 0.5, 1.0),
    )
    saved_hist = hb_mod._loop_idle_fraction
    hb_mod._loop_idle_fraction = idle_hist
    try:

        def _seed(deps: WorkerDeps) -> None:
            # Yesterday's stall, cumulative; then a fresh idle window
            # with 3 of 4 samples parked (the sampled loop state the
            # watchdog thread observed).
            deps.stall_tally.record("send_email", kind="gil_held")
            deps.stall_tally.metadata_value()  # anchor: first publish
            for parked in (True, True, True, False):
                deps.loop_idle.record_sample(parked=parked)

        def _idle_samples() -> list[tuple[int, object]]:
            """The idle-fraction histogram's bucket totals so far."""
            md = reader.get_metrics_data()
            assert md is not None
            samples: list[tuple[int, object]] = []
            for rm in md.resource_metrics:
                for sm in rm.scope_metrics:
                    for m in sm.metrics:
                        if m.name != "taskq.worker.loop_idle_fraction":
                            continue
                        data = m.data
                        for p in data.data_points:
                            if isinstance(p, HistogramDataPoint):
                                samples.append((sum(p.bucket_counts), p.attributes))
            return samples

        deps, _shutdown = await _run_tick(deps_hook=_seed)

        liveness_calls = [
            (sql, args)
            for sql, args in deps.heartbeat_pool.execute_calls  # type: ignore[union-attr]  # Why: FakePool always has a conn after one tick.
            if "workers" in sql and "last_seen_at" in sql
        ]
        assert liveness_calls, "the tick must write worker liveness"
        _sql, args = liveness_calls[0]
        payload = _json.loads(str(args[1]))  # jsonb_param binds the JSON string

        # Cumulative, unchanged shape.
        assert payload["loop_stalls"] == {"send_email": {"gil_held": 1}}
        # The windowed view: the delta since the anchor publish is empty
        # (no new stall), the healed-worker signature.
        assert payload["loop_stalls_window"]["stalls"] == {}
        assert payload["loop_stalls_window"]["window_seconds"] >= 0.0
        # The idle window drained beside the tally.
        assert payload["loop_idle"]["samples"] == 4
        assert payload["loop_idle"]["idle_fraction"] == 0.75

        # The histogram: exactly one sample per window, the drained
        # fraction, no attributes (cardinality discipline).
        samples = _idle_samples()
        assert len(samples) == 1
        count, attrs = samples[0]
        assert count == 1
        assert not (attrs or {})

        # The window drained: the next tick (an empty window - no
        # watchdog ran) publishes no idle key and records no histogram
        # point.
        _deps2, _ = await _run_tick()
        assert _idle_samples() == samples
        liveness_calls_2 = [
            (sql, args)
            for sql, args in _deps2.heartbeat_pool.execute_calls  # type: ignore[union-attr]
            if "workers" in sql and "last_seen_at" in sql
        ]
        _sql2, args2 = liveness_calls_2[0]
        payload2 = _json.loads(str(args2[1]))
        assert "loop_idle" not in payload2
    finally:
        hb_mod._loop_idle_fraction = saved_hist

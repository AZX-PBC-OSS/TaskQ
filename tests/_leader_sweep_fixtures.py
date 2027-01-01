"""Doubles and drivers shared by the leader-sweep test modules.

Not a test module: these are the connection/pool/transaction stand-ins, the
dependency and leader factories, the retention clock, sleep/park observer,
guard-ok spy, and hooked full-batch drain helpers, the loop-stop helper,
and the stranded-jobs driver used by ``test_leader_sweeps_coverage.py``,
``test_leader_sweep_tick_table.py``, ``test_stranded_reason_contract.py``,
``test_leader_retention_scheduler.py``, ``test_fleet_leader_failover.py``,
``test_leader.py``, and ``test_attack_leader_gaps.py``. They live here so a
consumer imports the machinery instead of another test module, and so the
doubles have one home to change.
"""

import asyncio
import contextlib
import time
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._sql_templates import COPY_FROM_COLUMNS
from taskq.backend.clock import Clock
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import (
    _DB_NOW_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the fake must answer the exact DB-clock query the prune/expiry code issues; importing it keeps the two from drifting apart.
    SweepContext,
)
from taskq.worker.deps import LeaderTerm, WorkerDeps
from taskq.worker.leader import MaintenanceLeader

__all__ = [
    "FakeConn",
    "FakePool",
    "RetentionLoopObserver",
    "VirtualUtcClock",
    "_FakeConnForPrune",
    "_FakeRecord",
    "_HookedRetentionBatchConn",
    "_WorkflowCapableBackend",
    "_capture_sweep_specs",
    "_is_prune_candidate_sql",
    "_leader_term",
    "_lock_attempts",
    "_make_deps",
    "_make_leader",
    "_mem_backend",
    "_run_stranded_loop_collecting",
    "_stop_loop",
    "_stranded_row",
    "_worker_settings",
    "install_virtual_retention_clock",
    "record_guard_ok_instants",
]

# ── Test doubles ─────────────────────────────────────────────────────────


class _FakeTransaction:
    async def __aenter__(self) -> None:
        await self.start()

    async def __aexit__(self, exc_type: object, *args: object) -> None:
        if exc_type is None:
            await self.commit()
        else:
            await self.rollback()

    async def start(self) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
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
        self._closed = False
        self.terminated = False

    async def fetchval(self, sql: str, *args: object) -> object:
        self.fetchval_calls.append((sql, args))
        if "current_setting('transaction_isolation')" in sql:
            return "read committed"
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
        self._closed = True

    def terminate(self) -> None:
        self.terminated = True
        self._closed = True

    def is_closed(self) -> bool:
        return self._closed

    def get_server_version(self) -> asyncpg.types.ServerVersion:
        return asyncpg.types.ServerVersion(18, 0, 6, "final", 0)

    def is_in_transaction(self) -> bool:
        """Model a caller-owned connection with an open transaction."""
        return True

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
        #: The bound each checkout asked for (None = the pool's own wait).
        self.acquire_timeouts: list[float | None] = []

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[FakeConn, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        self.acquire_count += 1
        self.acquire_timeouts.append(timeout)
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


async def _capture_sweep_specs(monkeypatch: pytest.MonkeyPatch, deps: WorkerDeps) -> dict[str, Any]:
    """Build the production sweep table without running any of its rows."""
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: the production table's row type is module-private; the check observes its construction.
    specs: dict[str, Any] = {}

    def _recording_spec(*args: object, **kwargs: object) -> Any:
        spec: Any = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        specs[spec.name] = spec
        return replace(spec, gated_on=("_capture_runs_no_sweep",))

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _recording_spec)
    ctx = SweepContext(
        deps=deps,
        backend=object(),  # type: ignore[arg-type]  # Why: every row is gated off, so the loop never touches the backend.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()
    task = asyncio.create_task(_leader_sweeps._sweep_loop(ctx, shutdown))
    try:
        await wait_for_condition(
            lambda: bool(specs), description="the leader sweep table must be constructed"
        )
    finally:
        await _stop_loop(task, shutdown, delay=0.0)
    return specs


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


# ── The stranded-jobs loop driver ─────────────────────────────────────────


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


# ── Retention-sweep connection doubles and clock/observer helpers ──────────


class _FakeRecord:
    """Minimal asyncpg.Record stand-in for scripted prune and expiry rows."""

    def __init__(self, data: dict[str, object]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> object:
        return self._data[key]

    def __contains__(self, key: str) -> bool:
        return key in self._data


def _is_prune_candidate_sql(sql: str) -> bool:
    """Identify the prune archive batch's candidate-window SELECT statement."""
    return (
        "ORDER BY finished_at" in sql
        and "locked AS MATERIALIZED" not in sql
        and "WITH expired AS MATERIALIZED" not in sql
    )


def _lock_attempts(conn: FakeConn) -> int:
    """Count session advisory-lock probes issued over *conn*."""
    return len([sql for sql, _ in conn.fetchval_calls if "pg_try_advisory_lock" in sql])


class _FakeConnForPrune(FakeConn):
    """Fail-closed connection double for prune and archive-expiry sweeps.

    Every statement shape the sweep machinery issues matches explicitly; an
    unmatched statement raises AssertionError instead of returning a silent
    default.
    """

    def __init__(
        self,
        *,
        batch_rows: list[list[_FakeRecord]] | None = None,
        actor_config_rows: list[_FakeRecord] | None = None,
        fetchval_result: object = None,
        db_now: datetime | None = None,
        archive_attempts_fk: bool = True,
        archive_attempts_triple_key: bool = False,
        expiry_remaining: bool = False,
        expiry_remaining_sequence: list[bool] | None = None,
        orphan_slices: list[list[_FakeRecord]] | None = None,
        present_parent_ids: set[UUID] | None = None,
    ) -> None:
        super().__init__(fetchval_result=fetchval_result)
        self._batch_rows = batch_rows or []
        self._batch_index = 0
        self._pending_write: list[_FakeRecord] | None = None
        self._pending_ids: list[UUID] | None = None
        self._actor_config_rows = actor_config_rows
        self._db_now = db_now
        self.archive_attempts_fk = archive_attempts_fk
        self.archive_attempts_triple_key = archive_attempts_triple_key
        self.expiry_remaining = expiry_remaining
        self._expiry_remaining_sequence = list(expiry_remaining_sequence or [])
        self._orphan_slices = orphan_slices or []
        self._orphan_slice_index = 0
        self._present_parent_ids = set(present_parent_ids or ())

    async def fetchval(self, sql: str, *args: object) -> object:
        if sql != _DB_NOW_SQL:
            return await super().fetchval(sql, *args)
        self.fetchval_calls.append((sql, args))
        return self._db_now if self._db_now is not None else datetime.now(UTC)

    async def fetch(self, sql: str, *args: object) -> list[Any]:
        self.fetch_calls.append((sql, args))
        if "current_setting" in sql:
            return [
                _FakeRecord(
                    {
                        "prev_statement_timeout": "0",
                        "prev_transaction_timeout": "0",
                        "prev_transaction_timeout_ms": 0,
                        "applied_statement_timeout_ms": 0,
                        "prev_plan_cache_mode": "auto",
                    }
                )
            ]
        if "pg_catalog.pg_attribute" in sql:
            rows = [
                _FakeRecord({"relname": relation, "attname": column})
                for relation in ("jobs", "jobs_archive")
                for column in COPY_FROM_COLUMNS
            ]
            rows.extend(
                _FakeRecord({"relname": relation, "attname": "id"})
                for relation in ("wf_edge", "wf_outbox")
            )
            return rows
        if "pg_catalog.pg_constraint" in sql:
            # The archive shape probe: no crash-recovery parent copies in the
            # states these fakes model (the real-engine recovery-copy
            # regression in tests/test_leader_prune.py covers the copies).
            return [
                _FakeRecord(
                    {
                        "has_parent_fk": self.archive_attempts_fk,
                        "has_triple_key": self.archive_attempts_triple_key,
                        "parent_recovery_copies": [],
                    }
                )
            ]
        if "AS remaining" in sql:
            remaining = (
                self._expiry_remaining_sequence.pop(0)
                if self._expiry_remaining_sequence
                else self.expiry_remaining
            )
            return [_FakeRecord({"remaining": remaining})]
        if "actor_config" in sql:
            return self._actor_config_rows if self._actor_config_rows is not None else []
        if "locked AS MATERIALIZED" in sql:
            pending = self._pending_write
            self._pending_write = None
            pending_ids = self._pending_ids
            self._pending_ids = None
            if pending is not None:
                bound_ids = args[2]
                assert pending_ids is not None and isinstance(bound_ids, list)
                assert list(bound_ids) == pending_ids, (
                    f"the archive write must bind exactly the candidate "
                    f"window's returned ids; bound {bound_ids!r}, "
                    f"the window returned {pending_ids!r}"
                )
            return pending if pending is not None else []
        if "WITH expired AS MATERIALIZED" in sql:
            return self._next_scripted_batch()
        if "remaining_attempts AS MATERIALIZED" in sql:
            # The no-FK expiry batch's guarded parent delete (the
            # MATERIALIZED lateral-probe CTE form). A no-FK batch with a
            # non-empty candidate window consumes two scripted answers in order: the
            # window's ids, then this delete's rows; an empty window
            # consumes one (the drain and the delete are both keyed by the
            # window and never run without it).
            return self._next_scripted_batch()
        if "ORDER BY expire_at" in sql and "WITH" not in sql:
            # The no-FK expiry batch's candidate window (the bare SELECT the
            # attempt drain and the guarded parent delete are keyed by).
            return self._next_scripted_batch()
        if "ORDER BY job_id" in sql and "job_attempts_archive" in sql:
            return self._next_orphan_slice()
        if "USING unnest(" in sql:
            # The orphan delete: every bound key is an orphan the probe
            # already filtered, so the double answers with all of them as
            # deleted. Matched before the parent-probe branch because the
            # delete's present_parents CTE carries the same
            # ``jobs_archive p WHERE p.id = ANY`` text.
            job_ids = args[0] if args and isinstance(args[0], list) else []
            return [_FakeRecord({"job_id": job_id}) for job_id in job_ids]
        if "jobs_archive p WHERE p.id = ANY" in sql:
            job_ids = args[0] if args and isinstance(args[0], list) else []
            return [
                _FakeRecord({"id": job_id})
                for job_id in job_ids
                if job_id in self._present_parent_ids
            ]
        if "pg_extension" in sql:
            return []
        if _is_prune_candidate_sql(sql):
            return await self._fetch_candidates(sql, *args)
        raise AssertionError(
            f"_FakeConnForPrune: no named answer for statement {sql!r} "
            f"(args {args!r}) - the fail-closed rule forbids a silent default: "
            "add the statement shape explicitly to this double"
        )

    def _next_scripted_batch(self) -> list[_FakeRecord]:
        if self._batch_index < len(self._batch_rows):
            rows = self._batch_rows[self._batch_index]
            self._batch_index += 1
            return rows
        return []

    def _next_orphan_slice(self) -> list[_FakeRecord]:
        if self._orphan_slice_index < len(self._orphan_slices):
            rows = self._orphan_slices[self._orphan_slice_index]
            self._orphan_slice_index += 1
            return rows
        return []

    def _candidate_ids(self, write_rows: list[_FakeRecord]) -> list[_FakeRecord]:
        # One candidate id per row the scripted write aggregates: the grouped
        # ``cnt`` is the number of rows that window selected, so a full batch
        # reports a full candidate window and a partial batch a short one.
        ids = [
            new_uuid()
            for row in write_rows
            for _ in range(int(row["cnt"]))  # type: ignore[arg-type]  # Why: scripted fake rows carry an integer cnt.
        ]
        self._pending_ids = ids
        return [_FakeRecord({"id": i}) for i in ids]

    async def _fetch_candidates(self, sql: str, *args: object) -> list[_FakeRecord]:
        del sql, args
        rows = self._next_scripted_batch()
        self._pending_write = rows
        if not rows:
            return []
        return self._candidate_ids(rows)


def _leader_term(trust_secs: float = 60.0) -> LeaderTerm:
    """Return a valid leadership term trusted for *trust_secs* on the loop clock."""
    return LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + trust_secs,
    )


class VirtualUtcClock:
    """Controllable UTC clock that wakes virtual-time waiters on every change."""

    def __init__(self, now: datetime) -> None:
        self.now = now
        self._changed = asyncio.Event()

    def __call__(self) -> datetime:
        return self.now

    @property
    def changed(self) -> asyncio.Event:
        return self._changed

    def _notify_changed(self) -> None:
        changed = self._changed
        self._changed = asyncio.Event()
        changed.set()

    def set(self, now: datetime) -> None:
        self.now = now
        self._notify_changed()

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)
        self._notify_changed()

    def advance_to(self, target: datetime) -> None:
        assert target >= self.now, f"clock cannot move backwards: {self.now} -> {target}"
        self.now = target
        self._notify_changed()


def install_virtual_retention_clock(
    monkeypatch: pytest.MonkeyPatch,
    clock: VirtualUtcClock,
    *,
    virtual_wait: bool = False,
) -> None:
    """Install *clock* on ``_leader_sweeps._utc_now``.

    When *virtual_wait* is True, also route ``_leader_sweeps._wait_for_any``
    timeouts through *clock* while delegating event waits and already-set /
    non-positive timeout paths to the production waiter so event-loop yield
    semantics match production.
    """
    monkeypatch.setattr(_leader_sweeps, "_utc_now", clock)
    if not virtual_wait:
        return

    real_wait_for_any = _leader_sweeps._wait_for_any  # pyright: ignore[reportPrivateUsage]  # Why: wrapping the shared waiter to advance bounded timeouts on virtual time while keeping production yield and reaping semantics.

    async def wait_until_clock(
        *events: asyncio.Event,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors the production waiter's timeout signature.
    ) -> None:
        if timeout is None or timeout <= 0.0 or any(event.is_set() for event in events):
            await real_wait_for_any(*events, timeout=timeout)
            return
        deadline = clock() + timedelta(seconds=timeout)
        if clock() >= deadline:
            await real_wait_for_any(*events, timeout=0.0)
            return
        while not any(event.is_set() for event in events) and clock() < deadline:
            await real_wait_for_any(*events, clock.changed)

    monkeypatch.setattr(_leader_sweeps, "_wait_for_any", wait_until_clock)


class RetentionLoopObserver:
    """Records retention sleep and park entries while delegating to production."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.sleep_calls: list[tuple[datetime, float | None, float | None]] = []
        self.park_calls: list[str | None] = []
        real_sleep = _leader_sweeps._sleep_until_next_attempt  # pyright: ignore[reportPrivateUsage]  # Why: observing the loop's wait entry without replacing production semantics.
        real_park = _leader_sweeps._park_while_not_leading  # pyright: ignore[reportPrivateUsage]  # Why: observing the loop's park entry without replacing production semantics.

        async def observe_sleep(
            shutdown: asyncio.Event,
            next_fire: datetime,
            retry_backoff: float | None,
            *,
            tick_period_secs: float | None = None,
            demoted: asyncio.Event | None = None,
        ) -> bool:
            self.sleep_calls.append((next_fire, retry_backoff, tick_period_secs))
            return await real_sleep(
                shutdown,
                next_fire,
                retry_backoff,
                tick_period_secs=tick_period_secs,
                demoted=demoted,
            )

        async def observe_park(
            deps: WorkerDeps,
            shutdown: asyncio.Event,
            *,
            liveness_name: str | None = None,
        ) -> None:
            self.park_calls.append(liveness_name)
            await real_park(deps, shutdown, liveness_name=liveness_name)

        monkeypatch.setattr(_leader_sweeps, "_sleep_until_next_attempt", observe_sleep)
        monkeypatch.setattr(_leader_sweeps, "_park_while_not_leading", observe_park)

    def count_for(self, next_fire: datetime) -> int:
        return sum(1 for armed, _retry, _tick in self.sleep_calls if armed == next_fire)

    async def wait_sleep_calls(self, count: int) -> None:
        await wait_for_condition(
            lambda: len(self.sleep_calls) >= count,
            description=f"retention loop must reach sleep call {count}",
            timeout=2.0,
        )

    async def wait_park_calls(self, count: int) -> None:
        await wait_for_condition(
            lambda: len(self.park_calls) >= count,
            description=f"retention loop must reach park call {count}",
            timeout=2.0,
        )


def record_guard_ok_instants(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the monotonic instant of every reset-on-success
    ``guard.ok()`` call the sweep loops' backstop makes.

    Only a fully completed attempt resets the streak (the reset-on-success
    contract, ``worker/_transient.py``), so a test observing these instants
    can hold a cut or failed attempt to that contract without touching the
    product: an empty list while an attempt ended in a cut proves the cut
    bought no streak reset.
    """
    real_guard = _leader_sweeps.UnexpectedLoopErrorGuard  # pyright: ignore[reportPrivateUsage]  # Why: wrapping the guard constructor the sweep loops construct through, to observe its reset calls.
    ok_instants: list[float] = []

    def _instrumented_guard(loop: str, **kwargs: Any) -> Any:
        guard = real_guard(loop, **kwargs)
        original_ok = guard.ok

        def ok() -> None:
            ok_instants.append(time.monotonic())
            original_ok()

        guard.ok = ok  # type: ignore[method-assign]  # Why: per-test spy wraps this guard instance's bound method.
        return guard

    monkeypatch.setattr(_leader_sweeps, "UnexpectedLoopErrorGuard", _instrumented_guard)
    return ok_instants


class _HookedRetentionBatchConn(_FakeConnForPrune):
    """Answers every prune or archive-expiry batch with a full batch,
    invoking *on_batch* with the 1-based batch number and confirming zero
    holds on ``pg_advisory_unlock`` - a backlog no drain can exhaust, with
    an observation seam at each batch."""

    def __init__(
        self,
        kind: str,
        *,
        batch_size: int,
        on_batch: Callable[[int], None],
    ) -> None:
        super().__init__(batch_rows=[], fetchval_result=True, actor_config_rows=[])
        self._kind = kind
        self._batch_size = batch_size
        self._on_batch = on_batch
        self.batches = 0

    def _next_scripted_batch(self) -> list[_FakeRecord]:
        self.batches += 1
        self._on_batch(self.batches)
        if self._kind == "archive_expiry":
            return [_FakeRecord({"status": "succeeded", "cnt": self._batch_size})]
        return [_FakeRecord({"actor": "a", "status": "succeeded", "cnt": self._batch_size})]

    async def fetchval(self, sql: str, *args: object) -> object:
        if "pg_advisory_unlock" in sql:
            self.fetchval_calls.append((sql, args))
            return False
        return await super().fetchval(sql, *args)

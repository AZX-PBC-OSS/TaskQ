"""Assembled worker efficiency and liveness contracts, end to end on live Postgres.

Two real workers are bootstrapped through the production ``_main`` composition
against one migrated schema - one serving queue ``alpha``, one serving queue
``beta`` - and the loops the idle-efficiency work touches run together, as one
process runs them: the leadership-gated follower loops (``leader.scheduled_wake``,
``leader.cron``, the emit-capacity drain), the parked ``progress_flush`` loop,
the heartbeat's owed-statement predicate, the per-queue scheduled-promotion
wake, the loop-lag watchdog's ``loop_idle`` telemetry, and the claim-health
recorder.

Why the real bootstrap: ``_main`` is the only entry point that wires every one
of those siblings, so a defect in their composition (a loop that parks without
unregistering from detector 2, a promotion that wakes the wrong queue's
workers, an idle heartbeat that stops renewing a held row) surfaces here instead
of only in production. Nothing here substitutes a loop or a backend:
the workers, their deps, their backend, and their leadership election are the
production objects. Workflow-enabled scenarios add the real leader sweep arms
to that composition.

Observability without instrumentation: the two handles a test needs -
``WorkerDeps`` and the ``PostgresBackend`` - have no public accessor, so the
fleet resolves them from the ``MaintenanceLeader`` each worker registers in
``taskq.worker.leader._active_leaders`` (the same objects the
``taskq.maintenance_leader.is_leader`` gauge reads). The only substitutions in
the module are pass-through pool and liveness proxies that delegate to the real
objects while recording statements and sweep iterations, plus a queue-scoped
wake latch entered through the public ``Backend.subscribe_wake`` surface.

Every wait is on an observable - a row, a heartbeat stamp, a subscriber
registry, a liveness registration - never on a bare sleep.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq._reaper import reap_cancelled_child
from taskq.actor import actor
from taskq.backend._protocol import EnqueueArgs, JobId
from taskq.backend._retention_floor import _TIMESCALEDB_PRESENT_PROBE_SQL
from taskq.backend.postgres import PostgresBackend
from taskq.context import JobContext
from taskq.obs import _claim_health as claim_health_mod
from taskq.obs._claim_health import claim_health_snapshot, reset_claim_health_state
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.testing.otel import counter_value, setup_meter
from taskq.testing.pg import reset_schema
from taskq.worker import _bootstrap
from taskq.worker import leader as leader_mod
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.deps import WorkerDeps
from taskq.worker.leader import MaintenanceLeader
from taskq.worker.notify import _connected_lookup
from taskq.workflows import (
    ExecutionPolicy,
    Promise,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    step,
)
from taskq.workflows._effects import run_terminal_binding_template
from tests._heartbeat_budget import (
    STATE_HEARTBEAT_COMMAND_TIMEOUT_S,
    STATE_HEARTBEAT_LOCK_LEASE_S,
    assert_state_heartbeat_budget,
)
from tests.test_heartbeat_integration import _is_liveness_only, _PerBeatStatementRecorder

pytestmark = pytest.mark.integration

_ALPHA_QUEUE = "alpha"
_BETA_QUEUE = "beta"
_ALPHA_ACTOR = "assembly_alpha"
_BETA_ACTOR = "assembly_beta"
_ACTOR_FOR_QUEUE = {_ALPHA_QUEUE: _ALPHA_ACTOR, _BETA_QUEUE: _BETA_ACTOR}

# The fleet's cadence. Heartbeat command timeout and lock lease come from the
# shared state-asserting budget; every bound below is derived from these, so
# the scenarios' windows are the workers' own timing rather than house numbers.
_HEARTBEAT_INTERVAL = 0.5
_SWEEP_INTERVAL = 1.0
_WATCHDOG_CHECK_INTERVAL = 0.1
_WORKER_STOP_TIMEOUT = 60.0

# The workflow-enabled fleet's own scenario knobs. Workflow rows land on a
# queue no worker serves so the maintenance sweeps alone exercise them; the
# bound sizes are small enough to force several committed batches in one tick.
_WORKFLOW_QUEUE = "workflow_unserved"
_WORKFLOW_EFFECT_ACTOR = "assembly_terminal_effect"
_WORKFLOW_NAME = "assembly_terminal_hook"
_WORKFLOW_BATCH_SIZE = 2
_WORKFLOW_BATCH_ROWS = 5
_SIGNAL_SWEEP_BATCH_SIZE = 100
_EXPIRED_SIGNAL_ROWS = _SIGNAL_SWEEP_BATCH_SIZE + 1
_IDLE_SWEEP_ITERATIONS = 2

# Every workflow sweep arm admitted at the default settings issues at most one
# or two indexed statements on an empty schema. The idle leader must settle on
# one steady positive hot-statement count within this budget, leaving room for
# routine sweep-arm changes while refusing per-row or per-batch re-reads on an
# idle tick.
_IDLE_SWEEP_STATEMENT_BUDGET = 40

# An idle window that outlives the shipped detector-2 staleness budget - the
# default 10s floor, which this module deliberately does not tighten: a shorter
# floor would turn a co-tenant stall on a shared runner into a force-exit of the
# whole pytest process instead of a failed check. Twenty-two beats at 0.5s is
# eleven seconds.
_IDLE_BEATS = 22
# One settled observation needs a full reconcile aging period to begin plus
# the window itself; the second period covers a transient failed beat that
# restarts the observation.
_IDLE_WINDOW_TIMEOUT = (
    2 * STATE_HEARTBEAT_LOCK_LEASE_S + 2 * _IDLE_BEATS * _HEARTBEAT_INTERVAL + 30.0
)

# Scenario 2 holds its actor across the observations instead of racing a fixed
# sleep against the heartbeat and progress loops. Other scenarios leave the
# release unset, so their alpha jobs return immediately after reporting.
_alpha_job_started = asyncio.Event()
_alpha_job_release: asyncio.Event | None = None


class _ProgressPayload(BaseModel):
    marker: str = ""


@actor(name=_ALPHA_ACTOR, queue=_ALPHA_QUEUE)
async def assembly_alpha(payload: _ProgressPayload, ctx: JobContext[_ProgressPayload]) -> None:
    """Report progress, then hold until the active-transition observations land."""
    await ctx.progress(percent=50.0, detail="halfway", data={"marker": payload.marker})
    release = _alpha_job_release
    if release is not None:
        _alpha_job_started.set()
        async with asyncio.timeout(_WORKER_STOP_TIMEOUT):
            await release.wait()


@actor(name=_BETA_ACTOR, queue=_BETA_QUEUE)
async def assembly_beta(payload: _ProgressPayload, ctx: JobContext[_ProgressPayload]) -> None:
    """The beta queue's own actor, served by the worker listening only on beta."""
    await ctx.progress(percent=100.0, detail="beta-ran", data={"marker": payload.marker})


async def _workflow_leaf(ctx: StepContext) -> str:
    del ctx
    return "ok"


async def _workflow_terminal_effect(ctx: StepContext, event: RunTerminalEvent) -> None:
    del ctx, event


_TERMINAL_EFFECT = TerminalEffect(
    body=_workflow_terminal_effect,
    policy=ExecutionPolicy(actor=_WORKFLOW_EFFECT_ACTOR, queue=_WORKFLOW_QUEUE),
)


def _register_workflow_app() -> WorkflowApp:
    """Register one runnable workflow so boot stamps workflow execution capable."""
    app = WorkflowApp()

    @app.workflow(_WORKFLOW_NAME, on_terminal=_TERMINAL_EFFECT)
    def _flow() -> Promise[object]:
        return build(step(_workflow_leaf, key="leaf", queue=_WORKFLOW_QUEUE))

    return app


def _worker_settings(
    pg_dsn: str,
    schema: str,
    *,
    queue: str,
    settings_overrides: Mapping[str, str] | None = None,
) -> WorkerSettings:
    """One worker's settings: its own queue and label, the fleet's shared schema."""
    raw = {
        "pg_dsn": pg_dsn,
        "schema_name": schema,
        "queues": [queue],
        "worker_label": f"assembled-{queue}",
        "max_concurrency": "2",
        "heartbeat_interval": str(_HEARTBEAT_INTERVAL),
        "heartbeat_command_timeout": str(STATE_HEARTBEAT_COMMAND_TIMEOUT_S),
        "lock_lease": str(STATE_HEARTBEAT_LOCK_LEASE_S),
        "leader_lease": "2.0",
        # Bounded inside the leader loops' staleness budget (the boot
        # validator requires the timeout plus a 1.0s period to fit).
        "dispatcher_command_timeout": "1.0",
        "sweep_interval": str(_SWEEP_INTERVAL),
        # The notify wake is what this suite proves: the poll fallback is
        # deliberately too slow to answer a promotion inside the assertion
        # windows, so a missing or mis-scoped wake fails the scenario
        # instead of being masked by the timer.
        "notify_enabled": "true",
        "notify_poll_interval": "30.0",
        "progress_coalesce_interval": "0.1",
        "watchdog_check_interval": str(_WATCHDOG_CHECK_INTERVAL),
        "watchdog_loop_lag_budget": "2.0",
        "watchdog_loop_lag_warn_budget": "1.0",
        "watchdog_loop_lag_startup_grace": "1.0",
        "watchdog_dump_interval": "1.0",
        "cancellation_grace_period": "1.0",
        "cleanup_grace_period": "1.0",
        "termination_grace_period": "15.0",
        # The listeners this suite observes are Postgres ones; the health
        # server owns process-global sockets nothing here asserts.
        "health_enabled": "false",
        "health_socket_path": unique_health_sock_path(f"assembled_{queue}"),
    }
    if settings_overrides is not None:
        raw.update(settings_overrides)
    return WorkerSettings.load_from_dict(raw)


@dataclass
class _WorkerRuntime:
    """One bootstrapped worker's production handles, as a test sees them."""

    queue: str
    maintenance_leader: MaintenanceLeader
    task: asyncio.Task[int]

    @property
    def label(self) -> str:
        return self.deps.settings.worker_label or self.queue

    @property
    def deps(self) -> WorkerDeps:
        return self.maintenance_leader._deps

    @property
    def backend(self) -> PostgresBackend:
        return cast(PostgresBackend, self.maintenance_leader._backend)

    @property
    def worker_id(self) -> UUID:
        worker_id = self.deps.registered_worker_id
        assert worker_id is not None, f"{self.label} has no registered workers row"
        return worker_id


@dataclass
class _AssembledFleet:
    schema: str
    conn: asyncpg.Connection
    workers: list[_WorkerRuntime]

    def by_queue(self, queue: str) -> _WorkerRuntime:
        for runtime in self.workers:
            if runtime.queue == queue:
                return runtime
        raise AssertionError(f"no worker serves queue {queue!r}")

    def leader(self) -> _WorkerRuntime:
        leading = [runtime for runtime in self.workers if runtime.deps.is_leader.is_set()]
        assert len(leading) == 1, (
            f"expected exactly one elected worker, found {[w.label for w in leading]}"
        )
        return leading[0]

    def follower(self) -> _WorkerRuntime:
        leader = self.leader()
        return next(runtime for runtime in self.workers if runtime is not leader)

    async def stop(self, runtime: _WorkerRuntime) -> None:
        """Shut one worker down through ``_main``'s own cancellation path."""
        runtime.task.cancel()
        async with asyncio.timeout(_WORKER_STOP_TIMEOUT):
            await reap_cancelled_child(runtime.task)
        self.workers.remove(runtime)


_ACTORS: dict[str, dict[str, Any]] = {
    _ALPHA_QUEUE: {_ALPHA_ACTOR: assembly_alpha},
    _BETA_QUEUE: {_BETA_ACTOR: assembly_beta},
}


def _sole_queue(settings: WorkerSettings) -> str:
    """The one queue this fleet's worker settings serve."""
    assert settings.queues is not None and len(settings.queues) == 1
    return settings.queues[0]


async def _run_worker(settings: WorkerSettings) -> int:
    """The production worker entry point, stopped only by task cancellation."""
    queue = _sole_queue(settings)
    with contextlib.suppress(asyncio.CancelledError):
        return await _bootstrap._main(  # pyright: ignore[reportPrivateUsage]
            settings, actor_registry=_ACTORS[queue]
        )
    return 0


def _active_leaders() -> list[MaintenanceLeader]:
    """A thread-safe snapshot of the leaders this process has running."""
    with leader_mod._active_leaders_lock:  # pyright: ignore[reportPrivateUsage]
        return list(leader_mod._active_leaders)  # pyright: ignore[reportPrivateUsage]


def _registered_leader(queue: str) -> MaintenanceLeader | None:
    """The worker serving *queue* once its leader has registered itself."""
    matches = [leader for leader in _active_leaders() if leader._deps.settings.queues == [queue]]
    return matches[0] if len(matches) == 1 else None


def _fail_if_exited(tasks: list[asyncio.Task[int]]) -> None:
    """Surface a boot crash as itself instead of as a boot timeout."""
    for task in tasks:
        if task.cancelled():
            raise AssertionError("a worker was cancelled during bootstrap")
        if task.done():
            raise AssertionError(f"a worker exited during bootstrap: {task.exception()!r}")


async def _await_leaders(
    settings: list[WorkerSettings], tasks: list[asyncio.Task[int]]
) -> list[MaintenanceLeader]:
    """Wait until every worker's production handles exist, then return them."""
    queues = [_sole_queue(spec) for spec in settings]

    def _ready() -> bool:
        _fail_if_exited(tasks)
        return all(_registered_leader(queue) is not None for queue in queues)

    await wait_for_condition(
        _ready,
        description="every worker's deps, backend, and leader registering",
        timeout=120.0,
    )
    found = [_registered_leader(queue) for queue in queues]
    assert all(leader is not None for leader in found)
    leaders = [leader for leader in found if leader is not None]
    strays = [leader for leader in _active_leaders() if leader not in leaders]
    assert not strays, (
        f"leadership objects from another fleet are still registered: {strays}. A worker "
        "that was not shut down keeps writing into the schema this fleet just reset."
    )
    return leaders


async def _await_notify_listeners(workers: list[_WorkerRuntime]) -> None:
    """Wait until each worker's listener is connected and subscribed.

    ``_connected_lookup`` is the notify listener's own status (the
    ``taskq.notify.connected`` gauge reads it) and the reset fixture clears it
    before every test. It flips only after every channel's ``LISTEN`` landed,
    which is the precondition a wake assertion needs: a promotion emitted
    before the listener subscribed would be a lost notification, not a read of
    the wake's scoping.
    """
    await wait_for_condition(
        lambda: all(_connected_lookup.get(worker.backend, False) for worker in workers),
        description="every worker's notify listener connected",
        timeout=60.0,
    )


async def _await_leader(fleet: _AssembledFleet) -> None:
    """Wait until the fleet's election has settled on one leader."""

    async def _settled() -> bool:
        holder = await fleet.conn.fetchval(
            f'SELECT worker_id FROM "{fleet.schema}".maintenance_leader LIMIT 1'  # noqa: S608  # Why: schema is the fixture's generated identifier, validated at settings load.
        )
        if holder is None:
            return False
        return any(
            worker.worker_id == holder and worker.deps.is_leader.is_set()
            for worker in fleet.workers
        )

    await wait_for_condition(
        _settled,
        description="the maintenance leadership settling",
        timeout=60.0,
        poll_interval=0.05,
    )


@contextlib.asynccontextmanager
async def _open_assembled_fleet(
    pg_dsn: str,
    schema: str,
    *,
    settings_overrides: Mapping[str, str] | None = None,
) -> AsyncGenerator[_AssembledFleet, None]:
    """Boot the two workers through ``_main`` and hand back their handles."""
    conn = await asyncpg.connect(pg_dsn)
    tasks: list[asyncio.Task[int]] = []
    try:
        await reset_schema(conn, schema)
        reset_claim_health_state()
        settings = [
            _worker_settings(
                pg_dsn, schema, queue=_ALPHA_QUEUE, settings_overrides=settings_overrides
            ),
            _worker_settings(
                pg_dsn, schema, queue=_BETA_QUEUE, settings_overrides=settings_overrides
            ),
        ]
        for spec in settings:
            tasks.append(
                asyncio.create_task(_run_worker(spec), name=f"assembled-worker.{_sole_queue(spec)}")
            )
        leaders = await _await_leaders(settings, tasks)
        workers = [
            _WorkerRuntime(queue=queue, maintenance_leader=leader, task=task)
            for queue, leader, task in zip(
                [_sole_queue(spec) for spec in settings], leaders, tasks, strict=True
            )
        ]
        await _await_notify_listeners(workers)
        fleet = _AssembledFleet(schema=schema, conn=conn, workers=workers)
        await _await_leader(fleet)
        try:
            yield fleet
        finally:
            for task in tasks:
                task.cancel()
            try:
                async with asyncio.timeout(_WORKER_STOP_TIMEOUT):
                    for task in tasks:
                        await reap_cancelled_child(task)
            except TimeoutError:
                raise AssertionError(
                    f"a worker did not shut down within {_WORKER_STOP_TIMEOUT}s"
                ) from None
    finally:
        # ``_main`` installs process-global signal handlers; leaving them
        # pointing at a stopped worker's closed deps would turn a later
        # SIGTERM into an exception on a dead loop. A loop that cannot remove
        # handlers (Windows' base loop) never installed them in the first place.
        loop = asyncio.get_running_loop()
        with contextlib.suppress(NotImplementedError):
            for sig in (signal.SIGTERM, signal.SIGINT, getattr(signal, "SIGHUP", signal.SIGTERM)):
                loop.remove_signal_handler(sig)
        await conn.close()


def _open_fleet(
    module_pg_schema: ModulePgSchema,
    *,
    settings_overrides: Mapping[str, str] | None = None,
) -> contextlib.AbstractAsyncContextManager[_AssembledFleet]:
    """The module schema's two-worker fleet, opened inside the test body.

    Opened and closed in the test's own call phase on purpose: the workers'
    loops mint waiter tasks on every iteration, and leaving them running
    across the fixture boundary would hand the suite's leaked-task guard live
    residue it cannot tell from a test leak.
    """
    return _open_assembled_fleet(
        module_pg_schema.pg_dsn,
        module_pg_schema.schema_name,
        settings_overrides=settings_overrides,
    )


# ── the idle window ────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class _IdleBeatObservation:
    """One committed ``workers.metadata -> 'loop_idle'`` snapshot."""

    samples: int
    samples_parked: int
    window_seconds: float


@dataclass(frozen=True, slots=True)
class _SettledIdleWindow:
    """A failure-free span of idle heartbeat beats and its ``loop_idle`` windows."""

    observed_idle: dict[UUID, dict[datetime, _IdleBeatObservation]]
    completed_beats: dict[str, list[list[str]]]
    heartbeat_misses: int


async def _worker_heartbeats(
    fleet: _AssembledFleet,
) -> dict[UUID, tuple[datetime, _IdleBeatObservation | None]]:
    """Each worker's server-stamped liveness beat and published ``loop_idle`` window."""
    rows = await fleet.conn.fetch(
        f"SELECT id, last_seen_at, "  # noqa: S608  # Why: schema is the fixture's generated identifier.
        "       (metadata -> 'loop_idle' ->> 'samples')::int AS samples, "
        "       (metadata -> 'loop_idle' ->> 'samples_parked')::int AS samples_parked, "
        "       (metadata -> 'loop_idle' ->> 'window_seconds')::float8 AS window_seconds "
        f'FROM "{fleet.schema}".workers'
    )
    out: dict[UUID, tuple[datetime, _IdleBeatObservation | None]] = {}
    for row in rows:
        samples = row["samples"]
        idle = (
            _IdleBeatObservation(
                samples=int(samples),
                samples_parked=int(row["samples_parked"]),
                window_seconds=float(row["window_seconds"]),
            )
            if samples is not None
            else None
        )
        out[row["id"]] = (row["last_seen_at"], idle)
    return out


async def _await_settled_idle_window(
    fleet: _AssembledFleet,
    recorders: Mapping[str, _PerBeatStatementRecorder],
    *,
    beats: int,
    heartbeat_misses: Callable[[], int],
) -> _SettledIdleWindow:
    """Wait for a failure-free span of *beats* consecutive liveness-only beats.

    A failed tick or a beat that ran job DML restarts the observation, so a
    transient failure's correct re-arm window is waited out instead of being
    mistaken for an idle-skip defect. ``loop_idle`` windows are collected from
    the same settled span, aligned to its first acquired beat.
    """
    initial = await _worker_heartbeats(fleet)
    assert set(initial) == {runtime.worker_id for runtime in fleet.workers}, (
        "fixture broken: the workers rows are not the ones this fleet booted"
    )
    observed: dict[UUID, dict[datetime, _IdleBeatObservation]] = {
        runtime.worker_id: {} for runtime in fleet.workers
    }
    window_start: dict[str, int] = {}
    boundary_target: dict[str, int] = {}
    baseline_seen_at: dict[UUID, datetime] = {}
    waiting_boundary = True
    miss_baseline = heartbeat_misses()

    def _restart(misses: int) -> None:
        nonlocal miss_baseline, waiting_boundary
        for label, recorder in recorders.items():
            window_start[label] = len(recorder.beats)
            boundary_target[label] = len(recorder.beats) + 1
        for windows in observed.values():
            windows.clear()
        miss_baseline = misses
        waiting_boundary = True

    _restart(miss_baseline)
    sealed: _SettledIdleWindow | None = None

    async def _advanced() -> bool:
        nonlocal baseline_seen_at, sealed, waiting_boundary
        if waiting_boundary:
            if not all(
                len(recorders[label].beats) >= boundary_target[label] for label in recorders
            ):
                return False
            latest = await _worker_heartbeats(fleet)
            misses = heartbeat_misses()
            if misses != miss_baseline:
                _restart(misses)
                return False
            baseline_seen_at = {worker_id: seen_at for worker_id, (seen_at, _) in latest.items()}
            waiting_boundary = False
        else:
            latest = await _worker_heartbeats(fleet)
            misses = heartbeat_misses()
            if misses != miss_baseline:
                _restart(misses)
                return False

        completed = {label: recorder.beats[:-1] for label, recorder in recorders.items()}
        for label, completed_beats in completed.items():
            start = window_start[label]
            candidate = completed_beats[start : start + beats]
            if any(not _is_liveness_only(beat) for beat in candidate):
                _restart(misses)
                return False

        for worker_id, (seen_at, idle) in latest.items():
            if worker_id in observed and seen_at > baseline_seen_at[worker_id] and idle is not None:
                observed[worker_id][seen_at] = idle

        if all(len(completed[label]) >= window_start[label] + beats for label in recorders):
            sealed = _SettledIdleWindow(
                observed_idle={worker_id: dict(windows) for worker_id, windows in observed.items()},
                completed_beats={
                    label: list(completed[label][window_start[label] : window_start[label] + beats])
                    for label in recorders
                },
                heartbeat_misses=misses - miss_baseline,
            )
            return True
        return False

    await wait_for_condition(
        _advanced,
        description=f"{beats} consecutive liveness-only idle heartbeat beats on every worker",
        timeout=_IDLE_WINDOW_TIMEOUT,
        poll_interval=_HEARTBEAT_INTERVAL / 2,
    )
    assert sealed is not None
    return sealed


async def _loop_idle_window(
    fleet: _AssembledFleet, runtime: _WorkerRuntime
) -> asyncpg.Record | None:
    """The last ``loop_idle`` window a worker published in its row metadata."""
    return await fleet.conn.fetchrow(
        f"SELECT (metadata -> 'loop_idle' ->> 'samples')::int AS samples, "  # noqa: S608  # Why: schema is the fixture's generated identifier.
        "       (metadata -> 'loop_idle' ->> 'samples_parked')::int AS samples_parked, "
        "       (metadata -> 'loop_idle' ->> 'window_seconds')::float8 AS window_seconds, "
        "       (metadata -> 'loop_idle' ->> 'idle_fraction')::float8 AS idle_fraction "
        f'FROM "{fleet.schema}".workers WHERE id = $1',
        runtime.worker_id,
    )


async def test_idle_fleet_keeps_parked_follower_loops_healthy(
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An idle fleet parks its follower loops without tripping detector 2.

    Both workers keep beating for a window longer than the stale-loop budget,
    ``loop_idle`` describes that window from the idle heartbeats, and the
    follower - whose scheduled-wake and cron loops are parked, whose progress
    buffers are empty, and whose emit-capacity drain never entered its
    subscription - is still healthy: no registered loop is stale, and the
    leadership gate holds while the leader owns the one subscription it should.
    """
    reader = setup_meter(monkeypatch)
    async with _open_fleet(module_pg_schema) as fleet:
        leader = fleet.leader()
        follower = fleet.follower()
        for runtime in fleet.workers:
            assert_state_heartbeat_budget(runtime.deps)

        recorders = {
            runtime.label: _PerBeatStatementRecorder(runtime.deps.heartbeat_pool)
            for runtime in fleet.workers
        }
        for runtime in fleet.workers:
            runtime.deps.heartbeat_pool = recorders[runtime.label]  # type: ignore[assignment]  # Why: the proxy is a drop-in acquire() surface; the tick uses nothing else on a pool.

        window = await _await_settled_idle_window(
            fleet,
            recorders,
            beats=_IDLE_BEATS,
            heartbeat_misses=lambda: counter_value(reader, "taskq.heartbeat.misses"),
        )
        assert window.heartbeat_misses == 0, (
            f"the fleet recorded {window.heartbeat_misses} failed heartbeat ticks across the "
            "settled idle observation window"
        )

        for runtime in fleet.workers:
            completed_beats = window.completed_beats[runtime.label]
            assert len(completed_beats) == _IDLE_BEATS, (
                f"{runtime.label} recorded only {len(completed_beats)} completed heartbeat beats "
                f"across the {_IDLE_BEATS}-beat idle window"
            )
            assert all(_is_liveness_only(beat) for beat in completed_beats), (
                f"{runtime.label} ran non-liveness job DML on an idle heartbeat beat: "
                f"{[b for b in completed_beats if not _is_liveness_only(b)]}"
            )
            stale = runtime.deps.liveness.stale()
            assert stale == [], (
                f"{runtime.label} left these loops registered past their staleness budget while "
                f"parked: {stale}. A parked loop must un-register from detector 2; one that does "
                "not force-exits the worker a grace period later."
            )
            idle = await _loop_idle_window(fleet, runtime)
            assert idle is not None and idle["samples"] is not None, (
                f"{runtime.label} published no loop_idle window from its idle heartbeats"
            )
            assert idle["samples"] >= 1, (
                f"{runtime.label}'s latest loop_idle window covers {idle['samples']} watchdog "
                "samples: the heartbeat is not publishing the idle telemetry it drains"
            )
            assert idle["window_seconds"] > 0.0

            windows = window.observed_idle[runtime.worker_id]
            assert len(windows) >= _IDLE_BEATS // 2, (
                f"{runtime.label} published only {len(windows)} distinct loop_idle windows "
                f"across the {_IDLE_BEATS}-beat idle span"
            )
            assert all(w.samples >= 1 and w.window_seconds > 0.0 for w in windows.values()), (
                f"{runtime.label} published a degenerate loop_idle window: {list(windows.values())}"
            )
            total_samples = sum(w.samples for w in windows.values())
            total_parked = sum(w.samples_parked for w in windows.values())
            assert total_samples >= _IDLE_BEATS * 2, (
                f"{runtime.label}'s idle window accumulated only {total_samples} watchdog samples "
                f"across {len(windows)} beats"
            )
            assert total_parked >= 1, (
                f"{runtime.label}'s idle window never observed the loop thread parked: "
                "loop_idle is not describing an idle worker"
            )
            idle_fraction = total_parked / total_samples
            assert idle_fraction >= 0.5, (
                f"{runtime.label}'s aggregate idle_fraction is {idle_fraction:.3f} "
                f"({total_parked}/{total_samples} samples across {len(windows)} beats): "
                "an idle worker's loop thread is parked for most of the window"
            )

        leader_ages = leader.deps.liveness.ages()
        follower_ages = follower.deps.liveness.ages()
        for gated in ("leader.scheduled_wake", "leader.cron"):
            assert gated in leader_ages, f"the leader's {gated} loop is not ticking"
            assert gated not in follower_ages, (
                f"the follower still has {gated} registered: a parked leader-gated loop must "
                "drop its detector-2 registration for the duration of the park"
            )
        for runtime in fleet.workers:
            assert "progress_flush" not in runtime.deps.liveness.ages(), (
                f"{runtime.label} has a ticking progress_flush loop with no progress written: "
                "the flush loop must park on the buffer-write signal"
            )
            assert not runtime.deps.progress_buffers, (
                f"{runtime.label} holds progress buffers on an idle fleet"
            )

        assert follower.deps.is_leader.is_set() is False
        assert len(follower.backend._wf_emit_capacity_subscribers) == 0, (
            "the follower holds an emit-capacity subscription: registry membership is the "
            "leadership gate, and a subscribed follower would race the leader for the same "
            "pending intents"
        )
        assert len(leader.backend._wf_emit_capacity_subscribers) == 1, (
            "the leader is not holding its emit-capacity subscription"
        )


# ── the active transition ──────────────────────────────────────────────


async def _enqueue_scheduled(runtime: _WorkerRuntime, *, marker: str, delay: float = 1.0) -> JobId:
    """Enqueue a job only the leader's promotion sweep can make claimable."""
    job_id = JobId(new_uuid())
    await runtime.backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor=_ACTOR_FOR_QUEUE[runtime.queue],
            queue=runtime.queue,
            payload={"marker": marker},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=datetime.now(UTC) + timedelta(seconds=delay),
        )
    )
    return job_id


async def _job_status(fleet: _AssembledFleet, job_id: JobId) -> str | None:
    status = await fleet.conn.fetchval(
        f'SELECT status FROM "{fleet.schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is the fixture's generated identifier.
        job_id,
    )
    return None if status is None else str(status)


async def _job_has_status(fleet: _AssembledFleet, job_id: JobId, status: str) -> bool:
    return await _job_status(fleet, job_id) == status


async def _running_job_has_durable_progress(fleet: _AssembledFleet, job_id: JobId) -> bool:
    """The flush loop, not the later terminal flush, persisted the actor's progress."""
    row = await fleet.conn.fetchrow(
        f"SELECT status, progress_seq, progress_state ->> 'detail' AS detail "  # noqa: S608  # Why: schema is the fixture's generated identifier.
        f'FROM "{fleet.schema}".jobs WHERE id = $1',
        job_id,
    )
    return (
        row is not None
        and row["status"] == "running"
        and row["progress_seq"] > 0
        and row["detail"] == "halfway"
    )


async def _await_liveness_only_beats(recorder: _PerBeatStatementRecorder, count: int) -> None:
    """Wait until *count* consecutive beats issue only the liveness write.

    The owed-statement window closes on the beat whose reconcile runs a whole
    ``lock_lease`` past the last claim-side activity, so the wait is on the
    observed beats rather than on a sleep sized to that horizon.
    """
    await wait_for_condition(
        lambda: (
            len(recorder.beats) >= count
            and all(_is_liveness_only(beat) for beat in recorder.beats[-count:])
        ),
        description=f"{count} consecutive heartbeat beats that owe no job statements",
        timeout=60.0,
        poll_interval=0.1,
    )


async def test_scheduled_promotion_runs_its_queue_and_returns_the_worker_to_idle_skip(
    module_pg_schema: ModulePgSchema,
) -> None:
    """One promoted scheduled job, from wake to idle again.

    A job enqueued ``scheduled`` on ``alpha`` is invisible to dispatch until
    the leader's promotion sweep makes it pending and emits the per-queue wake.
    The alpha-scoped wake latch is set by that wake while the beta-scoped one
    is not; the job runs on the alpha worker, ``ctx.progress`` flushes its
    durable state, the heartbeat's job statements come back while the hold
    exists and are skipped again afterwards, and the claim-health snapshot
    reports the alpha queue.
    """
    global _alpha_job_release

    async with _open_fleet(module_pg_schema) as fleet:
        alpha = fleet.by_queue(_ALPHA_QUEUE)
        beta = fleet.by_queue(_BETA_QUEUE)

        recorder = _PerBeatStatementRecorder(alpha.deps.heartbeat_pool)
        alpha.deps.heartbeat_pool = recorder  # type: ignore[assignment]  # Why: the proxy is a drop-in acquire() surface; the tick uses nothing else on a pool.
        await _await_liveness_only_beats(recorder, 4)

        async with (
            alpha.backend.subscribe_wake(queues=[_ALPHA_QUEUE]) as alpha_wake,
            beta.backend.subscribe_wake(queues=[_BETA_QUEUE]) as beta_wake,
        ):
            _alpha_job_started.clear()
            release = asyncio.Event()
            _alpha_job_release = release
            try:
                job_id = await _enqueue_scheduled(alpha, marker="scheduled-alpha")
                await wait_for_condition(
                    alpha_wake.is_set,
                    description="the alpha-scoped wake from the scheduled promotion",
                    timeout=15.0,
                )
                await wait_for_condition(
                    _alpha_job_started.is_set,
                    description="the promoted alpha actor starting and reporting progress",
                    timeout=30.0,
                )
                assert await _job_has_status(fleet, job_id, "running")

                # Both observations precede the actor's release. The terminal
                # path's own pre-terminal flush therefore cannot counterfeit the
                # parked loop's wake, and post-completion reconciliation beats
                # cannot counterfeit active-job DML.
                await wait_for_condition(
                    lambda: _running_job_has_durable_progress(fleet, job_id),
                    description="the running job's progress reaching Postgres before completion",
                    timeout=15.0,
                    poll_interval=0.05,
                )
                held_from_beat = len(recorder.beats)
                await wait_for_condition(
                    lambda: len(recorder.beats) >= held_from_beat + 3,
                    description="two complete heartbeat transactions during the held job",
                    timeout=30.0,
                    poll_interval=0.1,
                )
                # A third acquire proves the preceding two ticks finished; the
                # recorder appends a beat when its connection is acquired.
                active_beats = recorder.beats[held_from_beat : held_from_beat + 2]
                assert all(not _is_liveness_only(beat) for beat in active_beats), (
                    "a heartbeat during the running job skipped its job statements: an active "
                    f"worker stopped renewing/observing what it holds ({active_beats})"
                )
                assert all(
                    any("cancel_phase" in statement for statement in beat) for beat in active_beats
                ), (
                    "a beat during the running job skipped the cancel poll: the job statements "
                    "are owed exactly while a hold exists"
                )
                assert not beta_wake.is_set(), (
                    "the scheduled promotion on queue alpha woke a subscriber scoped to queue "
                    "beta: the promotion must emit a per-queue wake, not a fleet-wide one"
                )
            finally:
                release.set()
                _alpha_job_release = None

            await wait_for_condition(
                lambda: _job_has_status(fleet, job_id, "succeeded"),
                description="the promoted alpha job reaching succeeded",
                timeout=30.0,
                poll_interval=0.05,
            )

        await _await_liveness_only_beats(recorder, 4)

        row = await fleet.conn.fetchrow(
            f"SELECT status, progress_seq, progress_state ->> 'detail' AS detail "  # noqa: S608  # Why: schema is the fixture's generated identifier.
            f'FROM "{fleet.schema}".jobs WHERE id = $1',
            job_id,
        )
        assert row is not None
        assert row["status"] == "succeeded"
        assert row["progress_seq"] > 0, "the progress flush never wrote a sequence"
        assert row["detail"] == "halfway", (
            f"the durable progress state is {row['detail']!r}: ctx.progress did not reach "
            "Postgres through the flush loop"
        )

        attempt_worker = await fleet.conn.fetchval(
            f'SELECT worker_id FROM "{fleet.schema}".job_attempts WHERE job_id = $1 '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "ORDER BY attempt DESC LIMIT 1",
            job_id,
        )
        assert attempt_worker == alpha.worker_id, (
            "the promoted job ran on a worker other than the queue alpha one"
        )

        health = claim_health_snapshot()
        assert _ALPHA_QUEUE in health, (
            f"the claim path recorded no latency for queue alpha: {sorted(health)}"
        )
        alpha_health = health[_ALPHA_QUEUE]
        assert alpha_health.p50_seconds > 0.0
        assert (
            0.0 < alpha_health.p50_seconds <= alpha_health.p95_seconds <= alpha_health.p99_seconds
        )
        assert alpha_health.claims_per_second > 0.0
        observed = list(claim_health_mod._observe_p99(None))  # pyright: ignore[reportPrivateUsage]
        assert {"queue": _ALPHA_QUEUE} in [observation.attributes for observation in observed], (
            "the claim-health gauge scrape carries no alpha data point"
        )


# ── failover ───────────────────────────────────────────────────────────


async def test_leader_shutdown_promotes_the_follower_and_keeps_scheduled_work_flowing(
    module_pg_schema: ModulePgSchema,
) -> None:
    """Shutting the leader down hands the role to the follower cleanly.

    The successor's leadership-gated loops start ticking and it enters the
    emit-capacity subscription; the retired worker releases every subscription
    it held, its workers row, and its leader registration; and a job scheduled
    after the handover is still promoted and executed - the scheduled-wake path
    belongs to whoever leads.
    """
    async with _open_fleet(module_pg_schema) as fleet:
        retiring = fleet.leader()
        survivor = fleet.follower()
        retiring_id = retiring.worker_id
        retiring_backend = retiring.backend
        retiring_deps = retiring.deps

        await fleet.stop(retiring)

        await wait_for_condition(
            survivor.deps.is_leader.is_set,
            description=f"the surviving {survivor.label} worker taking leadership",
            timeout=30.0,
        )

        async def _row_names_survivor() -> bool:
            holder = await fleet.conn.fetchval(
                f'SELECT worker_id FROM "{fleet.schema}".maintenance_leader LIMIT 1'  # noqa: S608  # Why: schema is the fixture's generated identifier.
            )
            return holder == survivor.worker_id

        await wait_for_condition(
            _row_names_survivor,
            description="the lease row naming the successor",
            poll_interval=0.05,
        )
        await wait_for_condition(
            lambda: len(survivor.backend._wf_emit_capacity_subscribers) == 1,
            description="the new leader entering its emit-capacity subscription",
            timeout=15.0,
        )
        await wait_for_condition(
            lambda: {"leader.scheduled_wake", "leader.cron"} <= set(survivor.deps.liveness.ages()),
            description="the new leader's scheduled-wake and cron loops registering liveness",
            timeout=15.0,
        )
        assert survivor.deps.liveness.stale() == []

        assert retiring_backend._wf_emit_capacity_subscribers == set(), (
            "the retired leader left an emit-capacity subscription behind"
        )
        assert retiring_backend._wake_subscribers == set(), (
            "the retired worker's producer wake subscription survived its shutdown"
        )
        assert retiring_backend._leader_wake_subscribers == set(), (
            "the retired leader's leadership-wake subscription survived its shutdown"
        )
        assert retiring_backend._cancel_subscribers == set(), (
            "the retired worker's cancel-wake subscription survived its shutdown"
        )
        assert all(leader._worker_id != retiring_id for leader in _active_leaders()), (
            "the retired worker's MaintenanceLeader stayed registered in _active_leaders"
        )
        assert retiring_deps.registered_worker_id is None, (
            "the retired worker did not clear its registration handle on shutdown"
        )

        async def _worker_row_gone() -> bool:
            rows = await fleet.conn.fetchval(
                f'SELECT count(*) FROM "{fleet.schema}".workers WHERE id = $1',  # noqa: S608  # Why: schema is the fixture's generated identifier.
                retiring_id,
            )
            return bool(rows == 0)

        await wait_for_condition(
            _worker_row_gone,
            description="the retired worker's row deleted",
            poll_interval=0.05,
        )

        job_id = await _enqueue_scheduled(survivor, marker="after-failover")
        await wait_for_condition(
            lambda: _job_has_status(fleet, job_id, "succeeded"),
            description="a scheduled job promoted by the new leader and executed",
            timeout=30.0,
            poll_interval=0.05,
        )
        attempt_worker = await fleet.conn.fetchval(
            f'SELECT worker_id FROM "{fleet.schema}".job_attempts WHERE job_id = $1 '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "ORDER BY attempt DESC LIMIT 1",
            job_id,
        )
        assert attempt_worker == survivor.worker_id


# ── workflow-enabled fleet ──────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class _RecordedSql:
    """One statement observed on a worker pool, tagged with its sweep iteration."""

    statement: str
    sweep_iteration: int | None
    task_name: str


class _SweepIterationObserver:
    """``LoopLiveness`` proxy that counts the sweep loop's own iterations.

    The production sweep loop ticks ``leader.sweep`` once per iteration before
    running its arms. Recording the tick task and count lets the statement
    recorder label statements issued by that exact coroutine, so the idle
    budget excludes the other leader loops that share the dispatcher pool.
    Drain batches re-tick the same liveness name, so per-iteration budget
    accounting is limited to idle windows; follower silence also covers drains.
    """

    def __init__(self, inner: LoopLiveness) -> None:
        self._inner = inner
        self._sweep_task: asyncio.Task[object] | None = None
        self._iteration = 0

    def tick(self, name: str, *, period: float) -> None:
        if name == "leader.sweep":
            task = asyncio.current_task()
            if task is not None:
                if self._sweep_task is not task:
                    self._sweep_task = task
                    self._iteration = 0
                self._iteration += 1
        self._inner.tick(name, period=period)

    def forget(self, name: str) -> None:
        self._inner.forget(name)

    def ages(self) -> dict[str, float]:
        return self._inner.ages()

    def stale(self) -> list[str]:
        return self._inner.stale()

    @property
    def iteration_count(self) -> int:
        return self._iteration

    def sweep_iteration(self, task: asyncio.Task[object] | None) -> int | None:
        if task is not None and task is self._sweep_task:
            return self._iteration
        return None

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


class _StatementRecorder:
    """Statements issued through one worker's dispatcher and worker pools."""

    def __init__(self, observer: _SweepIterationObserver) -> None:
        self._observer = observer
        self.records: list[_RecordedSql] = []

    def record(self, statement: str) -> None:
        task = asyncio.current_task()
        self.records.append(
            _RecordedSql(
                statement=statement,
                sweep_iteration=self._observer.sweep_iteration(task),
                task_name=task.get_name() if task is not None else "",
            )
        )


class _StatementRecordingPool:
    """Pool proxy recording every statement executed on its connections."""

    def __init__(self, inner: asyncpg.Pool, recorder: _StatementRecorder) -> None:
        self._inner = inner
        self._recorder = recorder

    @contextlib.asynccontextmanager
    async def acquire(self, **kwargs: object) -> AsyncGenerator[object, None]:
        async with self._inner.acquire(**kwargs) as conn:
            recorder = self._recorder

            class _Conn:
                async def execute(self, sql: str, *args: object) -> object:
                    recorder.record(sql)
                    return await conn.execute(sql, *args)

                async def fetch(self, sql: str, *args: object) -> object:
                    recorder.record(sql)
                    return await conn.fetch(sql, *args)

                async def fetchrow(self, sql: str, *args: object) -> object:
                    recorder.record(sql)
                    return await conn.fetchrow(sql, *args)

                async def fetchval(self, sql: str, *args: object) -> object:
                    recorder.record(sql)
                    return await conn.fetchval(sql, *args)

                async def executemany(self, sql: str, *args: object) -> object:
                    recorder.record(sql)
                    return await conn.executemany(sql, *args)

                def __getattr__(self, name: str) -> object:
                    return getattr(conn, name)

            yield _Conn()

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


@dataclass(slots=True)
class _SweepWatch:
    """A worker's sweep iteration observer and statement recorder."""

    runtime: _WorkerRuntime
    observer: _SweepIterationObserver
    recorder: _StatementRecorder

    def iteration_statements(self, iteration: int) -> list[_RecordedSql]:
        return [r for r in self.recorder.records if r.sweep_iteration == iteration]


def _watch_sweep_loop(runtime: _WorkerRuntime) -> _SweepWatch:
    """Observe the worker's real sweep loop and backend through pass-through
    liveness and pool proxies."""
    observer = _SweepIterationObserver(runtime.deps.liveness)
    recorder = _StatementRecorder(observer)
    runtime.deps.liveness = observer  # type: ignore[assignment]  # Why: the proxy delegates every attribute to the real registry.
    wrapped: set[int] = set()
    for attr in ("dispatcher_pool", "worker_pool"):
        pool = cast(asyncpg.Pool, getattr(runtime.deps, attr))
        if id(pool) in wrapped:
            continue
        wrapped.add(id(pool))
        setattr(runtime.deps, attr, _StatementRecordingPool(pool, recorder))
    return _SweepWatch(runtime=runtime, observer=observer, recorder=recorder)


async def _await_completed_sweep_iterations(
    watch: _SweepWatch, count: int, *, after: int
) -> list[int]:
    """Wait for *count* complete sweep iterations past *after* and return
    each iteration's statement count."""
    target = after + count
    await wait_for_condition(
        lambda: watch.observer.iteration_count > target,
        description=f"{count} completed sweep iterations past iteration {after}",
        timeout=(count + 2) * _SWEEP_INTERVAL + 30.0,
        poll_interval=0.05,
    )
    return [
        len(watch.iteration_statements(iteration)) for iteration in range(after + 1, target + 1)
    ]


def _hot_sweep_statement_count(watch: _SweepWatch, iteration: int) -> int:
    """Exclude a per-connection Timescale availability cache fill.

    The physical pool connection, not the sweep, owns that cache, so a cold
    checkout can add its one catalog probe to any otherwise identical tick.
    The unfiltered count still has its own budget assertion at every call site.
    """
    statements = watch.iteration_statements(iteration)
    cache_probes = sum(record.statement == _TIMESCALEDB_PRESENT_PROBE_SQL for record in statements)
    assert cache_probes <= 1, (
        f"sweep iteration {iteration} issued {cache_probes} Timescale availability probes"
    )
    return len(statements) - cache_probes


_WORKFLOW_RELATION_MARKERS = (
    "wf_outbox",
    "wf_signals",
    "wf_join_fire",
    "wf_step_ledger",
    "wf_edge",
    "wf_emit_capacity",
    "wf_emit_intent_rotation",
    "wf_node_progress",
    "wf_node_stream",
    "wf_step_cache",
    "wf_rootless_sweep_state",
)


def _references_workflow_relation(statement: str) -> bool:
    return any(marker in statement for marker in _WORKFLOW_RELATION_MARKERS)


def _assert_active_jobs_empty(runtime: _WorkerRuntime) -> None:
    active = runtime.deps.active_jobs
    assert active.all() == [], f"{runtime.label} still tracks active jobs: {active.all()}"
    assert active.count() == 0, f"{runtime.label} counts {active.count()} active jobs"
    assert active.intent_count() == 0, (
        f"{runtime.label} holds {active.intent_count()} claim intents"
    )
    assert active.queued_ids() == [], f"{runtime.label} still queues claims: {active.queued_ids()}"
    assert not runtime.deps.progress_buffers, (
        f"{runtime.label} still holds progress buffers: {runtime.deps.progress_buffers}"
    )


async def _assert_workflow_capable_workers(fleet: _AssembledFleet) -> None:
    rows = await fleet.conn.fetch(
        f"SELECT id, metadata ->> 'workflow_execution' AS workflow_execution "  # noqa: S608  # Why: schema is the fixture's generated identifier.
        f'FROM "{fleet.schema}".workers WHERE id = ANY($1::uuid[])',
        [runtime.worker_id for runtime in fleet.workers],
    )
    assert len(rows) == 2 and all(row["workflow_execution"] == "true" for row in rows), (
        f"the fleet did not boot as workflow-execution capable: {[dict(row) for row in rows]}"
    )


async def _seed_terminal_hook_roots(fleet: _AssembledFleet, count: int) -> list[JobId]:
    """Terminal roots carrying an unsettled run-level hook, stamped with
    the production binding template."""
    template = run_terminal_binding_template(_TERMINAL_EFFECT)
    roots: list[JobId] = []
    for index in range(count):
        flow_id = JobId(new_uuid())
        metadata = {
            "workflow": _WORKFLOW_NAME,
            "wf_on_terminal": template,
            "wf_on_terminal_pending": True,
        }
        await fleet.conn.execute(
            f'INSERT INTO "{fleet.schema}".jobs '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "(id, actor, queue, payload, max_attempts, retry_kind, status, step_key, "
            "idempotency_key, trace_id, metadata, run_epoch, attempt, finished_at) "
            f"VALUES ($1, 'wf', $2, '{{}}'::jsonb, 1, 'transient', "
            f"'succeeded'::\"{fleet.schema}\".job_status, '__flow__', $3, $4, $5::jsonb, "
            "1, 1, clock_timestamp())",
            flow_id,
            _WORKFLOW_QUEUE,
            f"wf-hook-{index}-{flow_id}",
            f"trace-{flow_id}",
            json.dumps(metadata),
        )
        roots.append(flow_id)
    return roots


async def _seed_dead_run_slots(fleet: _AssembledFleet, count: int) -> str:
    """Run-coupled reservation holds whose owning root is absent."""
    bucket = f"assembly-run-slots-{new_uuid().hex[:12]}"
    await fleet.conn.executemany(
        f'INSERT INTO "{fleet.schema}".reservation_slots '  # noqa: S608  # Why: schema is the fixture's generated identifier.
        "(bucket_name, slot_index, job_id, acquired_at) "
        "VALUES ($1, $2, $3, clock_timestamp())",
        [(bucket, index, JobId(new_uuid())) for index in range(count)],
    )
    return bucket


async def _seed_expired_signals(fleet: _AssembledFleet, count: int) -> list[JobId]:
    """Expired human holds the signal sweep abandons in bounded batches."""
    rows: list[tuple[UUID, UUID, str, str, str]] = []
    for index in range(count):
        rows.append(
            (
                new_uuid(),
                new_uuid(),
                f"held-node-{index}",
                f"approval-{index}",
                f"call-{index}",
            )
        )
    await fleet.conn.executemany(
        f'INSERT INTO "{fleet.schema}".wf_signals '  # noqa: S608  # Why: schema is the fixture's generated identifier.
        "(id, workflow_id, node_key, signal_name, hold_epoch, call_id, status, expires_at) "
        "VALUES ($1, $2, $3, $4, 1, $5, 'held', clock_timestamp() - interval '1 minute')",
        rows,
    )
    return [JobId(row[0]) for row in rows]


async def _workflow_sweep_drain_state(
    fleet: _AssembledFleet,
    roots: list[JobId],
    bucket: str,
    signals: list[JobId],
) -> tuple[int, int, int, int, int]:
    row = await fleet.conn.fetchrow(
        f"SELECT "  # noqa: S608  # Why: schema is the fixture's generated identifier.
        f'(SELECT count(*) FROM "{fleet.schema}".jobs '
        " WHERE id = ANY($1::uuid[]) "
        "   AND metadata @> '{\"wf_on_terminal_pending\": true}'::jsonb)::int AS pending_roots, "
        f'(SELECT count(*) FROM "{fleet.schema}".wf_outbox '
        " WHERE flow_id = ANY($1::uuid[]) AND NOT delivered)::int AS undelivered_outbox, "
        f'(SELECT count(*) FROM "{fleet.schema}".jobs '
        " WHERE queue = $2 AND step_key = '__flow__.on_terminal' "
        "   AND (metadata->>'flow_id')::uuid = ANY($1::uuid[]))::int AS hook_jobs, "
        f'(SELECT count(*) FROM "{fleet.schema}".reservation_slots '
        " WHERE bucket_name = $3 AND job_id IS NOT NULL)::int AS held_slots, "
        f'(SELECT count(*) FROM "{fleet.schema}".wf_signals '
        " WHERE id = ANY($4::uuid[]) AND status <> 'abandoned')::int AS open_signals",
        roots,
        _WORKFLOW_QUEUE,
        bucket,
        signals,
    )
    assert row is not None
    return (
        int(row["pending_roots"]),
        int(row["undelivered_outbox"]),
        int(row["hook_jobs"]),
        int(row["held_slots"]),
        int(row["open_signals"]),
    )


async def _committed_batch_sizes(
    conn: asyncpg.Connection, statement: str, *args: object
) -> list[int]:
    """Group rows mutated by the same committed transaction by xmin."""
    rows = await conn.fetch(statement, *args)
    counts: dict[str, int] = {}
    for row in rows:
        xid = str(row["xid"])
        counts[xid] = counts.get(xid, 0) + 1
    return sorted(counts.values())


async def test_workflow_enabled_fleet_stays_quiet_and_drains_sweeps_in_bounded_batches(
    module_pg_schema: ModulePgSchema,
) -> None:
    """A workflow-enabled fleet keeps the idle contract and drains its sweeps.

    The workflow app is registered before boot so both workers stamp
    ``workflow_execution=true`` and the leader runs every workflow sweep arm.
    The scenario observes the real production objects through pass-through
    statement and liveness proxies: the follower sweep loop issues no workflow
    query, the idle leader's per-iteration statement count stays inside a tight
    bound, one scheduled job wakes the alpha worker and returns the fleet to
    that baseline, and bounded workflow backlogs commit in configured batches
    while every internal registry returns to empty after the drain and shutdown.
    """
    global _alpha_job_release

    workflow_app = _register_workflow_app()
    assert _WORKFLOW_NAME in workflow_app.workflow_names()
    async with _open_fleet(
        module_pg_schema,
        settings_overrides={
            "workflows_enabled": "true",
            "event_writer_batch_size": str(_WORKFLOW_BATCH_SIZE),
        },
    ) as fleet:
        leader = fleet.leader()
        follower = fleet.follower()
        alpha = fleet.by_queue(_ALPHA_QUEUE)
        beta = fleet.by_queue(_BETA_QUEUE)
        await _assert_workflow_capable_workers(fleet)

        leader_watch = _watch_sweep_loop(leader)
        follower_watch = _watch_sweep_loop(follower)

        # Warm past the cadence-gated first tick, then sample two complete idle
        # sweep iterations and require the leader to hold one steady statement
        # count inside the budget.
        await _await_completed_sweep_iterations(leader_watch, _IDLE_SWEEP_ITERATIONS, after=0)
        baseline_after = leader_watch.observer.iteration_count
        baseline_counts = await _await_completed_sweep_iterations(
            leader_watch, _IDLE_SWEEP_ITERATIONS, after=baseline_after
        )
        baseline_hot_counts = [
            _hot_sweep_statement_count(leader_watch, iteration)
            for iteration in range(baseline_after + 1, baseline_after + _IDLE_SWEEP_ITERATIONS + 1)
        ]
        assert len(set(baseline_hot_counts)) == 1, (
            f"the idle leader did not settle on one steady hot-statement count across "
            f"{_IDLE_SWEEP_ITERATIONS} iterations: raw={baseline_counts} hot={baseline_hot_counts}"
        )
        assert 0 < baseline_hot_counts[0] <= _IDLE_SWEEP_STATEMENT_BUDGET, (
            f"the idle leader hot-statement baseline must be positive and within the "
            f"{_IDLE_SWEEP_STATEMENT_BUDGET}-statement budget: "
            f"raw={baseline_counts} hot={baseline_hot_counts}"
        )
        assert all(count <= _IDLE_SWEEP_STATEMENT_BUDGET for count in baseline_counts), (
            f"an idle leader sweep iteration exceeded the {_IDLE_SWEEP_STATEMENT_BUDGET}-statement "
            f"budget: raw={baseline_counts} hot={baseline_hot_counts}"
        )

        follower_after = follower_watch.observer.iteration_count
        follower_idle_counts = await _await_completed_sweep_iterations(
            follower_watch, _IDLE_SWEEP_ITERATIONS, after=follower_after
        )
        assert follower_idle_counts == [0] * _IDLE_SWEEP_ITERATIONS, (
            f"the follower sweep loop executed statements while idle: {follower_idle_counts}"
        )

        for runtime in fleet.workers:
            assert "progress_flush" not in runtime.deps.liveness.ages(), (
                f"{runtime.label} has an idle parked progress_flush loop registered in liveness"
            )
            _assert_active_jobs_empty(runtime)
        assert len(follower.backend._wf_emit_capacity_subscribers) == 0
        assert len(leader.backend._wf_emit_capacity_subscribers) == 1

        # Single-item wake: one scheduled alpha job runs, flushes its progress,
        # and returns the fleet to the same idle sweep baseline.
        heartbeat_recorder = _PerBeatStatementRecorder(alpha.deps.heartbeat_pool)
        alpha.deps.heartbeat_pool = heartbeat_recorder  # type: ignore[assignment]  # Why: the proxy delegates every call to the real pool.
        release = asyncio.Event()
        try:
            async with (
                alpha.backend.subscribe_wake(queues=[_ALPHA_QUEUE]) as alpha_wake,
                beta.backend.subscribe_wake(queues=[_BETA_QUEUE]) as beta_wake,
            ):
                _alpha_job_started.clear()
                _alpha_job_release = release
                job_id = await _enqueue_scheduled(alpha, marker="workflow-fleet-wake")
                await wait_for_condition(
                    alpha_wake.is_set,
                    description="the alpha-scoped wake from the scheduled promotion",
                    timeout=15.0,
                )
                await wait_for_condition(
                    _alpha_job_started.is_set,
                    description="the single scheduled alpha job starting",
                    timeout=30.0,
                )
                await wait_for_condition(
                    lambda: _running_job_has_durable_progress(fleet, job_id),
                    description="the wake job's progress reaching Postgres",
                    timeout=15.0,
                    poll_interval=0.05,
                )
                assert not beta_wake.is_set()
                release.set()
                _alpha_job_release = None
                await wait_for_condition(
                    lambda: _job_has_status(fleet, job_id, "succeeded"),
                    description="the wake job reaching succeeded",
                    timeout=30.0,
                    poll_interval=0.05,
                )
        finally:
            release.set()
            _alpha_job_release = None

        await wait_for_condition(
            lambda: all(
                not runtime.deps.progress_buffers
                and "progress_flush" not in runtime.deps.liveness.ages()
                for runtime in fleet.workers
            ),
            description="progress_flush parking again with empty buffers after the wake job",
            timeout=15.0,
        )
        await _await_liveness_only_beats(heartbeat_recorder, 3)

        # Allow one transitional iteration for the finished job's ledger rows to
        # leave the sweep window, then require two consecutive iterations at the
        # pre-wake hot-statement baseline. Per-connection cache fills are
        # excluded only from this equality check; every raw count stays bounded.
        recovery_after = leader_watch.observer.iteration_count
        recovery_counts = await _await_completed_sweep_iterations(
            leader_watch, _IDLE_SWEEP_ITERATIONS + 1, after=recovery_after
        )
        recovery_hot_counts = [
            _hot_sweep_statement_count(leader_watch, iteration)
            for iteration in range(recovery_after + 1, recovery_after + 4)
        ]
        assert all(count <= _IDLE_SWEEP_STATEMENT_BUDGET for count in recovery_counts), (
            f"the leader exceeded its idle statement budget after the wake: {recovery_counts}"
        )
        assert recovery_hot_counts[1:] == baseline_hot_counts, (
            f"the leader did not return to its idle hot-statement baseline after the wake: "
            f"baseline={baseline_hot_counts} recovered={recovery_hot_counts}; "
            f"raw={recovery_counts}"
        )
        follower_recovery_after = follower_watch.observer.iteration_count
        follower_recovery_counts = await _await_completed_sweep_iterations(
            follower_watch, _IDLE_SWEEP_ITERATIONS, after=follower_recovery_after
        )
        assert follower_recovery_counts == [0] * _IDLE_SWEEP_ITERATIONS
        for runtime in fleet.workers:
            _assert_active_jobs_empty(runtime)

        # Seed all four workflow sweep populations at once and let the real
        # leader sweeps drain them into bounded committed batches.
        roots = await _seed_terminal_hook_roots(fleet, _WORKFLOW_BATCH_ROWS)
        bucket = await _seed_dead_run_slots(fleet, _WORKFLOW_BATCH_ROWS)
        signals = await _seed_expired_signals(fleet, _EXPIRED_SIGNAL_ROWS)

        async def _drained() -> bool:
            (
                pending_roots,
                undelivered,
                hook_jobs,
                held_slots,
                open_signals,
            ) = await _workflow_sweep_drain_state(fleet, roots, bucket, signals)
            return (
                pending_roots == 0
                and undelivered == 0
                and hook_jobs == _WORKFLOW_BATCH_ROWS
                and held_slots == 0
                and open_signals == 0
            )

        await wait_for_condition(
            _drained,
            description="all workflow sweep backlogs drained",
            timeout=60.0,
            poll_interval=0.05,
        )

        root_batches = await _committed_batch_sizes(
            fleet.conn,
            f'SELECT xmin::text AS xid FROM "{fleet.schema}".jobs WHERE id = ANY($1::uuid[])',  # noqa: S608  # Why: schema is the fixture's generated identifier.
            roots,
        )
        outbox_batches = await _committed_batch_sizes(
            fleet.conn,
            f'SELECT xmin::text AS xid FROM "{fleet.schema}".wf_outbox '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "WHERE flow_id = ANY($1::uuid[])",
            roots,
        )
        hook_job_batches = await _committed_batch_sizes(
            fleet.conn,
            f'SELECT xmin::text AS xid FROM "{fleet.schema}".jobs '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "WHERE queue = $2 AND step_key = '__flow__.on_terminal' "
            "  AND (metadata->>'flow_id')::uuid = ANY($1::uuid[])",
            roots,
            _WORKFLOW_QUEUE,
        )
        slot_batches = await _committed_batch_sizes(
            fleet.conn,
            f'SELECT xmin::text AS xid FROM "{fleet.schema}".reservation_slots '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "WHERE bucket_name = $1",
            bucket,
        )
        signal_batches = await _committed_batch_sizes(
            fleet.conn,
            f'SELECT xmin::text AS xid FROM "{fleet.schema}".wf_signals '  # noqa: S608  # Why: schema is the fixture's generated identifier.
            "WHERE id = ANY($1::uuid[])",
            signals,
        )
        expected_settle_batches = [
            _WORKFLOW_BATCH_ROWS - 2 * _WORKFLOW_BATCH_SIZE,
            _WORKFLOW_BATCH_SIZE,
            _WORKFLOW_BATCH_SIZE,
        ]
        assert root_batches == expected_settle_batches, (
            f"wf_on_terminal committed {root_batches} row mutations per batch, not "
            f"{expected_settle_batches}"
        )
        assert outbox_batches == expected_settle_batches, (
            f"wf_outbox delivered {outbox_batches} rows per committed batch, not "
            f"{expected_settle_batches}"
        )
        assert hook_job_batches == expected_settle_batches, (
            f"wf_outbox materialized {hook_job_batches} hook jobs per committed batch, not "
            f"{expected_settle_batches}"
        )
        assert slot_batches == expected_settle_batches, (
            f"wf_run_reservation_reclaim freed {slot_batches} slots per committed batch, not "
            f"{expected_settle_batches}"
        )
        assert signal_batches == [
            _EXPIRED_SIGNAL_ROWS - _SIGNAL_SWEEP_BATCH_SIZE,
            _SIGNAL_SWEEP_BATCH_SIZE,
        ], (
            f"wf_signals abandoned {signal_batches} holds per committed batch, not "
            f"[1, {_SIGNAL_SWEEP_BATCH_SIZE}]"
        )

        for runtime in fleet.workers:
            _assert_active_jobs_empty(runtime)
        assert follower_watch.recorder.records, (
            "the follower pool recorder observed no statements, so its sweep-silence proof "
            "did not verify a working observation channel"
        )
        follower_sweep_statements = [
            record
            for record in follower_watch.recorder.records
            if record.sweep_iteration is not None
        ]
        assert follower_sweep_statements == [], (
            "the follower sweep loop executed statements while a leader was active: "
            f"{follower_sweep_statements}"
        )
        follower_workflow_statements = [
            record.statement
            for record in follower_watch.recorder.records
            if _references_workflow_relation(record.statement)
        ]
        assert follower_workflow_statements == [], (
            "the follower executed workflow sweep queries: "
            f"{[statement[:160] for statement in follower_workflow_statements]}"
        )

        retired = [
            (runtime, runtime.backend, runtime.deps, runtime.worker_id) for runtime in fleet.workers
        ]
        for runtime in list(fleet.workers):
            await fleet.stop(runtime)
        retired_ids = {worker_id for _, _, _, worker_id in retired}
        for runtime, backend, deps, _worker_id in retired:
            assert backend._wf_emit_capacity_subscribers == set(), (
                f"{runtime.label} left its emit-capacity subscription behind"
            )
            assert backend._wake_subscribers == set(), (
                f"{runtime.label} left a dispatch wake subscription behind"
            )
            assert backend._leader_wake_subscribers == set(), (
                f"{runtime.label} left a leadership wake subscription behind"
            )
            assert backend._cancel_subscribers == set(), (
                f"{runtime.label} left a cancel wake subscription behind"
            )
            assert backend._queue_control_subscribers == set(), (
                f"{runtime.label} left a queue-control subscription behind"
            )
            assert deps.registered_worker_id is None, (
                f"{runtime.label} did not clear its registration handle on shutdown"
            )
            _assert_active_jobs_empty(runtime)
        remaining_workers = await fleet.conn.fetchval(
            f'SELECT count(*) FROM "{fleet.schema}".workers WHERE id = ANY($1::uuid[])',  # noqa: S608  # Why: schema is the fixture's generated identifier.
            list(retired_ids),
        )
        assert remaining_workers == 0, (
            f"stopped workers left {remaining_workers} rows behind in workers"
        )
        assert all(leader._worker_id not in retired_ids for leader in _active_leaders()), (
            "a retired worker's MaintenanceLeader stayed registered in _active_leaders"
        )

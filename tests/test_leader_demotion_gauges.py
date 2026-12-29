"""Leader-only gauges must stop exporting when this process loses leadership.

``taskq.queue.depth``, ``taskq.queue.live_workers``,
``taskq.queue.utilization``, ``taskq.queue.paused``,
``taskq.queue.paused_age_seconds``, ``taskq.reservation.slots_used`` and
``taskq.jobs.stranded`` are populated only by the elected leader's sweep
loops, and ``taskq.maintenance_leader.lease_expires_in_seconds`` is stamped
only by the pod holding the leader lease.  A demoted worker that keeps its
last cached values exports numbers it no longer has any authority over --
and it exports them during a failover, which is precisely when an operator
is reading the dashboard.

``taskq.queue.live_workers`` and ``taskq.queue.utilization`` join the list
with the depth gauge: the utilization ratio is computed FROM the
live-workers read (its denominator's factor), so a demoted process
exporting a stale ratio asserts a capacity pairing it stopped sampling --
the exact stale-authority shape this file exists to forbid.

The dead-letter pair (``taskq.jobs.dead_letter_depth`` and
``taskq.jobs.dead_letter_oldest_age_seconds``) joins for the same reason:
both are the leader's own reads of the episode table, so a demoted pod that
kept them would report a frozen triage backlog -- and a frozen age that
stops growing exactly when an operator needs it to.

"Cleared" here means ABSENT, not zero: an observable gauge whose callback
yields nothing produces no data point, so the collector marks the series
stale and the new leader's series is the only one answering.  Exporting a
zero would instead be an active assertion that the queue is empty, which
silences ``queue_depth > N`` alerts and corrupts any ``sum``/``min``
aggregation across pods.
"""

import asyncio
from collections.abc import AsyncGenerator, Iterator
from types import SimpleNamespace
from typing import cast

import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint

import taskq.obs as obs_mod
import taskq.obs._otel as otel_mod
from taskq._ids import new_uuid
from taskq.backend._protocol import Backend
from taskq.backend.clock import SystemClock
from taskq.testing.assertions import wait_for
from taskq.testing.otel import collect_metrics, setup_meter
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.deps import LeaderFlag
from taskq.worker.leader import MaintenanceLeader
from tests._leader_stub_deps import stub_deps
from tests.test_leader import FakeConn

_LEADER_ONLY_GAUGES: tuple[str, ...] = (
    "taskq.queue.depth",
    "taskq.queue.depth_by_status",
    "taskq.queue.live_workers",
    "taskq.queue.utilization",
    "taskq.queue.paused",
    "taskq.queue.paused_age_seconds",
    "taskq.jobs.cancel_pending",
    "taskq.reservation.slots_used",
    "taskq.queue.partition_active_count",
    "taskq.queue.partition_saturated_count",
    "taskq.queue.partition_held_slots",
    "taskq.reservation.run_holds",
    "taskq.reservation.oldest_reclaimable_run_hold_seconds",
    "taskq.jobs.stranded",
    "taskq.jobs.dead_letter_depth",
    "taskq.jobs.dead_letter_oldest_age_seconds",
    "taskq.jobs.dead_letter_prune_backlog",
    "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds",
    "taskq.maintenance_leader.lease_expires_in_seconds",
    "taskq.cron.disabled_schedules",
    "taskq.cron.failure_disabled_schedules",
    "taskq.wf_progress_nodes_total",
)


def _isolated_leader_gauges(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """Re-create the leader-only observable gauges from their production specs."""
    otel_mod.set_otel_enabled(True)
    return setup_meter(monkeypatch, extra_instruments=_LEADER_ONLY_GAUGES)


def _points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == name:
            return [p for p in metric.data.data_points if isinstance(p, NumberDataPoint)]
    return []


class _DeadConn:
    """A leader-monitor connection whose liveness probe always fails."""

    def is_closed(self) -> bool:
        return False

    async def fetchval(self, *_args: object, **_kwargs: object) -> object:
        raise ConnectionResetError("leader monitor connection died")

    async def close(self) -> None:
        return None


def _leader(is_leader: LeaderFlag) -> MaintenanceLeader:
    deps = stub_deps(
        SimpleNamespace(
            liveness=LoopLiveness(),
            is_leader=is_leader,
            leader_conn=None,
            owns_leader_conn=False,
            settings=SimpleNamespace(schema_name="taskq", dispatcher_command_timeout=2.5),
        ),
    )
    return MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )


@pytest.fixture(autouse=True)
def _reset_leader_caches() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    yield None
    obs_mod.update_queue_depth_cache({})
    obs_mod.update_queue_live_workers_cache({})
    obs_mod.update_queue_utilization_cache({})
    obs_mod.update_queue_paused_cache({})
    obs_mod.update_queue_paused_age_cache({})
    obs_mod.update_reservation_slots_cache({})
    obs_mod.update_queue_partition_cache({})
    obs_mod.update_run_reservations_cache(live=0, reclaimable=0, oldest_reclaimable_age_seconds=0.0)
    obs_mod.update_stranded_jobs_cache({})
    obs_mod.update_dead_letter_cache(None, None)
    obs_mod.update_dead_letter_prune_backlog_cache(None, None)
    otel_mod.clear_leader_lease_expires_in_seconds()
    otel_mod.clear_disabled_schedules_count()
    obs_mod.update_wf_progress_cache({})


async def test_leader_only_gauges_are_absent_after_demotion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failover: the watchdog probe fails, leadership is lost, and this
    process must stop exporting the leader-only series entirely."""
    reader = _isolated_leader_gauges(monkeypatch)

    obs_mod.update_queue_depth_cache({"default": 7})
    obs_mod.update_queue_live_workers_cache({"default": 2})
    obs_mod.update_queue_utilization_cache({"default": 3.5})
    obs_mod.update_queue_paused_cache({"default": 1})
    obs_mod.update_queue_paused_age_cache({"default": 45.0})
    obs_mod.update_reservation_slots_cache({"bucket_a": 3})
    obs_mod.update_queue_partition_cache(
        {
            "bookings": obs_mod.QueuePartitionSample(
                active_partitions=2, saturated_partitions=1, held_slots=5
            )
        }
    )
    obs_mod.update_run_reservations_cache(
        live=2, reclaimable=1, oldest_reclaimable_age_seconds=45.0
    )
    obs_mod.update_stranded_jobs_cache({("ghost_actor", "no_actor_config"): 2})
    obs_mod.update_dead_letter_cache(4, 90.0)
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 2, "unverified": 1}, 3_600.0)
    obs_mod.record_leader_lease_expires_in_seconds("w1", 30.0)
    obs_mod.update_disabled_schedules_count(3)
    obs_mod.update_failure_disabled_schedules_count(1)
    obs_mod.update_wf_progress_cache({("demo_wf", "blocked"): 1})

    # Sanity: while leading, the values are exported.
    assert [p.value for p in _points(reader, "taskq.queue.depth")] == [7]
    assert [p.value for p in _points(reader, "taskq.queue.live_workers")] == [2]
    assert [p.value for p in _points(reader, "taskq.queue.utilization")] == [3.5]
    assert [p.value for p in _points(reader, "taskq.queue.paused")] == [1]
    assert [p.value for p in _points(reader, "taskq.queue.paused_age_seconds")] == [45.0]
    assert [p.value for p in _points(reader, "taskq.reservation.slots_used")] == [3]
    assert [p.value for p in _points(reader, "taskq.queue.partition_active_count")] == [2]
    assert [p.value for p in _points(reader, "taskq.queue.partition_saturated_count")] == [1]
    assert [p.value for p in _points(reader, "taskq.queue.partition_held_slots")] == [5]
    assert sorted(p.value for p in _points(reader, "taskq.reservation.run_holds")) == [1, 2]
    assert [
        p.value for p in _points(reader, "taskq.reservation.oldest_reclaimable_run_hold_seconds")
    ] == [45.0]
    assert [p.value for p in _points(reader, "taskq.jobs.stranded")] == [2]
    assert [p.value for p in _points(reader, "taskq.jobs.dead_letter_depth")] == [4]
    assert [p.value for p in _points(reader, "taskq.jobs.dead_letter_oldest_age_seconds")] == [90.0]
    assert sorted(p.value for p in _points(reader, "taskq.jobs.dead_letter_prune_backlog")) == [
        1,
        2,
    ]
    assert [
        p.value for p in _points(reader, "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds")
    ] == [3_600.0]
    assert [
        p.value for p in _points(reader, "taskq.maintenance_leader.lease_expires_in_seconds")
    ] == [30.0]
    assert [p.value for p in _points(reader, "taskq.cron.disabled_schedules")] == [3]
    assert [p.value for p in _points(reader, "taskq.cron.failure_disabled_schedules")] == [1]
    assert [p.value for p in _points(reader, "taskq.wf_progress_nodes_total")] == [1]

    is_leader = LeaderFlag()
    is_leader.set()
    leader = _leader(is_leader)
    leader._leader_monitor_conn = cast("object", _DeadConn())  # type: ignore[assignment]  # Why: test double for the leader-monitor conn; only fetchval/is_closed/close are exercised.

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._watchdog_loop(shutdown))  # pyright: ignore[reportPrivateUsage]  # Why: the watchdog loop is the demotion path under test.
    try:
        await asyncio.wait_for(is_leader.demoted.wait(), timeout=5.0)
    finally:
        shutdown.set()
        is_leader.set()
        await asyncio.wait_for(task, timeout=5.0)

    for name in _LEADER_ONLY_GAUGES:
        assert _points(reader, name) == [], (
            f"{name} still exported after demotion: "
            f"{[(p.attributes, p.value) for p in _points(reader, name)]}"
        )


async def test_demoted_cron_tick_does_not_republish_disabled_schedule_gauges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An in-flight cron tick whose leadership ends before commit must not
    republish disabled-schedule gauges after ``_demote`` cleared them."""
    from datetime import UTC, datetime

    from taskq.settings import WorkerSettings
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.worker.cron_loop import tick_cron

    reader = _isolated_leader_gauges(monkeypatch)
    leading = True
    schedule_id = new_uuid()
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    class _DemotingTickConn:
        def get_server_pid(self) -> int:
            raise AttributeError("no LISTEN on stub")

        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            nonlocal leading
            if "pg_try_advisory_xact_lock" in sql:
                return [{"got": True}]
            if "actor_config" in sql:
                return []
            if "consecutive_failures = s.consecutive_failures + 1" in sql:
                return [
                    {
                        "id": schedule_id,
                        "consecutive_failures": 3,
                        "enabled": False,
                        "auto_disabled": True,
                    }
                ]
            if "AS failure_disabled_count" in sql:
                # Leadership drops while the tick is still finishing its SQL
                # phase, before its commit emission runs.
                leading = False
                otel_mod.clear_disabled_schedules_count()
                return [{"disabled_count": 1, "failure_disabled_count": 1}]
            if "cron_schedules" in sql:
                return [
                    {
                        "server_now": now,
                        "id": schedule_id,
                        "actor": "missing_actor",
                        "cron_expr": "0 * * * *",
                        "timezone": "UTC",
                        "dst_strategy": "skip",
                        # Every column the tick's due SELECT names: the planner
                        # subscripts them, so a row double that omits one is
                        # not a row.
                        "overlap_policy": "allow",
                        "payload_factory": None,
                        "metadata": {},
                        "last_fired_at": None,
                        "consecutive_failures": 2,
                        "next_fire_at": now,
                        "identity_key": None,
                    }
                ]
            return []

        async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
            if "jsonb_object_agg" in sql:
                return {"totals": "{}"}
            raise AssertionError(f"unexpected fetchrow: {sql}")

    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": "postgresql://taskq:taskq@localhost:5432/taskq"},
        validate=False,
    )
    fired = await tick_cron(
        _DemotingTickConn(),  # type: ignore[arg-type]  # Why: minimal asyncpg connection double for demotion-race unit test.
        settings,
        as_backend(FakeBackend()),
        "taskq",
        new_uuid(),
        is_leader=lambda: leading,
    )
    assert fired == 0
    assert _points(reader, "taskq.cron.disabled_schedules") == []
    assert _points(reader, "taskq.cron.failure_disabled_schedules") == []


@pytest.mark.parametrize(
    ("mid_tick_transition", "expected_disabled", "expected_failure_disabled"),
    [
        ("renew", [2], [1]),
        ("demote", [], []),
        ("demote_and_reelect", [], []),
    ],
    ids=["lease_renewal_publishes", "demotion_suppresses", "reelection_new_term_suppresses"],
)
async def test_maintenance_leader_cron_loop_fences_disabled_gauges_on_elected_at(
    monkeypatch: pytest.MonkeyPatch,
    mid_tick_transition: str,
    expected_disabled: list[int],
    expected_failure_disabled: list[int],
) -> None:
    """``MaintenanceLeader._cron_loop`` fences post-commit disabled-schedule
    gauge publication on stable ``LeaderTerm.elected_at`` rather than object
    identity: routine lease renewals keep publishing immediately, while
    demotion or a subsequent re-election term blocks stale republish."""
    import contextlib
    from datetime import UTC, datetime, timedelta

    from taskq.settings import WorkerSettings
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.worker.deps import LeaderTerm

    reader = _isolated_leader_gauges(monkeypatch)
    schedule_id = new_uuid()
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    initial_elected_at = datetime(2026, 6, 1, 11, 55, tzinfo=UTC)
    loop_now = asyncio.get_running_loop().time()

    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": "postgresql://taskq:taskq@localhost:5432/taskq"},
        validate=False,
    )
    is_leader = LeaderFlag()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=LoopLiveness(),
            is_leader=is_leader,
            leader_conn=None,
            owns_leader_conn=False,
            settings=settings,
        ),
        term=LeaderTerm(elected_at=initial_elected_at, trusted_until=loop_now + 60.0),
    )
    leader = MaintenanceLeader(deps, new_uuid(), as_backend(FakeBackend()), clock=SystemClock())
    shutdown = asyncio.Event()

    class _CronLoopConn:
        def get_server_pid(self) -> int:
            raise AttributeError("no LISTEN on stub")

        def is_closed(self) -> bool:
            return False

        def is_in_transaction(self) -> bool:
            return False

        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncGenerator[object]:
            yield self

        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            if "pg_try_advisory_xact_lock" in sql:
                return [{"got": True}]
            if "actor_config" in sql:
                return []
            if "consecutive_failures = s.consecutive_failures + 1" in sql:
                return [
                    {
                        "id": schedule_id,
                        "consecutive_failures": 3,
                        "enabled": False,
                        "auto_disabled": True,
                    }
                ]
            if "AS failure_disabled_count" in sql:
                if mid_tick_transition == "renew":
                    # Routine lease renewal installs a fresh LeaderTerm instance
                    # carrying the same elected_at and an extended trust window.
                    deps.leader_term = LeaderTerm(
                        elected_at=initial_elected_at,
                        trusted_until=asyncio.get_running_loop().time() + 120.0,
                    )
                elif mid_tick_transition == "demote":
                    leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-tick.
                elif mid_tick_transition == "demote_and_reelect":
                    leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising demotion followed by re-election under a distinct term.
                    deps.leader_term = LeaderTerm(
                        elected_at=initial_elected_at + timedelta(seconds=10),
                        trusted_until=asyncio.get_running_loop().time() + 120.0,
                    )
                    is_leader.set()
                shutdown.set()
                return [{"disabled_count": 2, "failure_disabled_count": 1}]
            if "cron_schedules" in sql:
                return [
                    {
                        "server_now": now,
                        "id": schedule_id,
                        "actor": "missing_actor",
                        "cron_expr": "0 * * * *",
                        "timezone": "UTC",
                        "dst_strategy": "skip",
                        # Every column the tick's due SELECT names: the planner
                        # subscripts them, so a row double that omits one is
                        # not a row.
                        "overlap_policy": "allow",
                        "payload_factory": None,
                        "metadata": {},
                        "last_fired_at": None,
                        "consecutive_failures": 2,
                        "next_fire_at": now,
                        "identity_key": None,
                    }
                ]
            return []

        async def fetchrow(self, sql: str, *args: object) -> dict[str, object]:
            if "jsonb_object_agg" in sql:
                return {"totals": "{}"}
            raise AssertionError(f"unexpected fetchrow: {sql}")

    leader._cron_conn = cast("object", _CronLoopConn())  # type: ignore[assignment]  # Why: minimal asyncpg connection double driving MaintenanceLeader._cron_loop.

    await asyncio.wait_for(leader._cron_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]  # Why: driving MaintenanceLeader's real production _cron_loop callback.

    assert [p.value for p in _points(reader, "taskq.cron.disabled_schedules")] == expected_disabled
    assert [
        p.value for p in _points(reader, "taskq.cron.failure_disabled_schedules")
    ] == expected_failure_disabled


@pytest.mark.parametrize(
    ("mid_pass_transition", "expected_values"),
    [
        ("renew", [2, 1, 5]),
        ("demote", None),
        ("demote_and_reelect", None),
        ("demote_and_reelect_without_term", None),
    ],
    ids=[
        "lease_renewal_publishes",
        "demotion_suppresses",
        "reelection_new_term_suppresses",
        "reelection_without_term_suppresses",
    ],
)
async def test_partition_sampler_fences_publication_on_leadership_term(
    monkeypatch: pytest.MonkeyPatch,
    mid_pass_transition: str,
    expected_values: list[int] | None,
) -> None:
    """A partition sample completed after demotion must stay unpublished.

    A routine renewal keeps the same election timestamp and may publish. A
    demotion, including one followed by a new term before the read completes,
    must leave all three gauges absent after ``_demote`` cleared them.
    """
    from datetime import UTC, datetime, timedelta

    from taskq.settings import WorkerSettings
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import SweepContext, _queue_partition_gauges_loop
    from taskq.worker.deps import LeaderTerm

    reader = _isolated_leader_gauges(monkeypatch)
    initial_elected_at = datetime(2026, 6, 1, 11, 55, tzinfo=UTC)
    loop_now = asyncio.get_running_loop().time()
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": "postgresql://taskq:taskq@localhost:5432/taskq"},
        validate=False,
    )
    is_leader = LeaderFlag()
    is_leader.set()
    deps = stub_deps(
        SimpleNamespace(
            liveness=LoopLiveness(),
            is_leader=is_leader,
            leader_conn=None,
            owns_leader_conn=False,
            settings=settings,
        ),
        term=(
            None
            if mid_pass_transition == "demote_and_reelect_without_term"
            else LeaderTerm(elected_at=initial_elected_at, trusted_until=loop_now + 60.0)
        ),
    )
    backend = cast(Backend, SimpleNamespace())
    leader = MaintenanceLeader(deps, new_uuid(), backend, clock=SystemClock())
    ctx = SweepContext(
        deps=deps,
        backend=backend,
        clock=SystemClock(),
        worker_id=new_uuid(),
    )
    shutdown = asyncio.Event()

    async def complete_pass_after_transition(
        _ctx: SweepContext, _sql: str, *, shutdown: asyncio.Event | None = None
    ) -> dict[str, obs_mod.QueuePartitionSample]:
        if mid_pass_transition == "renew":
            deps.leader_term = LeaderTerm(
                elected_at=initial_elected_at,
                trusted_until=asyncio.get_running_loop().time() + 120.0,
            )
        else:
            leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-pass.
            if mid_pass_transition == "demote_and_reelect":
                deps.lead(
                    LeaderTerm(
                        elected_at=initial_elected_at + timedelta(seconds=10),
                        trusted_until=asyncio.get_running_loop().time() + 120.0,
                    )
                )
            elif mid_pass_transition == "demote_and_reelect_without_term":
                # An embedder may drive the flag directly without a LeaderTerm.
                is_leader.set()
        assert shutdown is not None
        shutdown.set()
        return {
            "bookings": obs_mod.QueuePartitionSample(
                active_partitions=2, saturated_partitions=1, held_slots=5
            )
        }

    monkeypatch.setattr(
        _leader_sweeps, "_queue_partition_load_sample", complete_pass_after_transition
    )

    await asyncio.wait_for(_queue_partition_gauges_loop(ctx, shutdown), timeout=5.0)

    names = (
        "taskq.queue.partition_active_count",
        "taskq.queue.partition_saturated_count",
        "taskq.queue.partition_held_slots",
    )
    actual = [[point.value for point in _points(reader, name)] for name in names]
    assert actual == (
        [[], [], []] if expected_values is None else [[value] for value in expected_values]
    )


@pytest.mark.asyncio
async def test_queue_depth_loop_cron_disabled_sampler_failure_clears_gauges_and_records_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When only the isolated ``cron_disabled`` read fails inside
    ``_queue_depth_loop``, both disabled-schedule gauges are cleared to absent
    (never left frozen on a stale non-zero sample), the failure is logged under
    ``cron-disabled-sampling-failed``, and the ``cron_disabled`` sweep timeout
    counter increments."""
    import contextlib
    from datetime import UTC, datetime

    import asyncpg
    import structlog.testing

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import SweepContext, _queue_depth_loop
    from taskq.worker.deps import WorkerDeps

    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_disabled_schedules_count(4)
    obs_mod.update_failure_disabled_schedules_count(2)
    assert [p.value for p in _points(reader, "taskq.cron.disabled_schedules")] == [4]
    assert [p.value for p in _points(reader, "taskq.cron.failure_disabled_schedules")] == [2]

    shutdown = asyncio.Event()
    recorded_timeouts: list[str] = []

    def _record_timeout(sweep: str) -> None:
        recorded_timeouts.append(sweep)

    async def _fail_cron_disabled(_conn: object, _schema: str) -> object:
        shutdown.set()
        raise TimeoutError("cron_schedules read timed out")

    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", _record_timeout)
    monkeypatch.setattr(_leader_sweeps, "fetch_cron_disabled_counts", _fail_cron_disabled)

    class _SamplerConn:
        async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
            if "dead_letter_entries" in sql:
                return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
            return []

        async def fetchval(self, _sql: str, *_args: object) -> object:
            return None

        async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
            return {"count": 0, "oldest_age": None}

        async def execute(self, _sql: str, *_args: object) -> str:
            return "SET"

        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncGenerator[None]:
            yield None

    class _SamplerPool:
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[_SamplerConn]:
            yield _SamplerConn()

    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
        }
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=cast("asyncpg.Pool", _SamplerPool()),
        heartbeat_pool=cast("asyncpg.Pool", _SamplerPool()),
        worker_pool=cast("asyncpg.Pool", _SamplerPool()),
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,
    )
    ctx = SweepContext(
        deps=deps,
        backend=cast("Backend", object()),
        clock=FakeClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)),
        worker_id=new_uuid(),
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_queue_depth_loop(ctx, shutdown), timeout=5.0)

    assert _points(reader, "taskq.cron.disabled_schedules") == []
    assert _points(reader, "taskq.cron.failure_disabled_schedules") == []
    assert recorded_timeouts == ["cron_disabled"]
    assert any(e.get("event") == "cron-disabled-sampling-failed" for e in captured)


@pytest.mark.asyncio
async def test_queue_depth_loop_wf_progress_sampler_failure_clears_gauge_and_records_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the isolated ``wf_progress`` read fails inside ``_queue_depth_loop``,
    the cached series clears to absent (never left exporting stale counts),
    ``wf-progress-sampling-failed`` is logged, and the ``wf_progress`` sweep
    timeout counter increments."""
    import contextlib
    from datetime import UTC, datetime

    import asyncpg
    import structlog.testing

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import SweepContext, _queue_depth_loop
    from taskq.worker.deps import WorkerDeps

    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_wf_progress_cache({("demo_wf", "blocked"): 2})
    assert [p.value for p in _points(reader, "taskq.wf_progress_nodes_total")] == [2]

    shutdown = asyncio.Event()
    recorded_timeouts: list[str] = []
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", recorded_timeouts.append)

    class _FailingWfProgressConn:
        async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
            if "dead_letter_entries" in sql:
                return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
            if "cron_schedules" in sql:
                return [{"disabled_count": 0, "failure_disabled_count": 0}]
            if "wf_edge" in sql:
                shutdown.set()
                raise TimeoutError("wf_progress rollup read timed out")
            return []

        async def fetchval(self, _sql: str, *_args: object) -> object:
            return None

    class _SamplerPool:
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[_FailingWfProgressConn]:
            yield _FailingWfProgressConn()

    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        }
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=cast("asyncpg.Pool", _SamplerPool()),
        heartbeat_pool=cast("asyncpg.Pool", _SamplerPool()),
        worker_pool=cast("asyncpg.Pool", _SamplerPool()),
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,
    )
    ctx = SweepContext(
        deps=deps,
        backend=cast("Backend", object()),
        clock=FakeClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)),
        worker_id=new_uuid(),
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_queue_depth_loop(ctx, shutdown), timeout=5.0)

    assert _points(reader, "taskq.wf_progress_nodes_total") == []
    assert recorded_timeouts == ["wf_progress"]
    assert any(e.get("event") == "wf-progress-sampling-failed" for e in captured)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("demote_mid_read", "expected_values"),
    [
        (False, [1]),
        (True, []),
    ],
    ids=["leading_publishes", "demoted_mid_read_suppresses"],
)
async def test_queue_depth_loop_wf_progress_demotion_mid_read_does_not_republish(
    monkeypatch: pytest.MonkeyPatch,
    demote_mid_read: bool,
    expected_values: list[int],
) -> None:
    """An in-flight ``wf_progress`` read that completes after demotion must not
    repopulate ``_wf_progress_cache`` after ``_demote`` cleared it."""
    import contextlib
    from datetime import UTC, datetime

    import asyncpg

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.worker._leader_sweeps import SweepContext, _queue_depth_loop
    from taskq.worker.deps import WorkerDeps

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        }
    )

    class _WfProgressConn:
        async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
            if "dead_letter_entries" in sql:
                return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
            if "cron_schedules" in sql:
                return [{"disabled_count": 0, "failure_disabled_count": 0}]
            if "wf_edge" in sql:
                if demote_mid_read:
                    # Simulate _demote() landing while the rollup query is in flight.
                    deps.stop_leading()
                    obs_mod.update_wf_progress_cache({})
                shutdown.set()
                return [{"workflow": "demo_wf", "state": "blocked", "count": 1}]
            return []

        async def fetchval(self, _sql: str, *_args: object) -> object:
            return None

    class _SamplerPool:
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[_WfProgressConn]:
            yield _WfProgressConn()

    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=cast("asyncpg.Pool", _SamplerPool()),
        heartbeat_pool=cast("asyncpg.Pool", _SamplerPool()),
        worker_pool=cast("asyncpg.Pool", _SamplerPool()),
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,
    )
    ctx = SweepContext(
        deps=deps,
        backend=cast("Backend", object()),
        clock=FakeClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)),
        worker_id=new_uuid(),
    )

    await asyncio.wait_for(_queue_depth_loop(ctx, shutdown), timeout=5.0)

    assert [p.value for p in _points(reader, "taskq.wf_progress_nodes_total")] == expected_values


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "demote_at",
    [
        "paused",
        "cancel",
        "dead_letter",
        "dead_letter_prune",
        "cron_disabled",
        "wf_progress",
        "depth",
    ],
)
@pytest.mark.parametrize("reelect", [False, True], ids=["demoted", "reelected"])
@pytest.mark.parametrize("read_fails", [False, True], ids=["success", "read-failure"])
async def test_queue_depth_demotion_mid_read_does_not_republish(
    monkeypatch: pytest.MonkeyPatch,
    demote_at: str,
    reelect: bool,
    read_fails: bool,
) -> None:
    """A queue-depth read from an old leadership term never republishes its gauges."""
    import contextlib
    from datetime import UTC, datetime

    import asyncpg

    from taskq.settings import WorkerSettings
    from taskq.testing.clock import FakeClock
    from taskq.worker._leader_sweeps import SweepContext, _queue_depth_loop
    from taskq.worker.deps import LeaderFlag, WorkerDeps

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        }
    )
    leader: MaintenanceLeader | None = None

    def finish_read(point: str) -> None:
        if point != demote_at:
            return
        assert leader is not None
        leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: the production demotion edge clears the gauges whose late publication is under test.
        if reelect:
            is_leader.set()
            if read_fails:
                # Model the new term's values before the old read fails. Its
                # failure handler must not clear these newer observations.
                obs_mod.update_dead_letter_cache(7, 8.0)
                obs_mod.update_dead_letter_prune_backlog_cache({"ready": 7, "unverified": 6}, 8.0)
                obs_mod.update_disabled_schedules_count(7)
                obs_mod.update_failure_disabled_schedules_count(6)
                obs_mod.update_wf_progress_cache({("wf", "pending"): 7})
        shutdown.set()
        if read_fails:
            raise RuntimeError(f"{point} read failed")

    class _QueueDepthConn:
        async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
            if "paused_age_seconds" in sql:
                finish_read("paused")
                return [{"name": "default", "paused": 1, "paused_age_seconds": 45.0}]
            if "j.status, count(*)" in sql:
                finish_read("depth")
                return [{"queue": "default", "status": "pending", "count": 1}]
            if "dead_letter_entries" in sql:
                finish_read("dead_letter_prune" if "closed_at" in sql else "dead_letter")
                return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
            if "cron_schedules" in sql:
                finish_read("cron_disabled")
                return [{"disabled_count": 0, "failure_disabled_count": 0}]
            if "WITH nodes AS MATERIALIZED" in sql:
                finish_read("wf_progress")
                return [{"workflow": "wf", "state": "pending", "count": 1}]
            if "unnest" in sql:
                return [{"queue": "default", "count": 1}]
            if "sum(max_concurrent)" in sql:
                return [{"queue": "default", "actor_capacity": 1}]
            return [{"queue": "default", "count": 1}]

        async def fetchval(self, sql: str, *_args: object) -> object:
            if "cancel_phase > 0" in sql:
                finish_read("cancel")
                return 1
            return None

    class _SamplerPool:
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire's timeout parameter.
        ) -> AsyncGenerator[_QueueDepthConn]:
            yield _QueueDepthConn()

    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=cast("asyncpg.Pool", _SamplerPool()),
        heartbeat_pool=cast("asyncpg.Pool", _SamplerPool()),
        worker_pool=cast("asyncpg.Pool", _SamplerPool()),
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,
    )
    leader = MaintenanceLeader(
        deps,
        new_uuid(),
        cast(Backend, SimpleNamespace()),
        clock=FakeClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC)),
    )
    ctx = SweepContext(
        deps=deps, backend=cast("Backend", object()), clock=SystemClock(), worker_id=new_uuid()
    )

    await asyncio.wait_for(_queue_depth_loop(ctx, shutdown), timeout=5.0)

    for name in (
        "taskq.queue.depth",
        "taskq.queue.depth_by_status",
        "taskq.queue.live_workers",
        "taskq.queue.utilization",
        "taskq.queue.paused",
        "taskq.queue.paused_age_seconds",
        "taskq.jobs.cancel_pending",
    ):
        assert _points(reader, name) == [], f"{name} republished after demotion at {demote_at}"

    new_term_values = {
        "taskq.jobs.dead_letter_depth": [7],
        "taskq.jobs.dead_letter_oldest_age_seconds": [8],
        "taskq.jobs.dead_letter_prune_backlog": [6, 7],
        "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds": [8],
        "taskq.cron.disabled_schedules": [7],
        "taskq.cron.failure_disabled_schedules": [6],
        "taskq.wf_progress_nodes_total": [7],
    }
    for name, expected in new_term_values.items():
        values = [point.value for point in _points(reader, name)]
        if reelect and read_fails:
            assert sorted(values) == expected, (
                f"{name} lost the new term's values after the old {demote_at} read failed"
            )
        else:
            assert values == [], f"{name} republished after demotion at {demote_at}"


async def test_maintenance_leader_run_registers_and_publishes_partition_gauges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``MaintenanceLeader.run`` must register ``leader.queue_partitions`` in
    its production ``TaskGroup`` so all three queue-partition gauges publish
    without any direct loop invocation."""
    import contextlib
    from datetime import UTC, datetime, timedelta

    import asyncpg

    from taskq.constants import queue_partition_bucket_name
    from taskq.settings import WorkerSettings
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.testing.assertions import wait_for_condition
    from taskq.worker.deps import LeaderTerm, WorkerDeps

    reader = _isolated_leader_gauges(monkeypatch)
    now = datetime.now(UTC)
    loop_now = asyncio.get_running_loop().time()
    bucket_saturated = queue_partition_bucket_name("bookings", "tenant-busy")
    bucket_active = queue_partition_bucket_name("bookings", "tenant-warm")
    ordered_rows: list[dict[str, object]] = sorted(
        [
            {
                "queue": "bookings",
                "bucket_name": bucket_saturated,
                "held_slots": 2,
                "occupied_in_cap": 2,
                "max_concurrent_per_key": 2,
            },
            {
                "queue": "bookings",
                "bucket_name": bucket_active,
                "held_slots": 1,
                "occupied_in_cap": 1,
                "max_concurrent_per_key": 2,
            },
        ],
        key=lambda row: (str(row["queue"]), str(row["bucket_name"])),
    )

    class _RunLeaderConn:
        def is_closed(self) -> bool:
            return False

        async def fetchrow(self, sql: str, *_args: object) -> dict[str, object] | None:
            if "maintenance_leader" in sql:
                return {"expires_at": now + timedelta(seconds=60)}
            return None

        async def execute(self, _sql: str, *_args: object) -> str:
            return "DELETE 1"

        async def fetchval(self, _sql: str, *_args: object) -> object:
            return True

        async def close(self) -> None:
            return None

    class _RunTransaction:
        async def start(self) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def __aenter__(self) -> "_RunTransaction":
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

    class _RunSamplerConn:
        def is_closed(self) -> bool:
            return False

        def is_in_transaction(self) -> bool:
            return False

        def transaction(self) -> _RunTransaction:
            return _RunTransaction()

        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            if "current_setting('statement_timeout')" in sql:
                return [
                    {
                        "prev_statement_timeout": "0",
                        "prev_transaction_timeout": "0",
                        "prev_transaction_timeout_ms": 0,
                        "applied_statement_timeout_ms": int(args[0]) if args else 1000,
                    }
                ]
            if "bucket_batch" in sql and "reservation_slots" in sql:
                cursor_queue = str(args[0])
                cursor_bucket = str(args[1])
                return [
                    row
                    for row in ordered_rows
                    if (str(row["queue"]), str(row["bucket_name"])) > (cursor_queue, cursor_bucket)
                ]
            if "dead_letter_entries" in sql:
                return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
            if "cron_schedules" in sql:
                return [{"disabled_count": 0, "failure_disabled_count": 0}]
            return []

        async def fetchval(self, _sql: str, *_args: object) -> object:
            return None

        async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object] | None:
            return None

        async def execute(self, _sql: str, *_args: object) -> str:
            return "SET"

    class _RunSamplerPool:
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[_RunSamplerConn]:
            yield _RunSamplerConn()

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_WORKFLOWS_ENABLED": "false",
            "TASKQ_PRUNE_ENABLED": "false",
            "TASKQ_ARCHIVE_EXPIRY_ENABLED": "false",
            "TASKQ_CRON_ENABLED": "false",
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
            "TASKQ_QUEUE_DEPTH_INTERVAL": "60.0",
            "TASKQ_SWEEP_INTERVAL": "60.0",
            "TASKQ_STRANDED_JOBS_INTERVAL": "60.0",
            "TASKQ_HEARTBEAT_INTERVAL": "10.0",
        },
        validate=False,
    )
    pool = cast("asyncpg.Pool", _RunSamplerPool())
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=cast("asyncpg.Connection", _RunLeaderConn()),
    )
    deps.lead(LeaderTerm(elected_at=now, trusted_until=loop_now + 60.0))
    leader = MaintenanceLeader(deps, new_uuid(), as_backend(FakeBackend()), clock=SystemClock())
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader.run(shutdown))
    try:
        await wait_for_condition(
            lambda: bool(_points(reader, "taskq.queue.partition_active_count")),
            timeout=5.0,
            description=(
                "MaintenanceLeader.run must start leader.queue_partitions and publish "
                "partition gauges"
            ),
        )
        assert [
            (dict(p.attributes or {}), p.value)
            for p in _points(reader, "taskq.queue.partition_active_count")
        ] == [({"queue": "bookings"}, 2)]
        assert [
            (dict(p.attributes or {}), p.value)
            for p in _points(reader, "taskq.queue.partition_saturated_count")
        ] == [({"queue": "bookings"}, 1)]
        assert [
            (dict(p.attributes or {}), p.value)
            for p in _points(reader, "taskq.queue.partition_held_slots")
        ] == [({"queue": "bookings"}, 3)]
    finally:
        shutdown.set()
        await asyncio.wait_for(task, timeout=5.0)


@pytest.mark.parametrize(
    ("final_checkout_action", "expected_values", "expected_demotions"),
    [
        ("leading", [[2], [1], [3]], 0),
        ("demote", [[], [], []], 1),
        ("demote_and_reelect_without_term", [[], [], []], 1),
    ],
    ids=[
        "leading_publishes_all_batches",
        "demote_on_final_checkout_suppresses",
        "demote_and_reelect_without_term_suppresses",
    ],
)
async def test_partition_sampler_multi_batch_final_checkout_demotion_fence(
    monkeypatch: pytest.MonkeyPatch,
    final_checkout_action: str,
    expected_values: list[list[int]],
    expected_demotions: int,
) -> None:
    """Demotion on the final checkout of a real multi-batch partition read must
    suppress publication, including when re-elected without a LeaderTerm so only
    the ``demotion_count`` fence distinguishes the stale pass."""
    import contextlib

    import asyncpg
    import structlog.testing

    from taskq.constants import queue_partition_bucket_name
    from taskq.settings import WorkerSettings
    from taskq.worker._leader_sweeps import SweepContext, _queue_partition_gauges_loop

    reader = _isolated_leader_gauges(monkeypatch)
    bucket_saturated = queue_partition_bucket_name("bookings", "tenant-busy")
    bucket_active = queue_partition_bucket_name("bookings", "tenant-warm")
    ordered_rows: list[dict[str, object]] = sorted(
        [
            {
                "queue": "bookings",
                "bucket_name": bucket_saturated,
                "held_slots": 2,
                "occupied_in_cap": 2,
                "max_concurrent_per_key": 2,
            },
            {
                "queue": "bookings",
                "bucket_name": bucket_active,
                "held_slots": 1,
                "occupied_in_cap": 1,
                "max_concurrent_per_key": 2,
            },
        ],
        key=lambda row: (str(row["queue"]), str(row["bucket_name"])),
    )

    class _Tx:
        async def start(self) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def __aenter__(self) -> "_Tx":
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

    class _BatchConn:
        def is_closed(self) -> bool:
            return False

        def is_in_transaction(self) -> bool:
            return False

        def transaction(self) -> _Tx:
            return _Tx()

        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            if "current_setting('statement_timeout')" in sql:
                return [
                    {
                        "prev_statement_timeout": "0",
                        "prev_transaction_timeout": "0",
                        "prev_transaction_timeout_ms": 0,
                        "applied_statement_timeout_ms": int(args[0]) if args else 1000,
                    }
                ]
            cursor_queue = str(args[0])
            cursor_bucket = str(args[1])
            batch_limit = int(args[2])  # type: ignore[arg-type]  # Why: mirrors SQL parameter $3 batch size.
            return [
                row
                for row in ordered_rows
                if (str(row["queue"]), str(row["bucket_name"])) > (cursor_queue, cursor_bucket)
            ][:batch_limit]

        async def execute(self, _sql: str, *_args: object) -> str:
            return "SET"

    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_EVENT_WRITER_BATCH_SIZE": "1",
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
        },
        validate=False,
    )

    class _MultiBatchPool:
        def __init__(self) -> None:
            self.checkouts = 0

        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[_BatchConn]:
            self.checkouts += 1
            if self.checkouts == 3:
                if final_checkout_action in {"demote", "demote_and_reelect_without_term"}:
                    deps.stop_leading()
                    obs_mod.clear_queue_partition_cache()
                    if final_checkout_action == "demote_and_reelect_without_term":
                        is_leader.set()
                shutdown.set()
            yield _BatchConn()

    pool = _MultiBatchPool()
    deps = stub_deps(
        SimpleNamespace(
            liveness=LoopLiveness(),
            is_leader=is_leader,
            leader_conn=None,
            owns_leader_conn=False,
            settings=settings,
            dispatcher_pool=cast("asyncpg.Pool", pool),
        ),
        term=None,
    )
    ctx = SweepContext(
        deps=deps,
        backend=cast(Backend, SimpleNamespace()),
        clock=SystemClock(),
        worker_id=new_uuid(),
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_queue_partition_gauges_loop(ctx, shutdown), timeout=5.0)

    assert not any(e.get("event") == "queue-partitions-sampling-failed" for e in captured), captured
    assert pool.checkouts == 3
    assert is_leader.demotion_count == expected_demotions
    names = (
        "taskq.queue.partition_active_count",
        "taskq.queue.partition_saturated_count",
        "taskq.queue.partition_held_slots",
    )
    actual = [[point.value for point in _points(reader, name)] for name in names]
    assert actual == expected_values


async def test_in_place_reload_preserves_leader_sampled_gauges_and_leadership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rotating the leader connections must not demote or clear leader gauges."""
    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_queue_depth_cache({"default": 7})
    obs_mod.update_queue_live_workers_cache({"default": 2})
    obs_mod.update_queue_utilization_cache({"default": 3.5})
    obs_mod.update_queue_paused_cache({"default": 1})
    obs_mod.update_queue_paused_age_cache({"default": 45.0})
    obs_mod.update_reservation_slots_cache({"bucket_a": 3})
    obs_mod.update_dead_letter_cache(4, 90.0)
    obs_mod.record_leader_lease_expires_in_seconds("w1", 30.0)
    obs_mod.update_disabled_schedules_count(3)
    obs_mod.update_wf_progress_cache({("demo_wf", "blocked"): 1})

    old_leader = FakeConn(fetchval_result=True)
    old_monitor = FakeConn()
    old_cron = FakeConn()
    replacements = [FakeConn(fetchval_result=True), FakeConn(), FakeConn()]
    index = 0

    async def factory() -> object:
        nonlocal index
        conn = replacements[index]
        index += 1
        return conn

    is_leader = LeaderFlag()
    is_leader.set()
    leader = _leader_with_factory(is_leader, old_leader, factory)
    leader._leader_monitor_conn = old_monitor  # type: ignore[assignment]  # Why: test double for the leader-owned monitor connection.
    leader._cron_conn = old_cron  # type: ignore[assignment]  # Why: test double for the leader-owned cron connection.
    hook = leader._make_reload_hook()  # pyright: ignore[reportPrivateUsage]
    leader._deps.leader_reload_fn = hook  # pyright: ignore[reportPrivateUsage]

    reloaded, failed = await hook(drain_timeout=0.5, factory_timeout=0.5)

    assert reloaded == ["leader_conn", "leader_monitor_conn", "cron_conn"]
    assert failed == []
    assert is_leader.is_set()
    assert is_leader.demotion_count == 0
    assert leader._deps.leader_conn is replacements[0]  # pyright: ignore[reportPrivateUsage]
    assert [p.value for p in _points(reader, "taskq.queue.depth")] == [7]
    assert [p.value for p in _points(reader, "taskq.queue.live_workers")] == [2]
    assert [p.value for p in _points(reader, "taskq.queue.utilization")] == [3.5]
    assert [p.value for p in _points(reader, "taskq.queue.paused")] == [1]
    assert [p.value for p in _points(reader, "taskq.queue.paused_age_seconds")] == [45.0]
    assert [p.value for p in _points(reader, "taskq.reservation.slots_used")] == [3]
    assert [p.value for p in _points(reader, "taskq.jobs.dead_letter_depth")] == [4]
    assert [
        p.value for p in _points(reader, "taskq.maintenance_leader.lease_expires_in_seconds")
    ] == [30.0]
    assert [p.value for p in _points(reader, "taskq.cron.disabled_schedules")] == [3]
    assert [p.value for p in _points(reader, "taskq.wf_progress_nodes_total")] == [1]
    await wait_for(old_monitor.closed_event, description="old monitor conn drained")
    await wait_for(old_cron.closed_event, description="old cron conn drained")


def _leader_with_factory(
    is_leader: LeaderFlag,
    old_leader: FakeConn,
    factory: object,
) -> MaintenanceLeader:
    deps = stub_deps(
        SimpleNamespace(
            liveness=LoopLiveness(),
            is_leader=is_leader,
            leader_conn=old_leader,
            owns_leader_conn=True,
            leader_conn_factory=factory,
            settings=SimpleNamespace(
                schema_name="taskq",
                dispatcher_command_timeout=2.5,
                reload_factory_timeout=0.5,
                pg_tcp_keepalive=False,
                pg_connect_timeout=1.0,
                pg_is_pooled=False,
                pg_dsn_direct=None,
            ),
        ),
    )
    return MaintenanceLeader(
        deps, new_uuid(), cast(Backend, SimpleNamespace()), clock=SystemClock()
    )

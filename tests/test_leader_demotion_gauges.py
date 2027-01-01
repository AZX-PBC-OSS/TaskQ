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
import contextlib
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
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for
from taskq.testing.otel import collect_metrics, setup_meter
from taskq.worker._leader_sweeps import SweepContext
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.deps import LeaderFlag, WorkerDeps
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
    "taskq.cron.slots_behind",
    "taskq.wf_progress_nodes_total",
    "taskq.ratelimit.bucket_tokens",
    "taskq.maintenance_leader.sweep_last_success_seconds",
    "taskq.maintenance_leader.sweep_batch_size",
    "taskq.maintenance_leader.sweep_batch_size_configured",
)


def _isolated_leader_gauges(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """Re-create the leader-only observable gauges from their production specs."""
    otel_mod.set_otel_enabled(True)
    monkeypatch.setattr(otel_mod, "_cron_slots_behind_cache", {})  # pyright: ignore[reportPrivateUsage]  # Why: isolate the leader-observable cron gauge's process cache.
    return setup_meter(monkeypatch, extra_instruments=_LEADER_ONLY_GAUGES)


def _points(reader: InMemoryMetricReader, name: str) -> list[NumberDataPoint]:
    for metric in collect_metrics(reader):
        if metric.name == name:
            return [p for p in metric.data.data_points if isinstance(p, NumberDataPoint)]
    return []


def _sweep_success_values(reader: InMemoryMetricReader, sweep_name: str) -> list[float]:
    """The sweep-health success stamp values currently exported for *sweep_name*."""
    return [
        float(p.value)
        for p in _points(reader, "taskq.maintenance_leader.sweep_last_success_seconds")
        if dict(p.attributes or {}).get("sweep_name") == sweep_name
    ]


class _SingleConnPool:
    """asyncpg pool double yielding one prepared connection."""

    def __init__(self, conn: object) -> None:
        self._conn = conn

    @contextlib.asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire signature.
    ) -> AsyncGenerator[object]:
        del timeout
        yield self._conn


def _leader_sampler_context(
    settings: WorkerSettings,
    is_leader: LeaderFlag,
    *,
    dispatcher_pool: object | None = None,
    worker_pool: object | None = None,
    backend: object | None = None,
    rate_limit_registry: object | None = None,
) -> tuple[MaintenanceLeader, SweepContext]:
    """Build a real ``MaintenanceLeader`` and its ``SweepContext`` for a sampler test."""
    pool = dispatcher_pool if dispatcher_pool is not None else worker_pool
    assert pool is not None, "a sampler loop needs a pool double"
    backend_obj = backend if backend is not None else SimpleNamespace()
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]  # Why: test double standing in for asyncpg.Pool.
        heartbeat_pool=pool,  # type: ignore[arg-type]  # Why: same pool double.
        worker_pool=(worker_pool if worker_pool is not None else pool),  # type: ignore[arg-type]  # Why: test double standing in for asyncpg.Pool.
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,
    )
    leader = MaintenanceLeader(deps, new_uuid(), cast(Backend, backend_obj), clock=SystemClock())
    ctx = SweepContext(
        deps=deps,
        backend=cast(Backend, backend_obj),
        clock=SystemClock(),
        worker_id=new_uuid(),
        rate_limit_registry=cast("RateLimitRegistry | None", rate_limit_registry),
    )
    return leader, ctx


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
    obs_mod.update_queue_depth_by_status_cache({})
    obs_mod.update_queue_live_workers_cache({})
    obs_mod.update_queue_utilization_cache({})
    obs_mod.update_queue_paused_cache({})
    obs_mod.update_queue_paused_age_cache({})
    obs_mod.update_cancel_pending_cache(None)
    obs_mod.update_reservation_slots_cache({})
    obs_mod.update_queue_partition_cache({})
    obs_mod.update_run_reservations_cache(live=0, reclaimable=0, oldest_reclaimable_age_seconds=0.0)
    obs_mod.update_stranded_jobs_cache({})
    obs_mod.update_ratelimit_bucket_tokens_cache({})
    obs_mod.update_dead_letter_cache(None, None)
    obs_mod.update_dead_letter_prune_backlog_cache(None, None)
    otel_mod.clear_leader_lease_expires_in_seconds()
    otel_mod.clear_disabled_schedules_count()
    otel_mod.clear_sweep_health_caches()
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
    obs_mod.update_cron_slots_behind({"demo_actor": 2})
    obs_mod.update_ratelimit_bucket_tokens_cache({("api", "token_bucket"): 5.0})
    otel_mod.record_sweep_success("expired_locks")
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
    assert [p.value for p in _points(reader, "taskq.cron.slots_behind")] == [2]
    assert [p.value for p in _points(reader, "taskq.ratelimit.bucket_tokens")] == [5.0]
    assert _sweep_success_values(reader, "expired_locks")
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


async def test_cron_consecutive_failures_counter_is_commit_truthful_across_demotion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq.cron.consecutive_failures`` is a cumulative, commit-truthful
    UpDownCounter, deliberately NOT cleared by ``_demote()`` (it is absent
    from ``_LEADER_ONLY_GAUGES`` on purpose): a pre-seeded level survives
    demotion, a committed per-event failure delta from a demoted tick still
    applies, and only the whole-table reconciliation is fenced - a stale
    term must not overwrite the series the committed deltas built."""
    from datetime import UTC, datetime

    from taskq.settings import WorkerSettings
    from taskq.testing.actor import FakeBackend, as_backend
    from taskq.worker.cron_loop import tick_cron

    reader = _isolated_leader_gauges(monkeypatch)
    leading = True
    schedule_id = new_uuid()
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    is_leader = LeaderFlag()
    is_leader.set()
    leader = _leader(is_leader)

    def _series() -> dict[str, float]:
        return {
            str(dict(point.attributes or {})["actor"]): float(point.value)
            for point in _points(reader, "taskq.cron.consecutive_failures")
        }

    # (a) The pre-seeded level survives the synchronous demotion: the
    # counter is cumulative state, not a leader-sampled gauge.
    obs_mod.record_cron_failure("missing_actor", 2)
    leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: the real synchronous demotion path, cache clears included.
    assert _series() == {"missing_actor": 2.0}, (
        "the cumulative consecutive-failures counter must not be reset by demotion"
    )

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
                # The failure strike's UPDATE committed: its +1 delta is
                # commit-truthful and must apply whatever happens next.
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
                # phase: the per-event delta below still applies, the
                # whole-table reconciliation must not.
                leading = False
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
                # A whole-table level the demoted tick must NOT publish over
                # the committed per-event series.
                return {"totals": '{"missing_actor": 99}'}
            raise AssertionError(f"unexpected fetchrow: {sql}")

    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": "postgresql://taskq:taskq@localhost:5432/taskq"},
        validate=False,
    )
    await tick_cron(
        _DemotingTickConn(),  # type: ignore[arg-type]  # Why: minimal asyncpg connection double for the demoted-tick contract.
        settings,
        as_backend(FakeBackend()),
        "taskq",
        new_uuid(),
        is_leader=lambda: leading,
    )

    # (b) The committed per-event delta applied (+1); (c) the demoted tick's
    # whole-table reconciliation was suppressed - the series reads the
    # commit-truthful 3, not the table's 99.
    assert _series() == {"missing_actor": 3.0}, (
        "the consecutive-failures series must carry the committed per-event "
        "delta and must not be overwritten by a demoted tick's reconciliation: "
        f"{_series()}"
    )


async def test_demoted_cron_tick_fences_commit_gauge_emission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale cron term must not publish its sampled failure or skip-depth gauges."""
    from datetime import timedelta

    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend
    from taskq.worker.cron_loop import tick_cron
    from tests._cron_helpers import (
        NOW,
        FakeCronConn,
        FakeCronRecord,
        make_actor_config_row,
        make_schedule_row,
    )

    reader = _isolated_leader_gauges(monkeypatch)
    is_leader = LeaderFlag()
    is_leader.set()
    leader = _leader(is_leader)

    class _DemotingTickConn(FakeCronConn):
        async def fetchrow(self, sql: str, *args: object) -> object:
            if "jsonb_object_agg" in sql:
                # The whole-table sample is the tick's last read before its
                # commit-gated emission. Demote at that exact boundary.
                leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the real synchronous demotion and cache clear.
                return FakeCronRecord({"totals": '{"runaway_actor": 2}'})
            return await super().fetchrow(sql, *args)

    conn = _DemotingTickConn(
        schedule_rows=[
            make_schedule_row(
                actor="runaway_actor",
                next_fire_at=NOW - timedelta(minutes=10),
            )
        ],
        actor_config_rows=[make_actor_config_row(actor="runaway_actor")],
    )
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_CRON_CATCH_UP_WINDOW": "300",
        },
        validate=False,
    )
    backend = InMemoryBackend(clock=FakeClock(NOW))

    async with conn.transaction():
        fired = await tick_cron(
            conn,
            settings,
            backend,
            "taskq",
            new_uuid(),
            is_leader=lambda: is_leader.is_set(),
        )

    assert fired == 1
    assert _points(reader, "taskq.cron.consecutive_failures") == []
    assert _points(reader, "taskq.cron.slots_behind") == []


@pytest.mark.parametrize(
    ("mid_tick_transition", "expected_disabled", "expected_failure_disabled"),
    [
        ("renew", [2], [1]),
        ("demote", [], []),
        ("demote_and_reelect", [], []),
        ("shutdown", [], []),
        ("shutdown_started", [], []),
    ],
    ids=[
        "lease_renewal_publishes",
        "demotion_suppresses",
        "reelection_new_term_suppresses",
        "shutdown_suppresses",
        "shutdown_start_suppresses",
    ],
)
async def test_maintenance_leader_cron_loop_fences_disabled_gauges_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch,
    mid_tick_transition: str,
    expected_disabled: list[int],
    expected_failure_disabled: list[int],
) -> None:
    """Cron's disabled-schedule gauges stay fenced on leadership and both stops."""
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
                elif mid_tick_transition == "shutdown_started":
                    deps.shutdown_start_event.set()
                if mid_tick_transition == "shutdown":
                    shutdown.set()
                else:
                    asyncio.get_running_loop().call_soon(shutdown.set)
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
        ("shutdown", None),
        ("shutdown_started", None),
    ],
    ids=[
        "lease_renewal_publishes",
        "demotion_suppresses",
        "reelection_new_term_suppresses",
        "reelection_without_term_suppresses",
        "shutdown_suppresses",
        "shutdown_start_suppresses",
    ],
)
async def test_partition_sampler_fences_publication_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch,
    mid_pass_transition: str,
    expected_values: list[int] | None,
) -> None:
    """A partition sample may publish only in its active, non-stopping term.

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
        assert shutdown is not None
        if mid_pass_transition == "renew":
            deps.leader_term = LeaderTerm(
                elected_at=initial_elected_at,
                trusted_until=asyncio.get_running_loop().time() + 120.0,
            )
        elif mid_pass_transition == "shutdown":
            shutdown.set()
        elif mid_pass_transition == "shutdown_started":
            deps.shutdown_start_event.set()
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
        if mid_pass_transition == "shutdown":
            shutdown.set()
        else:
            # Let a healthy pass publish before the loop exits.
            asyncio.get_running_loop().call_soon(shutdown.set)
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


@pytest.mark.parametrize("pass_outcome", ["interrupted", "failed"])
async def test_partition_sampler_stale_pass_does_not_clear_new_term_gauges(
    monkeypatch: pytest.MonkeyPatch,
    pass_outcome: str,
) -> None:
    """An old term's interrupted or failed pass must preserve the new term's sample."""
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import _queue_partition_gauges_loop

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
        },
        validate=False,
    )
    leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(object()),
    )

    async def finish_old_term_pass(
        _ctx: SweepContext,
        _sql: str,
        *,
        shutdown: asyncio.Event | None = None,
    ) -> dict[str, obs_mod.QueuePartitionSample] | None:
        assert shutdown is not None
        leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the real synchronous demotion and cache clear.
        is_leader.set()
        obs_mod.update_queue_partition_cache(
            {
                "new-term": obs_mod.QueuePartitionSample(
                    active_partitions=2,
                    saturated_partitions=1,
                    held_slots=3,
                )
            }
        )
        shutdown.set()
        if pass_outcome == "failed":
            raise TimeoutError("old term read failed")
        return None

    monkeypatch.setattr(
        _leader_sweeps,
        "_queue_partition_load_sample",
        finish_old_term_pass,
    )

    await asyncio.wait_for(_queue_partition_gauges_loop(ctx, shutdown), timeout=5.0)

    names = (
        "taskq.queue.partition_active_count",
        "taskq.queue.partition_saturated_count",
        "taskq.queue.partition_held_slots",
    )
    assert [[point.value for point in _points(reader, name)] for name in names] == [
        [2],
        [1],
        [3],
    ]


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
                asyncio.get_running_loop().call_soon(shutdown.set)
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
                asyncio.get_running_loop().call_soon(shutdown.set)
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


@pytest.mark.parametrize(
    "mid_read_transition",
    ["leading", "demoted", "demoted_and_reelected", "shutdown", "shutdown_started"],
)
async def test_reservation_slots_loop_fences_publication_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch, mid_read_transition: str
) -> None:
    """A reservation-slots read that outlives its leadership term never republishes."""
    from taskq.settings import WorkerSettings
    from taskq.worker._leader_sweeps import _reservation_slots_loop

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        },
        validate=False,
    )
    leaders: list[MaintenanceLeader] = []

    class _ReservationConn:
        async def fetch(self, _sql: str, *_args: object) -> list[dict[str, object]]:
            if mid_read_transition == "shutdown":
                shutdown.set()
            elif mid_read_transition == "shutdown_started":
                leaders[0]._deps.shutdown_start_event.set()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the early stop before asynchronous demotion.
            elif mid_read_transition != "leading":
                leaders[0]._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-read.
                if mid_read_transition == "demoted_and_reelected":
                    is_leader.set()
            if mid_read_transition == "shutdown":
                shutdown.set()
            else:
                asyncio.get_running_loop().call_soon(shutdown.set)
            return [{"bucket_name": "gpu", "count": 2}]

        async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
            return {
                "live_holds": 3,
                "reclaimable_holds": 1,
                "oldest_reclaimable_age_seconds": 42.0,
            }

    leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(_ReservationConn()),
        backend=SimpleNamespace(workflow_sweeps_capable=True),
    )
    leaders.append(leader)

    await asyncio.wait_for(_reservation_slots_loop(ctx, shutdown), timeout=5.0)

    published = mid_read_transition == "leading"
    assert [p.value for p in _points(reader, "taskq.reservation.slots_used")] == (
        [2] if published else []
    )
    assert sorted(p.value for p in _points(reader, "taskq.reservation.run_holds")) == (
        [1, 3] if published else []
    )
    assert [
        p.value for p in _points(reader, "taskq.reservation.oldest_reclaimable_run_hold_seconds")
    ] == ([42.0] if published else [])


@pytest.mark.parametrize(
    "mid_read_transition",
    ["leading", "demoted", "demoted_and_reelected", "shutdown", "shutdown_started"],
)
async def test_stranded_jobs_loop_fences_publication_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch, mid_read_transition: str
) -> None:
    """A stranded-jobs read that outlives its leadership term never republishes."""
    from taskq.settings import WorkerSettings
    from taskq.worker._leader_sweeps import _stranded_jobs_loop

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_STRANDED_JOBS_INTERVAL": "0.01",
        },
        validate=False,
    )
    leaders: list[MaintenanceLeader] = []
    row: dict[str, object] = {
        "actor": "orphan_actor",
        "cnt": 1,
        "no_actor_config_cnt": 1,
        "unserved_queue_cnt": 0,
        "unserved_queues": [],
        "workflow_root_missing_cnt": 0,
        "root_missing_flow_ids": [],
        "stamp_unresolved_cnt": 0,
        "stamp_unresolved_flow_ids": [],
    }

    class _StrandedConn:
        async def fetch(self, _sql: str, *_args: object) -> list[dict[str, object]]:
            if mid_read_transition == "shutdown":
                shutdown.set()
            elif mid_read_transition == "shutdown_started":
                leaders[0]._deps.shutdown_start_event.set()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the early stop before asynchronous demotion.
            elif mid_read_transition != "leading":
                leaders[0]._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-read.
                if mid_read_transition == "demoted_and_reelected":
                    is_leader.set()
            if mid_read_transition == "shutdown":
                shutdown.set()
            else:
                asyncio.get_running_loop().call_soon(shutdown.set)
            return [row]

    leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        worker_pool=_SingleConnPool(_StrandedConn()),
    )
    leaders.append(leader)

    await asyncio.wait_for(_stranded_jobs_loop(ctx, shutdown), timeout=5.0)

    expected = [1] if mid_read_transition == "leading" else []
    assert [p.value for p in _points(reader, "taskq.jobs.stranded")] == expected


@pytest.mark.parametrize(
    "mid_read_transition",
    ["leading", "demoted", "demoted_and_reelected", "shutdown", "shutdown_started"],
)
async def test_ratelimit_buckets_loop_fences_publication_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch, mid_read_transition: str
) -> None:
    """A rate-limit bucket peek that outlives its leadership term never republishes."""
    from taskq.ratelimit.decision import RateLimitState
    from taskq.settings import WorkerSettings
    from taskq.worker._leader_sweeps import _ratelimit_buckets_loop

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
        },
        validate=False,
    )
    leaders: list[MaintenanceLeader] = []

    class _StubRegistry:
        def __init__(self) -> None:
            self.rate_limits = {"api": object()}

        async def peek_all(self, **_kwargs: object) -> dict[str, RateLimitState]:
            if mid_read_transition == "shutdown":
                shutdown.set()
            elif mid_read_transition == "shutdown_started":
                leaders[0]._deps.shutdown_start_event.set()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the early stop before asynchronous demotion.
            elif mid_read_transition != "leading":
                leaders[0]._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-read.
                if mid_read_transition == "demoted_and_reelected":
                    is_leader.set()
            if mid_read_transition == "shutdown":
                shutdown.set()
            else:
                asyncio.get_running_loop().call_soon(shutdown.set)
            return {
                "api": RateLimitState(
                    bucket_name="api",
                    backend="memory",
                    is_exhausted=False,
                    tokens_remaining=3.0,
                    remaining=3.0,
                )
            }

        def get_rate_limit(self, _name: str) -> object:
            return SimpleNamespace(style=None)

        def is_keyed_rate_limit(self, _name: str) -> bool:
            return False

    registry = _StubRegistry()
    leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(object()),
        rate_limit_registry=registry,
    )
    leaders.append(leader)

    await asyncio.wait_for(_ratelimit_buckets_loop(ctx, shutdown), timeout=5.0)

    expected = [3.0] if mid_read_transition == "leading" else []
    assert [p.value for p in _points(reader, "taskq.ratelimit.bucket_tokens")] == expected


@pytest.mark.parametrize(
    "mid_tick_transition",
    ["leading", "demote_in_initial", "demote_in_drain", "demote_and_reelect_in_drain"],
)
async def test_sweep_loop_fences_sweep_success_stamp_on_demotion(
    monkeypatch: pytest.MonkeyPatch, mid_tick_transition: str
) -> None:
    """A sweep batch that finishes after demotion does not re-stamp sweep health."""
    from dataclasses import replace

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.settings import WorkerSettings
    from taskq.worker import _leader_sweeps

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_SWEEP_INTERVAL": "1.0",
        },
        validate=False,
    )
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: isolate the production table's first row so one scripted sweep drives the tick.

    def _only_expired_locks(*args: object, **kwargs: object) -> object:
        spec = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass's own signature unchanged.
        if spec.name != "expired_locks":  # pyright: ignore[reportAttributeAccessIssue]  # Why: real_spec constructs the production SweepSpec.
            return replace(spec, gated_on=("_not_the_expired_locks_sweep",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _only_expired_locks)
    leaders: list[MaintenanceLeader] = []
    loop = asyncio.get_running_loop()

    class _SweepBackend:
        def __init__(self) -> None:
            self.calls = 0

        async def reclaim_expired_locks(self, *_args: object) -> int:
            self.calls += 1
            if self.calls == 1:
                if mid_tick_transition == "demote_in_initial":
                    leaders[0]._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-sweep.
                loop.call_soon(shutdown.set)
                return 0 if mid_tick_transition == "demote_in_initial" else 1
            if mid_tick_transition in {"demote_in_drain", "demote_and_reelect_in_drain"}:
                leaders[0]._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-drain.
                if mid_tick_transition == "demote_and_reelect_in_drain":
                    is_leader.set()
            loop.call_soon(shutdown.set)
            return 0

    backend = _SweepBackend()
    ctx_leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(object()),
        backend=backend,
        rate_limit_registry=RateLimitRegistry(),
    )
    leaders.append(ctx_leader)

    await asyncio.wait_for(_leader_sweeps._sweep_loop(ctx, shutdown), timeout=5.0)

    values = _sweep_success_values(reader, "expired_locks")
    if mid_tick_transition == "leading":
        assert values, "a leading sweep batch must stamp success"
    else:
        assert values == [], (
            f"a sweep batch finishing after {mid_tick_transition} must not re-stamp success"
        )


@pytest.mark.parametrize(
    "mid_tick_transition",
    ["leading", "demoted", "demoted_and_reelected", "shutdown", "shutdown_started"],
)
async def test_scheduled_wake_loop_fences_sweep_success_stamp_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch, mid_tick_transition: str
) -> None:
    """A scheduled-wake tick finishing after leadership loss or stop does not re-stamp."""
    from taskq.settings import WorkerSettings

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "1.0",
        },
        validate=False,
    )
    actions: list[object] = []

    class _WakeBackend:
        scheduled_to_pending_emits_wake = True

        async def scheduled_to_pending(self) -> int:
            for action in actions:
                action()  # type: ignore[operator]  # Why: test records a zero-argument transition callback.
            asyncio.get_running_loop().call_soon(shutdown.set)
            return 1

    backend = _WakeBackend()
    leader, _ctx = _leader_sampler_context(
        settings, is_leader, dispatcher_pool=_SingleConnPool(object()), backend=backend
    )

    def _transition() -> None:
        if mid_tick_transition == "shutdown":
            shutdown.set()
        elif mid_tick_transition == "shutdown_started":
            leader._deps.shutdown_start_event.set()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the early stop signal before the election loop demotes.
        elif mid_tick_transition != "leading":
            leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-tick.
            if mid_tick_transition == "demoted_and_reelected":
                is_leader.set()

    actions.append(_transition)

    await asyncio.wait_for(leader._scheduled_wake_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    values = _sweep_success_values(reader, "scheduled_to_pending")
    if mid_tick_transition == "leading":
        assert values, "a leading scheduled-wake tick must stamp success"
    else:
        assert values == [], (
            f"a scheduled-wake tick finishing after {mid_tick_transition} must not re-stamp success"
        )


async def test_scheduled_wake_leadership_cut_does_not_reset_error_streak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A scheduled-wake result from a cut term must not clear prior failures."""
    import structlog.testing

    import taskq.worker.leader as leader_mod
    from taskq.settings import WorkerSettings

    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "1.0",
        },
        validate=False,
    )
    calls = 0

    class _WakeBackend:
        scheduled_to_pending_emits_wake = True

        async def scheduled_to_pending(self) -> int:
            nonlocal calls
            calls += 1
            if calls == 2:
                leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: complete one batch across a demote/re-elect boundary.
                is_leader.set()
                return 0
            if calls == 3:
                shutdown.set()
            raise ValueError(f"scheduled-wake-bug-{calls}")

    leader, _ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(object()),
        backend=_WakeBackend(),
    )

    async def _yield_at_sleep(shutdown: asyncio.Event, _seconds: float) -> None:
        if not shutdown.is_set():
            await asyncio.sleep(0)

    monkeypatch.setattr(leader_mod, "_sleep_interruptible", _yield_at_sleep)
    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(leader._scheduled_wake_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    unexpected = [event for event in captured if event.get("event") == "loop-unexpected-error"]
    assert [event.get("consecutive") for event in unexpected[:2]] == [1, 2]


async def test_cron_tick_fence_detects_reelection_without_a_lease_term(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Flag-only demotion and re-election must close the old cron tick's gate."""
    import taskq.worker.leader as leader_mod
    from taskq.settings import WorkerSettings

    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "1.0",
        },
        validate=False,
    )

    class _CronConn:
        def is_closed(self) -> bool:
            return False

        def is_in_transaction(self) -> bool:
            return False

        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncGenerator[object]:
            yield self

    gate_results: list[bool] = []

    async def _fake_tick_cron(*_args: object, **kwargs: object) -> int:
        leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercise a flag-only demotion and re-election during the old tick.
        is_leader.set()
        is_active = kwargs["is_leader"]
        assert callable(is_active)
        gate_results.append(is_active())
        asyncio.get_running_loop().call_soon(shutdown.set)
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", _fake_tick_cron)
    leader, _ctx = _leader_sampler_context(
        settings, is_leader, dispatcher_pool=_SingleConnPool(object())
    )
    leader._cron_conn = cast("object", _CronConn())  # type: ignore[assignment]  # Why: minimal asyncpg connection double driving MaintenanceLeader._cron_loop.

    await asyncio.wait_for(leader._cron_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    assert gate_results == [False], (
        "a tick from the old flag-only leadership term must not continue after re-election"
    )


async def test_cron_leadership_cut_does_not_reset_error_streak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cron tick cut by re-election must not clear prior unexpected failures."""
    import structlog.testing

    import taskq.worker.leader as leader_mod
    from taskq.settings import WorkerSettings

    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "1.0",
        },
        validate=False,
    )

    class _CronConn:
        def __init__(self) -> None:
            self._closed = False

        def is_closed(self) -> bool:
            return self._closed

        def is_in_transaction(self) -> bool:
            return False

        async def close(self) -> None:
            self._closed = True

        def terminate(self) -> None:
            self._closed = True

        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncGenerator[object]:
            yield self

    calls = 0

    async def _fake_tick_cron(*_args: object, **_kwargs: object) -> int:
        nonlocal calls
        calls += 1
        if calls == 2:
            leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: return one tick across a demote/re-elect boundary.
            is_leader.set()
            return 0
        if calls == 3:
            shutdown.set()
        raise ValueError(f"cron-bug-{calls}")

    monkeypatch.setattr(leader_mod, "tick_cron", _fake_tick_cron)
    leader, _ctx = _leader_sampler_context(
        settings, is_leader, dispatcher_pool=_SingleConnPool(object())
    )
    leader._cron_conn = cast("object", _CronConn())  # type: ignore[assignment]  # Why: minimal asyncpg connection double driving MaintenanceLeader._cron_loop.

    async def _reelect_after_first_error() -> None:
        await is_leader.demoted.wait()
        leader._cron_conn = cast("object", _CronConn())  # type: ignore[assignment]  # Why: install the next term's dedicated connection.
        is_leader.set()

    async def _yield_at_sleep(shutdown: asyncio.Event, _seconds: float) -> None:
        if not shutdown.is_set():
            await asyncio.sleep(0)

    monkeypatch.setattr(leader_mod, "_sleep_interruptible", _yield_at_sleep)
    reelection = asyncio.create_task(_reelect_after_first_error())
    try:
        with structlog.testing.capture_logs() as captured:
            await asyncio.wait_for(leader._cron_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]
    finally:
        shutdown.set()
        await asyncio.wait_for(reelection, timeout=5.0)

    unexpected = [event for event in captured if event.get("event") == "loop-unexpected-error"]
    assert [event.get("consecutive") for event in unexpected[:2]] == [1, 2]


@pytest.mark.parametrize(
    "mid_tick_transition",
    ["leading", "demoted", "demoted_and_reelected", "shutdown", "shutdown_started"],
)
async def test_cron_loop_fences_sweep_success_stamp_on_leadership_or_stop(
    monkeypatch: pytest.MonkeyPatch, mid_tick_transition: str
) -> None:
    """A cron tick finishing after leadership loss or stop does not re-stamp."""
    import taskq.worker.leader as leader_mod
    from taskq.settings import WorkerSettings

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_DISPATCHER_COMMAND_TIMEOUT": "1.0",
        },
        validate=False,
    )

    class _CronConn:
        def is_closed(self) -> bool:
            return False

        def is_in_transaction(self) -> bool:
            return False

        @contextlib.asynccontextmanager
        async def transaction(self) -> AsyncGenerator[object]:
            yield self

    actions: list[object] = []

    async def _fake_tick_cron(*_args: object, **_kwargs: object) -> int:
        for action in actions:
            action()  # type: ignore[operator]  # Why: test records a zero-argument transition callback.
        asyncio.get_running_loop().call_soon(shutdown.set)
        return 0

    monkeypatch.setattr(leader_mod, "tick_cron", _fake_tick_cron)
    leader, _ctx = _leader_sampler_context(
        settings, is_leader, dispatcher_pool=_SingleConnPool(object())
    )
    leader._cron_conn = cast("object", _CronConn())  # type: ignore[assignment]  # Why: minimal asyncpg connection double driving MaintenanceLeader._cron_loop.

    def _transition() -> None:
        if mid_tick_transition == "shutdown":
            shutdown.set()
        elif mid_tick_transition == "shutdown_started":
            leader._deps.shutdown_start_event.set()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the early stop signal before the election loop demotes.
        elif mid_tick_transition != "leading":
            leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercising the real synchronous demotion path mid-tick.
            if mid_tick_transition == "demoted_and_reelected":
                is_leader.set()

    actions.append(_transition)

    await asyncio.wait_for(leader._cron_loop(shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]

    values = _sweep_success_values(reader, "cron")
    if mid_tick_transition == "leading":
        assert values, "a leading cron tick must stamp success"
    else:
        assert values == [], (
            f"a cron tick finishing after {mid_tick_transition} must not re-stamp success"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure_mode", "expected_error_class", "expected_error_message"),
    [
        ("read_error", "PostgresConnectionError", "connection lost"),
        ("stall_timeout", "TimeoutError", None),
    ],
    ids=["read-error", "stall-timeout"],
)
async def test_stranded_jobs_loop_read_failures_clear_gauge_and_log_contract(
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
    expected_error_class: str,
    expected_error_message: str | None,
) -> None:
    """A stranded-jobs read error or stall clears the gauge, logs the documented
    fields, and counts the ``stranded_jobs`` sweep timeout."""
    import asyncpg
    import structlog.testing

    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import _stranded_jobs_loop

    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_stranded_jobs_cache({("stale_actor", "no_actor_config"): 4})
    assert [p.value for p in _points(reader, "taskq.jobs.stranded")] == [4]
    shutdown = asyncio.Event()
    recorded_timeouts: list[str] = []

    def _record_timeout(sweep_name: str) -> None:
        recorded_timeouts.append(sweep_name)
        if failure_mode == "stall_timeout":
            shutdown.set()

    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", _record_timeout)
    is_leader = LeaderFlag()
    is_leader.set()
    settings_data = {
        "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
        "TASKQ_STRANDED_JOBS_INTERVAL": "0.01",
    }
    if failure_mode == "stall_timeout":
        settings_data["TASKQ_DISPATCHER_COMMAND_TIMEOUT"] = "0.05"
    settings = WorkerSettings.load_from_dict(settings_data, validate=False)
    read_started = asyncio.Event()

    class _StrandedConn:
        async def fetch(self, _sql: str, *_args: object) -> list[dict[str, object]]:
            read_started.set()
            if failure_mode == "stall_timeout":
                await asyncio.Event().wait()
                return []  # pragma: no cover - the timeout wrapper aborts this wait
            shutdown.set()
            raise asyncpg.PostgresConnectionError("connection lost")

    _leader, ctx = _leader_sampler_context(
        settings, is_leader, worker_pool=_SingleConnPool(_StrandedConn())
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_stranded_jobs_loop(ctx, shutdown), timeout=5.0)

    assert read_started.is_set(), "the loop must have entered the read under test"
    assert _points(reader, "taskq.jobs.stranded") == []
    assert recorded_timeouts == ["stranded_jobs"]
    failed = [e for e in captured if e.get("event") == "stranded-jobs-query-failed"]
    assert failed, "the read failure must emit stranded-jobs-query-failed"
    assert failed[0].get("error_class") == expected_error_class
    if expected_error_message is not None:
        assert failed[0].get("error_message") == expected_error_message
    else:
        assert "error_message" in failed[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_on", ["slots", "run_hold"])
async def test_reservation_slots_loop_read_failure_clears_gauges_and_records_timeout(
    monkeypatch: pytest.MonkeyPatch, fail_on: str
) -> None:
    """A reservation-slots read failure clears both its gauges to absent."""
    import structlog.testing

    from taskq.settings import WorkerSettings
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import _reservation_slots_loop

    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_reservation_slots_cache({"stale": 4})
    obs_mod.update_run_reservations_cache(live=2, reclaimable=1, oldest_reclaimable_age_seconds=5.0)
    assert [p.value for p in _points(reader, "taskq.reservation.slots_used")] == [4]
    shutdown = asyncio.Event()
    recorded_timeouts: list[str] = []
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", recorded_timeouts.append)
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        },
        validate=False,
    )

    class _FailingReservationConn:
        async def fetch(self, _sql: str, *_args: object) -> list[dict[str, object]]:
            if fail_on == "slots":
                shutdown.set()
                raise TimeoutError("slots read timed out")
            return [{"bucket_name": "gpu", "count": 2}]

        async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
            shutdown.set()
            raise TimeoutError("run-hold read timed out")

    _leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(_FailingReservationConn()),
        backend=SimpleNamespace(workflow_sweeps_capable=True),
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_reservation_slots_loop(ctx, shutdown), timeout=5.0)

    assert _points(reader, "taskq.reservation.slots_used") == []
    assert _points(reader, "taskq.reservation.run_holds") == []
    assert _points(reader, "taskq.reservation.oldest_reclaimable_run_hold_seconds") == []
    assert recorded_timeouts == ["reservation_slots"]
    assert any(e.get("event") == "reservation-slots-sampling-failed" for e in captured)


@pytest.mark.asyncio
async def test_ratelimit_buckets_loop_read_failure_clears_gauge_and_records_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A bucket peek failure clears the bucket-tokens gauge to absent."""
    import structlog.testing

    from taskq.settings import WorkerSettings
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import _ratelimit_buckets_loop

    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_ratelimit_bucket_tokens_cache({("api", "token_bucket"): 7.0})
    assert [p.value for p in _points(reader, "taskq.ratelimit.bucket_tokens")] == [7.0]
    shutdown = asyncio.Event()
    recorded_timeouts: list[str] = []
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", recorded_timeouts.append)
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
        },
        validate=False,
    )

    class _FailingRegistry:
        def __init__(self) -> None:
            self.rate_limits = {"api": object()}

        async def peek_all(self, **_kwargs: object) -> dict[str, object]:
            shutdown.set()
            raise TimeoutError("bucket peek timed out")

    _leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(object()),
        rate_limit_registry=_FailingRegistry(),
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_ratelimit_buckets_loop(ctx, shutdown), timeout=5.0)

    assert _points(reader, "taskq.ratelimit.bucket_tokens") == []
    assert recorded_timeouts == ["ratelimit_buckets"]
    assert any(e.get("event") == "ratelimit-buckets-sampling-failed" for e in captured)


class _QueueDepthSamplerConn:
    """Per-query queue-depth sampler double that can fail one read."""

    def __init__(self, *, fail_query: str | None, shutdown: asyncio.Event) -> None:
        self._fail_query = fail_query
        self._shutdown = shutdown

    def _maybe_fail(self, label: str) -> None:
        if self._fail_query == label:
            asyncio.get_running_loop().call_soon(self._shutdown.set)
            raise RuntimeError(f"{label} read failed")

    async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
        if "paused_age_seconds" in sql:
            self._maybe_fail("paused")
            return [{"name": "default", "paused": 1, "paused_age_seconds": 45.0}]
        if "j.status, count(*)" in sql:
            self._maybe_fail("depth_by_status")
            return [{"queue": "default", "status": "pending", "count": 2}]
        if "dead_letter_entries" in sql:
            return [{"depth": 0, "oldest_age_seconds": None, "ready": 0, "unverified": 0}]
        if "cron_schedules" in sql:
            return [{"disabled_count": 0, "failure_disabled_count": 0}]
        if "WITH nodes AS MATERIALIZED" in sql:
            return [{"workflow": "wf", "state": "pending", "count": 0}]
        if "unnest" in sql:
            return [{"queue": "default", "count": 2}]
        if "sum(max_concurrent)" in sql:
            return [{"queue": "default", "actor_capacity": 2}]
        return [{"queue": "default", "count": 2}]

    async def fetchval(self, sql: str, *_args: object) -> object:
        if "cancel_phase > 0" in sql:
            self._maybe_fail("cancel")
            return 1
        return None


@pytest.mark.parametrize("stop_signal", ["shutdown", "shutdown_started"])
async def test_queue_depth_loop_fences_publication_on_stop(
    monkeypatch: pytest.MonkeyPatch,
    stop_signal: str,
) -> None:
    """Neither stop signal lets an in-flight queue-depth pass republish its gauges."""
    from taskq.worker._leader_sweeps import _queue_depth_loop

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        },
        validate=False,
    )
    leaders: list[MaintenanceLeader] = []
    stopped = False

    class _StopDuringFirstRead(_QueueDepthSamplerConn):
        async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
            nonlocal stopped
            rows = await super().fetch(sql, *_args)
            if not stopped:
                stopped = True
                if stop_signal == "shutdown":
                    shutdown.set()
                else:
                    leaders[0]._deps.shutdown_start_event.set()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the early stop before asynchronous demotion.
                    asyncio.get_running_loop().call_soon(shutdown.set)
            return rows

    leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_SingleConnPool(_StopDuringFirstRead(fail_query=None, shutdown=shutdown)),
    )
    leaders.append(leader)

    await asyncio.wait_for(_queue_depth_loop(ctx, shutdown), timeout=5.0)

    for name in (
        "taskq.queue.depth",
        "taskq.queue.paused",
        "taskq.jobs.cancel_pending",
        "taskq.cron.disabled_schedules",
        "taskq.wf_progress_nodes_total",
    ):
        assert _points(reader, name) == [], f"{name} republished after {stop_signal}"


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_query", ["depth_by_status", "paused", "cancel"])
async def test_queue_depth_loop_read_failures_clear_affected_gauges(
    monkeypatch: pytest.MonkeyPatch, fail_query: str
) -> None:
    """A queue-depth read failure clears the failed gauges to absent.

    An isolated sub-read failure clears only its own gauges (the sibling
    gauges from the same tick still publish); a failure in the outer queue
    reads clears every gauge the loop owns.
    """
    import structlog.testing

    from taskq.settings import WorkerSettings
    from taskq.worker import _leader_sweeps
    from taskq.worker._leader_sweeps import _queue_depth_loop

    reader = _isolated_leader_gauges(monkeypatch)
    obs_mod.update_queue_depth_cache({"stale": 9})
    obs_mod.update_queue_depth_by_status_cache({("stale", "pending"): 9})
    obs_mod.update_queue_live_workers_cache({"stale": 9})
    obs_mod.update_queue_utilization_cache({"stale": 9.0})
    obs_mod.update_queue_paused_cache({"stale": 1})
    obs_mod.update_queue_paused_age_cache({"stale": 45.0})
    obs_mod.update_cancel_pending_cache(9)
    obs_mod.update_dead_letter_cache(9, 9.0)
    obs_mod.update_dead_letter_prune_backlog_cache({"ready": 1, "unverified": 1}, 9.0)
    obs_mod.update_disabled_schedules_count(9)
    obs_mod.update_failure_disabled_schedules_count(9)
    obs_mod.update_wf_progress_cache({("wf", "pending"): 9})

    shutdown = asyncio.Event()
    recorded_timeouts: list[str] = []
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", recorded_timeouts.append)
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_WORKFLOWS_ENABLED": "true",
        },
        validate=False,
    )
    conn = _QueueDepthSamplerConn(fail_query=fail_query, shutdown=shutdown)
    _leader, ctx = _leader_sampler_context(
        settings, is_leader, dispatcher_pool=_SingleConnPool(conn)
    )

    with structlog.testing.capture_logs() as captured:
        await asyncio.wait_for(_queue_depth_loop(ctx, shutdown), timeout=5.0)

    owned_gauges = (
        "taskq.queue.depth",
        "taskq.queue.depth_by_status",
        "taskq.queue.live_workers",
        "taskq.queue.utilization",
        "taskq.queue.paused",
        "taskq.queue.paused_age_seconds",
        "taskq.jobs.cancel_pending",
        "taskq.jobs.dead_letter_depth",
        "taskq.jobs.dead_letter_oldest_age_seconds",
        "taskq.jobs.dead_letter_prune_backlog",
        "taskq.jobs.dead_letter_oldest_prune_eligible_age_seconds",
        "taskq.cron.disabled_schedules",
        "taskq.cron.failure_disabled_schedules",
        "taskq.wf_progress_nodes_total",
    )
    if fail_query == "depth_by_status":
        for name in owned_gauges:
            assert _points(reader, name) == [], f"{name} stayed stale after the outer read failed"
        assert recorded_timeouts == ["queue_depth"]
        assert any(e.get("event") == "queue-depth-sampling-failed" for e in captured)
    elif fail_query == "paused":
        assert _points(reader, "taskq.queue.paused") == []
        assert _points(reader, "taskq.queue.paused_age_seconds") == []
        assert [p.value for p in _points(reader, "taskq.queue.depth")] == [2]
        assert [p.value for p in _points(reader, "taskq.jobs.cancel_pending")] == [1]
        assert recorded_timeouts == ["queue_paused"]
        assert any(e.get("event") == "queue-paused-sampling-failed" for e in captured)
    else:
        assert _points(reader, "taskq.jobs.cancel_pending") == []
        assert [p.value for p in _points(reader, "taskq.queue.paused")] == [1]
        assert [p.value for p in _points(reader, "taskq.queue.paused_age_seconds")] == [45.0]
        assert [p.value for p in _points(reader, "taskq.queue.depth")] == [2]
        assert recorded_timeouts == ["cancel_pending"]
        assert any(e.get("event") == "cancel-pending-sampling-failed" for e in captured)


@pytest.mark.parametrize(
    "method_name",
    ["scheduled_to_pending", "deadline_sweep", "reclaim_expired_locks"],
)
async def test_backend_sweep_batch_gauges_do_not_republish_after_a_checkout_term_change(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    """A backend sweep whose checkout outlives its term cannot refill batch gauges."""
    from datetime import timedelta

    import taskq.backend.postgres as postgres_mod
    from taskq.backend.postgres import PostgresBackend

    reader = _isolated_leader_gauges(monkeypatch)
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
        },
        validate=False,
    )
    leader: MaintenanceLeader

    class _TermChangingPool(_SingleConnPool):
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire.
        ) -> AsyncGenerator[object]:
            del timeout
            leader._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the production demotion and cache clear while checkout is in flight.
            is_leader.set()
            yield self._conn

    pool = _TermChangingPool(object())
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]  # Why: test double standing in for asyncpg.Pool.
        heartbeat_pool=pool,  # type: ignore[arg-type]  # Why: same pool double.
        worker_pool=pool,  # type: ignore[arg-type]  # Why: same pool double.
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,
    )
    backend = PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )
    leader = MaintenanceLeader(deps, new_uuid(), backend, clock=SystemClock())

    async def _empty_batch(*_args: object, **_kwargs: object) -> int:
        return 0

    sql_entrypoint = {
        "scheduled_to_pending": "sweep_scheduled_to_pending",
        "deadline_sweep": "sweep_deadline_exceeded",
        "reclaim_expired_locks": "sweep_expired_locks",
    }[method_name]
    monkeypatch.setattr(postgres_mod, sql_entrypoint, _empty_batch)
    args = (timedelta(0), timedelta(0)) if method_name == "reclaim_expired_locks" else ()

    await getattr(backend, method_name)(*args)

    assert is_leader.is_set() and is_leader.demotion_count == 1
    assert _points(reader, "taskq.maintenance_leader.sweep_batch_size") == []
    assert _points(reader, "taskq.maintenance_leader.sweep_batch_size_configured") == []


async def test_backend_sweep_batch_gauges_accept_a_plain_leader_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Duck-typed backend deps may coordinate leadership with a plain event;
    the batch-gauge fence must not require LeaderFlag's generation ledger."""
    from datetime import timedelta

    import taskq.backend.postgres as postgres_mod
    from taskq.backend.postgres import PostgresBackend

    reader = _isolated_leader_gauges(monkeypatch)
    is_leader = asyncio.Event()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
        },
        validate=False,
    )
    pool = _SingleConnPool(object())
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]  # Why: test double standing in for asyncpg.Pool.
        heartbeat_pool=pool,  # type: ignore[arg-type]
        worker_pool=pool,  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
        is_leader=is_leader,  # type: ignore[arg-type]  # Why: the backend's duck-typed deps contract permits a plain event.
    )
    backend = PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )

    async def _empty_batch(*_args: object, **_kwargs: object) -> int:
        return 0

    monkeypatch.setattr(postgres_mod, "sweep_scheduled_to_pending", _empty_batch)

    await backend.scheduled_to_pending()

    assert _points(reader, "taskq.maintenance_leader.sweep_batch_size")
    assert _points(reader, "taskq.maintenance_leader.sweep_batch_size_configured")


async def test_event_retention_batch_gauges_do_not_republish_after_a_checkout_term_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Event retention's own batch gauges obey the same checkout term fence."""
    from dataclasses import replace

    from taskq.ratelimit.registry import RateLimitRegistry
    from taskq.worker import _leader_sweeps

    reader = _isolated_leader_gauges(monkeypatch)
    shutdown = asyncio.Event()
    is_leader = LeaderFlag()
    is_leader.set()
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://user:pass@localhost:5432/taskq",  # pragma: allowlist secret
            "TASKQ_SWEEP_INTERVAL": "1.0",
        },
        validate=False,
    )
    real_spec = _leader_sweeps._SweepSpec  # pyright: ignore[reportPrivateUsage]  # Why: reduce the production table to its event-retention row.

    def _only_event_retention(*args: object, **kwargs: object) -> object:
        spec = real_spec(*args, **kwargs)  # pyright: ignore[reportCallIssue]  # Why: forwards the production dataclass signature.
        if spec.name != "job_events_retention":  # pyright: ignore[reportAttributeAccessIssue]  # Why: real_spec constructs the production spec.
            return replace(spec, gated_on=("_not_the_event_retention_sweep",))
        return spec

    monkeypatch.setattr(_leader_sweeps, "_SweepSpec", _only_event_retention)
    leaders: list[MaintenanceLeader] = []

    class _TermChangingPool(_SingleConnPool):
        @contextlib.asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: matches asyncpg.Pool.acquire.
        ) -> AsyncGenerator[object]:
            del timeout
            leaders[0]._demote()  # pyright: ignore[reportPrivateUsage]  # Why: exercise the production demotion and cache clear while checkout is in flight.
            is_leader.set()
            yield self._conn

    class _EventBackend:
        async def sweep_leaked_reservation_slots(self, *_args: object, **_kwargs: object) -> int:
            return 0

        async def sweep_expired_events(self, *_args: object, **_kwargs: object) -> int:
            asyncio.get_running_loop().call_soon(shutdown.set)
            return 0

    leader, ctx = _leader_sampler_context(
        settings,
        is_leader,
        dispatcher_pool=_TermChangingPool(object()),
        backend=_EventBackend(),
        rate_limit_registry=RateLimitRegistry(),
    )
    leaders.append(leader)

    await asyncio.wait_for(_leader_sweeps._sweep_loop(ctx, shutdown), timeout=5.0)  # pyright: ignore[reportPrivateUsage]  # Why: drive the real leader loop and its event-retention closure.

    assert is_leader.is_set() and is_leader.demotion_count == 1
    assert _points(reader, "taskq.maintenance_leader.sweep_batch_size") == []
    assert _points(reader, "taskq.maintenance_leader.sweep_batch_size_configured") == []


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

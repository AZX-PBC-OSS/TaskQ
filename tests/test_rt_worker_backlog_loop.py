"""Adversarial pins for the unconditional backlog-detection loop.

The loop's reason to exist: a detector hosted behind the leadership gate
emits nothing under exactly the failure it exists to expose. The pins here
attack that property at the LOOP level - leadership held by nobody must
still feed both gauges - plus the oldest-due age's real computation, the
per-status split, and the deliberate difference from queue depth on
demotion (the backlog caches are every-worker authority and must SURVIVE
demotion).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import UUID

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import Backend
from taskq.constants import WF_ON_TERMINAL_PENDING_KEY
from taskq.obs import StrandedReason
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker._leader_sweeps import _backlog_detection_loop
from taskq.worker.deps import WorkerDeps
from taskq.worker.leader import MaintenanceLeader
from tests._pg_visibility import vacuum_until_all_visible

_PG_DSN = "postgresql://taskq:taskq@127.0.0.1:1/taskq"


# ── Doubles ──────────────────────────────────────────────────────────────


class _ConnStub:
    """asyncpg.Connection stand-in with scriptable fetch/fetchval."""

    def __init__(
        self,
        *,
        fetch_rows: list[dict[str, object]] | None = None,
        fetchval_result: object = None,
    ) -> None:
        self._fetch_rows = fetch_rows if fetch_rows is not None else []
        self._fetchval_result = fetchval_result
        self.fetch_calls: list[str] = []

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.fetch_calls.append(sql)
        return self._fetch_rows

    async def fetchval(self, sql: str, *args: object) -> object:
        self.fetch_calls.append(sql)
        return self._fetchval_result

    async def execute(self, sql: str, *args: object) -> str:
        return "OK"

    def is_closed(self) -> bool:
        return False


class _ActorBacklogFailingConn(_ConnStub):
    """Fleet reads answer; the per-actor backlog read raises.

    That read - a GROUP BY over the whole pending population - is the
    widest-shaped statement in the tick and the first to hit the
    statement timeout under the incident load it exists to expose.
    """

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        if "group by actor, queue" in " ".join(sql.lower().split()):
            raise asyncpg.exceptions.QueryCanceledError(
                "canceling statement due to statement timeout"
            )
        return await super().fetch(sql, *args)


class _PoolStub:
    """Pool stand-in yielding one fixed conn (or a real conn for PG tests)."""

    def __init__(self, conn: object) -> None:
        self._conn = conn

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[object, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's keyword-only timeout.
        yield self._conn


def _settings(**env_overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"TASKQ_PG_DSN": _PG_DSN}
    data.update(env_overrides)
    return WorkerSettings.load_from_dict(data, validate=False)


def _deps(*, dispatcher_pool: object, is_leader: bool) -> WorkerDeps:
    deps = WorkerDeps(
        settings=_settings(),
        dispatcher_pool=dispatcher_pool,  # pyright: ignore[reportArgumentType]  # Why: pool stand-in satisfying the acquire() surface the loop uses; same seam as the leader-sweeps coverage tests.
        heartbeat_pool=dispatcher_pool,  # pyright: ignore[reportArgumentType]
        worker_pool=dispatcher_pool,  # pyright: ignore[reportArgumentType]
        notify_conn=None,
        leader_conn=None,
    )
    if is_leader:
        deps.is_leader.set()
    return deps


def _ctx(*, dispatcher_pool: object, is_leader: bool) -> SweepContext:
    return SweepContext(
        deps=_deps(dispatcher_pool=dispatcher_pool, is_leader=is_leader),
        backend=cast("Backend", object()),
        # A clock the backlog loop never consults: its arbiter is the
        # server clock inside the sampled statements.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )


async def _drive_one_sample(
    ctx: SweepContext,
) -> tuple[dict[str, int] | None, float | None, int | None]:
    """Run the loop until the gauges are fed once, then stop it.

    Spies on the obs cache-update functions via the sweeps module's own
    imported names (the established instrumentation seam) and returns the
    first (by-status, oldest-due, running-lease-expired) triple observed.
    """
    observed: list[tuple[dict[str, int], float, int]] = []
    original_by_status = _leader_sweeps.update_jobs_by_status_cache
    original_oldest = _leader_sweeps.update_oldest_due_age_cache
    original_expired = _leader_sweeps.update_running_lease_expired_cache

    def _spy_by_status(data: dict[str, int]) -> None:
        observed.append((dict(data), observed_oldest[0], observed_expired[0]))

    observed_oldest: list[float] = [0.0]
    observed_expired: list[int] = [0]

    def _spy_oldest(age: float) -> None:
        observed_oldest[0] = age
        if observed:
            observed[-1] = (observed[-1][0], age, observed[-1][2])

    def _spy_expired(count: int) -> None:
        observed_expired[0] = count
        if observed:
            observed[-1] = (observed[-1][0], observed[-1][1], count)

    _leader_sweeps.update_jobs_by_status_cache = _spy_by_status  # type: ignore[assignment]  # Why: test-only instrumentation of the module's imported names, same pattern as the stranded-jobs spies in the coverage tests.
    _leader_sweeps.update_oldest_due_age_cache = _spy_oldest  # type: ignore[assignment]  # Why: see above.
    _leader_sweeps.update_running_lease_expired_cache = _spy_expired  # type: ignore[assignment]  # Why: see above.
    shutdown = asyncio.Event()
    task = asyncio.create_task(_backlog_detection_loop(ctx, shutdown))
    try:
        for _ in range(400):
            if observed:
                break
            await asyncio.sleep(0.01)
    finally:
        _leader_sweeps.update_jobs_by_status_cache = original_by_status  # type: ignore[assignment]  # Why: restoring the spied module attribute.
        _leader_sweeps.update_oldest_due_age_cache = original_oldest  # type: ignore[assignment]  # Why: see above.
        _leader_sweeps.update_running_lease_expired_cache = original_expired  # type: ignore[assignment]  # Why: see above.
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    if not observed:
        return None, None, None
    return observed[0]


# ── (a) unconditional: leadership held by nobody still feeds the gauges ──


async def test_backlog_gauges_fed_with_leadership_held_by_nobody() -> None:
    """The loop-level pin for hosting nothing behind the gate: ``is_leader``
    is never set on the deps - the exact condition of the second-schema
    lock loss - and the backlog detectors must still report. A leader gate
    reintroduced here is the detector hosted behind the failure it
    detects."""
    conn = _ConnStub(
        fetch_rows=[{"status": "scheduled", "count": 12}, {"status": "pending", "count": 3}],
        fetchval_result=87.5,
    )
    ctx = _ctx(dispatcher_pool=_PoolStub(conn), is_leader=False)

    by_status, oldest_due, expired_lease = await _drive_one_sample(ctx)

    assert by_status is not None, (
        "with leadership held by nobody the backlog sampler never fed the "
        "jobs-by-status gauge - the detector is hosted behind the failure it "
        "exists to expose"
    )
    assert by_status == {"scheduled": 12, "pending": 3}
    assert oldest_due == 87.5
    assert expired_lease == 87, (
        "the running-lease-expired gauge must be fed from the same "
        "unconditional sample - a zombie-running detector that only reports "
        "under a leader is hosted behind the leadership failure that mutes it"
    )


async def test_backlog_none_due_reports_zero_age() -> None:
    """MIN(scheduled_at) over an empty eligible set is NULL server-side;
    the gauge must express 'nothing is due' as 0.0, not as a missing
    sample (a missing sample reads identically to a dead sampler)."""
    conn = _ConnStub(fetch_rows=[], fetchval_result=None)
    ctx = _ctx(dispatcher_pool=_PoolStub(conn), is_leader=False)

    by_status, oldest_due, expired_lease = await _drive_one_sample(ctx)

    assert by_status == {}
    assert oldest_due == 0.0
    assert expired_lease == 0, (
        "a NULL aggregate (nothing running / no lease rows) must read as 0 "
        "on the running-lease-expired gauge, not as a missing sample - a "
        "missing sample reads identically to a dead sampler"
    )


# ── (e) isolation: a failed per-actor read must not starve the fleet samples ──


async def _drive_one_sample_observing_every_update(ctx: SweepContext) -> dict[str, object]:
    """Run the loop until one tick has fired every gauge update it owes,
    then stop it.

    Same instrumentation seam as ``_drive_one_sample`` (the module's own
    imported update names), but records all six updates a tick must make:
    a raise escaping mid-tick shows up here as the updates that never
    happened, not merely as a wrong value.
    """
    fed: dict[str, object] = {}
    original_by_status = _leader_sweeps.update_jobs_by_status_cache
    original_scheduled = _leader_sweeps.update_scheduled_count_cache
    original_oldest = _leader_sweeps.update_oldest_due_age_cache
    original_expired = _leader_sweeps.update_running_lease_expired_cache
    original_actor_depth = _leader_sweeps.update_actor_backlog_cache
    original_actor_age = _leader_sweeps.update_actor_oldest_pending_age_cache

    def _spy_by_status(data: dict[str, int]) -> None:
        fed["by_status"] = dict(data)

    def _spy_scheduled(count: int) -> None:
        fed["scheduled_count"] = count

    def _spy_oldest(age: float) -> None:
        fed["oldest_due_age"] = age

    def _spy_expired(count: int) -> None:
        fed["running_lease_expired"] = count

    def _spy_actor_depth(data: dict[tuple[str, str], int]) -> None:
        fed["actor_backlog"] = dict(data)

    def _spy_actor_age(data: dict[tuple[str, str], float]) -> None:
        fed["actor_oldest_pending_age"] = dict(data)

    _leader_sweeps.update_jobs_by_status_cache = _spy_by_status  # type: ignore[assignment]  # Why: test-only instrumentation of the module's imported names, same seam as _drive_one_sample's spies.
    _leader_sweeps.update_scheduled_count_cache = _spy_scheduled  # type: ignore[assignment]  # Why: see above.
    _leader_sweeps.update_oldest_due_age_cache = _spy_oldest  # type: ignore[assignment]  # Why: see above.
    _leader_sweeps.update_running_lease_expired_cache = _spy_expired  # type: ignore[assignment]  # Why: see above.
    _leader_sweeps.update_actor_backlog_cache = _spy_actor_depth  # type: ignore[assignment]  # Why: see above.
    _leader_sweeps.update_actor_oldest_pending_age_cache = _spy_actor_age  # type: ignore[assignment]  # Why: see above.
    shutdown = asyncio.Event()
    task = asyncio.create_task(_backlog_detection_loop(ctx, shutdown))
    try:
        for _ in range(400):
            if len(fed) >= 6:
                break
            await asyncio.sleep(0.01)
    finally:
        _leader_sweeps.update_jobs_by_status_cache = original_by_status  # type: ignore[assignment]  # Why: restoring the spied module attribute.
        _leader_sweeps.update_scheduled_count_cache = original_scheduled  # type: ignore[assignment]  # Why: see above.
        _leader_sweeps.update_oldest_due_age_cache = original_oldest  # type: ignore[assignment]  # Why: see above.
        _leader_sweeps.update_running_lease_expired_cache = original_expired  # type: ignore[assignment]  # Why: see above.
        _leader_sweeps.update_actor_backlog_cache = original_actor_depth  # type: ignore[assignment]  # Why: see above.
        _leader_sweeps.update_actor_oldest_pending_age_cache = original_actor_age  # type: ignore[assignment]  # Why: see above.
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return fed


async def test_actor_backlog_fetch_failure_still_feeds_the_fleet_gauges() -> None:
    """The per-actor read is isolated from the fleet-wide samples.

    Its GROUP BY over the whole pending population is the widest-shaped
    statement in the tick and the first to hit the statement timeout
    under the incident load it exists to expose. If that raise escaped
    before the fleet-wide updates, the scheduled-count and oldest-due
    gauges would freeze at their last values, the backlog-growing
    alert's `count > count offset` comparison would go false, and the
    loop would stay alive reporting stale health - a failure that looks
    like a success. The failure itself surfaces on the actor sampler's
    own log path, and the per-actor caches are rebuilt from the empty
    snapshot rather than frozen at readings the worker can no longer
    see - the series go absent for the interval, never a stale claim.
    """
    import structlog.testing

    conn = _ActorBacklogFailingConn(
        fetch_rows=[{"status": "scheduled", "count": 12}, {"status": "pending", "count": 3}],
        fetchval_result=87.5,
    )
    ctx = _ctx(dispatcher_pool=_PoolStub(conn), is_leader=False)

    with structlog.testing.capture_logs() as captured:
        fed = await _drive_one_sample_observing_every_update(ctx)

    assert fed.get("by_status") == {"scheduled": 12, "pending": 3}, (
        "a failed per-actor read must not cost the tick its jobs-by-status "
        f"sample - the updates that fired: {sorted(fed)}"
    )
    assert fed.get("scheduled_count") == 12, (
        "the scheduled-count operand of the backlog-growing alert must still "
        "update - frozen, its `count > count offset` comparison goes false "
        "while the loop stays alive"
    )
    assert fed.get("oldest_due_age") == 87.5, (
        "the oldest-due-age operand must still update beside it"
    )
    assert fed.get("running_lease_expired") == 87, (
        "the zombie-running sample must survive the per-actor read's failure"
    )
    assert fed.get("actor_backlog") == {} and fed.get("actor_oldest_pending_age") == {}, (
        "on a failed read the per-actor caches are rebuilt from the empty "
        "snapshot - the series go absent for the interval rather than freeze "
        f"at readings the worker can no longer see; got {fed!r}"
    )
    assert any(e.get("event") == "actor-backlog-sampling-failed" for e in captured), (
        "the failed read must surface on the actor sampler's own log path - "
        "a degraded tick is reported, never silent"
    )
    assert not any(e.get("event") == "backlog-detection-sampling-failed" for e in captured), (
        "the per-actor failure must be contained by its own isolation - the "
        "fleet-wide detector's failure handler firing means the raise escaped"
    )


# ── (d) demotion: backlog authority survives, leader-scoped gauges clear ──


async def test_demotion_keeps_backlog_gauges_and_clears_leader_scoped() -> None:
    """The deliberate difference from queue depth: queue depth,
    reservation slots and stranded jobs are leader-only samplers, so
    demotion must clear them (no authority over numbers it stopped
    sampling); the backlog gauges - jobs-by-status, the scheduled-count
    twin, oldest due age, expired leases and the per-(actor, queue) pair -
    are every-worker samplers, so demotion must not clear them - clearing
    would mute the detectors under the exact leadership failure they
    exist to expose."""
    import taskq.obs._otel as otel_mod
    from taskq.obs import (
        update_actor_backlog_cache,
        update_actor_oldest_pending_age_cache,
        update_oldest_due_age_cache,
        update_queue_depth_cache,
        update_queue_live_workers_cache,
        update_queue_utilization_cache,
        update_reservation_slots_cache,
        update_running_lease_expired_cache,
        update_scheduled_count_cache,
        update_stranded_jobs_cache,
    )

    update_queue_depth_cache({"default": 4})
    update_queue_live_workers_cache({"default": 2})
    update_queue_utilization_cache({"default": 2.0})
    update_reservation_slots_cache({"gpu": 2})
    update_stranded_jobs_cache({("orphan", "no_actor_config"): 7})
    otel_mod.update_jobs_by_status_cache({"scheduled": 9})  # pyright: ignore[reportPrivateUsage]  # Why: the cache-update seams are the loop's own inputs; the public re-export covers the backlog pair being asserted.
    update_scheduled_count_cache(9)
    update_oldest_due_age_cache(42.0)
    update_running_lease_expired_cache(5)
    update_actor_backlog_cache({("emails", "default"): 3})
    update_actor_oldest_pending_age_cache({("emails", "default"): 12.5})
    try:
        deps = _deps(dispatcher_pool=_PoolStub(_ConnStub()), is_leader=True)
        leader = MaintenanceLeader(
            deps,
            new_uuid(),
            cast("Backend", object()),
            # A clock the demotion path never consults.
            clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        )
        await leader._close_leader_owned_conns()  # pyright: ignore[reportPrivateUsage]  # Why: driving the demotion path directly is the point of the test.

        assert deps.is_leader.is_set() is False, "demotion must clear is_leader"
        assert not _queue_depth_cache(), "queue depth must lose authority on demotion"
        assert not otel_mod._queue_live_workers_cache, (  # pyright: ignore[reportPrivateUsage]  # Why: reading the singleton cache the demotion path clears, same as the depth read above.
            "the live-workers gauge joins the depth gauge's clear list - it "
            "is sampled by the same leader-only tick"
        )
        assert not otel_mod._queue_utilization_cache, (  # pyright: ignore[reportPrivateUsage]  # Why: as above, for the utilization ratio computed FROM the live-workers read.
            "the utilization ratio is computed from the leader-only "
            "live-workers read - demotion must clear it with its operands"
        )
        assert not _reservation_cache(), "reservation slots must lose authority on demotion"
        assert not _stranded_cache(), "stranded jobs must lose authority on demotion"
        assert otel_mod._jobs_by_status_cache == {"scheduled": 9}, (  # pyright: ignore[reportPrivateUsage]  # Why: same singleton-cache read the observable callback performs.
            "the backlog gauges are every-worker samplers - demotion must keep them alive"
        )
        assert otel_mod._scheduled_count == 9, (  # pyright: ignore[reportPrivateUsage]  # Why: see above.
            "the scheduled-count twin is fed by the same every-worker "
            "sampler tick as jobs-by-status - demotion must keep it alive too"
        )
        assert otel_mod._oldest_due_age_seconds == 42.0  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        assert otel_mod._running_lease_expired_count == 5, (  # pyright: ignore[reportPrivateUsage]  # Why: see above - the zombie-running detector is an every-worker sampler with the rest of the backlog family.
            "the running-lease-expired gauge is an every-worker sampler - "
            "demotion must keep it alive like its backlog siblings"
        )
        assert otel_mod._actor_backlog_cache == {("emails", "default"): 3}, (  # pyright: ignore[reportPrivateUsage]  # Why: see above.
            "the per-actor backlog depth is sampled by the same every-worker "
            "loop - demotion must keep it alive"
        )
        assert otel_mod._actor_oldest_pending_age_cache == {("emails", "default"): 12.5}, (  # pyright: ignore[reportPrivateUsage]  # Why: see above.
            "the per-actor oldest-pending age is sampled by the same "
            "every-worker loop - demotion must keep it alive"
        )
    finally:
        # Restore the process-wide sampler caches this test populated.
        update_queue_depth_cache({})
        update_queue_live_workers_cache({})
        update_queue_utilization_cache({})
        update_reservation_slots_cache({})
        update_stranded_jobs_cache({})
        otel_mod.update_jobs_by_status_cache({})
        update_scheduled_count_cache(0)
        update_oldest_due_age_cache(0.0)
        update_running_lease_expired_cache(0)
        update_actor_backlog_cache({})
        update_actor_oldest_pending_age_cache({})


def _queue_depth_cache() -> dict[str, int]:
    import taskq.obs._otel as otel_mod

    return dict(otel_mod._queue_depth_cache)  # pyright: ignore[reportPrivateUsage]  # Why: reading the singleton cache the demotion path clears.


def _reservation_cache() -> dict[str, int]:
    import taskq.obs._otel as otel_mod

    return dict(otel_mod._reservation_slots_cache)  # pyright: ignore[reportPrivateUsage]  # Why: see above.


def _stranded_cache() -> dict[tuple[str, StrandedReason], int]:
    import taskq.obs._otel as otel_mod

    return dict(otel_mod._stranded_jobs_cache)  # pyright: ignore[reportPrivateUsage]  # Why: see above.


# ── (b)/(c) the real statements against a real schema ────────────────────


async def _seed_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    scheduled_at: datetime,
) -> UUID:
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: schema is the module fixture's validated identifier; no user input.
        "retry_kind, status, priority, scheduled_at) "
        "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 1, 'non_retryable', "
        "$2, 0, $3)",
        job_id,
        status,
        scheduled_at,
    )
    return job_id


async def _seed_running_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    locked_by_worker: UUID | None,
    lock_expires_at: datetime | None,
    actor: str = "test_actor",
    started_at: datetime | None = None,
    cancel_phase: int = 0,
) -> UUID:
    """Seed one running row with the lock columns the zombie predicate reads
    (and the actor / started_at the running-age sampler groups on, and the
    cancel_phase the zombie predicate's carve-out reads)."""
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: schema is the module fixture's validated identifier; no user input.
        "retry_kind, status, priority, scheduled_at, locked_by_worker, "
        "lock_expires_at, started_at, cancel_phase) "
        "VALUES ($1, $5, 'default', '{}'::jsonb, 1, 'non_retryable', "
        "'running', 0, $2, $3, $4, $6, $7)",
        job_id,
        datetime.now(UTC),
        locked_by_worker,
        lock_expires_at,
        actor,
        started_at,
        cancel_phase,
    )
    return job_id


async def _drive_one_running_sample(
    ctx: SweepContext,
) -> tuple[dict[str, int] | None, dict[str, float] | None]:
    """Run the loop until the per-actor running gauges (count, oldest age)
    are fed once; both come from one statement, so one tick feeds both."""
    counts: list[dict[str, int]] = []
    ages: list[dict[str, float]] = []
    original_count = _leader_sweeps.update_jobs_running_cache
    original_age = _leader_sweeps.update_actor_oldest_running_age_cache

    def _spy_count(data: Mapping[str, int]) -> None:
        counts.append(dict(data))

    def _spy_age(data: Mapping[str, float]) -> None:
        ages.append(dict(data))

    _leader_sweeps.update_jobs_running_cache = _spy_count  # type: ignore[assignment]  # Why: test-only instrumentation of the module's imported name, the file's established seam.
    _leader_sweeps.update_actor_oldest_running_age_cache = _spy_age  # type: ignore[assignment]  # Why: see above.
    shutdown = asyncio.Event()
    task = asyncio.create_task(_backlog_detection_loop(ctx, shutdown))
    try:
        for _ in range(400):
            if counts and ages:
                break
            await asyncio.sleep(0.01)
    finally:
        _leader_sweeps.update_jobs_running_cache = original_count  # type: ignore[assignment]  # Why: restoring the spied module attribute.
        _leader_sweeps.update_actor_oldest_running_age_cache = original_age  # type: ignore[assignment]  # Why: see above.
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return (counts[0] if counts else None), (ages[0] if ages else None)


def _pg_ctx(
    conn: asyncpg.Connection,
    *,
    schema: str,
    is_leader: bool,
) -> SweepContext:
    """SweepContext for the real-schema tests: the sampler's two statements
    run on the fixture's real connection, against the fixture's schema."""
    settings = _settings()
    settings.schema_name = schema
    settings.queue_depth_interval = 0.05  # bypasses the ge=1.0 field constraint by hand
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_PoolStub(conn),  # pyright: ignore[reportArgumentType]  # Why: the sampler's real statements run on the fixture's real connection.
        heartbeat_pool=_PoolStub(conn),  # pyright: ignore[reportArgumentType]
        worker_pool=_PoolStub(conn),  # pyright: ignore[reportArgumentType]
        notify_conn=None,
        leader_conn=None,
    )
    if is_leader:
        deps.is_leader.set()
    return SweepContext(
        deps=deps,
        backend=cast("Backend", object()),
        # A clock the loop never consults; its arbiter is the server clock.
        clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)),
        worker_id=new_uuid(),
    )


@pytest.mark.integration
async def test_oldest_due_age_and_by_status_against_real_schema(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The loop's two statements against a seeded schema: the oldest-due
    age is the seconds since the oldest DUE scheduled job became due
    (EXTRACT(EPOCH ...) over the due set only - future-scheduled and
    already-pending rows must not hold it back), and the by-status cache
    carries every status present, not a merged count."""
    schema = module_pg_schema.schema_name

    now = datetime.now(UTC)
    due_id = await _seed_job(
        clean_pg_conn, schema, status="scheduled", scheduled_at=now - timedelta(seconds=30)
    )
    await _seed_job(
        clean_pg_conn, schema, status="scheduled", scheduled_at=now + timedelta(hours=1)
    )
    await _seed_job(clean_pg_conn, schema, status="pending", scheduled_at=now)
    worker = new_uuid()
    await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=worker,
        lock_expires_at=now - timedelta(seconds=60),
        actor="resize_image",
        started_at=now - timedelta(seconds=90),
    )
    await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=worker,
        lock_expires_at=now + timedelta(seconds=60),
        actor="resize_image",
        started_at=now,
    )
    await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=None,
        lock_expires_at=None,
        actor="send_email",
        started_at=now,
    )
    await _seed_running_job(
        clean_pg_conn,
        schema,
        locked_by_worker=worker,
        lock_expires_at=now - timedelta(seconds=60),
        cancel_phase=1,
        actor="cancelling",
        started_at=now,
    )

    ctx = _pg_ctx(clean_pg_conn, schema=module_pg_schema.schema_name, is_leader=False)

    by_status, oldest_due, expired_lease = await _drive_one_sample(ctx)

    assert by_status is not None, "the sampler never ran against the real schema"
    assert by_status == {"scheduled": 2, "pending": 1, "running": 4}, (
        "the by-status cache must carry every status present - a merged or "
        f"partial split is the promotion-stall invisibility in a new shape: {by_status}"
    )
    assert oldest_due is not None and 25.0 <= oldest_due <= 45.0, (
        f"the oldest due job was seeded 30 s in the past; got {oldest_due!r} - "
        "the age must be the seconds since the OLDEST DUE job, ignoring "
        "future-scheduled rows"
    )
    assert expired_lease == 1, (
        "only the past-lease running row without cancel in flight is a zombie: "
        f"got {expired_lease!r}"
    )
    running, ages = await _drive_one_running_sample(ctx)
    assert running == {"resize_image": 2, "send_email": 1, "cancelling": 1}
    assert ages is not None and set(ages) == set(running)
    assert 85.0 <= ages["resize_image"] <= 100.0, ages
    assert 0.0 <= ages["send_email"] <= 10.0, ages
    assert 0.0 <= ages["cancelling"] <= 10.0, ages

    # Move the only due row into the future: the same real statement reports
    # an honest healthy zero, not a negative age or an omitted sample.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET scheduled_at = $2 WHERE id = $1',  # noqa: S608  # Why: fixture schema identifier; values are bound.
        due_id,
        now + timedelta(hours=2),
    )
    _by_status, oldest_due, _expired_lease = await _drive_one_sample(ctx)
    assert oldest_due == 0.0, oldest_due


# ── the armed chain-barrier gauges ───────────────────────────────────────


async def _drive_one_barrier_sample(
    ctx: SweepContext,
) -> tuple[int | None, float | None]:
    """Run the loop until the armed-barrier gauge pair is fed once."""
    observed: list[tuple[int, float]] = []
    original = _leader_sweeps.update_chain_barriers_armed_cache

    def _spy(count: int, oldest_age_s: float) -> None:
        observed.append((count, oldest_age_s))

    _leader_sweeps.update_chain_barriers_armed_cache = _spy  # type: ignore[assignment]  # Why: test-only instrumentation of the module's imported name, the file's established seam.
    shutdown = asyncio.Event()
    task = asyncio.create_task(_backlog_detection_loop(ctx, shutdown))
    try:
        for _ in range(400):
            if observed:
                break
            await asyncio.sleep(0.01)
    finally:
        _leader_sweeps.update_chain_barriers_armed_cache = original  # type: ignore[assignment]  # Why: restoring the spied module attribute.
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return observed[0] if observed else (None, None)


async def _seed_armed_barrier(
    conn: asyncpg.Connection, schema: str, *, created_seconds_ago: float
) -> UUID:
    """One armed barrier row — the exact shape the healer's walk keys on."""
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: schema is the module fixture's validated identifier; no user input.
        "retry_kind, status, priority, step_key, deps_pending, created_at, metadata, "
        "fairness_key) "
        "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 1, 'non_retryable', "
        "'pending', 0, 'src.barrier', 1, clock_timestamp() - make_interval(secs => $2), "
        "$3::jsonb, $4)",
        job_id,
        created_seconds_ago,
        '{"flow_id": "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f", "blocking_reason": "chain_barrier"}',
        "018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f",
    )
    return job_id


@pytest.mark.integration
async def test_the_armed_barrier_gauges_report_an_exact_count_and_oldest_age(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Armed-barrier gauges report an empty zero, then exact count and oldest age."""
    schema = module_pg_schema.schema_name
    ctx = _pg_ctx(clean_pg_conn, schema=schema, is_leader=False)
    assert await _drive_one_barrier_sample(ctx) == (0, 0.0)

    # The gauges' index-only read below needs these rows' pages all-visible, so
    # they commit durably: the shared cluster runs synchronous_commit=off.
    await clean_pg_conn.execute("SET synchronous_commit = on")
    newer_id = await _seed_armed_barrier(clean_pg_conn, schema, created_seconds_ago=5.0)
    older_id = await _seed_armed_barrier(clean_pg_conn, schema, created_seconds_ago=120.0)
    assert newer_id < older_id  # min(created_at), never UUID/id order, owns the age

    armed, oldest_age = await _drive_one_barrier_sample(ctx)

    assert armed == 2, f"expected 2 armed barriers; got {armed!r}"
    assert oldest_age is not None and 110.0 <= oldest_age <= 140.0, oldest_age

    # The same rows prove the sampler's count/min read is index-only.
    await vacuum_until_all_visible(clean_pg_conn, schema, "jobs")
    query = _leader_sweeps._QUERY_CHAIN_BARRIERS_ARMED_SQL_TEMPLATE.format(schema=schema)  # pyright: ignore[reportPrivateUsage]
    async with clean_pg_conn.transaction():
        await clean_pg_conn.execute("SET LOCAL enable_seqscan = off")
        rows = await clean_pg_conn.fetch(f"EXPLAIN (ANALYZE) {query}")
    plan = "\n".join(str(row["QUERY PLAN"]) for row in rows)
    assert "Index Only Scan using jobs_wf_chain_barrier_walk_idx" in plan, plan


async def test_a_failed_armed_barrier_read_is_counted_and_contained(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed barrier read records timeout/log without killing the tick or publishing 0."""
    import structlog.testing

    class _BarrierReadFails(_ConnStub):
        async def fetchrow(self, sql: str, *args: object) -> object:
            raise asyncpg.exceptions.QueryCanceledError(
                "canceling the armed-barrier sample due to statement timeout"
            )

    timeouts: list[str] = []
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", timeouts.append)
    ctx = _ctx(dispatcher_pool=_PoolStub(_BarrierReadFails()), is_leader=False)

    with structlog.testing.capture_logs() as captured:
        armed, oldest_age = await _drive_one_barrier_sample(ctx)

    assert (armed, oldest_age) == (None, None)
    assert timeouts == ["chain_barriers"]
    assert any(entry.get("event") == "chain-barriers-sampling-failed" for entry in captured), (
        captured
    )


# ── the run-level terminal hook backlog gauges ───────────────────────────


async def _drive_one_hook_sample(
    ctx: SweepContext,
) -> tuple[dict[str, int] | None, float | None]:
    """Run the loop until the terminal-hook gauge pair is fed once."""
    observed: list[tuple[dict[str, int] | None, float | None]] = []
    original = _leader_sweeps.update_terminal_hooks_backlog_cache

    def _spy(by_status: Mapping[str, int] | None, oldest_age_s: float | None) -> None:
        observed.append((None if by_status is None else dict(by_status), oldest_age_s))

    _leader_sweeps.update_terminal_hooks_backlog_cache = _spy  # type: ignore[assignment]  # Why: test-only instrumentation of the module's imported name, the file's established seam.
    shutdown = asyncio.Event()
    task = asyncio.create_task(_backlog_detection_loop(ctx, shutdown))
    try:
        for _ in range(400):
            if observed:
                break
            await asyncio.sleep(0.01)
    finally:
        _leader_sweeps.update_terminal_hooks_backlog_cache = original  # type: ignore[assignment]  # Why: restoring the spied module attribute.
        shutdown.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return observed[0] if observed else (None, None)


async def _seed_terminal_roots(
    conn: asyncpg.Connection,
    schema: str,
    *,
    count: int,
    status: str,
    finished_seconds_ago: float,
    pending: bool = True,
) -> None:
    """*count* terminal workflow roots in the shape the hook backstop selects on.

    ``step_key = '__flow__'``, a terminal status and the pending marker are the
    pending indexes' predicate; ``finished_at`` backdated gives the sampler a
    real age to report. A settled root is what settlement leaves behind: the
    marker stripped, its own ``flow_id`` in place, and nothing else changed.
    """
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '  # noqa: S608  # Why: schema is the module fixture's validated identifier; every value is $n-bound.
        "retry_kind, status, priority, step_key, created_at, finished_at, metadata, "
        "fairness_key) "
        "SELECT root.id, 'wf', 'default', '{}'::jsonb, 1, 'non_retryable', "
        "$2::\"{schema}\".job_status, 0, '__flow__', "
        "clock_timestamp() - make_interval(secs => $3), "
        "clock_timestamp() - make_interval(secs => $3), "
        "jsonb_build_object('workflow', 'hook_backlog_test') || CASE WHEN $4::boolean "
        "THEN jsonb_build_object($5::text, true) "
        "ELSE jsonb_build_object('flow_id', root.id::text) END, "
        "root.id::text "
        "FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $1)) root".replace(
            "{schema}", schema
        ),
        count,
        status,
        finished_seconds_ago,
        pending,
        WF_ON_TERMINAL_PENDING_KEY,
    )


async def _terminal_hook_sample_jobs_rows(conn: asyncpg.Connection, schema: str) -> int:
    """Rows the sampler's own plan actually visits on ``jobs``.

    ``Actual Rows`` plus ``Rows Removed by Filter``, summed over the plan's
    ``jobs`` scans, is the row work one backlog tick costs the database — the
    number the sample cap exists to bound and a settled history must never
    contribute to. Counting only returned rows would miss the defect where a
    status scan rejects the whole settled history and returns nothing.
    """
    query = _leader_sweeps._QUERY_TERMINAL_HOOKS_BACKLOG_SQL_TEMPLATE.format(schema=schema)  # pyright: ignore[reportPrivateUsage]
    async with conn.transaction():
        await conn.execute("SET LOCAL enable_seqscan = off")
        rows = await conn.fetch(f"EXPLAIN (ANALYZE, FORMAT JSON) {query}")
    plan = json.loads(rows[0][0])[0]["Plan"]

    def _walk(node: dict[str, object]) -> int:
        visited = (
            int(node.get("Actual Rows") or 0) + int(node.get("Rows Removed by Filter") or 0)
            if node.get("Relation Name") == "jobs"
            else 0
        )
        children = node.get("Plans") or []
        return visited + sum(_walk(child) for child in cast("list[dict[str, object]]", children))

    return _walk(plan)


@pytest.mark.integration
async def test_the_terminal_hook_gauges_report_depth_per_status_and_oldest_age(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Depth is per terminal verdict and the age is the oldest unsettled run's."""
    schema = module_pg_schema.schema_name
    ctx = _pg_ctx(clean_pg_conn, schema=schema, is_leader=False)
    assert await _drive_one_hook_sample(ctx) == ({}, 0.0)

    await _seed_terminal_roots(
        clean_pg_conn, schema, count=1, status="failed", finished_seconds_ago=5.0
    )
    await _seed_terminal_roots(
        clean_pg_conn, schema, count=1, status="failed", finished_seconds_ago=120.0
    )
    await _seed_terminal_roots(
        clean_pg_conn, schema, count=1, status="cancelled", finished_seconds_ago=1.0
    )
    # A root whose marker settlement already stripped is NOT backlog: the gauge
    # must read the population the settlement arm still owes work for.
    await _seed_terminal_roots(
        clean_pg_conn,
        schema,
        count=1,
        status="succeeded",
        finished_seconds_ago=300.0,
        pending=False,
    )

    by_status, oldest_age = await _drive_one_hook_sample(ctx)

    assert by_status == {"failed": 2, "cancelled": 1}, by_status
    assert oldest_age is not None and 110.0 <= oldest_age <= 140.0, oldest_age

    # Settling one run (the arm's own write: strip the marker) drops the depth
    # and re-points the age at what is actually left.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET metadata = metadata - $1 '  # noqa: S608
        "WHERE status = 'failed'::\"{schema}\".job_status "
        "AND finished_at < statement_timestamp() - make_interval(secs => 60)".replace(
            "{schema}", schema
        ),
        WF_ON_TERMINAL_PENDING_KEY,
    )
    by_status, oldest_age = await _drive_one_hook_sample(ctx)

    assert by_status == {"failed": 1, "cancelled": 1}, by_status
    assert oldest_age is not None and 0.0 <= oldest_age <= 20.0, oldest_age


@pytest.mark.integration
async def test_terminal_hook_depth_is_bounded_without_losing_the_oldest_age(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A settlement outage must not make every worker scan the whole backlog.

    Each terminal status contributes at most the sampler's cap of row visits,
    while the global oldest timestamp remains exact: the oldest row is always
    inside its own status's oldest-first sample.
    """
    schema = module_pg_schema.schema_name
    cap = _leader_sweeps._TERMINAL_HOOK_BACKLOG_SAMPLE_CAP  # pyright: ignore[reportPrivateUsage]
    await _seed_terminal_roots(
        clean_pg_conn, schema, count=cap * 5, status="failed", finished_seconds_ago=5.0
    )
    await _seed_terminal_roots(
        clean_pg_conn, schema, count=1, status="cancelled", finished_seconds_ago=120.0
    )
    ctx = _pg_ctx(clean_pg_conn, schema=schema, is_leader=False)

    by_status, oldest_age = await _drive_one_hook_sample(ctx)

    assert by_status == {"failed": cap, "cancelled": 1}, by_status
    assert oldest_age is not None and 110.0 <= oldest_age <= 140.0, oldest_age

    await clean_pg_conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    visited = await _terminal_hook_sample_jobs_rows(clean_pg_conn, schema)
    assert visited <= cap + 1, (
        f"one tick visited {visited} rows for a {cap * 5 + 1}-row backlog — "
        "the per-status cap is not bounding the scan"
    )


@pytest.mark.integration
async def test_terminal_hook_sampling_does_not_walk_settled_history(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An empty hook backlog costs nothing, however long the terminal history.

    The sampler runs on every worker at the queue-depth interval, so the
    population it reads must be the unsettled one: visiting a settled root
    once per tick per worker is a recurring scan of every run the engine has
    ever finished, growing until retention.
    """
    schema = module_pg_schema.schema_name
    # A settled root is history: terminal, marker stripped, nothing the gauge is
    # owed. Backdated an hour so it sits well past any settlement window.
    await _seed_terminal_roots(
        clean_pg_conn,
        schema,
        count=5000,
        status="failed",
        finished_seconds_ago=3600.0,
        pending=False,
    )
    ctx = _pg_ctx(clean_pg_conn, schema=schema, is_leader=False)

    assert await _drive_one_hook_sample(ctx) == ({}, 0.0)

    await clean_pg_conn.execute(f'VACUUM (ANALYZE) "{schema}".jobs')
    visited = await _terminal_hook_sample_jobs_rows(clean_pg_conn, schema)
    assert visited == 0, (
        f"one tick visited {visited} settled roots for an empty hook backlog — "
        "the sampler reads terminal history the gauge does not describe"
    )


async def test_a_failed_terminal_hook_read_is_counted_and_contained(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed hook-backlog read counts on the metric plane and publishes no sample."""
    import structlog.testing

    class _HookReadFails(_ConnStub):
        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            if "GROUPING SETS" in sql:
                raise asyncpg.exceptions.QueryCanceledError(
                    "canceling the terminal-hook sample due to statement timeout"
                )
            return await super().fetch(sql, *args)

        async def fetchrow(self, sql: str, *args: object) -> object:
            # The armed-barrier sibling reads through fetchrow; let it succeed so
            # the assertion below names exactly one failed sampler.
            return None

    timeouts: list[str] = []
    monkeypatch.setattr(_leader_sweeps, "record_sweep_timeout", timeouts.append)
    ctx = _ctx(dispatcher_pool=_PoolStub(_HookReadFails()), is_leader=False)

    with structlog.testing.capture_logs() as captured:
        by_status, oldest_age = await _drive_one_hook_sample(ctx)

    assert (by_status, oldest_age) == (None, None)
    assert timeouts == ["terminal_hooks"]
    assert any(entry.get("event") == "terminal-hooks-sampling-failed" for entry in captured), (
        captured
    )

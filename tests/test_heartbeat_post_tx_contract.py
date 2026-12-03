"""Regression: the heartbeat's post-transaction contract, against real PG.

``taskq.worker.cancel``'s module docstring states that ``run_post_tx`` is
always called after ``run_in_tx`` on the same tick, "even when ``run_in_tx``
raises; ``heartbeat_loop`` must call it in a ``finally`` block".  It did not:
the call sat after the transaction block on the success path only.

Two jobs crossing the cancel grace in one tick share one transaction.  If the
second job's write fails, the first job's ``cancel_phase = 2`` write and its
audit event roll back with it - while the first job's Task was genuinely
already cancelled in memory and its in-process phase left at FORCED.  Nothing
ever re-issued that write: the phase-2 block only fires from a local
COOPERATIVE phase, so PG stayed at phase 1 forever and ``mark_abandoned``'s
``cancel_phase = 2`` guard could never match.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio

from taskq._ids import new_uuid
from taskq.backend._protocol import CancelPhase, JobId
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.pg import create_workered_running_job
from taskq.worker.cancel import make_cancel_controller
from taskq.worker.heartbeat import heartbeat_loop
from tests._cancel_ctx import make_ctx

pytestmark = pytest.mark.integration


def _sleeper() -> asyncio.Task[object]:
    return asyncio.get_running_loop().create_task(asyncio.sleep(3600))


async def _cancel_phase_of(conn: asyncpg.Connection, schema: str, job_id: UUID) -> int:
    phase = await conn.fetchval(
        f'SELECT cancel_phase FROM "{schema}".jobs WHERE id = $1',  # noqa: S608
        job_id,
    )
    assert phase is not None
    return int(phase)


async def _escalation_event_count(conn: asyncpg.Connection, schema: str, job_id: UUID) -> int:
    count = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_events '  # noqa: S608
        "WHERE job_id = $1 AND kind = 'state_change' AND (detail->>'cancel_phase_to') = '2'",
        job_id,
    )
    return int(count or 0)


class _FailingController:
    """Stands in for a tick whose second job's write blows up the transaction."""

    def __init__(self) -> None:
        self.in_tx_entered = asyncio.Event()
        self.post_tx_calls = 0

    async def run_in_tx(self, conn: asyncpg.Connection) -> None:
        self.in_tx_entered.set()
        raise asyncpg.PostgresConnectionError("second job's phase-2 write failed")

    async def run_post_tx(self) -> None:
        self.post_tx_calls += 1


@pytest_asyncio.fixture
async def unbudgeted_heartbeat_pool(clean_jobs_app: JobsApp) -> AsyncIterator[JobsApp]:
    """``clean_jobs_app`` whose heartbeat pool carries no command budget.

    Two of the tests here drive the cancel controller directly: they hold a
    connection from ``deps.heartbeat_pool`` for the tick's transaction, the
    row reads inside it, and the observation fetches after it. Those
    connections carry ``heartbeat_command_timeout`` - 0.1s at the blitz
    integration defaults this fixture chain builds with - a budget
    calibrated for the heartbeat tick's own liveness statement sequence,
    not for a test's choreography statements. On a loaded CI runner a
    choreography read waits out a scheduling hiccup (a -n 4 runner's other
    workers, the containers' own PG) and blows the budget at the asyncpg
    protocol: a bare TimeoutError raised from the test's own fetchval
    (``test_failed_abandon_keeps_the_job_registered_for_a_retry``'s status
    observation, CI 2026-09-22) while the post-transaction contract under
    test was perfectly healthy. The fixture swaps in a dedicated pool with
    no command timeout; the suite-wide pytest-timeout bounds it. The
    backend reads ``deps.heartbeat_pool`` through the live property, so the
    swap covers every choreography consumer. What the tests assert - the
    registry entry, the FORCED fallback, the unapplied abandon - is
    untouched, and the one-tick tests that run the real loop keep the
    loop's own pool, its documented contract. The same treatment is the one
    ``test_postgres_missing_methods.py``'s ``clean_state_jobs_app`` and
    ``test_heartbeat_chaos.py``'s dedicated observation connection already
    established.
    """
    deps = clean_jobs_app.deps
    assert deps.settings.pg_dsn_direct is not None
    unbudgeted = await asyncpg.create_pool(deps.settings.pg_dsn_direct, min_size=1, max_size=2)
    deps.heartbeat_pool = unbudgeted
    try:
        yield clean_jobs_app
    finally:
        await unbudgeted.close()


class _HealthyController:
    """Control: a controller whose tick commits normally."""

    def __init__(self) -> None:
        self.in_tx_entered = asyncio.Event()
        self.post_tx_calls = 0

    async def run_in_tx(self, conn: asyncpg.Connection) -> None:
        self.in_tx_entered.set()

    async def run_post_tx(self) -> None:
        self.post_tx_calls += 1


async def _one_tick(deps: object, controller: _FailingController | _HealthyController) -> None:
    """Drive heartbeat_loop through exactly one tick with *controller*."""
    deps.settings.heartbeat_interval = 0.05  # pyright: ignore[reportAttributeAccessIssue]  # Why: WorkerDeps carries the loaded WorkerSettings; shortening the interval keeps the test fast
    shutdown = asyncio.Event()
    task = asyncio.create_task(
        heartbeat_loop(
            deps,  # pyright: ignore[reportArgumentType]  # Why: real WorkerDeps from the clean_jobs_app fixture, typed as object here to keep the helper signature short
            new_uuid(),
            shutdown,
            cancel_controller=controller,  # pyright: ignore[reportArgumentType]  # Why: structural CancelController stub
        )
    )
    try:
        await asyncio.wait_for(controller.in_tx_entered.wait(), timeout=10.0)
    finally:
        shutdown.set()
        await asyncio.wait_for(task, timeout=10.0)


async def test_run_post_tx_runs_even_when_the_tick_transaction_fails(
    clean_jobs_app: JobsApp,
) -> None:
    """Phase-3 work queued before the error must still be drained."""
    controller = _FailingController()
    await _one_tick(clean_jobs_app.deps, controller)
    assert controller.post_tx_calls >= 1, "run_post_tx was skipped on a failing tick"


async def test_run_post_tx_runs_on_a_healthy_tick(clean_jobs_app: JobsApp) -> None:
    controller = _HealthyController()
    await _one_tick(clean_jobs_app.deps, controller)
    assert controller.post_tx_calls >= 1


async def test_rolled_back_phase_2_write_is_reissued_on_the_next_tick(
    unbudgeted_heartbeat_pool: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A phase-2 escalation lost to a rolled-back tick must be re-written.

    Tick 1 escalates job A in memory (task cancelled, local phase FORCED) and
    writes ``cancel_phase = 2``; a later statement in the same heartbeat
    transaction then fails, so the write and its audit event roll back.  The
    next tick must notice that PG is still at phase 1 and re-issue both.
    """
    deps = unbudgeted_heartbeat_pool.deps
    schema = module_pg_schema.schema_name
    loop = asyncio.get_running_loop()

    async with deps.worker_pool.acquire() as setup_conn:
        worker_id, job_id = await create_workered_running_job(
            setup_conn,
            schema,
            cancel_phase=1,
            cancel_requested_at=datetime.now(UTC),
        )

    task = _sleeper()
    await deps.active_jobs.register(JobId(job_id), task, make_ctx(JobId(job_id), worker_id))
    active = deps.active_jobs.get(JobId(job_id))
    assert active is not None
    active.cancel_phase = CancelPhase.COOPERATIVE
    # Past the cancel grace (phase 2 is due) but well inside the cleanup
    # grace, so phase 3 stays out of this scenario.
    deps.settings.cancellation_grace_period = 0.0
    deps.settings.cleanup_grace_period = 3600.0
    active.cancel_observed_at = loop.time() - 1.0

    controller = make_cancel_controller(deps, worker_id, unbudgeted_heartbeat_pool.backend)

    class _BoomError(Exception):
        """Raised to fail a later statement of the heartbeat tick's transaction."""

    try:
        async with deps.heartbeat_pool.acquire() as conn:
            with pytest.raises(_BoomError):
                async with conn.transaction():
                    await controller.run_in_tx(conn)
                    # A later statement of the same heartbeat tick fails.
                    raise _BoomError
            # heartbeat_loop's finally.
            await controller.run_post_tx()

            assert active.cancel_phase == CancelPhase.FORCED
            assert task.cancelling() == 1
            assert await _cancel_phase_of(conn, schema, job_id) == 1, (
                "precondition: the phase-2 write must have rolled back"
            )

            # Next tick, clean.
            async with conn.transaction():
                await controller.run_in_tx(conn)
            await controller.run_post_tx()

            assert await _cancel_phase_of(conn, schema, job_id) == 2, (
                "the rolled-back phase-2 write was never re-issued"
            )
            assert await _escalation_event_count(conn, schema, job_id) == 1
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_failed_abandon_keeps_the_job_registered_for_a_retry(
    unbudgeted_heartbeat_pool: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``mark_abandoned`` that did not apply must not deregister the job.

    The drain's race window sits between the tick's poll (which queues the
    abandon off a row it saw at ``cancel_phase = 2``) and ``run_post_tx``'s
    write, after the tick's transaction commits. A writer in that window -
    a reclaim re-dispatch resetting the row, or the rolled-back phase-2
    write this module's docstring names - leaves the row short of
    ``mark_abandoned``'s ``cancel_phase = 2`` guard. The abandon is then a
    no-op, and dropping the registry entry would strand a still-running
    job with no path back to cancellation.
    """
    deps = unbudgeted_heartbeat_pool.deps
    schema = module_pg_schema.schema_name
    loop = asyncio.get_running_loop()

    async with deps.worker_pool.acquire() as setup_conn:
        worker_id, job_id = await create_workered_running_job(
            setup_conn,
            schema,
            cancel_phase=2,
            cancel_requested_at=datetime.now(UTC),
        )

    task = _sleeper()
    await deps.active_jobs.register(JobId(job_id), task, make_ctx(JobId(job_id), worker_id))
    active = deps.active_jobs.get(JobId(job_id))
    assert active is not None
    active.cancel_phase = CancelPhase.FORCED
    deps.settings.cancellation_grace_period = 0.0
    deps.settings.cleanup_grace_period = 0.0
    active.cancel_observed_at = loop.time() - 1.0

    controller = make_cancel_controller(deps, worker_id, unbudgeted_heartbeat_pool.backend)
    try:
        async with deps.heartbeat_pool.acquire() as conn:
            async with conn.transaction():
                await controller.run_in_tx(conn)
            # The poll saw the row at cancel_phase = 2 and queued the
            # abandon; the guard evaporates in the drain's race window.
            await conn.execute(
                f'UPDATE "{schema}".jobs SET cancel_phase = 0 WHERE id = $1',  # noqa: S608
                job_id,
            )
            await controller.run_post_tx()

            row_status = await conn.fetchval(
                f'SELECT status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608
                job_id,
            )
        assert row_status == "running", "mark_abandoned cannot apply without cancel_phase = 2"
        assert deps.active_jobs.get(JobId(job_id)) is not None, (
            "job was deregistered even though the abandon never applied"
        )
        assert active.cancel_phase == CancelPhase.FORCED, (
            "phase must fall back to FORCED so a later tick can retry the abandon"
        )
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_rolled_back_heartbeat_tick_publishes_no_lease_renewal_skip_telemetry(
    unbudgeted_heartbeat_pool: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a heartbeat tick's transaction rolls back after the lock-first
    renewal skipped a held row, neither the ``lease_renewal_skipped`` counter
    nor the ``heartbeat-lease-renewal-skipped`` warning may be emitted."""
    from datetime import timedelta

    import structlog.testing
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs._otel as otel_mod
    from taskq.testing.otel import counter_data_points

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter("heartbeat-post-tx-skip")
    monkeypatch.setattr(
        otel_mod,
        "_lease_renewal_skipped",
        meter.create_counter("taskq.heartbeat.lease_renewal_skipped", unit="{row}"),
    )

    deps = unbudgeted_heartbeat_pool.deps
    schema = module_pg_schema.schema_name
    deps.settings.heartbeat_interval = 0.05
    deps.settings.lock_lease = 2.0
    deps.settings.heartbeat_command_timeout = 1.0
    deps.settings.max_heartbeat_failures = 1

    async with deps.worker_pool.acquire() as setup_conn:
        worker_id, job_id = await create_workered_running_job(
            setup_conn,
            schema,
            lock_expires_at=datetime.now(UTC) + timedelta(seconds=0.1),
        )

    blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
    tx = blocker.transaction()
    await tx.start()
    try:
        # Hold the row's write lock so the renewal's SKIP LOCKED steps over it.
        await blocker.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata WHERE id = $1',  # noqa: S608
            job_id,
        )
        failing = _FailingController()
        shutdown = asyncio.Event()
        with structlog.testing.capture_logs() as logs:
            hb_task = asyncio.create_task(
                heartbeat_loop(deps, worker_id, shutdown, cancel_controller=failing)
            )
            await asyncio.wait_for(failing.in_tx_entered.wait(), timeout=10.0)
            shutdown.set()
            await asyncio.wait_for(hb_task, timeout=10.0)
    finally:
        await tx.rollback()
        await blocker.close()

    assert deps.heartbeat_failures >= 1, "the tick did not fail and roll back as arranged"
    points = counter_data_points(reader, "taskq.heartbeat.lease_renewal_skipped")
    skip_logs = [entry for entry in logs if entry.get("event") == "heartbeat-lease-renewal-skipped"]
    assert points == [], (
        "a rolled-back heartbeat tick published lease_renewal_skipped counter points: "
        f"{[(p.value, dict(p.attributes or {})) for p in points]}"
    )
    assert skip_logs == [], (
        f"a rolled-back heartbeat tick logged heartbeat-lease-renewal-skipped: {skip_logs}"
    )


async def test_a_committed_beat_counts_the_row_it_skipped_as_at_risk(
    unbudgeted_heartbeat_pool: JobsApp,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The committed-beat half of the same contract: the skip is COUNTED, once
    per row, under the ``at_risk`` label when its deadline lapses before the
    next beat can renew it.
    """
    from datetime import timedelta

    import structlog.testing
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    import taskq.obs._otel as otel_mod
    from taskq.testing.otel import counter_data_points

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    meter = provider.get_meter("heartbeat-committed-skip")
    monkeypatch.setattr(
        otel_mod,
        "_lease_renewal_skipped",
        meter.create_counter("taskq.heartbeat.lease_renewal_skipped", unit="{row}"),
    )

    deps = unbudgeted_heartbeat_pool.deps
    schema = module_pg_schema.schema_name
    deps.settings.heartbeat_interval = 0.05
    deps.settings.lock_lease = 2.0
    deps.settings.heartbeat_command_timeout = 1.0
    deps.settings.max_heartbeat_failures = 1

    async with deps.worker_pool.acquire() as setup_conn:
        worker_id, job_id = await create_workered_running_job(
            setup_conn,
            schema,
            lock_expires_at=datetime.now(UTC) + timedelta(seconds=0.1),
        )

    blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
    tx = blocker.transaction()
    await tx.start()
    try:
        # Hold the row's write lock so the renewal's SKIP LOCKED steps over it.
        await blocker.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata WHERE id = $1',  # noqa: S608
            job_id,
        )
        shutdown = asyncio.Event()

        class _SingleTickController:
            async def run_in_tx(self, conn: asyncpg.Connection) -> None:
                del conn

            async def run_post_tx(self) -> None:
                shutdown.set()

        with structlog.testing.capture_logs() as logs:
            hb_task = asyncio.create_task(
                heartbeat_loop(deps, worker_id, shutdown, cancel_controller=_SingleTickController())
            )
            await asyncio.wait_for(hb_task, timeout=10.0)
    finally:
        await tx.rollback()
        await blocker.close()

    points = counter_data_points(reader, "taskq.heartbeat.lease_renewal_skipped")
    assert points, "a committed beat that skipped a held row recorded no skip at all"
    attributed = [dict(p.attributes or {}) for p in points]
    assert all(attrs.get("at_risk") == "true" for attrs in attributed), attributed
    assert sum(p.value for p in points) == 1.0, points
    skip_logs = [entry for entry in logs if entry.get("event") == "heartbeat-lease-renewal-skipped"]
    assert skip_logs, "the committed skip was counted but never logged"
    assert skip_logs[0]["skipped_at_risk"] == 1

"""Integration tests for MaintenanceLeader.

Tests cover the election lifecycle through failover, plus the
acceptance-definition assertion.

Each test uses per-test schema isolation against the session-scoped PG
container. Short heartbeat intervals (0.5 s) keep the suite fast; default
intervals (10.0 s) would make each test wait ~12 s.
"""

import asyncio
import logging
import time
from contextlib import AsyncExitStack, suppress
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import UUID

import asyncpg
import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from taskq._forkguard import take_parent_fork_event
from taskq._ids import new_base62, new_uuid
from taskq.backend._protocol import JobId
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.connections import WorkerConnections
from taskq.constants import schema_lock_name, wake_channel
from taskq.obs import setup_logging
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.pg import create_worker
from taskq.worker.deps import WorkerDeps, open_dedicated_conn, open_worker_deps
from taskq.worker.heartbeat import heartbeat_loop, isolate_self
from taskq.worker.leader import MaintenanceLeader

pytestmark = pytest.mark.integration

_HEARTBEAT_INTERVAL = 0.5
_LOCK_LEASE = 750.0
# These modules pass max_heartbeat_failures=999 (isolation must never
# fire mid-test); the cascade floor sizes the lease with it:
# 1000 beats x (0.5 + 2 x 0.1) = 700s of worst coherent gap, and the
# validator refuses anything under it. Nothing here waits on the lease:
# rows are stamped with explicit expiry timestamps.


def _scoped_application_dsn(pg_dsn: str, app_name: str) -> str:
    """Tag *pg_dsn* with a unique ``application_name`` for ``pg_stat_activity`` isolation.

    The shared session PostgreSQL container hosts concurrent pytest-xdist workers
    on the same database, so unscoped ``pg_stat_activity`` counts drift whenever
    sibling workers open or close connections. Tagging the DSN scopes session
    accounting strictly to this test's pools and dedicated connections.
    """
    parts = urlsplit(pg_dsn)
    params = [
        (k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != "application_name"
    ]
    params.append(("application_name", app_name))
    return urlunsplit(parts._replace(query=urlencode(params)))


def _build_short_settings(
    pg_dsn: str,
    schema: str,
    *,
    env_overrides: dict[str, str] | None = None,
) -> WorkerSettings:
    schema_lower = schema.lower()
    env = {
        "TASKQ_PG_DSN": _scoped_application_dsn(pg_dsn, schema_lower),
        "TASKQ_SCHEMA_NAME": schema_lower,
        "TASKQ_HEARTBEAT_INTERVAL": str(_HEARTBEAT_INTERVAL),
        "TASKQ_LOCK_LEASE": str(_LOCK_LEASE),
        "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "1.2",
        "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
        "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",  # the lag lattice: check < warn (the F6 storm refusal)
        "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
        "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
        "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
        "TASKQ_MAX_HEARTBEAT_FAILURES": "999",
    }
    if env_overrides:
        env.update(env_overrides)
    return WorkerSettings.load_from_dict(env)


async def _open_single(
    pg_dsn: str,
    schema: str,
    *,
    connections: WorkerConnections | None = None,
    env_overrides: dict[str, str] | None = None,
) -> tuple[str, AsyncExitStack, WorkerDeps, PostgresBackend, UUID]:
    from taskq.migrate import apply_pending

    settings = _build_short_settings(pg_dsn, schema, env_overrides=env_overrides)

    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        await apply_pending(conn, schema=settings.schema_name)
    finally:
        await conn.close()

    assert settings.pg_dsn_direct is not None

    stack = AsyncExitStack()
    deps: WorkerDeps = await stack.enter_async_context(
        open_worker_deps(settings, connections=connections)
    )
    try:
        cancellation_grace = timedelta(seconds=deps.settings.cancellation_grace_period)
        cleanup_grace = timedelta(seconds=deps.settings.cleanup_grace_period)
        backend: PostgresBackend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=cancellation_grace,
            cleanup_grace_period=cleanup_grace,
        )
    except BaseException:
        await stack.aclose()
        raise

    worker_id = new_uuid()
    async with deps.dispatcher_pool.acquire() as conn:
        await create_worker(conn, settings.schema_name, worker_id)

    return settings.schema_name, stack, deps, backend, worker_id


async def _open_two(
    pg_dsn: str, schema: str
) -> tuple[
    str,
    AsyncExitStack,
    WorkerDeps,
    PostgresBackend,
    UUID,
    AsyncExitStack,
    WorkerDeps,
    PostgresBackend,
    UUID,
]:
    from taskq.migrate import apply_pending

    settings = _build_short_settings(pg_dsn, schema)

    conn = await asyncpg.connect(str(settings.pg_dsn))
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{settings.schema_name}" CASCADE')
        await apply_pending(conn, schema=settings.schema_name)
    finally:
        await conn.close()

    assert settings.pg_dsn_direct is not None

    wid_a, wid_b = new_uuid(), new_uuid()

    stack_a = AsyncExitStack()
    deps_a: WorkerDeps = await stack_a.enter_async_context(open_worker_deps(settings))
    try:
        backend_a: PostgresBackend = PostgresBackend(
            deps_a,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=0),
            cleanup_grace_period=timedelta(seconds=0),
        )
    except BaseException:
        await stack_a.aclose()
        raise

    stack_b = AsyncExitStack()
    deps_b: WorkerDeps = await stack_b.enter_async_context(open_worker_deps(settings))
    try:
        backend_b: PostgresBackend = PostgresBackend(
            deps_b,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=0),
            cleanup_grace_period=timedelta(seconds=0),
        )
    except BaseException:
        await stack_b.aclose()
        await stack_a.aclose()
        raise

    async with deps_a.dispatcher_pool.acquire() as c_a:
        await create_worker(c_a, settings.schema_name, wid_a)
    async with deps_b.dispatcher_pool.acquire() as c_b:
        await create_worker(c_b, settings.schema_name, wid_b)

    return (
        settings.schema_name,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    )


# ── Election from cold start ──────────────────────────────────────


@pytest.mark.asyncio
async def test_ti1_election_cold_start(pg_dsn: str) -> None:
    """Election from cold start sets is_leader and upserts maintenance_leader."""
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=_HEARTBEAT_INTERVAL + 2)
            assert deps.is_leader.is_set()
            async with deps.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
                )
            assert row is not None
            assert UUID(str(row["worker_id"])) == worker_id
        finally:
            shutdown.set()
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
    finally:
        await stack.aclose()


# ── Two pods race; exactly one wins ───────────────────────────────


@pytest.mark.asyncio
async def test_ti2_two_pods_race(pg_dsn: str) -> None:
    """Two pods race; exactly one wins..

    Contributes to the acceptance_definition.
    """
    (
        schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    try:
        leader_a = MaintenanceLeader(deps_a, wid_a, backend_a, clock=SystemClock())
        leader_b = MaintenanceLeader(deps_b, wid_b, backend_b, clock=SystemClock())
        shutdown = asyncio.Event()
        task_a = asyncio.create_task(leader_a.run(shutdown))
        task_b = asyncio.create_task(leader_b.run(shutdown))
        try:
            await asyncio.sleep(3 * _HEARTBEAT_INTERVAL)
            count = int(deps_a.is_leader.is_set()) + int(deps_b.is_leader.is_set())
            assert count == 1
            async with deps_a.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT count(*) as cnt FROM "{schema}".maintenance_leader'
                )
            assert row is not None
            assert row["cnt"] == 1
        finally:
            shutdown.set()
            task_a.cancel()
            task_b.cancel()
            with suppress(asyncio.CancelledError):
                await asyncio.gather(task_a, task_b, return_exceptions=True)
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


# ── Second pod becomes leader after first closes leader_conn ──────


@pytest.mark.asyncio
async def test_ti3_failover_after_leader_conn_close(pg_dsn: str) -> None:
    """Pod B becomes leader after pod A's leader_conn closes."""
    (
        schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    try:
        leader_a = MaintenanceLeader(deps_a, wid_a, backend_a, clock=SystemClock())
        leader_b = MaintenanceLeader(deps_b, wid_b, backend_b, clock=SystemClock())
        shutdown = asyncio.Event()
        task_a = asyncio.create_task(leader_a.run(shutdown))
        task_b = asyncio.create_task(leader_b.run(shutdown))
        try:
            await asyncio.sleep(3 * _HEARTBEAT_INTERVAL)

            winner_a = deps_a.is_leader.is_set()
            winner_b = deps_b.is_leader.is_set()
            assert (winner_a + winner_b) == 1, "Exactly one pod should be leader"

            if winner_a:
                winner_task = task_a
                loser_deps = deps_b
                loser_wid = wid_b
                winner_conn = deps_a.leader_conn
            else:
                winner_task = task_b
                loser_deps = deps_a
                loser_wid = wid_a
                winner_conn = deps_b.leader_conn

            winner_task.cancel()
            with suppress(asyncio.CancelledError):
                await winner_task

            if winner_conn is not None and not winner_conn.is_closed():
                await winner_conn.close()

            await asyncio.wait_for(loser_deps.is_leader.wait(), timeout=2 * _HEARTBEAT_INTERVAL + 3)
            assert loser_deps.is_leader.is_set()

            async with deps_b.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
                )
            assert row is not None
            assert UUID(str(row["worker_id"])) == loser_wid
        finally:
            shutdown.set()
            task_a.cancel()
            task_b.cancel()
            with suppress(asyncio.CancelledError):
                await asyncio.gather(task_a, task_b, return_exceptions=True)
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


# ── Advisory lock released on connection close ────────────────────


@pytest.mark.asyncio
async def test_ti4_advisory_lock_release_on_close(pg_dsn: str) -> None:
    """Session-bound advisory lock releases on connection close.

    ;.
    """
    # No per-test schema is in play here (the test never opens WorkerDeps),
    # so pin the lock of the default-configured leader: the schema-qualified
    # maintenance lock for the default schema_name ("taskq").
    lock_name = schema_lock_name("maintenance_leader", "taskq")
    conn1 = await asyncpg.connect(pg_dsn)
    try:
        got = await conn1.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
            lock_name,
        )
        assert got is True
    finally:
        await conn1.close()

    conn2 = await asyncpg.connect(pg_dsn)
    try:
        got2 = await conn2.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
            lock_name,
        )
        assert got2 is True
        await conn2.execute(
            "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
            lock_name,
        )
    finally:
        await conn2.close()


# ── Sweep 1 reclaims job with expired lock ────────────────


@pytest.mark.asyncio
async def test_ti5_sweep_1_reclaims_expired_lock(pg_dsn: str) -> None:
    """Sweep 1 reclaims a job whose lock has expired.

    Contributes to acceptance_definition.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        job_id = new_uuid()
        now = datetime.now(UTC)
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, locked_by_worker, lock_expires_at, started_at, last_heartbeat_at, cancel_phase) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, $7, $8, $9, $10, $11, $12, $13)",
                job_id,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                1,
                now - timedelta(minutes=5),
                worker_id,
                now - timedelta(minutes=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                0,
            )

        count = await backend.reclaim_expired_locks(
            timedelta(seconds=deps.settings.cancellation_grace_period),
            timedelta(seconds=deps.settings.cleanup_grace_period),
        )
        assert count > 0

        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
        assert row is not None
        assert row["status"] in ("pending", "crashed")
    finally:
        await stack.aclose()


# ── Scheduled-wake promotes job and NOTIFY fires ──────────


@pytest.mark.asyncio
async def test_ti6_scheduled_wake_promotes_and_notify(pg_dsn: str) -> None:
    """Scheduled-wake promotes a job to pending and NOTIFY fires.

    Contributes to acceptance_definition.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        channel = wake_channel(schema)
        notify_count = 0

        def _on_notify(
            connection: object,
            pid: int,
            ch: str,
            payload: object,  # pyright: ignore[reportMissingParameterType] # Why: asyncpg callback signature requires Connection | PoolConnectionProxy; importing just for type annotation is heavyweight - use object.
        ) -> None:
            nonlocal notify_count
            if ch == channel:
                notify_count += 1

        listen_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
        await listen_conn.add_listener(channel, _on_notify)  # type: ignore[reportArgumentType] # Why: asyncpg-stubs expects Awaitable | Generator return; this callback returns None - runtime asyncpg accepts both.

        try:
            job_id = new_uuid()
            now = datetime.now(UTC)
            async with deps.dispatcher_pool.acquire() as conn:
                await conn.execute(
                    f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, cancel_phase) '
                    "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'scheduled', 0, 1, $7, 0)",
                    job_id,
                    "test_actor",
                    "default",
                    "{}",
                    3,
                    "transient",
                    now + timedelta(milliseconds=500),
                )

            leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
            shutdown = asyncio.Event()
            task = asyncio.create_task(leader.run(shutdown))
            try:
                await asyncio.wait_for(deps.is_leader.wait(), timeout=_HEARTBEAT_INTERVAL + 2)

                # Poll until the wake loop promotes the job (scheduled_at is
                # +500ms) instead of a fixed 1.5s sleep - promotion latency
                # varies under parallel test load.
                status: str | None = None
                for _ in range(150):
                    async with deps.dispatcher_pool.acquire() as conn:
                        row = await conn.fetchrow(
                            f'SELECT status FROM "{schema}".jobs WHERE id = $1',
                            job_id,
                        )
                    status = None if row is None else row["status"]
                    if status == "pending" and notify_count >= 1:
                        break
                    await asyncio.sleep(0.1)
                assert status == "pending", f"job not promoted within 15s (status={status})"
                assert notify_count >= 1
            finally:
                shutdown.set()
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        finally:
            await listen_conn.remove_listener(channel, _on_notify)  # type: ignore[reportArgumentType] # Why: asyncpg-stubs expects Awaitable | Generator return; callback return type mismatch - see add_listener above.
            await listen_conn.close()
    finally:
        await stack.aclose()


# ── Equivalence - isolate_self vs sweep_expired_locks ─────────────


@pytest.mark.asyncio
async def test_ti7_equivalence_isolate_self_vs_sweep_cancel_phase_0(pg_dsn: str) -> None:
    """cancel_phase=0: isolate_self and sweep_expired_locks produce identical row state.

    forward-compat.
    """
    schema, stack, deps, _backend, worker_id_a = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        worker_id_b = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await create_worker(conn, schema, worker_id_b)

        job_a = new_uuid()
        job_b = new_uuid()
        now = datetime.now(UTC)

        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, locked_by_worker, lock_expires_at, started_at, last_heartbeat_at, cancel_phase) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, $7, $8, $9, $10, $11, $12, $13)",
                job_a,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                2,
                now - timedelta(minutes=5),
                worker_id_a,
                now - timedelta(seconds=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                0,
            )
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, locked_by_worker, lock_expires_at, started_at, last_heartbeat_at, cancel_phase) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, $7, $8, $9, $10, $11, $12, $13)",
                job_b,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                2,
                now - timedelta(minutes=5),
                worker_id_b,
                now - timedelta(seconds=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                0,
            )

        shutdown_isolate = asyncio.Event()
        await isolate_self(deps, worker_id_a, shutdown_isolate)

        async with deps.dispatcher_pool.acquire() as conn:
            await PostgresBackend.sweep_expired_locks(
                conn,
                timedelta(seconds=deps.settings.cancellation_grace_period),
                timedelta(seconds=deps.settings.cleanup_grace_period),
                schema=schema,
            )

        async with deps.dispatcher_pool.acquire() as conn:
            row_a = await conn.fetchrow(
                f'SELECT status, locked_by_worker, lock_expires_at, scheduled_at, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_a,
            )
            row_b = await conn.fetchrow(
                f'SELECT status, locked_by_worker, lock_expires_at, scheduled_at, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_b,
            )

        assert row_a is not None
        assert row_b is not None
        assert row_a["status"] == row_b["status"]
        assert row_a["locked_by_worker"] == row_b["locked_by_worker"]
        assert row_a["lock_expires_at"] == row_b["lock_expires_at"]

        if row_a["status"] == "pending":
            assert row_a["finished_at"] == row_b["finished_at"]
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_ti7_equivalence_cancel_phase_1_grace_divergence(pg_dsn: str) -> None:
    """cancel_phase=1 within grace: isolate_self reclaims, sweep_expired_locks does not.

    Documented divergence - vs sweep 1 carve-out.
    """
    schema, stack, deps, _backend, worker_id_a = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        worker_id_b = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await create_worker(conn, schema, worker_id_b)

        job_a = new_uuid()
        job_b = new_uuid()
        now = datetime.now(UTC)

        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, locked_by_worker, lock_expires_at, started_at, last_heartbeat_at, cancel_phase) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, $7, $8, $9, $10, $11, $12, $13)",
                job_a,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                2,
                now - timedelta(minutes=5),
                worker_id_a,
                now - timedelta(seconds=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                1,
            )
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, locked_by_worker, lock_expires_at, started_at, last_heartbeat_at, cancel_phase) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, $7, $8, $9, $10, $11, $12, $13)",
                job_b,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                2,
                now - timedelta(minutes=5),
                worker_id_b,
                now - timedelta(seconds=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                1,
            )

        shutdown_isolate = asyncio.Event()
        await isolate_self(deps, worker_id_a, shutdown_isolate)

        async with deps.dispatcher_pool.acquire() as conn:
            count = await PostgresBackend.sweep_expired_locks(
                conn,
                timedelta(seconds=deps.settings.cancellation_grace_period),
                timedelta(seconds=deps.settings.cleanup_grace_period),
                schema=schema,
            )

        assert count == 0

        async with deps.dispatcher_pool.acquire() as conn:
            row_a = await conn.fetchrow(f'SELECT status FROM "{schema}".jobs WHERE id = $1', job_a)
            row_b = await conn.fetchrow(f'SELECT status FROM "{schema}".jobs WHERE id = $1', job_b)

        assert row_a is not None
        assert row_b is not None
        assert row_a["status"] == "cancelled", (
            "isolate applies the cancel arm immediately (no grace headroom: "
            "the departing worker is the only writer that could have honoured "
            "the request), and with the cancel arm outranks the retry "
            "budget, so this phase=1 row terminalises rather than re-pending"
        )
        assert row_b["status"] == "running"
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_isolate_self_hands_back_an_indefinite_job_past_max_attempts(
    pg_dsn: str,
) -> None:
    """An ``indefinite`` job whose attempt counter already passed
    ``max_attempts`` is re-pended by ``isolate_self``, not terminalised.

    A running row can legitimately sit past its ``max_attempts``: the
    indefinite kind's budget is its ``schedule_to_close`` deadline, not
    the attempt count, so the consumer's own retry path keeps
    rescheduling it, and the crash-reclaim sweep hands such a job back
    (pinned for both backends in the reclaim retry-budget parity tests).
    A heartbeat-lost worker isolating itself is the same class of event -
    infrastructure, not a job failure - so the same hand-back must hold
    on this path, leaving terminalisation to the deadline sweep where an
    indefinite job's budget actually runs out.
    """
    schema, stack, deps, _backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        job_id = new_uuid()
        now = datetime.now(UTC)
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, schedule_to_close, locked_by_worker, lock_expires_at, started_at, last_heartbeat_at, cancel_phase) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, $7, $8, $9, $10, $11, $12, $13, $14)",
                job_id,
                "test_actor",
                "default",
                "{}",
                2,
                "indefinite",
                3,  # already past max_attempts - the state only this kind reaches
                now - timedelta(minutes=5),
                now + timedelta(hours=6),  # the kind's real budget, still open
                worker_id,
                now + timedelta(minutes=5),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                0,
            )

        await isolate_self(deps, worker_id, asyncio.Event())

        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )

        assert row is not None
        assert row["status"] == "pending", (
            f"isolate_self terminalised an indefinite job as {row['status']!r} at "
            "attempt 3 with max_attempts 2 while its schedule_to_close deadline "
            "was still open: max_attempts is not this kind's budget, so a "
            "heartbeat-lost worker must hand the job back, not end it"
        )
        assert row["finished_at"] is None, (
            "a job handed back for another attempt must not carry a finished_at"
        )
    finally:
        await stack.aclose()


# ── (deadline sweep): _sweep_loop drives deadline_exceeded end-to-end ──


@pytest.mark.asyncio
async def test_sweep_loop_transitions_deadline_exceeded_pending_job(
    pg_dsn: str,
) -> None:
    """acceptance: MaintenanceLeader._sweep_loop drives PG deadline_sweep
    end-to-end, transitioning a pending job with expired schedule_to_close
    to 'failed' with the correct job_attempts and job_events rows.


    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        job_id = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, status, priority, attempt, scheduled_at, schedule_to_close) '
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'pending', 0, 1, now(), now() + interval '10 seconds')",
                job_id,
                "deadline_actor",
                "default",
                "{}",
                3,
                "transient",
            )
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET schedule_to_close = now() - interval '1 second' WHERE id = $1",
                job_id,
            )

        deps.is_leader.set()
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader._sweep_loop(shutdown))
        body_exc: BaseException | None = None
        try:
            await asyncio.sleep(0.5)
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            # Graceful stop: shutdown first so the current tick finishes
            # (cancelling mid-tick detaches asyncpg's shielded pool
            # release and leaks it). The 30s grace is well above the
            # dispatcher command timeout and far under the test timeout.
            shutdown.set()
            try:
                await asyncio.wait_for(task, timeout=30.0)
            except TimeoutError:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            except BaseException:
                if body_exc is None:
                    raise

        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, error_class, error_message, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            attempt_row = await conn.fetchrow(
                f'SELECT count(*) AS cnt, bool_and(started_at IS NOT NULL) AS has_started_at, bool_and(worker_id IS NULL) AS no_worker FROM "{schema}".job_attempts WHERE job_id = $1',
                job_id,
            )
            event_row = await conn.fetchrow(
                f"SELECT count(*) AS cnt FROM \"{schema}\".job_events WHERE job_id = $1 AND kind = 'state_change' AND detail->>'to_state' = 'failed' AND detail->>'error_class' = 'DeadlineExceeded'",
                job_id,
            )

        assert row is not None
        assert row["status"] == "failed"
        assert row["error_class"] == "DeadlineExceeded"
        assert row["error_message"] == "schedule_to_close reached before next dispatch"
        assert row["finished_at"] is not None

        assert attempt_row is not None
        assert attempt_row["cnt"] == 1
        assert attempt_row["has_started_at"] is True
        assert attempt_row["no_worker"] is True

        assert event_row is not None
        assert event_row["cnt"] == 1
    finally:
        await stack.aclose()


# ── FK violation on upsert triggers shutdown ─────────────────────


@pytest.mark.asyncio
async def test_tn5_fk_violation_triggers_shutdown(pg_dsn: str) -> None:
    """A PERMANENT registration refusal on elect still fails closed.

    The FK arm's first move is the idempotent re-registration (a reaped
    row recovers there), so this pin blocks re-insertion for real: a
    BEFORE INSERT trigger on workers raising SQLSTATE 42501, a non
    -transient refusal the server will repeat forever. The initial elect
    hits the FK, the restore is refused, and the fail-closed arm sets the
    process-wide shutdown with the refusal's cause attached - never a
    transient retry log-storming a permanent fault, never a silent
    restore-then-die.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        # The permanent fault: every future registration INSERT for this
        # schema is refused (the deployment that can no longer register
        # workers - revoked privilege, broken constraint). 42501 maps to
        # asyncpg.InsufficientPrivilegeError, deliberately outside
        # TRANSIENT_PG_ERRORS.
        await deps.dispatcher_pool.execute(
            f'CREATE FUNCTION "{schema}"._refuse_worker_reinsert() RETURNS trigger '  # Why: schema is a validated identifier constant, not user input.
            "AS $$ BEGIN RAISE EXCEPTION 'worker re-insertion refused' "
            "USING ERRCODE = '42501'; END; $$ LANGUAGE plpgsql"
        )
        await deps.dispatcher_pool.execute(
            f'CREATE TRIGGER refuse_worker_reinsert BEFORE INSERT ON "{schema}".workers '  # Why: see above.
            f'FOR EACH ROW EXECUTE FUNCTION "{schema}"._refuse_worker_reinsert()'
        )

        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=_HEARTBEAT_INTERVAL + 2)
            assert deps.is_leader.is_set()

            raw_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
            try:
                await raw_conn.execute(
                    f'DELETE FROM "{schema}".workers WHERE id = $1',
                    worker_id,
                )
            finally:
                await raw_conn.close()

            # is_leader.is_set() guarantees leader_conn is open and non-None.
            await deps.leader_conn.close()  # pyright: ignore[reportOptionalMemberAccess] # Why: is_leader.set() guarantees leader_conn was opened; pyright cannot narrow across the Event boundary.
            deps.leader_conn = None

            await asyncio.wait_for(shutdown.wait(), timeout=_HEARTBEAT_INTERVAL + 5)
            assert shutdown.is_set()
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        finally:
            if not shutdown.is_set():
                shutdown.set()
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
    finally:
        await stack.aclose()


# ── Crash-reclaim observability via poll_reclaim_events ──────────


@pytest.mark.asyncio
async def test_ti7_crash_reclaim_observable_via_poll(pg_dsn: str) -> None:
    """Real-crash end-to-end: a worker's connection is killed via
    pg_terminate_backend, the lock expires, Sweep 1 reclaims the job,
    and a consumer observes the terminal transition via
    poll_reclaim_events without polling list_jobs/get itself.

    Contributes to acceptance_definition.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        now = datetime.now(UTC)

        # Open a dedicated connection simulating the worker's session
        worker_conn = await asyncpg.connect(str(deps.settings.pg_dsn))
        # Fetched immediately after connect (before anything that could
        # fail) so it's unconditionally bound for the finally block below.
        worker_pid = await worker_conn.fetchval("SELECT pg_backend_pid()")
        try:
            job_id = new_uuid()
            await worker_conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, '
                f"max_attempts, retry_kind, status, priority, attempt, "
                f"scheduled_at, locked_by_worker, lock_expires_at, "
                f"started_at, last_heartbeat_at, cancel_phase) "
                f"VALUES ($1, $2, $3, $4::jsonb, $5, $6, "
                f"'running', 0, $7, $8, $9, $10, $11, $12, $13)",
                job_id,
                "test_actor",
                "default",
                "{}",
                1,
                "transient",
                1,
                now - timedelta(minutes=5),
                worker_id,
                now - timedelta(minutes=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
                0,
            )
        finally:
            # Kill the worker's connection (simulating SIGKILL)
            killer_conn = await asyncpg.connect(str(deps.settings.pg_dsn))
            try:
                await killer_conn.fetchval("SELECT pg_terminate_backend($1)", worker_pid)
            finally:
                await killer_conn.close()
            with suppress(Exception):
                await worker_conn.close()

        # Run Sweep 1
        count = await backend.reclaim_expired_locks(
            timedelta(seconds=deps.settings.cancellation_grace_period),
            timedelta(seconds=deps.settings.cleanup_grace_period),
        )
        assert count == 1

        # Consumer observes the terminal transition via poll_reclaim_events.
        # visibility_delay=0: no concurrent sweep in this test, so there is
        # no out-of-order-commit hazard to guard against - see
        # taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY.
        events = await backend.poll_reclaim_events(0, visibility_delay=timedelta(0))
        assert len(events) == 1
        evt = events[0]
        assert evt.detail["to_state"] == "crashed"
        assert evt.detail["reason"] == "lock_expired"
        assert evt.job_id == JobId(job_id)
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_ti8_fanout_outstanding_counter_reaches_zero(
    pg_dsn: str,
) -> None:
    """Fan-out scenario: enqueue N jobs, mark most succeeded, crash one,
    run the sweep, and drive an outstanding-work counter purely off
    poll_reclaim_events + the normal succeeded-path checks. The counter
    must reach zero - without poll_reclaim_events it would be stuck at 1
    forever (the regression described in the issue).

    Contributes to acceptance_definition.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        now = datetime.now(UTC)
        num_jobs = 5
        job_ids: list[UUID] = []

        # Create N running jobs with valid locks
        async with deps.dispatcher_pool.acquire() as conn:
            for _ in range(num_jobs):
                jid = new_uuid()
                job_ids.append(jid)
                await conn.execute(
                    f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, '
                    f"max_attempts, retry_kind, status, priority, attempt, "
                    f"scheduled_at, locked_by_worker, lock_expires_at, "
                    f"started_at, last_heartbeat_at, cancel_phase) "
                    f"VALUES ($1, $2, $3, $4::jsonb, $5, $6, "
                    f"'running', 0, 1, $7, $8, $9, $10, $11, 0)",
                    jid,
                    "test_actor",
                    "default",
                    "{}",
                    3,
                    "transient",
                    now - timedelta(minutes=5),
                    worker_id,
                    now + timedelta(seconds=60),
                    now - timedelta(minutes=2),
                    now - timedelta(minutes=2),
                )

        # Mark first N-1 as succeeded (the raw seed carries the
        # claim_epoch default 0: a running row written by direct SQL, no
        # claim ever stamped it)
        for jid in job_ids[:-1]:
            await backend.mark_succeeded(JobId(jid), worker_id, None, attempt=1, claim_epoch=0)

        # Force-expire the lock on the last job (simulates a crashed worker)
        crashed_jid = job_ids[-1]
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'UPDATE "{schema}".jobs SET lock_expires_at = $1 WHERE id = $2',
                now - timedelta(seconds=10),
                crashed_jid,
            )

        # Run Sweep 1
        count = await backend.reclaim_expired_locks(
            timedelta(seconds=deps.settings.cancellation_grace_period),
            timedelta(seconds=deps.settings.cleanup_grace_period),
        )
        assert count == 1

        # Drive outstanding-work counter - a consumer tracking completion
        # of a fan-out of N jobs via an outstanding-work counter.
        outstanding = num_jobs

        # Normal succeeded-path: check each non-crashed job's status
        for jid in job_ids[:-1]:
            row = await backend.get(JobId(jid))
            assert row is not None
            if row.status in (
                "succeeded",
                "failed",
                "crashed",
                "cancelled",
                "abandoned",
            ):
                outstanding -= 1

        # Crash-reclaim path: poll_reclaim_events observes the crashed job.
        # visibility_delay=0: single sweep, no concurrent-commit hazard here.
        events = await backend.poll_reclaim_events(0, visibility_delay=timedelta(0))
        assert len(events) == 1
        assert events[0].job_id == JobId(crashed_jid)
        outstanding -= 1

        assert outstanding == 0
    finally:
        await stack.aclose()


# ── Losing an election is normal, not a fault ─────────────────────


async def _run_pod(
    deps: WorkerDeps,
    backend: PostgresBackend,
    worker_id: UUID,
    shutdown: asyncio.Event,
) -> tuple[asyncio.Task[None], asyncio.Task[None]]:
    """Start one pod's leader runtime plus its heartbeat loop.

    The production pod shape: the lease row is renewed by the election
    loop itself, while the heartbeat keeps the pod's ``workers`` row live
    (stale-worker cleanup and the admin liveness verdicts read it). A
    test that started only the election loop would be exercising a pod
    shape production never runs.
    """
    leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
    election_task = asyncio.create_task(leader.run(shutdown))
    heartbeat_task = asyncio.create_task(heartbeat_loop(deps, worker_id, shutdown))
    return election_task, heartbeat_task


def _events(caplog: pytest.LogCaptureFixture, event: str) -> list[logging.LogRecord]:
    """Records whose rendered message carries *event*.

    Read off the stdlib logging stream rather than ``structlog.testing.
    capture_logs``: whether that capture sees anything depends on whether
    some earlier test in the session happened to configure structlog, so a
    log assertion built on it passes or fails by test ordering. Pairs with
    ``_route_logs_to_stdlib``, which makes the routing explicit.
    """
    return [record for record in caplog.records if event in record.getMessage()]


def _structured_events(caplog: pytest.LogCaptureFixture, event: str) -> list[dict[str, object]]:
    """The structured fields of every logged *event*.

    The stdlib bridge carries the structlog event dict as the record's own
    ``msg`` (the JSON line is rendered from it on the way out), so a
    field's value is readable without re-parsing the rendered text.
    """
    return [
        record.msg  # pyright: ignore[reportUnknownMemberType]  # Why: LogRecord.msg is typed `object`; the isinstance narrow below is the runtime guarantee it is structlog's event dict.
        for record in caplog.records
        if isinstance(record.msg, dict) and record.msg.get("event") == event
    ]


def _route_logs_to_stdlib() -> None:
    """Bind structlog to the stdlib logging stream ``caplog`` observes.

    ``setup_logging`` is the production configurator and is idempotent, so
    this is a no-op once anything (a worker boot, an earlier test) has
    already configured logging - the point is that these tests never depend
    on that having happened.
    """
    setup_logging(level="DEBUG", log_format="json")


def _drain_stale_parent_fork_stamp() -> None:
    """Consume any fork stamp a SIBLING test left in this process.

    The fork guard's parent stamp (``taskq._forkguard._parent_fork_at``)
    is a PROCESS-global: once any test has installed the guard (the
    fork-attack family does, for real), every ``fork()`` in this pytest
    process - the attack tests' own deliberate ``os.fork()`` calls, made
    with live sockets precisely to exercise the guard - stamps it, and
    the stamp is consumed by the next loop that asks. A sibling test can
    therefore leave an UNCONSUMED stamp behind: CI caught exactly that
    (``fork_age_secs: 35.593`` - fifty times this test's 3 s window, so
    the fork predated it; the fork-attack module forks in-process with
    no stamp cleanup). This test's pods are in-process asyncio tasks,
    the only error-asserting capture in the file, and their fresh
    heartbeat loops were the first consumers of the stale stamp - so
    the guard's honest report of a REAL fork landed in THIS test's
    caplog window and tripped the zero-errors assertion.

    The drain scopes the capture honestly: only forks landing after it
    are this test's signals (nothing here forks; a fresh stamp during
    the window would still be reported). Not a guard bug and not a
    leadership bug - a capture-scope discipline for any process-wide
    signal consumed per-loop in tests that share a pytest process.
    """
    take_parent_fork_event()


@pytest.mark.asyncio
async def test_losing_pod_emits_no_error_and_keeps_retrying(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """In a fleet, all but one pod loses every election, forever. That is the
    normal steady state and must never surface as an error.

    If losing looked like a fault, every multi-pod deployment would page on
    every heartbeat interval, and the one signal that actually matters - a
    fleet with no leader at all - would be buried under noise from the
    healthy majority. The losing pod must also keep its election loop alive
    so it can take over when the leader dies.
    """
    (
        _schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    try:
        shutdown = asyncio.Event()

        # The capture is armed only after the stale-stamp drain: a fork a
        # sibling test performed in this pytest process predates this
        # test's window and is not this test's signal (see the helper).
        _drain_stale_parent_fork_stamp()
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            election_a, hb_a = await _run_pod(deps_a, backend_a, wid_a, shutdown)
            election_b, hb_b = await _run_pod(deps_b, backend_b, wid_b, shutdown)
            tasks = [election_a, hb_a, election_b, hb_b]
            try:
                # Long enough for several full election cycles, so the loser
                # has lost repeatedly rather than once.
                await asyncio.sleep(6 * _HEARTBEAT_INTERVAL)

                assert int(deps_a.is_leader.is_set()) + int(deps_b.is_leader.is_set()) == 1, (
                    "exactly one pod must hold leadership"
                )
                loser_task = election_a if deps_b.is_leader.is_set() else election_b
                assert not loser_task.done(), (
                    "the losing pod's election loop must stay alive so it can take over"
                )
            finally:
                shutdown.set()
                for task in tasks:
                    task.cancel()
                with suppress(asyncio.CancelledError):
                    await asyncio.gather(*tasks, return_exceptions=True)

        # The zero-errors claim is about THIS family's captures, and the
        # asyncio transport-teardown noise is not the family's: on a
        # starved shared host (parallel CI lanes) the teardown's own
        # cancels land mid-statement and asyncio reports each aborted
        # connection ("Resetting connection with an active transaction")
        # at ERROR - infrastructure noise, observed under an
        # 11-consecutive-heartbeat-timeout cascade with the pods'
        # behavior otherwise clean. The exclusion is the MESSAGE SHAPE,
        # not the logger: asyncio's logger also carries "Task exception
        # was never retrieved" at ERROR, which is exactly the swallowed-
        # exception regression signal this family's check must keep.
        errors = [
            record
            for record in caplog.records
            if record.levelno >= logging.ERROR
            and not (
                record.name == "asyncio"
                and "Resetting connection with an active transaction" in record.getMessage()
            )
        ]
        assert errors == [], (
            "a pod that merely lost the election must not emit an error-level "
            f"signal; got {[record.getMessage() for record in errors]}"
        )
        assert _events(caplog, "leader-elected"), (
            "sanity: the captured log stream must contain the election activity "
            "this test is asserting over"
        )
        assert _events(caplog, "leader-retry"), (
            "sanity: the losing pod's retry activity must be present in the stream"
        )
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


@pytest.mark.asyncio
async def test_stale_sibling_fork_stamp_never_reports_in_the_losing_pods_window(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pin for the CI leak the losing-pod test's drain fixes: a fork stamp
    left over from a SIBLING test must never surface in this test family's
    zero-error captures.

    The reproduced shape (CI, ``fork_age_secs: 35.593``): the fork-attack
    family installs the guard and calls ``os.fork()`` in THIS pytest
    process with live sockets; its parent stamp is process-global and its
    tests leave it unconsumed. The next test whose heartbeat loops tick
    is the stamp's first consumer, so the guard's honest
    ``fork-detected-in-worker-process`` report - about a fork that
    predated the test by fifty window-lengths - landed in the losing
    pod's caplog and tripped the zero-errors assertion. The event was
    real, the report honest, the attribution a capture-scope artifact.

    Pinned here with the guard's real module state (monkeypatch-scoped):
    a stale stamp sitting exactly where a sibling would have left it,
    the losing pod's two-pod shape run over it, and the capture staying
    clean - the drain scoped the capture to forks that happen DURING the
    window. Remove the drain and this pin goes red in the CI failure's
    own shape.
    """
    import time

    import taskq._forkguard as forkguard_mod

    (
        _schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    # The sibling's leftover, exactly where the real _after_in_parent hook
    # would have left it: the CI failure's own stamp age (35.593s). The
    # loops' consume reads only this stamp (take_parent_fork_event), so
    # seeding it alone reproduces the consumer side of the leak whatever
    # the guard's install state. Monkeypatch restores the pre-test value
    # afterwards - this pin must not become the leak it pins.
    monkeypatch.setattr(forkguard_mod, "_parent_fork_at", time.monotonic() - 35.593, raising=False)

    try:
        shutdown = asyncio.Event()

        _drain_stale_parent_fork_stamp()
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            election_a, hb_a = await _run_pod(deps_a, backend_a, wid_a, shutdown)
            election_b, hb_b = await _run_pod(deps_b, backend_b, wid_b, shutdown)
            tasks = [election_a, hb_a, election_b, hb_b]
            try:
                await asyncio.sleep(6 * _HEARTBEAT_INTERVAL)

                assert int(deps_a.is_leader.is_set()) + int(deps_b.is_leader.is_set()) == 1, (
                    "sanity: exactly one pod must hold leadership"
                )
            finally:
                shutdown.set()
                for task in tasks:
                    task.cancel()
                with suppress(asyncio.CancelledError):
                    await asyncio.gather(*tasks, return_exceptions=True)

        fork_reports = [
            r for r in caplog.records if "fork-detected-in-worker-process" in r.getMessage()
        ]
        assert fork_reports == [], (
            "a STALE sibling fork stamp was reported inside this test's window: "
            "the capture absorbed a fork that predates it (the CI leak shape); "
            f"got {[r.getMessage() for r in fork_reports]}"
        )
        # Same scope as the losing-pod test above: the asyncio
        # transport-teardown message shape is not this family's capture,
        # while every other asyncio ERROR - a swallowed task exception
        # above all - stays asserted (see the comment there).
        errors = [
            record
            for record in caplog.records
            if record.levelno >= logging.ERROR
            and not (
                record.name == "asyncio"
                and "Resetting connection with an active transaction" in record.getMessage()
            )
        ]
        assert errors == [], (
            f"no error may ride a stale stamp in this family's captures; got "
            f"{[record.getMessage() for record in errors]}"
        )
        assert _events(caplog, "leader-elected"), (
            "sanity: the pods ran their election over the stale stamp"
        )
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


@pytest.mark.asyncio
async def test_healthy_fleet_elects_once_with_no_leadership_churn(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Two healthy pods must produce exactly one election, not a handover
    cycle where each pod repeatedly mistakes the other for dead.

    Leadership churn is invisible in a single-pod test and expensive in
    production: every handover tears down the leader's dedicated connection
    and restarts sweeps mid-flight, so a fleet that churns does maintenance
    work in permanently interrupted slices while looking elected throughout.
    """
    (
        _schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    try:
        shutdown = asyncio.Event()

        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            election_a, hb_a = await _run_pod(deps_a, backend_a, wid_a, shutdown)
            election_b, hb_b = await _run_pod(deps_b, backend_b, wid_b, shutdown)
            tasks = [election_a, hb_a, election_b, hb_b]
            try:
                await asyncio.sleep(8 * _HEARTBEAT_INTERVAL)
            finally:
                shutdown.set()
                for task in tasks:
                    task.cancel()
                with suppress(asyncio.CancelledError):
                    await asyncio.gather(*tasks, return_exceptions=True)

        elections = _events(caplog, "leader-elected")
        assert len(elections) == 1, (
            "a healthy two-pod fleet must elect exactly once over its lifetime; "
            f"got {len(elections)} elections, indicating leadership churn"
        )
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


@pytest.mark.asyncio
async def test_joining_pod_does_not_displace_the_incumbent_leader(pg_dsn: str) -> None:
    """Scaling a fleet up must not cause leadership churn.

    An operator adding capacity expects the existing leader to keep leading.
    A design where the newcomer wins - or where both briefly believe they
    lead - would run leader-only work twice or stall it mid-sweep at every
    deploy, which is exactly when the fleet is least able to absorb it.
    """
    (
        schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    try:
        shutdown = asyncio.Event()
        election_a, hb_a = await _run_pod(deps_a, backend_a, wid_a, shutdown)
        tasks: list[asyncio.Task[None]] = [election_a, hb_a]
        try:
            await asyncio.wait_for(deps_a.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)

            election_b, hb_b = await _run_pod(deps_b, backend_b, wid_b, shutdown)
            tasks.extend([election_b, hb_b])
            await asyncio.sleep(4 * _HEARTBEAT_INTERVAL)

            assert deps_a.is_leader.is_set(), "the incumbent must keep leadership"
            assert not deps_b.is_leader.is_set(), "the joining pod must not displace the incumbent"
            assert not election_a.done(), "the incumbent's loop must survive the newcomer joining"

            async with deps_a.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
                )
            assert row is not None
            assert UUID(str(row["worker_id"])) == wid_a, (
                "the stored leader row must still name the incumbent"
            )
        finally:
            shutdown.set()
            for task in tasks:
                task.cancel()
            with suppress(asyncio.CancelledError):
                await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


# ── Lease lifecycle: resign handover, trust window, term loss ────────
#
# The election loop's own contract over the lease row (the statement-level
# fences are pinned in tests/test_leader_lease_contract.py): a graceful
# stop hands the role over on the successor's next cycle; a leader whose
# renewal path has failed past its trust window stands down on its own
# clock, strictly before the server-side expiry it wrote, without touching
# the database; and a leader whose row was taken over under it reads the
# fence's zero rows and stands down.


@pytest.mark.asyncio
async def test_orchestrated_shutdown_still_resigns_the_lease(pg_dsn: str) -> None:
    """The production shutdown path must free the row, not just the conn.

    orchestrate_shutdown closes and nulls a TaskQ-owned ``leader_conn``
    before the leader runtime's teardown runs, so a resign that reads only
    ``deps.leader_conn`` would find nothing to write through - the row
    would be left to lapse and every graceful deploy would pay a whole
    lease of no-leader time. The resign must ride a connection that
    survives to teardown.
    """
    from taskq.worker.shutdown import orchestrate_shutdown

    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)

            # The real orchestrated path: phases, then the owned leader_conn
            # is closed and nulled, then the event fires.
            result = await orchestrate_shutdown(
                deps,
                deps.settings,
                worker_id,
                shutdown,
                None,
                backend=backend,
            )
            assert result == 0
            assert deps.leader_conn is None, (
                "test premise: the orchestrator takes leader_conn down first"
            )

            await asyncio.wait_for(task, timeout=5 * _HEARTBEAT_INTERVAL + 3)

            async with deps.dispatcher_pool.acquire() as conn:
                count = await conn.fetchval(f'SELECT count(*) FROM "{schema}".maintenance_leader')
            assert count == 0, (
                "the resign must land even though the orchestrator closed "
                "leader_conn first - otherwise the row lapses only after a "
                "whole leader_lease, and every rolling deploy pays it"
            )
        finally:
            shutdown.set()
            if not task.done():
                task.cancel()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await task
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_graceful_leader_shutdown_hands_over_within_one_election_cycle(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The resign at shutdown deletes the row, so the surviving follower
    wins on its very next election attempt - a clean exit must cost the
    fleet one election cycle, never a lease's lapse."""
    (
        schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")

    try:
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            # Per-pod shutdown events: the incumbent is stopped alone, the
            # follower keeps running - the deploy shape.
            shutdown_a, shutdown_b = asyncio.Event(), asyncio.Event()
            leader_a = MaintenanceLeader(deps_a, wid_a, backend_a, clock=SystemClock())
            leader_b = MaintenanceLeader(deps_b, wid_b, backend_b, clock=SystemClock())
            task_a = asyncio.create_task(leader_a.run(shutdown_a))
            task_b = asyncio.create_task(leader_b.run(shutdown_b))
            try:
                # Whichever pod won is the incumbent this test stops.
                await wait_for_condition(
                    lambda: deps_a.is_leader.is_set() != deps_b.is_leader.is_set(),
                    description="one pod won the initial election",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )
                if deps_a.is_leader.is_set():
                    winner_deps, winner_task, winner_shutdown = deps_a, task_a, shutdown_a
                    follower_deps, follower_wid = deps_b, wid_b
                else:
                    winner_deps, winner_task, winner_shutdown = deps_b, task_b, shutdown_b
                    follower_deps, follower_wid = deps_a, wid_a

                # The graceful stop: run()'s teardown resigns the lease
                # before the connections go. The row's absence between the
                # resign and the follower's win is deliberately not asserted
                # - the handover is designed to be faster than any
                # post-hoc read of it; what proves the resign landed is the
                # bound below: without it the follower would wait out the
                # whole lease (40s at these settings) instead of one cycle.
                winner_shutdown.set()
                await asyncio.wait_for(winner_task, timeout=5 * _HEARTBEAT_INTERVAL + 3)
                assert not winner_deps.is_leader.is_set()

                # One cycle = the follower's next election attempt.
                await wait_for_condition(
                    follower_deps.is_leader.is_set,
                    description="the follower took over on its next election cycle",
                    timeout=_HEARTBEAT_INTERVAL + 2.0,
                )
                async with follower_deps.dispatcher_pool.acquire() as conn:
                    row = await conn.fetchrow(
                        f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
                    )
                assert row is not None and UUID(str(row["worker_id"])) == follower_wid
            finally:
                shutdown_a.set()
                shutdown_b.set()
                for task in (task_a, task_b):
                    if not task.done():
                        task.cancel()
                with suppress(asyncio.CancelledError):
                    await asyncio.gather(task_a, task_b, return_exceptions=True)

        assert _events(caplog, "leader-resigned"), (
            "the graceful stop must log its resign - a handover with no resign "
            "event means the fleet paid the full lease lapse instead"
        )
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


class _HungRenewConn:
    """A leader_conn stand-in that hangs the lease renewal only.

    Every other call delegates to the real connection (the double's
    surface is derived from the real thing, not hand-listed). The hung
    renewal is cut off by the renewal's own trust-window budget - the
    leader must stand down on its own clock while the server still shows
    its lease live.
    """

    def __init__(self, real: asyncpg.Connection) -> None:
        self._real = real

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)

    async def fetchval(self, sql: str, *args: object) -> object:
        if "maintenance_leader" in sql and sql.lstrip().upper().startswith("UPDATE"):
            await asyncio.Future()  # never settles; the renewal's own deadline cuts it off
        return await self._real.fetchval(sql, *args)


class _HungElectConn:
    """A leader_conn stand-in whose elect never answers.
        fail-closed-exempt: the elect HANG fault injection: a wedged lease statement the deadline must abort, deterministically

    Used after a demotion so the election loop parks inside the elect:
    nothing can rewrite the lease row while the test reads it, which is
    what makes "the step-down touched no database state" observable
    without racing a re-election.
    """

    def __init__(self) -> None:
        self._closed = False

    async def fetchval(self, sql: str, *args: object) -> object:
        if "maintenance_leader" in sql:
            await asyncio.Future()  # never settles; released by task cancel
        return None

    async def fetchrow(self, sql: str, *args: object) -> object:
        if "maintenance_leader" in sql:
            await asyncio.Future()  # never settles; released by task cancel
        return None

    async def execute(self, sql: str, *args: object) -> str:
        return "DELETE 0"  # the teardown resign: bounded and inert here

    def is_closed(self) -> bool:
        return self._closed

    async def close(self) -> None:
        self._closed = True

    def terminate(self) -> None:
        self._closed = True


@pytest.mark.asyncio
async def test_leader_steps_down_on_its_own_clock_before_the_server_side_expiry(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The split-brain guard: the leader stops trusting its term at
    ``attempt_started + leader_lease - margin`` on its own monotonic clock -
    strictly before the ``expires_at`` the server holds - and standing down
    touches no database state.

    A renewal that cannot land (here: the connection never answers) must
    end in demotion once the remaining trust is spent, while the row the
    leader wrote is still unexpired at the server and still naming it -
    the gap that keeps a peer's takeover and this pod's leadership from
    ever overlapping.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        # The shortest honoured lease: trusted_until closes a full margin
        # before the server-side expiry the elect wrote.
        deps.settings.leader_lease = 4 * deps.settings.heartbeat_interval
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)

            async with deps.dispatcher_pool.acquire() as conn:
                before = await conn.fetchrow(
                    f'SELECT elected_at, expires_at FROM "{schema}".maintenance_leader '
                    f"WHERE singleton = true"
                )
            assert before is not None

            # Renewal answers stop here; the row at the server stays as the
            # elect wrote it until the lapse. The factory replacement makes
            # the post-demotion re-election park inside a hung elect, so the
            # row cannot be rewritten between the demotion and the reads
            # below - that is what makes "the step-down touched no database
            # state" observable without racing the loop's next cycle.
            real_conn = deps.leader_conn
            assert real_conn is not None
            deps.leader_conn = _HungRenewConn(real_conn)  # type: ignore[assignment]  # Why: a connection-boundary double; the renewal hangs while every other call delegates.

            async def _hung_factory() -> asyncpg.Connection:
                return _HungElectConn()  # type: ignore[return-value]  # Why: a connection-boundary double; see above.

            deps.leader_conn_factory = _hung_factory

            _route_logs_to_stdlib()
            with caplog.at_level(logging.DEBUG):
                await wait_for_condition(
                    lambda: any(
                        "leadership-lost" in record.getMessage() for record in caplog.records
                    ),
                    description="the leader stood down once its trust window was spent",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )

            assert not deps.is_leader.is_set()
            assert deps.leader_term is None
            assert not deps.leading()
            assert _events(caplog, "election-attempt-failed") == [], (
                "the post-demotion elect must be parked in the hang double, "
                "not failing on its driver surface"
            )

            # The ordering the trust window exists for: the demotion is
            # already latched while the server still holds the lease live.
            async with deps.dispatcher_pool.acquire() as conn:
                still_live = await conn.fetchval(
                    f'SELECT expires_at > clock_timestamp() FROM "{schema}".maintenance_leader '
                    f"WHERE singleton = true"
                )
                after = await conn.fetchrow(
                    f'SELECT elected_at, expires_at FROM "{schema}".maintenance_leader '
                    f"WHERE singleton = true"
                )
            assert still_live is True, (
                "the leader must stand down BEFORE the server-side expiry "
                "it wrote - standing down past it overlaps a peer's legal "
                "takeover"
            )
            assert after is not None
            assert after["elected_at"] == before["elected_at"], (
                "a trust-window step-down must not touch the row: no renewal "
                "landed and no resign deleted it"
            )
            assert after["expires_at"] == before["expires_at"]
        finally:
            shutdown.set()
            task.cancel()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await task
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_leader_whose_row_was_taken_over_steps_down_on_the_next_renewal(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A renewal fenced on ``(worker_id, elected_at)`` that matches no row
    means a successor holds the lease: the deposed leader stands down and
    leaves the successor's row untouched.

    The takeover itself cannot be produced by the elect statement against
    a live lease - that is the exclusion property - so the successor's row
    is seeded directly, exactly the state the fence exists to be read
    against.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)

            # A successor's row appears under the incumbent (its own lease
            # having lapsed is how production reaches this state).
            successor = new_uuid()
            async with deps.dispatcher_pool.acquire() as conn:
                await create_worker(conn, schema, successor)
                await conn.execute(
                    f'UPDATE "{schema}".maintenance_leader SET '
                    f"worker_id = $1, elected_at = clock_timestamp(), "
                    f"last_seen_at = clock_timestamp(), "
                    f"expires_at = clock_timestamp() + interval '1 hour' "
                    f"WHERE singleton = true",
                    successor,
                )

            _route_logs_to_stdlib()
            with caplog.at_level(logging.DEBUG):
                await wait_for_condition(
                    lambda: any(
                        "leadership-lost" in message and "term_lost" in message
                        for message in (record.getMessage() for record in caplog.records)
                    ),
                    description="the deposed leader stood down on its next fenced renewal",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )

            assert not deps.is_leader.is_set()
            assert deps.leader_term is None
            # The demotion touched nothing: the successor's row stands.
            async with deps.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
                )
            assert row is not None and UUID(str(row["worker_id"])) == successor, (
                "a deposed leader must leave the successor's row alone"
            )
        finally:
            shutdown.set()
            task.cancel()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await task
    finally:
        await stack.aclose()


# ── Assembled live-leader demotion and stop-handover ─────────────


@pytest.mark.asyncio
async def test_live_leader_mid_tick_demotion_halts_sweeps_and_clears_gauges(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A live ``MaintenanceLeader`` on real Postgres stops mid-tick on a
    lease takeover.

    The first sweep tick publishes gauges and sweep-health, then a table lock
    parks the next tick's first spec. While that in-flight read is blocked a
    successor takes the lease row; when the lock releases the first spec
    completes, every remaining leader-only spec is skipped, the overdue
    ``deadline_exceeded`` candidate is left untouched, and every leader-only
    gauge and sweep-health stamp stays absent after the demotion.
    """
    from tests.test_leader_demotion_gauges import (
        _LEADER_ONLY_GAUGES,
        _isolated_leader_gauges,
        _points,
    )

    reader = _isolated_leader_gauges(monkeypatch)
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn,
        f"test_leader_{new_base62()}",
        env_overrides={
            "TASKQ_SWEEP_INTERVAL": "2.0",
            "TASKQ_STRANDED_JOBS_INTERVAL": "1.0",
            "TASKQ_QUEUE_DEPTH_INTERVAL": "1.0",
            "TASKQ_RESERVATION_SLOTS_INTERVAL": "1.0",
        },
    )
    admin_conn: asyncpg.Connection | None = None
    try:
        settings = deps.settings
        # The real settings load validated both leader.sweep and
        # leader.stranded_jobs against the watchdog staleness budget.
        assert settings.sweep_interval == 2.0
        assert settings.stranded_jobs_interval == 1.0
        assert settings.dispatcher_command_timeout + settings.sweep_interval < max(
            settings.sweep_interval * settings.watchdog_tick_grace_factor,
            settings.watchdog_stale_floor,
        )
        assert settings.dispatcher_command_timeout + settings.stranded_jobs_interval < max(
            settings.stranded_jobs_interval * settings.watchdog_tick_grace_factor,
            settings.watchdog_stale_floor,
        )

        now = datetime.now(UTC)
        stranded_job = new_uuid()
        first_expired_job = new_uuid()
        blocked_expired_job = new_uuid()
        deadline_job = new_uuid()
        # A dedicated control connection: while the jobs table lock parks the
        # leader's loops, the dispatcher pool can be fully occupied by blocked
        # readers, so control traffic must not ride it.
        admin_conn = await asyncpg.connect(str(settings.pg_dsn))

        async def _insert_pending_job(job_id: UUID, *, schedule_to_close: datetime) -> None:
            await admin_conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
                "retry_kind, status, priority, attempt, scheduled_at, schedule_to_close, cancel_phase) "
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'pending', 0, 0, $7, $8, 0)",
                job_id,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                now - timedelta(minutes=2),
                schedule_to_close,
            )

        async def _insert_expired_lock_job(job_id: UUID) -> None:
            await admin_conn.execute(
                f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
                "retry_kind, status, priority, attempt, scheduled_at, locked_by_worker, "
                "lock_expires_at, started_at, last_heartbeat_at, cancel_phase) "
                "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'running', 0, 1, $7, $8, $9, $10, $11, 0)",
                job_id,
                "test_actor",
                "default",
                "{}",
                3,
                "transient",
                now - timedelta(minutes=5),
                worker_id,
                now - timedelta(minutes=1),
                now - timedelta(minutes=2),
                now - timedelta(minutes=2),
            )

        await _insert_pending_job(stranded_job, schedule_to_close=now + timedelta(hours=1))
        await _insert_expired_lock_job(first_expired_job)

        _route_logs_to_stdlib()
        shutdown = asyncio.Event()
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        task = asyncio.create_task(leader.run(shutdown))
        try:
            with caplog.at_level(logging.DEBUG):
                await asyncio.wait_for(deps.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)

                def _gauges_published() -> bool:
                    return (
                        bool(_points(reader, "taskq.queue.depth"))
                        and bool(_points(reader, "taskq.jobs.stranded"))
                        and bool(
                            _points(
                                reader,
                                "taskq.maintenance_leader.sweep_last_success_seconds",
                            )
                        )
                    )

                await wait_for_condition(
                    _gauges_published,
                    description="the live leader published leader-only gauges and sweep-health",
                    poll_interval=0.05,
                    timeout=8.0,
                )
                # The first tick's last executed spec is the cadence-gated step
                # cache arm; its debug line marks the tick's end, before the
                # sweep interval sleep.
                await wait_for_condition(
                    lambda: bool(_events(caplog, "wf_step_cache_retention_tick")),
                    description="the first live leader sweep tick completed",
                    poll_interval=0.01,
                    timeout=8.0,
                )

                # Seed work for the next tick's later deadline spec and for the
                # first spec that will park behind the table lock.
                await _insert_pending_job(
                    deadline_job, schedule_to_close=now - timedelta(minutes=1)
                )
                await _insert_expired_lock_job(blocked_expired_job)

                lock_conn = await asyncpg.connect(str(settings.pg_dsn))
                lock_tx = lock_conn.transaction()
                await lock_tx.start()
                try:
                    await lock_conn.execute(f'LOCK TABLE "{schema}".jobs IN ACCESS EXCLUSIVE MODE')

                    async def _first_sweep_spec_blocked() -> bool:
                        count = await admin_conn.fetchval(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE application_name = $1 AND state = 'active' "
                            "AND wait_event_type = 'Lock' "
                            "AND query ILIKE '%lease_arm%'",
                            schema.lower(),
                        )
                        return bool(count)

                    await wait_for_condition(
                        _first_sweep_spec_blocked,
                        description="the next sweep tick is blocked inside its first spec",
                        poll_interval=0.01,
                        timeout=6.0,
                    )

                    # A successor's row appears under the incumbent: the live
                    # leader's next fenced renewal observes term_lost and demotes.
                    successor = new_uuid()
                    await create_worker(admin_conn, schema, successor)
                    await admin_conn.execute(
                        f'UPDATE "{schema}".maintenance_leader SET '
                        "worker_id = $1, elected_at = clock_timestamp(), "
                        "last_seen_at = clock_timestamp(), "
                        "expires_at = clock_timestamp() + interval '1 hour' "
                        "WHERE singleton = true",
                        successor,
                    )
                    await wait_for_condition(
                        lambda: not deps.is_leader.is_set() and deps.leader_term is None,
                        description="the live leader demoted on the term-lost renewal",
                        poll_interval=0.02,
                        timeout=5 * _HEARTBEAT_INTERVAL + 3,
                    )
                    assert deps.is_leader.demotion_count >= 1

                    # Release the lock: the blocked reads resume after demotion.
                    unlocked_at = time.monotonic()
                    await lock_tx.rollback()
                finally:
                    if not lock_conn.is_closed():
                        if lock_conn.is_in_transaction():
                            await lock_tx.rollback()
                        await lock_conn.close()

                # The in-flight first spec must have completed (second tick's
                # debug stamp), while every later spec was skipped.
                await wait_for_condition(
                    lambda: len(_events(caplog, "sweep_expired_locks_tick")) >= 2,
                    description="the in-flight first sweep spec completed after demotion",
                    poll_interval=0.01,
                    timeout=5.0,
                )
                sampled_loops = (
                    "leader.sweep",
                    "leader.queue_depth",
                    "leader.reservation_slots",
                    "leader.stranded_jobs",
                    "leader.ratelimit_buckets",
                    "leader.queue_partitions",
                    "leader.queue_caps",
                )

                def _demoted_loops_settled() -> bool:
                    ages = deps.liveness.ages()
                    elapsed = time.monotonic() - unlocked_at
                    return all(
                        name in ages and ages[name] <= elapsed + 0.001 for name in sampled_loops
                    )

                await wait_for_condition(
                    _demoted_loops_settled,
                    description="every demoted leader loop completed a post-unlock iteration",
                    poll_interval=0.02,
                    timeout=8.0,
                )

            reclaimed_status = await admin_conn.fetchval(
                f'SELECT status::text FROM "{schema}".jobs WHERE id = $1',
                blocked_expired_job,
            )
            deadline_state = await admin_conn.fetchrow(
                f'SELECT status::text, error_class FROM "{schema}".jobs WHERE id = $1',
                deadline_job,
            )
            assert reclaimed_status in ("pending", "crashed"), (
                "the first spec already in flight when demotion landed still completed its "
                f"own batch after the lock released; got {reclaimed_status!r}"
            )
            assert deadline_state is not None
            assert deadline_state["status"] == "pending", (
                "the upcoming deadline spec must not run after mid-tick demotion; "
                f"got {deadline_state['status']!r}"
            )
            assert deadline_state["error_class"] is None
            for gauge in _LEADER_ONLY_GAUGES:
                assert _points(reader, gauge) == [], (
                    f"{gauge} republished after the mid-tick demotion"
                )
        finally:
            shutdown.set()
            if not task.done():
                task.cancel()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await task
    finally:
        if admin_conn is not None and not admin_conn.is_closed():
            await admin_conn.close()
        await stack.aclose()


@pytest.mark.asyncio
async def test_stopping_leader_with_replaced_lease_parks_after_one_delete_attempt(
    pg_dsn: str,
) -> None:
    """A stopping pod whose lease row was already replaced issues its fenced
    DELETE exactly once.

    The fenced ``DELETE 0`` is the database confirming nothing of ours is
    left, so the stop handover clears the resign fence and parks write-free.
    A statement-level trigger counts every DELETE statement against the live
    ``maintenance_leader`` table; a fence left set never reaches the parked
    state and keeps issuing heartbeat-cadence deletes instead.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'CREATE TABLE "{schema}".resign_delete_attempts (attempts integer NOT NULL)'
            )
            await conn.execute(f'INSERT INTO "{schema}".resign_delete_attempts VALUES (0)')
            await conn.execute(
                f'CREATE FUNCTION "{schema}".count_resign_attempts() RETURNS trigger '
                "LANGUAGE plpgsql AS $fn$ BEGIN "
                f'UPDATE "{schema}".resign_delete_attempts SET attempts = attempts + 1; '
                "RETURN NULL; END; $fn$"
            )
            await conn.execute(
                f"CREATE TRIGGER count_resign_attempts AFTER DELETE ON "
                f'"{schema}".maintenance_leader FOR EACH STATEMENT '
                f'EXECUTE FUNCTION "{schema}".count_resign_attempts()'
            )

        async def _delete_attempts() -> int:
            async with deps.dispatcher_pool.acquire() as conn:
                return int(
                    await conn.fetchval(f'SELECT attempts FROM "{schema}".resign_delete_attempts')
                )

        shutdown = asyncio.Event()
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await asyncio.wait_for(deps.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)

            # A successor's row replaces the incumbent's lease; no await lands
            # between the replacement commit and the stop signal.
            successor = new_uuid()
            async with deps.dispatcher_pool.acquire() as conn:
                await create_worker(conn, schema, successor)
                await conn.execute(
                    f'UPDATE "{schema}".maintenance_leader SET '
                    "worker_id = $1, elected_at = clock_timestamp(), "
                    "last_seen_at = clock_timestamp(), "
                    "expires_at = clock_timestamp() + interval '1 hour' "
                    "WHERE singleton = true",
                    successor,
                )
            deps.shutdown_start_event.set()

            async def _at_least_one_delete() -> bool:
                return await _delete_attempts() >= 1

            await wait_for_condition(
                _at_least_one_delete,
                description="the stopping leader issued its fenced DELETE",
                poll_interval=0.02,
                timeout=5 * _HEARTBEAT_INTERVAL + 3,
            )
            # Settle at the write-free park rather than sleeping through an
            # absence window: the old retry behaviour never clears this fence.
            await wait_for_condition(
                lambda: leader._resign_fence is None,  # pyright: ignore[reportPrivateUsage]  # Why: observe the election loop's settled park, while the trigger asserts the external write count.
                description="the confirmed no-op cleared the resign fence and parked the leader",
                poll_interval=0.01,
                timeout=5 * _HEARTBEAT_INTERVAL + 3,
            )
            assert "leader.election" not in deps.liveness.ages()
            assert await _delete_attempts() == 1, (
                "a confirmed DELETE 0 no-op must clear the resign fence so the stopping "
                "leader parks write-free instead of repeating fenced deletes"
            )
            async with deps.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
                )
            assert row is not None and UUID(str(row["worker_id"])) == successor, (
                "the confirmed no-op must leave the successor's row untouched"
            )
            shutdown.set()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await asyncio.wait_for(task, timeout=5.0)
            assert await _delete_attempts() == 1, (
                "the final teardown resign must not re-issue a DELETE after the fence cleared"
            )
        finally:
            shutdown.set()
            if not task.done():
                task.cancel()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await task
    finally:
        await stack.aclose()


# ── What the election line reports about the handover ────────────


@pytest.mark.asyncio
async def test_leader_elected_line_names_the_takeover_it_performed(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The ``leader-elected`` line says how the row changed hands: a pod
    taking over a lapsed predecessor's row logs ``took_over`` and names the
    deposed holder, from the elect statement's own ``OLD.worker_id``.

    A row whose holder stopped renewing is exactly how a crash failover
    reaches this pod (the elect's lapse predicate is what admits it), and
    the operator reading the line needs to know leadership CHANGED hands
    and from whom - not merely that this pod is leading.
    """
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_{new_base62()}"
    )
    try:
        # The predecessor's row, still present and lapsed: production's
        # crash-failover state (its worker row too, for the FK).
        predecessor = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await create_worker(conn, schema, predecessor)
            await conn.execute(
                f'INSERT INTO "{schema}".maintenance_leader '
                "(singleton, worker_id, elected_at, last_seen_at, expires_at) "
                "VALUES (true, $1, clock_timestamp() - interval '1 hour', "
                "clock_timestamp() - interval '1 hour', "
                "clock_timestamp() - interval '1 second')",
                predecessor,
            )

        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        _route_logs_to_stdlib()
        task = asyncio.create_task(leader._election_loop(shutdown))
        try:
            with caplog.at_level(logging.DEBUG):
                await asyncio.wait_for(deps.is_leader.wait(), timeout=5 * _HEARTBEAT_INTERVAL + 3)
        finally:
            shutdown.set()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await asyncio.wait_for(task, timeout=5.0)

        elected = _structured_events(caplog, "leader-elected")
        assert len(elected) == 1, f"expected one election line, got {elected!r}"
        assert elected[0]["worker_id"] == str(worker_id)
        assert elected[0]["transition"] == "took_over", (
            "taking over a lapsed predecessor's row must be reported as a "
            f"takeover, not a fresh election: {elected[0]!r}"
        )
        assert elected[0]["previous_worker_id"] == str(predecessor), (
            "the takeover line must name the holder it displaced, the one "
            f"fact an operator needs after a crash failover: {elected[0]!r}"
        )
    finally:
        await stack.aclose()


# ── A won-but-unassumable lease goes back to the fleet ───────────


class _UnassumableLeader(MaintenanceLeader):
    """A pod that keeps WINNING elections but can never open the dedicated
    conns an assume requires, the conn-count-pressure shape from :
    the one leader-conn slot the election itself uses opens fine, the two
    extra dedicated conns are refused every cycle."""

    async def _open_dedicated_conn(self, label: str) -> asyncpg.Connection:
        raise asyncpg.TooManyConnectionsError("remaining connection slots are reserved")


@pytest.mark.asyncio
async def test_won_but_unassumable_leader_hands_the_lease_to_a_peer(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """, end to end on real Postgres: a pod whose elections keep
    succeeding but whose dedicated-conn opens keep failing must not hold
    the lease forever.

    Every own-row re-win re-falsifies the peers' lapse predicate, so
    before the fix nobody led for as long as the failure lasted: the
    whole maintenance plane, reclaim sweep included, stopped fleet-wide.
    The fix hands the row back once the episode's trust budget (one
    ``leader_lease`` window) is spent, so the healthy peer takes over on
    its next cycle (bounded by the same SLA a dead leader already had),
    and the broken pod's LATER teardown resign stays fenced out of the
    successor's row.
    """
    (
        schema,
        stack_a,
        deps_a,
        backend_a,
        wid_a,
        stack_b,
        deps_b,
        backend_b,
        wid_b,
    ) = await _open_two(pg_dsn, f"test_leader_{new_base62()}")
    try:
        # The shortest honoured lease at this heartbeat: the episode's
        # trust budget (lease - margin) is one second, so the hand-back
        # fires on the second or third failed cycle instead of paying the
        # default 40 s window in a test.
        deps_a.settings.leader_lease = 2.0

        # Per-pod shutdown events, the production shape: the adversarial-review
        # phase below shuts down only the broken pod, and a shared event
        # would tear the healthy peer down with it.
        shutdown_a = asyncio.Event()
        shutdown_b = asyncio.Event()
        # Pod A starts alone so it is the certain first winner; pod B
        # joins only once A is demonstrably in the won-but-unassumable
        # state, which is the state whose fleet-wide cost is the issue.
        leader_a = _UnassumableLeader(deps_a, wid_a, backend_a, clock=SystemClock())
        election_a = asyncio.create_task(leader_a.run(shutdown_a))
        heartbeat_a = asyncio.create_task(heartbeat_loop(deps_a, wid_a, shutdown_a))
        election_b: asyncio.Task[None] | None = None
        heartbeat_b: asyncio.Task[None] | None = None
        try:
            _route_logs_to_stdlib()
            with caplog.at_level(logging.DEBUG):
                await wait_for_condition(
                    lambda: any(
                        "leader-dedicated-conn-failed" in record.getMessage()
                        and str(wid_a) in record.getMessage()
                        for record in caplog.records
                    ),
                    description="pod A must win its elect and fail the dedicated "
                    "opens before the peer joins",
                    timeout=10.0,
                )

                election_b, heartbeat_b = await _run_pod(deps_b, backend_b, wid_b, shutdown_b)

                await wait_for_condition(
                    lambda: any(
                        "leader-resigned-unassumable" in record.getMessage()
                        and str(wid_a) in record.getMessage()
                        for record in caplog.records
                    ),
                    description="the trust-spent hand-back never resigned the "
                    "won-but-unassumable lease",
                    timeout=10.0,
                )
                await wait_for_condition(
                    lambda: deps_b.is_leader.is_set(),
                    description="the healthy peer never took over the lease the "
                    "broken pod kept re-winning",
                    timeout=15.0,
                )

                assert not deps_a.is_leader.is_set(), (
                    "a pod that cannot open its dedicated conns never led"
                )
                assert int(deps_a.is_leader.is_set()) + int(deps_b.is_leader.is_set()) == 1, (
                    "exactly one leader after the hand-back"
                )

                async with deps_b.dispatcher_pool.acquire() as conn:
                    holder = await conn.fetchval(
                        f'SELECT worker_id FROM "{schema}".maintenance_leader '  # Why: schema is a test-minted identifier, never user input.
                        f"WHERE singleton = true"
                    )
                assert holder is not None and UUID(str(holder)) == wid_b, (
                    "the lease row must name the healthy peer after the hand-back"
                )

            # Adversarial-review double-resign: shut down only the broken
            # pod. Its teardown resign runs after the takeover, fenced on
            # its own last won term, a different (worker_id, elected_at)
            # from the successor's, so B's row must survive it while B
            # keeps renewing. (A shared shutdown event here would resign
            # B's own
            # row through B's teardown too, and prove nothing.)
            shutdown_a.set()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await election_a
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await heartbeat_a

            async with deps_b.dispatcher_pool.acquire() as conn:
                row = await conn.fetchrow(
                    f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'  # Why: schema is a test-minted identifier, never user input.
                )
            assert row is not None and UUID(str(row["worker_id"])) == wid_b, (
                "the broken pod's teardown resign deleted the successor's lease "
                "row: the fence exists to make that impossible"
            )
            assert deps_b.is_leader.is_set(), "the successor must still be leading"
        finally:
            shutdown_a.set()
            shutdown_b.set()
            leftover = [
                task
                for task in (election_b, heartbeat_b, election_a, heartbeat_a)
                if task is not None
            ]
            for task in leftover:
                task.cancel()
            with suppress(asyncio.CancelledError, ExceptionGroup):
                await asyncio.gather(*leftover, return_exceptions=True)
    finally:
        await stack_b.aclose()
        await stack_a.aclose()


# ── In-place leader connection rotation on credential reload ────────────


async def _leader_pids(deps: WorkerDeps, leader: MaintenanceLeader) -> tuple[int, int, int]:
    assert deps.leader_conn is not None
    assert leader._leader_monitor_conn is not None  # pyright: ignore[reportPrivateUsage]
    assert leader._cron_conn is not None  # pyright: ignore[reportPrivateUsage]
    # Reading the driver-cached PID does not issue a query on these single-user
    # connections, whose loops may have a statement in flight at any instant.
    return (
        deps.leader_conn.get_server_pid(),
        leader._leader_monitor_conn.get_server_pid(),  # pyright: ignore[reportPrivateUsage]
        leader._cron_conn.get_server_pid(),  # pyright: ignore[reportPrivateUsage]
    )


async def _pids_absent(deps: WorkerDeps, pids: tuple[int, ...]) -> bool:
    async with deps.dispatcher_pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE pid = ANY($1::int[])", list(pids)
        )
    return int(count) == 0


async def _session_count(deps: WorkerDeps) -> int:
    async with deps.dispatcher_pool.acquire() as conn:
        return int(
            await conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND backend_type = 'client backend' "
                "AND application_name = $1",
                deps.settings.schema_name,
            )
        )


def _expected_session_count(deps: WorkerDeps, *, leader_sessions: int = 3) -> int:
    """Expected live PostgreSQL backends owned by *deps* while elected leader.

    Accounts for lazy growth in asyncpg pools (which do not shrink idle
    connections before close) while catching any leaked leader connection.
    """
    pool_sessions = (
        deps.dispatcher_pool.get_size()
        + deps.heartbeat_pool.get_size()
        + deps.worker_pool.get_size()
    )
    notify_sessions = 1 if deps.notify_conn is not None else 0
    return pool_sessions + notify_sessions + leader_sessions


async def _metric_values(reader: object, name: str) -> list[float]:
    from opentelemetry.sdk.metrics.export import NumberDataPoint

    from taskq.testing.otel import collect_metrics

    for metric in collect_metrics(reader):  # type: ignore[arg-type]  # Why: InMemoryMetricReader from setup_meter is the object passed in.
        if metric.name == name:
            return [
                float(point.value)
                for point in metric.data.data_points
                if isinstance(point, NumberDataPoint)
            ]
    return []


@pytest.mark.asyncio
async def test_leader_reload_rotates_all_leader_connections_in_place(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import taskq.obs as obs_mod
    import taskq.worker.leader as leader_mod
    from taskq.testing.otel import setup_meter
    from taskq.worker.deps import reload_credentials

    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_reload_{new_base62()}"
    )
    try:
        monkeypatch.setattr(leader_mod, "_WATCHDOG_INTERVAL_SECS", 0.1)
        cron_succeeded = asyncio.Event()
        real_record = leader_mod.record_sweep_success

        def _record(loop_name: str) -> None:
            real_record(loop_name)
            if loop_name == "cron":
                cron_succeeded.set()

        monkeypatch.setattr(leader_mod, "record_sweep_success", _record)
        reader = setup_meter(
            monkeypatch,
            extra_instruments=(
                "taskq.queue.depth",
                "taskq.maintenance_leader.lease_expires_in_seconds",
            ),
        )
        obs_mod.update_queue_depth_cache({"default": 5})
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await wait_for_condition(
                lambda: deps.is_leader.is_set() and deps.leader_conn is not None,
                description="leader elected",
                timeout=5 * _HEARTBEAT_INTERVAL + 3,
            )
            assert deps.leader_term is not None
            elected = deps.leader_term.elected_at
            demotion_count = deps.is_leader.demotion_count

            async def _sessions_at_baseline() -> bool:
                return await _session_count(deps) == _expected_session_count(deps)

            _drain_stale_parent_fork_stamp()
            _route_logs_to_stdlib()
            with caplog.at_level(logging.DEBUG):
                for _rotation in range(2):
                    previous = await _leader_pids(deps, leader)
                    reloaded, failed = await reload_credentials(deps, drain_timeout=2.0)
                    assert failed == []
                    assert {"leader_conn", "leader_monitor_conn", "cron_conn"} <= set(reloaded)
                    current = await _leader_pids(deps, leader)
                    assert all(
                        before != after for before, after in zip(previous, current, strict=True)
                    )
                    assert deps.is_leader.is_set()
                    assert deps.is_leader.demotion_count == demotion_count
                    assert deps.leader_term is not None
                    assert deps.leader_term.elected_at == elected
                    await wait_for_condition(
                        lambda previous=previous: _pids_absent(deps, previous),
                        description="old leader sessions closed",
                        poll_interval=0.05,
                        timeout=8.0,
                    )
                    await wait_for_condition(
                        _sessions_at_baseline,
                        description="session count returns to baseline",
                        poll_interval=0.05,
                        timeout=8.0,
                    )
                    probe = await asyncpg.connect(pg_dsn)
                    try:
                        lock_name = schema_lock_name("maintenance_leader", schema)
                        assert (
                            await probe.fetchval(
                                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", lock_name
                            )
                            is False
                        )
                    finally:
                        await probe.close()
                    cron_succeeded.clear()
                    await wait_for_condition(
                        lambda: cron_succeeded.is_set(),
                        description="cron tick succeeded after rotation",
                        timeout=3.0,
                    )
                    assert deps.leader_term is not None
                    trusted_before = deps.leader_term.trusted_until
                    await wait_for_condition(
                        lambda trusted_before=trusted_before: (
                            deps.leader_term is not None
                            and deps.leader_term.trusted_until > trusted_before
                        ),
                        description="leader renewed on the rotated connection",
                        timeout=2.0,
                    )
                assert await _metric_values(reader, "taskq.queue.depth") == [5.0]
                assert _events(caplog, "leader-conn-died") == []
                assert _events(caplog, "leadership-lost") == []
                assert _events(caplog, "cron-conn-lost") == []
                assert _events(caplog, "leader-lease-renew-failed") == []
        finally:
            shutdown.set()
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except asyncio.CancelledError:
                pass
            except BaseException:
                task.cancel()
                with suppress(BaseException):
                    await task
                raise
    finally:
        obs_mod.update_queue_depth_cache({})
        await stack.aclose()


@pytest.mark.asyncio
async def test_leader_reload_partial_cron_failure_recovers_on_next_reload(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import taskq.worker.leader as leader_mod
    from taskq.worker.deps import reload_credentials

    _schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn, f"test_leader_reload_partial_{new_base62()}"
    )
    try:
        monkeypatch.setattr(leader_mod, "_WATCHDOG_INTERVAL_SECS", 0.1)
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader.run(shutdown))
        try:
            await wait_for_condition(
                lambda: deps.is_leader.is_set() and deps.leader_conn is not None,
                description="leader elected",
                timeout=5 * _HEARTBEAT_INTERVAL + 3,
            )
            assert deps.leader_term is not None
            elected = deps.leader_term.elected_at
            demotion_count = deps.is_leader.demotion_count
            old_pids = await _leader_pids(deps, leader)
            old_cron_conn = leader._cron_conn  # pyright: ignore[reportPrivateUsage]
            real_factory = deps.leader_conn_factory
            assert real_factory is not None
            calls = 0

            async def flaky_factory() -> asyncpg.Connection:
                nonlocal calls
                calls += 1
                if calls == 3:
                    raise RuntimeError("cron credential unavailable")
                return await real_factory()

            deps.leader_conn_factory = flaky_factory
            _drain_stale_parent_fork_stamp()
            _route_logs_to_stdlib()
            with caplog.at_level(logging.DEBUG):
                reloaded, failed = await reload_credentials(deps, drain_timeout=2.0)
                assert "cron_conn" in failed
                assert {"leader_conn", "leader_monitor_conn"} <= set(reloaded)
                assert deps.is_leader.is_set()
                assert deps.is_leader.demotion_count == demotion_count
                assert deps.leader_term is not None and deps.leader_term.elected_at == elected
                assert leader._cron_conn is old_cron_conn  # pyright: ignore[reportPrivateUsage]
                assert not old_cron_conn.is_closed()  # type: ignore[union-attr]  # Why: the unchanged real cron conn is an asyncpg.Connection.
                partial_pids = await _leader_pids(deps, leader)
                assert partial_pids[0] != old_pids[0]
                assert partial_pids[1] != old_pids[1]
                assert partial_pids[2] == old_pids[2]
                await wait_for_condition(
                    lambda: _pids_absent(deps, (old_pids[0], old_pids[1])),
                    description="rotated leader sessions closed",
                    poll_interval=0.05,
                    timeout=8.0,
                )
                assert await _pids_absent(deps, (old_pids[2],)) is False
                failures = _structured_events(caplog, "credential-reload-resource-failed")
                assert any(e.get("resource") == "cron_conn" for e in failures)

                reloaded_again, failed_again = await reload_credentials(deps, drain_timeout=2.0)
                assert failed_again == []
                assert {"leader_conn", "leader_monitor_conn", "cron_conn"} <= set(reloaded_again)
                recovered_pids = await _leader_pids(deps, leader)
                assert recovered_pids[2] != old_pids[2]
                assert deps.is_leader.is_set()
                assert deps.is_leader.demotion_count == demotion_count
                assert deps.leader_term is not None and deps.leader_term.elected_at == elected
                await wait_for_condition(
                    lambda: _pids_absent(deps, old_pids),
                    description="old leader sessions closed after recovery",
                    poll_interval=0.05,
                    timeout=8.0,
                )
                assert _events(caplog, "leader-conn-died") == []
                assert _events(caplog, "leadership-lost") == []
                assert _events(caplog, "cron-conn-lost") == []
                assert _events(caplog, "leader-lease-renew-failed") == []
        finally:
            shutdown.set()
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except asyncio.CancelledError:
                pass
            except BaseException:
                task.cancel()
                with suppress(BaseException):
                    await task
                raise
    finally:
        await stack.aclose()


# ── Real wire concurrent watchdog and cron demotion ───────────────────


class _DelegatingTransaction:
    """Transaction wrapper that records exceptions from the real transaction."""

    def __init__(self, transaction: Any, harness: "_LeaderConnectionHarness") -> None:
        self._transaction = transaction
        self._harness = harness

    def __getattr__(self, name: str) -> Any:
        return getattr(self._transaction, name)

    async def __aenter__(self) -> Any:
        try:
            return await self._transaction.__aenter__()
        except BaseException as exc:
            self._harness.record_exception(exc)
            raise

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
        try:
            return await self._transaction.__aexit__(exc_type, exc, tb)
        except BaseException as error:
            self._harness.record_exception(error)
            raise


class _DelegatingLeaderConnection:
    """Proxy over a real asyncpg connection that records wire-boundary failures.

    Every operation delegates to the real connection, so protocol state and
    server sessions stay real. The proxy records every exception raised by a
    delegated operation and can replace the first watchdog probe or cron tick
    read with a real ``SELECT pg_sleep(...)`` so the test can synchronize on
    ``pg_stat_activity`` before stepping down.
    """

    def __init__(self, real: asyncpg.Connection, harness: "_LeaderConnectionHarness") -> None:
        self._real = real
        self._harness = harness

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)

    async def _delegate(self, method: str, *args: Any, **kwargs: Any) -> Any:
        try:
            return await getattr(self._real, method)(*args, **kwargs)
        except BaseException as exc:
            # Why BaseException: cancellation at the wire boundary is also a
            # delegated-operation failure this observer records before re-raising.
            self._harness.record_exception(exc)
            raise

    def is_in_transaction(self) -> bool:
        try:
            return self._real.is_in_transaction()
        except BaseException as exc:
            self._harness.record_exception(exc)
            raise

    def terminate(self) -> None:
        try:
            self._real.terminate()
        except BaseException as exc:
            self._harness.record_exception(exc)
            raise

    async def close(self, *args: Any, **kwargs: Any) -> None:
        await self._delegate("close", *args, **kwargs)

    def transaction(self, *args: Any, **kwargs: Any) -> _DelegatingTransaction:
        return _DelegatingTransaction(self._real.transaction(*args, **kwargs), self._harness)

    async def fetchval(self, query: str, *args: Any, **kwargs: Any) -> Any:
        if query.strip().upper() == "SELECT 1":
            probe_sleep = self._harness.take_watchdog_probe_sleep()
            if probe_sleep is not None:
                await self._delegate("fetchval", "SELECT pg_sleep($1)", probe_sleep)
                self._harness.note_watchdog_probe(self._real.get_server_pid())
                return 1
            value = await self._delegate("fetchval", query, *args, **kwargs)
            self._harness.note_watchdog_probe(self._real.get_server_pid())
            return value
        return await self._delegate("fetchval", query, *args, **kwargs)

    async def fetchrow(self, query: str, *args: Any, **kwargs: Any) -> Any:
        return await self._delegate("fetchrow", query, *args, **kwargs)

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        if "pg_try_advisory_xact_lock" in query:
            tick_sleep = self._harness.take_cron_tick_sleep()
            if tick_sleep is not None:
                await self._delegate("fetchval", "SELECT pg_sleep($1)", tick_sleep)
            rows = await self._delegate("fetch", query, *args, **kwargs)
            self._harness.note_cron_lock(self._real.get_server_pid())
            return rows
        return await self._delegate("fetch", query, *args, **kwargs)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        return await self._delegate("execute", query, *args, **kwargs)

    async def executemany(self, query: str, *args: Any, **kwargs: Any) -> Any:
        return await self._delegate("executemany", query, *args, **kwargs)

    async def reset(self, *args: Any, **kwargs: Any) -> None:
        await self._delegate("reset", *args, **kwargs)

    async def add_listener(self, channel: str, callback: Any) -> None:
        await self._delegate("add_listener", channel, callback)

    async def remove_listener(self, channel: str, callback: Any) -> None:
        await self._delegate("remove_listener", channel, callback)

    def add_termination_listener(self, callback: Any) -> None:
        try:
            self._real.add_termination_listener(callback)
        except BaseException as exc:
            self._harness.record_exception(exc)
            raise


class _LeaderConnectionHarness:
    """Factory and observer for delegating proxies over real leader connections."""

    def __init__(
        self,
        settings: WorkerSettings,
        *,
        watchdog_probe_sleep: float | None = None,
        cron_tick_sleep: float | None = None,
        apply_command_timeout: bool = True,
    ) -> None:
        self._settings = settings
        self._watchdog_probe_sleep = watchdog_probe_sleep
        self._cron_tick_sleep = cron_tick_sleep
        self._apply_command_timeout = apply_command_timeout
        self.exceptions: list[BaseException] = []
        self.watchdog_probe_pids: list[int] = []
        self.cron_lock_pids: list[int] = []

    async def open_connection(self) -> asyncpg.Connection:
        assert self._settings.pg_dsn_direct is not None
        real = await open_dedicated_conn(
            str(self._settings.pg_dsn_direct),
            label="leader",
            apply_keepalive=self._settings.pg_tcp_keepalive,
            command_timeout=(
                self._settings.dispatcher_command_timeout if self._apply_command_timeout else None
            ),
            connect_timeout=self._settings.pg_connect_timeout,
            direct_tls=self._settings.pg_direct_tls,
        )
        proxy = _DelegatingLeaderConnection(real, self)
        # Why: the proxy delegates the full asyncpg.Connection surface to the
        # real connection at the test boundary.
        return cast(asyncpg.Connection, proxy)

    def record_exception(self, exc: BaseException) -> None:
        self.exceptions.append(exc)

    def take_watchdog_probe_sleep(self) -> float | None:
        sleep = self._watchdog_probe_sleep
        self._watchdog_probe_sleep = None
        return sleep

    def take_cron_tick_sleep(self) -> float | None:
        sleep = self._cron_tick_sleep
        self._cron_tick_sleep = None
        return sleep

    def note_watchdog_probe(self, pid: int) -> None:
        self.watchdog_probe_pids.append(pid)

    def note_cron_lock(self, pid: int) -> None:
        self.cron_lock_pids.append(pid)


@pytest.fixture
def unexpected_error_reader(monkeypatch: pytest.MonkeyPatch) -> InMemoryMetricReader:
    """Fresh OTel counter wired into the loop unexpected-error backstop."""
    from opentelemetry.sdk.metrics import MeterProvider

    import taskq.worker._transient as transient_mod

    reader = InMemoryMetricReader()
    meter = MeterProvider(metric_readers=[reader]).get_meter("test_leader_integration")
    counter = meter.create_counter("taskq.worker.loop_unexpected_errors_total", unit="1")
    monkeypatch.setattr(transient_mod, "_unexpected_loop_errors", counter)
    return reader


async def _wait_for_backend_active(
    deps: WorkerDeps,
    pid: int,
    query_marker: str,
) -> None:
    async def _is_active() -> bool:
        async with deps.dispatcher_pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT state, query FROM pg_stat_activity "
                "WHERE pid = $1 AND datname = current_database() "
                "AND backend_type = 'client backend'",
                pid,
            )
        return row is not None and row["state"] == "active" and query_marker in str(row["query"])

    await wait_for_condition(
        _is_active,
        description=f"backend {pid} running {query_marker} active in pg_stat_activity",
        poll_interval=0.01,
        timeout=5.0,
    )


async def _leader_reelected_on_fresh_connections(
    deps: WorkerDeps,
    leader: MaintenanceLeader,
    old_pids: tuple[int, int, int],
) -> bool:
    if not deps.is_leader.is_set():
        return False
    if (
        deps.leader_conn is None
        or leader._leader_monitor_conn is None  # pyright: ignore[reportPrivateUsage]
        or leader._cron_conn is None  # pyright: ignore[reportPrivateUsage]
    ):
        return False
    current = await _leader_pids(deps, leader)
    return all(before != after for before, after in zip(old_pids, current, strict=True))


async def _session_count_matches_expected(deps: WorkerDeps) -> bool:
    return await _session_count(deps) == _expected_session_count(deps)


async def _assert_reelected_and_sessions_restored(
    deps: WorkerDeps,
    leader: MaintenanceLeader,
    old_pids: tuple[int, int, int],
) -> None:
    await wait_for_condition(
        lambda: _leader_reelected_on_fresh_connections(deps, leader, old_pids),
        description="leader re-elected on fresh connections",
        timeout=5 * _HEARTBEAT_INTERVAL + 3,
    )
    await wait_for_condition(
        lambda: _pids_absent(deps, old_pids),
        description="old leader sessions absent from pg_stat_activity",
        poll_interval=0.05,
        timeout=8.0,
    )
    await wait_for_condition(
        lambda: _session_count_matches_expected(deps),
        description="session count restored to expected",
        poll_interval=0.05,
        timeout=8.0,
    )


async def _stop_leader_task(task: asyncio.Task[None], shutdown: asyncio.Event) -> None:
    shutdown.set()
    try:
        await asyncio.wait_for(task, timeout=5.0)
    except asyncio.CancelledError:
        pass
    except BaseException:
        task.cancel()
        with suppress(BaseException):
            await task
        raise


def _assert_clean_loop_observability(
    caplog: pytest.LogCaptureFixture,
    harness: _LeaderConnectionHarness,
    unexpected_reader: InMemoryMetricReader,
) -> None:
    from taskq.testing.otel import counter_value

    internal_exceptions = [
        exc for exc in harness.exceptions if isinstance(exc, asyncpg.InternalClientError)
    ]
    assert internal_exceptions == [], (
        "real asyncpg connection boundary raised InternalClientError during retirement: "
        f"{internal_exceptions!r}"
    )
    internal_logs = [
        record for record in caplog.records if "InternalClientError" in record.getMessage()
    ]
    assert internal_logs == [], (
        "leader logs reported InternalClientError during retirement: "
        f"{[record.getMessage() for record in internal_logs]!r}"
    )
    unexpected_events = _events(caplog, "loop-unexpected-error")
    assert unexpected_events == [], (
        "leader loops reported unexpected errors during retirement: "
        f"{[record.getMessage() for record in unexpected_events]!r}"
    )
    assert counter_value(unexpected_reader, "taskq.worker.loop_unexpected_errors_total") == 0, (
        "loop_unexpected_errors_total incremented during retirement"
    )


@pytest.mark.asyncio
async def test_watchdog_command_deadline_retires_monitor_without_protocol_errors(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """A monitor without a driver timeout still retires cleanly on the loop deadline."""
    settings = _build_short_settings(pg_dsn, f"test_leader_{new_base62()}")
    settings.dispatcher_command_timeout = 0.5
    harness = _LeaderConnectionHarness(
        settings,
        watchdog_probe_sleep=2.0,
        apply_command_timeout=False,
    )
    _schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn,
        settings.schema_name,
        connections=WorkerConnections(leader_conn_factory=harness.open_connection),
    )
    try:
        deps.settings.dispatcher_command_timeout = 0.5
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        _drain_stale_parent_fork_stamp()
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            task = asyncio.create_task(leader.run(shutdown))
            try:
                await wait_for_condition(
                    lambda: deps.is_leader.is_set() and deps.leader_conn is not None,
                    description="leader elected on real connections",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )
                old_pids = await _leader_pids(deps, leader)
                initial_demotions = deps.is_leader.demotion_count
                await _wait_for_backend_active(deps, old_pids[1], "pg_sleep")

                await wait_for_condition(
                    lambda: deps.is_leader.demotion_count > initial_demotions,
                    description="watchdog command deadline demoted the leader",
                    timeout=3.0,
                )

                await wait_for_condition(
                    lambda: any(
                        "leadership-lost" in str(record.msg) and "probe_failed" in str(record.msg)
                        for record in caplog.records
                    ),
                    description="watchdog reported its failed health check",
                    timeout=2.0,
                )
                await _assert_reelected_and_sessions_restored(deps, leader, old_pids)
                _assert_clean_loop_observability(caplog, harness, unexpected_error_reader)
            finally:
                await _stop_leader_task(task, shutdown)
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_watchdog_wedged_probe_raced_by_step_down_retires_and_reelects(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """A wedged real-PG watchdog probe is terminated on demotion and re-elects cleanly."""
    import taskq.worker.leader as leader_mod

    schema_name = f"test_leader_{new_base62()}"
    harness = _LeaderConnectionHarness(
        _build_short_settings(pg_dsn, schema_name),
        # Longer than the drain grace so retirement terminates, short enough
        # that the server backend finishes its sleep and exits after the
        # client-side terminate.
        watchdog_probe_sleep=2.0,
    )
    _schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn,
        schema_name,
        connections=WorkerConnections(leader_conn_factory=harness.open_connection),
    )
    try:
        monkeypatch.setattr(leader_mod, "CLOSE_TIMEOUT_SECS", 2.0)
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        _drain_stale_parent_fork_stamp()
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            task = asyncio.create_task(leader.run(shutdown))
            try:
                await wait_for_condition(
                    lambda: deps.is_leader.is_set() and deps.leader_conn is not None,
                    description="leader elected on real connections",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )
                old_pids = await _leader_pids(deps, leader)
                await _wait_for_backend_active(deps, old_pids[1], "pg_sleep")

                started = asyncio.get_running_loop().time()
                await leader._step_down("probe_failed")  # pyright: ignore[reportPrivateUsage]
                elapsed = asyncio.get_running_loop().time() - started

                assert elapsed < leader_mod.CLOSE_TIMEOUT_SECS, (
                    "wedged watchdog probe retirement exceeded the shared close-timeout "
                    f"envelope: {elapsed:.3f}s"
                )
                terminations = _structured_events(caplog, "conn-close-timeout-terminating")
                assert [event.get("label") for event in terminations] == ["leader_monitor_conn"], (
                    "only the wedged monitor connection must hit the drain grace and terminate "
                    f"exactly once, got {terminations!r}"
                )
                assert terminations[0].get("phase") == "drain"
                assert "drain_timeout" in terminations[0]
                assert "close_timeout" not in terminations[0]
                assert len(harness.exceptions) == 1 and isinstance(
                    harness.exceptions[0], asyncpg.ConnectionDoesNotExistError
                ), (
                    "the terminated monitor wire operation must be the only wire failure and "
                    f"must raise ConnectionDoesNotExistError, got {harness.exceptions!r}"
                )

                await _assert_reelected_and_sessions_restored(deps, leader, old_pids)
                await wait_for_condition(
                    lambda: any(pid not in old_pids for pid in harness.watchdog_probe_pids),
                    description="fresh monitor connection answered a watchdog probe",
                    timeout=5.0,
                )
                _assert_clean_loop_observability(caplog, harness, unexpected_error_reader)
            finally:
                await _stop_leader_task(task, shutdown)
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_watchdog_short_probe_raced_by_step_down_drains_and_reelects(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """A short real-PG watchdog probe raced by demotion closes gracefully and re-elects."""
    import taskq.worker.leader as leader_mod

    schema_name = f"test_leader_{new_base62()}"
    harness = _LeaderConnectionHarness(
        _build_short_settings(pg_dsn, schema_name),
        watchdog_probe_sleep=1.0,
    )
    _schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn,
        schema_name,
        connections=WorkerConnections(leader_conn_factory=harness.open_connection),
    )
    try:
        monkeypatch.setattr(leader_mod, "_DEMOTION_DRAIN_GRACE_SECS", 2.0)
        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        _drain_stale_parent_fork_stamp()
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            task = asyncio.create_task(leader.run(shutdown))
            try:
                await wait_for_condition(
                    lambda: deps.is_leader.is_set() and deps.leader_conn is not None,
                    description="leader elected on real connections",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )
                old_pids = await _leader_pids(deps, leader)
                await _wait_for_backend_active(deps, old_pids[1], "pg_sleep")
                assert old_pids[1] not in harness.watchdog_probe_pids, (
                    "watchdog probe already finished before step-down started"
                )

                await leader._step_down("probe_failed")  # pyright: ignore[reportPrivateUsage]

                assert _structured_events(caplog, "conn-close-timeout-terminating") == [], (
                    "a probe that finished inside the drain grace must close gracefully, "
                    "not terminate"
                )
                assert old_pids[1] in harness.watchdog_probe_pids, (
                    "the short watchdog probe must complete on the old monitor connection "
                    "during the graceful drain"
                )
                assert harness.exceptions == [], (
                    "a graceful drain must not raise at the delegated real connection "
                    f"boundary, got {harness.exceptions!r}"
                )
                await _assert_reelected_and_sessions_restored(deps, leader, old_pids)
                await wait_for_condition(
                    lambda: any(pid not in old_pids for pid in harness.watchdog_probe_pids),
                    description="fresh monitor connection answered a watchdog probe",
                    timeout=5.0,
                )
                _assert_clean_loop_observability(caplog, harness, unexpected_error_reader)
            finally:
                await _stop_leader_task(task, shutdown)
    finally:
        await stack.aclose()


@pytest.mark.asyncio
async def test_cron_tick_raced_by_step_down_retires_and_reelects(
    pg_dsn: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    unexpected_error_reader: InMemoryMetricReader,
) -> None:
    """An active real-PG cron tick raced by demotion commits cleanly and re-elects."""
    import taskq.worker.leader as leader_mod

    schema_name = f"test_leader_{new_base62()}"
    harness = _LeaderConnectionHarness(
        _build_short_settings(pg_dsn, schema_name),
        cron_tick_sleep=1.0,
    )
    schema, stack, deps, backend, worker_id = await _open_single(
        pg_dsn,
        schema_name,
        connections=WorkerConnections(leader_conn_factory=harness.open_connection),
    )
    try:
        monkeypatch.setattr(leader_mod, "_DEMOTION_DRAIN_GRACE_SECS", 2.0)
        actor_name = "cron_demotion_actor"
        async with deps.dispatcher_pool.acquire() as conn:
            await conn.execute(
                f'INSERT INTO "{schema}".actor_config (actor, queue, max_attempts, retry_kind) '
                "VALUES ($1, $2, $3, $4)",
                actor_name,
                "default",
                3,
                "transient",
            )
            await conn.execute(
                f'INSERT INTO "{schema}".cron_schedules '
                "(id, actor, cron_expr, timezone, dst_strategy, enabled, next_fire_at, metadata) "
                "VALUES ($1, $2, $3, $4, $5, true, $6, '{}'::jsonb)",
                new_uuid(),
                actor_name,
                "* * * * *",
                "UTC",
                "skip",
                datetime.now(UTC) - timedelta(minutes=1),
            )

        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        shutdown = asyncio.Event()
        _drain_stale_parent_fork_stamp()
        _route_logs_to_stdlib()
        with caplog.at_level(logging.DEBUG):
            task = asyncio.create_task(leader.run(shutdown))
            try:
                await wait_for_condition(
                    lambda: deps.is_leader.is_set() and deps.leader_conn is not None,
                    description="leader elected on real connections",
                    timeout=5 * _HEARTBEAT_INTERVAL + 3,
                )
                old_pids = await _leader_pids(deps, leader)
                await _wait_for_backend_active(deps, old_pids[2], "pg_sleep")
                assert old_pids[2] not in harness.cron_lock_pids, (
                    "cron tick already finished before step-down started"
                )

                await leader._step_down("cron_conn_lost")  # pyright: ignore[reportPrivateUsage]

                assert _structured_events(caplog, "conn-close-timeout-terminating") == [], (
                    "an active cron tick that finished inside the drain grace must close "
                    "gracefully, not terminate"
                )
                assert old_pids[2] in harness.cron_lock_pids, (
                    "the active cron tick must complete on the old cron connection "
                    "during the graceful drain"
                )
                assert harness.exceptions == [], (
                    "a graceful cron drain must not raise at the delegated real connection "
                    f"boundary, got {harness.exceptions!r}"
                )
                async with deps.dispatcher_pool.acquire() as conn:
                    fired = await conn.fetchval(
                        f'SELECT count(*) FROM "{schema}".jobs WHERE actor = $1',
                        actor_name,
                    )
                assert int(fired) == 1, (
                    "the active cron tick must commit its planned fire before retirement "
                    f"completes, got {fired}"
                )
                await _assert_reelected_and_sessions_restored(deps, leader, old_pids)
                await wait_for_condition(
                    lambda: any(pid not in old_pids for pid in harness.cron_lock_pids),
                    description="fresh cron connection executed a real tick",
                    timeout=5.0,
                )
                _assert_clean_loop_observability(caplog, harness, unexpected_error_reader)
            finally:
                await _stop_leader_task(task, shutdown)
    finally:
        await stack.aclose()

"""Chaos tests for MaintenanceLeader.

Each test verifies the leader survives a specific failure mode under real
PostgreSQL conditions (testcontainers PG18, pg_terminate_backend).

Failover SLA (mirrors the module docstring of ``worker/leader.py``):

list-table::
   header-rows: 1

   * - Scenario
     - Max recovery window
   * - Graceful stop
     - ≤ heartbeat_interval + one round trip (the resign frees the row)
   * - Worker killed / silent leader
     - ≤ leader_lease + heartbeat_interval + one round trip
   * - Partition detect
     - ≤ watchdog_interval + heartbeat_interval + 2 s
   * - PG failover
     - ≤ heartbeat_interval
   * - Watchdog detect
     - ≤ watchdog_interval + heartbeat_interval

Uses shortened settings (heartbeat_interval=1s, leases=4s via
shorten_chaos_settings) so the lease horizons the SLA names are exercised
inside the test rather than at production timings.

Private-attribute access policy: Option A - direct access with
``# pyright: ignore[reportPrivateUsage]`` and a ``Why:`` justification.
The test tier already sets ``reportPrivateUsage = false`` in
pyproject.toml; the ignores serve as documentation of the access site.
"""

import asyncio
import time
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from datetime import timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog
from testcontainers.community.postgres import PostgresContainer

from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import schema_lock_name
from taskq.testing._shared_containers import (
    creator_labels,
    skip_test_without_docker,
    with_ephemeral_data,
)
from taskq.testing.fixtures import _create_worker, _open_pg_backend, _open_two_pg_workers
from taskq.testing.settings import shorten_chaos_settings
from taskq.worker.deps import WorkerDeps, open_worker_deps
from taskq.worker.leader import (
    _WATCHDOG_INTERVAL_SECS,
    MaintenanceLeader,
)

pytestmark = pytest.mark.integration


# ── Single-pod helper ────────────────────────────────────────────────────


async def _setup_single_pod(
    pg_dsn: str,
    schema_suffix: str,
) -> tuple[str, AsyncExitStack, WorkerDeps, PostgresBackend, UUID]:
    """Open a single WorkerDeps + PostgresBackend with a unique schema.

    Shortens heartbeat_interval to 1s and lock_lease to 4s so chaos tests
    complete quickly (defaults of 10s/60s would make test timeouts ~20-40s).
    Creates the worker row so the leader UPSERT satisfies the FK constraint.
    """
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema_name=f"test_chaos_{schema_suffix}")

    worker_id = new_uuid()
    async with deps.dispatcher_pool.acquire() as conn:
        await _create_worker(conn, deps.settings.schema_name, worker_id)

    return deps.settings.schema_name, stack, deps, backend, worker_id


async def _start_leader_and_wait_for_win(
    deps: WorkerDeps, backend: PostgresBackend, worker_id: UUID
) -> tuple[MaintenanceLeader, asyncio.Event, asyncio.Task[None]]:
    """Start a MaintenanceLeader and wait for it to win the election."""
    leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader.run(shutdown), name="leader")
    await asyncio.wait_for(
        deps.is_leader.wait(),
        timeout=2 * deps.settings.heartbeat_interval + 5,
    )
    return leader, shutdown, task


# ── Kill leader pod mid-sweep ─────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.xdist_group(name="chaos_leader")
async def test_tc1_kill_leader_pod_mid_sweep(pg_dsn: str) -> None:
    """Kill leader pod mid-sweep: the survivor promotes on the lease horizon.

    Uses _open_two_pg_workers. Both pods start concurrently; whichever
    wins first is killed the way an ungraceful pod death lands it: its
    leader_conn is terminated server-side (so the departing pod's resign
    cannot reach the database and its lease row is left behind), then its
    task is cancelled (the process is gone, so it never re-contends). The
    survivor must take over within the bound the lease sets -
    ``leader_lease + heartbeat_interval + one round trip`` - because the
    row the dead pod left is all that ever gates it, and the
    maintenance_leader row must come to name the survivor.
    """
    schema = f"tc1_{new_base62()}"
    async with _open_two_pg_workers(pg_dsn, schema=schema) as (
        (_stack_a, deps_a, backend_a, wid_a),
        (_stack_b, deps_b, backend_b, wid_b),
    ):
        with shorten_chaos_settings(deps_a, deps_b):
            leader_a = MaintenanceLeader(deps_a, wid_a, backend_a, clock=SystemClock())
            leader_b = MaintenanceLeader(deps_b, wid_b, backend_b, clock=SystemClock())
            shutdown = asyncio.Event()
            task_a = asyncio.create_task(leader_a.run(shutdown), name="leader-tc1-a")
            task_b = asyncio.create_task(leader_b.run(shutdown), name="leader-tc1-b")

            # Wait for whichever pod wins first.
            wait_a = asyncio.create_task(deps_a.is_leader.wait())
            wait_b = asyncio.create_task(deps_b.is_leader.wait())
            done, _pending = await asyncio.wait(
                [wait_a, wait_b],
                return_when=asyncio.FIRST_COMPLETED,
                timeout=2 * deps_a.settings.heartbeat_interval + 5,
            )
            if not done:
                raise TimeoutError("Neither pod won election within timeout")
            winner_is_a = wait_a in done
            for t in _pending:
                t.cancel()

            if winner_is_a:
                winner_deps, _winner_wid, winner_task = deps_a, wid_a, task_a
                loser_deps, loser_wid, loser_task = deps_b, wid_b, task_b
            else:
                winner_deps, _winner_wid, winner_task = deps_b, wid_b, task_b
                loser_deps, loser_wid, loser_task = deps_a, wid_a, task_a

            try:
                # Sweep loop fires on the first iteration after is_leader is
                # set (no initial sleep in _sweep_loop). Give it time to
                # complete at least one tick.
                await asyncio.sleep(2.0)

                assert winner_deps.leader_conn is not None
                # leader_conn is shared with election/watchdog loops; retry
                # to avoid races on the connection (relevant with 1s heartbeat).
                pid: int | None = None
                for _ in range(5):
                    try:
                        pid = await winner_deps.leader_conn.fetchval("SELECT pg_backend_pid()")
                        break
                    except (asyncpg.InternalClientError, asyncpg.InterfaceError):
                        await asyncio.sleep(0.2)
                assert pid is not None, "Failed to get leader_conn PID after retries"

                raw_conn = await asyncpg.connect(str(winner_deps.settings.pg_dsn_direct))
                try:
                    await raw_conn.fetchval("SELECT pg_terminate_backend($1)", pid)
                finally:
                    await raw_conn.close()

                # The process dies with its link already severed: no resign
                # can land, so the lease row outlives it and lapses on the
                # horizon the dead pod itself wrote. Cancelling the task (the
                # process going away) also keeps it from re-contending - the
                # takeover below is the survivor's alone.
                winner_task.cancel()
                with suppress(asyncio.CancelledError, ExceptionGroup):
                    await winner_task
                # The abrupt cancel can land inside the sweep's shielded
                # pool release; the pool's graceful close waits for the
                # holders, so the detached release cannot outlive the
                # test.
                with suppress(Exception):
                    await asyncio.wait_for(winner_deps.dispatcher_pool.close(), timeout=10.0)

                failover_bound = (
                    loser_deps.settings.resolved_leader_lease
                    + loser_deps.settings.heartbeat_interval
                    + 2.0  # round trips and scheduling slack
                )
                await asyncio.wait_for(
                    loser_deps.is_leader.wait(),
                    timeout=failover_bound,
                )
                assert loser_deps.is_leader.is_set(), (
                    f"the survivor did not take over within leader_lease + "
                    f"heartbeat_interval + margin ({failover_bound}s) of a "
                    "leader's ungraceful death - the bound the lease sets"
                )

                async with loser_deps.dispatcher_pool.acquire() as conn:
                    row = await conn.fetchrow(
                        f'SELECT worker_id FROM "{loser_deps.settings.schema_name}".maintenance_leader WHERE singleton = true'  # noqa: S608 # Why: schema_name is a trusted config value validated against IDENT_RE - safe from injection; asyncpg cannot bind identifiers.
                    )
                assert row is not None
                assert UUID(str(row["worker_id"])) == loser_wid
            finally:
                # Graceful stop first: shutdown so the loops exit on their
                # own (their periods are ~1s), cancel only if the grace
                # expires; a mid-tick cancel can detach asyncpg's shielded
                # pool release.
                shutdown.set()
                try:
                    await asyncio.wait_for(
                        asyncio.gather(winner_task, loser_task, return_exceptions=True),
                        timeout=30.0,
                    )
                except TimeoutError:
                    winner_task.cancel()
                    loser_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await asyncio.gather(winner_task, loser_task, return_exceptions=True)


# ── Partition leader via pg_terminate_backend(leader_monitor_conn) ─


@pytest.mark.asyncio
@pytest.mark.xdist_group(name="chaos_leader")
async def test_tc2_partition_leader_via_monitor_conn(pg_dsn: str) -> None:
    """Partition leader via pg_terminate_backend(leader_monitor_conn_pid).

    Single pod. Waits for election win, locates the leader_monitor_conn
    backend PID via direct attribute access (Option A per the
    private-attribute policy) and terminates it from a separate
    connection. Within WATCHDOG_INTERVAL + heartbeat_interval + 5s
    (default 20s), asserts the watchdog demoted - latched on the
    leadership_lost event rather than sampled on is_leader, because the
    election loop can re-claim the released lock within one heartbeat
    and close the is_leader=False window between samples - and that
    leader_conn was replaced. Then waits for re-election within another
    heartbeat_interval + 5s.

    Source: (would fail if
    asyncpg.InterfaceError were not in the watchdog catch tuple).

    A retry loop guards the rare case where the concurrent watchdog
    tick races for the leader_monitor_conn, raising
    asyncpg.InternalClientError.
    """
    _schema, stack, deps, backend, worker_id = await _setup_single_pod(
        pg_dsn, f"tc2_{new_base62()}"
    )
    try:
        with shorten_chaos_settings(deps):
            leader, shutdown, task = await _start_leader_and_wait_for_win(deps, backend, worker_id)
            try:
                # Let the watchdog complete its first tick before we probe.
                await asyncio.sleep(1.0)

                assert deps.leader_conn is not None
                # leader_conn is shared with watchdog/sweep loops; retry
                # a few times to avoid "another operation is in progress".
                leader_conn_pid: int | None = None
                for _ in range(5):
                    try:
                        leader_conn_pid = await deps.leader_conn.fetchval("SELECT pg_backend_pid()")
                        break
                    except (asyncpg.InternalClientError, asyncpg.InterfaceError):
                        await asyncio.sleep(0.2)
                assert leader_conn_pid is not None, "Failed to get leader_conn PID after retries"

                # Use the leader_monitor_conn directly now that the watchdog
                # has finished its first tick. Wrap in a retry for the rare
                # case where the watchdog starts a new query concurrently.
                monitor_pid: int | None = None
                for _ in range(3):
                    try:
                        assert leader._leader_monitor_conn is not None  # pyright: ignore[reportPrivateUsage] # Why: chaos test needs leader_monitor_conn PID for pg_terminate_backend; Option A per private-attribute policy.
                        monitor_pid = int(
                            await leader._leader_monitor_conn.fetchval(  # pyright: ignore[reportPrivateUsage] # Why: chaos test needs leader_monitor_conn PID for pg_terminate_backend; see above.
                                "SELECT pg_backend_pid()"
                            )
                        )
                        break
                    except asyncpg.InternalClientError:
                        await asyncio.sleep(0.5)
                assert monitor_pid is not None, (
                    "Failed to get leader_monitor_conn PID after retries"
                )
                assert monitor_pid != leader_conn_pid, (
                    "leader_monitor_conn and leader_conn share the same backend PID"
                )

                orig_leader_conn = deps.leader_conn
                assert orig_leader_conn is not None

                # Why latch on the leadership_lost event instead of polling
                # is_leader: both watchdog demote branches clear is_leader
                # and drop the leader conn before logging, but the election
                # loop can re-claim the just-released lock within one
                # heartbeat, so the is_leader=False window can close between
                # 0.05s samples under load (observed under -n 4). The log
                # entry is the demotion's own record - it latches. The
                # capture must be armed before the trigger: the demote (and
                # even the re-election) can complete while the terminate's
                # own admin round trip is still returning, and a capture
                # entered after close() would miss the log entirely.
                partition_timeout = _WATCHDOG_INTERVAL_SECS + deps.settings.heartbeat_interval + 5
                leader_deposed = False
                with structlog.testing.capture_logs() as captured:
                    raw_conn2 = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
                    try:
                        await raw_conn2.fetchval("SELECT pg_terminate_backend($1)", monitor_pid)
                    finally:
                        await raw_conn2.close()

                    deadline = asyncio.get_running_loop().time() + partition_timeout
                    while asyncio.get_running_loop().time() < deadline:
                        if any(e.get("kind") == "leadership_lost" for e in captured):
                            leader_deposed = True
                            break
                        await asyncio.sleep(0.05)
                assert leader_deposed, (
                    f"Leader was not deposed within {partition_timeout}s after "
                    f"pg_terminate_backend on leader_monitor_conn"
                )
                assert deps.leader_conn is not orig_leader_conn, (
                    "leader_conn was not replaced with a fresh connection after partition"
                )

                await asyncio.wait_for(
                    deps.is_leader.wait(),
                    timeout=deps.settings.heartbeat_interval + 5,
                )
                assert deps.is_leader.is_set()
            finally:
                # Graceful stop first; cancel only if the grace expires
                # (a mid-tick cancel can detach asyncpg's shielded pool
                # release).
                shutdown.set()
                try:
                    await asyncio.wait_for(task, timeout=30.0)
                except TimeoutError:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
    finally:
        await stack.aclose()


@pytest.mark.asyncio
@pytest.mark.xdist_group(name="chaos_leader")
async def test_partition_leader_demotion_observed_when_completed_before_admin_close(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When watchdog demotion, leadership_lost logging, and re-election all
    complete before raw_conn2.close() returns,
    test_tc2_partition_leader_via_monitor_conn must still observe the
    transition deterministically rather than missing it in a post-close log
    capture window."""
    import tests.test_leader_chaos as mod

    captured_deps: list[WorkerDeps] = []
    captured_leaders: list[MaintenanceLeader] = []
    step_down_completed = asyncio.Event()

    real_setup_single_pod = mod._setup_single_pod
    real_start_leader = mod._start_leader_and_wait_for_win
    real_step_down = MaintenanceLeader._step_down
    real_connect = asyncpg.connect

    async def _capturing_setup_single_pod(*args: Any, **kwargs: Any) -> Any:
        result = await real_setup_single_pod(*args, **kwargs)
        captured_deps.append(result[2])
        return result

    async def _capturing_start_leader(*args: Any, **kwargs: Any) -> Any:
        result = await real_start_leader(*args, **kwargs)
        captured_leaders.append(result[0])
        return result

    async def _observing_step_down(self: MaintenanceLeader, *args: Any, **kwargs: Any) -> None:
        try:
            await real_step_down(self, *args, **kwargs)
        finally:
            if captured_leaders and self is captured_leaders[0]:
                step_down_completed.set()

    armed = False
    barriers: list[Any] = []

    class _BarrierAdminConn:
        def __init__(self, inner: asyncpg.Connection, deps: WorkerDeps) -> None:
            self._inner = inner
            self._deps = deps
            self._terminated = False
            self._before_demotions = deps.is_leader.demotion_count
            self._terminated_at = 0.0
            self.demoted_and_reelected_before_close = False

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        async def fetchval(self, query: str, *args: Any, **kwargs: Any) -> Any:
            is_terminate = "pg_terminate_backend" in query
            if is_terminate:
                step_down_completed.clear()
                self._before_demotions = self._deps.is_leader.demotion_count
                self._terminated_at = time.monotonic()
            result = await self._inner.fetchval(query, *args, **kwargs)
            if is_terminate:
                self._terminated = True
            return result

        async def close(self, *args: Any, **kwargs: Any) -> None:
            try:
                if self._terminated:
                    partition_bound = (
                        _WATCHDOG_INTERVAL_SECS + self._deps.settings.heartbeat_interval + 5.0
                    )
                    demote_deadline = self._terminated_at + partition_bound
                    reelect_bound = self._deps.settings.heartbeat_interval + 5.0
                    with suppress(TimeoutError):
                        while self._deps.is_leader.demotion_count <= self._before_demotions:
                            remaining = demote_deadline - time.monotonic()
                            if remaining <= 0:
                                break
                            await asyncio.wait_for(
                                self._deps.is_leader.demoted.wait(),
                                timeout=remaining,
                            )
                        remaining = demote_deadline - time.monotonic()
                        if (
                            self._deps.is_leader.demotion_count > self._before_demotions
                            and remaining > 0
                        ):
                            await asyncio.wait_for(
                                step_down_completed.wait(),
                                timeout=remaining,
                            )
                            await asyncio.wait_for(
                                self._deps.is_leader.wait(),
                                timeout=reelect_bound,
                            )
                            self.demoted_and_reelected_before_close = True
            finally:
                await self._inner.close(*args, **kwargs)

    async def _wrapping_connect(*args: Any, **kwargs: Any) -> Any:
        nonlocal armed
        conn = await real_connect(*args, **kwargs)
        if (
            not armed
            and captured_deps
            and captured_deps[0].is_leader.is_set()
            and captured_leaders
            and captured_leaders[0]._leader_monitor_conn is not None
        ):
            armed = True
            barrier = _BarrierAdminConn(conn, captured_deps[0])
            barriers.append(barrier)
            return barrier
        return conn

    monkeypatch.setattr(mod, "_setup_single_pod", _capturing_setup_single_pod)
    monkeypatch.setattr(mod, "_start_leader_and_wait_for_win", _capturing_start_leader)
    monkeypatch.setattr(MaintenanceLeader, "_step_down", _observing_step_down)
    monkeypatch.setattr(asyncpg, "connect", _wrapping_connect)

    await test_tc2_partition_leader_via_monitor_conn(pg_dsn)
    assert barriers and barriers[0].demoted_and_reelected_before_close, (
        "the barrier did not observe demotion, step-down logging, and "
        "re-election before raw_conn2.close() returned"
    )


# ── PG primary failover (approximation via container stop/start) ───


@asynccontextmanager
async def _off_loop_container(
    container: PostgresContainer,
) -> AsyncGenerator[PostgresContainer, None]:
    """Enter/exit a testcontainers container with the blocking calls off the event loop.

    Why: docker-py is requests-based - container start (+ readiness wait) and
    stop are blocking HTTP round-trips that can run for seconds; executed on
    the loop they stall it for the whole round-trip, defeating every
    client-side timeout sharing that loop. Skips the test with a reason
    (never errors) when the Docker daemon is unreachable.
    """
    skip_test_without_docker()
    try:
        started = await asyncio.to_thread(container.start)
    except BaseException:
        with suppress(Exception):
            await asyncio.to_thread(container.stop, force=True, delete_volume=True)
        raise
    try:
        yield started
    finally:
        await asyncio.to_thread(container.stop, force=True, delete_volume=True)


@pytest.mark.slow
@pytest.mark.asyncio
@pytest.mark.xdist_group(name="chaos_leader")
async def test_tc3_pg_primary_failover() -> None:
    """PG primary failover via container stop + restart.

    Approximation for M1: testcontainers does not model true primary
    failover, so the test stops + restarts the postgres container.
    Uses its own container to avoid affecting other tests. Sets up a
    single leader, waits for win, stops the container, cancels the
    leader task during the downtime window (the leader cannot reconnect
    to a stopped container), starts the container, then verifies the
    core mechanics: the advisory lock was released when the leader's
    session died (PG releases session-level advisory locks on session
    end), a fresh connection can acquire it, and the maintenance_leader
    row can be UPSERTed.

    The cancel happens after the container stop but before the restart
    so that:
    1. The container stop kills the leader's connection (the event
       being tested), releasing the advisory lock.
    2. The cancel prevents the election loop from reconnecting and
       re-acquiring the lock after the container restarts.
    3. The lock verification after restart proves the lock was released
       by the session death, not by the cancel.

    Expected runtime: 30s+ (marked slow).

    Source: "Maintenance leader's dedicated connection dies →
    advisory lock implicitly released → next worker on new primary
    acquires within heartbeat_interval."
    """
    from taskq.migrate import apply_pending
    from taskq.settings import WorkerSettings

    async with _off_loop_container(
        with_ephemeral_data(
            PostgresContainer(
                image="postgres:18-alpine",
                username="taskq",
                password="taskq",
                dbname="taskq",
            ).with_kwargs(labels=creator_labels())
        )
    ) as own_container:
        # Why: get_connection_url resolves the mapped port via docker HTTP - off-loop.
        own_dsn = (await asyncio.to_thread(own_container.get_connection_url)).replace(
            "postgresql+psycopg2://", "postgresql://"
        )
        schema_name = f"tc3_{new_base62()}".lower()

        raw_mig_conn = await asyncpg.connect(own_dsn)
        try:
            await raw_mig_conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            await apply_pending(raw_mig_conn, schema=schema_name)
        finally:
            await raw_mig_conn.close()

        settings = WorkerSettings.load_from_dict({"pg_dsn": own_dsn, "schema_name": schema_name})
        assert settings.pg_dsn_direct is not None

        stack = AsyncExitStack()
        deps: WorkerDeps = await stack.enter_async_context(open_worker_deps(settings))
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
        async with deps.dispatcher_pool.acquire() as c:
            await _create_worker(c, schema_name, worker_id)

        try:
            _leader, shutdown, task = await _start_leader_and_wait_for_win(deps, backend, worker_id)
            try:
                # Why: docker-py stop blocks the loop for the whole HTTP round-trip
                # (measured 2.4-3.8s continuous loop stalls) - off-loop.
                await asyncio.to_thread(own_container.stop, force=True, delete_volume=True)
                await asyncio.sleep(5)

                # Stop the leader during the downtime window - after
                # the container stop killed its connection (releasing
                # the advisory lock) but before the restart, so the
                # election loop cannot reconnect and re-acquire the
                # lock. Graceful stop first; cancel only if the grace
                # expires (the leader cannot reconnect to a stopped
                # container either way, so it is gone before the
                # restart).
                shutdown.set()
                try:
                    await asyncio.wait_for(task, timeout=30.0)
                except TimeoutError:
                    task.cancel()
                    with suppress(asyncio.CancelledError, ExceptionGroup):
                        await task

                for _attempt in range(3):
                    try:
                        # Why: docker-py start (+ readiness wait) blocks the loop - off-loop.
                        await asyncio.to_thread(own_container.start)
                        break
                    except Exception:
                        if _attempt == 2:
                            raise
                        await asyncio.sleep(2)

                # Container restart may remap the port; recapture the DSN.
                # Why: get_connection_url resolves the mapped port via docker HTTP - off-loop.
                new_own_dsn = (await asyncio.to_thread(own_container.get_connection_url)).replace(
                    "postgresql+psycopg2://", "postgresql://"
                )

                # Poll until PG is ready to accept connections.
                deadline = asyncio.get_running_loop().time() + 30
                while asyncio.get_running_loop().time() < deadline:
                    try:
                        probe = await asyncio.wait_for(asyncpg.connect(new_own_dsn), timeout=3)
                        try:
                            await probe.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"')
                            await apply_pending(probe, schema=schema_name)
                        finally:
                            await probe.close()
                        break
                    except (OSError, TimeoutError, asyncpg.PostgresError):
                        await asyncio.sleep(1)
                else:
                    raise TimeoutError("PG did not become ready within 30s after restart")

                # Re-create the worker row so the FK constraint is satisfied.
                raw_conn = await asyncpg.connect(new_own_dsn)
                try:
                    await _create_worker(raw_conn, schema_name, worker_id)
                finally:
                    await raw_conn.close()

                # The advisory lock should be free: the leader's session
                # died when the container stopped (PG releases session-
                # level advisory locks on session end), and the leader
                # was cancelled during downtime so it cannot reconnect.
                raw_lock_conn = await asyncpg.connect(new_own_dsn)
                try:
                    got_lock = await raw_lock_conn.fetchval(
                        "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                        schema_lock_name("maintenance_leader", schema_name),
                    )
                    assert got_lock is True, (
                        "Failed to acquire advisory lock after container restart"
                    )

                    await raw_lock_conn.execute(
                        f'INSERT INTO "{schema_name}".maintenance_leader (singleton, worker_id, elected_at, last_seen_at) '  # noqa: S608 # Why: schema_name validated by WorkerSettings IDENT_RE
                        "VALUES (true, $1, now(), now()) ON CONFLICT (singleton) DO UPDATE "
                        "SET worker_id = $1, last_seen_at = now()",
                        worker_id,
                    )

                    row = await raw_lock_conn.fetchrow(
                        f'SELECT worker_id FROM "{schema_name}".maintenance_leader WHERE singleton = true',  # noqa: S608 # Why: see above
                    )
                    assert row is not None
                    assert UUID(str(row["worker_id"])) == worker_id

                    await raw_lock_conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                        schema_lock_name("maintenance_leader", schema_name),
                    )
                finally:
                    await raw_lock_conn.close()
            finally:
                # Defensive: ensure cleanup if an exception jumped past
                # the graceful stop above. Graceful first; cancel only if
                # the grace expires.
                if not task.done():
                    shutdown.set()
                    try:
                        await asyncio.wait_for(task, timeout=30.0)
                    except TimeoutError:
                        task.cancel()
                        with suppress(asyncio.CancelledError, ExceptionGroup):
                            await task
        finally:
            await stack.aclose()


# ── Advisory lock release on graceful shutdown ────────────────────


@pytest.mark.asyncio
@pytest.mark.xdist_group(name="chaos_leader")
async def test_tc4_advisory_lock_release_on_graceful_shutdown(
    pg_dsn: str,
) -> None:
    """Advisory lock released on graceful shutdown + connection close.

    Single leader; waits for win. Verifies the lock is held by attempting
    to acquire from a separate connection (must fail). Calls
    shutdown.set() and awaits leader.run task completion. Closes
    deps.leader_conn directly. From a fresh connection, asserts
    pg_try_advisory_lock returns True - proving the lock released on
    connection close, not inside run().
    """
    _schema, stack, deps, backend, worker_id = await _setup_single_pod(
        pg_dsn, f"tc4_{new_base62()}"
    )
    try:
        with shorten_chaos_settings(deps):
            _leader, shutdown, task = await _start_leader_and_wait_for_win(deps, backend, worker_id)
            try:
                probe_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
                try:
                    got = await probe_conn.fetchval(
                        "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                        schema_lock_name("maintenance_leader", deps.settings.schema_name),
                    )
                    assert got is False, (
                        "Expected lock to be held by leader, but pg_try_advisory_lock returned True"
                    )
                finally:
                    await probe_conn.close()

                shutdown.set()
                # Graceful stop: the leader exits on shutdown (the
                # TaskGroup's child-task cancellation can block the
                # cancel path, and the lock release under test happens on
                # connection close either way); cancel only if the grace
                # expires.
                try:
                    await asyncio.wait_for(task, timeout=30.0)
                except TimeoutError:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

                assert deps.leader_conn is not None
                await deps.leader_conn.close()
                deps.leader_conn = None

                fresh_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
                try:
                    got = await fresh_conn.fetchval(
                        "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                        schema_lock_name("maintenance_leader", deps.settings.schema_name),
                    )
                    assert got is True, (
                        "Expected lock to be released after "
                        "leader_conn.close(), but pg_try_advisory_lock "
                        "returned False"
                    )
                    await fresh_conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                        schema_lock_name("maintenance_leader", deps.settings.schema_name),
                    )
                finally:
                    await fresh_conn.close()
            finally:
                # Defensive: graceful stop first; cancel only if the
                # grace expires.
                if not shutdown.is_set():
                    shutdown.set()
                    try:
                        await asyncio.wait_for(task, timeout=30.0)
                    except TimeoutError:
                        task.cancel()
                        with suppress(asyncio.CancelledError):
                            await task
    finally:
        await stack.aclose()


# ── Lock-name collision ───────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.xdist_group(name="chaos_leader")
async def test_tc5_lock_name_collision_never_blocks_election(pg_dsn: str) -> None:
    """Lock-name collision - an external holder never blocks election.

    The lease row is the authority, so a session holding the schema's
    courtesy advisory lock - a stranger on the same name, or a dead peer's
    lingering session - must not stop a pod electing: acquires
    pg_try_advisory_lock on a raw connection before starting the leader,
    starts MaintenanceLeader.run, and the pod must still win within a
    heartbeat-scale window, with the courtesy miss logged rather than
    waited on. Releasing the stranger's lock afterwards changes nothing.
    """
    schema, stack, deps, backend, worker_id = await _setup_single_pod(pg_dsn, f"tc5_{new_base62()}")
    try:
        with shorten_chaos_settings(deps):
            blocker_conn = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
            try:
                got = await blocker_conn.fetchval(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                    schema_lock_name("maintenance_leader", deps.settings.schema_name),
                )
                assert got is True, "test setup: the stranger must hold the courtesy lock"

                leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
                shutdown = asyncio.Event()

                with structlog.testing.capture_logs() as captured:
                    task = asyncio.create_task(leader.run(shutdown), name="leader-tc5")
                    try:
                        # The win is not even slowed by the held lock: the
                        # row is absent, and the row alone decides.
                        await asyncio.wait_for(
                            deps.is_leader.wait(),
                            timeout=deps.settings.heartbeat_interval + 2,
                        )
                        assert deps.is_leader.is_set(), (
                            "the courtesy lock must never gate the election - "
                            "the lease row is the authority"
                        )
                        assert not task.done(), "Leader task exited unexpectedly"

                        async with deps.dispatcher_pool.acquire() as conn:
                            row = await conn.fetchrow(
                                f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'  # noqa: S608 # Why: schema_name is a trusted config value validated against IDENT_RE - safe from injection; asyncpg cannot bind identifiers.
                            )
                        assert row is not None and UUID(str(row["worker_id"])) == worker_id
                    finally:
                        # Graceful stop first; cancel only if the grace
                        # expires (a mid-tick cancel can detach asyncpg's
                        # shielded pool release).
                        shutdown.set()
                        try:
                            await asyncio.wait_for(task, timeout=30.0)
                        except TimeoutError:
                            task.cancel()
                            with suppress(asyncio.CancelledError):
                                await task

                assert any(
                    e.get("event") == "leader-advisory-lock-unavailable" for e in captured
                ), (
                    "the courtesy miss must be logged - an operator watching a roll "
                    "needs to see the lock could not be taken, even though it never "
                    "gates the role"
                )
            finally:
                await blocker_conn.close()
    finally:
        await stack.aclose()

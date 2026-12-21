# Why: schema is a fixed test identifier, not user input; every value is $-bound.
# (No file-level S608 noqa: none of this file's statements match the S608 SELECT-interpolation pattern.)
"""Green pin: the dual-leader overlap after a leader's session dies is bounded.

``tests/test_leader_chaos.py`` TC1 pins kill+promote - the terminated leader's pod
dies and the survivor takes over - but nothing pins WHEN the dead leader stops
acting as one.  The overlap window in which two pods both believe they are the
leader opens the moment the dead holder's backend (and with it the session-scoped
election lock) goes away and a contender can promote, and it closes when the dead
leader's own probe loop notices its connection is gone and demotes.  The bound on
that window is therefore the demote latency: heartbeat_interval (the probe
cadence) + dispatcher_command_timeout (the probe bound), per the failover SLA in
``leader.py``'s docstring ("Worker killed
≤ leader_lease + heartbeat_interval + one round trip"; the demote window here
is the connection-loss detection half, not the fleet failover bound).

Contract under test (expected GREEN): after ``pg_terminate_backend`` of the
leader's election connection, ``is_leader`` must clear within
heartbeat_interval + dispatcher_command_timeout (+ a small scheduling margin) -
and the freed lock must let the pod re-establish leadership, so the demote is a
demote, not a crash.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.testing.fixtures import _create_worker, _open_pg_backend
from taskq.worker.deps import WorkerDeps
from taskq.worker.leader import MaintenanceLeader

pytestmark = pytest.mark.integration

#: Scheduling margin over the SLA bound (heartbeat + command_timeout): the demote
#: itself is is_leader.clear() at the head of the conn-loss cleanup, before any
#: bounded close, so the margin only covers event-loop jitter.
_DEMOTE_BOUND_SLACK_SECS: float = 1.0


def _demote_bound(deps: WorkerDeps) -> float:
    return (
        deps.settings.heartbeat_interval
        + deps.settings.dispatcher_command_timeout
        + _DEMOTE_BOUND_SLACK_SECS
    )


async def test_dead_leader_demotes_within_heartbeat_plus_command_timeout(
    pg_dsn: str,
) -> None:
    schema = f"tlrt_{new_base62()}".lower()
    stack, deps, backend = await _open_pg_backend(pg_dsn, schema_name=schema)
    # _open_pg_backend hands back blitz settings: heartbeat 0.5 s.
    heartbeat = deps.settings.heartbeat_interval
    command_timeout = deps.settings.dispatcher_command_timeout
    demote_bound = _demote_bound(deps)
    shutdown = asyncio.Event()
    leader: MaintenanceLeader | None = None
    task: asyncio.Task[None] | None = None
    demote_observer: asyncio.Task[None] | None = None
    try:
        worker_id = new_uuid()
        async with deps.dispatcher_pool.acquire() as conn:
            await _create_worker(conn, schema, worker_id)

        leader = MaintenanceLeader(deps, worker_id, backend, clock=SystemClock())
        task = asyncio.create_task(
            leader._election_loop(shutdown),  # pyright: ignore[reportPrivateUsage]  # Why: election loop alone is the seam under test - run()'s TaskGroup is not needed to observe the demote-on-probe-failure path.
            name="rt-demote-window",
        )
        await asyncio.wait_for(deps.is_leader.wait(), timeout=2 * heartbeat + 5.0)
        assert deps.is_leader.is_set()

        # leader_conn is shared with the running election loop (it probes every
        # heartbeat); retry the pid probe through the interleaving, like TC1.
        pid: int | None = None
        for _ in range(10):
            try:
                assert deps.leader_conn is not None
                pid = await deps.leader_conn.fetchval("SELECT pg_backend_pid()")
                break
            except (asyncpg.InternalClientError, asyncpg.InterfaceError):
                await asyncio.sleep(0.2)
        assert pid is not None, "could not read the leader_conn backend pid"

        # Observe the demote on LeaderFlag's own release edge, armed
        # before the kill: after a failed renewal the election loop
        # reconnects and re-elects with no tick sleep, so is_leader can
        # pulse True -> False -> True inside one poll sample (or before a
        # post-close poll even starts). A waiter parked on ``demoted``
        # stays woken through the re-elect, and ``demotion_count``
        # latches the transition.
        demotions_before = deps.is_leader.demotion_count
        demote_instant: list[float] = []

        async def _observe_demote_edge() -> None:
            await deps.is_leader.demoted.wait()
            demote_instant.append(time.monotonic())

        demote_observer = asyncio.create_task(_observe_demote_edge(), name="rt-demote-edge")
        await asyncio.sleep(0)  # park the waiter's future before the kill

        admin = await asyncpg.connect(str(deps.settings.pg_dsn_direct))
        try:
            # The window opens when the lock-holding backend dies: anchor
            # the clock at the kill, not after the admin round trip.
            t_kill = time.monotonic()
            await admin.fetchval("SELECT pg_terminate_backend($1)", pid)
        finally:
            await admin.close()

        done, _pending = await asyncio.wait({demote_observer}, timeout=demote_bound + 1.0)
        assert demote_observer in done, (
            "CONTRACT: after the leader's election connection dies, the pod must "
            "demote (clear is_leader) within heartbeat_interval + "
            f"dispatcher_command_timeout = {heartbeat}s + {command_timeout}s - that is "
            "the bound on the dual-leader overlap window (the contender can only "
            "promote after the lock-holding backend died, so the overlap lasts "
            "exactly as long as the dead holder still acts as leader); the failover "
            "SLA in leader.py's docstring promises 'PG failover ≤ heartbeat_interval'"
        )
        cleared_at = demote_instant[0]
        assert deps.is_leader.demotion_count > demotions_before, (
            "the demote edge fired without a counted leadership transition"
        )
        assert cleared_at - t_kill <= demote_bound, (
            f"demote took {cleared_at - t_kill:.2f}s, bound is {demote_bound:.2f}s - "
            "the dual-leader overlap window after a leader's session death is not "
            "bounded by heartbeat + command_timeout"
        )

        # The demote must be a demote, not a crash: with the lock freed the same
        # pod re-establishes leadership on its next election cycle.
        await asyncio.wait_for(deps.is_leader.wait(), timeout=2 * heartbeat + 2.0)
    finally:
        if demote_observer is not None and not demote_observer.done():
            demote_observer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await demote_observer
        if task is not None:
            shutdown.set()
            try:
                await asyncio.wait_for(task, timeout=heartbeat + 5.0)
            except TimeoutError:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        if leader is not None:
            await leader._step_down("teardown")  # pyright: ignore[reportPrivateUsage]  # Why: election-only startup skips run()'s teardown; step down retires all leader slots and releases the session-scoped election lock.
        await stack.aclose()
        cleanup = await asyncpg.connect(pg_dsn)
        try:
            await cleanup.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await cleanup.close()


async def test_dead_leader_demote_observed_when_reelection_completes_before_admin_close(
    pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the dead leader demotes and re-elects before admin.close() returns,
    the demote-window test must still observe the transition deterministically
    rather than missing it in a post-close poll loop."""
    import tests.test_rt_leader_demote_window as mod

    captured_deps: list[WorkerDeps] = []
    real_open_pg_backend = mod._open_pg_backend

    async def _capturing_open_pg_backend(*args: Any, **kwargs: Any) -> Any:
        result = await real_open_pg_backend(*args, **kwargs)
        captured_deps.append(result[1])
        return result

    real_connect = asyncpg.connect
    armed = False
    barriers: list[_BarrierAdminConn] = []

    class _BarrierAdminConn:
        def __init__(self, inner: asyncpg.Connection, deps: WorkerDeps) -> None:
            self._inner = inner
            self._deps = deps
            self._terminated = False
            self._before_demotions = deps.is_leader.demotion_count
            self._terminated_at = 0.0
            self.reelected_before_close = False

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        async def fetchval(self, query: str, *args: Any, **kwargs: Any) -> Any:
            is_terminate = "pg_terminate_backend" in query
            if is_terminate:
                self._before_demotions = self._deps.is_leader.demotion_count
                self._terminated_at = time.monotonic()
            result = await self._inner.fetchval(query, *args, **kwargs)
            if is_terminate:
                self._terminated = True
            return result

        async def close(self, *args: Any, **kwargs: Any) -> None:
            try:
                if self._terminated:
                    demote_deadline = self._terminated_at + _demote_bound(self._deps)
                    reelect_bound = 2 * self._deps.settings.heartbeat_interval + 2.0
                    # Release quietly on timeout so the inner test's labelled
                    # CONTRACT assertion reports the failure instead of this
                    # test double raising TimeoutError.
                    with contextlib.suppress(TimeoutError):
                        while self._deps.is_leader.demotion_count <= self._before_demotions:
                            remaining = demote_deadline - time.monotonic()
                            if remaining <= 0:
                                break
                            await asyncio.wait_for(
                                self._deps.is_leader.demoted.wait(),
                                timeout=remaining,
                            )
                        if self._deps.is_leader.demotion_count > self._before_demotions:
                            await asyncio.wait_for(
                                self._deps.is_leader.wait(),
                                timeout=reelect_bound,
                            )
                            self.reelected_before_close = True
            finally:
                await self._inner.close(*args, **kwargs)

    async def _wrapping_connect(*args: Any, **kwargs: Any) -> Any:
        nonlocal armed
        conn = await real_connect(*args, **kwargs)
        if not armed and captured_deps and captured_deps[0].is_leader.is_set():
            armed = True
            barrier = _BarrierAdminConn(conn, captured_deps[0])
            barriers.append(barrier)
            return barrier
        return conn

    monkeypatch.setattr(mod, "_open_pg_backend", _capturing_open_pg_backend)
    monkeypatch.setattr(asyncpg, "connect", _wrapping_connect)

    await test_dead_leader_demotes_within_heartbeat_plus_command_timeout(pg_dsn)
    assert barriers and barriers[0].reelected_before_close, (
        "the barrier did not observe demote and re-election before admin.close() returned"
    )

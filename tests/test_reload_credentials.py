"""Tests for SIGHUP credential hot-reload (taskq.worker.deps.reload_credentials).

Verifies that reload_credentials hot-swaps every factory-backed resource
on WorkerDeps with freshly-built replacements, that old resources are
drained in the background, and that caller-owned resources are skipped.
Uses fakes - no real Postgres/Redis required.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, Iterator
from datetime import UTC, datetime
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.auth import ReloadSchedule, make_dedicated_conn_factory, make_pg_pool_factory
from taskq.connections import WorkerConnections
from taskq.obs import set_slot_pool_occupancy_source
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.deps import LeaderTerm, WorkerDeps, open_worker_deps, reload_credentials
from taskq.worker.leader import MaintenanceLeader
from tests._lease_provider import LeaseProvider
from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM, pg_capability_checkout


@pytest.fixture(autouse=True)
def _clear_slot_pool_gauge_source() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: pytest autouse fixture consumed by the test runner via parameter injection, not by direct call.
    """reload_credentials re-aims the occupancy gauge at whatever pool is
    current; this file's _FakePool lacks the gauge accessors, so clear
    the source after every test to keep later gauge collections in this
    process clean."""
    yield
    set_slot_pool_occupancy_source(None)


# ── Test helpers ───────────────────────────────────────────────────────


def _make_settings(**overrides: str) -> WorkerSettings:
    """Build WorkerSettings from a dict, bypassing .env discovery."""
    base: dict[str, str] = {
        "TASKQ_PG_DSN": "postgresql://fake:fake@fake:5432/fake",
        "TASKQ_PG_DSN_DIRECT": "postgresql://fake:fake@fake:5432/fake",
        "TASKQ_PG_DSN_POOLED": "postgresql://fake:fake@fake:5432/fake",
        "TASKQ_HEALTH_ENABLED": "false",
        "TASKQ_NOTIFY_ENABLED": "false",
    }
    base.update(overrides)
    return WorkerSettings.load_from_dict(base)


class _FakePool:
    """Fake asyncpg.Pool that tracks close()/terminate() calls."""

    def __init__(
        self, name: str = "", server_version_num: int = SUITE_PG_SERVER_VERSION_NUM
    ) -> None:
        self.name = name
        self.server_version_num = server_version_num
        self.closed = False
        self.terminated = False
        self.close_calls = 0
        self.close_wait = asyncio.Event()
        self.close_wait.set()  # close() completes instantly by default
        # Why an event alongside the flag: the flag is the assertion
        # surface; the event is the wait surface - the reload's
        # background drain closes the pool on its own task, and a test
        # that needs "closed" can await this instead of sleeping a
        # fixed interval that races the drain under load.
        self.closed_event = asyncio.Event()

    def acquire(self, timeout: float | None = None) -> Any:
        # The startup capability probe's one checkout (see
        # tests/_pg_capability_stub).
        return pg_capability_checkout(self.server_version_num)

    async def close(self) -> None:
        self.close_calls += 1
        if self.closed or self.terminated:
            return  # close-after-terminate is a no-op on a real pool
        await self.close_wait.wait()
        self.closed = True
        self.closed_event.set()

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self.closed_event.set()
        self.close_wait.set()  # aborts any in-flight close() wait

    def is_closing(self) -> bool:
        return self.closed

    async def __aenter__(self) -> _FakePool:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class _FakeConn:
    """Fake asyncpg.Connection tracking close() and execute() calls."""

    def __init__(self) -> None:
        self.closed = False
        self.terminated = False
        self.executed: list[str] = []
        # Why an event alongside the flag: the flag is the assertion
        # surface; the event is the wait surface - the reload's
        # background drain closes the connection on its own task, and a
        # test that needs "closed" can await this instead of sleeping a
        # fixed interval that races the drain under load.
        self.closed_event = asyncio.Event()

    def get_server_version(self) -> asyncpg.types.ServerVersion:
        return asyncpg.types.ServerVersion(18, 0, 6, "final", 0)

    async def execute(self, sql: str, *_args: object) -> str:
        self.executed.append(sql)
        return "OK"

    async def add_listener(self, channel: str, callback: object) -> None:
        pass

    async def remove_listener(self, channel: str, callback: object) -> None:
        pass

    async def close(self) -> None:
        self.closed = True
        self.closed_event.set()

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self.closed_event.set()

    def is_closed(self) -> bool:
        return self.closed


class _GatedCloseConn(_FakeConn):
    """Fake conn whose close() parks until released, to observe the lock window."""

    def __init__(self) -> None:
        super().__init__()
        self.close_entered = asyncio.Event()
        self.release_close = asyncio.Event()

    async def close(self) -> None:
        self.close_entered.set()
        await self.release_close.wait()
        await super().close()


class _GatedResignConn(_FakeConn):
    """Connection whose resign can be raced by a close during teardown."""

    def __init__(self) -> None:
        super().__init__()
        self.close_calls = 0
        self.resign_entered = asyncio.Event()
        self.release_resign = asyncio.Event()

    async def execute(self, sql: str, *args: object) -> str:
        if sql.lstrip().upper().startswith("DELETE FROM") and "maintenance_leader" in sql:
            self.resign_entered.set()
            await self.release_resign.wait()
            if self.closed:
                raise asyncpg.InternalClientError("got result for unknown protocol state 3")
            return "DELETE 1"
        if "pg_notify" in sql:
            return "SELECT 1"
        return await super().execute(sql, *args)

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


def _make_pool_factory(fakes: list[_FakePool]) -> Any:
    """Build a factory that returns successive _FakePool instances."""
    idx = 0

    async def factory() -> asyncpg.Pool:
        nonlocal idx
        pool = fakes[idx]
        idx += 1
        return pool  # type: ignore[return-value]

    return factory


def _make_conn_factory(fakes: list[_FakeConn]) -> Any:
    """Build a factory that returns successive _FakeConn instances."""
    idx = 0

    async def factory() -> asyncpg.Connection:
        nonlocal idx
        conn = fakes[idx]
        idx += 1
        return conn  # type: ignore[return-value]

    return factory


async def _wait_until_closed(resource: _FakePool | _FakeConn, *, deadline: float = 5.0) -> None:
    """Bounded, event-driven wait for the reload's background drain to
    close *resource* (a pool or a dedicated connection).

    The drain runs on its own task; awaiting the fake's ``closed_event``
    waits exactly as long as the work needs - never a fixed sleep that
    races the drain under load - and the bound turns a broken drain
    into a loud failure instead of a hang. The mechanism is the shared
    :func:`taskq.testing.assertions.wait_for`; this wrapper only binds
    the resource's label to the failure message.
    """
    label = getattr(resource, "name", None) or type(resource).__name__
    await wait_for(
        resource.closed_event,
        timeout=deadline,
        description=f"the reload's background drain closing {label!r}",
    )


# ── reload_credentials: pools ──────────────────────────────────────────


async def test_reload_swaps_factory_backed_pools() -> None:
    """reload_credentials replaces factory-backed pools with fresh ones."""
    settings = _make_settings()
    old_dispatcher = _FakePool("old-dispatcher")
    old_heartbeat = _FakePool("old-heartbeat")
    old_worker = _FakePool("old-worker")
    new_dispatcher = _FakePool("new-dispatcher")
    new_heartbeat = _FakePool("new-heartbeat")
    new_worker = _FakePool("new-worker")

    conns = WorkerConnections(
        dispatcher_pool_factory=_make_pool_factory([old_dispatcher, new_dispatcher]),
        heartbeat_pool_factory=_make_pool_factory([old_heartbeat, new_heartbeat]),
        worker_pool_factory=_make_pool_factory([old_worker, new_worker]),
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        assert deps.dispatcher_pool is old_dispatcher
        await reload_credentials(deps, drain_timeout=0.5)
        # New pools are in place
        assert deps.dispatcher_pool is new_dispatcher
        assert deps.heartbeat_pool is new_heartbeat
        assert deps.worker_pool is new_worker
        # Event-driven waits for the background drain to close the old
        # pools - bounded, and never a fixed sleep racing the drain.
        await _wait_until_closed(old_dispatcher)
        await _wait_until_closed(old_heartbeat)
        await _wait_until_closed(old_worker)

    # Old pools were drained (closed in background)
    assert old_dispatcher.closed
    assert old_heartbeat.closed
    assert old_worker.closed
    # New pools closed at teardown
    assert new_dispatcher.closed
    assert new_heartbeat.closed
    assert new_worker.closed


async def test_reload_cancellation_keeps_occupancy_on_each_published_pool() -> None:
    """Cancelling a later role must not leave an earlier role gauging its drained pool."""
    import taskq.obs._otel as otel_mod

    old_dispatcher = _FakePool("old-dispatcher")
    new_dispatcher = _FakePool("new-dispatcher")
    old_heartbeat = _FakePool("old-heartbeat")
    old_worker = _FakePool("old-worker")
    heartbeat_calls = 0
    heartbeat_started = asyncio.Event()

    async def heartbeat_factory() -> Any:
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        if heartbeat_calls == 1:
            return old_heartbeat
        heartbeat_started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    conns = WorkerConnections(
        dispatcher_pool_factory=_make_pool_factory([old_dispatcher, new_dispatcher]),
        heartbeat_pool_factory=heartbeat_factory,
        worker_pool=old_worker,  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(_make_settings(), connections=conns) as deps:
        reload_task = asyncio.create_task(reload_credentials(deps, drain_timeout=0.05))
        await asyncio.wait_for(heartbeat_started.wait(), timeout=1)
        reload_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reload_task
        await _wait_until_closed(old_dispatcher)

        assert otel_mod._pool_occupancy_sources["dispatcher"] is new_dispatcher  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.
        assert otel_mod._pool_occupancy_sources["heartbeat"] is old_heartbeat  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.


async def test_reload_swaps_slot_pool_and_preserves_boot_time_sizing() -> None:
    """The per-slot transaction pool joins the rebuild set.

    A provider-backed slot pool is swapped like the role pools (old
    drained in the background, replacement registered for teardown),
    and the replacement comes from the same factory the boot-time pool
    came from - the closure captured ``max_concurrency + 1`` at build
    time, which is what keeps the pool's size stable across rotations
    (max_concurrency is boot-only; no reload path re-reads settings).
    """
    settings = _make_settings()
    old_slot = _FakePool("old-slot")
    new_slot = _FakePool("new-slot")
    factory = _make_pool_factory([old_slot, new_slot])

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dispatcher"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("heartbeat"),  # type: ignore[arg-type]
        worker_pool=_FakePool("worker"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        # The state bootstrap leaves behind on the per-slot path: the
        # factory was consumed once at boot (that call opened old_slot)
        # and is stored for rebuilds.
        deps.slot_pool = await factory()  # type: ignore[assignment]
        assert deps.slot_pool is old_slot
        deps.slot_pool_factory = factory  # type: ignore[assignment]

        await reload_credentials(deps, drain_timeout=0.5)

        assert deps.slot_pool is new_slot
        assert deps.slot_pool_factory is factory
        # Poll the observable instead of sleeping a fixed interval: the
        # reload's background drain closes the old pool asynchronously,
        # and a fixed sleep is a flake source under load (too short) and
        # wasted time when idle. Bounded so a broken drain fails the
        # test loudly instead of hanging it.
        await _wait_until_closed(old_slot)

    assert old_slot.closed
    # Replacement registered on the exit stack: closed at teardown.
    assert new_slot.closed


async def test_reload_skips_dsn_built_slot_pool() -> None:
    """A DSN-built slot pool has no factory - nothing to rotate.

    Same rule as the role pools: the DSN path bakes a static credential,
    so a rebuild would reopen identical connections for no credential
    benefit. The pool stays in place across SIGHUP.
    """
    settings = _make_settings()
    dsn_slot = _FakePool("dsn-slot")

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dispatcher"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("heartbeat"),  # type: ignore[arg-type]
        worker_pool=_FakePool("worker"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        deps.slot_pool = dsn_slot  # type: ignore[assignment]
        # DSN-built: bootstrap stores no factory.

        await reload_credentials(deps, drain_timeout=0.5)

        assert deps.slot_pool is dsn_slot

    # The test created this pool outside any TaskQ-owned lifecycle (the
    # DSN-built slot pool's real close callback is registered by
    # bootstrap, which this test bypasses) - nothing may have closed it.
    assert not dsn_slot.closed


async def test_reload_skips_caller_owned_pools() -> None:
    """reload_credentials does not touch caller-owned (concrete) pools."""
    settings = _make_settings()
    caller_pool = _FakePool("caller-owned")

    conns = WorkerConnections(
        dispatcher_pool=caller_pool,  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        await reload_credentials(deps, drain_timeout=0.5)
        # Caller-owned pool unchanged
        assert deps.dispatcher_pool is caller_pool

    # Caller-owned pool not closed by TaskQ
    assert not caller_pool.closed


async def test_teardown_unregisters_a_reloaded_pool_from_occupancy() -> None:
    """The gauge must not keep reading the closed replacement after teardown."""
    import taskq.obs._otel as otel_mod

    settings = _make_settings()
    conns = WorkerConnections(
        dispatcher_pool_factory=_make_pool_factory([_FakePool("old"), _FakePool("new")]),
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )

    async with open_worker_deps(settings, connections=conns) as deps:
        await reload_credentials(deps, drain_timeout=0.5)
        assert otel_mod._pool_occupancy_sources.get("dispatcher") is deps.dispatcher_pool  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.

    assert "dispatcher" not in otel_mod._pool_occupancy_sources  # pyright: ignore[reportPrivateUsage]  # Why: read module attribute after copy-on-write rebind.


async def test_reload_continues_past_one_failed_pool_factory() -> None:
    """A factory failure for one pool (e.g. transient credential-fetch
    error) is caught, logged, and does not abort the remaining resources -
    reload_credentials keeps going and reloads dispatcher/worker even
    though heartbeat's factory raised."""
    settings = _make_settings()
    old_dispatcher = _FakePool("old-dispatcher")
    old_heartbeat = _FakePool("old-heartbeat")
    old_worker = _FakePool("old-worker")
    new_dispatcher = _FakePool("new-dispatcher")
    new_worker = _FakePool("new-worker")

    async def failing_heartbeat_factory() -> asyncpg.Pool:
        raise RuntimeError("simulated transient credential-fetch failure")

    conns = WorkerConnections(
        dispatcher_pool_factory=_make_pool_factory([old_dispatcher, new_dispatcher]),
        heartbeat_pool_factory=_make_pool_factory([old_heartbeat]),  # only the initial open
        worker_pool_factory=_make_pool_factory([old_worker, new_worker]),
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        # The slot pool joins the rebuild set - a failing slot factory
        # must not abort the role pools either, so it shares the failing
        # factory here.
        deps.slot_pool = _FakePool("old-slot")  # type: ignore[assignment]
        deps.slot_pool_factory = failing_heartbeat_factory  # type: ignore[assignment]
        # Swap in a failing factory only for the reload call, after startup
        # succeeded with the real one - isolates the failure to the reload.
        deps.heartbeat_pool_factory = failing_heartbeat_factory  # type: ignore[assignment]

        await reload_credentials(deps, drain_timeout=0.5)

        # dispatcher and worker reloaded fine despite heartbeat's and
        # slot's failures
        assert deps.dispatcher_pool is new_dispatcher
        assert deps.worker_pool is new_worker
        # heartbeat kept its old (not-yet-expired) pool - no partial/corrupt state
        assert deps.heartbeat_pool is old_heartbeat
        # Not closed by the reload's background drain - only normal
        # open_worker_deps teardown (below) will close it, since it's
        # still the live pool.
        assert not old_heartbeat.closed
        await _wait_until_closed(old_dispatcher)
        await _wait_until_closed(old_worker)

    # Reloaded pools' old copies were drained by the reload itself.
    assert old_dispatcher.closed
    assert old_worker.closed
    # heartbeat never reloaded, so its pool is closed by ordinary
    # open_worker_deps teardown, not the reload's drain path.
    assert old_heartbeat.closed


async def test_a_failed_bootstrap_listen_releases_the_unpublished_lease() -> None:
    """A notify connection refused during worker startup leaves no active lease.

    The factory records after connecting, but the initial LISTEN can still fail.
    An embedder that retries startup with the same factory must not inherit a
    cadence from the connection that startup already closed.
    """
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
    )
    rejected = _FakeConn()
    rejected.execute = AsyncMock(side_effect=RuntimeError("LISTEN failed"))  # type: ignore[method-assign]
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn_factory=factory,
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )

    with (
        patch.object(asyncpg, "connect", AsyncMock(return_value=rejected)),
        pytest.raises(RuntimeError, match="LISTEN failed"),
    ):
        async with open_worker_deps(_make_settings(TASKQ_NOTIFY_ENABLED="true"), connections=conns):
            pass

    assert rejected.closed
    assert schedule.interval is None
    assert schedule.pins_pair is False


async def test_worker_teardown_releases_all_factory_leases() -> None:
    """Closed worker resources must not cap another consumer of their schedule.

    The schedule can outlive this ``open_worker_deps`` context when an embedder
    shares it with another client. Normal teardown releases the role pools and
    the conditional slot pool just as failed startup releases rejected resources.
    """
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
    )
    slot_factory = make_pg_pool_factory(
        "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
    )
    pool = _FakePool("worker")
    slot_pool = _FakePool("slot")
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool_factory=factory,
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )

    with patch.object(asyncpg, "create_pool", AsyncMock(side_effect=[pool, slot_pool])):
        async with open_worker_deps(_make_settings(), connections=conns) as deps:
            # The slot pool is conditional on DI activation; assigning its factory
            # and owner close here isolates the teardown contract from that policy.
            deps.slot_pool = slot_pool  # type: ignore[assignment]
            deps.slot_pool_factory = slot_factory
            assert deps._exit_stack is not None  # pyright: ignore[reportPrivateUsage]
            deps._exit_stack.push_async_callback(slot_pool.close)  # pyright: ignore[reportPrivateUsage]
            assert await slot_factory() is slot_pool
            assert schedule.interval == 60.0

    assert pool.closed and slot_pool.closed
    assert schedule.interval is None
    assert schedule.pins_pair is False


async def test_a_rejected_pool_replacement_leaves_the_live_lease_in_place() -> None:
    """A replacement the capability probe refuses is closed without being
    published, so the capped cadence keeps describing the pool still serving.

    A failover onto a below-floor server is exactly when a live pair is also
    closest to expiry: recording the refused pool's lease would move the next
    scheduled rebuild past the lease of the pool still taking traffic.
    """
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    live = _FakePool("live-dispatcher")
    below_floor = _FakePool("below-floor-dispatcher", server_version_num=170005)
    factory = make_pg_pool_factory(
        "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
    )
    conns = WorkerConnections(
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        dispatcher_pool_factory=factory,
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )

    with patch.object(asyncpg, "create_pool", AsyncMock(return_value=live)):
        async with open_worker_deps(_make_settings(), connections=conns) as deps:
            assert deps.dispatcher_pool is live
            assert schedule.interval == 60.0

            provider.lease_duration = 7200
            with patch.object(asyncpg, "create_pool", AsyncMock(return_value=below_floor)):
                reloaded, failed = await reload_credentials(deps, drain_timeout=0.05)

            assert failed == ["dispatcher"]
            assert "dispatcher" not in reloaded
            assert deps.dispatcher_pool is live
            assert below_floor.closed is True
            assert schedule.interval == 60.0


# ── reload_credentials: notify_conn ────────────────────────────────────


async def test_reload_swaps_notify_conn_via_factory() -> None:
    """reload_credentials replaces notify_conn via its factory."""
    settings = _make_settings(TASKQ_NOTIFY_ENABLED="false")
    old_notify = _FakeConn()
    new_notify = _FakeConn()
    notify_fakes = [old_notify, new_notify]

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn_factory=_make_conn_factory(notify_fakes),
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        assert deps.notify_conn is old_notify
        await reload_credentials(deps, drain_timeout=0.5)
        # notify_conn was swapped (via the factory - no listener running,
        # so the direct-swap fallback path is used)
        assert deps.notify_conn is new_notify
        # LISTEN was issued on the new connection
        assert any(sql.startswith("LISTEN") for sql in new_notify.executed)
        await _wait_until_closed(old_notify)

    # Old notify conn was drained
    assert old_notify.closed


# ── reload_credentials: leader_conn ────────────────────────────────────


async def test_reload_closes_leader_conn_for_watchdog_reopen() -> None:
    """reload_credentials closes leader_conn so the watchdog reopens it."""
    settings = _make_settings()
    old_leader = _FakeConn()
    new_leader = _FakeConn()
    leader_fakes = [old_leader, new_leader]

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=_make_conn_factory(leader_fakes),
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        assert deps.leader_conn is old_leader
        await reload_credentials(deps, drain_timeout=0.5)
        # leader_conn is set to None - the watchdog will reopen it
        assert deps.leader_conn is None
        await _wait_until_closed(old_leader)

    # Old leader conn was drained
    assert old_leader.closed


async def test_standalone_reload_closes_leader_outside_lock_while_reopen_survives() -> None:
    """The detached leader conn closes outside the lock; a reopen survives."""
    settings = _make_settings()
    old_leader = _GatedCloseConn()
    new_leader = _FakeConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=_make_conn_factory([old_leader, new_leader]),
    )

    async with open_worker_deps(settings, connections=conns) as deps:
        assert deps.leader_conn is old_leader
        reload_task = asyncio.create_task(reload_credentials(deps, drain_timeout=5.0))
        try:
            await wait_for(
                old_leader.close_entered,
                description="standalone leader close started",
            )
            assert deps.leader_conn is None
            async with asyncio.timeout(0.5):
                async with deps.leader_conn_lock:
                    pass

            clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
            leader = MaintenanceLeader(deps, new_uuid(), InMemoryBackend(clock=clock), clock=clock)
            reopened = await asyncio.wait_for(
                leader._open_leader_conn(),  # pyright: ignore[reportPrivateUsage]
                timeout=2.0,
            )
            assert reopened is new_leader
            assert deps.leader_conn is new_leader
            assert not reload_task.done()

            old_leader.release_close.set()
            reloaded, failed = await asyncio.wait_for(reload_task, timeout=5.0)
        finally:
            old_leader.release_close.set()
            if not reload_task.done():
                reload_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await reload_task

        assert (reloaded, failed) == (["leader_conn"], [])
        assert old_leader.closed is True
        assert old_leader.terminated is False
        assert deps.leader_conn is new_leader
        assert not new_leader.closed


async def test_cancelling_standalone_reload_close_terminates_detached_leader() -> None:
    """Cancellation of the standalone close terminates the already-detached conn."""
    settings = _make_settings()
    old_leader = _GatedCloseConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=_make_conn_factory([old_leader, _FakeConn()]),
    )

    async with open_worker_deps(settings, connections=conns) as deps:
        assert deps.leader_conn is old_leader
        reload_task = asyncio.create_task(reload_credentials(deps, drain_timeout=5.0))
        try:
            await wait_for(
                old_leader.close_entered,
                description="standalone leader close started",
            )
            reload_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reload_task
        finally:
            old_leader.release_close.set()
            if not reload_task.done():
                reload_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await reload_task

        assert deps.leader_conn is None
        assert old_leader.terminated is True
        assert old_leader.closed is True


async def test_reload_rechecks_leader_hook_after_waiting_for_connection_lock() -> None:
    """A hook registered during the lock wait must win over the stale fallback."""

    class _ContentionTrackingLock(asyncio.Lock):
        def __init__(self) -> None:
            super().__init__()
            self.waiter_parked = asyncio.Event()

        async def acquire(self) -> Literal[True]:
            if self.locked():
                self.waiter_parked.set()
            return await super().acquire()

    old_leader = _FakeConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),
        leader_conn_factory=_make_conn_factory([old_leader, _FakeConn()]),
    )

    async with open_worker_deps(_make_settings(), connections=conns) as deps:
        lock = _ContentionTrackingLock()
        deps.leader_conn_lock = lock
        hook_calls: list[tuple[float, float]] = []

        async def hook(
            *, drain_timeout: float, factory_timeout: float
        ) -> tuple[list[str], list[str]]:
            hook_calls.append((drain_timeout, factory_timeout))
            return [], []

        await lock.acquire()
        reload_task = asyncio.create_task(
            reload_credentials(deps, drain_timeout=0.5, factory_timeout=0.5)
        )
        try:
            try:
                await wait_for(
                    lock.waiter_parked,
                    description="standalone reload waiting for leader_conn_lock",
                )
                deps.leader_reload_fn = hook
            finally:
                lock.release()

            reloaded, failed = await asyncio.wait_for(reload_task, timeout=2.0)

            assert (reloaded, failed) == ([], [])
            assert hook_calls == [(0.5, 0.5)]
            assert deps.leader_conn is old_leader
            assert not old_leader.is_closed()
        finally:
            if not reload_task.done():
                reload_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await reload_task


@pytest.mark.parametrize(
    ("exit_kind", "reload_phase"),
    [
        ("shutdown", "during_resign"),
        ("startup_failure", "during_resign"),
        ("startup_failure", "before_resign"),
    ],
)
async def test_reload_during_leader_teardown_does_not_close_resigning_connection(
    monkeypatch: pytest.MonkeyPatch,
    exit_kind: str,
    reload_phase: str,
) -> None:
    """A reload already in flight must not close a connection still resigning."""
    settings = _make_settings()
    old_leader = _GatedResignConn()
    new_leader = _FakeConn()
    reload_build_started = asyncio.Event()
    release_reload_build = asyncio.Event()
    factory_builds = 0

    async def leader_factory() -> asyncpg.Connection:
        nonlocal factory_builds
        factory_builds += 1
        if factory_builds == 2 and reload_phase == "before_resign":
            reload_build_started.set()
            await release_reload_build.wait()
        return old_leader if factory_builds == 1 else new_leader  # type: ignore[return-value]

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=leader_factory,
    )

    async with open_worker_deps(settings, connections=conns) as deps:
        clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
        leader = MaintenanceLeader(deps, new_uuid(), InMemoryBackend(clock=clock), clock=clock)
        deps.lead(
            LeaderTerm(
                elected_at=datetime.now(UTC),
                trusted_until=asyncio.get_running_loop().time() + 60.0,
            )
        )

        shutdown = asyncio.Event()
        subscription_entered = asyncio.Event()
        release_subscription = asyncio.Event()
        if exit_kind == "shutdown":

            async def finish_election_immediately(_shutdown: asyncio.Event) -> None:
                return None

            monkeypatch.setattr(leader, "_election_loop", finish_election_immediately)
            shutdown.set()
        else:

            @contextlib.asynccontextmanager
            async def fail_wake_subscription() -> AsyncGenerator[None, None]:
                subscription_entered.set()
                await release_subscription.wait()
                raise RuntimeError("wake subscription failed")
                yield None

            monkeypatch.setattr(leader, "_leader_wake_subscription", fail_wake_subscription)

        reload_task: asyncio.Task[tuple[list[str], list[str]]] | None = None
        if reload_phase == "before_resign":
            run_task = asyncio.create_task(leader.run(shutdown))
            await wait_for(
                subscription_entered,
                description="leader startup waiting before its failure",
            )
            reload_task = asyncio.create_task(
                reload_credentials(deps, drain_timeout=0.5, factory_timeout=0.5)
            )
            await wait_for(
                reload_build_started,
                description="reload replacement build in flight",
            )
            release_subscription.set()
        else:
            release_subscription.set()
            run_task = asyncio.create_task(leader.run(shutdown))

        try:
            await wait_for(
                old_leader.resign_entered,
                description="leader teardown resign in flight",
            )
            if reload_task is None:
                reload_task = asyncio.create_task(
                    reload_credentials(deps, drain_timeout=0.5, factory_timeout=0.5)
                )
            release_reload_build.set()
            reloaded, failed = await asyncio.wait_for(reload_task, timeout=2.0)

            assert (reloaded, failed) == ([], [])
            assert deps.leader_conn is old_leader
            assert old_leader.close_calls == 0
            if reload_phase == "before_resign":
                assert new_leader.terminated is True
        finally:
            release_subscription.set()
            release_reload_build.set()
            old_leader.release_resign.set()
            if exit_kind == "startup_failure":
                with pytest.raises(RuntimeError, match="wake subscription failed"):
                    await asyncio.wait_for(run_task, timeout=2.0)
            else:
                await asyncio.wait_for(run_task, timeout=2.0)
            if reload_task is not None and not reload_task.done():
                reload_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await reload_task

        assert deps.leader_reload_fn is None


async def test_leader_reconnect_replaces_the_bootstrap_connections_lease() -> None:
    """Bootstrap and the election loop must record the same leader slot.

    Otherwise the closed bootstrap connection's short lease remains active
    beside every replacement and the capped cadence can never recover.
    """
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
    )
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=factory,
    )

    with patch.object(asyncpg, "connect", AsyncMock(side_effect=lambda **_: _FakeConn())):
        async with open_worker_deps(_make_settings(), connections=conns) as deps:
            assert schedule.interval == 60.0
            bootstrap_conn = deps.leader_conn
            assert bootstrap_conn is not None
            await bootstrap_conn.close()

            provider.lease_duration = 7200
            clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
            leader = MaintenanceLeader(deps, new_uuid(), InMemoryBackend(clock=clock), clock=clock)
            deps.leader_conn = await leader._open_leader_conn()  # pyright: ignore[reportPrivateUsage]  # Why: drive the election loop's real reconnect seam after the real bootstrap open.

            assert schedule.interval == 3600.0
            assert schedule.lease_duration == 7200


async def test_leader_reload_releases_the_closed_connections_lease() -> None:
    """Closing the election connection for reconnect must not leave its lease active.

    If the later reconnect cannot open a replacement, no election connection is in
    service to justify the old cadence.
    """
    schedule = ReloadSchedule(cap_by_lease=True)
    provider = LeaseProvider(lease_duration=120)
    factory = make_dedicated_conn_factory(
        "postgresql://fake:fake@fake:5432/fake", provider, reload_schedule=schedule
    )
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=factory,
    )

    with patch.object(asyncpg, "connect", AsyncMock(return_value=_FakeConn())):
        async with open_worker_deps(_make_settings(), connections=conns) as deps:
            assert schedule.interval == 60.0

            await reload_credentials(deps, drain_timeout=0.05)

            assert deps.leader_conn is None
            assert schedule.interval is None
            assert schedule.pins_pair is False


# ── reload_credentials: Redis ──────────────────────────────────────────


async def test_reload_swaps_redis_client() -> None:
    """reload_credentials replaces the Redis client via its factory."""
    settings = _make_settings()

    old_redis_aclosed = asyncio.Event()
    old_redis = MagicMock()
    old_redis.aclose = AsyncMock(side_effect=lambda: old_redis_aclosed.set())
    new_redis = MagicMock()
    new_redis.aclose = AsyncMock()
    redis_fakes = [old_redis, new_redis]
    idx = 0

    async def redis_factory() -> Any:
        nonlocal idx
        r = redis_fakes[idx]
        idx += 1
        return r

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
        redis_client_factory=redis_factory,
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        assert deps.redis_client is old_redis
        await reload_credentials(deps, drain_timeout=0.5)
        assert deps.redis_client is new_redis
        # Event-driven wait for the drain's aclose - bounded, never a
        # fixed sleep racing it under load.
        try:
            await asyncio.wait_for(old_redis_aclosed.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("the reload's background drain did not aclose the old client")

    # Old Redis was drained exactly once (by the reload's background drain)…
    old_redis.aclose.assert_awaited_once()
    # …and the live client - the one in use at shutdown - was closed by
    # teardown. Before the fix, teardown closed the already-drained startup
    # client and leaked the live one.
    new_redis.aclose.assert_awaited_once()


# ── reload_credentials: no factories ───────────────────────────────────


async def test_reload_noop_when_no_factories() -> None:
    """reload_credentials is a no-op when all resources are DSN-backed."""
    settings = _make_settings()
    # All DSN-backed - but we need to avoid real connections. Override all
    # PG roles with concrete fakes so no DSN fallback is attempted.
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        # No factories stored - reload is a no-op
        await reload_credentials(deps, drain_timeout=0.5)
        # Nothing changed
        assert deps.dispatcher_pool is conns.dispatcher_pool
        assert deps.notify_conn is conns.notify_conn


# ── reload_credentials: error handling ─────────────────────────────────


async def test_reload_raises_when_called_outside_open_worker_deps() -> None:
    """reload_credentials raises RuntimeError when deps._exit_stack is None."""
    settings = _make_settings()
    # Build a WorkerDeps manually (no open_worker_deps → no _exit_stack)
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    with pytest.raises(RuntimeError, match=r"deps\._exit_stack is None"):
        await reload_credentials(deps)


async def test_reload_raises_after_open_worker_deps_exits() -> None:
    """deps._exit_stack must be reset to None when the context exits -
    otherwise a late reload would register new pools on a dead stack and
    they would never be closed."""
    settings = _make_settings()
    pool = _FakePool("dp")
    conns = WorkerConnections(
        dispatcher_pool=pool,  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        pass
    with pytest.raises(RuntimeError, match=r"deps\._exit_stack is None"):
        await reload_credentials(deps)


# ── reload_credentials: return value ───────────────────────────────────


async def test_reload_returns_reloaded_and_failed_lists() -> None:
    """reload_credentials returns (reloaded, failed) so callers (the
    reload coordinator) can react to partial failures."""
    settings = _make_settings()
    old_worker = _FakePool("old-worker")
    new_worker = _FakePool("new-worker")

    async def failing_factory() -> asyncpg.Pool:
        raise RuntimeError("simulated credential-fetch failure")

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool_factory=_make_pool_factory([_FakePool("hb")]),
        worker_pool_factory=_make_pool_factory([old_worker, new_worker]),
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        deps.heartbeat_pool_factory = failing_factory  # type: ignore[assignment]
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)
        assert "worker" in reloaded
        assert "heartbeat" in failed
        assert "heartbeat" not in reloaded
        # Let the worker swap's background drain finish before teardown,
        # event-driven and bounded rather than a fixed sleep.
        await _wait_until_closed(old_worker)


# ── reload_credentials: notify_reconnect_fn ────────────────────────────


async def test_reload_prefers_notify_reconnect_fn_over_direct_swap() -> None:
    """When the listener has registered a reconnect closure, reload must
    use it (it re-registers LISTEN + callbacks) instead of swapping the
    connection directly."""
    settings = _make_settings()
    old_notify = _FakeConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn_factory=_make_conn_factory([old_notify, _FakeConn()]),
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        reconnect_fn = AsyncMock()
        deps.notify_reconnect_fn = reconnect_fn
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)

        reconnect_fn.assert_awaited_once()
        assert "notify_conn" in reloaded
        assert failed == []
        # Direct swap not performed - conn untouched, no LISTEN re-issued
        assert deps.notify_conn is old_notify


async def test_reload_skips_caller_owned_notify_conn() -> None:
    """A caller-owned notify_conn has no factory - reload must skip it
    cleanly (not record a spurious failure), even when a reconnect
    closure is registered."""
    settings = _make_settings()
    caller_notify = _FakeConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=caller_notify,  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        reconnect_fn = AsyncMock(side_effect=RuntimeError("no factory"))
        deps.notify_reconnect_fn = reconnect_fn
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)

        reconnect_fn.assert_not_awaited()
        assert "notify_conn" not in reloaded
        assert "notify_conn" not in failed
        assert deps.notify_conn is caller_notify


async def test_direct_notify_reload_honours_disabled_keepalive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A direct swap must not re-enable socket policy the operator disabled."""
    from taskq.worker import deps as deps_mod

    settings = _make_settings(TASKQ_PG_TCP_KEEPALIVE="false")
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn_factory=_make_conn_factory([_FakeConn(), _FakeConn()]),
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    applied: list[str] = []
    monkeypatch.setattr(
        deps_mod,
        "apply_keepalive_to_conn",
        lambda _conn, *, label: applied.append(label),
    )

    async with open_worker_deps(settings, connections=conns) as deps:
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)

    assert "notify_conn" in reloaded
    assert failed == []
    assert applied == []


async def test_reload_records_notify_factory_failure() -> None:
    """A failing notify factory is recorded in failed; other resources reload."""
    settings = _make_settings()
    old_notify = _FakeConn()

    async def failing_notify_factory() -> asyncpg.Connection:
        raise RuntimeError("simulated credential-fetch failure")

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool_factory=_make_pool_factory([_FakePool("wk-old"), _FakePool("wk-new")]),
        notify_conn_factory=_make_conn_factory([old_notify]),
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        deps.notify_conn_factory = failing_notify_factory  # type: ignore[assignment]
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)

        assert "notify_conn" in failed
        assert "worker" in reloaded
        # The old notify conn is still live (not drained)
        assert deps.notify_conn is old_notify
        assert not old_notify.closed


async def test_reload_closes_a_new_notify_conn_whose_listen_fails() -> None:
    """A rejected replacement must not accumulate beside the live listener."""
    old_notify = _FakeConn()

    class _ListenFailsConn(_FakeConn):
        async def execute(self, sql: str, *_args: object) -> str:
            raise RuntimeError("simulated LISTEN failure")

    new_notify = _ListenFailsConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn_factory=_make_conn_factory([old_notify, new_notify]),
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(_make_settings(), connections=conns) as deps:
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.05)

        assert "notify_conn" in failed
        assert "notify_conn" not in reloaded
        assert deps.notify_conn is old_notify
        assert not old_notify.closed
        assert new_notify.closed is True


async def test_reload_cancellation_closes_a_new_notify_conn_during_listen() -> None:
    """Cancellation during LISTEN gets the same rejected-connection cleanup."""
    old_notify = _FakeConn()
    listen_started = asyncio.Event()

    class _BlockingListenConn(_FakeConn):
        async def execute(self, sql: str, *_args: object) -> str:
            listen_started.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    new_notify = _BlockingListenConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn_factory=_make_conn_factory([old_notify, new_notify]),
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(_make_settings(), connections=conns) as deps:
        reload_task = asyncio.create_task(reload_credentials(deps, drain_timeout=0.05))
        await asyncio.wait_for(listen_started.wait(), timeout=1)
        reload_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reload_task

        assert deps.notify_conn is old_notify
        assert not old_notify.closed
        assert new_notify.closed is True


async def test_reload_records_redis_factory_failure() -> None:
    """A failing redis factory is recorded in failed; the old client stays."""
    settings = _make_settings()
    old_redis = MagicMock()
    old_redis.aclose = AsyncMock()

    async def redis_factory() -> Any:
        return old_redis

    async def failing_redis_factory() -> Any:
        raise RuntimeError("simulated credential-fetch failure")

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
        redis_client_factory=redis_factory,
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        deps.redis_client_factory = failing_redis_factory  # type: ignore[assignment]
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)

        assert "redis_client" in failed
        assert "redis_client" not in reloaded
        assert deps.redis_client is old_redis


async def test_reload_attributes_stalled_redis_provider_timeout() -> None:
    """When outer factory_timeout and inner acquisition_timeout are equal, a
    stalled Redis credential provider still logs the provider class and
    timeout budget while keeping the old Redis client serving."""
    import structlog.testing

    from taskq.auth import RedisCredential, make_redis_client_factory

    class _BlackHoledRedisProvider:
        def __init__(self) -> None:
            self.calls = 0

        async def get_redis_credential(self) -> RedisCredential:
            self.calls += 1
            if self.calls == 1:
                return RedisCredential(username="default", password="initial-token")
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    settings = _make_settings()
    provider = _BlackHoledRedisProvider()
    redis_factory = make_redis_client_factory(
        "rediss://fake-redis:6379/0",
        provider,
        acquisition_timeout=0.05,
    )
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
        redis_client_factory=redis_factory,
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        old_redis = deps.redis_client
        assert old_redis is not None
        with structlog.testing.capture_logs() as logs:
            reloaded, failed = await reload_credentials(
                deps, drain_timeout=0.5, factory_timeout=0.05
            )

        assert "redis_client" in failed
        assert "redis_client" not in reloaded
        assert deps.redis_client is old_redis

    failures = [
        e
        for e in logs
        if e.get("event") == "credential-reload-resource-failed"
        and e.get("resource") == "redis_client"
    ]
    assert len(failures) == 1
    assert failures[0]["timeout_s"] == 0.05
    assert failures[0]["provider"] == "_BlackHoledRedisProvider"
    assert "_BlackHoledRedisProvider" in failures[0]["error"]
    assert "0.05" in failures[0]["error"]


# ── reload_credentials: drain semantics ────────────────────────────────


async def test_reload_terminates_pool_when_drain_times_out() -> None:
    """A pool that never finishes close() within drain_timeout is
    terminated - checked-out connections must not keep old credentials
    alive indefinitely."""
    settings = _make_settings()
    stuck_pool = _FakePool("stuck")
    stuck_pool.close_wait.clear()  # close() blocks forever
    new_pool = _FakePool("new")

    conns = WorkerConnections(
        dispatcher_pool_factory=_make_pool_factory([stuck_pool, new_pool]),
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        await reload_credentials(deps, drain_timeout=0.05)
        assert deps.dispatcher_pool is new_pool
        # Event-driven, bounded wait for the background drain to hit the
        # drain timeout and terminate the stuck pool: the fake's
        # closed_event is set in terminate() exactly where the observable
        # flips, so this waits as long as the drain needs - never a fixed
        # sleep racing it under load.
        await _wait_until_closed(stuck_pool)
        assert stuck_pool.terminated


async def test_reload_awaited_leader_close_before_watchdog_reopen() -> None:
    """The old leader conn is closed before reload returns (bounded), so
    the advisory lock is released before the watchdog's re-election -
    avoiding a guaranteed first-attempt lock conflict."""
    settings = _make_settings()
    old_leader = _FakeConn()

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=_make_conn_factory([old_leader, _FakeConn()]),
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        await reload_credentials(deps, drain_timeout=0.5)
        assert deps.leader_conn is None
        # Closed synchronously by reload - not left to a background task
        assert old_leader.closed


async def test_reload_leader_close_does_not_null_concurrently_reopened_conn() -> None:
    """While reload awaits the old leader conn's close, the election
    watchdog can reopen via the factory and set deps.leader_conn to the
    NEW conn. Reload must not then null it - an orphaned lock-holding
    conn would block re-election until GC."""
    settings = _make_settings()
    old_leader = _FakeConn()
    new_leader = _FakeConn()
    close_gate = asyncio.Event()

    original_close = old_leader.close

    async def gated_close() -> None:
        await close_gate.wait()
        await original_close()

    old_leader.close = gated_close  # type: ignore[method-assign]  # Why: hold the close open so the watchdog interleaves mid-reload.

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=_make_conn_factory([old_leader, new_leader]),
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        reload_task = asyncio.create_task(reload_credentials(deps, drain_timeout=0.5))
        await asyncio.sleep(0)  # let reload reach the close await
        # Watchdog reopens concurrently while the close is in flight.
        deps.leader_conn = new_leader  # type: ignore[assignment]
        close_gate.set()
        await reload_task
        assert deps.leader_conn is new_leader  # not nulled by the stale write


# ── reload_credentials: concurrency + factory timeout ──────────────────


async def test_concurrent_reload_calls_are_serialized() -> None:
    """A second reload while one is in flight returns immediately without
    rebuilding anything - overlapping reloads would double-drain pools and
    leak the loser's replacements."""
    settings = _make_settings()
    gate = asyncio.Event()
    gate.set()  # allow the startup build through
    builds = 0

    async def gated_factory() -> asyncpg.Pool:
        nonlocal builds
        builds += 1
        await gate.wait()
        return _FakePool(f"pool-{builds}")  # type: ignore[return-value]

    conns = WorkerConnections(
        dispatcher_pool_factory=gated_factory,
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        gate.clear()  # block the reload phase below

        first = asyncio.create_task(reload_credentials(deps, drain_timeout=0.5))
        await asyncio.sleep(0)  # let the first reload acquire the lock
        second_result = await reload_credentials(deps, drain_timeout=0.5)
        assert second_result == ([], [])

        gate.set()
        await first
        assert builds == 2  # startup + exactly one reload build


async def test_reload_factory_timeout_marks_resource_failed() -> None:
    """A hung factory (e.g. unresponsive token endpoint) must not wedge
    the reload - after factory_timeout the resource is marked failed and
    the remaining resources still reload."""
    settings = _make_settings()

    async def hung_factory() -> asyncpg.Pool:
        await asyncio.sleep(60)
        raise AssertionError("unreachable")

    old_worker = _FakePool("wk-old")

    conns = WorkerConnections(
        dispatcher_pool_factory=_make_pool_factory([_FakePool("dp")]),
        heartbeat_pool_factory=_make_pool_factory([_FakePool("hb")]),
        worker_pool_factory=_make_pool_factory([old_worker, _FakePool("wk-new")]),
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        deps.dispatcher_pool_factory = hung_factory  # type: ignore[assignment]
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5, factory_timeout=0.05)
        assert "dispatcher" in failed
        assert "worker" in reloaded
        # Let the worker swap's background drain finish before teardown,
        # event-driven and bounded rather than a fixed sleep.
        await _wait_until_closed(old_worker)


# ── SIGHUP signal handler ──────────────────────────────────────────────


async def test_sighup_sets_reload_event() -> None:
    """The SIGHUP handler sets deps.reload_event."""
    import os
    import signal as _signal

    from taskq._ids import new_uuid
    from taskq.worker.shutdown import install_signal_handlers

    settings = _make_settings()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        loop = asyncio.get_running_loop()
        shutdown_event = asyncio.Event()
        escalate_event = asyncio.Event()
        install_signal_handlers(
            loop,
            deps,
            worker_id=new_uuid(),
            shutdown_event=shutdown_event,
            escalate_event=escalate_event,
            backend=MagicMock(),
            orchestrator_holder=[],
        )
        # Send SIGHUP to self. The handler is registered via
        # loop.add_signal_handler, so it runs as a callback on this loop -
        # awaiting the event it sets is the bounded, event-driven wait (a
        # fixed sleep here races signal delivery under load).
        os.kill(os.getpid(), _signal.SIGHUP)
        try:
            await asyncio.wait_for(deps.reload_event.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("the SIGHUP handler did not set deps.reload_event within 5.0s")
        assert deps.reload_event.is_set()

    # Clean up signal handlers
    for sig in (_signal.SIGTERM, _signal.SIGINT, _signal.SIGHUP):
        with contextlib.suppress(NotImplementedError):
            loop.remove_signal_handler(sig)


# ── Reload coordinator: Redis DI LoopScope refresh ─────────────────────


async def _bootstrap_loop_scope_with_redis(redis_client: object | None) -> Any:
    """Bootstrap a LoopScope with an optional LOOP-scope redis.asyncio.Redis value."""
    import redis.asyncio as redis_async

    from taskq._di.registry import ProviderRegistry
    from taskq._di.scope import Scope
    from taskq._di.scopes import LoopScope, ProcessScope

    async def _stub_resolver(func: object, **kw: object) -> dict[str, object]:
        return {}

    registry = ProviderRegistry()
    if redis_client is not None:
        registry.register_value(redis_async.Redis, Scope.LOOP, redis_client)
    loop_scope = LoopScope(resolver=_stub_resolver)  # type: ignore[arg-type]
    await loop_scope.bootstrap(registry, ProcessScope(resolver=_stub_resolver))  # type: ignore[arg-type]
    return loop_scope


async def test_coordinator_refreshes_di_redis_client_after_reload() -> None:
    """After a Redis credential rotation, _reload_coordinator_loop refreshes
    loop_scope.get(redis.asyncio.Redis) when refresh_redis_client_di=True."""
    import redis.asyncio as redis_async
    import structlog.testing

    from taskq.worker._bootstrap import _reload_coordinator_loop

    settings = _make_settings()
    old_redis_aclosed = asyncio.Event()
    old_redis = MagicMock()
    old_redis.aclose = AsyncMock(side_effect=lambda: old_redis_aclosed.set())
    new_redis = MagicMock()
    new_redis.aclose = AsyncMock()
    redis_fakes = [old_redis, new_redis]
    idx = 0

    async def redis_factory() -> Any:
        nonlocal idx
        client = redis_fakes[idx]
        idx += 1
        return client

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
        redis_client_factory=redis_factory,
    )
    with structlog.testing.capture_logs() as logs:
        async with open_worker_deps(settings, connections=conns) as deps:
            loop_scope = await _bootstrap_loop_scope_with_redis(deps.redis_client)
            assert loop_scope.get(redis_async.Redis) is old_redis
            shutdown = asyncio.Event()
            task = asyncio.create_task(
                _reload_coordinator_loop(
                    deps,
                    shutdown,
                    loop_scope=loop_scope,
                    refresh_redis_client_di=True,
                )
            )
            try:
                deps.request_reload()
                await wait_for(
                    old_redis_aclosed,
                    timeout=5.0,
                    description="the reload's background drain closing old_redis",
                )
                assert deps.redis_client is new_redis
                assert loop_scope.get(redis_async.Redis) is new_redis
            finally:
                shutdown.set()
                await asyncio.wait_for(task, timeout=2.0)
                await loop_scope.shutdown()
            # LoopScope teardown must not close the value-registered client;
            # open_worker_deps remains the sole teardown owner.
            new_redis.aclose.assert_not_awaited()

    old_redis.aclose.assert_awaited_once()
    new_redis.aclose.assert_awaited_once()
    refreshed_events = [e for e in logs if e.get("event") == "di-redis-client-refreshed"]
    assert len(refreshed_events) == 1
    assert refreshed_events[0].get("log_level") == "info"
    assert set(refreshed_events[0].keys()) <= {"event", "log_level"}


async def test_coordinator_leaves_user_redis_di_provider_untouched_when_flag_off() -> None:
    """When the user registered their own redis.asyncio.Redis DI provider
    (refresh_redis_client_di=False), rotating deps.redis_client must not
    overwrite the LoopScope cache entry."""
    import redis.asyncio as redis_async

    from taskq.worker._bootstrap import _reload_coordinator_loop

    settings = _make_settings()
    old_redis_aclosed = asyncio.Event()
    old_redis = MagicMock()
    old_redis.aclose = AsyncMock(side_effect=lambda: old_redis_aclosed.set())
    new_redis = MagicMock()
    new_redis.aclose = AsyncMock()
    user_redis = MagicMock()
    redis_fakes = [old_redis, new_redis]
    idx = 0

    async def redis_factory() -> Any:
        nonlocal idx
        client = redis_fakes[idx]
        idx += 1
        return client

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
        redis_client_factory=redis_factory,
    )
    async with open_worker_deps(settings, connections=conns) as deps:
        loop_scope = await _bootstrap_loop_scope_with_redis(user_redis)
        shutdown = asyncio.Event()
        task = asyncio.create_task(
            _reload_coordinator_loop(
                deps,
                shutdown,
                loop_scope=loop_scope,
                refresh_redis_client_di=False,
            )
        )
        try:
            deps.request_reload()
            await wait_for(
                old_redis_aclosed,
                timeout=5.0,
                description="the reload's background drain closing old_redis",
            )
            assert deps.redis_client is new_redis
            assert loop_scope.get(redis_async.Redis) is user_redis
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=2.0)
            await loop_scope.shutdown()


async def test_coordinator_warns_when_redis_client_not_cached_in_loop_scope() -> None:
    """When refresh_redis_client_di=True but LoopScope has no cached Redis
    client, the coordinator logs di-redis-client-refresh-skipped and continues."""
    import structlog.testing

    from taskq.worker._bootstrap import _reload_coordinator_loop

    settings = _make_settings()
    old_redis_aclosed = asyncio.Event()
    old_redis = MagicMock()
    old_redis.aclose = AsyncMock(side_effect=lambda: old_redis_aclosed.set())
    new_redis = MagicMock()
    new_redis.aclose = AsyncMock()
    redis_fakes = [old_redis, new_redis]
    idx = 0

    async def redis_factory() -> Any:
        nonlocal idx
        client = redis_fakes[idx]
        idx += 1
        return client

    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=_FakeConn(),  # type: ignore[arg-type]
        redis_client_factory=redis_factory,
    )
    with structlog.testing.capture_logs() as logs:
        async with open_worker_deps(settings, connections=conns) as deps:
            loop_scope = await _bootstrap_loop_scope_with_redis(None)
            shutdown = asyncio.Event()
            task = asyncio.create_task(
                _reload_coordinator_loop(
                    deps,
                    shutdown,
                    loop_scope=loop_scope,
                    refresh_redis_client_di=True,
                )
            )
            try:
                deps.request_reload()
                await wait_for(
                    old_redis_aclosed,
                    timeout=5.0,
                    description="the reload's background drain closing old_redis",
                )
                assert deps.redis_client is new_redis
            finally:
                shutdown.set()
                await asyncio.wait_for(task, timeout=2.0)
                await loop_scope.shutdown()

    skipped = [e for e in logs if e.get("event") == "di-redis-client-refresh-skipped"]
    assert len(skipped) == 1
    assert skipped[0].get("log_level") == "warning"
    assert skipped[0].get("reason") == "not-cached"


# ── reload_credentials: leader rotation hook and connection drains ──────


async def test_reload_delegates_leader_connections_to_registered_hook() -> None:
    import structlog.testing

    settings = _make_settings()
    old_leader = _FakeConn()
    new_leader = _FakeConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn_factory=_make_conn_factory([old_leader, new_leader]),
    )
    calls: list[tuple[float, float]] = []

    async def hook(*, drain_timeout: float, factory_timeout: float) -> tuple[list[str], list[str]]:
        calls.append((drain_timeout, factory_timeout))
        return (["leader_conn", "cron_conn"], ["leader_monitor_conn"])

    async with open_worker_deps(settings, connections=conns) as deps:
        deps.leader_reload_fn = hook
        with structlog.testing.capture_logs() as logs:
            reloaded, failed = await reload_credentials(
                deps, drain_timeout=0.4, factory_timeout=0.3
            )

        assert calls == [(0.4, 0.3)]
        assert reloaded == ["leader_conn", "cron_conn"]
        assert failed == ["leader_monitor_conn"]
        assert deps.leader_conn is old_leader
        assert not old_leader.closed

    summary = [e for e in logs if e.get("event") == "credentials-reloaded"]
    assert len(summary) == 1
    assert summary[0]["resources"] == ["leader_conn", "cron_conn"]
    assert summary[0]["failed"] == ["leader_monitor_conn"]


async def test_reload_skips_leader_hook_for_caller_owned_leader_conn() -> None:
    settings = _make_settings()
    old_leader = _FakeConn()
    new_leader = _FakeConn()
    conns = WorkerConnections(
        dispatcher_pool=_FakePool("dp"),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool("hb"),  # type: ignore[arg-type]
        worker_pool=_FakePool("wk"),  # type: ignore[arg-type]
        notify_conn=_FakeConn(),  # type: ignore[arg-type]
        leader_conn=old_leader,  # type: ignore[arg-type]
    )
    called = False

    async def hook(*, drain_timeout: float, factory_timeout: float) -> tuple[list[str], list[str]]:
        nonlocal called
        called = True
        return (["leader_conn"], [])

    async with open_worker_deps(settings, connections=conns) as deps:
        deps.leader_conn_factory = _make_conn_factory([new_leader])
        deps.leader_reload_fn = hook
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.5)

        assert (reloaded, failed) == ([], [])
        assert not called
        assert deps.leader_conn is old_leader
        assert not old_leader.closed


async def test_drain_old_conn_waits_for_gate_holder_before_closing() -> None:
    from taskq.worker import deps as deps_mod

    gate = deps_mod.ReloadGate()
    conn = _FakeConn()
    holder_entered = asyncio.Event()
    release = asyncio.Event()

    async def hold() -> None:
        with gate.hold(conn):
            holder_entered.set()
            await release.wait()

    holder = asyncio.create_task(hold())
    try:
        await holder_entered.wait()
        deps_mod._drain_old_conn(conn, "leader", 0.5, gate=gate)  # pyright: ignore[reportPrivateUsage]
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not conn.closed
        release.set()
        await wait_for(conn.closed_event, timeout=5.0, description="old conn drain close")
        assert conn.closed and not conn.terminated
    finally:
        release.set()
        await holder


async def test_drain_old_conn_timeout_terminates_without_a_second_close_wait() -> None:
    import structlog.testing

    from taskq.worker import deps as deps_mod

    gate = deps_mod.ReloadGate()
    conn = _FakeConn()
    with gate.hold(conn), structlog.testing.capture_logs() as logs:
        deps_mod._drain_old_conn(conn, "cron_conn", 0.05, gate=gate)  # pyright: ignore[reportPrivateUsage]
        await _wait_until_closed(conn)

    assert conn.terminated
    timeouts = [e for e in logs if e.get("event") == "conn-drain-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["kind"] == "conn_drain_timeout"
    assert timeouts[0]["label"] == "cron_conn"
    assert timeouts[0]["drain_timeout"] == 0.05
    assert not any(e.get("event") == "conn-drain-timeout-terminating" for e in logs)


async def test_drain_old_conn_cancellation_terminates_captured_connection() -> None:
    from taskq.testing.assertions import wait_for_condition
    from taskq.worker import deps as deps_mod

    gate = deps_mod.ReloadGate()
    conn = _FakeConn()
    before = set(deps_mod._drain_tasks)  # pyright: ignore[reportPrivateUsage]  # Why: the background drain owns its task; capture it to exercise cancellation cleanup.
    with gate.hold(conn):
        deps_mod._drain_old_conn(conn, "leader_monitor_conn", 5.0, gate=gate)  # pyright: ignore[reportPrivateUsage]
        await wait_for_condition(
            lambda: len(deps_mod._drain_tasks - before) == 1,
            description="background drain task registered",
        )
        drain_task = next(iter(deps_mod._drain_tasks - before))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not drain_task.done()
        drain_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await drain_task

    assert conn.terminated
    assert conn.closed


async def test_drain_old_conn_cancelled_before_start_terminates_connection() -> None:
    from taskq.worker import deps as deps_mod

    class _FailCloseConn(_FakeConn):
        async def close(self) -> None:
            raise AssertionError("the cancelled drain body must not start")

    conn = _FailCloseConn()
    before = set(deps_mod._drain_tasks)  # pyright: ignore[reportPrivateUsage]  # Why: cancel the registered task before the event loop can start it.
    deps_mod._drain_old_conn(conn, "cron_conn", 5.0)  # pyright: ignore[reportPrivateUsage]
    drain_task = next(iter(deps_mod._drain_tasks - before))

    drain_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await drain_task

    await wait_for(conn.closed_event, timeout=5.0, description="cancelled drain termination")
    assert conn.terminated


async def test_reload_gate_hold_tracks_resource_identity_and_quiet() -> None:
    from taskq.worker import deps as deps_mod

    gate = deps_mod.ReloadGate()
    conn = _FakeConn()
    other = _FakeConn()
    with gate.hold(conn):
        waiter = asyncio.create_task(gate.await_quiet(conn, drain_timeout=1.0))
        await asyncio.sleep(0)
        assert not waiter.done()
        assert await gate.await_quiet(other, drain_timeout=0.0) is True
        assert await gate.await_quiet(conn, drain_timeout=0.0) is False
    assert await waiter is True
    assert await gate.await_quiet(conn, drain_timeout=0.0) is True

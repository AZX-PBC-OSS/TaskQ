"""`TaskQ` rotates a factory-built pool on its ReloadSchedule.

The client counterpart of the worker's reload coordinator: a pool built
through a credential provider that issues a username-bearing pair is
pinned to that pair, so the client rebuilds it - at ``reload_interval``
when given, otherwise at half the lease TTL the provider granted - as a
background task owned by the client. A token provider's pool has no lease
and is never rebuilt automatically.

The constructor is the sugar's other half: ``reload_schedule=`` is the exact
schedule its factory records leases on, and ``lifecycle_kwargs=`` is the
factory's per-build pool lifecycle hook. A build the client refuses (a floor
probe, Redis setup, a cancelled rotation) gives its lease back, and an explicit
``reload_credentials()`` that changes the cadence re-arms the timer.

A ``redis_factory`` / ``redis_provider`` client rotates on the same machinery:
open() publishes it only once its eager setup completes, a rotation swaps the
handle without touching the pool beside it, and the replaced clients drain
behind tracked tasks that ``close()`` joins. ``lazy_redis_open=True`` defers
that one eager step on the opening generation (the handle is published
uninitialized and connects on first use) while every rotation still initializes
its replacement before publication.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import socket
from collections.abc import AsyncGenerator, Awaitable, Callable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import pytest
import structlog.testing

from taskq import TaskQ
from taskq.auth import (
    PgCredential,
    RedisCredential,
    ReloadSchedule,
    make_pg_pool_factory,
    reload_schedule_of,
)
from taskq.connections import PoolLifecycleKwargs
from taskq.exceptions import ClientNotOpenError, UnsupportedPostgresVersionError
from taskq.testing.assertions import wait_for, wait_for_condition
from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM, pg_capability_checkout


class _LeaseProvider:
    def __init__(self, lease_duration: float | None, *, username: bool = True) -> None:
        self.calls = 0
        self.lease_duration = lease_duration
        self.username = username

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(
            password=f"pw-{self.calls}",
            username=f"v-{self.calls}" if self.username else None,
            lease_duration=self.lease_duration,
        )


class _FakePool:
    def __init__(self, *, server_version_num: int = SUITE_PG_SERVER_VERSION_NUM) -> None:
        self.closed = asyncio.Event()
        # The server this pool stands in front of, as the capability probe sees it.
        self.server_version_num = server_version_num

    def acquire(self, timeout: float | None = None) -> Any:
        # The open-time capability probe's one checkout (see
        # tests/_pg_capability_stub); no query runs on these pools.
        return pg_capability_checkout(self.server_version_num)

    async def close(self) -> None:
        self.closed.set()

    def terminate(self) -> None:
        self.closed.set()


def _pools(
    *,
    server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
    build_kwargs: list[dict[str, Any]] | None = None,
) -> tuple[list[_FakePool], AsyncMock]:
    """``asyncpg.create_pool`` stand-in, one fake pool per build.

    *server_version_num* below the supported floor makes every build stand in
    front of a server the client must refuse; *build_kwargs*, when given,
    collects each call's keyword arguments.
    """
    built: list[_FakePool] = []

    async def _create_pool(**kwargs: Any) -> _FakePool:
        if build_kwargs is not None:
            build_kwargs.append(kwargs)
        pool = _FakePool(server_version_num=server_version_num)
        built.append(pool)
        return pool

    return built, AsyncMock(side_effect=_create_pool)


class _ParkedProbePool(_FakePool):
    """A pool whose one capability checkout parks until the caller is cancelled.

    Signals *probe_entered* and then never returns, so a test can cut the
    open or the rotation while the floor probe is in flight.
    """

    def __init__(self, probe_entered: asyncio.Event) -> None:
        super().__init__()
        self._probe_entered = probe_entered

    def acquire(self, timeout: float | None = None) -> Any:
        entered = self._probe_entered

        @contextlib.asynccontextmanager
        async def _checkout() -> AsyncGenerator[Any]:
            entered.set()
            await asyncio.Event().wait()  # parked until the caller is cancelled
            yield pg_capability_checkout()

        return _checkout()


class _RedisClientDouble:
    """Factory-built Redis client double: eager initialize, bounded-close shaped.

    *initialize_gate*, when set, parks ``initialize()`` until the test releases
    it, so an open or rotation can be cut while Redis setup is in flight.
    """

    def __init__(self) -> None:
        self.initialize_entered = asyncio.Event()
        self.initialize_gate: asyncio.Event | None = None
        self.initialized = False
        self.close_calls = 0

    async def initialize(self) -> _RedisClientDouble:
        self.initialize_entered.set()
        if self.initialize_gate is not None:
            await self.initialize_gate.wait()
        self.initialized = True
        return self

    async def ping(self) -> bool:
        return True

    async def aclose(self) -> None:
        self.close_calls += 1


def _redis_factory(
    built: list[_RedisClientDouble],
) -> Callable[[], Awaitable[Any]]:
    """A Redis factory yielding one fresh double per build, recorded in *built*."""

    async def factory() -> Any:
        client = _RedisClientDouble()
        built.append(client)
        return client

    return factory


class _RedisCredentialProvider:
    """Redis credential-provider double, counting its fetches."""

    def __init__(self) -> None:
        self.calls = 0

    async def get_redis_credential(self) -> RedisCredential:
        self.calls += 1
        # Why commented: test fixture credential, never a real secret.
        return RedisCredential(username="cache-user", password="cache-token")


def _closed_loopback_port() -> int:
    """An ephemeral loopback port nothing listens on, bound then released."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


async def test_pg_provider_pool_is_rebuilt_at_half_the_granted_lease() -> None:
    """The pg_provider sugar: with no reload_interval the pool is rebuilt
    at half the lease TTL, the provider is asked once per build, and the
    backend follows the swap."""
    provider = _LeaseProvider(lease_duration=0.2)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        tq = TaskQ(dsn="postgresql://u:p@h/db", pg_provider=provider, schema="taskq")
        await tq.open()
        try:
            assert provider.calls == 1
            await wait_for(built[0].closed, timeout=5.0)
            assert provider.calls >= 2
            assert tq._pool is built[-1]  # pyright: ignore[reportPrivateUsage]  # Why: the swap is the observable; the public surface routes every query through it.
            assert tq._deps is not None and tq._deps.worker_pool is built[-1]  # pyright: ignore[reportPrivateUsage]  # Why: same.
        finally:
            await tq.close()
    armed = [e for e in logs if e["event"] == "client-credential-rotation-armed"]
    assert len(armed) == 1
    assert armed[0]["reload_interval"] == pytest.approx(0.1)
    assert armed[0]["derived_from_lease"] is True
    # close() cancelled the rotation: nothing rebuilds after it.
    calls_at_close = provider.calls
    await asyncio.sleep(0.25)
    assert provider.calls == calls_at_close
    assert built[-1].closed.is_set()


async def test_an_opaque_pool_factory_rotates_on_the_schedule_it_declares() -> None:
    """A factory built with make_pg_pool_factory and handed in as
    pool_factory carries its own schedule; the client adopts it."""
    provider = _LeaseProvider(lease_duration=0.2)
    factory = make_pg_pool_factory("postgresql://u:p@h/db", provider)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        async with TaskQ(pool_factory=factory, schema="taskq"):
            await wait_for(built[0].closed, timeout=5.0)
            assert provider.calls >= 2


async def test_explicit_reload_interval_overrides_the_lease() -> None:
    provider = _LeaseProvider(lease_duration=3600)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with TaskQ(
            dsn="postgresql://u:p@h/db", pg_provider=provider, schema="taskq", reload_interval=0.05
        ):
            await wait_for(built[0].closed, timeout=5.0)
    armed = [e for e in logs if e["event"] == "client-credential-rotation-armed"]
    assert armed[0]["reload_interval"] == 0.05
    assert armed[0]["derived_from_lease"] is False


async def test_a_token_provider_is_never_rebuilt_automatically() -> None:
    """A token credential (no username, no lease) refreshes per physical
    connection; no rotation task is started and the provider is asked only
    at open."""
    provider = _LeaseProvider(lease_duration=None, username=False)
    with patch("asyncpg.create_pool", new=AsyncMock(return_value=_FakePool())):
        async with TaskQ(dsn="postgresql://u:p@h/db", pg_provider=provider, schema="taskq") as tq:
            assert tq._reload_task is None  # pyright: ignore[reportPrivateUsage]  # Why: the absence of the task is the contract.
            await asyncio.sleep(0.05)
            assert provider.calls == 1


# ── Constructor wiring: the factory's schedule and lifecycle hooks ─
#
# ``TaskQ(pg_provider=...)`` is sugar over make_pg_pool_factory, so the
# client's cadence and the factory's lease ledger are ONE object: whatever
# the factory records is what the client reads, and the caller's own
# schedule and lifecycle hooks reach the factory verbatim.


def _declared_schedule(tq: TaskQ) -> ReloadSchedule | None:
    """The schedule the client's own factory declares."""
    return reload_schedule_of(tq._pool_factory)  # pyright: ignore[reportPrivateUsage]  # Why: the factory is what records leases; its declared schedule is the seam `taskq.auth.reload_schedule_of` reads by design.


async def test_a_caller_supplied_schedule_is_the_one_its_factory_records_on() -> None:
    """``reload_schedule=`` is shared with the factory rather than copied: a
    capped schedule stays capped, and the client's cadence reads the exact
    instance the factory records each lease on."""
    provider = _LeaseProvider(lease_duration=30.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    _built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        ) as tq:
            assert _declared_schedule(tq) is schedule
            # Half the granted lease, below the ceiling: only the shared
            # instance can report this cadence.
            assert schedule.interval == 15.0
            assert schedule.derived is True
    armed = [e for e in logs if e["event"] == "client-credential-rotation-armed"]
    assert armed[0]["reload_interval"] == 15.0


async def test_an_explicit_reload_interval_is_not_wrapped_in_a_second_schedule() -> None:
    """``reload_interval=`` builds one schedule on the factory and the client
    runs on it as-is: no composite schedule wrapping a second one for the same
    cadence."""
    provider = _LeaseProvider(lease_duration=3600.0)
    _built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_interval=60.0,
        )
        declared = _declared_schedule(tq)
        assert declared is not None
        assert declared.configured == 60.0
        assert declared.sources == ()
        assert tq._reload_schedule is declared  # pyright: ignore[reportPrivateUsage]  # Why: the identity of the cadence the client runs on is the contract.


async def test_a_conflicting_reload_interval_discards_a_declared_ceiling_and_warns() -> None:
    """An explicit ``reload_interval`` wins over a factory-declared capped
    schedule, and the client says so at construction: the wrapper runs on the
    interval alone - the lease the factory records no longer tightens it -
    while adopting the declared schedule without the conflict stays silent."""
    provider = _LeaseProvider(lease_duration=120.0)
    declared = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    factory = make_pg_pool_factory("postgresql://u:p@h/db", provider, reload_schedule=declared)
    _built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with TaskQ(pool_factory=factory, schema="taskq", reload_interval=600.0) as tq:
            runs_on = tq._reload_schedule  # pyright: ignore[reportPrivateUsage]  # Why: the cadence the client arms on is the contract.
            # The factory recorded its 120s lease: the declared schedule
            # still tightens to it, the client's wrapper does not.
            assert declared.interval == 60.0
    assert runs_on is not None
    assert runs_on is not declared
    assert runs_on.configured == 600.0
    assert runs_on.cap_by_lease is False
    assert runs_on.sources == (declared,)
    assert runs_on.interval == 600.0
    overridden = [e for e in logs if e["event"] == "pg-lease-cap-overridden"]
    assert len(overridden) == 1
    assert overridden[0]["role"] == "client"
    assert overridden[0]["reload_interval"] == 600.0
    assert overridden[0]["configured_interval"] == 3600.0
    armed = [e for e in logs if e["event"] == "client-credential-rotation-armed"]
    assert armed[0]["reload_interval"] == 600.0
    assert armed[0]["derived_from_lease"] is False
    # Without the conflict the declared schedule is adopted and nothing warns.
    with structlog.testing.capture_logs() as adopted:
        TaskQ(pool_factory=factory, schema="taskq")
    assert [e for e in adopted if e["event"] == "pg-lease-cap-overridden"] == []


async def test_caller_lifecycle_kwargs_are_invoked_once_per_pool_build() -> None:
    """A caller-supplied ``lifecycle_kwargs=`` reaches every build, so the
    idle-lifetime jitter is drawn per replacement pool instead of being frozen
    at construction."""
    provider = _LeaseProvider(lease_duration=None, username=False)
    build_kwargs: list[dict[str, Any]] = []
    _built, create_pool = _pools(build_kwargs=build_kwargs)
    draws: list[int] = []

    def lifecycle() -> PoolLifecycleKwargs:
        draws.append(len(draws))
        return PoolLifecycleKwargs(
            max_inactive_connection_lifetime=30.0 + draws[-1],
            max_queries=1000 + draws[-1],
            timeout=5.0,
        )

    with patch("asyncpg.create_pool", new=create_pool):
        async with TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            lifecycle_kwargs=lifecycle,
        ) as tq:
            await tq.reload_credentials()

    assert draws == [0, 1]
    assert [kwargs["max_inactive_connection_lifetime"] for kwargs in build_kwargs] == [30.0, 31.0]
    assert [kwargs["max_queries"] for kwargs in build_kwargs] == [1000, 1001]
    assert [kwargs["timeout"] for kwargs in build_kwargs] == [5.0, 5.0]


# ── A build the client refuses keeps the serving pool's lease ────────


async def test_open_rolls_back_the_lease_of_a_pool_the_floor_probe_refuses() -> None:
    """A pool open() must close carries no lease afterwards: the cadence it
    recorded describes a pool nothing serves, and a retried open would inherit
    it."""
    provider = _LeaseProvider(lease_duration=0.2)
    schedule = ReloadSchedule(cap_by_lease=True)
    built, create_pool = _pools(server_version_num=160000)
    tq = TaskQ(
        dsn="postgresql://u:p@h/db",
        pg_provider=provider,
        schema="taskq",
        reload_schedule=schedule,
    )
    with (
        patch("asyncpg.create_pool", new=create_pool),
        pytest.raises(UnsupportedPostgresVersionError),
    ):
        await tq.open()

    assert built[0].closed.is_set()
    assert schedule.lease_duration is None
    assert schedule.interval is None
    assert schedule.pins_pair is False


async def test_open_rolls_back_the_lease_when_redis_setup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Redis setup is the last fallible step before the client is published; a
    pool it abandons must not leave its lease capping the cadence."""
    pytest.importorskip("redis")
    import redis.asyncio as redis_async

    class _FailingRedis:
        async def initialize(self) -> None:
            raise RuntimeError("broker down")

        async def aclose(self) -> None:
            return None

    monkeypatch.setattr(redis_async, "from_url", lambda *_args, **_kwargs: _FailingRedis())
    provider = _LeaseProvider(lease_duration=0.2)
    schedule = ReloadSchedule(cap_by_lease=True)
    built, create_pool = _pools()
    tq = TaskQ(
        dsn="postgresql://u:p@h/db",
        pg_provider=provider,
        redis_url="redis://localhost:6379/0",
        schema="taskq",
        reload_schedule=schedule,
    )
    with (
        patch("asyncpg.create_pool", new=create_pool),
        pytest.raises(RuntimeError, match="broker down"),
    ):
        await tq.open()

    assert built[0].closed.is_set()
    assert schedule.interval is None


async def test_a_cancelled_open_rolls_back_the_lease_it_recorded() -> None:
    """Cancelling the open while the floor probe runs leaves nothing published:
    the built pool is closed and its lease is not left on the schedule."""
    probe_entered = asyncio.Event()
    provider = _LeaseProvider(lease_duration=0.2)
    schedule = ReloadSchedule(cap_by_lease=True)
    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        built.append(_ParkedProbePool(probe_entered))
        return built[-1]

    tq = TaskQ(
        dsn="postgresql://u:p@h/db",
        pg_provider=provider,
        schema="taskq",
        reload_schedule=schedule,
    )
    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=_create_pool)):
        open_task = asyncio.create_task(tq.open())
        await asyncio.wait_for(probe_entered.wait(), timeout=5.0)
        open_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await open_task

    assert built[0].closed.is_set()
    assert schedule.interval is None
    with pytest.raises(ClientNotOpenError):
        _ = tq.pg_pool


async def test_a_replacement_the_floor_probe_refuses_keeps_the_serving_lease() -> None:
    """A rotation whose replacement is refused (a failover target below the
    PostgreSQL floor) leaves the live pool serving AND its lease in effect: the
    refused pool's shorter grant must not tighten the cadence."""
    provider = _LeaseProvider(lease_duration=30.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    server_versions = iter([SUITE_PG_SERVER_VERSION_NUM, 160000])
    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        pool = _FakePool(server_version_num=next(server_versions))
        built.append(pool)
        return pool

    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=_create_pool)):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        try:
            assert schedule.interval == 15.0
            provider.lease_duration = 3.0
            with pytest.raises(UnsupportedPostgresVersionError):
                await tq.reload_credentials()

            assert built[1].closed.is_set()
            assert not built[0].closed.is_set()
            assert tq.pg_pool is built[0]
            assert schedule.interval == 15.0
        finally:
            await tq.close()


async def test_a_reload_cancelled_before_publication_keeps_the_serving_lease() -> None:
    """A rotation abandoned while its replacement is being probed publishes
    nothing: the replacement is closed, its lease is rolled back, and the live
    pool keeps serving on its own cadence."""
    provider = _LeaseProvider(lease_duration=30.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    probe_entered = asyncio.Event()
    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        built.append(_ParkedProbePool(probe_entered) if built else _FakePool())
        return built[-1]

    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=_create_pool)):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        reload_task: asyncio.Task[None] | None = None
        try:
            provider.lease_duration = 3.0
            reload_task = asyncio.create_task(tq.reload_credentials())
            await asyncio.wait_for(probe_entered.wait(), timeout=5.0)
            reload_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reload_task

            assert built[1].closed.is_set()
            assert not built[0].closed.is_set()
            assert tq.pg_pool is built[0]
            assert schedule.interval == 15.0
        finally:
            if reload_task is not None:
                await asyncio.gather(reload_task, return_exceptions=True)
            await tq.close()


async def test_cancelling_the_old_pool_drain_keeps_the_published_lease() -> None:
    """Publication ends the rollback window: a rotation cancelled while the
    replaced pool drains keeps the replacement live and its lease in effect."""
    provider = _LeaseProvider(lease_duration=30.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    drain_started = asyncio.Event()
    finish_drain = asyncio.Event()

    class _SlowClosePool(_FakePool):
        async def close(self) -> None:
            drain_started.set()
            await finish_drain.wait()
            self.closed.set()

    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        pool = _SlowClosePool() if not built else _FakePool()
        built.append(pool)
        return pool

    with patch("asyncpg.create_pool", new=AsyncMock(side_effect=_create_pool)):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        reload_task: asyncio.Task[None] | None = None
        try:
            provider.lease_duration = 4.0
            reload_task = asyncio.create_task(tq.reload_credentials())
            await asyncio.wait_for(drain_started.wait(), timeout=5.0)
            reload_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reload_task

            assert tq.pg_pool is built[1]
            assert not built[1].closed.is_set()
            assert schedule.interval == 2.0
        finally:
            finish_drain.set()
            if reload_task is not None:
                await asyncio.gather(reload_task, return_exceptions=True)
            await tq.close()


async def test_closing_a_client_releases_its_lease_from_a_shared_schedule() -> None:
    """A closed pool no longer bounds the cadence of other clients using its
    schedule: its entry is released, while the surviving pool's entry remains."""
    schedule = ReloadSchedule(cap_by_lease=True)
    first_provider = _LeaseProvider(lease_duration=30.0)
    second_provider = _LeaseProvider(lease_duration=60.0)
    _built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        first = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=first_provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        second = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=second_provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await first.open()
        await second.open()
        try:
            assert schedule.interval == 15.0

            await first.close()

            assert schedule.interval == 30.0
            assert second._reload_task is not None  # pyright: ignore[reportPrivateUsage]  # Why: the surviving client's rotation must remain armed.
        finally:
            await first.close()
            await second.close()

    assert schedule.interval is None


# ── Explicit reload: the rotation timer follows the new cadence ──────


async def test_an_explicit_reload_rearms_the_timer_at_a_tightened_lease() -> None:
    """A pool rebuilt on demand with a shorter lease must not wait out the
    interval the timer read before it: the next rebuild is due on the new one."""
    provider = _LeaseProvider(lease_duration=3600.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        try:
            assert schedule.interval == 1800.0
            armed = tq._reload_task  # pyright: ignore[reportPrivateUsage]  # Why: the timer that must be replaced is the contract.
            assert armed is not None

            provider.lease_duration = 0.2
            await tq.reload_credentials()

            assert schedule.interval == pytest.approx(0.1)
            assert tq._reload_task is not armed  # pyright: ignore[reportPrivateUsage]  # Why: the superseded timer is replaced, not left sleeping.
            assert armed.cancelled()
            # The replacement is rebuilt on the new cadence.
            await wait_for(built[1].closed, timeout=5.0)
        finally:
            await tq.close()
    calls_at_close = provider.calls
    await asyncio.sleep(0.25)
    assert provider.calls == calls_at_close


async def test_an_explicit_reload_relaxes_the_timer_at_a_recovered_lease() -> None:
    """A recovered (longer) lease relaxes the cadence: after an explicit
    rebuild the timer no longer fires on the superseded short interval."""
    provider = _LeaseProvider(lease_duration=0.2)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        async with TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        ) as tq:
            assert schedule.interval == pytest.approx(0.1)
            await wait_for(built[0].closed, timeout=5.0)

            provider.lease_duration = 3600.0
            await tq.reload_credentials()

            assert schedule.interval == 1800.0
            settled = len(built)
            await asyncio.sleep(0.3)
            assert len(built) == settled


async def test_an_explicit_reload_arms_the_timer_when_a_lease_appears() -> None:
    """A token-credential pool has no cadence to run; once an explicit rebuild
    is granted a lease, the rotation starts on it."""
    provider = _LeaseProvider(lease_duration=None, username=False)
    schedule = ReloadSchedule(cap_by_lease=True)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        async with TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        ) as tq:
            assert tq._reload_task is None  # pyright: ignore[reportPrivateUsage]  # Why: no lease, so no timer.

            provider.username = True
            provider.lease_duration = 0.2
            await tq.reload_credentials()

            assert schedule.interval == pytest.approx(0.1)
            assert tq._reload_task is not None  # pyright: ignore[reportPrivateUsage]  # Why: the activated cadence must have a timer.
            await wait_for(built[1].closed, timeout=5.0)


async def test_an_explicit_reload_stops_the_timer_when_the_lease_clears() -> None:
    """A rebuild that moves its factory onto a token credential clears the
    cadence: the armed timer is stopped rather than left firing on a lease the
    pool no longer serves."""
    provider = _LeaseProvider(lease_duration=0.2)
    schedule = ReloadSchedule(cap_by_lease=True)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        async with TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        ) as tq:
            await wait_for(built[0].closed, timeout=5.0)

            provider.username = False
            provider.lease_duration = None
            await tq.reload_credentials()

            assert schedule.interval is None
            assert tq._reload_task is None  # pyright: ignore[reportPrivateUsage]  # Why: a cleared cadence leaves no timer behind.
            settled = len(built)
            await asyncio.sleep(0.3)
            assert len(built) == settled


async def test_cancelling_an_explicit_reload_during_rearm_keeps_the_new_timer() -> None:
    """Cancellation after publication must not strand the live replacement
    without rotation: the old timer is superseded, and the new one still arms."""
    provider = _LeaseProvider(lease_duration=3600.0)
    schedule = ReloadSchedule(configured=7200.0, cap_by_lease=True)
    built, create_pool = _pools()

    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        previous_timer = tq._reload_task  # pyright: ignore[reportPrivateUsage]  # Why: replacement of the superseded timer is the lifecycle contract.
        assert previous_timer is not None
        provider.lease_duration = 60.0
        reload_task = asyncio.create_task(tq.reload_credentials())

        def _cancel_reloader(_task: asyncio.Task[None]) -> None:
            # The old timer has finished; the reloader is now suspended
            # reaping it after publishing the replacement.
            reload_task.cancel()

        previous_timer.add_done_callback(_cancel_reloader)
        try:
            with pytest.raises(asyncio.CancelledError):
                await reload_task

            assert tq.pg_pool is built[1]
            assert schedule.interval == 30.0
            replacement_timer = tq._reload_task  # pyright: ignore[reportPrivateUsage]  # Why: the published pool must retain a live timer after its caller is cancelled.
            assert replacement_timer is not None
            assert replacement_timer is not previous_timer
            assert not replacement_timer.done()
            assert built[0].closed.is_set(), (
                "cancelling re-arm must not strand the replaced pool before its drain starts"
            )
        finally:
            previous_timer.remove_done_callback(_cancel_reloader)
            await asyncio.gather(reload_task, previous_timer, return_exceptions=True)
            await tq.close()


async def test_a_scheduled_rebuild_keeps_the_rotation_running() -> None:
    """The rotation's own rebuild re-reads the cadence on its next wait; it
    must neither cancel nor replace itself while doing so."""
    provider = _LeaseProvider(lease_duration=0.2)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(dsn="postgresql://u:p@h/db", pg_provider=provider, schema="taskq")
        await tq.open()
        try:
            armed = tq._reload_task  # pyright: ignore[reportPrivateUsage]  # Why: the loop's own timer is the contract.
            assert armed is not None
            provider.lease_duration = 0.05
            await wait_for(built[0].closed, timeout=5.0)
            await wait_for(built[1].closed, timeout=5.0)
            assert tq._reload_task is armed  # pyright: ignore[reportPrivateUsage]  # Why: a self-cancelling timer would have stopped rotating here.
            assert not armed.done()
        finally:
            await tq.close()


async def test_close_stops_a_rotation_a_waiting_reload_rearmed() -> None:
    """``close()`` sweeps the timer before it takes the reload lock, so a reload
    already inside can re-arm it afterwards; the sweep under the lock must still
    leave no timer, because a leaked one retries a closed client forever."""
    provider = _LeaseProvider(lease_duration=30.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    build_started = asyncio.Event()
    finish_build = asyncio.Event()
    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        built.append(_FakePool())
        if len(built) == 2:
            build_started.set()
            await finish_build.wait()
        return built[-1]

    with (
        patch("asyncpg.create_pool", new=AsyncMock(side_effect=_create_pool)),
        structlog.testing.capture_logs() as logs,
    ):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        # The replacement the in-flight reload publishes tightens the cadence,
        # so it re-arms the timer close() has already swept.
        provider.lease_duration = 0.2
        reload_task = asyncio.create_task(tq.reload_credentials())
        await asyncio.wait_for(build_started.wait(), timeout=5.0)
        close_task = asyncio.create_task(tq.close())
        await asyncio.sleep(0)
        finish_build.set()
        await asyncio.gather(reload_task, close_task)

        assert tq._reload_task is None  # pyright: ignore[reportPrivateUsage]  # Why: a closed client owns no timer.
        await asyncio.sleep(0.3)
        assert tq._reload_task is None  # pyright: ignore[reportPrivateUsage]  # Why: same, after the re-armed interval would have fired.
    assert [e for e in logs if e["event"] == "credentials-reload-failed"] == []


async def test_scheduled_and_explicit_reloads_are_serialized() -> None:
    """A scheduled rotation and an explicit reload_credentials() racing
    would each build a pool and one would close the other's fresh one;
    they take turns instead, and every pool but the live one ends closed."""
    provider = _LeaseProvider(lease_duration=0.2)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        async with TaskQ(dsn="postgresql://u:p@h/db", pg_provider=provider, schema="taskq") as tq:
            await asyncio.gather(tq.reload_credentials(), tq.reload_credentials())
            await wait_for(built[0].closed, timeout=5.0)
            live = cast(object, tq._pool)  # pyright: ignore[reportPrivateUsage]  # Why: the live pool is the observable; cast because _FakePool has no overlap with asyncpg.Pool.
            assert isinstance(live, _FakePool)
            for pool in built:
                if pool is not live:
                    await wait_for(pool.closed, timeout=5.0)
            assert not live.closed.is_set()


async def test_close_finishes_the_old_pool_drain_when_cancelling_a_scheduled_reload() -> None:
    """Shutdown can cancel the scheduled rotator while its replaced pool is
    draining; cancellation must not strand that old pool open."""
    close_started = asyncio.Event()
    close_cancelled = asyncio.Event()
    finish_close = asyncio.Event()

    class _BlockingClosePool(_FakePool):
        async def close(self) -> None:
            close_started.set()
            try:
                await finish_close.wait()
            except asyncio.CancelledError:
                close_cancelled.set()
                raise
            self.closed.set()

    built: list[_FakePool] = []

    async def pool_factory() -> _FakePool:
        pool = _BlockingClosePool() if not built else _FakePool()
        built.append(pool)
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq", reload_interval=0.01)
    await tq.open()
    close_task: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(close_started.wait(), timeout=5.0)
        reload_task = tq._reload_task  # pyright: ignore[reportPrivateUsage]
        assert reload_task is not None
        close_task = asyncio.create_task(tq.close())
        await asyncio.wait_for(asyncio.gather(reload_task, return_exceptions=True), timeout=5.0)
        assert not close_cancelled.is_set()
        assert not close_task.done()
        finish_close.set()
        await asyncio.wait_for(close_task, timeout=5.0)

        assert len(built) == 2
        assert all(pool.closed.is_set() for pool in built)
    finally:
        finish_close.set()
        if close_task is not None:
            await asyncio.gather(close_task, return_exceptions=True)
        await tq.close()


async def test_close_waits_for_an_in_flight_reload_and_closes_the_replacement() -> None:
    """An explicit rebuild racing client shutdown must not publish a fresh pool
    after close has disposed of the old one."""
    built: list[_FakePool] = []
    rebuild_started = asyncio.Event()
    finish_rebuild = asyncio.Event()

    async def pool_factory() -> _FakePool:
        pool = _FakePool()
        built.append(pool)
        if len(built) == 2:
            rebuild_started.set()
            await finish_rebuild.wait()
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq")
    await tq.open()
    reload_task = asyncio.create_task(tq.reload_credentials())
    close_task: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(rebuild_started.wait(), timeout=5.0)
        close_task = asyncio.create_task(tq.close())
        finish_rebuild.set()

        await asyncio.gather(reload_task, close_task)

        assert len(built) == 2
        assert all(pool.closed.is_set() for pool in built)
        with pytest.raises(ClientNotOpenError):
            _ = tq.pg_pool
    finally:
        finish_rebuild.set()
        await asyncio.gather(reload_task, return_exceptions=True)
        if close_task is not None:
            await asyncio.gather(close_task, return_exceptions=True)
        await tq.close()


async def test_cancelled_close_shields_and_retains_in_flight_pool_drains() -> None:
    """Cancelling ``close()`` while it joins a replaced pool's drain must leave
    that bounded close running and tracked so a retried ``close()`` joins and
    finishes it instead of orphaning the old pool."""
    close_started = asyncio.Event()
    close_cancelled = asyncio.Event()
    finish_close = asyncio.Event()

    class _BlockingClosePool(_FakePool):
        async def close(self) -> None:
            close_started.set()
            try:
                await finish_close.wait()
            except asyncio.CancelledError:
                close_cancelled.set()
                raise
            self.closed.set()

    built: list[_FakePool] = []

    async def pool_factory() -> _FakePool:
        pool = _BlockingClosePool() if not built else _FakePool()
        built.append(pool)
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq", reload_interval=0.01)
    await tq.open()
    close_task: asyncio.Task[None] | None = None
    retry_close: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(close_started.wait(), timeout=5.0)
        reload_task = tq._reload_task  # pyright: ignore[reportPrivateUsage]
        assert reload_task is not None
        close_task = asyncio.create_task(tq.close())
        await asyncio.wait_for(asyncio.gather(reload_task, return_exceptions=True), timeout=5.0)
        # Allow close() to enter the drain join before cancelling it.
        await asyncio.sleep(0)
        assert not close_task.done()

        close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await close_task
        await asyncio.sleep(0)

        assert not close_cancelled.is_set(), (
            "cancelling close() cancelled the in-flight old-pool drain"
        )
        assert not built[0].closed.is_set()

        # A retried close() must still find and join the in-flight drain.
        retry_close = asyncio.create_task(tq.close())
        await asyncio.sleep(0)
        assert not retry_close.done(), "retried close() returned before the tracked drain finished"

        finish_close.set()
        await asyncio.wait_for(retry_close, timeout=5.0)
        assert all(pool.closed.is_set() for pool in built)
    finally:
        finish_close.set()
        for task in (close_task, retry_close):
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        await tq.close()


async def test_reload_racing_close_raises_client_not_open_without_rebuilding() -> None:
    """A reload that entered while the client was open, but loses the race to
    close(), re-checks state inside the lock and raises ``ClientNotOpenError``
    without invoking the pool factory again."""
    built: list[_FakePool] = []
    rebuild_started = asyncio.Event()
    finish_rebuild = asyncio.Event()
    close_started = asyncio.Event()
    finish_close = asyncio.Event()

    class _GatedClosePool(_FakePool):
        async def close(self) -> None:
            close_started.set()
            await finish_close.wait()
            self.closed.set()

    async def pool_factory() -> _FakePool:
        if len(built) == 0:
            pool: _FakePool = _FakePool()
            built.append(pool)
            return pool
        if len(built) == 1:
            pool = _GatedClosePool()
            built.append(pool)
            rebuild_started.set()
            await finish_rebuild.wait()
            return pool
        pool = _FakePool()
        built.append(pool)
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq")
    await tq.open()
    first_reload = asyncio.create_task(tq.reload_credentials())
    close_task: asyncio.Task[None] | None = None
    second_reload: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(rebuild_started.wait(), timeout=5.0)
        # Queue close() ahead of a second reload_credentials() while the client
        # is still open (so an out-of-lock open check would already have passed).
        close_task = asyncio.create_task(tq.close())
        await asyncio.sleep(0)
        second_reload = asyncio.create_task(tq.reload_credentials())
        await asyncio.sleep(0)

        finish_rebuild.set()
        await asyncio.wait_for(first_reload, timeout=5.0)
        await asyncio.wait_for(close_started.wait(), timeout=5.0)
        assert not close_task.done(), "close() must still be draining the current pool"
        with pytest.raises(ClientNotOpenError):
            await asyncio.wait_for(second_reload, timeout=5.0)

        finish_close.set()
        await asyncio.wait_for(close_task, timeout=5.0)

        assert len(built) == 2, "pool_factory must not run after close() detached the client"
        assert all(pool.closed.is_set() for pool in built)
    finally:
        finish_rebuild.set()
        finish_close.set()
        for task in (first_reload, close_task, second_reload):
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        await tq.close()


async def test_close_finishes_teardown_when_caller_has_prior_suppressed_cancellation() -> None:
    """A host task that suppressed an earlier cancellation retains a positive
    ``cancelling()`` count; ``close()`` must still reap the scheduled rotator
    and release the owned pool instead of aborting teardown."""
    built: list[_FakePool] = []

    async def factory() -> Any:
        pool = _FakePool()
        built.append(pool)
        return cast(Any, pool)

    async def host() -> tuple[int, bool]:
        me = asyncio.current_task()
        assert me is not None
        me.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(0)
        stale_count = me.cancelling()

        tq = TaskQ(pool_factory=factory, schema="taskq", reload_interval=0.01)
        await tq.open()
        await tq.close()
        with pytest.raises(ClientNotOpenError):
            _ = tq.pg_pool
        return stale_count, all(pool.closed.is_set() for pool in built)

    stale_count, pools_closed = await asyncio.create_task(host())
    assert stale_count == 1
    assert pools_closed is True


async def test_close_finishes_teardown_inside_cancellation_cleanup_handler() -> None:
    """Calling ``close()`` from an ``except asyncio.CancelledError`` cleanup
    block must finish releasing the owned pool and detach the client."""
    built: list[_FakePool] = []

    async def factory() -> Any:
        pool = _FakePool()
        built.append(pool)
        return cast(Any, pool)

    tq = TaskQ(pool_factory=factory, schema="taskq", reload_interval=0.01)
    await tq.open()
    cancelling_in_handler = 0
    close_completed = False
    parked = asyncio.Event()

    async def host() -> None:
        nonlocal cancelling_in_handler, close_completed
        try:
            parked.set()
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            me = asyncio.current_task()
            assert me is not None
            cancelling_in_handler = me.cancelling()
            await tq.close()
            close_completed = True
            raise

    host_task = asyncio.create_task(host())
    await asyncio.wait_for(parked.wait(), timeout=2.0)
    host_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(host_task, timeout=2.0)

    assert cancelling_in_handler == 1
    assert close_completed is True
    assert all(pool.closed.is_set() for pool in built)
    with pytest.raises(ClientNotOpenError):
        _ = tq.pg_pool


async def test_async_with_taskq_unwinds_and_closes_rotating_pool_on_cancellation() -> None:
    """Cancelling a task inside ``async with TaskQ(...)`` must run ``__aexit__``
    to completion, closing the rotating pool and allowing a clean reopen."""
    built: list[_FakePool] = []

    async def factory() -> Any:
        pool = _FakePool()
        built.append(pool)
        return cast(Any, pool)

    tq = TaskQ(pool_factory=factory, schema="taskq", reload_interval=0.01)
    parked = asyncio.Event()

    async def host() -> None:
        async with tq:
            parked.set()
            await asyncio.sleep(3600)

    host_task = asyncio.create_task(host())
    await asyncio.wait_for(parked.wait(), timeout=2.0)
    host_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(host_task, timeout=2.0)

    assert built and all(pool.closed.is_set() for pool in built)
    with pytest.raises(ClientNotOpenError):
        _ = tq.pg_pool
    # Detachment was complete: the client can open cleanly again.
    await tq.open()
    await tq.close()
    assert all(pool.closed.is_set() for pool in built)


def test_reload_interval_requires_a_factory() -> None:
    with pytest.raises(ValueError, match="reload_interval"):
        TaskQ(dsn="postgresql://u:p@h/db", schema="taskq", reload_interval=60)
    with pytest.raises(ValueError, match="reload_interval"):
        TaskQ(pool=object(), schema="taskq", reload_interval=60)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction.


@pytest.mark.parametrize(
    "interval",
    [True, False, math.nan, math.inf, -math.inf, 0, -1.0, "60", object()],
    ids=["true", "false", "nan", "inf", "-inf", "zero", "negative", "string", "object"],
)
def test_reload_interval_must_be_a_finite_positive_number(interval: object) -> None:
    """A cadence that cannot bound a timer is refused at the argument boundary,
    before any pool factory is built."""
    factory = AsyncMock()
    with (
        patch("taskq.auth.make_pg_pool_factory", new=factory),
        pytest.raises(ValueError, match="finite positive"),
    ):
        TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=_LeaseProvider(None),
            schema="taskq",
            reload_interval=cast(Any, interval),
        )
    factory.assert_not_called()


@pytest.mark.parametrize(
    "source",
    [
        {"dsn": "postgresql://u:p@h/db"},
        {"pool": object()},
        {"pool_factory": make_pg_pool_factory("postgresql://u:p@h/db", _LeaseProvider(None))},
    ],
    ids=["dsn", "pool", "pool_factory"],
)
def test_a_reload_schedule_requires_the_provider_sugar(source: dict[str, Any]) -> None:
    """An opaque factory declares its own schedule; only the sugar builds a
    factory this client could hand a schedule to."""
    with pytest.raises(ValueError, match="'reload_schedule' requires 'pg_provider'"):
        TaskQ(schema="taskq", reload_schedule=ReloadSchedule(configured=60.0), **source)


@pytest.mark.parametrize(
    "source",
    [
        {"dsn": "postgresql://u:p@h/db"},
        {"pool": object()},
        {"pool_factory": make_pg_pool_factory("postgresql://u:p@h/db", _LeaseProvider(None))},
    ],
    ids=["dsn", "pool", "pool_factory"],
)
def test_lifecycle_kwargs_requires_the_provider_sugar(source: dict[str, Any]) -> None:
    """An opaque factory owns its pool lifecycle knobs too."""
    with pytest.raises(ValueError, match="'lifecycle_kwargs' requires 'pg_provider'"):
        TaskQ(
            schema="taskq",
            lifecycle_kwargs=lambda: PoolLifecycleKwargs(
                max_inactive_connection_lifetime=30.0, max_queries=100, timeout=5.0
            ),
            **source,
        )


@pytest.mark.parametrize("not_a_schedule", [60.0, object(), True], ids=["float", "object", "bool"])
def test_a_reload_schedule_must_be_a_reload_schedule(not_a_schedule: object) -> None:
    with pytest.raises(TypeError, match=r"must be a taskq\.auth\.ReloadSchedule"):
        TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=_LeaseProvider(None),
            schema="taskq",
            reload_schedule=cast(Any, not_a_schedule),
        )


@pytest.mark.parametrize("not_callable", [{}, 60, "lifecycle"], ids=["mapping", "int", "str"])
def test_lifecycle_kwargs_must_be_a_callable(not_callable: object) -> None:
    with pytest.raises(TypeError, match="must be a zero-arg callable"):
        TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=_LeaseProvider(None),
            schema="taskq",
            lifecycle_kwargs=cast(Any, not_callable),
        )


def test_reload_interval_and_reload_schedule_are_mutually_exclusive() -> None:
    """The schedule carries its own configured interval; stating both leaves the
    effective cadence ambiguous."""
    with pytest.raises(ValueError, match="not both"):
        TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=_LeaseProvider(None),
            schema="taskq",
            reload_interval=60.0,
            reload_schedule=ReloadSchedule(configured=60.0),
        )


# ── Credential-backed Redis clients: ownership, open, rotation ────
#
# A ``redis_factory`` / ``redis_provider`` client is owned by TaskQ, not by
# JobsClient's exit stack: open() publishes it only once its eager setup is
# complete, every rotation replaces it without touching the pool beside it,
# and close() closes exactly the current generation once.


async def test_open_publishes_the_factory_redis_client_atomically() -> None:
    """While the factory client's eager ``initialize()`` is in flight the client
    is not open: ``redis_client`` and ``ping_redis()`` refuse rather than hand
    back a half-built generation, and the published handle is the factory's."""
    built: list[_RedisClientDouble] = []
    gate = asyncio.Event()

    async def factory() -> Any:
        client = _RedisClientDouble()
        client.initialize_gate = gate
        built.append(client)
        return client

    tq = TaskQ(pool=_FakePool(), redis_factory=factory, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool at open(); only the Redis lifecycle is under test.
    opening = asyncio.create_task(tq.open())
    try:
        await wait_for_condition(lambda: bool(built), description="the opening redis_factory call")
        await wait_for(built[0].initialize_entered, timeout=5.0, description="redis initialize")
        with pytest.raises(ClientNotOpenError):
            _ = tq.redis_client
        with pytest.raises(ClientNotOpenError):
            await tq.ping_redis()
        # Configuration, not open state: the constructor declared a factory.
        assert tq.redis_configured is True

        gate.set()
        await asyncio.wait_for(opening, timeout=5.0)
        assert tq.redis_client is built[0]
        assert built[0].initialized is True
        assert await tq.ping_redis() is True
    finally:
        gate.set()
        await asyncio.gather(opening, return_exceptions=True)
        await tq.close()
    assert built[0].close_calls == 1


@pytest.mark.fastapi
async def test_open_in_flight_resolve_live_redis_client_raises_until_published() -> None:
    """Admin state's ``resolve_live_redis_client`` refuses with
    ``AdminPoolUnavailableError`` while ``open()`` is awaiting Redis
    ``initialize()``, then returns the factory-built handle once open."""
    pytest.importorskip("fastapi")
    pytest.importorskip("jinja2")
    from taskq.web.admin import AdminPoolUnavailableError
    from taskq.web.admin._state import resolve_live_redis_client

    built: list[_RedisClientDouble] = []
    gate = asyncio.Event()

    async def factory() -> Any:
        client = _RedisClientDouble()
        client.initialize_gate = gate
        built.append(client)
        return client

    tq = TaskQ(pool=_FakePool(), redis_factory=factory, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool at open(); only the Redis lifecycle is under test.
    opening = asyncio.create_task(tq.open())
    try:
        await wait_for_condition(lambda: bool(built), description="the opening redis_factory call")
        await wait_for(built[0].initialize_entered, timeout=5.0, description="redis initialize")
        with pytest.raises(AdminPoolUnavailableError):
            resolve_live_redis_client(SimpleNamespace(taskq_client=tq))

        gate.set()
        await asyncio.wait_for(opening, timeout=5.0)
        assert resolve_live_redis_client(SimpleNamespace(taskq_client=tq)) is built[0]
    finally:
        gate.set()
        await asyncio.gather(opening, return_exceptions=True)
        await tq.close()
    assert built[0].close_calls == 1


async def test_open_publishes_a_static_url_redis_client_atomically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same window for a static ``redis_url=`` client: while its eager
    ``initialize()`` is in flight the client is not open, so an embedder probing
    ``redis_client`` / ``ping_redis()`` sees a refusal, never an unconfigured
    handle that looks like a PG-only deployment."""
    pytest.importorskip("redis")
    import redis.asyncio as redis_async

    client = _RedisClientDouble()
    gate = asyncio.Event()
    client.initialize_gate = gate
    monkeypatch.setattr(redis_async, "from_url", lambda *_args, **_kwargs: client)

    tq = TaskQ(
        pool=_FakePool(),  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool at open().
        redis_url="redis://localhost:6379/0",
        schema="taskq",
    )
    opening = asyncio.create_task(tq.open())
    try:
        await wait_for(client.initialize_entered, timeout=5.0, description="redis initialize")
        with pytest.raises(ClientNotOpenError):
            _ = tq.redis_client
        with pytest.raises(ClientNotOpenError):
            await tq.ping_redis()

        gate.set()
        await asyncio.wait_for(opening, timeout=5.0)
        assert tq.redis_client is client
        assert await tq.ping_redis() is True
    finally:
        gate.set()
        await asyncio.gather(opening, return_exceptions=True)
        await tq.close()


async def test_close_closes_the_factory_redis_client_exactly_once() -> None:
    built: list[_RedisClientDouble] = []
    tq = TaskQ(pool=_FakePool(), redis_factory=_redis_factory(built), schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    await tq.close()
    await tq.close()

    assert built[0].close_calls == 1
    # The constructor still declares Redis configuration after close().
    assert tq.redis_configured is True


@pytest.mark.parametrize("redis_source", ["factory", "static_url"], ids=["factory", "static_url"])
async def test_cancelled_close_retains_the_owned_redis_drain_for_retry(
    redis_source: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancelling shutdown must not cancel the current Redis client's only close.

    The detached handle stays owned by a tracked drain, which a retried close()
    joins instead of leaving the broker connections behind.
    """
    close_started = asyncio.Event()
    finish_close = asyncio.Event()
    close_cancelled = asyncio.Event()

    class _GatedCloseRedis(_RedisClientDouble):
        async def aclose(self) -> None:
            self.close_calls += 1
            close_started.set()
            try:
                await finish_close.wait()
            except asyncio.CancelledError:
                close_cancelled.set()
                raise

    client = _GatedCloseRedis()
    redis_kwargs: dict[str, Any]
    if redis_source == "factory":

        async def factory() -> Any:
            return client

        redis_kwargs = {"redis_factory": factory}
    else:
        pytest.importorskip("redis")
        import redis.asyncio as redis_async

        monkeypatch.setattr(redis_async, "from_url", lambda *_args, **_kwargs: client)
        redis_kwargs = {"redis_url": "redis://localhost:6379/0"}

    tq = TaskQ(pool=_FakePool(), schema="taskq", **redis_kwargs)  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool; only Redis teardown is under test.
    await tq.open()
    closing: asyncio.Task[None] | None = None
    retry: asyncio.Task[None] | None = None
    try:
        closing = asyncio.create_task(tq.close())
        await asyncio.wait_for(close_started.wait(), timeout=5.0)
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing

        assert not close_cancelled.is_set()
        retry = asyncio.create_task(tq.close())
        await asyncio.sleep(0)
        assert not retry.done(), "retried close() returned before the tracked Redis drain"

        finish_close.set()
        await asyncio.wait_for(retry, timeout=5.0)
        assert client.close_calls == 1
    finally:
        finish_close.set()
        for task in (closing, retry):
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        await tq.close()


async def test_cancelled_close_retains_the_current_pool_drain_for_retry() -> None:
    """The current owned pool gets the same cancellation-safe teardown as Redis."""
    close_started = asyncio.Event()
    finish_close = asyncio.Event()
    close_cancelled = asyncio.Event()

    class _GatedClosePool(_FakePool):
        def __init__(self) -> None:
            super().__init__()
            self.close_calls = 0

        async def close(self) -> None:
            self.close_calls += 1
            close_started.set()
            try:
                await finish_close.wait()
            except asyncio.CancelledError:
                close_cancelled.set()
                raise
            self.closed.set()

    pool = _GatedClosePool()

    async def pool_factory() -> _FakePool:
        return pool

    tq = TaskQ(pool_factory=pool_factory, schema="taskq")
    await tq.open()
    closing: asyncio.Task[None] | None = None
    retry: asyncio.Task[None] | None = None
    try:
        closing = asyncio.create_task(tq.close())
        await asyncio.wait_for(close_started.wait(), timeout=5.0)
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing

        assert not close_cancelled.is_set()
        retry = asyncio.create_task(tq.close())
        await asyncio.sleep(0)
        assert not retry.done(), "retried close() returned before the tracked pool drain"

        finish_close.set()
        await asyncio.wait_for(retry, timeout=5.0)
        assert pool.close_calls == 1
        assert pool.closed.is_set()
    finally:
        finish_close.set()
        for task in (closing, retry):
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        await tq.close()


async def test_reopening_builds_and_closes_a_fresh_factory_redis_client() -> None:
    """A closed client releases its generation, so a reopen builds a new one and
    every generation is closed exactly once."""
    built: list[_RedisClientDouble] = []
    tq = TaskQ(pool=_FakePool(), redis_factory=_redis_factory(built), schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    await tq.close()
    await tq.open()
    try:
        assert tq.redis_client is built[1]
    finally:
        await tq.close()

    assert [client.close_calls for client in built] == [1, 1]


async def test_close_never_closes_a_caller_owned_redis_client() -> None:
    caller_client = _RedisClientDouble()
    tq = TaskQ(pool=_FakePool(), redis_client=caller_client, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    await tq.close()

    assert caller_client.close_calls == 0


async def test_a_redis_only_rotation_never_closes_the_serving_pool() -> None:
    """Beside a DSN-built pool, a Redis rotation replaces only the Redis handle:
    the live pool keeps serving and is closed once, at close()."""
    built_clients: list[_RedisClientDouble] = []
    built_pools, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            redis_factory=_redis_factory(built_clients),
            schema="taskq",
        )
        await tq.open()
        pool = tq.pg_pool
        try:
            await tq.reload_credentials()

            assert tq.pg_pool is pool
            assert built_pools[0].closed.is_set() is False
            assert built_clients[0].close_calls == 1
            assert tq.redis_client is built_clients[1]
            assert await tq.ping_redis() is True
        finally:
            await tq.close()

    assert built_pools[0].closed.is_set()
    assert built_clients[1].close_calls == 1


async def test_a_combined_rotation_swaps_and_drains_both_resources() -> None:
    provider = _LeaseProvider(lease_duration=None)
    built_clients: list[_RedisClientDouble] = []
    built_pools, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            redis_factory=_redis_factory(built_clients),
            schema="taskq",
        )
        await tq.open()
        try:
            await tq.reload_credentials()

            assert tq.pg_pool is built_pools[1]
            assert built_pools[0].closed.is_set()
            assert tq._deps is not None and tq._deps.worker_pool is built_pools[1]  # pyright: ignore[reportPrivateUsage]  # Why: the backend's pool swap is the observable every query routes through.
            assert tq.redis_client is built_clients[1]
            assert built_clients[0].close_calls == 1
            assert await tq.ping_redis() is True
        finally:
            await tq.close()

    assert built_clients[1].close_calls == 1


async def test_combined_rotation_shields_concurrent_drains_and_close_joins_them() -> None:
    """Once a combined rotation publishes, cancelling its caller cannot cancel
    either retired resource's close. Both closes run concurrently, and client
    shutdown remains pending until both have finished.
    """
    old_pool_started = asyncio.Event()
    old_redis_started = asyncio.Event()
    finish_old_pool = asyncio.Event()
    finish_old_redis = asyncio.Event()
    old_pool_cancelled = asyncio.Event()
    old_redis_cancelled = asyncio.Event()

    class _GatedClosePool(_FakePool):
        async def close(self) -> None:
            old_pool_started.set()
            try:
                await finish_old_pool.wait()
            except asyncio.CancelledError:
                old_pool_cancelled.set()
                raise
            self.closed.set()

    class _GatedCloseRedis(_RedisClientDouble):
        async def aclose(self) -> None:
            self.close_calls += 1
            old_redis_started.set()
            try:
                await finish_old_redis.wait()
            except asyncio.CancelledError:
                old_redis_cancelled.set()
                raise

    built_pools: list[_FakePool] = []

    async def pool_factory() -> _FakePool:
        pool = _GatedClosePool() if not built_pools else _FakePool()
        built_pools.append(pool)
        return pool

    built_clients: list[_RedisClientDouble] = []

    async def redis_factory() -> Any:
        client = _GatedCloseRedis() if not built_clients else _RedisClientDouble()
        built_clients.append(client)
        return client

    tq = TaskQ(
        pool_factory=pool_factory,
        redis_factory=redis_factory,
        schema="taskq",
    )
    await tq.open()
    rotation: asyncio.Task[None] | None = None
    closing: asyncio.Task[None] | None = None
    try:
        rotation = asyncio.create_task(tq.reload_credentials())
        await asyncio.wait_for(old_pool_started.wait(), timeout=5.0)
        await asyncio.wait_for(old_redis_started.wait(), timeout=5.0)
        assert tq.pg_pool is built_pools[1]
        assert tq.redis_client is built_clients[1]

        rotation.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rotation
        assert not old_pool_cancelled.is_set()
        assert not old_redis_cancelled.is_set()

        closing = asyncio.create_task(tq.close())
        await wait_for_condition(
            lambda: built_pools[1].closed.is_set() and built_clients[1].close_calls == 1,
            description="close() releasing the published generation",
        )
        assert not closing.done(), "close() returned before the retired drains finished"

        finish_old_pool.set()
        finish_old_redis.set()
        await asyncio.wait_for(closing, timeout=5.0)
        assert built_pools[0].closed.is_set()
        assert built_clients[0].close_calls == 1
    finally:
        finish_old_pool.set()
        finish_old_redis.set()
        for task in (rotation, closing):
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        await tq.close()


async def test_a_pg_only_rotation_leaves_a_caller_owned_redis_client_alone() -> None:
    caller_client = _RedisClientDouble()
    provider = _LeaseProvider(lease_duration=None)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            redis_client=caller_client,
            schema="taskq",
        )
        await tq.open()
        try:
            await tq.reload_credentials()

            assert tq.pg_pool is built[1]
            assert tq.redis_client is caller_client
            assert caller_client.close_calls == 0
        finally:
            await tq.close()

    assert caller_client.close_calls == 0


async def test_a_pg_only_rotation_keeps_ownership_of_the_static_url_redis_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A static ``redis_url=`` client lives on JobsClient's exit stack; a pool
    rotation must neither close it nor lose track of it, and ``close()`` still
    closes it exactly once."""
    clients: list[_RedisClientDouble] = []

    def _from_url(*_args: Any, **_kwargs: Any) -> _RedisClientDouble:
        client = _RedisClientDouble()
        clients.append(client)
        return client

    pytest.importorskip("redis")
    import redis.asyncio as redis_async

    monkeypatch.setattr(redis_async, "from_url", _from_url)
    provider = _LeaseProvider(lease_duration=None)
    built, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            redis_url="redis://localhost:6379/0",
            schema="taskq",
        )
        await tq.open()
        try:
            static_client = tq.redis_client
            assert clients == [static_client]

            await tq.reload_credentials()

            assert tq.pg_pool is built[1]
            assert tq.redis_client is static_client
            assert clients[0].close_calls == 0
        finally:
            await tq.close()

    assert clients[0].close_calls == 1


async def test_a_failed_redis_rotation_keeps_the_serving_generation() -> None:
    built: list[_RedisClientDouble] = []
    calls = 0

    async def factory() -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("token endpoint unavailable")
        client = _RedisClientDouble()
        built.append(client)
        return client

    tq = TaskQ(pool=_FakePool(), redis_factory=factory, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    try:
        with pytest.raises(RuntimeError, match="token endpoint unavailable"):
            await tq.reload_credentials()

        assert tq.redis_client is built[0]
        assert built[0].close_calls == 0
    finally:
        await tq.close()

    assert built[0].close_calls == 1


async def test_a_refused_redis_replacement_rolls_back_the_provisional_generation() -> None:
    """A Redis replacement that fails its eager setup is the second stage of a
    combined rotation: the pool built first is drained with it, the serving
    generation (and its lease) is untouched, and reload_credentials() reports
    the failure."""
    provider = _LeaseProvider(lease_duration=30.0)
    schedule = ReloadSchedule(configured=3600.0, cap_by_lease=True)
    built_pools, create_pool = _pools()
    clients: list[_RedisClientDouble] = []
    calls = 0

    async def factory() -> Any:
        nonlocal calls
        calls += 1
        client = _RedisClientDouble()
        if calls == 2:

            async def _refuse() -> Any:
                raise RuntimeError("broker rejected the credential")

            client.initialize = _refuse  # type: ignore[method-assign]  # Why: the refused eager setup is the behaviour under test.
        clients.append(client)
        return client

    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=provider,
            redis_factory=factory,
            schema="taskq",
            reload_schedule=schedule,
        )
        await tq.open()
        try:
            serving_pool = tq.pg_pool
            provider.lease_duration = 3.0

            with pytest.raises(RuntimeError, match="broker rejected the credential"):
                await tq.reload_credentials()

            assert built_pools[1].closed.is_set()
            assert not built_pools[0].closed.is_set()
            assert tq.pg_pool is serving_pool
            assert tq.redis_client is clients[0]
            assert clients[1].close_calls == 1
            assert clients[0].close_calls == 0
            # The refused rotation's shorter grant was rolled back.
            assert schedule.interval == 15.0
        finally:
            await tq.close()


async def test_a_cancelled_redis_rotation_keeps_the_serving_generation() -> None:
    """Cancellation during the replacement's eager setup publishes nothing: the
    provisional client is closed, the live handle keeps serving, and a later
    close() closes the live generation once."""
    built: list[_RedisClientDouble] = []
    gate = asyncio.Event()
    calls = 0

    async def factory() -> Any:
        nonlocal calls
        calls += 1
        client = _RedisClientDouble()
        if calls == 2:
            client.initialize_gate = gate
        built.append(client)
        return client

    tq = TaskQ(pool=_FakePool(), redis_factory=factory, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    rotation: asyncio.Task[None] | None = None
    try:
        rotation = asyncio.create_task(tq.reload_credentials())
        await wait_for_condition(
            lambda: len(built) >= 2, description="the rotation redis_factory call"
        )
        await wait_for(built[1].initialize_entered, timeout=5.0, description="redis initialize")
        rotation.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rotation

        assert tq.redis_client is built[0]
        assert built[1].close_calls == 1
        assert built[0].close_calls == 0
    finally:
        gate.set()
        if rotation is not None:
            await asyncio.gather(rotation, return_exceptions=True)
        await tq.close()

    assert built[0].close_calls == 1


async def test_a_redis_only_reload_interval_rotates_and_close_stops_it() -> None:
    """A Redis-only client has no lease to derive a cadence from, so
    ``reload_interval`` is what arms the rotation; ``close()`` stops it."""
    built: list[_RedisClientDouble] = []
    with structlog.testing.capture_logs() as logs:
        async with TaskQ(
            pool=_FakePool(),  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
            redis_factory=_redis_factory(built),
            schema="taskq",
            reload_interval=0.05,
        ) as tq:
            await wait_for_condition(
                lambda: (
                    len(built) >= 2
                    and tq.redis_client is built[-1]
                    and all(client.close_calls == 1 for client in built[:-1])
                ),
                description="a scheduled Redis rotation and its retired client drain",
            )
            assert tq.redis_client is built[-1]
            assert built[0].close_calls == 1
            rotation_task = tq._reload_task  # pyright: ignore[reportPrivateUsage]  # Why: close() must reap this exact timer, not merely leave it dormant.

    armed = [entry for entry in logs if entry["event"] == "client-credential-rotation-armed"]
    assert [entry["reload_interval"] for entry in armed] == [0.05]
    assert rotation_task is not None
    assert rotation_task.done()
    # Every generation is closed exactly once: a factory client registered on
    # JobsClient's exit stack as well as owned here would be closed twice.
    assert [client.close_calls for client in built] == [1] * len(built)


async def test_close_never_closes_the_credential_providers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``pg_provider`` and ``redis_provider`` are caller-owned: ``close()``
    releases the resources built through them, never the providers themselves
    (their owner may share them with the rest of the application)."""
    from taskq import auth as auth_module

    class _ClosableLeaseProvider(_LeaseProvider):
        def __init__(self) -> None:
            super().__init__(lease_duration=None)
            self.close_calls = 0

        async def aclose(self) -> None:
            self.close_calls += 1

    class _ClosableRedisProvider:
        def __init__(self) -> None:
            self.close_calls = 0

        async def get_redis_credential(self) -> RedisCredential:
            # Why commented: test fixture credential, never a real secret.
            return RedisCredential(username="cache-user", password="cache-token")

        async def aclose(self) -> None:
            self.close_calls += 1

    built: list[_RedisClientDouble] = []

    def _make_factory(_url: str, _provider: Any, **_kwargs: Any) -> Any:
        return _redis_factory(built)

    monkeypatch.setattr(auth_module, "make_redis_client_factory", _make_factory)
    pg_provider = _ClosableLeaseProvider()
    redis_provider = _ClosableRedisProvider()
    _, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=pg_provider,
            redis_provider=redis_provider,
            redis_url="rediss://cache:6380/0",
            schema="taskq",
        )
        await tq.open()
        await tq.close()

    assert pg_provider.close_calls == 0
    assert redis_provider.close_calls == 0
    assert built[0].close_calls == 1


async def test_close_logs_jobs_client_teardown_failure_and_finishes_remaining_drains() -> None:
    """A failure out of ``JobsClient.close()`` is logged rather than silently
    absorbed by ``TaskQ.close()``, secrets in the error message are scrubbed,
    and the remaining owned pool/Redis drains still complete."""
    built_pools: list[_FakePool] = []
    built_redis: list[_RedisClientDouble] = []

    async def pool_factory() -> Any:
        pool = _FakePool()
        built_pools.append(pool)
        return cast(Any, pool)

    tq = TaskQ(
        pool_factory=pool_factory,
        redis_factory=_redis_factory(built_redis),
        schema="taskq",
    )
    await tq.open()
    inner_client = tq._client  # pyright: ignore[reportPrivateUsage]  # Why: registering a failing callback on the inner JobsClient exit stack exercises the real JobsClient.close() failure path.
    assert inner_client is not None

    async def _failing_exit_stack_callback() -> None:
        raise RuntimeError(
            "exit-stack teardown failed: postgresql://app:super-secret-password@db.internal/app"
        )

    inner_client._exit_stack.push_async_callback(_failing_exit_stack_callback)  # pyright: ignore[reportPrivateUsage]  # Why: forces JobsClient.close()'s exit stack to raise during TaskQ.close().

    with structlog.testing.capture_logs() as captured:
        await tq.close()

    errors = [entry for entry in captured if entry["event"] == "client-teardown-close-error"]
    assert len(errors) == 1
    assert errors[0]["log_level"] == "warning"
    assert errors[0]["error_type"] == "RuntimeError"
    assert "exit-stack teardown failed" in str(errors[0]["error"])
    assert "super-secret-password" not in str(errors[0]["error"])
    assert built_pools[0].closed.is_set()
    assert built_redis[0].close_calls == 1
    with pytest.raises(ClientNotOpenError):
        _ = tq.pg_pool


async def test_reload_credentials_refuses_a_fully_caller_owned_client() -> None:
    caller_client = _RedisClientDouble()
    tq = TaskQ(pool=_FakePool(), redis_client=caller_client, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    try:
        with pytest.raises(RuntimeError, match="requires 'pool_factory'"):
            await tq.reload_credentials()
        assert tq.redis_client is caller_client
    finally:
        await tq.close()


# ── Deferring the eager Redis open ────────────────────────────────────
#
# ``lazy_redis_open=True`` defers the one eager ``initialize()`` an owned Redis
# client would otherwise perform during ``open()``. The handle, its ownership,
# and its close accounting are unchanged; only the eager initialize() moves to
# first use. A rotation keeps initializing its replacement eagerly.


class _FailingInitializeRedis(_RedisClientDouble):
    """Factory-built Redis double whose eager initialize() reports a dead broker."""

    async def initialize(self) -> _RedisClientDouble:
        self.initialize_entered.set()
        raise ConnectionError("broker down")


async def test_the_default_open_initializes_the_factory_client_eagerly() -> None:
    """The default is unchanged: the factory client is initialized during
    open(), so a dead broker fails the open and unwinds the pool it built."""
    client = _FailingInitializeRedis()

    async def factory() -> Any:
        return client

    built_pools, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(dsn="postgresql://u:p@h/db", redis_factory=factory, schema="taskq")
        with pytest.raises(ConnectionError, match="broker down"):
            await tq.open()

    assert client.initialize_entered.is_set()
    assert client.close_calls == 1
    assert built_pools[0].closed.is_set()
    with pytest.raises(ClientNotOpenError):
        _ = tq.redis_client


@pytest.mark.parametrize(
    "redis_source",
    ["factory", "provider", "explicit_url", "settings_url"],
)
async def test_a_lazy_open_publishes_the_handle_without_initializing_it(
    redis_source: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every owned shape opens lazily: the handle is the one the producer
    returned, ``initialize()`` never ran, and close() releases it once."""
    built: list[_RedisClientDouble] = []
    factory = _redis_factory(built)
    redis_kwargs: dict[str, Any]

    if redis_source == "factory":
        redis_kwargs = {"redis_factory": factory}
    elif redis_source == "provider":
        from taskq import auth as auth_module

        monkeypatch.setattr(
            auth_module, "make_redis_client_factory", lambda *_args, **_kwargs: factory
        )
        redis_kwargs = {
            "redis_url": "rediss://cache:6380/0",
            "redis_provider": _RedisCredentialProvider(),
        }
    else:
        pytest.importorskip("redis.asyncio", reason="the [redis] extra")
        import redis.asyncio as redis_async

        client = _RedisClientDouble()
        built.append(client)
        monkeypatch.setattr(redis_async, "from_url", lambda *_args, **_kwargs: client)
        if redis_source == "explicit_url":
            redis_kwargs = {"redis_url": "redis://cache:6379/0"}
        else:
            redis_kwargs = {"settings": {"redis_url": "redis://settings:6379/0"}}

    tq = TaskQ(pool=_FakePool(), lazy_redis_open=True, schema="taskq", **redis_kwargs)  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool; only the Redis open is under test.
    await tq.open()
    try:
        assert tq.redis_configured is True
        assert tq.redis_client is built[0]
        assert built[0].initialized is False, "a lazy open must not initialize the handle"
        assert await tq.ping_redis() is True
    finally:
        await tq.close()

    assert [client.close_calls for client in built] == [1]


@pytest.mark.redis
async def test_a_lazy_provider_open_still_runs_the_credential_preflight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``redis_provider`` keeps its build-time credential preflight: only the
    broker round trip is deferred, never the provider check it protects."""
    pytest.importorskip("redis.asyncio", reason="the [redis] extra")
    import redis.asyncio as redis_async

    client = _RedisClientDouble()
    monkeypatch.setattr(redis_async.Redis, "from_url", classmethod(lambda _cls, *_a, **_kw: client))
    provider = _RedisCredentialProvider()

    tq = TaskQ(
        pool=_FakePool(),  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
        redis_url="rediss://cache:6380/0",
        redis_provider=provider,
        lazy_redis_open=True,
        schema="taskq",
    )
    await tq.open()
    try:
        assert provider.calls == 1, "one preflight per factory build"
        assert tq.redis_client is client
        assert client.initialized is False
    finally:
        await tq.close()

    assert client.close_calls == 1


@pytest.mark.redis
async def test_a_lazy_provider_preflight_failure_unwinds_pg_and_releases_the_provider() -> None:
    """The deferred step is the broker round trip, not the credential check: a
    provider that cannot issue a credential fails the lazy open, and an opted-in
    provider is still released after the pool it built for is drained."""
    pytest.importorskip("redis.asyncio", reason="the [redis] extra")

    class _FailingProvider(_RedisCredentialProvider):
        def __init__(self) -> None:
            super().__init__()
            self.close_calls = 0

        async def get_redis_credential(self) -> RedisCredential:
            self.calls += 1
            raise RuntimeError("credential issuer down")

        async def aclose(self) -> None:
            self.close_calls += 1

    provider = _FailingProvider()
    built_pools, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            redis_url="rediss://cache:6380/0",
            redis_provider=provider,
            close_redis_provider=True,
            lazy_redis_open=True,
            schema="taskq",
        )
        with pytest.raises(RuntimeError, match="credential issuer down"):
            await tq.open()

    assert provider.calls == 1
    assert provider.close_calls == 1, "an opted-in provider is released on the failed open"
    assert built_pools[0].closed.is_set()


@pytest.mark.parametrize("lazy_redis_open", [False, True], ids=["eager", "lazy"])
async def test_a_factory_returning_none_is_refused_before_adoption(
    lazy_redis_open: bool,
) -> None:
    """A factory that resolves to nothing must not be published as a configured
    handle; the refusal names the broken factory contract."""

    async def factory() -> Any:
        return None

    built_pools, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            redis_factory=factory,
            lazy_redis_open=lazy_redis_open,
            schema="taskq",
        )
        with pytest.raises(TypeError, match="redis_factory returned None"):
            await tq.open()

    assert built_pools[0].closed.is_set()
    with pytest.raises(ClientNotOpenError):
        _ = tq.redis_client


async def test_a_lazy_open_rolls_back_pg_when_the_factory_fails() -> None:
    """Deferring initialize() does not weaken the factory boundary: a failed
    build still unwinds the pool the open created."""

    async def factory() -> Any:
        raise RuntimeError("token endpoint down")

    built_pools, create_pool = _pools()
    with patch("asyncpg.create_pool", new=create_pool):
        tq = TaskQ(
            dsn="postgresql://u:p@h/db",
            redis_factory=factory,
            lazy_redis_open=True,
            schema="taskq",
        )
        with pytest.raises(RuntimeError, match="token endpoint down"):
            await tq.open()

    assert built_pools[0].closed.is_set()
    with pytest.raises(ClientNotOpenError):
        _ = tq.redis_client


async def test_a_rotation_from_a_lazily_opened_generation_is_still_eager() -> None:
    """A replacement is initialized before publication even though the serving
    generation was not: a failed replacement drains and leaves the lazy handle
    live, and a successful one publishes only an initialized handle."""
    built: list[_RedisClientDouble] = []
    fail_replacement = [False]

    class _ScriptedRedis(_RedisClientDouble):
        async def initialize(self) -> _RedisClientDouble:
            if fail_replacement[0]:
                self.initialize_entered.set()
                raise ConnectionError("replacement broker down")
            return await super().initialize()

    async def factory() -> Any:
        client = _ScriptedRedis()
        built.append(client)
        return client

    tq = TaskQ(pool=_FakePool(), redis_factory=factory, lazy_redis_open=True, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    try:
        assert built[0].initialized is False

        fail_replacement[0] = True
        with pytest.raises(ConnectionError, match="replacement broker down"):
            await tq.reload_credentials()
        assert tq.redis_client is built[0], "the serving generation stays live"
        assert built[0].close_calls == 0
        assert built[1].close_calls == 1, "the refused replacement is drained"

        fail_replacement[0] = False
        await tq.reload_credentials()
        assert tq.redis_client is built[2]
        assert built[2].initialized is True, "a rotation initializes its replacement eagerly"
        await wait_for_condition(
            lambda: built[0].close_calls == 1,
            description="the retired lazy generation's drain",
        )
    finally:
        await tq.close()

    assert [client.close_calls for client in built] == [1, 1, 1]


async def test_a_lazy_open_closes_without_first_use_and_reopens_a_fresh_generation() -> None:
    """An uninitialized handle closes cleanly, and a reopen builds and closes a
    fresh generation exactly once."""
    built: list[_RedisClientDouble] = []
    tq = TaskQ(
        pool=_FakePool(), redis_factory=_redis_factory(built), lazy_redis_open=True, schema="taskq"
    )  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    assert tq.redis_client is built[0]
    assert built[0].initialized is False
    await tq.close()

    await tq.open()
    try:
        assert tq.redis_client is built[1]
        assert built[1].initialized is False
    finally:
        await tq.close()

    assert [client.close_calls for client in built] == [1, 1]


async def test_a_lazy_client_retries_first_use_on_the_same_handle() -> None:
    """First use is where a lazy open discovers a dead broker: the probe
    propagates the driver error and the next attempt reuses the same handle,
    uninitialized or not, without closing or replacing it."""

    class _FlakyPingRedis(_RedisClientDouble):
        def __init__(self) -> None:
            super().__init__()
            self.ping_calls = 0

        async def ping(self) -> bool:
            self.ping_calls += 1
            if self.ping_calls == 1:
                raise ConnectionError("broker unreachable")
            return True

    client = _FlakyPingRedis()

    async def factory() -> Any:
        return client

    tq = TaskQ(pool=_FakePool(), redis_factory=factory, lazy_redis_open=True, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    await tq.open()
    try:
        with pytest.raises(ConnectionError, match="broker unreachable"):
            await tq.ping_redis()
        assert client.initialized is False
        assert tq.redis_client is client
        assert client.close_calls == 0

        assert await tq.ping_redis() is True
        assert tq.redis_client is client
    finally:
        await tq.close()

    assert client.close_calls == 1


@pytest.mark.redis
async def test_a_real_single_connection_client_opens_lazily_against_a_closed_port() -> None:
    """The redis-py shape whose ``initialize()`` really dials: against a closed
    loopback port the default open fails, the lazy open publishes the handle
    without connecting, first use reports the outage, and closing the never
    connected handle is clean."""
    redis_async = pytest.importorskip("redis.asyncio", reason="the [redis] extra")
    from redis.exceptions import ConnectionError as RedisConnectionError

    url = f"redis://127.0.0.1:{_closed_loopback_port()}/0"

    async def factory() -> Any:
        return redis_async.Redis.from_url(url, single_connection_client=True)

    eager = TaskQ(pool=_FakePool(), redis_factory=factory, schema="taskq")  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.
    with pytest.raises(RedisConnectionError):
        await eager.open()
    await eager.close()

    lazy = TaskQ(pool=_FakePool(), redis_factory=factory, lazy_redis_open=True, schema="taskq")  # type: ignore[arg-type]  # same convention
    await lazy.open()
    try:
        assert lazy.redis_configured is True
        with pytest.raises(RedisConnectionError):
            await lazy.ping_redis()
    finally:
        await lazy.close()


# ── Client live resource accessors ────────────────────────────────────
#
# TaskQ.schema / pg_pool / redis_client: the read-only surface a host
# embedder (the admin state resolver) composes from. schema is
# configuration, readable before open(); pg_pool and redis_client are
# lifecycle-guarded and hand out the live resource, so rotation is
# observable through them.


class TestClientAccessors:
    """TaskQ's read-only live resource accessors across the open lifecycle."""

    def _client(self, **kwargs: object) -> TaskQ:
        # A caller-owned pool: open() runs against it (its one checkout
        # serves the capability probe) and close() leaves it alone.
        kwargs.setdefault("schema", "taskq")
        if "pool" not in kwargs:
            kwargs["pool"] = _FakePool()
        return TaskQ(**kwargs)  # type: ignore[arg-type]  # Why: any object stands in for a caller-owned pool at construction, the established convention.

    async def test_schema_is_readable_before_open_while_open_and_after_close(self) -> None:
        tq = self._client(schema="embedder_schema")
        assert tq.schema == "embedder_schema"
        await tq.open()
        try:
            assert tq.schema == "embedder_schema"
        finally:
            await tq.close()
        assert tq.schema == "embedder_schema"

    async def test_pg_pool_returns_the_caller_supplied_pool_and_is_lifecycle_guarded(self) -> None:
        supplied = _FakePool()
        tq = self._client(pool=supplied)
        with pytest.raises(ClientNotOpenError) as before_open:
            _ = tq.pg_pool
        # Backwards compatibility: the narrow error is still a RuntimeError,
        # what every existing caller catches.
        assert isinstance(before_open.value, RuntimeError)
        await tq.open()
        try:
            assert tq.pg_pool is supplied
        finally:
            await tq.close()
        with pytest.raises(ClientNotOpenError):
            _ = tq.pg_pool

    async def test_pg_pool_returns_the_replacement_pool_after_rotation(self) -> None:
        provider = _LeaseProvider(lease_duration=None)
        built, create_pool = _pools()
        with patch("asyncpg.create_pool", new=create_pool):
            tq = TaskQ(dsn="postgresql://u:p@h/db", pg_provider=provider, schema="taskq")
            await tq.open()
            try:
                first = tq.pg_pool
                await tq.reload_credentials()

                assert len(built) == 2
                assert built[0].closed.is_set()
                assert tq.pg_pool is built[1]
                assert tq.pg_pool is not first
            finally:
                await tq.close()

    async def test_redis_client_serves_the_caller_supplied_client_and_is_lifecycle_guarded(
        self,
    ) -> None:
        supplied = object()
        tq = self._client(redis_client=supplied)
        with pytest.raises(ClientNotOpenError):
            _ = tq.redis_client
        await tq.open()
        try:
            assert tq.redis_client is supplied
        finally:
            await tq.close()
        with pytest.raises(ClientNotOpenError):
            _ = tq.redis_client

    async def test_redis_client_is_none_when_redis_is_unconfigured(self) -> None:
        tq = self._client()
        await tq.open()
        try:
            assert tq.redis_client is None
        finally:
            await tq.close()

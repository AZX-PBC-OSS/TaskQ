"""`TaskQ` rotates a factory-built pool on its ReloadSchedule.

The client counterpart of the worker's reload coordinator: a pool built
through a credential provider that issues a username-bearing pair is
pinned to that pair, so the client rebuilds it - at ``reload_interval``
when given, otherwise at half the lease TTL the provider granted - as a
background task owned by the client. A token provider's pool has no lease
and is never rebuilt automatically.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import pytest
import structlog.testing

from taskq import TaskQ
from taskq.auth import PgCredential, make_pg_pool_factory
from taskq.exceptions import ClientNotOpenError
from taskq.testing.assertions import wait_for
from tests._pg_capability_stub import pg_capability_checkout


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
    def __init__(self) -> None:
        self.closed = asyncio.Event()

    def acquire(self, timeout: float | None = None) -> Any:
        # The open-time capability probe's one checkout (see
        # tests/_pg_capability_stub); no query runs on these pools.
        return pg_capability_checkout()

    async def close(self) -> None:
        self.closed.set()

    def terminate(self) -> None:
        self.closed.set()


def _pools() -> tuple[list[_FakePool], AsyncMock]:
    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        pool = _FakePool()
        built.append(pool)
        return pool

    return built, AsyncMock(side_effect=_create_pool)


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


async def test_reload_waiting_behind_close_raises_client_not_open_without_rebuilding() -> None:
    """When ``close()`` wins the reload lock ahead of a concurrent
    ``reload_credentials()`` that entered while the client was still open, the
    waiting reload must re-check client state inside the lock and raise
    ``ClientNotOpenError`` without invoking the pool factory again."""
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
        assert not second_reload.done(), "reload must wait on the reload lock behind close()"

        finish_close.set()
        await asyncio.wait_for(close_task, timeout=5.0)
        with pytest.raises(ClientNotOpenError):
            await asyncio.wait_for(second_reload, timeout=5.0)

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


def test_reload_interval_must_be_positive() -> None:
    with pytest.raises(ValueError, match="positive"):
        TaskQ(
            dsn="postgresql://u:p@h/db",
            pg_provider=_LeaseProvider(None),
            schema="taskq",
            reload_interval=0,
        )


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

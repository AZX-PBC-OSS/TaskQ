"""Delegated credential-provider teardown on ``TaskQ``.

``close_pg_provider`` / ``close_redis_provider`` hand a provider's teardown to
the client: strict constructor validation, identity-based deduplication,
callable ``aclose`` / ``close`` dispatch with off-loop sync execution, a strict
two-phase close (every current and retired resource drains before any provider
release starts), failed/cancelled ``open()`` cleanup, and single-lifecycle
reopen refusal.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
import structlog.testing
from dotenvmodel import DotEnvModelError

from taskq import TaskQ
from taskq.auth import PgCredential, RedisCredential
from taskq.exceptions import UnsupportedPostgresVersionError
from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM, pg_capability_checkout

_DSN = "postgresql://u:p@h/db"
_REDIS_URL = "redis://localhost:6379/0"


class _LifecycleProvider:
    """Dual PG/Redis provider whose async ``aclose`` is observable and hookable."""

    def __init__(
        self,
        role: str = "pg",
        *,
        events: list[str] | None = None,
        on_close: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.role = role
        self.events = events
        self.on_close = on_close
        self.close_calls = 0
        self.close_entered = asyncio.Event()

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="provider-token")

    async def get_redis_credential(self) -> RedisCredential:
        return RedisCredential(username="cache-user", password="cache-token")

    async def aclose(self) -> None:
        self.close_calls += 1
        if self.events is not None:
            self.events.append(f"provider:{self.role}")
        self.close_entered.set()
        if self.on_close is not None:
            await self.on_close()


class _EqualUnhashableProvider(_LifecycleProvider):
    """Equal by value and unhashable, like a plain ``@dataclass(eq=True)``."""

    __hash__ = None  # type: ignore[assignment]  # Why: unhashable identity-dedup case under test.

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _EqualUnhashableProvider)


class _PoolDouble:
    """Fake ``asyncpg.Pool`` with composable recording, close gating, and probe parking."""

    def __init__(
        self,
        *,
        events: list[str] | None = None,
        name: str = "pool",
        close_gate: asyncio.Event | None = None,
        probe_entered: asyncio.Event | None = None,
        server_version_num: int = SUITE_PG_SERVER_VERSION_NUM,
    ) -> None:
        self._events = events
        self._name = name
        self._close_gate = close_gate
        self._probe_entered = probe_entered
        self.server_version_num = server_version_num
        self.close_entered = asyncio.Event()
        self.closed = asyncio.Event()

    def acquire(self, timeout: float | None = None) -> Any:
        entered = self._probe_entered
        if entered is None:
            return pg_capability_checkout(self.server_version_num)

        @contextlib.asynccontextmanager
        async def _parked_checkout() -> AsyncGenerator[Any]:
            entered.set()
            await asyncio.Event().wait()
            yield pg_capability_checkout(self.server_version_num)

        return _parked_checkout()

    async def close(self) -> None:
        if self._events is not None:
            self._events.append(self._name)
        self.close_entered.set()
        if self._close_gate is not None:
            await self._close_gate.wait()
        if self._events is not None:
            self._events.append(f"{self._name}:closed")
        self.closed.set()

    def terminate(self) -> None:
        self.closed.set()


class _RedisDouble:
    """Fake Redis client with composable recording, close gating, and init failure."""

    def __init__(
        self,
        *,
        events: list[str] | None = None,
        name: str = "redis",
        close_gate: asyncio.Event | None = None,
        init_error: Exception | None = None,
    ) -> None:
        self._events = events
        self._name = name
        self._close_gate = close_gate
        self._init_error = init_error
        self.initialized = False
        self.close_calls = 0
        self.close_entered = asyncio.Event()
        self.closed = asyncio.Event()

    async def initialize(self) -> _RedisDouble:
        if self._init_error is not None:
            raise self._init_error
        self.initialized = True
        return self

    async def ping(self) -> bool:
        return True

    async def aclose(self) -> None:
        if self._events is not None:
            self._events.append(self._name)
        self.close_entered.set()
        if self._close_gate is not None:
            await self._close_gate.wait()
        if self._events is not None:
            self._events.append(f"{self._name}:closed")
        self.close_calls += 1
        self.closed.set()


@dataclass
class _TeardownEnv:
    """Arranges stubbed PG pool / Redis factories and builds ``TaskQ`` clients."""

    monkeypatch: pytest.MonkeyPatch
    events: list[str] = field(default_factory=list)
    pools: list[_PoolDouble] = field(default_factory=list)
    redis_clients: list[_RedisDouble] = field(default_factory=list)
    create_pool_calls: int = 0

    def make_client(
        self,
        *,
        pg_provider: Any = None,
        redis_provider: Any = None,
        close_pg_provider: bool = False,
        close_redis_provider: bool = False,
        redis_url: str | None = None,
        record_resources: bool = False,
        pool_builder: Callable[[int], _PoolDouble] | None = None,
        redis_builder: Callable[[int], _RedisDouble] | None = None,
        **extra_kwargs: Any,
    ) -> TaskQ:
        events = self.events if record_resources else None

        async def _create_pool(**_: Any) -> _PoolDouble:
            self.create_pool_calls += 1
            idx = len(self.pools)
            pool = (
                pool_builder(idx)
                if pool_builder is not None
                else _PoolDouble(events=events, name=f"pool:{idx}")
            )
            self.pools.append(pool)
            return pool

        self.monkeypatch.setattr("asyncpg.create_pool", _create_pool)

        if redis_provider is not None:

            async def _build_redis() -> _RedisDouble:
                idx = len(self.redis_clients)
                client = (
                    redis_builder(idx)
                    if redis_builder is not None
                    else _RedisDouble(events=events, name=f"redis:{idx}")
                )
                self.redis_clients.append(client)
                return client

            def _make_redis_factory(
                _url: str, _provider: Any, **_kwargs: Any
            ) -> Callable[[], Awaitable[_RedisDouble]]:
                return _build_redis

            from taskq import auth as auth_module

            self.monkeypatch.setattr(auth_module, "make_redis_client_factory", _make_redis_factory)

        effective_redis_url = (
            redis_url
            if redis_url is not None
            else (_REDIS_URL if redis_provider is not None else None)
        )
        return TaskQ(
            dsn=_DSN,
            pg_provider=pg_provider,
            close_pg_provider=close_pg_provider,
            redis_url=effective_redis_url,
            redis_provider=redis_provider,
            close_redis_provider=close_redis_provider,
            schema="taskq",
            **extra_kwargs,
        )


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> _TeardownEnv:
    return _TeardownEnv(monkeypatch=monkeypatch)


# ── Constructor validation ────────────────────────────────────────────


@pytest.mark.parametrize(
    ("kwargs", "argument"),
    [
        pytest.param({"close_pg_provider": 1}, "close_pg_provider", id="pg-int"),
        pytest.param({"close_pg_provider": "yes"}, "close_pg_provider", id="pg-str"),
        pytest.param({"close_pg_provider": None}, "close_pg_provider", id="pg-none"),
        pytest.param({"close_redis_provider": 1}, "close_redis_provider", id="redis-int"),
        pytest.param({"close_redis_provider": "no"}, "close_redis_provider", id="redis-str"),
        pytest.param({"close_redis_provider": None}, "close_redis_provider", id="redis-none"),
    ],
)
def test_the_provider_ownership_flags_must_be_bools(kwargs: dict[str, Any], argument: str) -> None:
    """A truthy non-bool must never silently transfer a provider's teardown."""
    with pytest.raises(TypeError, match=argument):
        TaskQ(dsn=_DSN, **kwargs)  # type: ignore[arg-type]  # Why: refused non-bool inputs under test.


@pytest.mark.parametrize(
    ("kwargs", "error", "message"),
    [
        pytest.param(
            {"close_pg_provider": 1},
            TypeError,
            "close_pg_provider",
            id="strict-type-before-rotation",
        ),
        pytest.param(
            {"enable_redis": False, "close_redis_provider": True},
            ValueError,
            "enable_redis=False",
            id="redis-opt-out-before-provider-presence",
        ),
        pytest.param(
            {"close_pg_provider": True},
            ValueError,
            "requires 'pg_provider'",
            id="provider-presence-before-rotation",
        ),
    ],
)
def test_provider_ownership_validation_precedes_rotation_validation(
    kwargs: dict[str, Any], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        TaskQ(dsn=_DSN, reload_interval=0, **kwargs)  # type: ignore[arg-type]  # Why: refused ownership values under test.


@pytest.mark.parametrize(
    "source",
    [
        pytest.param({"dsn": _DSN}, id="dsn"),
        pytest.param({"pool": _PoolDouble()}, id="pool"),
        pytest.param({"pool_factory": AsyncMock(return_value=_PoolDouble())}, id="pool-factory"),
    ],
)
def test_close_pg_provider_requires_a_pg_provider(source: dict[str, Any]) -> None:
    """Ownership is never inferred from an opaque pool source."""
    with pytest.raises(ValueError, match="close_pg_provider=True' requires 'pg_provider'"):
        TaskQ(close_pg_provider=True, **source)  # type: ignore[arg-type]  # Why: duck-typed caller-owned pool.


@pytest.mark.parametrize(
    "source",
    [
        pytest.param({}, id="no-redis"),
        pytest.param({"redis_url": _REDIS_URL}, id="redis-url"),
        pytest.param({"redis_client": _RedisDouble()}, id="redis-client"),
        pytest.param({"redis_factory": AsyncMock(return_value=_RedisDouble())}, id="redis-factory"),
    ],
)
def test_close_redis_provider_requires_a_redis_provider(source: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="close_redis_provider=True' requires 'redis_provider'"):
        TaskQ(dsn=_DSN, close_redis_provider=True, **source)


def test_the_redis_opt_out_refuses_delegated_provider_teardown() -> None:
    """``enable_redis=False`` contradicts ``close_redis_provider=True`` while
    ``close_redis_provider=False`` keeps a valid Postgres-only client."""
    with pytest.raises(ValueError, match=r"enable_redis=False.*close_redis_provider"):
        TaskQ(
            dsn=_DSN,
            enable_redis=False,
            redis_url=_REDIS_URL,
            redis_provider=_LifecycleProvider("redis"),
            close_redis_provider=True,
        )

    postgres_only = TaskQ(dsn=_DSN, enable_redis=False, close_redis_provider=False)
    assert postgres_only.redis_configured is False


# ── Selective ownership, deduplication, and release-method dispatch ───


async def test_close_pg_provider_closes_only_the_opted_in_provider(env: _TeardownEnv) -> None:
    pg_provider = _LifecycleProvider("pg", events=env.events)
    redis_provider = _LifecycleProvider("redis", events=env.events)
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
    )

    await tq.open()
    await tq.close()

    assert pg_provider.close_calls == 1
    assert redis_provider.close_calls == 0
    assert env.pools[0].closed.is_set()
    assert env.redis_clients[0].close_calls == 1
    assert env.events == ["provider:pg"]


async def test_close_redis_provider_closes_only_the_opted_in_provider(env: _TeardownEnv) -> None:
    pg_provider = _LifecycleProvider("pg", events=env.events)
    redis_provider = _LifecycleProvider("redis", events=env.events)
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_redis_provider=True,
    )

    await tq.open()
    await tq.close()

    assert pg_provider.close_calls == 0
    assert redis_provider.close_calls == 1
    assert env.pools[0].closed.is_set()
    assert env.redis_clients[0].close_calls == 1
    assert env.events == ["provider:redis"]


@pytest.mark.parametrize(
    ("close_pg", "close_redis"),
    [
        pytest.param(True, True, id="both"),
        pytest.param(True, False, id="pg-only"),
        pytest.param(False, True, id="redis-only"),
    ],
)
async def test_a_provider_serving_both_stores_is_released_once(
    env: _TeardownEnv, close_pg: bool, close_redis: bool
) -> None:
    """``pg_provider is redis_provider`` must not double-release the one
    credential session, whichever combination opted in."""
    shared = _LifecycleProvider("shared", events=env.events)
    tq = env.make_client(
        pg_provider=shared,
        redis_provider=shared,
        close_pg_provider=close_pg,
        close_redis_provider=close_redis,
    )

    await tq.open()
    await tq.close()

    assert shared.close_calls == 1
    assert env.events == ["provider:shared"]
    assert env.pools[0].closed.is_set()
    assert env.redis_clients[0].close_calls == 1


async def test_equal_unhashable_providers_are_each_released_once(env: _TeardownEnv) -> None:
    """Identity, not equality, decides deduplication: two equal providers own
    two credential sessions, and an unhashable provider must not break close."""
    pg_provider = _EqualUnhashableProvider("pg", events=env.events)
    redis_provider = _EqualUnhashableProvider("redis", events=env.events)
    assert pg_provider is not redis_provider
    assert pg_provider == redis_provider
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )

    await tq.open()
    await tq.close()

    assert pg_provider.close_calls == 1
    assert redis_provider.close_calls == 1
    assert sorted(env.events) == ["provider:pg", "provider:redis"]


@pytest.mark.parametrize(
    "teardown",
    ["absent", "non-callable-aclose", "non-callable-both"],
    ids=["absent", "non-callable-aclose", "non-callable-both"],
)
async def test_a_provider_without_a_callable_release_method_is_a_clean_noop(
    env: _TeardownEnv, teardown: str
) -> None:
    """Nothing to release is not a failure and logs no teardown error."""

    class _NoReleaseProvider:
        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="provider-token")

    provider: Any = _NoReleaseProvider()
    if teardown == "non-callable-aclose":
        provider.aclose = None
    elif teardown == "non-callable-both":
        provider.aclose = None
        provider.close = None

    tq = env.make_client(pg_provider=provider, close_pg_provider=True)
    await tq.open()
    with structlog.testing.capture_logs() as logs:
        await tq.close()

    assert env.pools[0].closed.is_set()
    assert [entry for entry in logs if entry["event"] == "provider-teardown-close-error"] == []


@pytest.mark.parametrize(
    ("method", "is_async"),
    [
        pytest.param("aclose", False, id="sync-aclose"),
        pytest.param("close", False, id="sync-close"),
        pytest.param("close", True, id="async-close"),
    ],
)
async def test_delegated_release_supports_sync_aclose_and_close_only_providers(
    env: _TeardownEnv, method: str, is_async: bool
) -> None:
    """Opted-in providers exposing sync ``aclose()``, sync ``close()``, or async
    ``close()`` are released cleanly without false teardown error logs."""
    loop_thread = threading.get_ident()

    class _CustomReleaseProvider:
        def __init__(self) -> None:
            self.close_calls = 0
            self.thread_id: int | None = None

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="provider-token")

    provider: Any = _CustomReleaseProvider()
    if is_async:

        async def _release_async() -> None:
            provider.thread_id = threading.get_ident()
            provider.close_calls += 1

        setattr(provider, method, _release_async)
    else:

        def _release_sync() -> None:
            provider.thread_id = threading.get_ident()
            provider.close_calls += 1

        setattr(provider, method, _release_sync)

    tq = env.make_client(pg_provider=provider, close_pg_provider=True)
    await tq.open()
    with structlog.testing.capture_logs() as logs:
        await tq.close()

    assert provider.close_calls == 1
    assert provider.thread_id is not None
    if is_async:
        assert provider.thread_id == loop_thread
    else:
        assert provider.thread_id != loop_thread
    assert [entry for entry in logs if entry["event"] == "provider-teardown-close-error"] == []


@pytest.mark.parametrize("method", ["close", "aclose"], ids=["sync-close", "sync-aclose"])
async def test_a_parked_sync_provider_close_keeps_loop_responsive_and_does_not_block_sibling(
    env: _TeardownEnv, method: str
) -> None:
    """A blocking synchronous ``close()`` / ``aclose()`` runs off the event loop:
    the loop stays free, its sibling provider finishes concurrently, the close
    timeout fires with ``offloaded=True``, and no false error event is logged."""
    env.monkeypatch.setattr("taskq.client._taskq.CLOSE_TIMEOUT_SECS", 0.05)
    loop_thread = threading.get_ident()
    park = threading.Event()
    parked = threading.Event()
    returned = threading.Event()
    sibling_ran_while_parked: list[bool] = []

    class _ParkedSyncProvider:
        def __init__(self) -> None:
            self.thread_id: int | None = None

        async def get_pg_credential(self) -> PgCredential:
            return PgCredential(password="provider-token")

        def _release(self) -> None:
            self.thread_id = threading.get_ident()
            parked.set()
            park.wait(timeout=10.0)
            returned.set()

    pg_provider: Any = _ParkedSyncProvider()
    setattr(pg_provider, method, pg_provider._release)

    async def _sibling_close() -> None:
        # Wait until the sync PG close has entered its worker thread before
        # recording that the sibling runs concurrently without waiting for the
        # sync close or its timeout.
        assert await asyncio.wait_for(asyncio.to_thread(parked.wait, 5.0), 5.0)
        sibling_ran_while_parked.append(not returned.is_set())

    redis_provider = _LifecycleProvider("redis", on_close=_sibling_close)
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )
    await tq.open()

    with structlog.testing.capture_logs() as logs:
        close_task = asyncio.create_task(tq.close())
        try:
            assert await asyncio.wait_for(asyncio.to_thread(parked.wait, 5.0), 5.0)
            progressed = asyncio.Event()
            asyncio.get_running_loop().call_soon(progressed.set)
            await asyncio.wait_for(progressed.wait(), timeout=5.0)
            await asyncio.wait_for(close_task, timeout=5.0)
        finally:
            park.set()
            await asyncio.gather(close_task, return_exceptions=True)
        assert await asyncio.wait_for(asyncio.to_thread(returned.wait, 5.0), 5.0)

    assert pg_provider.thread_id is not None
    assert pg_provider.thread_id != loop_thread
    assert redis_provider.close_calls == 1
    assert sibling_ran_while_parked == [True]
    timeouts = [entry for entry in logs if entry["event"] == "provider-teardown-close-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["label"] == "client"
    assert timeouts[0]["close_timeout"] == 0.05
    assert timeouts[0]["offloaded"] is True
    assert [entry for entry in logs if entry["event"] == "provider-teardown-close-error"] == []


# ── Two-phase ordering, idempotency, concurrency, cancellation, faults ─


async def test_provider_teardown_starts_only_after_every_resource_drained(
    env: _TeardownEnv,
) -> None:
    """Strict two-phase ordering: every current and retired pool/Redis drain
    must finish completely before any provider teardown begins."""
    retired_gate = asyncio.Event()
    current_gate = asyncio.Event()

    def build_pool(idx: int) -> _PoolDouble:
        gate = retired_gate if idx == 0 else current_gate
        return _PoolDouble(events=env.events, name=f"pool:{idx}", close_gate=gate)

    def build_redis(idx: int) -> _RedisDouble:
        gate = retired_gate if idx == 0 else current_gate
        return _RedisDouble(events=env.events, name=f"redis:{idx}", close_gate=gate)

    pg_provider = _LifecycleProvider("pg", events=env.events)
    redis_provider = _LifecycleProvider("redis", events=env.events)
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
        record_resources=True,
        pool_builder=build_pool,
        redis_builder=build_redis,
    )

    await tq.open()
    # Start a rotation and cancel it while the retired generation (0) is parked
    # in its tracked drains, releasing _reload_lock so close() reaches the phase
    # barrier with BOTH retired and current generations actively draining.
    reload_task = asyncio.create_task(tq.reload_credentials())
    close_task: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(env.pools[0].close_entered.wait(), timeout=5.0)
        await asyncio.wait_for(env.redis_clients[0].close_entered.wait(), timeout=5.0)
        reload_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reload_task

        close_task = asyncio.create_task(tq.close())
        await asyncio.wait_for(env.pools[1].close_entered.wait(), timeout=5.0)
        await asyncio.wait_for(env.redis_clients[1].close_entered.wait(), timeout=5.0)
        # All four drains are active; close() is now at the phase-1 barrier.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not pg_provider.close_entered.is_set()
        assert not redis_provider.close_entered.is_set()

        # Releasing the entire current generation still leaves retired drains
        # in flight; providers must wait for them too.
        current_gate.set()
        await asyncio.wait_for(env.pools[1].closed.wait(), timeout=5.0)
        await asyncio.wait_for(env.redis_clients[1].closed.wait(), timeout=5.0)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not pg_provider.close_entered.is_set()
        assert not redis_provider.close_entered.is_set()

        # Releasing the retired drains unblocks phase 2 (providers).
        retired_gate.set()
        await asyncio.wait_for(close_task, timeout=5.0)
    finally:
        retired_gate.set()
        current_gate.set()
        tasks = [reload_task] + ([close_task] if close_task is not None else [])
        await asyncio.gather(*tasks, return_exceptions=True)

    provider_entries = [event for event in env.events if event.startswith("provider:")]
    assert sorted(provider_entries) == ["provider:pg", "provider:redis"]
    resources = env.events[: len(env.events) - len(provider_entries)]
    assert [event for event in resources if event.startswith("provider:")] == [], (
        "a provider close started before the resource drains settled"
    )
    assert sorted(resources) == [
        "pool:0",
        "pool:0:closed",
        "pool:1",
        "pool:1:closed",
        "redis:0",
        "redis:0:closed",
        "redis:1",
        "redis:1:closed",
    ]
    assert all(pool.closed.is_set() for pool in env.pools)
    assert [client.close_calls for client in env.redis_clients] == [1, 1]


async def test_closing_an_unopened_client_releases_the_opted_in_provider_once(
    env: _TeardownEnv,
) -> None:
    """A client that never opened still owns the provider it was handed."""
    provider = _LifecycleProvider("pg")
    tq = env.make_client(pg_provider=provider, close_pg_provider=True)

    await tq.close()
    assert provider.close_calls == 1
    with pytest.raises(RuntimeError, match="cannot be opened after close"):
        await tq.open()

    assert env.create_pool_calls == 0


async def test_repeated_close_releases_each_provider_once(env: _TeardownEnv) -> None:
    pg_provider = _LifecycleProvider("pg")
    redis_provider = _LifecycleProvider("redis")
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )

    await tq.open()
    await tq.close()
    await tq.close()

    assert pg_provider.close_calls == 1
    assert redis_provider.close_calls == 1


async def test_concurrent_close_calls_release_each_provider_once(env: _TeardownEnv) -> None:
    pg_provider = _LifecycleProvider("pg")
    redis_provider = _LifecycleProvider("redis")
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )

    await tq.open()
    await asyncio.gather(tq.close(), tq.close())

    assert pg_provider.close_calls == 1
    assert redis_provider.close_calls == 1


async def test_concurrent_close_calls_both_join_the_provider_drain(env: _TeardownEnv) -> None:
    """Every concurrent caller waits for the shared provider release to finish."""
    release = asyncio.Event()
    finished = asyncio.Event()

    async def _park() -> None:
        await release.wait()
        finished.set()

    provider = _LifecycleProvider("pg", on_close=_park)
    tq = env.make_client(pg_provider=provider, close_pg_provider=True)

    await tq.open()
    first = asyncio.create_task(tq.close())
    second = asyncio.create_task(tq.close())
    try:
        await asyncio.wait_for(provider.close_entered.wait(), timeout=5.0)
        await asyncio.sleep(0)
        assert not first.done()
        assert not second.done()
        release.set()
        await asyncio.wait_for(asyncio.gather(first, second), timeout=5.0)
    finally:
        release.set()
        await asyncio.gather(first, second, return_exceptions=True)
        await tq.close()

    assert finished.is_set()
    assert provider.close_calls == 1


async def test_an_opted_in_client_serves_one_lifecycle(env: _TeardownEnv) -> None:
    """Reopening would hand a released credential to a fresh generation, so it
    fails closed before any factory runs."""
    provider = _LifecycleProvider("pg")
    tq = env.make_client(pg_provider=provider, close_pg_provider=True)

    await tq.open()
    await tq.close()
    with pytest.raises(RuntimeError, match="cannot be opened after close"):
        await tq.open()

    assert len(env.pools) == 1
    assert provider.close_calls == 1


async def test_cancelling_close_during_the_resource_drain_leaves_the_provider_for_the_retry(
    env: _TeardownEnv,
) -> None:
    """Phase one is retryable: the provider is neither started nor released by a
    cancelled close, and the retried close finishes it exactly once."""
    release = asyncio.Event()
    provider = _LifecycleProvider("pg", events=env.events)
    tq = env.make_client(
        pg_provider=provider,
        close_pg_provider=True,
        record_resources=True,
        pool_builder=lambda idx: _PoolDouble(
            events=env.events, name=f"pool:{idx}", close_gate=release
        ),
    )

    await tq.open()
    close_task = asyncio.create_task(tq.close())
    try:
        await asyncio.wait_for(env.pools[0].close_entered.wait(), timeout=5.0)
        close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await close_task
        assert provider.close_calls == 0
        release.set()
        await asyncio.wait_for(tq.close(), timeout=5.0)
    finally:
        release.set()
        await asyncio.gather(close_task, return_exceptions=True)
        await tq.close()

    assert provider.close_calls == 1
    assert env.events == ["pool:0", "pool:0:closed", "provider:pg"]


async def test_cancelling_close_during_the_provider_drain_joins_it_once(
    env: _TeardownEnv,
) -> None:
    """Phase two is shielded: a cancelled close never starts a second provider
    close, and the retried close joins the one already in flight."""
    release = asyncio.Event()
    finished = asyncio.Event()

    async def _park() -> None:
        await release.wait()
        finished.set()

    provider = _LifecycleProvider("pg", on_close=_park)
    tq = env.make_client(pg_provider=provider, close_pg_provider=True)

    await tq.open()
    close_task = asyncio.create_task(tq.close())
    try:
        await asyncio.wait_for(provider.close_entered.wait(), timeout=5.0)
        close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await close_task
        assert provider.close_calls == 1
        release.set()
        await asyncio.wait_for(tq.close(), timeout=5.0)
        assert finished.is_set(), (
            "the retried close() returned before the in-flight provider drain finished"
        )
    finally:
        release.set()
        await asyncio.gather(close_task, return_exceptions=True)
        await tq.close()

    assert provider.close_calls == 1
    assert env.pools[0].closed.is_set()


async def test_a_failing_provider_close_is_logged_and_does_not_block_its_sibling(
    env: _TeardownEnv,
) -> None:
    async def _boom() -> None:
        raise RuntimeError("provider teardown failed")

    pg_provider = _LifecycleProvider("pg", on_close=_boom)
    redis_provider = _LifecycleProvider("redis")
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )

    await tq.open()
    with structlog.testing.capture_logs() as logs:
        await tq.close()

    errors = [entry for entry in logs if entry["event"] == "provider-teardown-close-error"]
    assert len(errors) == 1
    assert errors[0]["log_level"] == "warning"
    assert errors[0]["label"] == "client"
    assert "provider teardown failed" in str(errors[0]["error"])
    assert pg_provider.close_calls == 1
    assert redis_provider.close_calls == 1


async def test_a_hung_provider_close_times_out_without_blocking_its_sibling(
    env: _TeardownEnv,
) -> None:
    env.monkeypatch.setattr("taskq.client._taskq.CLOSE_TIMEOUT_SECS", 0.05)
    hang = asyncio.Event()
    pg_parked = asyncio.Event()
    pg_finished = asyncio.Event()
    sibling_started_while_pg_parked: list[bool] = []

    async def _hang() -> None:
        pg_parked.set()
        try:
            await hang.wait()
        finally:
            pg_finished.set()

    async def _sibling() -> None:
        sibling_started_while_pg_parked.append(pg_parked.is_set() and not pg_finished.is_set())

    pg_provider = _LifecycleProvider("pg", on_close=_hang)
    redis_provider = _LifecycleProvider("redis", on_close=_sibling)
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
    )

    await tq.open()
    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(tq.close(), timeout=5.0)

    timeouts = [entry for entry in logs if entry["event"] == "provider-teardown-close-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["log_level"] == "warning"
    assert timeouts[0]["label"] == "client"
    assert timeouts[0]["close_timeout"] == 0.05
    assert timeouts[0]["offloaded"] is False
    assert redis_provider.close_calls == 1
    assert sibling_started_while_pg_parked == [True]


# ── Modelled close bound ──────────────────────────────────────────────


@pytest.mark.parametrize(
    ("close_pg", "close_redis", "shared", "expected"),
    [
        pytest.param(False, False, False, 6.0, id="no-delegation"),
        pytest.param(True, False, False, 11.0, id="pg-delegated"),
        pytest.param(False, True, False, 11.0, id="redis-delegated"),
        pytest.param(True, True, False, 11.0, id="both-delegated"),
        pytest.param(True, True, True, 11.0, id="both-delegated-shared-identity"),
    ],
)
async def test_the_modelled_close_bound_covers_the_delegated_provider_phase(
    env: _TeardownEnv, close_pg: bool, close_redis: bool, shared: bool, expected: float
) -> None:
    """6 s while close() runs one bounded phase, 11 s once a delegated provider
    phase follows it.

    Stable before ``open()``, while open, and after ``close()``: the bound
    derives from the constructor's opt-ins rather than from live handles, so a
    host can size its lifespan against it before it decides how long to allow
    shutdown. Delegating both stores is still one phase, because the providers
    close together, and one shared instance is still one provider.
    """
    pg_provider = _LifecycleProvider("pg")
    redis_provider = pg_provider if shared else _LifecycleProvider("redis")
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=close_pg,
        close_redis_provider=close_redis,
    )
    assert tq.worst_case_close_timeout == expected

    await tq.open()
    assert tq.worst_case_close_timeout == expected

    await tq.close()
    assert tq.worst_case_close_timeout == expected


# ── Failed or cancelled open() and rotation isolation ─────────────────


async def test_a_settings_failure_during_open_releases_the_provider(env: _TeardownEnv) -> None:
    """With ``settings=None`` the environment is read at ``open()``; a
    configuration error there closes the providers before it propagates."""
    provider = _LifecycleProvider("pg")
    env.monkeypatch.delenv("TASKQ_PG_DIRECT_TLS", raising=False)
    tq = env.make_client(pg_provider=provider, close_pg_provider=True)
    env.monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")

    with pytest.raises(DotEnvModelError, match="TASKQ_PG_DIRECT_TLS"):
        await tq.open()

    assert env.create_pool_calls == 0
    assert provider.close_calls == 1
    with pytest.raises(RuntimeError, match="cannot be opened after close"):
        await tq.open()


async def test_a_failed_pool_factory_open_releases_the_provider(env: _TeardownEnv) -> None:
    def _refuse(_idx: int) -> _PoolDouble:
        raise RuntimeError("pool build refused")

    provider = _LifecycleProvider("pg")
    tq = env.make_client(pg_provider=provider, close_pg_provider=True, pool_builder=_refuse)

    with pytest.raises(RuntimeError, match="pool build refused"):
        await tq.open()

    assert provider.close_calls == 1
    with pytest.raises(RuntimeError, match="cannot be opened after close"):
        await tq.open()


async def test_a_refused_pg_floor_open_drains_the_pool_before_the_provider(
    env: _TeardownEnv,
) -> None:
    provider = _LifecycleProvider("pg", events=env.events)
    tq = env.make_client(
        pg_provider=provider,
        close_pg_provider=True,
        record_resources=True,
        pool_builder=lambda idx: _PoolDouble(
            events=env.events, name=f"pool:{idx}", server_version_num=160000
        ),
    )

    with pytest.raises(UnsupportedPostgresVersionError):
        await tq.open()

    assert env.events == ["pool:0", "pool:0:closed", "provider:pg"]
    assert env.pools[0].closed.is_set()
    assert provider.close_calls == 1


async def test_a_refused_redis_build_open_drains_the_resources_before_the_providers(
    env: _TeardownEnv,
) -> None:
    def _refuse_redis(_idx: int) -> _RedisDouble:
        raise RuntimeError("broker credential refused")

    pg_provider = _LifecycleProvider("pg", events=env.events)
    redis_provider = _LifecycleProvider("redis", events=env.events)
    tq = env.make_client(
        pg_provider=pg_provider,
        redis_provider=redis_provider,
        close_pg_provider=True,
        close_redis_provider=True,
        record_resources=True,
        redis_builder=_refuse_redis,
    )

    with pytest.raises(RuntimeError, match="broker credential refused"):
        await tq.open()

    assert env.events[:2] == ["pool:0", "pool:0:closed"]
    assert sorted(env.events[2:]) == ["provider:pg", "provider:redis"]
    assert pg_provider.close_calls == 1
    assert redis_provider.close_calls == 1


async def test_a_refused_redis_initialize_open_drains_the_client_before_the_providers(
    env: _TeardownEnv,
) -> None:
    redis_provider = _LifecycleProvider("redis", events=env.events)
    tq = env.make_client(
        pg_provider=_LifecycleProvider("pg"),
        redis_provider=redis_provider,
        close_redis_provider=True,
        redis_builder=lambda idx: _RedisDouble(
            events=env.events,
            name=f"redis:{idx}",
            init_error=RuntimeError("broker unreachable"),
        ),
    )

    with pytest.raises(RuntimeError, match="broker unreachable"):
        await tq.open()

    assert env.events == ["redis:0", "redis:0:closed", "provider:redis"]
    assert env.redis_clients[0].close_calls == 1
    assert env.pools[0].closed.is_set()
    assert redis_provider.close_calls == 1


@pytest.mark.redis
async def test_a_failed_static_redis_open_drains_the_provisional_client_before_the_providers(
    env: _TeardownEnv,
) -> None:
    """The static-URL Redis client lives on the unpublished JobsClient's exit
    stack, which only its own drain reaches - and that drain must finish before
    the opted-in provider is released."""
    pytest.importorskip("redis")
    import redis.asyncio as redis_async

    static_redis = _RedisDouble(
        events=env.events,
        name="redis:static",
        init_error=RuntimeError("broker unreachable"),
    )
    env.monkeypatch.setattr(redis_async, "from_url", lambda *_args, **_kwargs: static_redis)
    provider = _LifecycleProvider("pg", events=env.events)
    tq = env.make_client(
        pg_provider=provider,
        redis_url=_REDIS_URL,
        close_pg_provider=True,
        record_resources=True,
    )

    with pytest.raises(RuntimeError, match="broker unreachable"):
        await tq.open()

    assert env.events[-1] == "provider:pg"
    assert sorted(env.events[:-1]) == [
        "pool:0",
        "pool:0:closed",
        "redis:static",
        "redis:static:closed",
    ]
    assert static_redis.close_calls == 1
    assert env.pools[0].closed.is_set()
    assert provider.close_calls == 1


async def test_async_with_entry_failure_releases_the_opted_in_provider(env: _TeardownEnv) -> None:
    def _refuse(_idx: int) -> _PoolDouble:
        raise RuntimeError("pool build refused")

    provider = _LifecycleProvider("pg")
    tq = env.make_client(pg_provider=provider, close_pg_provider=True, pool_builder=_refuse)

    with pytest.raises(RuntimeError, match="pool build refused"):
        async with tq:
            pass

    assert provider.close_calls == 1


async def test_a_default_client_retries_a_failed_open_without_closing_the_provider(
    env: _TeardownEnv,
) -> None:
    """Failed-open cleanup preserves the default retry and ownership contract."""
    provider = _LifecycleProvider("pg")
    tq = env.make_client(
        pg_provider=provider,
        pool_builder=lambda idx: _PoolDouble(
            server_version_num=160000 if idx == 0 else SUITE_PG_SERVER_VERSION_NUM
        ),
    )

    with pytest.raises(UnsupportedPostgresVersionError):
        await tq.open()

    assert env.pools[0].closed.is_set()
    assert provider.close_calls == 0

    await tq.open()
    try:
        assert tq.pg_pool is env.pools[1]
        assert provider.close_calls == 0
    finally:
        await tq.close()

    assert env.pools[1].closed.is_set()
    assert provider.close_calls == 0


async def test_cancelling_open_during_the_pool_probe_drains_the_pool_before_the_provider(
    env: _TeardownEnv,
) -> None:
    probe_entered = asyncio.Event()
    provider = _LifecycleProvider("pg", events=env.events)
    tq = env.make_client(
        pg_provider=provider,
        close_pg_provider=True,
        record_resources=True,
        pool_builder=lambda idx: _PoolDouble(
            events=env.events, name=f"pool:{idx}", probe_entered=probe_entered
        ),
    )

    open_task = asyncio.create_task(tq.open())
    try:
        await asyncio.wait_for(probe_entered.wait(), timeout=5.0)
        open_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            try:
                await open_task
            finally:
                # A host's cleanup runs after open()'s own cancelled cleanup.
                await tq.close()
    finally:
        await asyncio.gather(open_task, return_exceptions=True)

    assert env.events == ["pool:0", "pool:0:closed", "provider:pg"]
    assert env.pools[0].closed.is_set()
    assert provider.close_calls == 1
    with pytest.raises(RuntimeError, match="cannot be opened after close"):
        await tq.open()


async def test_a_host_try_finally_close_tolerates_a_failed_open(env: _TeardownEnv) -> None:
    """The host pattern ``try: await client.open() finally: await client.close()``.

    A failed ``open()`` already drained and released everything before it
    re-raised, so the caller's ``close()`` in ``finally`` finds nothing left to
    release: the provider closes exactly once and the call still succeeds. The
    client keeps serving one lifecycle, so a later ``open()`` refuses before it
    invokes any factory.
    """

    def _refuse(_idx: int) -> _PoolDouble:
        raise RuntimeError("pool build refused")

    provider = _LifecycleProvider("pg")
    tq = env.make_client(pg_provider=provider, close_pg_provider=True, pool_builder=_refuse)

    calls_before_finally: int | None = None
    with pytest.raises(RuntimeError, match="pool build refused"):
        try:
            await tq.open()
        finally:
            calls_before_finally = provider.close_calls
            await tq.close()

    assert calls_before_finally == 1
    assert provider.close_calls == 1
    assert env.create_pool_calls == 1

    # A third close, outside the finally, stays a no-op for the provider too.
    await tq.close()
    assert provider.close_calls == 1

    with pytest.raises(RuntimeError, match="cannot be opened after close"):
        await tq.open()
    assert env.create_pool_calls == 1


async def test_close_waits_for_cancelled_scheduled_rotation_provisional_pool_close(
    env: _TeardownEnv,
) -> None:
    """Cancelling an in-flight scheduled rotation before publication waits for
    its provisional pool close before phase one and phase two drains start."""
    probe_entered = asyncio.Event()
    provisional_close_gate = asyncio.Event()
    live_close_gate = asyncio.Event()
    provider = _LifecycleProvider("pg", events=env.events)

    def _build_pool(idx: int) -> _PoolDouble:
        if idx == 0:
            return _PoolDouble(events=env.events, name="pool:0", close_gate=live_close_gate)
        return _PoolDouble(
            events=env.events,
            name=f"pool:{idx}",
            probe_entered=probe_entered,
            close_gate=provisional_close_gate,
        )

    tq = env.make_client(
        pg_provider=provider,
        close_pg_provider=True,
        record_resources=True,
        pool_builder=_build_pool,
        reload_interval=0.01,
    )

    await tq.open()
    close_task: asyncio.Task[None] | None = None
    try:
        # Wait for the scheduled rotation to build pool:1 and park in its
        # pre-publication floor probe.
        await asyncio.wait_for(probe_entered.wait(), timeout=5.0)
        assert len(env.pools) == 2

        close_task = asyncio.create_task(tq.close())
        await asyncio.wait_for(env.pools[1].close_entered.wait(), timeout=5.0)
        # Let any runnable tasks advance; phase one must not start until the
        # cancelled rotation's provisional pool close finishes.
        await asyncio.sleep(0)
        assert not close_task.done()
        assert not env.pools[0].close_entered.is_set()
        assert provider.close_calls == 0

        provisional_close_gate.set()
        await asyncio.wait_for(env.pools[0].close_entered.wait(), timeout=5.0)
        assert env.pools[1].closed.is_set()
        assert provider.close_calls == 0

        live_close_gate.set()
        await asyncio.wait_for(close_task, timeout=5.0)
    finally:
        provisional_close_gate.set()
        live_close_gate.set()
        if close_task is not None:
            await asyncio.gather(close_task, return_exceptions=True)

    assert env.events == ["pool:1", "pool:1:closed", "pool:0", "pool:0:closed", "provider:pg"]
    assert env.pools[1].closed.is_set()
    assert env.pools[0].closed.is_set()
    assert provider.close_calls == 1


async def test_a_failed_rotation_keeps_the_providers_open_until_close(env: _TeardownEnv) -> None:
    """A failed rotation leaves the live generation and its provider open."""

    def _fail_second(idx: int) -> _PoolDouble:
        if idx > 0:
            raise RuntimeError("replacement refused")
        return _PoolDouble()

    provider = _LifecycleProvider("pg")
    tq = env.make_client(
        pg_provider=provider,
        close_pg_provider=True,
        pool_builder=_fail_second,
    )

    await tq.open()
    with pytest.raises(RuntimeError, match="replacement refused"):
        await tq.reload_credentials()
    assert provider.close_calls == 0
    await tq.close()

    assert provider.close_calls == 1
    assert env.pools[0].closed.is_set()


async def test_a_cancelled_rotation_keeps_the_providers_open_until_close(env: _TeardownEnv) -> None:
    probe_entered = asyncio.Event()
    provider = _LifecycleProvider("pg")
    tq = env.make_client(
        pg_provider=provider,
        close_pg_provider=True,
        pool_builder=lambda idx: (
            _PoolDouble(probe_entered=probe_entered) if idx > 0 else _PoolDouble()
        ),
    )

    await tq.open()
    reload_task = asyncio.create_task(tq.reload_credentials())
    try:
        await asyncio.wait_for(probe_entered.wait(), timeout=5.0)
        reload_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reload_task
        assert provider.close_calls == 0
    finally:
        await asyncio.gather(reload_task, return_exceptions=True)
    await tq.close()

    assert provider.close_calls == 1
    assert env.pools[0].closed.is_set()


# ── End-to-end delegated teardown of a synchronous AAD credential ─────


class _BlockingSyncCredential:
    """Sync Entra credential whose blocking ``close`` parks on a thread event."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.parked = threading.Event()
        self.returned = threading.Event()
        self.close_thread_id: int | None = None

    def get_token(self, *scopes: str, **_kwargs: object) -> Any:
        return SimpleNamespace(token="aad-access-token")

    def close(self) -> None:
        self.close_thread_id = threading.get_ident()
        self.parked.set()
        self.release.wait(timeout=10.0)
        self.returned.set()


@pytest.mark.aad
async def test_a_delegated_aad_provider_closes_its_credential_off_the_event_loop(
    env: _TeardownEnv,
) -> None:
    """The assembled client/provider lifecycle: the provider's owned sync
    credential closes on a worker thread, so the loop stays responsive and the
    bounded teardown fires on time with ``offloaded=True``."""
    from taskq.aad import EntraIdPgProvider

    env.monkeypatch.setattr("taskq.client._taskq.CLOSE_TIMEOUT_SECS", 0.05)
    credential = _BlockingSyncCredential()
    provider = EntraIdPgProvider(credential, close_credential=True)
    loop_thread = threading.get_ident()
    tq = env.make_client(pg_provider=provider, close_pg_provider=True)

    await tq.open()
    with structlog.testing.capture_logs() as logs:
        close_task = asyncio.create_task(tq.close())
        try:
            assert await asyncio.wait_for(asyncio.to_thread(credential.parked.wait, 5.0), 5.0)
            progressed = asyncio.Event()
            asyncio.get_running_loop().call_soon(progressed.set)
            await asyncio.wait_for(progressed.wait(), timeout=5.0)
            await asyncio.wait_for(close_task, timeout=5.0)
        finally:
            credential.release.set()
            await asyncio.gather(close_task, return_exceptions=True)
        assert await asyncio.wait_for(asyncio.to_thread(credential.returned.wait, 5.0), 5.0)

    assert credential.close_thread_id is not None
    assert credential.close_thread_id != loop_thread
    assert env.pools[0].closed.is_set()
    timeouts = [entry for entry in logs if entry["event"] == "provider-teardown-close-timeout"]
    assert len(timeouts) == 1
    assert timeouts[0]["label"] == "client"
    assert timeouts[0]["close_timeout"] == 0.05
    assert timeouts[0]["offloaded"] is True
    assert [entry for entry in logs if entry["event"] == "provider-teardown-close-error"] == []

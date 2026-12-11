"""`taskq ui serve` rotates a provider-backed admin pool.

A provider that issues a username-bearing pair (Vault dynamic credentials)
pins the admin pool to that pair for its life, so without a rebuild every
connection recycled after the lease expires fails authentication. The UI
lifespan therefore runs the same rebuild loop the worker's coordinator
does: on SIGHUP, and on the cadence derived from the granted lease (or
TASKQ_RELOAD_INTERVAL). The lifespan is driven directly (not through a
test client) so the signal handler lands on this loop and the swap is
observed on ``app.state``.
"""

from __future__ import annotations

import asyncio
import os
import signal
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import structlog.testing

pytest.importorskip("fastapi")

from taskq.auth import PgCredential, ReloadSchedule, make_pg_pool_factory
from taskq.settings import TaskQSettings
from taskq.testing.assertions import wait_for
from tests._pg_capability_stub import pg_capability_checkout

pytestmark = [pytest.mark.fastapi]


class _FakePool:
    def __init__(self, name: str, server_version_num: int = 180006) -> None:
        self.name = name
        self.server_version_num = server_version_num
        self.closed = asyncio.Event()
        self.get_max_size_calls = 0

    def acquire(self, timeout: float | None = None) -> Any:
        # The startup and rotation probes read startup metadata, so their
        # checkout settles without adding a statement to these lifecycle tests.
        return pg_capability_checkout(self.server_version_num)

    def get_max_size(self) -> int:
        # The admin SSE routes read the pool's size face when reserving a
        # dedicated LISTEN connection; counting the calls makes the route's
        # per-request pool read observable across a rotation.
        self.get_max_size_calls += 1
        return 4

    async def close(self) -> None:
        self.closed.set()

    def terminate(self) -> None:
        self.closed.set()


class _LeaseProvider:
    def __init__(self, lease_duration: float | None) -> None:
        self.calls = 0
        self.lease_duration = lease_duration

    async def get_pg_credential(self) -> PgCredential:
        self.calls += 1
        return PgCredential(
            password=f"pw-{self.calls}",
            username=f"v-{self.calls}",
            lease_duration=self.lease_duration,
        )


def _capture_ui_app(monkeypatch: pytest.MonkeyPatch, pool_factory: Any) -> Any:
    import uvicorn

    captured: dict[str, Any] = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.setdefault("app", app))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    from taskq.cli import _ui_serve

    _ui_serve(
        "postgresql://u:p@h:5432/db",
        "taskq",
        None,
        "127.0.0.1",
        9999,
        False,
        TaskQSettings.load(),
        pool_factory=pool_factory,
    )
    return captured["app"]


def _lease_factory(provider: _LeaseProvider, *, configured: float | None = None) -> Any:
    return make_pg_pool_factory(
        "postgresql://u:p@h:5432/db",
        provider,
        reload_schedule=ReloadSchedule(configured=configured),
    )


def _pools() -> tuple[list[_FakePool], AsyncMock]:
    built: list[_FakePool] = []

    async def _create_pool(**_: Any) -> _FakePool:
        pool = _FakePool(f"pool-{len(built) + 1}")
        built.append(pool)
        return pool

    return built, AsyncMock(side_effect=_create_pool)


async def test_sighup_rebuilds_the_admin_pool_on_a_fresh_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SIGHUP takes a fresh credential, swaps the new pool into app.state
    (where every admin route resolves it) and closes the old one; the
    provider is asked once at startup and once per rotation."""
    provider = _LeaseProvider(lease_duration=None)
    factory = _lease_factory(provider, configured=3600.0)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool):
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                assert provider.calls == 1
                assert app.state.taskq_pg_pool is built[0]

                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(built[0].closed, timeout=5.0)
                assert provider.calls == 2
                assert app.state.taskq_pg_pool is built[1]
                assert built[1].closed.is_set() is False
            # Shutdown closes the pool that was live at exit, not the one
            # the lifespan started with.
            assert built[1].closed.is_set()


async def test_rotation_cadence_is_derived_from_the_granted_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no TASKQ_RELOAD_INTERVAL the admin pool is rebuilt at half the
    lease TTL the provider granted, with no signal at all."""
    provider = _LeaseProvider(lease_duration=0.2)
    factory = _lease_factory(provider)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                await wait_for(built[0].closed, timeout=5.0)
                assert provider.calls >= 2
                assert app.state.taskq_pg_pool is not built[0]

    armed = [e for e in logs if e["event"] == "ui-credential-rotation-armed"]
    assert len(armed) == 1
    assert armed[0]["reload_interval"] == pytest.approx(0.1)
    assert armed[0]["derived_from_lease"] is True
    assert armed[0]["lease_duration"] == pytest.approx(0.2)


@pytest.mark.parametrize(
    ("ui_interval", "declared_interval", "lease_duration", "expected_interval", "derived"),
    [
        pytest.param(None, 600.0, 3600, 600.0, False, id="declared_ceiling"),
        pytest.param("600", 600.0, 120, 60.0, True, id="matching_interval"),
    ],
)
async def test_ui_preserves_a_capped_factory_schedule(
    monkeypatch: pytest.MonkeyPatch,
    ui_interval: str | None,
    declared_interval: float | None,
    lease_duration: float,
    expected_interval: float,
    derived: bool,
) -> None:
    """The UI adopts a declared capped schedule when it has no override
    or its interval matches, rather than wrapping away the active-lease cap."""
    if ui_interval is not None:
        monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", ui_interval)
    provider = _LeaseProvider(lease_duration=lease_duration)
    factory = make_pg_pool_factory(
        "postgresql://u:p@h:5432/db",
        provider,
        reload_schedule=ReloadSchedule(configured=declared_interval, cap_by_lease=True),
    )
    _built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                pass

    armed = [e for e in logs if e["event"] == "ui-credential-rotation-armed"]
    assert len(armed) == 1
    assert armed[0]["reload_interval"] == expected_interval
    assert armed[0]["derived_from_lease"] is derived
    assert armed[0]["lease_duration"] == lease_duration


async def test_a_conflicting_ui_interval_warns_over_the_declared_ceiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TASKQ_RELOAD_INTERVAL that conflicts with the factory's declared
    capped schedule wins, and the UI says so: the armed cadence is the
    setting alone and the lease the factory recorded no longer tightens it."""
    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "300")
    provider = _LeaseProvider(lease_duration=120)
    factory = make_pg_pool_factory(
        "postgresql://u:p@h:5432/db",
        provider,
        reload_schedule=ReloadSchedule(configured=600.0, cap_by_lease=True),
    )
    _built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                pass

    overridden = [e for e in logs if e["event"] == "pg-lease-cap-overridden"]
    assert len(overridden) == 1
    assert overridden[0]["role"] == "ui-admin"
    assert overridden[0]["reload_interval"] == 300.0
    assert overridden[0]["configured_interval"] == 600.0
    armed = [e for e in logs if e["event"] == "ui-credential-rotation-armed"]
    assert len(armed) == 1
    assert armed[0]["reload_interval"] == 300.0
    assert armed[0]["derived_from_lease"] is False


async def test_an_explicit_interval_overrides_the_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_RELOAD_INTERVAL is the operator's cadence and wins over the
    lease-derived one."""
    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "0.05")
    provider = _LeaseProvider(lease_duration=3600)
    factory = _lease_factory(provider)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                await wait_for(built[0].closed, timeout=5.0)
    armed = [e for e in logs if e["event"] == "ui-credential-rotation-armed"]
    assert armed[0]["reload_interval"] == 0.05
    assert armed[0]["derived_from_lease"] is False
    assert armed[0]["sighup"] is True


async def test_a_failed_rebuild_leaves_the_live_pool_serving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A factory that fails on rotation is reported and the pool that was
    serving keeps serving: the lifespan never swaps in a pool it did not
    get."""
    provider = _LeaseProvider(lease_duration=None)
    factory = _lease_factory(provider, configured=3600.0)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                attempted = asyncio.Event()

                async def _fail(**_: Any) -> _FakePool:
                    attempted.set()
                    raise RuntimeError("vault sealed")

                create_pool.side_effect = _fail
                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(attempted, timeout=5.0)
                # The failure is handled on the rotation task; yield until
                # it has logged and gone back to waiting.
                for _ in range(20):
                    await asyncio.sleep(0)
                assert app.state.taskq_pg_pool is built[0]
                assert built[0].closed.is_set() is False
    entry = next(e for e in logs if e["event"] == "credentials-reload-failed")
    assert entry["error_type"] == "RuntimeError"
    assert entry["cause"] == "trigger"


async def test_a_below_floor_rebuild_is_closed_and_never_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rotation refuses an unsupported replacement before swapping the live pool."""
    provider = _LeaseProvider(lease_duration=None)
    factory = _lease_factory(provider, configured=3600.0)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                replacement = _FakePool("below-floor", server_version_num=170005)

                async def _below_floor(**_: Any) -> _FakePool:
                    return replacement

                create_pool.side_effect = _below_floor
                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(replacement.closed, timeout=5.0)
                for _ in range(20):
                    await asyncio.sleep(0)
                assert app.state.taskq_pg_pool is built[0]
                assert built[0].closed.is_set() is False

    entry = next(e for e in logs if e["event"] == "credentials-reload-failed")
    assert entry["error_type"] == "UnsupportedPostgresVersionError"


async def test_a_rejected_rebuild_preserves_the_live_pools_active_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused replacement must not relax the cadence of the pool still serving."""
    provider = _LeaseProvider(lease_duration=120)
    schedule = ReloadSchedule(configured=10_000.0, cap_by_lease=True)
    factory = make_pg_pool_factory("postgresql://u:p@h:5432/db", provider, reload_schedule=schedule)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool):
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                assert schedule.interval == 60.0
                provider.lease_duration = 7200
                replacement = _FakePool("below-floor", server_version_num=170005)

                async def _below_floor(**_: Any) -> _FakePool:
                    return replacement

                create_pool.side_effect = _below_floor
                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(replacement.closed, timeout=5.0)

                assert app.state.taskq_pg_pool is built[0]
                assert schedule.interval == 60.0


async def test_ui_shutdown_releases_the_closed_pools_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A closed admin pool must not keep capping a schedule shared by embedders."""
    provider = _LeaseProvider(lease_duration=120)
    schedule = ReloadSchedule(cap_by_lease=True)
    factory = make_pg_pool_factory("postgresql://u:p@h/db", provider, reload_schedule=schedule)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool):
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                assert schedule.interval == 60.0

    assert built[0].closed.is_set()
    assert schedule.interval is None
    assert schedule.pins_pair is False


async def test_admin_routes_read_the_rotated_pool_through_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An admin route resolves its pool per request from
    ``app.state.taskq_pg_pool``: after a rotation the route reads the
    replacement pool — the one live reference, with no legacy mirror to
    drift out of sync."""
    import httpx

    provider = _LeaseProvider(lease_duration=None)
    factory = _lease_factory(provider, configured=3600.0)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory)

    with patch("asyncpg.create_pool", new=create_pool):
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(built[0].closed, timeout=5.0)
                assert app.state.taskq_pg_pool is built[1]

                # The route's own read: HEAD on the admin SSE feed runs the
                # handler — the SSE slot acquire and the per-request pool
                # resolution — and short-circuits the body. The replacement
                # pool must be the one the handler touched.
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    head = await client.head("/admin/sse/queues")
                assert head.status_code == 200
    assert built[1].get_max_size_calls >= 1, (
        "the admin route did not read the rotated pool from app.state.taskq_pg_pool"
    )
    assert built[0].get_max_size_calls == 0, "the route must not read the pre-rotation pool"


# ── Provider lifecycle ────────────────────────────────────────────────


class _ClosingProvider(_LeaseProvider):
    def __init__(self) -> None:
        super().__init__(lease_duration=None)
        self.closed = 0

    async def aclose(self) -> None:
        self.closed += 1


async def test_ui_serve_closes_its_providers_after_the_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The providers this process loaded are released at lifespan exit,
    after the pool built through them has closed."""
    import uvicorn

    provider = _ClosingProvider()
    factory = _lease_factory(provider, configured=3600.0)
    _built, create_pool = _pools()
    order: list[str] = []
    original_close = _FakePool.close

    async def _recording_close(self: _FakePool) -> None:
        order.append("pool")
        await original_close(self)

    monkeypatch.setattr(_FakePool, "close", _recording_close)

    async def _recording_aclose() -> None:
        order.append("provider")
        provider.closed += 1

    provider.aclose = _recording_aclose  # type: ignore[method-assign]  # Why: recording seam on the test's own fake.

    captured: dict[str, Any] = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.setdefault("app", app))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    from taskq.cli import _ui_serve

    _ui_serve(
        "postgresql://u:p@h:5432/db",
        "taskq",
        None,
        "127.0.0.1",
        9999,
        False,
        TaskQSettings.load(),
        pool_factory=factory,
        providers=[provider],
    )
    app = captured["app"]
    with patch("asyncpg.create_pool", new=create_pool):
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                assert provider.closed == 0
    assert provider.closed == 1
    assert order == ["pool", "provider"]

"""`taskq ui serve` rotates a provider-backed admin pool.

A provider that issues a username-bearing pair (Vault dynamic credentials)
pins the admin pool to that pair for its life, so without a rebuild every
connection recycled after the lease expires fails authentication. The UI
lifespan therefore runs the same rebuild loop the worker's coordinator
does: on SIGHUP, and on the cadence derived from the granted lease (or
TASKQ_RELOAD_INTERVAL). The lifespan is driven directly (not through a
test client) so the signal handler lands on this loop and the swap is
observed on ``app.state``.

The same app carries the mutation Backend this command builds when the
deployment enables admin actions, so the module also pins that wiring and
that every operator mutation resolves the pool serving at the moment it runs.
"""

from __future__ import annotations

import asyncio
import os
import signal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import structlog.testing

pytest.importorskip("fastapi")

from taskq._ids import new_job_id
from taskq.auth import PgCredential, ReloadSchedule, make_pg_pool_factory
from taskq.backend._protocol import EnqueueArgs, JobFilter
from taskq.backend.postgres import PostgresBackend
from taskq.dlq import DeadLetterFilter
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
        # Every connection checkout, counted so a test can say which pool a
        # request resolved. ``saturated`` makes the next checkout time out the
        # way an exhausted pool does, which is how a test observes a request's
        # first checkout without letting SQL reach this stub.
        self.acquires = 0
        self.saturated = False

    def acquire(self, timeout: float | None = None) -> Any:
        self.acquires += 1
        if self.saturated:
            raise TimeoutError
        # The startup and rotation probes read startup metadata, so their
        # checkout settles without adding a statement to these lifecycle tests.
        return pg_capability_checkout(self.server_version_num)

    def get_max_size(self) -> int:
        # The admin SSE routes read the pool's size face when reserving a
        # dedicated LISTEN connection; counting the calls makes the route's
        # per-request pool read observable across a rotation.
        self.get_max_size_calls += 1
        return 4

    def get_size(self) -> int:
        return 1

    def get_idle_size(self) -> int:
        return 1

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


def _capture_ui_app(
    monkeypatch: pytest.MonkeyPatch,
    pool_factory: Any,
    *,
    admin_actions_enabled: bool = False,
) -> Any:
    """Build the served app through the real command, one settings load.

    *admin_actions_enabled* is set in the environment before the settings load
    so the command resolves its own switch; ``pool_factory=None`` is the
    raw-DSN shape, which arms no credential rotation.
    """
    import uvicorn

    captured: dict[str, Any] = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: captured.setdefault("app", app))
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true" if admin_actions_enabled else "false")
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

    async def _create_pool(*_: Any, **__: Any) -> _FakePool:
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


# ── Admin mutations and the pool they resolve ─────────────────────────


@pytest.mark.parametrize("actions_enabled", [True, False], ids=["enabled", "disabled"])
async def test_initial_admin_backend_wiring_follows_the_actions_switch(
    monkeypatch: pytest.MonkeyPatch, actions_enabled: bool
) -> None:
    """A raw-DSN server serves mutations only when the deployment enabled
    them: ``TASKQ_ADMIN_ACTIONS_ENABLED=true`` mounts one Backend built over
    this process's admin pool, and the default read-only deployment stays
    without one. Raw-DSN serving arms no rotation loop, so this pins the
    initial wiring alone."""
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, None, admin_actions_enabled=actions_enabled)

    with patch("asyncpg.create_pool", new=create_pool):
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                backend: Any = app.state.taskq_backend
                if actions_enabled:
                    assert isinstance(backend, PostgresBackend)
                    assert backend.schema == "taskq"
                    assert len(built) == 1, (
                        "the Backend reuses the admin pool instead of opening its own"
                    )
                else:
                    assert backend is None, (
                        "a read-only deployment must not mount a mutation backend"
                    )
                    import httpx

                    checkouts = built[0].acquires
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app), base_url="http://test"
                    ) as client:
                        client.cookies.set("taskq_csrf_token", "csrf-token")
                        response = await client.post(
                            f"/admin/jobs/{new_job_id()}/cancel",
                            data={"csrf_token": "csrf-token"},
                        )
                    assert response.status_code == 403
                    assert "TASKQ_ADMIN_ACTIONS_ENABLED=false" in response.json()["detail"]
                    assert built[0].acquires == checkouts, (
                        "the actions gate must refuse before any mutation checkout"
                    )


_MUTATION_ROUTES: tuple[tuple[str, dict[str, str], str], ...] = (
    ("/admin/jobs/{job_id}/cancel", {}, "admin-mutation"),
    ("/admin/jobs/{job_id}/retry", {}, "admin-mutation"),
    ("/admin/jobs/{job_id}/snooze", {"delay_seconds": "900"}, "admin"),
    # The bulk cancel's first checkout is its review probe, which runs
    # through the bounded mutation view over the backend's live worker pool
    # (the standalone UI's is the rotated admin pool) so the reviewed set
    # and the written set come from one store.
    (
        "/admin/jobs/bulk-cancel",
        {"queue": "default", "confirm": "on"},
        "admin-mutation",
    ),
    ("/admin/schedules/{schedule_id}/run", {}, "admin"),
    ("/admin/dead-letters/{dead_letter_id}/redrive", {}, "admin-mutation"),
    (
        "/admin/dead-letters/{dead_letter_id}/discard",
        {"reason": "retire this episode"},
        "admin-mutation",
    ),
)


@pytest.mark.parametrize(
    ("path", "form", "role"),
    _MUTATION_ROUTES,
    ids=[route[0].rsplit("/", 1)[-1] for route in _MUTATION_ROUTES],
)
async def test_mutation_routes_check_out_the_pool_live_after_a_rotation(
    monkeypatch: pytest.MonkeyPatch, path: str, form: dict[str, str], role: str
) -> None:
    """Every operator mutation resolves its pool per request from
    ``app.state``: after a rotation the checkout lands on the replacement pool
    and the retired pool sees none.

    Cancel, retry, and the dead-letter mutations check out through the bounded
    mutation view over the backend's live worker pool (role
    ``admin-mutation``). Snooze runs its own transaction on the admin pool, and
    run-now reads its schedule and actor configuration there first (role
    ``admin``). Both pools are saturated for the request, so it stops at its
    first checkout and reports the bounded 503. For cancel, retry, and run-now
    that first checkout is their read preflight; the next test drives the write
    methods themselves through the same dependency."""
    import httpx

    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_DLQ_REDRIVE", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_ALLOW_BULK_CANCEL", "true")
    provider = _LeaseProvider(lease_duration=None)
    factory = _lease_factory(provider, configured=3600.0)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory, admin_actions_enabled=True)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(built[0].closed, timeout=5.0)
                retired, rotated = built
                assert app.state.taskq_pg_pool is rotated
                retired_checkouts, rotated_checkouts = retired.acquires, rotated.acquires
                retired.saturated = rotated.saturated = True

                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    client.cookies.set("taskq_csrf_token", "csrf-token")
                    response = await client.post(
                        path.format(
                            job_id=new_job_id(),
                            schedule_id=new_job_id(),
                            dead_letter_id=new_job_id(),
                        ),
                        data={"csrf_token": "csrf-token", **form},
                    )

    assert response.status_code == 503
    assert response.headers["Retry-After"] == "2"
    assert "TASKQ_ADMIN_ACQUIRE_TIMEOUT" in response.json()["detail"]
    assert rotated.acquires > rotated_checkouts
    assert retired.acquires == retired_checkouts, (
        "the retired pool must receive no post-rotation mutation checkout"
    )
    assert [entry["role"] for entry in logs if entry["event"] == "pool-acquire-timeout"] == [
        role
    ], "the mutation checked out through a different role than its own"


@pytest.mark.parametrize(
    "method",
    [
        "enqueue",
        "write_cancel_request",
        "retry_job",
        "cancel_where",
        "list_cancel_candidates",
        "snooze_job",
        "redrive_dead_letter",
        "redrive_dead_letters",
        "discard_dead_letters",
    ],
)
async def test_mutation_view_methods_check_out_the_pool_live_after_a_rotation(
    monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    """Every pool-owning method on the bounded mutation view resolves the
    replacement pool.

    This reaches past the routes' read preflights and invokes each
    pool-owning method through the real ``get_backend`` dependency -
    including ``list_cancel_candidates``, the bulk-cancel review probe, so
    the reviewed population is read from the same live pool the write
    drains. The saturated replacement answers the bounded 503 before SQL,
    making the checkout's pool identity the observable without a fake SQL
    engine."""
    from fastapi import HTTPException

    from taskq.web.admin._factory import get_backend

    provider = _LeaseProvider(lease_duration=None)
    factory = _lease_factory(provider, configured=3600.0)
    built, create_pool = _pools()
    app = _capture_ui_app(monkeypatch, factory, admin_actions_enabled=True)

    with patch("asyncpg.create_pool", new=create_pool), structlog.testing.capture_logs() as logs:
        async with asyncio.timeout(10):
            async with app.router.lifespan_context(app):
                os.kill(os.getpid(), signal.SIGHUP)
                await wait_for(built[0].closed, timeout=5.0)
                retired, rotated = built
                retired_checkouts = retired.acquires
                rotated_checkouts = rotated.acquires
                retired.saturated = rotated.saturated = True
                backend = get_backend(SimpleNamespace(app=app))
                assert backend is not None
                job_id = new_job_id()
                calls: dict[str, tuple[tuple[Any, ...], dict[str, Any]]] = {
                    "enqueue": (
                        (
                            EnqueueArgs(
                                id=job_id,
                                actor="rotation-test",
                                queue="default",
                                payload={},
                                max_attempts=3,
                                retry_kind="transient",
                                scheduled_at=None,
                            ),
                        ),
                        {},
                    ),
                    "write_cancel_request": ((job_id, None), {}),
                    "retry_job": ((job_id,), {}),
                    "cancel_where": ((JobFilter(queue="default"), None), {"max_affected": 2}),
                    "list_cancel_candidates": ((JobFilter(queue="default"),), {"limit": 2}),
                    "snooze_job": (
                        (job_id,),
                        {"delay_seconds": 60, "operator_subject": "ops@example.com"},
                    ),
                    "redrive_dead_letter": ((job_id,), {}),
                    "redrive_dead_letters": ((DeadLetterFilter(),), {}),
                    "discard_dead_letters": (([job_id],), {"reason": "retire this episode"}),
                }
                args, kwargs = calls[method]
                with pytest.raises(HTTPException) as raised:
                    await getattr(backend, method)(*args, **kwargs)

    assert raised.value.status_code == 503
    assert raised.value.headers == {"Retry-After": "2"}
    assert rotated.acquires > rotated_checkouts
    assert retired.acquires == retired_checkouts
    assert [entry["role"] for entry in logs if entry["event"] == "pool-acquire-timeout"] == [
        "admin-mutation"
    ]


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

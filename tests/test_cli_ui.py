"""Tests for taskq.cli ui sub-app: serve command and settings resolution."""

import asyncio
import json
import subprocess
import sys
from collections.abc import Generator
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import structlog.types
from typer.testing import CliRunner

from taskq.cli import app
from taskq.settings import TaskQSettings
from taskq.testing.assertions import plain_cli_output
from tests._migrate_cli_fakes import clean_cli_subprocess_env
from tests._pg_capability_stub import pg_capability_checkout, server_version_metadata

_REPO_ROOT = Path(__file__).resolve().parents[1]

pytestmark = [pytest.mark.otel]

runner = CliRunner()


def _make_fake_serve(calls: dict[str, object]) -> object:
    def _fake_serve(
        pg_dsn: str,
        schema: str,
        redis_url: str | None,
        host: str,
        port: int,
        run_migrate: bool = False,
        settings: object = None,
        **_kwargs: object,
    ) -> None:
        calls["pg_dsn"] = pg_dsn
        calls["schema"] = schema
        calls["redis_url"] = redis_url
        calls["host"] = host
        calls["port"] = port
        calls["run_migrate"] = run_migrate

    return _fake_serve


def _invoke_serve(
    monkeypatch: object, extra_args: list[str] | None = None, env: dict[str, str] | None = None
) -> dict[str, object]:
    import taskq.cli as cli_mod

    calls: dict[str, object] = {}
    monkeypatch.setattr(cli_mod, "_ui_serve", _make_fake_serve(calls))  # type: ignore[arg-type] # Why: monkeypatch stub; runtime duck-type is compatible.
    args = ["ui", "serve", *(extra_args or [])]
    runner.invoke(app, args, env=env)
    return calls


def _dev_settings(monkeypatch: pytest.MonkeyPatch) -> TaskQSettings:
    """Load TaskQSettings with TASKQ_ENVIRONMENT=dev so create_router's
    fail-closed auth check doesn't raise."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    return TaskQSettings.load()


# ── ui_app is wired into root Typer app ──────────────────────────────────


def test_ui_sub_app_registered() -> None:
    """ui_app is wired into root Typer app - 'taskq ui --help' succeeds."""
    result = runner.invoke(app, ["ui", "--help"])
    assert result.exit_code == 0, result.stderr
    assert "serve" in plain_cli_output(result.output).lower()


def test_ui_serve_help_displays_options() -> None:
    """taskq ui serve --help shows all CLI options."""
    result = runner.invoke(app, ["ui", "serve", "--help"])
    assert result.exit_code == 0, result.stderr
    plain = plain_cli_output(result.output)
    for opt in ("--pg-dsn", "--schema", "--redis-url", "--host", "--port"):
        assert opt in plain


# ── Settings resolution: dotenvmodel defaults ────────────────────────────


def test_ui_serve_resolves_dsn_from_settings(monkeypatch: object) -> None:
    """When --pg-dsn is not passed, DSN falls back to TaskQSettings.pg_dsn."""
    calls = _invoke_serve(
        monkeypatch,
        env={"TASKQ_PG_DSN": "postgresql://u:p@h:5432/db"},
    )
    assert calls["pg_dsn"] == "postgresql://u:p@h:5432/db"
    assert calls["schema"] == "taskq"
    assert calls["host"] == "0.0.0.0"  # noqa: S104 # Why: verifying the default bind address, not a real bind.
    assert calls["port"] == 8080
    assert calls["redis_url"] is None


def test_ui_serve_cli_overrides_settings(monkeypatch: object) -> None:
    """CLI flags override dotenvmodel settings values."""
    calls = _invoke_serve(
        monkeypatch,
        extra_args=[
            "--pg-dsn",
            "postgresql://cli:host@db:5432/mydb",
            "--schema",
            "custom",
            "--redis-url",
            "redis://clihost:6379/0",
            "--host",
            "127.0.0.1",
            "--port",
            "9090",
        ],
    )
    assert calls["pg_dsn"] == "postgresql://cli:host@db:5432/mydb"
    assert calls["schema"] == "custom"
    assert calls["redis_url"] == "redis://clihost:6379/0"
    assert calls["host"] == "127.0.0.1"
    assert calls["port"] == 9090


def test_ui_serve_rejects_a_driver_dsn_without_echoing_its_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SQLAlchemy DSN flag fails before serving with an actionable, secret-free error."""
    import taskq.cli as cli_mod

    serve_called = False

    def _record_serve(*_args: object, **_kwargs: object) -> None:
        nonlocal serve_called
        serve_called = True

    monkeypatch.setattr(cli_mod, "_ui_serve", _record_serve)
    dsn = "postgresql+asyncpg://cli-user:cli-secret@cli-db-host:5432/taskq"

    result = runner.invoke(app, ["ui", "serve", "--pg-dsn", dsn])

    assert result.exit_code == 1
    assert not serve_called
    stderr = plain_cli_output(result.stderr)
    assert "TASKQ_PG_DSN" in stderr
    assert "postgresql+asyncpg" in stderr
    assert "postgresql or postgres" in stderr
    assert "cli-secret" not in stderr
    assert "cli-db-host" not in stderr


def test_ui_serve_host_port_from_env(monkeypatch: object) -> None:
    """TASKQ_ADMIN_HOST and TASKQ_ADMIN_PORT env vars flow through settings."""
    calls = _invoke_serve(
        monkeypatch,
        env={
            "TASKQ_PG_DSN": "postgresql://u:p@h:5432/db",
            "TASKQ_ADMIN_HOST": "192.168.1.1",
            "TASKQ_ADMIN_PORT": "3000",
        },
    )
    assert calls["host"] == "192.168.1.1"
    assert calls["port"] == 3000


def test_ui_serve_direct_tls_validates_the_cli_dsn_not_the_overridden_env_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A valid --pg-dsn wins before load-time direct-TLS validation runs."""
    calls: dict[str, object] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", _make_fake_serve(calls))
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://u:p@env-host/db")
    monkeypatch.setenv("TASKQ_ADMIN_HOST", "192.0.2.10")

    result = runner.invoke(
        app,
        ["ui", "serve", "--pg-dsn", "postgresql://u:p@cli-host/db?sslmode=verify-full"],
    )

    assert result.exit_code == 0, result.stderr
    assert calls["pg_dsn"] == "postgresql://u:p@cli-host/db?sslmode=verify-full"
    assert calls["host"] == "192.0.2.10", "other environment settings must survive the DSN override"


def test_ui_serve_redis_url_from_env(monkeypatch: object) -> None:
    """TASKQ_REDIS_URL env var (shared with worker) flows through to redis_url."""
    calls = _invoke_serve(
        monkeypatch,
        env={
            "TASKQ_PG_DSN": "postgresql://u:p@h:5432/db",
            "TASKQ_REDIS_URL": "redis://redis-host:6379/1",
        },
    )
    assert calls["redis_url"] == "redis://redis-host:6379/1"


def test_ui_serve_schema_from_env(monkeypatch: object) -> None:
    """TASKQ_SCHEMA_NAME env var (shared with worker) flows through to schema."""
    calls = _invoke_serve(
        monkeypatch,
        env={
            "TASKQ_PG_DSN": "postgresql://u:p@h:5432/db",
            "TASKQ_SCHEMA_NAME": "myschema",
        },
    )
    assert calls["schema"] == "myschema"


# ── _ui_serve wires FastAPI + router correctly ──────────────────────────


def test_ui_serve_lifespan_mounts_admin_router(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_ui_serve lifespan creates pool, mounts router, sets app.state, and closes pool on shutdown."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager

    from fastapi import FastAPI

    from taskq.web.admin import create_router, setup_admin_state

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    pool_closed = False

    class _FakeConn:
        def get_server_version(self) -> object:
            # The admin pool's open-time capability probe reads startup
            # metadata, as a real connection answers it.
            return server_version_metadata()

        def transaction(self, *, readonly: bool = False) -> object:
            del readonly

            @asynccontextmanager
            async def _tx() -> AsyncGenerator[None]:
                yield

            return _tx()

        async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
            return []

        async def execute(self, query: str, *args: object) -> str:
            return "SELECT 1"

    class _FakeAcquire:
        async def __aenter__(self) -> _FakeConn:
            return _FakeConn()

        async def __aexit__(self, *a: object) -> None:
            pass

    class _CloseablePool:
        def acquire(self, *, timeout: float | None = None) -> _FakeAcquire:
            return _FakeAcquire()

        async def close(self) -> None:
            nonlocal pool_closed
            pool_closed = True

    pool = _CloseablePool()

    @asynccontextmanager
    async def lifespan(fa_app: FastAPI) -> AsyncGenerator[None]:
        bundle = create_router(pool, schema="taskq", redis_client=None)

        setup_admin_state(fa_app, bundle)
        fa_app.include_router(bundle.router, prefix="/admin")

        yield

        await pool.close()

    fa_app = FastAPI(lifespan=lifespan)

    from fastapi.testclient import TestClient

    with TestClient(fa_app) as client:
        response = client.get("/admin/queues")
        assert response.status_code == 200

    assert pool_closed, "lifespan shutdown did not close the pool"


# ── Regression: _ui_serve calls uvicorn.run directly (no nested asyncio.run) ──


def test_ui_serve_calls_uvicorn_run_with_correct_args(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real _ui_serve invokes uvicorn.run(app, host, port) - no asyncio.Runner wrapping.

    Regression for nested-asyncio.run RuntimeError: _ui_serve must be
    synchronous so uvicorn.run() can create its own event loop.
    """
    import uvicorn

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app
        captured["kwargs"] = kwargs

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)

    from taskq.cli import _ui_serve

    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    uvicorn_kwargs = captured.get("kwargs")
    assert isinstance(uvicorn_kwargs, dict)
    assert uvicorn_kwargs.get("host") == "127.0.0.1"
    assert uvicorn_kwargs.get("port") == 9999
    assert captured["app"] is not None

    from fastapi import FastAPI

    assert isinstance(captured["app"], FastAPI)


# ── _ui_serve lifespan body: pool creation, redis, migrate, admin mount ──


class _FakePool:
    """Fake asyncpg.Pool stand-in accepted by create_router.

    Awaitable and an async context manager (mirroring the real Pool, whose
    ``__aexit__`` calls ``close()``), with close()/terminate() tracking and
    a hang gate for bounded-close tests: clear close_wait to make close()
    block forever (dead PG). Mirrors the _FakePool conventions in
    tests/test_worker_deps_teardown.py.
    """

    def __init__(self) -> None:
        self.close_calls = 0
        self.close_wait = asyncio.Event()
        self.close_wait.set()  # close() completes instantly by default
        self.closed = False
        self.terminated = False

    def acquire(self, timeout: float | None = None) -> Any:
        # The admin pool's open-time capability probe checkout (see
        # tests/_pg_capability_stub); its metadata settles the probe without a
        # statement.
        return pg_capability_checkout()

    def __await__(self) -> Generator[object, None, "_FakePool"]:
        async def _self() -> "_FakePool":
            return self

        return _self().__await__()

    async def __aenter__(self) -> "_FakePool":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()  # mirrors real Pool.__aexit__

    async def close(self) -> None:
        self.close_calls += 1
        await self.close_wait.wait()
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True
        self.close_wait.set()


class _FakeAsyncCM:
    """Generic async context manager yielding a fixed value.

    Also awaitable (returns the value), mirroring asyncpg.create_pool's
    return - the lifespan code can either enter it as a CM or await it.
    """

    def __init__(self, value: object) -> None:
        self._value = value
        self.entered = False
        self.exited = False

    def __await__(self) -> Generator[object, None, object]:
        async def _value() -> object:
            return self._value

        return _value().__await__()

    async def __aenter__(self) -> object:
        self.entered = True
        return self._value

    async def __aexit__(self, *exc_info: object) -> None:
        self.exited = True


class _FakeRedis:
    """Fake redis.asyncio.Redis for UI-lifespan bounded-close tests.

    Supports both lifecycle styles: async-CM (unguarded enter_async_context
    path) and explicit initialize() + pushed bounded-aclose callback
    (the guarded path). aclose() blocks while aclose_wait is cleared (hung
    broker). Mirrors the _FakeRedisClient conventions in
    tests/test_jobs_client.py.
    """

    def __init__(self) -> None:
        self.initialize_calls = 0
        self.aclose_calls = 0
        self.aclose_wait = asyncio.Event()
        self.aclose_wait.set()  # aclose() completes instantly by default

    async def initialize(self) -> "_FakeRedis":
        self.initialize_calls += 1
        return self

    async def aclose(self) -> None:
        self.aclose_calls += 1
        await self.aclose_wait.wait()

    async def __aenter__(self) -> "_FakeRedis":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class _FakeRedisInitializeRaises(_FakeRedis):
    """_FakeRedis whose initialize() fails (broker down at startup).

    from_url() has already allocated the connection pool by the time
    initialize() runs, so a raising eager setup must still be followed by
    aclose() during unwind.
    """

    async def initialize(self) -> "_FakeRedis":
        self.initialize_calls += 1
        raise ConnectionError("broker down")


class _FakeRedisAcloseRaises(_FakeRedis):
    """_FakeRedis whose aclose() fails (broker error at teardown)."""

    async def aclose(self) -> None:
        self.aclose_calls += 1
        raise ConnectionError("broker gone")


def test_ui_serve_lifespan_creates_pool_and_redirects_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_ui_serve's lifespan creates a pg pool via asyncpg.create_pool and mounts /admin.

    Also covers the root-path redirect route (GET / -> 307 to /admin/).
    """
    import uvicorn

    import taskq.cli as cli_mod

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)

    pool = _FakePool()
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", lambda *a, **kw: pool)

    from taskq.cli import _ui_serve

    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)

    with TestClient(app) as client:
        response = client.get("/", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["location"] == "/admin/"

    assert pool.closed is True
    assert pool.terminated is False


def test_ui_serve_serves_the_fleet_overview_landing_page_and_api(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq ui serve`` mounts the Fleet overview console at ``/admin/`` and
    its JSON document at ``/admin/api/fleet``."""
    import uvicorn
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import taskq.cli as cli_mod
    from taskq.cli import _ui_serve
    from tests.web_admin import RENDER_ONLY_SCRIPTS, ClosableStubPool

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    pool = ClosableStubPool()
    pool.scripts.update(RENDER_ONLY_SCRIPTS)

    async def _create_pool(*_args: object, **_kwargs: object) -> ClosableStubPool:
        return pool

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _create_pool)

    settings = _dev_settings(monkeypatch)
    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    served_app = captured["app"]
    assert isinstance(served_app, FastAPI)

    with TestClient(served_app) as client:
        landing = client.get("/admin/")
        assert landing.status_code == 200, landing.text[:400]
        assert landing.headers["content-type"].startswith("text/html")
        assert "Fleet overview" in landing.text

        api = client.get("/admin/api/fleet")
        assert api.status_code == 200, api.text[:400]
        assert set(api.json()) == {
            "window",
            "as_of",
            "cache_age_s",
            "cache_ttl_s",
            "failures",
            "claim_latency",
            "dead_letters",
            "queues_truncated",
            "queues",
        }

    assert pool.closed is True


def test_ui_serve_hands_its_loaded_settings_to_the_admin_router(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq ui serve`` already loaded the settings it resolved every other
    option from, so the admin router serves from that instance instead of
    loading a second one. The ambient environment is then made unloadable: a
    duplicate load fails startup rather than quietly re-reading it."""
    import uvicorn

    import taskq.cli as cli_mod

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", lambda *a, **kw: _FakePool())

    settings = _dev_settings(monkeypatch)
    monkeypatch.setenv("TASKQ_ADMIN_ACQUIRE_TIMEOUT", "not-a-number")

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from taskq.cli import _ui_serve

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        # A dynamic admin route that reads no page data: it still runs the
        # router's pool dependency and request caches, so the fake pool (which
        # answers only the capability probe) proves the mount serves rather
        # than merely serving its static assets.
        mode = client.get("/admin/sse/mode")
        assert mode.status_code == 200
        assert mode.json() == {"realtime": False}
        assert app.state.taskq_settings is settings


# ── Bounded pool close at lifespan exit ─────────────────────────────────
#
# The lifespan entered the pool on the AsyncExitStack (``Pool.__aexit__``
# → unbounded ``close()``) - a dead PG could wedge UI shutdown. These
# tests pin the bounded-close discipline (asyncio.wait_for + terminate on
# timeout) applied via ``close_pool_bounded``; the shrink seam is the
# same module-global monkeypatch convention as
# tests/test_worker_deps_teardown.py. The lifespan is driven directly
# (not via TestClient) so ``asyncio.timeout`` can bound the red state.


async def _stub_check_live_ok() -> tuple[bool, str]:
    return True, "ok"


def _stub_worker_health_check_live(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the CLI's imported check_live off the real event-loop probe.

    The CLI lifespan imports check_live by name. Under host CPU preemption its
    10 ms probe can miss CHECK_LIVE_TIMEOUT_SECS and flip /live to 503, which
    these wiring and auth tests are not meant to measure.
    """
    import taskq.worker.health as worker_health

    monkeypatch.setattr(worker_health, "check_live", _stub_check_live_ok)


def _capture_app_for_lifespan(
    monkeypatch: pytest.MonkeyPatch,
    pool: _FakePool,
    redis_client: _FakeRedis | None = None,
    redis_url: str | None = None,
    pool_kwargs: dict[str, object] | None = None,
) -> object:
    """Run _ui_serve with a stubbed uvicorn.run and return the FastAPI app.

    When redis_client is given, redis.asyncio.from_url is patched to return
    it and _ui_serve is invoked with *redis_url* (a placeholder when the
    caller passes none). When pool_kwargs is given, it receives the keyword
    arguments asyncpg.create_pool was called with.
    """
    import uvicorn

    import taskq.cli as cli_mod

    _stub_worker_health_check_live(monkeypatch)
    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    def _create_pool(*_args: object, **kwargs: object) -> _FakePool:
        if pool_kwargs is not None:
            pool_kwargs.update(kwargs)
        return pool

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _create_pool)

    if redis_client is not None:
        import redis.asyncio as aioredis

        monkeypatch.setattr(aioredis, "from_url", lambda *a, **kw: redis_client)
        if redis_url is None:
            redis_url = "redis://localhost:6379/0"

    from taskq.cli import _ui_serve

    settings = _dev_settings(monkeypatch)
    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=redis_url,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )
    return captured["app"]


async def test_ui_serve_lifespan_terminates_hung_pool_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung pool close at lifespan exit (dead PG) is terminated after the
    bounded timeout and lifespan shutdown completes."""
    import taskq.cli as cli_mod

    monkeypatch.setattr(cli_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    pool = _FakePool()
    pool.close_wait.clear()  # close() blocks forever from now on
    app = _capture_app_for_lifespan(monkeypatch, pool)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    # Why the outer timeout: unguarded, lifespan exit awaits Pool.__aexit__
    # (unbounded close), so the red state would hang forever instead of
    # failing fast.
    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            pass

    assert pool.terminated is True
    assert pool.close_calls == 1


async def test_ui_serve_lifespan_fast_pool_close_not_terminated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Healthy pool close at lifespan exit: closed once, never terminated.
    A no-regression pin."""
    pool = _FakePool()
    app = _capture_app_for_lifespan(monkeypatch, pool)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            pass

    assert pool.closed is True
    assert pool.close_calls == 1
    assert pool.terminated is False


async def test_ui_serve_lifespan_tears_down_admin_state_after_closing_the_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The standalone UI leaves no admin wiring behind at shutdown, and the
    bounded pool close still sees the live pool: teardown runs after it, so a
    shutdown close is never the thing that hits a deleted state key."""
    from fastapi import FastAPI

    from taskq.web.admin._state import _ADMIN_STATE_ATTRS  # pyright: ignore[reportPrivateUsage]  # Why: the key inventory is what the teardown contract sweeps.

    pool = _FakePool()
    served_pools: list[object] = []
    app = _capture_app_for_lifespan(monkeypatch, pool)
    assert isinstance(app, FastAPI)
    original_close = pool.close

    async def _close_recording_the_live_pool() -> None:
        served_pools.append(getattr(app.state, "taskq_pg_pool", None))
        await original_close()

    pool.close = _close_recording_the_live_pool  # type: ignore[method-assign]  # Why: observe what the shutdown close still sees on app.state.

    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            assert app.state.taskq_pg_pool is pool
            assert app.state.taskq_exception_handlers is not None

    assert served_pools and all(served is pool for served in served_pools), (
        "the pool close must run while the pool is still published on app.state"
    )
    assert not [attr for attr in _ADMIN_STATE_ATTRS if hasattr(app.state, attr)]


async def test_ui_without_migrate_refuses_a_below_floor_pool_and_closes_it(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The admin pool's own probe refuses before any route can serve SQL.

    Without ``--migrate`` no migration connection checks the floor, so removing
    this probe would let the UI start against an unsupported server. The
    rejected TaskQ-built pool must still be closed on the startup-failure path.
    """
    import typer

    class _BelowFloorPool(_FakePool):
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout(170005)

    pool = _BelowFloorPool()
    app = _capture_app_for_lifespan(monkeypatch, pool)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    with pytest.raises(typer.Exit) as exc_info:
        async with app.router.lifespan_context(app):
            pass

    assert exc_info.value.exit_code == 1
    assert "PostgreSQL 18.6 or newer" in capsys.readouterr().err
    assert pool.close_calls == 1
    assert not hasattr(app.state, "taskq_pg_pool"), (
        "the failed startup must not leave its half-wired pool binding behind"
    )


async def test_ui_without_migrate_refuses_a_failed_capability_probe_and_closes_pool(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An unanswered floor check is not evidence that the server is supported."""
    import typer

    class _UnavailablePool(_FakePool):
        def acquire(self, timeout: float | None = None) -> Any:
            raise OSError("database connection lost")

    pool = _UnavailablePool()
    app = _capture_app_for_lifespan(monkeypatch, pool)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    with pytest.raises(typer.Exit) as exc_info:
        async with app.router.lifespan_context(app):
            pass

    assert exc_info.value.exit_code == 1
    assert "capability probe failed" in capsys.readouterr().err
    assert pool.close_calls == 1


async def test_ui_capability_probe_timeout_is_bounded_and_closes_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A black-holed probe fails startup inside its bound, never forever."""
    import typer

    import taskq.cli as cli_mod

    class _WedgedAcquire:
        async def __aenter__(self) -> Any:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        async def __aexit__(self, *exc_info: object) -> None:
            return None

    class _WedgedPool(_FakePool):
        def acquire(self, timeout: float | None = None) -> Any:
            return _WedgedAcquire()

    monkeypatch.setattr(cli_mod, "_UI_POOL_COMMAND_TIMEOUT_SECS", 0.05)
    pool = _WedgedPool()
    app = _capture_app_for_lifespan(monkeypatch, pool)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    async with asyncio.timeout(1):
        with pytest.raises(typer.Exit) as exc_info:
            async with app.router.lifespan_context(app):
                pass

    assert exc_info.value.exit_code == 1
    assert pool.close_calls == 1


# ── Bounded redis close at lifespan exit ────────────────────────────────
#
# The lifespan entered the redis client on the AsyncExitStack
# (``Redis.__aexit__`` → shielded, unbounded ``aclose()``) - a hung broker
# could wedge UI shutdown. These tests pin the bounded-close discipline
# (asyncio.wait_for, log-and-continue - Redis has no terminate()) applied
# via ``close_redis_bounded``, and the preserved eager-initialize
# semantics of ``Redis.__aenter__``. The shrink seam is the same
# module-global monkeypatch convention as the pool tests above; the
# lifespan is driven directly so ``asyncio.timeout`` can bound the red
# state.


async def test_ui_serve_redis_initialize_timeout_redacts_the_broker_password(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The startup timeout names the broker, never its password.

    ``RedisDsn`` masks the password in ``repr`` only - ``str`` stays the real
    connection string so the client library can dial it. Interpolating that
    string into the timeout message shipped the credential to stderr, the
    log store, and every span that records the exception.
    """
    import taskq.cli as cli_mod

    class _HangingRedis(_FakeRedis):
        async def initialize(self) -> "_HangingRedis":
            self.initialize_calls += 1
            await asyncio.Event().wait()  # never returns: the broker is black-holed
            raise AssertionError("unreachable")

    monkeypatch.setattr(cli_mod, "_UI_FACTORY_TIMEOUT_SECS", 0.05)
    app = _capture_app_for_lifespan(
        monkeypatch,
        _FakePool(),
        _HangingRedis(),
        redis_url="redis://:s3cret-broker-pw@cache.internal:6379/0",
    )

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    with pytest.raises(TimeoutError) as exc_info:
        async with asyncio.timeout(5):
            async with app.router.lifespan_context(app):
                pass

    assert "s3cret-broker-pw" not in str(exc_info.value)
    assert "cache.internal" in str(exc_info.value)


async def test_ui_serve_lifespan_bounds_hung_redis_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung redis aclose at lifespan exit (hung broker) is bounded: the
    lifespan shutdown logs and continues instead of hanging (no terminate
    on redis - it has none)."""
    import structlog

    import taskq.cli as cli_mod

    monkeypatch.setattr(cli_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    redis_client = _FakeRedis()
    redis_client.aclose_wait.clear()  # aclose() blocks forever from now on
    app = _capture_app_for_lifespan(monkeypatch, _FakePool(), redis_client)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    # Why the outer timeout: unguarded, lifespan exit awaits Redis.__aexit__
    # (shielded, unbounded aclose), so the red state would hang forever
    # instead of failing fast.
    with structlog.testing.capture_logs() as captured:
        async with asyncio.timeout(5):
            async with app.router.lifespan_context(app):
                pass

    assert redis_client.initialize_calls == 1
    assert redis_client.aclose_calls == 1
    # Why the log assertion: redis has no terminate(), so the
    # redis-teardown-close-timeout event is the only positive signal that
    # the TimeoutError branch fired (as opposed to the generic
    # except-Exception branch, which logs redis-teardown-close-error).
    timeout_events = [e for e in captured if e.get("event") == "redis-teardown-close-timeout"]
    assert len(timeout_events) == 1, (
        f"expected 1 redis-teardown-close-timeout log, got {captured!r}"
    )
    # label= identifies which client hung (review N7) - the UI admin client,
    # matching the ui-admin pool label.
    assert timeout_events[0].get("label") == "ui-admin", (
        f"expected label=ui-admin on the timeout event, got {timeout_events[0]!r}"
    )


async def test_ui_serve_lifespan_fast_redis_close_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Healthy redis close at lifespan exit: aclose happens exactly once.
    A no-regression pin."""
    redis_client = _FakeRedis()
    app = _capture_app_for_lifespan(monkeypatch, _FakePool(), redis_client)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            pass

    assert redis_client.aclose_calls == 1


async def test_ui_serve_lifespan_redis_initialize_failure_still_closes_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A redis client whose initialize() fails (broker down at startup) is
    still closed during lifespan unwind: from_url() has already allocated
    the connection pool, so failed eager setup must not leak it. Pins that
    the bounded-close callback is pushed before initialize() is awaited."""
    redis_client = _FakeRedisInitializeRaises()
    app = _capture_app_for_lifespan(monkeypatch, _FakePool(), redis_client)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    with pytest.raises(ConnectionError, match="broker down"):
        async with asyncio.timeout(5):
            async with app.router.lifespan_context(app):
                pass

    assert redis_client.initialize_calls == 1
    assert redis_client.aclose_calls == 1


async def test_ui_serve_lifespan_redis_aclose_error_does_not_abort_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A redis aclose() that raises at lifespan exit does not abort the
    remaining teardown: the bounded close swallows the error and the pool
    close callback (pushed earlier, so unwound after redis - LIFO) still
    executes."""
    pool = _FakePool()
    redis_client = _FakeRedisAcloseRaises()
    app = _capture_app_for_lifespan(monkeypatch, pool, redis_client)

    from fastapi import FastAPI

    assert isinstance(app, FastAPI)
    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            pass

    assert redis_client.aclose_calls == 1
    assert pool.close_calls == 1


@pytest.mark.parametrize("direct_tls", [False, True])
def test_ui_serve_lifespan_runs_migration_when_requested(
    monkeypatch: pytest.MonkeyPatch, direct_tls: bool
) -> None:
    """_ui_serve's lifespan calls migrate_mod.apply_pending_locked when run_migrate=True,
    restricted to the pre phase.

    An automatic migrate-on-start path (`ui serve --migrate` or
    TASKQ_MIGRATE_ON_START) fires on process lifecycle events nobody
    sequences (a pod restart, a rollout, an autoscale event), not on an
    operator's deliberate decision. Applying every pending migration,
    post-phase included, would let one of those events close a
    rolling-deploy overlap window mid-rollout: post-phase migrations exist
    specifically to be withheld until the whole fleet is confirmed
    upgraded (see 01.00.03_01_pre_idempotency_scope.sql's PHASE
    OBLIGATIONS header). This path must restrict itself to phase="pre" so
    post-phase migrations stay behind the operator's explicit
    `taskq migrate up --phase post`.
    """
    from unittest.mock import AsyncMock

    import uvicorn

    import taskq.cli as cli_mod

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)

    pool = _FakePool()
    pool_kwargs: dict[str, object] = {}

    def _create_pool(*_args: object, **kwargs: object) -> _FakePool:
        pool_kwargs.update(kwargs)
        return pool

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _create_pool)
    apply_pending_locked_mock = AsyncMock(return_value=[])
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending_locked", apply_pending_locked_mock)

    from taskq.cli import _ui_serve

    pg_dsn = "postgresql://u:p@h:5432/db" + ("?sslmode=require" if direct_tls else "")
    if direct_tls:
        monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
        # The settings the process loads describe the same endpoint this call
        # dials: direct TLS with a DSN that cannot carry it is refused at load,
        # so an inconsistent pair cannot reach a pool builder.
        monkeypatch.setenv("TASKQ_PG_DSN", pg_dsn)
    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn=pg_dsn,
        schema="custom_schema",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=True,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)

    with TestClient(app):
        pass

    apply_pending_locked_mock.assert_awaited_once_with(
        pg_dsn,
        schema="custom_schema",
        phase="pre",
        direct_tls=direct_tls,
        connect_timeout=settings.pg_connect_timeout,
        prefer_sql=False,
    )
    if direct_tls:
        assert pool_kwargs["direct_tls"] is True
    else:
        assert "direct_tls" not in pool_kwargs
    assert pool_kwargs["init_size"] == 1
    # 'auto' on a static-DSN pool: one warm connection as the maintained floor.
    assert pool_kwargs["min_size"] == 1


async def test_ui_serve_static_pool_ceiling_is_the_public_admin_pool_max(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The static-DSN admin pool is built to ``UI_POOL_MAX``, and a fleet-wide
    ``TASKQ_POOL_MIN_SIZE`` floor above that ceiling is clamped to it: the
    ceiling is a constant, not a setting, so the UI must still boot.

    ``pool_size_kwargs`` refuses a floor above a pool's ceiling, so losing the
    clamp turns a valid fleet configuration into a refused startup.
    """
    from fastapi import FastAPI

    import taskq.cli as cli_mod
    from taskq.constants import UI_POOL_MAX

    pool_max = UI_POOL_MAX + 2
    monkeypatch.setattr(cli_mod, "UI_POOL_MAX", pool_max)
    # Valid for the fleet's role pools, above this pool's ceiling. Varying the
    # exported value proves the constructor reads it rather than a literal.
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", str(pool_max + 4))
    pool_kwargs: dict[str, object] = {}
    app = _capture_app_for_lifespan(monkeypatch, _FakePool(), pool_kwargs=pool_kwargs)

    assert isinstance(app, FastAPI)
    async with asyncio.timeout(5):
        async with app.router.lifespan_context(app):
            pass

    assert pool_kwargs["max_size"] == pool_max
    assert pool_kwargs["min_size"] == pool_max


async def test_ui_serve_lifespan_closes_providers_when_migration_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed ``--migrate`` must not leak the providers this process loaded.

    The pre-phase migration runs inside the lifespan's ``AsyncExitStack`` after
    the provider close callbacks are pushed, so the refusal unwinds the same
    stack that will close them on a normal shutdown. Before that, the migration
    ran ahead of the stack and a failure left the providers open.
    """
    from unittest.mock import AsyncMock

    import uvicorn

    import taskq.cli as cli_mod
    from taskq.cli import _ui_serve

    class _Provider:
        def __init__(self) -> None:
            self.close_calls = 0

        async def aclose(self) -> None:
            self.close_calls += 1

    provider = _Provider()
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending_locked",
        AsyncMock(side_effect=RuntimeError("migration blew up")),
    )
    captured: dict[str, Any] = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **_kw: captured.setdefault("app", app))
    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=True,
        settings=settings,
        providers=[provider],
    )

    from fastapi import FastAPI

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with pytest.raises(RuntimeError, match="migration blew up"):
        async with app.router.lifespan_context(app):
            pass
    assert provider.close_calls == 1


def test_ui_serve_reports_an_unsupported_server_without_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Migrate-on-start on a server below the floor says so the way
    `taskq migrate up` does: the typed message and a non-zero exit, not an
    escaping exception a uvicorn startup log renders as a bare traceback
    naming neither the detected version nor the upgrade."""
    from unittest.mock import AsyncMock

    import typer

    import taskq.cli as cli_mod
    from taskq.cli import _apply_pre_phase_migrations
    from taskq.exceptions import UnsupportedPostgresVersionError

    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending_locked",
        AsyncMock(
            side_effect=UnsupportedPostgresVersionError(
                detected_version=170005, minimum_version=180006, detected_text="17.5"
            )
        ),
    )

    with pytest.raises(typer.Exit) as exc_info:
        asyncio.run(
            _apply_pre_phase_migrations(
                conn_factory=None,
                pg_dsn="postgresql://u:p@h:5432/db",
                schema="s",
                direct_tls=False,
                connect_timeout=10.0,
            )
        )

    assert exc_info.value.exit_code == 1
    captured = capsys.readouterr()
    assert "PostgreSQL 18.6 or newer" in captured.err
    assert "17.5" in captured.err


def test_ui_pre_phase_migrations_configures_stderr_logging_in_clean_process() -> None:
    """In a clean unconfigured process, ``ui serve --migrate`` (via
    ``_apply_pre_phase_migrations``) configures stderr logging so
    ``migration-concurrent-index-started`` reaches stderr as structured JSON."""
    src_dir = str(_REPO_ROOT / "src")
    env = clean_cli_subprocess_env(_REPO_ROOT)
    script = """
import asyncio
import logging
import sys
from pathlib import Path
import taskq
import taskq.cli as cli_mod
import taskq.obs._structlog as structlog_mod
from taskq.cli import _apply_pre_phase_migrations

assert Path(taskq.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), taskq.__file__
assert logging.root.handlers == [], logging.root.handlers

async def _emit_progress(*_args, **_kwargs):
    cli_mod.migrate_mod.logger.info(
        "migration-concurrent-index-started",
        migration="90.00.00_01:pre",
        schema="taskq",
        table="jobs",
        index="jobs_ui_idx",
        mode="concurrent",
    )
    return []

cli_mod.migrate_mod.apply_pending_locked = _emit_progress
asyncio.run(
    _apply_pre_phase_migrations(
        conn_factory=None,
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        direct_tls=False,
        connect_timeout=10.0,
    )
)
assert structlog_mod.is_logging_configured() is True
"""
    proc = subprocess.run(  # noqa: S603  # Why: fixed literal script run under current interpreter, never user input.
        [sys.executable, "-c", script, src_dir],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    assert proc.stdout == ""
    err_records = [
        json.loads(line) for line in proc.stderr.splitlines() if line.strip().startswith("{")
    ]
    assert any(
        r.get("event") == "migration-concurrent-index-started" and r.get("level") == "info"
        for r in err_records
    ), err_records


def test_ui_pre_phase_migrations_preserves_host_chain_and_capture_logs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In-process ``_apply_pre_phase_migrations`` preserves a host-configured
    structlog processor chain and ``structlog.testing.capture_logs()``."""
    import structlog

    import taskq.cli as cli_mod
    import taskq.obs._structlog as structlog_mod
    from taskq.cli import _apply_pre_phase_migrations
    from taskq.testing.otel import logging_configured_guard

    async def _emit_progress(*_args: object, **_kwargs: object) -> list[object]:
        cli_mod.migrate_mod.logger.info(
            "migration-concurrent-index-started",
            migration="90.00.00_01:pre",
            schema="taskq",
            table="jobs",
            index="jobs_ui_idx",
            mode="concurrent",
        )
        return []

    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending_locked", _emit_progress)

    # 1. Host-configured processor chain: preserved untouched.
    with logging_configured_guard():
        host_processors: list[structlog.types.Processor] = [
            structlog.processors.JSONRenderer(),
        ]
        structlog.configure(
            processors=host_processors,
            logger_factory=structlog.stdlib.LoggerFactory(),
            cache_logger_on_first_use=False,
        )
        asyncio.run(
            _apply_pre_phase_migrations(
                conn_factory=None,
                pg_dsn="postgresql://u:p@h:5432/db",
                schema="taskq",
                direct_tls=False,
                connect_timeout=10.0,
            )
        )
        assert structlog.get_config()["processors"] is host_processors
        assert structlog_mod.is_logging_configured() is False

    # 2. capture_logs() window: preserved untouched and captures migration logs.
    with logging_configured_guard(), structlog.testing.capture_logs() as captured:
        asyncio.run(
            _apply_pre_phase_migrations(
                conn_factory=None,
                pg_dsn="postgresql://u:p@h:5432/db",
                schema="taskq",
                direct_tls=False,
                connect_timeout=10.0,
            )
        )
    assert any(e.get("event") == "migration-concurrent-index-started" for e in captured)


def test_ui_serve_lifespan_creates_redis_client_when_redis_url_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_ui_serve's lifespan initializes the redis client eagerly when redis_url is set
    and closes it on shutdown.

    Pins the wired bounded close: explicit ``initialize()`` (preserving
    ``Redis.__aenter__``'s eager-setup semantics) plus a pushed
    bounded-aclose callback, instead of entering the client as an async
    context manager (whose ``__aexit__`` closes unbounded).
    """
    redis_client = _FakeRedis()
    app = _capture_app_for_lifespan(monkeypatch, _FakePool(), redis_client)

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    assert isinstance(app, FastAPI)

    with TestClient(app):
        pass

    assert redis_client.initialize_calls == 1
    assert redis_client.aclose_calls == 1


def test_ui_serve_missing_fastapi_extra_wrapped_with_install_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the [fastapi] extra, `taskq ui serve` raises an ImportError with the install command.

    installation.md promises "a clear ImportError with install instructions"
    when the admin UI is run without its extra; a raw ModuleNotFoundError
    traceback names no remedy. Simulated the same way as the redis variant
    below/above: sys.modules poisoning makes the import fail even though the
    dev environment has fastapi installed.
    """
    import sys

    import taskq.cli as cli_mod

    pool_cm = _FakeAsyncCM(_FakePool())
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", lambda *a, **kw: pool_cm)
    monkeypatch.setitem(sys.modules, "fastapi", None)

    from taskq.cli import _ui_serve

    settings = _dev_settings(monkeypatch)

    with pytest.raises(ImportError, match=r"taskq-py\[fastapi\]"):
        _ui_serve(
            pg_dsn="postgresql://u:p@h:5432/db",
            schema="taskq",
            redis_url=None,
            host="127.0.0.1",
            port=9999,
            run_migrate=False,
            settings=settings,
        )


def test_ui_serve_lifespan_redis_import_error_wrapped_with_install_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When redis_url is set but the [redis] extra isn't importable, raise a helpful ImportError.

    Simulated by forcing `import redis.asyncio` to fail via sys.modules poisoning
    (setting a module to None makes CPython raise ImportError on import), since
    the redis package is actually installed in this dev environment.
    """
    import sys

    import uvicorn

    import taskq.cli as cli_mod

    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)

    pool_cm = _FakeAsyncCM(_FakePool())
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", lambda *a, **kw: pool_cm)
    monkeypatch.setitem(sys.modules, "redis.asyncio", None)

    from taskq.cli import _ui_serve

    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url="redis://localhost:6379/0",
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)

    with pytest.raises(ImportError, match="taskq-py\\[redis\\]"), TestClient(app):
        pass


# ── Health and metrics endpoints wired into _ui_serve ─────────────────────


class _HealthFakeConn:
    def get_server_version(self) -> object:
        # The admin pool's open-time capability probe reads startup metadata.
        return server_version_metadata()

    async def execute(self, query: str, *args: object) -> str:
        return "SELECT 1"


class _HealthFakeAcquire:
    async def __aenter__(self) -> _HealthFakeConn:
        return _HealthFakeConn()

    async def __aexit__(self, *a: object) -> None:
        pass


class _HealthFakePool:
    def acquire(self, *, timeout: float | None = None) -> _HealthFakeAcquire:
        # timeout kwarg: production's readiness probe passes the ping bound
        # through to acquire (worker/health.py's discipline); the fake
        # mirrors asyncpg's keyword-only signature and ignores the value -
        # its acquire never blocks.
        return _HealthFakeAcquire()

    async def close(self) -> None:
        pass

    def terminate(self) -> None:
        pass


def _capture_app(monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, object], pytest.MonkeyPatch]:
    import uvicorn

    import taskq.cli as cli_mod

    _stub_worker_health_check_live(monkeypatch)
    captured: dict[str, object] = {}

    def _fake_uvicorn_run(app: object, **kwargs: object) -> None:
        captured["app"] = app

    monkeypatch.setattr(uvicorn, "run", _fake_uvicorn_run)
    pool_cm = _FakeAsyncCM(_HealthFakePool())
    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", lambda *a, **kw: pool_cm)
    return captured, monkeypatch


def test_ui_serve_health_live_returns_200(monkeypatch: pytest.MonkeyPatch) -> None:
    """_ui_serve mounts /jobs/health/live and it returns 200."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        resp = client.get("/jobs/health/live")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"


def test_ui_serve_health_live_returns_503_when_check_live_reports_unresponsive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The mounted live route renders the unresponsive payload when check_live fails."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)

    async def _unresponsive() -> tuple[bool, str]:
        return False, "event loop probe missed its deadline"

    # Patched before TestClient enters lifespan: the CLI lifespan imports
    # check_live from this module, so the route calls this verdict.
    monkeypatch.setattr("taskq.worker.health.check_live", _unresponsive)
    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        resp = client.get("/jobs/health/live")
        assert resp.status_code == 503
        assert resp.json() == {"status": "unresponsive"}


def test_ui_serve_health_ready_returns_200(monkeypatch: pytest.MonkeyPatch) -> None:
    """_ui_serve mounts /jobs/health/ready and it returns 200 with PG ping."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        resp = client.get("/jobs/health/ready")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ready"] is True
        assert body["pg_ping_ok"] is True


def test_ui_serve_health_token_protects_endpoints(monkeypatch: pytest.MonkeyPatch) -> None:
    """When TASKQ_HEALTH_TOKEN is set, health endpoints require a bearer token."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    settings = _dev_settings(monkeypatch)
    # Assign the native secret type: attribute assignment does not coerce a
    # raw str (dotenvmodel coerces on load, not on setattr), and the cli's
    # unwrap expects a SecretStr.
    from dotenvmodel.types import SecretStr

    settings.health_token = SecretStr("secret-health-token")

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        # Missing token → 401
        resp = client.get("/jobs/health/live")
        assert resp.status_code == 401
        # Wrong token → 401
        resp = client.get(
            "/jobs/health/live",
            headers={"Authorization": "Bearer wrong-token"},
        )
        assert resp.status_code == 401
        # Valid token → 200
        resp = client.get(
            "/jobs/health/live",
            headers={"Authorization": "Bearer secret-health-token"},
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

        # Same token requirement applies to /ready, not just /live.
        resp = client.get("/jobs/health/ready")
        assert resp.status_code == 401
        resp = client.get(
            "/jobs/health/ready",
            headers={"Authorization": "Bearer secret-health-token"},
        )
        assert resp.status_code == 200

        # ...and to /metrics, when taskq[prometheus] is installed.
        if _prometheus_available():
            resp = client.get("/jobs/health/metrics")
            assert resp.status_code == 401
            resp = client.get(
                "/jobs/health/metrics",
                headers={"Authorization": "Bearer secret-health-token"},
            )
            assert resp.status_code == 200


def _prometheus_available() -> bool:
    import importlib.util

    try:
        return importlib.util.find_spec("opentelemetry.exporter.prometheus") is not None
    except ModuleNotFoundError:
        return False


@pytest.mark.prometheus
def test_ui_serve_metrics_endpoint_available(monkeypatch: pytest.MonkeyPatch) -> None:
    """_ui_serve mounts /jobs/health/metrics when taskq[prometheus] is installed."""
    pytest.importorskip("opentelemetry.exporter.prometheus")
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    settings = _dev_settings(monkeypatch)

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        resp = client.get("/jobs/health/metrics")
        assert resp.status_code == 200
        assert "text/plain" in resp.headers.get("content-type", "")


class _PgLostAfterProbePool:
    """A pool that answers the open-time capability probe from healthy
    startup metadata, then loses the server: every later checkout fails the
    way a stopped Postgres does.

    The composition test's outage - a database that was reachable at boot
    and is gone by the first request - without a container or a socket.
    """

    class _LostConnection:
        async def __aenter__(self) -> None:
            raise asyncpg.exceptions.ConnectionDoesNotExistError("server closed the connection")

        async def __aexit__(self, *args: object) -> None:
            pass

    def __init__(self) -> None:
        self._probe_answered = False

    def acquire(self, **kwargs: object) -> object:
        if not self._probe_answered:
            self._probe_answered = True
            return pg_capability_checkout()
        return self._LostConnection()

    def __await__(self) -> Generator[object, None, "_PgLostAfterProbePool"]:
        async def _self() -> "_PgLostAfterProbePool":
            return self

        return _self().__await__()

    async def close(self) -> None:
        pass

    def terminate(self) -> None:
        pass


def test_ui_serve_composes_branded_admin_outage_with_honest_health_routes(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The real ``_ui_serve`` app as one composition: Postgres lost after
    startup renders the branded 503 inside ``/admin`` (the retrying HTML page
    for operators, the machine envelope with ``Retry-After`` for scripts)
    while the health routes stay live and honest - and the admin's scoped
    error handlers never reach a non-admin route.

    This is the wiring ``taskq ui serve`` actually serves:
    ``setup_admin_state`` inside the lifespan, health routes beside the admin
    mount, one shared pool. A handler that escaped its mount scope shows up
    here as the branded HTML 404 on a health route that does not exist, or
    as an outage log the health route never emitted.
    """
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = _capture_app_for_lifespan(  # pyright: ignore[reportArgumentType]  # Why: test duck-type pool; asyncpg.Pool is a protocol, this double satisfies it at runtime.
        monkeypatch, _PgLostAfterProbePool()
    )
    assert isinstance(app, FastAPI)

    with TestClient(app) as client:
        page = client.get("/admin/queues", headers={"Accept": "text/html"})
        assert page.status_code == 503, page.text[:200]
        assert page.headers["content-type"].startswith("text/html")
        assert "TaskQ Admin" in page.text
        assert "unreachable" in page.text
        assert page.headers["retry-after"] == "5", "the branded page keeps its retry hint"

        envelope = client.get("/admin/jobs/count")
        assert envelope.status_code == 503
        assert envelope.json() == {"detail": "postgres_unavailable"}
        assert envelope.headers["retry-after"] == "2"

        live = client.get("/jobs/health/live")
        assert live.status_code == 200
        assert live.json() == {"status": "ok"}

        ready = client.get("/jobs/health/ready", headers={"Accept": "text/html"})
        assert ready.status_code == 503
        assert ready.json()["ready"] is False
        assert ready.json()["reasons"] == ["pg_connection_error"]

        missing = client.get("/jobs/health/does-not-exist", headers={"Accept": "text/html"})
        assert missing.status_code == 404
        assert missing.json() == {"detail": "Not Found"}, (
            "a non-admin route's 404 must reach FastAPI's default JSON handler, "
            "not the admin mount's branded page"
        )

    admin_outages = [e for e in structlog_capture if e["event"] == "admin-postgres-unavailable"]
    assert len(admin_outages) == 2, (
        "only the two /admin failures may log an admin outage: the health "
        f"route's pg_connection_error is its own answer - saw {len(admin_outages)}"
    )


# ── health_require_token fail-closed default (mirrors admin_ui_require_auth) ──


def test_ui_serve_raises_runtime_error_no_health_token_non_dev(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_ui_serve with health_token empty in a non-dev environment raises
    RuntimeError when health_require_token is True (the default)."""
    from taskq.cli import _ui_serve

    _capture_app(monkeypatch)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.delenv("TASKQ_HEALTH_REQUIRE_TOKEN", raising=False)
    settings = TaskQSettings.load()

    with pytest.raises(RuntimeError, match="TASKQ_HEALTH_TOKEN"):
        _ui_serve(
            pg_dsn="postgresql://u:p@h:5432/db",
            schema="taskq",
            redis_url=None,
            host="127.0.0.1",
            port=9999,
            run_migrate=False,
            settings=settings,
        )


@pytest.mark.parametrize(
    "bad_token",
    [
        pytest.param("my-secret-value\n", id="trailing-newline"),
        pytest.param("my-secret value", id="embedded-space"),
        pytest.param("my-secret-caf\u00e9", id="non-ascii"),
        pytest.param("   ", id="whitespace-only"),
    ],
)
def test_ui_serve_rejects_unpresentable_health_token_with_clean_exit_one(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    bad_token: str,
) -> None:
    """Unpresentable TASKQ_HEALTH_TOKEN values exit 1 cleanly naming TASKQ_HEALTH_TOKEN without echoing the secret."""
    import typer
    from dotenvmodel.types import SecretStr

    from taskq.cli import _ui_serve

    _capture_app(monkeypatch)
    settings = _dev_settings(monkeypatch)
    settings.health_token = SecretStr(bad_token)

    with pytest.raises(typer.Exit) as exc_info:
        _ui_serve(
            pg_dsn="postgresql://u:p@h:5432/db",
            schema="taskq",
            redis_url=None,
            host="127.0.0.1",
            port=9999,
            run_migrate=False,
            settings=settings,
        )

    assert exc_info.value.exit_code == 1
    captured = capsys.readouterr()
    assert "TASKQ_HEALTH_TOKEN" in captured.err
    assert "my-secret" not in captured.err


def test_ui_serve_succeeds_no_health_token_when_require_token_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Setting TASKQ_HEALTH_REQUIRE_TOKEN=false suppresses the RuntimeError and
    allows unauthenticated health/metrics endpoints in a non-dev environment."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "false")
    # Isolate the health_require_token check from admin_ui_require_auth and
    # progress_require_auth, which also fail closed in non-dev when no
    # auth_dependency is configured (the admin factory mounts the progress
    # router with the same absent auth_dependency).
    monkeypatch.setenv("TASKQ_ADMIN_UI_REQUIRE_AUTH", "false")
    monkeypatch.setenv("TASKQ_PROGRESS_REQUIRE_AUTH", "false")
    settings = TaskQSettings.load()

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        resp = client.get("/jobs/health/live")
        assert resp.status_code == 200
        resp = client.get("/jobs/health/ready")
        assert resp.status_code == 200
        if _prometheus_available():
            resp = client.get("/jobs/health/metrics")
            assert resp.status_code == 200


@pytest.mark.parametrize("explicitly_empty", [False, True], ids=["unset", "explicitly empty"])
def test_ui_serve_succeeds_with_an_unset_or_empty_health_token_in_dev_env(
    monkeypatch: pytest.MonkeyPatch,
    explicitly_empty: bool,
) -> None:
    """A dev environment allows an unset or empty health_token without raising,
    even though health_require_token defaults to True."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    settings = _dev_settings(monkeypatch)
    if explicitly_empty:
        from dotenvmodel.types import SecretStr

        settings.health_token = SecretStr("")

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        resp = client.get("/jobs/health/live")
        assert resp.status_code == 200


def test_ui_serve_fully_opted_out_in_production(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explicit, simultaneous opt-out of all three fail-closed defaults
    (TASKQ_ADMIN_UI_REQUIRE_AUTH=false, TASKQ_PROGRESS_REQUIRE_AUTH=false and
    TASKQ_HEALTH_REQUIRE_TOKEN=false) in a non-dev environment starts cleanly
    and leaves the whole surface open - admin UI, progress, health, and
    metrics all reachable without any auth_dependency or health_token
    configured. This is the deliberate "fully unauthenticated, BYO-auth via
    reverse proxy" deployment shape, not an accidental one."""
    from taskq.cli import _ui_serve

    captured, _ = _capture_app(monkeypatch)
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "production")
    monkeypatch.setenv("TASKQ_ADMIN_UI_REQUIRE_AUTH", "false")
    monkeypatch.setenv("TASKQ_PROGRESS_REQUIRE_AUTH", "false")
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "false")
    settings = TaskQSettings.load()
    # Unset and explicitly empty both mean no token, and either shape is falsy:
    # an unset env var loads as None, and an empty secret makes SecretStr
    # falsy. Blank-but-set (a whitespace-only token) is a different case and
    # stays truthy on purpose, so it reaches the token validation.
    assert not settings.health_token
    assert settings.sso_backend == "none"

    _ui_serve(
        pg_dsn="postgresql://u:p@h:5432/db",
        schema="taskq",
        redis_url=None,
        host="127.0.0.1",
        port=9999,
        run_migrate=False,
        settings=settings,
    )

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = captured["app"]
    assert isinstance(app, FastAPI)
    with TestClient(app) as client:
        # A dynamic admin route that reads no page data proves the mount is
        # reachable without auth and without a scripted page read.
        mode = client.get("/admin/sse/mode")
        assert mode.status_code == 200
        resp = client.get("/jobs/health/live")
        assert resp.status_code == 200
        resp = client.get("/jobs/health/ready")
        assert resp.status_code == 200
        if _prometheus_available():
            resp = client.get("/jobs/health/metrics")
            assert resp.status_code == 200


# ── sso bundle built from settings: pass-through pins ─────────────────────


def _saml_env(**overrides: str) -> dict[str, str]:
    """Minimal env for _build_sso_bundle to reach the SAML branch."""
    env = {
        "TASKQ_SSO_BACKEND": "saml",
        "TASKQ_SAML_ENTITY_ID": "https://sp.example.com/metadata",
        "TASKQ_SAML_ACS_URL": "https://app.example.com/admin/callback",
        "TASKQ_SAML_IDP_ENTITY_ID": "https://idp.example.com",
        "TASKQ_SAML_IDP_SSO_URL": "https://idp.example.com/sso",
        "TASKQ_SAML_IDP_X509_CERT": "-----BEGIN CERTIFICATE-----test-----END CERTIFICATE-----",
        "TASKQ_SAML_SESSION_SECRET": "s" * 32,
    }
    env.update(overrides)
    return env


def _captured_saml_config(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> Any:
    """Run _build_sso_bundle against spied create_saml_auth; return the config it built.

    The spy replaces the backend factory, so no onelogin/libxmlsec1 install
    is needed to pin what the CLI layer threads into it: the pass-through
    is the behavior under test, not the bundle it produces.
    """
    import taskq.cli as cli_mod
    import taskq.web.admin.auth as auth_pkg
    from taskq.settings import TaskQSettings

    captured: dict[str, Any] = {}

    def _spy(config: Any, *, base_path: str = "") -> Any:
        captured["config"] = config
        return None

    monkeypatch.setattr(auth_pkg, "create_saml_auth", _spy)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    # settings.saml resolves through SAMLSettings.cached(), which reads the
    # live environment; the autouse conftest fixture resets that cache
    # around every test, so it is cold here.
    bundle = cli_mod._build_sso_bundle(TaskQSettings.load(), base_path="/admin")
    assert bundle is None, "the spy's return value should flow out unchanged"
    assert "config" in captured, "_build_sso_bundle never reached the SAML branch"
    return captured["config"]


def test_ui_serve_saml_bundle_passes_the_cookieless_fallback_flag_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK=true reaches SAMLAuthConfig.

    A dropped pass-through fails *silently off* (the config carries its own
    default), so nothing ever errors; the flag just becomes a no-op and the
    operator's cookie-blocked-browser support quietly disappears. Same
    hazard class as the session_max_age_seconds pass-through pinned below,
    which cli.py's own comment warns about.
    """
    from taskq.web.admin.auth import SAMLAuthConfig

    config = _captured_saml_config(
        monkeypatch,
        _saml_env(
            TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK="true",
            TASKQ_SAML_SESSION_MAX_AGE_SECONDS="1234",
        ),
    )

    assert isinstance(config, SAMLAuthConfig)
    assert config.allow_cookieless_fallback is True, (
        "TASKQ_SAML_ALLOW_COOKIELESS_FALLBACK=true must reach the runtime config"
    )
    # The older pass-through of the same hazard class, pinned while here:
    assert config.session_max_age_seconds == 1234, (
        "TASKQ_SAML_SESSION_MAX_AGE_SECONDS must reach the runtime config; "
        "SAMLAuthConfig's own 28800 default would silently mask a miss"
    )


def test_ui_serve_saml_bundle_leaves_the_cookieless_fallback_off_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No flag in the environment → the runtime config stays off (the default)."""
    from taskq.web.admin.auth import SAMLAuthConfig

    config = _captured_saml_config(monkeypatch, _saml_env())

    assert isinstance(config, SAMLAuthConfig)
    assert config.allow_cookieless_fallback is False, (
        "the cookie-less fallback is opt-in: with the env var unset it must stay off end to end"
    )


# ── Split-DSN resolution & CLI --pg-dsn override precedence ──────────────


def test_ui_serve_split_only_env_dials_direct_preserves_cache_and_migrate_prefer_sql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With split DSNs and no TASKQ_PG_DSN, ``ui serve --migrate`` dials the direct endpoint,
    keeps its prepared-statement cache under TASKQ_PG_IS_POOLED=true, and passes
    ``prefer_sql=False`` to pre-phase migrations."""
    from unittest.mock import AsyncMock

    import uvicorn
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import taskq.cli as cli_mod

    direct_dsn = "postgresql://u:direct-pw@direct-pg:5432/taskq"
    pooled_dsn = "postgresql://u:pooled-pw@pgbouncer:6432/taskq"
    pool_calls: list[tuple[str, dict[str, Any]]] = []

    class _FakePool:
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout()

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    async def _fake_create_pool(dsn: str, **kwargs: Any) -> _FakePool:
        pool_calls.append((dsn, kwargs))
        return _FakePool()

    apply_mock = AsyncMock(return_value=[])
    captured: dict[str, object] = {}

    def _capture_uvicorn(fastapi_app: object, **kwargs: object) -> None:
        captured["app"] = fastapi_app

    monkeypatch.setattr(cli_mod.asyncpg, "create_pool", _fake_create_pool)
    monkeypatch.setattr(cli_mod.migrate_mod, "apply_pending_locked", apply_mock)
    monkeypatch.setattr(uvicorn, "run", _capture_uvicorn)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", direct_dsn)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", pooled_dsn)
    monkeypatch.setenv("TASKQ_PG_IS_POOLED", "true")
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")

    result = runner.invoke(app, ["ui", "serve", "--migrate"])
    assert result.exit_code == 0, result.stderr
    fastapi_app = captured["app"]
    assert isinstance(fastapi_app, FastAPI)

    with TestClient(fastapi_app):
        pass

    from taskq.connections import (
        DEFAULT_MAX_CACHED_STATEMENT_LIFETIME,
        DEFAULT_STATEMENT_CACHE_SIZE,
    )

    assert len(pool_calls) == 1
    dialled_dsn, pool_kwargs = pool_calls[0]
    assert dialled_dsn == direct_dsn
    assert pool_kwargs["statement_cache_size"] == DEFAULT_STATEMENT_CACHE_SIZE
    assert pool_kwargs["max_cached_statement_lifetime"] == DEFAULT_MAX_CACHED_STATEMENT_LIFETIME
    apply_mock.assert_awaited_once_with(
        direct_dsn,
        schema="taskq",
        phase="pre",
        direct_tls=False,
        connect_timeout=10.0,
        prefer_sql=False,
    )


def test_ui_serve_pg_dsn_flag_overrides_ambient_split_dsns_before_direct_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``--pg-dsn`` defeats ambient split DSNs even when those lack direct-TLS sslmode."""
    cli_dsn = "postgresql://u:p@cli-host:5432/taskq?sslmode=verify-full"
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://u:p@ambient-direct:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:p@ambient-pooler:6432/taskq")

    calls = _invoke_serve(monkeypatch, extra_args=["--pg-dsn", cli_dsn])
    assert calls["pg_dsn"] == cli_dsn


def test_ui_serve_pooled_only_fails_closed_before_provider_or_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pooled-only environment exits 1 with clean stderr before touching providers or sockets."""
    import taskq.cli as cli_mod

    provider_loaded = False
    serve_called = False

    def _fail_provider(*_args: object, **_kwargs: object) -> object:
        nonlocal provider_loaded
        provider_loaded = True
        raise AssertionError("provider must not be resolved for pooled-only ui serve")

    def _fail_serve(*_args: object, **_kwargs: object) -> None:
        nonlocal serve_called
        serve_called = True
        raise AssertionError("_ui_serve must not be called for pooled-only ui serve")

    monkeypatch.setattr(cli_mod, "load_pg_credential_provider", _fail_provider)
    monkeypatch.setattr(cli_mod, "_ui_serve", _fail_serve)
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://svc:secret-pw@pooler:6432/taskq")
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", "myapp.auth:make_provider")

    result = runner.invoke(app, ["ui", "serve"])

    assert result.exit_code == 1
    assert not provider_loaded
    assert not serve_called
    stderr = plain_cli_output(result.stderr)
    assert "TASKQ_PG_DSN_DIRECT" in stderr
    assert "secret-pw" not in stderr


def test_redacted_dsn_reports_resolved_split_endpoints_with_credentials_masked() -> None:
    """``_redacted_dsn`` reports resolved direct/pooled endpoints rather than unused base pg_dsn."""
    from taskq.cli import _redacted_dsn
    from taskq.settings import WorkerSettings

    single = WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://alice:s3cr3t@single-host:5432/taskq"}
    )
    single_rendered = _redacted_dsn(single)
    assert "single-host:5432/taskq" in single_rendered
    assert "s3cr3t" not in single_rendered
    assert "direct=" not in single_rendered

    split = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN_DIRECT": "postgresql://alice:direct-pw@direct-host:5432/taskq",
            "TASKQ_PG_DSN_POOLED": "postgresql://bob:pooled-pw@pooler-host:6432/taskq",
        }
    )
    split_rendered = _redacted_dsn(split)
    assert "direct=" in split_rendered
    assert "pooled=" in split_rendered
    assert "direct-host:5432/taskq" in split_rendered
    assert "pooler-host:6432/taskq" in split_rendered
    assert "localhost" not in split_rendered
    assert "direct-pw" not in split_rendered
    assert "pooled-pw" not in split_rendered

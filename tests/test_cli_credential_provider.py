"""Credential providers as the `taskq` CLI resolves and releases them.

Two halves:

* The credential machinery (``taskq.auth`` factories, ``WorkerConnections``,
  ``reload_credentials``) was only reachable from a custom entrypoint: the
  console script never passed ``connections=``, so ``TASKQ_RELOAD_INTERVAL``
  and SIGHUP rotated nothing on a stock ``taskq worker`` (and therefore on
  every workgroup-supervised child, which are ``taskq worker`` subprocesses).
* Every Postgres-backed command opens through one of three scoped
  adapters (``taskq._cli_common.cli_pg_connection`` / ``cli_client`` for the
  core commands, ``taskq.cli._flows_pool`` for the workflows commands). The
  command tables and adapter cases below pin the flag's wiring, the
  provider's use, the connect budget, and the LIFO teardown each command
  inherits.

These tests drive the CLI and then exercise the resource the CLI actually
handed the worker or command - a rotation and a teardown that reach a real
provider, not a source-text check.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
import shlex
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, Final, NoReturn, cast
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
import typer
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq._cli_common import cli_client, cli_pg_connection
from taskq.actor import ActorRef, actor
from taskq.auth import (
    USE_STATIC_CREDENTIALS,
    USE_STATIC_CREDENTIALS_REF,
    PgCredential,
    RedisCredential,
)
from taskq.cli import app
from taskq.obs import OtelExporterConfigurationError
from taskq.settings import TaskQSettings, WorkerSettings
from taskq.testing.assertions import plain_cli_output, wait_for
from taskq.worker.deps import open_worker_deps, reload_credentials
from tests._pg_capability_stub import pg_capability_checkout, server_version_metadata

runner = CliRunner()

_REPO_ROOT = Path(__file__).resolve().parents[1]


class _Payload(BaseModel):
    value: int


@actor(name="cred_worker_actor", queue="default")
async def _cred_worker_actor(payload: _Payload) -> None: ...


# A populated registry: the CLI refuses an empty one (a worker with no
# actors dispatches nothing), so a stand-in fixture must carry an actor.
_REGISTRY: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {"cred_worker_actor": _cred_worker_actor}
)
_REGISTRY_PATH = "tests.test_cli_credential_provider:_REGISTRY"
_MISMATCHED_REGISTRY: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {"not_the_actor_name": _cred_worker_actor}
)
_MISMATCHED_REGISTRY_PATH = "tests.test_cli_credential_provider:_MISMATCHED_REGISTRY"

_MODULE = "tests.test_cli_credential_provider"


# ── Fakes ──────────────────────────────────────────────────────────────


class _CountingProvider:
    """Implements both credential Protocols; issues a fresh token per call."""

    def __init__(self) -> None:
        self.pg_calls = 0
        self.redis_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.pg_calls += 1
        return PgCredential(password=f"pg-token-{self.pg_calls}")

    async def get_redis_credential(self) -> RedisCredential:
        self.redis_calls += 1
        return RedisCredential(username="mi-object-id", password=f"redis-token-{self.redis_calls}")


#: Module-level refs the CLI resolves by ``module:attr``.
PROVIDER = _CountingProvider()


def make_provider() -> _CountingProvider:
    """Zero-arg factory shape (``myapp.auth:make_provider``)."""
    return PROVIDER


NOT_A_PROVIDER = 5


class _ClosingProvider:
    """Implements both Protocols and records each bounded close."""

    def __init__(self) -> None:
        self.close_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="pg-token")

    async def get_redis_credential(self) -> RedisCredential:
        return RedisCredential(username="mi-object-id", password="redis-token")

    async def aclose(self) -> None:
        self.close_calls += 1


CLOSING_PG_PROVIDER = _ClosingProvider()
CLOSING_REDIS_PROVIDER = _ClosingProvider()


@dataclasses.dataclass(eq=True)
class _UnhashableClosingProvider:
    """A provider as a plain ``@dataclass(eq=True)``: unhashable, equality not identity."""

    role: str
    close_calls: int = 0

    async def get_pg_credential(self) -> PgCredential:
        return PgCredential(password="pg-token")

    async def get_redis_credential(self) -> RedisCredential:
        return RedisCredential(username="mi-object-id", password="redis-token")

    async def aclose(self) -> None:
        self.close_calls += 1


UNHASHABLE_DUAL_PROVIDER = _UnhashableClosingProvider(role="dual")
UNHASHABLE_PG_PROVIDER = _UnhashableClosingProvider(role="split")
UNHASHABLE_REDIS_PROVIDER = _UnhashableClosingProvider(role="split")


def none_provider() -> object:
    """The shape of a factory that forgot its ``return``."""
    return None


class _FlowApp:
    """The ``--app`` surface the flows write verbs load: a registry with
    ``.get(workflow)``. The verbs stop at their Postgres adapter before any
    graph is consulted."""

    def get(self, workflow: str) -> object:
        raise KeyError(workflow)


FLOW_APP = _FlowApp()


def make_static_credentials() -> object:
    return USE_STATIC_CREDENTIALS


def _exporter_configuration_fails(_settings: Any) -> None:
    raise OtelExporterConfigurationError("unknown exporter")


#: Close order shared by a test's connection/client and its provider, so the
#: LIFO contract is asserted on the resources themselves, not on log lines.
TEARDOWN_EVENTS: list[str] = []


class _RecordingProvider:
    """A credential provider that records its close against the shared order."""

    def __init__(self) -> None:
        self.pg_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.pg_calls += 1
        return PgCredential(password="pg-token")

    async def aclose(self) -> None:
        TEARDOWN_EVENTS.append("provider")


class _HangingProvider:
    """A provider whose credential fetch accepts the call and never returns."""

    def __init__(self) -> None:
        self.pg_calls = 0
        self.close_calls = 0

    async def get_pg_credential(self) -> PgCredential:
        self.pg_calls += 1
        await asyncio.Event().wait()  # never set: the token endpoint is black-holed
        raise AssertionError("unreachable: the hang gate is never set")

    async def aclose(self) -> None:
        self.close_calls += 1


class _RecordingConn:
    """A dedicated connection stand-in that records its connect and close."""

    def __init__(self, **connect_kwargs: Any) -> None:
        self.connect_kwargs = connect_kwargs
        self.closed = False

    async def close(self) -> None:
        TEARDOWN_EVENTS.append("conn")
        self.closed = True

    def terminate(self) -> None:
        TEARDOWN_EVENTS.append("conn-terminate")
        self.closed = True

    def is_closed(self) -> bool:
        return self.closed


class _RecordingPool:
    """A TaskQ pool stand-in: answers the floor probe, records its close.

    *label* names the resource in the shared teardown order: a client's pool
    closes as ``"client"``, the flows commands' own short-lived pool as
    ``"pool"``.
    """

    def __init__(self, label: str = "client") -> None:
        self._label = label

    def acquire(self, timeout: float | None = None) -> Any:
        return pg_capability_checkout()

    async def close(self) -> None:
        TEARDOWN_EVENTS.append(self._label)

    def terminate(self) -> None:
        TEARDOWN_EVENTS.append(f"{self._label}-terminate")

    def is_closing(self) -> bool:
        return False


class _StalledProbePool(_RecordingPool):
    """A pool whose capability-probe checkout never answers."""

    def acquire(self, timeout: float | None = None) -> Any:
        return _never_answering_checkout()


@contextlib.asynccontextmanager
async def _never_answering_checkout() -> AsyncGenerator[Any, None]:
    await asyncio.Event().wait()  # never set: the server accepted the socket and stalls
    yield None  # pragma: no cover - unreachable until the probe's bound fires


#: Module-level refs the CLI resolves by ``module:attr``.
TEARDOWN_PROVIDER = _RecordingProvider()
HANGING_PROVIDER = _HangingProvider()


class _FakePool:
    """Minimal asyncpg.Pool stand-in that records its connect kwargs."""

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.closed = False
        # Why an event alongside the flag: the flag is the assertion
        # surface; the event is the wait surface - reload_credentials
        # closes old resources on background drain tasks, and a test that
        # needs "drained" can await this instead of sleeping a fixed
        # interval that races the drain under load.
        self.closed_event = asyncio.Event()

    def acquire(self, timeout: float | None = None) -> Any:
        # The startup capability probe's one checkout (see
        # tests/_pg_capability_stub); nothing else acquires these pools.
        return pg_capability_checkout()

    async def close(self) -> None:
        self.closed = True
        self.closed_event.set()

    def terminate(self) -> None:
        self.closed = True
        self.closed_event.set()

    def is_closing(self) -> bool:
        return self.closed


class _FakeConn:
    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.closed = False
        # Why an event alongside the flag: mirrors _FakePool - the reload
        # drains old dedicated connections on background tasks, and tests
        # await this event instead of sleeping a fixed interval that races
        # the drain under load.
        self.closed_event = asyncio.Event()

    async def execute(self, sql: str, *_args: object) -> str:
        return "OK"

    async def fetch(self, sql: str, *_args: object) -> list[object]:
        return []

    async def close(self) -> None:
        self.closed = True
        self.closed_event.set()

    def terminate(self) -> None:
        self.closed = True
        self.closed_event.set()

    def is_closed(self) -> bool:
        return self.closed


@pytest.fixture
def fake_pg(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Replace asyncpg.create_pool / connect with recording fakes."""
    built: list[Any] = []

    async def _create_pool(**kwargs: Any) -> Any:
        pool = _FakePool(**kwargs)
        built.append(pool)
        return pool

    async def _connect(*args: Any, **kwargs: Any) -> Any:
        # Positional form: the DSN-built dedicated conns (asyncpg.connect(dsn, ...)).
        conn = _FakeConn(**kwargs)
        built.append(conn)
        return conn

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    monkeypatch.setattr(asyncpg, "connect", _connect)
    return built


@pytest.fixture
def fake_redis(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Replace redis.asyncio.Redis.from_url with a recording fake."""
    import redis.asyncio as redis_async

    built: list[Any] = []

    def _from_url(url: str, **kwargs: Any) -> Any:
        client = MagicMock()
        client.url = url
        client.credential_provider = kwargs.get("credential_provider")
        # Why an event on the fake client: the reload's background drain
        # acloses the old client, and tests await this event instead of
        # sleeping a fixed interval that races the drain under load.
        client.closed_event = asyncio.Event()
        client.aclose = AsyncMock(side_effect=lambda: client.closed_event.set())
        built.append(client)
        return client

    monkeypatch.setattr(redis_async.Redis, "from_url", _from_url)
    return built


@pytest.fixture(autouse=True)
def _worker_env(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Deterministic settings for the CLI-invoked WorkerSettings.load()."""
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://app@db.example:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://app@db.example:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://app@pgbouncer.example:6432/taskq")
    monkeypatch.setenv("TASKQ_REDIS_URL", "rediss://cache.example:6380/0")
    monkeypatch.setenv("TASKQ_NOTIFY_ENABLED", "false")
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    PROVIDER.pg_calls = 0
    PROVIDER.redis_calls = 0
    CLOSING_PG_PROVIDER.close_calls = 0
    CLOSING_REDIS_PROVIDER.close_calls = 0
    UNHASHABLE_DUAL_PROVIDER.close_calls = 0
    UNHASHABLE_PG_PROVIDER.close_calls = 0
    UNHASHABLE_REDIS_PROVIDER.close_calls = 0
    TEARDOWN_EVENTS.clear()
    TEARDOWN_PROVIDER.pg_calls = 0
    HANGING_PROVIDER.pg_calls = 0
    HANGING_PROVIDER.close_calls = 0


def _invoke_worker(monkeypatch: pytest.MonkeyPatch, *args: str) -> tuple[Any, Any, Any]:
    """Run `taskq worker` with a stubbed worker_main; return (result, settings, connections)."""
    captured: dict[str, Any] = {}

    def fake_worker_main(settings: Any, *, connections: Any = None, **_kw: Any) -> int:
        captured["settings"] = settings
        captured["connections"] = connections
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH, *args])
    return result, captured.get("settings"), captured.get("connections")


# ── Headline: the CLI path actually rotates a credential ───────────────


async def test_cli_pg_provider_rotates_credentials_on_reload(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    """A provider named on the CLI is rotated by reload_credentials.

    Before the entrypoint hook existed, the CLI passed no ``connections=``
    and this reload rotated nothing (``resources=[]``).
    """
    result, settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", f"{_MODULE}:PROVIDER"
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is not None, "CLI passed no connections= to worker_main"

    assert isinstance(settings, WorkerSettings)
    async with open_worker_deps(settings, connections=connections) as deps:
        calls_after_open = PROVIDER.pg_calls
        assert calls_after_open > 0, "provider was never consulted at startup"
        # Capture the old resources: the reload closes them on background
        # drain tasks after it returns, and the waits below need handles on
        # exactly those instances.
        old_dispatcher: Any = deps.dispatcher_pool
        old_heartbeat: Any = deps.heartbeat_pool
        old_worker: Any = deps.worker_pool
        old_notify: Any = deps.notify_conn
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.1)
        # Bounded, event-driven waits for the background drains - never a
        # fixed sleep racing them under load.
        for old in (old_dispatcher, old_heartbeat, old_worker, old_notify):
            await wait_for(old.closed_event, timeout=5.0)

    assert failed == []
    assert set(reloaded) == {
        "dispatcher",
        "heartbeat",
        "worker",
        "notify_conn",
        "leader_conn",
    }
    assert PROVIDER.pg_calls > calls_after_open, "reload did not fetch a fresh credential"

    # The rebuilt pool authenticates per physical connection through the
    # provider - awaiting asyncpg's password callable yields a new token.
    newest_pool = next(p for p in reversed(fake_pg) if isinstance(p, _FakePool))
    password = newest_pool.kwargs["password"]
    token = await password()
    assert token == f"pg-token-{PROVIDER.pg_calls}"


async def test_cli_redis_provider_rotates_client_on_reload(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any], fake_redis: list[Any]
) -> None:
    """--redis-credential-provider yields a rotating Redis client."""
    result, settings, connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:PROVIDER",
        "--redis-credential-provider",
        f"{_MODULE}:PROVIDER",
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is not None, "CLI passed no connections= to worker_main"

    async with open_worker_deps(settings, connections=connections) as deps:
        old_dispatcher: Any = deps.dispatcher_pool
        old_heartbeat: Any = deps.heartbeat_pool
        old_worker: Any = deps.worker_pool
        old_notify: Any = deps.notify_conn
        old_redis: Any = deps.redis_client
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.1)
        # Bounded, event-driven waits for the background drains (pools,
        # notify conn, and the old Redis client's aclose) - never a fixed
        # sleep racing them under load.
        for old in (old_dispatcher, old_heartbeat, old_worker, old_notify, old_redis):
            await wait_for(old.closed_event, timeout=5.0)

    assert "redis_client" in reloaded
    assert failed == []
    assert len(fake_redis) >= 2, "reload did not rebuild the Redis client"

    # redis-py re-fetches through the adapter on every (re)connect.
    adapter = fake_redis[-1].credential_provider
    username, password = await adapter.get_credentials_async()
    assert username == "mi-object-id"
    assert password == f"redis-token-{PROVIDER.redis_calls}"


async def test_cli_provider_accepts_zero_arg_factory(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    """``module:make_provider`` (a callable returning a provider) is accepted."""
    _result, settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", f"{_MODULE}:make_provider"
    )
    assert connections is not None
    async with open_worker_deps(settings, connections=connections) as deps:
        old_dispatcher: Any = deps.dispatcher_pool
        old_heartbeat: Any = deps.heartbeat_pool
        old_worker: Any = deps.worker_pool
        old_notify: Any = deps.notify_conn
        reloaded, failed = await reload_credentials(deps, drain_timeout=0.1)
        for old in (old_dispatcher, old_heartbeat, old_worker, old_notify):
            await wait_for(old.closed_event, timeout=5.0)
    assert failed == []
    assert "dispatcher" in reloaded


# ── Workgroup: children are `taskq worker` subprocesses ────────────────


async def test_provider_configurable_by_env_var_alone(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    """TASKQ_PG_CREDENTIAL_PROVIDER alone configures the worker.

    This is what makes the workgroup supervisor work: it spawns
    ``taskq worker`` subprocesses that inherit the environment.
    """
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{_MODULE}:PROVIDER")
    _result, settings, connections = _invoke_worker(monkeypatch)
    assert connections is not None, "env var did not reach the worker command"
    async with open_worker_deps(settings, connections=connections) as deps:
        old_dispatcher: Any = deps.dispatcher_pool
        old_heartbeat: Any = deps.heartbeat_pool
        old_worker: Any = deps.worker_pool
        old_notify: Any = deps.notify_conn
        reloaded, _failed = await reload_credentials(deps, drain_timeout=0.1)
        for old in (old_dispatcher, old_heartbeat, old_worker, old_notify):
            await wait_for(old.closed_event, timeout=5.0)
    assert "dispatcher" in reloaded


def test_workgroup_children_inherit_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """_spawn_child forwards the supervisor's provider env while stripping colliding TCP port vars."""
    from taskq.worker.workgroup import WorkerSpec, _ChildState, _spawn_child

    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", "infra.auth:pg_provider")
    monkeypatch.setenv("TASKQ_REDIS_CREDENTIAL_PROVIDER", "infra.auth:redis_provider")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18600")
    monkeypatch.setenv("TASKQ_METRICS_PORT", "19464")

    child = _ChildState(spec=WorkerSpec(name="w1", queues=["default"]))
    with patch("asyncio.create_subprocess_exec", new_callable=AsyncMock) as mock_exec:
        mock_exec.return_value = MagicMock(stdout=None, stderr=None)
        asyncio.run(_spawn_child(child, "myapp.actors:registry", UUID(int=1)))
    assert mock_exec.call_args is not None
    child_env = mock_exec.call_args.kwargs["env"]
    assert child_env["TASKQ_PG_CREDENTIAL_PROVIDER"] == "infra.auth:pg_provider"
    assert child_env["TASKQ_REDIS_CREDENTIAL_PROVIDER"] == "infra.auth:redis_provider"
    assert "TASKQ_HEALTH_PORT" not in child_env
    assert "TASKQ_METRICS_PORT" not in child_env


def test_worker_subprocess_fails_loudly_on_bad_provider_env() -> None:
    """A `taskq worker` subprocess (as the supervisor spawns) exits 1 on a bad provider."""
    env = dict(os.environ)
    # The child resolves `taskq` from the installed package; point it at this
    # checkout's source, as the suite's own `pythonpath` setting does for the
    # parent (a shared venv may bind an unrelated checkout otherwise).
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(_REPO_ROOT / "src"), env.get("PYTHONPATH")) if part
    )
    env["TASKQ_PG_CREDENTIAL_PROVIDER"] = "no.such.module:make_provider"
    env["TASKQ_PG_DSN"] = "postgresql://app@db.example:5432/taskq"
    proc = subprocess.run(  # noqa: S603  # Why: fixed argv, no shell - this is the supervisor's own spawn shape.
        [sys.executable, "-m", "taskq", "worker", "--actors", _REGISTRY_PATH],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 1, f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
    assert "module not found" in (proc.stdout + proc.stderr).lower()


# ── Import failures are loud and fatal (never a silent DSN fallback) ───


@pytest.mark.parametrize(
    ("ref", "needle"),
    [
        ("no.such.module:make_provider", "module not found"),
        (f"{_MODULE}:nope", "not found in module"),
        ("nocolon", "module:attr"),
        (f"{_MODULE}:NOT_A_PROVIDER", "get_pg_credential"),
    ],
)
def test_bad_pg_provider_is_fatal(monkeypatch: pytest.MonkeyPatch, ref: str, needle: str) -> None:
    result, _settings, connections = _invoke_worker(monkeypatch, "--pg-credential-provider", ref)
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert needle in plain_cli_output(result.stderr)
    assert connections is None, "worker started despite an unusable credential provider"


def test_bad_redis_provider_is_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    result, _settings, connections = _invoke_worker(
        monkeypatch, "--redis-credential-provider", f"{_MODULE}:NOT_A_PROVIDER"
    )
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "get_redis_credential" in plain_cli_output(result.stderr)
    assert connections is None


def test_redis_provider_without_redis_url_is_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    """A Redis provider with no TASKQ_REDIS_URL fails at startup, not silently."""
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    result, _settings, connections = _invoke_worker(
        monkeypatch, "--redis-credential-provider", f"{_MODULE}:PROVIDER"
    )
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "TASKQ_REDIS_URL" in plain_cli_output(result.stderr)
    assert connections is None


def test_no_provider_leaves_connections_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a provider the worker keeps the DSN path (purely additive)."""
    result, _settings, connections = _invoke_worker(monkeypatch)
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is None or not connections.has_any()


# ── migrate / ui ──────────────────────────────────────────────────────


def test_migrate_up_uses_credential_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    """`taskq migrate up --pg-credential-provider` connects through the provider."""
    connected: list[dict[str, Any]] = []

    async def _connect(**kwargs: Any) -> Any:
        connected.append(kwargs)
        conn = MagicMock()
        conn.get_server_version = MagicMock(return_value=server_version_metadata())
        conn.is_closed = MagicMock(return_value=False)
        conn.is_in_transaction = MagicMock(return_value=False)
        from tests._advisory_fake import AdvisoryLockState

        advisory = AdvisoryLockState()

        async def _fetchval(sql: str, *_args: object) -> object:
            verdict = advisory.handle_fetchval(sql)
            if verdict is not None:
                return verdict
            raise AssertionError(f"unexpected SQL in fetchval: {sql!r}")

        conn.fetchval = _fetchval
        conn.execute = AsyncMock(return_value="OK")
        conn.close = AsyncMock()
        return conn

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr("taskq.migrate.apply_pending", AsyncMock(return_value=[]))

    result = runner.invoke(
        app, ["migrate", "up", "--pg-credential-provider", f"{_MODULE}:PROVIDER"]
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connected, "migrate never opened a connection"
    assert PROVIDER.pg_calls > 0, "migrate did not consult the credential provider"
    token = await_sync(connected[-1]["password"])
    assert token.startswith("pg-token-")


def await_sync(coro_fn: Any) -> Any:
    """Run a zero-arg async callable to completion from sync test code."""
    return asyncio.run(coro_fn())


async def test_ui_serve_uses_credential_provider(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    """`taskq ui serve --pg-credential-provider` builds its admin pool through the provider."""
    import taskq.cli as cli_mod
    from taskq.constants import UI_POOL_MAX

    pool_max = UI_POOL_MAX + 2
    monkeypatch.setattr(cli_mod, "UI_POOL_MAX", pool_max)
    captured: dict[str, Any] = {}

    def fake_ui_serve(*args: Any, **kwargs: Any) -> None:
        captured.update(kwargs)

    monkeypatch.setattr("taskq.cli._ui_serve", fake_ui_serve)
    monkeypatch.setenv("TASKQ_PG_CONNECT_TIMEOUT", "3.5")
    result = runner.invoke(app, ["ui", "serve", "--pg-credential-provider", f"{_MODULE}:PROVIDER"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"

    pool_factory = captured.get("pool_factory")
    assert pool_factory is not None, "ui serve ignored the credential provider"
    pool = await pool_factory()

    assert pool.kwargs["max_size"] == pool_max, (
        "the provider-backed UI pool reads the standalone UI's exported ceiling"
    )
    assert PROVIDER.pg_calls > 0
    token = await pool.kwargs["password"]()
    assert token == f"pg-token-{PROVIDER.pg_calls}"
    pool_init = cast("Callable[[Any], Awaitable[None]]", pool.kwargs["init"])
    assert callable(pool_init), "the provider-backed UI pool must apply TaskQ's keepalive policy"
    transport = MagicMock()
    socket_mock = MagicMock()
    transport.get_extra_info.return_value = socket_mock
    await pool_init(
        MagicMock(
            _transport=transport,
            # The per-connection PG floor check (any checkout of this pool
            # asks the server behind the pooler).
            get_server_version=lambda: MagicMock(major=18, minor=0, micro=6),
            fetchval=AsyncMock(return_value=180006),
        )
    )
    assert socket_mock.setsockopt.called
    assert pool.kwargs["timeout"] == 3.5
    conn_factory = captured.get("conn_factory")
    assert conn_factory is not None, "ui serve --migrate needs its provider connection factory"
    migration_conn = await conn_factory()
    assert migration_conn.kwargs["timeout"] == 3.5, (
        "the provider-backed migration connection must use the operator's "
        "TASKQ_PG_CONNECT_TIMEOUT, not asyncpg's/default factory bound"
    )
    # The provider this process loaded is handed to the lifespan to be
    # released at shutdown.
    assert captured["providers"] == [PROVIDER]


def test_ui_serve_closes_one_provider_serving_both_roles_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One instance behind both --pg- and --redis-credential-provider is
    handed to the lifespan once, so its aclose() runs once."""
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))
    monkeypatch.setenv("TASKQ_REDIS_URL", "redis://localhost:6379/0")
    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:PROVIDER",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["providers"] == [PROVIDER]


def test_ui_serve_redis_provider_without_url_is_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: None)
    result = runner.invoke(
        app, ["ui", "serve", "--redis-credential-provider", f"{_MODULE}:PROVIDER"]
    )
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "TASKQ_REDIS_URL" in plain_cli_output(result.stderr)


async def test_reload_interval_without_provider_warns_at_startup(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    """A DSN-only worker with TASKQ_RELOAD_INTERVAL set says so at startup.

    That configuration is the silent no-op this wiring exists to remove:
    the timer fires and rebuilds connections on the same static password.
    """
    import structlog

    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "720")
    _result, settings, connections = _invoke_worker(monkeypatch)
    assert connections is None

    with structlog.testing.capture_logs() as captured:
        async with open_worker_deps(settings, connections=None) as deps:
            # DSN path: only notify_conn (and leader_conn, closed inline
            # before the reload returns) is factory-backed, so the old
            # notify conn is the one resource drained in the background.
            old_notify: Any = deps.notify_conn
            reloaded, _failed = await reload_credentials(deps, drain_timeout=0.1)
            # Bounded, event-driven wait for that drain.
            await wait_for(old_notify.closed_event, timeout=5.0)

    events = [entry.get("event") for entry in captured]
    assert "reload-interval-set-without-credential-provider" in events
    # …and the reload genuinely rotates no credential: only the two dedicated
    # connections reconnect, on the same static DSN.
    assert set(reloaded) == {"notify_conn", "leader_conn"}


async def test_reload_interval_with_provider_does_not_warn(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    import structlog

    monkeypatch.setenv("TASKQ_RELOAD_INTERVAL", "720")
    _result, settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", f"{_MODULE}:PROVIDER"
    )
    with structlog.testing.capture_logs() as captured:
        async with open_worker_deps(settings, connections=connections):
            pass

    events = [entry.get("event") for entry in captured]
    assert "reload-interval-set-without-credential-provider" not in events


# ── Mixed PG/Redis modes, static fallback, and pre-transfer cleanup ────


def _static_fallback_services(captured: list[Any]) -> list[Any]:
    return [
        entry["service"]
        for entry in captured
        if entry.get("event") == "credential-provider-static-fallback"
    ]


def test_worker_static_pg_fallback_leaves_the_dsn_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """A PG ref that says USE_STATIC_CREDENTIALS keeps the DSN path and says so."""
    with structlog.testing.capture_logs() as captured:
        result, _settings, connections = _invoke_worker(
            monkeypatch, "--pg-credential-provider", USE_STATIC_CREDENTIALS_REF
        )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is None
    assert _static_fallback_services(captured) == ["postgresql"]


def test_worker_static_flag_wins_over_provider_environment_before_settings_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flag's precedence includes validation of the environment it replaces.

    A mixed deployment may keep a static pool floor for a deliberately static
    worker while other workers inherit the deployment's real provider.
    """
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{_MODULE}:PROVIDER")
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "1")

    result, _settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", USE_STATIC_CREDENTIALS_REF
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is None


def test_worker_real_provider_flag_still_refuses_a_pinned_pool_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Applying the flag before validation must not excuse a real provider."""
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", USE_STATIC_CREDENTIALS_REF)
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "1")

    result, _settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", f"{_MODULE}:PROVIDER"
    )

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "TASKQ_POOL_MIN_SIZE" in plain_cli_output(result.stderr)
    assert connections is None


def test_worker_both_static_fallbacks_build_no_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two static services must not reach build_worker_connections, which refuses
    a call with neither provider; the result is the plain DSN/URL path."""
    with structlog.testing.capture_logs() as captured:
        result, _settings, connections = _invoke_worker(
            monkeypatch,
            "--pg-credential-provider",
            USE_STATIC_CREDENTIALS_REF,
            "--redis-credential-provider",
            USE_STATIC_CREDENTIALS_REF,
        )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is None
    assert _static_fallback_services(captured) == ["postgresql", "redis"]


def test_worker_real_pg_provider_plus_static_redis_builds_only_pg(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    result, _settings, connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:PROVIDER",
        "--redis-credential-provider",
        USE_STATIC_CREDENTIALS_REF,
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is not None
    assert connections.dispatcher_pool_factory is not None
    assert connections.redis_client_factory is None


def test_worker_static_pg_plus_real_redis_provider_builds_only_redis(
    monkeypatch: pytest.MonkeyPatch, fake_redis: list[Any]
) -> None:
    result, _settings, connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        USE_STATIC_CREDENTIALS_REF,
        "--redis-credential-provider",
        f"{_MODULE}:PROVIDER",
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is not None
    assert connections.dispatcher_pool_factory is None
    assert connections.redis_client_factory is not None


def test_worker_fails_closed_when_a_factory_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, _settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", f"{_MODULE}:none_provider"
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    err = plain_cli_output(result.stderr)
    assert "resolved to None" in err
    assert USE_STATIC_CREDENTIALS_REF in err
    assert connections is None


def test_worker_closes_providers_when_exporter_configuration_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After resolution, before _worker_main owns them, a refused exporter
    configuration must not leak the providers; one shared instance closes once."""
    monkeypatch.setattr("taskq.cli.configure_exporters", _exporter_configuration_fails)

    result, _settings, _connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:CLOSING_PG_PROVIDER",
        "--redis-credential-provider",
        f"{_MODULE}:CLOSING_PG_PROVIDER",
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "unknown exporter" in plain_cli_output(result.stderr)
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 0


def test_worker_closes_providers_when_logging_setup_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Logging configuration is the last step before _worker_main; a refusal
    there still leaves the providers with this command."""

    def _fail(**_kwargs: Any) -> None:
        raise RuntimeError("unknown log format")

    monkeypatch.setattr("taskq.cli.setup_logging", _fail)

    result, _settings, _connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:CLOSING_PG_PROVIDER",
        "--redis-credential-provider",
        f"{_MODULE}:CLOSING_REDIS_PROVIDER",
    )

    assert result.exit_code == 1
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_worker_closes_providers_when_startup_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _cancel(_settings: Any) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr("taskq.cli.configure_exporters", _cancel)

    with pytest.raises(asyncio.CancelledError):
        _invoke_worker(
            monkeypatch,
            "--pg-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:CLOSING_REDIS_PROVIDER",
        )

    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_worker_closes_the_resolved_pg_provider_when_redis_resolution_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result, _settings, connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:CLOSING_PG_PROVIDER",
        "--redis-credential-provider",
        f"{_MODULE}:NOT_A_PROVIDER",
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "get_redis_credential" in plain_cli_output(result.stderr)
    assert connections is None
    assert CLOSING_PG_PROVIDER.close_calls == 1


def test_worker_closes_distinct_providers_when_the_redis_url_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """build_worker_connections' refusal happens after both refs resolved;
    each distinct provider instance must be released."""
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)

    result, _settings, connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:CLOSING_PG_PROVIDER",
        "--redis-credential-provider",
        f"{_MODULE}:CLOSING_REDIS_PROVIDER",
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "TASKQ_REDIS_URL" in plain_cli_output(result.stderr)
    assert connections is None
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_worker_closes_providers_when_bootstrap_input_validation_refuses() -> None:
    """A registry refusal before dependency setup still releases both providers."""
    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _MISMATCHED_REGISTRY_PATH,
            "--pg-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:CLOSING_REDIS_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    assert "actor_registry keys must equal" in str(result.exception)
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_worker_closes_providers_when_connection_construction_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unexpected connection-builder failure still releases both providers."""

    def _fail(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("connection construction failed")

    monkeypatch.setattr("taskq.cli.build_worker_connections", _fail)

    result, _settings, connections = _invoke_worker(
        monkeypatch,
        "--pg-credential-provider",
        f"{_MODULE}:CLOSING_PG_PROVIDER",
        "--redis-credential-provider",
        f"{_MODULE}:CLOSING_REDIS_PROVIDER",
    )

    assert result.exit_code == 1
    assert "connection construction failed" in str(result.exception)
    assert connections is None
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_ui_serve_static_pg_fallback_keeps_the_dsn_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{_MODULE}:PROVIDER")
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "1")

    result = runner.invoke(
        app, ["ui", "serve", "--pg-credential-provider", USE_STATIC_CREDENTIALS_REF]
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["pool_factory"] is None
    assert captured["conn_factory"] is None
    assert captured["providers"] == []


def test_ui_serve_fails_closed_when_a_factory_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A PG factory with a missing ``return`` refuses the UI at startup rather
    than serving its long-lived admin pool from the DSN password."""
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))

    result = runner.invoke(
        app, ["ui", "serve", "--pg-credential-provider", f"{_MODULE}:none_provider"]
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "USE_STATIC_CREDENTIALS" in plain_cli_output(result.stderr)
    assert captured == {}, "the UI started with no provider instead of refusing"


@pytest.mark.parametrize(
    "redis_ref",
    [USE_STATIC_CREDENTIALS_REF, f"{_MODULE}:make_static_credentials"],
    ids=["literal", "factory"],
)
def test_ui_serve_static_redis_fallback_needs_no_redis_url(
    monkeypatch: pytest.MonkeyPatch, redis_ref: str
) -> None:
    """The Redis ref is resolved before the URL is required, so a static
    selection needs no URL; a real provider still does."""
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))

    result = runner.invoke(app, ["ui", "serve", "--redis-credential-provider", redis_ref])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["redis_factory"] is None
    assert captured["providers"] == []


def test_ui_serve_real_pg_provider_and_static_redis_stay_independent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:PROVIDER",
            "--redis-credential-provider",
            USE_STATIC_CREDENTIALS_REF,
        ],
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["pool_factory"] is not None
    assert captured["redis_factory"] is None
    assert captured["providers"] == [PROVIDER]


def test_ui_serve_static_pg_and_real_redis_provider_stay_independent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            USE_STATIC_CREDENTIALS_REF,
            "--redis-credential-provider",
            f"{_MODULE}:PROVIDER",
        ],
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["pool_factory"] is None
    assert captured["conn_factory"] is None
    assert captured["redis_factory"] is not None
    assert captured["providers"] == [PROVIDER]


async def test_ui_serve_redis_provider_uses_configured_protocol(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The CLI-built credential factory preserves TASKQ_REDIS_PROTOCOL."""
    captured: dict[str, Any] = {}
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: captured.update(kw))
    monkeypatch.setenv("TASKQ_REDIS_PROTOCOL", "2")

    result = runner.invoke(
        app,
        ["ui", "serve", "--redis-credential-provider", f"{_MODULE}:PROVIDER"],
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    factory = captured["redis_factory"]
    assert factory is not None
    client = await factory()
    try:
        assert client.connection_pool.make_connection().protocol == 2
    finally:
        await client.aclose()


def test_ui_serve_closes_providers_when_redis_factory_construction_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("Redis factory construction failed")

    monkeypatch.setattr("taskq.cli.make_redis_client_factory", _fail)

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:CLOSING_REDIS_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    assert "Redis factory construction failed" in str(result.exception)
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_ui_serve_closes_resolved_providers_when_the_redis_url_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("TASKQ_REDIS_URL", raising=False)
    monkeypatch.setattr("taskq.cli._ui_serve", lambda *a, **kw: None)

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:CLOSING_REDIS_PROVIDER",
        ],
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "TASKQ_REDIS_URL" in plain_cli_output(result.stderr)
    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_ui_serve_closes_providers_when_the_app_fails_before_its_lifespan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing extra or a bad SSO bundle raises before the lifespan exists;
    nothing downstream then releases the providers this command loaded."""

    def _fail(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("the admin UI requires the [fastapi] extra")

    monkeypatch.setattr("taskq.cli._ui_serve", _fail)

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    assert "[fastapi] extra" in str(result.exception)
    assert CLOSING_PG_PROVIDER.close_calls == 1, "one shared instance closes once"


def test_ui_serve_closes_providers_when_startup_is_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _cancel(*_args: Any, **_kwargs: Any) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr("taskq.cli._ui_serve", _cancel)

    with pytest.raises(asyncio.CancelledError):
        runner.invoke(
            app,
            [
                "ui",
                "serve",
                "--pg-credential-provider",
                f"{_MODULE}:CLOSING_PG_PROVIDER",
                "--redis-credential-provider",
                f"{_MODULE}:CLOSING_REDIS_PROVIDER",
            ],
        )

    assert CLOSING_PG_PROVIDER.close_calls == 1
    assert CLOSING_REDIS_PROVIDER.close_calls == 1


def test_ui_serve_hands_providers_to_the_lifespan_exactly_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Migration failure closes through the lifespan, not again in the command."""
    import uvicorn

    import taskq.cli as cli_mod

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setattr(
        cli_mod.migrate_mod,
        "apply_pending_locked",
        AsyncMock(side_effect=RuntimeError("migration failed")),
    )

    def _run_lifespan(app: Any, **_kwargs: Any) -> None:
        async def _run() -> None:
            async with app.router.lifespan_context(app):
                pass

        asyncio.run(_run())

    monkeypatch.setattr(uvicorn, "run", _run_lifespan)

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--migrate",
            "--pg-credential-provider",
            f"{_MODULE}:CLOSING_PG_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    assert "migration failed" in str(result.exception)
    assert CLOSING_PG_PROVIDER.close_calls == 1


def test_ui_serve_closes_an_unhashable_provider_serving_both_roles_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """dict.fromkeys would raise on this provider; identity dedup closes it once."""

    def _fail(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("startup refused")

    monkeypatch.setattr("taskq.cli._ui_serve", _fail)
    with pytest.raises(TypeError):
        hash(UNHASHABLE_DUAL_PROVIDER)  # premise: no set/dict dedup can serve it

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:UNHASHABLE_DUAL_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:UNHASHABLE_DUAL_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    assert UNHASHABLE_DUAL_PROVIDER.close_calls == 1


def test_ui_serve_closes_distinct_equal_providers_independently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two providers that compare equal still own two sessions; both close."""

    def _fail(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("startup refused")

    monkeypatch.setattr("taskq.cli._ui_serve", _fail)
    assert UNHASHABLE_PG_PROVIDER == UNHASHABLE_REDIS_PROVIDER, "premise: they compare equal"

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--pg-credential-provider",
            f"{_MODULE}:UNHASHABLE_PG_PROVIDER",
            "--redis-credential-provider",
            f"{_MODULE}:UNHASHABLE_REDIS_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    assert UNHASHABLE_PG_PROVIDER.close_calls == 1
    assert UNHASHABLE_REDIS_PROVIDER.close_calls == 1


# ── Provider refs are settings, so the .env cascade reaches them ───────


async def test_provider_configurable_by_dotenv_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fake_pg: list[Any]
) -> None:
    """A provider named only in `.env` configures the worker.

    The refs are read past Typer's ``envvar=`` (which sees
    ``os.environ`` and nothing else); every other TaskQ setting honours
    dotenvmodel's ``.env`` cascade.
    """
    (tmp_path / ".env").write_text(f"TASKQ_PG_CREDENTIAL_PROVIDER={_MODULE}:PROVIDER\n")
    # DOTENV_DIR, not chdir: the session-wide _no_developer_dotfiles
    # fixture pins dotenvmodel at an empty directory.
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))

    _result, settings, connections = _invoke_worker(monkeypatch)
    assert connections is not None, ".env did not reach the worker command"
    async with open_worker_deps(settings, connections=connections) as deps:
        old_dispatcher: Any = deps.dispatcher_pool
        old_heartbeat: Any = deps.heartbeat_pool
        old_worker: Any = deps.worker_pool
        old_notify: Any = deps.notify_conn
        reloaded, _failed = await reload_credentials(deps, drain_timeout=0.1)
        for old in (old_dispatcher, old_heartbeat, old_worker, old_notify):
            await wait_for(old.closed_event, timeout=5.0)
    assert "dispatcher" in reloaded


def test_explicit_flag_beats_dotenv_provider(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fake_pg: list[Any]
) -> None:
    """An explicit --pg-credential-provider still wins over the loaded value."""
    (tmp_path / ".env").write_text("TASKQ_PG_CREDENTIAL_PROVIDER=no.such.module:make_provider\n")
    # DOTENV_DIR, not chdir: the session-wide _no_developer_dotfiles
    # fixture pins dotenvmodel at an empty directory.
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))

    result, _settings, connections = _invoke_worker(
        monkeypatch, "--pg-credential-provider", f"{_MODULE}:PROVIDER"
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is not None


def test_empty_provider_env_is_treated_as_unset(
    monkeypatch: pytest.MonkeyPatch, fake_pg: list[Any]
) -> None:
    """``TASKQ_PG_CREDENTIAL_PROVIDER=`` means "no provider", not a bad ref."""
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", "")
    result, _settings, connections = _invoke_worker(monkeypatch)
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connections is None


def test_migrate_status_uses_dotenv_provider(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fake_pg: list[Any]
) -> None:
    """`taskq migrate status` opens its connection through a .env-named provider."""
    (tmp_path / ".env").write_text(f"TASKQ_PG_CREDENTIAL_PROVIDER={_MODULE}:PROVIDER\n")
    # DOTENV_DIR, not chdir: the session-wide _no_developer_dotfiles
    # fixture pins dotenvmodel at an empty directory.
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setattr("taskq.migrate.list_applied", AsyncMock(return_value=set()))
    monkeypatch.setattr("taskq.migrate.checksum_drifts", AsyncMock(return_value={}))
    monkeypatch.setattr("taskq.migrate.discover", list)

    result = runner.invoke(app, ["migrate", "status"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert PROVIDER.pg_calls > 0, ".env did not reach `migrate status`"
    conns = [built for built in fake_pg if isinstance(built, _FakeConn)]
    assert conns, "migrate status never opened a connection"
    token = await_sync(conns[-1].kwargs["password"])
    assert token.startswith("pg-token-")


# ── the shared --pg-credential-provider flag on every Postgres command ─

_DEAD_LETTER_ID = UUID("018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e4f")
_FLOW_APP_REF = f"{_MODULE}:FLOW_APP"

#: Every Postgres-backed leaf command the shared flag and the scoped
#: adapters reach, with the smallest argv that gets the command to its
#: adapter.
_CREDENTIAL_PROVIDER_COMMANDS: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    ("migrate status", ("migrate", "status")),
    ("migrate up", ("migrate", "up")),
    ("migrate disable-hypertables", ("migrate", "disable-hypertables")),
    ("queues list", ("queues", "list")),
    ("queues get", ("queues", "get", "tenants")),
    ("queues set-mode", ("queues", "set-mode", "tenants", "round_robin")),
    (
        "queues set-max-concurrent",
        ("queues", "set-max-concurrent", "tenants", "--max-concurrent", "2"),
    ),
    (
        "queues set-max-concurrent-per-key",
        ("queues", "set-max-concurrent-per-key", "tenants", "--clear"),
    ),
    ("queues partitions", ("queues", "partitions", "tenants")),
    ("queues pause", ("queues", "pause", "tenants")),
    ("queues resume", ("queues", "resume", "tenants")),
    ("queues depth", ("queues", "depth")),
    ("queues retire", ("queues", "retire", "tenants")),
    ("queues unretire", ("queues", "unretire", "tenants")),
    ("queues retirement-status", ("queues", "retirement-status", "tenants")),
    (
        "queues retarget-overrides",
        ("queues", "retarget-overrides", "--from", "tenants", "--clear"),
    ),
    ("actor-config list", ("actor-config", "list")),
    ("actor-config get", ("actor-config", "get", "cred_worker_actor")),
    (
        "actor-config set",
        ("actor-config", "set", "cred_worker_actor", "--max-concurrent", "2"),
    ),
    ("actor-config deregister", ("actor-config", "deregister", "cred_worker_actor")),
    (
        "actor-config move-queue",
        ("actor-config", "move-queue", "cred_worker_actor", "other"),
    ),
    ("actor-config diff", ("actor-config", "diff", "--actors", _REGISTRY_PATH)),
    ("queue migrate", ("queue", "migrate", "cred_worker_actor", "--to", "other")),
    ("insights", ("insights",)),
    ("dlq list", ("dlq", "list")),
    ("dlq show", ("dlq", "show", str(_DEAD_LETTER_ID))),
    ("dlq redrive", ("dlq", "redrive", str(_DEAD_LETTER_ID))),
    (
        "dlq discard",
        ("dlq", "discard", str(_DEAD_LETTER_ID), "--reason-text", "obsolete"),
    ),
    ("job show", ("job", "show", str(_DEAD_LETTER_ID))),
    ("job events", ("job", "events", str(_DEAD_LETTER_ID))),
    ("job cancel", ("job", "cancel", str(_DEAD_LETTER_ID))),
    ("job retry", ("job", "retry", str(_DEAD_LETTER_ID))),
    ("job cancel-where", ("job", "cancel-where", "--queue", "default")),
    (
        "job cancel-where dry run",
        ("job", "cancel-where", "--queue", "default", "--dry-run"),
    ),
    ("flows list", ("flows", "list")),
    ("flows status", ("flows", "status", str(_DEAD_LETTER_ID))),
    ("flows holds", ("flows", "holds", str(_DEAD_LETTER_ID))),
    (
        "flows signal",
        (
            "flows",
            "signal",
            str(_DEAD_LETTER_ID),
            "review",
            '{"verdict": "ok"}',
            "--app",
            _FLOW_APP_REF,
        ),
    ),
    (
        "flows resolve",
        (
            "flows",
            "resolve",
            str(_DEAD_LETTER_ID),
            '{"verdict": "ok"}',
            "--app",
            _FLOW_APP_REF,
        ),
    ),
    ("flows abandon", ("flows", "abandon", str(_DEAD_LETTER_ID))),
    ("flows cancel", ("flows", "cancel", str(_DEAD_LETTER_ID))),
    ("flows retry", ("flows", "retry", str(_DEAD_LETTER_ID), "review")),
    ("wf cache list", ("wf", "cache", "list")),
    ("wf cache evict", ("wf", "cache", "evict", "--all")),
    (
        "roles apply",
        (
            "roles",
            "apply",
            "--owner-role",
            "taskq_owner",
            "--migration-role",
            "taskq_migrate",
            "--runtime-role",
            "taskq_runtime",
        ),
    ),
    (
        "roles verify",
        (
            "roles",
            "verify",
            "--owner-role",
            "taskq_owner",
            "--migration-role",
            "taskq_migrate",
            "--runtime-role",
            "taskq_runtime",
        ),
    ),
)


def _stop_at_adapter(forwarded: list[str | None]) -> Callable[..., NoReturn]:
    """Record the ref a command hands its scoped adapter, then stop there.

    This table pins the flag's wiring: every Postgres-backed leaf command
    carries the shared option and passes it to the shared adapter
    untouched, so the adapter's env fallback and static sentinel are the
    only resolution paths. What each command does with the connection it
    gets is its own module's contract.
    """

    def _record(_settings: Any, *, pg_provider_ref: str | None = None, **_kwargs: Any) -> NoReturn:
        forwarded.append(pg_provider_ref)
        raise typer.Exit(code=0)

    return _record


@pytest.mark.parametrize(
    ("label", "argv"),
    _CREDENTIAL_PROVIDER_COMMANDS,
    ids=[label for label, _argv in _CREDENTIAL_PROVIDER_COMMANDS],
)
def test_every_command_accepts_and_forwards_the_provider_flag(
    monkeypatch: pytest.MonkeyPatch, label: str, argv: tuple[str, ...]
) -> None:
    """Every Postgres-backed command takes --pg-credential-provider, and the
    flag beats TASKQ_PG_CREDENTIAL_PROVIDER; omitting it forwards ``None`` so
    the adapter resolves the configured ref."""
    forwarded: list[str | None] = []
    recorder = _stop_at_adapter(forwarded)
    monkeypatch.setattr("taskq.cli.cli_pg_connection", recorder)
    monkeypatch.setattr("taskq.cli._job_ops_client", recorder)
    monkeypatch.setattr("taskq.cli._flows_pool", recorder)
    monkeypatch.setattr("taskq._cli_dlq.cli_client", recorder)
    monkeypatch.setattr("taskq._cli_roles.cli_pg_connection", recorder)
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{_MODULE}:PROVIDER")
    flag_ref = f"{_MODULE}:CLOSING_PG_PROVIDER"

    flagged = runner.invoke(app, [*argv, "--pg-credential-provider", flag_ref])
    omitted = runner.invoke(app, list(argv))

    assert flagged.exit_code == 0, f"{label}: {flagged.stderr!r}"
    assert omitted.exit_code == 0, f"{label}: {omitted.stderr!r}"
    assert forwarded == [flag_ref, None], (
        f"{label} did not hand the shared adapter its flag value (then None when omitted)"
    )


@pytest.mark.parametrize(
    ("via_flag", "provider_ref"),
    [
        pytest.param(True, "myapp.auth:provider$1", id="explicit-flag"),
        pytest.param(False, "myapp.auth:env_provider", id="environment-setting"),
    ],
)
def test_flows_status_remedies_carry_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch, via_flag: bool, provider_ref: str
) -> None:
    """``flows status`` repeats the provider it resolved with in its remedies.

    A failed node's retry and a held node's resolve are copy-pasteable
    commands; pasting either must authenticate the same way, whether the
    provider came from the flag or the environment.
    """
    run_id = _DEAD_LETTER_ID
    hold_id = UUID("018f1c7e-5a2b-7c3d-8e4f-9a0b1c2d3e50")

    node_template: dict[str, object] = {
        "deps_pending": 0,
        "blocking_reason": None,
        "absorbed": False,
        "error_class": None,
        "error_message": None,
        "max_attempts": 3,
        "attempt": 0,
        "id": str(UUID(int=1)),
        "started_at": None,
        "map_index": None,
        "failed_parent": None,
        "failed_step": None,
        "cancelled_parent": None,
        "cancelled_step": None,
        "post_barrier": False,
        "post_barrier_keys": None,
        "barrier_source": None,
        "barrier_step_keys": None,
        "lock_expires_at": None,
        "last_heartbeat_at": None,
        "code_version": None,
    }

    class _StatusCodeConn:
        async def fetchrow(self, _sql: str, *_args: object) -> dict[str, object]:
            return {
                "status": "failed",
                "actor": "actor",
                "workflow": "release",
                "cancel_requested_at": None,
                "run_reservations": None,
            }

        async def fetch(self, sql: str, *_args: object) -> list[dict[str, object]]:
            if "wf_signals" in sql:
                return [
                    {
                        "id": str(hold_id),
                        "node_key": "approve",
                        "signal_name": "review",
                        "hold_epoch": 1,
                        "map_index": None,
                        "payload": '{"reason": "needs a human"}',
                        "payload_schema": None,
                        "created_at": None,
                        "expires_at": None,
                    }
                ]
            return [
                {
                    **node_template,
                    "step_key": "ship",
                    "status": "failed",
                    "error_class": "ValueError",
                    "error_message": "boom",
                    "attempt": 1,
                },
                {**node_template, "step_key": "approve", "status": "pending"},
            ]

        async def close(self) -> None: ...

        def terminate(self) -> None: ...

    @contextlib.asynccontextmanager
    async def _fake_connection(
        *_args: object, **_kwargs: object
    ) -> AsyncGenerator[_StatusCodeConn]:
        yield _StatusCodeConn()

    monkeypatch.setattr("taskq.cli.cli_pg_connection", _fake_connection)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    extra_args: list[str] = []
    if via_flag:
        extra_args = ["--pg-credential-provider", provider_ref]
    else:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", provider_ref)

    result = runner.invoke(app, ["flows", "status", str(run_id), *extra_args])

    assert result.exit_code == 0, result.stderr
    out = plain_cli_output(result.stdout)
    quoted = shlex.quote(provider_ref)
    assert f"taskq flows retry {run_id} ship --pg-credential-provider {quoted}" in out
    assert (
        f"taskq flows resolve {hold_id} '<decision json>' --pg-credential-provider {quoted}" in out
    )


@pytest.mark.parametrize(
    ("via_flag", "provider_ref"),
    [
        pytest.param(True, "myapp.auth:provider$1", id="explicit-flag"),
        pytest.param(False, "myapp.auth:env_provider", id="environment-setting"),
    ],
)
def test_flows_status_unknown_run_action_carries_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch, via_flag: bool, provider_ref: str
) -> None:
    """The unknown-run recovery action retains the authentication selection."""

    class _MissingRunConn:
        async def fetchrow(self, _sql: str, *_args: object) -> None:
            return None

    @contextlib.asynccontextmanager
    async def _fake_connection(
        *_args: object, **_kwargs: object
    ) -> AsyncGenerator[_MissingRunConn]:
        yield _MissingRunConn()

    monkeypatch.setattr("taskq.cli.cli_pg_connection", _fake_connection)
    monkeypatch.delenv("TASKQ_PG_CREDENTIAL_PROVIDER", raising=False)
    extra_args: list[str] = []
    if via_flag:
        extra_args = ["--pg-credential-provider", provider_ref]
    else:
        monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", provider_ref)

    result = runner.invoke(app, ["flows", "status", str(_DEAD_LETTER_ID), *extra_args])

    assert result.exit_code == 1
    assert (
        f"Action: taskq flows list --pg-credential-provider {shlex.quote(provider_ref)} "
        "shows the recent runs."
    ) in plain_cli_output(result.stderr)


def test_flows_signal_remedies_carry_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Signal recovery commands repeat the provider selected for the signal."""

    holds: list[Any] = []

    class _Holds:
        def __init__(self, _pool: Any, *, schema: str) -> None:
            assert schema

        async def list(self, _run_id: str) -> list[Any]:
            return holds

    @contextlib.asynccontextmanager
    async def _fake_pool(*_args: object, **_kwargs: object) -> AsyncGenerator[object]:
        yield object()

    monkeypatch.setattr("taskq.cli._flows_pool", _fake_pool)
    monkeypatch.setattr("taskq.workflows.api._hitl.HitlClient", _Holds)
    provider_ref = "myapp.auth:provider$1"
    argv = [
        "flows",
        "signal",
        str(_DEAD_LETTER_ID),
        "review",
        '{"verdict": "ok"}',
        "--app",
        _FLOW_APP_REF,
        "--pg-credential-provider",
        provider_ref,
    ]

    result = runner.invoke(app, argv)

    assert result.exit_code == 1
    assert (
        f"Action: taskq flows holds {_DEAD_LETTER_ID} "
        f"--pg-credential-provider {shlex.quote(provider_ref)} shows what IS pending."
    ) in plain_cli_output(result.stderr)

    holds.extend(
        SimpleNamespace(node_key="review", signal_name=signal_name)
        for signal_name in ("approve", "reject")
    )
    ambiguous = runner.invoke(app, argv)

    assert ambiguous.exit_code == 1
    assert (
        "taskq flows resolve <hold_id> <decision> "
        f"--pg-credential-provider {shlex.quote(provider_ref)}"
    ) in plain_cli_output(ambiguous.stderr)


def test_flows_resolve_unknown_run_action_carries_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A resolve that names a missing run points to a provider-aware list command."""
    from taskq.workflows.api._hitl import HoldContext

    hold = HoldContext(
        hold_id=str(_DEAD_LETTER_ID),
        run_id=str(UUID(int=2)),
        node_key="review",
        signal_name="review",
        hold_epoch=1,
        map_index=None,
        call_id="",
        payload={},
        payload_schema=None,
        reason=None,
        created_at=None,
        expires_at=None,
        status="held",
    )

    class _HeldClient:
        def __init__(self, _pool: Any, *, schema: str) -> None:
            assert schema

        async def get(self, _hold_id: str) -> HoldContext:
            return hold

    class _MissingRunPool:
        async def fetchval(self, *_args: object) -> None:
            return None

    @contextlib.asynccontextmanager
    async def _fake_pool(*_args: object, **_kwargs: object) -> AsyncGenerator[object]:
        yield _MissingRunPool()

    monkeypatch.setattr("taskq.cli._flows_pool", _fake_pool)
    monkeypatch.setattr("taskq.workflows.api._hitl.HitlClient", _HeldClient)
    provider_ref = "myapp.auth:provider$1"

    result = runner.invoke(
        app,
        [
            "flows",
            "resolve",
            str(_DEAD_LETTER_ID),
            '{"verdict": "ok"}',
            "--app",
            _FLOW_APP_REF,
            "--pg-credential-provider",
            provider_ref,
        ],
    )

    assert result.exit_code == 1
    assert (
        "Action: taskq flows list "
        f"--pg-credential-provider {shlex.quote(provider_ref)} shows the recent runs."
    ) in plain_cli_output(result.stderr)


def test_flows_retry_status_action_carries_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused retry names a status command with the same authentication."""

    @contextlib.asynccontextmanager
    async def _fake_pool(*_args: object, **_kwargs: object) -> AsyncGenerator[object]:
        yield object()

    monkeypatch.setattr("taskq.cli._flows_pool", _fake_pool)
    monkeypatch.setattr("taskq.workflows.retry_workflow_node", AsyncMock(return_value=0))
    provider_ref = "myapp.auth:provider$1"

    result = runner.invoke(
        app,
        [
            "flows",
            "retry",
            str(_DEAD_LETTER_ID),
            "review",
            "--pg-credential-provider",
            provider_ref,
        ],
    )

    assert result.exit_code == 1
    assert (
        f"Action: taskq flows status {_DEAD_LETTER_ID} "
        f"--pg-credential-provider {shlex.quote(provider_ref)} "
        "shows the node's current state."
    ) in plain_cli_output(result.stderr)


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(("flows", "list"), id="flows-list"),
        pytest.param(("flows", "holds", str(_DEAD_LETTER_ID)), id="flows-holds"),
        pytest.param(("wf", "cache", "list"), id="cache-list"),
        pytest.param(("wf", "cache", "evict", "--all"), id="cache-evict"),
    ],
)
def test_workflow_migration_remedies_carry_the_selected_credential_provider(
    monkeypatch: pytest.MonkeyPatch, argv: tuple[str, ...]
) -> None:
    """A missing-table remedy is executable with the command's authentication.

    The migration leaf must receive the same provider ref; a bare command
    would otherwise retry with static credentials from the next shell.
    """

    class _MissingWorkflowTables:
        async def fetch(self, *_args: object, **_kwargs: object) -> list[object]:
            raise asyncpg.exceptions.UndefinedTableError()

        @contextlib.asynccontextmanager
        async def acquire(self) -> AsyncGenerator[_MissingWorkflowTables]:
            yield self

    missing_tables = _MissingWorkflowTables()

    @contextlib.asynccontextmanager
    async def _fake_connection(
        *_args: object, **_kwargs: object
    ) -> AsyncGenerator[_MissingWorkflowTables]:
        yield missing_tables

    @contextlib.asynccontextmanager
    async def _fake_pool(
        *_args: object, **_kwargs: object
    ) -> AsyncGenerator[_MissingWorkflowTables]:
        yield missing_tables

    monkeypatch.setattr("taskq.cli.cli_pg_connection", _fake_connection)
    monkeypatch.setattr("taskq.cli._flows_pool", _fake_pool)
    provider_ref = "myapp.auth:provider$1"

    result = runner.invoke(app, [*argv, "--pg-credential-provider", provider_ref])

    assert result.exit_code == 1
    remedy = "taskq migrate up --pg-credential-provider " + shlex.quote(provider_ref)
    assert f"run `{remedy}` against this database" in plain_cli_output(result.stderr)


def test_the_provider_flag_inventory_covers_every_live_leaf_command() -> None:
    """The hand-maintained command tables cannot drift from the real CLI.

    Every live leaf command is classified exactly once (sweep, long-lived
    adapter, or exempt); every swept path is exercised by an argv row in the
    table, and every argv row resolves to a swept leaf as its deepest match;
    and the flag is declared on exactly the commands the classification says
    it is. A newly added command fails here until it is classified, which is
    precisely the arrival the unguarded tables used to miss.
    """
    leaves = _live_leaf_commands()
    classified = _PROVIDER_SWEEP_PATHS | _LONG_LIVED_ADAPTER_PATHS | _PROVIDER_EXEMPT_PATHS

    assert _PROVIDER_SWEEP_PATHS.isdisjoint(_LONG_LIVED_ADAPTER_PATHS)
    assert _PROVIDER_SWEEP_PATHS.isdisjoint(_PROVIDER_EXEMPT_PATHS)
    assert _LONG_LIVED_ADAPTER_PATHS.isdisjoint(_PROVIDER_EXEMPT_PATHS)
    assert classified == frozenset(leaves), (
        "every live leaf command must be classified exactly once: "
        f"unclassified={sorted(frozenset(leaves) - classified)}, "
        f"classified-but-absent={sorted(classified - frozenset(leaves))}"
    )

    for path in _PROVIDER_SWEEP_PATHS:
        assert any(argv[: len(path)] == path for _, argv in _ASSEMBLED_AUTH_COMMANDS), (
            f"{path} is classified as swept but no argv row exercises it"
        )

    for label, argv in _ASSEMBLED_AUTH_COMMANDS:
        matching = [path for path in leaves if argv[: len(path)] == path]
        assert matching, f"{label} ({argv}) reaches no live leaf command"
        deepest = max(matching, key=len)
        assert deepest in _PROVIDER_SWEEP_PATHS, (
            f"{label} ({argv}) resolves to leaf {deepest}, which the sweep does not cover"
        )

    for path in sorted(classified):
        has_flag = _has_provider_option(leaves[path])
        if path in _PROVIDER_EXEMPT_PATHS:
            assert not has_flag, f"{path} is exempt but declares --pg-credential-provider"
        else:
            assert has_flag, f"{path} is flagged in the tables but declares no such option"


#: The scoped-adapter commands plus `doctor`, whose report opens its own
#: provider-backed connection under the same flag and resolver. Together they
#: are every Postgres-backed leaf command the flag reaches directly (`worker`
#: and `ui serve` are long-lived adapters with their own cases above).
_ASSEMBLED_AUTH_COMMANDS: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    *_CREDENTIAL_PROVIDER_COMMANDS,
    ("doctor", ("doctor", "--actors", _REGISTRY_PATH)),
)

#: The leaf commands the per-command sweep above reaches, by argv path.
#: Declared explicitly rather than parsed back out of the argv rows (rows
#: interleave subcommand tokens with positional arguments, so there is no
#: syntactic boundary to recover paths from) and held to the live command
#: tree by the completeness guard below, so a command added to either side
#: fails the classification until the tables agree.
_PROVIDER_SWEEP_PATHS: Final[frozenset[tuple[str, ...]]] = frozenset(
    {
        ("doctor",),
        ("migrate", "status"),
        ("migrate", "up"),
        ("migrate", "disable-hypertables"),
        ("queues", "list"),
        ("queues", "get"),
        ("queues", "set-mode"),
        ("queues", "set-max-concurrent"),
        ("queues", "set-max-concurrent-per-key"),
        ("queues", "partitions"),
        ("queues", "pause"),
        ("queues", "resume"),
        ("queues", "depth"),
        ("queues", "retire"),
        ("queues", "unretire"),
        ("queues", "retirement-status"),
        ("queues", "retarget-overrides"),
        ("actor-config", "list"),
        ("actor-config", "get"),
        ("actor-config", "set"),
        ("actor-config", "deregister"),
        ("actor-config", "move-queue"),
        ("actor-config", "diff"),
        ("queue", "migrate"),
        ("insights",),
        ("dlq", "list"),
        ("dlq", "show"),
        ("dlq", "redrive"),
        ("dlq", "discard"),
        ("job", "show"),
        ("job", "events"),
        ("job", "cancel"),
        ("job", "retry"),
        ("job", "cancel-where"),
        ("flows", "list"),
        ("flows", "status"),
        ("flows", "holds"),
        ("flows", "signal"),
        ("flows", "resolve"),
        ("flows", "abandon"),
        ("flows", "cancel"),
        ("flows", "retry"),
        ("wf", "cache", "list"),
        ("wf", "cache", "evict"),
        ("roles", "apply"),
        ("roles", "verify"),
    }
)

#: The two long-lived adapter commands: same flag and resolver, but their own
#: dedicated lifecycle cases rather than the per-command sweep.
_LONG_LIVED_ADAPTER_PATHS: Final[frozenset[tuple[str, ...]]] = frozenset(
    {("ui", "serve"), ("worker",)}
)

#: Leaf commands that take no ``--pg-credential-provider`` by design: the dev
#: launcher, the three process-local health probes, the two workgroup verbs
#: that spawn workers rather than dial Postgres themselves, and the roles SQL
#: renderer, whose whole contract is printing SQL without a connection.
_PROVIDER_EXEMPT_PATHS: Final[frozenset[tuple[str, ...]]] = frozenset(
    {
        ("dev",),
        ("health", "live"),
        ("health", "metrics"),
        ("health", "ready"),
        ("workgroup", "start"),
        ("workgroup", "validate"),
        ("roles", "sql"),
    }
)


def _live_leaf_commands() -> dict[tuple[str, ...], Any]:
    """Every leaf command of the real CLI, by its argv path.

    The tree is walked through ``commands`` rather than an
    ``isinstance``-narrowed group check: the installed Typer's groups
    inherit from its vendored Click, not top-level ``click.Group``, and a
    leaf can itself carry an empty ``commands`` mapping (the worker command
    group).
    """
    import typer.main

    leaves: dict[tuple[str, ...], Any] = {}

    def _walk(cmd: Any, path: tuple[str, ...]) -> None:
        subcommands = getattr(cmd, "commands", None)
        if not subcommands:
            leaves[path] = cmd
            return
        for name, sub in subcommands.items():
            _walk(sub, (*path, name))

    _walk(typer.main.get_command(app), ())
    return leaves


def _has_provider_option(cmd: Any) -> bool:
    """Whether the command's own options declare ``--pg-credential-provider``."""
    return any(
        "--pg-credential-provider" in getattr(param, "opts", ())
        for param in getattr(cmd, "params", ())
    )


def _record_postgres_opens(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[dict[str, Any]]]:
    """Answer every Postgres open with a recorder, keyed by the seam used.

    Only the driver boundary is doubled: each command runs its own adapter,
    resolver, and teardown exactly as it does in production.
    """
    opened: dict[str, list[dict[str, Any]]] = {"connect": [], "pool": []}

    async def _connect(*_args: Any, **kwargs: Any) -> _RecordingConn:
        opened["connect"].append(kwargs)
        return _RecordingConn(**kwargs)

    async def _create_pool(*_args: Any, **kwargs: Any) -> _RecordingPool:
        opened["pool"].append(kwargs)
        return _RecordingPool()

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    return opened


@pytest.mark.parametrize(
    ("label", "argv"),
    _ASSEMBLED_AUTH_COMMANDS,
    ids=[label for label, _argv in _ASSEMBLED_AUTH_COMMANDS],
)
def test_every_command_uses_and_releases_a_named_provider(
    monkeypatch: pytest.MonkeyPatch, label: str, argv: tuple[str, ...]
) -> None:
    """Every Postgres-backed command, driven through the real Typer dispatch,
    resolves the named provider, authenticates an open through it, closes
    every resource it opened at the asyncpg boundary, and releases the
    provider exactly once after the last of those resources.

    What the command does with the connection afterwards is its own module's
    contract; this pins the wiring every one of them shares.
    """
    opened = _record_postgres_opens(monkeypatch)

    result = runner.invoke(app, [*argv, "--pg-credential-provider", f"{_MODULE}:TEARDOWN_PROVIDER"])

    assert TEARDOWN_PROVIDER.pg_calls >= 1, (
        f"{label} never fetched a credential through the named provider "
        f"(exit {result.exit_code}, stderr: {result.stderr!r})"
    )
    assert opened["connect"] or opened["pool"], (
        f"{label} fetched a credential but never reached a Postgres open"
    )
    before_provider = TEARDOWN_EVENTS[:-1]
    assert before_provider.count("conn") == len(opened["connect"]), (
        f"{label} did not close every connection it opened "
        f"(opened {len(opened['connect'])}, closed {before_provider.count('conn')}): "
        f"{TEARDOWN_EVENTS}"
    )
    assert before_provider.count("client") == len(opened["pool"]), (
        f"{label} did not close every pool it opened "
        f"(opened {len(opened['pool'])}, closed {before_provider.count('client')}): "
        f"{TEARDOWN_EVENTS}"
    )
    assert TEARDOWN_EVENTS.count("provider") == 1, f"{label} closed the provider {TEARDOWN_EVENTS}"
    assert TEARDOWN_EVENTS[-1] == "provider", (
        f"{label} released the provider before the resource built through it: {TEARDOWN_EVENTS}"
    )


@pytest.mark.parametrize(
    ("label", "argv"),
    _ASSEMBLED_AUTH_COMMANDS,
    ids=[label for label, _argv in _ASSEMBLED_AUTH_COMMANDS],
)
def test_every_command_honours_the_static_sentinel(
    monkeypatch: pytest.MonkeyPatch, label: str, argv: tuple[str, ...]
) -> None:
    """The sentinel on every command's flag keeps the static DSN path: one
    redacted fallback warning, an open with no credential, and no refusal."""
    opened = _record_postgres_opens(monkeypatch)
    # Validation must see the same winning ref as the adapter. Otherwise the
    # deployment-wide provider plus a static pool floor refuses the command
    # before its explicit static override can take effect.
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{_MODULE}:PROVIDER")
    monkeypatch.setenv("TASKQ_POOL_MIN_SIZE", "1")

    with structlog.testing.capture_logs() as logs:
        result = runner.invoke(app, [*argv, "--pg-credential-provider", USE_STATIC_CREDENTIALS_REF])

    # Exit 2 is Typer's usage error: the one failure this matrix exists for,
    # a command that does not carry the shared option. What the command does
    # with the connection afterwards is its own module's contract.
    assert result.exit_code != 2, f"{label} rejected the documented flag value: {result.output}"
    fallbacks = [entry for entry in logs if entry["event"] == "credential-provider-static-fallback"]
    assert len(fallbacks) == 1, f"{label}: {[entry['event'] for entry in logs]}"
    assert (fallbacks[0]["service"], fallbacks[0]["ref"]) == (
        "postgresql",
        USE_STATIC_CREDENTIALS_REF,
    )
    static_opens = opened["connect"] + opened["pool"]
    assert static_opens, f"{label} never reached a Postgres open on the static path"
    assert not any("password" in kwargs for kwargs in static_opens), (
        f"{label} resolved a credential on the deliberately static path: {static_opens}"
    )


@pytest.mark.parametrize(
    ("label", "argv"),
    _ASSEMBLED_AUTH_COMMANDS,
    ids=[label for label, _argv in _ASSEMBLED_AUTH_COMMANDS],
)
def test_every_command_fails_closed_when_a_factory_returns_none(
    monkeypatch: pytest.MonkeyPatch, label: str, argv: tuple[str, ...]
) -> None:
    """A factory that forgot its ``return`` must refuse the command (exit 1,
    naming the sentinel) instead of opening the DSN with no credential."""
    opened = _record_postgres_opens(monkeypatch)

    result = runner.invoke(app, [*argv, "--pg-credential-provider", f"{_MODULE}:none_provider"])

    assert result.exit_code == 1, f"{label}: stderr={result.stderr!r}"
    assert "USE_STATIC_CREDENTIALS" in plain_cli_output(result.stderr), (
        f"{label} did not name the deliberate alternative: {result.stderr!r}"
    )
    assert opened == {"connect": [], "pool": []}, f"{label} opened Postgres anyway: {opened}"


def test_leaf_command_static_sentinel_keeps_the_dsn_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """The static sentinel on a leaf command opens the plain DSN connection
    and warns, rather than resolving a provider."""
    conn = MagicMock()
    conn.close = AsyncMock()
    connect = AsyncMock(return_value=conn)
    monkeypatch.setattr("taskq.cli.asyncpg.connect", connect)
    monkeypatch.setattr("taskq.cli.list_queues", AsyncMock(return_value=[]))

    with structlog.testing.capture_logs() as logs:
        result = runner.invoke(
            app, ["queues", "list", "--pg-credential-provider", USE_STATIC_CREDENTIALS_REF]
        )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert connect.await_args is not None
    assert connect.await_args.args == ("postgresql://app@db.example:5432/taskq",)
    assert [entry["event"] for entry in logs] == ["credential-provider-static-fallback"]


def test_flows_command_static_sentinel_keeps_the_dsn_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The static sentinel on a flows command builds the plain DSN pool and
    warns, rather than resolving a provider."""
    captured: dict[str, Any] = {}

    async def _create_pool(*args: Any, **kwargs: Any) -> _RecordingPool:
        captured["dsn"] = args[0]
        captured.update(kwargs)
        return _RecordingPool("pool")

    class _NoHolds:
        def __init__(self, _pool: Any, *, schema: str) -> None:
            assert schema

        async def list(self, _run_id: str) -> list[Any]:
            return []

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    monkeypatch.setattr("taskq.workflows.api._hitl.HitlClient", _NoHolds)

    with structlog.testing.capture_logs() as logs:
        result = runner.invoke(
            app,
            [
                "flows",
                "holds",
                str(_DEAD_LETTER_ID),
                "--pg-credential-provider",
                USE_STATIC_CREDENTIALS_REF,
            ],
        )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["dsn"] == "postgresql://app@db.example:5432/taskq"
    assert "password" not in captured, "the static path resolved a credential"
    fallbacks = [entry for entry in logs if entry["event"] == "credential-provider-static-fallback"]
    assert len(fallbacks) == 1, logs
    assert TEARDOWN_EVENTS == ["pool"]


# ── the scoped adapters: provider use, connect budget, LIFO teardown ──


def _patch_recording_resources(monkeypatch: pytest.MonkeyPatch) -> list[_RecordingConn]:
    """Answer every connect with a stand-in that records its close order.

    Returns the dedicated connections built, so a case that asserts on the
    connect arguments reaches the same instance the command used.
    """
    built: list[_RecordingConn] = []

    async def _connect(*_args: Any, **kwargs: Any) -> _RecordingConn:
        conn = _RecordingConn(**kwargs)
        built.append(conn)
        return conn

    async def _create_pool(*_args: Any, **_kwargs: Any) -> _RecordingPool:
        return _RecordingPool()

    monkeypatch.setattr(asyncpg, "connect", _connect)
    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    return built


def test_queues_read_opens_through_the_provider_and_closes_it_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read command's provider is real: the token reaches asyncpg and the
    connection closes before the provider."""
    built = _patch_recording_resources(monkeypatch)
    monkeypatch.setattr("taskq.cli.list_queues", AsyncMock(return_value=[]))
    monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", "true")
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_POOLED", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://app@db.example:5432/taskq?sslmode=require")

    result = runner.invoke(
        app, ["queues", "list", "--pg-credential-provider", f"{_MODULE}:TEARDOWN_PROVIDER"]
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert TEARDOWN_PROVIDER.pg_calls == 1, "the connection never fetched a credential"
    (conn,) = built
    password = cast("Callable[[], Awaitable[str]]", conn.connect_kwargs["password"])
    assert await_sync(password) == "pg-token"
    assert conn.connect_kwargs["direct_tls"] is True
    assert TEARDOWN_EVENTS == ["conn", "provider"]


def test_refusing_command_still_tears_down_lifo(monkeypatch: pytest.MonkeyPatch) -> None:
    """A command that refuses with ``typer.Exit`` unwinds connection-then-provider
    through the same scope: the refusal path is the one an operator hits most
    often (a missing row), so it must not be the one that leaks."""
    _patch_recording_resources(monkeypatch)
    monkeypatch.setattr("taskq.cli.get_actor_config", AsyncMock(return_value=None))

    result = runner.invoke(
        app,
        [
            "actor-config",
            "get",
            "never-registered",
            "--pg-credential-provider",
            f"{_MODULE}:TEARDOWN_PROVIDER",
        ],
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert TEARDOWN_EVENTS == ["conn", "provider"]


async def _drive_cli_pg_connection(mode: str, entered: asyncio.Event | None = None) -> None:
    async with cli_pg_connection(
        TaskQSettings.load(),
        pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER",
        close_label="test-command",
    ) as conn:
        assert isinstance(conn, _RecordingConn)
        if entered is not None:
            entered.set()
        if mode == "exception":
            raise RuntimeError("the command body failed")
        if mode == "typer-exit":
            raise typer.Exit(code=1)
        if mode == "cancel":
            await asyncio.Event().wait()  # never set: the command parks until cancelled


async def _drive_cli_client(mode: str, entered: asyncio.Event | None = None) -> None:
    async with cli_client(
        TaskQSettings.load(), pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER"
    ) as tq:
        assert tq is not None
        if entered is not None:
            entered.set()
        if mode == "exception":
            raise RuntimeError("the command body failed")
        if mode == "typer-exit":
            raise typer.Exit(code=1)
        if mode == "cancel":
            await asyncio.Event().wait()  # never set: the command parks until cancelled


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("success", ()),
        ("exception", (RuntimeError,)),
        ("typer-exit", (typer.Exit,)),
    ],
)
async def test_cli_pg_connection_closes_the_connection_before_the_provider(
    monkeypatch: pytest.MonkeyPatch, mode: str, expected: tuple[type[BaseException], ...]
) -> None:
    """The connection closes first and the provider last on success, on an
    exception, and on a ``typer.Exit`` refusal."""
    _patch_recording_resources(monkeypatch)
    with contextlib.suppress(*expected):
        await _drive_cli_pg_connection(mode)
    assert TEARDOWN_EVENTS == ["conn", "provider"]


async def test_cli_pg_connection_closes_the_connection_before_the_provider_on_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled command (the CLI's Ctrl-C path) unwinds the same LIFO."""
    _patch_recording_resources(monkeypatch)
    entered = asyncio.Event()
    task = asyncio.create_task(_drive_cli_pg_connection("cancel", entered))
    await wait_for(entered, timeout=5.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert TEARDOWN_EVENTS == ["conn", "provider"]


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("success", ()),
        ("exception", (RuntimeError,)),
        ("typer-exit", (typer.Exit,)),
    ],
)
async def test_cli_client_closes_the_client_before_the_provider(
    monkeypatch: pytest.MonkeyPatch, mode: str, expected: tuple[type[BaseException], ...]
) -> None:
    """The client (its pool) closes first and the provider last on success,
    on an exception, and on a ``typer.Exit`` refusal."""
    _patch_recording_resources(monkeypatch)
    with contextlib.suppress(*expected):
        await _drive_cli_client(mode)
    assert TEARDOWN_EVENTS == ["client", "provider"]


async def test_cli_client_closes_the_client_before_the_provider_on_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled command unwinds the same LIFO for the client adapter."""
    _patch_recording_resources(monkeypatch)
    entered = asyncio.Event()
    task = asyncio.create_task(_drive_cli_client("cancel", entered))
    await wait_for(entered, timeout=5.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert TEARDOWN_EVENTS == ["client", "provider"]


async def test_cli_client_closes_a_partially_opened_client_before_the_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An open failure after resource acquisition still unwinds client first."""

    class _PartiallyOpenedClient:
        def __init__(self, *, dsn: str, schema: str, pg_provider: object) -> None:
            assert dsn
            assert schema
            assert pg_provider is TEARDOWN_PROVIDER

        async def open(self) -> None:
            raise RuntimeError("open failed after acquiring a resource")

        async def close(self) -> None:
            TEARDOWN_EVENTS.append("client")

    monkeypatch.setattr("taskq._cli_common.TaskQ", _PartiallyOpenedClient)

    with pytest.raises(RuntimeError, match="open failed after acquiring a resource"):
        async with cli_client(TaskQSettings.load(), pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER"):
            pass

    assert TEARDOWN_EVENTS == ["client", "provider"]


# ── the flows commands' short-lived pool: provider, floor, LIFO teardown ──


def _patch_flows_pool_factory(
    monkeypatch: pytest.MonkeyPatch, factory: Callable[[], _RecordingPool]
) -> list[dict[str, Any]]:
    """Answer both arms of ``_flows_pool``'s pool creation, recording the kwargs.

    The DSN arm calls ``asyncpg.create_pool(dsn, ...)`` positionally and the
    provider arm goes through ``make_pg_pool_factory``'s keyword call; the
    recording normalises both so a case can assert on the pool a flows
    command would have dialled. Returns the recorded calls.
    """
    calls: list[dict[str, Any]] = []

    async def _create_pool(*args: Any, **kwargs: Any) -> _RecordingPool:
        calls.append({"dsn": args[0] if args else kwargs.get("dsn"), **kwargs})
        return factory()

    monkeypatch.setattr(asyncpg, "create_pool", _create_pool)
    return calls


async def _drive_flows_pool(mode: str, entered: asyncio.Event | None = None) -> None:
    import taskq.cli as cli_mod

    async with cli_mod._flows_pool(  # pyright: ignore[reportPrivateUsage]  # Why: the flows commands' one pool builder is the unit under test.
        TaskQSettings.load(), pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER"
    ) as pool:
        assert isinstance(pool, _RecordingPool)
        if entered is not None:
            entered.set()
        if mode == "exception":
            raise RuntimeError("the command body failed")
        if mode == "typer-exit":
            raise typer.Exit(code=1)
        if mode == "cancel":
            await asyncio.Event().wait()  # never set: the command parks until cancelled


async def test_flows_pool_opens_through_the_provider_with_the_dsn_paths_pool_behaviour(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Switching authentication must not switch pool behaviour.

    The provider-backed flows pool carries the same sizing, statement-cache,
    per-query bound, fork guard, and lifecycle treatment as the DSN pool; only
    the credential source differs (the token rides the password callable, and
    the credential path is TLS-required), and the provider is released last.
    """
    # A zero idle lifetime removes the per-build jitter, so the two arms can be
    # compared exactly; the value itself also proves the lifecycle kwargs were
    # applied rather than the factory's 300 s default.
    import taskq.cli as cli_mod

    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://app@db.example:5432/taskq?sslmode=require",
            "TASKQ_PG_DIRECT_TLS": "true",
            "TASKQ_PG_CONNECT_TIMEOUT": "3.5",
            "TASKQ_STATEMENT_CACHE_SIZE": "17",
            "TASKQ_MAX_CACHED_STATEMENT_LIFETIME": "23",
            "TASKQ_MAX_CACHEABLE_STATEMENT_SIZE": "32768",
            "TASKQ_POOL_MAX_INACTIVE_LIFETIME": "0",
        }
    )
    calls = _patch_flows_pool_factory(monkeypatch, lambda: _RecordingPool("pool"))

    async with cli_mod._flows_pool(  # pyright: ignore[reportPrivateUsage]  # Why: the flows commands' one pool builder is the unit under test.
        settings, pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER"
    ):
        pass
    (provider_call,) = calls
    calls.clear()
    async with cli_mod._flows_pool(settings):  # pyright: ignore[reportPrivateUsage]  # Why: the DSN arm is the comparison baseline.
        pass
    (dsn_call,) = calls

    # Only the credential source may differ, so compare EVERY other kwarg: a
    # pool option added to one arm and not the other fails here.
    provider_only = {"dsn", "password", "init"}
    dsn_only = {"dsn", "init"}
    assert {key: value for key, value in provider_call.items() if key not in provider_only} == {
        key: value for key, value in dsn_call.items() if key not in dsn_only
    }, "the provider arm's pool behaviour drifted from the DSN arm's"
    assert provider_call["max_inactive_connection_lifetime"] == 0.0
    assert provider_call["direct_tls"] is True
    assert dsn_call["direct_tls"] is True
    assert provider_call["timeout"] == 3.5
    assert provider_call["statement_cache_size"] == 17
    assert provider_call["max_cached_statement_lifetime"] == 23
    assert provider_call["max_cacheable_statement_size"] == 32768
    assert callable(provider_call["init"]), "the per-connection setup was dropped"
    assert dsn_call["dsn"] == str(settings.pg_dsn)
    assert provider_call["dsn"].startswith(str(settings.pg_dsn))
    assert "sslmode=require" in provider_call["dsn"], "the token path left TLS optional"
    password = cast("Callable[[], Awaitable[str]]", provider_call["password"])
    assert await password() == "pg-token"
    assert TEARDOWN_EVENTS == ["pool", "provider", "pool"]


#: The three exits a command body can leave through, with the exception each
#: one lets past the pool's scope.
_FLOWS_POOL_BODY_EXITS: Final[tuple[tuple[str, tuple[type[BaseException], ...]], ...]] = (
    ("success", ()),
    ("exception", (RuntimeError,)),
    ("typer-exit", (typer.Exit,)),
)


@pytest.mark.parametrize(
    ("mode", "expected"),
    _FLOWS_POOL_BODY_EXITS,
    ids=[mode for mode, _expected in _FLOWS_POOL_BODY_EXITS],
)
async def test_flows_pool_closes_the_pool_before_the_provider(
    monkeypatch: pytest.MonkeyPatch, mode: str, expected: tuple[type[BaseException], ...]
) -> None:
    """A flows pool unwinds pool-then-provider on success, an exception, and a
    ``typer.Exit`` refusal."""
    _patch_flows_pool_factory(monkeypatch, lambda: _RecordingPool("pool"))
    with contextlib.suppress(*expected):
        await _drive_flows_pool(mode)
    assert TEARDOWN_EVENTS == ["pool", "provider"]


async def test_flows_pool_closes_the_pool_before_the_provider_on_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled flows command (the operator's Ctrl-C) unwinds the same LIFO."""
    _patch_flows_pool_factory(monkeypatch, lambda: _RecordingPool("pool"))
    entered = asyncio.Event()
    task = asyncio.create_task(_drive_flows_pool("cancel", entered))
    await wait_for(entered, timeout=5.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert TEARDOWN_EVENTS == ["pool", "provider"]


async def test_flows_pool_closes_the_pool_before_the_provider_when_the_floor_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A below-floor server refuses the command, and the refused pool still
    closes before the provider."""
    import taskq.cli as cli_mod
    from taskq.exceptions import UnsupportedPostgresVersionError

    class _BelowFloorPool(_RecordingPool):
        def acquire(self, timeout: float | None = None) -> Any:
            return pg_capability_checkout(170004)

    _patch_flows_pool_factory(monkeypatch, lambda: _BelowFloorPool("pool"))
    with pytest.raises(UnsupportedPostgresVersionError, match="17"):
        async with cli_mod._flows_pool(  # pyright: ignore[reportPrivateUsage]  # Why: the floor refusal happens inside the pool's own scope, before a command body can run.
            TaskQSettings.load(), pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER"
        ):
            pytest.fail("a below-floor server must not yield a usable pool")
    assert TEARDOWN_EVENTS == ["pool", "provider"]


async def test_flows_pool_closes_the_pool_before_the_provider_when_the_probe_stalls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A probe that accepts the checkout and never answers fails on its bound
    and unwinds the same LIFO; ``_UI_POOL_COMMAND_TIMEOUT_SECS`` is shrunk as
    the observation seam so the case costs milliseconds."""
    import taskq.cli as cli_mod

    monkeypatch.setattr(cli_mod, "_UI_POOL_COMMAND_TIMEOUT_SECS", 0.05)
    _patch_flows_pool_factory(monkeypatch, lambda: _StalledProbePool("pool"))
    with pytest.raises(TimeoutError):
        async with cli_mod._flows_pool(  # pyright: ignore[reportPrivateUsage]  # Why: the probe bound lives inside the pool's own scope.
            TaskQSettings.load(), pg_provider_ref=f"{_MODULE}:TEARDOWN_PROVIDER"
        ):
            pytest.fail("a stalled capability probe must not yield a usable pool")
    assert TEARDOWN_EVENTS == ["pool", "provider"]


# ── ui serve --migrate keeps its borrowed factory and provider ─────


async def test_ui_serve_migrate_runs_on_the_borrowed_conn_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`ui serve --migrate` applies the pre phase on the factory the UI built,
    and the UI's own provider outlives the migration: it closes once, at
    lifespan exit, never mid-migration."""
    import uvicorn
    from fastapi.testclient import TestClient

    from taskq.cli import _ui_serve

    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    captured: dict[str, Any] = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **_kw: captured.setdefault("app", app))
    monkeypatch.setattr(asyncpg, "create_pool", AsyncMock(return_value=_FakePool()))
    apply = AsyncMock(return_value=[])
    monkeypatch.setattr("taskq.migrate.apply_pending_locked", apply)
    borrowed_conn_factory = MagicMock(name="conn_factory")

    _ui_serve(
        "postgresql://app@db.example:5432/taskq",
        "taskq",
        None,
        "127.0.0.1",
        9999,
        True,
        TaskQSettings.load(),
        conn_factory=borrowed_conn_factory,
        providers=[TEARDOWN_PROVIDER],
    )

    app = captured["app"]
    with TestClient(app):
        assert apply.await_args is not None
        assert apply.await_args.kwargs["conn_factory"] is borrowed_conn_factory
        assert apply.await_args.args == ()
        assert TEARDOWN_EVENTS == [], "the migration closed the UI's provider"

    assert TEARDOWN_EVENTS == ["provider"]


# ── a hung credential fetch is bounded by pg_connect_timeout ───────

_HUNG_CREDENTIAL_COMMANDS: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    ("queues list", ("queues", "list")),
    ("migrate up", ("migrate", "up")),
    ("dlq list", ("dlq", "list")),
    ("job cancel", ("job", "cancel", str(_DEAD_LETTER_ID))),
    ("flows holds", ("flows", "holds", str(_DEAD_LETTER_ID))),
)


@pytest.mark.parametrize(
    ("label", "argv"),
    _HUNG_CREDENTIAL_COMMANDS,
    ids=[label for label, _argv in _HUNG_CREDENTIAL_COMMANDS],
)
def test_hung_credential_fetch_fails_within_pg_connect_timeout(
    monkeypatch: pytest.MonkeyPatch, label: str, argv: tuple[str, ...]
) -> None:
    """A black-holed token endpoint fails the command inside the operator's
    pg_connect_timeout budget (not TaskQ.open's own 30 s reload bound), and
    the provider is still released.

    All three adapters are covered: ``queues list`` and ``migrate up`` open a
    dedicated connection, ``dlq list`` and ``job cancel`` open a client, and
    ``flows holds`` builds the flows pool.
    """
    monkeypatch.setenv("TASKQ_PG_CONNECT_TIMEOUT", "1")
    started = time.monotonic()
    result = runner.invoke(app, [*argv, "--pg-credential-provider", f"{_MODULE}:HANGING_PROVIDER"])
    elapsed = time.monotonic() - started

    assert result.exit_code == 1, f"{label}: exit_code={result.exit_code}"
    assert elapsed < 10.0, f"{label} ignored pg_connect_timeout ({elapsed:.1f}s)"
    assert HANGING_PROVIDER.pg_calls == 1, f"{label} never consulted the provider"
    assert HANGING_PROVIDER.close_calls == 1, f"{label} leaked the provider on timeout"
    # The failure names the budget it exhausted, so the responder is not
    # left reading a bare TimeoutError out of asyncio's internals. `migrate up`
    # renders it through its failure report; the other commands let the
    # exception reach the Typer boundary.
    detail = plain_cli_output(result.stderr) + str(result.exception)
    assert "TASKQ_PG_CONNECT_TIMEOUT" in detail, f"{label}: {detail!r}"


def test_ui_migrate_hung_credential_fetch_fails_within_pg_connect_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The UI's migrate-on-start connection gets the same provider-fetch bound
    as the standalone migration command, and a refused startup still releases
    the provider it resolved."""
    monkeypatch.setenv("TASKQ_PG_CONNECT_TIMEOUT", "1")

    def _open_migration_connection(*_args: Any, **kwargs: Any) -> None:
        factory = kwargs["conn_factory"]
        assert factory is not None

        async def _open_with_test_guard() -> None:
            # The outer guard keeps a regression finite; the assertion below
            # distinguishes the production budget's pointed error from it.
            await asyncio.wait_for(factory(), timeout=5.0)

        asyncio.run(_open_with_test_guard())

    monkeypatch.setattr("taskq.cli._ui_serve", _open_migration_connection)

    result = runner.invoke(
        app,
        [
            "ui",
            "serve",
            "--migrate",
            "--pg-credential-provider",
            f"{_MODULE}:HANGING_PROVIDER",
        ],
    )

    assert result.exit_code == 1
    detail = plain_cli_output(result.stderr) + str(result.exception)
    assert "TASKQ_PG_CONNECT_TIMEOUT" in detail
    assert HANGING_PROVIDER.pg_calls == 1
    assert HANGING_PROVIDER.close_calls == 1


def test_client_command_reads_provider_from_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An omitted flag on a client-backed command uses the configured provider."""
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{_MODULE}:HANGING_PROVIDER")
    monkeypatch.setenv("TASKQ_PG_CONNECT_TIMEOUT", "1")

    result = runner.invoke(app, ["dlq", "list"])

    assert result.exit_code == 1
    assert HANGING_PROVIDER.pg_calls == 1
    assert HANGING_PROVIDER.close_calls == 1
    assert "TASKQ_PG_CONNECT_TIMEOUT" in plain_cli_output(result.stderr) + str(result.exception)

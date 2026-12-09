"""Pins for workgroup → child DI-registry propagation and pre-flight validation.

The contract these tests pin, layer by layer:

* ``WorkerSpec.di_registry`` (directly or via the TOML loader, at
  ``[defaults]`` or per worker) is forwarded to that worker's child command
  line as ``--di-registry module:attr`` - the flag the child CLI resolves.
  The value is forwarded verbatim, including ``taskq.di:NO_DI_REGISTRY``, so a
  worker's own choice overrides both ``[defaults]`` and any ambient
  ``TASKQ_DI_REGISTRY`` the child inherits.
* A load-time validator refuses a ``di_registry`` the child CLI could never
  resolve, while loading stays strictly syntax-only: the configured module is
  never imported and its factory is never invoked in the supervisor.
* ``taskq workgroup validate`` walks each unique effective registry against
  the child workers' real startup rules - the actor graph plus the providers a
  worker registers itself - without sealing or mutating the registry, so a
  module-level registry used by the same process stays usable.
* A worker with no registry configured anywhere is skipped: env-less CI must
  not false-fail a config whose registry is supplied at deploy time.
* End to end through real subprocesses against live PostgreSQL: a plain
  ``python -m taskq worker --di-registry ...`` run and supervisor-spawned
  workgroup children resolve their registry in their own process, dispatch an
  actor against the real database, persist its result, release providers in
  reverse open order, and a worker that names ``taskq.di:NO_DI_REGISTRY``
  never loads the ambient registry its environment names.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import json
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import asyncpg
import pytest
import redis.asyncio as redis_async
import structlog.testing
from pydantic import BaseModel
from typer.testing import CliRunner, Result

from taskq._di import ProviderRegistry
from taskq._di.scope import Scope
from taskq._ids import new_uuid
from taskq.actor import ActorRef, actor
from taskq.backend.clock import Clock, SystemClock
from taskq.cli import app
from taskq.constants import NO_DI_REGISTRY_REF
from taskq.obs import ErrorReporter
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.settings import WorkerSettings
from taskq.testing.assertions import plain_cli_output, wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.workgroup import (
    WorkerHealthConfig,
    WorkerSpec,
    WorkgroupConfig,
    _ChildState,
    _spawn_child,
    load_workgroup_config,
)

_MODULE = "tests.test_workgroup_di_registry"

runner = CliRunner()


class _Payload(BaseModel):
    value: int = 0


class _Cache:
    """A provider the application owns."""


class _Unprovided:
    """A dependency no registry in these cases provides."""


class _LoopClient:
    """A LOOP-scoped provider used to build a scope violation."""


@actor(name="workgroup_di_actor", queue="default")
async def _di_actor(payload: _Payload, cache: _Cache) -> None: ...


@actor(name="workgroup_di_auto_injected_actor", queue="default")
async def _auto_injected_actor(
    payload: _Payload,
    settings: WorkerSettings,
    clock: Clock,
    pool: asyncpg.Pool,
    rate_limits: RateLimitRegistry,
) -> None:
    """Depends only on providers every child worker registers itself."""


@actor(name="workgroup_di_plain_actor", queue="default")
async def _plain_actor(payload: _Payload) -> None: ...


@actor(
    name="workgroup_di_unknown_rate_limit_actor",
    queue="default",
    rate_limits=["workgroup-di-absent-limit"],
)
async def _unknown_rate_limit_actor(payload: _Payload) -> None: ...


DI_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {
        _di_actor.name: _di_actor,
        _auto_injected_actor.name: _auto_injected_actor,
    }
)
NO_DI_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType({_plain_actor.name: _plain_actor})
AUTO_DI_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {_auto_injected_actor.name: _auto_injected_actor}
)
UNKNOWN_RATE_LIMIT_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {_unknown_rate_limit_actor.name: _unknown_rate_limit_actor}
)


@actor(name="workgroup_di_redis_actor", queue="default")
async def _redis_actor(payload: _Payload, client: redis_async.Redis) -> None: ...


@actor(
    name="workgroup_di_redis_rate_limit_actor",
    queue="default",
    rate_limits=[
        TokenBucket(
            name="workgroup-di-redis-limit",
            capacity=1,
            refill_per_second=1,
            backend="redis",
        )
    ],
)
async def _redis_rate_limit_actor(payload: _Payload) -> None: ...


REDIS_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType({_redis_actor.name: _redis_actor})
REDIS_RATE_LIMIT_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {_redis_rate_limit_actor.name: _redis_rate_limit_actor}
)


# ── Module-level registries a TOML can name by ``module:attr`` ─────────────

_BUILT_REGISTRIES: list[ProviderRegistry] = []


def make_valid_registry() -> ProviderRegistry:
    """The registry a DI-serving worker resolves: provides its actor's deps."""
    registry = ProviderRegistry()
    registry.register_value(_Cache, Scope.PROCESS, _Cache())
    return registry


def make_tracked_registry() -> ProviderRegistry:
    """``make_valid_registry`` plus a record, so a test can inspect the object
    the validator actually resolved."""
    registry = make_valid_registry()
    _BUILT_REGISTRIES.append(registry)
    return registry


def make_missing_provider_registry() -> ProviderRegistry:
    registry = ProviderRegistry()

    def build_cache(dep: _Unprovided) -> _Cache:
        return _Cache()

    registry.register_factory(_Cache, Scope.LOOP, build_cache)
    return registry


def make_cycle_registry() -> ProviderRegistry:
    registry = ProviderRegistry()

    def build_cache(dep: _LoopClient) -> _Cache:
        return _Cache()

    def build_loop_client(dep: _Cache) -> _LoopClient:
        return _LoopClient()

    registry.register_factory(_Cache, Scope.LOOP, build_cache)
    registry.register_factory(_LoopClient, Scope.LOOP, build_loop_client)
    return registry


def make_scope_violation_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(_LoopClient, Scope.LOOP, _LoopClient())

    def build_cache(dep: _LoopClient) -> _Cache:
        return _Cache()

    registry.register_factory(_Cache, Scope.PROCESS, build_cache)
    return registry


class _Reporter:
    async def report(self, job: object, exception: BaseException) -> None:
        return None


def make_transient_error_reporter_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(ErrorReporter, Scope.TRANSIENT, cast(ErrorReporter, _Reporter()))
    return registry


def make_process_rate_limit_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(RateLimitRegistry, Scope.PROCESS, RateLimitRegistry())
    return registry


def make_loop_clock_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(Clock, Scope.LOOP, SystemClock())
    return registry


def make_process_connection_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(asyncpg.Connection, Scope.PROCESS, cast(Any, object()))
    return registry


def make_empty_registry() -> ProviderRegistry:
    return ProviderRegistry()


def make_redis_registry() -> ProviderRegistry:
    """A registry that provides ``redis.asyncio.Redis`` itself."""
    registry = ProviderRegistry()
    registry.register_value(redis_async.Redis, Scope.LOOP, cast(Any, object()))
    return registry


def make_process_redis_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(redis_async.Redis, Scope.PROCESS, cast(Any, object()))
    return registry


@pytest.fixture(autouse=True)
def _no_ambient_workgroup_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the process environment the cascade reads, so a developer shell or
    a sibling test cannot decide these outcomes."""
    for name in (
        "TASKQ_DI_REGISTRY",
        "TASKQ_REDIS_URL",
        "TASKQ_HEALTH_PORT",
        "TASKQ_HEALTH_ENABLED",
        "TASKQ_HEALTH_TOKEN",
        "TASKQ_METRICS_PORT",
        "TASKQ_PG_CREDENTIAL_PROVIDER",
        "TASKQ_REDIS_CREDENTIAL_PROVIDER",
    ):
        monkeypatch.delenv(name, raising=False)


def _write_config(tmp_path: Path, body: str, *, actors: str = "NO_DI_ACTORS") -> Path:
    """A workgroup TOML whose ``actors`` reference names a registry in this module."""
    path = tmp_path / "workgroup.toml"
    path.write_text(f'actors = "{_MODULE}:{actors}"\n{body}')
    return path


def _ref(name: str) -> str:
    return f"{_MODULE}:{name}"


def _di_registry_flag_value(args: list[str]) -> str:
    assert "--di-registry" in args, (
        f"cli_args() does not forward --di-registry: {args}. The child command "
        "is assembled from a fixed prefix plus cli_args(), so a field cli_args() "
        "does not emit never reaches the child."
    )
    return args[args.index("--di-registry") + 1]


# ── WorkerSpec: cli_args forwarding and positional compatibility ──────────


def test_worker_spec_forwards_a_di_registry_to_cli_args() -> None:
    spec = WorkerSpec(name="w1", queues=["default"], di_registry=_ref("make_valid_registry"))

    assert _di_registry_flag_value(spec.cli_args()) == _ref("make_valid_registry")


def test_worker_spec_forwards_the_opt_out_sentinel_verbatim() -> None:
    spec = WorkerSpec(name="w1", queues=["default"], di_registry=NO_DI_REGISTRY_REF)

    assert _di_registry_flag_value(spec.cli_args()) == NO_DI_REGISTRY_REF


def test_worker_spec_without_a_di_registry_forwards_no_flag() -> None:
    """Unset means "inherit": the child keeps its own env default."""
    args = WorkerSpec(name="w1", queues=["default"]).cli_args()

    assert "--di-registry" not in args


def test_worker_spec_positional_fields_keep_their_meaning() -> None:
    """``di_registry`` is appended last, so every existing positional argument
    keeps its public meaning and an older construction keeps working."""
    health = WorkerHealthConfig(enabled=True)
    legacy = WorkerSpec(
        "w1",
        ["default"],
        0.5,
        4,
        "batch",
        True,
        "infra.identity:pg_credentials",
        2048,
        health,
        "infra.identity:redis_credentials",
        9464,
        {"critical": 1},
        {"critical": 2},
    )

    assert legacy.metrics_port == 9464
    assert legacy.queue_concurrency_reserved == {"critical": 1}
    assert legacy.queue_concurrency_weights == {"critical": 2}
    assert legacy.di_registry is None

    with_di = WorkerSpec(
        "w1",
        ["default"],
        0.5,
        4,
        "batch",
        True,
        "infra.identity:pg_credentials",
        2048,
        health,
        "infra.identity:redis_credentials",
        9464,
        {"critical": 1},
        {"critical": 2},
        _ref("make_valid_registry"),
    )
    assert with_di.di_registry == _ref("make_valid_registry")


# ── TOML surface: inheritance, override, opt-out, fail-closed syntax ──────


def test_workgroup_toml_defaults_apply_until_a_worker_overrides_them(
    tmp_path: Path,
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[defaults]
di_registry = "{_ref("make_valid_registry")}"

[[workers]]
name = "inherits"
queues = ["default"]

[[workers]]
name = "overrides"
queues = ["default"]
di_registry = "{_ref("make_tracked_registry")}"
""",
    )

    by_name = {worker.name: worker for worker in WorkgroupConfig.from_toml(path).workers}

    assert by_name["inherits"].di_registry == _ref("make_valid_registry")
    assert by_name["overrides"].di_registry == _ref("make_tracked_registry")
    assert _di_registry_flag_value(by_name["inherits"].cli_args()) == _ref("make_valid_registry")
    assert _di_registry_flag_value(by_name["overrides"].cli_args()) == _ref("make_tracked_registry")


def test_workgroup_toml_per_worker_opt_out_reaches_the_child_verbatim(
    tmp_path: Path,
) -> None:
    """The sentinel must override ``[defaults]`` and any ambient
    ``TASKQ_DI_REGISTRY`` the child inherits, so it cannot be normalised away."""
    path = _write_config(
        tmp_path,
        f"""
[defaults]
di_registry = "{_ref("make_valid_registry")}"

[[workers]]
name = "opted-out"
queues = ["default"]
di_registry = "{NO_DI_REGISTRY_REF}"
""",
    )

    spec = WorkgroupConfig.from_toml(path).workers[0]

    assert spec.di_registry == NO_DI_REGISTRY_REF
    assert _di_registry_flag_value(spec.cli_args()) == NO_DI_REGISTRY_REF


@pytest.mark.parametrize(
    "bad_ref",
    [
        "",
        "no_colon_here",
        ":",
        "module:",
        ":attribute",
        "module:attr:extra",
        " mod:attr",
        ".myapp.di:build",
    ],
    ids=[
        "empty",
        "not-module-attr",
        "separator-only",
        "missing-attribute",
        "missing-module",
        "extra-separator",
        "leading-whitespace",
        "relative-import",
    ],
)
def test_workgroup_toml_rejects_an_unusable_worker_di_registry(
    tmp_path: Path, bad_ref: str
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{bad_ref}"
""",
    )

    with pytest.raises(ValueError, match=r"worker\['api'\]\.di_registry") as excinfo:
        WorkgroupConfig.from_toml(path)

    assert "module:attr" in str(excinfo.value) or "identifier" in str(excinfo.value)


@pytest.mark.parametrize(
    "bad_ref",
    ["", "no_colon_here", "module:attr:extra"],
    ids=["empty", "not-module-attr", "extra-separator"],
)
def test_workgroup_toml_rejects_an_unusable_default_di_registry(
    tmp_path: Path, bad_ref: str
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[defaults]
di_registry = "{bad_ref}"

[[workers]]
name = "api"
queues = ["default"]
""",
    )

    with pytest.raises(ValueError, match=r"defaults\.di_registry"):
        WorkgroupConfig.from_toml(path)


def test_workgroup_toml_rejects_an_empty_default_even_when_a_worker_overrides_it(
    tmp_path: Path,
) -> None:
    """An explicit ``""`` is a broken configuration, not an unset default it
    is safe to ignore once one worker names its own registry."""
    path = _write_config(
        tmp_path,
        f"""
[defaults]
di_registry = ""

[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_valid_registry")}"
""",
    )

    with pytest.raises(ValueError, match=r"defaults\.di_registry"):
        WorkgroupConfig.from_toml(path)


# ── Loading stays syntax-only in the supervisor ───────────────────────────


@pytest.fixture
def di_spy_module(tmp_path: Path) -> Iterator[Path]:
    """A DI-registry module and actor registry importable from *tmp_path*.

    The registry module records both its import and its factory invocation, so
    a load that touched either leaves evidence the test can read.
    """
    package = tmp_path / "di_spy"
    package.mkdir()
    (package / "__init__.py").write_text("")
    imported = package / "imported.txt"
    (package / "registry.py").write_text(
        "from pathlib import Path\n"
        "\n"
        "from taskq.di import ProviderRegistry\n"
        "\n"
        f"_IMPORTED = Path({str(imported)!r})\n"
        "_IMPORTED.write_text('imported')\n"
        "\n"
        "\n"
        "def build_registry():\n"
        "    _IMPORTED.with_name('called.txt').write_text('called')\n"
        "    return ProviderRegistry()\n"
    )
    (tmp_path / "di_spy_actors.py").write_text(
        "from pydantic import BaseModel\n"
        "\n"
        "from taskq.actor import actor\n"
        "\n"
        "\n"
        "class Payload(BaseModel):\n"
        "    value: int = 0\n"
        "\n"
        "\n"
        "@actor(name='di_spy_actor', queue='default')\n"
        "async def di_spy_actor(payload: Payload) -> None:\n"
        "    return None\n"
        "\n"
        "\n"
        "registry = {di_spy_actor.name: di_spy_actor}\n"
    )
    sys.path.insert(0, str(tmp_path))
    importlib.invalidate_caches()
    try:
        yield package
    finally:
        sys.path.remove(str(tmp_path))
        for name in ("di_spy", "di_spy.registry", "di_spy_actors"):
            sys.modules.pop(name, None)
        importlib.invalidate_caches()


def _write_di_spy_workgroup(tmp_path: Path) -> Path:
    path = tmp_path / "workgroup.toml"
    path.write_text(
        'actors = "di_spy_actors:registry"\n'
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
        'di_registry = "di_spy.registry:build_registry"\n'
    )
    return path


def test_loading_a_workgroup_never_imports_its_di_registry(
    di_spy_module: Path, tmp_path: Path
) -> None:
    """``load_workgroup_config`` must validate syntax only.

    A supervisor that imported the registry would run the application's DI
    module - and any factory it calls - in the supervisor process, which is
    the child's job and must never happen during ``workgroup start``.
    """
    path = _write_di_spy_workgroup(tmp_path)

    config = load_workgroup_config(path)

    assert config.workers[0].di_registry == "di_spy.registry:build_registry"
    assert "di_spy.registry" not in sys.modules
    assert not (di_spy_module / "imported.txt").exists()
    assert not (di_spy_module / "called.txt").exists()


def test_starting_a_workgroup_never_imports_its_di_registry(
    di_spy_module: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The start command must not add registry resolution around the syntax-only load."""
    path = _write_di_spy_workgroup(tmp_path)

    async def stop_before_supervision(config: WorkgroupConfig) -> None:
        assert config.workers[0].di_registry == "di_spy.registry:build_registry"

    monkeypatch.setattr("taskq.worker.workgroup.run_forever", stop_before_supervision)

    result = runner.invoke(app, ["workgroup", "start", str(path)])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "di_spy.registry" not in sys.modules
    assert not (di_spy_module / "imported.txt").exists()
    assert not (di_spy_module / "called.txt").exists()


# ── The spawned child's real command line ─────────────────────────────────


def test_workgroup_child_argv_resolves_against_the_real_worker_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The argv ``_spawn_child`` assembles carries the worker's registry onto
    the real ``taskq worker`` option surface, which resolves it and hands the
    ``ProviderRegistry`` to the worker bootstrap.

    The ambient value is deliberately unusable: only the forwarded flag can
    make this run succeed, which is what a per-worker registry over an
    inherited ``TASKQ_DI_REGISTRY`` means in production.
    """
    from taskq.worker.workgroup import _ChildState, _spawn_child

    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://app@db.example:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://app@db.example:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://app@pgbouncer.example:6432/taskq")
    monkeypatch.setenv("TASKQ_DI_REGISTRY", "not-a-module-attr-ref")

    child = _ChildState(
        spec=WorkerSpec(
            name="api",
            queues=["default"],
            di_registry=_ref("make_valid_registry"),
        )
    )
    with patch("asyncio.create_subprocess_exec", new_callable=AsyncMock) as spawned:
        spawned.return_value = MagicMock(stdout=None, stderr=None)
        asyncio.run(_spawn_child(child, f"{_MODULE}:NO_DI_ACTORS", UUID(int=1)))
    argv = list(spawned.call_args.args)

    captured: dict[str, Any] = {}

    def _fake_worker_main(settings: Any, **kwargs: Any) -> int:
        captured.update(kwargs)
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", _fake_worker_main)

    assert argv[1:3] == ["-m", "taskq"], argv
    result = runner.invoke(app, argv[3:])

    assert result.exit_code == 0, f"stderr: {result.stderr!r} output: {result.output!r}"
    resolved = captured["di_registry"]
    assert isinstance(resolved, ProviderRegistry)
    assert resolved.is_sealed is False


# ── taskq workgroup validate ──────────────────────────────────────────────


def _invoke_validate(config: Path) -> Result:
    return runner.invoke(app, ["workgroup", "validate", str(config)])


def test_workgroup_validate_accepts_a_resolvable_di_registry(
    tmp_path: Path,
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_valid_registry")}"
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert f"di_registry={_ref('make_valid_registry')}" in plain


def test_workgroup_validate_skips_the_graph_when_no_registry_is_configured(
    tmp_path: Path,
) -> None:
    """Env-less CI validates a config whose registry arrives at deploy time;
    an omitted registry must not be treated as a broken one."""
    path = _write_config(
        tmp_path,
        """
[[workers]]
name = "api"
queues = ["default"]
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "di_registry=" not in plain_cli_output(result.output)


def test_workgroup_validate_uses_the_ambient_di_registry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TASKQ_DI_REGISTRY", _ref("make_valid_registry"))
    path = _write_config(
        tmp_path,
        """
[[workers]]
name = "api"
queues = ["default"]
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert f"di_registry={_ref('make_valid_registry')}" in plain_cli_output(result.output)


def test_workgroup_validate_reads_the_ambient_registry_from_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The child inherits the ``.env`` cascade too, so the pre-flight must
    resolve the same value a child would."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    (tmp_path / ".env").write_text(f"TASKQ_DI_REGISTRY={_ref('make_valid_registry')}\n")
    path = _write_config(
        tmp_path,
        """
[[workers]]
name = "api"
queues = ["default"]
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert f"di_registry={_ref('make_valid_registry')}" in plain_cli_output(result.output)


def test_workgroup_validate_treats_an_empty_ambient_value_as_unset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``TASKQ_DI_REGISTRY=""`` is how the settings cascade spells unset, so it
    must not be resolved (or rejected) as an empty reference."""
    monkeypatch.setenv("TASKQ_DI_REGISTRY", "")
    path = _write_config(
        tmp_path,
        """
[[workers]]
name = "api"
queues = ["default"]
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "di_registry=" not in plain_cli_output(result.output)


def test_workgroup_validate_prefers_the_worker_registry_over_the_ambient_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The child's own flag wins, so the ambient ref must not be validated for
    that worker (it would fail here)."""
    monkeypatch.setenv("TASKQ_DI_REGISTRY", _ref("make_missing_provider_registry"))
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_valid_registry")}"
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert f"di_registry={_ref('make_valid_registry')}" in plain_cli_output(result.output)


def test_workgroup_validate_rejects_a_registry_with_a_missing_provider(
    tmp_path: Path,
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_missing_provider_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "di_registry" in stderr
    assert "no provider registered for" in stderr
    assert "_Unprovided" in stderr


def test_workgroup_validate_rejects_a_registry_with_a_dependency_cycle(
    tmp_path: Path,
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_cycle_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "dependency cycle" in stderr


def test_workgroup_validate_rejects_a_registry_with_a_scope_violation(
    tmp_path: Path,
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_scope_violation_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "depends on" in stderr


def test_workgroup_validate_rejects_a_non_loop_rate_limit_registry(
    tmp_path: Path,
) -> None:
    """The child resolves one LOOP-scoped value so bootstrap and dispatch agree."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_process_rate_limit_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "RateLimitRegistry" in stderr
    assert "Scope.LOOP" in stderr


def test_workgroup_validate_rejects_a_non_process_clock(tmp_path: Path) -> None:
    """The child reads its Clock from ProcessScope even when actors need none."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_loop_clock_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "Clock" in stderr
    assert "LOOP" in stderr
    assert "PROCESS" in stderr
    assert "no provider registered" not in stderr


def test_workgroup_validate_rejects_a_shared_connection_for_a_multi_slot_worker(
    tmp_path: Path,
) -> None:
    """Concurrent children cannot share a connection outside the LOOP cache."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_process_connection_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "asyncpg.Connection" in stderr
    assert "PROCESS" in stderr
    assert "LOOP" in stderr
    assert "teardown-bearing" in stderr
    assert "no provider registered" not in stderr


def test_workgroup_validate_allows_a_shared_connection_for_a_single_slot_worker(
    tmp_path: Path,
) -> None:
    """The scope guard uses the worker's own concurrency, not a global default."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
max_concurrency = 1
di_registry = "{_ref("make_process_connection_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"


def test_workgroup_validate_rejects_an_unregistered_actor_rate_limit(
    tmp_path: Path,
) -> None:
    """The pre-flight includes the child's rate-limit name validation."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_empty_registry")}"
""",
        actors="UNKNOWN_RATE_LIMIT_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "workgroup-di-absent-limit" in stderr


def test_workgroup_validate_rejects_a_transient_error_reporter(
    tmp_path: Path,
) -> None:
    """The hook runs after the actor's scope closed, so the child refuses this
    registration at startup and the pre-flight must name it."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_transient_error_reporter_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "ErrorReporter" in stderr
    assert "TRANSIENT" in stderr


def test_workgroup_validate_rejects_an_unresolvable_di_registry(
    tmp_path: Path,
) -> None:
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("no_such_registry")}"
""",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "no_such_registry" in stderr


def test_workgroup_validate_accepts_the_explicit_opt_out(tmp_path: Path) -> None:
    """The opt-out retains built-in providers while refusing application providers."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{NO_DI_REGISTRY_REF}"
""",
        actors="AUTO_DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert f"di_registry={NO_DI_REGISTRY_REF}" in plain_cli_output(result.output)


def test_workgroup_validate_opt_out_rejects_missing_actor_providers(tmp_path: Path) -> None:
    """Opting out selects the child's built-in-only graph; it does not skip validation."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{NO_DI_REGISTRY_REF}"
""",
        actors="DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "no provider registered for" in stderr
    assert "_Cache" in stderr


def test_workgroup_validate_does_not_seal_the_registry_it_inspects(
    tmp_path: Path,
) -> None:
    """A module-level registry validated by the command must stay usable by a
    later in-process worker, which still has its own providers to register."""
    _BUILT_REGISTRIES.clear()
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_tracked_registry")}"
""",
        actors="NO_DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert len(_BUILT_REGISTRIES) == 1
    registry = _BUILT_REGISTRIES[0]
    assert registry.is_sealed is False
    registry.register_value(_LoopClient, Scope.LOOP, _LoopClient())


def test_workgroup_validate_resolves_each_unique_reference_once(
    tmp_path: Path,
) -> None:
    _BUILT_REGISTRIES.clear()
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_tracked_registry")}"

[[workers]]
name = "worker"
queues = ["default"]
di_registry = "{_ref("make_tracked_registry")}"
""",
        actors="NO_DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert len(_BUILT_REGISTRIES) == 1


# ── Redis auto-injection mirrors the child worker's own condition ─────────


def test_workgroup_validate_requires_redis_for_a_redis_backed_rate_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The child refuses a Redis-backed limit without Redis; validate agrees."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_empty_registry")}"
""",
        actors="REDIS_RATE_LIMIT_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "Redis-backed rate limit" in stderr
    assert "workgroup-di-redis-limit" in stderr

    monkeypatch.setenv("TASKQ_REDIS_URL", "redis://cache.example:6379/0")
    configured = _invoke_validate(path)
    assert configured.exit_code == 0, f"stderr: {configured.stderr}"

    monkeypatch.delenv("TASKQ_REDIS_URL")
    provider_path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_redis_registry")}"
""",
        actors="REDIS_RATE_LIMIT_ACTORS",
    )
    provided = _invoke_validate(provider_path)
    assert provided.exit_code == 0, f"stderr: {provided.stderr}"


def test_workgroup_validate_requires_redis_for_a_redis_dependent_actor(
    tmp_path: Path,
) -> None:
    """No TASKQ_REDIS_URL and no user registration: the child cannot inject
    Redis, so the pre-flight must fail with the missing provider."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_empty_registry")}"
""",
        actors="REDIS_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "no provider registered for" in stderr
    assert "redis.asyncio" in stderr and "Redis" in stderr


def test_workgroup_validate_accepts_redis_when_the_url_is_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TASKQ_REDIS_URL", "redis://cache.example:6379/0")
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_empty_registry")}"
""",
        actors="REDIS_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"


def test_workgroup_validate_accepts_a_user_registered_redis_provider(
    tmp_path: Path,
) -> None:
    """The application's own registration satisfies the dependency even
    without TASKQ_REDIS_URL."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_redis_registry")}"
""",
        actors="REDIS_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"


def test_workgroup_validate_accepts_process_redis_for_actor_injection(
    tmp_path: Path,
) -> None:
    """Actor injection can resolve a PROCESS provider through the scope walk."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_process_redis_registry")}"
""",
        actors="REDIS_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"


def test_workgroup_validate_rejects_non_loop_redis_for_a_redis_rate_limit(
    tmp_path: Path,
) -> None:
    """Rate-limit dispatch reads its Redis client only from LoopScope."""
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_process_redis_registry")}"
""",
        actors="REDIS_RATE_LIMIT_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "redis.asyncio.Redis" in stderr
    assert "Scope.LOOP" in stderr
    assert "PROCESS" in stderr
    assert "Scope.PROCESS" not in stderr


def test_workgroup_validate_does_not_fail_when_the_redis_extra_is_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Probing for the optional extra must not fail the command when it is
    absent, even with TASKQ_REDIS_URL set."""
    monkeypatch.setitem(sys.modules, "redis", None)
    monkeypatch.setenv("TASKQ_REDIS_URL", "redis://cache.example:6379/0")
    path = _write_config(
        tmp_path,
        f"""
[[workers]]
name = "api"
queues = ["default"]
di_registry = "{_ref("make_valid_registry")}"
""",
        actors="NO_DI_ACTORS",
    )

    result = _invoke_validate(path)

    assert result.exit_code == 0, f"stderr: {result.stderr}"


# ── End to end: real subprocesses against live PostgreSQL ─────────────────
#
# Everything above proves one layer at a time. These tests run the assembled
# system: a real ``python -m taskq worker`` process and real supervisor-spawned
# workgroup children resolve ``--di-registry`` in their own interpreter, dispatch
# an actor against the live database, and release the application's providers on
# their way out.
#
# The child modules below are written into ``tmp_path`` and imported by the CHILD
# only (the test process never imports them, and their module paths are on the
# child's PYTHONPATH). Every provider records its open and close, tagged with the
# writing pid, into one file next to the module - so the child's DI lifecycle
# crosses the process boundary as ordered state, and each assertion is on what
# the child actually did rather than on a log line or a wall-clock sleep.

_APPLICATION_REGISTRY_MODULE = "application_di_registry"
_APPLICATION_ACTORS_MODULE = "application_actors"
_PLAIN_ACTORS_MODULE = "plain_actors"
_AMBIENT_REGISTRY_MODULE = "ambient_di_registry"
_LIFECYCLE_EVENTS_FILE = "provider_lifecycle.txt"
_REPO_ROOT = Path(__file__).resolve().parents[1]

_APPLICATION_REGISTRY_SOURCE = '''\
"""An application DI registry whose every lifetime stage is observable.

Each provider records its own open and close, tagged with the writing process
id, so a test observes a child worker's DI lifecycle across the process boundary
as ordered state rather than inferring it from logs.
"""

import os
from collections.abc import AsyncIterator
from pathlib import Path

from taskq.di import ProviderRegistry, Scope
from taskq.exceptions import DIError

_EVENTS = Path(__file__).with_name("provider_lifecycle.txt")


def _record(event: str) -> None:
    with _EVENTS.open("a") as handle:
        handle.write(f"{os.getpid()} {event}\\n")


class ProcessResource:
    """A PROCESS-scoped resource, opened once per worker process."""


class LoopResourceOne:
    """The LOOP-scoped resource the test actors consume."""

    def note(self, event: str) -> None:
        _record(event)


class LoopResourceTwo:
    """A second LOOP-scoped resource, opened after ``LoopResourceOne``."""


class BrokenLoopResource:
    """A LOOP-scoped resource whose factory fails, to refuse a worker boot."""


async def _open_process_resource() -> AsyncIterator[ProcessResource]:
    _record("opened process")
    try:
        yield ProcessResource()
    finally:
        _record("closed process")


async def _open_loop_resource_one() -> AsyncIterator[LoopResourceOne]:
    _record("opened loop-one")
    try:
        yield LoopResourceOne()
    finally:
        _record("closed loop-one")


async def _open_loop_resource_two() -> AsyncIterator[LoopResourceTwo]:
    _record("opened loop-two")
    try:
        yield LoopResourceTwo()
    finally:
        _record("closed loop-two")


async def _open_broken_loop_resource() -> BrokenLoopResource:
    _record("opened broken loop")
    raise DIError("the application's loop resource could not be opened")


def _base_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_factory(ProcessResource, Scope.PROCESS, _open_process_resource)
    registry.register_factory(LoopResourceOne, Scope.LOOP, _open_loop_resource_one)
    registry.register_factory(LoopResourceTwo, Scope.LOOP, _open_loop_resource_two)
    return registry


def build_registry() -> ProviderRegistry:
    _record("registry opened")
    return _base_registry()


def build_override_registry() -> ProviderRegistry:
    _record("override registry opened")
    return _base_registry()


def build_failing_registry() -> ProviderRegistry:
    _record("failing registry opened")
    registry = _base_registry()
    registry.register_factory(BrokenLoopResource, Scope.LOOP, _open_broken_loop_resource)
    return registry
'''

_APPLICATION_ACTORS_SOURCE = '''\
"""Actors for the DI lifecycle tests: one per workgroup worker queue."""

from datetime import timedelta

from pydantic import BaseModel

from taskq.actor import actor

from application_di_registry import LoopResourceOne


class TaskPayload(BaseModel):
    value: int


class TaskResult(BaseModel):
    value: int
    resource: str


@actor(name="default_resource_actor", queue="default", result_ttl=timedelta(hours=1))
async def default_resource_actor(
    payload: TaskPayload, *, resource: LoopResourceOne
) -> TaskResult:
    resource.note("default_resource_actor used loop-one")
    return TaskResult(value=payload.value, resource="loop-one")


@actor(name="override_resource_actor", queue="override", result_ttl=timedelta(hours=1))
async def override_resource_actor(
    payload: TaskPayload, *, resource: LoopResourceOne
) -> TaskResult:
    resource.note("override_resource_actor used loop-one")
    return TaskResult(value=payload.value, resource="loop-one")


ACTORS = {
    default_resource_actor.name: default_resource_actor,
    override_resource_actor.name: override_resource_actor,
}
'''

_PLAIN_ACTORS_SOURCE = '''\
"""An actor with no application DI dependency, for the opt-out test."""

from datetime import timedelta

from pydantic import BaseModel

from taskq.actor import actor


class PlainPayload(BaseModel):
    value: int


class PlainResult(BaseModel):
    value: int


@actor(name="plain_actor", queue="default", result_ttl=timedelta(hours=1))
async def plain_actor(payload: PlainPayload) -> PlainResult:
    return PlainResult(value=payload.value)


ACTORS = {plain_actor.name: plain_actor}
'''

_AMBIENT_REGISTRY_SOURCE = '''\
"""An application DI registry a worker that opted out must never load.

Import and factory invocation each leave a marker file behind, so a leaked
ambient resolution is visible even though it would not fail the worker.
"""

from pathlib import Path

from taskq.di import ProviderRegistry

_HERE = Path(__file__)


def build_registry() -> ProviderRegistry:
    _HERE.with_name("ambient_registry_called.txt").write_text("called")
    return ProviderRegistry()


_HERE.with_name("ambient_registry_imported.txt").write_text("imported")
'''

_CHILD_MODULES = {
    _APPLICATION_REGISTRY_MODULE: _APPLICATION_REGISTRY_SOURCE,
    _APPLICATION_ACTORS_MODULE: _APPLICATION_ACTORS_SOURCE,
    _PLAIN_ACTORS_MODULE: _PLAIN_ACTORS_SOURCE,
    _AMBIENT_REGISTRY_MODULE: _AMBIENT_REGISTRY_SOURCE,
}

#: The order the registry's providers open in both scopes, and the reverse
#: order every one of them must close in: the LIFO contract, stated once.
_PROVIDERS_OPENING_IN_ORDER = ["opened process", "opened loop-one", "opened loop-two"]
_PROVIDERS_CLOSING_IN_REVERSE_ORDER = ["closed loop-two", "closed loop-one", "closed process"]

#: Bounds for the cross-process waits. Generous enough for a cold worker boot
#: under a loaded runner, short enough that a wedged child fails the test.
_JOB_WAIT_TIMEOUT = 90.0
_JOB_POLL_INTERVAL = 0.25
_CHILD_EXIT_TIMEOUT = 30.0
_CHILD_KILL_TIMEOUT = 5.0
_STREAM_DRAIN_TIMEOUT = 5.0


def _write_child_modules(tmp_path: Path, *names: str) -> None:
    """Write the named child-importable modules into *tmp_path*."""
    for name in names:
        (tmp_path / f"{name}.py").write_text(_CHILD_MODULES[name])


def _prepare_child_environment(
    monkeypatch: pytest.MonkeyPatch, schema: ModulePgSchema, tmp_path: Path
) -> None:
    """Point every spawned process at this test's database and child modules.

    The supervisor hands its own environment to each child, so every inherited
    ``TASKQ_*``/``DOTENV_*`` variable is removed first: a developer shell or a
    sibling test's leftover would otherwise decide what the child boots. Dotfiles
    are switched off by default; the tests that exercise the dotenv cascade turn
    them back on explicitly.
    """
    for name in list(os.environ):
        if name.startswith(("TASKQ_", "DOTENV_")):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", schema.schema_name)
    monkeypatch.setenv("DOTENV_READ_DOTFILES", "false")
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([os.fspath(tmp_path), os.fspath(_REPO_ROOT / "src")]),
    )


def _lifecycle_events(path: Path, *, pid: int | None = None) -> list[str]:
    """The provider lifecycle events recorded, optionally for one child pid only.

    A child that never opened a provider leaves no file, which reads as no
    events: the comparison against the expected sequence is the assertion.
    """
    if not path.exists():
        return []
    events: list[str] = []
    for line in path.read_text().splitlines():
        line_pid, _, event = line.partition(" ")
        if pid is None or line_pid == str(pid):
            events.append(event)
    return events


def _child_output(logs: list[dict[str, Any]], worker: str, *, limit: int = 60) -> str:
    """The tail of the output the supervisor forwarded from one child."""
    lines = [
        str(entry.get("line", ""))
        for entry in logs
        if entry.get("event") == "workgroup.child_output" and entry.get("worker") == worker
    ]
    return "\n".join(lines[-limit:])


def _run_worker_cli(args: list[str]) -> subprocess.CompletedProcess[str]:
    """Run one real ``python -m taskq`` invocation in its own process."""
    return subprocess.run(  # noqa: S603  # Why: fixed argv built from module constants; no shell, no caller input.
        [sys.executable, "-m", "taskq", *args],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


async def _insert_pending_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str,
    queue: str,
    payload: dict[str, object],
) -> UUID:
    """Seed one due pending job row the way a producer's INSERT would.

    ``scheduled_at`` sits one second in the past so the row is unambiguously
    claimable however the database clock compares with the claim statement's own
    timestamp when the worker reaches it.
    """
    job_id = new_uuid()
    await conn.execute(
        f"""INSERT INTO "{schema}".jobs (
            id, actor, queue, payload, max_attempts, retry_kind,
            status, priority, scheduled_at
        ) VALUES ($1, $2, $3, $4::jsonb, 3, 'transient', 'pending', 0,
                  statement_timestamp() - interval '1 second')""",  # noqa: S608  # Why: schema is the fixture's hashed identifier; every value is $-bound.
        job_id,
        actor,
        queue,
        json.dumps(payload),
    )
    return job_id


async def _await_job_succeeded(
    conn: asyncpg.Connection,
    schema: str,
    job_id: UUID,
    *,
    child: _ChildState,
    logs: list[dict[str, Any]],
) -> object:
    """Wait for *child* to persist a succeeded, result-bearing row for *job_id*.

    Bounded by ``_JOB_WAIT_TIMEOUT`` and by the child's own life: a child that
    dies first fails here with its exit code and forwarded output, instead of
    burning the whole budget on a worker that can never make progress.
    """
    sql = f'SELECT status, result FROM "{schema}".jobs WHERE id = $1'  # noqa: S608  # Why: schema is the fixture's hashed identifier; the job id is $-bound.

    async def _succeeded() -> bool:
        proc = child.process
        if proc is not None and proc.returncode is not None:
            pytest.fail(
                f"child {child.spec.name!r} exited rc={proc.returncode} before job "
                f"{job_id} succeeded. Child output:\n{_child_output(logs, child.spec.name)}"
            )
        row = await conn.fetchrow(sql, job_id)
        return row is not None and row["status"] == "succeeded"

    try:
        await wait_for_condition(
            _succeeded,
            description=f"job {job_id} reaching a persisted succeeded result",
            timeout=_JOB_WAIT_TIMEOUT,
            poll_interval=_JOB_POLL_INTERVAL,
        )
    except AssertionError as exc:
        # The wait names what never happened; only the harness holds the child's
        # own output, which is the rest of the story an operator needs.
        raise AssertionError(
            f"{exc}\nChild output:\n{_child_output(logs, child.spec.name)}"
        ) from None
    row = await conn.fetchrow(sql, job_id)
    assert row is not None and row["result"] is not None, (
        f"job {job_id} succeeded without persisting its result"
    )
    return json.loads(str(row["result"]))


async def _stop_child(child: _ChildState) -> int | None:
    """SIGTERM *child* and wait for its own clean exit, then reap its pumps.

    Idempotent and bounded on every path: a child that was never spawned returns
    ``None`` so teardown cannot mask the spawn failure, one that ignores SIGTERM
    is killed inside the bound, and the output pumps are awaited to EOF so
    nothing is left un-awaited when a test fails mid-flight.
    """
    proc = child.process
    if proc is None:
        return None
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            proc.terminate()
    try:
        returncode = await asyncio.wait_for(proc.wait(), timeout=_CHILD_EXIT_TIMEOUT)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        returncode = await asyncio.wait_for(proc.wait(), timeout=_CHILD_KILL_TIMEOUT)
    for task in (child.stdout_task, child.stderr_task):
        if task is not None:
            # wait_for cancels and reaps the pump if the stream never reaches EOF.
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=_STREAM_DRAIN_TIMEOUT)
    return returncode


@pytest.mark.integration
async def test_until_idle_worker_runs_a_di_injected_actor_and_tears_down_in_lifo_order(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``python -m taskq worker --di-registry ... --until-idle``, end to end.

    The child resolves the registry into the object its bootstrap consumes,
    dispatches an actor whose dependency only the application registered,
    persists that actor's result in the real database, drains, exits 0, and
    releases its providers in reverse open order - across both scopes and
    within a scope.
    """
    _write_child_modules(tmp_path, _APPLICATION_REGISTRY_MODULE, _APPLICATION_ACTORS_MODULE)
    _prepare_child_environment(monkeypatch, module_pg_schema, tmp_path)
    schema = module_pg_schema.schema_name
    job_id = await _insert_pending_job(
        clean_pg_conn,
        schema,
        actor="default_resource_actor",
        queue="default",
        payload={"value": 7},
    )

    completed = await asyncio.to_thread(
        _run_worker_cli,
        [
            "worker",
            "--actors",
            f"{_APPLICATION_ACTORS_MODULE}:ACTORS",
            "--queues",
            "default",
            "--di-registry",
            f"{_APPLICATION_REGISTRY_MODULE}:build_registry",
            "--until-idle",
            "--idle-settle-window",
            "0.5",
            "--idle-poll-interval",
            "0.25",
            "--idle-max-runtime",
            "60",
        ],
    )

    assert completed.returncode == 0, (
        "the DI-backed --until-idle worker did not drain cleanly:\n"
        f"{completed.stderr}\n{completed.stdout}"
    )
    row = await clean_pg_conn.fetchrow(
        f'SELECT status, result FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is the fixture's hashed identifier; the job id is $-bound.
        job_id,
    )
    assert row is not None and row["status"] == "succeeded", (
        f"the DI-injected actor did not run against the real database: {row}"
    )
    assert json.loads(str(row["result"])) == {"value": 7, "resource": "loop-one"}, (
        "the actor's result did not persist through the DI-injected provider path"
    )
    events_file = tmp_path / _LIFECYCLE_EVENTS_FILE
    assert events_file.exists(), (
        "the worker never opened its application providers, so it dispatched "
        f"without the registry it was given:\n{completed.stderr}"
    )
    assert _lifecycle_events(events_file) == [
        "registry opened",
        *_PROVIDERS_OPENING_IN_ORDER,
        "default_resource_actor used loop-one",
        *_PROVIDERS_CLOSING_IN_REVERSE_ORDER,
    ]


@pytest.mark.integration
async def test_workgroup_children_resolve_their_own_registries_and_tear_down_in_lifo_order(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supervisor children spawned from validated TOML each resolve their registry.

    One worker inherits ``[defaults].di_registry`` and one overrides it. Each
    child runs the actor bound to its own queue, records the registry it built
    inside its own process, persists the actor's result, and - on SIGTERM -
    closes its providers in reverse open order. The two children share one
    database, so the per-pid split of the events file is what proves which
    registry each child actually resolved.
    """
    _write_child_modules(tmp_path, _APPLICATION_REGISTRY_MODULE, _APPLICATION_ACTORS_MODULE)
    _prepare_child_environment(monkeypatch, module_pg_schema, tmp_path)
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        f"""
actors = "{_APPLICATION_ACTORS_MODULE}:ACTORS"

[defaults]
di_registry = "{_APPLICATION_REGISTRY_MODULE}:build_registry"

[[workers]]
name = "inheriting"
queues = ["default"]

[[workers]]
name = "overriding"
queues = ["override"]
di_registry = "{_APPLICATION_REGISTRY_MODULE}:build_override_registry"
"""
    )
    config = WorkgroupConfig.from_toml(config_path)
    by_name = {worker.name: worker for worker in config.workers}
    schema = module_pg_schema.schema_name
    jobs = {
        "inheriting": await _insert_pending_job(
            clean_pg_conn,
            schema,
            actor="default_resource_actor",
            queue="default",
            payload={"value": 1},
        ),
        "overriding": await _insert_pending_job(
            clean_pg_conn,
            schema,
            actor="override_resource_actor",
            queue="override",
            payload={"value": 2},
        ),
    }
    wg_instance = new_uuid()
    children = {name: _ChildState(spec=spec) for name, spec in by_name.items()}

    with structlog.testing.capture_logs() as logs:
        try:
            for child in children.values():
                await _spawn_child(child, config.actors, wg_instance)
            results = {
                name: await _await_job_succeeded(
                    clean_pg_conn, schema, job_id, child=children[name], logs=logs
                )
                for name, job_id in jobs.items()
            }
            exits = {name: await _stop_child(child) for name, child in children.items()}
        finally:
            for child in children.values():
                await _stop_child(child)

    assert results == {
        "inheriting": {"value": 1, "resource": "loop-one"},
        "overriding": {"value": 2, "resource": "loop-one"},
    }, "a supervised child did not run its actor through the DI-injected provider"
    assert exits == {"inheriting": 0, "overriding": 0}, (
        f"a supervised child did not shut down cleanly: {exits}\n"
        f"{_child_output(logs, 'inheriting')}\n{_child_output(logs, 'overriding')}"
    )

    events_file = tmp_path / _LIFECYCLE_EVENTS_FILE
    records = {}
    for name, child in children.items():
        proc = child.process
        assert proc is not None
        records[name] = _lifecycle_events(events_file, pid=proc.pid)

    assert records["inheriting"] == [
        "registry opened",
        *_PROVIDERS_OPENING_IN_ORDER,
        "default_resource_actor used loop-one",
        *_PROVIDERS_CLOSING_IN_REVERSE_ORDER,
    ]
    assert records["overriding"] == [
        "override registry opened",
        *_PROVIDERS_OPENING_IN_ORDER,
        "override_resource_actor used loop-one",
        *_PROVIDERS_CLOSING_IN_REVERSE_ORDER,
    ]


@pytest.mark.integration
async def test_an_opted_out_worker_never_loads_the_ambient_registry(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq.di:NO_DI_REGISTRY`` in the workgroup beats the ambient reference.

    The child inherits ``TASKQ_DI_REGISTRY`` in its environment and in a
    ``.env`` that wins under ``DOTENV_OVERRIDE=true``. The positive outcome is
    asserted first - a DI-free actor runs against the real database, persists
    its result, and the child exits cleanly - and only then is the absence of
    any load or factory event from the ambient registry asserted, so a child
    that merely died early cannot make the opt-out look effective.
    """
    _write_child_modules(tmp_path, _PLAIN_ACTORS_MODULE, _AMBIENT_REGISTRY_MODULE)
    _prepare_child_environment(monkeypatch, module_pg_schema, tmp_path)
    ambient_ref = f"{_AMBIENT_REGISTRY_MODULE}:build_registry"
    monkeypatch.delenv("DOTENV_READ_DOTFILES")
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    monkeypatch.setenv("TASKQ_DI_REGISTRY", ambient_ref)
    (tmp_path / ".env").write_text(f"TASKQ_DI_REGISTRY={ambient_ref}\n")

    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        f"""
actors = "{_PLAIN_ACTORS_MODULE}:ACTORS"

[[workers]]
name = "opted-out"
queues = ["default"]
di_registry = "{NO_DI_REGISTRY_REF}"
"""
    )
    config = WorkgroupConfig.from_toml(config_path)
    spec = config.workers[0]
    assert spec.di_registry == NO_DI_REGISTRY_REF
    schema = module_pg_schema.schema_name
    job_id = await _insert_pending_job(
        clean_pg_conn, schema, actor="plain_actor", queue="default", payload={"value": 11}
    )
    child = _ChildState(spec=spec)

    with structlog.testing.capture_logs() as logs:
        try:
            await _spawn_child(child, config.actors, new_uuid())
            result = await _await_job_succeeded(
                clean_pg_conn, schema, job_id, child=child, logs=logs
            )
            returncode = await _stop_child(child)
        finally:
            await _stop_child(child)

    assert result == {"value": 11}, (
        "the DI-free actor did not run and persist its result against the real "
        f"database:\n{_child_output(logs, spec.name)}"
    )
    assert returncode == 0, (
        f"the opted-out child did not shut down cleanly (rc={returncode}):\n"
        f"{_child_output(logs, spec.name)}"
    )
    assert not (tmp_path / "ambient_registry_imported.txt").exists(), (
        f"the child imported the ambient DI registry despite naming {NO_DI_REGISTRY_REF}"
    )
    assert not (tmp_path / "ambient_registry_called.txt").exists(), (
        f"the child invoked the ambient DI registry factory despite naming {NO_DI_REGISTRY_REF}"
    )


@pytest.mark.integration
async def test_a_failing_loop_provider_refuses_boot_after_tearing_down_opened_providers(
    module_pg_schema: ModulePgSchema,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Early-startup failure still releases every provider already opened.

    The registry's LOOP scope opens two resources and then fails on the third.
    The worker must refuse to boot - a clean stderr line and exit 1, never a
    traceback - after releasing the two it opened and the PROCESS provider
    opened before them, in reverse order.
    """
    _write_child_modules(tmp_path, _APPLICATION_REGISTRY_MODULE, _APPLICATION_ACTORS_MODULE)
    _prepare_child_environment(monkeypatch, module_pg_schema, tmp_path)

    completed = await asyncio.to_thread(
        _run_worker_cli,
        [
            "worker",
            "--actors",
            f"{_APPLICATION_ACTORS_MODULE}:ACTORS",
            "--queues",
            "default",
            "--di-registry",
            f"{_APPLICATION_REGISTRY_MODULE}:build_failing_registry",
        ],
    )

    assert completed.returncode == 1, (
        "a worker whose provider cannot open must exit 1, not "
        f"{completed.returncode}:\n{completed.stderr}\n{completed.stdout}"
    )
    assert "the application's loop resource could not be opened" in completed.stderr, (
        f"the failure's own cause did not reach the operator:\n{completed.stderr}"
    )
    assert "Traceback (most recent call last)" not in completed.stderr, (
        f"the refusal escaped as an unhandled exception:\n{completed.stderr}"
    )
    events_file = tmp_path / _LIFECYCLE_EVENTS_FILE
    assert events_file.exists(), (
        f"the worker opened no provider before failing:\n{completed.stderr}"
    )
    assert _lifecycle_events(events_file) == [
        "failing registry opened",
        *_PROVIDERS_OPENING_IN_ORDER,
        "opened broken loop",
        *_PROVIDERS_CLOSING_IN_REVERSE_ORDER,
    ]

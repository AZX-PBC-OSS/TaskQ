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
"""

from __future__ import annotations

import asyncio
import importlib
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
from pydantic import BaseModel
from typer.testing import CliRunner, Result

from taskq._di import ProviderRegistry
from taskq._di.scope import Scope
from taskq.actor import ActorRef, actor
from taskq.backend.clock import Clock
from taskq.cli import app
from taskq.constants import NO_DI_REGISTRY_REF
from taskq.obs import ErrorReporter
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.testing.assertions import plain_cli_output
from taskq.worker.workgroup import (
    WorkerHealthConfig,
    WorkerSpec,
    WorkgroupConfig,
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
async def _auto_injected_actor(payload: _Payload, clock: Clock, pool: asyncpg.Pool) -> None:
    """Depends only on providers every child worker registers itself."""


@actor(name="workgroup_di_plain_actor", queue="default")
async def _plain_actor(payload: _Payload) -> None: ...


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


@actor(name="workgroup_di_redis_actor", queue="default")
async def _redis_actor(payload: _Payload, client: redis_async.Redis) -> None: ...


REDIS_ACTORS: Mapping[str, ActorRef[Any, Any]] = MappingProxyType({_redis_actor.name: _redis_actor})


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


def make_empty_registry() -> ProviderRegistry:
    return ProviderRegistry()


def make_redis_registry() -> ProviderRegistry:
    """A registry that provides ``redis.asyncio.Redis`` itself."""
    registry = ProviderRegistry()
    registry.register_value(redis_async.Redis, Scope.LOOP, cast(Any, object()))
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

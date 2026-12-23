"""Tests for taskq worker CLI subcommand."""

import os
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq.actor import ActorRef, actor
from taskq.cli import app, main
from taskq.constants import NO_DI_REGISTRY_REF
from taskq.di import ProviderRegistry, Scope
from taskq.exceptions import (
    ActorConfigDriftError,
    ActorConfigDriftList,
    DependencyCycle,
    DIError,
    MissingProvider,
    ScopeViolation,
)
from taskq.testing.assertions import plain_cli_output

runner = CliRunner()


class _Payload(BaseModel):
    value: int


@actor(name="cli_worker_actor", queue="default")
async def _cli_worker_actor(payload: _Payload) -> None: ...


# A populated registry: the CLI refuses an empty one (a worker with no
# actors dispatches nothing), so a stand-in fixture must carry an actor.
_REGISTRY: Mapping[str, ActorRef[Any, Any]] = MappingProxyType(
    {"cli_worker_actor": _cli_worker_actor}
)
_REGISTRY_PATH = "tests.test_cli_worker:_REGISTRY"

_BAD_TYPE: int = 5

_BAD_TYPE_PATH = "tests.test_cli_worker:_BAD_TYPE"

_WATCH_PATH_ONE = "/tmp/one"  # noqa: S108 # Why: literal never touched on disk - dev_watch_loop is stubbed.
_WATCH_PATH_TWO = "/tmp/two"  # noqa: S108 # Why: literal never touched on disk - dev_watch_loop is stubbed.


# ── DI registry targets ──────────────────────────────────────────────────

_DI_REGISTRY = ProviderRegistry()

#: Every call of a factory the worker resolved, so a test can prove the command
#: never reached the credential path at all.
_CREDENTIAL_PROVIDER_CALLS: list[int] = []

#: Every build of the application's DI registry, so a test can prove resolution
#: happens once per start and is never cached across starts.
_DI_FACTORY_CALLS: list[int] = []


def build_di_registry() -> ProviderRegistry:
    return ProviderRegistry()


def build_counted_di_registry() -> ProviderRegistry:
    _DI_FACTORY_CALLS.append(1)
    return ProviderRegistry()


class _RecordingPgProvider:
    async def get_pg_credential(self) -> Any: ...


def make_recording_pg_provider() -> _RecordingPgProvider:
    _CREDENTIAL_PROVIDER_CALLS.append(1)
    return _RecordingPgProvider()


def test_actors_resolution_passes_registry_to_worker_main(monkeypatch: Any) -> None:
    """--actors resolution passes resolved registry to worker_main."""
    captured_settings: Any = None
    captured_registry: Any = None

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        nonlocal captured_settings, captured_registry
        captured_settings = settings
        captured_registry = actor_registry
        return 42

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 42, f"stderr: {result.stderr}"
    assert captured_registry is _REGISTRY


def test_module_not_found_exit_code_and_message() -> None:
    """missing module produces exit code 1 and module error."""
    result = runner.invoke(app, ["worker", "--actors", "no.such.module:registry"])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "module not found" in plain_cli_output(result.stderr).lower()


def test_bad_type_exit_code_and_message() -> None:
    """non-Mapping/non-Iterable attribute produces exit code 1 and type error."""
    result = runner.invoke(app, ["worker", "--actors", _BAD_TYPE_PATH])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "expected Mapping[str, ActorRef] or Iterable[ActorRef]" in plain_cli_output(
        result.stderr
    )


def test_force_update_flag_true(monkeypatch: Any) -> None:
    """--force-update-actor-config passes True in settings."""
    captured_settings: Any = None

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        nonlocal captured_settings
        captured_settings = settings
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(
        app, ["worker", "--actors", _REGISTRY_PATH, "--force-update-actor-config"]
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured_settings is not None
    assert captured_settings.force_update_actor_config is True


def test_force_update_flag_default_false(monkeypatch: Any) -> None:
    """without --force-update-actor-config, settings is False."""
    captured_settings: Any = None

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        nonlocal captured_settings
        captured_settings = settings
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured_settings is not None
    assert captured_settings.force_update_actor_config is False


def test_env_var_force_update_config(monkeypatch: Any) -> None:
    """TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true reflected in settings via dotenvmodel."""
    captured_settings: Any = None

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        nonlocal captured_settings
        captured_settings = settings
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    monkeypatch.setenv("TASKQ_FORCE_UPDATE_ACTOR_CONFIG", "true")
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured_settings is not None
    assert captured_settings.force_update_actor_config is True


def test_max_concurrency_flag_overrides_environment(monkeypatch: Any) -> None:
    captured_settings: Any = None

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        nonlocal captured_settings
        captured_settings = settings
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    monkeypatch.setenv("TASKQ_MAX_CONCURRENCY", "32")
    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--max-concurrency", "6"],
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured_settings.max_concurrency == 6


def test_drift_error_produces_exit_one_and_hint(monkeypatch: Any) -> None:
    """ActorConfigDriftList caught at CLI - exit 1 with drift message and hint."""
    drift_error = ActorConfigDriftError(
        actor="test_actor",
        field="metadata",
        registered={"team": "platform"},
        stored={"team": "ops"},
    )
    drift_list = ActorConfigDriftList((drift_error,))

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        raise drift_list

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert str(drift_error) in plain_cli_output(result.stderr)
    assert "--force-update-actor-config" in plain_cli_output(result.stderr)


# ── dev_watch subcommand ─────────────────────────────────────────────────


def test_dev_watch_module_not_found_exit_code_and_message() -> None:
    """dev: missing module produces exit code 1 and 'module not found' message."""
    result = runner.invoke(app, ["dev", "no.such.module:registry"])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "cannot import" in plain_cli_output(result.stderr).lower()
    assert "module not found" in plain_cli_output(result.stderr).lower()


def test_dev_watch_bad_actors_syntax_exit_code_and_message() -> None:
    """dev: missing 'module:attr' separator produces exit code 1."""
    result = runner.invoke(app, ["dev", "no_colon_here"])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "expected module:attr syntax" in plain_cli_output(result.stderr)


def test_dev_watch_generic_import_error_exit_code_and_message(monkeypatch: Any) -> None:
    """dev: a generic (non-ModuleNotFoundError) import exception is reported and exits 1."""

    def fake_import_module(name: str) -> Any:
        if name == "tests.test_cli_worker":
            raise RuntimeError("boom during import")
        raise ModuleNotFoundError(name)

    monkeypatch.setattr("taskq.cli.importlib.import_module", fake_import_module)
    result = runner.invoke(app, ["dev", _REGISTRY_PATH])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "boom during import" in plain_cli_output(result.stderr)


def test_dev_watch_attribute_not_found_exit_code_and_message() -> None:
    """dev: attribute missing from an otherwise-importable module exits 1."""
    result = runner.invoke(app, ["dev", "tests.test_cli_worker:_DOES_NOT_EXIST"])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "not found in module" in plain_cli_output(result.stderr)


def test_dev_watch_happy_path_default_cwd(monkeypatch: Any) -> None:
    """dev: with no --watch, watch_paths defaults to [str(Path.cwd())] and dev_watch_loop runs."""
    captured: dict[str, Any] = {}

    async def fake_dev_watch_loop(
        module_attr: str,
        *,
        watch_paths: Sequence[str],
        grace_period: float,
        di_registry: str | None = None,
    ) -> None:
        captured["module_attr"] = module_attr
        captured["watch_paths"] = list(watch_paths)
        captured["grace_period"] = grace_period

    monkeypatch.setattr("taskq.cli.dev_watch_loop", fake_dev_watch_loop)
    result = runner.invoke(app, ["dev", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["module_attr"] == _REGISTRY_PATH
    assert captured["watch_paths"] == [str(Path.cwd())]
    assert captured["grace_period"] == 5.0
    assert "watching" in plain_cli_output(result.stderr).lower()


def test_dev_watch_happy_path_explicit_watch_paths(monkeypatch: Any) -> None:
    """dev: repeatable --watch collects multiple paths and grace_period is forwarded."""
    captured: dict[str, Any] = {}

    async def fake_dev_watch_loop(
        module_attr: str,
        *,
        watch_paths: Sequence[str],
        grace_period: float,
        di_registry: str | None = None,
    ) -> None:
        captured["watch_paths"] = list(watch_paths)
        captured["grace_period"] = grace_period

    monkeypatch.setattr("taskq.cli.dev_watch_loop", fake_dev_watch_loop)
    result = runner.invoke(
        app,
        [
            "dev",
            _REGISTRY_PATH,
            "--watch",
            _WATCH_PATH_ONE,
            "--watch",
            _WATCH_PATH_TWO,
            "--grace-period",
            "9",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["watch_paths"] == [_WATCH_PATH_ONE, _WATCH_PATH_TWO]
    assert captured["grace_period"] == 9.0
    watching_msg = plain_cli_output(result.stderr).lower()
    assert _WATCH_PATH_ONE in watching_msg
    assert _WATCH_PATH_TWO in watching_msg


# ── main() console-script entry point ─────────────────────────────────────


def test_main_invokes_app(monkeypatch: Any) -> None:
    """main() is a thin wrapper that invokes the Typer app with no arguments."""
    import taskq.cli as cli_mod

    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(cli_mod, "app", lambda *a: calls.append(a))
    cli_mod.main()
    assert calls == [()]


# ── until-idle CLI flags ─────────────────────────────────────────────────


def test_until_idle_flag_passed_to_worker_main(monkeypatch: Any) -> None:
    """--until-idle passes until_idle=True to worker_main."""
    captured: dict[str, Any] = {}

    def fake_worker_main(
        settings: Any,
        *,
        actor_registry: Any = None,
        until_idle: bool = False,
        **kwargs: Any,
    ) -> int:
        captured["until_idle"] = until_idle
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH, "--until-idle"])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["until_idle"] is True


def test_until_idle_default_false(monkeypatch: Any) -> None:
    """Without --until-idle, until_idle=False."""
    captured: dict[str, Any] = {}

    def fake_worker_main(
        settings: Any,
        *,
        actor_registry: Any = None,
        until_idle: bool = False,
        **kwargs: Any,
    ) -> int:
        captured["until_idle"] = until_idle
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["until_idle"] is False


def test_idle_settle_window_passed(monkeypatch: Any) -> None:
    """--idle-settle-window passes the value to worker_main."""
    captured: dict[str, Any] = {}

    def fake_worker_main(
        settings: Any,
        *,
        actor_registry: Any = None,
        idle_settle_window: float | None = None,
        **kwargs: Any,
    ) -> int:
        captured["idle_settle_window"] = idle_settle_window
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--until-idle",
            "--idle-settle-window",
            "5.0",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["idle_settle_window"] == 5.0


def test_idle_max_runtime_passed(monkeypatch: Any) -> None:
    """--idle-max-runtime passes the value to worker_main."""
    captured: dict[str, Any] = {}

    def fake_worker_main(
        settings: Any,
        *,
        actor_registry: Any = None,
        idle_max_runtime: float | None = None,
        **kwargs: Any,
    ) -> int:
        captured["idle_max_runtime"] = idle_max_runtime
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--until-idle",
            "--idle-max-runtime",
            "300",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["idle_max_runtime"] == 300.0


def test_idle_poll_interval_passed(monkeypatch: Any) -> None:
    """--idle-poll-interval passes the value to worker_main."""
    captured: dict[str, Any] = {}

    def fake_worker_main(
        settings: Any,
        *,
        actor_registry: Any = None,
        idle_poll_interval: float | None = None,
        **kwargs: Any,
    ) -> int:
        captured["idle_poll_interval"] = idle_poll_interval
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--until-idle",
            "--idle-poll-interval",
            "0.5",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["idle_poll_interval"] == 0.5


# ── console-script entry resolves application modules from the cwd ──────


def test_console_script_resolves_actors_from_cwd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``taskq worker --actors myapp.actors:registry`` works from a fresh
    project directory: the console script puts the cwd on ``sys.path``
    (``python -m`` semantics), so a ``module:attr`` ref resolves a module
    that lives only in the directory the operator ran the command from.

    Driven through the real console entry (``taskq.cli.main``), not the
    Typer app directly - the insertion happens at the entry point, so a
    test that bypasses it proves nothing. The scratch module is written
    into a tmp dir and evicted from ``sys.modules`` at teardown; the
    ``sys.path`` and cwd mutations revert via monkeypatch.
    """
    import sys

    (tmp_path / "scratch_actors.py").write_text(
        "from pydantic import BaseModel\n"
        "from taskq.actor import actor\n"
        "\n"
        "\n"
        "class _Payload(BaseModel):\n"
        "    value: int\n"
        "\n"
        "\n"
        '@actor(name="scratch_actor")\n'
        "async def scratch_actor(payload: _Payload) -> None: ...\n"
        "\n"
        "\n"
        'registry = {"scratch_actor": scratch_actor}\n'
    )
    monkeypatch.chdir(tmp_path)
    # The console script starts with the cwd absent from sys.path; scrub it
    # so the test cannot pass on a stray entry rather than on the fix.
    monkeypatch.setattr(sys, "path", [p for p in sys.path if p != str(tmp_path)])
    monkeypatch.setattr(sys, "argv", ["taskq", "worker", "--actors", "scratch_actors:registry"])

    captured: dict[str, Any] = {}

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        captured["actor_registry"] = actor_registry
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)

    try:
        with pytest.raises(SystemExit) as exc_info:
            main()
    finally:
        sys.modules.pop("scratch_actors", None)

    assert exc_info.value.code == 0, (
        "the console entry must reach worker_main, not 'module not found'"
    )
    assert captured["actor_registry"] is not None
    assert list(captured["actor_registry"]) == ["scratch_actor"]


def test_console_script_cwd_insertion_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Re-running the entry (or a ``python -m taskq`` start, which already
    carries the cwd) never stacks duplicate ``sys.path`` entries."""
    import sys

    from taskq.cli import _ensure_cwd_on_sys_path

    # Both frames are synthetic: the live ``sys.path`` cannot serve as the
    # "cwd absent" frame under a full-suite run, because earlier tests invoke
    # ``main()`` against the real ``sys.path`` and its insertion (correct
    # production behaviour, no monkeypatch rollback) survives into this test's
    # starting copy - the starting count there is a run-order artifact, not a
    # property of the helper.
    monkeypatch.setattr(sys, "path", ["/does-not-exist"])

    _ensure_cwd_on_sys_path()
    _ensure_cwd_on_sys_path()

    assert sys.path.count(os.getcwd()) == 1
    assert sys.path[0] == os.getcwd()

    # The ``python -m taskq`` shape: the cwd is already carried, and a
    # re-run of the entry must not stack a duplicate behind it.
    monkeypatch.setattr(sys, "path", [os.getcwd(), "/does-not-exist"])

    _ensure_cwd_on_sys_path()
    _ensure_cwd_on_sys_path()

    assert sys.path.count(os.getcwd()) == 1
    assert sys.path[0] == os.getcwd()


def test_a_query_carried_password_is_masked_from_the_resolved_dsn_report() -> None:
    from taskq.cli import _redacted_dsn
    from taskq.settings import WorkerSettings

    for dsn, secret in (
        ("postgresql://app:s3cr3t@db.internal/taskq", "s3cr3t"),
        ("postgresql://app@db.internal/taskq?password=s3cr3t-token", "s3cr3t-token"),
        ("postgresql://app@db.internal/taskq?PASSWORD=s3cr3t&sslmode=require", "s3cr3t"),
    ):
        rendered = _redacted_dsn(WorkerSettings.load_from_dict({"TASKQ_PG_DSN": dsn}))
        assert secret not in rendered
        assert "db.internal" in rendered


def test_worker_pooled_only_exits_cleanly_without_traceback_or_secret_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pooled-only WorkerSettings rejection exits 1 with a clean stderr remedy,
    no Python/Rich traceback, and no leaked DSN password."""
    secret = "super-secret-pooler-pw"
    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.delenv("TASKQ_PG_DSN_DIRECT", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", f"postgresql://user:{secret}@pooler:6432/taskq")

    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    combined = plain_cli_output(result.output)
    assert "Traceback" not in combined
    assert secret not in combined
    assert "TASKQ_PG_DSN_DIRECT" in plain_cli_output(result.stderr)


def test_worker_invalid_password_hint_names_split_dsn_env_vars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """InvalidPasswordError on a split worker names TASKQ_PG_DSN_DIRECT / TASKQ_PG_DSN_POOLED."""
    import asyncpg

    def _raise_invalid_pw(*_args: Any, **_kwargs: Any) -> int:
        raise asyncpg.InvalidPasswordError('password authentication failed for user "taskq"')

    monkeypatch.delenv("TASKQ_PG_DSN", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN_DIRECT", "postgresql://u:direct-pw@direct.internal:5432/taskq")
    monkeypatch.setenv("TASKQ_PG_DSN_POOLED", "postgresql://u:pooled-pw@pooler.internal:6432/taskq")
    monkeypatch.setattr("taskq.cli._worker_main", _raise_invalid_pw)

    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])

    assert result.exit_code == 1
    stderr = plain_cli_output(result.stderr)
    assert "TASKQ_PG_DSN_DIRECT" in stderr
    assert "TASKQ_PG_DSN_POOLED" in stderr
    assert "TASKQ_PG_DSN" in stderr
    assert "direct-pw" not in stderr
    assert "pooled-pw" not in stderr


# ── Post-load TCP health & metrics port overrides ────────────────────────


def test_no_health_tcp_and_no_metrics_tcp_override_env_and_dotenv_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--no-health-tcp and --no-metrics-tcp clear ports even when .env + DOTENV_OVERRIDE=true set them."""
    (tmp_path / ".env").write_text("TASKQ_HEALTH_PORT=18600\nTASKQ_METRICS_PORT=19464\n")
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18601")
    monkeypatch.setenv("TASKQ_METRICS_PORT", "19465")

    exporter_settings: list[Any] = []
    captured: dict[str, Any] = {}

    def fake_configure_exporters(settings: Any) -> None:
        exporter_settings.append(settings.metrics_port)

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        captured["health_port"] = settings.health_port
        captured["metrics_port"] = settings.metrics_port
        return 0

    monkeypatch.setattr("taskq.cli.configure_exporters", fake_configure_exporters)
    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)

    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--no-health-tcp",
            "--no-metrics-tcp",
        ],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert exporter_settings == [None], "configure_exporters must see metrics_port=None"
    assert captured["health_port"] is None
    assert captured["metrics_port"] is None


def test_metrics_port_flag_overrides_env_and_dotenv_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--metrics-port overrides ambient env and .env + DOTENV_OVERRIDE=true before configure_exporters."""
    (tmp_path / ".env").write_text("TASKQ_METRICS_PORT=19464\n")
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    monkeypatch.setenv("TASKQ_METRICS_PORT", "19465")

    exporter_ports: list[int | None] = []
    captured: dict[str, Any] = {}

    def fake_configure_exporters(settings: Any) -> None:
        exporter_ports.append(settings.metrics_port)

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        captured["metrics_port"] = settings.metrics_port
        return 0

    monkeypatch.setattr("taskq.cli.configure_exporters", fake_configure_exporters)
    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--metrics-port", "19500"],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert exporter_ports == [19500]
    assert captured["metrics_port"] == 19500


def test_metrics_port_and_no_metrics_tcp_are_mutually_exclusive() -> None:
    """Passing both --metrics-port and --no-metrics-tcp exits 1."""
    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            "--metrics-port",
            "9464",
            "--no-metrics-tcp",
        ],
    )
    assert result.exit_code == 1
    assert "mutually exclusive" in plain_cli_output(result.stderr)


@pytest.mark.parametrize("bad_port", ["0", "-1", "65536"])
def test_metrics_port_flag_rejects_out_of_range_values(bad_port: str) -> None:
    """--metrics-port explicitly validates 1..65535 and exits 1 otherwise."""
    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--metrics-port", bad_port],
    )
    assert result.exit_code == 1
    assert "between 1 and 65535" in plain_cli_output(result.stderr)


@pytest.mark.parametrize(
    ("initial_metrics_exporter", "expected_metrics_exporter"),
    [
        pytest.param("prometheus", None, id="prometheus-only-removed"),
        pytest.param("otlp,prometheus", "otlp", id="otlp-preserved"),
        pytest.param("console, prometheus", "console", id="console-preserved"),
    ],
)
def test_no_metrics_tcp_neutralizes_otel_prometheus_env_while_preserving_other_exporters(
    monkeypatch: pytest.MonkeyPatch,
    initial_metrics_exporter: str,
    expected_metrics_exporter: str | None,
) -> None:
    """--no-metrics-tcp neutralizes OTEL_METRICS_EXPORTER=prometheus and PROMETHEUS_PORT/HOST before configure_exporters."""
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", initial_metrics_exporter)
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", "19464")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_HOST", "127.0.0.1")
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)

    seen_env: dict[str, str | None] = {}

    def fake_configure_exporters(settings: Any) -> None:
        assert settings.metrics_port is None
        seen_env["OTEL_METRICS_EXPORTER"] = os.environ.get("OTEL_METRICS_EXPORTER")
        seen_env["OTEL_EXPORTER_PROMETHEUS_PORT"] = os.environ.get("OTEL_EXPORTER_PROMETHEUS_PORT")
        seen_env["OTEL_EXPORTER_PROMETHEUS_HOST"] = os.environ.get("OTEL_EXPORTER_PROMETHEUS_HOST")

    monkeypatch.setattr("taskq.cli.configure_exporters", fake_configure_exporters)
    monkeypatch.setattr("taskq.cli._worker_main", lambda *_a, **_kw: 0)

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--no-metrics-tcp"],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert seen_env == {
        "OTEL_METRICS_EXPORTER": expected_metrics_exporter,
        "OTEL_EXPORTER_PROMETHEUS_PORT": None,
        "OTEL_EXPORTER_PROMETHEUS_HOST": None,
    }


def test_metrics_port_flag_strips_inherited_otel_prometheus_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--metrics-port strips inherited OTEL_EXPORTER_PROMETHEUS_PORT so explicit port wins."""
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", "prometheus")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", "9464")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_HOST", "127.0.0.1")

    seen: dict[str, Any] = {}

    def fake_configure_exporters(settings: Any) -> None:
        seen["metrics_port"] = settings.metrics_port
        seen["otel_port"] = os.environ.get("OTEL_EXPORTER_PROMETHEUS_PORT")
        seen["otel_host"] = os.environ.get("OTEL_EXPORTER_PROMETHEUS_HOST")

    monkeypatch.setattr("taskq.cli.configure_exporters", fake_configure_exporters)
    monkeypatch.setattr("taskq.cli._worker_main", lambda *_a, **_kw: 0)

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--metrics-port", "19501"],
    )
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert seen == {
        "metrics_port": 19501,
        "otel_port": None,
        "otel_host": "127.0.0.1",
    }


# ── --di-registry ────────────────────────────────────────────────────────


def _capture_worker_main(monkeypatch: pytest.MonkeyPatch, captured: dict[str, Any]) -> None:
    """Record what the bootstrap entrypoint receives without starting a worker."""

    def fake_worker_main(settings: Any, **kwargs: Any) -> int:
        captured["settings"] = settings
        captured.update(kwargs)
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)


def _failing_worker_main(error: Exception) -> Callable[..., int]:
    """A ``_worker_main`` stand-in that raises *error*, as bootstrap does."""

    def fail(*_args: Any, **_kwargs: Any) -> int:
        raise error

    return fail


def test_di_registry_defaults_to_no_application_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing configured passes ``None``: the worker keeps its built-in providers."""
    captured: dict[str, Any] = {}
    _capture_worker_main(monkeypatch, captured)

    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["di_registry"] is None
    assert captured["settings"].di_registry is None


def test_di_registry_flag_overrides_the_env_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    """``--di-registry`` is the highest-precedence surface for the reference."""
    captured: dict[str, Any] = {}
    _capture_worker_main(monkeypatch, captured)
    monkeypatch.setenv("TASKQ_DI_REGISTRY", "taskq.di:NO_DI_REGISTRY")

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--di-registry", f"{__name__}:_DI_REGISTRY"],
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["di_registry"] is _DI_REGISTRY
    assert captured["settings"].di_registry == f"{__name__}:_DI_REGISTRY"


def test_di_registry_env_setting_reaches_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    """``TASKQ_DI_REGISTRY`` alone is enough: the omitted flag defers to it."""
    captured: dict[str, Any] = {}
    _capture_worker_main(monkeypatch, captured)
    monkeypatch.setenv("TASKQ_DI_REGISTRY", f"{__name__}:build_di_registry")

    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert isinstance(captured["di_registry"], ProviderRegistry)
    assert captured["di_registry"].is_sealed is False


def test_an_empty_di_registry_flag_is_refused_before_the_worker_starts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``--di-registry "$UNSET_VAR"`` fails closed instead of meaning "unset".

    dotenvmodel coerces an empty optional value to ``None``, so a flag routed
    through the settings cascade would drop the operator's explicit request and
    start the worker on the built-in providers - the silent opt-out this whole
    surface exists to prevent.
    """
    started: list[int] = []
    monkeypatch.setattr("taskq.cli._worker_main", lambda *_a, **_kw: started.append(1) or 0)

    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH, "--di-registry", ""])

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert started == [], "the worker must not start on a refused reference"
    err = plain_cli_output(result.stderr)
    assert err.startswith("--di-registry: ")
    assert "module:attr" in err


def test_the_opt_out_sentinel_defeats_an_ambient_reference(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``taskq.di:NO_DI_REGISTRY`` on the flag beats the env var and the dotfile.

    A supervised child inherits its parent's environment (and, under
    ``DOTENV_OVERRIDE=true``, its dotfiles); naming the sentinel is how one
    worker in that fleet declares it has no application providers.
    """
    (tmp_path / ".env.local").write_text(f"TASKQ_DI_REGISTRY={__name__}:build_di_registry\n")
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("DOTENV_OVERRIDE", "true")
    monkeypatch.setenv("TASKQ_DI_REGISTRY", f"{__name__}:build_di_registry")
    captured: dict[str, Any] = {}
    _capture_worker_main(monkeypatch, captured)

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--di-registry", NO_DI_REGISTRY_REF],
    )

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert captured["di_registry"] is None
    assert captured["settings"].di_registry == NO_DI_REGISTRY_REF


def test_a_bad_di_reference_exits_before_credentials_or_exporters_are_touched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The DI reference resolves first: no credential fetched, no OTel state set.

    Both consumers mutate process-global state a failed start would then have
    to unwind - a fetched token and a live exporter chain - so a bad reference
    must exit 1 before either runs.
    """
    _CREDENTIAL_PROVIDER_CALLS.clear()
    exporter_calls: list[int] = []
    monkeypatch.setenv("TASKQ_PG_CREDENTIAL_PROVIDER", f"{__name__}:make_recording_pg_provider")
    monkeypatch.setattr("taskq.cli.configure_exporters", lambda _settings: exporter_calls.append(1))

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--di-registry", "no.such.module:REGISTRY"],
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert _CREDENTIAL_PROVIDER_CALLS == [], "a credential provider was resolved"
    assert exporter_calls == [], "OTel exporters were configured"
    assert "module not found" in plain_cli_output(result.stderr)


@pytest.mark.parametrize(
    "metrics_args",
    [
        pytest.param(["--no-metrics-tcp"], id="metrics-disabled"),
        pytest.param(["--metrics-port", "19501"], id="metrics-port"),
    ],
)
def test_a_bad_di_reference_leaves_the_otel_environment_untouched(
    monkeypatch: pytest.MonkeyPatch, metrics_args: list[str]
) -> None:
    """Metrics flag handling must not mutate global OTel state before DI refusal."""
    monkeypatch.setenv("OTEL_METRICS_EXPORTER", "prometheus")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_PORT", "9464")
    monkeypatch.setenv("OTEL_EXPORTER_PROMETHEUS_HOST", "127.0.0.1")

    result = runner.invoke(
        app,
        [
            "worker",
            "--actors",
            _REGISTRY_PATH,
            *metrics_args,
            "--di-registry",
            "no.such.module:REGISTRY",
        ],
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    # Pin the refusal reason: the environment assertions below would also hold
    # on an unrelated early exit, which would prove nothing about the ordering.
    assert "module not found" in plain_cli_output(result.stderr)
    assert os.environ["OTEL_METRICS_EXPORTER"] == "prometheus"
    assert os.environ["OTEL_EXPORTER_PROMETHEUS_PORT"] == "9464"
    assert os.environ["OTEL_EXPORTER_PROMETHEUS_HOST"] == "127.0.0.1"


_DI_STARTUP_ERRORS = [
    pytest.param(
        MissingProvider(type_name="Clock", required_by="myapp.actors:run"),
        id="missing-provider",
    ),
    pytest.param(DependencyCycle(["Clock", "Repo", "Clock"]), id="dependency-cycle"),
    pytest.param(
        ScopeViolation(
            from_scope=Scope.LOOP, to_scope=Scope.PROCESS, type_name="Pool", dependent="Repo"
        ),
        id="scope-violation",
    ),
    pytest.param(DIError("unresolvable annotation in myapp.actors:run"), id="di-error"),
]


@pytest.mark.parametrize("error", _DI_STARTUP_ERRORS)
def test_a_di_startup_validation_error_prints_clean_stderr_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """A bad provider graph is a startup refusal, not a traceback."""
    monkeypatch.setattr("taskq.cli._worker_main", _failing_worker_main(error))

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--di-registry", NO_DI_REGISTRY_REF],
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    err = plain_cli_output(result.stderr)
    assert str(error) in err
    assert "Traceback" not in err


def test_a_missing_provider_names_the_flags_when_no_registry_is_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The commonest cause of a missing provider is an unsupplied registry.

    Without the hint the operator reads "no provider registered for Clock" and
    has no pointer to the setting that would have registered it.
    """
    error = MissingProvider(type_name="Clock", required_by="myapp.actors:run")
    monkeypatch.setattr("taskq.cli._worker_main", _failing_worker_main(error))

    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    err = plain_cli_output(result.stderr)
    assert str(error) in err
    assert "--di-registry" in err
    assert "TASKQ_DI_REGISTRY" in err


def test_a_missing_provider_does_not_name_the_flags_when_a_registry_is_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A configured reference means the graph is at fault, not the setting."""
    error = MissingProvider(type_name="Clock", required_by="myapp.actors:run")
    monkeypatch.setattr("taskq.cli._worker_main", _failing_worker_main(error))

    result = runner.invoke(
        app,
        ["worker", "--actors", _REGISTRY_PATH, "--di-registry", NO_DI_REGISTRY_REF],
    )

    assert result.exit_code == 1, f"stderr: {result.stderr}"
    err = plain_cli_output(result.stderr)
    assert str(error) in err
    assert "TASKQ_DI_REGISTRY" not in err


def test_the_di_registry_factory_runs_once_per_start_and_is_never_cached(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolution builds one registry per start and shares nothing across starts.

    A factory that opens pools or HTTP clients must be invoked exactly once per
    worker: resolving it twice would leave the first set of resources unowned,
    and caching the result would hand the next start the previous process's
    registry.
    """
    _DI_FACTORY_CALLS.clear()
    captured: list[Any] = []

    def fake_worker_main(settings: Any, **kwargs: Any) -> int:
        captured.append(kwargs["di_registry"])
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    monkeypatch.setenv("TASKQ_DI_REGISTRY", f"{__name__}:build_counted_di_registry")

    for _ in range(2):
        result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH])
        assert result.exit_code == 0, f"stderr: {result.stderr}"

    assert len(_DI_FACTORY_CALLS) == 2, "one build per start"
    assert all(isinstance(registry, ProviderRegistry) for registry in captured)
    assert captured[0] is not captured[1], "a registry must not be reused across starts"

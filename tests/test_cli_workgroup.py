"""Tests for taskq workgroup CLI subcommand: start and validate."""

import importlib
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from taskq.cli import app
from taskq.testing.assertions import plain_cli_output

runner = CliRunner()

_MINIMAL_VALID_TOML = """
actors = "myapp.actors:registry"

[[workers]]
name = "api"
queues = ["default"]
"""


@pytest.fixture(autouse=True)
def _resolvable_actors_module(tmp_path: Path) -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]  # Why: autouse fixture consumed implicitly by the test runner; pyright does not track fixture usage.
    """Make ``myapp.actors:registry`` genuinely importable for these tests.

    Config loading resolves the ``actors`` reference rather than taking it
    on trust, because every child of an unresolvable reference would crash
    on import at spawn. A placeholder that names no real module is
    therefore an invalid config, not a stand-in for one -- so the minimal
    *valid* TOML above needs the module it points at to exist.

    Autouse rather than per-test: all three tests share one TOML constant,
    so the module backing it is a property of the fixture set, not
    something each test should re-establish.

    Both mutations are undone on teardown. ``sys.path`` and
    ``sys.modules`` are process-global, and ``tmp_path`` is per-test, so
    leaving either behind would let a later test import a module out of a
    deleted directory -- an order-dependent pass that xdist reorders into
    a failure. The interpreter also caches directory listings for import,
    so a stale entry is not merely inert.
    """
    package = tmp_path / "myapp"
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "actors.py").write_text("registry = {}\n")
    sys.path.insert(0, str(tmp_path))
    importlib.invalidate_caches()
    try:
        yield
    finally:
        sys.path.remove(str(tmp_path))
        for name in ("myapp.actors", "myapp"):
            sys.modules.pop(name, None)
        importlib.invalidate_caches()


# ── config file not found ─────────────────────────────────────────────────


def test_workgroup_start_config_not_found(tmp_path: Path) -> None:
    """workgroup start exits 1 with a message naming the missing config path."""
    missing = tmp_path / "does-not-exist.toml"
    result = runner.invoke(app, ["workgroup", "start", str(missing)])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "config file not found" in plain_cli_output(result.stderr)
    assert str(missing) in plain_cli_output(result.stderr)


def test_workgroup_validate_config_not_found(tmp_path: Path) -> None:
    """workgroup validate exits 1 with a message naming the missing config path."""
    missing = tmp_path / "does-not-exist.toml"
    result = runner.invoke(app, ["workgroup", "validate", str(missing)])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "config file not found" in plain_cli_output(result.stderr)
    assert str(missing) in plain_cli_output(result.stderr)


# ── workgroup start ────────────────────────────────────────────────────────


def test_workgroup_start_happy_path(monkeypatch: Any, tmp_path: Path) -> None:
    """workgroup start loads config once and awaits run_forever with the loaded WorkgroupConfig."""
    from taskq.worker.workgroup import WorkgroupConfig

    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    captured: dict[str, Any] = {}

    async def fake_run_forever(config: Path | WorkgroupConfig) -> None:
        captured["config"] = config

    monkeypatch.setattr("taskq.worker.workgroup.run_forever", fake_run_forever)

    result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert isinstance(captured["config"], WorkgroupConfig)
    assert captured["config"].actors == "myapp.actors:registry"
    assert [w.name for w in captured["config"].workers] == ["api"]


# ── workgroup validate ─────────────────────────────────────────────────────


def test_workgroup_validate_happy_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """workgroup validate reports 'config OK', supervisor health topology, and a summary line per worker."""
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    monkeypatch.delenv("TASKQ_HEALTH_ENABLED", raising=False)
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    plain = plain_cli_output(result.output)
    assert "config OK" in plain
    assert "1 worker(s)" in plain
    assert "actors='myapp.actors:registry'" in plain
    assert "supervisor health: off (no port configured)" in plain
    assert "api:" in plain
    assert "health=off" in plain


def test_workgroup_validate_invalid_toml_syntax(tmp_path: Path) -> None:
    """workgroup validate reports 'invalid config' and exits 1 on malformed TOML syntax."""
    config_path = tmp_path / "broken.toml"
    config_path.write_text("this is not [ valid toml")

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "invalid config" in plain_cli_output(result.stderr)


def test_workgroup_validate_schema_violation_raises_value_error(tmp_path: Path) -> None:
    """workgroup validate reports 'invalid config' and exits 1 when validation raises ValueError.

    A config with zero [[workers]] entries fails WorkgroupConfig.from_toml's
    ValueError check ("must define at least one [[workers]] entry").
    """
    config_path = tmp_path / "no-workers.toml"
    config_path.write_text('actors = "myapp.actors:registry"\n')

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "invalid config" in plain_cli_output(result.stderr)
    assert "at least one" in plain_cli_output(result.stderr)


def test_workgroup_validate_accepts_credential_provider_keys(tmp_path: Path) -> None:
    """The credential-provider keys load, and validate still reports the config."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        """
actors = "myapp.actors:registry"

[defaults]
pg_credential_provider = "infra.identity:pg_credentials"
redis_credential_provider = "infra.identity:redis_credentials"

[supervisor]
health_pg_credential_provider = "infra.identity:health_credentials"

[[workers]]
name = "api"
queues = ["default"]
redis_credential_provider = "infra.identity:api_redis_credentials"

[workers.health]
enabled = true
"""
    )

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "config OK" in plain_cli_output(result.output)


def test_workgroup_validate_rejects_an_unusable_redis_credential_provider(
    tmp_path: Path,
) -> None:
    """A ref the child CLI could never resolve fails validation, not spawn."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        """
actors = "myapp.actors:registry"

[[workers]]
name = "api"
queues = ["default"]
redis_credential_provider = "not-a-module-attr-ref"
"""
    )

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])

    assert result.exit_code == 1, f"stdout: {result.output}"
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "redis_credential_provider" in stderr


@pytest.mark.parametrize(
    ("toml_body", "typo_key"),
    [
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisr]\n"
            "shutdown_grace = 30.0\n"
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "supervisr",
            id="top-level",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisor]\n"
            'health_pg_credential_provder = "infra.auth:provider"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "health_pg_credential_provder",
            id="supervisor",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[defaults]\n"
            'pg_credential_provder = "infra.auth:provider"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "pg_credential_provder",
            id="defaults",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            'redis_credential_provder = "infra.auth:provider"\n',
            "redis_credential_provder",
            id="worker",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            "[workers.health]\n"
            "enabled = true\n"
            "check_intervl = 5\n",
            "check_intervl",
            id="health",
        ),
    ],
)
def test_workgroup_validate_warns_on_unknown_keys_across_tables(
    tmp_path: Path, toml_body: str, typo_key: str
) -> None:
    """``workgroup validate`` surfaces unknown TOML keys as a non-breaking
    warning on stderr instead of printing only ``config OK``."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(toml_body)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    stderr = plain_cli_output(result.stderr)
    assert "warning" in stderr.lower(), f"expected a warning on stderr, got {stderr!r}"
    assert typo_key in stderr, f"expected {typo_key!r} in stderr, got {stderr!r}"


def test_workgroup_validate_warning_names_the_offending_worker(tmp_path: Path) -> None:
    """With several workers, the stderr warning names the one carrying the
    typo, so the operator fixes the right table."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[[workers]]\n"
        'name = "clean"\n'
        'queues = ["default"]\n'
        "[[workers]]\n"
        'name = "typo"\n'
        'queues = ["email"]\n'
        'pg_credential_provder = "infra.auth:provider"\n'
    )

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    stderr = plain_cli_output(result.stderr)
    assert "pg_credential_provder" in stderr
    assert "worker['typo']" in stderr
    assert "worker['clean']" not in stderr, f"the clean worker must not be blamed: {stderr!r}"


def test_workgroup_validate_stays_silent_on_a_config_without_unknown_keys(
    tmp_path: Path,
) -> None:
    """A config naming nothing unknown keeps stderr empty: the warning is
    information about the file, not noise every run emits."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])

    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert plain_cli_output(result.stderr) == ""


def test_workgroup_validate_os_error(monkeypatch: Any, tmp_path: Path) -> None:
    """workgroup validate reports 'failed to read config' and exits 1 on OSError."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    def fake_load_workgroup_config(path: Path) -> Any:
        raise OSError("perm denied")

    monkeypatch.setattr("taskq.worker.workgroup.load_workgroup_config", fake_load_workgroup_config)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert "failed to read config" in plain_cli_output(result.stderr)
    assert "perm denied" in plain_cli_output(result.stderr)


def test_workgroup_start_os_error(tmp_path: Path) -> None:
    """workgroup start reports 'failed to read config' and exits 1 cleanly on OSError (e.g. directory path)."""
    result = runner.invoke(app, ["workgroup", "start", str(tmp_path)])
    assert result.exit_code == 1, f"stderr: {result.stderr}"
    assert result.exception is None or isinstance(result.exception, SystemExit)
    stderr = plain_cli_output(result.stderr)
    assert "failed to read config" in stderr
    assert "Traceback" not in stderr


# ── python -m taskq entry point ───────────────────────────────────────────


def test_python_dash_m_taskq_entrypoint() -> None:
    """``python -m taskq`` must work: the workgroup supervisor spawns child
    workers via ``[sys.executable, "-m", "taskq", "worker", ...]``
    (``workgroup._spawn_child``), so a missing ``taskq.__main__`` kills every
    spawned worker with ``No module named taskq.__main__``. Regression test:
    invoke the interpreter flag path in a real subprocess."""
    import subprocess
    import sys

    proc = subprocess.run(
        [sys.executable, "-m", "taskq", "--help"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "workgroup" in plain_cli_output(proc.stdout)


# ── Supervisor TCP health & per-worker metrics validation parity ──────────


@pytest.mark.parametrize(
    ("toml_body", "expected_fragment"),
    [
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisor]\n"
            "health_port = true\n"
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "supervisor.health_port",
            id="supervisor-health-port-bool",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisor]\n"
            'health_port = "8600"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "supervisor.health_port",
            id="supervisor-health-port-str",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisor]\n"
            "health_port = -1\n"
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "supervisor.health_port",
            id="supervisor-health-port-negative",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisor]\n"
            "health_port = 65536\n"
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n',
            "supervisor.health_port",
            id="supervisor-health-port-above-max",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            "metrics_port = true\n",
            "metrics_port",
            id="worker-metrics-port-bool",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            'metrics_port = "9464"\n',
            "metrics_port",
            id="worker-metrics-port-str",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            "metrics_port = 0\n",
            "metrics_port",
            id="worker-metrics-port-zero",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            "metrics_port = -1\n",
            "metrics_port",
            id="worker-metrics-port-negative",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'queues = ["default"]\n'
            "metrics_port = 65536\n",
            "metrics_port",
            id="worker-metrics-port-above-max",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[[workers]]\n"
            'name = "alpha"\n'
            'queues = ["default"]\n'
            "metrics_port = 9464\n"
            "[[workers]]\n"
            'name = "beta"\n'
            'queues = ["default"]\n'
            "metrics_port = 9464\n",
            "duplicate worker metrics_port 9464",
            id="duplicate-worker-metrics-port",
        ),
        pytest.param(
            'actors = "myapp.actors:registry"\n'
            "[supervisor]\n"
            "health_port = 8600\n"
            "[[workers]]\n"
            'name = "alpha"\n'
            'queues = ["default"]\n'
            "metrics_port = 8600\n",
            "collides",
            id="worker-metrics-port-collides-with-toml-health-port",
        ),
    ],
)
def test_workgroup_validate_and_start_reject_invalid_ports_identically(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    toml_body: str,
    expected_fragment: str,
) -> None:
    """Invalid port types, bounds, duplicates, and collisions fail identically in validate and start."""
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "valid-ascii-token")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(toml_body)

    val_result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert val_result.exit_code == 1, f"stdout: {val_result.output}"
    assert expected_fragment in plain_cli_output(val_result.stderr)

    start_result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    assert start_result.exit_code == 1, f"stdout: {start_result.output}"
    assert expected_fragment in plain_cli_output(start_result.stderr)


def test_workgroup_validate_accepts_ephemeral_supervisor_health_port_zero(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[supervisor].health_port = 0 is valid (ephemeral port) and does not bind during validate."""
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "valid-ascii-token")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[supervisor]\n"
        "health_port = 0\n"
        'health_host = "127.0.0.1"\n'
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
        "metrics_port = 19464\n"
    )

    bind_called = False

    async def fail_if_bound(*args: Any, **kwargs: Any) -> Any:
        nonlocal bind_called
        bind_called = True
        raise AssertionError("workgroup validate must never bind a TCP listener")

    monkeypatch.setattr("asyncio.start_server", fail_if_bound)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert bind_called is False
    output = plain_cli_output(result.output)
    assert "config OK" in output
    assert "supervisor health: http://127.0.0.1:0 (ephemeral)" in output
    assert "metrics_port=19464" in output


def test_workgroup_validate_and_start_reject_env_supervisor_port_collision(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker metrics_port colliding with ambient TASKQ_HEALTH_PORT fails both validate and start."""
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18600")
    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "valid-ascii-token")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
        "metrics_port = 18600\n"
    )

    for cmd in ("validate", "start"):
        result = runner.invoke(app, ["workgroup", cmd, str(config_path)])
        assert result.exit_code == 1, f"{cmd} stdout: {result.output}"
        assert "collides" in plain_cli_output(result.stderr)


def test_workgroup_validate_and_start_enforce_non_dev_health_token_policy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing TASKQ_HEALTH_TOKEN outside dev fails both validate and start when health_port is set."""
    monkeypatch.delenv("TASKQ_HEALTH_TOKEN", raising=False)
    monkeypatch.delenv("TASKQ_ENVIRONMENT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "true")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "0")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    for cmd in ("validate", "start"):
        result = runner.invoke(app, ["workgroup", cmd, str(config_path)])
        assert result.exit_code == 1, f"{cmd} stdout: {result.output}"
        assert result.exception is None or isinstance(result.exception, SystemExit)
        assert "TASKQ_HEALTH_TOKEN" in plain_cli_output(result.stderr)
        if cmd == "start":
            assert "workgroup failed to start" in plain_cli_output(result.stderr)


def test_workgroup_start_bind_failure_exits_one_cleanly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A HealthTcpBindError at startup exits 1 with a clean diagnostic instead of a traceback."""
    import socket

    squatter = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    squatter.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    squatter.bind(("127.0.0.1", 0))
    squatter.listen(1)
    taken_port = int(squatter.getsockname()[1])

    monkeypatch.setenv("TASKQ_HEALTH_TOKEN", "valid-ascii-token")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[supervisor]\n"
        f"health_port = {taken_port}\n"
        'health_host = "127.0.0.1"\n'
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
    )
    try:
        result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    finally:
        squatter.close()

    assert result.exit_code == 1
    assert result.exception is None or isinstance(result.exception, SystemExit)
    stderr = plain_cli_output(result.stderr)
    assert "workgroup failed to start" in stderr
    assert str(taken_port) in stderr


def test_workgroup_start_propagates_unexpected_mid_run_runtime_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unexpected RuntimeErrors raised after startup propagate instead of being masked as startup failure."""
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    async def crashing_supervise(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("unexpected mid-run supervisor fault")

    monkeypatch.setattr("taskq.worker.workgroup._supervise", crashing_supervise)

    result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    assert result.exit_code != 0
    assert isinstance(result.exception, RuntimeError)
    assert "unexpected mid-run supervisor fault" in str(result.exception)
    assert "workgroup failed to start" not in plain_cli_output(result.stderr)


def test_workgroup_start_does_not_mislabel_mid_run_os_error_as_config_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-config OSError escaping _supervise propagates instead of being mislabeled as config read."""
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    async def failing_supervise(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("unexpected mid-run socket fault")

    monkeypatch.setattr("taskq.worker.workgroup._supervise", failing_supervise)

    result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    assert result.exit_code != 0
    assert isinstance(result.exception, OSError)
    assert "unexpected mid-run socket fault" in str(result.exception)
    assert "failed to read config" not in plain_cli_output(result.stderr)


def test_workgroup_start_propagates_unexpected_mid_run_value_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unexpected ValueError raised during post-startup supervision propagates instead of
    being masked as a startup config error."""
    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    async def crashing_supervise(*_args: Any, **_kwargs: Any) -> None:
        raise ValueError("unexpected mid-run supervisor value error")

    monkeypatch.setattr("taskq.worker.workgroup._supervise", crashing_supervise)

    result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    assert result.exit_code != 0
    assert isinstance(result.exception, ValueError)
    assert "unexpected mid-run supervisor value error" in str(result.exception)
    assert "workgroup failed to start" not in plain_cli_output(result.stderr)


def test_workgroup_validate_does_not_mislabel_settings_cascade_os_error_as_toml_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An OSError raised during resolve_workgroup_runtime is not mislabeled as a TOML read error."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    def failing_resolve(_cfg: Any) -> Any:
        raise OSError("dotenv permission denied")

    monkeypatch.setattr("taskq.worker.workgroup.resolve_workgroup_runtime", failing_resolve)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code != 0
    assert isinstance(result.exception, OSError)
    assert "dotenv permission denied" in str(result.exception)
    assert "failed to read config" not in plain_cli_output(result.stderr)


def test_workgroup_validate_skips_token_policy_when_health_disabled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TASKQ_HEALTH_ENABLED=false skips token-policy enforcement and reports the suppressed port."""
    monkeypatch.delenv("TASKQ_HEALTH_TOKEN", raising=False)
    monkeypatch.delenv("TASKQ_ENVIRONMENT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_REQUIRE_TOKEN", "true")
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "18600")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    output = plain_cli_output(result.output)
    assert "config OK" in output
    assert (
        "supervisor health: disabled (TASKQ_HEALTH_ENABLED=false; configured port 18600 ignored)"
        in output
    )


def test_workgroup_validate_catches_dotenv_model_error_cleanly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid env values (DotEnvModelError) exit 1 with a clear message and no traceback."""
    monkeypatch.setenv("TASKQ_HEALTH_PORT", "not-a-number")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 1
    assert result.exception is None or isinstance(result.exception, SystemExit)
    stderr = plain_cli_output(result.stderr)
    assert "invalid config" in stderr
    assert "Traceback" not in stderr


def test_defaults_table_excludes_metrics_port_and_warns(
    tmp_path: Path,
) -> None:
    """Known worker-only keys under [defaults] emit a dedicated non-inheritable warning
    (never 'check for typos'), while misspelled keys still emit the typo warning."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[defaults]\n"
        "metrics_port = 9464\n"
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
    )

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    stderr = plain_cli_output(result.stderr)
    assert "non-inheritable" in stderr
    assert "metrics_port" in stderr
    assert "defaults" in stderr
    assert "[[workers]]" in stderr
    assert "check for typos" not in stderr
    assert "metrics_port=9464" not in plain_cli_output(result.output)

    typo_path = tmp_path / "workgroup-typo.toml"
    typo_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[defaults]\n"
        "metrcs_port = 9464\n"
        "[[workers]]\n"
        'name = "api"\n'
        'queues = ["default"]\n'
    )
    typo_result = runner.invoke(app, ["workgroup", "validate", str(typo_path)])
    assert typo_result.exit_code == 0, f"stderr: {typo_result.stderr}"
    typo_stderr = plain_cli_output(typo_result.stderr)
    assert "metrcs_port" in typo_stderr
    assert "check for typos" in typo_stderr
    assert "non-inheritable" not in typo_stderr


@pytest.mark.parametrize(
    "bad_name",
    [
        pytest.param("api/v2", id="forward-slash"),
        pytest.param("api\\v2", id="backslash"),
        pytest.param("..", id="dot-dot"),
        pytest.param(".", id="single-dot"),
        pytest.param("api\x00v2", id="nul-byte"),
        pytest.param("api v2", id="whitespace"),
    ],
)
def test_workgroup_validate_and_start_reject_unsafe_worker_names(
    tmp_path: Path,
    bad_name: str,
) -> None:
    """Unsafe worker names that could escape or break the child Unix socket path fail validate and start."""
    import json

    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n'
        "[[workers]]\n"
        f"name = {json.dumps(bad_name)}\n"
        'queues = ["default"]\n'
    )

    for cmd in ("validate", "start"):
        result = runner.invoke(app, ["workgroup", cmd, str(config_path)])
        assert result.exit_code == 1, f"{cmd} stdout: {result.output}"
        assert result.exception is None or isinstance(result.exception, SystemExit)
        assert "safe single path segment" in plain_cli_output(result.stderr)


def test_workgroup_validate_accepts_dotted_worker_name(tmp_path: Path) -> None:
    """Dotted single-segment worker names such as 'api.v2' remain valid."""
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(
        'actors = "myapp.actors:registry"\n[[workers]]\nname = "api.v2"\nqueues = ["default"]\n'
    )

    result = runner.invoke(app, ["workgroup", "validate", str(config_path)])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    assert "api.v2:" in plain_cli_output(result.output)


def test_workgroup_start_exits_nonzero_on_background_loop_exception_group(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fatal background supervision loop crash inside run_forever exits non-zero (never 0)."""
    from tests._workgroup_health_child import FakeChildProcess

    monkeypatch.delenv("TASKQ_HEALTH_PORT", raising=False)
    monkeypatch.setenv("TASKQ_HEALTH_ENABLED", "false")
    config_path = tmp_path / "workgroup.toml"
    config_path.write_text(_MINIMAL_VALID_TOML)

    proc = FakeChildProcess(returncode=1)

    async def fake_exec(*_args: Any, **_kwargs: Any) -> FakeChildProcess:
        return proc

    async def exploding_exit(*_args: Any, **_kwargs: Any) -> float | None:
        raise ValueError("fatal liveness monitor bug")

    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_exec)
    monkeypatch.setattr("taskq.worker.workgroup._handle_child_exit", exploding_exit)

    result = runner.invoke(app, ["workgroup", "start", str(config_path)])
    assert result.exit_code != 0
    assert isinstance(result.exception, ExceptionGroup)
    assert any(
        isinstance(exc, ValueError) and "fatal liveness monitor bug" in str(exc)
        for exc in result.exception.exceptions
    )
    assert "workgroup failed to start" not in plain_cli_output(result.stderr)

"""Pins for the per-worker-unique default health socket path.

Red (proven live at the audit base): two ``taskq worker`` boots on one
host with no explicit configuration both targeted the static default
``/tmp/taskq_health.sock``. The second logged
``health-server-unavailable`` and kept running, and ``taskq health``
then silently answered with the first worker's state (exit 0, a healthy
body) — the cross-report that made the worker that just warned look
healthy. The fix: a worker booted with no explicit configuration (no
``--health-socket-path``, no ``TASKQ_HEALTH_SOCKET_PATH`` in the
environment or the .env cascade) binds ``/tmp/taskq_health_<pid>.sock``
instead; every explicit spelling stays authoritative verbatim.
"""

import os
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel
from typer.testing import CliRunner

from taskq import actor
from taskq.cli import app
from taskq.settings import WorkerSettings
from taskq.testing.assertions import plain_cli_output
from taskq.worker.health import default_worker_health_socket_path

runner = CliRunner()

_STATIC_DEFAULT = "/tmp/taskq_health.sock"  # noqa: S108  # Why: the pin asserts the settings field's own static default; no file operations touch this path.


class _SockPayload(BaseModel):
    value: int = 0


@actor(name="sock_default_actor", queue="default")
async def _sock_default_actor(payload: "_SockPayload") -> None: ...


_REGISTRY = {"sock_default_actor": _sock_default_actor}
_REGISTRY_PATH = "tests.test_worker_health_socket_default:_REGISTRY"


def _invoke_worker(monkeypatch: pytest.MonkeyPatch, *extra: str):  # type: ignore[no-untyped-def]
    captured: dict[str, Any] = {}

    def fake_worker_main(settings: Any, *, actor_registry: Any = None, **kwargs: Any) -> int:
        captured["settings"] = settings
        return 0

    monkeypatch.setattr("taskq.cli._worker_main", fake_worker_main)
    result = runner.invoke(app, ["worker", "--actors", _REGISTRY_PATH, *extra])
    assert result.exit_code == 0, f"stderr: {result.stderr}"
    return captured["settings"]


@pytest.mark.parametrize(
    "extra_args",
    [
        pytest.param((), id="plain load"),
        pytest.param(("--queues", "default"), id="overlay load"),
    ],
)
def test_no_explicit_config_mints_a_pid_unique_path(
    extra_args: tuple[str, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first-run shape: nothing configured, the worker does not bind
    the shared static default under either plain or CLI-overlay loads."""
    monkeypatch.delenv("TASKQ_HEALTH_SOCKET_PATH", raising=False)
    settings = _invoke_worker(monkeypatch, *extra_args)
    assert settings.health_socket_path == default_worker_health_socket_path()
    assert settings.health_socket_path == f"/tmp/taskq_health_{os.getpid()}.sock"  # noqa: S108  # Why: the pin asserts the minted default's own construction.
    assert settings.health_socket_path != _STATIC_DEFAULT


def test_minted_paths_differ_across_pids() -> None:
    """Two workers on one host = two pids = two sockets (the uniqueness
    law the cross-report defect violated)."""
    assert default_worker_health_socket_path(pid=111) != default_worker_health_socket_path(pid=222)
    assert default_worker_health_socket_path(pid=111) == "/tmp/taskq_health_111.sock"  # noqa: S108  # Why: pins the constructed path shape against accidental format drift.


@pytest.mark.parametrize(
    "extra_args",
    [
        pytest.param((), id="plain load"),
        pytest.param(("--queues", "default"), id="overlay load"),
    ],
)
def test_env_override_stays_authoritative(
    extra_args: tuple[str, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit TASKQ_HEALTH_SOCKET_PATH wins verbatim under both plain
    and CLI-overlay loads, INCLUDING one spelled as the old static default
    (that operator asked for the shared path and keeps its documented
    collision warning)."""
    monkeypatch.setenv("TASKQ_HEALTH_SOCKET_PATH", _STATIC_DEFAULT)
    settings = _invoke_worker(monkeypatch, *extra_args)
    assert settings.health_socket_path == _STATIC_DEFAULT

    explicit = "/run/taskq/health.sock"
    monkeypatch.setenv("TASKQ_HEALTH_SOCKET_PATH", explicit)
    settings = _invoke_worker(monkeypatch, *extra_args)
    assert settings.health_socket_path == explicit


def test_cli_option_stays_authoritative(monkeypatch: pytest.MonkeyPatch) -> None:
    """--health-socket-path wins over everything, verbatim (the
    workgroup supervisor's own spawn contract hands child paths this
    way)."""
    monkeypatch.delenv("TASKQ_HEALTH_SOCKET_PATH", raising=False)
    settings = _invoke_worker(
        monkeypatch,
        "--health-socket-path",
        "/tmp/wg_child.sock",  # noqa: S108  # Why: literal never bound in this test - worker_main is stubbed.
    )
    assert settings.health_socket_path == "/tmp/wg_child.sock"  # noqa: S108  # Why: same stubbed-worker literal.


def test_cli_option_beats_an_environment_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """The flag is the highest-precedence source: a spawned child worker given
    an explicit path must not bind the parent's environment value instead."""
    monkeypatch.setenv("TASKQ_HEALTH_SOCKET_PATH", "/run/taskq/from_env.sock")

    settings = _invoke_worker(monkeypatch, "--health-socket-path", "/run/taskq/from_flag.sock")

    assert settings.health_socket_path == "/run/taskq/from_flag.sock"


def test_empty_environment_value_is_configuration_not_absence(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TASKQ_HEALTH_SOCKET_PATH=""`` is a value the operator set, so the
    worker keeps it instead of minting a pid-unique path: the setting is
    present in ``fields_set``, and nothing here silently overrides a spelled
    configuration. (The load path is what turns a present-but-empty variable
    into an explicit field, and that provenance is the whole test.)"""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    monkeypatch.setenv("TASKQ_HEALTH_SOCKET_PATH", "")

    settings = _invoke_worker(monkeypatch)

    assert settings.health_socket_path == ""


@pytest.mark.parametrize(
    "configured_path",
    [
        pytest.param("/run/taskq/from_dotenv.sock", id="path"),
        pytest.param("", id="empty"),
    ],
)
def test_dotenv_path_is_configuration_not_absence(
    configured_path: str,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A path supplied only by the dotfile cascade is explicit configuration.

    The worker must use the loaded field's provenance rather than treating a
    file-only value as absence and minting a different path. An empty value
    carries the same explicit provenance as a non-empty one.
    """
    monkeypatch.delenv("TASKQ_HEALTH_SOCKET_PATH", raising=False)
    (tmp_path / ".env").write_text(
        f"TASKQ_HEALTH_SOCKET_PATH={configured_path}\n", encoding="utf-8"
    )
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))

    settings = _invoke_worker(monkeypatch)

    assert settings.health_socket_path == configured_path


def test_static_default_still_exists_as_the_settings_fallback() -> None:
    """The FIELD default keeps its static value: the mint happens at
    worker-boot provenance (cli resolution), not by rewriting the
    settings model, so a settings-only reader (the ``taskq health`` CLI
    in its own process) still resolves the same cascade and reports
    'health socket unreachable' loudly rather than cross-reporting."""
    settings = WorkerSettings.load_from_dict({"TASKQ_PG_DSN": "postgresql://x:x@localhost/x"})
    assert settings.health_socket_path == _STATIC_DEFAULT


@pytest.mark.parametrize(
    ("source", "configured_path", "hinted"),
    [
        pytest.param("none", None, True, id="no path configured"),
        pytest.param(
            "env", "/nonexistent-health-probe/probe.sock", False, id="env path configured"
        ),
        pytest.param("env", "", False, id="empty env path configured"),
        pytest.param(
            "dotenv",
            "/nonexistent-health-probe/from-dotenv.sock",
            False,
            id="dotenv path configured",
        ),
    ],
)
def test_unreachable_hint_follows_the_configured_path(
    source: str,
    configured_path: str | None,
    hinted: bool,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The per-pid hint belongs to the no-CONFIG case alone, and ``fields_set``
    provenance is what decides it.

    Only a worker booted with nothing configured anywhere mints
    ``/tmp/taskq_health_<pid>.sock``, so the discovery hint (which names that
    shape and the variable that finds it) must not print for an operator who
    spelled a path in either the environment or a ``.env`` file, including one
    spelled empty: their value was honoured, and the hint would send them
    hunting for a worker that is not there."""
    monkeypatch.setenv("DOTENV_DIR", str(tmp_path))
    if source == "none":
        monkeypatch.delenv("TASKQ_HEALTH_SOCKET_PATH", raising=False)
        Path(_STATIC_DEFAULT).unlink(missing_ok=True)
    elif source == "env":
        assert configured_path is not None
        monkeypatch.setenv("TASKQ_HEALTH_SOCKET_PATH", configured_path)
    else:
        assert configured_path is not None
        monkeypatch.delenv("TASKQ_HEALTH_SOCKET_PATH", raising=False)
        (tmp_path / ".env").write_text(
            f"TASKQ_HEALTH_SOCKET_PATH={configured_path}\n", encoding="utf-8"
        )

    result = runner.invoke(app, ["health", "ready"])

    assert result.exit_code == 1
    err = plain_cli_output(result.stderr)
    assert "health socket unreachable" in err
    assert ("taskq_health_<pid>" in err) is hinted
    if hinted:
        assert "TASKQ_HEALTH_SOCKET_PATH" in err

"""Tests for the workgroup supervisor - stubbed subprocess management."""

import asyncio
import contextlib
import signal
import sys
import textwrap
import time
from collections.abc import Coroutine
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from structlog.typing import EventDict

from taskq.testing.assertions import wait_for_condition
from taskq.worker.workgroup import (
    SupervisorConfig,
    WorkerHealthConfig,
    WorkerSpec,
    WorkgroupConfig,
    _child_health_check,
    _ChildState,
    _handle_child_exit,
    _health_check_sql,
    _kill_child,
    _prune_burst,
    _schedule_restart,
    _spawn_child,
    _stream_output,
    _validate_config,
    load_workgroup_config,
)
from tests._health_pool_double import HealthPoolDouble, HealthProviderDouble
from tests._pg_capability_stub import server_version_metadata

# The credential provider the provider-backed health pool resolves by
# ``module:attr`` in the run_forever rotation test below.
HEALTH_POOL_PROVIDER = HealthProviderDouble()
_HEALTH_POOL_PROVIDER_REF = "tests.test_workgroup:HEALTH_POOL_PROVIDER"


@pytest.fixture
def _health_pool_provider() -> HealthProviderDouble:  # pyright: ignore[reportUnusedFunction]  # Why: consumed by the tests that request it by name; pyright does not track fixture usage.
    """The module-level provider, reset for one test."""
    HEALTH_POOL_PROVIDER.fetch_calls = 0
    HEALTH_POOL_PROVIDER.close_calls = 0
    HEALTH_POOL_PROVIDER.hang = False
    HEALTH_POOL_PROVIDER.fail = False
    HEALTH_POOL_PROVIDER.events = None
    return HEALTH_POOL_PROVIDER


class FakeStreamReader:
    """Minimal async stream reader for subprocess stdout/stderr.

    Implements ``readuntil`` (the member production ``_read_line``
    calls), raising the EOF signal immediately so a pump over this fake
    exits cleanly instead of dying on a missing attribute - a fake that
    silently violates the reader contract turns every pump into the
    failure branch and drowns real pump-failure signals in noise.
    """

    async def readline(self) -> bytes:
        await asyncio.sleep(0.01)
        return b""

    async def readuntil(self, separator: bytes = b"\n") -> bytes:
        raise asyncio.IncompleteReadError(b"", None)


class FakeProcess:
    """Fake subprocess process with controllable returncode.

    ``signalled`` (optional) is set at the exact points a signal is
    delivered to the child (send_signal/terminate/kill) - the canonical
    wait surface for tests that need "the supervisor signalled this
    child" instead of sleeping a fixed interval that races the
    supervisor's async kill path under load.
    """

    def __init__(
        self,
        returncode: int | None = None,
        pid: int = 12345,
        *,
        signalled: asyncio.Event | None = None,
    ) -> None:
        self._returncode = returncode
        self.pid = pid
        self.stdout = FakeStreamReader()
        self.stderr = FakeStreamReader()
        self._killed = False
        self._signals: list[int] = []
        self.signalled = signalled

    @property
    def returncode(self) -> int | None:
        return self._returncode

    def set_returncode(self, code: int) -> None:
        self._returncode = code

    def send_signal(self, sig: int) -> None:
        self._signals.append(sig)
        if self.signalled is not None:
            self.signalled.set()
        if sig == signal.SIGTERM:
            self._returncode = 0

    def terminate(self) -> None:
        self._signals.append(signal.SIGTERM)
        self._returncode = 0
        if self.signalled is not None:
            self.signalled.set()

    def kill(self) -> None:
        self._killed = True
        self._returncode = -9
        if self.signalled is not None:
            self.signalled.set()

    async def wait(self) -> int:
        while self._returncode is None:
            await asyncio.sleep(0.01)
        return self._returncode


def _proc(fp: FakeProcess) -> "asyncio.subprocess.Process":
    """Type-bridge a FakeProcess into _ChildState.process.

    FakeProcess duck-types the handful of Process attributes workgroup
    touches; a real subclass would need a live transport.
    """
    return cast("asyncio.subprocess.Process", fp)


def _make_spec(name: str = "test_worker", queues: list[str] | None = None) -> WorkerSpec:
    return WorkerSpec(
        name=name,
        queues=queues or ["default"],
        poll_interval=0.1,
        max_concurrency=2,
    )


def _make_child(spec: WorkerSpec | None = None) -> _ChildState:
    return _ChildState(spec=spec or _make_spec())


@pytest.mark.asyncio
async def test_spawn_child_creates_process() -> None:
    """_spawn_child should create a process and stream tasks."""
    child = _make_child()
    fake_proc = FakeProcess(returncode=None)

    with patch("asyncio.create_subprocess_exec", new_callable=AsyncMock) as mock_exec:
        mock_exec.return_value = fake_proc
        await _spawn_child(child, "myapp.actors:registry", UUID(int=1))

    assert child.process is fake_proc
    assert child.instance_id is not None
    assert child.spawned_at > 0
    assert child.stdout_task is not None
    assert child.stderr_task is not None

    child.stdout_task.cancel()
    child.stderr_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await child.stdout_task
        await child.stderr_task


@pytest.mark.asyncio
async def test_handle_child_exit_normal_restart() -> None:
    """A normal crash should schedule a restart with backoff."""
    scfg = SupervisorConfig(
        backoff_initial=0.1,
        backoff_max=1.0,
        backoff_factor=2.0,
        burst_limit=10,
        burst_window=60.0,
    )
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=1))
    child.backoff = 0.1
    shutting_down = asyncio.Event()

    with patch("taskq.worker.workgroup.logger"):
        delay = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)

    assert delay is not None
    assert delay > 0
    assert child.restart_count == 1


@pytest.mark.asyncio
async def test_handle_child_exit_burst_limit_exhausted() -> None:
    """When burst limit is exceeded, _handle_child_exit should return None."""
    scfg = SupervisorConfig(
        backoff_initial=0.01,
        backoff_max=0.1,
        backoff_factor=2.0,
        burst_limit=2,
        burst_window=60.0,
    )
    child = _make_child()
    child.backoff = 0.01
    shutting_down = asyncio.Event()

    with patch("taskq.worker.workgroup.logger"):
        child.process = _proc(FakeProcess(returncode=1))
        await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
        child.process = _proc(FakeProcess(returncode=1))
        await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
        child.process = _proc(FakeProcess(returncode=1))
        result = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)

    assert result is None


@pytest.mark.asyncio
async def test_handle_child_exit_shutting_down_no_restart() -> None:
    """If shutting_down is set, _handle_child_exit should return None."""
    scfg = SupervisorConfig()
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=1))
    child.backoff = 0.1
    shutting_down = asyncio.Event()
    shutting_down.set()

    with patch("taskq.worker.workgroup.logger"):
        result = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)

    assert result is None


@pytest.mark.asyncio
async def test_handle_child_exit_increments_backoff() -> None:
    """Each restart should multiply backoff by backoff_factor up to backoff_max."""
    scfg = SupervisorConfig(
        backoff_initial=0.1,
        backoff_max=0.5,
        backoff_factor=2.0,
        burst_limit=10,
        burst_window=60.0,
    )
    child = _make_child()
    child.backoff = 0.1
    shutting_down = asyncio.Event()

    with patch("taskq.worker.workgroup.logger"):
        child.process = _proc(FakeProcess(returncode=1))
        delay1 = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
        child.process = _proc(FakeProcess(returncode=1))
        delay2 = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
        child.process = _proc(FakeProcess(returncode=1))
        delay3 = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)

    assert delay1 == 0.1
    assert delay2 == 0.2
    assert delay3 == 0.4


@pytest.mark.asyncio
async def test_run_forever_spawns_and_shuts_down() -> None:
    """run_forever spawns its children and the supervisor task tears down
    cleanly on cancellation.

    The spawn wait is event-driven: the create_subprocess_exec double
    signals at the observable's flip point, so the wait resolves exactly
    when the child exists - a fixed window would race startup under
    load. Child-exit detection and graceful-shutdown-on-signal coverage
    lives in test_run_forever_liveness_restarts_crashed_child and
    test_run_forever_graceful_shutdown_via_signal below.
    """
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1")],
    )

    fake_proc = FakeProcess(returncode=None)
    spawned = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        spawned.set()
        return fake_proc

    config_path = Path("/tmp/fake_workgroup.toml")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        try:
            await asyncio.wait_for(spawned.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not spawn its child within 5.0s")

        # Bounded teardown: a supervisor that wedges on cancellation must
        # fail the test by name, not hang it.
        task.cancel()
        try:
            await asyncio.wait_for(task, timeout=5.0)
        except asyncio.CancelledError:
            pass  # Why: the cancellation the test itself requested - the clean outcome.
        except TimeoutError:
            pytest.fail("run_forever did not tear down within 5.0s of cancellation")

    # The two pins, stated at the end: the child was spawned, and the
    # supervisor resolved the cancellation without raising anything.
    assert spawned.is_set(), "run_forever never spawned its child"
    assert task.done() and (task.cancelled() or task.exception() is None), (
        "run_forever did not shut down cleanly on cancellation"
    )


@pytest.mark.asyncio
async def test_run_forever_health_kill() -> None:
    """Health loop should kill unhealthy children."""
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[
            WorkerSpec(
                name="w1",
                queues=["default"],
                health=WorkerHealthConfig(
                    enabled=True,
                    check_interval=0.05,
                    stale_after=0.01,
                    startup_grace=0.0,
                    consecutive_failure_limit=1,
                ),
            )
        ],
    )

    killed = asyncio.Event()
    fake_proc = FakeProcess(returncode=None, signalled=killed)

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        return fake_proc

    config_path = Path("/tmp/fake_workgroup_health.toml")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
        patch("taskq.worker.workgroup._child_health_check", new_callable=AsyncMock) as mock_health,
        patch("taskq.worker.workgroup.asyncpg.create_pool", new_callable=AsyncMock) as mock_pool,
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()
        mock_health.return_value = False
        # A real-shaped pool: its acquire answers the open-time capability
        # probe from startup metadata (the health check itself is mocked).
        mock_pool.return_value = _FakeHealthPool()

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        # Event-driven wait for the kill: FakeProcess.signalled is set at
        # the exact point the health loop's _kill_child delivers the
        # signal - a fixed sleep plus a "mock_health.called" check races
        # the kill under load (called only proves the check ran, not
        # that the child was killed).
        try:
            await asyncio.wait_for(killed.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("the health loop did not kill the unhealthy child within 5.0s")
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

        assert mock_health.called
        assert signal.SIGTERM in fake_proc._signals


@pytest.mark.asyncio
async def test_run_forever_except_star_cleanup() -> None:
    """The except* handler cleans up child state and propagates background task failure.

    A liveness-monitor failure (patched _handle_child_exit raising) tears
    down the supervisor's TaskGroup; run_forever must log
    workgroup-background-task-failed, reset child state, shut down children,
    skip workgroup-shutdown-complete, and re-raise the failure so the CLI
    exits non-zero. The failure is injected through _handle_child_exit because
    a plain child exit is handled by liveness_monitor and never reaches except*.
    """
    import structlog

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1")],
    )

    fake_proc = FakeProcess(returncode=None)
    spawned = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        spawned.set()
        return fake_proc

    exit_processed = asyncio.Event()

    async def exploding_handle_child_exit(
        child: _ChildState,
        actors: str,
        wg_instance: UUID,
        scfg: SupervisorConfig,
        shutting_down: asyncio.Event,
    ) -> float | None:
        exit_processed.set()
        raise RuntimeError("simulated liveness-monitor failure")

    config_path = Path("/tmp/fake_except.toml")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
        patch("taskq.worker.workgroup._handle_child_exit", side_effect=exploding_handle_child_exit),
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()

        from taskq.worker.workgroup import run_forever

        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(run_forever(config_path))
            try:
                await asyncio.wait_for(spawned.wait(), timeout=5.0)
            except TimeoutError:
                pytest.fail("run_forever did not spawn its child within 5.0s")

            # Child exits - the patched handler turns liveness_monitor's
            # exit processing into the background failure under test.
            fake_proc._returncode = 42
            try:
                await asyncio.wait_for(exit_processed.wait(), timeout=5.0)
            except TimeoutError:
                pytest.fail("the liveness monitor did not process the child exit within 5.0s")
            with pytest.raises(ExceptionGroup) as exc_info:
                await asyncio.wait_for(task, timeout=5.0)

        assert any(
            isinstance(e, RuntimeError) and "simulated liveness-monitor failure" in str(e)
            for e in exc_info.value.exceptions
        )
        failures = [e for e in captured if e["event"] == "workgroup-background-task-failed"]
        assert failures, "the background task failure was not logged by the except* handler"
        assert failures[0]["error"] == "simulated liveness-monitor failure"
        assert not any(e["event"] == "workgroup-shutdown-complete" for e in captured)


@pytest.mark.asyncio
async def test_run_forever_background_failure_logs_error_type_and_exc_info() -> None:
    """A background failure with an empty message (such as ``TimeoutError()``)
    must still identify the exception type, attach ``exc_info``, tear down the
    workgroup, and propagate the failure."""
    import structlog

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1")],
    )

    fake_proc = FakeProcess(returncode=None)
    spawned = asyncio.Event()
    exit_processed = asyncio.Event()
    raised = TimeoutError()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        spawned.set()
        return fake_proc

    async def exploding_handle_child_exit(
        child: _ChildState,
        actors: str,
        wg_instance: UUID,
        scfg: SupervisorConfig,
        shutting_down: asyncio.Event,
    ) -> float | None:
        exit_processed.set()
        raise raised

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
        patch("taskq.worker.workgroup._handle_child_exit", side_effect=exploding_handle_child_exit),
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()

        from taskq.worker.workgroup import run_forever

        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(run_forever(Path("/tmp/fake_timeout.toml")))
            await asyncio.wait_for(spawned.wait(), timeout=5.0)
            fake_proc._returncode = 1
            await asyncio.wait_for(exit_processed.wait(), timeout=5.0)
            with pytest.raises(ExceptionGroup) as exc_info:
                await asyncio.wait_for(task, timeout=5.0)

    assert exc_info.value.exceptions == (raised,)
    failures = [e for e in captured if e["event"] == "workgroup-background-task-failed"]
    assert failures, "the background task failure was not logged by the except* handler"
    record = failures[0]
    assert record["error"] == ""
    assert record.get("error_type") == "TimeoutError"
    assert record.get("exc_info") is raised
    assert not any(e["event"] == "workgroup-shutdown-complete" for e in captured)


# ── Config parsing: from_toml / load_workgroup_config ───────────────


def _write_toml(tmp_path: Path, content: str) -> Path:
    p = tmp_path / "workgroup.toml"
    p.write_text(content)
    return p


def test_from_toml_valid_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A well-formed TOML config loads into dataclasses with defaults applied."""
    monkeypatch.chdir(tmp_path)
    _write_actors_module(
        tmp_path,
        "wg_actors_valid_config",
        """
        from pydantic import BaseModel
        from taskq.actor import actor

        class Payload(BaseModel):
            pass

        @actor(queue="default")
        async def default_job(payload: Payload) -> None:
            pass

        @actor(queue="high")
        async def high_job(payload: Payload) -> None:
            pass

        @actor(queue="cron")
        async def cron_job(payload: Payload) -> None:
            pass

        registry = {"default_job": default_job, "high_job": high_job, "cron_job": cron_job}
        """.strip("\n"),
    )
    toml = """
actors = "wg_actors_valid_config:registry"

[defaults]
poll_interval = 2.0
max_concurrency = 4

[supervisor]
shutdown_grace = 45.0
burst_limit = 5
health_pg_direct_tls = true

[[workers]]
name = "api"
queues = ["default", "high"]

[[workers]]
name = "cron"
queues = ["cron"]
max_concurrency = 2

[workers.health]
enabled = true
check_interval = 10
stale_after = 30
"""
    cfg = load_workgroup_config(_write_toml(tmp_path, toml))
    assert cfg.actors == "wg_actors_valid_config:registry"
    assert cfg.supervisor.shutdown_grace == 45.0
    assert cfg.supervisor.burst_limit == 5
    assert cfg.supervisor.health_pg_direct_tls is True  # explicit
    assert cfg.supervisor.backoff_initial == 0.5  # default
    assert len(cfg.workers) == 2
    assert cfg.workers[0].name == "api"
    assert cfg.workers[0].queues == ["default", "high"]
    assert cfg.workers[0].poll_interval == 2.0  # from defaults
    assert cfg.workers[0].max_concurrency == 4  # from defaults
    assert cfg.workers[1].name == "cron"
    assert cfg.workers[1].max_concurrency == 2  # overridden
    assert cfg.workers[0].health.enabled is False  # api: no health section
    assert cfg.workers[1].health.enabled is True  # cron: has health section
    assert cfg.workers[1].health.check_interval == 10.0


def test_from_toml_max_concurrency_defaults_to_eight(tmp_path: Path) -> None:
    toml = 'actors = "myapp:reg"\n[[workers]]\nname = "w"\n'

    cfg = WorkgroupConfig.from_toml(_write_toml(tmp_path, toml))

    assert cfg.workers[0].max_concurrency == 8


def test_from_toml_missing_actors(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="actors"):
        _write_toml(tmp_path, '[[workers]]\nname = "w"\n')
        load_workgroup_config(tmp_path / "workgroup.toml")


def test_from_toml_actors_missing_colon(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="module:attr"):
        toml = 'actors = "no_colon"\n[[workers]]\nname = "w"\n'
        load_workgroup_config(_write_toml(tmp_path, toml))


def test_from_toml_actors_not_str(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="actors"):
        toml = "actors = 123\n[[workers]]\nname = 'w'\n"
        load_workgroup_config(_write_toml(tmp_path, toml))


def test_from_toml_no_workers(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="at least one"):
        toml = 'actors = "myapp:reg"\n'
        load_workgroup_config(_write_toml(tmp_path, toml))


def test_from_toml_duplicate_names(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="duplicate"):
        toml = 'actors = "myapp:reg"\n[[workers]]\nname = "w"\n[[workers]]\nname = "w"\n'
        load_workgroup_config(_write_toml(tmp_path, toml))


def test_from_toml_missing_name(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="name"):
        toml = 'actors = "myapp:reg"\n[[workers]]\nqueues = ["q"]\n'
        load_workgroup_config(_write_toml(tmp_path, toml))


def test_from_toml_invalid_queues_type(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="queues"):
        toml = 'actors = "myapp:reg"\n[[workers]]\nname = "w"\nqueues = "not_a_list"\n'
        load_workgroup_config(_write_toml(tmp_path, toml))


@pytest.mark.parametrize(
    "toml_body",
    [
        pytest.param(
            'actors = "myapp:reg"\n[[workers]]\nname = "w"\nqueues = ["a", "b", "a"]\n',
            id="worker",
        ),
        pytest.param(
            'actors = "myapp:reg"\n[defaults]\nqueues = ["a", "a"]\n[[workers]]\nname = "w"\n',
            id="defaults",
        ),
    ],
)
def test_from_toml_rejects_duplicate_queue_names(tmp_path: Path, toml_body: str) -> None:
    """A workgroup's queues list must be unique even without capacity budgets."""
    with pytest.raises(ValueError, match="subscribed queues must be unique") as exc_info:
        WorkgroupConfig.from_toml(_write_toml(tmp_path, toml_body))
    message = str(exc_info.value)
    assert "worker['w']" in message
    assert "duplicate queue(s): 'a'" in message
    assert "List each queue once." in message
    assert "budgeted dispatch" not in message


@pytest.mark.parametrize(
    ("toml_body", "typo_key"),
    [
        pytest.param(
            'actors = "myapp:reg"\n[supervisr]\nshutdown_grace = 30.0\n[[workers]]\nname = "api"\n',
            "supervisr",
            id="top-level",
        ),
        pytest.param(
            'actors = "myapp:reg"\n'
            "[supervisor]\n"
            'health_pg_credential_provder = "infra.auth:provider"\n'
            "[[workers]]\n"
            'name = "api"\n',
            "health_pg_credential_provder",
            id="supervisor",
        ),
        pytest.param(
            'actors = "myapp:reg"\n'
            "[defaults]\n"
            'pg_credential_provder = "infra.auth:provider"\n'
            "[[workers]]\n"
            'name = "api"\n',
            "pg_credential_provder",
            id="defaults",
        ),
        pytest.param(
            'actors = "myapp:reg"\n'
            "[[workers]]\n"
            'name = "api"\n'
            'redis_credential_provder = "infra.auth:provider"\n',
            "redis_credential_provder",
            id="worker",
        ),
        pytest.param(
            'actors = "myapp:reg"\n'
            "[[workers]]\n"
            'name = "api"\n'
            "[workers.health]\n"
            "enabled = true\n"
            "check_intervl = 5\n",
            "check_intervl",
            id="health",
        ),
    ],
)
def test_from_toml_warns_on_unknown_keys_across_tables(
    tmp_path: Path, toml_body: str, typo_key: str
) -> None:
    """Unknown keys in supervisor, defaults, worker, and health tables must not
    disappear silently: loading remains non-breaking but emits a warning naming
    the unrecognized key."""
    import structlog.testing

    path = _write_toml(tmp_path, toml_body)
    with structlog.testing.capture_logs() as captured:
        cfg = WorkgroupConfig.from_toml(path)

    assert len(cfg.workers) == 1
    warnings = [e for e in captured if e.get("log_level") == "warning"]
    assert any(typo_key in repr(e) for e in warnings), (
        f"expected warning naming {typo_key!r}, got {warnings!r}"
    )


def test_from_toml_unknown_key_warning_names_the_offending_worker(tmp_path: Path) -> None:
    """In a multi-worker config the warning names the worker whose table
    carries the typo, not its clean sibling, and carries the entry on the
    config for a readable surface to print."""
    import structlog.testing

    toml = (
        'actors = "myapp:reg"\n'
        "[[workers]]\n"
        'name = "clean"\n'
        "[[workers]]\n"
        'name = "typo"\n'
        'pg_credential_provder = "infra.auth:provider"\n'
    )
    with structlog.testing.capture_logs() as captured:
        cfg = WorkgroupConfig.from_toml(_write_toml(tmp_path, toml))

    warnings = [e for e in captured if e.get("event") == "workgroup.unknown_config_keys"]
    assert len(warnings) == 1
    assert warnings[0]["section"] == "worker['typo']"
    assert warnings[0]["keys"] == ["pg_credential_provder"]
    assert cfg.unknown_config_keys == (("worker['typo']", ("pg_credential_provder",)),)


# ── _validate_config error paths ────────────────────────────────────


def _valid_config(**sup_overrides: Any) -> WorkgroupConfig:
    sup = SupervisorConfig(**sup_overrides) if sup_overrides else SupervisorConfig()
    return WorkgroupConfig(
        actors="app:reg",
        supervisor=sup,
        workers=[WorkerSpec(name="w1", queues=["default"])],
    )


def test_validate_shutdown_grace_zero() -> None:
    with pytest.raises(ValueError, match="shutdown_grace"):
        _validate_config(_valid_config(shutdown_grace=0.0))


def test_validate_backoff_initial_zero() -> None:
    with pytest.raises(ValueError, match="backoff_initial"):
        _validate_config(_valid_config(backoff_initial=0.0))


def test_validate_backoff_max_lt_initial() -> None:
    with pytest.raises(ValueError, match="backoff_max"):
        _validate_config(_valid_config(backoff_initial=2.0, backoff_max=1.0))


def test_validate_backoff_factor_lt_one() -> None:
    with pytest.raises(ValueError, match="backoff_factor"):
        _validate_config(_valid_config(backoff_factor=0.5))


def test_validate_burst_limit_zero() -> None:
    with pytest.raises(ValueError, match="burst_limit"):
        _validate_config(_valid_config(burst_limit=0))


def test_validate_burst_window_zero() -> None:
    with pytest.raises(ValueError, match="burst_window"):
        _validate_config(_valid_config(burst_window=0.0))


def test_validate_health_pg_schema_invalid() -> None:
    with pytest.raises(ValueError, match="health_pg_schema"):
        _validate_config(_valid_config(health_pg_schema="not valid!"))


def test_validate_worker_name_too_long() -> None:
    # 43 is the longest name whose health socket path binds on every
    # supported platform: 103 usable sun_path chars (macOS budget, incl.
    # NUL) minus the path's 60 fixed chars of prefix/uuid/separators -
    # one char past it is the first name the child cannot bind anywhere.
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[WorkerSpec(name="x" * 44, queues=["default"])],
    )
    with pytest.raises(ValueError, match="socket"):
        _validate_config(cfg)


def test_validate_worker_poll_interval_zero() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[WorkerSpec(name="w", queues=["default"], poll_interval=0.0)],
    )
    with pytest.raises(ValueError, match="poll_interval"):
        _validate_config(cfg)


def test_validate_worker_max_concurrency_zero() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[WorkerSpec(name="w", queues=["default"], max_concurrency=0)],
    )
    with pytest.raises(ValueError, match="max_concurrency"):
        _validate_config(cfg)


def test_validate_health_check_interval_zero() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[
            WorkerSpec(
                name="w",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, check_interval=0.0),
            )
        ],
    )
    with pytest.raises(ValueError, match="check_interval"):
        _validate_config(cfg)


def test_validate_health_stale_after_zero() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[
            WorkerSpec(
                name="w",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, stale_after=0.0),
            )
        ],
    )
    with pytest.raises(ValueError, match="stale_after"):
        _validate_config(cfg)


def test_validate_health_check_interval_ge_stale_after() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[
            WorkerSpec(
                name="w",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, check_interval=30.0, stale_after=20.0),
            )
        ],
    )
    with pytest.raises(ValueError, match=r"check_interval.*stale_after"):
        _validate_config(cfg)


def test_validate_health_startup_grace_negative() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[
            WorkerSpec(
                name="w",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, startup_grace=-1.0),
            )
        ],
    )
    with pytest.raises(ValueError, match="startup_grace"):
        _validate_config(cfg)


def test_validate_health_consecutive_failure_limit_zero() -> None:
    cfg = WorkgroupConfig(
        actors="app:reg",
        workers=[
            WorkerSpec(
                name="w",
                queues=["default"],
                health=WorkerHealthConfig(enabled=True, consecutive_failure_limit=0),
            )
        ],
    )
    with pytest.raises(ValueError, match="consecutive_failure_limit"):
        _validate_config(cfg)


# ── cli_args ────────────────────────────────────────────────────────


def test_cli_args_basic() -> None:
    spec = WorkerSpec(name="w", queues=["q1", "q2"], poll_interval=2.0, max_concurrency=4)
    args = spec.cli_args()
    assert "--queues" in args
    assert "q1" in args
    assert "q2" in args
    assert "--poll-interval" in args
    assert "2.0" in args
    assert "--max-concurrency" in args
    assert "4" in args
    assert "--worker-group" in args
    assert "default" in args


def test_cli_args_force_update() -> None:
    spec = WorkerSpec(name="w", queues=["q"], force_update_actor_config=True)
    args = spec.cli_args()
    assert "--force-update-actor-config" in args


# ── _health_check_sql ───────────────────────────────────────────────


def test_health_check_sql_valid_schema() -> None:
    sql = _health_check_sql("taskq")
    assert "taskq" in sql
    assert "workers" in sql


def test_health_check_sql_invalid_schema() -> None:
    with pytest.raises(ValueError, match="invalid schema"):
        _health_check_sql("not valid!")


# ── _prune_burst ────────────────────────────────────────────────────


def test_prune_burst_allows_within_limit() -> None:
    child = _make_child()
    scfg = SupervisorConfig(burst_limit=5, burst_window=60.0)
    assert _prune_burst(child, scfg) is True
    assert len(child.restart_times) == 1


def test_prune_burst_exceeds_limit() -> None:
    child = _make_child()
    scfg = SupervisorConfig(burst_limit=2, burst_window=60.0)
    _prune_burst(child, scfg)
    _prune_burst(child, scfg)
    result = _prune_burst(child, scfg)
    assert result is False
    assert len(child.restart_times) == 3


def test_prune_burst_resets_after_window() -> None:
    child = _make_child()
    scfg = SupervisorConfig(backoff_initial=0.5, backoff_max=30.0, burst_limit=5, burst_window=0.01)
    _prune_burst(child, scfg)
    child.backoff = 5.0
    child.restart_count = 3
    time.sleep(0.02)
    result = _prune_burst(child, scfg)
    assert result is True
    assert child.backoff == 0.5
    assert child.restart_count == 0


# ── _schedule_restart ───────────────────────────────────────────────


async def test_schedule_restart_skips_budget_while_respawn_task_active() -> None:
    """An in-flight respawn task must not be re-budgeted per monitor tick.

    The exit path clears the process slot before the replacement exists,
    so while the respawn backs off, every 0.5 s liveness tick re-enters
    ``_schedule_restart`` as ``spawn_failed``. The active-respawn guard
    must return untouched: one crash costs one budget slot, not one per
    tick, and backoff must not multiply on tick cadence.
    """
    scfg = SupervisorConfig(
        backoff_initial=0.1,
        backoff_max=1.0,
        backoff_factor=2.0,
        burst_limit=10,
        burst_window=60.0,
    )
    child = _make_child()
    child.backoff = 0.1
    respawn = asyncio.create_task(asyncio.sleep(3600), name="test.respawn.active")
    child.respawn_task = respawn
    try:
        with structlog.testing.capture_logs() as captured:
            async with child.restart_lock:
                delay = _schedule_restart(
                    child, scfg, actors="a:r", wg_instance=UUID(int=1), reason="spawn_failed"
                )
    finally:
        respawn.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await respawn

    assert delay is None
    assert child.restart_times == [], "an active respawn must not burn a burst token"
    assert child.restart_count == 0
    assert child.backoff == 0.1, "an active respawn must not multiply backoff"
    assert child.gave_up is False
    assert not any(
        e["event"] in ("workgroup.restart_scheduled", "workgroup-burst-limit-exceeded")
        for e in captured
    )


async def test_schedule_restart_budgets_again_after_respawn_task_done() -> None:
    """A finished respawn task no longer blocks the restart budget.

    A respawn that completes without a process (the spawn inside it
    failed) is the genuine retry path: the monitor must be able to
    schedule again under the ordinary burst/backoff budget.
    """
    scfg = SupervisorConfig(
        backoff_initial=0.1,
        backoff_max=1.0,
        backoff_factor=2.0,
        burst_limit=10,
        burst_window=60.0,
    )
    child = _make_child()
    child.backoff = 0.1
    respawn = asyncio.create_task(asyncio.sleep(0), name="test.respawn.done")
    await respawn
    child.respawn_task = respawn

    with structlog.testing.capture_logs():
        async with child.restart_lock:
            delay = _schedule_restart(
                child, scfg, actors="a:r", wg_instance=UUID(int=1), reason="spawn_failed"
            )

    assert delay == 0.1
    assert child.restart_count == 1
    assert len(child.restart_times) == 1


# ── _handle_child_exit edge cases ──────────────────────────────────


async def test_handle_child_exit_proc_none() -> None:
    scfg = SupervisorConfig()
    child = _make_child()
    child.process = None
    shutting_down = asyncio.Event()
    result = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
    assert result is None


async def test_handle_child_exit_returncode_none() -> None:
    scfg = SupervisorConfig()
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=None))
    shutting_down = asyncio.Event()
    result = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
    assert result is None


async def test_handle_child_exit_exit_code_zero() -> None:
    scfg = SupervisorConfig(backoff_initial=0.1, backoff_max=1.0)
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=0))
    child.backoff = 0.1
    shutting_down = asyncio.Event()
    with patch("taskq.worker.workgroup.logger"):
        result = await _handle_child_exit(child, "actors", UUID(int=1), scfg, shutting_down)
    assert result is not None
    assert child.restart_count == 1


# ── _kill_child ─────────────────────────────────────────────────────


async def test_kill_child_terminates_running_process() -> None:
    child = _make_child()
    proc = FakeProcess(returncode=None)
    child.process = _proc(proc)
    await _kill_child(child)
    assert proc.returncode is not None


async def test_kill_child_already_exited() -> None:
    child = _make_child()
    proc = FakeProcess(returncode=0)
    child.process = _proc(proc)
    await _kill_child(child)
    # The already-exited child took the early return: no signal reached it.
    # A _kill_child that signals before checking the returncode turns this red.
    assert proc._signals == []


async def test_kill_child_none_process() -> None:
    child = _make_child()
    child.process = None
    await _kill_child(child)


# ── _stream_output ──────────────────────────────────────────────────


async def test_stream_output_none_stream() -> None:
    await _stream_output(None, "test", "info")


def _reader(payload: bytes, limit: int = 64) -> asyncio.StreamReader:
    stream = asyncio.StreamReader(limit=limit)
    stream.feed_data(payload)
    stream.feed_eof()
    return stream


async def test_stream_output_forwards_lines() -> None:
    with structlog.testing.capture_logs() as captured:
        await _stream_output(_reader(b"line1\nline2\n"), "test", "info")
    # Both lines forwarded, each as its own info-level child_output event
    # carrying the exact line and the naming level - a streamer that
    # dropped, joined or re-levelled the lines turns this red.
    events = [e for e in captured if e["event"] == "workgroup.child_output"]
    assert [e["line"] for e in events] == ["line1", "line2"], (
        f"the forwarded lines are not one event per line in order: {captured!r}"
    )
    assert all(e["log_level"] == "info" for e in events), (
        f"the forwarded lines left at a level other than info: {events!r}"
    )


async def test_stream_output_survives_an_overlong_line() -> None:
    """One 1 MiB JSON log line must not kill the child's output forever.

    ``StreamReader.readline()`` raises ValueError past its limit; uncaught,
    the streaming task dies and every subsequent stdout/stderr line from
    that child is lost for the process lifetime.
    """
    import structlog

    payload = b"x" * 300 + b"\n" + b"after-the-monster\n"
    with structlog.testing.capture_logs() as captured:
        await _stream_output(_reader(payload), "noisy", "info")

    lines = [e["line"] for e in captured if e["event"] == "workgroup.child_output"]
    assert "after-the-monster" in lines, f"stream died after the overlong line: {captured!r}"
    assert any(e.get("truncated") for e in captured), "truncation was not reported"


async def test_stream_output_keeps_reading_a_real_child_after_a_huge_line() -> None:
    """End-to-end against a real subprocess pipe, not a hand-fed reader."""
    import structlog

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        "import sys; print('before'); print('y' * 200_000); print('after'); sys.stdout.flush()",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        limit=4096,
    )
    with structlog.testing.capture_logs() as captured:
        await _stream_output(proc.stdout, "child", "info")
    await proc.wait()

    lines = [e["line"] for e in captured if e["event"] == "workgroup.child_output"]
    assert "before" in lines
    assert "after" in lines, f"stream stopped after the huge line: {lines!r}"


def test_worker_spec_stream_limit_from_toml_and_validated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    _write_actors_module(tmp_path, "wg_actors_stream_limit", "registry = {}")
    base = (
        'actors = "wg_actors_stream_limit:registry"\n'
        '[[workers]]\nname = "w"\nqueues = ["default"]\nstream_limit = {}\n'
    )
    path = tmp_path / "wg.toml"
    path.write_text(base.format(65536))
    assert load_workgroup_config(path).workers[0].stream_limit == 65536

    path.write_text(base.format(0))
    with pytest.raises(ValueError, match="stream_limit must be > 0"):
        load_workgroup_config(path)


# ── _child_health_check ─────────────────────────────────────────────


class _FakePool:
    """Minimal asyncpg.Pool stand-in for health-check tests."""

    def __init__(self, row: dict[str, Any] | None = None, exc: BaseException | None = None) -> None:
        self._row = row
        self._exc = exc

    @contextlib.asynccontextmanager
    async def acquire(self, *, timeout: float | None = None):  # noqa: ASYNC109 # Why: mirrors asyncpg.Pool.acquire signature for drop-in compatibility.
        if self._exc is not None:
            raise self._exc
        yield _FakeConn(self._row)


class _FakeConn:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row

    async def fetchrow(self, sql: str, *args: object) -> dict[str, Any] | None:
        return self._row


async def test_health_check_healthy() -> None:
    child = _make_child()
    proc = FakeProcess(returncode=None, pid=12345)
    child.process = _proc(proc)
    row = {"pid": 12345, "fresh": True, "age_s": 5.0}
    pool = _FakePool(row=row)
    cfg = WorkerHealthConfig(enabled=True, stale_after=60.0)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is True


async def test_health_check_pid_mismatch() -> None:
    child = _make_child()
    proc = FakeProcess(returncode=None, pid=12345)
    child.process = _proc(proc)
    row = {"pid": 99999, "fresh": True, "age_s": 5.0}
    pool = _FakePool(row=row)
    cfg = WorkerHealthConfig(enabled=True, stale_after=60.0)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is False


async def test_health_check_missing_row() -> None:
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=None))
    pool = _FakePool(row=None)
    cfg = WorkerHealthConfig(enabled=True)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is False


async def test_health_check_db_error_within_limit() -> None:
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=None))
    pool = _FakePool(exc=asyncpg.PostgresConnectionError("blip"))
    cfg = WorkerHealthConfig(enabled=True, consecutive_failure_limit=3)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is True  # transient: errs on the side of healthy
    assert child.health_failures == 1


async def test_health_check_db_error_exceeds_limit() -> None:
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=None))
    child.health_failures = 2
    pool = _FakePool(exc=asyncpg.PostgresConnectionError("blip"))
    cfg = WorkerHealthConfig(enabled=True, consecutive_failure_limit=3)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is False
    assert child.health_failures == 3


async def test_health_check_stale() -> None:
    child = _make_child()
    proc = FakeProcess(returncode=None, pid=12345)
    child.process = _proc(proc)
    row = {"pid": 12345, "fresh": False, "age_s": 120.0}
    pool = _FakePool(row=row)
    cfg = WorkerHealthConfig(enabled=True, stale_after=60.0)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is False


async def test_health_check_last_seen_none() -> None:
    """last_seen_at IS NULL (never registered a beat) - the server-side
    freshness expression is NULL, so the child is unhealthy."""
    child = _make_child()
    proc = FakeProcess(returncode=None, pid=12345)
    child.process = _proc(proc)
    row = {"pid": 12345, "fresh": None, "age_s": None}
    pool = _FakePool(row=row)
    cfg = WorkerHealthConfig(enabled=True, stale_after=60.0)
    result = await _child_health_check(child, pool, "taskq", cfg, UUID(int=1))
    assert result is False


# ── run_forever: multiple children + graceful shutdown ─────────────


@pytest.mark.asyncio
async def test_run_forever_multiple_children_graceful_shutdown() -> None:
    """run_forever with multiple children forwards SIGTERM to every child
    on shutdown and completes without force-kills."""
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1"), _make_spec(name="w2")],
    )

    procs: dict[str, FakeProcess] = {}
    both_spawned = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        # Extract --worker-label from args to assign the right proc
        label = args[args.index("--worker-label") + 1] if "--worker-label" in args else "unknown"
        proc = FakeProcess(returncode=None)
        procs[label] = proc
        if len(procs) == 2:
            both_spawned.set()
        return proc

    config_path = Path("/tmp/fake_multi.toml")
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = capture_handler

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        # Event-driven waits on the spawn double and the handler-capture
        # double - a fixed window races startup under load (fewer than
        # both children spawned, handler missing).
        try:
            await asyncio.wait_for(both_spawned.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not spawn both children within 5.0s")
        assert set(procs) == {"w1", "w2"}
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not register its SIGTERM handler within 5.0s")

        # Trigger graceful shutdown. The children are alive (returncode
        # None), so the supervisor must forward SIGTERM to each - the
        # forwarded signal is what stops them (FakeProcess sets its
        # returncode on SIGTERM). No manual returncode poking: setting
        # it would suppress the very forwarding the final assert
        # verifies.
        signal_handlers[signal.SIGTERM]()
        try:
            await asyncio.wait_for(task, timeout=3.0)
        except TimeoutError:
            pytest.fail("run_forever did not complete graceful shutdown within 3.0s")

    # Every child received SIGTERM during graceful shutdown - the real
    # "shuts them all down" assertion.
    for label, proc in procs.items():
        assert signal.SIGTERM in proc._signals, f"child {label!r} did not receive SIGTERM"


@pytest.mark.asyncio
async def test_run_forever_sighup_rotates_its_health_pool_and_still_forwards_to_children(
    _health_pool_provider: HealthProviderDouble,
) -> None:
    """One SIGHUP rotates the supervisor's own health pool *and* reaches the children.

    The operator story is a single signal for the whole workgroup: a
    Vault-issued health credential is replaced at the supervisor, and each
    child then runs its own hot-reload from the forwarded signal. A handler
    that only forwarded (or only rotated) would leave half the fleet on stale
    credentials.
    """
    config = _make_health_enabled_config()
    config.supervisor.health_pg_credential_provider = _HEALTH_POOL_PROVIDER_REF
    child_signalled = asyncio.Event()
    fake_proc = FakeProcess(returncode=None, signalled=child_signalled)
    signal_handlers: dict[int, Any] = {}
    pools: list[HealthPoolDouble] = []
    first_built = asyncio.Event()
    rotated = asyncio.Event()
    sigterm_registered = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        return fake_proc

    async def recording_create_pool(*args: Any, **kwargs: Any) -> HealthPoolDouble:
        pool = HealthPoolDouble()
        pools.append(pool)
        if len(pools) > 1:
            rotated.set()
        else:
            first_built.set()
        return pool

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
        patch("taskq.worker._supervisor_health_pool.asyncpg.create_pool", recording_create_pool),
        patch("taskq.worker.workgroup._child_health_check", new_callable=AsyncMock) as health_mock,
        structlog.testing.capture_logs() as captured,
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        health_mock.return_value = True

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_sighup_rotation.toml")))
        try:
            await asyncio.wait_for(first_built.wait(), timeout=5.0)
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)

            # The captured handler is the production one, so this is the real
            # signal path rather than a direct call on the pool owner.
            signal_handlers[signal.SIGHUP]()
            await asyncio.wait_for(rotated.wait(), timeout=5.0)
            await asyncio.wait_for(child_signalled.wait(), timeout=5.0)

            async def _displaced_pool_closed() -> None:
                while not pools[0].closed:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(_displaced_pool_closed(), timeout=5.0)

            signal_handlers[signal.SIGTERM]()
            await asyncio.wait_for(task, timeout=5.0)
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    assert pools[0].closed is True, "the pool the rotation displaced was never drained"
    assert _health_pool_provider.close_calls == 1, "the health provider outlived the supervisor"
    assert pools[-1].closed is True, "the live pool was never closed at shutdown"
    ready = next(e for e in captured if e["event"] == "workgroup.health_pool_ready")
    assert ready["provider_backed"] is True


@pytest.mark.asyncio
async def test_run_forever_health_loop_reads_the_supervisor_schema_and_the_rotated_pool(
    _health_pool_provider: HealthProviderDouble,
) -> None:
    """Every health check carries the supervisor's own ``health_pg_schema``
    (distinct from the workers' default) and re-resolves the live pool, so a
    SIGHUP rotation moves the checks onto the replacement generation without
    a gap or a stale capture.

    Driven through the real ``run_forever``: the recorded ``(pool, schema)``
    pairs are what the production health loop actually forwarded to
    ``_child_health_check``, before and after the rotation.
    """
    config = _make_health_enabled_config()
    config.supervisor.health_pg_schema = "health_checks"
    config.supervisor.health_pg_credential_provider = _HEALTH_POOL_PROVIDER_REF
    fake_proc = FakeProcess(returncode=None)
    signal_handlers: dict[int, Any] = {}
    pools: list[HealthPoolDouble] = []
    checks: list[tuple[HealthPoolDouble, str]] = []
    first_check = asyncio.Event()
    rotated_check = asyncio.Event()
    rotated_index: int | None = None

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        return fake_proc

    async def recording_create_pool(*args: Any, **kwargs: Any) -> HealthPoolDouble:
        pool = HealthPoolDouble()
        pools.append(pool)
        return pool

    async def recording_health_check(
        child: Any, pool: HealthPoolDouble, schema: str, *_args: Any
    ) -> bool:
        nonlocal rotated_index
        checks.append((pool, schema))
        if pool is pools[0]:
            first_check.set()
        else:
            if rotated_index is None:
                rotated_index = len(checks) - 1
            rotated_check.set()
        return True

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler

    real_loop = asyncio.get_running_loop()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
        patch("taskq.worker._supervisor_health_pool.asyncpg.create_pool", recording_create_pool),
        patch("taskq.worker.workgroup._child_health_check", recording_health_check),
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        # The condition-wait helper reads the running loop's monotonic clock;
        # wire the double to the real one so its deadline is a real instant.
        loop_mock.return_value.time = real_loop.time

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_health_schema.toml")))
        try:
            await asyncio.wait_for(first_check.wait(), timeout=5.0)

            signal_handlers[signal.SIGHUP]()

            await wait_for_condition(
                lambda: len(pools) > 1 and pools[0].closed,
                description="the rotation to drain the displaced pool",
            )
            await asyncio.wait_for(rotated_check.wait(), timeout=5.0)

            signal_handlers[signal.SIGTERM]()
            await asyncio.wait_for(task, timeout=5.0)
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    assert rotated_index is not None, "no health check ran on the rotated pool"
    schemas = {schema for _, schema in checks}
    assert schemas == {"health_checks"}, (
        f"the health loop must read the supervisor's schema, got {schemas}"
    )
    before_rotation = checks[:rotated_index]
    after_rotation = checks[rotated_index:]
    assert before_rotation and all(pool is pools[0] for pool, _ in before_rotation)
    assert after_rotation and all(pool is pools[1] for pool, _ in after_rotation), (
        "a post-rotation check still ran on the displaced pool"
    )


@pytest.mark.asyncio
async def test_run_forever_releases_the_health_pool_when_signal_setup_fails(
    _health_pool_provider: HealthProviderDouble,
) -> None:
    """Signal setup fails before spawning, and still releases the health pool.

    Installing the handlers is the last startup step that can fail (a Windows
    loop has none, and a supervisor driven off the main thread cannot use
    them). The pool and its provider are already open by then, and an
    exception on that path is a runtime exit like any other.
    """
    config = _make_health_enabled_config()
    config.supervisor.health_pg_credential_provider = _HEALTH_POOL_PROVIDER_REF
    pools: list[HealthPoolDouble] = []

    async def recording_create_pool(*args: Any, **kwargs: Any) -> HealthPoolDouble:
        pool = HealthPoolDouble()
        pools.append(pool)
        return pool

    def refuse_handler(sig: int, handler: Any) -> None:
        raise RuntimeError("set_wakeup_fd only works in the main thread")

    fake_proc = FakeProcess(returncode=None)
    spawn_calls = 0

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return fake_proc

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
        patch("taskq.worker._supervisor_health_pool.asyncpg.create_pool", recording_create_pool),
        pytest.raises(RuntimeError, match="main thread"),
    ):
        loop_mock.return_value.add_signal_handler = refuse_handler

        from taskq.worker.workgroup import run_forever

        await asyncio.wait_for(run_forever(Path("/tmp/fake_wg_signal_setup.toml")), timeout=5.0)

    assert pools, "the health pool was never opened, so this proves nothing"
    assert pools[0].closed is True, "the health pool outlived the refused startup"
    assert _health_pool_provider.close_calls == 1
    assert spawn_calls == 0, "a child was spawned before signal-handler setup succeeded"


@pytest.mark.asyncio
async def test_run_forever_releases_the_health_pool_when_the_readiness_log_fails(
    _health_pool_provider: HealthProviderDouble,
) -> None:
    """The readiness log fails after acquisition, and still releases the pool.

    ``workgroup.health_pool_ready`` is the first step after the health pool
    opens - it reads the pool's schema and auth mode, so a failing log
    processor exits right between the acquisition and the release. That exit
    is a runtime exit like any other: without the release, the pool and its
    credential provider outlive a supervisor that is already failing.
    """
    config = _make_health_enabled_config()
    config.supervisor.health_pg_credential_provider = _HEALTH_POOL_PROVIDER_REF
    pools: list[HealthPoolDouble] = []

    async def recording_create_pool(*args: Any, **kwargs: Any) -> HealthPoolDouble:
        pool = HealthPoolDouble()
        pools.append(pool)
        return pool

    def refuse_readiness(event: str, **fields: Any) -> None:
        if event == "workgroup.health_pool_ready":
            raise RuntimeError("the readiness log failed")

    spawn_calls = 0

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        nonlocal spawn_calls
        spawn_calls += 1
        return FakeProcess(returncode=None)

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("taskq.worker._supervisor_health_pool.asyncpg.create_pool", recording_create_pool),
        patch("taskq.worker.workgroup.logger") as logger_mock,
        pytest.raises(RuntimeError, match="the readiness log failed"),
    ):
        logger_mock.info.side_effect = refuse_readiness

        from taskq.worker.workgroup import run_forever

        await asyncio.wait_for(run_forever(Path("/tmp/fake_wg_readiness_log.toml")), timeout=5.0)

    assert pools, "the health pool was never opened, so this proves nothing"
    assert pools[0].closed is True, "the health pool outlived the failed readiness log"
    assert _health_pool_provider.close_calls == 1, (
        "the health provider outlived the failed readiness log"
    )
    assert spawn_calls == 0, "a child was spawned before the readiness log even succeeded"


@pytest.mark.asyncio
async def test_run_forever_survives_sighup_and_forwards_to_children() -> None:
    """SIGHUP is credential rotation, not a stop signal: the supervisor must
    survive it and forward it to every living child (each child's own
    hot-reload runs in the child). Without the handler, SIGHUP's default
    disposition terminates the supervisor and orphans every child.

    The children are also asserted still alive afterwards: a supervisor
    that "handled" SIGHUP by shutting down would pass a forwarding-only
    check while exactly orphaning the fleet.
    """
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1"), _make_spec(name="w2")],
    )

    procs: dict[str, FakeProcess] = {}
    both_spawned = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        label = args[args.index("--worker-label") + 1] if "--worker-label" in args else "unknown"
        proc = FakeProcess(returncode=None)
        procs[label] = proc
        if len(procs) == 2:
            both_spawned.set()
        return proc

    config_path = Path("/tmp/fake_sighup.toml")
    signal_handlers: dict[int, Any] = {}
    sighup_registered = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGHUP:
            sighup_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = capture_handler

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        try:
            await asyncio.wait_for(both_spawned.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not spawn both children within 5.0s")
        try:
            await asyncio.wait_for(sighup_registered.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail(
                "run_forever did not register its SIGHUP handler within 5.0s "
                "(the default disposition would orphan every child)"
            )

        # Invoke the captured handler the way the loop would on a real
        # SIGHUP. The forwarding runs as a detached task, so the wait
        # below polls for both children's deliveries on a short deadline
        # (the sends are synchronous once the task runs; a fixed sleep
        # would race the forwarding under load).
        signal_handlers[signal.SIGHUP]()

        async def _both_children_hup() -> None:
            while any(signal.SIGHUP not in p._signals for p in procs.values()):
                await asyncio.sleep(0.01)

        try:
            await asyncio.wait_for(_both_children_hup(), timeout=5.0)
        except TimeoutError:
            pytest.fail("the supervisor did not forward SIGHUP to every child within 5.0s")

        # The supervisor is still managing its children: it neither shut
        # down nor raised in response to the reload signal. A short settle
        # bounded by the test timeout: long enough for a wrong shutdown
        # path to flip the task done, short enough to keep the test fast.
        await asyncio.sleep(0.1)
        assert not task.done(), (
            "run_forever shut down in response to SIGHUP: the supervisor "
            "orphaned every child instead of forwarding the reload"
        )

        task.cancel()
        try:
            await asyncio.wait_for(task, timeout=5.0)
        except asyncio.CancelledError:
            pass  # Why: the cancellation the test itself requested, the clean outcome.
        except TimeoutError:
            pytest.fail("run_forever did not tear down within 5.0s of cancellation")

    for label, proc in procs.items():
        assert signal.SIGHUP in proc._signals, f"child {label!r} did not receive SIGHUP"


@pytest.mark.asyncio
async def test_forward_sighup_skips_dead_and_restarting_children() -> None:
    """Children mid-restart (process None) or already exited (reaped
    returncode) are skipped, not signalled: the replacement child spawns
    with current credentials anyway, and a signal into the race window
    would be wasted churn at best.

    The helper must also never raise on a child that exits between the
    liveness check and send_signal (ProcessLookupError suppressed), which
    the FakeProcess duck-type cannot produce; a raising helper here would
    surface as a loop-level unretrieved-exception warning in production.
    """
    from taskq.worker.workgroup import _forward_sighup_to_children

    alive = _make_child(_make_spec(name="alive"))
    alive.process = _proc(FakeProcess(returncode=None))
    dead = _make_child(_make_spec(name="dead"))
    dead.process = _proc(FakeProcess(returncode=0))
    absent = _make_child(_make_spec(name="absent"))
    absent.process = None

    await _forward_sighup_to_children({"alive": alive, "dead": dead, "absent": absent})

    alive_proc = cast("FakeProcess", alive.process)
    assert signal.SIGHUP in alive_proc._signals
    dead_proc = cast("FakeProcess", dead.process)
    assert dead_proc._signals == [], "an exited child must not be signalled"


@pytest.mark.asyncio
async def test_run_forever_force_update_warning() -> None:
    """A force_update_actor_config worker emits a warning at startup."""
    import structlog

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[
            WorkerSpec(
                name="w1",
                queues=["default"],
                force_update_actor_config=True,
            )
        ],
    )

    fake_proc = FakeProcess(returncode=None)
    spawned = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        spawned.set()
        return fake_proc

    config_path = Path("/tmp/fake_force.toml")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()

        from taskq.worker.workgroup import run_forever

        with structlog.testing.capture_logs() as captured:
            task = asyncio.create_task(run_forever(config_path))
            # The warning is emitted before the spawn loop, so the spawn
            # event implies it has been logged - no fixed sleep racing
            # startup.
            try:
                await asyncio.wait_for(spawned.wait(), timeout=5.0)
            except TimeoutError:
                pytest.fail("run_forever did not spawn its child within 5.0s")
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    warnings = [e for e in captured if e["event"] == "workgroup.force_update_actor_config_enabled"]
    assert warnings, "the force_update_actor_config warning was not emitted at startup"


@pytest.mark.asyncio
async def test_run_forever_spawn_failure_continues() -> None:
    """If _spawn_child fails, run_forever logs and continues."""
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1")],
    )

    call_count = 0
    first_attempt = asyncio.Event()

    async def failing_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        nonlocal call_count
        call_count += 1
        first_attempt.set()
        raise OSError("spawn failed")

    config_path = Path("/tmp/fake_spawn_fail.toml")
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=failing_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = capture_handler

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        # Event-driven waits on the spawn double and the handler-capture
        # double - a fixed window races startup under load (fewer than
        # one spawn attempt, handler missing) and fails the completion
        # assert below for a reason that has nothing to do with the
        # continue-on-failure behaviour under test.
        try:
            await asyncio.wait_for(first_attempt.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not attempt its first spawn within 5.0s")
        # The signal handlers are installed after the initial spawn loop,
        # so the spawn attempt alone does not yet prove the supervisor is
        # stoppable - wait for the registration the stop below drives.
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not register its SIGTERM handler within 5.0s")

        # Stop the supervisor the way an operator does: SIGTERM, then let
        # run_forever complete its own graceful shutdown - the same stop
        # shape test_run_forever_multiple_children_graceful_shutdown
        # drives. A bare task.cancel() aborts the supervisor mid-
        # _delay_then_respawn, whose asyncio.wait() does not cancel its
        # inner futures when the caller itself is cancelled: the backoff
        # sleep and the shutdown Event.wait went on running without the
        # supervisor, two tasks orphaned on the module loop. The signal
        # path is clean in every interleaving - shutting_down set either
        # skips the restart arm under the restart lock, or wins the
        # _delay_then_respawn race and cancels-and-awaits its own sleep
        # before the monitor's loop condition exits.
        signal_handlers[signal.SIGTERM]()
        try:
            await asyncio.wait_for(task, timeout=3.0)
        except TimeoutError:
            pytest.fail("run_forever did not complete graceful shutdown within 3.0s")

    assert call_count >= 1


async def test_spawn_failed_child_is_retried_by_liveness_monitor() -> None:
    """A child whose initial spawn failed must not stay dead.

    The liveness monitor retries never-spawned children under the same
    burst/backoff budget as exited ones - the worker's command line
    failing once (image pull retry, transient exec failure) must not
    mean the worker is absent until the whole supervisor restarts.
    """
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0, backoff_initial=0.01, backoff_max=0.02),
        workers=[_make_spec(name="w1")],
    )

    call_count = 0
    second_attempt = asyncio.Event()

    async def fail_then_succeed(*args: Any, **kwargs: Any) -> FakeProcess:
        nonlocal call_count
        call_count += 1
        if call_count >= 2:
            second_attempt.set()
            return FakeProcess(returncode=0)
        raise OSError("spawn failed")

    config_path = Path("/tmp/fake_spawn_retry.toml")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fail_then_succeed),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        try:
            await asyncio.wait_for(second_attempt.wait(), timeout=10.0)
        except TimeoutError:
            pytest.fail(
                "the liveness monitor never retried the failed spawn within 10s - "
                "the worker stays dead until supervisor restart"
            )
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    assert call_count == 2, f"expected exactly the initial attempt plus one retry, got {call_count}"


async def test_spawn_failure_exhausts_burst_budget_and_stops_retrying() -> None:
    """A permanently broken command line consumes the restart budget.

    Retry-under-budget is the fix's other half: without the burst limit
    applying to spawn failures, a child that can never start would
    retry forever at monitor-tick cadence.
    """
    import structlog

    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(
            shutdown_grace=1.0,
            backoff_initial=0.01,
            backoff_max=0.02,
            burst_limit=3,
            burst_window=60.0,
        ),
        workers=[_make_spec(name="w1")],
    )

    call_count = 0

    async def always_fail(*args: Any, **kwargs: Any) -> FakeProcess:
        nonlocal call_count
        call_count += 1
        raise OSError("spawn failed")

    config_path = Path("/tmp/fake_spawn_budget.toml")

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=always_fail),
        patch("asyncio.get_running_loop") as mock_loop,
        structlog.testing.capture_logs() as captured,
    ):
        mock_loop.return_value.add_signal_handler = MagicMock()

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        try:
            # Bounded wait on the budget-exhausted decision itself - the
            # event that proves the monitor stopped scheduling; when it
            # fires, the last budgeted attempt has already happened.
            # (time.monotonic, not the loop clock: asyncio.get_running_loop
            # is patched by this test's run_forever harness.)
            deadline = time.monotonic() + 15.0
            while not any(e.get("event") == "workgroup-burst-limit-exceeded" for e in captured):
                if time.monotonic() > deadline:
                    pytest.fail(
                        f"spawn failures never exhausted the burst budget within 15s "
                        f"(attempts={call_count})"
                    )
                await asyncio.sleep(0.01)
            # Hold the supervisor across further monitor ticks (0.5 s
            # cadence) so the exactly-once pin below observes repeats,
            # not just the first refusal: a monitor that re-decides a
            # given-up child every tick would flood the critical log at
            # ~2 Hz and keep consuming budget slots forever.
            await asyncio.sleep(1.2)
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    # Initial attempt + exactly burst_limit budgeted retries.
    assert call_count == 4, f"expected 1 initial + {3} budgeted attempts, got {call_count}"
    criticals = [e for e in captured if e.get("event") == "workgroup-burst-limit-exceeded"]
    assert len(criticals) == 1, (
        f"budget exhaustion must log the critical exactly once, got {len(criticals)} "
        f"across further monitor ticks - a per-tick re-decision is a "
        "critical-log flood"
    )


async def test_stream_pump_failure_is_logged_and_task_completes() -> None:
    """A failed output pump is loud and clean, not silently lost.

    The pump forwards the child's stdout/stderr - the supervisor's
    primary diagnostic surface. An unexpected read failure must surface
    as a warning (the child's output is lost from that point, which an
    operator must be able to see) and the task must complete without an
    unretrieved exception.
    """
    import structlog

    class _ExplodingReader:
        async def readuntil(self, separator: bytes) -> bytes:
            raise RuntimeError("transport exploded")

    with structlog.testing.capture_logs() as captured:
        pump = asyncio.create_task(_stream_output(_ExplodingReader(), "w1", "warning"))  # type: ignore[arg-type]  # Why: structural StreamReader double - readuntil is the only member _read_line touches.
        # red on the unguarded shape: this await raises RuntimeError and the
        # task's exception is never retrieved anywhere.
        await asyncio.wait_for(pump, timeout=5.0)

    failures = [e for e in captured if e.get("event") == "workgroup.stream_pump_failed"]
    assert failures, "the pump failure was silent - no workgroup.stream_pump_failed event"
    assert failures[0]["worker"] == "w1"
    assert failures[0]["error_class"] == "RuntimeError"


# ── Additional coverage: bad timestamp, kill timeout, graceful shutdown ─


# test_health_check_bad_timestamp was removed with the Python-side age
# computation: freshness is now computed by the PG server
# (last_seen_at > clock_timestamp() - $3::interval), so a malformed Python
# timestamp can no longer reach the verdict. The behavioral pin - a skewed
# supervisor must not flag a healthy child - lives in
# tests/test_workgroup_health_pg.py.


async def test_kill_child_timeout_then_sigkill() -> None:
    """_kill_child sends SIGTERM, then SIGKILL if wait times out."""
    child = _make_child()

    class _SlowProcess(FakeProcess):
        async def wait(self) -> int:
            if self._returncode is not None:
                return self._returncode
            await asyncio.sleep(100)
            return -9

    proc = _SlowProcess(returncode=None)
    child.process = _proc(proc)

    original_wait_for = asyncio.wait_for

    async def maybe_timeout(
        coro: Coroutine[Any, Any, object],
        timeout: float | None = None,  # noqa: ASYNC109 # Why: mirrors asyncio.wait_for signature for drop-in mock.
    ) -> object:
        if timeout == 5.0:
            coro.close()
            raise TimeoutError
        return await original_wait_for(coro, timeout=timeout)

    with patch("taskq.worker.workgroup.asyncio.wait_for", side_effect=maybe_timeout):
        await _kill_child(child)

    assert proc._killed


@pytest.mark.asyncio
async def test_run_forever_graceful_shutdown_via_signal() -> None:
    """run_forever shuts down gracefully when the signal handler fires."""
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0),
        workers=[_make_spec(name="w1")],
    )

    fake_proc = FakeProcess(returncode=None)

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        return fake_proc

    config_path = Path("/tmp/fake_graceful.toml")
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = capture_handler

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        # Event-driven startup wait - a fixed sleep races handler
        # registration under load (the SIGTERM() call below would
        # KeyError).
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not register its SIGTERM handler within 5.0s")

        # Trigger the signal handler to set shutting_down
        signal_handlers[signal.SIGTERM]()

        # Let the graceful shutdown proceed - with no manual returncode:
        # the forwarded SIGTERM is what stops the child, and the final
        # assert verifies it. (Setting _returncode by hand would
        # deterministically suppress the SIGTERM forwarding and make the
        # final assert vacuous: `returncode is not None` would always be
        # true because the test had just set it.)
        try:
            await asyncio.wait_for(task, timeout=3.0)
        except TimeoutError:
            pytest.fail("run_forever did not complete graceful shutdown within 3.0s")

    # Process received SIGTERM during graceful shutdown
    assert signal.SIGTERM in fake_proc._signals, (
        "the supervisor did not forward SIGTERM to the child"
    )


# The health-pool lifecycle double the run_forever tests drive (its
# blocked-close and below-floor hooks are what they vary).
_FakeHealthPool = HealthPoolDouble


# ── Bounded health-pool close at supervisor shutdown ────────────────────
#
# run_forever closed its health-check pool with a bare
# ``await pg_pool.close()`` - a dead PG can block that indefinitely,
# wedging the supervisor between "shutdown_begin" and "shutdown_complete".
# These tests pin the bounded-close discipline (asyncio.wait_for +
# terminate on timeout) applied via ``close_pool_bounded``; the shrink
# seam is the same module-global monkeypatch convention as
# tests/test_worker_deps_teardown.py.


def _make_health_enabled_config() -> WorkgroupConfig:
    """Config with one health-checked worker so run_forever builds a pool.

    health_pg_dsn is set explicitly so run_forever skips
    WorkerSettings.load() and never touches the environment.
    """
    return WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(
            shutdown_grace=1.0,
            health_pg_dsn="postgresql://fake:fake@fake:5432/fake",
        ),
        workers=[
            WorkerSpec(
                name="w1",
                queues=["default"],
                poll_interval=0.1,
                max_concurrency=2,
                health=WorkerHealthConfig(
                    enabled=True,
                    check_interval=0.05,
                    startup_grace=0.0,
                ),
            )
        ],
    )


def _install_run_forever_patches(
    config: WorkgroupConfig,
    fake_proc: FakeProcess,
    fake_pool: _FakeHealthPool,
    signal_handlers: dict[int, Any],
) -> tuple[contextlib.ExitStack, asyncio.Event, asyncio.Event]:
    """Wire the standard run_forever stub patches.

    Returns the exit stack plus the two startup observables:
    ``sigterm_registered`` fires at the exact point run_forever registers
    its SIGTERM handler, and ``health_pool_created`` when
    asyncpg.create_pool returns the fake pool - the points a test about
    to trigger shutdown must wait for. The fixed 0.2s sleep this
    replaces raced startup under load: the SIGTERM() call would
    KeyError on an unregistered handler, and a shutdown before pool
    creation would skip the close path entirely and fail the pool
    asserts for the wrong reason.
    """

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        return fake_proc

    sigterm_registered = asyncio.Event()
    health_pool_created = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    def _create_pool(*args: object, **kwargs: object) -> _FakeHealthPool:
        health_pool_created.set()
        return fake_pool

    patches = contextlib.ExitStack()
    patches.enter_context(
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config)
    )
    patches.enter_context(patch("asyncio.create_subprocess_exec", side_effect=fake_exec))
    loop_mock = patches.enter_context(patch("asyncio.get_running_loop"))
    loop_mock.return_value.add_signal_handler = capture_handler
    pool_mock = patches.enter_context(
        patch("taskq.worker.workgroup.asyncpg.create_pool", new_callable=AsyncMock)
    )
    pool_mock.side_effect = _create_pool
    health_mock = patches.enter_context(
        patch("taskq.worker.workgroup._child_health_check", new_callable=AsyncMock)
    )
    health_mock.return_value = True
    return patches, sigterm_registered, health_pool_created


async def _wait_for_run_forever_startup(
    sigterm_registered: asyncio.Event,
    health_pool_created: asyncio.Event,
    *,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: repo wait_for_* idiom (see taskq.testing.assertions) - a deadline parameter, not an asyncio.timeout scope.
) -> None:
    """Bounded, named waits on the two run_forever startup observables."""
    for event, what in (
        (sigterm_registered, "register its SIGTERM handler"),
        (health_pool_created, "create the health-check pool"),
    ):
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
        except TimeoutError:
            pytest.fail(f"run_forever did not {what} within {timeout}s")


@pytest.mark.asyncio
async def test_run_forever_terminates_hung_health_pool_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung pg_pool.close() during supervisor shutdown (dead PG) is
    terminated after the bounded timeout so run_forever completes."""
    import taskq.worker._supervisor_health_pool as health_pool_mod

    monkeypatch.setattr(health_pool_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    fake_proc = FakeProcess(returncode=None)
    fake_pool = _FakeHealthPool()
    fake_pool.close_wait.clear()  # close() blocks forever from now on
    signal_handlers: dict[int, Any] = {}

    patches, sigterm_registered, health_pool_created = _install_run_forever_patches(
        _make_health_enabled_config(), fake_proc, fake_pool, signal_handlers
    )
    with patches:
        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_bounded_pool.toml")))
        await _wait_for_run_forever_startup(sigterm_registered, health_pool_created)

        signal_handlers[signal.SIGTERM]()
        # Why wait_for: unguarded, shutdown awaits pg_pool.close() unbounded,
        # so the red state would hang forever instead of failing fast.
        await asyncio.wait_for(task, timeout=5)

    assert fake_pool.terminated is True
    assert fake_pool.close_calls == 1


@pytest.mark.asyncio
async def test_run_forever_fast_health_pool_close_not_terminated() -> None:
    """Healthy pool close at supervisor shutdown: closed once, never
    terminated. A no-regression pin."""
    fake_proc = FakeProcess(returncode=None)
    fake_pool = _FakeHealthPool()
    signal_handlers: dict[int, Any] = {}

    patches, sigterm_registered, health_pool_created = _install_run_forever_patches(
        _make_health_enabled_config(), fake_proc, fake_pool, signal_handlers
    )
    with patches, structlog.testing.capture_logs() as captured:
        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_fast_pool.toml")))
        await _wait_for_run_forever_startup(sigterm_registered, health_pool_created)

        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=5)

    assert fake_pool.closed is True
    assert fake_pool.close_calls == 1
    assert fake_pool.terminated is False
    ready = next(e for e in captured if e["event"] == "workgroup.health_pool_ready")
    assert ready["provider_backed"] is False


@pytest.mark.asyncio
async def test_run_forever_closes_the_health_pool_when_cancelled() -> None:
    """Cancellation stops the child and closes the supervisor's health pool.

    ``asyncio.run`` cancels the supervisor coroutine when the process is
    interrupted; skipping the close leaves the pool and its sockets open for
    as long as the interpreter lives.
    """
    fake_proc = FakeProcess(returncode=None)
    fake_pool = _FakeHealthPool()
    signal_handlers: dict[int, Any] = {}

    patches, sigterm_registered, health_pool_created = _install_run_forever_patches(
        _make_health_enabled_config(), fake_proc, fake_pool, signal_handlers
    )
    with patches:
        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_cancel_pool.toml")))
        await _wait_for_run_forever_startup(sigterm_registered, health_pool_created)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert fake_pool.closed is True, (
        "the health pool was never closed on the cancellation exit: the pool "
        "and its sockets outlive the cancelled supervisor"
    )
    assert fake_pool.close_calls == 1
    assert signal.SIGTERM in fake_proc._signals, (
        "cancellation orphaned the supervised child: "
        f"returncode={fake_proc.returncode}, signals={fake_proc._signals}"
    )


@pytest.mark.asyncio
async def test_run_forever_cancellation_reaps_a_pending_respawn() -> None:
    """Cancelling the supervisor cannot leave a delayed child spawn behind."""
    config = _make_health_enabled_config()
    config.supervisor.backoff_initial = 60.0
    fake_proc = FakeProcess(returncode=1)
    fake_pool = _FakeHealthPool()
    signal_handlers: dict[int, Any] = {}
    exec_calls = 0
    respawn_started = asyncio.Event()
    respawn_tasks: list[asyncio.Task[None] | None] = []

    import taskq.worker.workgroup as workgroup_mod

    real_start_respawn = workgroup_mod._start_respawn

    def record_respawn(
        child: _ChildState,
        delay: float,
        actors: str,
        wg_instance: UUID,
        shutting_down: asyncio.Event,
    ) -> None:
        real_start_respawn(child, delay, actors, wg_instance, shutting_down)
        respawn_tasks.append(child.respawn_task)
        respawn_started.set()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        nonlocal exec_calls
        exec_calls += 1
        return fake_proc

    patches, sigterm_registered, health_pool_created = _install_run_forever_patches(
        config, fake_proc, fake_pool, signal_handlers
    )
    patches.enter_context(patch("asyncio.create_subprocess_exec", side_effect=fake_exec))
    patches.enter_context(
        patch("taskq.worker.workgroup._start_respawn", side_effect=record_respawn)
    )
    with patches:
        task = asyncio.create_task(workgroup_mod.run_forever(Path("/tmp/fake_wg_respawn.toml")))
        await _wait_for_run_forever_startup(sigterm_registered, health_pool_created)
        await asyncio.wait_for(respawn_started.wait(), timeout=5.0)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert exec_calls == 1, "a respawn escaped supervisor cancellation"
    assert len(respawn_tasks) == 1
    assert respawn_tasks[0] is not None and respawn_tasks[0].done()


@pytest.mark.asyncio
async def test_run_forever_bounds_the_health_capability_probe_and_closes_the_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wedged startup probe refuses boot and releases the fresh pool.

    The probe runs before the supervisor's ordinary shutdown lifecycle exists,
    so its own timeout and refusal-path close are the only things that can keep
    a dead server from parking startup with the pool's sockets left open.
    """
    import taskq.worker._supervisor_health_pool as health_pool_mod

    monkeypatch.setattr(health_pool_mod, "_HEALTH_POOL_COMMAND_TIMEOUT_SECS", 0.05)
    fake_proc = FakeProcess(returncode=None)
    fake_pool = _FakeHealthPool()
    signal_handlers: dict[int, Any] = {}

    async def hanging_probe(*args: Any, **kwargs: Any) -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(health_pool_mod, "probe_pg_capabilities", hanging_probe)
    patches, _sigterm_registered, _health_pool_created = _install_run_forever_patches(
        _make_health_enabled_config(), fake_proc, fake_pool, signal_handlers
    )
    from taskq.worker.workgroup import run_forever

    with (
        patches,
        structlog.testing.capture_logs() as captured,
        pytest.raises(SystemExit) as refusal,
    ):
        await asyncio.wait_for(
            run_forever(Path("/tmp/fake_wg_hung_capability_probe.toml")),
            timeout=1,
        )

    assert refusal.value.code == 1
    failure = next(event for event in captured if event["event"] == "workgroup.health_pool_failed")
    assert "0.05s" in failure["error"]
    assert fake_pool.closed is True
    assert fake_pool.close_calls == 1
    assert fake_pool.terminated is False


@pytest.mark.asyncio
async def test_run_forever_closes_the_health_pool_on_a_below_floor_refusal() -> None:
    """The non-timeout refusal arm releases the pool before exiting too."""
    import taskq.worker.workgroup as workgroup_mod
    from tests._pg_capability_stub import SUITE_PG_SERVER_VERSION_NUM

    fake_proc = FakeProcess(returncode=None)
    fake_pool = _FakeHealthPool(server_version_num=SUITE_PG_SERVER_VERSION_NUM - 1)
    signal_handlers: dict[int, Any] = {}
    patches, _sigterm_registered, _health_pool_created = _install_run_forever_patches(
        _make_health_enabled_config(), fake_proc, fake_pool, signal_handlers
    )
    with patches, pytest.raises(SystemExit) as refusal:
        await asyncio.wait_for(
            workgroup_mod.run_forever(Path("/tmp/fake_wg_below_floor_capability_probe.toml")),
            timeout=1,
        )

    assert refusal.value.code == 1
    assert fake_pool.closed is True
    assert fake_pool.close_calls == 1
    assert fake_pool.terminated is False


@pytest.mark.asyncio
@pytest.mark.parametrize("error_kind", ["dotenvmodel", "pydantic"])
async def test_run_forever_health_pool_failure_scrubs_validation_and_coercion_inputs(
    monkeypatch: pytest.MonkeyPatch,
    error_kind: str,
) -> None:
    """``workgroup.health_pool_failed`` logs input-free diagnostics via
    ``safe_exception_message`` for both dotenvmodel coercion errors (whose raw
    text echoes the rejected value on both ``Value:`` and ``Error:`` lines) and
    Pydantic validation errors (which embed ``input_value=...``)."""
    from dotenvmodel import TypeCoercionError
    from pydantic import BaseModel

    import taskq.worker.workgroup as workgroup_mod

    canary = "super-secret-canary-value-991"

    if error_kind == "dotenvmodel":
        exc: Exception = TypeCoercionError(
            field_name="pool_min_size",
            value=canary,
            error_msg=f"invalid literal for int() with base 10: {canary!r}",
            field_type=int,
            env_var_name="TASKQ_POOL_MIN_SIZE",
        )
        assert str(exc).count(canary) >= 2
        expected_tokens = ("TypeCoercionError", "TASKQ_POOL_MIN_SIZE")
    else:

        class _ProbeConfig(BaseModel):
            pool_min_size: int

        with pytest.raises(Exception) as pydantic_refused:
            _ProbeConfig.model_validate({"pool_min_size": canary})
        exc = pydantic_refused.value
        assert canary in str(exc)
        expected_tokens = ("_ProbeConfig", "pool_min_size")

    async def failing_open_health_pool(**kwargs: Any) -> Any:
        raise exc

    fake_proc = FakeProcess(returncode=None)
    fake_pool = _FakeHealthPool()
    signal_handlers: dict[int, Any] = {}
    patches, _sigterm_registered, _health_pool_created = _install_run_forever_patches(
        _make_health_enabled_config(), fake_proc, fake_pool, signal_handlers
    )
    monkeypatch.setattr(workgroup_mod, "open_supervisor_health_pool", failing_open_health_pool)

    with (
        patches,
        structlog.testing.capture_logs() as captured,
        pytest.raises(SystemExit) as refusal,
    ):
        await asyncio.wait_for(
            workgroup_mod.run_forever(Path("/tmp/fake_wg_health_pool_redaction.toml")),
            timeout=1,
        )

    assert refusal.value.code == 1
    failure = next(event for event in captured if event["event"] == "workgroup.health_pool_failed")
    logged_error = str(failure["error"])
    assert canary not in logged_error
    assert "Value:" not in logged_error
    assert "input_value" not in logged_error
    for token in expected_tokens:
        assert token in logged_error


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("configured_tls", "env_tls"),
    [(True, None), (None, "true"), (False, "true")],
    ids=["endpoint-override", "environment-fallback", "explicit-endpoint-disable"],
)
async def test_run_forever_health_pool_carries_the_tls_mode_of_its_endpoint(
    monkeypatch: pytest.MonkeyPatch,
    configured_tls: bool | None,
    env_tls: str | None,
) -> None:
    """An explicit health DSN takes its endpoint override, then the global env.

    The supervisor still does not load all of ``WorkerSettings`` for an
    explicit health DSN. It resolves just ``TASKQ_PG_DIRECT_TLS`` when the
    TOML endpoint has no override, so the health pool cannot silently split
    from the workers' TLS mode.
    """
    config = _make_health_enabled_config()
    # An endpoint-level disable must also work when the global mode could not
    # dial this endpoint: validation belongs to the effective override, not
    # the environment value it replaces.
    sslmode = "" if configured_tls is False and env_tls == "true" else "?sslmode=require"
    config.supervisor.health_pg_dsn = f"postgresql://fake:fake@fake:5432/fake{sslmode}"
    config.supervisor.health_pg_direct_tls = configured_tls
    if env_tls is not None:
        monkeypatch.setenv("TASKQ_PG_DIRECT_TLS", env_tls)

    fake_proc = FakeProcess(returncode=None)
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()
    health_pool_created = asyncio.Event()
    captured: dict[str, Any] = {}

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        return fake_proc

    async def capturing_create_pool(*args: Any, **kwargs: Any) -> _FakeHealthPool:
        captured.update(kwargs)
        health_pool_created.set()
        return _FakeHealthPool()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as loop_mock,
        patch("taskq.worker.workgroup._child_health_check", new_callable=AsyncMock) as health_mock,
        patch("taskq.worker.workgroup.asyncpg.create_pool", new=capturing_create_pool),
    ):
        loop_mock.return_value.add_signal_handler = capture_handler
        health_mock.return_value = True

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_health_tls.toml")))
        await _wait_for_run_forever_startup(sigterm_registered, health_pool_created)
        signal_handlers[signal.SIGTERM]()
        await asyncio.wait_for(task, timeout=5)

    expected_tls = configured_tls if configured_tls is not None else env_tls == "true"
    if expected_tls:
        assert captured["direct_tls"] is True
    else:
        assert "direct_tls" not in captured
    assert captured["init_size"] == 1
    assert captured["command_timeout"] == 5.0, (
        "the supervisor's health queries need the same per-statement bound as the other CLI pools"
    )
    # 'auto' on a static-DSN pool: one warm connection kept as the floor so a
    # quiet health pool never drains to zero between probes.
    assert captured["min_size"] == 1


@pytest.mark.asyncio
async def test_run_forever_liveness_restarts_crashed_child() -> None:
    """Liveness monitor detects a crashed child and restarts it."""
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=1.0, backoff_initial=0.01, backoff_max=0.05),
        workers=[_make_spec(name="w1")],
    )

    procs: list[FakeProcess] = []
    restarted = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        proc = FakeProcess(returncode=None)
        procs.append(proc)
        if len(procs) >= 2:
            restarted.set()
        return proc

    config_path = Path("/tmp/fake_restart.toml")
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
    ):
        mock_loop.return_value.add_signal_handler = capture_handler

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(config_path))
        # run_forever registers handlers after the initial spawn loop, so
        # this wait also guarantees procs[0] below exists - the fixed
        # 0.2s sleep it replaced could IndexError under startup
        # starvation.
        try:
            await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("run_forever did not spawn its child and register handlers within 5.0s")

        # First proc crashes
        procs[0]._returncode = 1
        # Bounded wait for the liveness monitor (0.5s poll) to detect the
        # crash and spawn a replacement - the event fires at the
        # observable's flip (the second fake_exec call), replacing the
        # 30x0.1s poll loop.
        try:
            await asyncio.wait_for(restarted.wait(), timeout=5.0)
        except TimeoutError:
            pytest.fail("the liveness monitor did not restart the crashed child within 5.0s")

        assert len(procs) >= 2

        # Trigger graceful shutdown. No manual returncode poking: the
        # replacement is alive, so the supervisor's forwarded SIGTERM is
        # what stops it (FakeProcess sets returncode on SIGTERM).
        signal_handlers[signal.SIGTERM]()
        try:
            await asyncio.wait_for(task, timeout=3.0)
        except TimeoutError:
            pytest.fail("run_forever did not complete graceful shutdown within 3.0s")


# ── active respawn guard: one crash, one budget slot ───────────────────


@pytest.mark.asyncio
async def test_active_respawn_backoff_costs_one_budget_slot_per_crash() -> None:
    """One crash costs one restart budget slot, not one per monitor tick.

    After a child exits, its process slot stays ``None`` for the whole
    backoff sleep, so every 0.5 s liveness tick re-enters the
    spawn-failure arm while the respawn task is still in flight. Without
    the active-respawn guard in ``_schedule_restart``, each of those
    ticks consumes an extra burst slot, multiplies backoff, and logs a
    spurious ``workgroup.restart_scheduled`` with ``reason="spawn_failed"``,
    which under longer backoffs or tighter burst limits prematurely
    exhausts ``burst_limit`` and latches ``gave_up``.
    """
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        # Backoff spanning several 0.5 s monitor ticks: the respawn task
        # is provably active while the ticks re-enter the spawn-failure
        # arm. burst_limit stays at its default of 10.
        supervisor=SupervisorConfig(shutdown_grace=1.0, backoff_initial=1.5, backoff_max=1.5),
        workers=[_make_spec(name="w1")],
    )

    procs: list[FakeProcess] = []

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        proc = FakeProcess(returncode=None)
        procs.append(proc)
        return proc

    config_path = Path("/tmp/fake_respawn_guard.toml")
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    real_loop = asyncio.get_running_loop()

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
        structlog.testing.capture_logs() as captured,
    ):
        mock_loop.return_value.add_signal_handler = capture_handler
        # The condition-wait helper reads the running loop's monotonic clock;
        # wire the double to the real one so its deadline is a real instant.
        mock_loop.return_value.time = real_loop.time

        from taskq.worker.workgroup import run_forever

        def restart_events() -> list[EventDict]:
            return [e for e in captured if e["event"] == "workgroup.restart_scheduled"]

        def spawn_failures() -> list[EventDict]:
            return [e for e in restart_events() if e.get("reason") == "spawn_failed"]

        task = asyncio.create_task(run_forever(config_path))
        try:
            try:
                await asyncio.wait_for(sigterm_registered.wait(), timeout=5.0)
            except TimeoutError:
                pytest.fail("run_forever did not spawn its child and register handlers within 5.0s")

            # First real crash. Backoff holds the respawn task active for
            # 1.5 s, so the monitor below ticks through it at least twice.
            procs[0]._returncode = 1
            await wait_for_condition(
                lambda: len(restart_events()) >= 1,
                description="the liveness monitor to schedule the crashed child's restart",
            )

            # The replacement spawns once the backoff completes, and the
            # ticks spent inside the backoff window stayed in the guard:
            # one schedule, no synthetic spawn_failed, no burst critical.
            await wait_for_condition(
                lambda: len(procs) >= 2,
                description="the delayed replacement to spawn after backoff",
            )
            assert len(restart_events()) == 1, (
                "one crash must emit exactly one workgroup.restart_scheduled"
            )
            assert not spawn_failures(), (
                "monitor ticks during an active respawn must not schedule spawn_failed restarts"
            )
            assert not any(e["event"] == "workgroup-burst-limit-exceeded" for e in captured), (
                "a single normal restart backoff must not exhaust the burst budget"
            )

            # A later real crash receives the next budgeted restart: the
            # budget was not consumed and gave_up never latched (a
            # given-up child is skipped by the monitor entirely).
            procs[1]._returncode = 1
            await wait_for_condition(
                lambda: len(restart_events()) >= 2,
                description="the second crash to receive its budgeted restart",
            )
            await wait_for_condition(
                lambda: len(procs) >= 3,
                description="the second crash's replacement to spawn",
            )
            assert len(restart_events()) == 2, (
                "two crashes must emit exactly two workgroup.restart_scheduled events"
            )
            assert all(e.get("reason") == "child_exit" for e in restart_events())
        finally:
            signal_handlers[signal.SIGTERM]()
            try:
                await asyncio.wait_for(task, timeout=3.0)
            except TimeoutError:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task


# ── child-exit events carry the workgroup's identity ───────────────────
#
# `_handle_child_exit` received `actors` and `wg_instance` and dropped
# both from every event it logs. `workgroup.start` logs them once at
# startup, but the events that matter operationally - a child exiting and
# the critical burst-limit trip - carried only the worker name, so they
# could not be correlated back to the workgroup instance that owns them.


@pytest.mark.asyncio
async def test_child_exit_events_carry_workgroup_identity() -> None:
    """Both the exit event and the CRITICAL burst-limit event identify the
    workgroup instance and its actor set."""
    import structlog

    scfg = SupervisorConfig(
        backoff_initial=0.01,
        backoff_max=0.1,
        backoff_factor=2.0,
        burst_limit=1,
        burst_window=60.0,
    )
    child = _make_child()
    child.backoff = 0.01
    shutting_down = asyncio.Event()
    wg_instance = UUID(int=7)

    with structlog.testing.capture_logs() as captured:
        child.process = _proc(FakeProcess(returncode=1))
        await _handle_child_exit(child, "billing,email", wg_instance, scfg, shutting_down)
        child.process = _proc(FakeProcess(returncode=1))
        await _handle_child_exit(child, "billing,email", wg_instance, scfg, shutting_down)

    exits = [e for e in captured if e["event"] == "workgroup-child-exit"]
    assert exits, "no workgroup-child-exit event captured"
    assert all(e["instance_id"] == str(wg_instance) for e in exits)
    assert all(e["actors"] == "billing,email" for e in exits)

    burst = [e for e in captured if e["event"] == "workgroup-burst-limit-exceeded"]
    assert len(burst) == 1
    assert burst[0]["instance_id"] == str(wg_instance)
    assert burst[0]["actors"] == "billing,email"


# ── Health-check query bound ────────────────────────────────────────────
#
# `_child_health_check` bounded only the pool acquire (2.0 s); the
# fetchrow itself had no deadline. A server that accepts the query and
# never answers parked the health loop inside the child's `restart_lock`
# - and because both the liveness monitor and the shutdown path acquire
# the same locks sequentially, one black-holed query froze restart
# scheduling for every child and wedged the supervisor's SIGTERM
# forwarding. The fix is a client-side deadline on the query itself: per
# `taskq.worker._transient`, a client-side TimeoutError is a transient
# PG error, so it must land in the existing consecutive-failure
# accounting (healthy side until `consecutive_failure_limit`) - a
# black-holed DB is not the child's fault.


class _BlackHoleConn:
    """Fake connection that answers every health query except one label's.

    The hung label models a server that accepts the query and never
    answers: fetchrow awaits an event nothing will set, recording its
    own cancellation so tests can pin that the bound check CANCELS the
    black-holed query rather than abandoning it (abandonment would hold
    the pool connection forever).
    """

    def __init__(self, hang_label: str) -> None:
        self._hang_label = hang_label
        self._never = asyncio.Event()
        self.hang_entered = asyncio.Event()
        self.hang_cancelled = asyncio.Event()
        self.answered = asyncio.Event()

    def get_server_version(self) -> object:
        # The pool's open-time capability probe reads startup metadata, as a
        # real connection answers it; only the health query is black-holed.
        return server_version_metadata()

    async def fetchrow(self, sql: str, *args: object) -> dict[str, Any] | None:
        if args[1] == self._hang_label:
            self.hang_entered.set()
            try:
                await self._never.wait()
            except asyncio.CancelledError:
                self.hang_cancelled.set()
                raise
            raise AssertionError("unreachable: the hang gate is never set")
        assert "AS fresh" in sql, (
            f"_BlackHoleConn models the worker health-check statement only; got {sql[:120]!r}"
        )
        self.answered.set()
        return {"pid": 12345, "fresh": True, "age_s": 1.0}


class _BlackHolePool:
    """Fake asyncpg.Pool yielding a :class:`_BlackHoleConn`; close is clean."""

    def __init__(self, hang_label: str) -> None:
        self.conn = _BlackHoleConn(hang_label)

    @contextlib.asynccontextmanager
    async def acquire(self, *, timeout: float | None = None):  # noqa: ASYNC109 # Why: mirrors asyncpg.Pool.acquire signature for drop-in compatibility, same as _FakePool above.
        yield self.conn

    async def close(self) -> None:
        return None

    def terminate(self) -> None:
        return None


async def test_health_check_query_timeout_counts_as_transient_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A black-holed health query is bounded and errs on the healthy side.

    RED unguarded: the fetchrow had no client-side deadline, so the check
    (and the restart_lock its caller holds) parked forever - bounded
    only by TCP keepalives, minutes out. The timeout must land in the
    same transient accounting as any other query failure: logged,
    health_failures incremented, verdict healthy below the limit.
    """
    import taskq.worker.workgroup as workgroup_mod

    # Why raising=False: the red run must fail on the missing bound
    # itself (the outer wait_for timing out), not on an AttributeError
    # for the constant the fix introduces.
    monkeypatch.setattr(workgroup_mod, "_HEALTH_QUERY_TIMEOUT_SECS", 0.05, raising=False)
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=None))
    pool = _BlackHolePool(hang_label="test_worker")
    cfg = WorkerHealthConfig(enabled=True, consecutive_failure_limit=3)

    # Why the outer wait_for: the red state hangs, and a hung test
    # proves nothing - it must fail fast instead.
    result = await asyncio.wait_for(
        _child_health_check(child, pool, "taskq", cfg, UUID(int=1)), timeout=1.0
    )

    assert result is True  # transient: errs on the side of healthy
    assert child.health_failures == 1
    assert pool.conn.hang_cancelled.is_set(), "the bound check must cancel the hung query"


async def test_health_check_query_timeout_at_limit_declares_unhealthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Consecutive timeouts cross consecutive_failure_limit: the check
    returns False - the existing policy that a persistently failing DB
    must not mask hung workers applies to black-holed queries too, so
    the timeout cannot be classified as always-healthy."""
    import taskq.worker.workgroup as workgroup_mod

    monkeypatch.setattr(
        workgroup_mod, "_HEALTH_QUERY_TIMEOUT_SECS", 0.05, raising=False
    )  # Why raising=False: same red-honesty seam as the first test in this section.
    child = _make_child()
    child.process = _proc(FakeProcess(returncode=None))
    child.health_failures = 2
    pool = _BlackHolePool(hang_label="test_worker")
    cfg = WorkerHealthConfig(enabled=True, consecutive_failure_limit=3)

    result = await asyncio.wait_for(
        _child_health_check(child, pool, "taskq", cfg, UUID(int=1)), timeout=1.0
    )

    assert result is False
    assert child.health_failures == 3


async def test_run_forever_black_holed_health_query_does_not_stall_the_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One black-holed health query must not stall the other children's
    checks nor wedge shutdown.

    The health loop walks children sequentially while holding each
    child's restart_lock across its check, and the shutdown path
    acquires the same locks to forward SIGTERM - unguarded, one
    never-answered fetchrow froze health checks for every child and the
    supervisor's graceful shutdown with it.
    """
    import taskq.worker.workgroup as workgroup_mod

    monkeypatch.setattr(
        workgroup_mod, "_HEALTH_QUERY_TIMEOUT_SECS", 0.05, raising=False
    )  # Why raising=False: same red-honesty seam as the first test in this section.
    config = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(
            shutdown_grace=1.0,
            health_pg_dsn="postgresql://fake:fake@fake:5432/fake",
        ),
        workers=[
            WorkerSpec(
                name=name,
                queues=["default"],
                poll_interval=0.1,
                max_concurrency=2,
                health=WorkerHealthConfig(
                    enabled=True,
                    check_interval=0.05,
                    startup_grace=0.0,
                ),
            )
            for name in ("w1", "w2")
        ],
    )

    procs: list[FakeProcess] = []
    both_spawned = asyncio.Event()
    black_hole = _BlackHolePool(hang_label="w1")
    signal_handlers: dict[int, Any] = {}
    sigterm_registered = asyncio.Event()
    health_pool_created = asyncio.Event()

    async def fake_exec(*args: Any, **kwargs: Any) -> FakeProcess:
        proc = FakeProcess(returncode=None)
        procs.append(proc)
        if len(procs) == 2:
            both_spawned.set()
        return proc

    def capture_handler(sig: int, handler: Any) -> None:
        signal_handlers[sig] = handler
        if sig == signal.SIGTERM:
            sigterm_registered.set()

    def _create_pool(*args: object, **kwargs: object) -> _BlackHolePool:
        health_pool_created.set()
        return black_hole

    with (
        patch("taskq.worker.workgroup.load_workgroup_config", return_value=config),
        patch("asyncio.create_subprocess_exec", side_effect=fake_exec),
        patch("asyncio.get_running_loop") as mock_loop,
        patch("taskq.worker.workgroup.asyncpg.create_pool", new_callable=AsyncMock) as pool_mock,
    ):
        # Why _child_health_check is not patched here (unlike the other
        # run_forever health tests): the behaviour under test lives
        # inside it - the real check against a pool that never answers.
        mock_loop.return_value.add_signal_handler = capture_handler
        pool_mock.side_effect = _create_pool

        from taskq.worker.workgroup import run_forever

        task = asyncio.create_task(run_forever(Path("/tmp/fake_wg_black_hole.toml")))
        try:
            for event, what in (
                (both_spawned, "spawn both children"),
                (sigterm_registered, "register its SIGTERM handler"),
                (health_pool_created, "create the health-check pool"),
                (black_hole.conn.hang_entered, "enter the black-holed w1 query"),
            ):
                try:
                    await asyncio.wait_for(event.wait(), timeout=5.0)
                except TimeoutError:
                    pytest.fail(f"run_forever did not {what} within 5.0s")

            # The headline symptom: while w1's query is parked, w2's
            # check must still complete - unguarded the sequential loop
            # never reached w2 and this bounded wait fails by name.
            try:
                await asyncio.wait_for(black_hole.conn.answered.wait(), timeout=2.0)
            except TimeoutError:
                pytest.fail(
                    "the black-holed w1 query stalled health checks for w2 - "
                    "the sequential loop never moved past it"
                )

            signal_handlers[signal.SIGTERM]()
            try:
                await asyncio.wait_for(task, timeout=3.0)
            except TimeoutError:
                pytest.fail(
                    "run_forever did not complete graceful shutdown within 3.0s - "
                    "the hung health query wedged the supervisor behind the "
                    "child's restart_lock"
                )
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    # w1's first check timed out before w2 was ever answered (the loop is
    # sequential), so the cancellation pin is deterministic here.
    assert black_hole.conn.hang_cancelled.is_set(), "the bound check never cancelled the hung query"
    for proc in procs:
        assert signal.SIGTERM in proc._signals, "a child never received the forwarded SIGTERM"


def test_health_query_timeout_constant_is_the_documented_default() -> None:
    """Pin the documented default for _HEALTH_QUERY_TIMEOUT_SECS.

    Every health-query-bound behaviour test monkeypatches the constant (raising=False),
    so none of them would notice a silent default change - 2.0 -> 30.0
    would pass CI while multiplying the worst-case health-check stall
    fifteenfold. The docstring documents 2.0 (consistent with the
    neighboring pool-acquire bound); this pin makes changing it a
    deliberate, review-visible act instead of a constant edit nobody
    fails on.
    """
    import taskq.worker.workgroup as workgroup_mod

    assert workgroup_mod._HEALTH_QUERY_TIMEOUT_SECS == 2.0


# ── Actor registry reachability at config load ──────────────────────


def _write_actors_module(tmp_path: Path, module_name: str, body: str) -> None:
    """Write an importable actors module under tmp_path and put it on sys.path."""
    (tmp_path / f"{module_name}.py").write_text(textwrap.dedent(body))
    if str(tmp_path) not in sys.path:
        sys.path.insert(0, str(tmp_path))


def test_actor_queue_no_child_consumes_warns_loudly_and_still_loads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An actor on a queue no child consumes warns loudly; the load still succeeds.

    A workgroup is never the whole fleet. Another workgroup, another
    deployment, or a worker started by hand may consume that queue, so this
    supervisor cannot prove the queue is stranded -- only that *it* does not
    serve it. Refusing here would stop a set of children that can do real
    work over a condition the process cannot actually decide, so the
    governing rule is that a worker able to do work never fails to start.

    Diagnosability then rests entirely on the log line, which is why it must
    be loud and must name both the actor and the queue: without it, jobs for
    that actor enqueue successfully and pend forever with no signal anywhere.
    Refusal stays reserved for structural drift in stored configuration.
    """
    import structlog

    monkeypatch.chdir(tmp_path)
    _write_actors_module(
        tmp_path,
        "wg_actors_stranded",
        """
        from pydantic import BaseModel
        from taskq.actor import actor

        class Payload(BaseModel):
            pass

        @actor(queue="cron")
        async def cron_job(payload: Payload) -> None:
            pass

        @actor(queue="default")
        async def default_job(payload: Payload) -> None:
            pass

        registry = {"cron_job": cron_job, "default_job": default_job}
        """.strip("\n"),
    )

    toml = textwrap.dedent(
        """
        actors = "wg_actors_stranded:registry"

        [[workers]]
        name = "api"
        queues = ["default"]

        [[workers]]
        name = "api2"
        queues = ["default"]
        """
    ).strip()

    with structlog.testing.capture_logs() as captured:
        cfg = load_workgroup_config(_write_toml(tmp_path, toml))

    # The load succeeds: these two children consume "default" and can work.
    assert cfg.actors == "wg_actors_stranded:registry"
    assert [w.name for w in cfg.workers] == ["api", "api2"]

    warnings = [e for e in captured if e.get("log_level") in {"warning", "error", "critical"}]
    assert warnings, "no loud log entry emitted for the unconsumed actor queue"
    blob = repr(warnings)
    assert "cron_job" in blob, f"warning does not name the actor: {warnings!r}"
    assert "cron" in blob, f"warning does not name the queue: {warnings!r}"
    # The covered actor is healthy and must not be implicated.
    assert "default_job" not in blob, f"healthy actor flagged as stranded: {warnings!r}"


def test_actor_queues_covered_by_the_child_union_load_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A heterogeneous fleet whose children's queues cover every actor loads clean.

    Different children consuming disjoint queue subsets while sharing one
    actor registry is the normal split-queue deployment, not a fault. The
    stranding check keys off the union across all children, so this
    configuration must load without complaint -- a check that fired here
    would flag every healthy workgroup and train operators to ignore it.
    Since a warning is now the only signal the unconsumed-queue condition
    has, a false one costs the real one its meaning.
    """
    import structlog

    monkeypatch.chdir(tmp_path)
    _write_actors_module(
        tmp_path,
        "wg_actors_covered",
        """
        from pydantic import BaseModel
        from taskq.actor import actor

        class Payload(BaseModel):
            pass

        @actor(queue="cron")
        async def cron_job(payload: Payload) -> None:
            pass

        @actor(queue="default")
        async def default_job(payload: Payload) -> None:
            pass

        registry = {"cron_job": cron_job, "default_job": default_job}
        """.strip("\n"),
    )

    toml = textwrap.dedent(
        """
        actors = "wg_actors_covered:registry"

        [[workers]]
        name = "api"
        queues = ["default"]

        [[workers]]
        name = "cron_worker"
        queues = ["cron"]
        """
    ).strip()

    with structlog.testing.capture_logs() as captured:
        cfg = load_workgroup_config(_write_toml(tmp_path, toml))

    assert cfg.actors == "wg_actors_covered:registry"
    loud = [e for e in captured if e.get("log_level") in {"warning", "error", "critical"}]
    assert not loud, f"healthy split-queue workgroup produced a warning: {loud!r}"


def test_unresolvable_actors_reference_is_rejected_at_config_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ``actors`` reference that cannot be resolved must fail config load.

    ``module:attr`` shape alone does not mean the module imports or that the
    attribute exists. When the reference is unresolvable, every child
    crashes on import the moment it is spawned, and the supervisor reads
    that as a run of child exits: it restarts each one on backoff until the
    burst budget is exhausted, so the operator sees a cascade of respawns
    rather than the single real cause. The supervisor can resolve the
    reference once, up front, and refuse with a message that names it.
    """
    monkeypatch.chdir(tmp_path)
    toml = textwrap.dedent(
        """
        actors = "wg_actors_absent_module:registry"

        [[workers]]
        name = "api"
        queues = ["default"]
        """
    ).strip()

    with pytest.raises(ValueError, match="wg_actors_absent_module"):
        load_workgroup_config(_write_toml(tmp_path, toml))


def test_missing_actors_attribute_is_rejected_at_config_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ``actors`` module that imports but lacks the named attribute must fail load.

    The importable-module half can succeed while the attribute half fails,
    which is the easier typo to make and produces exactly the same
    spawn-crash-respawn cascade. Both halves have to be resolved at load
    time for the check to be worth anything.
    """
    monkeypatch.chdir(tmp_path)
    _write_actors_module(
        tmp_path,
        "wg_actors_no_attr",
        """
        other_name = {}
        """,
    )

    toml = textwrap.dedent(
        """
        actors = "wg_actors_no_attr:registry"

        [[workers]]
        name = "api"
        queues = ["default"]
        """
    ).strip()

    with pytest.raises(ValueError, match="registry"):
        load_workgroup_config(_write_toml(tmp_path, toml))


# ── The shutdown-grace window warning (F3) ─────────────────────────────


def _worker_settings_for_grace_window():  # type: ignore[no-untyped-def]  # Why: the local import keeps the module's import surface light; the return is always a real WorkerSettings.
    from taskq.settings import WorkerSettings

    return WorkerSettings.load_from_dict(
        {"TASKQ_PG_DSN": "postgresql://x:x@localhost/x"},
        validate=False,
    )


def test_shutdown_grace_below_the_release_floor_warns_with_the_numbers() -> None:
    """A grace below the children's release floor (cancellation + cleanup
    graces, 40s at the defaults) SIGKILLs children before a held release
    can land: the RELEASING write never happens and every interrupted job
    rides the lease-expiry crash path (slower, and it spends the attempt
    the release would have refunded). The warning names the floor and the
    clean-exit number."""
    from taskq.worker.workgroup import _warn_shutdown_grace_window

    settings = _worker_settings_for_grace_window()
    assert settings.cancellation_grace_period + settings.cleanup_grace_period == 40.0

    scfg = SupervisorConfig(shutdown_grace=30.0)  # below the 40s release floor
    with structlog.testing.capture_logs() as logs:
        _warn_shutdown_grace_window(scfg, settings)

    entry = next(
        log for log in logs if log["event"] == "workgroup.shutdown_grace_below_release_floor"
    )
    assert entry["log_level"] == "warning"
    assert entry["shutdown_grace"] == 30.0
    assert entry["release_floor_seconds"] == 40.0
    assert entry["clean_exit_floor_seconds"] == settings.worst_case_shutdown_seconds
    assert "shutdown_grace" in entry["remedy"]


def test_shutdown_grace_between_the_floors_warns_clean_exit_only() -> None:
    """A grace past the release floor but below the clean-exit floor lets
    the release land, then SIGKILLs the child's exit unwind. That state
    gets its own warning (release floor met, clean exit not) with the
    computed numbers, not silence and not a release-floor alarm that
    would misread the config."""
    from taskq.worker.workgroup import _warn_shutdown_grace_window

    settings = _worker_settings_for_grace_window()
    scfg = SupervisorConfig(shutdown_grace=45.0)  # 40s release floor met, 87s clean exit not
    with structlog.testing.capture_logs() as logs:
        _warn_shutdown_grace_window(scfg, settings)

    entry = next(
        log for log in logs if log["event"] == "workgroup.shutdown_grace_below_clean_exit_floor"
    )
    assert entry["log_level"] == "warning"
    assert entry["shutdown_grace"] == 45.0
    assert entry["release_floor_seconds"] == 40.0
    assert entry["clean_exit_floor_seconds"] == settings.worst_case_shutdown_seconds
    assert [
        e for e in logs if e["event"] == "workgroup.shutdown_grace_below_release_floor"
    ] == [], "the release floor is met, that alarm must not fire"


def test_shutdown_grace_covering_the_worst_case_stays_quiet() -> None:
    """The control: a grace at or above the clean-exit floor emits nothing:
    a warning that fires on correct configs is noise that buries the next
    real one."""
    from taskq.worker.workgroup import _warn_shutdown_grace_window

    settings = _worker_settings_for_grace_window()
    scfg = SupervisorConfig(shutdown_grace=settings.worst_case_shutdown_seconds)
    with structlog.testing.capture_logs() as logs:
        _warn_shutdown_grace_window(scfg, settings)
    grace_events = [e for e in logs if e["event"].startswith("workgroup.shutdown_grace_below")]
    assert grace_events == []


def test_default_shutdown_grace_covers_the_worker_worst_case() -> None:
    """The shipped default must clear the worker's computed worst case
    with margin, this pin makes shrinking it a deliberate, review-visible
    act. 87s composes from cancellation_grace 30 + cleanup_grace 10 + the
    bounded-close teardown tail 42 (8 sequential closes x 5s + 2s publish
    drain) + the rate-limit cancellation-cleanup tail 5; the old 30.0
    default sat below even the 40s release floor, which is what
    docs/guides/workers.md's platform-grace window called out."""
    from taskq.worker.workgroup import DEFAULT_SHUTDOWN_GRACE_SECS, worst_case_shutdown_seconds

    settings = _worker_settings_for_grace_window()
    worst = worst_case_shutdown_seconds(settings)
    assert worst == 87.0  # 30 cancellation + 10 cleanup + 42 close tail + 5 rate-limit cleanup
    assert DEFAULT_SHUTDOWN_GRACE_SECS == 100.0
    assert worst < DEFAULT_SHUTDOWN_GRACE_SECS, (
        "the default shutdown_grace must cover the children's worst-case clean exit with margin"
    )


def test_worst_case_shutdown_seconds_helper_delegates_to_the_settings_model() -> None:
    """The supervisor surface delegates to WorkerSettings' model so the
    two cannot drift: one number, one source."""
    from taskq.worker.workgroup import worst_case_shutdown_seconds

    settings = _worker_settings_for_grace_window()
    assert worst_case_shutdown_seconds(settings) == settings.worst_case_shutdown_seconds
    assert worst_case_shutdown_seconds(
        settings, has_isolated_actors=True
    ) == settings.worst_case_shutdown_seconds_for(has_isolated_actors=True)
    assert worst_case_shutdown_seconds(settings, has_isolated_actors=True) == 91.0


def test_shutdown_grace_warning_threads_has_isolated_actors_91s_floor() -> None:
    """A 90s workgroup shutdown_grace clears the 87s base floor silently but
    warns against the 91s isolated-actor clean-exit floor."""
    from taskq.worker.workgroup import _warn_shutdown_grace_window

    settings = _worker_settings_for_grace_window()
    scfg = SupervisorConfig(shutdown_grace=90.0)

    with structlog.testing.capture_logs() as plain_logs:
        _warn_shutdown_grace_window(scfg, settings, has_isolated_actors=False)
    assert [e for e in plain_logs if e["event"].startswith("workgroup.shutdown_grace_below")] == []

    with structlog.testing.capture_logs() as iso_logs:
        _warn_shutdown_grace_window(scfg, settings, has_isolated_actors=True)
    entry = next(
        e for e in iso_logs if e["event"] == "workgroup.shutdown_grace_below_clean_exit_floor"
    )
    assert entry["clean_exit_floor_seconds"] == 91.0
    assert entry["has_isolated_actors"] is True


def test_load_workgroup_config_detects_isolated_actors_from_registry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``load_workgroup_config`` inspects the resolved actor registry and sets
    ``has_isolated_actors`` so supervisor startup checks match worker boot."""
    import importlib

    pkg = tmp_path / "wg_isolated_actors_fixture_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "actors.py").write_text(
        "from tests._isolate_actors import compute_isolated\n"
        "from pydantic import BaseModel\n"
        "from taskq import actor\n"
        "class _P(BaseModel):\n"
        "    x: int\n"
        "@actor\n"
        "async def plain_wg_actor(payload: _P) -> None:\n"
        "    del payload\n"
        "plain_registry = {plain_wg_actor.name: plain_wg_actor}\n"
        "isolated_registry = {compute_isolated.name: compute_isolated}\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    try:
        plain_toml = tmp_path / "plain.toml"
        plain_toml.write_text(
            'actors = "wg_isolated_actors_fixture_pkg.actors:plain_registry"\n'
            '[[workers]]\nname = "w1"\nqueues = ["default"]\n',
            encoding="utf-8",
        )
        iso_toml = tmp_path / "iso.toml"
        iso_toml.write_text(
            'actors = "wg_isolated_actors_fixture_pkg.actors:isolated_registry"\n'
            '[[workers]]\nname = "w1"\nqueues = ["default"]\n',
            encoding="utf-8",
        )
        assert load_workgroup_config(plain_toml).has_isolated_actors is False
        assert load_workgroup_config(iso_toml).has_isolated_actors is True
    finally:
        for mod_name in (
            "wg_isolated_actors_fixture_pkg.actors",
            "wg_isolated_actors_fixture_pkg",
        ):
            sys.modules.pop(mod_name, None)
        importlib.invalidate_caches()


def test_shutdown_grace_at_or_above_the_release_floor_stays_quiet() -> None:
    """A grace past the release floor but below the clean-exit floor still
    emits the CLEAN-exit warning (see
    test_shutdown_grace_between_the_floors_warns_clean_exit_only); the
    pin here is only that the RELEASE-floor alarm stays quiet: its remedy
    text ("raise shutdown_grace so a child's held release lands") would
    misread a config whose release already lands."""
    from taskq.worker.workgroup import _warn_shutdown_grace_window

    settings = _worker_settings_for_grace_window()
    scfg = SupervisorConfig(shutdown_grace=45.0)
    with structlog.testing.capture_logs() as logs:
        _warn_shutdown_grace_window(scfg, settings)
    assert [e for e in logs if e["event"] == "workgroup.shutdown_grace_below_release_floor"] == []


def test_supervisor_health_endpoint_ignores_ambient_worker_queue_capacity_maps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When health checks inherit the deployment DSN (no explicit health_pg_dsn),
    ambient worker-only queue capacity maps for queues only workers subscribe to
    must not fail endpoint resolution on either inherited-DSN branch."""
    from taskq.auth import USE_STATIC_CREDENTIALS_REF
    from taskq.worker._supervisor_health_pool import _resolve_endpoint

    monkeypatch.delenv("TASKQ_QUEUES", raising=False)
    monkeypatch.setenv("TASKQ_PG_DSN", "postgresql://user:pass@localhost:5432/taskq")
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_RESERVED", '{"critical": 2}')
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_WEIGHTS", '{"critical": 3}')

    inherited = _resolve_endpoint(dsn=None, schema=None, direct_tls=None, provider_ref=None)
    assert inherited.dsn == "postgresql://user:pass@localhost:5432/taskq"
    assert inherited.provider_ref is None

    static_override = _resolve_endpoint(
        dsn=None,
        schema=None,
        direct_tls=None,
        provider_ref=USE_STATIC_CREDENTIALS_REF,
    )
    assert static_override.dsn == "postgresql://user:pass@localhost:5432/taskq"
    assert static_override.provider_ref == USE_STATIC_CREDENTIALS_REF


@pytest.mark.asyncio
async def test_supervise_emits_shutdown_grace_warning_despite_ambient_worker_capacity_maps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ambient TASKQ_QUEUE_CONCURRENCY_RESERVED/WEIGHTS for worker-only queues
    must not silently suppress the supervisor's shutdown-grace window warning."""
    from taskq._ids import new_uuid
    from taskq.worker.workgroup import _supervise

    monkeypatch.delenv("TASKQ_QUEUES", raising=False)
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_RESERVED", '{"critical": 2}')
    monkeypatch.setenv("TASKQ_QUEUE_CONCURRENCY_WEIGHTS", '{"critical": 3}')

    cfg = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=10.0),
        workers=[],
    )
    loop = asyncio.get_running_loop()
    installed_handlers: dict[int, Any] = {}

    sigterm_installed = asyncio.Event()

    def _capture_signal_handler(sig: Any, callback: Any, *args: Any) -> None:
        installed_handlers[int(sig)] = lambda: callback(*args)
        if int(sig) == int(signal.SIGTERM):
            sigterm_installed.set()

    monkeypatch.setattr(loop, "add_signal_handler", _capture_signal_handler)
    monkeypatch.setattr(loop, "remove_signal_handler", lambda _sig: True)

    with structlog.testing.capture_logs() as logs:
        task = asyncio.create_task(
            _supervise(
                cfg,
                wg_instance=new_uuid(),
                health_pool=None,
                children={},
                shutting_down=asyncio.Event(),
            )
        )
        await asyncio.wait_for(sigterm_installed.wait(), timeout=5.0)
        installed_handlers[int(signal.SIGTERM)]()
        await asyncio.wait_for(task, timeout=5.0)

    grace_warnings = [
        e for e in logs if e["event"] == "workgroup.shutdown_grace_below_release_floor"
    ]
    assert len(grace_warnings) == 1
    assert grace_warnings[0]["shutdown_grace"] == 10.0


@pytest.mark.asyncio
async def test_supervise_threads_has_isolated_actors_into_shutdown_grace_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_supervise`` passes ``config.has_isolated_actors`` into the
    shutdown-grace warning so ``shutdown_grace=90.0`` warns at 91s for isolated
    workgroups and stays quiet at 87s for plain workgroups."""
    import os

    from taskq._ids import new_uuid
    from taskq.worker.workgroup import _supervise

    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)

    loop = asyncio.get_running_loop()

    async def _run_supervise(*, has_isolated_actors: bool) -> list[structlog.types.EventDict]:
        cfg = WorkgroupConfig(
            actors="myapp.actors:registry",
            supervisor=SupervisorConfig(shutdown_grace=90.0),
            workers=[],
            has_isolated_actors=has_isolated_actors,
        )
        installed_handlers: dict[int, Any] = {}
        sigterm_installed = asyncio.Event()

        def _capture_signal_handler(sig: Any, callback: Any, *args: Any) -> None:
            installed_handlers[int(sig)] = lambda: callback(*args)
            if int(sig) == int(signal.SIGTERM):
                sigterm_installed.set()

        monkeypatch.setattr(loop, "add_signal_handler", _capture_signal_handler)
        monkeypatch.setattr(loop, "remove_signal_handler", lambda _sig: True)

        with structlog.testing.capture_logs() as logs:
            task = asyncio.create_task(
                _supervise(
                    cfg,
                    wg_instance=new_uuid(),
                    health_pool=None,
                    children={},
                    shutting_down=asyncio.Event(),
                )
            )
            await asyncio.wait_for(sigterm_installed.wait(), timeout=5.0)
            installed_handlers[int(signal.SIGTERM)]()
            await asyncio.wait_for(task, timeout=5.0)
        return logs

    plain_logs = await _run_supervise(has_isolated_actors=False)
    assert [e for e in plain_logs if e["event"].startswith("workgroup.shutdown_grace_below")] == []

    iso_logs = await _run_supervise(has_isolated_actors=True)
    warnings = [
        e for e in iso_logs if e["event"] == "workgroup.shutdown_grace_below_clean_exit_floor"
    ]
    assert len(warnings) == 1
    assert warnings[0]["clean_exit_floor_seconds"] == 91.0
    assert warnings[0]["has_isolated_actors"] is True


async def test_supervise_logs_isolated_pool_sizing_fanout_for_isolated_workgroups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a workgroup's actor registry contains ``@actor(isolate=True)``
    handlers, supervisor startup logs ``workgroup-isolated-pool-sizing`` with
    the worker count, per-worker pool sizes, and aggregate isolated child count."""
    import os

    from taskq._ids import new_uuid
    from taskq.worker.workgroup import _supervise

    for name in list(os.environ):
        if name.startswith("TASKQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TASKQ_ISOLATE_POOL_SIZE", "2")

    loop = asyncio.get_running_loop()
    cfg = WorkgroupConfig(
        actors="myapp.actors:registry",
        supervisor=SupervisorConfig(shutdown_grace=100.0),
        workers=[
            WorkerSpec(name="cpu", queues=["cpu"], poll_interval=1.0, max_concurrency=4),
            WorkerSpec(name="email", queues=["email"], poll_interval=1.0, max_concurrency=4),
        ],
        has_isolated_actors=True,
    )
    installed_handlers: dict[int, Any] = {}
    sigterm_installed = asyncio.Event()

    def _capture_signal_handler(sig: Any, callback: Any, *args: Any) -> None:
        installed_handlers[int(sig)] = lambda: callback(*args)
        if int(sig) == int(signal.SIGTERM):
            sigterm_installed.set()

    monkeypatch.setattr(loop, "add_signal_handler", _capture_signal_handler)
    monkeypatch.setattr(loop, "remove_signal_handler", lambda _sig: True)

    async def _fake_spawn(*_args: Any, **_kwargs: Any) -> FakeProcess:
        return FakeProcess(returncode=None)

    with (
        patch("asyncio.create_subprocess_exec", side_effect=_fake_spawn),
        structlog.testing.capture_logs() as logs,
    ):
        task = asyncio.create_task(
            _supervise(
                cfg,
                wg_instance=new_uuid(),
                health_pool=None,
                children={w.name: _ChildState(spec=w) for w in cfg.workers},
                shutting_down=asyncio.Event(),
            )
        )
        await asyncio.wait_for(sigterm_installed.wait(), timeout=5.0)
        installed_handlers[int(signal.SIGTERM)]()
        await asyncio.wait_for(task, timeout=5.0)

    sizing_logs = [e for e in logs if e.get("event") == "workgroup-isolated-pool-sizing"]
    assert len(sizing_logs) == 1
    assert sizing_logs[0]["worker_count"] == 2
    assert sizing_logs[0]["per_worker_pool_sizes"] == {"cpu": 2, "email": 2}
    assert sizing_logs[0]["total_isolated_children"] == 4
    assert sizing_logs[0]["isolate_pool_size_configured"] == 2

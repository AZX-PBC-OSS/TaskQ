"""The readiness gate's crash record: one reader, the full output.

A worker that exits before its health socket answers must surface with
its crash output, not a bare timeout — and the output must come from the
ONE reader that owns the worker's stderr. When the harness spawned the
worker without a ``log_sink``, a daemon tee thread owns the stderr pipe
and writes the durable log next to the health socket; ``communicate()``
on that handle would be a second reader on the same pipe — stealing
bytes from the tee (a corrupted durable log) while usually receiving
nothing itself (an empty crash record). These controls pin the contract
on all three stderr wirings the gate can be handed:

- tee-owned (``spawn_worker`` without ``log_sink``): the crash record is
  read from the tee's log after its EOF, and the log is complete;
- sink-owned (``log_sink``): both streams ride the caller's file and no
  pipe exists — the record is read from the file (a ``communicate()``
  here returns no stream at all; the pre-fix gate crashed on
  ``None.decode()`` instead of reporting the crash);
- raw pipes (a hand-built ``WorkerProc`` with neither record): the bare
  ``Popen`` caller's own shape — the gate reads the pipes once.

The probe child is the broken entry ``_crash_entry``: a deterministic
banner on stderr, then a nonzero exit — no DSN, no broker, no fixtures.
"""

import asyncio
import contextlib
import os
import socket
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, cast

import pytest

from taskq._reaper import reap_cancelled_child
from taskq.testing.health import unique_health_sock_path
from tests.system_e2e import _harness
from tests.system_e2e._crash_entry import BANNER, BANNER_LINES, CRASH_RC
from tests.system_e2e._harness import (
    WorkerProc,
    reap,
    spawn_worker,
    wait_for_socket,
    wait_worker_ready,
)

if TYPE_CHECKING:
    import asyncpg

pytestmark = pytest.mark.integration

_BAD_DSN = "postgresql://crashprobe:crashprobe@127.0.0.1:1/crashprobe"
_PROBE_SCHEMA = "crashprobe"
_ENTRY = "tests.system_e2e._crash_entry"


def _assert_full_record(message: str) -> None:
    """The record the gate owes on every wiring: the exit code and the
    full crash output — which for the probe child is its whole banner."""
    assert f"rc={CRASH_RC}" in message, message
    for line in BANNER_LINES:
        assert line in message, message


def _spawn_health_socket_worker(
    sock_path: str,
    *,
    stderr_banner: str | None = None,
) -> WorkerProc:
    prefix = f"sys.stderr.write({stderr_banner!r}); sys.stderr.flush(); " if stderr_banner else ""
    bind_script = (
        f"import socket, sys, time; {prefix}"
        "sock = socket.socket(socket.AF_UNIX); "
        "sock.bind(sys.argv[1]); sock.listen(16); "
        "time.sleep(60)"
    )
    proc = subprocess.Popen(  # noqa: S603  # Why: fixed argv, no shell, this interpreter, test-owned script.
        [sys.executable, "-c", bind_script, sock_path],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE if stderr_banner is not None else subprocess.DEVNULL,
    )
    return WorkerProc(proc=proc, sock_path=sock_path)


def test_tee_owned_stderr_reports_the_teed_log_and_leaves_it_complete() -> None:
    """The harness spawn's crash record: read from the tee's log (never
    from the tee's pipe), naming the log, with the log complete on disk."""
    worker = spawn_worker(_BAD_DSN, _PROBE_SCHEMA, tag="crashrec-tee", entry=_ENTRY)
    log_path = Path(worker.sock_path + ".worker.log")
    try:
        with pytest.raises(RuntimeError) as raised:
            wait_worker_ready(worker)
    finally:
        reap(worker)
    message = str(raised.value)
    _assert_full_record(message)
    assert str(log_path) in message, message  # the record names the log it read
    assert log_path.read_text() == BANNER  # the teed log is complete: every byte


def test_sink_owned_stderr_reports_the_sink_file(tmp_path: Path) -> None:
    """The log_sink spawn's crash record: both streams ride the file, no
    pipe exists, and the report reads the file it names."""
    sink = tmp_path / "worker.log"
    worker = spawn_worker(
        _BAD_DSN, _PROBE_SCHEMA, tag="crashrec-sink", entry=_ENTRY, log_sink=str(sink)
    )
    try:
        with pytest.raises(RuntimeError) as raised:
            wait_worker_ready(worker)
    finally:
        reap(worker)
    message = str(raised.value)
    _assert_full_record(message)
    assert str(sink) in message, message
    assert sink.read_text() == BANNER


def test_raw_pipe_handle_reads_its_pipes_once() -> None:
    """A handle with no tee and no sink — the bare-Popen caller's shape —
    still gets the crash record, from one communicate() on its own pipes."""
    sock_path = unique_health_sock_path("crashrec-raw")
    proc = subprocess.Popen(  # noqa: S603  # Why: fixed argv, no shell, this interpreter, project-owned module; no untrusted input.
        [sys.executable, "-m", _ENTRY],
        cwd=os.environ.get("TASKQ_REPO_ROOT", os.getcwd()),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    worker = WorkerProc(proc=proc, sock_path=sock_path)
    with pytest.raises(RuntimeError) as raised:
        wait_for_socket(sock_path, worker)
    _assert_full_record(str(raised.value))


def test_registration_hold_readiness_failure_reaps_worker_and_health_socket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The registration proxy owns its worker until the wrapped spawn returns."""
    worker = _spawn_health_socket_worker(unique_health_sock_path("registration-hold-reap"))
    proc = worker.proc

    def _fail_readiness(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("worker readiness failed")

    monkeypatch.setattr(_harness, "spawn_worker", lambda *_args, **_kwargs: worker)
    monkeypatch.setattr(_harness, "wait_worker_ready", _fail_readiness)
    try:
        with (
            pytest.raises(RuntimeError, match="worker readiness failed"),
            _harness.hold_ready_registration(monkeypatch, _harness, worker_tag="registration-hold"),
        ):
            _harness.spawn_worker(_BAD_DSN, _PROBE_SCHEMA, tag="registration-hold")
        assert proc.poll() is not None, "a failed proxied spawn left its worker running"
        assert not os.path.exists(worker.sock_path), (
            "a failed proxied spawn left its health socket behind"
        )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(worker.sock_path)


@pytest.mark.parametrize(
    "failure",
    [asyncio.CancelledError, RuntimeError],
    ids=["cancelled", "crashed"],
)
async def test_a_failed_join_reaps_the_replica_and_removes_its_health_socket(
    failure: type[BaseException], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed or cancelled join releases both resources it acquired.

    The replica has no other owner: the caller abandoned the join (its own
    task was cancelled) or its ledger read raised before the handle came
    back. The real child binds its health socket before the induced failure,
    so neither the process nor the socket can survive the failed join.
    """
    worker = _spawn_health_socket_worker(unique_health_sock_path("join-reap"))
    proc = worker.proc
    try:
        await asyncio.to_thread(wait_worker_ready, worker)
        monkeypatch.setattr(_harness, "spawn_worker", lambda *_args, **_kwargs: worker)

        def _fail_readiness(*_args: object, **_kwargs: object) -> None:
            raise failure

        monkeypatch.setattr(_harness, "wait_worker_ready", _fail_readiness)
        with pytest.raises(failure):
            await _harness.spawn_joined_worker(
                # Why: readiness fails before the join reads the ledger.
                cast("asyncpg.Connection", None),
                _BAD_DSN,
                _PROBE_SCHEMA,
                tag="join-reap",
            )
        assert proc.poll() is not None, "a failed join left its replica running"
        assert not await asyncio.to_thread(os.path.exists, worker.sock_path), (
            "a failed join left its health socket behind"
        )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(worker.sock_path)


async def test_a_post_join_lookup_failure_reaps_the_worker_and_health_socket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A scenario wrapper retains ownership until its workers-row lookup succeeds."""
    import taskq.scheduler as scheduler

    # Importing the scenario declares its cron schedule. Isolate that process-global
    # registry just as the workflow fleet case isolates its workflow registry.
    monkeypatch.setattr(
        scheduler,
        "_CRON_REGISTRY",
        scheduler.get_registered_crons(),
    )
    from tests.system_e2e import _partition_ops_support as owner

    worker = _spawn_health_socket_worker(unique_health_sock_path("join-lookup"))
    proc = worker.proc

    async def _joined(*_args: object, **_kwargs: object) -> WorkerProc:
        return worker

    class _MissingWorkerRow:
        async def fetchval(self, *_args: object) -> None:
            return None

    monkeypatch.setattr(_harness, "spawn_joined_worker", _joined)
    try:
        await asyncio.to_thread(wait_worker_ready, worker)
        with pytest.raises(AssertionError, match="has no workers row"):
            await owner.spawn_ready_worker(
                cast("asyncpg.Connection", _MissingWorkerRow()),
                _BAD_DSN,
                _PROBE_SCHEMA,
                "join-lookup",
                {},
            )
        assert proc.poll() is not None, "a failed workers-row lookup left its worker running"
        assert not await asyncio.to_thread(os.path.exists, worker.sock_path), (
            "a failed workers-row lookup left its health socket behind"
        )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(worker.sock_path)


async def test_a_retried_join_removes_the_failed_attempts_health_socket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed join attempt leaves no health socket behind when a retry succeeds."""
    socket_paths = [
        unique_health_sock_path("join-retry-first"),
        unique_health_sock_path("join-retry-second"),
    ]
    procs: list[subprocess.Popen[bytes]] = []

    def _spawn(*_args: object, **_kwargs: object) -> WorkerProc:
        worker = _spawn_health_socket_worker(socket_paths[len(procs)])
        procs.append(worker.proc)
        return worker

    base = datetime(2020, 1, 1, tzinfo=UTC)
    seen_counts: dict[int, int] = {}

    class _HeartbeatConn:
        async def fetchval(self, _sql: str, pid: int) -> object:
            count = seen_counts.get(pid, 0)
            seen_counts[pid] = count + 1
            if pid == procs[0].pid:
                return base
            return base + timedelta(seconds=count)

    real_sleep = asyncio.sleep

    async def _no_sleep(_delay: float) -> None:
        await real_sleep(0)

    monkeypatch.setattr(_harness, "spawn_worker", _spawn)
    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    try:
        worker = await _harness.spawn_joined_worker(
            cast("asyncpg.Connection", _HeartbeatConn()),
            _BAD_DSN,
            _PROBE_SCHEMA,
            tag="join-retry",
        )
        assert worker.proc.pid == procs[1].pid
        assert procs[0].poll() is not None, "the failed join left its replica running"
        assert not os.path.exists(socket_paths[0]), (  # noqa: ASYNC240  # Why: one metadata check in a test assertion after the join completed.
            "the failed join attempt left its health socket behind"
        )
        assert os.path.exists(socket_paths[1])  # noqa: ASYNC240  # Why: one metadata check in a test assertion after the join completed.
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        for sock_path in socket_paths:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(sock_path)


async def test_wait_registered_fails_fast_with_the_crash_record_when_the_worker_exits() -> None:
    """A worker that dies before registering surfaces its crash record
    immediately, not the poll cap's misleading still-in-the-queue timeout."""
    worker = spawn_worker(_BAD_DSN, _PROBE_SCHEMA, tag="wait-registered-crash", entry=_ENTRY)
    try:
        await asyncio.to_thread(worker.proc.wait, 10.0)
        started = time.monotonic()
        with pytest.raises(AssertionError) as raised:
            await _harness.wait_registered(worker, want=1, cap_secs=30.0)
        assert time.monotonic() - started < 10.0, (
            "wait_registered polled a dead worker all the way to its cap"
        )
    finally:
        reap(worker)
    _assert_full_record(str(raised.value))


def _spawn_sleeper_proc() -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def test_wait_registered_honors_cap_on_a_stalled_ready_socket() -> None:
    """A /ready socket that accepts but never responds must not overrun cap_secs."""
    sock_path = unique_health_sock_path("wait-registered-stall")
    server = socket.socket(socket.AF_UNIX)
    server.bind(sock_path)
    server.listen(16)
    proc = _spawn_sleeper_proc()
    try:
        started = time.monotonic()
        with pytest.raises(AssertionError, match="did not report 1 registered job"):
            await _harness.wait_registered(WorkerProc(proc, sock_path), want=1, cap_secs=0.3)
        elapsed = time.monotonic() - started
        assert elapsed < 2.0, f"wait_registered overran cap_secs=0.3: elapsed {elapsed:.2f}s"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        server.close()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(sock_path)


async def test_wait_registered_cancels_promptly_on_a_stalled_ready_socket() -> None:
    """Cancelling wait_registered during a stalled /ready read unwinds promptly."""
    sock_path = unique_health_sock_path("wait-registered-cancel")
    accepted = asyncio.Event()
    release = asyncio.Event()
    writers: list[asyncio.StreamWriter] = []

    async def _stall(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)
        accepted.set()
        await release.wait()

    server = await asyncio.start_unix_server(_stall, path=sock_path)
    proc = _spawn_sleeper_proc()
    task: asyncio.Task[None] | None = None
    try:
        task = asyncio.create_task(
            _harness.wait_registered(WorkerProc(proc, sock_path), want=1, cap_secs=30.0)
        )
        async with asyncio.timeout(2.0):
            await accepted.wait()
        task.cancel()
        async with asyncio.timeout(1.0):
            with pytest.raises(asyncio.CancelledError):
                await task
    finally:
        release.set()
        if task is not None and not task.done():
            task.cancel()
            await reap_cancelled_child(task)
        for writer in writers:
            writer.close()
        server.close()
        await server.wait_closed()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(sock_path)


async def test_wait_registered_final_poll_death_surfaces_crash_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker that dies during the final poll surfaces its crash record, not a timeout."""
    sock_path = unique_health_sock_path("wait-registered-final-poll")
    log_path = sock_path + ".worker.log"
    worker = _spawn_health_socket_worker(sock_path, stderr_banner=BANNER)
    worker = worker._replace(
        log_path=log_path, log_drain=_harness._tee_stderr(worker.proc, log_path)
    )

    async def _kill_during_final_read(_path: str) -> None:
        await asyncio.to_thread(worker.proc.kill)
        await asyncio.to_thread(worker.proc.wait, 5)
        # Ensure the caller's deadline has expired when the final poll returns.
        await asyncio.sleep(0.06)
        return None

    try:
        # Socket bind happens after stderr flush, guaranteeing BANNER is written.
        await asyncio.to_thread(wait_worker_ready, worker)
        monkeypatch.setattr(_harness, "_read_ready_body_async", _kill_during_final_read)
        with pytest.raises(AssertionError) as raised:
            await _harness.wait_registered(worker, want=1, cap_secs=0.05)
        message = str(raised.value)
        assert f"rc={worker.proc.returncode}" in message, message
        for line in BANNER_LINES:
            assert line in message, message
    finally:
        reap(worker)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(log_path)


async def test_proxied_worker_crash_record_reads_real_tee_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proxied WorkerProc preserves its real tee log path for crash diagnostics."""
    sock_path = unique_health_sock_path("proxy-crash-log")
    log_path = sock_path + ".worker.log"
    worker = _spawn_health_socket_worker(sock_path, stderr_banner=BANNER)
    worker = worker._replace(log_drain=_harness._tee_stderr(worker.proc, log_path))

    mod = ModuleType("proxied_crash_log_scenario")
    mod.spawn_worker = lambda *_a, **_k: worker  # type: ignore[attr-defined]

    try:
        with _harness.hold_ready_registration(monkeypatch, mod, worker_tag="proxy-log"):
            proxied = mod.spawn_worker("dsn", "schema", tag="proxy-log")  # type: ignore[attr-defined]
            assert proxied.sock_path != worker.sock_path
            worker.proc.kill()
            worker.proc.wait(timeout=5)
            with pytest.raises(AssertionError) as raised:
                await _harness._assert_workers_alive((proxied,), "registration")
            message = str(raised.value)
            assert log_path in message, message
            for line in BANNER_LINES:
                assert line in message, message
    finally:
        reap(worker)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(log_path)


async def test_registration_hold_teardown_stops_proxy_thread_during_stalled_upstream_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Proxy teardown interrupts an in-flight stalled upstream read and joins its thread."""
    sock_path = unique_health_sock_path("proxy-stalled-upstream")
    upstream_connected = threading.Event()
    release_upstream = threading.Event()
    upstream_server = socket.socket(socket.AF_UNIX)
    upstream_server.bind(sock_path)
    upstream_server.listen(16)
    upstream_server.settimeout(0.1)

    def _accept_and_stall() -> None:
        held_conns: list[socket.socket] = []
        try:
            while not release_upstream.is_set():
                try:
                    conn, _ = upstream_server.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                held_conns.append(conn)
                # The first connection is wait_worker_ready's connect-and-close;
                # the second is the proxy forwarding GET /ready.
                if len(held_conns) >= 2:
                    upstream_connected.set()
            release_upstream.wait(timeout=5.0)
        finally:
            for conn in held_conns:
                conn.close()

    upstream_thread = threading.Thread(target=_accept_and_stall, daemon=True)
    upstream_thread.start()

    proc = _spawn_sleeper_proc()
    worker = WorkerProc(proc=proc, sock_path=sock_path)
    mod = ModuleType("proxy_teardown_scenario")
    mod.spawn_worker = lambda *_a, **_k: worker  # type: ignore[attr-defined]

    client: socket.socket | None = None
    try:
        with _harness.hold_ready_registration(monkeypatch, mod, worker_tag="proxy-join"):
            proxied = mod.spawn_worker("dsn", "schema", tag="proxy-join")  # type: ignore[attr-defined]
            client = socket.socket(socket.AF_UNIX)
            client.settimeout(0.5)
            client.connect(proxied.sock_path)
            client.sendall(b"GET /ready HTTP/1.0\r\n\r\n")
            assert await asyncio.to_thread(upstream_connected.wait, 2.0), (
                "proxy never reached the upstream health socket"
            )
            teardown_started = time.monotonic()
        teardown_elapsed = time.monotonic() - teardown_started
        assert teardown_elapsed < 2.0, (
            f"proxy teardown took {teardown_elapsed:.2f}s instead of interrupting upstream read"
        )
        live_proxies = [
            t for t in threading.enumerate() if t.name == "proxy-join-ready-proxy" and t.is_alive()
        ]
        assert not live_proxies, f"proxy thread survived context teardown: {live_proxies}"
    finally:
        release_upstream.set()
        if client is not None:
            client.close()
        upstream_server.close()
        upstream_thread.join(timeout=5.0)
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(sock_path)


@pytest.mark.parametrize("fleet_kind", ["workflow", "rolling"])
async def test_a_failed_fleet_spawn_reaps_the_replicas_already_started(
    fleet_kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later boot failure must not strand the fleet's earlier replicas."""
    if fleet_kind == "workflow":
        import taskq.workflows.definitions as wf_definitions

        # Isolate the process-global workflow registry while importing the
        # system_e2e harness so its module-level "deep_research" flow neither
        # collides with nor shadows examples.deep_research in the same worker.
        monkeypatch.setattr(wf_definitions, "_default_registry", wf_definitions.WorkflowRegistry())
        from tests.system_e2e import _wf_harness as owner

        spawn_fleet = owner.spawn_wf_fleet
    else:
        from tests.system_e2e import test_rolling_release_fleet as owner

        spawn_fleet = owner._spawn_joined_fleet

    worker = _spawn_health_socket_worker(unique_health_sock_path("fleet-reap"))
    proc = worker.proc
    attempts = 0

    async def _join(*_args: object, **_kwargs: object) -> WorkerProc:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return worker
        raise RuntimeError("the second replica failed to join")

    monkeypatch.setattr(owner, "spawn_joined_worker", _join)
    try:
        await asyncio.to_thread(wait_worker_ready, worker)
        with pytest.raises(RuntimeError, match="second replica"):
            await spawn_fleet(
                cast("asyncpg.Connection", None),
                _BAD_DSN,
                _PROBE_SCHEMA,
                ["first", "second"],
            )
        assert proc.poll() is not None, "a partial fleet left its first replica running"
        assert not os.path.exists(worker.sock_path), (  # noqa: ASYNC240  # Why: one metadata check after the failed fleet spawn completed.
            "a partial fleet left its first replica's health socket behind"
        )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(worker.sock_path)


async def test_cancelling_a_spawn_during_connection_release_releases_worker_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation during connection release reaps the worker and removes its socket.

    Returning the pooled connection is an await after ``spawn_joined_worker``
    returns. If the caller is cancelled there, the caller never receives the
    handle, so ``spawn_joined_worker_from_pool`` must retain ownership through
    that release and clean up both resources acquired by the spawn.
    """
    worker = _spawn_health_socket_worker(unique_health_sock_path("pool-spawn-release"))
    proc = worker.proc
    release_started = asyncio.Event()
    finish_release = asyncio.Event()

    class _Acquire:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_exc: object) -> None:
            release_started.set()
            await finish_release.wait()

    class _Pool:
        def acquire(self) -> _Acquire:
            return _Acquire()

    async def _joined(*_args: object, **_kwargs: object) -> WorkerProc:
        return worker

    monkeypatch.setattr(_harness, "spawn_joined_worker", _joined)
    spawn_task: asyncio.Task[WorkerProc] | None = None
    try:
        await asyncio.to_thread(wait_worker_ready, worker)
        spawn_task = asyncio.create_task(
            _harness.spawn_joined_worker_from_pool(
                cast("asyncpg.Pool", _Pool()),
                _BAD_DSN,
                _PROBE_SCHEMA,
                tag="pool-spawn-release",
            )
        )
        async with asyncio.timeout(5.0):
            await release_started.wait()
        spawn_task.cancel()
        finish_release.set()
        with pytest.raises(asyncio.CancelledError):
            await spawn_task
        assert proc.poll() is not None, (
            "cancellation during pooled connection release left the worker running"
        )
        assert not await asyncio.to_thread(os.path.exists, worker.sock_path), (
            "cancellation during pooled connection release left the health socket behind"
        )
    finally:
        finish_release.set()
        if spawn_task is not None:
            if not spawn_task.done():
                spawn_task.cancel()
            await reap_cancelled_child(spawn_task)
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        with contextlib.suppress(FileNotFoundError):
            os.unlink(worker.sock_path)


@pytest.mark.parametrize("use_sink", [False, True], ids=["tee_log", "sink_log"])
async def test_wait_until_fails_fast_with_worker_exit_code_and_log_tail(
    use_sink: bool, tmp_path: Path
) -> None:
    """A dead watched worker aborts wait_until immediately with its exit code and log tail."""
    sink = tmp_path / "wait-until-crash.log" if use_sink else None
    worker = spawn_worker(
        _BAD_DSN,
        _PROBE_SCHEMA,
        tag="wait-until-crash",
        entry=_ENTRY,
        log_sink=str(sink) if sink is not None else None,
    )
    expected_log_path = sink if sink is not None else Path(worker.sock_path + ".worker.log")
    polls = 0

    def _never_ready() -> bool:
        nonlocal polls
        polls += 1
        return False

    try:
        rc = await asyncio.to_thread(worker.proc.wait, 10.0)
        assert rc == CRASH_RC
        with pytest.raises(AssertionError) as raised:
            await _harness.wait_until(
                "the watched job reached terminal status",
                _never_ready,
                cap_secs=60.0,
                interval_secs=30.0,
                workers=[worker],
            )
    finally:
        reap(worker)

    message = str(raised.value)
    assert polls == 0, "wait_until should fail fast before polling when a watched worker has exited"
    assert "the watched job reached terminal status" in message, message
    assert str(worker.proc.pid) in message, message
    assert str(expected_log_path) in message, message
    _assert_full_record(message)
    assert expected_log_path.read_text() == BANNER

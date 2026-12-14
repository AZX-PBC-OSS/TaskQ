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
import os
import subprocess
import sys
from pathlib import Path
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


@pytest.mark.parametrize(
    "failure",
    [asyncio.CancelledError, RuntimeError],
    ids=["cancelled", "crashed"],
)
async def test_a_failed_join_reaps_the_replica_it_started(
    failure: type[BaseException], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A join that fails or is cancelled after the process started reaps it.

    The replica has no other owner: the caller abandoned the join (its own
    task was cancelled) or its ledger read raised before the handle came
    back. Without the reap the process outlives the test that spawned it,
    and the rest of the suite inherits a live worker beating on a schema it
    no longer owns. The child is a real OS process; only its entry is a
    sleeper, because readiness is the gate under test here.
    """
    proc = subprocess.Popen(  # noqa: ASYNC220  # Why: a real replica process must exist before the join gate is entered; the spawn is the test's own setup, not work the loop waits on.
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    worker = WorkerProc(proc=proc, sock_path=unique_health_sock_path("join-reap"))
    monkeypatch.setattr(_harness, "spawn_worker", lambda *args, **kwargs: worker)

    def _fail_readiness(*_args: object, **_kwargs: object) -> None:
        raise failure

    monkeypatch.setattr(_harness, "wait_worker_ready", _fail_readiness)
    try:
        with pytest.raises(failure):
            await _harness.spawn_joined_worker(
                # Why: readiness fails before the join reads the ledger.
                cast("asyncpg.Connection", None),
                _BAD_DSN,
                _PROBE_SCHEMA,
                tag="join-reap",
            )
        assert proc.poll() is not None, "a failed join left its replica running"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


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

    proc = subprocess.Popen(  # noqa: ASYNC220  # Why: the real child proves ownership of an already-started replica; no loop wait depends on spawning it.
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    worker = WorkerProc(proc=proc, sock_path=unique_health_sock_path("fleet-reap"))
    attempts = 0

    async def _join(*_args: object, **_kwargs: object) -> WorkerProc:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return worker
        raise RuntimeError("the second replica failed to join")

    monkeypatch.setattr(owner, "spawn_joined_worker", _join)
    try:
        with pytest.raises(RuntimeError, match="second replica"):
            await spawn_fleet(
                cast("asyncpg.Connection", None),
                _BAD_DSN,
                _PROBE_SCHEMA,
                ["first", "second"],
            )
        assert proc.poll() is not None, "a partial fleet left its first replica running"
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


async def test_cancelling_a_spawn_during_connection_release_reaps_the_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation while returning the pooled connection still reaps the worker.

    Returning the pooled connection is an await after ``spawn_joined_worker``
    returns. If the caller is cancelled there, the caller never receives the
    handle, so ``spawn_joined_worker_from_pool`` must retain ownership through
    that release and reap the subprocess.
    """
    proc = subprocess.Popen(  # noqa: ASYNC220  # Why: the real child proves subprocess ownership; no loop wait depends on spawning it.
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    worker = WorkerProc(proc=proc, sock_path=unique_health_sock_path("pool-spawn-release"))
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
    spawn_task = asyncio.create_task(
        _harness.spawn_joined_worker_from_pool(
            cast("asyncpg.Pool", _Pool()),
            _BAD_DSN,
            _PROBE_SCHEMA,
            tag="pool-spawn-release",
        )
    )
    try:
        async with asyncio.timeout(5.0):
            await release_started.wait()
        spawn_task.cancel()
        finish_release.set()
        with pytest.raises(asyncio.CancelledError):
            await spawn_task
        assert proc.poll() is not None, (
            "cancellation during pooled connection release left the worker running"
        )
    finally:
        finish_release.set()
        if not spawn_task.done():
            spawn_task.cancel()
        await reap_cancelled_child(spawn_task)
        if proc.poll() is None:
            proc.kill()
            proc.wait()

"""The worker subprocess harness: spawn, readiness, signal, reap.

This is the subprocess harness pattern from the conservation chaos suite
(tests/test_rt_conservation_chaos.py's ``_spawn_consv_worker`` /
``_wait_for_socket`` pair), lifted into the system tier's shared module so
every lifecycle scenario drives workers through one spawn surface: real
OS processes running the real bootstrap, env-configured like a pod, with
a health socket as the readiness signal.

Worker defaults mirror the e2e fleet's timing knobs (lease >= 4 beats, a
command budget with cascade headroom, graces under the lease) so the
invariants are exercised at production-shaped cadences, not at fixtures
that make the sweeps invisible.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Generator, Sequence
from types import ModuleType
from typing import IO, TYPE_CHECKING, Any, NamedTuple
from urllib.parse import urlparse, urlunparse

from taskq.testing.health import unique_health_sock_path

if TYPE_CHECKING:
    import asyncpg
    from pytest import MonkeyPatch

_WORKER_ENTRY = "tests.system_e2e._worker_entry"

#: Fleet constants: the single source the tier's scenarios import when a
#: bound must scale with the fleet's cadence (``test_rolling_release_fleet.py``'s
#: drain/lease bounds, the reaping-window budget below). ``_BASE_ENV`` derives
#: from these same names, so a scenario can never drift from the cadence its
#: workers actually boot with.
#: Fleet defaults: the same cascade the e2e conftest validates (command
#: budget floor: max(0.5, 0.5) + 4 * (0.5 + 0.5) = 4.5 <= lease 8.0; the
#: lease is the loop-stall budget for in-flight jobs, so it carries the
#: e2e fleet's 8s margin against co-tenant load stalls).
HEARTBEAT_INTERVAL_S = 0.5
LOCK_LEASE_S = 8.0
CANCELLATION_GRACE_S = 1.0
CLEANUP_GRACE_S = 1.0
TERMINATION_GRACE_S = 15.0
SWEEP_INTERVAL_S = 1.0
#: The harness's own readiness bound (``wait_for_socket``): a worker whose
#: bootstrap has not answered its health socket within this window is a
#: failed spawn, and every scenario's "booted and registered" cap derives
#: from the same number.
BOOT_READY_BOUND_S = 30.0

_BASE_ENV: dict[str, str] = {
    "TASKQ_QUEUES": "system_e2e",
    "TASKQ_POLL_INTERVAL": "0.05",
    "TASKQ_SWEEP_INTERVAL": str(SWEEP_INTERVAL_S),
    "TASKQ_HEARTBEAT_INTERVAL": str(HEARTBEAT_INTERVAL_S),
    "TASKQ_LOCK_LEASE": str(LOCK_LEASE_S),
    "TASKQ_CANCELLATION_GRACE_PERIOD": str(CANCELLATION_GRACE_S),
    "TASKQ_CLEANUP_GRACE_PERIOD": str(CLEANUP_GRACE_S),
    "TASKQ_TERMINATION_GRACE_PERIOD": str(TERMINATION_GRACE_S),
    "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.5",
    "TASKQ_WATCHDOG_ENABLED": "false",
    "TASKQ_MAX_CONCURRENCY": "4",
    "TASKQ_MIGRATE_ON_START": "false",
    "TASKQ_ENVIRONMENT": "dev",
}


def stale_worker_reap_window_s(
    heartbeat_interval: float = HEARTBEAT_INTERVAL_S, max_heartbeat_failures: int = 3
) -> float:
    """The stale-worker cleanup's liveness window, in seconds.

    The leader's sweep deletes a worker row whose ``last_seen_at`` is older
    than ``heartbeat_interval * (max_heartbeat_failures + 3)`` — the same
    derivation ``_leader_sweeps.py``'s ``stale_workers_grace`` runs (the
    ``max_heartbeat_failures`` default here is the settings default). At the
    tier's own cadence that is 0.5 * (3 + 3) = 3s: a healthy replica whose
    beats stall past this window on a loaded host has its row reaped
    mid-scenario. Every bound that reads FLEET MEMBERSHIP (the workers
    table, the leader row, imbalance's ``live_workers``) must budget this
    window — bounds that only read job rows need not.
    """
    return heartbeat_interval * (max_heartbeat_failures + 3)


#: The co-tenancy stretch between a fleet-progress bound's arithmetic and
#: its observation on a shared runner (dd4572ff's stall band, the same
#: measured runner weather test_cancel_storm's storm deadline derives
#: from). A bound that budgets progress — a settle, a reclaim sweep, a
#: re-pickup after a requeue — multiplies its derived arithmetic by this,
#: so a loaded runner stretches the bound instead of voiding the
#: scenario; a bound that catches a leak keeps its bite either way, the
#: failure mode is "never", and no finite stretch tolerates it.
TIER_LOAD_STRETCH = 2.0

#: The deployment-shaped cancel margins: the escalation-to-abandoned the
#: graces' expiry produces must not fire on a healthy holder whose loop
#: stalls a few seconds under co-tenant load (the harness's 1s+1s pair is
#: the chaos tier's precision - a body must hit the forced ladder within
#: seconds). These are the pair the operational-loop family runs (the
#: shipped settings defaults are 20s+20s): a stalled beat still honours
#: the cooperative phases. The lease is the family's cascade-legal
#: companion (cancellation + cleanup < lease; the command budget
#: 0.5 + 4 * (2.0 + 0.5) = 10.5 <= 24), and the shutdown budget the
#: graces imply.
DEPLOYMENT_CANCELLATION_GRACE_S = 10.0
DEPLOYMENT_CLEANUP_GRACE_S = 10.0
DEPLOYMENT_LOCK_LEASE_S = 24.0
DEPLOYMENT_HEARTBEAT_INTERVAL_S = 2.0
DEPLOYMENT_TERMINATION_GRACE_S = 40.0


def scoped_dsn(pg_dsn: str, schema: str) -> str:
    """The DSN with ``application_name`` pinned to the schema, so a
    scenario that must kill connections (failover shapes) can target its
    own workers without touching sibling xdist workers."""
    parsed = urlparse(pg_dsn)
    query = (
        f"application_name={schema}"
        if not parsed.query
        else f"{parsed.query}&application_name={schema}"
    )
    return urlunparse(
        parsed._replace(query=query)
    )  # Why: namedtuple._replace is the sanctioned API.


class WorkerProc(NamedTuple):
    """A spawned worker subprocess plus the readiness socket it was given.

    ``log_path``: the worker's durable stderr log file (either the caller's
    ``log_sink`` or the socket-adjacent tee log created by ``spawn_worker``).
    Keeping the real log path on the handle ensures crash diagnostics still
    read the worker's log even when a proxy swaps ``sock_path``.

    ``log_drain``: the tee reader thread that owns the log's finality.
    The harness joins it at the process's death, so a log read after
    graceful_stop/reap is the worker's final stderr, never a mid-drain
    snapshot; None for hand-built WorkerProcs that carry no reader."""

    proc: subprocess.Popen[bytes]
    sock_path: str
    log_path: str | None = None
    log_drain: threading.Thread | None = None

    @property
    def returncode(self) -> int | None:
        return self.proc.returncode

    def poll(self) -> int | None:
        return self.proc.poll()


def spawn_worker(
    pg_dsn: str,
    schema: str,
    *,
    redis_url: str | None = None,
    tag: str = "sys",
    extra_env: dict[str, str] | None = None,
    log_sink: str | None = None,
    entry: str = _WORKER_ENTRY,
) -> WorkerProc:
    """One worker subprocess: a real OS process running the real bootstrap.

    The DSN is application_name-scoped; the health socket is unique per
    spawn (the tag plus the pid), so concurrent scenarios never gate on
    each other's readiness.

    Every spawn path leaves no pipe undrained. With a ``log_sink`` both
    streams ride that file. Without one, the worker's stdout is
    ``DEVNULL`` — the worker's log surface is stderr (the bootstrap's
    logging handler defaults to stderr, ``faulthandler`` dumps there,
    and an uncaught traceback lands there too; stdout has no designed
    payload, and an unread stdout PIPE is exactly the wedge class this
    harness exists to prevent) — and the stderr PIPE is teed to a file
    next to the health socket by a daemon reader thread for the
    process's whole life: a scenario that needs the worker's own log
    lines - a wedged-loop forensic, a failed-tick cascade - reads the
    file instead of the pipe, and a full pipe can never block a chatty
    worker mid-write.

    ``log_sink``: a file path redirecting both streams into (the child
    owns the file; the tee's socket-adjacent log is skipped). Scenarios
    whose workers log continuously (chaos windows, failing heartbeats)
    pass one so the record lives at the scenario's own path; the drain
    itself is unconditional — no spawn path leaves a pipe a reader must
    keep up with, the harness-manufactured-wedge class.
    """
    sock_path = unique_health_sock_path(f"syse2e-{tag}")
    env = {**os.environ, **_BASE_ENV}
    env.update(
        {
            "TASKQ_PG_DSN": scoped_dsn(pg_dsn, schema),
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_HEALTH_SOCKET_PATH": sock_path,
        }
    )
    if redis_url is not None:
        env["TASKQ_REDIS_URL"] = redis_url
    if extra_env is not None:
        env.update(extra_env)
    # stdout is DEVNULL unless a log_sink file replaces it below: a second
    # PIPE there would be an undrained pipe (the tee reads stderr only),
    # and the wedge it can produce is the exact defect the drain rule
    # exists to prevent. See the docstring for why stdout has no designed
    # payload.
    stdout: IO[str] | int = subprocess.DEVNULL
    stderr: IO[str] | int = subprocess.PIPE
    log_file: IO[str] | None = None
    if log_sink is not None:
        log_file = open(log_sink, "w")  # noqa: SIM115  # Why: closed immediately below - Popen dups the descriptor into the child, and the parent's handle has no reader lifetime of its own.
        stdout = log_file
        stderr = log_file
    proc = subprocess.Popen(  # noqa: S603  # Why: fixed argv, no shell, binary is this interpreter, module is project-owned; no untrusted input.
        [sys.executable, "-m", entry],
        env=env,
        cwd=os.environ.get("TASKQ_REPO_ROOT", os.getcwd()),
        stderr=stderr,
        stdout=stdout,
    )
    log_drain: threading.Thread | None = None
    log_path: str | None = log_sink
    if log_file is not None:
        # The child owns the dup'ed descriptors now.
        log_file.close()
    else:
        # No sink given: drain the stderr PIPE with the daemon tee so a
        # chatty worker can never wedge on a full 64K pipe (stdout is
        # DEVNULL - there is no second pipe). The reader thread rides
        # the WorkerProc: the harness joins it at the process's
        # death, so the log file is final at assertion time.
        log_path = f"{sock_path}.worker.log"
        log_drain = _tee_stderr(proc, log_path)
    return WorkerProc(proc=proc, sock_path=sock_path, log_path=log_path, log_drain=log_drain)


def _tee_stderr(proc: subprocess.Popen[bytes], log_path: str) -> threading.Thread:
    """Drain *proc*'s stderr into *log_path* for the process's whole
    life. Returns the started reader thread: its EOF is the log file's
    finality, and the harness joins it after the process is gone."""

    def _pump() -> None:
        with open(log_path, "wb") as log:
            stream = proc.stderr
            assert stream is not None
            while True:
                chunk = stream.read(4096)
                if not chunk:
                    return
                log.write(chunk)
                log.flush()

    reader = threading.Thread(target=_pump, daemon=True)
    reader.start()
    return reader


def _join_log_drain(worker: WorkerProc, *, fail_loud: bool) -> None:
    """The log's EOF sync, structural: after the process is dead, the
    reader reaches its own EOF and the file is final. A reader that
    never reaches EOF inside the bound is a harness defect: named
    loudly on a normal stop (an error), and named while cleanup still
    completes on the reap path."""
    drain = worker.log_drain
    if drain is None:
        return
    drain.join(timeout=5.0)
    if drain.is_alive():
        note = (
            "the worker's log reader never reached EOF within 5s: the log "
            f"file at {worker.log_path or worker.sock_path + '.worker.log'} "
            "may be partial"
        )
        if fail_loud:
            raise RuntimeError(note)
        print(f"[harness] {note}")


async def spawn_joined_worker(
    conn: asyncpg.Connection,
    dsn: str,
    schema: str,
    tag: str,
    extra_env: dict[str, str] | None = None,
    entry: str = _WORKER_ENTRY,
    log_sink: str | None = None,
) -> WorkerProc:
    """One fleet replica, held to the operator's own deployment standard.

    Not just "the process booted and its health socket answers": the
    replica must JOIN the fleet - a registered row whose ``last_seen_at``
    the heartbeat actually advances. The distinction is not decorative:
    on a cold, contended container a replica can take its boot steps
    slowly enough - or stall them long enough - that it is registered and
    health-green while its first beats are still minutes away from
    landing, and on a loaded host the stale-worker cleanup's reaping
    window (``stale_worker_reap_window_s``: 3s at the tier's own 0.5s
    beat) can reap a healthy replica's row mid-scenario, leaving a
    GHOST: a live process heartbeating a deleted row, which no wait can
    repair. What the operator's orchestrator sees on a starved host is
    the same thing this helper sees: a pod that never went Ready. The
    remedy is the restart, and this helper does exactly that: verify the
    heartbeat advances, else reap and respawn, and fail only when no
    spawn joins.
    """
    last_error = ""
    for _attempt in range(3):
        worker = spawn_worker(
            dsn, schema, tag=tag, extra_env=extra_env, entry=entry, log_sink=log_sink
        )
        try:
            wait_worker_ready(worker)
            pid = worker.proc.pid

            async def _registered(pid: int = pid) -> bool:
                row = await conn.fetchval(
                    f'SELECT last_seen_at FROM "{schema}".workers WHERE pid = $1',  # noqa: S608  # Why: every query's schema identifier comes from the settings boundary the caller validated, and every value is $-bound.
                    pid,
                )
                return row is not None

            try:
                await asyncio.wait_for(_registered(), timeout=BOOT_READY_BOUND_S)
                seen_1 = await conn.fetchval(
                    f'SELECT last_seen_at FROM "{schema}".workers WHERE pid = $1',  # noqa: S608  # Why: every query's schema identifier comes from the settings boundary the caller validated, and every value is $-bound.
                    pid,
                )
                await asyncio.sleep(5.0)  # two and a half beats at the fleet's cadence
                seen_2 = await conn.fetchval(
                    f'SELECT last_seen_at FROM "{schema}".workers WHERE pid = $1',  # noqa: S608  # Why: every query's schema identifier comes from the settings boundary the caller validated, and every value is $-bound.
                    pid,
                )
                if seen_2 is not None and seen_1 is not None and seen_2 > seen_1:
                    return worker
                last_error = (
                    f"replica {tag}'s heartbeat never advanced its registered row "
                    f"(booted green, never joined the fleet); restarted"
                )
            except TimeoutError as exc:
                last_error = f"replica {tag} never registered its fleet row: {exc!r}"
        except BaseException:
            # The subprocess is ours from spawn_worker on, so whatever ended
            # the join (a cancelled caller, a readiness crash, a ledger
            # error) it is reaped before the caller sees the failure.
            reap(worker)
            raise
        reap(worker)
    raise AssertionError(f"the replica never joined the fleet in 3 spawns: {last_error}")


async def spawn_joined_worker_from_pool(
    pool: asyncpg.Pool,
    dsn: str,
    schema: str,
    tag: str,
    extra_env: dict[str, str] | None = None,
    entry: str = _WORKER_ENTRY,
    log_sink: str | None = None,
) -> WorkerProc:
    """Acquire a pooled connection, join one worker, and clean up on release failure.

    Each join reads the workers table on its own pooled connection so it never
    shares a connection with concurrent scenario queries or open control
    transactions. Returning that connection to the pool is itself an await
    after the join succeeds, so any error or cancellation there must still reap
    the spawned subprocess before the caller loses the handle.
    """
    worker: WorkerProc | None = None
    try:
        async with pool.acquire() as conn:
            worker = await spawn_joined_worker(
                conn,
                dsn,
                schema,
                tag=tag,
                extra_env=extra_env,
                entry=entry,
                log_sink=log_sink,
            )
            return worker
    except BaseException:
        if worker is not None:
            reap(worker)
        raise


async def spawn_joined_worker_with_id(
    conn: asyncpg.Connection,
    dsn: str,
    schema: str,
    tag: str,
    extra_env: dict[str, str] | None = None,
    entry: str = _WORKER_ENTRY,
    log_sink: str | os.PathLike[str] | None = None,
) -> tuple[WorkerProc, str]:
    """Spawn one joined worker and return it with its ``workers.id`` row value.

    Retains ownership of the subprocess until the ``workers`` row lookup
    succeeds so any lookup error or cancellation reaps the process and removes
    its health socket before returning.
    """
    worker: WorkerProc | None = None
    try:
        worker = await spawn_joined_worker(
            conn,
            dsn,
            schema,
            tag,
            extra_env=extra_env,
            entry=entry,
            log_sink=os.fspath(log_sink) if log_sink is not None else None,
        )
        worker_id = await conn.fetchval(
            f'SELECT id::text FROM "{schema}".workers WHERE pid = $1',  # noqa: S608  # Why: every query's schema identifier comes from the settings boundary the caller validated, and every value is $-bound.
            worker.proc.pid,
        )
        if worker_id is None:
            raise AssertionError(f"worker {tag} (pid {worker.proc.pid}) has no workers row")
        return worker, str(worker_id)
    except BaseException:
        if worker is not None:
            reap(worker)
        raise


#: The crash record's tail bound: the readiness gate's failure report
#: carries the worker's log tail, bounded at the same 20,000 chars the
#: ``taskq ui serve`` startup diagnostic ships - the whole output for a
#: bootstrap-sized crash, never an unbounded read.
_CRASH_RECORD_TAIL_CHARS = 20_000


def _log_tail(log_path: str, limit: int) -> str:
    """The last *limit* bytes of *log_path* (the whole file when it is
    smaller), decoded leniently at the slice boundary. An unreadable log
    is reported as such - never silently dropped, and never raised over
    the crash record it would decorate."""
    try:
        with open(log_path, "rb") as log:
            log.seek(0, os.SEEK_END)
            size = log.tell()
            log.seek(max(0, size - limit))
            return log.read().decode(errors="replace")
    except OSError:
        return f"<the log at {log_path!r} could not be read>"


def _worker_exit_detail(worker: WorkerProc) -> str:
    """Reap an exited worker handle and format its log path and bounded tail.

    Uses the single reader that owns the worker's stderr: the tee log after
    joining its drain thread, the caller's log_sink file, or a single
    ``communicate()`` on raw pipes when neither log file exists.
    """
    proc = worker.proc
    with contextlib.suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=5)  # poll() already saw the exit; this only reaps the handle
    if worker.log_drain is not None:
        # The tee owns the pipe; its EOF is the log file's finality.
        _join_log_drain(worker, fail_loud=False)
        log_path = worker.log_path or (worker.sock_path + ".worker.log")
    elif worker.log_path is not None:
        # Both streams ride the caller's sink file; the record is there.
        log_path = worker.log_path
    else:
        # No tee, no sink: the caller's raw pipes are ours to read once.
        if proc.stderr is None:
            detail = "<the handle has no captured stderr stream>"
        else:
            _stdout, stderr = proc.communicate(timeout=5)
            detail = stderr.decode(errors="replace")
        return f": {detail!r}"
    return f"; its log is {log_path!r} (tail): {_log_tail(log_path, _CRASH_RECORD_TAIL_CHARS)!r}"


def _exited_before_readiness(worker: WorkerProc) -> RuntimeError:
    """The gate's crash record: the exit code, the log that owns the
    worker's stderr, and that log's (bounded) tail."""
    detail = _worker_exit_detail(worker)
    return RuntimeError(f"worker exited rc={worker.proc.returncode} before readiness{detail}")


async def _assert_workers_alive(watched: tuple[WorkerProc, ...], description: str) -> None:
    """Fail fast with exit code and bounded log tail if any watched worker died."""
    for worker in watched:
        if worker.poll() is not None:
            detail = await asyncio.to_thread(_worker_exit_detail, worker)
            raise AssertionError(
                f"worker pid {worker.proc.pid} exited rc={worker.returncode} "
                f"while waiting for: {description}{detail}"
            )


async def wait_until[T](
    description: str,
    condition: Callable[[], Awaitable[T | None] | T | None],
    *,
    cap_secs: float = 90.0,
    interval_secs: float = 0.05,
    workers: Sequence[WorkerProc] | None = None,
) -> T:
    """Poll *condition* until it returns a truthy value or *cap_secs* expires.

    When *workers* is supplied, checks each watched worker before every poll
    and fails fast with the worker's exit code and bounded log tail if any
    watched worker exits unexpectedly. Scenarios that intentionally SIGKILL a
    worker to test reclaim should pass only the surviving workers.
    """
    deadline = time.monotonic() + cap_secs
    last: object = None
    watched = tuple(workers) if workers is not None else ()
    while time.monotonic() < deadline:
        await _assert_workers_alive(watched, description)
        raw = condition()
        result: T | None = await raw if isinstance(raw, Awaitable) else raw
        if result is not None and result:
            return result
        last = result
        await asyncio.sleep(interval_secs)
    await _assert_workers_alive(watched, description)
    raise AssertionError(f"{description} within {cap_secs}s (last={last!r})")


def wait_for_socket(socket_path: str, worker: WorkerProc) -> None:
    """Block until the worker's health socket accepts, or fail loudly with
    the worker's crash record (a bootstrap crash must not surface as a
    bare socket timeout). Takes the whole ``WorkerProc`` - not a bare
    handle - because the crash record must be read by the ONE reader that
    owns the worker's stderr (the tee's log, or the caller's sink file),
    and that ownership is exactly what the bare handle drops."""
    deadline = time.monotonic() + BOOT_READY_BOUND_S
    while time.monotonic() < deadline:
        if worker.proc.poll() is not None:
            raise _exited_before_readiness(worker)
        try:
            with socket.socket(socket.AF_UNIX) as sock:
                sock.settimeout(0.1)
                sock.connect(socket_path)
            return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"health socket {socket_path!r} did not appear within 30s")


def wait_worker_ready(worker: WorkerProc) -> None:
    """Readiness gate: the worker's own health socket answers."""
    wait_for_socket(worker.sock_path, worker)


#: Default client-side bound on one ``/ready`` round trip over a health socket.
#: Callers with a tighter remaining deadline pass that smaller bound so a
#: silent socket cannot overrun the caller's cap.
_READY_READ_TIMEOUT_S = 10.0

#: Poll slice used when a synchronous health round trip checks a stop event
#: (for example, proxy teardown interrupting an in-flight upstream read).
_HEALTH_IO_SLICE_S = 0.1

#: Upstream read bound and teardown join bound for ``hold_ready_registration``:
#: the upstream bound is strictly shorter than the join bound, and the stop
#: event interrupts an in-flight upstream read within one ``_HEALTH_IO_SLICE_S``.
_PROXY_UPSTREAM_TIMEOUT_S = 2.0
_PROXY_JOIN_TIMEOUT_S = 5.0


def _health_round_trip(
    socket_path: str,
    request: bytes,
    *,
    timeout: float = _READY_READ_TIMEOUT_S,
    stop_event: threading.Event | None = None,
) -> bytes:
    """One total-deadline-bounded request/response exchange over a health socket.

    ``OSError`` (including ``TimeoutError``) propagates: each caller owns its
    own failure shape. When *stop_event* is supplied, blocking socket calls
    slice their timeout to ``_HEALTH_IO_SLICE_S`` so setting *stop_event*
    aborts an in-flight read promptly.
    """
    deadline = time.monotonic() + timeout

    def _next_slice() -> float:
        if stop_event is not None and stop_event.is_set():
            raise TimeoutError("health round trip stopped")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("health round trip timed out")
        if stop_event is not None:
            return min(remaining, _HEALTH_IO_SLICE_S)
        return remaining

    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(_next_slice())
        sock.connect(socket_path)
        view = memoryview(request)
        sent = 0
        while sent < len(request):
            sock.settimeout(_next_slice())
            try:
                written = sock.send(view[sent:])
            except TimeoutError:
                if (
                    stop_event is not None
                    and not stop_event.is_set()
                    and time.monotonic() < deadline
                ):
                    continue
                raise
            if written == 0:
                raise OSError("health socket closed while sending request")
            sent += written
        chunks: list[bytes] = []
        while True:
            sock.settimeout(_next_slice())
            try:
                chunk = sock.recv(65536)
            except TimeoutError:
                if (
                    stop_event is not None
                    and not stop_event.is_set()
                    and time.monotonic() < deadline
                ):
                    continue
                raise
            if not chunk:
                break
            chunks.append(chunk)
    return b"".join(chunks)


def _parse_ready_response(resp: bytes) -> dict[str, Any] | None:
    """Decode the JSON body of an HTTP ``/ready`` response, or return ``None``."""
    _headers, sep, body = resp.partition(b"\r\n\r\n")
    if not sep:
        return None
    try:
        parsed = json.loads(body)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def read_ready_body(
    socket_path: str, *, timeout: float = _READY_READ_TIMEOUT_S
) -> dict[str, Any] | None:
    """One synchronous ``GET /ready`` over the worker's health socket, or ``None``.

    A socket that refuses, stalls past *timeout*, dies mid-read, or answers
    something that is not the readiness body is a failed poll, not a scenario
    failure: the caller's own deadline owns the failure shape.
    """
    try:
        resp = _health_round_trip(socket_path, b"GET /ready HTTP/1.0\r\n\r\n", timeout=timeout)
    except OSError:
        return None
    return _parse_ready_response(resp)


async def _read_ready_body_async(socket_path: str) -> dict[str, Any] | None:
    """One async ``GET /ready`` over the worker's health socket, or ``None``.

    Callers bound this with ``asyncio.timeout(...)``. Uses
    ``asyncio.open_unix_connection`` rather than a thread-pool socket read so
    task cancellation and deadline expiry close the transport promptly without
    leaving blocked executor threads behind.
    """
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.open_unix_connection(socket_path)
        writer.write(b"GET /ready HTTP/1.0\r\n\r\n")
        await writer.drain()
        chunks: list[bytes] = []
        while True:
            chunk = await reader.read(65536)
            if not chunk:
                break
            chunks.append(chunk)
    except OSError:
        return None
    finally:
        if writer is not None:
            writer.close()
            with contextlib.suppress(OSError, TimeoutError):
                await asyncio.wait_for(writer.wait_closed(), timeout=0.25)
    return _parse_ready_response(b"".join(chunks))


async def wait_registered(worker: WorkerProc, want: int, cap_secs: float = 30.0) -> None:
    """Block until the worker's own ``/ready`` reports ``want`` registered jobs.

    ``_wait_running`` proves only that the rows are ``running``, which the
    claim stamp writes before the row reaches a consumer's take-to-register
    handoff: a row still parked in ``local_queue`` is running too, and a
    SIGTERM landing there hands it back as a queued claim refund instead of
    interrupting a body. Readiness's ``active_jobs`` is
    ``ActiveJobRegistry.count()``, so waiting on it puts the rows past the
    queue and inside the cancel ladder's and the drain's reach.

    Each poll is bounded by the remaining caller deadline (capped at
    ``_READY_READ_TIMEOUT_S``) over an async Unix socket so a silent socket
    cannot overrun ``cap_secs`` and cancelling the task closes the transport
    promptly without leaving background socket reads running.
    """
    description = f"{want} registered active job(s)"
    deadline = time.monotonic() + cap_secs
    seen: object = None
    while True:
        # A worker that died registers nothing: surface its crash record
        # now, never the cap's misleading still-in-the-queue assertion.
        await _assert_workers_alive((worker,), description)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            async with asyncio.timeout(min(_READY_READ_TIMEOUT_S, remaining)):
                body = await _read_ready_body_async(worker.sock_path)
        except TimeoutError:
            body = None
        if body is not None:
            seen = body.get("active_jobs")
            if isinstance(seen, int) and seen >= want:
                return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        await asyncio.sleep(min(0.05, remaining))
    await _assert_workers_alive((worker,), description)
    raise AssertionError(
        f"the worker did not report {want} registered job(s) within {cap_secs}s "
        f"(last /ready active_jobs={seen!r}): the rows may still be in the local queue, "
        "or the in-flight set may have drained before the trigger"
    )


class RegistrationHold(NamedTuple):
    """What :func:`hold_ready_registration` observed once the scenario ran:
    every SIGTERM that arrived while the hold was still up, and whether the
    scenario's own ``/ready`` polling ever waited the hold out."""

    early_signals: list[int]
    registration_wait_observed: threading.Event


@contextlib.contextmanager
def hold_ready_registration(
    monkeypatch: MonkeyPatch,
    scenario_module: ModuleType,
    *,
    worker_tag: str,
) -> Generator[RegistrationHold]:
    """Interpose a ``/ready`` proxy on the *worker_tag* spawn that reports
    ``active_jobs: 0`` for the first two polls, and record any SIGTERM that
    reaches that generation while the hold is still up.

    The double a scenario needs to prove it waits for registration before
    signalling: a scenario that signals on the claim write alone (rows
    running, registry still empty) sends its SIGTERM inside the held window
    and lands in ``early_signals``; a scenario that polls ``/ready`` until
    the registry fills waits the hold out (the third poll releases it) and
    signals after. *scenario_module* is the module whose ``spawn_worker``
    binding the scenario under test actually spawns its workers through.
    """
    registration_held = threading.Event()
    registration_held.set()
    registration_wait_observed = threading.Event()
    stop_proxy = threading.Event()
    early_signals: list[int] = []
    held_polls = 0
    target_proc: subprocess.Popen[bytes] | None = None
    proxy_sock_path: str | None = None
    real_sock_path: str | None = None
    proxy_server: socket.socket | None = None
    proxy_thread: threading.Thread | None = None

    def _forward_ready(req: bytes, upstream_path: str) -> bytes:
        nonlocal held_polls
        resp = _health_round_trip(
            upstream_path,
            req,
            timeout=_PROXY_UPSTREAM_TIMEOUT_S,
            stop_event=stop_proxy,
        )
        if b"GET /ready" not in req or not registration_held.is_set():
            return resp
        _headers, sep, body = resp.partition(b"\r\n\r\n")
        if not sep:
            return resp
        try:
            payload = json.loads(body)
        except ValueError:
            return resp
        if not isinstance(payload, dict):
            return resp
        held_polls += 1
        if held_polls < 3:
            payload["active_jobs"] = 0
            rewritten = json.dumps(payload).encode()
            return b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n" + rewritten
        registration_wait_observed.set()
        registration_held.clear()
        return resp

    def _serve_proxy(server: socket.socket, upstream_path: str) -> None:
        while not stop_proxy.is_set():
            try:
                client, _ = server.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with client:
                client.settimeout(_HEALTH_IO_SLICE_S)
                req = b""
                req_deadline = time.monotonic() + 1.0
                with contextlib.suppress(OSError):
                    while (
                        b"\r\n\r\n" not in req
                        and not stop_proxy.is_set()
                        and time.monotonic() < req_deadline
                    ):
                        try:
                            chunk = client.recv(4096)
                        except TimeoutError:
                            continue
                        if not chunk:
                            break
                        req += chunk
                if not req or stop_proxy.is_set():
                    continue
                with contextlib.suppress(OSError):
                    resp = _forward_ready(req, upstream_path)
                    if not stop_proxy.is_set():
                        client.settimeout(0.5)
                        client.sendall(resp)

    real_spawn_worker = scenario_module.spawn_worker

    def _proxying_spawn_worker(*args: Any, **kwargs: Any) -> WorkerProc:
        nonlocal target_proc, proxy_sock_path, real_sock_path, proxy_server, proxy_thread
        worker = real_spawn_worker(*args, **kwargs)
        if target_proc is None and kwargs.get("tag") == worker_tag:
            try:
                wait_worker_ready(worker)
                target_proc = worker.proc
                real_sock_path = worker.sock_path
                proxy_sock_path = unique_health_sock_path(f"syse2e-{worker_tag}-proxy")
                srv = socket.socket(socket.AF_UNIX)
                proxy_server = srv
                srv.bind(proxy_sock_path)
                srv.listen(16)
                srv.settimeout(_HEALTH_IO_SLICE_S)
                proxy_thread = threading.Thread(
                    target=_serve_proxy,
                    args=(srv, real_sock_path),
                    name=f"{worker_tag}-ready-proxy",
                    daemon=True,
                )
                proxy_thread.start()
                preserved_log_path = (
                    worker.log_path
                    if worker.log_path is not None
                    else (
                        f"{worker.sock_path}.worker.log" if worker.log_drain is not None else None
                    )
                )
                return worker._replace(sock_path=proxy_sock_path, log_path=preserved_log_path)
            except BaseException:
                # The caller cannot reap a handle the wrapped spawn never returned.
                reap(worker)
                raise
        return worker

    real_send_signal = subprocess.Popen.send_signal

    def _record_signal_while_unregistered(proc: subprocess.Popen[bytes], sig: int) -> None:
        if proc is target_proc and sig == signal.SIGTERM and registration_held.is_set():
            early_signals.append(sig)
            registration_held.clear()
        real_send_signal(proc, sig)

    monkeypatch.setattr(scenario_module, "spawn_worker", _proxying_spawn_worker)
    monkeypatch.setattr(subprocess.Popen, "send_signal", _record_signal_while_unregistered)
    body_failed = False
    try:
        yield RegistrationHold(early_signals, registration_wait_observed)
    except BaseException:
        body_failed = True
        raise
    finally:
        registration_held.clear()
        stop_proxy.set()
        if proxy_server is not None:
            with contextlib.suppress(OSError):
                proxy_server.close()
        thread_still_alive = False
        if proxy_thread is not None:
            proxy_thread.join(timeout=_PROXY_JOIN_TIMEOUT_S)
            thread_still_alive = proxy_thread.is_alive()
        for path in (proxy_sock_path, real_sock_path):
            if path is not None:
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(path)
        if thread_still_alive and proxy_thread is not None:
            note = (
                f"ready proxy thread {proxy_thread.name!r} did not exit within "
                f"{_PROXY_JOIN_TIMEOUT_S}s during teardown"
            )
            if body_failed:
                print(f"[harness] {note}")
            else:
                raise RuntimeError(note)


def graceful_stop(worker: WorkerProc, timeout: float = 60.0) -> int:
    """SIGTERM, then wait; a worker past its termination grace is SIGKILLed
    and the exit code reports that (the caller's invariant decides whether
    a -9 is acceptable). The log reader is joined at its own EOF before
    the call returns, on the clean path and on the SIGKILL path alike,
    so the log file is final the moment the caller reads it."""
    proc = worker.proc
    proc.terminate()
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)
        rc = proc.returncode if proc.returncode is not None else -9
    _join_log_drain(worker, fail_loud=True)
    return rc


def reap(worker: WorkerProc) -> None:
    """Teardown: make sure nothing survives the test, however the body
    ended. The log reader is joined too; a reader stuck past its bound
    is named in the output (never silently suppressed), but the reap
    still completes. The health socket is removed after the process is
    gone, including when a spawn wrapper fails after joining."""
    proc = worker.proc
    if proc.poll() is None:
        proc.kill()
    with contextlib.suppress(subprocess.TimeoutExpired):  # reap of last resort
        proc.wait(timeout=10)
    _join_log_drain(worker, fail_loud=False)
    with contextlib.suppress(FileNotFoundError):
        os.unlink(worker.sock_path)


def reap_workers(workers: Sequence[WorkerProc]) -> None:
    """Reap every spawned worker and remove its unique health socket file."""
    first_error: BaseException | None = None
    for worker in workers:
        try:
            reap(worker)
        except BaseException as exc:
            if first_error is None:
                first_error = exc
    if first_error is not None:
        raise first_error

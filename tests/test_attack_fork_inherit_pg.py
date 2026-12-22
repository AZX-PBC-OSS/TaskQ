"""ATTACK tests: the fork lands in a REAL worker, against REAL Postgres.

The unit pins (``test_attack_fork_inherit.py``) prove the guard's logic;
this module proves the guard's PLACEMENT - that the resources a real
worker and a real client build actually carry it, and that the documented
scenario (a job body that forks mid-flight) ends in the refusal, the
parent-side report, and a worker that keeps consuming.

Four attacks:

1. The inheritance inventory, made real: a pool TaskQ built, forked
   mid-flight - the child's fd table is enumerated and every socket the
   parent owned is IN the child (the leak the guard exists to answer).
2. The wire refusal against a live server: the forked child grabs the
   inherited connection and is refused before a byte moves.
3. The full loop: a worker consumes a job whose body forks; the child
   refuses the inherited client pool, the worker reports
   ``fork-detected-in-worker-process``, and the next job still succeeds -
   the parent is not punished for its child's fork.
4. The subprocess cousin's dark side: a process that marks its PG socket
   inheritable, spawns a long-lived child with ``close_fds=False``, and
   dies without closing the connection - the child's copy of the PG socket
   keeps the backend alive for a pool that no longer exists (the leak
   Python's default close_fds prevents).
"""

import asyncio
import contextlib
import os
import signal
import sys
import textwrap
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._forkguard import (
    ForkedInheritedProcessError,
    guarded_connection_class,
    install_fork_guard,
)
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.migrate import apply_pending
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.health import unique_health_sock_path
from taskq.worker.run import worker_main_async

pytestmark = pytest.mark.integration


# ── the actor the fork happens inside ─────────────────────────────────


class _ForkProbeState:
    """The fork-memory channel between the harness test and the actor body.

    The actor body runs in the WORKER process (this one), the test set the
    fields before the worker started; the forked GRANDchild inherits them
    the way it inherits every other byte of the worker's heap.
    """

    verdict_path: str | None = None
    """Where the child writes its verdict; the only pipe back to the test."""
    client_pool: Any = None
    """The TaskQ-built client pool the child attacks."""


_PROBE = _ForkProbeState()


class _ForkProbePayload(BaseModel):
    pass


def _noop_actor_def():
    from taskq.actor import actor

    @actor(name="_fork_attack_noop")
    async def _noop_actor_impl(payload: _ForkProbePayload) -> None:
        return None

    return _noop_actor_impl


def _fork_body_actor():
    """Built lazily so the module globals above are already set."""
    from taskq.actor import actor

    @actor(name="_fork_body_actor")
    async def _fork_body_actor_impl(payload: _ForkProbePayload) -> None:
        assert _PROBE.verdict_path is not None
        assert _PROBE.client_pool is not None
        # The parent holds one connection out of the TaskQ-built pool while
        # it forks - the exact mid-flight shape: the child inherits this
        # connection's socket mid-protocol.
        conn = await _PROBE.client_pool.acquire()
        pid = os.fork()
        if pid == 0:
            # still inside the worker's coroutine, loop not running in this
            # process, the inherited connection's socket one write away from
            # corruption. The refusal must fire synchronously, before any wire
            # byte.
            verdict = "allowed"
            try:
                await conn.fetch("SELECT 1")
            except ForkedInheritedProcessError:
                verdict = "refused"
            except BaseException as exc:
                verdict = f"other:{type(exc).__name__}:{exc}"
            fd = os.open(_PROBE.verdict_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            os.write(fd, verdict.encode())
            os.close(fd)
            # The child is scaffolding: never return into the worker's
            # coroutine machinery (its loop is the parent's). SIGKILL is the
            # exit that cannot be intercepted by anything in the tree.
            os.kill(os.getpid(), signal.SIGKILL)  # pragma: no cover - the child never returns
        # Parent: the fork happened mid-body. Reap the child, release the
        # connection the child inherited (its copy died with it, never used),
        # then finish the job normally - the worker's loops own the report.
        os.waitpid(pid, 0)  # noqa: ASYNC222  # Why: waitpid must block here - the child's verdict write must land before the parent releases the shared connection; asyncio's process APIs do not reap a raw fork().
        await _PROBE.client_pool.release(conn)
        return None

    return _fork_body_actor_impl


# ── 1 + 2: the inheritance inventory and the live refusal ────────────

#: The inheritance inventory walks ``/proc/self/fd``: a Linux-only kernel
#: interface. Without it the child's fd table cannot be read, so the pin's
#: precondition does not exist on platforms that export no /proc.
_needs_proc_fds = pytest.mark.skipif(
    not os.path.isdir("/proc/self/fd"),
    reason="the inheritance inventory reads /proc/self/fd; this platform does not expose it",
)


def _socket_inodes() -> set[str]:
    """The inode ids of every socket fd THIS process holds."""
    inodes: set[str] = set()
    for fd in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:  # pragma: no cover - the walk's own fd
            continue
        if target.startswith("socket:"):
            inodes.add(target)
    return inodes


@_needs_proc_fds
async def test_forked_child_inherits_the_pools_sockets_and_is_refused(pg_dsn: str) -> None:
    """One pin, two halves: the child's fd table carries the pool's sockets
    (the inventory, made real), and the child's use of the inherited
    connection is refused before the wire moves (the guard, on a live
    server)."""
    install_fork_guard()
    pool = await asyncpg.create_pool(
        dsn=pg_dsn, min_size=1, max_size=2, connection_class=guarded_connection_class()
    )
    assert pool is not None
    try:
        # A live, exercised connection leaves the parent's socket table...
        parent_sockets = _socket_inodes()
        # ...and one stays acquired while the fork happens: the exact
        # mid-flight shape, the child inherits a checked-out connection.
        conn = await pool.acquire()
        assert await conn.fetchval("SELECT 1") == 1

        r, w = os.pipe()
        pid = os.fork()
        if pid == 0:
            verdict = "no-run"
            try:
                child_sockets = _socket_inodes()
                inherited = child_sockets & parent_sockets
                if not inherited:
                    verdict = "no-inherited-sockets"
                else:
                    # The same asyncio.run shape a prefork server's child
                    # would use: a new loop in the child, the parent's
                    # connection underneath it.
                    async def child_uses() -> str:
                        try:
                            await conn.fetch("SELECT 1")
                            return "allowed"
                        except ForkedInheritedProcessError:
                            return "refused"

                    verdict = asyncio.run(child_uses())
            except BaseException as exc:  # Why: the child reports any failure whole.
                verdict = f"other:{type(exc).__name__}:{exc}"
            os.write(w, verdict.encode())
            os.close(w)
            os.kill(os.getpid(), signal.SIGKILL)
        os.close(w)
        with os.fdopen(r, "rb") as fh:
            child_verdict = fh.read().decode()
        os.waitpid(pid, 0)  # noqa: ASYNC222  # Why: the raw fork()'s child must be reaped before the parent's pool connection is reused; the pin is synchronous by construction.

        assert child_verdict != "no-inherited-sockets", (
            "the forked child held NONE of the pool's sockets: the "
            "inheritance inventory does not reproduce, the attack premise "
            "is wrong on this platform"
        )
        assert child_verdict == "refused", (
            f"the forked child used the parent's LIVE connection against a "
            f"real Postgres and was not refused (verdict {child_verdict!r})"
        )

        # The parent's pool never noticed: the same checked-out connection
        # still works, then goes home.
        assert await conn.fetchval("SELECT 2") == 2
        await pool.release(conn)
    finally:
        await pool.close()


async def test_forked_child_is_refused_on_the_live_copy_wire(pg_dsn: str) -> None:
    """The COPY bypass, made live: ``copy_from_query`` does not ride the
    query methods - its body drives ``self._protocol.copy_out`` directly,
    so a guard on the query methods alone leaves the COPY wire open to a
    forked child. The child grabs the inherited LIVE connection (exercised
    against real Postgres first) and runs a real COPY: the refusal must
    fire before the protocol sees the COPY statement."""
    install_fork_guard()
    pool = await asyncpg.create_pool(
        dsn=pg_dsn, min_size=1, max_size=2, connection_class=guarded_connection_class()
    )
    assert pool is not None
    try:
        conn = await pool.acquire()
        assert await conn.fetchval("SELECT 1") == 1

        r, w = os.pipe()
        pid = os.fork()
        if pid == 0:

            async def child_copies() -> str:
                chunks: list[bytes] = []
                try:
                    await conn.copy_from_query("SELECT 1", output=chunks.append)
                    return "allowed"
                except ForkedInheritedProcessError:
                    return "refused"

            verdict = "no-run"
            try:
                verdict = asyncio.run(child_copies())
            except BaseException as exc:  # Why: the child reports any failure whole.
                verdict = f"other:{type(exc).__name__}:{exc}"
            os.write(w, verdict.encode())
            os.close(w)
            os.kill(os.getpid(), signal.SIGKILL)  # pragma: no cover - the child never returns
        os.close(w)
        with os.fdopen(r, "rb") as fh:
            child_verdict = fh.read().decode()
        os.waitpid(pid, 0)  # noqa: ASYNC222  # Why: the raw fork()'s child must be reaped before the parent's pool connection is reused; the pin is synchronous by construction.

        assert child_verdict == "refused", (
            f"the forked child ran a real COPY against live Postgres on the "
            f"inherited connection and was not refused (verdict {child_verdict!r})"
        )

        # The parent's connection never noticed: the same checked-out
        # connection still works, then goes home.
        assert await conn.fetchval("SELECT 2") == 2
        await pool.release(conn)
    finally:
        await pool.close()


# ── 3: the full loop - fork in a job body, worker keeps consuming ─────


async def test_fork_in_a_job_body_refuses_reports_and_keeps_consuming(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The documented scenario, end to end on real Postgres:

    - a TaskQ client builds its pool (guard installed by ``open``);
    - a worker consumes a job whose body forks mid-flight;
    - the child refuses the inherited client pool;
    - the worker's loops report ``fork-detected-in-worker-process``;
    - a SECOND job, enqueued after the fork, still succeeds - the parent
      did not inherit the child's mess.
    """
    import logging

    from taskq import TaskQ

    verdict_path = unique_health_sock_path("fork_inherit") + ".verdict"
    _PROBE.verdict_path = verdict_path

    schema = module_pg_schema.schema_name
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()

    actor_ref = _fork_body_actor()
    noop_ref = _noop_actor_def()
    registry: dict[str, ActorRef[Any, Any]] = {
        actor_ref.name: actor_ref,  # type: ignore[dict-item]  # Why: the same Mapping variance suppression every registry test carries.
        noop_ref.name: noop_ref,  # type: ignore[dict-item]  # Why: as above.
    }

    worker_settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": pg_dsn,
            "schema_name": schema,
            "heartbeat_interval": "0.5",
            "heartbeat_command_timeout": "0.5",
            # The validator's cascade: lease > grace sums + the loop-lag
            # budget, all moved together (the same coherent set the e2e
            # fleet's env uses).
            "cancellation_grace_period": "1.0",
            "cleanup_grace_period": "1.0",
            "watchdog_loop_lag_budget": "4.0",
            "watchdog_loop_lag_warn_budget": "2.0",
            "watchdog_enabled": "false",
            "lock_lease": "8.0",
            "health_socket_path": unique_health_sock_path("fork_inherit"),
        }
    )

    async with TaskQ(dsn=pg_dsn, schema=schema) as tq:
        _PROBE.client_pool = tq._pool  # pyright: ignore[reportPrivateUsage]  # Why: the pin attacks the TaskQ-built pool itself; the attribute is the pin's subject.
        assert _PROBE.client_pool is not None

        # The fork job, and a plain job that proves the worker keeps
        # consuming after a fork landed mid-dispatch.
        handle_fork = await tq.enqueue(actor_ref, _ForkProbePayload())
        handle_after = await tq.enqueue(noop_ref, _ForkProbePayload())
        with caplog.at_level(logging.ERROR):
            code = await worker_main_async(
                worker_settings,
                actor_registry=registry,
                cron_registry=[],
                until_idle=True,
                idle_settle_window=0.3,
                idle_poll_interval=0.1,
                idle_max_runtime=30.0,
            )
        assert code == 0

        # The child's verdict, as written from inside the forked worker.
        with open(verdict_path, "rb") as fh:  # noqa: ASYNC230  # Why: one file read after the worker exited; there is no loop concurrency left to protect.
            assert fh.read().decode() == "refused", (
                "the forked child of a live worker used the inherited "
                "TaskQ-built pool and was not refused"
            )

        # The parent-side report: the worker learned a fork happened.
        events = [r.getMessage() for r in caplog.records]
        assert any("fork-detected-in-worker-process" in e for e in events), (
            "a fork inside a job body produced no fork-detected report: the "
            "at-fork parent hook or the loop's consume is broken"
        )

        # The ledger: the parent's attempts completed both jobs (the child
        # refused the wire and died; the parent's body ran to its terminal
        # write, and the worker went on to the next job).
        check = await asyncpg.connect(pg_dsn)
        try:
            rows = await check.fetch(
                f'SELECT id, status FROM "{schema}".jobs ORDER BY created_at'  # noqa: S608  # Why: schema validated as a PG identifier by the settings validator.
            )
        finally:
            await check.close()
        statuses = [r["status"] for r in rows]
        assert len(rows) == 2, f"the worker consumed the wrong number of jobs: {statuses}"
        assert all(s == "succeeded" for s in statuses), (
            f"the worker did not ride out the fork cleanly: {statuses}"
        )
        assert str(handle_fork.job_id) in {str(r["id"]) for r in rows}
        assert str(handle_after.job_id) in {str(r["id"]) for r in rows}


# ── 4: the subprocess cousin's dark side ──────────────────────────────


# The spawning parent: connect with a unique application_name so the
# backend count is scoped, mark the PG socket inheritable (Python sockets
# are non-inheritable by default; close_fds=False alone would pass nothing),
# spawn a long-lived sleeper, print its pid, and die without conn.close() -
# a graceful close sends PostgreSQL Terminate and would release the backend
# even with a duplicate fd. When a marker path is supplied, the parent
# publishes the sleeper pid atomically and stays alive for the requested
# hold duration so a cancelling caller can tear the process group down. The
# sleeper's stdio is DEVNULL so it cannot hold the parent's capture pipes
# open past the parent's exit.
_FORK_SLEEPER_SCRIPT = textwrap.dedent(
    """\
    import asyncio
    import os
    import socket
    import subprocess
    import sys
    import time
    from pathlib import Path
    from urllib.parse import urlparse

    dsn, app_name, close_fds_arg, marker_arg, parent_hold_arg, sleeper_lifetime_arg = sys.argv[1:7]
    close_fds = close_fds_arg == "1"
    parent_hold_s = float(parent_hold_arg)
    sleeper_lifetime_s = float(sleeper_lifetime_arg)

    def find_pg_socket_fd(dsn):
        parsed = urlparse(dsn)
        host = parsed.hostname or "localhost"
        port = parsed.port or 5432
        allowed_hosts = {host}
        for info in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM):
            allowed_hosts.add(info[4][0])
        fd_dir = "/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"
        for entry in os.listdir(fd_dir):
            if not entry.isdigit():
                continue
            try:
                dup = os.dup(int(entry))
            except OSError:
                continue
            sock = None
            try:
                sock = socket.socket(fileno=dup)
                peer = sock.getpeername()
            except OSError:
                peer = None
            finally:
                if sock is not None:
                    sock.close()
                else:
                    os.close(dup)
            if (
                isinstance(peer, tuple)
                and len(peer) >= 2
                and peer[0] in allowed_hosts
                and peer[1] == port
            ):
                return int(entry)
        raise RuntimeError("no PG socket fd found")

    async def main():
        import asyncpg

        conn = await asyncpg.connect(dsn, server_settings={"application_name": app_name})
        await conn.fetchval("SELECT 1")
        os.set_inheritable(find_pg_socket_fd(dsn), True)
        sleeper = subprocess.Popen(
            ["sleep", str(sleeper_lifetime_s)],
            close_fds=close_fds,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        print(sleeper.pid, flush=True)
        if marker_arg:
            marker = Path(marker_arg)
            staged = marker.with_name(f".{marker.name}.{os.getpid()}.tmp")
            staged.write_text(str(sleeper.pid))
            os.replace(staged, marker)
        if parent_hold_s > 0:
            time.sleep(parent_hold_s)
        os._exit(0)

    asyncio.run(main())
    """
)

# The cancellation arm's parent stays alive far longer than the 10 s
# readiness budget so cancellation, not a race against parent exit, owns the
# teardown; the sleeper lifetime outlasts every arm budget (30 s launch, 10 s
# readiness, 5 s backend polls) while explicit kill/killpg cleanup owns it.
_CANCELLATION_PARENT_HOLD_S = 30.0
_SLEEPER_LIFETIME_S = 60.0


def _read_marker_pid(marker: Path) -> int | None:
    """Return the sleeper PID published in *marker*, or None until complete."""
    try:
        raw = marker.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError):
        return None
    try:
        pid = int(raw)
    except ValueError:
        return None
    # pid_t is a signed 32-bit integer; reject anything os.kill would reject.
    return pid if 0 < pid <= 2**31 - 1 else None


def _kill_sleeper(pid: int | None) -> None:
    if pid is None:
        return
    with contextlib.suppress(ProcessLookupError):  # pragma: no cover - already gone
        os.kill(pid, signal.SIGKILL)


async def _run_fork_sleeper_arm(
    pg_dsn: str,
    *,
    application_name: str,
    close_fds: bool,
    marker: Path | None = None,
    parent_hold_s: float = 0.0,
    sleeper_lifetime_s: float = _SLEEPER_LIFETIME_S,
) -> int:
    """Run one parent arm to its abrupt exit; return the spawned sleeper's pid.

    When *marker* is given, the parent publishes the sleeper pid atomically
    there and stays alive for *parent_hold_s* before exiting; the sleeper
    itself lives for *sleeper_lifetime_s* with explicit teardown owning
    cleanup.
    """
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        _FORK_SLEEPER_SCRIPT,
        pg_dsn,
        application_name,
        "1" if close_fds else "0",
        str(marker) if marker is not None else "",
        str(parent_hold_s),
        str(sleeper_lifetime_s),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    try:
        async with asyncio.timeout(30):
            stdout, stderr = await proc.communicate()
    except BaseException:
        # Timeout or cancellation must stop the parent's whole process group:
        # the sleeper may already have been spawned when the parent is killed.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        if proc.returncode is None:
            await proc.wait()
        raise
    assert proc.returncode == 0, stderr.decode(encoding="utf-8", errors="replace")
    return int(stdout.decode().strip())


async def _tagged_backend_count(conn: asyncpg.Connection, application_name: str) -> int:
    """How many other sessions in this module's database carry *application_name*.

    Scoped to the tag and the querying connection's own database: the
    shared container hosts every xdist worker's database, and the
    ``pid <> pg_backend_pid()`` guard excludes the counting session itself.
    """
    row = await conn.fetchrow(
        "SELECT count(*) AS n FROM pg_stat_activity "
        "WHERE datname = current_database() "
        "AND application_name = $1 "
        "AND pid <> pg_backend_pid()",
        application_name,
    )
    assert row is not None
    return int(row["n"])


async def _wait_for_tagged_backends(
    conn: asyncpg.Connection,
    application_name: str,
    *,
    description: str,
    expected: int,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: forwarded to wait_for_condition as a polling deadline, not an asyncio.timeout wrapper.
) -> None:
    async def _matches() -> bool:
        return await _tagged_backend_count(conn, application_name) == expected

    await wait_for_condition(
        _matches,
        description=f"{description} (tagged {application_name!r}, expected {expected})",
        timeout=timeout,
    )


async def test_fork_sleeper_arm_cancellation_kills_the_spawned_sleeper(
    pg_dsn: str,
    tmp_path: Path,
) -> None:
    """Cancelling the parent wait must not orphan an already-spawned sleeper
    and the PostgreSQL backend held by its inherited descriptor."""
    marker = tmp_path / "sleeper-ready"
    suffix = new_uuid().hex[:12]
    tag = f"fork_cancel_{suffix}"
    counter_conn = await asyncpg.connect(
        pg_dsn, server_settings={"application_name": f"fork_count_{suffix}"}
    )
    arm = asyncio.create_task(
        _run_fork_sleeper_arm(
            pg_dsn,
            application_name=tag,
            close_fds=False,
            marker=marker,
            parent_hold_s=_CANCELLATION_PARENT_HOLD_S,
        )
    )

    async def _sleeper_ready() -> bool:
        if arm.done():
            await arm
        return _read_marker_pid(marker) is not None

    try:
        await wait_for_condition(
            _sleeper_ready,
            description="the child script to publish a readable sleeper pid marker",
            timeout=10.0,
        )
        await _wait_for_tagged_backends(
            counter_conn,
            tag,
            description="the live parent arm to hold its tagged PG backend",
            expected=1,
        )
        arm.cancel()
        with pytest.raises(asyncio.CancelledError):
            await arm
        await _wait_for_tagged_backends(
            counter_conn,
            tag,
            description="cancellation to kill the sleeper and release its PG backend",
            expected=0,
        )
    finally:
        try:
            marker_pid = _read_marker_pid(marker)
            if not arm.done():
                arm.cancel()
            completed_pid: int | None = None
            with contextlib.suppress(asyncio.CancelledError, Exception):
                completed_pid = await arm
            _kill_sleeper(marker_pid)
            _kill_sleeper(completed_pid)
        finally:
            await counter_conn.close()


async def test_close_fds_false_child_holds_the_backend_alive_after_the_parent_dies(
    pg_dsn: str,
) -> None:
    """The cousin's real leak, demonstrated: a process that marks its PG
    socket inheritable, spawns a LONG-LIVED child with close_fds=False, and
    dies without closing the connection leaves its Postgres backend alive in
    the child - the TCP connection survives inside a process that will never
    speak the protocol. This is the shape Python's close_fds=True default
    prevents, and why TaskQ's contract says 'let the default stand'."""
    suffix = new_uuid().hex[:12]
    leak_tag = f"fork_leak_{suffix}"
    control_tag = f"fork_control_{suffix}"
    counter_conn = await asyncpg.connect(
        pg_dsn, server_settings={"application_name": f"fork_count_{suffix}"}
    )
    leak_sleeper: int | None = None
    control_sleeper: int | None = None
    try:
        # The close_fds=False arm: the parent is dead, and the sleeper is
        # the only remaining holder of the inherited PG socket.
        leak_sleeper = await _run_fork_sleeper_arm(
            pg_dsn, application_name=leak_tag, close_fds=False
        )
        await _wait_for_tagged_backends(
            counter_conn,
            leak_tag,
            description="the close_fds=False sleeper to hold the PG backend alive",
            expected=1,
        )

        # Killing the sleeper releases the last holder; the backend exits.
        _kill_sleeper(leak_sleeper)
        leak_sleeper = None
        await _wait_for_tagged_backends(
            counter_conn,
            leak_tag,
            description="the leaked PG backend to exit when its last holder dies",
            expected=0,
        )

        # The contract's other half: the default close_fds=True drops even an
        # inheritable descriptor, so the control sleeper holds nothing and no
        # backend survives the parent's death.
        control_sleeper = await _run_fork_sleeper_arm(
            pg_dsn, application_name=control_tag, close_fds=True
        )
        await _wait_for_tagged_backends(
            counter_conn,
            control_tag,
            description="the close_fds=True control to leave no PG backend behind",
            expected=0,
        )
    finally:
        _kill_sleeper(leak_sleeper)
        _kill_sleeper(control_sleeper)
        await counter_conn.close()

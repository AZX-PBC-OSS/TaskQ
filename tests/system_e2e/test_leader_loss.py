"""Lifecycle 2: leader loss + re-election mid-flight.

The maintenance leader is SIGKILLed with jobs it holds in flight. Its
leases lapse, the surviving worker wins re-election, its Sweep 1
reclaims the disowned rows, and every job that belonged to the dead
process terminates on the survivor.

The choreography (the rolling-deploy scenario's sequencing, reasons
below): worker A boots ALONE and fills its slots, worker B boots into
the live fleet, then A is SIGKILLed. Booting B only after A holds work
is what makes the kill's premise deterministic: while A is the fleet's
only claimant, the locks the gate observes are provably A's, and B -
whose prefetch can otherwise win the whole backlog in the first claim
rounds (a worker may transiently hold up to its consumer count beyond
its free slots in the get-to-register window, so a lone fast claimant
can lock every row while the peer's producer never wins one) - is
guaranteed a live peer that outlives the kill.

System invariants: the killed process's death is visible as an
attempt-ledger fact (never a silently vanished claim), the reclaim fires
(lock_expired evidence in the event trail), no attempt's body ran twice,
and the conservation counter balances across the whole population with
every job ``succeeded``.
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from taskq._ids import new_uuid
from taskq.testing.assertions import wait_for_condition
from tests.system_e2e._harness import WorkerProc, reap, spawn_worker, wait_worker_ready
from tests.system_e2e._invariants import (
    assert_balanced,
    assert_effects_balance,
    delete_tagged,
)
from tests.system_e2e.actors import SysPayload, sys_slow

if TYPE_CHECKING:
    import asyncpg

    from taskq import TaskQ
    from taskq.testing.fixtures import ModulePgSchema

pytestmark = [pytest.mark.integration, pytest.mark.system]

# ruff: noqa: S608  # Why: schema is a fixture identifier validated at settings load; every value is $-bound.

_TAG = "sys-s2"


async def _pid_to_worker_id(conn: asyncpg.Connection, schema: str) -> dict[int, str]:
    rows = await conn.fetch(f'SELECT pid, id::text AS id FROM "{schema}".workers')
    return {int(r["pid"]): str(r["id"]) for r in rows}


async def _wait_leader_holds_running(
    conn: asyncpg.Connection,
    schema: str,
    tag: str,
    *,
    want: int,
    cap_secs: float,
) -> list[str]:
    """Block until the maintenance leader holds the locks of ``want``
    running tagged rows; return the leader's in-flight job ids.

    The kill's premise is this one consistent observation (leader row and
    lock ownership read together): the elected leader is the lock holder
    of in-flight work. A bare "rows are running" check does not bind the
    two facts - the leader's dispatch loop can lose every claim round to
    its peer (see the module docstring), and killing a leader that holds
    no locks orphans nothing, so no lease can ever lapse and no sweep can
    ever fire. The wait bounds are derived in the scenario body.
    """
    deadline = time.monotonic() + cap_secs
    held: list[str] = []
    while time.monotonic() < deadline:
        rows = await conn.fetch(
            f"SELECT j.id::text AS id, j.locked_by_worker::text AS wid "
            f'FROM "{schema}".jobs j '
            "WHERE j.tags @> ARRAY[$1::text] AND j.status = 'running'",
            tag,
        )
        leader_row = await conn.fetchrow(
            f'SELECT worker_id::text AS wid FROM "{schema}".maintenance_leader'
        )
        held = [
            str(r["id"]) for r in rows if leader_row is not None and r["wid"] == leader_row["wid"]
        ]
        if len(held) >= want:
            return held
        await asyncio.sleep(0.1)
    raise AssertionError(
        f"the maintenance leader never held {want} in-flight lock(s) within "
        f"{cap_secs}s - the SIGKILL would orphan nothing and the reclaim "
        "premise is untestable"
    )


@pytest.mark.timeout(300)
async def test_sigkill_the_leader_mid_flight_the_fleet_re_elects_and_conserves(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    sys_client: TaskQ,
    sys_ledger: asyncpg.Connection,
) -> None:
    schema = module_pg_schema.schema_name
    conn = sys_ledger

    worker_a: WorkerProc | None = None
    worker_b: WorkerProc | None = None
    try:
        # Generation A boots alone: it elects itself the maintenance
        # leader (the fleet's only elector) and is the only claimant.
        worker_a = spawn_worker(pg_dsn, schema, tag="s2-a")
        wait_worker_ready(worker_a)

        # The jobs: long enough to be mid-flight when the leader dies, and
        # effect-on-completion so a killed attempt writes nothing.
        for _ in range(6):
            await sys_client.enqueue(sys_slow, SysPayload(sleep=6.0), tags=[_TAG])

        # A fills its slots: the leader now holds in-flight locks that the
        # SIGKILL will orphan. 30s of cap for the boot-plus-claim cascade
        # (one subprocess boot, python import + bootstrap, then claims at
        # TASKQ_POLL_INTERVAL=0.05) under CI co-tenant load.
        await _wait_leader_holds_running(conn, schema, _TAG, want=2, cap_secs=30.0)

        # Generation B boots into the live fleet: the survivor, present
        # and idle (A holds every row), before the kill.
        worker_b = spawn_worker(pg_dsn, schema, tag="s2-b")
        wait_worker_ready(worker_b)

        # Re-verify at kill time: A's first wave could have drained only
        # if B's boot outlasted the whole 6s body, and A re-claims its own
        # freed slots the moment a body ends (the deregister-side wake),
        # so the leader's holding is re-observed, not assumed.
        await _wait_leader_holds_running(conn, schema, _TAG, want=1, cap_secs=30.0)

        pid_map = await _pid_to_worker_id(conn, schema)
        leader_wid = await conn.fetchval(
            f'SELECT worker_id::text FROM "{schema}".maintenance_leader'
        )
        leader_pid = {v: k for k, v in pid_map.items()}.get(leader_wid)
        assert leader_pid is not None, (
            f"the elected leader {leader_wid} is not one of this scenario's "
            f"subprocesses (known pids {sorted(pid_map)})"
        )

        # SIGKILL the leader mid-flight. The gates above made the kill's
        # premise true by construction: the leader holds at least one
        # in-flight lock, so the SIGKILL orphans it, and the survivor must
        # win re-election, reclaim the lapsed leases, and drive every
        # disowned job to a terminal outcome.
        #
        # The wait bounds, derived from the fleet settings the harness
        # pins (_harness._BASE_ENV), not guessed:
        # * jobs' lock lease, TASKQ_LOCK_LEASE=8.0: a disowned row's lock
        #   lapses at most 8s after the holder's last heartbeat beat
        #   (TASKQ_HEARTBEAT_INTERVAL=0.5).
        # * takeover, <= leader_lease + heartbeat_interval + one round
        #   trip (the failover bound worker/leader.py documents): the
        #   default resolved_leader_lease is 40.0, and the four-beat
        #   floor (4 * TASKQ_HEARTBEAT_INTERVAL = 2.0) never raises it,
        #   so the survivor leads by ~40.5s at the latest, and its
        #   first TASKQ_SWEEP_INTERVAL=1.0 tick after that reclaims
        #   every lapsed row.
        # * re-run: the re-pend rides the actor's retry curve
        #   (_FAST_RETRY, base 1s, no jitter) plus at most two 4-slot
        #   waves of the 6s body (12s).
        # The whole cascade is ~62s worst case from the kill, inside the
        # 120s settle cap assert_balanced applies and the 300s test
        # timeout.
        leader_proc = worker_a if worker_a.proc.pid == leader_pid else worker_b
        survivor = worker_b if leader_proc is worker_a else worker_a
        leader_proc.proc.kill()
        leader_rc = leader_proc.proc.wait(timeout=10)
        assert leader_rc == -9, f"the leader exited {leader_rc}, not by SIGKILL"
        if leader_proc is worker_a:
            worker_a = None
        else:
            worker_b = None

        counts = await assert_balanced(conn, schema, _TAG)
        assert counts.get("succeeded", 0) == 6, (
            f"the post-failover fleet did not complete every job: {counts}"
        )
        assert set(counts) <= {"succeeded"}, (
            f"a leader loss must not manufacture other outcomes: {counts}"
        )

        # The reclaim fired: the event trail carries the lock_expired
        # verdict the re-election sweep writes.
        reclaim_events = await conn.fetchval(
            f'SELECT count(*)::int FROM "{schema}".job_events e '
            f'JOIN "{schema}".jobs j ON j.id = e.job_id '
            "WHERE j.tags @> ARRAY[$1::text] AND e.kind = 'state_change' "
            "AND e.detail->>'reason' = 'lock_expired'",
            _TAG,
        )
        assert reclaim_events >= 1, (
            "the survivor never wrote a lock_expired reclaim event: the "
            "disowned rows were not reclaimed by a sweep"
        )

        # Exactly-once effects: no attempt of a no-retry actor ran twice,
        # and every effect has a claim row behind it.
        await assert_effects_balance(conn, schema, _TAG)

        # The survivor is still alive at the end of the scenario.
        assert survivor is not None and survivor.proc.poll() is None, (
            "the surviving worker did not outlive the leader's death"
        )
    finally:
        if worker_a is not None:
            reap(worker_a)
        if worker_b is not None:
            reap(worker_b)
        await delete_tagged(conn, schema, _TAG)


_RETENTION_TAG = "sys-leader-retention"
_RETENTION_CRON_ENV: dict[str, str] = {
    "TASKQ_SWEEP_INTERVAL": "1.0",
    "TASKQ_PRUNE_CRON_EXPR": "*/1 * * * *",
    "TASKQ_ARCHIVE_EXPIRY_CRON_EXPR": "*/1 * * * *",
    "TASKQ_PRUNE_RETENTION_SUCCEEDED": "0s",
    "TASKQ_ARCHIVE_RETENTION_PERIOD": "0s",
    "TASKQ_HEARTBEAT_INTERVAL": "1.0",
    "TASKQ_LEADER_LEASE": "4.0",
}


async def _seed_retention_terminal_job(
    conn: asyncpg.Connection, schema: str, *, wave_tag: str
) -> None:
    now = datetime.now(UTC)
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, priority, "
        "scheduled_at, finished_at, tags, payload_schema_ver) "
        f'VALUES ($1, $2, $3, $4::jsonb, 1, $5, $6::"{schema}".job_status, 0, $7, $8, '
        "$9::text[], 1)",
        new_uuid(),
        "sys_fast",
        "system_e2e",
        '{"sleep": 0}',
        "transient",
        "succeeded",
        now,
        now - timedelta(minutes=5),
        [_RETENTION_TAG, wave_tag],
    )


async def _seed_retention_expired_archive_row(
    conn: asyncpg.Connection, schema: str, *, wave_tag: str
) -> None:
    now = datetime.now(UTC)
    await conn.execute(
        f'INSERT INTO "{schema}".jobs_archive '
        "(id, actor, queue, payload, max_attempts, retry_kind, status, priority, "
        "scheduled_at, finished_at, archived_at, expire_at, tags, metadata, "
        "payload_schema_ver) "
        f'VALUES ($1, $2, $3, $4::jsonb, 1, $5, $6::"{schema}".job_status, 0, $7, $8, '
        "$9, $10, $11::text[], $12::jsonb, 1)",
        new_uuid(),
        "sys_fast",
        "system_e2e",
        '{"sleep": 0}',
        "transient",
        "succeeded",
        now,
        now - timedelta(days=31),
        now - timedelta(days=30),
        now - timedelta(minutes=5),
        [_RETENTION_TAG, wave_tag],
        "{}",
    )


async def _retention_rows_swept(conn: asyncpg.Connection, schema: str, wave_tag: str) -> bool:
    live = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE tags @> ARRAY[$1::text]',
        wave_tag,
    )
    archived = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs_archive WHERE tags @> ARRAY[$1::text]',
        wave_tag,
    )
    return int(live) == 0 and int(archived) == 0


async def _retention_tagged_rows(conn: asyncpg.Connection, schema: str) -> tuple[int, int]:
    live = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs WHERE tags @> ARRAY[$1::text]',
        _RETENTION_TAG,
    )
    archived = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".jobs_archive WHERE tags @> ARRAY[$1::text]',
        _RETENTION_TAG,
    )
    return int(live), int(archived)


async def _current_leader_worker_id(conn: asyncpg.Connection, schema: str) -> str | None:
    value = await conn.fetchval(
        f'SELECT worker_id::text FROM "{schema}".maintenance_leader WHERE singleton = true'
    )
    return str(value) if value is not None else None


async def _all_workers_joined(
    conn: asyncpg.Connection, schema: str, pids: list[int]
) -> dict[int, str] | None:
    rows = await conn.fetch(
        f'SELECT pid, id::text AS id FROM "{schema}".workers WHERE pid = ANY($1::int[])',
        pids,
    )
    if len(rows) != len(pids):
        return None
    by_pid = {int(row["pid"]): str(row["id"]) for row in rows}
    leader = await _current_leader_worker_id(conn, schema)
    if leader is None or leader not in set(by_pid.values()):
        return None
    return by_pid


def _json_log_records(path: str) -> list[dict[str, object]]:
    """Parse the per-line JSON stderr log, failing closed: a non-empty
    line that is not a JSON object is rejected with its file location
    instead of dropped, so a logging regression to plain text (or an
    unexpected JSON shape) cannot hide a warning from the assertions that
    read these records. An empty or blank-only file is legitimate: the
    worker entry's pre-setup chain carries the WARNING-and-above stream
    only, which can legitimately stay quiet."""
    records: list[dict[str, object]] = []
    for line_no, raw_line in enumerate(
        Path(path).read_text(errors="replace").splitlines(), start=1
    ):
        line = raw_line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line)
        except ValueError as exc:
            raise AssertionError(f"{path}:{line_no}: not JSON ({exc}): {line!r}") from exc
        if not isinstance(parsed, dict):
            raise AssertionError(f"{path}:{line_no}: JSON value is not an object: {line!r}")
        records.append(parsed)
    return records


@pytest.mark.parametrize(
    "offending_line",
    [
        "worker-a WARNING prune-fire-missed-leaderless kind=prune",
        '["prune-fire-missed-leaderless"]',
    ],
    ids=["plain-text", "json-array"],
)
def test_json_log_records_rejects_lines_that_are_not_json_objects(
    tmp_path: Path, offending_line: str
) -> None:
    """The stderr evidence reader fails closed: a line that is not a JSON
    object is rejected with its file location instead of dropped, so a
    warning riding a plain-text or non-object stream cannot slip past the
    retention scenario's absence assertions."""
    log_path = tmp_path / "worker.log"
    log_path.write_text('{"event": "boot"}\n' + offending_line + "\n")
    with pytest.raises(AssertionError) as excinfo:
        _json_log_records(str(log_path))
    message = str(excinfo.value)
    assert str(log_path) in message, f"the rejection must name the file: {message}"
    assert ":2" in message, f"the rejection must name the line number: {message}"


def test_json_log_records_allows_a_quiet_stream(tmp_path: Path) -> None:
    """An empty or blank-only stream is legitimate evidence: the worker
    entry runs before ``setup_logging``, so its pre-setup chain filters
    INFO at the root WARNING level and a worker that never warns can
    legitimately log nothing."""
    empty_log = tmp_path / "empty.log"
    empty_log.write_text("")
    blank_log = tmp_path / "blank.log"
    blank_log.write_text("\n \n")
    assert _json_log_records(str(empty_log)) == []
    assert _json_log_records(str(blank_log)) == []


@pytest.mark.timeout(300)
async def test_retention_sweeps_park_followers_and_recover_across_leader_sigkill(
    pg_dsn: str,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    tmp_path: Path,
) -> None:
    """Three subprocess workers keep retention sweeps leader-only across a kill.

    Phase 1 exercises two real prune and archive-expiry sweep cycles on the
    initial leader while the two followers stay quiet. Phase 2 SIGKILLs the
    leader process, waits for a survivor to win the lapsed lease, and drives
    a fresh eligible wave through the survivor's sweeps. Teardown always
    reaps all subprocesses and deletes tagged rows, then asserts the parsed
    JSON stderr streams closed cleanly with no leaderless or retry warnings.
    """
    schema = module_pg_schema.schema_name
    conn = clean_pg_conn
    log_paths = {
        "worker-a": str(tmp_path / "retention-worker-a.log"),
        "worker-b": str(tmp_path / "retention-worker-b.log"),
        "worker-c": str(tmp_path / "retention-worker-c.log"),
    }
    workers: dict[str, WorkerProc] = {}

    try:
        for name, log_path in log_paths.items():
            worker = spawn_worker(
                pg_dsn,
                schema,
                tag=f"ret-{name}",
                extra_env=_RETENTION_CRON_ENV,
                log_sink=log_path,
            )
            workers[name] = worker
            wait_worker_ready(worker)

        pids = [worker.proc.pid for worker in workers.values()]
        joined: dict[int, str] | None = None

        async def _joined() -> bool:
            nonlocal joined
            joined = await _all_workers_joined(conn, schema, pids)
            return joined is not None

        await wait_for_condition(
            _joined,
            description="all three worker subprocesses registered and one held the leader row",
            timeout=30.0,
        )
        assert joined is not None
        leader_wid = await _current_leader_worker_id(conn, schema)
        assert leader_wid is not None
        leader_pid = next(pid for pid, wid in joined.items() if wid == leader_wid)
        leader_worker = next(worker for worker in workers.values() if worker.proc.pid == leader_pid)

        # Phase 1: two separate waves each require a fresh prune sweep to
        # move the terminal row and a fresh archive-expiry sweep to delete
        # the expired archive row on the initial leader.
        for wave in ("wave-1", "wave-2"):
            wave_tag = f"{_RETENTION_TAG}-{wave}"
            await _seed_retention_terminal_job(conn, schema, wave_tag=wave_tag)
            await _seed_retention_expired_archive_row(conn, schema, wave_tag=wave_tag)
            await wait_for_condition(
                lambda wave_tag=wave_tag: _retention_rows_swept(conn, schema, wave_tag),
                description=f"the initial leader swept {wave} terminal and archive rows",
                timeout=30.0,
            )
        assert leader_worker.proc.poll() is None
        assert await _current_leader_worker_id(conn, schema) == leader_wid

        # Phase 2: SIGKILL the leader; a survivor takes the row once the
        # lease lapses and sweeps a freshly seeded wave.
        leader_worker.proc.kill()
        leader_rc = leader_worker.proc.wait(timeout=10)
        assert leader_rc == -9, f"the leader exited {leader_rc}, not by SIGKILL"
        surviving_wids = {wid for pid, wid in joined.items() if pid != leader_pid}

        async def _survivor_elected() -> bool:
            wid = await _current_leader_worker_id(conn, schema)
            return wid is not None and wid in surviving_wids

        await wait_for_condition(
            _survivor_elected,
            description="a surviving worker took the maintenance leader row",
            timeout=25.0,
        )
        survivor_wid = await _current_leader_worker_id(conn, schema)
        assert survivor_wid is not None and survivor_wid in surviving_wids
        survivor_pid = next(pid for pid, wid in joined.items() if wid == survivor_wid)
        survivor_worker = next(
            worker for worker in workers.values() if worker.proc.pid == survivor_pid
        )
        assert survivor_worker.proc.poll() is None

        final_wave = f"{_RETENTION_TAG}-wave-3"
        await _seed_retention_terminal_job(conn, schema, wave_tag=final_wave)
        await _seed_retention_expired_archive_row(conn, schema, wave_tag=final_wave)
        await wait_for_condition(
            lambda: _retention_rows_swept(conn, schema, final_wave),
            description="the elected survivor swept the post-failover wave",
            timeout=30.0,
        )
        for worker in workers.values():
            if worker is not leader_worker:
                assert worker.proc.poll() is None, (
                    "a worker that survived the leader's SIGKILL exited during recovery"
                )
    finally:
        for worker in workers.values():
            reap(worker)
        async with asyncio.timeout(30.0):
            await delete_tagged(conn, schema, _RETENTION_TAG)
            # The SIGKILLed pods never ran their deregister path; removing their
            # worker rows cascades any maintenance_leader row they left behind so
            # sibling tests in this schema start with an empty election table.
            spawned_pids = [worker.proc.pid for worker in workers.values()]
            await conn.execute(
                f'DELETE FROM "{schema}".workers WHERE pid = ANY($1::int[])',
                spawned_pids,
            )

    assert await _retention_tagged_rows(conn, schema) == (0, 0)
    assert all(worker.proc.poll() is not None for worker in workers.values())
    assert (
        await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".workers WHERE pid = ANY($1::int[])', pids
        )
        == 0
    )
    assert await conn.fetchval(f'SELECT count(*) FROM "{schema}".maintenance_leader') == 0

    # _worker_entry runs the bare _main bootstrap without setup_logging, so
    # its pre-setup chain filters INFO at the root WARNING level and carries
    # the warning stream only. Sweep completion is proven above by durable
    # row transitions; the in-process real-PostgreSQL fleet test pins the
    # INFO catch-up and completion records.
    missed_events = {
        "prune-fire-missed-leaderless",
        "archive-expiry-fire-missed-leaderless",
    }
    retention_warning_prefixes = ("prune-", "archive-expiry-", "batch-prune-")
    for name, log_path in log_paths.items():
        records = _json_log_records(log_path)
        events = {str(record.get("event")) for record in records}
        assert not (events & missed_events), (
            f"{name} logged a leaderless retention warning: {sorted(events & missed_events)}"
        )
        retry_warnings = [
            record
            for record in records
            if record.get("level") == "warning"
            and str(record.get("event", "")).startswith(retention_warning_prefixes)
        ]
        assert not retry_warnings, (
            f"{name} logged follower retention retry/failure warnings: {retry_warnings!r}"
        )

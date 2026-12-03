"""Pins for the shutdown-ordering contract: no leadership while stopping.

The shutdown-ordering invariant (leader.py's doc header, "Shutdown ordering
contract"): a worker that is shutting down never assumes the leader role,
and a leader that begins shutting down hands the lease over EARLY, at
shutdown START, before the job drain, so a rolling deploy never has a
leaderless window and never sees a dying pod win or hold leadership.

Four behaviours are pinned here at unit level against the REAL
``_election_loop`` with hand-rolled fakes (the conventions mirror
``tests/test_leader.py``; no PG required, no wall-clock dependencies
beyond generous event-driven waits):

* the park: once a stop signal (``deps.shutdown_start_event``, or the
  worker-wide ``shutdown`` event a non-orchestrator path fires without
  it) is observed, the elect attempt count stays frozen across
  would-be ticks and across broadcast wakes;
* the race: an elect statement in flight when the stop lands that wins
  anyway is handed straight back (fenced resign over the conn the elect
  just used), the assume path never starts, is_leader is never set;
* the early handover: a leader's resign lands while the worker-wide
  shutdown event is still CLEAR (the drain is still running), not at
  teardown;
* the wake seam: ``wake_election`` no-ops while stopping;
* the quiesce: the handover demotes before the resign write issues (no
  leader-gated loop can start a new sweep mid-handover) and cancels
  nothing (an in-flight sweep's transaction completes or aborts whole on
  its own; the handover never closes or terminates a conn).

Two integration pins (real PG, ``integration`` marker) cover what fakes
cannot: the lease row's server-side state during a live drain, and a
drain that completes under a DIFFERENT worker's leadership.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import asyncpg
import pytest

from taskq._close import CLOSE_TIMEOUT_SECS, worst_case_teardown_tail
from taskq._ids import new_uuid
from taskq.backend.clock import SystemClock
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker.deps import LeaderTerm, WorkerDeps
from taskq.worker.leader import MaintenanceLeader

# ruff: noqa: S608  # Why: every interpolated identifier is the test-built schema name, validated against _IDENT_RE at settings load; all values are $-bound.

pytestmark = pytest.mark.asyncio

#: The election cadence for these loops. Every wait below is event-driven;
#: this only sizes the would-be ticks the park must outlast.
_HEARTBEAT = 0.01
_LEADER_LEASE = 40.0

_ELECT_PREFIX = "INSERT INTO"
_RENEW_PREFIX = "UPDATE"

#: The integration pins' leader teardown wait budget: runner-congestion
#: margin over the product's own teardown math, with a floor so the
#: budget stays sane if the product's constants ever shrink (the
#: test_rt_lost_job_soak pattern: scale the bound, floor the result).
#: This is a cleanup backstop only - the wait resolves the moment the
#: task finishes.
_TEARDOWN_CONGESTION_MARGIN = 2.0
_TEARDOWN_WAIT_FLOOR_SECS = 60.0


def _leader_teardown_wait_budget(settings: WorkerSettings) -> float:
    """Wait budget for one leader task's post-stop teardown, in seconds.

    Scaled to the product's declared teardown math, not a fixed guess.
    A stopping leader's exit tail is the teardown resign - retried on
    the election tick cadence when its write fails (pin 6) - plus the
    bounded conn closes ``run()``'s finally unwinds, each bounded at
    ``CLOSE_TIMEOUT_SECS``. ``worst_case_teardown_tail`` is the
    product's exported model of that bounded teardown tail, so the
    budget is that tail plus one tick cadence, scaled for runner
    congestion (a starved CI runner stretches every await) and floored.
    The leader task's own tail is three bounded steps - one resign
    attempt plus two conn closes - already 3x a fixed 5s whole-teardown
    cap would allow: on congested runners
    ``wait_for`` cancels leaders mid-teardown and reds TimeoutError;
    a budget that moves with the product's own constants cannot be
    undercut by them.
    """
    return max(
        _TEARDOWN_WAIT_FLOOR_SECS,
        (settings.heartbeat_interval + worst_case_teardown_tail(CLOSE_TIMEOUT_SECS))
        * _TEARDOWN_CONGESTION_MARGIN,
    )


def _worker_settings(schema: str) -> WorkerSettings:
    data: dict[str, str] = {
        "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
        "TASKQ_SCHEMA_NAME": schema,
        "TASKQ_HEARTBEAT_INTERVAL": str(_HEARTBEAT),
        # 3.0 + the tiny command timeout satisfies the cascade floor:
        # 4 * (0.5 + 2 * 0.1) = 2.8 <= 3.0 (the lease value itself is
        # arbitrary for these unit doubles).
        "TASKQ_LEADER_LEASE": str(_LEADER_LEASE),
        "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
        "TASKQ_LOCK_LEASE": "3.0",
        "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "1.2",
        # The lag lattice's order: check < warn < budget (the warn-vs-
        # check refusal — the warning storm's fix — fires otherwise).
        "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",
        "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.6",
        "TASKQ_MAX_HEARTBEAT_FAILURES": "3",
        "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
        "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
    }
    return WorkerSettings.load_from_dict(data, validate=False)


class _LeaderRecordingConn:
    """Recording proxy over the module's real PG session - COUNT, DON'T
    ANSWER (the house pattern of
    tests/test_cancel_where_bounded.py::_StatementRecordingPool).

    The election-loop pins count the elect/renew/resign statements the
    REAL loop issues and let the real statements answer: an elect loses
    to a foreign live lease, a renew succeeds on the pod's own seeded
    row."""

    def __init__(self, conn: asyncpg.Connection, *, on_execute: Any | None = None) -> None:
        self._conn = conn
        self._on_execute = on_execute
        self.fetchval_calls: list[tuple[str, tuple[object, ...]]] = []
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []
        self.close_calls = 0
        self.terminated = False

    async def fetchval(self, sql: str, *args: object) -> object:
        self.fetchval_calls.append((sql, args))
        return await self._conn.fetchval(sql, *args)

    async def fetchrow(self, sql: str, *args: object) -> object | None:
        # Recorded in the same list: it is "the statements the loop issued",
        # and the elect - the one lease statement that reads a row - is what
        # the attempt counts below are made of.
        self.fetchval_calls.append((sql, args))
        return await self._conn.fetchrow(sql, *args)

    async def execute(self, sql: str, *args: object) -> str:
        self.execute_calls.append((sql, args))
        if self._on_execute is not None:
            self._on_execute(sql, args)
        return await self._conn.execute(sql, *args)

    async def close(self) -> None:
        self.close_calls += 1
        await self._conn.close()

    def terminate(self) -> None:
        self.terminated = True
        self._conn.terminate()

    def is_closed(self) -> bool:
        return self._conn.is_closed()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


async def _seed_worker_row(conn: asyncpg.Connection, schema: str, worker_id: Any) -> None:
    """A registered worker row (maintenance_leader's FK target)."""
    await conn.execute(
        f"""INSERT INTO "{schema}".workers (id, hostname, pid, queues)
            VALUES ($1, 'shutdown-pin-host', 4242, ARRAY['default']::text[])""",
        worker_id,
    )


async def _seed_own_lease(
    conn: asyncpg.Connection, schema: str, worker_id: Any, elected_at: datetime
) -> None:
    """The pod's own live lease row: its renewals succeed against it."""
    await _seed_worker_row(conn, schema, worker_id)
    await conn.execute(
        f"""INSERT INTO "{schema}".maintenance_leader
                (singleton, worker_id, elected_at, last_seen_at, expires_at)
            VALUES (true, $1, $2, clock_timestamp(),
                clock_timestamp() + interval '40 seconds')""",
        worker_id,
        elected_at,
    )


async def _seed_foreign_live_lease(conn: asyncpg.Connection, schema: str) -> Any:
    """The lease row of a foreign live leader: every elect of this pod's
    loses against it, and its renewals succeed for nobody else."""
    foreign = new_uuid()
    await _seed_worker_row(conn, schema, foreign)
    await conn.execute(
        f"""INSERT INTO "{schema}".maintenance_leader
                (singleton, worker_id, elected_at, last_seen_at, expires_at)
            VALUES (true, $1, clock_timestamp(), clock_timestamp(),
                clock_timestamp() + interval '40 seconds')""",
        foreign,
    )
    return foreign


def _make_deps(conn: Any, schema: str) -> WorkerDeps:
    deps = WorkerDeps(
        settings=_worker_settings(schema),
        dispatcher_pool=cast(Any, SimpleNamespace()),
        heartbeat_pool=cast(Any, SimpleNamespace()),
        worker_pool=cast(Any, SimpleNamespace()),
        notify_conn=None,
        leader_conn=conn,
    )
    return deps


def _make_leader(deps: WorkerDeps, conn: Any) -> MaintenanceLeader:
    worker_id = new_uuid()
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    return MaintenanceLeader(
        deps,
        worker_id,
        cast(Any, InMemoryBackend(clock=clock)),
        clock=cast(Any, SystemClock()),
    )


def _elect_attempts(conn: Any) -> int:
    return sum(
        1 for sql, _ in conn.fetchval_calls if sql.lstrip().upper().startswith(_ELECT_PREFIX)
    )


def _renew_attempts(conn: Any) -> int:
    return sum(
        1 for sql, _ in conn.fetchval_calls if sql.lstrip().upper().startswith(_RENEW_PREFIX)
    )


def _resign_calls(conn: Any) -> list[tuple[str, tuple[object, ...]]]:
    return [
        (sql, args)
        for sql, args in conn.execute_calls
        if sql.lstrip().upper().startswith("DELETE FROM") and "maintenance_leader" in sql
    ]


async def _stop_task(task: asyncio.Task[Any], shutdown: asyncio.Event) -> None:
    shutdown.set()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2.0)


async def _pid_is_lock_waiter(parker: asyncpg.Connection, pid: int) -> bool:
    """Whether session *pid* is parked on a lock wait right now.

    Probed through a DIFFERENT session (the parker's): the elect's own
    connection is busy mid-statement, no second statement can ride it.
    The exact pid is the scope - the probe cannot satisfy itself on a
    sibling's waiter because it names one session - and the datname
    scope is the guard's rule for every pg_stat_activity read (the
    shared container hosts every worker's database)."""
    row = await parker.fetchrow(
        "SELECT wait_event_type FROM pg_stat_activity "
        "WHERE pid = $1 AND wait_event_type = 'Lock' "
        "AND datname = current_database()",
        pid,
    )
    return row is not None


# ── Pin 1: the park ─────────────────────────────────────────────────────


async def test_pin_a_stopping_worker_never_attempts_the_election_again(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Once the stop signal is observed, the elect attempt count stays 0.

    The loop attempts on its cadence up to the stop; after it, N would-be
    ticks and several broadcast wakes produce ZERO further attempts: the
    loop is parked attempt-free for the rest of the shutdown, and the
    wake handler's refusal (pin 4) has no attempt to wake into anyway.
    The elect runs for real and loses to a foreign live lease."""
    schema = module_pg_schema.schema_name
    conn = _LeaderRecordingConn(clean_pg_conn)
    await _seed_foreign_live_lease(clean_pg_conn, schema)
    deps = _make_deps(conn, schema)
    leader = _make_leader(deps, conn)
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        await wait_for_condition(
            lambda: _elect_attempts(conn) >= 1,
            description="the follower's first election attempt",
        )

        deps.shutdown_start_event.set()
        # The park is observable the moment it happens: the loop drops its
        # liveness registration on entering the stop branch, before it
        # parks. From that instant the attempt count must stay frozen.
        await wait_for_condition(
            lambda: "leader.election" not in deps.liveness.ages(),
            description="the parked loop to drop its liveness registration",
        )
        attempts_at_stop = _elect_attempts(conn)
        assert attempts_at_stop >= 1, "test premise: the loop attempted before the stop"

        for _ in range(5):
            leader.wake_election()  # the broadcast wake, pumped while stopping
        # Several would-be ticks pass; a live loop would have attempted
        # once per _HEARTBEAT.
        await asyncio.sleep(20 * _HEARTBEAT + 0.05)

        assert _elect_attempts(conn) == attempts_at_stop, (
            "a stopping worker attempted the election after the stop signal - "
            "the park is broken and a dying pod can win mid-shutdown"
        )
        assert not leader._wake_event.is_set(), (
            "wake_election armed the wake while stopping: the handler must "
            "no-op, no elect may be waiting on a wake during shutdown"
        )
    finally:
        await _stop_task(task, shutdown)


# ── Pin 2: the mid-elect race ───────────────────────────────────────────


async def test_pin_elect_in_flight_at_stop_wins_then_is_resigned_never_assumed(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """SIGTERM mid-elect: the win is handed straight back, nothing assumes.

    The elect statement is genuinely parked mid-round-trip when the stop
    signal lands: a second session's UNCOMMITTED insert on the singleton
    row holds the unique index entry, so the production elect conflicts
    on it and waits on that transaction (pg_stat_activity: a Lock waiter)
    - exactly the in-flight point the race names, parked by the server,
    not by a scripted gate. The parker rolls back, the elect wins with
    the server's own term, and the win arrives after the stop. The lease
    must never be held across the drain: the won row is resigned
    immediately (fenced on the won term, over the conn the elect just
    used, while the worker-wide shutdown event is still clear), the
    assume path never runs - no monitor/cron conn opens, no
    courtesy-lock probe issues, ``lead()`` never sets the flag, so no
    leader-gated sweep can start - and the row is available to the
    successor from that instant.
    """
    schema = module_pg_schema.schema_name
    conn = _LeaderRecordingConn(clean_pg_conn)
    deps = _make_deps(conn, schema)
    leader = _make_leader(deps, conn)

    # The elect's insert carries an FK on workers; the parker's row does
    # too. Both rows exist (committed) before either statement runs.
    await _seed_worker_row(clean_pg_conn, schema, leader._worker_id)
    parker_worker = new_uuid()
    await _seed_worker_row(clean_pg_conn, schema, parker_worker)
    # The elect's session pid, captured before the loop drives the conn.
    elect_pid = await clean_pg_conn.fetchval("SELECT pg_backend_pid()")

    parker = await asyncpg.connect(module_pg_schema.pg_dsn)
    shutdown = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        # The park: the second session's uncommitted insert occupies the
        # singleton's unique index entry.
        await parker.execute("BEGIN")
        await parker.execute(
            f"""INSERT INTO "{schema}".maintenance_leader
                    (singleton, worker_id, elected_at, last_seen_at, expires_at)
                VALUES (true, $1, clock_timestamp(), clock_timestamp(),
                    clock_timestamp() + interval '40 seconds')""",
            parker_worker,
        )
        task = asyncio.create_task(leader._election_loop(shutdown))
        await wait_for_condition(
            lambda: _elect_attempts(conn) >= 1,
            description="the election loop's first elect attempt",
        )
        await wait_for_condition(
            lambda: _pid_is_lock_waiter(parker, elect_pid),
            description="the production elect to park on the parker's uncommitted singleton row",
        )

        # Land the stop while the elect hangs, then release the parker:
        # the win comes back after the stop.
        assert _resign_calls(conn) == [], "test premise: no resign before the win"
        deps.shutdown_start_event.set()
        await parker.execute("ROLLBACK")

        await wait_for_condition(
            lambda: len(_resign_calls(conn)) == 1,
            description="the immediate fenced resign of the won row",
        )
        _resign_sql, resign_args = _resign_calls(conn)[0]
        assert (
            resign_args[0] == leader._worker_id
            and isinstance(resign_args[1], datetime)
            and resign_args[1].tzinfo is not None
        ), f"the resign must be fenced on the WON term (worker_id, elected_at), got {resign_args!r}"

        async def _resign_landed() -> bool:
            count = await parker.fetchval(f'SELECT count(*) FROM "{schema}".maintenance_leader')
            return int(count) == 0

        # The proxy records the call before its await completes, so the
        # row fact (not the recorded call) is what the pin waits on.
        await wait_for_condition(
            _resign_landed,
            description="the resign's delete of the won row to commit",
        )
        row_count = await parker.fetchval(f'SELECT count(*) FROM "{schema}".maintenance_leader')
        assert row_count == 0, (
            "the won row outlived the resign: the fence did not match the "
            "server's real won term, a dying pod holds leadership"
        )
        assert not deps.is_leader.is_set(), (
            "is_leader was set for a lease the pod is handing straight back: "
            "the dying pod held leadership across the stop"
        )
        assert leader._leader_monitor_conn is None and leader._cron_conn is None, (
            "the assume path started (leader conns opened) for a stopping worker"
        )
        assert not any("pg_try_advisory_lock" in sql for sql, _ in conn.fetchval_calls), (
            "the assume path ran (the courtesy-lock probe issued): a stopping "
            "worker began acting on a won election"
        )
        assert not shutdown.is_set(), (
            "the resign must land at shutdown START - the worker-wide event "
            "still clear means the drain is still ahead of the pod, and the "
            "row is already back on the market"
        )
        assert conn.close_calls == 0 and not conn.terminated, (
            "the hand-back closed or terminated the conn it rode on"
        )
        assert _elect_attempts(conn) == 1, (
            "the loop re-attempted the election after the stop-race resign: "
            "the park must hold for the rest of the shutdown"
        )
    finally:
        if task is not None:
            await _stop_task(task, shutdown)
        with contextlib.suppress(Exception):
            await parker.execute("ROLLBACK")
        with contextlib.suppress(Exception):
            await parker.close()


# ── Pin 3: the early handover ───────────────────────────────────────────


async def test_pin_leader_resigns_at_stop_start_not_after_the_drain(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A leader that begins shutting down resigns before shutdown completes.

    The pod is leading (flag, term, fence all live). The stop signal
    lands mid-renew-cadence. The resign must issue while the worker-wide
    shutdown event is still CLEAR - the drain runs after it - and the
    pod must already be demoted and parked when it does. Today's shape
    resigned in run()'s teardown, after the whole drain: this pin fails
    under that ordering, the resign never comes while the event is clear.
    The renewals run for real against the pod's own seeded lease row.
    """
    schema = module_pg_schema.schema_name
    conn = _LeaderRecordingConn(clean_pg_conn)
    deps = _make_deps(conn, schema)
    leader = _make_leader(deps, conn)
    loop = asyncio.get_running_loop()
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=loop.time() + _LEADER_LEASE - 1.0,
    )
    await _seed_own_lease(clean_pg_conn, schema, leader._worker_id, term.elected_at)
    deps.lead(term)
    leader._resign_fence = term
    assert deps.leading(), "test premise: the pod is leading"
    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        await wait_for_condition(
            lambda: _renew_attempts(conn) >= 1,
            description="the leader's first lease renewal",
        )

        deps.shutdown_start_event.set()
        await wait_for_condition(
            lambda: len(_resign_calls(conn)) == 1,
            description="the resign at shutdown START",
        )

        assert not shutdown.is_set(), (
            "the resign only ran at teardown: the handover is late by the "
            "whole drain window, the successor waits out the drain"
        )
        assert not deps.is_leader.is_set() and deps.leader_term is None, (
            "the handover must demote: the pod is not leader the instant its resign is in flight"
        )
        assert "leader.election" not in deps.liveness.ages(), (
            "the parked election loop must drop its liveness registration, or "
            "detector 2 trips on a loop that stopped by design mid-drain"
        )
        assert conn.close_calls == 0 and not conn.terminated, (
            "the handover closed a conn: the resign must ride one that "
            "survives the close, and an in-flight sweep must not be cancelled"
        )
        # The parked loop never attempts: zero elect statements the whole time.
        assert _elect_attempts(conn) == 0, (
            "a leading pod that just handed the lease over re-attempted the "
            "election during its own shutdown"
        )
    finally:
        await _stop_task(task, shutdown)


# ── Pin 4: the wake handler no-ops while stopping ───────────────────────


async def test_pin_wake_handler_noops_while_stopping(
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """``wake_election`` arms the wake only on a worker that is not stopping.

    The resign broadcast (the leadership-channel wake that triggers
    immediate election attempts) lands here on every peer, this pod
    included while it stops: the handler must refuse it outright.
    """
    conn = _LeaderRecordingConn(clean_pg_conn)
    deps = _make_deps(conn, "taskq")
    leader = _make_leader(deps, conn)

    # Control: with no stop in progress the wake arms.
    leader.wake_election()
    assert leader._wake_event.is_set(), "the wake seam must arm for a live follower"
    leader._wake_event.clear()

    deps.shutdown_start_event.set()
    leader.wake_election()
    assert not leader._wake_event.is_set(), (
        "a stopping worker armed the election wake: the broadcast must be "
        "IGNORED while stopping, no elect may follow it"
    )


# ── Pin 5: the in-flight quiesce at the resign ──────────────────────────


async def test_pin_handover_demotes_before_the_resign_write_and_cancels_nothing(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """At the resign write, the flag is already down and nothing is cancelled.

    A sweep in flight when the stop lands must quiesce cleanly: the
    handover demotes before the resign write issues, so no leader-gated
    loop can pass its gate and start a new sweep mid-handover, and the
    handover itself neither closes nor terminates any conn - an
    in-flight sweep transaction finishes or aborts whole on its own
    (Postgres transaction semantics), never half-applied.
    """
    schema = module_pg_schema.schema_name
    leading_at_resign: list[bool] = []

    def _on_execute(sql: str, args: tuple[object, ...]) -> None:
        if sql.lstrip().upper().startswith("DELETE FROM") and "maintenance_leader" in sql:
            leading_at_resign.append(deps.leading())

    conn = _LeaderRecordingConn(clean_pg_conn, on_execute=_on_execute)
    deps = _make_deps(conn, schema)
    leader = _make_leader(deps, conn)
    loop = asyncio.get_running_loop()
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=loop.time() + _LEADER_LEASE - 1.0,
    )
    await _seed_own_lease(clean_pg_conn, schema, leader._worker_id, term.elected_at)
    deps.lead(term)
    leader._resign_fence = term

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        deps.shutdown_start_event.set()
        await wait_for_condition(
            lambda: len(_resign_calls(conn)) == 1,
            description="the resign at shutdown START",
        )
        assert leading_at_resign == [False], (
            "the resign write issued while the pod still claimed leadership: "
            "a leader-gated loop could start a new sweep mid-handover"
        )
        assert conn.close_calls == 0 and not conn.terminated, (
            "the handover cancelled conn state: an in-flight sweep must be "
            "left to complete or abort whole, never torn down half-applied"
        )
    finally:
        await _stop_task(task, shutdown)


# ── Pin 7: the failed-resign retry is paced, never a hot spin ───────────


async def test_pin_a_failed_resign_retries_on_the_tick_cadence_not_hot(pg_dsn: str) -> None:
    """A resign that cannot reach the database retries paced, attempt-free.

    The park's retry loop keeps the fence alive until the resign lands.
    With no conn left to ride (the failure path already dropped them),
    the resign fails without touching the network - the conn is the real
    state that names: a live connection the drop already CLOSED, whose
    ``resign()`` short-circuits on ``is_closed()`` before any wire is
    touched - so nothing else in the retry iteration awaits, and an
    unpaced retry would spin the event loop hot for the whole drain. The
    retry must wait out the tick cadence between attempts. The ratio
    does the work: 0.2s holds ~20 tick cadences but tens of thousands of
    hot-loop iterations, a margin no plausible CI load crosses.
    """
    real_conn = await asyncpg.connect(pg_dsn)
    await real_conn.close()
    conn = _LeaderRecordingConn(real_conn)
    deps = _make_deps(conn, "taskq")
    leader = _make_leader(deps, conn)
    loop = asyncio.get_running_loop()
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=loop.time() + _LEADER_LEASE - 1.0,
    )
    deps.lead(term)
    leader._resign_fence = term

    hand_over_calls = 0
    original = leader._hand_over_at_stop

    async def counting() -> None:
        nonlocal hand_over_calls
        hand_over_calls += 1
        await original()

    leader._hand_over_at_stop = counting  # type: ignore[method-assign]  # Why: the counter rides the instance so the production loop body runs unmodified.

    shutdown = asyncio.Event()
    task = asyncio.create_task(leader._election_loop(shutdown))
    try:
        deps.shutdown_start_event.set()
        await asyncio.sleep(0.2)
        assert hand_over_calls <= 40, (
            f"the failing resign retried {hand_over_calls} times in 0.2s: the "
            "retry loop is unpaced and spinning the event loop hot mid-drain"
        )
        assert _elect_attempts(conn) == 0, (
            "the retry loop must stay attempt-free: a stopping worker never "
            "attempts the election, it only re-tries the hand-back"
        )
    finally:
        await _stop_task(task, shutdown)


# ── Pin 6: the orchestrator fires the stop signal before the drain ─────


async def test_pin_orchestrator_sets_the_stop_signal_before_the_drain_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``orchestrate_shutdown`` arms ``shutdown_start_event`` before DRAINING.

    The election loop's park and the early handover hang off the stop
    signal, so the signal must precede the first phase work: the drain
    write must observe it already set, and a full orchestration must
    leave it set.
    """
    import taskq.worker.shutdown as shutdown_mod
    from taskq.backend._protocol import Backend
    from taskq.worker.shutdown import ShutdownPhase, orchestrate_shutdown

    deps = WorkerDeps(
        settings=_worker_settings("taskq"),
        dispatcher_pool=cast(Any, MagicMock()),
        heartbeat_pool=cast(Any, MagicMock()),
        worker_pool=cast(Any, MagicMock()),
        notify_conn=None,
        leader_conn=None,
    )
    backend = AsyncMock(spec=Backend)

    seen_at_drain: list[bool] = []

    async def spy_drain(deps: WorkerDeps, worker_id: UUID, *, call_site: str = "shutdown") -> int:
        seen_at_drain.append(deps.shutdown_start_event.is_set())
        return 0

    monkeypatch.setattr(shutdown_mod, "drain_local_queue_to_pending", spy_drain)

    shutdown = asyncio.Event()
    result = await orchestrate_shutdown(
        deps, deps.settings, new_uuid(), shutdown, None, backend=backend
    )

    assert result == 0
    assert seen_at_drain == [True], (
        "the drain write ran before the stop signal was armed: the election "
        "loop would keep attempting (and could win) into the drain"
    )
    assert deps.shutdown_start_event.is_set()
    assert deps.shutdown_phase is ShutdownPhase.RELEASING
    assert shutdown.is_set()


# ── Integration pins: the row's server-side state during a live drain ──


@pytest.mark.integration
async def test_pin_row_gone_before_the_drain_write_and_successor_elects_during_it(
    pg_dsn: str,
) -> None:
    """The early handover against the real database.

    The lease row stops being the stopping pod's before the DRAINING
    phase's write completes, and a successor elects and wins while the
    drain is still held open: the handover is early, and the drain
    window is the successor's to take.
    """
    from taskq._ids import new_base62, new_uuid
    from taskq.testing.fixtures import _open_pg_backend, _open_pg_backend_on_schema
    from taskq.testing.pg import _create_worker
    from taskq.worker import shutdown as shutdown_mod
    from taskq.worker.leader import MaintenanceLeader as Leader

    schema = f"tsn_{new_base62()}".lower()
    stack_a, deps_a, backend_a = await _open_pg_backend(pg_dsn, schema_name=schema)
    stack_b, deps_b, backend_b = await _open_pg_backend_on_schema(pg_dsn, schema_name=schema)
    wid_a, wid_b = new_uuid(), new_uuid()
    async with deps_a.dispatcher_pool.acquire() as c:
        await _create_worker(c, schema, wid_a)
    async with deps_b.dispatcher_pool.acquire() as c:
        await _create_worker(c, schema, wid_b)

    leader_a = Leader(deps_a, wid_a, backend_a, clock=SystemClock())
    leader_b = Leader(deps_b, wid_b, backend_b, clock=SystemClock())
    shutdown_a, shutdown_b = asyncio.Event(), asyncio.Event()
    task_a = asyncio.create_task(leader_a.run(shutdown_a))
    task_b = asyncio.create_task(leader_b.run(shutdown_b))
    drain_released = asyncio.Event()
    drain_holding = asyncio.Event()
    observed: dict[str, UUID | None] = {}

    async def raw_row() -> Any:
        async with deps_b.dispatcher_pool.acquire() as c:
            return await c.fetchrow(
                f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
            )

    async def slow_drain(deps: WorkerDeps, worker_id: UUID, *, call_site: str = "shutdown") -> int:
        # Runs inside the draining phase, in place of the drain's own
        # write. The resign must land while the drain is still running:
        # a bounded wait for the row to stop being the stopping pod's.
        # Under the old ordering (resign at run()'s teardown, after the
        # phases) this wait can never succeed - the drain is held open
        # until the test releases it, and the resign waits for it.
        async def row_is_no_ours() -> bool:
            rec = await raw_row()
            return rec is None or UUID(str(rec["worker_id"])) != stop_wid

        await wait_for_condition(
            row_is_no_ours,
            description="the lease row to stop being the stopping pod's WHILE the drain runs",
            timeout=5.0,
        )
        rec = await raw_row()
        observed["holder_at_drain"] = None if rec is None else UUID(str(rec["worker_id"]))
        # Hold the drain open: the successor's election must land inside
        # the drain window.
        drain_holding.set()
        await drain_released.wait()
        return 0

    original_drain = shutdown_mod.drain_local_queue_to_pending
    shutdown_mod.drain_local_queue_to_pending = slow_drain
    try:
        await wait_for_condition(
            lambda: deps_a.is_leader.is_set() != deps_b.is_leader.is_set(),
            description="one pod to win the initial election",
            timeout=5.0,
        )
        # Roles are read off the race, not fixed: whoever won is the
        # incumbent this test stops.
        if deps_a.is_leader.is_set():
            stop_deps, stop_wid, stop_shutdown = deps_a, wid_a, shutdown_a
        else:
            stop_deps, stop_wid, stop_shutdown = deps_b, wid_b, shutdown_b

        orchestration = asyncio.create_task(
            shutdown_mod.orchestrate_shutdown(
                stop_deps,
                stop_deps.settings,
                stop_wid,
                stop_shutdown,
                None,
                backend=backend_a if stop_wid == wid_a else backend_b,
            )
        )
        # The successor elects while the stopping pod's drain is still
        # held open inside draining.
        await wait_for_condition(
            lambda: drain_holding.is_set(),
            description="the drain to reach its hold (the row check passed)",
            timeout=5.0,
        )
        successor_deps = deps_b if stop_wid == wid_a else deps_a
        await wait_for_condition(
            lambda: successor_deps.is_leader.is_set(),
            description="a successor to elect DURING the stopping pod's drain",
            timeout=5.0,
        )
        assert observed["holder_at_drain"] != stop_wid, (
            "the lease row still named the stopping pod when the drain write "
            "ran: the handover was late, not at shutdown START"
        )
        drain_released.set()
        result = await asyncio.wait_for(orchestration, timeout=10.0)
        assert result == 0
        assert not stop_deps.is_leader.is_set()
    finally:
        shutdown_mod.drain_local_queue_to_pending = original_drain
        drain_released.set()
        shutdown_a.set()
        shutdown_b.set()
        teardown_budget = _leader_teardown_wait_budget(deps_a.settings)
        for t in (task_a, task_b):
            with contextlib.suppress(asyncio.CancelledError, ExceptionGroup):
                await asyncio.wait_for(t, timeout=teardown_budget)
        await stack_b.aclose()
        await stack_a.aclose()


@pytest.mark.integration
async def test_pin_drain_completes_with_a_different_worker_as_leader(pg_dsn: str) -> None:
    """The drain's machinery is self-contained: no phase reads leadership.

    The stopping pod's full orchestration (real drain write, all four
    phases) completes with exit code 0 while the OTHER pod holds the
    lease: nothing in the shutdown assumes this pod remains leader.
    """
    from taskq._ids import new_base62, new_uuid
    from taskq.testing.fixtures import _open_pg_backend, _open_pg_backend_on_schema
    from taskq.testing.pg import _create_worker
    from taskq.worker import shutdown as shutdown_mod
    from taskq.worker.leader import MaintenanceLeader as Leader

    schema = f"tsn_{new_base62()}".lower()
    stack_a, deps_a, backend_a = await _open_pg_backend(pg_dsn, schema_name=schema)
    stack_b, deps_b, backend_b = await _open_pg_backend_on_schema(pg_dsn, schema_name=schema)
    wid_a, wid_b = new_uuid(), new_uuid()
    async with deps_a.dispatcher_pool.acquire() as c:
        await _create_worker(c, schema, wid_a)
    async with deps_b.dispatcher_pool.acquire() as c:
        await _create_worker(c, schema, wid_b)

    leader_a = Leader(deps_a, wid_a, backend_a, clock=SystemClock())
    leader_b = Leader(deps_b, wid_b, backend_b, clock=SystemClock())
    shutdown_a, shutdown_b = asyncio.Event(), asyncio.Event()
    task_a = asyncio.create_task(leader_a.run(shutdown_a))
    task_b = asyncio.create_task(leader_b.run(shutdown_b))
    try:
        await wait_for_condition(
            lambda: deps_a.is_leader.is_set() != deps_b.is_leader.is_set(),
            description="one pod to win the initial election",
            timeout=5.0,
        )
        if deps_a.is_leader.is_set():
            stop_deps, stop_wid, stop_shutdown, stop_backend = deps_a, wid_a, shutdown_a, backend_a
        else:
            stop_deps, stop_wid, stop_shutdown, stop_backend = deps_b, wid_b, shutdown_b, backend_b
        successor_deps, successor_wid = (deps_b, wid_b) if stop_wid == wid_a else (deps_a, wid_a)

        result = await asyncio.wait_for(
            shutdown_mod.orchestrate_shutdown(
                stop_deps,
                stop_deps.settings,
                stop_wid,
                stop_shutdown,
                None,
                backend=stop_backend,
            ),
            timeout=10.0,
        )
        assert result == 0
        # The successor holds the lease by the time the drain finished:
        # every phase ran under someone else's leadership.
        await wait_for_condition(
            lambda: successor_deps.is_leader.is_set(),
            description="the successor to hold the lease while the stopping pod drains",
            timeout=5.0,
        )
        async with deps_b.dispatcher_pool.acquire() as c:
            rec = await c.fetchrow(
                f'SELECT worker_id FROM "{schema}".maintenance_leader WHERE singleton = true'
            )
        assert rec is not None and UUID(str(rec["worker_id"])) == successor_wid
        assert not stop_deps.is_leader.is_set()
        assert not stop_deps.leading(), "a finished orchestration must leave the pod demoted"
    finally:
        shutdown_a.set()
        shutdown_b.set()
        teardown_budget = _leader_teardown_wait_budget(deps_a.settings)
        for t in (task_a, task_b):
            with contextlib.suppress(asyncio.CancelledError, ExceptionGroup):
                await asyncio.wait_for(t, timeout=teardown_budget)
        await stack_b.aclose()
        await stack_a.aclose()

"""Tests for isolate_self, the departing worker's self-reclaim.

The disposition ITSELF is driven against real Postgres: rows are seeded in a
throwaway schema and the three CASE arms (cancel honoured, budget re-pend,
crashed), the lost race against a peer's reclaim, the reclaim outbox rows and
the produced attempt history are all read back from the server. What stays on
doubles are the shapes a live server cannot arrange on demand: a scripted
driver error at every statement, a connect that fails, a hung ``close()``, and
the mid-isolate cancellation. ``FakeConn`` is fail-closed: it answers the four
statements the isolate path may send and raises on any other, so a production
statement change has to be reflected here instead of being silently absorbed.
"""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test
# identifier, and every value is $-bound (the tests/web_admin/test_batch_detail_pg.py
# header's own rule for the real-PG seeding this file carries).

import asyncio
import json
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from typing import Any, cast

import asyncpg
import pytest
import structlog.testing

from taskq import _shield as shield_mod
from taskq._ids import new_uuid
from taskq.backend._sql import INSERT_EVENTS_DETAIL_BATCH_SQL
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema, pg_backend_on_throwaway_schema
from taskq.testing.pg import create_running_job, create_worker
from taskq.worker import heartbeat as hb_mod
from taskq.worker.deps import WorkerDeps
from taskq.worker.heartbeat import (
    _ISOLATE_ATTEMPTS_BATCH_SQL,
    _ISOLATE_JOBS_SQL_TEMPLATE,
    _SELECT_RUNNING_JOBS_SQL_TEMPLATE,
    isolate_self,
)
from tests._ns_patch import patch_ns
from tests._pg_capability_stub import server_version_metadata
from tests.conftest import _FakePool


@contextmanager
def _isolate_connect(fake: Callable[..., Awaitable[object]]) -> Generator[None]:
    """Route the isolate path's own ``asyncpg.connect`` at *fake* for this block.

    ``monkeypatch`` owns the restore, including on the exception paths these
    tests exercise; a hand-rolled save/restore pair leaks a fake into whatever
    runs next when the body raises before its ``finally``.
    """
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(asyncpg, "connect", fake)
        yield


# ── Test helpers ─────────────────────────────────────────────────────────


class FakeConn:
    """Lightweight asyncpg.Connection stand-in for isolate_self tests.

    Fail-closed: the fake knows the three statements the isolate path is allowed
    to send (the candidate snapshot, the batched arbiter, the batched attempt
    insert) and the one event insert, and RAISES on anything else. A fake that
    answers whatever it is handed turns a production statement change into a
    silently green test - the assertion then measures a statement the fake
    invented.

    The isolate fault injection is the one scripted divergence: execute raises
    the ``fail_execute_with`` driver error at every statement. The candidate
    snapshot answers the ids the fake still holds minus the bound exclusion set,
    and the batched arbiter answers the scripted ``transitioned_rows`` it is
    handed (the rows whose guard the write accepted, and what its ``RETURNING``
    says about each) - a row omitted there is the lost-race shape.
    """

    def __init__(
        self,
        *,
        schema: str = "taskq",
        running_ids: list[object] | None = None,
        transitioned_rows: list[dict[str, object]] | None = None,
        fail_execute_with: BaseException | None = None,
    ) -> None:
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []
        # The two fetches kept apart so a test can assert on the statement it
        # cares about: the candidate snapshot (the exclusion bind) and the
        # batched arbiter (the write's own arguments).
        self.select_calls: list[tuple[str, tuple[object, ...]]] = []
        self.arbiter_calls: list[tuple[str, tuple[object, ...]]] = []
        self._running_ids = running_ids or []
        self._transitioned_rows = transitioned_rows or []
        self._fail_execute_with = fail_execute_with
        # The statements this fake is willing to answer, by identity.
        self._snapshot_sql = _SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=schema)
        self._arbiter_sql = _ISOLATE_JOBS_SQL_TEMPLATE.format(schema=schema)
        self._attempts_sql = _ISOLATE_ATTEMPTS_BATCH_SQL.format(schema=schema)
        self._events_sql = INSERT_EVENTS_DETAIL_BATCH_SQL.format(schema=schema)
        # Hang-gate + terminate tracking for bounded-close tests (mirrors the
        # _FakeConn conventions in tests/test_worker_deps_teardown.py):
        # clear close_wait to make close() block forever (dead PG).
        self.close_calls = 0
        self.close_wait = asyncio.Event()
        self.close_wait.set()  # close() completes instantly by default
        self.terminated = False

    def get_server_version(self) -> object:
        # The dedicated isolate connection answers its open-time capability
        # probe from startup metadata, as a real connection does.
        return server_version_metadata()

    async def execute(self, sql: str, *args: object) -> str:
        if self._fail_execute_with is not None:
            raise self._fail_execute_with
        statement = str(sql)
        if statement not in (self._attempts_sql, self._events_sql):
            raise AssertionError(f"FakeConn refuses an unscripted statement: {statement[:160]!r}")
        self.execute_calls.append((sql, args))
        pieces = sql.rsplit(" ", 1)
        return f"{pieces[0]} 1"

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        if self._fail_execute_with is not None:
            raise self._fail_execute_with
        statement = str(sql)
        if statement == self._arbiter_sql:
            # The batched arbiter: it answers only the ids it was bound, so a
            # row the fake was not scripted to transition stays a lost race.
            self.arbiter_calls.append((statement, args))
            requested = {str(job_id) for job_id in cast("list[object]", args[0])}
            return [row for row in self._transitioned_rows if str(row["id"]) in requested]
        if statement == self._snapshot_sql:
            # The candidate snapshot. Mirror the statement's exclusion predicate:
            # rows whose id sits in the second bound parameter never come back, so
            # a missed exclusion shows up as a re-pended row rather than only as a
            # bad bind.
            self.select_calls.append((statement, args))
            excluded = {str(job_id) for job_id in cast("list[object]", args[1])}
            return [{"id": job_id} for job_id in self._running_ids if str(job_id) not in excluded]
        raise AssertionError(f"FakeConn refuses an unscripted statement: {statement[:160]!r}")

    async def close(self) -> None:
        self.close_calls += 1
        await self.close_wait.wait()

    def terminate(self) -> None:
        self.terminated = True
        self.close_wait.set()  # aborts any in-flight close() wait

    def transaction(self) -> "_FakeTransaction":
        return _FakeTransaction()


class _FakeTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: object) -> None:
        return None


def _worker_settings(pg_dsn: str, **overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"TASKQ_PG_DSN": pg_dsn}
    for key, value in overrides.items():
        if not key.startswith("TASKQ_"):
            data[f"TASKQ_{key}"] = value
        else:
            data[key] = value
    return WorkerSettings.load_from_dict(data)


def _make_deps(
    *,
    schema: str = "taskq",
    lock_lease: float = 60.0,
    heartbeat_interval: float = 10.0,
) -> WorkerDeps:
    settings = _worker_settings(
        "postgresql://x:x@localhost/x",
        SCHEMA_NAME=schema,
        LOCK_LEASE=str(lock_lease),
        HEARTBEAT_INTERVAL=str(heartbeat_interval),
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )
    return deps


# ── Test: isolate_self opens a fresh asyncpg.connect ─────────────────────


async def test_isolate_self_writes_reclaim_event_rows() -> None:
    """Every job isolate_self transitions rides the crash-reclaim outbox
    channel: one batched job_events insert (the sweep's event writer
    shape) whose rows carry reason='lock_expired' (the channel key
    poll_reclaim_events tails) and cause='isolate_self' (which origin
    fired), with the arm's to_state. Without it, an isolate-reclaimed
    job is invisible to poll_reclaim_events and watch_reclaims while
    the row and the attempt history both say it is long gone."""

    job_rows: list[dict[str, object]] = [
        {
            "id": new_uuid(),
            "attempt": 1,
            "started_at": "2025-01-01T00:00:00Z",
            "status": "pending",
            "due_at": "2025-01-01T00:00:00Z",
        },
        {
            "id": new_uuid(),
            "attempt": 2,
            "started_at": "2025-01-01T00:00:01Z",
            "status": "cancelled",
            "due_at": "2025-01-01T00:00:01Z",
        },
    ]

    conn = FakeConn(running_ids=[row["id"] for row in job_rows], transitioned_rows=job_rows)

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    import json

    with _isolate_connect(fake_connect):
        deps = _make_deps()
        shutdown = asyncio.Event()
        await isolate_self(deps, new_uuid(), shutdown)

        assert shutdown.is_set()
        event_calls = [(sql, args) for sql, args in conn.execute_calls if "job_events" in sql]
        assert len(event_calls) == 1, (
            f"isolate_self must batch its reclaim events into one insert, got {len(event_calls)}"
        )
        _sql, args = event_calls[0]
        job_ids, details, kind = args[0], args[1], args[2]
        assert kind == "state_change"
        assert list(job_ids) == [row["id"] for row in job_rows]  # type: ignore[arg-type] # Why: FakeConn records untyped tuples; the insert's $1 is the uuid[] binding.
        detail_json = cast("tuple[object, ...]", details)
        parsed = [json.loads(str(d)) for d in detail_json]
        # One event per transitioned row, carrying the status the arbiter's
        # RETURNING reported for it: the write's CASE decides the arm, and
        # this path only reports what the row now says.
        assert [detail["to_state"] for detail in parsed] == [row["status"] for row in job_rows]
        for detail in parsed:
            assert detail["from_state"] == "running"
            assert detail["reason"] == "lock_expired"
            assert detail["cause"] == "isolate_self"
            assert detail["worker_id"]


async def test_isolate_self_classifies_from_the_arbiter_not_the_snapshot() -> None:
    """The classification and the attempt fence read the ARBITER's RETURNING,
    never the candidate snapshot.

    A refund that committed in the SELECT->arbiter window de-charges and
    un-stamps the row before the arbiter takes its lock, and the arbiter's
    own budget CASE then re-pends it. The statement's RETURNING is the
    trustworthy read - it is taken under the row lock, so no refund can
    interleave after it - and both consumers ride it: the reclaim event's
    to_state reports what the write actually decided, and the fence sees
    the un-stamped charge and mints no attempt row. Reading either from the
    snapshot would fabricate a verdict the ledger does not carry: a
    'crashed' to_state above a jobs row that says pending, and an attempt
    row for an epoch the live counter never carried."""

    job_id = new_uuid()

    # The arbiter's RETURNING: the refund committed in the window (the
    # charge de-charged: attempt 2 -> 1; the stamp un-stamped), the
    # arbiter re-evaluated the budget on the live row and re-pended it.
    arbiter_returning: dict[str, object] = {
        "id": job_id,
        "attempt": 1,
        "started_at": None,
        "status": "pending",
        "due_at": "2025-01-01T00:00:00Z",
    }

    conn = FakeConn(running_ids=[job_id], transitioned_rows=[arbiter_returning])

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object] | None = None,
    ) -> FakeConn:
        return conn

    import json

    with _isolate_connect(fake_connect):
        deps = _make_deps()
        shutdown = asyncio.Event()
        await isolate_self(deps, new_uuid(), shutdown)

        assert shutdown.is_set()
        # The event carries the arbiter's verdict: to_state pending - not
        # the snapshot's 'crashed'.
        event_calls = [(sql, args) for sql, args in conn.execute_calls if "job_events" in sql]
        assert len(event_calls) == 1, (
            f"the reclaim event must land exactly once, got {len(event_calls)}"
        )
        _sql, args = event_calls[0]
        details = cast("tuple[object, ...]", args[1])
        detail = json.loads(str(details[0]))
        assert detail["to_state"] == "pending", (
            f"the classification must read the arbiter's RETURNING "
            f"(status='pending' behind the refund), got to_state="
            f"{detail['to_state']!r} - a fabricated verdict the ledger "
            "does not carry"
        )
        # The fence's other half stands with it: the re-pended row's
        # un-stamped charge writes no attempt row (nothing was executed
        # for the isolate to charge).
        attempt_inserts = [(sql, args) for sql, args in conn.execute_calls if "job_attempts" in sql]
        assert attempt_inserts == [], (
            f"the refunded row's isolate must not mint an attempt row, got {len(attempt_inserts)}"
        )


async def test_isolate_self_opens_fresh_connect() -> None:
    """isolate_self opens a fresh asyncpg.connect() - not the heartbeat pool."""

    connect_calls: list[tuple[str, float]] = []

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        connect_calls.append((dsn, timeout))
        return FakeConn()

    with _isolate_connect(fake_connect):
        deps = _make_deps()
        shutdown = asyncio.Event()
        await isolate_self(deps, new_uuid(), shutdown)
        assert len(connect_calls) == 1
        # The operator's handshake bound (TASKQ_PG_CONNECT_TIMEOUT), not a
        # second hardcoded 5 s that would disagree with the pools isolate is
        # replacing.
        assert connect_calls[0][1] == deps.settings.pg_connect_timeout


async def test_isolate_self_stops_the_producer_before_the_candidate_snapshot() -> None:
    """The stop must already be visible when the running-row SELECT executes.

    Checking the event after isolate returns would also pass if a claim could still
    land between the snapshot and the stop, recreating the double-run window.
    """
    deps = _make_deps()

    class _StopCheckingConn(FakeConn):
        stopped_at_snapshot: bool | None = None

        async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
            if str(sql) == self._snapshot_sql:
                # Record, then assert after isolate_self returns: its deliberate
                # exception containment must not swallow this probe's assertion.
                self.stopped_at_snapshot = deps.producer_stop_event.is_set()
            return await super().fetch(sql, *args)

    conn = _StopCheckingConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object] | None = None,
    ) -> FakeConn:
        return conn

    with _isolate_connect(fake_connect):
        await isolate_self(deps, new_uuid(), asyncio.Event())

    assert conn.stopped_at_snapshot is True, "the candidate snapshot ran before the producer stop"


async def test_isolate_self_carries_direct_tls_to_its_dedicated_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shutdown isolation connection uses the same TLS mode as the worker pools."""
    captured: dict[str, object] = {}

    async def fake_connect(_dsn: str, **kwargs: object) -> FakeConn:
        captured.update(kwargs)
        return FakeConn()

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    deps = _make_deps()
    deps.settings = _worker_settings(
        "postgresql://x:x@localhost/x?sslmode=require", PG_DIRECT_TLS="true"
    )
    shutdown = asyncio.Event()

    await isolate_self(deps, new_uuid(), shutdown)

    assert captured["direct_tls"] is True
    assert shutdown.is_set()


# ── Test: shutdown.set() called even when connect fails ──────────────────


async def test_isolate_self_shutdown_even_on_connect_failure() -> None:
    """isolate_self calls shutdown.set() even when asyncpg.connect() raises."""

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        raise OSError("connection refused")

    with _isolate_connect(fake_connect):
        deps = _make_deps()
        shutdown = asyncio.Event()
        await isolate_self(deps, new_uuid(), shutdown)
        assert shutdown.is_set()


# ── Test: a statement failure inside the isolation is surfaced ──────


async def test_isolate_self_reports_a_statement_failure_and_still_ends_the_worker() -> None:
    """A driver error on the isolation's first statement must reach the
    operator and must not leave the worker running.

    The whole isolation body was reshaped into batched statements, so the
    failure contract matters as much as the happy path: the transaction is
    abandoned, the error is logged as ``isolate_self_failure`` with the
    underlying cause attached (a bare "isolate failed" would send the
    on-call operator hunting with nothing to look at), and ``shutdown`` is
    still set in the finally - the departure is not blocked by the failure,
    which is the whole point of walking away from a degraded link.
    """
    conn = FakeConn(fail_execute_with=asyncpg.InsufficientPrivilegeError("denied"))

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    import structlog.testing

    with _isolate_connect(fake_connect), structlog.testing.capture_logs() as logs:
        deps = _make_deps()
        shutdown = asyncio.Event()
        await asyncio.wait_for(isolate_self(deps, new_uuid(), shutdown), timeout=10.0)

    failures = [entry for entry in logs if entry["event"] == "isolate-self-failure"]
    assert len(failures) == 1, f"expected exactly one failure log, got {[e['event'] for e in logs]}"
    assert "InsufficientPrivilegeError" in str(failures[0]["error"]), (
        "the log must carry the underlying cause, not just the fact of failure: "
        f"got {failures[0]['error']!r}"
    )
    assert shutdown.is_set(), (
        "a statement failure inside the isolation must still end the worker - "
        "the departing process cannot stay up waiting on the dead link it is "
        "walking away from"
    )


@pytest.mark.integration
async def test_isolate_self_rolls_back_the_batch_when_the_event_insert_fails(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure after the batched arbiter must commit none of its effects.

    The event INSERT is the isolation transaction's last write. Refusing it
    after the real UPDATE and attempt INSERT have run proves those earlier
    writes roll back with it: the job stays running and owned, no attempt row
    survives, and the departing worker still shuts down with the cause logged.
    """
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    job_id = await create_running_job(clean_pg_conn, schema, worker_id, with_events=False)
    writes: list[str] = []

    class _FailEventConn:
        def __init__(self, conn: asyncpg.Connection) -> None:
            self._conn = conn

        async def fetch(self, sql: str, *args: object) -> list[Any]:
            return await self._conn.fetch(sql, *args)

        async def execute(self, sql: str, *args: object) -> str:
            if "INSERT INTO" in sql and ".job_attempts" in sql:
                result = await self._conn.execute(sql, *args)
                writes.append("attempt")
                return result
            if "INSERT INTO" in sql and ".job_events" in sql:
                writes.append("event")
                raise asyncpg.InsufficientPrivilegeError("event insert denied")
            return await self._conn.execute(sql, *args)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._conn, name)

    real_connect = asyncpg.connect

    async def fake_connect(dsn: str, **kwargs: object) -> _FailEventConn:
        return _FailEventConn(await real_connect(module_pg_schema.pg_dsn))

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    shutdown = asyncio.Event()
    with structlog.testing.capture_logs() as logs:
        await isolate_self(_make_deps(schema=schema), worker_id, shutdown)

    assert writes == ["attempt", "event"], (
        "the probe must reach the event failure only after the real attempt write; "
        f"otherwise its rollback assertions are vacuous, got {writes!r}"
    )
    assert shutdown.is_set()
    assert any(entry["event"] == "isolate-self-failure" for entry in logs)
    row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status, locked_by_worker FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None
    assert row["status"] == "running", (
        "the failed event write must roll back the arbiter's re-pend, not leave "
        "a reclaimed row without its audit event"
    )
    assert row["locked_by_worker"] == worker_id
    attempts = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1', job_id
    )
    events = await clean_pg_conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1', job_id
    )
    assert attempts == 0, "the attempt batch must share the failed transaction's fate"
    assert events == 0


# ── Test: isolate_self writes the batched AttemptRow insert ──────────────


async def test_isolate_self_writes_a_batched_attempt_insert() -> None:
    """isolate_self writes the batch's attempt rows in ONE insert, with the
    arbiter's own per-row values bound as parallel arrays."""

    job_rows: list[dict[str, object]] = [
        {
            "id": new_uuid(),
            "attempt": 1,
            "started_at": "2025-01-01T00:00:00Z",
            "status": "pending",
            "due_at": "2025-01-01T00:00:00Z",
        },
        {
            "id": new_uuid(),
            "attempt": 2,
            "started_at": "2025-01-01T00:00:01Z",
            "status": "crashed",
            "due_at": "2025-01-01T00:00:01Z",
        },
    ]
    conn = FakeConn(running_ids=[row["id"] for row in job_rows], transitioned_rows=job_rows)

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    with _isolate_connect(fake_connect):
        worker_id = new_uuid()
        deps = _make_deps()
        shutdown = asyncio.Event()
        await isolate_self(deps, worker_id, shutdown)

        assert shutdown.is_set()
        # Match on the target table, not the statement's first word: the
        # attempt INSERT is a WITH holder ... INSERT ... statement.
        insert_calls = [(sql, args) for sql, args in conn.execute_calls if "job_attempts" in sql]
        assert len(insert_calls) == 1, (
            f"the batch's attempt rows must ride one insert, got {len(insert_calls)}"
        )
        _sql, args = insert_calls[0]
        # Seven parallel arrays, one entry per attempt row: unnest stops at the
        # shortest array, so a short or mis-ordered one would silently drop or
        # mis-attribute rows. One statement per worker, never per row, is what
        # keeps the walk-away at a constant round-trip count.
        assert len(args) == 7
        job_ids, attempts, started_ats, worker_ids, durations, messages, due_ats = args
        assert list(job_ids) == [row["id"] for row in job_rows]
        assert list(attempts) == [row["attempt"] for row in job_rows]
        assert list(started_ats) == [row["started_at"] for row in job_rows]
        assert list(worker_ids) == [worker_id, worker_id]
        assert list(durations) == [None, None]
        assert list(messages) == [None, None]
        # due_at is the arbiter's OLD.scheduled_at, which the re-pend has
        # already overwritten on the live row: the statement's RETURNING is the
        # only place the claim-time due time survives
        # (01.00.20_04_pre_attempt_due_at.sql). A due_at off clock_timestamp()
        # or the rescheduled value is the mis-stamp this asserts against.
        assert list(due_ats) == [row["due_at"] for row in job_rows]
        # The arbiter is bound to this worker's id: the guard, not the earlier
        # snapshot, is what makes a row this worker's to transition.
        assert conn.arbiter_calls[0][1][1] == worker_id


# ── Test: isolate_self honours case shape ──────────────────────────


@pytest.mark.integration
async def test_isolate_self_transitions_each_disposition_arm_on_a_real_server(
    pg_dsn: str,
) -> None:
    """One isolate, three rows, three verdicts - read back from the server.

    The disposition is one UPDATE whose CASE decides, per row, between the
    operator's cancel, the budget re-pend and the crash. Each arm is pinned by
    the row state it produces, not by the statement's text:

    * a cancel in flight (``cancel_phase != 0``) terminalises as ``cancelled``
      with the phase preserved as the audit trail - and it does so while the row
      still has retry budget left, which is what proves operator intent outranks
      the budget arm rather than sitting after it;
    * a row with budget left is handed back (``pending``): the live row is
      rescheduled off its own retry curve, while the attempt row keeps the
      claim-time due time the write read off its own pre-update row move;
    * a row with no budget left crashes with the isolate's own error class and
      message stamped on the row.

    The row also carries which verdict it took into the reclaim outbox and the
    attempt history: every transitioned row gets an attempt row (the charge it
    spent) and one ``state_change`` event naming ``isolate_self``.
    """
    isolate_worker = new_uuid()
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="isolate_arms") as app:
        schema = app.deps.settings.schema_name
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                f"""INSERT INTO "{schema}".workers (id, hostname, pid, queues)
                    VALUES ($1, 'isolate-arms-host', 4242, ARRAY['default']::text[])""",
                isolate_worker,
            )
            # Budget left AND a cancel in flight: only arm ordering decides.
            cancelled_id = await create_running_job(
                conn,
                schema,
                isolate_worker,
                attempt=0,
                max_attempts=3,
                cancel_phase=1,
                with_events=False,
            )
            repended_id = await create_running_job(
                conn, schema, isolate_worker, attempt=0, max_attempts=3, with_events=False
            )
            crashed_id = await create_running_job(
                conn, schema, isolate_worker, attempt=3, max_attempts=3, with_events=False
            )
            vanilla_id = await create_running_job(
                conn, schema, isolate_worker, attempt=0, max_attempts=3, with_events=False
            )
            flow_id = new_uuid()
            await conn.execute(
                f"UPDATE \"{schema}\".jobs SET step_key = 'src', fairness_key = $2, "
                "metadata = metadata || $3::jsonb WHERE id = $1",
                repended_id,
                str(flow_id),
                json.dumps({"flow_id": str(flow_id), "wf_caller_emit_hold": True}),
            )
            await conn.execute(
                f'UPDATE "{schema}".jobs SET metadata = $2::jsonb WHERE id = $1',
                vanilla_id,
                json.dumps({"wf_caller_emit_hold": True}),
            )
            # A distinctive retry curve on all three rows: base = cap = 30 s,
            # fixed backoff, no jitter. The re-pend must land the row on THIS
            # curve, so a hardcoded flat delay (or the enqueue default of 5 s)
            # is visible as a different scheduled_at below.
            await conn.execute(
                f'UPDATE "{schema}".jobs SET retry_base_seconds = 30, retry_cap_seconds = 30, '
                "retry_backoff = 'fixed', retry_jitter = 0 WHERE id = ANY($1::uuid[])",
                [cancelled_id, repended_id, crashed_id],
            )
            # The promoted source's page-width reservation: a terminal arm must
            # remove it, the re-pend must keep it (it is still live work).
            await conn.execute(
                f'UPDATE "{schema}".jobs '
                "SET metadata = metadata || "
                '\'{"wf_emit_reservation": {"version": 1, "width": 3}}\'::jsonb '
                "WHERE id = ANY($1::uuid[])",
                [cancelled_id, repended_id, crashed_id],
            )
        finally:
            await conn.close()

        deps = app.deps
        shutdown = asyncio.Event()
        with structlog.testing.capture_logs() as logs:
            await isolate_self(deps, isolate_worker, shutdown)

        assert deps.producer_stop_event.is_set(), (
            "the isolate must stop the claim path before its snapshot: a claim "
            "landing after the snapshot is re-pended under a live local body"
        )
        assert not [entry for entry in logs if entry["event"] == "isolate-self-failure"], (
            "the isolation itself failed, so the row assertions below would be "
            "reading an untouched table: " + str([e for e in logs if "error" in e])
        )
        assert shutdown.is_set()

        rows = {}
        conn = await asyncpg.connect(pg_dsn)
        try:
            for row in await conn.fetch(
                f"SELECT id, status::text AS status, cancel_phase, error_class, error_message, "
                f"finished_at, scheduled_at, locked_by_worker, metadata "
                f'FROM "{schema}".jobs ORDER BY id'
            ):
                rows[row["id"]] = row
            events = await conn.fetch(
                f'SELECT job_id, detail, occurred_at FROM "{schema}".job_events '
                "WHERE kind = 'state_change' ORDER BY id"
            )
            attempts = await conn.fetch(
                f'SELECT job_id, error_class FROM "{schema}".job_attempts ORDER BY job_id, attempt'
            )
        finally:
            await conn.close()

        cancelled = rows[cancelled_id]
        assert cancelled["status"] == "cancelled", (
            "a cancel in flight must terminalise as cancelled rather than being "
            f"re-pended on the remaining budget: the arm order put the budget first, got {cancelled['status']!r}"
        )
        assert cancelled["cancel_phase"] == 1, (
            "the honoured cancel must keep its phase as the audit trail"
        )
        assert cancelled["finished_at"] is not None
        assert cancelled["locked_by_worker"] is None
        assert cancelled["error_class"] is None, "a cancel-honouring row has no failure to describe"
        assert "wf_emit_reservation" not in json.loads(cancelled["metadata"]), (
            "the cancelled arm terminalises the row, so the page-width reservation "
            "must not survive it"
        )

        repended = rows[repended_id]
        assert repended["status"] == "pending"
        assert repended["locked_by_worker"] is None
        assert repended["finished_at"] is None, "a handed-back row is not finished"
        repended_event = next(event for event in events if event["job_id"] == repended_id)
        # Both stamps come from PostgreSQL in the same isolate transaction.
        # Comparing against the test host's clock would make Docker VM skew or
        # a loaded scheduler indistinguishable from a wrong retry curve.
        delay_seconds = (repended["scheduled_at"] - repended_event["occurred_at"]).total_seconds()
        assert 25 <= delay_seconds <= 35, (
            "the re-pend must reschedule on the row's OWN retry curve (30 s, fixed, "
            "no jitter): a flat delay or the enqueue default would hand the row "
            f"back off-schedule, got {delay_seconds:.1f}s"
        )
        assert repended["error_class"] is None
        repended_metadata = json.loads(repended["metadata"])
        assert repended_metadata["wf_emit_reservation"] == {"version": 1, "width": 3}, (
            "a handed-back row is still live work: its reservation key must survive "
            "the re-pend or the run's derived capacity stops charging it"
        )
        assert "wf_caller_emit_hold" not in repended_metadata, repended_metadata
        vanilla = rows[vanilla_id]
        assert vanilla["status"] == "pending"
        assert json.loads(vanilla["metadata"]).get("wf_caller_emit_hold") is True, (
            "isolate re-pend mutated vanilla caller-owned metadata"
        )

        crashed = rows[crashed_id]
        assert crashed["status"] == "crashed"
        assert crashed["error_class"] == "HeartbeatLost", (
            "the crashed arm must self-describe with the isolate's own class, not "
            f"the sweep's WorkerCrashed: {crashed['error_class']!r}"
        )
        assert "heartbeat" in str(crashed["error_message"]).lower()
        assert crashed["finished_at"] is not None
        assert crashed["locked_by_worker"] is None
        assert "wf_emit_reservation" not in json.loads(crashed["metadata"]), (
            "the crashed arm terminalises the row, so the page-width reservation "
            "must not survive it"
        )

        assert {str(event["job_id"]) for event in events} == {
            str(cancelled_id),
            str(repended_id),
            str(crashed_id),
            str(vanilla_id),
        }
        by_job = {str(event["job_id"]): json.loads(str(event["detail"])) for event in events}
        assert [
            by_job[str(job)]["to_state"]
            for job in (cancelled_id, repended_id, crashed_id, vanilla_id)
        ] == ["cancelled", "pending", "crashed", "pending"]
        for detail in by_job.values():
            assert detail["reason"] == "lock_expired"
            assert detail["cause"] == "isolate_self"

        assert {str(attempt["job_id"]) for attempt in attempts} == {
            str(cancelled_id),
            str(repended_id),
            str(crashed_id),
            str(vanilla_id),
        }
        assert all(attempt["error_class"] == "HeartbeatLost" for attempt in attempts)

        [complete] = [entry for entry in logs if entry["event"] == "isolate-self-complete"]
        assert (
            complete["jobs_pending_count"],
            complete["jobs_crashed_count"],
            complete["jobs_cancelled_count"],
            complete["jobs_lost_race_count"],
        ) == (2, 1, 1, 0)


@pytest.mark.integration
async def test_isolate_self_counts_a_row_a_peer_reclaimed_as_a_lost_race(
    pg_dsn: str,
) -> None:
    """A row the SELECT saw but the arbiter's guard no longer owns is a lost race.

    The leader's sweep can reclaim one of this worker's rows in the
    SELECT->arbiter window. The guard then leaves it alone (the winner owns
    that transition), and the isolate must count it as lost rather than
    reporting a verdict the row never took: the counts in the complete log are
    the operator's arithmetic (selected = pending + crashed + cancelled +
    lost_race), and the peer's transition must survive untouched.
    """
    isolate_worker = new_uuid()
    async with pg_backend_on_throwaway_schema(pg_dsn, prefix="isolate_race") as app:
        schema = app.deps.settings.schema_name
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                f"""INSERT INTO "{schema}".workers (id, hostname, pid, queues)
                    VALUES ($1, 'isolate-race-host', 4242, ARRAY['default']::text[])""",
                isolate_worker,
            )
            mine_id = await create_running_job(
                conn, schema, isolate_worker, attempt=0, with_events=False
            )
            stolen_id = await create_running_job(
                conn, schema, isolate_worker, attempt=0, with_events=False
            )
        finally:
            await conn.close()

        peer = await asyncpg.connect(pg_dsn)
        snapshot_sql = _SELECT_RUNNING_JOBS_SQL_TEMPLATE.format(schema=schema)
        module_dsn = app.deps.settings.pg_dsn_direct
        assert module_dsn is not None
        # Captured before the patch: inside fake_connect, ``asyncpg.connect`` is
        # the fake itself.
        real_connect = asyncpg.connect

        class _PeerReclaimingConn:
            """Real connection proxy: a peer reclaims one row after the snapshot."""

            def __init__(self, inner: asyncpg.Connection) -> None:
                self._conn = inner
                self.reclaimed = False

            async def fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
                rows = await self._conn.fetch(sql, *args)
                if str(sql) == snapshot_sql and not self.reclaimed:
                    self.reclaimed = True
                    # The leader's own reclaim, committed from another session:
                    # the row is now pending and owned by nobody.
                    await peer.execute(
                        f"UPDATE \"{schema}\".jobs SET status = 'pending', "
                        "locked_by_worker = NULL, lock_expires_at = NULL WHERE id = $1",
                        stolen_id,
                    )
                return rows

            def __getattr__(self, name: str) -> Any:
                return getattr(self._conn, name)

        async def fake_connect(
            dsn: str,
            *,
            timeout: float,
            command_timeout: float | None = None,
            connection_class: type[object] | None = None,
        ) -> _PeerReclaimingConn:
            return _PeerReclaimingConn(await real_connect(module_dsn))

        with _isolate_connect(fake_connect):
            deps = app.deps
            shutdown = asyncio.Event()
            with structlog.testing.capture_logs() as logs:
                await isolate_self(deps, isolate_worker, shutdown)
        await peer.close()

        assert shutdown.is_set()
        [complete] = [entry for entry in logs if entry["event"] == "isolate-self-complete"]
        assert complete["jobs_lost_race_count"] == 1, (
            "the peer-reclaimed row was selected but never transitioned by this "
            f"worker: {complete!r}"
        )
        assert complete["jobs_pending_count"] == 1, (
            "only this worker's own row may be re-pended by this worker"
        )

        conn = await asyncpg.connect(pg_dsn)
        try:
            statuses = {
                row["id"]: (row["status"], row["locked_by_worker"])
                for row in await conn.fetch(
                    f'SELECT id, status::text AS status, locked_by_worker FROM "{schema}".jobs'
                )
            }
            stolen_events = await conn.fetchval(
                f'SELECT count(*) FROM "{schema}".job_events WHERE job_id = $1', stolen_id
            )
        finally:
            await conn.close()

        assert statuses[mine_id][0] == "pending"
        assert statuses[stolen_id] == ("pending", None), (
            "the peer's reclaim must survive untouched: the loser must not "
            f"re-pend or re-stamp it, got {statuses[stolen_id]!r}"
        )
        assert stolen_events == 0, (
            "a row this worker did not transition must get no reclaim event from it"
        )


# ── Test: asyncio.shield on terminal writes ───────────────────────────────


async def test_isolate_self_shields_terminal_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The isolation transaction runs shielded from outer task cancellation.

    ``isolate_self`` is awaited from shutdown paths that are themselves
    cancellable (a SIGTERM handler with its own deadline). Without the shield, a
    cancel arriving mid-transaction aborts the COMMIT and leaves the worker's
    rows ``running`` behind a process that is exiting - the row only a
    lock-lease expiry can recover. The shield lives in
    :func:`taskq._shield.shield_with_retrieval` (it, not the heartbeat module,
    is the caller of ``asyncio.shield``), so the module-local binding patched
    here is that module's own ``asyncio``: exactly one shielded call.
    """
    shield_calls: list[object] = []
    _real_shield = asyncio.shield

    async def _tracking_shield(coro: object) -> object:
        shield_calls.append(coro)
        return await _real_shield(coro)  # type: ignore[arg-type] # Why: coro wraps _inner; passthrough to real shield.

    patch_ns(monkeypatch, shield_mod, "asyncio", shield=_tracking_shield)
    shield_job_id = new_uuid()
    conn = FakeConn(
        running_ids=[shield_job_id],
        transitioned_rows=[
            {
                "id": shield_job_id,
                "attempt": 0,
                "started_at": "2025-01-01T00:00:00Z",
                "status": "pending",
                "due_at": "2025-01-01T00:00:00Z",
            }
        ],
    )

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    with _isolate_connect(fake_connect):
        deps = _make_deps()
        shutdown = asyncio.Event()
        await isolate_self(deps, new_uuid(), shutdown)
        assert len(shield_calls) == 1
        assert shutdown.is_set()


# ── Bounded conn close in the finally path ──────────────────────────────
#
# isolate_self only runs when PG is already suspected dead (heartbeat
# failures exceeded); its ``finally: await conn.close()`` could then block
# indefinitely on exactly the dead PG that triggered it, wedging the
# worker's shutdown signalling. These tests pin the bounded-close
# discipline (asyncio.wait_for + terminate on timeout) applied via
# ``close_conn_bounded``; the shrink seam is the same module-global
# monkeypatch convention as tests/test_worker_deps_teardown.py.


async def test_isolate_self_terminates_hung_conn_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung conn.close() in isolate_self's finally is terminated after the
    bounded timeout; isolate_self still completes and signals shutdown."""
    monkeypatch.setattr(hb_mod, "CLOSE_TIMEOUT_SECS", 0.05)
    conn = FakeConn()
    conn.close_wait.clear()  # close() blocks forever from now on

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    deps = _make_deps()
    shutdown = asyncio.Event()
    # Why the outer timeout: unguarded, the finally awaited conn.close()
    # unbounded, so the red state would hang forever instead of failing fast.
    async with asyncio.timeout(5):
        await isolate_self(deps, new_uuid(), shutdown)

    assert conn.terminated is True
    assert conn.close_calls == 1
    assert shutdown.is_set()


async def test_isolate_self_fast_close_not_terminated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Healthy close(): the isolate-self conn is closed once and never
    terminated. A no-regression pin."""
    conn = FakeConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    monkeypatch.setattr(asyncpg, "connect", fake_connect)
    deps = _make_deps()
    shutdown = asyncio.Event()
    await isolate_self(deps, new_uuid(), shutdown)

    assert conn.close_calls == 1
    assert conn.terminated is False
    assert shutdown.is_set()


# ── Test: isolate excludes still-owned rows and routes them to the interrupt arm ──


async def test_isolate_self_cancels_live_actors_and_excludes_their_rows() -> None:
    """A still-executing actor's row must never enter the re-pend.

    Isolate must never re-pend a running row whose local actor is still
    executing: a peer claims the row when its
    scheduled_at arrived and ran it concurrently with the body still in
    flight, a double run. Now isolate cancels the local actors the same way
    the orchestrator's CANCELLING phase does (origin stamp, cancel event,
    task cancel) so each consumer routes through its SHUTDOWN-origin
    mark_interrupted arm, waits for that bounded, and excludes the rows
    from the re-pend selection: their release belongs to the interrupt
    arms (hold earned, attempt spent).
    """
    from types import SimpleNamespace

    from taskq.backend._protocol import CancelPhase
    from taskq.context import CancelOrigin

    job_id = new_uuid()
    interrupt_writes: list[object] = []
    origin_stamps: list[CancelOrigin] = []
    cancel_event = asyncio.Event()

    async def _fake_consumer() -> None:
        # Park the way a real consumer does between flag polls; on cancel,
        # the shutdown-origin interrupt arm runs its release write during
        # unwinding.
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            interrupt_writes.append(job_id)
            raise

    entry_task = asyncio.create_task(_fake_consumer())
    # Let the consumer reach its park: a real consumer task is long
    # started by the time a heartbeat failure isolates the worker, and a
    # cancel delivered before a task's first run never executes its body.
    await asyncio.sleep(0)
    entry = SimpleNamespace(
        job_id=job_id,
        task=entry_task,
        ctx=SimpleNamespace(
            cancel_event=cancel_event,
            _set_cancel_origin=origin_stamps.append,
            claim_epoch=1,
        ),
        cancel_phase=CancelPhase.NONE,
        cancel_observed_at=None,
        cancel_origin=CancelOrigin.NONE,
    )
    # _ActiveJob is the registry's entry type; the fake carries the exact
    # attribute surface isolate_self reads.
    deps = _make_deps()
    deps.active_jobs._by_id[job_id] = entry  # type: ignore[reportAttributeAccessUsage, index-assign]  # Why: unit test injects a minimal entry; the registry's real register() needs a full JobContext the fake replaces.

    conn = FakeConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    import asyncpg as apg

    mp = pytest.MonkeyPatch()
    mp.setattr(apg, "connect", fake_connect)
    try:
        shutdown = asyncio.Event()
        await asyncio.wait_for(isolate_self(deps, new_uuid(), shutdown), timeout=10.0)
    finally:
        mp.undo()

    # The actor got the cancelling-phase treatment: cooperative event, the
    # shutdown origin stamp (the interrupt arm's routing key), and the
    # task cancellation that delivered it into unwinding.
    assert cancel_event.is_set()
    assert origin_stamps == [CancelOrigin.SHUTDOWN]
    assert interrupt_writes == [job_id], (
        "the consumer's interrupt arm must run: the row's release with the "
        "hold and the spent attempt belongs to it, not to the re-pend"
    )
    assert entry_task.done()

    assert len(conn.select_calls) == 1
    _sql, select_args = conn.select_calls[0]
    assert len(select_args) == 3
    assert job_id in cast("list[object]", select_args[1]), (
        "the re-pend selection must exclude the row the local actor owns"
    )
    assert select_args[2] == [1], (
        "the exclusion must name the claim epoch this process holds the row at"
    )
    assert shutdown.is_set()


# ── Test: isolate excludes claim-intent rows (the take-to-register window) ──


async def test_isolate_self_excludes_claim_intent_rows() -> None:
    """A consumer parked in the take-to-register window must be excluded too.

    The registry's claim intents (marked at queue take, resolved at
    register) carry no _ActiveJob entry, so a snapshot of ``all()`` alone
    misses them: the isolate re-pended a row this process had already
    claimed (running, locked, this worker), a peer claimed the re-pended
    row and ran it concurrently with the local body, a double run, and
    the local terminal write then lost the attempt-epoch fence. The
    exclusion arrays must come from held_claims(), which covers both maps.
    """

    job_id = new_uuid()
    deps = _make_deps()
    # only a claim intent, no registered entry: the exact window shape.
    deps.active_jobs.mark_claimed(job_id, 1)

    conn = FakeConn(
        running_ids=[job_id],
        transitioned_rows=[
            {
                "id": job_id,
                "attempt": 1,
                "started_at": "2025-01-01T00:00:00Z",
                "status": "pending",
                "due_at": "2025-01-01T00:00:00Z",
            }
        ],
    )

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    import asyncpg as apg

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(apg, "connect", fake_connect)
        shutdown = asyncio.Event()
        await asyncio.wait_for(isolate_self(deps, new_uuid(), shutdown), timeout=10.0)

    assert len(conn.select_calls) == 1
    _sql, select_args = conn.select_calls[0]
    assert len(select_args) == 3
    assert job_id in cast("list[object]", select_args[1]), (
        "the re-pend selection must exclude the claimed-but-unregistered row"
    )
    assert select_args[2] == [1], "the exclusion must name the claim epoch the intent stands at"
    assert conn.arbiter_calls == [], (
        "an empty re-pend selection must not fire the arbiter statement"
    )
    assert conn.execute_calls == [], "the claim intent's row must never enter the isolate's re-pend"
    assert shutdown.is_set()


# ── Test: isolate does not re-stamp an in-flight cancel ──────────────────


async def test_isolate_self_preserves_an_already_cancelled_entry() -> None:
    """An entry the CANCELLING orchestrator already routed (origin stamped,
    phase escalated, task unwound) must pass through isolate untouched.

    isolate's per-entry arms are guarded on the entry's current state
    exactly so a shutdown racing an operator cancel cannot overwrite the
    cancel origin the interrupt arm routes on, re-escalate a phase the
    ladder already advanced, or cancel() a task that already exited. The
    observable contract: the origin stamp list stays empty, the phase and
    its observation time are preserved, and the join does not wait on a
    done task (no join-timeout warning).
    """
    from types import SimpleNamespace

    import structlog.testing

    from taskq.backend._protocol import CancelPhase
    from taskq.context import CancelOrigin

    job_id = new_uuid()
    origin_stamps: list[CancelOrigin] = []

    async def _already_exiting() -> None:
        return None

    entry_task = asyncio.create_task(_already_exiting())
    await entry_task  # the task is done before isolate runs

    entry = SimpleNamespace(
        job_id=job_id,
        task=entry_task,
        ctx=SimpleNamespace(
            cancel_event=asyncio.Event(),
            _set_cancel_origin=origin_stamps.append,
            claim_epoch=1,
        ),
        cancel_phase=CancelPhase.FORCED,
        cancel_observed_at=None,
        cancel_origin=CancelOrigin.OPERATOR,
    )
    deps = _make_deps()
    deps.active_jobs._by_id[job_id] = entry  # type: ignore[reportAttributeAccessUsage, index-assign]  # Why: unit test injects a minimal entry; same convention as test_isolate_self_cancels_live_actors_and_excludes_their_rows.

    conn = FakeConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    import asyncpg as apg

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(apg, "connect", fake_connect)
        with structlog.testing.capture_logs() as logs:
            shutdown = asyncio.Event()
            await asyncio.wait_for(isolate_self(deps, new_uuid(), shutdown), timeout=10.0)

    assert origin_stamps == [], (
        "isolate must not overwrite the entry's cancel origin: the "
        "interrupt arm routes on that stamp, and a SHUTDOWN overwrite "
        "would reclassify an operator cancel"
    )
    assert entry.cancel_phase == CancelPhase.FORCED, (
        "isolate must not de-escalate (or re-stamp) a phase the cancel ladder already advanced"
    )
    assert entry.cancel_observed_at is None
    assert not any(e["event"] == "isolate-self-actor-join-timeout" for e in logs), (
        "a done task must not enter the join: waiting on it would bound "
        "every isolate by the grace periods for no reason"
    )
    assert shutdown.is_set()


async def test_isolate_self_does_not_double_cancel_an_unwinding_consumer() -> None:
    """An entry another canceller already cancelled is mid-terminal-write.

    ``isolate_self`` delivers first delivery only. A second ``task.cancel()``
    on a task already unwinding interrupts the terminal write it is
    awaiting, so the consumer disowns the job and deregisters the entry and
    the row strands ``running`` behind a worker that exits clean - the
    cancel-racing-SIGTERM strand. Observable contract: the unwinding
    consumer's write completes, and the isolate does not wait out its join
    bound on it.
    """
    from types import SimpleNamespace

    import structlog.testing

    from taskq.backend._protocol import CancelPhase
    from taskq.context import CancelOrigin

    job_id = new_uuid()
    write_started = asyncio.Event()
    write_finished = asyncio.Event()

    async def _unwinding_consumer() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            write_started.set()
            # The terminal write: shielded in production, so a second
            # cancel lands on the handler's own await and destroys it.
            await asyncio.sleep(0.15)
            write_finished.set()
            raise

    entry_task = asyncio.create_task(_unwinding_consumer())
    await asyncio.sleep(0)  # the consumer reaches its park
    entry = SimpleNamespace(
        job_id=job_id,
        task=entry_task,
        ctx=SimpleNamespace(
            cancel_event=asyncio.Event(),
            _set_cancel_origin=lambda origin: None,
            claim_epoch=1,
        ),
        cancel_phase=CancelPhase.FORCED,
        cancel_observed_at=None,
        cancel_origin=CancelOrigin.OPERATOR,
    )
    deps = _make_deps()
    deps.active_jobs._by_id[job_id] = entry  # type: ignore[reportAttributeAccessUsage, index-assign]  # Why: unit test injects a minimal entry; same convention as test_isolate_self_preserves_an_already_cancelled_entry.

    # The cancel ladder's own delivery, before isolate runs.
    entry_task.cancel()
    await asyncio.wait_for(write_started.wait(), timeout=5.0)

    conn = FakeConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect threads the fork guard's connection class; the fake accepts and ignores it.
    ) -> FakeConn:
        return conn

    import asyncpg as apg

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(apg, "connect", fake_connect)
        with structlog.testing.capture_logs() as logs:
            shutdown = asyncio.Event()
            await asyncio.wait_for(isolate_self(deps, new_uuid(), shutdown), timeout=10.0)
    await asyncio.gather(entry_task, return_exceptions=True)

    assert write_finished.is_set(), (
        "isolate_self double-cancelled a consumer already unwinding its terminal "
        "write: the write never finished, which in production disowns the job and "
        "strands the row 'running'"
    )
    assert not any(e["event"] == "isolate-self-actor-join-timeout" for e in logs), (
        "the task finished its write, so the isolate join must not have bounded it"
    )
    assert shutdown.is_set()


async def test_isolate_self_warns_and_proceeds_when_an_actor_ignores_cancellation() -> None:
    """An actor body that swallows its cancellation outlives the join
    bound: isolate must log the stragglers (job ids included) and proceed
    with the re-pend, the bounded-wait contract — never hang the shutdown
    on an uncooperative handler."""
    import contextlib
    from types import SimpleNamespace

    import structlog.testing

    from taskq.backend._protocol import CancelPhase
    from taskq.context import CancelOrigin

    job_id = new_uuid()
    park = asyncio.Event()

    async def _stubborn_consumer() -> None:
        try:
            await park.wait()
        except asyncio.CancelledError:
            await park.wait()  # swallows the first cancel, like a handler
            # that defers cleanup past the grace periods.

    entry_task = asyncio.create_task(_stubborn_consumer())
    await asyncio.sleep(0)  # let the task reach its park

    entry = SimpleNamespace(
        job_id=job_id,
        task=entry_task,
        ctx=SimpleNamespace(
            cancel_event=asyncio.Event(),
            _set_cancel_origin=lambda origin: None,
            claim_epoch=1,
        ),
        cancel_phase=CancelPhase.NONE,
        cancel_observed_at=None,
        cancel_origin=CancelOrigin.NONE,
    )
    deps = _make_deps()  # grace periods 0.0; the join bound is CLOSE_TIMEOUT_SECS alone
    deps.active_jobs._by_id[job_id] = entry  # type: ignore[reportAttributeAccessUsage, index-assign]  # Why: same minimal-entry convention as the other isolate tests.

    conn = FakeConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object]
        | None = None,  # Why: the isolate connect now threads the fork guard's connection class; the fakes accept and ignore it, the connection object they return is what the assertions see.
    ) -> FakeConn:
        return conn

    import asyncpg as apg

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(apg, "connect", fake_connect)
        with structlog.testing.capture_logs() as logs:
            shutdown = asyncio.Event()
            await asyncio.wait_for(isolate_self(deps, new_uuid(), shutdown), timeout=10.0)
    # The stubborn task outlived the join; retire it so the leaked-task
    # guard sees a clean loop.
    park.set()
    entry_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await entry_task

    timeouts = [e for e in logs if e["event"] == "isolate-self-actor-join-timeout"]
    assert len(timeouts) == 1, (
        f"an actor that ignores cancellation must surface exactly one "
        f"join-timeout warning, got {[e['event'] for e in logs]}"
    )
    assert str(job_id) in timeouts[0]["still_running"], (
        "the warning must name the straggling job so the operator can "
        "find which handler defied the shutdown"
    )
    assert shutdown.is_set(), (
        "the bounded join must proceed with the re-pend and the shutdown "
        "when the grace periods lapse, not hang on the straggler"
    )


async def test_isolate_self_refuses_a_schema_that_is_not_an_identifier() -> None:
    """The isolate interpolates the schema into its SQL templates, so a
    schema value that is not a plain identifier must raise before any
    connection is opened. WorkerSettings validates schema_name at load;
    this pin holds the defense's own contract should a caller ever
    bypass that (the same fail-loud contract cleanup_stale_workers_sql
    and complete_stale_batches_sql carry)."""
    deps = _make_deps()
    # Plain attribute assignment (the settings object does not run
    # validators on mutation): the pin is the function's guard, not the
    # settings layer's.
    deps.settings.schema_name = 'bad"; DROP schema'  # type: ignore[reportAttributeAssignmentIssue]

    import asyncpg as apg

    async def _no_connect(*args: object, **kwargs: object) -> None:
        raise AssertionError("isolate must not open a connection for an invalid schema")

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(apg, "connect", _no_connect)
        with pytest.raises(ValueError, match="invalid schema identifier"):
            await isolate_self(deps, new_uuid(), asyncio.Event())


async def test_isolate_self_sets_shutdown_start_event_and_parks_election_loop_before_join() -> None:
    """isolate_self must set shutdown_start_event on entry alongside
    producer_stop_event so MaintenanceLeader enters its attempt-free stopping
    park immediately — waking a parked follower and refusing wake_election()
    while active actors are still unwinding and before shutdown.set() fires."""
    import contextlib
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from taskq.backend._protocol import CancelPhase
    from taskq.backend.clock import SystemClock
    from taskq.context import CancelOrigin
    from taskq.testing.assertions import wait_for_condition
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend
    from taskq.worker.leader import MaintenanceLeader

    class _FollowerLeaderConn:
        def __init__(self) -> None:
            self.elect_calls = 0
            self.first_elect_done = asyncio.Event()

        def is_closed(self) -> bool:
            return False

        async def fetchrow(self, sql: str, *args: object) -> None:
            normalized = " ".join(sql.split()).upper()
            if normalized.startswith("INSERT INTO") and "MAINTENANCE_LEADER" in normalized:
                self.elect_calls += 1
                self.first_elect_done.set()
                return None
            if normalized.startswith("SELECT") and "MAINTENANCE_LEADER" in normalized:
                return None
            raise AssertionError(f"unscripted fetchrow: {sql!r}")

    leader_conn = _FollowerLeaderConn()
    settings = _worker_settings(
        "postgresql://x:x@localhost/x",
        SCHEMA_NAME="taskq",
        HEARTBEAT_INTERVAL="30.0",
        LOCK_LEASE="200.0",
        CANCELLATION_GRACE_PERIOD="5.0",
        CLEANUP_GRACE_PERIOD="0.0",
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=leader_conn,  # type: ignore[arg-type]
    )
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    leader = MaintenanceLeader(
        deps,
        worker_id,
        cast("Any", InMemoryBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))),
        clock=SystemClock(),
    )

    actor_in_join = asyncio.Event()
    release_actor = asyncio.Event()

    async def _unwinding_actor() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            actor_in_join.set()
            await release_actor.wait()

    job_id = new_uuid()
    actor_task = asyncio.create_task(_unwinding_actor())
    await asyncio.sleep(0)
    deps.active_jobs._by_id[job_id] = SimpleNamespace(  # type: ignore[reportAttributeAccessUsage, index-assign]  # Why: same minimal-entry convention as the other isolate tests.
        job_id=job_id,
        task=actor_task,
        ctx=SimpleNamespace(
            cancel_event=asyncio.Event(),
            _set_cancel_origin=lambda origin: None,
            claim_epoch=1,
        ),
        cancel_phase=CancelPhase.NONE,
        cancel_observed_at=None,
        cancel_origin=CancelOrigin.NONE,
    )

    conn = FakeConn()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object] | None = None,
    ) -> FakeConn:
        return conn

    election_task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    isolate_task: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(leader_conn.first_elect_done.wait(), timeout=1.0)
        # Let _election_loop enter its 30s _follower_park() wait.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert "leader.election" in deps.liveness.ages()

        with _isolate_connect(fake_connect):
            isolate_task = asyncio.create_task(isolate_self(deps, worker_id, shutdown))
            await asyncio.wait_for(actor_in_join.wait(), timeout=1.0)

            # Mid-isolation: producer is stopped, actor is unwinding, shutdown
            # has not fired yet — shutdown_start_event must already be set so
            # the election loop wakes and parks attempt-free immediately.
            assert deps.producer_stop_event.is_set()
            assert not shutdown.is_set()
            assert deps.shutdown_start_event.is_set(), (
                "isolate_self must set deps.shutdown_start_event on entry so "
                "MaintenanceLeader enters its stopping contract immediately"
            )
            await wait_for_condition(
                lambda: "leader.election" not in deps.liveness.ages(),
                description="parked election loop must wake on isolate_self entry and forget liveness",
                timeout=0.5,
            )
            leader.wake_election()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert leader_conn.elect_calls == 1, (
                "a departing worker inside isolate_self must not attempt election on wake"
            )

            release_actor.set()
            await asyncio.wait_for(isolate_task, timeout=2.0)

        assert shutdown.is_set()
        await asyncio.wait_for(election_task, timeout=0.5)
        assert leader_conn.elect_calls == 1
    finally:
        release_actor.set()
        shutdown.set()
        deps.shutdown_start_event.set()
        for pending_task in (election_task, isolate_task, actor_task):
            if pending_task is not None and not pending_task.done():
                pending_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await pending_task


async def test_isolate_self_hands_over_a_held_lease_before_the_isolation_connect() -> None:
    """A leading worker resigns at isolate entry, not after isolation finishes."""
    import contextlib
    from datetime import UTC, datetime

    from taskq.backend.clock import SystemClock
    from taskq.testing.assertions import wait_for_condition
    from taskq.testing.clock import FakeClock
    from taskq.testing.in_memory import InMemoryBackend
    from taskq.worker.deps import LeaderTerm
    from taskq.worker.leader import MaintenanceLeader

    class _LeadingConn:
        def __init__(self) -> None:
            self.renewed = asyncio.Event()
            self.renew_calls = 0
            self.resign_calls: list[tuple[object, ...]] = []

        def is_closed(self) -> bool:
            return False

        async def fetchval(self, sql: str, *args: object) -> object:
            normalized = " ".join(sql.split()).upper()
            if normalized.startswith("UPDATE") and "MAINTENANCE_LEADER" in normalized:
                self.renew_calls += 1
                self.renewed.set()
                return datetime.now(UTC)
            raise AssertionError(f"unscripted fetchval: {sql!r}")

        async def execute(self, sql: str, *args: object) -> str:
            normalized = " ".join(sql.split()).upper()
            if normalized.startswith("DELETE FROM") and "MAINTENANCE_LEADER" in normalized:
                self.resign_calls.append(args)
                return "DELETE 1"
            if "PG_NOTIFY" in normalized:
                return "SELECT 1"
            raise AssertionError(f"unscripted execute: {sql!r}")

    leader_conn = _LeadingConn()
    settings = _worker_settings(
        "postgresql://x:x@localhost/x",
        SCHEMA_NAME="taskq",
        HEARTBEAT_INTERVAL="30.0",
        LOCK_LEASE="200.0",
        CANCELLATION_GRACE_PERIOD="0.0",
        CLEANUP_GRACE_PERIOD="0.0",
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=_FakePool(),  # type: ignore[arg-type]
        heartbeat_pool=_FakePool(),  # type: ignore[arg-type]
        worker_pool=_FakePool(),  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=leader_conn,  # type: ignore[arg-type]
    )
    worker_id = new_uuid()
    shutdown = asyncio.Event()
    leader = MaintenanceLeader(
        deps,
        worker_id,
        cast("Any", InMemoryBackend(clock=FakeClock(datetime(2025, 1, 1, tzinfo=UTC)))),
        clock=SystemClock(),
    )
    term = LeaderTerm(
        elected_at=datetime.now(UTC),
        trusted_until=asyncio.get_running_loop().time() + 100.0,
    )
    deps.lead(term)
    leader._resign_fence = term  # pyright: ignore[reportPrivateUsage]

    isolation_conn = FakeConn()
    connect_entered = asyncio.Event()
    release_connect = asyncio.Event()

    async def fake_connect(
        dsn: str,
        *,
        timeout: float,
        command_timeout: float | None = None,
        connection_class: type[object] | None = None,
    ) -> FakeConn:
        connect_entered.set()
        await release_connect.wait()
        return isolation_conn

    election_task = asyncio.create_task(leader._election_loop(shutdown))  # pyright: ignore[reportPrivateUsage]
    isolate_task: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(leader_conn.renewed.wait(), timeout=1.0)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        with _isolate_connect(fake_connect):
            isolate_task = asyncio.create_task(isolate_self(deps, worker_id, shutdown))
            await asyncio.wait_for(connect_entered.wait(), timeout=1.0)
            await wait_for_condition(
                lambda: len(leader_conn.resign_calls) == 1,
                description="isolation entry must hand over the held lease",
                timeout=0.5,
            )

            assert not shutdown.is_set(), "isolation finished before its connect was released"
            assert not deps.leading(), "the resigning worker still claims leadership"
            assert leader._resign_fence is None  # pyright: ignore[reportPrivateUsage]
            assert "leader.election" not in deps.liveness.ages()
            assert leader_conn.renew_calls == 1, "isolation allowed another lease renewal"

            release_connect.set()
            await asyncio.wait_for(isolate_task, timeout=2.0)

        await asyncio.wait_for(election_task, timeout=0.5)
        assert len(leader_conn.resign_calls) == 1
    finally:
        release_connect.set()
        shutdown.set()
        deps.shutdown_start_event.set()
        for pending_task in (election_task, isolate_task):
            if pending_task is not None and not pending_task.done():
                pending_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await pending_task

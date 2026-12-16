"""Tests for batch prune and stale-batch completion sweep integration.

Unit tests cover ``InMemoryBackend.prune_old_batches`` (no PG required)
and the Postgres ``prune_old_batches`` drain loop (a recording ConnLike
stand-in). Integration test covers the module-level
``complete_stale_batches`` sweep function against real PostgreSQL.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Awaitable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_base62, new_uuid
from taskq.backend._batch_sql import (
    _PRUNE_OLD_BATCHES_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: pin the production statement, not a copy - a copy drifts from the SQL that runs.
    prune_old_batches,
    render_batch_sql,
)
from taskq.backend._protocol import BackendDeps, ConnLike
from taskq.backend.postgres import PostgresBackend
from taskq.constants import DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row
from taskq.testing.otel import counter_data_points, histogram_points, setup_meter
from taskq.worker._leader_shared import complete_stale_batches

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _make_backend(clock: FakeClock | None = None) -> InMemoryBackend:
    return InMemoryBackend(clock=clock or FakeClock(_START))


# ── Unit tests: InMemoryBackend.prune_old_batches ───────────────────


class TestInMemoryPruneOldBatches:
    async def test_completed_batch_pruned_after_retention(self) -> None:
        clock = FakeClock(_START)
        backend = _make_backend(clock)
        bid = new_uuid()

        await backend.create_batch(
            bid,
            queue="default",
            expected_size=3,
            failure_threshold=None,
            finalizer_job_id=None,
            originating_actor=None,
        )
        clock.advance(timedelta(hours=1))
        await backend.complete_batch(bid)

        cutoff = _START + timedelta(hours=2)
        pruned = await backend.prune_old_batches(cutoff)

        assert pruned == 1
        assert bid not in backend._batches

    async def test_active_batch_never_pruned(self) -> None:
        clock = FakeClock(_START)
        backend = _make_backend(clock)
        bid = new_uuid()

        await backend.create_batch(
            bid,
            queue="default",
            expected_size=3,
            failure_threshold=None,
            finalizer_job_id=None,
            originating_actor=None,
        )

        cutoff = _START + timedelta(hours=100)
        pruned = await backend.prune_old_batches(cutoff)

        assert pruned == 0
        assert bid in backend._batches

    async def test_prune_skips_batches_with_live_jobs(self) -> None:
        from dataclasses import replace

        clock = FakeClock(_START)
        backend = _make_backend(clock)
        bid = new_uuid()

        await backend.create_batch(
            bid,
            queue="default",
            expected_size=3,
            failure_threshold=None,
            finalizer_job_id=None,
            originating_actor=None,
        )
        row = make_job_row(status="pending", queue="default")  # type: ignore[arg-type]  # Why: str status is valid JobStatus at runtime
        row = replace(row, metadata={**row.metadata, "batch_id": str(bid)})
        backend._jobs[row.id] = row

        clock.advance(timedelta(hours=1))
        await backend.complete_batch(bid)

        cutoff = _START + timedelta(hours=2)
        pruned = await backend.prune_old_batches(cutoff)

        assert pruned == 0
        assert bid in backend._batches

    async def test_drain_gate_refusal_keeps_every_batch(self) -> None:
        """A refused drain gate deletes nothing: the in-memory twin honours
        the same caller decision the PostgreSQL drain does."""
        clock = FakeClock(_START)
        backend = _make_backend(clock)
        bid = new_uuid()

        await backend.create_batch(
            bid,
            queue="default",
            expected_size=1,
            failure_threshold=None,
            finalizer_job_id=None,
            originating_actor=None,
        )
        clock.advance(timedelta(hours=1))
        await backend.complete_batch(bid)

        gate_calls = 0

        def refuse_drain() -> bool:
            nonlocal gate_calls
            gate_calls += 1
            return False

        cutoff = _START + timedelta(hours=2)
        pruned = await backend.prune_old_batches(
            cutoff,
            drain_gate=refuse_drain,
            acquire_timeout=1.0,
            statement_timeout_ms=1000,
            batch_size=1,
        )

        assert pruned == 0
        assert gate_calls == 1
        assert bid in backend._batches


# ── Unit tests: Postgres prune_old_batches drain loop ────────────────


class _RecordingTransaction:
    """The transaction scope marker ``bounded_batch_gucs`` enters."""

    def __init__(self, conn: _BoundedDrainConn) -> None:
        self._conn = conn

    async def start(self) -> None:
        self._conn.transactions_opened += 1

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _BoundedDrainConn:
    """ConnLike stand-in for the bounded drain: answers the batch GUC
    capture probe, records every statement, and scripts the DELETE counts."""

    def __init__(self, counts: list[int]) -> None:
        self._counts = list(counts)
        self._index = 0
        self.transactions_opened = 0
        self.executed: list[tuple[str, tuple[object, ...]]] = []
        self.fetchval_calls: list[tuple[str, tuple[object, ...]]] = []

    def is_in_transaction(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return False

    def transaction(self) -> _RecordingTransaction:
        return _RecordingTransaction(self)

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.executed.append((sql, args))
        return [
            {
                "prev_statement_timeout": "0",
                "prev_transaction_timeout": "0",
                "prev_transaction_timeout_ms": 0,
                "applied_statement_timeout_ms": args[0],
            }
        ]

    async def execute(self, sql: str, *args: object) -> str:
        self.executed.append((sql, args))
        return "OK"

    async def fetchval(self, sql: str, *args: object) -> int:
        self.fetchval_calls.append((sql, args))
        count = self._counts[self._index] if self._index < len(self._counts) else 0
        self._index += 1
        return count


class _RecordingAcquirePool:
    """Raw-pool stand-in recording the checkout and release bounds."""

    def __init__(self, conn: ConnLike) -> None:
        self._conn = conn
        self.acquire_timeouts: list[float | None] = []
        self.release_timeouts: list[float] = []

    def acquire(self, *, timeout: float | None = None) -> Awaitable[ConnLike]:
        self.acquire_timeouts.append(timeout)
        return self._checkout()

    async def _checkout(self) -> ConnLike:
        return self._conn

    async def release(
        self,
        conn: object,
        *,
        timeout: float,  # noqa: ASYNC109  # Why: mirrors asyncpg Pool.release's bounded-release signature.
    ) -> None:
        self.release_timeouts.append(timeout)


async def test_postgres_prune_forwards_the_checkout_and_statement_bounds() -> None:
    conn = _BoundedDrainConn(counts=[0])
    pool = _RecordingAcquirePool(conn)
    deps = SimpleNamespace(settings=SimpleNamespace(schema_name="taskq"), worker_pool=pool)
    backend = PostgresBackend(
        cast(BackendDeps, deps),
        FakeClock(_START),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )

    pruned = await backend.prune_old_batches(
        _START,
        acquire_timeout=1.25,
        statement_timeout_ms=4321,
    )

    assert pruned == 0
    assert pool.acquire_timeouts == [1.25]
    assert len(pool.release_timeouts) == 1, "the checked-out connection must be released"
    assert conn.transactions_opened == 1, "the public method must forward the statement bound"
    applied = [args[0] for sql, args in conn.executed if "set_config('statement_timeout'" in sql]
    assert applied == [4321]


async def _prune_old_batches_pg(conn: _BoundedDrainConn, *, cutoff: datetime) -> int:
    """Invoke the module-level Postgres helper with a rendered BatchSql."""
    return await prune_old_batches(
        cast(ConnLike, conn),
        render_batch_sql("taskq"),
        cutoff,
        batch_size=1000,
    )


def test_prune_old_batches_signature_carries_batch_size() -> None:
    """The bound must be part of the callable's contract, not a caller's
    hope: the Postgres ``prune_old_batches`` exposes a keyword-only
    ``batch_size`` (the ``complete_stale_batches`` precedent)."""
    params = inspect.signature(prune_old_batches).parameters
    assert "batch_size" in params, (
        "prune_old_batches has no batch_size parameter - one call is an "
        f"unbounded DELETE again; signature is {inspect.signature(prune_old_batches)}"
    )


def test_prune_old_batches_sql_windows_candidates_with_limit() -> None:
    """The statement windows candidates in a MATERIALIZED CTE with a
    parameterized LIMIT and reports its count without materialising ids
    (a COUNT over the DELETE's RETURNING set)."""
    sql = _PRUNE_OLD_BATCHES_SQL.format(schema="taskq")
    assert "AS MATERIALIZED" in sql, (
        "the candidate window is unfenced - the planner may inline the "
        f"LIMIT-ed CTE into the DELETE and remove more rows than the LIMIT; got: {sql!r}"
    )
    assert "LIMIT $2" in sql, (
        "the statement carries no parameterized LIMIT - one call is an "
        f"unbounded DELETE again; got: {sql!r}"
    )
    assert "count(*)::int" in sql, (
        "the statement must count without materialising ids - rows are "
        f"fetched only to be counted; got: {sql!r}"
    )


async def test_prune_old_batches_drains_in_bounded_batches() -> None:
    """A 2 500-row eligible set at ``batch_size=1 000`` drains in three
    bounded calls (full, full, short) and reports the total - windowed
    deletes with one committed statement per batch."""
    conn = _BoundedDrainConn(counts=[1000, 1000, 500])
    total = await _prune_old_batches_pg(conn, cutoff=_START)
    assert total == 2500
    assert len(conn.fetchval_calls) == 3
    for _sql, args in conn.fetchval_calls:
        assert args == (_START, 1000), (
            f"each bounded call must bind (cutoff, batch_size); got {args!r}"
        )


async def test_prune_old_batches_stops_on_empty_window() -> None:
    """An empty first window is one call and zero - no extra round trips."""
    conn = _BoundedDrainConn(counts=[0])
    total = await _prune_old_batches_pg(conn, cutoff=_START)
    assert total == 0
    assert len(conn.fetchval_calls) == 1


class _DrainGate:
    """A drain gate answering from a script, counting every call."""

    def __init__(self, answers: list[bool]) -> None:
        self._answers = list(answers)
        self.calls = 0

    def __call__(self) -> bool:
        self.calls += 1
        return self._answers.pop(0) if self._answers else False


async def test_prune_old_batches_checks_the_gate_before_every_batch() -> None:
    """A refused gate stops the multi-batch drain between batches and
    returns the committed partial count."""
    conn = _BoundedDrainConn(counts=[1000, 1000, 500])
    gate = _DrainGate([True, True, False])
    total = await prune_old_batches(
        cast(ConnLike, conn),
        render_batch_sql("taskq"),
        _START,
        drain_gate=gate,
        batch_size=1000,
    )
    assert total == 2000, "the third batch must not run once the gate refuses"
    assert len(conn.fetchval_calls) == 2
    assert gate.calls == 3, "the gate is consulted before each batch, the first included"


async def test_prune_old_batches_checks_the_gate_before_the_first_batch() -> None:
    """A gate that is already refusing deletes nothing at all."""
    conn = _BoundedDrainConn(counts=[1000])
    gate = _DrainGate([False])
    total = await prune_old_batches(
        cast(ConnLike, conn),
        render_batch_sql("taskq"),
        _START,
        drain_gate=gate,
        batch_size=1000,
    )
    assert total == 0
    assert conn.fetchval_calls == [], "no DELETE may run after the gate refused"


async def test_prune_old_batches_defaults_to_bounded_statement_timeout() -> None:
    """Omitting statement_timeout_ms arms DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS
    on both the SQL helper and PostgresBackend.prune_old_batches."""
    helper_conn = _BoundedDrainConn(counts=[1000, 200])
    total = await prune_old_batches(
        cast(ConnLike, helper_conn),
        render_batch_sql("taskq"),
        _START,
        batch_size=1000,
    )
    assert total == 1200
    assert helper_conn.transactions_opened == 2
    helper_applied = [
        args[0] for sql, args in helper_conn.executed if "set_config('statement_timeout'" in sql
    ]
    assert helper_applied == [
        DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
        DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    ]

    backend_conn = _BoundedDrainConn(counts=[0])
    pool = _RecordingAcquirePool(backend_conn)
    deps = SimpleNamespace(settings=SimpleNamespace(schema_name="taskq"), worker_pool=pool)
    backend = PostgresBackend(
        cast(BackendDeps, deps),
        FakeClock(_START),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )
    assert await backend.prune_old_batches(_START) == 0
    assert backend_conn.transactions_opened == 1
    backend_applied = [
        args[0] for sql, args in backend_conn.executed if "set_config('statement_timeout'" in sql
    ]
    assert backend_applied == [DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS]


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"batch_size": 0}, "batch_size"),
        ({"batch_size": -5}, "batch_size"),
        ({"statement_timeout_ms": 0}, "statement_timeout_ms"),
        ({"statement_timeout_ms": -100}, "statement_timeout_ms"),
    ],
    ids=[
        "batch_size_zero",
        "batch_size_negative",
        "statement_timeout_zero",
        "statement_timeout_negative",
    ],
)
async def test_prune_old_batches_rejects_non_positive_bounds_on_both_backends(
    kwargs: dict[str, int],
    match: str,
) -> None:
    """InMemoryBackend and the Postgres helper reject non-positive batch_size
    and statement_timeout_ms identically."""
    in_memory = _make_backend()
    with pytest.raises(ValueError, match=match):
        await in_memory.prune_old_batches(_START, **kwargs)  # type: ignore[arg-type]

    pg_conn = _BoundedDrainConn(counts=[0])
    with pytest.raises(ValueError, match=match):
        await prune_old_batches(
            cast(ConnLike, pg_conn),
            render_batch_sql("taskq"),
            _START,
            **kwargs,  # type: ignore[arg-type]
        )
    assert pg_conn.fetchval_calls == []


async def test_prune_old_batches_bounds_each_batch_server_side() -> None:
    """With a statement timeout every self-committing DELETE batch runs in
    its own transaction with the server-side bound applied."""
    conn = _BoundedDrainConn(counts=[1000, 500])
    total = await prune_old_batches(
        cast(ConnLike, conn),
        render_batch_sql("taskq"),
        _START,
        statement_timeout_ms=4321,
        batch_size=1000,
    )
    assert total == 1500
    assert conn.transactions_opened == 2, "one bounded transaction per DELETE batch"
    applied = [args[0] for sql, args in conn.executed if "set_config('statement_timeout'" in sql]
    assert applied == [4321, 4321], f"every batch must arm the statement bound; got {applied!r}"


async def test_prune_old_batches_without_a_statement_timeout_runs_autocommit() -> None:
    """Passing statement_timeout_ms=None explicitly opts out of the batch GUC
    scope and runs each batch autocommit."""
    conn = _BoundedDrainConn(counts=[1000, 0])
    total = await prune_old_batches(
        cast(ConnLike, conn),
        render_batch_sql("taskq"),
        _START,
        statement_timeout_ms=None,
        batch_size=1000,
    )
    assert total == 1000
    assert conn.transactions_opened == 0
    assert conn.executed == [], "no GUC statement may run when the caller opted out with None"


class _TimeoutAcquirePool(_RecordingAcquirePool):
    """A pool whose checkout exceeds the caller's acquisition bound."""

    async def _checkout(self) -> ConnLike:
        raise TimeoutError("checkout deadline")


async def test_postgres_prune_records_duration_when_checkout_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A checkout refusal still reaches the sweep's duration metric.

    The batch helper never runs in this case, so there is no committed row
    sample to report; the failed acquisition must not be invisible.
    """
    reader = setup_meter(monkeypatch)
    conn = _BoundedDrainConn(counts=[])
    pool = _TimeoutAcquirePool(conn)
    deps = SimpleNamespace(settings=SimpleNamespace(schema_name="taskq"), worker_pool=pool)
    backend = PostgresBackend(
        cast(BackendDeps, deps),
        FakeClock(_START),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )

    with pytest.raises(TimeoutError, match="checkout deadline"):
        await backend.prune_old_batches(
            _START,
            acquire_timeout=0.01,
            statement_timeout_ms=1000,
        )

    durations = [
        point
        for point in histogram_points(reader, "taskq.maintenance_leader.sweep_duration_ms")
        if point.attributes == {"sweep_name": "batch_prune"}
    ]
    assert len(durations) == 1 and durations[0].count == 1
    assert counter_data_points(reader, "taskq.maintenance_leader.sweep_rows") == []


class _AbortingDrainConn(_BoundedDrainConn):
    """Answers the first batch, then raises the server-side cancel."""

    def __init__(self, first_count: int) -> None:
        super().__init__(counts=[first_count])

    async def fetchval(self, sql: str, *args: object) -> int:
        if self.fetchval_calls:
            raise asyncpg.QueryCanceledError("canceling statement due to statement timeout")
        return await super().fetchval(sql, *args)


async def test_prune_old_batches_reports_committed_rows_on_the_failure_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A batch abort still reports how far the drain got: the summary is
    emitted on the way out, not only when the drain finishes."""
    reader = setup_meter(monkeypatch)
    conn = _AbortingDrainConn(first_count=1000)
    with (  # Why: the log capture must wrap the raising call, so one statement carries both context managers.
        structlog.testing.capture_logs() as captured,
        pytest.raises(asyncpg.QueryCanceledError),
    ):
        await prune_old_batches(
            cast(ConnLike, conn), render_batch_sql("taskq"), _START, batch_size=1000
        )
    summaries = [e for e in captured if e.get("event") == "batch-prune-aborted"]
    assert len(summaries) == 1, f"expected one aborted-drain summary, got {captured!r}"
    assert summaries[0]["rows"] == 1000, "the committed batch must be reported after the abort"
    assert summaries[0]["drained"] is False
    assert summaries[0]["log_level"] == "warning", (
        "the failure summary must survive the supported warning-only event stream"
    )
    assert isinstance(summaries[0]["duration_ms"], int)
    row_points = [
        point
        for point in counter_data_points(reader, "taskq.maintenance_leader.sweep_rows")
        if point.attributes == {"sweep_name": "batch_prune"}
    ]
    assert len(row_points) == 1 and row_points[0].value == 1000, (
        "the rows committed before the abort must reach the metric plane, "
        "not only the structured log"
    )


async def test_prune_old_batches_reports_the_drained_total() -> None:
    conn = _BoundedDrainConn(counts=[1000, 1000, 500])
    with structlog.testing.capture_logs() as captured:
        total = await _prune_old_batches_pg(conn, cutoff=_START)
    assert total == 2500
    summary = next(e for e in captured if e.get("event") == "batches pruned")
    assert summary["rows"] == 2500
    assert summary["drained"] is True


# ── Integration test: complete_stale_batches sweep ───────────────────


@pytest.mark.integration
async def test_sweep_completes_stale_batch(pg_dsn: str) -> None:
    schema = f"tq_batch_prune_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        from taskq import migrate as migrate_mod

        await migrate_mod.apply_pending(conn, schema=schema)

        bid = new_uuid()
        await conn.execute(
            f'INSERT INTO "{schema}".batches (id, queue, expected_size) '  # noqa: S608  # Why: test helper - schema is a unique test-generated constant, not user input
            "VALUES ($1, 'default', 1)",
            bid,
        )
        await conn.execute(
            f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: test helper - schema is a unique test-generated constant
            "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status, "
            "priority, attempt, cancel_phase, progress_seq, payload_schema_ver) "
            "VALUES ($1, 'default', 'test_actor', '{}'::jsonb, "
            "1, 'non_retryable', $2::jsonb, 'succeeded', "
            "0, 1, 0, 0, 1)",
            new_uuid(),
            json.dumps({"batch_id": str(bid)}),
        )

        count = await complete_stale_batches(conn, schema=schema)
        assert count == 1

        status = await conn.fetchval(
            f'SELECT status FROM "{schema}".batches WHERE id = $1',  # noqa: S608  # Why: test helper
            bid,
        )
        assert status == "complete"
        completed_at = await conn.fetchval(
            f'SELECT completed_at FROM "{schema}".batches WHERE id = $1',  # noqa: S608  # Why: test helper
            bid,
        )
        assert completed_at is not None

        count2 = await complete_stale_batches(conn, schema=schema)
        assert count2 == 0
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

"""A slot denial's retry hint is capacity-aware, not a flat constant.

A bucket with every slot held must not deny with the flat
``DEFAULT_RESERVATION_BACKOFF`` (5 s) no matter when capacity actually
frees: a bucket whose earliest lease expires in 30 s retried every
5 s is six claim + acquire + snooze round trips that can only ever be
denied again, the denial-heavy loop measured at 12.3:1 denial:success.
The successful acquire pays no bucket-wide hint aggregate, so the denial
hint is a second server-side statement run on the same connection
checkout only when the acquire returned nothing: it reports the earliest
live, non-draining held lease's expiry as the ``retry_after`` hint (plus
:data:`RESERVATION_RETRY_HINT_MARGIN`), computed against the same server
clock that stamps the leases. With no live-held rows to read (slots
freed between the acquire and the hint statement, every row free but
row-locked by a peer acquire - the SKIP LOCKED case - or the anomalous
held-without-lease state) the hint is NULL and the flat constant remains
the fallback.

The in-memory twin computes the same hint from its injected clock, so
the unit lane pins the arithmetic and the decode, and the PG lane pins
the SQL and the successful-acquire plan.
"""

import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.constants import DEFAULT_RESERVATION_BACKOFF, RESERVATION_RETRY_HINT_MARGIN
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.reservation import (  # pyright: ignore[reportPrivateUsage]  # Why: the in-memory slot table and acquire statement are the units under test; no public seam drives a denial without a full reservation stack.
    _ACQUIRE_SQL_TEMPLATE,
    ConcurrencyReservation,
    _InMemorySlotTable,
)
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import ModulePgSchema

_START = datetime(2025, 1, 1, tzinfo=UTC)
_SHORT_LEASE = timedelta(seconds=10)
_LONG_LEASE = timedelta(seconds=30)
_CLOCK_BRACKET_SLACK = timedelta(milliseconds=1)


# ── In-memory twin: the hint tracks the earliest held lease ─────────────


async def test_denied_acquire_retry_after_tracks_earliest_held_lease_expiry() -> None:
    """A full bucket denies with the earliest held lease's remaining time
    plus the safety margin - the denied job re-attempts when capacity can
    actually free, not on a flat cadence."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 2)
    table.acquire("gpu", new_uuid(), new_uuid(), _SHORT_LEASE)
    table.acquire("gpu", new_uuid(), new_uuid(), _LONG_LEASE)

    with pytest.raises(ReservationUnavailable) as exc_info:
        table.acquire("gpu", new_uuid(), new_uuid(), _SHORT_LEASE)

    assert exc_info.value.retry_after == _SHORT_LEASE + RESERVATION_RETRY_HINT_MARGIN, (
        f"a denial on a bucket whose earliest lease expires in {_SHORT_LEASE} "
        f"reported {exc_info.value.retry_after!r}; the hint must be the "
        "earliest held expiry (plus the safety margin) so the re-attempt "
        "lands when a slot can actually free."
    )


async def test_denied_acquire_reports_earliest_not_latest_lease() -> None:
    """Two holders with different lease horizons: the EARLIEST expiry is
    the hint - the slot that frees first is the one the re-attempt can
    win. Reporting the later lease (or any aggregation above the min)
    parks the job past real availability."""
    clock = FakeClock(_START)
    table = _InMemorySlotTable(clock)
    table.ensure_slots("gpu", 2)
    table.acquire("gpu", new_uuid(), new_uuid(), _LONG_LEASE)
    table.acquire("gpu", new_uuid(), new_uuid(), _SHORT_LEASE)

    with pytest.raises(ReservationUnavailable) as exc_info:
        table.acquire("gpu", new_uuid(), new_uuid(), _SHORT_LEASE)

    assert exc_info.value.retry_after == _SHORT_LEASE + RESERVATION_RETRY_HINT_MARGIN


# ── The PG acquire's denial decode and statement sequence ───────────────


class _FakeConn:
    """ConnLike stand-in returning canned acquire and hint rows in order
    and recording every statement the reservation sends."""

    def __init__(self, *responses: dict[str, object] | None) -> None:
        self._responses = list(responses)
        self.statements: list[str] = []
        self.transactions_opened = 0

    async def fetchrow(self, sql: str, *_params: object) -> dict[str, object] | None:
        self.statements.append(sql)
        if not self._responses:
            raise AssertionError("reservation sent a statement the test supplied no response for")
        return self._responses.pop(0)

    def transaction(self) -> "_NullTxn":
        self.transactions_opened += 1
        return _NullTxn()


class _NullTxn:
    async def __aenter__(self) -> "_NullTxn":
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _FakeAcquireCtx:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


class _FakePgPool:
    def __init__(self, *responses: dict[str, object] | None) -> None:
        self._conn = _FakeConn(*responses)
        self.acquire_calls = 0

    @property
    def conn(self) -> _FakeConn:
        return self._conn

    # Why: mirrors asyncpg.Pool.acquire's signature (the forward
    # contract under test).
    def acquire(self, *, timeout: float | None = None) -> _FakeAcquireCtx:
        self.acquire_calls += 1
        return _FakeAcquireCtx(self._conn)


def _reservation() -> ConcurrencyReservation:
    return ConcurrencyReservation(
        name="gpu",
        slots=2,
        lease=_SHORT_LEASE,
        schema="taskq",
    )


async def test_pg_denial_runs_the_hint_statement_on_the_same_checkout() -> None:
    """A denial (the acquire returns no row) issues the hint statement on
    the same checked-out connection, and its hint seconds become
    ``timedelta(seconds) + margin`` on the raised
    ``ReservationUnavailable``."""
    res = _reservation()
    pool: Any = _FakePgPool(None, {"retry_after_seconds": 7.5})

    with pytest.raises(ReservationUnavailable) as exc_info:
        await res.acquire(new_uuid(), new_uuid(), pool)

    assert exc_info.value.retry_after == timedelta(seconds=7.5) + RESERVATION_RETRY_HINT_MARGIN
    assert pool.acquire_calls == 1
    assert len(pool.conn.statements) == 2


async def test_pg_denial_with_null_hint_falls_back_to_constant() -> None:
    """A NULL hint (slots freed before the hint statement, the SKIP LOCKED
    case, or a durable hold) is the flat ``DEFAULT_RESERVATION_BACKOFF``,
    never a crash on the None and never a zero delay."""
    res = _reservation()
    pool: Any = _FakePgPool(None, {"retry_after_seconds": None})

    with pytest.raises(ReservationUnavailable) as exc_info:
        await res.acquire(new_uuid(), new_uuid(), pool)

    assert exc_info.value.retry_after == DEFAULT_RESERVATION_BACKOFF
    assert pool.acquire_calls == 1
    assert len(pool.conn.statements) == 2


async def test_pg_acquired_row_returns_slot_lease_without_a_hint_statement() -> None:
    """A successful acquire returns the :class:`SlotLease` after one
    statement: the denial hint query is never executed on the success
    path."""
    acquired_at = datetime(2025, 1, 1, tzinfo=UTC)
    res = _reservation()
    pool: Any = _FakePgPool({"slot_index": 3, "acquired_at": acquired_at})

    lease = await res.acquire(new_uuid(), new_uuid(), pool)

    assert int(lease) == 3
    assert lease.acquired_at == acquired_at
    assert pool.acquire_calls == 1
    assert len(pool.conn.statements) == 1


async def test_pg_denial_with_no_hint_row_falls_back_to_constant() -> None:
    """A driver-level None for the hint row is the defensive branch and
    must still deny with the constant rather than crash."""
    res = _reservation()
    pool: Any = _FakePgPool(None, None)

    with pytest.raises(ReservationUnavailable) as exc_info:
        await res.acquire(new_uuid(), new_uuid(), pool)

    assert exc_info.value.retry_after == DEFAULT_RESERVATION_BACKOFF


# ── Real Postgres: the hint tracks actual lease state ───────────────────


def _plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten an ``EXPLAIN (FORMAT JSON)`` plan tree."""
    nodes: list[dict[str, Any]] = []
    stack: list[dict[str, Any]] = [plan]
    while stack:
        node = stack.pop()
        nodes.append(node)
        children = node.get("Plans")
        if isinstance(children, list):
            stack.extend(child for child in children if isinstance(child, dict))
    return nodes


async def _explain_analyze_json(
    conn: asyncpg.Connection, sql: str, *params: object
) -> dict[str, Any]:
    rows = await conn.fetch(
        f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}",  # Why: wraps the module's own acquire statement; parameters stay $n-bound.
        *params,
    )
    document: Any = rows[0]["QUERY PLAN"]
    parsed: Any = json.loads(document) if isinstance(document, str) else document
    return cast(dict[str, Any], parsed[0]["Plan"])


def _reservation_slots_rows_examined(plan: dict[str, Any]) -> int:
    """Rows read or filtered from ``reservation_slots`` by an analyzed plan."""
    return sum(
        int(node.get("Actual Rows", 0)) + int(node.get("Rows Removed by Filter", 0))
        for node in _plan_nodes(plan)
        if node.get("Relation Name") == "reservation_slots"
    )


async def _server_now(pool: asyncpg.Pool) -> datetime:
    async with pool.acquire() as conn:
        now = await conn.fetchval("SELECT clock_timestamp()")
    assert isinstance(now, datetime)
    return now


class _ObservingConn:
    """Real connection wrapper recording each statement the reservation
    sends and optionally running a hook after the first."""

    def __init__(
        self,
        conn: Any,
        on_first_statement: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.conn = conn
        self.on_first_statement = on_first_statement
        self.statements: list[str] = []

    async def fetchrow(self, sql: str, *params: object) -> Any:
        row = await self.conn.fetchrow(sql, *params)
        self.statements.append(sql)
        if len(self.statements) == 1 and self.on_first_statement is not None:
            await self.on_first_statement()
        return row


class _ObservingCheckout:
    def __init__(self, owner: "_ObservingPool") -> None:
        self.owner = owner
        self.real: Any = None

    async def __aenter__(self) -> _ObservingConn:
        self.real = await self.owner.pool.acquire()
        conn = _ObservingConn(self.real, self.owner.on_first_statement)
        self.owner.conns.append(conn)
        return conn

    async def __aexit__(self, *exc_info: object) -> bool:
        await self.owner.pool.release(self.real)
        return False


class _ObservingPool:
    """Pool adapter around a real pool that hands acquire() an observing
    connection wrapper, so tests can count statements and interleave work
    deterministically between them."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        on_first_statement: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self.pool = pool
        self.on_first_statement = on_first_statement
        self.conns: list[_ObservingConn] = []

    def acquire(self, *, timeout: float | None = None) -> _ObservingCheckout:
        return _ObservingCheckout(self)


class TestReservationDenialHintPg:
    """The capacity-aware denial against real PG - the hint statement's
    live-lease aggregate and its clock domain only exist server-side."""

    pytestmark = pytest.mark.integration

    async def test_denial_retry_hint_tracks_earliest_held_lease(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """A single-slot bucket held under a 30 s lease denies with
        (expiry - hint time) + margin, computed on the server clock in the
        denial-only hint statement. The server clock is bracketed before
        and after the acquire call so host CPU contention cannot
        false-fail a single-sided wall-clock tolerance."""
        schema = module_pg_schema.schema_name
        bucket = f"hint_{new_base62()}"
        res = ConcurrencyReservation(name=bucket, slots=1, lease=_LONG_LEASE, schema=schema)
        await res.ensure_slots(module_pg_pool)
        await res.acquire(new_uuid(), new_uuid(), module_pg_pool)

        async with module_pg_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT lease_expires_at, clock_timestamp() AS now "  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound
                f'FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket,
            )
        assert row is not None
        lease_expires_at = row["lease_expires_at"]
        now_before = row["now"]

        with pytest.raises(ReservationUnavailable) as exc_info:
            await res.acquire(new_uuid(), new_uuid(), module_pg_pool)

        now_after = await _server_now(module_pg_pool)
        lower = (lease_expires_at - now_after) + RESERVATION_RETRY_HINT_MARGIN
        upper = (lease_expires_at - now_before) + RESERVATION_RETRY_HINT_MARGIN
        actual = exc_info.value.retry_after
        assert lower - _CLOCK_BRACKET_SLACK <= actual <= upper + _CLOCK_BRACKET_SLACK, (
            f"a denial on a bucket whose lease expires in ~{_LONG_LEASE} reported "
            f"{actual!r}, outside the server-clock bracket [{lower!r}, {upper!r}]; "
            "the hint must track the earliest held expiry so the re-attempt "
            "lands when the slot can free."
        )

    async def test_denial_retry_hint_reports_earliest_of_two_leases(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """Two holders, short and long lease: the SHORT one's expiry is
        the hint - the earliest expiry is the capacity that frees first."""
        schema = module_pg_schema.schema_name
        bucket = f"hint_two_{new_base62()}"
        res_short = ConcurrencyReservation(name=bucket, slots=2, lease=_SHORT_LEASE, schema=schema)
        res_long = ConcurrencyReservation(name=bucket, slots=2, lease=_LONG_LEASE, schema=schema)
        await res_short.ensure_slots(module_pg_pool)
        await res_short.acquire(new_uuid(), new_uuid(), module_pg_pool)
        await res_long.acquire(new_uuid(), new_uuid(), module_pg_pool)

        async with module_pg_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT min(lease_expires_at) AS earliest, clock_timestamp() AS now "  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound
                f'FROM "{schema}".reservation_slots WHERE bucket_name = $1',
                bucket,
            )
        assert row is not None
        earliest = row["earliest"]
        now_before = row["now"]

        with pytest.raises(ReservationUnavailable) as exc_info:
            await res_short.acquire(new_uuid(), new_uuid(), module_pg_pool)

        now_after = await _server_now(module_pg_pool)
        lower = (earliest - now_after) + RESERVATION_RETRY_HINT_MARGIN
        upper = (earliest - now_before) + RESERVATION_RETRY_HINT_MARGIN
        actual = exc_info.value.retry_after
        assert lower - _CLOCK_BRACKET_SLACK <= actual <= upper + _CLOCK_BRACKET_SLACK

    async def test_denial_with_locked_free_row_falls_back_to_constant(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """A bucket whose only row is FREE but row-locked by a peer
        acquire (FOR UPDATE SKIP LOCKED skips it) has no live-held lease
        to read: the hint is NULL and the denial carries the flat
        ``DEFAULT_RESERVATION_BACKOFF``."""
        schema = module_pg_schema.schema_name
        bucket = f"hint_locked_{new_base62()}"
        res = ConcurrencyReservation(name=bucket, slots=1, lease=_LONG_LEASE, schema=schema)
        await res.ensure_slots(module_pg_pool)

        holder = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            async with holder.transaction():
                await holder.execute(
                    f'SELECT slot_index FROM "{schema}".reservation_slots '  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound
                    "WHERE bucket_name = $1 FOR UPDATE",
                    bucket,
                )
                with pytest.raises(ReservationUnavailable) as exc_info:
                    await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
        finally:
            await holder.close()

        assert exc_info.value.retry_after == DEFAULT_RESERVATION_BACKOFF
        # The held row lock released with the peer's transaction: the
        # next acquire takes the slot normally.
        lease = await res.acquire(new_uuid(), new_uuid(), module_pg_pool)
        assert int(lease) == 0

    async def test_denial_falls_back_to_constant_when_capacity_frees_before_the_hint_query(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """A held lease released between the acquire statement and the
        denial hint statement leaves no live-held row for the hint to
        read: the hint is NULL and the denial falls back to the flat
        constant."""
        schema = module_pg_schema.schema_name
        bucket = f"hint_gap_{new_base62()}"
        res = ConcurrencyReservation(name=bucket, slots=1, lease=_LONG_LEASE, schema=schema)
        await res.ensure_slots(module_pg_pool)
        worker = new_uuid()
        held = await res.acquire(new_uuid(), worker, module_pg_pool)

        async def release_holder() -> None:
            await res.release(int(held), worker, module_pg_pool)

        observing: Any = _ObservingPool(module_pg_pool, on_first_statement=release_holder)
        with pytest.raises(ReservationUnavailable) as exc_info:
            await res.acquire(new_uuid(), new_uuid(), observing)

        assert exc_info.value.retry_after == DEFAULT_RESERVATION_BACKOFF
        assert len(observing.conns) == 1
        assert len(observing.conns[0].statements) == 2

    async def test_successful_acquire_runs_no_hint_statement(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
    ) -> None:
        """A successful acquire against real PG sends exactly one
        statement: the denial hint query never runs on the success
        path."""
        schema = module_pg_schema.schema_name
        bucket = f"hint_success_{new_base62()}"
        res = ConcurrencyReservation(name=bucket, slots=2, lease=_LONG_LEASE, schema=schema)
        await res.ensure_slots(module_pg_pool)

        observing: Any = _ObservingPool(module_pg_pool)
        lease = await res.acquire(new_uuid(), new_uuid(), observing)

        assert int(lease) == 0
        assert len(observing.conns) == 1
        assert len(observing.conns[0].statements) == 1

    @pytest.mark.parametrize(
        "free_slot_position",
        ("first", "after-held-prefix"),
        ids=("first-slot", "after-held-prefix"),
    )
    async def test_successful_acquire_plan_is_aggregate_free_and_bucket_bounded(
        self,
        module_pg_schema: ModulePgSchema,
        module_pg_pool: asyncpg.Pool,
        free_slot_position: str,
    ) -> None:
        """A successful acquire plans no aggregate over the bucket's slots and
        its examined ``reservation_slots`` rows stay bounded by the target
        bucket's own slot population, whether the free slot is first or
        follows a held prefix. The ordered primary-key seek walks a held
        prefix; flat O(1) would need the partial free-slot index migration
        ``01.00.44_10`` deliberately dropped."""
        schema = module_pg_schema.schema_name
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            buckets: dict[int, str] = {}
            for held_count in (100, 400):
                bucket = f"hint_plan_{held_count}_{new_base62()}"
                buckets[held_count] = bucket
                res = ConcurrencyReservation(
                    name=bucket,
                    slots=held_count + 1,
                    lease=_LONG_LEASE,
                    schema=schema,
                )
                await res.ensure_slots(module_pg_pool)
                free_index = 0 if free_slot_position == "first" else held_count
                await conn.execute(
                    f'UPDATE "{schema}".reservation_slots '  # noqa: S608  # Why: schema is fixture-derived; values are $n-bound.
                    "SET job_id = $2, held_by_worker_id = $3, "
                    "acquired_at = clock_timestamp(), "
                    "lease_expires_at = clock_timestamp() + INTERVAL '60 seconds' "
                    "WHERE bucket_name = $1 AND slot_index <> $4",
                    bucket,
                    new_uuid(),
                    new_uuid(),
                    free_index,
                )
            # Bulk-seeded plans are only stable once the planner has seen the
            # row distribution, as it has in a production database.
            await conn.execute(
                f'ANALYZE "{schema}".reservation_slots'  # Why: schema is fixture-derived.
            )

            examined: dict[int, int] = {}
            for held_count, bucket in buckets.items():
                plan = await _explain_analyze_json(
                    conn,
                    _ACQUIRE_SQL_TEMPLATE.format(schema=schema),
                    bucket,
                    new_uuid(),
                    new_uuid(),
                    _LONG_LEASE.total_seconds(),
                )
                aggregates = [
                    node
                    for node in _plan_nodes(plan)
                    if "Aggregate" in str(node.get("Node Type", ""))
                ]
                assert not aggregates, (
                    "a successful acquire planned an aggregate over the bucket's slots: "
                    f"{aggregates!r}"
                )
                examined[held_count] = _reservation_slots_rows_examined(plan)
        finally:
            await conn.close()

        for held_count, rows in examined.items():
            assert rows <= held_count + 4, (
                f"free-slot acquire on a {held_count}-slot bucket examined {rows} rows; "
                "row work must stay bounded by the bucket's own slot population"
            )


async def test_pg_acquire_runs_its_statements_without_an_explicit_transaction() -> None:
    """Neither the acquire statement nor the denial-only hint statement
    is wrapped in ``conn.transaction()``: a single statement is atomic on
    its own, and BEGIN/COMMIT would only add round trips per reserved
    job."""
    res = _reservation()

    success_pool: Any = _FakePgPool({"slot_index": 0, "acquired_at": _START})
    await res.acquire(new_uuid(), new_uuid(), success_pool)
    assert success_pool.conn.transactions_opened == 0

    denial_pool: Any = _FakePgPool(None, {"retry_after_seconds": 1.0})
    with pytest.raises(ReservationUnavailable):
        await res.acquire(new_uuid(), new_uuid(), denial_pool)
    assert denial_pool.conn.transactions_opened == 0

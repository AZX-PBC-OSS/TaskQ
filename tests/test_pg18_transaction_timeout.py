"""Live PostgreSQL evidence for the bounded batch's transaction-GUC lifecycle.

``backend/_txn_gucs.py`` owns one transaction per TaskQ maintenance batch and
arms two bounds inside it: the per-statement ``statement_timeout`` and the
cumulative ``transaction_timeout`` derived from it. What needs proving against
a real server, rather than a recording double, is everything PostgreSQL's own
engine behaviour decides:

* ``transaction_timeout`` is FATAL (SQLSTATE 25P04). It terminates the backend
  and closes the socket, so the timeout reaches the caller as the *cause* of a
  connection error. The batch must surface that error, not a secondary
  ``InterfaceError`` from restoring a GUC or exiting the transaction on the
  dead connection, and the pool's next checkout must be immediately healthy
  with no leaked slot.
* A batch nested in a caller-owned transaction must not arm the cumulative
  cap. The caller owns that transaction's lifetime, and a ``SET LOCAL`` armed
  inside it would outlive the batch and kill the caller's later statements.
* A session that already carries a non-zero ``transaction_timeout`` cannot have
  it retargeted for a running transaction: PostgreSQL only arms the timer while
  none is running, so the derived bound is silently ignored and the batch must
  say so rather than imply a bound it does not have.
* The capture and both bounds are one round trip, so adding
  ``transaction_timeout`` costs no extra latency per batch.

The one shape with no server error to preserve is a batch killed while the
connection is *idle* (a client-side stall past the bound): asyncpg drops a
FATAL that arrives with no query in flight, and the next statement raises a
bare ``InterfaceError('connection is closed')``. That case is pinned for what
TaskQ can honestly say about it -- elapsed time against the bound it armed.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq.backend import _txn_gucs
from taskq.backend._protocol import ConnLike
from taskq.backend._txn_gucs import (
    TRANSACTION_TIMEOUT_MARGIN_MS,
    bounded_batch_gucs,
    is_transaction_timeout,
)
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.migrate import migration_advisory_lock
from taskq.testing.fixtures import ModulePgSchema
from taskq.testing.settings import make_integration_settings

pytestmark = pytest.mark.integration

# Small enough that a batch can cross its bound in a couple of seconds: the
# production margin is five seconds of real stall per test for no extra
# evidence (the firing and teardown behaviour under test is identical at
# either size).
_MARGIN_MS = 50
# The per-statement bound every test that is not chasing the FATAL uses. The
# statements those batches run take microseconds, so it never fires.
_STATEMENT_TIMEOUT_MS = 1_000


def _derived(statement_timeout_ms: int) -> int:
    """The cumulative bound a single-statement batch arms.

    Two statements' worth of budget: the batch's own statement and this
    module's capture/bound statement, which the derivation charges too.
    """
    return statement_timeout_ms * 2 + _MARGIN_MS


async def _guc_ms(conn: ConnLike, name: str) -> int:
    """A timeout GUC's value in milliseconds, as the server reports it.

    Read numerically rather than by text: PostgreSQL normalises the text form
    (``'1000ms'`` comes back as ``'1s'``), and the bound is a duration, not a
    spelling.
    """
    value = await conn.fetchval(
        "SELECT round(extract(epoch FROM current_setting($1)::interval) * 1000)", name
    )
    return int(value)


async def _wait_until_closed(
    conn: ConnLike,
    *,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: a per-call deadline is this gate's own bound, not an enclosing asyncio.timeout scope the function should drop.
) -> None:
    """Block until the driver has observed the server closing this socket.

    A transaction bound kills the backend asynchronously: the timer fires, the
    server tears the session down, and the driver learns about it whenever the
    next read of the socket happens. Sleeping a fixed margin past the bound
    races that handshake on a loaded host, and the failure it produces is a
    confusing "connection is closed" from a statement the test meant only as a
    tripwire. The driver's own state is the observable gate, so poll it.
    """
    async with asyncio.timeout(timeout):
        while True:
            try:
                if conn.is_closed():
                    return
            except asyncpg.InterfaceError:
                # A pool proxy whose backend was reclaimed reports the same
                # terminal state this way.
                return
            await asyncio.sleep(0.01)


@pytest.fixture
def fast_margin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Shrink the derivation's margin through the production constant."""
    monkeypatch.setattr(_txn_gucs, "TRANSACTION_TIMEOUT_MARGIN_MS", _MARGIN_MS)


@pytest.fixture
async def pool(module_pg_schema: ModulePgSchema) -> AsyncIterator[asyncpg.Pool]:
    # One slot makes the recovery probes prove the killed checkout did not
    # leak capacity: the very next acquire cannot succeed by opening a second
    # connection while the dead one remains accounted for. ``min_size=1`` is
    # production's static-DSN floor (TASKQ_POOL_MIN_SIZE=auto), so asyncpg's
    # ``_maintain_min_size`` background replacement runs under every FATAL
    # teardown here instead of only in production.
    created = await asyncpg.create_pool(
        module_pg_schema.pg_dsn, min_size=1, init_size=1, max_size=1
    )
    try:
        yield created
    finally:
        await created.close()


async def _await_pool_floor(
    pool: asyncpg.Pool,
    *,
    timeout: float = 10.0,  # noqa: ASYNC109  # Why: a per-call deadline is this wait's own bound, not an enclosing asyncio.timeout scope the helper should drop.
) -> None:
    """Wait for asyncpg's ``_maintain_min_size`` replacement to finish.

    A ``min_size=1`` pool replaces a backend the server killed, on a background
    task. The suite's event-loop guard fails any test that leaves that task
    pending, so a test whose connection was FATAL-killed lets the floor settle
    before it returns - which is also the observable proof the pool recovered,
    not just that one acquire succeeded.
    """
    async with asyncio.timeout(timeout):
        while pool.get_size() < pool.get_min_size():  # noqa: ASYNC110  # Why: the pool's live size is the completion event; polling it is the only observable the driver exposes.
            await asyncio.sleep(0.01)
    await asyncio.sleep(0)


class _RoundTripCounter:
    """A ``ConnLike`` that forwards to the real connection and counts GUC work.

    Only the counter is the test's: every statement is executed by the driver
    against the real server, and the transaction under test is the server's
    own.
    """

    def __init__(self, conn: ConnLike) -> None:
        self._conn = conn
        self.guc_statements: list[tuple[str, tuple[object, ...]]] = []

    def _record(self, sql: str, args: tuple[object, ...]) -> None:
        # Count every GUC spelling. Restricting this to set_config() would let an
        # extra SET/RESET restore evade the round-trip budget the tests assert.
        if "set_config" in sql or sql.lstrip().upper().startswith(("SET ", "RESET ")):
            self.guc_statements.append((sql, args))

    async def fetch(self, sql: str, *args: object) -> Any:
        self._record(sql, args)
        return await self._conn.fetch(sql, *args)

    async def execute(self, sql: str, *args: object) -> str:
        self._record(sql, args)
        return await self._conn.execute(sql, *args)

    def transaction(self) -> Any:
        return self._conn.transaction()

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def is_closed(self) -> bool:
        return self._conn.is_closed()


# ── The FATAL teardown ───────────────────────────────────────────────────


async def test_a_batch_that_outlives_its_bound_dies_with_25p04_and_the_pool_recovers(
    fast_margin: None,
    pool: asyncpg.Pool,
) -> None:
    """A real ``transaction_timeout`` is FATAL: the batch surfaces it, and the
    pool's next checkout is healthy.

    The batch stalls client-side (the one thing a per-statement bound cannot
    see), then starts a statement that runs past the remaining transaction
    budget. The server's cumulative timer fires *mid-statement*, so the FATAL
    arrives with a query in flight and the driver preserves it as the cause of
    the connection error.

    Regression caught: restoring ``statement_timeout`` (or letting asyncpg's
    transaction wrapper exit) on the socket the server just closed raises
    ``InterfaceError``, which replaces the timeout with a state complaint --
    the operator sees "cannot call Transaction.__aexit__(): the underlying
    connection is closed" and never learns a timeout fired. A swallowed or
    retried batch, or a pool whose slot is not returned, fails here too.
    """
    statement_timeout_ms = 1_950
    derived_ms = _derived(statement_timeout_ms)
    async with pool.acquire() as conn:
        applied: dict[str, int] = {}
        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(asyncpg.PostgresError) as excinfo,
        ):
            async with bounded_batch_gucs(
                conn, statement_timeout_ms=statement_timeout_ms, statement_count=1
            ):
                applied["statement_timeout"] = await _guc_ms(conn, "statement_timeout")
                applied["transaction_timeout"] = await _guc_ms(conn, "transaction_timeout")
                await conn.fetchval("SELECT pg_sleep(0.1)")
                # Spend most of the cumulative budget with nothing in flight,
                # leaving less than one statement budget: the next statement
                # is then still running when the transaction timer fires, so
                # the FATAL arrives with a query in flight (the only shape
                # where the driver preserves 25P04).
                await asyncio.sleep((derived_ms - statement_timeout_ms + 200) / 1000)
                await conn.fetchval("SELECT pg_sleep(5)")

    assert applied == {
        "statement_timeout": statement_timeout_ms,
        "transaction_timeout": derived_ms,
    }, "the batch must arm both bounds before its first statement"
    assert is_transaction_timeout(excinfo.value), (
        "the batch must surface PostgreSQL's 25P04 (the server closes the "
        f"socket, so it arrives as the cause of a connection error): {excinfo.value!r}"
    )
    assert not isinstance(excinfo.value, asyncpg.InterfaceError), (
        "a driver state error masked the timeout: "
        f"{excinfo.value!r} (cause: {excinfo.value.__cause__!r})"
    )
    [record] = [entry for entry in logs if entry["event"] == "batch-transaction-timeout"]
    assert record["transaction_timeout_ms"] == derived_ms
    assert record["statement_count"] == 1
    assert record["elapsed_ms"] >= derived_ms

    # The killed connection must not cost the pool a slot: the next checkout
    # is a live session with clean session settings.
    async with pool.acquire(timeout=2) as fresh:
        assert not fresh.is_closed()
        assert await fresh.fetchval("SELECT 1") == 1
        assert await _guc_ms(fresh, "statement_timeout") == 0, (
            "a batch bound outlived the batch on a recycled connection"
        )
        assert await _guc_ms(fresh, "transaction_timeout") == 0
    await _await_pool_floor(pool)


async def test_an_idle_batch_killed_by_its_bound_records_what_it_knows(
    fast_margin: None,
    pool: asyncpg.Pool,
) -> None:
    """A batch killed while the connection is idle still reports its bound.

    asyncpg drops a FATAL that arrives with no query in flight, so the caller
    sees a bare ``InterfaceError('connection is closed')`` -- no cause chain to
    read. The batch knows the one thing the driver cannot say: it outlived the
    bound it armed. That evidence is the operator's only sign the cumulative cap
    fired rather than the network dying, so it must be logged, and it must not
    be dressed up as a server-reported 25P04.
    """
    derived_ms = _derived(_STATEMENT_TIMEOUT_MS)
    async with pool.acquire() as conn:
        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(asyncpg.InterfaceError) as excinfo,
        ):
            async with bounded_batch_gucs(
                conn, statement_timeout_ms=_STATEMENT_TIMEOUT_MS, statement_count=1
            ):
                await conn.fetchval("SELECT pg_sleep(0.1)")
                # Past the bound with nothing in flight: the server closes
                # the socket and the driver has no error to attach to it.
                await _wait_until_closed(conn)
                await conn.fetchval("SELECT 1")

    [record] = [entry for entry in logs if entry["event"] == "batch-socket-lost-past-derived-bound"]
    assert record["transaction_timeout_ms"] == derived_ms
    assert record["elapsed_ms"] >= derived_ms, (
        f"the record claims the batch outlived its bound with {record['elapsed_ms']}ms "
        f"elapsed against {derived_ms}ms"
    )
    assert not any(entry["event"] == "batch-transaction-timeout" for entry in logs), (
        "a batch with no server error must not claim PostgreSQL reported 25P04"
    )
    assert is_transaction_timeout(excinfo.value), (
        "an idle abort past the armed bound is the deadline family, not "
        f"infrastructure breaking: {excinfo.value!r}"
    )
    assert isinstance(excinfo.value.__cause__, _txn_gucs._DerivedTransactionTimeoutError), (  # pyright: ignore[reportPrivateUsage]  # Why: the internal marker is the contract this pin asserts on the cause chain.
        f"the driver error must carry the derived-bound marker: {excinfo.value!r}"
    )
    assert not isinstance(excinfo.value, asyncpg.TransactionTimeoutError), (
        "the server never reported this timeout; no SQLSTATE may be fabricated"
    )

    # Still healthy: the same teardown discipline applies to the bare shape.
    async with pool.acquire(timeout=2) as fresh:
        assert await fresh.fetchval("SELECT 1") == 1
    await _await_pool_floor(pool)


async def test_an_idle_timeout_found_at_commit_still_logs_the_derived_bound(
    fast_margin: None,
    pool: asyncpg.Pool,
) -> None:
    """The commit guard must not bypass the idle-timeout diagnostic.

    No next body statement is needed to expose the dead socket: the restore
    and commit guards see it first. The batch still fails (its writes are
    gone), and the log must carry the same elapsed-versus-bound evidence as
    the next-statement shape.
    """
    derived_ms = _derived(_STATEMENT_TIMEOUT_MS)
    with structlog.testing.capture_logs() as logs:
        async with pool.acquire() as conn:
            with pytest.raises(asyncpg.ConnectionDoesNotExistError):
                async with bounded_batch_gucs(
                    conn, statement_timeout_ms=_STATEMENT_TIMEOUT_MS, statement_count=1
                ):
                    await _wait_until_closed(conn)

    [record] = [entry for entry in logs if entry["event"] == "batch-socket-lost-past-derived-bound"]
    assert record["transaction_timeout_ms"] == derived_ms
    assert record["elapsed_ms"] >= derived_ms

    async with pool.acquire(timeout=2) as fresh:
        assert await fresh.fetchval("SELECT 1") == 1
    await _await_pool_floor(pool)


# ── The caller-owned transaction ─────────────────────────────────────────


async def test_a_nested_batch_never_arms_the_cumulative_bound(
    fast_margin: None,
    pool: asyncpg.Pool,
) -> None:
    """A batch inside a caller's transaction leaves that transaction's
    lifetime to its owner.

    ``SET LOCAL``'s scope is the transaction, not the savepoint: a cumulative
    cap armed here would outlive the batch's ``RELEASE`` and kill the caller's
    later work. The batch still gets the per-statement bound and its restore.
    """
    derived_ms = _derived(_STATEMENT_TIMEOUT_MS)
    async with pool.acquire() as conn:
        before = await _guc_ms(conn, "statement_timeout")
        async with conn.transaction():
            async with bounded_batch_gucs(
                conn, statement_timeout_ms=_STATEMENT_TIMEOUT_MS, statement_count=1
            ):
                assert await _guc_ms(conn, "statement_timeout") == _STATEMENT_TIMEOUT_MS
                assert await _guc_ms(conn, "transaction_timeout") == 0, (
                    "the nested batch armed a cumulative cap in the caller's transaction"
                )
                # Far past the derived bound: the caller's transaction must
                # survive, because nothing bounded it.
                await asyncio.sleep((derived_ms + 250) / 1000)

            assert await _guc_ms(conn, "statement_timeout") == before, (
                "the nested batch leaked its statement_timeout past the savepoint"
            )
            assert await _guc_ms(conn, "transaction_timeout") == 0
            assert conn.is_in_transaction()
            await conn.fetchval("SELECT pg_sleep(0.2)")


async def test_a_nested_batch_does_not_rearm_the_callers_transaction_timer(
    pool: asyncpg.Pool,
) -> None:
    """A nested batch must not restart an operator's running 25P04 timer.

    Capturing and assigning the same non-zero value would still re-arm the
    timer at the savepoint. The second 650 ms statement therefore has to hit
    the caller's original 1 s bound; if the nested batch re-arms it, the
    caller survives roughly 1.3 s and this test fails instead.
    """
    async with pool.acquire() as conn:
        await conn.execute("SET transaction_timeout = '1s'")
        txn = conn.transaction()
        await txn.start()
        nested_completed = False
        try:
            with pytest.raises(asyncpg.PostgresError) as excinfo:
                await conn.fetchval("SELECT pg_sleep(0.65)")
                async with bounded_batch_gucs(
                    conn, statement_timeout_ms=_STATEMENT_TIMEOUT_MS, statement_count=1
                ):
                    await conn.fetchval("SELECT 1")
                nested_completed = True
                await conn.fetchval("SELECT pg_sleep(0.65)")
        finally:
            try:
                if not conn.is_closed():
                    await txn.rollback()
                    await conn.execute("SET transaction_timeout = 0")
            except asyncpg.InterfaceError:
                # asyncpg has already released a proxy whose backend died.
                pass

    assert nested_completed, "the probe must reach the caller statement after the nested batch"
    assert is_transaction_timeout(excinfo.value), (
        "the caller's original timer must still fire on its original schedule; "
        f"got {excinfo.value!r}"
    )
    await _await_pool_floor(pool)


# ── An operator's server-level bound ─────────────────────────────────────


async def test_a_caller_owned_transaction_with_a_live_timeout_is_widened_not_refused(
    pg_dsn: str,
) -> None:
    """The migration lock disables the caller's running timer before its body.

    PostgreSQL arms ``transaction_timeout`` only while no timer is running, so
    a live timer cannot be *retargeted* -- the two nested-batch cases above pin
    that half. Assigning ``0`` is a disable, not a retarget: the lock's
    widening cancels the caller's timer, so an apply body that outlasts the
    bound the caller arrived with still runs. Refusing this shape would reject
    a working caller on a claim about PostgreSQL that is not true.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("SET transaction_timeout = '2s'")
        async with conn.transaction():
            assert await _guc_ms(conn, "transaction_timeout") == 2_000
            async with migration_advisory_lock(conn, schema="taskq"):
                assert await _guc_ms(conn, "transaction_timeout") == 0, (
                    "the lock must disable the caller's running timer before the body runs"
                )
                # Well past the caller's original 2 s bound: disarmed, not
                # merely reported. The firing half of the same timer is pinned
                # by test_a_nested_batch_does_not_rearm_the_callers_transaction_timer.
                await asyncio.sleep(3.0)
                assert await conn.fetchval("SELECT 1") == 1
            # The widening is session-level and deliberately not restored, so
            # the caller's own transaction is still open and now unbounded.
            assert conn.is_in_transaction()
            assert await _guc_ms(conn, "transaction_timeout") == 0
    finally:
        await conn.close()


async def test_a_pre_existing_transaction_timeout_is_reported_not_overridden(
    fast_margin: None,
    pool: asyncpg.Pool,
) -> None:
    """A non-zero session ``transaction_timeout`` wins, and the batch says so.

    PostgreSQL arms the timer when the GUC is assigned, but only while no timer
    is running, so a bound already in force for the transaction cannot be
    retargeted: the derived value is silently ignored. The batch must not
    pretend otherwise -- it logs the existing bound -- and the operator's timer
    is what bounds it. The ``SET LOCAL`` still reverts at transaction end.
    """
    derived_ms = _derived(_STATEMENT_TIMEOUT_MS)
    async with pool.acquire() as conn:
        await conn.execute("SET transaction_timeout = '5s'")
        with structlog.testing.capture_logs() as logs:
            async with bounded_batch_gucs(
                conn, statement_timeout_ms=_STATEMENT_TIMEOUT_MS, statement_count=1
            ):
                assert await _guc_ms(conn, "transaction_timeout") == derived_ms
                # Past the derived bound: ignored, so the operator's 5s timer
                # is still running and the batch lives.
                await asyncio.sleep((derived_ms + 250) / 1000)
                await conn.fetchval("SELECT 1")

        [record] = [
            entry for entry in logs if entry["event"] == "batch-transaction-timeout-already-armed"
        ]
        assert record["existing_transaction_timeout"] == "5s"
        assert record["transaction_timeout_ms"] == derived_ms
        assert await _guc_ms(conn, "transaction_timeout") == 5_000, (
            "the batch's SET LOCAL must revert at its own COMMIT, leaving the "
            "operator's session bound intact"
        )


async def test_an_idle_connection_loss_does_not_blame_an_ignored_derived_bound(
    fast_margin: None,
    pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A socket loss must not be attributed to a bound PostgreSQL ignored.

    The operator's 5 s transaction timer wins over the derived 1.05 s bound.
    An administrative terminate after the derived bound but before that real
    timer is therefore the cause of this socket loss. The diagnostic must not
    call it the derived bound just because elapsed time crossed that value.
    """
    derived_ms = _derived(_STATEMENT_TIMEOUT_MS)
    killer = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        async with pool.acquire() as conn:
            backend_pid = await conn.fetchval("SELECT pg_backend_pid()")
            await conn.execute("SET transaction_timeout = '5s'")
            with (
                structlog.testing.capture_logs() as logs,
                pytest.raises(asyncpg.InterfaceError),
            ):
                async with bounded_batch_gucs(
                    conn, statement_timeout_ms=_STATEMENT_TIMEOUT_MS, statement_count=1
                ):
                    await asyncio.sleep((derived_ms + 250) / 1000)
                    assert await killer.fetchval("SELECT pg_terminate_backend($1)", backend_pid)
                    # The killer's acknowledgement is not the victim driver's
                    # teardown barrier. Wait for that driver to observe the
                    # closed socket before issuing the next statement; otherwise
                    # this probe races asyncpg's protocol state instead of
                    # exercising the idle-socket path it means to test.
                    await _wait_until_closed(conn)
                    await conn.fetchval("SELECT 1")
    finally:
        await killer.close()

    assert any(entry["event"] == "batch-transaction-timeout-already-armed" for entry in logs), (
        "the probe must establish that PostgreSQL ignored the derived bound"
    )
    assert not any(entry["event"] == "batch-socket-lost-past-derived-bound" for entry in logs), (
        "the derived bound was ignored; the administrative terminate killed this connection"
    )
    assert not any(entry["event"] == "batch-transaction-timeout" for entry in logs)

    async with pool.acquire(timeout=2) as fresh:
        assert await fresh.fetchval("SELECT 1") == 1


# ── The round-trip budget ────────────────────────────────────────────────


async def test_an_owned_transaction_arms_both_bounds_in_one_round_trip(
    pool: asyncpg.Pool,
) -> None:
    """Arming both bounds costs one round trip, and an owned batch pays no restore.

    Adding ``transaction_timeout`` must not add latency to every batch, so the
    capture of both previous values and the application of both new ones is a
    single statement. A batch that opened its own transaction then spends
    nothing putting the caller's values back: the transaction exit reverts
    every ``SET LOCAL`` - ``statement_timeout`` and ``transaction_timeout``
    alike.
    """
    statement_timeout_ms = 4_321
    # Two batch statements plus this module's capture/bound statement, each
    # allowed the full per-statement budget.
    expected_derived = statement_timeout_ms * 3 + TRANSACTION_TIMEOUT_MARGIN_MS
    async with pool.acquire() as conn:
        before = await _guc_ms(conn, "statement_timeout")
        counter = _RoundTripCounter(conn)
        async with bounded_batch_gucs(
            counter,  # type: ignore[arg-type]  # Why: the counter forwards every call to the real connection; only the accounting is test-local.
            statement_timeout_ms=statement_timeout_ms,
            statement_count=2,
        ) as scope:
            assert scope.owns_transaction is True
            assert await _guc_ms(conn, "statement_timeout") == statement_timeout_ms
            assert await _guc_ms(conn, "transaction_timeout") == expected_derived

        (apply_statement, apply_args), *rest = counter.guc_statements
        assert rest == [], (
            "an owned batch must not spend a restore round trip: the transaction "
            f"exit reverts the SET LOCALs: {counter.guc_statements!r}"
        )
        # Both bounds are bound by that one statement - the GUC reads inside the
        # batch above already prove they landed on the server, so this pins the
        # shape that keeps the second bound free of a round trip.
        assert apply_statement and len(apply_args) == 2, counter.guc_statements
        assert apply_args == (statement_timeout_ms, str(expected_derived)), (
            f"the applied bounds are wrong: {apply_args!r}"
        )
        assert await _guc_ms(conn, "statement_timeout") == before, (
            "the batch's SET LOCAL outlived its own transaction"
        )
        assert await _guc_ms(conn, "transaction_timeout") == 0


async def test_a_nested_batch_restores_the_callers_statement_timeout(
    pool: asyncpg.Pool,
) -> None:
    """A batch inside a caller's transaction owes its one restore.

    ``SET LOCAL``'s scope is the transaction, not the savepoint: the nested
    batch's bound survives its ``RELEASE`` unless it is put back, so this is the
    one shape that spends the extra round trip. It arms no cumulative
    ``transaction_timeout`` - that is the caller's transaction to bound.
    """
    statement_timeout_ms = 4_321
    async with pool.acquire() as conn:
        before = await _guc_ms(conn, "statement_timeout")
        counter = _RoundTripCounter(conn)
        async with conn.transaction():
            async with bounded_batch_gucs(
                counter,  # type: ignore[arg-type]  # Why: the counter forwards every call to the real connection; only the accounting is test-local.
                statement_timeout_ms=statement_timeout_ms,
                statement_count=2,
            ) as scope:
                assert scope.owns_transaction is False
                assert await _guc_ms(conn, "statement_timeout") == statement_timeout_ms
                assert await _guc_ms(conn, "transaction_timeout") == 0
            assert await _guc_ms(conn, "statement_timeout") == before, (
                "the nested batch leaked its bound past the savepoint"
            )

        assert len(counter.guc_statements) == 2, (
            "the nested batch must spend exactly two GUC round trips (capture+bound, "
            f"restore): {counter.guc_statements!r}"
        )
        restore_args = counter.guc_statements[1][1]
        assert restore_args == (str(before),)


async def test_an_owned_batch_reverts_the_fused_plan_cache_pin_without_a_restore(
    pool: asyncpg.Pool,
) -> None:
    """The fused pin takes effect and ownership reverts it.

    This is the engine-behaviour half of the one-statement budget: the pin
    must take effect inside the batch and an owned transaction must put the
    session back without a restore call.
    """
    async with pool.acquire() as conn:
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        async with bounded_batch_gucs(
            conn, statement_timeout_ms=1_000, statement_count=1, force_custom_plan=True
        ):
            assert await conn.fetchval("SHOW plan_cache_mode") == "force_custom_plan"

        assert await conn.fetchval("SHOW plan_cache_mode") == "force_generic_plan"


async def test_a_nested_batch_restores_the_callers_plan_cache_mode(
    pool: asyncpg.Pool,
) -> None:
    """A savepoint does not scope SET LOCAL: the nested restore is real.

    The restore is fused with the statement-timeout restore, so the nested
    batch's whole GUC lifecycle is two round trips: capture+bound and restore.
    """
    async with pool.acquire() as conn:
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        counter = _RoundTripCounter(conn)
        async with conn.transaction():
            async with bounded_batch_gucs(
                counter,  # type: ignore[arg-type]  # Why: the counter forwards every call to the real connection; only the accounting is test-local.
                statement_timeout_ms=1_000,
                statement_count=1,
                force_custom_plan=True,
            ):
                assert await conn.fetchval("SHOW plan_cache_mode") == "force_custom_plan"

            assert await conn.fetchval("SHOW plan_cache_mode") == "force_generic_plan"

        assert len(counter.guc_statements) == 2, (
            "the fused pin must cost the same two GUC round trips as the bound "
            f"alone: {counter.guc_statements!r}"
        )


# ── The batch writers' wiring ──────────────────────────────────────────


async def test_a_real_maintenance_sweep_arms_both_bounds_in_one_round_trip(
    fast_margin: None,
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
) -> None:
    """A public sweep runs its batch through the module, both bounds included.

    The unit-level pins above drive the context manager directly; this is the
    wiring witness for the batch writers -- a real sweep, on the real schema,
    through the real statement. If a sweep went back to opening its own
    transaction (or passing a single-bound apply), the cumulative guard would
    silently stop existing for every sweep while the module's own tests stayed
    green.
    """
    schema = module_pg_schema.schema_name
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() upstream.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at) "
        "VALUES ($1, 'test_actor', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "clock_timestamp() - interval '10 seconds')",
        new_uuid(),
    )
    counter = _RoundTripCounter(clean_pg_conn)

    promoted = await PostgresBackend.sweep_scheduled_to_pending(
        counter,  # type: ignore[arg-type]  # Why: the counter forwards every call to the real connection; only the accounting is test-local.
        schema=schema,
        statement_timeout_ms=_STATEMENT_TIMEOUT_MS,
    )

    assert promoted == 1, "the seeded row must be promoted by the real sweep"
    apply_statement, apply_args = counter.guc_statements[0]
    assert apply_statement, "the sweep's batch must arm its bounds with a statement"
    assert len(apply_args) == 2, (
        "the sweep's batch must bind both bounds (statement_timeout and the "
        f"cumulative transaction_timeout) in its one GUC statement: {apply_args!r}"
    )
    applied_transaction_timeout = int(str(apply_args[1]))
    assert applied_transaction_timeout > _STATEMENT_TIMEOUT_MS, (
        "the cumulative bound must leave a legitimate multi-statement batch room "
        f"beyond one statement's budget: {applied_transaction_timeout}"
    )
    assert len(counter.guc_statements) == 1, (
        "a sweep batch that owns its transaction pays only its capture/bound round "
        f"trip (the exit reverts the SET LOCALs): {counter.guc_statements!r}"
    )


async def test_the_capture_reads_the_live_session_value_not_a_plan_time_constant(
    pool: asyncpg.Pool,
) -> None:
    """The restore puts back what the session had *at this batch*, not at prepare.

    The capture and the two bounds share one prepared statement, reused for
    every batch on a pooled connection. ``current_setting`` is STABLE, so a
    plan-time folding of the read (or any change that hoists it out of the
    per-execution projection) would restore a stale value on every later batch
    -- silently clobbering a caller's or a DSN-configured session bound. Two
    runs under different session values pin the read to execution time.

    Driven from a caller-owned transaction: that is the shape that performs the
    restore (an owned batch's exit reverts the ``SET LOCAL`` instead).
    """
    async with pool.acquire() as conn:
        restored: list[str] = []
        for session_value in ("7s", "9s"):
            await conn.execute(f"SET statement_timeout = '{session_value}'")
            counter = _RoundTripCounter(conn)
            async with (
                conn.transaction(),
                bounded_batch_gucs(
                    counter,  # type: ignore[arg-type]  # Why: the counter forwards every call to the real connection; only the accounting is test-local.
                    statement_timeout_ms=_STATEMENT_TIMEOUT_MS,
                    statement_count=1,
                ),
            ):
                pass
            restored.append(str(counter.guc_statements[1][1][0]))

        assert restored == ["7s", "9s"], (
            f"the restore did not read the live session value: {restored!r}"
        )


# ── A pre-existing operator transaction bound ───────────────────────────


async def test_a_pre_batch_transaction_timeout_clamps_the_statement_bound(
    pool: asyncpg.Pool,
) -> None:
    """An operator ``transaction_timeout`` no larger than the batch's statement
    budget must not leave the batch with no statement timer at all.

    PostgreSQL's ``enable_statement_timeout()`` skips arming ``statement_timeout``
    when a transaction bound is set and is no larger than it: the transaction
    FATAL would always fire first. Left alone, a batch configured at 5000 ms
    under an operator's 1 s transaction bound runs unbounded per statement. The
    batch clamps its statement bound strictly below the operator's and says so,
    so the statement is cancelled as a ``57014`` instead of the transaction
    being killed.
    """
    async with pool.acquire() as conn:
        await conn.execute("SET transaction_timeout = '1s'")
        try:
            with structlog.testing.capture_logs() as logs:
                async with bounded_batch_gucs(conn, statement_timeout_ms=5_000, statement_count=1):
                    assert await _guc_ms(conn, "statement_timeout") == 999, (
                        "the applied statement bound must sit strictly under the "
                        "operator's transaction bound"
                    )
        finally:
            await conn.execute("SET transaction_timeout = 0")

    [record] = [
        entry
        for entry in logs
        if entry["event"] == "batch-statement-timeout-below-transaction-timeout"
    ]
    assert record["statement_timeout_ms"] == 5_000
    assert record["applied_statement_timeout_ms"] == 999
    assert record["existing_transaction_timeout"] == "1s"


class _RollbackFails:
    """The batch's transaction wrapper whose rollback raises on a live socket."""

    def __init__(self, conn: ConnLike) -> None:
        self._txn = conn.transaction()

    async def start(self) -> None:
        await self._txn.start()

    async def commit(self) -> None:
        await self._txn.commit()

    async def rollback(self) -> None:
        raise asyncpg.InterfaceError("rollback could not complete")


class _RollbackFailingConn:
    """A live connection whose transaction wrapper cannot roll back."""

    def __init__(self, conn: ConnLike) -> None:
        self._conn = conn

    def transaction(self) -> _RollbackFails:
        return _RollbackFails(self._conn)

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def is_closed(self) -> bool:
        return self._conn.is_closed()

    async def fetch(self, sql: str, *args: object) -> Any:
        return await self._conn.fetch(sql, *args)

    async def execute(self, sql: str, *args: object) -> str:
        return await self._conn.execute(sql, *args)


async def test_a_failed_rollback_on_a_live_socket_never_masks_the_batch_error(
    pool: asyncpg.Pool,
) -> None:
    """The batch's own exception is the operator's answer.

    A rollback that fails on a still-live connection (a driver state error, a
    proxy reclaimed mid-exit) runs in the same ``finally`` as the batch's error
    path. Letting it propagate would replace the real cause - a statement
    timeout, a deadlock - with a teardown complaint. It is logged and
    suppressed instead; the pool reclaims the connection on release.
    """
    async with pool.acquire() as conn:
        wrapper = _RollbackFailingConn(conn)
        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(ValueError, match="the batch's own failure"),
        ):
            async with bounded_batch_gucs(
                wrapper,  # type: ignore[arg-type]  # Why: the wrapper forwards every call to the real connection and fails only the rollback.
                statement_timeout_ms=_STATEMENT_TIMEOUT_MS,
                statement_count=1,
            ):
                raise ValueError("the batch's own failure")

        [record] = [e for e in logs if e["event"] == "batch-transaction-rollback-failed"]
        assert "rollback could not complete" in record["error"]


# ── The idle timeout through the backend's sweep breaker ─────────────────


class _StallingConn:
    """A ConnLike that stalls client-side AFTER the batch's own fetch.

    That is the one shape a per-statement bound cannot see: PostgreSQL's
    cumulative ``transaction_timeout`` fires while nothing is in flight, and
    the driver's next statement finds the socket closed with no cause chain.
    """

    def __init__(self, conn: ConnLike, stall_seconds: float) -> None:
        self._conn = conn
        self._stall_seconds = stall_seconds

    async def fetch(self, sql: str, *args: object) -> Any:
        rows = await self._conn.fetch(sql, *args)
        # The capture/bound statement's fetch is not the sweep's; the stall
        # must land between the sweep's statements.
        if "prev_statement_timeout" not in sql:
            await asyncio.sleep(self._stall_seconds)
        return rows

    async def execute(self, sql: str, *args: object) -> str:
        return await self._conn.execute(sql, *args)

    async def fetchval(self, sql: str, *args: object) -> Any:
        return await self._conn.fetchval(sql, *args)

    def get_server_version(self) -> Any:
        return self._conn.get_server_version()

    def transaction(self) -> Any:
        return self._conn.transaction()

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def is_closed(self) -> bool:
        return self._conn.is_closed()


class _StallingPool:
    """Pool stand-in handing out :class:`_StallingConn` proxies."""

    def __init__(self, pool: asyncpg.Pool, stall_seconds: float) -> None:
        self._pool = pool
        self._stall_seconds = stall_seconds

    def acquire(
        self, timeout: float | None = None
    ) -> (
        Any
    ):  # Why: mirrors asyncpg's Pool.acquire signature; the bound belongs to the checkout caller.
        return self._acquire(timeout)

    async def _acquire(self, timeout: float | None) -> _StallingConn:  # noqa: ASYNC109  # Why: same forwarding signature as acquire.

        acquired = (
            self._pool.acquire(timeout=timeout) if timeout is not None else self._pool.acquire()
        )
        return _StallingConn(await acquired, self._stall_seconds)

    async def release(
        self,
        conn: _StallingConn,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors Pool.release's bound.
    ) -> None:
        await self._pool.release(conn._conn, timeout=timeout)


async def test_an_idle_sweep_timeout_degrades_the_breaker_and_records_the_metric(
    fast_margin: None,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An idle 25P04 during ``reclaim_expired_locks`` is a counted deadline.

    Before the derived-bound marker, this shape reached the leader as a bare
    ``ConnectionDoesNotExistError``: ``is_transaction_timeout`` said no, so
    ``_run_bounded_sweep`` never called ``sizer.on_timeout()`` (the breaker
    never degraded) and the leader never recorded the sweep timeout. This runs
    the production path on a production-shaped ``min_size=1`` pool, stalls the
    batch client-side past its derived bound, and asserts all three ends: the
    breaker degrades, the exception classifies as the deadline family, and
    that classification is what records the metric.
    """
    from taskq.worker import _leader_sweeps

    settings = make_integration_settings(
        module_pg_schema.pg_dsn,
        TASKQ_SCHEMA_NAME=module_pg_schema.schema_name,
        TASKQ_EVENT_WRITER_STATEMENT_TIMEOUT_MS="50",
        TASKQ_SWEEP_BREAKER_FAILURE_THRESHOLD="1",
    )
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=1, init_size=1, max_size=1)
    try:
        deps = SimpleNamespace(
            settings=settings,
            dispatcher_pool=_StallingPool(pool, stall_seconds=0.6),
            worker_pool=None,
            heartbeat_pool=None,
        )
        backend = PostgresBackend(
            deps,
            clock=SystemClock(),
            cancellation_grace_period=timedelta(seconds=0),
            cleanup_grace_period=timedelta(seconds=0),
        )
        before = backend._sweep_sizer("expired_locks").effective_size()  # pyright: ignore[reportPrivateUsage]  # Why: the breaker's latch state is the behaviour under test.

        # On a min_size=1 pool, asyncpg's termination listener detaches the
        # PoolConnectionProxy when PG drops the idle 25P04 socket, so a follow-up
        # statement inside the batch raises InterfaceError whereas txn.commit()
        # raises ConnectionDoesNotExistError. Both must carry the derived marker.
        with pytest.raises(
            (asyncpg.ConnectionDoesNotExistError, asyncpg.InterfaceError)
        ) as excinfo:
            await backend.reclaim_expired_locks(timedelta(seconds=0), timedelta(seconds=0))

        assert is_transaction_timeout(excinfo.value), (
            "an idle abort past the batch's armed bound must classify as the "
            f"deadline family: {excinfo.value!r}"
        )
        after = backend._sweep_sizer("expired_locks").effective_size()  # pyright: ignore[reportPrivateUsage]  # Why: same latch read.
        assert after < before, (
            "the sweep breaker did not degrade on the idle transaction_timeout: "
            f"{before} -> {after}"
        )
        assert _leader_sweeps._is_deadline_family(excinfo.value), (  # pyright: ignore[reportPrivateUsage]  # Why: this predicate is the leader's gate for record_sweep_timeout; the wiring below proves it records.
            "the leader's deadline classifier does not recognise the idle timeout"
        )

        recorded: list[str] = []
        monkeypatch.setattr(
            _leader_sweeps, "record_sweep_timeout", lambda name: recorded.append(name)
        )

        class _Liveness:
            def tick(self, *_args: object, **_kwargs: object) -> None:
                pass

        async def _failing_call() -> int:
            raise excinfo.value

        ctx = SimpleNamespace(
            worker_id=new_uuid(),
            deps=SimpleNamespace(
                settings=SimpleNamespace(sweep_drain_batches=2, sweep_interval=1.0),
                leading=lambda: True,
                liveness=_Liveness(),
            ),
        )
        clean = await _leader_sweeps._drain_bounded(  # pyright: ignore[reportPrivateUsage]  # Why: the drain is the leader's per-batch accounting site under test.
            ctx,
            asyncio.Event(),
            sweep_name="expired_locks",
            call=_failing_call,
            warn_event="sweep-drain-failed",
            warn_kind="sweep_drain_failed",
        )
        assert clean is False
        assert recorded == ["expired_locks"], (
            f"the leader did not record the sweep timeout: {recorded}"
        )
    finally:
        await pool.close()


async def test_an_idle_kill_by_the_operator_bound_is_the_deadline_family(
    fast_margin: None,
    pg_dsn: str,
) -> None:
    """When an operator session transaction_timeout fires, both active and idle kills report it."""
    from taskq.worker._leader_sweeps import _is_deadline_family

    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("SET transaction_timeout = '1s'")
        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(asyncpg.InterfaceError) as excinfo,
        ):
            async with bounded_batch_gucs(conn, statement_timeout_ms=500, statement_count=10):
                await asyncio.sleep(1.2)
                await _wait_until_closed(conn)
                await conn.fetchval("SELECT 1")
    finally:
        if not conn.is_closed():
            await conn.close()

    assert is_transaction_timeout(excinfo.value)
    assert _is_deadline_family(excinfo.value)
    [record] = [
        e
        for e in logs
        if e["event"] in {"batch-socket-lost-past-derived-bound", "batch-transaction-timeout"}
    ]
    assert record["derived_bound_armed"] is False
    assert record["existing_transaction_timeout_ms"] == 1_000

# ruff: noqa: S608  # Why: schema identifiers come from validated test fixtures; all values are $-bound.
"""Regression pins for caller-owned ``emit_batch(..., conn=...)`` safety contracts.

Each test pins a distinct contract that must hold on the caller-owned emit path:

1. Two concurrent units sharing one caller connection are refused with
   ``EmitTransactionError`` (no silent savepoint commit discarded by an outer rollback),
   including when the outer unit has made no TaskQ call yet — the transaction
   ownership seam records the opener at ``Transaction.start``, so "the inner unit
   emits first" is refused rather than silently released into the outer rollback.
2. ``_pool_cluster_identity`` caches its cluster proof against a live connected
   pool holder so a warmed pool dials once across multiple caller pages instead of
   re-dialing every page.
3. A caller page refused by the preliminary ``max_in_flight`` capacity check does
   not acquire and hold the run-wide admission lock across the caller's open
   transaction.
4. The caller path resolves every cast target type name from ``pg_catalog`` so a
   caller-controlled ``search_path`` cannot shadow it — proven end to end under
   an incompatible composite-type decoy in
   ``tests/test_wf_caller_path_type_name_qualification.py``.
5. The ownership seam that makes (1) order-independent is pinned on its own terms:
   installed once (never stacked), transparent to plain asyncpg transactions, and
   recording nothing for a savepoint or an unreadable target.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import weakref
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import EmitBackpressure, EmitTransactionError
from taskq.workflows._emit import emit_batch, verify_caller_transaction
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

_LEASE = timedelta(seconds=90)

_ADMISSION_LOCK_FREE_SQL = (
    "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtext($1::pg_catalog.text))"
)


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


async def _children_count(conn: asyncpg.Connection, schema: str, source_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE parent_id = $1 AND step_key = 'screen'",
            source_id,
        )
    )


async def _cursor_doc(conn: asyncpg.Connection, schema: str, source_id: JobId) -> Any:
    raw = await conn.fetchval(
        f"SELECT metadata->'emit_cursor' FROM \"{schema}\".jobs WHERE id = $1",
        source_id,
    )
    return None if raw is None else (json.loads(raw) if isinstance(raw, str) else raw)


async def _stage_names(conn: asyncpg.Connection, schema: str) -> list[str]:
    rows = await conn.fetch(f'SELECT name FROM "{schema}".queues ORDER BY name')
    return [str(row["name"]) for row in rows]


@pytest.mark.integration
async def test_concurrent_units_sharing_one_caller_connection_are_refused(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A second task reusing an active caller-transaction connection must be
    refused with ``EmitTransactionError`` instead of silently succeeding on a
    savepoint that the outer unit's rollback then discards."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    a_emitted = asyncio.Event()
    b_done = asyncio.Event()

    class _OuterRollbackError(Exception):
        pass

    caller = await wf_pool.acquire()
    try:

        async def unit_a() -> str:
            try:
                async with caller.transaction():
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=page_children([0], flow_id),
                        cursor={"page": 0},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
                    a_emitted.set()
                    await asyncio.wait_for(b_done.wait(), timeout=10.0)
                    raise _OuterRollbackError
            except _OuterRollbackError:
                return "rolled_back"

        async def unit_b() -> str:
            await a_emitted.wait()
            try:
                async with caller.transaction():
                    await caller.execute(
                        f'INSERT INTO "{wf_schema}".queues (name) VALUES ($1)',
                        "stage-shared-conn",
                    )
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=page_children([1], flow_id),
                        cursor={"page": 1},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
                return "committed"
            finally:
                b_done.set()

        outcome_a, outcome_b = await asyncio.gather(unit_a(), unit_b(), return_exceptions=True)
    finally:
        await wf_pool.release(caller)

    assert outcome_a == "rolled_back", outcome_a
    assert isinstance(outcome_b, EmitTransactionError), (
        f"unit B must fail with EmitTransactionError when sharing unit A's caller "
        f"connection; got {outcome_b!r} while outer rollback left "
        f"children={await _children_count(wf_conn, wf_schema, source_id)}, "
        f"cursor={await _cursor_doc(wf_conn, wf_schema, source_id)!r}, "
        f"stages={await _stage_names(wf_conn, wf_schema)!r}"
    )


@pytest.mark.integration
async def test_a_connection_shared_before_the_first_emit_is_refused(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The outer unit's application write must not make its ownership invisible.

    The outer task opens the asyncpg transaction and writes application state,
    but has not called TaskQ yet when a second task nests a savepoint and emits.
    The second unit must still be refused: otherwise its successful return is
    only a savepoint release, and the outer rollback silently discards it.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    outer_started = asyncio.Event()
    inner_done = asyncio.Event()

    class _OuterRollbackError(Exception):
        pass

    caller = await wf_pool.acquire()
    try:

        async def outer_unit() -> str:
            try:
                async with caller.transaction():
                    await caller.execute(
                        f'INSERT INTO "{wf_schema}".queues (name) VALUES ($1)',
                        "stage-outer-before-emit",
                    )
                    outer_started.set()
                    await asyncio.wait_for(inner_done.wait(), timeout=10.0)
                    raise _OuterRollbackError
            except _OuterRollbackError:
                return "rolled_back"

        async def inner_unit() -> str:
            await outer_started.wait()
            try:
                async with caller.transaction():
                    await caller.execute(
                        f'INSERT INTO "{wf_schema}".queues (name) VALUES ($1)',
                        "stage-inner-before-emit",
                    )
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=page_children([0], flow_id),
                        cursor={"page": 0},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
                return "committed"
            finally:
                inner_done.set()

        outcome_a, outcome_b = await asyncio.gather(
            outer_unit(), inner_unit(), return_exceptions=True
        )
    finally:
        await wf_pool.release(caller)

    assert outcome_a == "rolled_back", outcome_a
    assert isinstance(outcome_b, EmitTransactionError), (
        "the inner unit reported success on the outer unit's connection before "
        "the outer unit had made a TaskQ call; its savepoint release was then "
        f"discarded by the outer rollback: {outcome_b!r}; "
        f"children={await _children_count(wf_conn, wf_schema, source_id)}, "
        f"stages={await _stage_names(wf_conn, wf_schema)!r}"
    )


@pytest.mark.integration
async def test_unrelated_transaction_history_does_not_make_a_sibling_the_owner(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A sibling's unrelated transaction count must not prove ancestry.

    The sibling is created before the caller transaction, then advances its
    own copied context through two transactions on another connection. Its
    counter is consequently higher than the caller's when it nests a
    savepoint. That unrelated history must not authorise an emit the outer
    unit's rollback will discard.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    sibling_warmed = asyncio.Event()
    outer_started = asyncio.Event()
    inner_done = asyncio.Event()

    class _OuterRollbackError(Exception):
        pass

    caller = await wf_pool.acquire()
    unrelated = await wf_pool.acquire()
    try:

        async def outer_unit() -> str:
            await sibling_warmed.wait()
            try:
                async with caller.transaction():
                    await caller.execute(
                        f'INSERT INTO "{wf_schema}".queues (name) VALUES ($1)',
                        "stage-counter-outer",
                    )
                    outer_started.set()
                    await asyncio.wait_for(inner_done.wait(), timeout=10.0)
                    raise _OuterRollbackError
            except _OuterRollbackError:
                return "rolled_back"

        async def sibling_unit() -> str:
            for value in range(2):
                async with unrelated.transaction():
                    await unrelated.execute("SELECT $1::int", value)
            sibling_warmed.set()
            await outer_started.wait()
            try:
                async with caller.transaction():
                    await caller.execute(
                        f'INSERT INTO "{wf_schema}".queues (name) VALUES ($1)',
                        "stage-counter-sibling",
                    )
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=page_children([0], flow_id),
                        cursor={"page": 0},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
                return "committed"
            finally:
                inner_done.set()

        outcome_a, outcome_b = await asyncio.gather(
            outer_unit(), sibling_unit(), return_exceptions=True
        )
    finally:
        await wf_pool.release(unrelated)
        await wf_pool.release(caller)

    assert outcome_a == "rolled_back", outcome_a
    assert isinstance(outcome_b, EmitTransactionError), (
        "a sibling with a higher counter from unrelated transactions was "
        f"admitted and its savepoint release was discarded: {outcome_b!r}; "
        f"children={await _children_count(wf_conn, wf_schema, source_id)}, "
        f"stages={await _stage_names(wf_conn, wf_schema)!r}"
    )


@pytest.mark.integration
async def test_an_unrelated_connection_does_not_steal_the_callers_context(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """One task may use another connection between pages of its own unit.

    Ownership is per physical connection. Opening an unrelated transaction
    must not replace the caller transaction's inherited identity or refuse
    the next page of an otherwise ordinary single-task multi-page flow.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    caller = await wf_pool.acquire()
    unrelated = await wf_pool.acquire()
    try:
        async with caller.transaction():
            for page in (0, 1):
                if page:
                    async with unrelated.transaction():
                        await unrelated.fetchval("SELECT 1")
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=page_children([page], flow_id),
                    cursor={"page": page},
                    conn=caller,
                    claim_lease=_LEASE,
                )
    finally:
        await wf_pool.release(unrelated)
        await wf_pool.release(caller)

    assert await _children_count(wf_conn, wf_schema, source_id) == 2
    assert await _cursor_doc(wf_conn, wf_schema, source_id) == {"page": 1}


@pytest.mark.integration
async def test_cluster_identity_cache_reuses_warm_pool_holder_across_pages(
    module_pg_schema: Any,
    wf_schema: str,
    wf_sql: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A warmed pool whose holder 0 is cold must cache its cluster identity
    against a live connected holder so two caller pages perform one cold dial
    rather than one dial per page."""
    pool = await asyncpg.create_pool(module_pg_schema.pg_dsn, min_size=0, init_size=1, max_size=5)
    real_connect = asyncpg.connection.connect
    dials: list[tuple[Any, ...]] = []

    async def counting_connect(*args: Any, **kwargs: Any) -> Any:
        dials.append(args)
        return await real_connect(*args, **kwargs)

    try:
        async with pool.acquire() as warm:
            await warm.fetchval("SELECT 1")
        connected = [i for i, holder in enumerate(pool._holders) if holder._con is not None]
        assert connected, "expected at least one connected holder after warming the pool"
        assert 0 not in connected, f"expected holder 0 to stay cold; connected={connected}"

        monkeypatch.setattr(asyncpg.connection, "connect", counting_connect)
        pool._connect = counting_connect

        admin_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        caller = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            flow_id, source_id, worker, attempt, epoch = await _claimed_source(
                admin_conn, wf_schema, wf_sql
            )
            for page in (0, 1):
                async with caller.transaction():
                    await emit_batch(
                        pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=page_children([page], flow_id),
                        cursor={"page": page},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
        finally:
            await caller.close()
            await admin_conn.close()
    finally:
        await pool.close()

    assert len(dials) == 1, (
        f"expected exactly 1 cold identity dial across 2 caller pages on a warm pool; "
        f"got {len(dials)} dials"
    )


@pytest.mark.integration
async def test_capacity_refused_caller_page_does_not_hold_admission_lock(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """When the preliminary read-only capacity check already shows a caller page
    cannot fit, ``emit_batch`` must raise ``EmitBackpressure`` without taking
    the run-wide admission lock."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await emit_batch(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        source_id=source_id,
        worker_id=worker,
        attempt=attempt,
        claim_epoch=epoch,
        children=page_children([0, 1], flow_id),
        cursor={"page": 0},
        max_in_flight=2,
    )

    caller = await asyncpg.connect(wf_pool._connect_args[0])
    tx = caller.transaction()
    await tx.start()
    try:
        with pytest.raises(EmitBackpressure):
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=page_children([2, 3], flow_id),
                cursor={"page": 1},
                max_in_flight=2,
                conn=caller,
                claim_lease=_LEASE,
            )
        assert await caller.fetchval("SELECT 1") == 1
        lock_free = await wf_pool.fetchval(_ADMISSION_LOCK_FREE_SQL, str(flow_id))
    finally:
        if caller.is_in_transaction():
            await tx.rollback()
        await caller.close()

    assert lock_free is True, (
        "a caller page refused by the preliminary capacity check still acquired and "
        "held the run-wide admission lock on the caller's open transaction"
    )


@pytest.mark.integration
async def test_the_caller_ownership_state_does_not_retain_the_connection(
    wf_pool: asyncpg.Pool,
) -> None:
    """The per-connection ownership state must hold no strong reference back to
    the connection it keys.

    ``asyncpg.Transaction`` keeps a strong back-reference to its connection, so
    a state entry storing the transaction object would close a reference cycle
    through the weak key and keep every one-shot caller connection alive for
    the life of the process."""
    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: a one-shot caller connection on the pool's own target.
    reference = weakref.ref(caller)
    try:
        async with caller.transaction():
            await verify_caller_transaction(caller, wf_pool)
    finally:
        await caller.close()
    del caller
    gc.collect()

    assert reference() is None, (
        "a closed one-shot caller connection is still strongly reachable — the "
        "caller-ownership state retained its transaction or its task"
    )


@pytest.mark.integration
async def test_the_transaction_ownership_hook_is_idempotent_and_transparent(
    wf_pool: asyncpg.Pool,
) -> None:
    """The ownership seam wraps asyncpg once and changes nothing else.

    ``_emit`` installs the hook on import so an outer unit that opens its
    transaction before any TaskQ call is still recorded. That is a write to a
    third-party class, so it carries two obligations beyond the refusal it
    buys: installing again must not stack a second wrapper (every transaction
    would then pay for — and pin — two), and a transaction that never touches
    the caller door must behave exactly as asyncpg's own (commit persists,
    nested savepoint release/rollback still scoped by its outer block).
    """
    import asyncpg.transaction as _apg_transaction

    from taskq.workflows import _emit

    before = _apg_transaction.Transaction.start
    assert _emit.install_caller_ownership_hook() is True
    assert _emit.install_caller_ownership_hook() is True
    assert _apg_transaction.Transaction.start is before, (
        "a second install stacked another wrapper on Transaction.start"
    )
    assert getattr(before, "_taskq_caller_ownership_hook", False) is True

    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: a one-shot connection, as the documented caller flow uses.
    try:
        # A plain transaction with no TaskQ involvement: commit persists.
        async with caller.transaction():
            await caller.execute("CREATE TEMP TABLE hook_commit (v int) ON COMMIT PRESERVE ROWS")
            await caller.execute("INSERT INTO hook_commit VALUES (1)")

        # A nested savepoint still rolls back only its own block.
        async with caller.transaction():
            await caller.execute("INSERT INTO hook_commit VALUES (2)")
            with pytest.raises(RuntimeError):
                async with caller.transaction():
                    await caller.execute("INSERT INTO hook_commit VALUES (3)")
                    raise RuntimeError("inner block fails")
        rows = [int(row[0]) for row in await caller.fetch("SELECT v FROM hook_commit ORDER BY v")]
        assert rows == [1, 2], rows
    finally:
        await caller.close()


def test_the_ownership_hook_records_only_top_level_transactions() -> None:
    """A savepoint records nothing, and an unreadable target never escapes.

    A nested ``transaction()`` is a savepoint of a transaction the hook already
    recorded; recording it would rebind the connection to whichever task
    happened to open a savepoint, and the outer unit's rollback would then be
    attributed to the wrong owner. The recorder is also the one place
    positioned to raise INSIDE asyncpg's already-started transaction, so an
    object it cannot read must be ignored rather than propagated into the
    caller's ``async with``.
    """
    from taskq.workflows import _emit

    # A real ``asyncpg.Connection`` (so the recorder's own type gate passes)
    # built without a protocol, which is all the recorder touches.
    fake_conn = object.__new__(asyncpg.Connection)
    fake_conn._aborted = True  # pyright: ignore[reportPrivateUsage]  # Why: keeps asyncpg's ``__del__`` quiet for a protocol-less instance.
    ancestry_before = _emit._transaction_context()  # pyright: ignore[reportPrivateUsage]  # Why: the context snapshot this pin drives and must restore.

    class _TopLevel:
        _nested = False

    class _Nested:
        _nested = True

    class _Unreadable:
        @property
        def _nested(self) -> bool:
            raise AttributeError("no nesting flag here")

    top_level = _TopLevel()
    top_level._connection = fake_conn  # pyright: ignore[reportAttributeAccessIssue]  # Why: the recorder's private read, spelled explicitly in the double.
    nested = _Nested()
    nested._connection = fake_conn  # pyright: ignore[reportAttributeAccessIssue]  # Why: same.
    try:
        _emit._record_top_level_transaction(top_level)  # pyright: ignore[reportPrivateUsage]  # Why: the recorder is the unit under pin.
        state = _emit._CALLER_CONN_STATE[fake_conn]  # pyright: ignore[reportPrivateUsage]  # Why: the ledger the recorder writes.
        assert state.xact_serial == 1
        assert state.bound == (1, id(top_level))
        assert state.consumer_task is None, "opening a transaction consumed it"
        assert state.opener_seq == _emit._transaction_context().get(fake_conn), (
            "the opening context must carry the exact identity the door compares against"
        )
        assert state.opener_seq != ancestry_before.get(fake_conn), (
            "a new transaction reused its parent's identity"
        )

        _emit._record_top_level_transaction(nested)  # pyright: ignore[reportPrivateUsage]  # Why: the savepoint case under pin.
        _emit._record_top_level_transaction(_Unreadable())  # pyright: ignore[reportPrivateUsage]  # Why: the malformed-target case under pin.
        assert (
            _emit._CALLER_CONN_STATE[  # pyright: ignore[reportPrivateUsage]  # Why: unchanged proves neither call recorded.
                fake_conn
            ].xact_serial
            == 1
        ), "a savepoint or an unreadable target stole the transaction's binding"
        assert _emit._transaction_context().get(fake_conn) == state.opener_seq
    finally:
        _emit._TX_ANCESTRY.set(ancestry_before)  # pyright: ignore[reportPrivateUsage]  # Why: restore the context snapshot this pin advanced.


@pytest.mark.integration
async def test_the_door_discriminates_a_child_of_the_unit_from_a_sibling(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """Inside ONE caller transaction, three roles meet three rules.

    asyncpg gives every task inside a transaction the same ``_top_xact``, so
    only the ownership seam can tell them apart, and each rule is asserted in
    the SAME transaction: proving them in separate tests would let a cheap
    over-refusal ("any task but the opener") pass the sibling pin while a
    cheap under-refusal ("only overlapping calls") passes the child pin.

    * a task the unit SPAWNS, first use: part of the unit, admitted (the
      documented "open the transaction, hand the connection to a worker"
      shape);
    * a second such task: refused — the transaction has its one consumer, and
      a sequential handoff is two units whose savepoints the unit's rollback
      would discard. The consumer reference is weak, so this also pins that a
      FINISHED consumer still refuses (a collected task must never read as
      "unowned");
    * a task created BEFORE the transaction opened: refused outright — it never
      inherited the unit's context, so its emit is the savepoint-into-another-
      unit loss this door exists to prevent.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)

    caller = await wf_pool.acquire()

    def _arguments(index: int) -> dict[str, Any]:
        return {
            "flow_id": flow_id,
            "source_id": source_id,
            "worker_id": worker,
            "attempt": attempt,
            "claim_epoch": epoch,
            "children": page_children([index], flow_id),
            "cursor": {"page": index},
            "conn": caller,
            "claim_lease": _LEASE,
        }

    go = asyncio.Event()

    async def sibling() -> None:
        await go.wait()
        async with caller.transaction():
            await emit_batch(wf_pool, wf_sql, **_arguments(2))

    sibling_task = asyncio.create_task(sibling())
    try:
        async with caller.transaction():
            # (1) spawned inside the unit, first use: admitted.
            await asyncio.create_task(emit_batch(wf_pool, wf_sql, **_arguments(0)))

            # (2) spawned inside the unit, second use: one consumer only.
            with pytest.raises(EmitTransactionError):
                await asyncio.create_task(emit_batch(wf_pool, wf_sql, **_arguments(1)))

            # (3) created before the transaction: refused.
            go.set()
            with pytest.raises(EmitTransactionError):
                await asyncio.wait_for(sibling_task, timeout=10.0)
    finally:
        if not sibling_task.done():
            sibling_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, EmitTransactionError):
                await sibling_task
        await wf_pool.release(caller)

    assert await _children_count(wf_conn, wf_schema, source_id) == 1, (
        "a refused task left children behind (only the unit's own page must exist)"
    )

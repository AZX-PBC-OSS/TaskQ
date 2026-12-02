# ruff: noqa: S608  # Why: schema identifiers come from validated test fixtures; all values are $-bound.
"""Regression pins for caller-owned ``emit_batch(..., conn=...)`` safety contracts.

Each test pins a distinct contract that must hold on the caller-owned emit path:

1. Two concurrent units sharing one caller connection are refused with
   ``EmitTransactionError`` (no silent savepoint commit discarded by an outer
   rollback), and a transaction opened outside asyncpg (raw ``BEGIN``) is
   refused deterministically up front rather than surfacing as an infra
   ``InterfaceError``.
2. ``_pool_cluster_identity`` caches its cluster proof against a live connected
   pool holder so a warmed pool dials once across multiple caller pages instead of
   re-dialing every page.
3. An accepted caller page holds the run-wide admission lock until commit, while
   a caller page refused by the preliminary ``max_in_flight`` capacity check
   never takes or holds that lock.
4. The caller path resolves every cast target type name from ``pg_catalog`` so a
   caller-controlled ``search_path`` cannot shadow it — proven end to end under
   an incompatible composite-type decoy in
   ``tests/test_wf_caller_path_type_name_qualification.py``.
5. Importing ``taskq.workflows._emit`` never monkey-patches
   ``asyncpg.transaction.Transaction.start``, and the per-connection ownership
   state holds no strong reference back to one-shot caller connections.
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
from taskq.workflows.api._runner_ladder import is_infra_fault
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
async def test_a_manually_started_caller_transaction_is_a_deterministic_refusal(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A transaction opened with raw SQL ``BEGIN`` must be refused up front as
    ``EmitTransactionError`` rather than escaping at savepoint creation as an
    infra-classified ``asyncpg.InterfaceError``."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    await wf_conn.execute("BEGIN")
    try:
        with pytest.raises(BaseException) as caught:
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
                conn=wf_conn,
                claim_lease=_LEASE,
            )
    finally:
        await wf_conn.execute("ROLLBACK")

    raised = caught.value
    assert isinstance(raised, EmitTransactionError), (
        "a transaction started outside asyncpg reached the savepoint and "
        f"escaped as {type(raised).__name__}: {raised} "
        f"(routes to reclaim as an infra fault: {is_infra_fault(raised)})"
    )


@pytest.mark.integration
async def test_a_caller_owned_page_holds_the_runs_admission_lock_until_commit(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The engine-owned page releases the flow lock at the page; a caller-owned
    page keeps it until the caller's ``COMMIT``, so a second emitter in the same
    run blocks for the whole caller transaction."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)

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
        max_in_flight=8,
    )
    assert await wf_conn.fetchval(_ADMISSION_LOCK_FREE_SQL, str(flow_id)) is True, (
        "the engine-owned page left the run's admission lock held after the page"
    )

    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: needs a second physical connection on the same target.
    other = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]
    tx = caller.transaction()
    await tx.start()
    second_emit: asyncio.Task[Any] | None = None
    try:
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
            max_in_flight=8,
            conn=caller,
            claim_lease=_LEASE,
        )
        free_while_open = await other.fetchval(_ADMISSION_LOCK_FREE_SQL, str(flow_id))

        second_tx = other.transaction()
        await second_tx.start()
        second_emit = asyncio.create_task(
            emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=page_children([2], flow_id),
                cursor={"page": 2},
                max_in_flight=8,
                conn=other,
                claim_lease=_LEASE,
            )
        )
        done, _pending = await asyncio.wait({second_emit}, timeout=1.0)
        assert not done, (
            "a second unit of work in the same run completed while the caller's "
            "transaction was open — the admission lock is not held to COMMIT"
        )
        await tx.commit()
        await asyncio.wait_for(second_emit, timeout=20.0)
        await second_tx.commit()
    finally:
        if second_emit is not None and not second_emit.done():
            second_emit.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await second_emit
        if caller.is_in_transaction():
            await tx.rollback()
        await caller.close()
        await other.close()

    assert free_while_open is False, (
        "the caller-owned page released the run's admission lock when its "
        "savepoint ended; the flow-wide lock is held only to the caller's COMMIT"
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


def test_importing_emit_does_not_monkey_patch_asyncpg_transaction_start() -> None:
    """Importing ``taskq.workflows._emit`` must never mutate asyncpg globally."""
    import asyncpg.transaction as _apg_transaction

    assert _apg_transaction.Transaction.start.__module__ == "asyncpg.transaction"


@pytest.mark.integration
async def test_the_door_binds_an_open_transaction_to_a_single_consuming_task(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """Inside ONE caller transaction, once a task consumes the transaction,
    every subsequent task is refused — even after the first consumer finishes.

    * first task using the open transaction: binds it and commits its page;
    * a second spawned task after the first finishes: refused — the weak
      consumer reference is dead and must read as "already consumed by another
      task", never as "unowned";
    * a concurrent sibling task nesting a savepoint on the same connection:
      refused with ``EmitTransactionError``.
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

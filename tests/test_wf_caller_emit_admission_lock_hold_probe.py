"""Admission-lock lifetime pins for caller-owned ``emit_batch(..., conn=...)``.

A caller-owned page acquires ``wsql.emit_admission_lock``
(``pg_advisory_xact_lock(hashtext(<flow_id>))``) on the caller's connection
only after the preliminary capacity and reservation-width checks pass:

* a capacity-refused page never takes or holds the admission lock;
* an accepted page holds the transaction-scoped lock until the caller commits
  or rolls back.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows._emit import emit_batch
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source, page_children

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)

#: The exact key ``EMIT_ADMISSION_LOCK_SQL`` hashes, asked non-blockingly so a
#: `True` answer means "nobody holds the run's admission lock right now".
_ADMISSION_LOCK_FREE_SQL = (
    "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtext($1::text))"
)


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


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

    # Control: the engine-owned page's lock is gone the moment emit_batch returns.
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

    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: the probe needs a second physical connection on the same target.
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
        # The page is written and its SAVEPOINT released; the caller's
        # transaction is still open.
        free_while_open = await other.fetchval(_ADMISSION_LOCK_FREE_SQL, str(flow_id))

        # Another unit of work in the SAME run — a second chain_source body, or
        # the drain that promotes parked waiters — cannot proceed until this
        # caller commits.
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
        done, _pending = await asyncio.wait({second_emit}, timeout=2.0)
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
        if caller.is_in_transaction():
            await tx.rollback()
        await caller.close()
        await other.close()

    assert free_while_open is False, (
        "the caller-owned page released the run's admission lock when its "
        "savepoint ended; the flow-wide lock is held only to the caller's COMMIT"
    )


async def test_a_refused_caller_page_does_not_hold_the_runs_admission_lock(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A caller page the capacity bound refuses writes nothing — and must not
    take the run's admission lock: it is transaction-scoped, so a page known
    not to fit would otherwise block every other emitter of the run until the
    caller commits or rolls back."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    # Fill the run's whole bound with an engine-owned page.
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

    caller = await asyncpg.connect(wf_pool._connect_args[0])  # pyright: ignore[reportPrivateUsage]  # Why: a second physical connection on the same target.
    tx = caller.transaction()
    await tx.start()
    try:
        from taskq.workflows import EmitBackpressure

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
        usable = await caller.fetchval("SELECT 1")
        free_after_refusal = await wf_pool.fetchval(_ADMISSION_LOCK_FREE_SQL, str(flow_id))
    finally:
        if caller.is_in_transaction():
            await tx.rollback()
        await caller.close()

    assert usable == 1
    assert free_after_refusal is True, (
        "a caller page refused by the capacity bound still took and held the "
        "run's admission lock, which it cannot release until the caller commits"
    )

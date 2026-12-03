# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Pins for the ``conn=`` door's OWNERSHIP refusals.

The caller-owned emit's whole safety argument rests on two refusals that had no
test of their own:

* :func:`taskq.workflows._emit.caller_conn_guard` — exactly one unit of work at
  a time on one physical connection (the guard spans the whole page, including
  a page that fails);
* :func:`taskq.workflows._emit._bind_caller_owner` — exactly one *task* per open
  caller transaction, because a second task's ``conn.transaction()`` is a
  ``SAVEPOINT`` whose "commit" the first task's rollback discards without an
  error.

Each pin asserts observable state (rows written / rows not written), never the
guard's internal flag, so a behaviour-preserving rewrite of the mechanism keeps
them green.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import EmitTransactionError
from taskq.workflows._emit import EMIT_CURSOR_KEY, MapIndexExhaustedError, emit_batch
from taskq.workflows._types import EmitChild
from tests._wf_fixtures import seed_flow
from tests.test_wf_emit_tx_pins import claim_source, make_source

pytestmark = pytest.mark.integration

_LEASE = timedelta(seconds=90)


def _page(page: list[int], flow_id: JobId) -> list[EmitChild]:
    return [
        EmitChild(
            step_key="screen",
            actor="wf",
            queue="default",
            payload={"application": {"record": index}},
            trace_id=f"record-{index}",
            map_index=index,
        )
        for index in page
    ]


async def _claimed_source(
    conn: asyncpg.Connection, schema: str, wsql: Any
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    source_id = await make_source(conn, schema, flow_id, wsql)
    worker, attempt, epoch = await claim_source(conn, schema, source_id, claim_lease=_LEASE)
    return flow_id, source_id, worker, attempt, epoch


async def _emitted_children(conn: asyncpg.Connection, schema: str, source_id: JobId) -> int:
    return int(
        await conn.fetchval(
            f"SELECT count(*) FROM \"{schema}\".jobs WHERE parent_id = $1 AND step_key = 'screen'",
            source_id,
        )
    )


async def _cursor(conn: asyncpg.Connection, schema: str, source_id: JobId) -> Any:
    raw = await conn.fetchval(
        f"SELECT metadata->'{EMIT_CURSOR_KEY}' FROM \"{schema}\".jobs WHERE id = $1",
        source_id,
    )
    return None if raw is None else json.loads(raw)


async def test_an_overlapping_caller_emit_on_one_connection_is_refused(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A second ``conn=`` page on a connection already carrying one is refused
    before it issues a statement, and the first page still commits whole."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold_after_children(window: str, _conn: Any) -> None:
        """Park the first page mid-transaction (the overlap the guard must see)."""
        if window == "emit:1":
            started.set()
            await release.wait()

    async with wf_pool.acquire() as caller:
        async with caller.transaction():
            first = asyncio.create_task(
                emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    conn=caller,
                    claim_lease=_LEASE,
                    _window_hook=hold_after_children,
                )
            )
            await asyncio.wait_for(started.wait(), timeout=20.0)
            try:
                with pytest.raises(EmitTransactionError) as refused:
                    await emit_batch(
                        wf_pool,
                        wf_sql,
                        flow_id=flow_id,
                        source_id=source_id,
                        worker_id=worker,
                        attempt=attempt,
                        claim_epoch=epoch,
                        children=_page([1], flow_id),
                        cursor={"page": 1},
                        conn=caller,
                        claim_lease=_LEASE,
                    )
            finally:
                release.set()
            emitted = await first
            assert "another caller-owned call" in str(refused.value)
            assert len(emitted) == 1
            # The refused page wrote nothing; the admitted one wrote its page.
            assert await _emitted_children(caller, wf_schema, source_id) == 1
            assert await _cursor(caller, wf_schema, source_id) == {"page": 0}

        assert await _emitted_children(wf_conn, wf_schema, source_id) == 1
        assert await _cursor(wf_conn, wf_schema, source_id) == {"page": 0}


async def test_a_second_task_cannot_reuse_an_open_caller_transaction(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A second task emitting through a transaction another task already used is
    refused: its page would be a SAVEPOINT the other task's rollback discards."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)

    async with wf_pool.acquire() as caller:
        async with caller.transaction():
            await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )

            async def emit_from_a_sibling_task() -> Any:
                return await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([1], flow_id),
                    cursor={"page": 1},
                    conn=caller,
                    claim_lease=_LEASE,
                )

            sibling = asyncio.create_task(emit_from_a_sibling_task())
            done = await asyncio.wait_for(
                asyncio.gather(sibling, return_exceptions=True), timeout=20.0
            )
            assert isinstance(done[0], EmitTransactionError), done[0]
            assert "another task's open transaction" in str(done[0])
            # Nothing of the refused page landed, and the first page is intact.
            assert await _emitted_children(caller, wf_schema, source_id) == 1
            assert await _cursor(caller, wf_schema, source_id) == {"page": 0}

        assert await _emitted_children(wf_conn, wf_schema, source_id) == 1


async def test_a_refused_caller_page_releases_the_connection_ownership_guard(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """A page that fails inside the guard must not leave the connection marked
    in-flight: the caller's own retry on the same connection is admitted."""
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    # A poisoned identity is refused WHOLE (before any write) on the caller door.
    poison = _page([0], flow_id)
    poison.append(
        EmitChild(
            step_key="screen",
            actor="wf",
            queue="default",
            payload={"application": {"record": 2**63}},
            trace_id="record-oversized",
            map_index=2**63,
        )
    )

    async with wf_pool.acquire() as caller:
        async with caller.transaction():
            with pytest.raises(MapIndexExhaustedError) as refused_poison:
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=poison,
                    cursor={"page": 0},
                    conn=caller,
                    claim_lease=_LEASE,
                )
            assert "WHOLE page was refused" in str(refused_poison.value)
            # The guard was released on the failure path: this retry is admitted
            # rather than refused as "already carrying another caller-owned call".
            emitted = await emit_batch(
                wf_pool,
                wf_sql,
                flow_id=flow_id,
                source_id=source_id,
                worker_id=worker,
                attempt=attempt,
                claim_epoch=epoch,
                children=_page([0], flow_id),
                cursor={"page": 0},
                conn=caller,
                claim_lease=_LEASE,
            )
            assert len(emitted) == 1

        assert await _emitted_children(wf_conn, wf_schema, source_id) == 1


async def test_the_first_emitting_task_is_bound_even_when_another_task_opened_the_transaction(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    wf_sql: Any,
) -> None:
    """The binding discriminates on the FIRST EMITTER, not on who opened the
    transaction.

    ``docs/api-reference/workflows.md`` states the door "records who opens each
    top-level transaction (it observes asyncpg's transaction start, so the
    opener is known even before the first TaskQ call)" and that "a sibling task
    created before the transaction opened" is refused. No such observation
    exists: this pin records the rule the code actually implements — a task
    that did not open the transaction is ADMITTED as first emitter, and the
    opener is then refused.
    """
    flow_id, source_id, worker, attempt, epoch = await _claimed_source(wf_conn, wf_schema, wf_sql)
    emitted_first: list[Any] = []
    opener_refusal: list[BaseException] = []

    async with wf_pool.acquire() as caller:

        async def sibling_unit() -> None:
            """A task that did NOT open the transaction, emitting first."""
            emitted_first.append(
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([0], flow_id),
                    cursor={"page": 0},
                    conn=caller,
                    claim_lease=_LEASE,
                )
            )

        async with caller.transaction():
            # The opener hands the connection to a task it created inside the
            # transaction (the documented "caller opens, worker task uses"
            # shape) and does no connection work of its own meanwhile: one
            # asyncpg connection is single-task.
            sibling = asyncio.create_task(sibling_unit())
            await sibling
            try:
                await emit_batch(
                    wf_pool,
                    wf_sql,
                    flow_id=flow_id,
                    source_id=source_id,
                    worker_id=worker,
                    attempt=attempt,
                    claim_epoch=epoch,
                    children=_page([1], flow_id),
                    cursor={"page": 1},
                    conn=caller,
                    claim_lease=_LEASE,
                )
            except EmitTransactionError as exc:
                opener_refusal.append(exc)
            assert emitted_first and len(emitted_first[0]) == 1
            assert opener_refusal, (
                "the opener task was admitted too — two tasks share one transaction"
            )
            assert "another task's open transaction" in str(opener_refusal[0])

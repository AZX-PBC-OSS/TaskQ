# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier (the conftest's hashed per-module schema), never user input; every value is $-bound.
"""Do the changed Postgres statements hold their claimed *statement*
properties when executed against a real migrated schema?

Three properties the change asserts in prose are checked here as SQL:

1. ``LOOP_EXHAUST_SQL`` / ``LOOP_EXHAUST_BATCH_SQL`` take the run root's
   ``FOR UPDATE`` **before** the loop node row, so an operator cancel (root,
   then nodes) cannot form a root-vs-node deadlock with the exhaust. The
   discriminator is behavioural: while session A holds the root, B's exhaust
   must block *without* holding the node, so A's node cascade still completes.
   If the exhaust took the node first, A's cascade and B's root wait form the
   cycle and PostgreSQL raises ``deadlock detected``.

2. The exhaust's ``AND NOT (SELECT cancelled FROM root_state)`` guard reads the
   root's status *after* the lock wait resolves (``FOR UPDATE`` under READ
   COMMITTED re-reads the winner's committed row), so a cancel that committed
   while the exhaust waited suppresses the failure write and answers
   ``cancelled`` instead.

3. The changed statements still parse, bind and project what their callers
   read: ``CANCEL_ROOT``/``CANCEL_NODES`` ($2/$3 record bind, the
   ``locked_by_worker`` wake-up column), ``POLL_CANCEL_FLAGS_SQL`` and
   ``READ_CANCEL_RECORD_SQL`` (the shared ``_CANCEL_RECORD_COLUMNS``
   projection), and ``CANCELLED_CLAIM_CANDIDATES_SQL``'s three binds.
"""

from __future__ import annotations

import asyncio
import json

import asyncpg
import pytest

from taskq._ids import new_uuid

pytestmark = pytest.mark.integration


async def _seed_root(conn: asyncpg.Connection, schema: str, *, status: str = "running") -> object:
    flow_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', $2, '__flow__', "
        "$3::jsonb)",
        flow_id,
        status,
        json.dumps({"flow_id": str(flow_id), "kind": "loop"}),
    )
    return flow_id


async def _seed_loop_node(
    conn: asyncpg.Connection, schema: str, flow_id: object, *, worker_id: object, step_key: str
) -> object:
    loop_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, locked_by_worker, "
        "attempt, claim_epoch, deps_pending, lock_expires_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', $2, $3::jsonb, "
        "$4, $5, 1, 1, 0, now() + interval '90 seconds')",
        loop_id,
        step_key,
        json.dumps(
            {
                "flow_id": str(flow_id),
                "kind": "loop",
                "iteration": 3,
                "max_iterations": 100,
                "carry": {"acc": 3},
            }
        ),
        str(flow_id),
        worker_id,
    )
    return loop_id


def _cancel_record() -> str:
    from taskq.workflows._types import _jsonb

    return _jsonb(
        {
            "wf_cancel": {
                "reason": "operator asked",
                "principal": "user:probe",
            }
        }
    )


async def _exhaust(conn: asyncpg.Connection, schema: str, loop_id: object, worker_id: object):
    from taskq.workflows.api._sql_loop import LOOP_EXHAUST_SQL, render_loop_sql

    return await conn.fetchrow(
        render_loop_sql(LOOP_EXHAUST_SQL, schema),
        loop_id,
        "IterationLimitExhausted",
        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
        "the driver's wall",
        worker_id,
        1,
        1,
        "counter",
        None,
    )


async def test_exhaust_takes_the_root_before_the_loop_node(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The root is the arbitration point: while an operator cancel holds the
    root lock, the exhaust waits there and does NOT hold the loop node, so the
    cancel's node cascade completes. A node-first exhaust deadlocks instead."""
    from taskq.workflows.api._sql_runner import (
        CANCEL_NODES_SQL_TEMPLATE,
        CANCEL_ROOT_SQL_TEMPLATE,
        render_sql,
    )

    worker_id = new_uuid()
    flow_id = await _seed_root(wf_conn, wf_schema)
    loop_id = await _seed_loop_node(
        wf_conn, wf_schema, flow_id, worker_id=worker_id, step_key="counter"
    )
    record = _cancel_record()

    conn_a = await wf_pool.acquire()
    conn_b = await wf_pool.acquire()
    try:
        async with conn_a.transaction():
            # A: the operator's root flip — the root row lock, held.
            flipped = await conn_a.fetchrow(
                render_sql(CANCEL_ROOT_SQL_TEMPLATE, wf_schema), flow_id, "operator asked", record
            )
            assert flipped is not None, "the cancel root flip matched nothing"

            # B: the exhaust — must block on the root, not on the loop node.
            exhaust = asyncio.create_task(_exhaust(conn_b, wf_schema, loop_id, worker_id))
            await asyncio.sleep(0.4)
            assert not exhaust.done(), (
                "the exhaust did not wait on the root lock — the root is not the "
                "arbitration point this statement claims"
            )

            # A: the node cascade. A node-first exhaust would hold this row and
            # the two waits would form the cycle.
            targets = await asyncio.wait_for(
                conn_a.fetch(render_sql(CANCEL_NODES_SQL_TEMPLATE, wf_schema), flow_id, record),
                timeout=8,
            )
            held = {row["id"] for row in targets}
            assert loop_id in held, "the loop node was not in the cancel's cooperative set"
            assert all(row["locked_by_worker"] == worker_id for row in targets)

        result = await asyncio.wait_for(exhaust, timeout=8)
        assert result is not None
        assert result["cancelled"] is True, (
            "the exhaust read a stale 'not cancelled' root after waiting on the "
            "root lock — the write guard would admit a failure over a cancelled run"
        )
        assert result["loop_exhausted"] == 0, "the exhaust wrote over a cancelled run"
        assert result["flow_terminalized"] == 0

        node = await wf_conn.fetchrow(
            f'SELECT status, error_class, locked_by_worker FROM "{wf_schema}".jobs WHERE id = $1',
            loop_id,
        )
        assert node is not None
        assert node["status"] == "running", "the exhausted loop row was terminalised"
        assert node["error_class"] is None
    finally:
        await wf_pool.release(conn_a)
        await wf_pool.release(conn_b)


async def test_batch_exhaust_takes_each_root_before_any_node(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The batch's ``root_state`` is the arbitration point for every candidate:
    while A holds root F1, B's batch waits on it and holds no node, so A's
    cascade completes; the cancelled root's candidate is suppressed while the
    other run's exhausts."""
    from taskq.workflows.api._sql_loop import LOOP_EXHAUST_BATCH_SQL, render_loop_sql
    from taskq.workflows.api._sql_runner import (
        CANCEL_NODES_SQL_TEMPLATE,
        CANCEL_ROOT_SQL_TEMPLATE,
        render_sql,
    )

    worker_id = new_uuid()
    flow_a = await _seed_root(wf_conn, wf_schema)
    loop_a = await _seed_loop_node(
        wf_conn, wf_schema, flow_a, worker_id=worker_id, step_key="counter"
    )
    flow_b = await _seed_root(wf_conn, wf_schema)
    loop_b = await _seed_loop_node(
        wf_conn, wf_schema, flow_b, worker_id=worker_id, step_key="counter"
    )
    record = _cancel_record()

    conn_a = await wf_pool.acquire()
    conn_b = await wf_pool.acquire()
    try:
        async with conn_a.transaction():
            assert (
                await conn_a.fetchrow(
                    render_sql(CANCEL_ROOT_SQL_TEMPLATE, wf_schema),
                    flow_a,
                    "operator asked",
                    record,
                )
                is not None
            )

            async def run_batch():
                return await conn_b.fetch(
                    render_loop_sql(LOOP_EXHAUST_BATCH_SQL, wf_schema),
                    [loop_a, loop_b],
                    ["IterationLimitExhausted", "IterationLimitExhausted"],
                    [
                        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                    ],
                    ["the driver's wall", "the driver's wall"],
                    [worker_id, worker_id],
                    [1, 1],
                    [1, 1],
                    ["counter", "counter"],
                    [None, None],
                )

            batch = asyncio.create_task(run_batch())
            await asyncio.sleep(0.4)
            assert not batch.done(), "the batch exhaust did not wait on the first root lock"
            await asyncio.wait_for(
                conn_a.fetch(render_sql(CANCEL_NODES_SQL_TEMPLATE, wf_schema), flow_a, record),
                timeout=8,
            )

        winners = await asyncio.wait_for(batch, timeout=8)
        assert {row["id"] for row in winners} == {loop_b}, (
            "the batch's write set is not exactly the non-cancelled run's candidate"
        )
        rows = await wf_conn.fetch(
            f'SELECT id, status FROM "{wf_schema}".jobs WHERE id = ANY($1::uuid[])',
            [loop_a, loop_b],
        )
        status = {row["id"]: row["status"] for row in rows}
        assert status[loop_a] == "running", "the cancelled run's loop node was failed"
        assert status[loop_b] == "failed"
    finally:
        await wf_pool.release(conn_a)
        await wf_pool.release(conn_b)


async def test_changed_statements_parse_bind_and_project(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    from taskq.backend._sql import POLL_CANCEL_FLAGS_SQL, READ_CANCEL_RECORD_SQL
    from taskq.workflows.api._sql_runner import (
        CANCEL_NODES_SQL_TEMPLATE,
        CANCEL_ROOT_SQL_TEMPLATE,
        render_sql,
    )
    from taskq.workflows.engine import render_workflow_sql

    worker_id = new_uuid()
    flow_id = await _seed_root(wf_conn, wf_schema)
    node_id = await _seed_loop_node(
        wf_conn, wf_schema, flow_id, worker_id=worker_id, step_key="counter"
    )
    record = _cancel_record()

    # CANCEL_ROOT: the $3 record bind lands on the root's metadata.
    assert (
        await wf_conn.fetchrow(
            render_sql(CANCEL_ROOT_SQL_TEMPLATE, wf_schema), flow_id, "operator asked", record
        )
        is not None
    )
    root_meta = await wf_conn.fetchval(
        f'SELECT metadata FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert json.loads(root_meta)["wf_cancel"]["principal"] == "user:probe"

    # CANCEL_NODES: $2 record bind + the wake-up return shape.
    rows = await wf_conn.fetch(render_sql(CANCEL_NODES_SQL_TEMPLATE, wf_schema), flow_id, record)
    assert [row["id"] for row in rows] == [node_id], (
        "the cooperative wake-up set is not the still-running node"
    )
    assert rows[0]["locked_by_worker"] == worker_id
    node = await wf_conn.fetchrow(
        f'SELECT status, cancel_phase, metadata FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert node is not None
    assert node["status"] == "running", "the cooperative node was terminalised"
    assert node["cancel_phase"] == 1
    assert json.loads(node["metadata"])["wf_cancel"]["reason"] == "operator asked"

    # The poll projection and the single-row read project the same columns.
    polled = await wf_conn.fetchrow(POLL_CANCEL_FLAGS_SQL.format(schema=wf_schema), worker_id)
    assert polled is not None
    assert set(polled.keys()) == {"id", "cancel_phase", "cancel_reason", "cancel_principal"}
    assert (polled["cancel_reason"], polled["cancel_principal"]) == ("operator asked", "user:probe")
    single = await wf_conn.fetchrow(
        READ_CANCEL_RECORD_SQL.format(schema=wf_schema), node_id, worker_id
    )
    assert single is not None
    assert (single["cancel_reason"], single["cancel_principal"]) == ("operator asked", "user:probe")

    # The workflow estate's cancelled-claim candidate read: three binds, and the
    # ladder arithmetic admits this row once its lease is past the ladder.
    wsql = render_workflow_sql(wf_schema)
    from datetime import timedelta

    candidates = await wf_conn.fetch(
        wsql.cancelled_claim_candidates, timedelta(seconds=1), timedelta(seconds=1), 10
    )
    assert [row["id"] for row in candidates] == [], (
        "a live lease was admitted as a crashed cancelled claim"
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = now() - interval '1 hour' "
        "WHERE id = $1",
        node_id,
    )
    candidates = await wf_conn.fetch(
        wsql.cancelled_claim_candidates, timedelta(seconds=1), timedelta(seconds=1), 10
    )
    assert [row["id"] for row in candidates] == [node_id]
    assert set(candidates[0].keys()) == {"id", "locked_by_worker", "attempt", "claim_epoch"}


async def test_a_phantom_fenced_cancelled_claim_settles_in_one_pass(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The widened ledger fence's whole reason: a cancelled claim whose ledger
    row was already phantom-fenced still settles, first pass.

    ``LEDGER_TERMINAL_BY_ID_SQL``'s new ``OR (status = 'fenced' AND $2 =
    'cancelled')`` leg converts exactly this shape. Without it the recovery
    raises on every pass (``_classify_own_ledger_no_match``'s "lost its exact
    claim" arm), the ledger row stays 'fenced', and the node stays a candidate
    for ever — a stranded cancellation, which is the state the arm exists to
    end. The probe drives the shipped arm twice: settle, then no-op.
    """
    from datetime import timedelta

    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    worker_id = new_uuid()
    flow_id = await _seed_root(wf_conn, wf_schema)
    node_id = await _seed_loop_node(
        wf_conn, wf_schema, flow_id, worker_id=worker_id, step_key="counter"
    )
    # The operator's mark on the column, the lease long lapsed.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1, '
        "cancel_requested_at = now() - interval '1 day', "
        "lock_expires_at = now() - interval '1 day' WHERE id = $1",
        node_id,
    )
    # The leader's phantom reaper got there first and fenced this attempt's own
    # ledger row (a 'fenced' row is one no writer owns; the recovery adopts it).
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status, error_class) "
        "VALUES ($1, $2, $3, 'counter', NULL, 1, 1, 'fenced', 'LockExpired')",
        new_uuid(),
        flow_id,
        node_id,
    )

    wsql = render_workflow_sql(wf_schema)
    settled = await reclaim_cancelled_claims(
        wf_pool, wsql, cancellation_grace=timedelta(0), cleanup_grace=timedelta(0), batch_size=10
    )
    assert settled == 1, (
        "the phantom-fenced cancelled claim did not settle — the recovery arm "
        "cannot convert a fenced ledger row and the node stays a candidate for ever"
    )
    node = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert node is not None
    assert (node["status"], node["error_class"]) == ("cancelled", "WorkflowCancelled")
    ledger = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE job_id = $1', node_id
    )
    assert ledger == "cancelled", f"the claim's ledger row was left {ledger!r}"

    # Idempotent: the settled row leaves the candidate predicate.
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            wsql,
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
            batch_size=10,
        )
        == 0
    )


async def test_the_widened_fence_is_what_converts_the_phantom(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """Red proof for the test above, without touching the source: on the SAME
    row and the SAME instant, the pre-change guard refuses the conversion and
    the shipped statement takes it. Rolled back, so the row is untouched
    afterwards."""
    from taskq.workflows.engine import render_workflow_sql

    flow_id = await _seed_root(wf_conn, wf_schema)
    node_id = await _seed_loop_node(
        wf_conn, wf_schema, flow_id, worker_id=new_uuid(), step_key="counter"
    )
    ledger_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status, error_class) "
        "VALUES ($1, $2, $3, 'counter', NULL, 1, 1, 'fenced', 'LockExpired')",
        ledger_id,
        flow_id,
        node_id,
    )
    claimed_at = await wf_conn.fetchval(
        f'SELECT updated_at FROM "{wf_schema}".wf_step_ledger WHERE id = $1', ledger_id
    )
    # The pre-change guard, verbatim from origin/main BEFORE this change.
    pre_change = (
        f'UPDATE "{wf_schema}".wf_step_ledger SET status = $2, updated_at = clock_timestamp() '
        "WHERE id = $1 AND (status IN ('running', 'awaited', 'crashed') "
        "OR (status = 'fenced' AND starts_with(step_key, job_id::text))) "
        "AND updated_at = $3::timestamptz"
    )
    wsql = render_workflow_sql(wf_schema)
    tx = wf_conn.transaction()
    await tx.start()
    try:
        assert (
            await wf_conn.execute(pre_change, ledger_id, "cancelled", claimed_at) == "UPDATE 0"
        ), (
            "the pre-change guard already admitted the conversion — the widened "
            "leg is not what makes the recovery settle"
        )
        assert (
            await wf_conn.execute(
                wsql.ledger_terminal_by_id,
                ledger_id,
                "cancelled",
                None,
                "WorkflowCancelled",
                "cancelled by an operator",
                None,
                claimed_at,
            )
            == "UPDATE 1"
        ), "the shipped fence refused the exact-claim conversion"
    finally:
        await tx.rollback()

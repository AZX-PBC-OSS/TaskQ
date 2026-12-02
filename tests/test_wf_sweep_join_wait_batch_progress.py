# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The sweep's join-wait batch must make progress past permanently blocked rows.

A join whose parent terminalized ``cancelled`` keeps ``deps_pending >= 1`` and
``metadata.blocking_reason='join'`` for the life of its flow — a cancelled
parent resolves nothing (``engine._run_tx2``'s cancelled arm) and no sweep arm
retires the row. Both sweep statements select their batch by walking the
partial indexes in id order:

    ORDER BY c.id
    LIMIT $1

and ``uuidv7`` ids are time-ordered, so those rows sit at the HEAD of the walk
permanently. Once their number reaches the batch bound, every pass selects only
them: they produce no work (``reconciled``/``firable``/``blocked``/
``blocked_required`` all stay 0), so the drain gate reports an idle sweep while
no newer join-wait row is ever inspected again — the re-derive's counter heal
and the fire arm's crash-window heal both stop, fleet-wide.

This pins the progress contract the fix must keep: a healthy, genuinely firable
join behind that head must still be reached.
"""

from __future__ import annotations

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import sweep_join_rederive
from tests._wf_fixtures import (
    fire_count,
    node_state,
    seed_flow,
    seed_join,
    seed_running_node,
)

pytestmark = pytest.mark.integration


async def _edge(
    conn: asyncpg.Connection, child: JobId, parent: JobId, flow: JobId, schema: str
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        child,
        parent,
        flow,
    )


async def _set_status(conn: asyncpg.Connection, schema: str, job: JobId, status: str) -> None:
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $2::"{schema}".job_status WHERE id = $1',
        job,
        status,
    )


async def test_sweep_reaches_a_firable_join_behind_permanently_blocked_waiters(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Batch == the blocked-head population: the healthy join must still fire."""
    blocked_joins: list[JobId] = []
    for _ in range(2):
        flow_id = await seed_flow(wf_conn, wf_schema)
        parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
        join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
        await _edge(wf_conn, join_id, parent, flow_id, wf_schema)
        await _set_status(wf_conn, wf_schema, parent, "cancelled")
        blocked_joins.append(join_id)

    healthy_flow = await seed_flow(wf_conn, wf_schema)
    parent_a = await seed_running_node(wf_conn, wf_schema, healthy_flow, step_key="a")
    parent_b = await seed_running_node(wf_conn, wf_schema, healthy_flow, step_key="b")
    healthy_join = await seed_join(wf_conn, wf_schema, healthy_flow, step_key="join", deps=2)
    await _edge(wf_conn, healthy_join, parent_a, healthy_flow, wf_schema)
    await _edge(wf_conn, healthy_join, parent_b, healthy_flow, wf_schema)
    await _set_status(wf_conn, wf_schema, parent_a, "succeeded")
    await _set_status(wf_conn, wf_schema, parent_b, "succeeded")

    fired = 0
    for _tick in range(3):
        # the shipped leader's batch bound is event_writer_batch_size (100);
        # two blocked waiters with a batch of two reproduce the head exactly
        await sweep_join_rederive(wf_pool, wf_sql, batch_size=len(blocked_joins))
    # fire_count reads the CUMULATIVE ledger, so it is read ONCE after the loop:
    # summing it per tick re-counts the landing tick's row on every later tick.
    fired = await fire_count(wf_conn, wf_schema, healthy_join)

    state = await node_state(wf_conn, wf_schema, healthy_join)
    assert fired == 1, (
        "the firable join behind the permanently blocked waiters never fired: "
        f"deps_pending={state['deps_pending']} metadata={state['metadata']} after 3 "
        "sweep passes with a batch equal to the blocked population"
    )

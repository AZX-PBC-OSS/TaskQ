# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier (the conftest's hashed per-module schema), never user input; every value is $-bound.
"""The budget sweep's candidate read takes no row lock (``LOOP_BUDGET_SWEEP_SQL``
dropped ``FOR UPDATE OF j SKIP LOCKED``), so two sweeps — two leaders, a leader
hand-off, a retry — read the SAME candidates and both present them to
``LOOP_EXHAUST_BATCH_SQL``. The statement's comment claims the stale candidate
loses the per-row worker/attempt/claim_epoch CAS; this drives that interleaving
against real PostgreSQL and measures whether the loser is a no-op.

The failure this pins is a second verdict: two exhausts of one loop claim would
each write the loop's ``failed`` terminal, each take the run root's terminal, and
each write the claim's ledger row — the ledger row can only take one write (it
is keyed), but a second ``flow_terminal`` on the root and a second named state
would be invisible in a serial suite.
"""

from __future__ import annotations

import asyncio
import json

import asyncpg
import pytest

from taskq._ids import new_uuid

pytestmark = pytest.mark.integration

_BATCH_META = json.dumps({"iteration_state": "iteration_cap_exhausted", "kind": "loop"})


async def _seed(conn: asyncpg.Connection, schema: str) -> tuple[object, object, object, object]:
    flow_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "$2::jsonb)",
        flow_id,
        json.dumps({"flow_id": str(flow_id), "kind": "loop"}),
    )
    loop_id = new_uuid()
    worker_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, locked_by_worker, "
        "attempt, claim_epoch, deps_pending, lock_expires_at, budget_deadline) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'counter', "
        "$2::jsonb, $3, $4, 1, 1, 0, now() + interval '90 seconds', "
        "clock_timestamp() - interval '1 hour')",
        loop_id,
        json.dumps(
            {
                "flow_id": str(flow_id),
                "kind": "loop",
                "iteration": 3,
                "max_iterations": 3,
                "carry": {"acc": 3},
            }
        ),
        str(flow_id),
        worker_id,
    )
    ledger_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, 'counter', NULL, 1, 1, 'running')",
        ledger_id,
        flow_id,
        loop_id,
    )
    return flow_id, loop_id, worker_id, ledger_id


async def _batch(conn: asyncpg.Connection, schema: str, loop_id: object, worker_id: object):
    from taskq.workflows.api._sql_loop import LOOP_EXHAUST_BATCH_SQL, render_loop_sql

    return await conn.fetch(
        render_loop_sql(LOOP_EXHAUST_BATCH_SQL, schema),
        [loop_id],
        ["IterationLimitExhausted"],
        [_BATCH_META],
        ["the driver's wall"],
        [worker_id],
        [1],
        [1],
        ["counter"],
        [None],
    )


async def test_two_sweeps_presenting_the_same_candidate_write_one_verdict(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    from taskq.workflows.api._sql_loop import LOOP_BUDGET_SWEEP_SQL, render_loop_sql

    _, loop_id, worker_id, ledger_id = await _seed(wf_conn, wf_schema)

    conn_a = await wf_pool.acquire()
    conn_b = await wf_pool.acquire()
    try:
        # Both sweeps run the SHIPPED candidate read; it takes no row lock, so
        # both are handed the same candidate.
        read = render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wf_schema)
        cand_b = await conn_b.fetch(read, 100)
        assert [r["id"] for r in cand_b] == [loop_id], (
            "the candidate read is expected to admit the second sweep (no SKIP LOCKED)"
        )

        # The interleaving the un-locked read creates: B holds a candidate read
        # from BEFORE A's commit, A's exhaust commits first, then B's exhaust
        # resolves. B must lose the row CAS, not re-write the verdict.
        async with conn_a.transaction():
            first = await _batch(conn_a, wf_schema, loop_id, worker_id)
            b_task: asyncio.Task = asyncio.create_task(  # type: ignore[type-arg]
                _batch(conn_b, wf_schema, loop_id, worker_id)
            )
            await asyncio.sleep(0.2)
            assert not b_task.done(), (
                "the second sweep did not wait on the run root — the batch does not "
                "take the root's arbitration lock"
            )
        second = await asyncio.wait_for(b_task, timeout=8)
        assert len(first) == 1, "the winning exhaust did not write its candidate"
        winners = [row for batch in (first, second) for row in batch]
        assert len(winners) == 1, (
            f"both exhausts wrote the same loop claim ({len(winners)} winners) — the "
            "worker/attempt/claim_epoch CAS did not refuse the stale candidate"
        )
    finally:
        await wf_pool.release(conn_a)
        await wf_pool.release(conn_b)

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class, locked_by_worker FROM "{wf_schema}".jobs WHERE id = $1',
        loop_id,
    )
    assert node is not None
    assert (node["status"], node["error_class"]) == ("failed", "IterationLimitExhausted")
    assert node["locked_by_worker"] is None, "the terminal did not release the lease"

    ledger = await wf_conn.fetch(
        f'SELECT status::text AS status FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        ledger_id,
    )
    assert [row["status"] for row in ledger] == ["failed"], (
        "the loop claim's ledger row is not exactly the one failed terminal"
    )

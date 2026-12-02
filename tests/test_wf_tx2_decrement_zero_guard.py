# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Regression pins for tx2 join decrement safety under concurrent rederive sweeps.

``finalize_node`` executes in two transactions: tx1 commits the parent node's
terminal status, and tx2 decrements downstream join counters via
``DECREMENT_SQL`` (or ``DECREMENT_ABSORBED_SQL`` for absorbed failures). If
``sweep_join_rederive`` runs between tx1 and tx2, ``REDERIVE_SWEEP_SQL``
reconciles the join's ``deps_pending`` down to the ledger's unterminal parent
count. Without a zero-transition guard, the parent's subsequent tx2 decrement
would subtract 1 again and drop ``deps_pending`` to 0 while another parent, a
failed ``fail_closed`` parent, or an unwritten fork-join reservation is still
unresolved.
"""

from __future__ import annotations

from typing import Literal

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows.api._sql_runner import (
    CLAIMABLE_NODES_SQL_TEMPLATE,
    RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE,
    render_sql,
)
from taskq.workflows.engine import _run_tx1, _run_tx2
from tests._wf_fixtures import fire_count, seed_edge, seed_flow, seed_join, seed_running_node

pytestmark = pytest.mark.integration


async def _deps_pending(conn: asyncpg.Connection, schema: str, job_id: JobId) -> int:
    val = await conn.fetchval(f'SELECT deps_pending FROM "{schema}".jobs WHERE id = $1', job_id)
    assert isinstance(val, int)
    return val


async def _claimable_keys(conn: asyncpg.Connection, schema: str, flow_id: JobId) -> set[str]:
    rows = await conn.fetch(render_sql(CLAIMABLE_NODES_SQL_TEMPLATE, schema), flow_id)
    return {str(row["step_key"]) for row in rows}


async def _seed_policy_edge(
    conn: asyncpg.Connection,
    schema: str,
    child_id: JobId,
    parent_id: JobId,
    flow_id: JobId,
    *,
    policy: str,
) -> None:
    await conn.execute(
        f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
        "VALUES ($1, $2, $3, $4)",
        child_id,
        parent_id,
        flow_id,
        policy,
    )


async def _commit_tx1(
    conn: asyncpg.Connection,
    schema: str,
    wsql: WorkflowSql,
    *,
    flow_id: JobId,
    job_id: JobId,
    step_key: str,
    outcome: Literal["succeeded", "failed"] = "succeeded",
) -> None:
    claim = await conn.fetchrow(
        f'SELECT locked_by_worker, attempt, claim_epoch FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert claim is not None and claim["locked_by_worker"] is not None
    tx1 = await _run_tx1(
        conn,
        wsql,
        flow_id=flow_id,
        job_id=job_id,
        worker_id=JobId(claim["locked_by_worker"]),
        attempt=int(claim["attempt"]),
        claim_epoch=int(claim["claim_epoch"]),
        outcome=outcome,
        result={"ok": True} if outcome == "succeeded" else None,
        error_class="RuntimeError" if outcome == "failed" else None,
        error_message="boom" if outcome == "failed" else None,
        error_traceback=None,
        fork=None,
        capture=None,
        step_key=step_key,
    )
    assert tx1.applied


async def test_two_parent_join_survives_sweep_between_tx1_and_tx2(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """When REDERIVE_SWEEP_SQL reconciles deps_pending between a parent's tx1
    and tx2, tx2 must not drop a 2-parent join to 0 while the sibling parent
    is still running; once the sibling finishes, the join drops to 0 and fires
    exactly once."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    parent_a = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="fan.join")
    parent_b = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="lookup")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="assemble", deps=2)
    await seed_edge(wf_conn, wf_schema, join_id, parent_a, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, parent_b, flow_id)

    await _commit_tx1(
        wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=parent_a, step_key="fan.join"
    )

    report = await sweep_join_rederive(wf_pool, wf_sql)
    assert report.reconciled == 1
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1

    # parent_a's delayed tx2 must NOT drop assemble to 0 while lookup is still running.
    hits_a, fired_a = await _run_tx2(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        parent_id=parent_a,
        reducers=None,
        outcome="succeeded",
    )
    assert hits_a == ()
    assert fired_a == ()
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1
    assert await fire_count(wf_conn, wf_schema, join_id) == 0
    assert "assemble" not in await _claimable_keys(wf_conn, wf_schema, flow_id)

    # Once lookup finishes, assemble transitions 1 -> 0 and fires once.
    await _commit_tx1(
        wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=parent_b, step_key="lookup"
    )
    hits_b, fired_b = await _run_tx2(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        parent_id=parent_b,
        reducers=None,
        outcome="succeeded",
    )
    assert len(hits_b) == 1 and hits_b[0].deps_pending == 0
    assert len(fired_b) == 1 and fired_b[0].join_job_id == join_id
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 0
    assert await fire_count(wf_conn, wf_schema, join_id) == 1
    assert "assemble" in await _claimable_keys(wf_conn, wf_schema, flow_id)


async def test_three_parent_join_never_fires_early_after_sweep_double_decrement(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """For a 3-parent join where sweep + delayed tx2 shrink deps_pending 3 -> 2 -> 1,
    the second parent's tx2 hits the 1 -> 0 guard and holds deps_pending at 1
    until the third parent finishes."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    p1 = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="p1")
    p2 = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="p2")
    p3 = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="p3")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="fan_in", deps=3)
    for parent in (p1, p2, p3):
        await seed_edge(wf_conn, wf_schema, join_id, parent, flow_id)

    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=p1, step_key="p1")
    await sweep_join_rederive(wf_pool, wf_sql)
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 2

    hits_1, fired_1 = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=p1, reducers=None, outcome="succeeded"
    )
    assert len(hits_1) == 1 and hits_1[0].deps_pending == 1
    assert fired_1 == ()

    # p2 completes while p3 is still running -> zero guard refuses 1 -> 0.
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=p2, step_key="p2")
    hits_2, fired_2 = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=p2, reducers=None, outcome="succeeded"
    )
    assert hits_2 == ()
    assert fired_2 == ()
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # p3 completes -> all 3 parents are terminal -> 1 -> 0 and fires once.
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=p3, step_key="p3")
    hits_3, fired_3 = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=p3, reducers=None, outcome="succeeded"
    )
    assert len(hits_3) == 1 and hits_3[0].deps_pending == 0
    assert len(fired_3) == 1 and fired_3[0].join_job_id == join_id
    assert await fire_count(wf_conn, wf_schema, join_id) == 1


async def test_absorbed_collect_join_survives_sweep_between_tx1_and_tx2(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """DECREMENT_ABSORBED_SQL enforces the same zero-transition guard when a
    collect parent fails and REDERIVE_SWEEP_SQL reconciles between tx1 and tx2."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="branch_a")
    live_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="branch_b")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="collect_join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy="collect")
    await _seed_policy_edge(wf_conn, wf_schema, join_id, live_parent, flow_id, policy="collect")

    await _commit_tx1(
        wf_conn,
        wf_schema,
        wf_sql,
        flow_id=flow_id,
        job_id=failed_parent,
        step_key="branch_a",
        outcome="failed",
    )
    await sweep_join_rederive(wf_pool, wf_sql)
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1

    hits_f, fired_f = await _run_tx2(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        parent_id=failed_parent,
        reducers=None,
        outcome="failed",
        step_key="branch_a",
        error_class="RuntimeError",
        error_message="boom",
    )
    assert hits_f == ()
    assert fired_f == ()
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # Once the second branch finishes, the collect join fires cleanly.
    await _commit_tx1(
        wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=live_parent, step_key="branch_b"
    )
    hits_l, fired_l = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=live_parent, reducers=None, outcome="succeeded"
    )
    assert len(hits_l) == 1 and hits_l[0].deps_pending == 0
    assert len(fired_l) == 1 and fired_l[0].join_job_id == join_id


async def test_decrement_zero_guard_honors_unwritten_reservation_and_failed_required_parent(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """DECREMENT_SQL must not transition a join 1 -> 0 while an unwritten
    fork-join reservation or a failed fail_closed sibling edge exists."""
    # Case 1: unwritten fork-join reservation in metadata.reserved_parents.
    flow_res = await seed_flow(wf_conn, wf_schema)
    static_parent = await seed_running_node(wf_conn, wf_schema, flow_res, step_key="lookup")
    consumer = await seed_join(wf_conn, wf_schema, flow_res, step_key="assemble", deps=0)
    await seed_edge(wf_conn, wf_schema, consumer, static_parent, flow_res)
    await wf_conn.execute(
        render_sql(RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE, wf_schema),
        consumer,
        "fan.join",
    )
    assert await _deps_pending(wf_conn, wf_schema, consumer) == 1

    await _commit_tx1(
        wf_conn, wf_schema, wf_sql, flow_id=flow_res, job_id=static_parent, step_key="lookup"
    )
    hits_res, fired_res = await _run_tx2(
        wf_conn,
        wf_sql,
        flow_id=flow_res,
        parent_id=static_parent,
        reducers=None,
        outcome="succeeded",
    )
    assert hits_res == ()
    assert fired_res == ()
    assert await _deps_pending(wf_conn, wf_schema, consumer) == 1
    assert await fire_count(wf_conn, wf_schema, consumer) == 0

    # Case 2: fail_closed sibling committed status='failed' in tx1 (tx2 crashed)
    # while deps_pending is already 1; succeeding sibling must not drop to 0.
    flow_fc = await seed_flow(wf_conn, wf_schema)
    failed_sib = await seed_running_node(wf_conn, wf_schema, flow_fc, step_key="bad")
    ok_sib = await seed_running_node(wf_conn, wf_schema, flow_fc, step_key="good")
    fc_join = await seed_join(wf_conn, wf_schema, flow_fc, step_key="gate", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, fc_join, failed_sib, flow_fc, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, fc_join, ok_sib, flow_fc, policy="fail_closed")

    await _commit_tx1(
        wf_conn,
        wf_schema,
        wf_sql,
        flow_id=flow_fc,
        job_id=failed_sib,
        step_key="bad",
        outcome="failed",
    )
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_fc, job_id=ok_sib, step_key="good")
    hits_fc, fired_fc = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_fc, parent_id=ok_sib, reducers=None, outcome="succeeded"
    )
    assert hits_fc == ()
    assert fired_fc == ()
    assert await _deps_pending(wf_conn, wf_schema, fc_join) == 1
    assert await fire_count(wf_conn, wf_schema, fc_join) == 0


@pytest.mark.parametrize("policy", ["fail_closed", "collect"])
async def test_decrement_zero_guard_blocks_cancelled_sibling_on_any_policy(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """A cancelled sibling resolves nothing (engine._run_tx2's cancelled arm
    skips the decrement), so it must never count toward the final 1 -> 0
    transition on either fail_closed or collect edges."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_sib = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    ok_sib = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_sib, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_sib, flow_id, policy=policy)

    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled' WHERE id = $1", cancelled_sib
    )
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=ok_sib, step_key="ok")
    hits, fired = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=ok_sib, reducers=None, outcome="succeeded"
    )
    assert hits == ()
    assert fired == ()
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


@pytest.mark.parametrize("terminal_status", ["crashed", "abandoned"])
@pytest.mark.parametrize("policy", ["fail_closed", "collect"])
async def test_decrement_zero_guard_failure_terminals_respect_edge_policy(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
    policy: str,
) -> None:
    """Crashed/abandoned siblings block 1 -> 0 on fail_closed edges but are
    absorbed on collect edges (allowing the final 1 -> 0 transition)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_sib = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    ok_sib = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="good")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_sib, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_sib, flow_id, policy=policy)

    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $2 WHERE id = $1', failed_sib, terminal_status
    )
    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=ok_sib, step_key="good")
    hits, fired = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=ok_sib, reducers=None, outcome="succeeded"
    )
    if policy == "fail_closed":
        assert hits == ()
        assert fired == ()
        assert await _deps_pending(wf_conn, wf_schema, join_id) == 1
        assert await fire_count(wf_conn, wf_schema, join_id) == 0
    else:
        assert len(hits) == 1 and hits[0].deps_pending == 0
        assert len(fired) == 1 and fired[0].join_job_id == join_id
        assert await _deps_pending(wf_conn, wf_schema, join_id) == 0
        assert await fire_count(wf_conn, wf_schema, join_id) == 1


async def test_decrement_zero_guard_blocks_dangling_sibling_edge(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A dangling sibling edge (parent_id pointing at a deleted jobs row)
    blocks 1 -> 0 as an orphan_parent."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await seed_edge(wf_conn, wf_schema, join_id, ok_parent, flow_id)
    await seed_edge(wf_conn, wf_schema, join_id, JobId(new_uuid()), flow_id)

    await _commit_tx1(wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=ok_parent, step_key="ok")
    hits, fired = await _run_tx2(
        wf_conn, wf_sql, flow_id=flow_id, parent_id=ok_parent, reducers=None, outcome="succeeded"
    )
    assert hits == ()
    assert fired == ()
    assert await _deps_pending(wf_conn, wf_schema, join_id) == 1
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


async def test_decrement_zero_guard_releases_once_reserved_edge_is_written_and_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Once the reserved fork-join edge is written and its parent is terminal,
    the final 1 -> 0 transition proceeds and fires exactly once."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    static_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="lookup")
    join_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="fan.join")
    consumer = await seed_join(wf_conn, wf_schema, flow_id, step_key="assemble", deps=0)
    await seed_edge(wf_conn, wf_schema, consumer, static_parent, flow_id)
    await wf_conn.execute(
        render_sql(RESERVE_FORK_JOIN_DEPS_SQL_TEMPLATE, wf_schema),
        consumer,
        "fan.join",
    )
    assert await _deps_pending(wf_conn, wf_schema, consumer) == 1

    # Write the reserved edge and mark its parent terminal.
    await seed_edge(wf_conn, wf_schema, consumer, join_parent, flow_id)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'succeeded' WHERE id = $1", join_parent
    )

    await _commit_tx1(
        wf_conn, wf_schema, wf_sql, flow_id=flow_id, job_id=static_parent, step_key="lookup"
    )
    hits, fired = await _run_tx2(
        wf_conn,
        wf_sql,
        flow_id=flow_id,
        parent_id=static_parent,
        reducers=None,
        outcome="succeeded",
    )
    assert len(hits) == 1 and hits[0].deps_pending == 0
    assert len(fired) == 1 and fired[0].join_job_id == consumer
    assert await _deps_pending(wf_conn, wf_schema, consumer) == 0
    assert await fire_count(wf_conn, wf_schema, consumer) == 1

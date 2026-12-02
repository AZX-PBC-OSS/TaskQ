# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Regression pins for workflow sweep join accounting across terminal parent statuses.

``REDERIVE_SWEEP_SQL`` and ``SWEEP_FIRE_SQL`` in ``taskq.workflows._sql_sweep``
must agree with ``_DECREMENT_ZERO_GUARD_SQL`` in
``taskq.workflows._sql_finalize`` and ``engine._run_tx2``:

* A ``cancelled`` parent resolves nothing on every edge policy (``fail_closed``,
  ``collect``, ``maybe``) — the sweep must never reconcile ``deps_pending`` as
  though the cancelled work completed and must never fire the join.
* Failure terminals (``failed``, ``crashed``, ``abandoned``) are absorbed only
  on ``collect`` / ``maybe`` edges; on ``fail_closed`` (or any non-absorbing
  policy) they must prevent firing and follow the ``blocked_required`` /
  ``failed_parent`` resolution path.
* ``succeeded`` parents resolve normally, and ``collect`` / ``maybe`` failure
  absorption continues to fire joins cleanly.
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


async def _set_status(conn: asyncpg.Connection, schema: str, job_id: JobId, status: str) -> None:
    await conn.execute(
        f'UPDATE "{schema}".jobs '
        f'SET status = $2::"{schema}".job_status, '
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, "
        "lock_expires_at = NULL "
        "WHERE id = $1",
        job_id,
        status,
    )


@pytest.mark.parametrize("policy", ["fail_closed", "collect", "maybe"])
async def test_rederive_sweep_does_not_reconcile_or_fire_cancelled_parent(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """A cancelled parent resolves nothing on every edge policy: REDERIVE_SWEEP_SQL
    must keep it counted as unresolved and never shrink deps_pending to 0 or fire."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    live_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="live")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, live_parent, flow_id, policy=policy)

    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")

    # While live_parent is still running, both parents remain unresolved -> deps_pending stays 2.
    first = await sweep_join_rederive(wf_pool, wf_sql)
    assert first.reconciled == 0, first
    assert first.blocked_required == 0, first
    assert first.firable == 0, first
    assert first.fired == (), first
    state_first = await node_state(wf_conn, wf_schema, join_id)
    assert state_first["deps_pending"] == 2, state_first
    assert state_first["metadata"].get("blocking_reason") == "join", state_first
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # Once live_parent succeeds, only live_parent resolved -> deps_pending reconciles 2 -> 1,
    # never to 0, never stamped failed_parent, and never fired.
    await _set_status(wf_conn, wf_schema, live_parent, "succeeded")
    second = await sweep_join_rederive(wf_pool, wf_sql)
    assert second.reconciled == 1, second
    assert second.blocked_required == 0, second
    assert second.firable == 0, second
    assert second.fired == (), second
    state_second = await node_state(wf_conn, wf_schema, join_id)
    assert state_second["deps_pending"] == 1, state_second
    assert state_second["metadata"].get("blocking_reason") == "join", state_second
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


@pytest.mark.parametrize("policy", ["fail_closed", "collect", "maybe"])
async def test_rederive_sweep_does_not_fire_cancelled_parent_when_sibling_succeeded(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """When one parent is cancelled and the sibling already succeeded,
    REDERIVE_SWEEP_SQL must keep deps_pending=1 and never report firable or fire."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_parent, flow_id, policy=policy)

    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.reconciled == 0, summary
    assert summary.blocked_required == 0, summary
    assert summary.firable == 0, summary
    assert summary.fired == (), summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["deps_pending"] == 1, state
    assert state["metadata"].get("blocking_reason") == "join", state


@pytest.mark.parametrize("policy", ["fail_closed", "collect", "maybe"])
async def test_sweep_fire_does_not_fire_join_with_cancelled_parent(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """SWEEP_FIRE_SQL independently excludes any join with a cancelled parent
    even when a healthy sibling join in the same batch is firable."""
    flow_id = await seed_flow(wf_conn, wf_schema)

    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    blocked_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="blocked_join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, blocked_join, cancelled_parent, flow_id, policy=policy
    )
    await _seed_policy_edge(wf_conn, wf_schema, blocked_join, ok_parent, flow_id, policy=policy)
    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    healthy_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="healthy")
    healthy_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="healthy_join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, healthy_join, healthy_parent, flow_id, policy=policy
    )
    await _set_status(wf_conn, wf_schema, healthy_parent, "succeeded")

    winners = await wf_conn.fetch(wf_sql.sweep_fire, 50)
    winner_ids = {JobId(row["join_job_id"]) for row in winners}
    assert winner_ids == {healthy_join}, winners
    assert await fire_count(wf_conn, wf_schema, blocked_join) == 0
    assert await fire_count(wf_conn, wf_schema, healthy_join) == 1


@pytest.mark.parametrize("terminal_status", ["crashed", "abandoned"])
async def test_rederive_sweep_blocks_crashed_and_abandoned_fail_closed_parents(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
) -> None:
    """Crashed and abandoned parents on fail_closed edges must follow the
    blocked_required / failed_parent path and never reconcile to 0 or fire."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    bad_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, bad_parent, flow_id, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_parent, flow_id, policy="fail_closed")

    await _set_status(wf_conn, wf_schema, bad_parent, terminal_status)
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.blocked_required == 1, summary
    assert summary.reconciled == 0, summary
    assert summary.firable == 0, summary
    assert summary.fired == (), summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    join_state = await node_state(wf_conn, wf_schema, join_id)
    assert join_state["metadata"].get("blocking_reason") == "failed_parent", join_state
    assert join_state["deps_pending"] == 2, join_state

    root_state = await node_state(wf_conn, wf_schema, flow_id)
    assert root_state["status"] == "failed", root_state


@pytest.mark.parametrize("terminal_status", ["crashed", "abandoned"])
async def test_sweep_fire_does_not_fire_crashed_or_abandoned_fail_closed_parent(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
) -> None:
    """SWEEP_FIRE_SQL directly excludes a fail_closed join with a crashed or
    abandoned parent even when executed independently of REDERIVE_SWEEP_SQL."""
    flow_id = await seed_flow(wf_conn, wf_schema)

    bad_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    bad_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="bad_join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, bad_join, bad_parent, flow_id, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, bad_join, ok_parent, flow_id, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, bad_parent, terminal_status)
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    healthy_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="healthy")
    healthy_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="healthy_join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, healthy_join, healthy_parent, flow_id, policy="fail_closed"
    )
    await _set_status(wf_conn, wf_schema, healthy_parent, "succeeded")

    winners = await wf_conn.fetch(wf_sql.sweep_fire, 50)
    winner_ids = {JobId(row["join_job_id"]) for row in winners}
    assert winner_ids == {healthy_join}, winners
    assert await fire_count(wf_conn, wf_schema, bad_join) == 0
    assert await fire_count(wf_conn, wf_schema, healthy_join) == 1


@pytest.mark.parametrize("terminal_status", ["failed", "crashed", "abandoned"])
async def test_rederive_and_sweep_fire_fail_closed_for_non_absorbing_policy(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
) -> None:
    """Any non-absorbing edge policy (not in ('collect', 'maybe')) fails closed
    on failed/crashed/abandoned parents in both SWEEP_FIRE_SQL and REDERIVE_SWEEP_SQL."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    bad_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="bad")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, bad_parent, flow_id, policy="strict")
    await _set_status(wf_conn, wf_schema, bad_parent, terminal_status)

    # SWEEP_FIRE_SQL alone must refuse to fire.
    winners = await wf_conn.fetch(wf_sql.sweep_fire, 50)
    assert winners == [], winners
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # REDERIVE_SWEEP_SQL must route to blocked_required / failed_parent.
    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.blocked_required == 1, summary
    assert summary.reconciled == 0, summary
    assert summary.firable == 0, summary
    assert summary.fired == (), summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 0
    join_state = await node_state(wf_conn, wf_schema, join_id)
    assert join_state["metadata"].get("blocking_reason") == "failed_parent", join_state


@pytest.mark.parametrize("terminal_status", ["failed", "crashed", "abandoned", "succeeded"])
@pytest.mark.parametrize("policy", ["collect", "maybe"])
async def test_rederive_and_sweep_fire_absorb_failure_terminals_on_collect_and_maybe(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
    policy: str,
) -> None:
    """Collect and maybe edges continue to absorb failed/crashed/abandoned
    parents (and resolve succeeded parents) so the join reconciles to 0 and fires."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    parent_a = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    parent_b = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, parent_a, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, parent_b, flow_id, policy=policy)

    await _set_status(wf_conn, wf_schema, parent_a, terminal_status)
    await _set_status(wf_conn, wf_schema, parent_b, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.blocked_required == 0, summary
    assert summary.reconciled == 1, summary
    assert summary.firable == 1, summary
    assert len(summary.fired) == 1 and summary.fired[0].join_job_id == join_id, summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 1

    join_state = await node_state(wf_conn, wf_schema, join_id)
    assert join_state["deps_pending"] == 0, join_state
    assert join_state["metadata"].get("blocking_reason") != "failed_parent", join_state


async def test_rederive_and_sweep_fire_resolve_succeeded_and_block_failed_on_fail_closed(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Baseline fail_closed semantics: succeeded parents resolve and fire;
    failed parents follow blocked_required / failed_parent and never fire."""
    flow_ok = await seed_flow(wf_conn, wf_schema)
    ok_a = await seed_running_node(wf_conn, wf_schema, flow_ok, step_key="ok_a")
    ok_b = await seed_running_node(wf_conn, wf_schema, flow_ok, step_key="ok_b")
    join_ok = await seed_join(wf_conn, wf_schema, flow_ok, step_key="join_ok", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_ok, ok_a, flow_ok, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, join_ok, ok_b, flow_ok, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, ok_a, "succeeded")
    await _set_status(wf_conn, wf_schema, ok_b, "succeeded")

    flow_fail = await seed_flow(wf_conn, wf_schema)
    bad = await seed_running_node(wf_conn, wf_schema, flow_fail, step_key="bad")
    good = await seed_running_node(wf_conn, wf_schema, flow_fail, step_key="good")
    join_fail = await seed_join(wf_conn, wf_schema, flow_fail, step_key="join_fail", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_fail, bad, flow_fail, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, join_fail, good, flow_fail, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, bad, "failed")
    await _set_status(wf_conn, wf_schema, good, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.blocked_required == 1, summary
    assert summary.reconciled == 1, summary
    assert summary.firable == 1, summary
    assert [f.join_job_id for f in summary.fired] == [join_ok], summary
    assert await fire_count(wf_conn, wf_schema, join_ok) == 1
    assert await fire_count(wf_conn, wf_schema, join_fail) == 0

    fail_state = await node_state(wf_conn, wf_schema, join_fail)
    assert fail_state["metadata"].get("blocking_reason") == "failed_parent", fail_state
    assert fail_state["deps_pending"] == 2, fail_state
    assert (await node_state(wf_conn, wf_schema, flow_fail))["status"] == "failed"

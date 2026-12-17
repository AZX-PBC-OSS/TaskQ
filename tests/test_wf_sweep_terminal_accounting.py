# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Regression pins for workflow sweep join accounting across terminal parent statuses.

``REDERIVE_SWEEP_SQL`` and ``SWEEP_FIRE_SQL`` in ``taskq.workflows._sql_sweep``
must agree with ``_DECREMENT_ZERO_GUARD_SQL`` in
``taskq.workflows._sql_finalize`` and ``engine._run_tx2``:

* A ``cancelled`` parent resolves nothing on every edge policy (``fail_closed``,
  ``collect``, ``maybe``) — the sweep must never reconcile ``deps_pending`` as
  though the cancelled work completed and must never fire the join. The join
  row itself is terminalized by the sweep's ``cancelled_parent`` arm, so the
  run converges instead of resting live forever.
* Failure terminals (``failed``, ``crashed``, ``abandoned``) are absorbed only
  on ``collect`` / ``maybe`` edges; on ``fail_closed`` (or any non-absorbing
  policy) they must prevent firing and follow the ``blocked_required`` /
  ``failed_parent`` resolution path.
* ``succeeded`` parents resolve normally, and ``collect`` / ``maybe`` failure
  absorption continues to fire joins cleanly.

The direct zero-guard's own path is covered by
``tests/test_wf_tx2_decrement_zero_guard.py``, and the shared predicate
spelling by ``tests/test_wf_join_edge_contract_pins.py``.
"""

from __future__ import annotations

import json

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED
from taskq.workflows import WorkflowRunError, retry_workflow_node
from taskq.workflows._cli import FlowNodeRow, stuck_lines
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._status import reconstruct_workflow_status
from taskq.workflows._sweep import sweep_join_rederive
from tests._wf_fixtures import (
    StatementFaultPool,
    fire_count,
    node_state,
    outbox_count,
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
    must never count it resolved (deps_pending never shrinks past it) nor fire.

    The row it leaves is TERMINAL, not a parked ``pending``: the
    ``cancelled_parent`` arm writes the ledger's write-time unresolved count
    and the parent attribution, and once the row is terminal a later pass does
    not re-lock it."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    live_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="live")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, live_parent, flow_id, policy=policy)

    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")

    # While live_parent is still running, BOTH parents are unresolved
    # (unterminal = 2) and neither can ever resolve the join: the cancelled one
    # by policy, the live one only because it has not finished — and the join
    # is already unreachable, so the sweep terminalizes it with the ledger's
    # count, never a reconciled zero and never a fire.
    first = await sweep_join_rederive(wf_pool, wf_sql)
    assert first.cancelled_parent == 1, first
    assert first.reconciled == 0, first
    assert first.blocked_required == 0, first
    assert first.firable == 0, first
    assert first.fired == (), first
    state_first = await node_state(wf_conn, wf_schema, join_id)
    assert state_first["status"] == "cancelled", state_first
    assert (
        await wf_conn.fetchval(f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', join_id)
        == CANCEL_ORIGIN_PARENT_CANCELLED
    ), state_first
    assert state_first["deps_pending"] == 2, state_first
    assert state_first["metadata"].get("cancelled_parent") == str(cancelled_parent), state_first
    assert state_first["metadata"].get("cancelled_step") == "cancelled", state_first
    # The transition is on the row's own timeline (a terminal write an events
    # reader cannot see never happened).
    event = await wf_conn.fetchrow(
        f'SELECT detail FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change' ORDER BY occurred_at DESC LIMIT 1",
        join_id,
    )
    assert event is not None, "the cancelled-parent transition must write a state_change event"
    detail = event["detail"] if isinstance(event["detail"], dict) else json.loads(event["detail"])
    assert detail["from_state"] == "pending" and detail["to_state"] == "cancelled", detail
    assert detail["error_class"] == CANCEL_ORIGIN_PARENT_CANCELLED, detail
    assert detail["cancelled_parent"] == str(cancelled_parent), detail
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    # Once the sibling succeeds the run terminalizes; the already-terminal join
    # is not re-locked, its frozen write-time count stands, and nothing fires.
    await _set_status(wf_conn, wf_schema, live_parent, "succeeded")
    second = await sweep_join_rederive(wf_pool, wf_sql)
    assert second.cancelled_parent == 0, second
    assert second.reconciled == 0, second
    assert second.blocked_required == 0, second
    assert second.firable == 0, second
    assert second.fired == (), second
    state_second = await node_state(wf_conn, wf_schema, join_id)
    assert state_second["status"] == "cancelled", state_second
    assert state_second["deps_pending"] == 2, state_second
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
    REDERIVE_SWEEP_SQL must resolve the join cancelled (deps_pending recording
    the one unresolved edge) and never report it firable or fire it — while a
    healthy all-succeeded join in the same batch still fires, so the batch's
    silence proves the row was examined and resolved, not skipped."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_parent, flow_id, policy=policy)

    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    # THE POSITIVE CONTROL: a healthy, genuinely firable join in the same batch
    # (the sibling case immediately below, without the cancelled parent).
    healthy_flow = await seed_flow(wf_conn, wf_schema)
    healthy_parent = await seed_running_node(wf_conn, wf_schema, healthy_flow, step_key="healthy")
    healthy_join = await seed_join(
        wf_conn, wf_schema, healthy_flow, step_key="healthy_join", deps=1
    )
    await _seed_policy_edge(
        wf_conn, wf_schema, healthy_join, healthy_parent, healthy_flow, policy=policy
    )
    await _set_status(wf_conn, wf_schema, healthy_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.cancelled_parent == 1, summary
    # the healthy join's cache is reconciled 1 -> 0 before it fires.
    assert summary.reconciled == 1, summary
    assert summary.blocked_required == 0, summary
    assert summary.firable == 1, summary
    assert [f.join_job_id for f in summary.fired] == [healthy_join], summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 0
    assert await fire_count(wf_conn, wf_schema, healthy_join) == 1

    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["status"] == "cancelled", state
    assert (
        await wf_conn.fetchval(f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', join_id)
        == CANCEL_ORIGIN_PARENT_CANCELLED
    ), state
    assert state["deps_pending"] == 1, state
    assert state["metadata"].get("cancelled_parent") == str(cancelled_parent), state
    assert state["metadata"].get("cancelled_step") == "cancelled", state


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


@pytest.mark.parametrize("policy", ["collect", "maybe"])
async def test_swept_cancelled_join_does_not_absorb_a_failed_sibling(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """A join the sweep cancelled never delivers its edge's fan-in: the failed
    sibling on a ``collect`` / ``maybe`` edge stays UNABSORBED, so the run
    derives ``failed`` instead of inheriting the cancelled join's ``cancelled``.

    This is the sibling defect the terminalization creates: before the fence
    was extended, a sweep-cancelled joint satisfied the absorption probe (it was
    no longer a pending-blocked row) and marked its failed sibling absorbed.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="failed_p")
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled_p")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _set_status(wf_conn, wf_schema, failed_parent, "failed")
    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")

    await sweep_join_rederive(wf_pool, wf_sql)

    assert (await node_state(wf_conn, wf_schema, join_id))["status"] == "cancelled"
    assert await fire_count(wf_conn, wf_schema, join_id) == 0
    node_rows = await wf_conn.fetch(wf_sql.workflow_nodes, flow_id)
    by_step_key = {row["step_key"]: row for row in node_rows}
    assert by_step_key["failed_p"]["absorbed"] is False, dict(by_step_key["failed_p"])
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "failed"

    join_state = await node_state(wf_conn, wf_schema, join_id)
    rendered = "\n".join(
        stuck_lines(
            FlowNodeRow(
                step_key="join",
                status=str(join_state["status"]),
                deps_pending=int(join_state["deps_pending"]),
                blocking_reason=join_state["metadata"].get("blocking_reason"),
                error_class=CANCEL_ORIGIN_PARENT_CANCELLED,
                cancelled_parent=join_state["metadata"].get("cancelled_parent"),
                cancelled_step=join_state["metadata"].get("cancelled_step"),
            ),
            str(flow_id),
        )
    )
    assert "the run ends 'cancelled'" not in rendered, rendered


async def test_failed_required_parent_precedes_a_cancelled_parent(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A non-absorbing failure owns the row when a cancelled parent coexists:
    the two update arms must not both write it, and the run must fail rather
    than laundering the failure into a cancelled-parent resolution."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="failed")
    cancelled = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed, flow_id, policy="fail_closed")
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled, flow_id, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, failed, "failed")
    await _set_status(wf_conn, wf_schema, cancelled, "cancelled")

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.blocked_required == 1, summary
    assert summary.cancelled_parent == 0, summary
    assert summary.flow_fenced == 0, summary
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["status"] == "pending", state
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    assert state["metadata"].get("failed_parent") == str(failed), state
    assert "cancelled_parent" not in state["metadata"], state
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "failed"
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


@pytest.mark.integration
async def test_terminal_flow_fence_owns_a_join_with_a_cancelled_parent(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The new arm is live-flow-only: an already-terminal run keeps the
    existing flow-fenced resolution rather than acquiring a second cancel
    origin after the operator's verdict."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled, flow_id, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, cancelled, "cancelled")
    await _set_status(wf_conn, wf_schema, flow_id, "cancelled")

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.cancelled_parent == 0, summary
    assert summary.flow_fenced == 1, summary
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["status"] == "pending", state
    assert state["metadata"].get("blocking_reason") == "flow_dead", state
    assert state["metadata"].get("cancelled_parent") is None, state
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


@pytest.mark.integration
async def test_flow_fenced_absorbing_parent_is_not_called_non_absorbing(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The terminal-flow fence attributes a failure-terminal parent even on
    an absorbing edge; the why-stuck copy must describe the row it actually
    wrote, not only the live-flow fail-closed heal."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    crashed = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, crashed, flow_id, policy="collect")
    unrelated_failure = await seed_running_node(
        wf_conn, wf_schema, flow_id, step_key="unrelated_failure"
    )
    await _set_status(wf_conn, wf_schema, crashed, "crashed")
    await _set_status(wf_conn, wf_schema, unrelated_failure, "failed")
    await _set_status(wf_conn, wf_schema, flow_id, "failed")

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.flow_fenced == 1, summary
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    rendered = "\n".join(
        stuck_lines(
            FlowNodeRow(
                step_key="join",
                status=str(state["status"]),
                deps_pending=int(state["deps_pending"]),
                blocking_reason=state["metadata"].get("blocking_reason"),
                failed_parent=state["metadata"].get("failed_parent"),
            ),
            str(flow_id),
        )
    )
    assert str(crashed) in rendered, rendered
    assert "non-absorbing" not in rendered, rendered


@pytest.mark.integration
async def test_flow_fenced_parent_on_cancelled_run_gets_no_retry_remedy(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A failed parent named by the terminal-flow fence is not retryable when
    the operator already cancelled the run; the remedy must not send the
    responder into the cancelled-root refusal."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed, flow_id, policy="collect")
    await _set_status(wf_conn, wf_schema, failed, "failed")
    await _set_status(wf_conn, wf_schema, flow_id, "cancelled")

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.flow_fenced == 1, summary
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    rendered = "\n".join(
        stuck_lines(
            FlowNodeRow(
                step_key="join",
                status=str(state["status"]),
                deps_pending=int(state["deps_pending"]),
                blocking_reason=state["metadata"].get("blocking_reason"),
                failed_parent=state["metadata"].get("failed_parent"),
            ),
            str(flow_id),
        )
    )
    assert "remedy: retry the failed upstream node" not in rendered, rendered
    assert "cancelled root" in rendered, rendered
    with pytest.raises(WorkflowRunError, match="cancelled"):
        await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="extract")


async def test_cancelled_parent_resolution_rolls_back_with_a_late_fault(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The pass is one transaction: a connection failure in its maintenance leg
    rolls back the new cancelled-parent resolution (its terminal write and its
    event) together with the fire and its outbox rows. The retry through the
    same pool commits each of them exactly once — no half-resolution may
    commit, and no resolution may be stranded by the failed pass."""
    cancelled_flow = await seed_flow(wf_conn, wf_schema)
    cancelled = await seed_running_node(wf_conn, wf_schema, cancelled_flow, step_key="cancelled")
    unreachable = await seed_join(wf_conn, wf_schema, cancelled_flow, step_key="join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, unreachable, cancelled, cancelled_flow, policy="fail_closed"
    )
    await _set_status(wf_conn, wf_schema, cancelled, "cancelled")

    fire_flow = await seed_flow(wf_conn, wf_schema)
    succeeded = await seed_running_node(wf_conn, wf_schema, fire_flow, step_key="ok")
    firing = await seed_join(
        wf_conn,
        wf_schema,
        fire_flow,
        step_key="fired",
        deps=1,
        consumers=[
            {
                "step_key": "downstream",
                "actor": "wf",
                "queue": "default",
                "payload": {"next": True},
                "map_index": None,
            }
        ],
    )
    await _seed_policy_edge(wf_conn, wf_schema, firing, succeeded, fire_flow, policy="collect")
    await _set_status(wf_conn, wf_schema, succeeded, "succeeded")

    # The pass's maintenance leg fails at the connection boundary, after the
    # rederive's stamps and the fire arm's fire + outbox rows.
    faulting_pool = StatementFaultPool(wf_pool, fault_statement=wf_sql.workflow_root_maintain)
    with pytest.raises(asyncpg.InterfaceError, match="the connection dropped mid-pass"):
        await sweep_join_rederive(faulting_pool, wf_sql)
    assert faulting_pool.faulted, (
        "the fault never fired — the pass never reached its maintenance leg"
    )
    # The fault landed AFTER the writes whose rollback is under test: a pass
    # that faulted before the fire arm would make every assertion below pass
    # vacuously.
    assert wf_sql.sweep_fire in faulting_pool.observed
    assert wf_sql.outbox_insert in faulting_pool.observed

    state = await node_state(wf_conn, wf_schema, unreachable)
    assert state["status"] == "pending", state
    assert state["metadata"].get("blocking_reason") == "join", state
    assert "cancelled_parent" not in state["metadata"], state
    assert await fire_count(wf_conn, wf_schema, firing) == 0
    assert await outbox_count(wf_conn, wf_schema, firing) == 0
    events = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change'",
        unreachable,
    )
    assert events == 0

    # The fault cleared: the same pass resolves the cancelled child and fires
    # the join, each exactly once.
    healed = await sweep_join_rederive(wf_pool, wf_sql)
    assert healed.cancelled_parent == 1, healed
    assert [f.join_job_id for f in healed.fired] == [firing], healed

    resolved = await node_state(wf_conn, wf_schema, unreachable)
    assert resolved["status"] == "cancelled", resolved
    assert resolved["metadata"].get("cancelled_parent") == str(cancelled), resolved
    error_class = await wf_conn.fetchval(
        f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', unreachable
    )
    assert error_class == CANCEL_ORIGIN_PARENT_CANCELLED, error_class
    assert await fire_count(wf_conn, wf_schema, firing) == 1
    assert await outbox_count(wf_conn, wf_schema, firing) == 1
    events = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change'",
        unreachable,
    )
    assert events == 1


@pytest.mark.parametrize("policy", ["collect", "maybe"])
@pytest.mark.parametrize("join_error_class", ["WorkflowCancelled", None])
async def test_operator_cancelled_join_keeps_its_absorption_semantics(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
    join_error_class: str | None,
) -> None:
    """The absorption fence is SCOPED to the sweep's own cancel origin.

    An operator-cancelled join (``error_class='WorkflowCancelled'``) — and the
    crash-during-cancel shape (``error_class IS NULL``, pinning the
    ``IS NOT DISTINCT FROM`` 3-valued-logic guard) — keeps absorbing a failed
    ``collect`` / ``maybe`` sibling exactly as it did before the sweep started
    terminalizing unreachable joins, so already-persisted operator-cancelled
    runs keep deriving the ``cancelled`` their own root carries. A blanket
    ``status <> 'cancelled'`` leg would flip them to ``failed`` and move their
    gauge rows from ``complete`` to ``failed``; a bare ``=`` comparison would
    falsely fence the ``NULL`` case.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="failed_p")
    operator_cancelled = await seed_running_node(
        wf_conn, wf_schema, flow_id, step_key="cancelled_p"
    )
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, operator_cancelled, flow_id, policy=policy)
    await _set_status(wf_conn, wf_schema, failed_parent, "failed")
    # The persisted shape the operator's own cancel writes (the workflow cancel's
    # node cascade, ``CANCEL_NODES_SQL_TEMPLATE``: a pending/scheduled node moves to
    # 'cancelled' with ``error_class='WorkflowCancelled'``, while a running one keeps
    # its status and takes the cancel phase), seeded directly so the case is isolated
    # from the cancel machinery — the sweep's own class never appears.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "finished_at = clock_timestamp(), locked_by_worker = NULL, "
        "lock_expires_at = NULL, error_class = 'WorkflowCancelled' WHERE id = $1",
        operator_cancelled,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "finished_at = clock_timestamp(), error_class = $2 WHERE id = $1",
        join_id,
        join_error_class,
    )

    node_rows = await wf_conn.fetch(wf_sql.workflow_nodes, flow_id)
    by_step_key = {row["step_key"]: row for row in node_rows}
    assert by_step_key["failed_p"]["absorbed"] is True, dict(by_step_key["failed_p"])
    # The rows-only derivation is the contract: the persisted state of an
    # operator-cancelled run keeps deriving the verdict its own root carries.
    assert await reconstruct_workflow_status(wf_conn, wf_sql, flow_id) == "cancelled"

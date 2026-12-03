# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Join-sweep cancelled-parent resolution, failed-parent attribution, and CLI remedies.

Verifies the workflow join-sweep and operator-facing status contracts:

* An unreachable pending join with a ``cancelled`` parent transitions to
  ``status='cancelled'`` in ``REDERIVE_SWEEP_SQL`` (stripping
  ``wf_emit_reservation``, stamping ``cancelled_parent`` / ``cancelled_step``,
  recording a ``job_events`` ``state_change`` row, and reporting
  ``SweepResult.cancelled_parent``).
* Cancelling an unreachable join cascades across nested joins, lets root
  maintenance and ``reconstruct_workflow_status`` converge to ``'cancelled'``,
  removes the row from ``jobs_wf_join_fire_probe_idx`` so later healthy joins
  still fire, and resolves the post-retry state when a failed parent succeeds
  beside a peer the fail-closed cascade already cancelled.
* A cancelled join on a ``collect`` or ``maybe`` edge never absorbs a failed
  sibling (``_child_unfenced_predicate``).
* ``REDERIVE_SWEEP_SQL`` (``blocked_required`` and ``flow_fenced``) and
  ``WORKFLOW_ROOT_MAINTAIN_SQL`` (``fenced_waiters``) stamp
  ``metadata.failed_parent`` and ``metadata.failed_step`` for ``failed``,
  ``crashed``, and ``abandoned`` parents.
* Root maintenance stamps the run's cause on the converging ``__flow__`` root:
  ``error_class='CancelledByCancelledParent'`` plus a message naming the graph
  origin when a swept join is why the run stopped, and never fabricates one
  when no join was swept. An operator cancel stamps the root terminal itself,
  so maintenance (running roots only) never touches its marker. The reopen
  after ``taskq flows retry`` clears the previous episode's marker.
* ``WORKFLOW_NODES_SQL`` → ``taskq flows status`` → ``stuck_lines`` render
  ``metadata.failed_step`` beside the failed parent's id and disclose the
  cancelled co-parent cascade, and the same read path names a swept cancelled
  join and its parent.
* ``stuck_lines`` and ``taskq flows retry`` report truthful operator guidance
  for ``crashed`` and ``abandoned`` nodes, which ``retry_workflow_node`` cannot
  re-arm.
"""

from __future__ import annotations

import json
from asyncio import to_thread
from typing import Any

import asyncpg
import pytest
from typer.testing import CliRunner

from taskq.backend._protocol import JobId
from taskq.cli import app
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED, CANCEL_ORIGIN_PEER_FAILURE
from taskq.testing.assertions import plain_cli_output
from taskq.workflows import WorkflowRunCancelledError, retry_workflow_node
from taskq.workflows._cli import FlowNodeRow, stuck_lines
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._status import reconstruct_workflow_status
from taskq.workflows._sweep import sweep_join_rederive
from tests._wf_fixtures import (
    fire_count,
    node_state,
    seed_flow,
    seed_join,
    seed_running_node,
)

CLI_RUNNER = CliRunner()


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


async def _set_terminal_status(
    conn: asyncpg.Connection,
    schema: str,
    job_id: JobId,
    status: str,
    *,
    error_class: str | None = None,
) -> None:
    await conn.execute(
        f'UPDATE "{schema}".jobs '
        f'SET status = $2::"{schema}".job_status, '
        "finished_at = clock_timestamp(), "
        "locked_by_worker = NULL, "
        "lock_expires_at = NULL, "
        "error_class = COALESCE($3, error_class) "
        "WHERE id = $1",
        job_id,
        status,
        error_class,
    )


@pytest.mark.integration
@pytest.mark.parametrize("policy", ["fail_closed", "collect", "maybe"])
async def test_cancelled_parent_cancels_unreachable_join_and_finalizes_root(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """A pending join with a cancelled parent is cancelled by REDERIVE_SWEEP_SQL
    on every edge policy, stripping emit reservations, recording parent
    attribution and a state_change event, and allowing root terminalization."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled_p")
    succeeded_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok_p")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        'SET metadata = metadata || \'{"wf_emit_reservation": {"version": 1, "width": 2}}\'::jsonb '
        "WHERE id = $1",
        join_id,
    )
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, succeeded_parent, flow_id, policy=policy)
    await _set_terminal_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_terminal_status(wf_conn, wf_schema, succeeded_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.cancelled_parent == 1, summary
    assert summary.reconciled == 0, summary
    assert summary.firable == 0, summary
    assert summary.fired == (), summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    join_row = await wf_conn.fetchrow(
        f'SELECT status, finished_at, error_class, deps_pending, metadata FROM "{wf_schema}".jobs '
        "WHERE id = $1",
        join_id,
    )
    assert join_row is not None
    metadata = (
        join_row["metadata"]
        if isinstance(join_row["metadata"], dict)
        else json.loads(join_row["metadata"] or "{}")
    )
    assert join_row["status"] == "cancelled", dict(join_row)
    assert join_row["finished_at"] is not None, dict(join_row)
    assert join_row["error_class"] == CANCEL_ORIGIN_PARENT_CANCELLED, dict(join_row)
    assert "wf_emit_reservation" not in metadata, metadata
    assert metadata.get("cancelled_parent") == str(cancelled_parent), metadata
    assert metadata.get("cancelled_step") == "cancelled_p", metadata
    # the joined-row family marker is RETAINED (the map-progress readers
    # exclude fan-in rows by it); the row's terminal status is what stops it
    # reading as a block or a wait.
    assert metadata.get("blocking_reason") == "join", metadata

    event_row = await wf_conn.fetchrow(
        f'SELECT kind, detail FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change' ORDER BY occurred_at DESC LIMIT 1",
        join_id,
    )
    assert event_row is not None, "cancelled join transition must write a state_change job_event"
    detail = (
        event_row["detail"]
        if isinstance(event_row["detail"], dict)
        else json.loads(event_row["detail"] or "{}")
    )
    assert detail.get("from_state") == "pending", detail
    assert detail.get("to_state") == "cancelled", detail
    assert detail.get("error_class") == CANCEL_ORIGIN_PARENT_CANCELLED, detail
    assert detail.get("cancelled_parent") == str(cancelled_parent), detail
    assert detail.get("cancelled_step") == "cancelled_p", detail

    root_state = await node_state(wf_conn, wf_schema, flow_id)
    assert root_state["status"] == "cancelled", root_state
    assert await reconstruct_workflow_status(wf_conn, wf_sql, flow_id) == "cancelled"

    rendered = stuck_lines(
        FlowNodeRow(
            step_key="join",
            status=str(join_row["status"]),
            deps_pending=int(join_row["deps_pending"]),
            blocking_reason=metadata.get("blocking_reason"),
            error_class=join_row["error_class"],
            cancelled_parent=metadata.get("cancelled_parent"),
            cancelled_step=metadata.get("cancelled_step"),
        ),
        str(flow_id),
    )
    joined = "\n".join(rendered)
    # the swept join is NAMED as what it is: a graph cancel, not a healthy
    # join-wait, and not a retry target.
    assert "CANCELLED" in joined and CANCEL_ORIGIN_PARENT_CANCELLED in joined, joined
    assert str(cancelled_parent) in joined, joined
    assert "JOIN-WAIT" not in joined, joined
    assert "the join fires when its parents finalize" not in joined, joined
    assert "taskq flows retry" not in joined, joined


@pytest.mark.integration
@pytest.mark.parametrize("policy", ["collect", "maybe"])
async def test_cancelled_join_does_not_absorb_failed_sibling_on_absorbing_policy(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """A cancelled join on a collect or maybe edge never delivers its fan-in
    and must not mark a failed sibling as absorbed."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="failed_p")
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="cancelled_p")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy=policy)
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, "failed")
    await _set_terminal_status(wf_conn, wf_schema, cancelled_parent, "cancelled")

    await sweep_join_rederive(wf_pool, wf_sql)

    join_state = await node_state(wf_conn, wf_schema, join_id)
    assert join_state["status"] == "cancelled", join_state
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    node_rows = await wf_conn.fetch(wf_sql.workflow_nodes, flow_id)
    by_step_key = {row["step_key"]: row for row in node_rows}
    assert by_step_key["failed_p"]["absorbed"] is False, dict(by_step_key["failed_p"])

    root_state = await node_state(wf_conn, wf_schema, flow_id)
    assert root_state["status"] == "failed", root_state
    root_error_class = await wf_conn.fetchval(
        f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_error_class == "UnabsorbedNodeFailure", root_error_class
    assert await reconstruct_workflow_status(wf_conn, wf_sql, flow_id) == "failed"


@pytest.mark.integration
async def test_cancelled_parent_cascades_across_nested_joins_and_reports_work(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Cancelling an upstream join cascades to downstream joins on subsequent
    passes and reports cancelled_parent work for bounded draining."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="root_p")
    upstream_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="join_1", deps=1)
    downstream_join = await seed_join(wf_conn, wf_schema, flow_id, step_key="join_2", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, upstream_join, cancelled_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(
        wf_conn, wf_schema, downstream_join, upstream_join, flow_id, policy="fail_closed"
    )
    await _set_terminal_status(wf_conn, wf_schema, cancelled_parent, "cancelled")

    first_pass = await sweep_join_rederive(wf_pool, wf_sql)
    assert first_pass.cancelled_parent == 1, first_pass
    assert (await node_state(wf_conn, wf_schema, upstream_join))["status"] == "cancelled"

    second_pass = await sweep_join_rederive(wf_pool, wf_sql)
    assert second_pass.cancelled_parent == 1, second_pass
    assert (await node_state(wf_conn, wf_schema, downstream_join))["status"] == "cancelled"
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "cancelled"


@pytest.mark.integration
async def test_retry_of_failed_parent_resolves_join_with_cancelled_peer(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A failed parent's retry cannot revive a join the fail-closed cascade
    left with a cancelled co-parent: the co-parent resolves no edge, so once the
    retried parent succeeds the sweep terminalizes the join and the run
    ``cancelled`` — and the run's verdict names that graph origin (the stale
    failure-episode marker is cleared by the reopen, not carried onto the
    cancelled root)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    cancelled_peer = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, failed_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, cancelled_peer, flow_id, policy="fail_closed"
    )
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, "failed")
    await _set_terminal_status(
        wf_conn, wf_schema, cancelled_peer, "cancelled", error_class=CANCEL_ORIGIN_PEER_FAILURE
    )

    await sweep_join_rederive(wf_pool, wf_sql)
    blocked = await node_state(wf_conn, wf_schema, join_id)
    assert blocked["metadata"].get("blocking_reason") == "failed_parent", blocked
    assert blocked["metadata"].get("failed_parent") == str(failed_parent), blocked
    assert blocked["metadata"].get("failed_step") == "a", blocked
    failed_root = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert failed_root is not None
    assert failed_root["status"] == "failed", dict(failed_root)
    assert failed_root["error_class"] == "UnabsorbedNodeFailure", dict(failed_root)

    reopened = await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="a")
    assert reopened == 1
    # the reopen starts a fresh episode: the failed run's verdict is not left on
    # the running root.
    live_root = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert live_root is not None
    assert live_root["status"] == "running", dict(live_root)
    assert live_root["error_class"] is None, dict(live_root)
    assert live_root["error_message"] is None, dict(live_root)

    await _set_terminal_status(wf_conn, wf_schema, failed_parent, "succeeded")
    await sweep_join_rederive(wf_pool, wf_sql)

    final_join = await node_state(wf_conn, wf_schema, join_id)
    assert final_join["status"] == "cancelled", final_join
    assert final_join["metadata"].get("cancelled_parent") == str(cancelled_peer), final_join
    assert final_join["metadata"].get("cancelled_step") == "b", final_join
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    final_root = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert final_root is not None
    assert final_root["status"] == "cancelled", dict(final_root)
    assert final_root["error_class"] == CANCEL_ORIGIN_PARENT_CANCELLED, dict(final_root)
    verdict = WorkflowRunCancelledError(flow_id, final_root["error_message"])
    assert CANCEL_ORIGIN_PARENT_CANCELLED in str(verdict), str(verdict)


@pytest.mark.integration
async def test_sweep_batch_progresses_past_cancelled_parent_joins_to_fire_healthy_join(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A full batch_size head of cancelled-parent joins leaves the partial
    index after pass 1 so a newer healthy join behind them still fires."""
    cancelled_joins: list[JobId] = []
    cancelled_flows: list[JobId] = []
    for _ in range(2):
        flow_id = await seed_flow(wf_conn, wf_schema)
        parent_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parent")
        join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
        await _seed_policy_edge(
            wf_conn, wf_schema, join_id, parent_id, flow_id, policy="fail_closed"
        )
        await _set_terminal_status(wf_conn, wf_schema, parent_id, "cancelled")
        cancelled_joins.append(join_id)
        cancelled_flows.append(flow_id)

    healthy_flow = await seed_flow(wf_conn, wf_schema)
    parent_a = await seed_running_node(wf_conn, wf_schema, healthy_flow, step_key="a")
    parent_b = await seed_running_node(wf_conn, wf_schema, healthy_flow, step_key="b")
    healthy_join = await seed_join(wf_conn, wf_schema, healthy_flow, step_key="join", deps=2)
    await _seed_policy_edge(
        wf_conn, wf_schema, healthy_join, parent_a, healthy_flow, policy="fail_closed"
    )
    await _seed_policy_edge(
        wf_conn, wf_schema, healthy_join, parent_b, healthy_flow, policy="fail_closed"
    )
    await _set_terminal_status(wf_conn, wf_schema, parent_a, "succeeded")
    await _set_terminal_status(wf_conn, wf_schema, parent_b, "succeeded")

    for _ in range(3):
        await sweep_join_rederive(wf_pool, wf_sql, batch_size=len(cancelled_joins))

    assert await fire_count(wf_conn, wf_schema, healthy_join) == 1
    for join_id, flow_id in zip(cancelled_joins, cancelled_flows, strict=True):
        assert (await node_state(wf_conn, wf_schema, join_id))["status"] == "cancelled"
        assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "cancelled"


@pytest.mark.integration
@pytest.mark.parametrize("terminal_status", ["failed", "crashed", "abandoned"])
async def test_blocked_required_stamps_failed_parent_and_step_for_all_failure_terminals(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
) -> None:
    """REDERIVE_SWEEP_SQL::blocked_required records metadata.failed_parent and
    metadata.failed_step for failed, crashed, and abandoned parents."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    succeeded_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="classify")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, failed_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, succeeded_parent, flow_id, policy="fail_closed"
    )
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, terminal_status)
    await _set_terminal_status(wf_conn, wf_schema, succeeded_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.blocked_required == 1, summary
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    assert state["metadata"].get("failed_parent") == str(failed_parent), state
    assert state["metadata"].get("failed_step") == "extract", state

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
    assert str(failed_parent) in rendered, rendered
    assert "named on the record" in rendered.lower(), rendered


@pytest.mark.integration
@pytest.mark.parametrize("terminal_status", ["crashed", "abandoned"])
async def test_flow_fenced_attributes_crashed_and_abandoned_parents(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
) -> None:
    """REDERIVE_SWEEP_SQL::flow_fenced attributes crashed and abandoned parents
    on already-terminal flows instead of falling back to flow_dead."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    await _set_terminal_status(wf_conn, wf_schema, flow_id, "failed")
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    live_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="other")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy="collect")
    await _seed_policy_edge(wf_conn, wf_schema, join_id, live_parent, flow_id, policy="collect")
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, terminal_status)

    summary = await sweep_join_rederive(wf_pool, wf_sql)

    assert summary.flow_fenced == 1, summary
    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    assert state["metadata"].get("failed_parent") == str(failed_parent), state
    assert state["metadata"].get("failed_step") == "extract", state


@pytest.mark.integration
@pytest.mark.parametrize("terminal_status", ["crashed", "abandoned"])
async def test_root_maintain_fenced_waiters_attributes_crashed_and_abandoned_parents(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    terminal_status: str,
) -> None:
    """WORKFLOW_ROOT_MAINTAIN_SQL::fenced_waiters attributes crashed and
    abandoned parents when terminalizing a flow root."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_sibling = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="unrelated")
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    succeeded_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="classify")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy="collect")
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, succeeded_parent, flow_id, policy="collect"
    )
    await _set_terminal_status(wf_conn, wf_schema, failed_sibling, "failed")
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, terminal_status)
    await _set_terminal_status(wf_conn, wf_schema, succeeded_parent, "succeeded")

    row = await wf_conn.fetchrow(wf_sql.workflow_root_maintain, 50)
    assert row is not None and int(row["roots_updated"]) == 1, row
    assert int(row["flow_fenced"]) == 1, row

    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state
    assert state["metadata"].get("failed_parent") == str(failed_parent), state
    assert state["metadata"].get("failed_step") == "extract", state


@pytest.mark.parametrize("status", ["crashed", "abandoned"])
def test_crashed_and_abandoned_stuck_lines_do_not_prescribe_flows_retry(
    status: str,
) -> None:
    """stuck_lines must not prescribe `remedy: taskq flows retry` for crashed
    or abandoned nodes because retry_workflow_node only re-arms status='failed'."""
    row = FlowNodeRow(
        step_key="extract",
        status=status,
        error_class="WorkerCrashed",
        error_message="lock expired",
        max_attempts=2,
        attempt=2,
    )

    rendered = "\n".join(stuck_lines(row, "run-1"))

    assert "WorkerCrashed" in rendered, rendered
    assert "remedy: taskq flows retry" not in rendered, rendered


@pytest.mark.integration
@pytest.mark.parametrize("status", ["crashed", "abandoned"])
async def test_flows_retry_refusal_does_not_call_crashed_or_abandoned_node_live(
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    *,
    status: str,
) -> None:
    """`taskq flows retry` on a crashed or abandoned node must exit non-zero
    without falsely claiming the node is live."""
    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)

    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    await _set_terminal_status(wf_conn, wf_schema, node_id, status)

    result = await to_thread(CLI_RUNNER.invoke, app, ["flows", "retry", str(flow_id), "extract"])

    assert result.exit_code == 1, result.output
    output = plain_cli_output(result.output)
    assert "nothing re-opened" in output, output
    assert "is live (not terminal-failed)" not in output, output


@pytest.mark.integration
async def test_swept_cancelled_root_preserves_graph_origin_for_verdict(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Root maintenance must stamp CancelledByCancelledParent and a truthful
    error_message when a swept unreachable join cancels a run, so
    WorkflowRunCancelledError carries the graph origin."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="extract.join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy="fail_closed"
    )
    await _set_terminal_status(wf_conn, wf_schema, cancelled_parent, "cancelled")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.cancelled_parent == 1, summary

    root = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root is not None
    assert root["status"] == "cancelled", dict(root)
    assert root["error_class"] == CANCEL_ORIGIN_PARENT_CANCELLED, dict(root)
    verdict = WorkflowRunCancelledError(flow_id, root["error_message"])
    assert CANCEL_ORIGIN_PARENT_CANCELLED in str(verdict), (
        f"run-level cancelled verdict lost graph origin: {str(verdict)!r}, root={dict(root)}"
    )
    root_event = await wf_conn.fetchrow(
        f'SELECT detail FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change' ORDER BY occurred_at DESC LIMIT 1",
        flow_id,
    )
    assert root_event is not None
    root_detail = (
        root_event["detail"]
        if isinstance(root_event["detail"], dict)
        else json.loads(root_event["detail"] or "{}")
    )
    assert root_detail.get("reason") == "workflow-maintained", root_detail
    assert root_detail.get("error_class") == CANCEL_ORIGIN_PARENT_CANCELLED, root_detail


@pytest.mark.integration
async def test_flows_status_failed_parent_names_failed_step_and_warns_about_cancelled_coparents(
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """`taskq flows status` on a failed_parent join must render metadata.failed_step
    alongside the failed_parent UUID and disclose that retrying only the failed
    parent leaves the join unreachable if fail-closed cascade cancelled co-parents."""
    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)

    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    peer_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="enrich")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="extract.join", deps=2)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, failed_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(wf_conn, wf_schema, join_id, peer_parent, flow_id, policy="fail_closed")
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, "failed")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        f"SET status = 'cancelled'::\"{wf_schema}\".job_status, "
        "finished_at = clock_timestamp(), locked_by_worker = NULL, "
        "lock_expires_at = NULL, error_class = $2 WHERE id = $1",
        peer_parent,
        CANCEL_ORIGIN_PEER_FAILURE,
    )

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.blocked_required == 1, summary

    result = await to_thread(CLI_RUNNER.invoke, app, ["flows", "status", str(flow_id)])

    assert result.exit_code == 0, result.output
    output = plain_cli_output(result.output)
    join_section_idx = output.find("extract.join: BLOCKED — failed_parent")
    assert join_section_idx != -1, output
    join_section = output[join_section_idx:]
    assert f"{failed_parent} (step extract)" in join_section, join_section
    lower_section = join_section.lower()
    assert any(term in lower_section for term in ("co-parent", "coparent", "peer")), (
        f"failed_parent remedy must disclose cancelled co-parent cascade behaviour:\n{join_section}"
    )


@pytest.mark.integration
async def test_flows_status_names_the_swept_cancelled_join_and_its_parent(
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The swept cancelled join read through the operator's own front door.

    ``WORKFLOW_NODES_SQL``'s projection of ``metadata.cancelled_parent`` /
    ``metadata.cancelled_step`` and ``taskq.cli._flows_status``'s population of
    those fields are only proven connected by a real read: dropping either link
    renders a swept join as the healthy join-wait ("the join fires when its
    parents finalize"), which is the misdiagnosis the arm exists to end.
    """
    monkeypatch.setenv("TASKQ_PG_DSN", module_pg_schema.pg_dsn)
    monkeypatch.setenv("TASKQ_SCHEMA_NAME", module_pg_schema.schema_name)

    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="fetch")
    succeeded_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="classify")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="extract.join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, succeeded_parent, flow_id, policy="fail_closed"
    )
    await _set_terminal_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_terminal_status(wf_conn, wf_schema, succeeded_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.cancelled_parent == 1, summary

    result = await to_thread(CLI_RUNNER.invoke, app, ["flows", "status", str(flow_id)])

    assert result.exit_code == 0, result.output
    output = plain_cli_output(result.output)
    assert "status: cancelled" in output, output
    assert "CANCELLED" in output, output
    assert CANCEL_ORIGIN_PARENT_CANCELLED in output, output
    assert (
        "the cancelled parent, NAMED on the record "
        f"(metadata.cancelled_parent): {cancelled_parent} (step fetch)" in output
    ), output
    # never the healthy join-wait story, and never a retry the cancelled
    # parent cannot satisfy.
    assert "JOIN-WAIT" not in output, output
    assert "the join fires when its parents finalize" not in output, output
    assert "taskq flows retry" not in output, output


@pytest.mark.integration
async def test_cancelled_root_without_a_swept_join_is_not_labelled_a_graph_stop(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A run that converges ``cancelled`` with no swept
    ``CancelledByCancelledParent`` node keeps its reasonless shape: root
    maintenance must not fabricate the graph-origin marker when no join was
    cancelled by the sweep."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    await _set_terminal_status(wf_conn, wf_schema, node_id, "cancelled")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.cancelled_parent == 0, summary

    root = await wf_conn.fetchrow(
        f'SELECT status, error_class, error_message FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root is not None
    assert root["status"] == "cancelled", dict(root)
    assert root["error_class"] is None, dict(root)
    assert root["error_message"] is None, dict(root)
    root_event = await wf_conn.fetchrow(
        f'SELECT detail FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change' ORDER BY occurred_at DESC LIMIT 1",
        flow_id,
    )
    assert root_event is not None
    root_detail = (
        root_event["detail"]
        if isinstance(root_event["detail"], dict)
        else json.loads(root_event["detail"] or "{}")
    )
    assert root_detail.get("reason") == "workflow-maintained", root_detail
    assert "error_class" not in root_detail, root_detail

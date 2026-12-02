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
from taskq.constants import CANCEL_ORIGIN_PARENT_CANCELLED
from taskq.testing.assertions import plain_cli_output
from taskq.workflows import retry_workflow_node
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
) -> None:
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

    assert getattr(summary, "cancelled_parent", 0) == 1, summary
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
    assert await reconstruct_workflow_status(wf_conn, wf_sql, flow_id) == "failed"


@pytest.mark.integration
@pytest.mark.parametrize("policy", ["collect", "maybe"])
async def test_operator_cancelled_join_keeps_its_absorption_semantics(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    *,
    policy: str,
) -> None:
    """The absorption fence is SCOPED to the sweep's own cancel origin: an
    operator-cancelled join (``WorkflowCancelled``) keeps absorbing a failed
    ``collect``/``maybe`` sibling, exactly as it did before the sweep started
    terminalizing unreachable joins.

    The blanket ``status <> 'cancelled'`` leg would have flipped every
    already-persisted operator-cancelled run whose node had failed
    pre-cancel from derived ``'cancelled'`` (matching its root) to
    ``'failed'`` (contradicting it) and every ``state="complete"`` gauge row
    to ``''failed'``."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="failed_p")
    operator_cancelled = await seed_running_node(
        wf_conn, wf_schema, flow_id, step_key="cancelled_p"
    )
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, failed_parent, flow_id, policy=policy)
    await _seed_policy_edge(wf_conn, wf_schema, join_id, operator_cancelled, flow_id, policy=policy)
    await _set_terminal_status(wf_conn, wf_schema, failed_parent, "failed")
    # the operator's own cancel: the workflow cancel's error class, never the
    # sweep's.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "finished_at = clock_timestamp(), locked_by_worker = NULL, "
        "lock_expires_at = NULL, error_class = 'WorkflowCancelled' WHERE id = $1",
        operator_cancelled,
    )
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "finished_at = clock_timestamp(), error_class = 'WorkflowCancelled' WHERE id = $1",
        join_id,
    )

    node_rows = await wf_conn.fetch(wf_sql.workflow_nodes, flow_id)
    by_step_key = {row["step_key"]: row for row in node_rows}
    assert by_step_key["failed_p"]["absorbed"] is True, dict(by_step_key["failed_p"])
    assert await reconstruct_workflow_status(wf_conn, wf_sql, flow_id) == "cancelled"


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
    assert getattr(first_pass, "cancelled_parent", 0) == 1, first_pass
    assert (await node_state(wf_conn, wf_schema, upstream_join))["status"] == "cancelled"

    second_pass = await sweep_join_rederive(wf_pool, wf_sql)
    assert getattr(second_pass, "cancelled_parent", 0) == 1, second_pass
    assert (await node_state(wf_conn, wf_schema, downstream_join))["status"] == "cancelled"
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "cancelled"


@pytest.mark.integration
async def test_retry_of_failed_parent_resolves_join_with_cancelled_peer(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Retrying a failed parent whose sibling was cancelled by the fail-closed
    cascade must converge the unreachable join and root to cancelled once the
    retried parent succeeds."""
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
    await _set_terminal_status(wf_conn, wf_schema, cancelled_peer, "cancelled")

    await sweep_join_rederive(wf_pool, wf_sql)
    assert (await node_state(wf_conn, wf_schema, join_id))["metadata"].get("blocking_reason") == (
        "failed_parent"
    )
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "failed"

    reopened = await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="a")
    assert reopened == 1

    await _set_terminal_status(wf_conn, wf_schema, failed_parent, "succeeded")
    await sweep_join_rederive(wf_pool, wf_sql)

    assert (await node_state(wf_conn, wf_schema, join_id))["status"] == "cancelled"
    assert (await node_state(wf_conn, wf_schema, flow_id))["status"] == "cancelled"
    assert await fire_count(wf_conn, wf_schema, join_id) == 0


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

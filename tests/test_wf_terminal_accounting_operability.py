# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""The operator's record for the sweep's terminal-accounting stamps.

``docs/guides/workflows.md`` (the ``metadata.blocking_reason`` table) and
``docs/guides/runbooks.md`` (``## TaskQWorkflowBlockedStuck``) state, for
``blocking_reason='failed_parent'``, that *"the parent's id is stamped beside
it in ``metadata.failed_parent``"* / *"the record names the parent"* — and
``docs/guides/workflows.md``'s ``'join'`` entry calls that marker *"a HEALTHY
join-wait (fires when its parents finalize)"*.

Both statements are checked here against the rows the sweep actually writes
for the two terminal classes the shared parent-edge predicate
(``_sql_status.join_parent_unresolved_predicate`` /
``join_parent_failed_required_predicate``) newly routes:

* a ``crashed``/``abandoned`` parent on a non-absorbing edge — the
  ``blocked_required`` arm stamps ``'failed_parent'``;
* a ``cancelled`` parent — the row keeps the ``'join'`` sentinel with its
  counter still reserved, on a flow whose root is not terminal.

Both surfaces are read through the same code the operator drives:
``taskq.workflows._cli.stuck_lines`` (``taskq flows status``'s why-stuck
rendering, the runbook's own pointer) over the row state the sweep left, and
the row's metadata as the runbook's confirmation query reads it.
"""

from __future__ import annotations

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows._cli import FlowNodeRow, stuck_lines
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

_RUN_ID = "8a1f4c22-7d3e-4b19-9c55-1e0d2f3a4b6c"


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
    """The ledger state directly (the production producer of ``crashed`` /
    ``abandoned`` is the out-of-band reclaim sweep, and of ``cancelled`` the
    cooperative unwind — neither is the subject here)."""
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


def _node_row(
    step_key: str, state: dict[str, object], *, error_class: str | None = None
) -> FlowNodeRow:
    """The row ``taskq flows status`` reads, built from the persisted columns
    the CLI's own query selects (``WORKFLOW_NODES_SQL``)."""
    metadata = state["metadata"]
    assert isinstance(metadata, dict)
    return FlowNodeRow(
        step_key=step_key,
        status=str(state["status"]),
        deps_pending=int(state["deps_pending"]),  # pyright: ignore[reportArgumentType]  # Why: node_state widens to object.
        blocking_reason=metadata.get("blocking_reason"),
        failed_parent=metadata.get("failed_parent"),
        cancelled_parent=metadata.get("cancelled_parent"),
        cancelled_step=metadata.get("cancelled_step"),
        error_class=error_class,
    )


async def test_failed_parent_stamp_names_the_parent_the_operator_needs(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A ``crashed`` parent on a ``fail_closed`` edge is stamped
    ``blocking_reason='failed_parent'`` by the sweep's ``blocked_required``
    arm — the arm the shared predicate widened to the whole failure class.

    The guide promises the record carries the parent's identity beside that
    reason, and the CLI prints it as *"the failed parent, NAMED on the
    record"* precisely so the responder is not sent "hunting through the
    run's other nodes". The stamp here is a bare reason: ``metadata`` holds
    no ``failed_parent``, the CLI silently omits its identity line, and the
    operator cannot tell WHICH parent died without reconstructing the
    ``wf_edge`` walk by hand.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    crashed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="classify")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="extract.join", deps=2)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, crashed_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_parent, flow_id, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, crashed_parent, "crashed")
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    summary = await sweep_join_rederive(wf_pool, wf_sql)
    assert summary.blocked_required == 1, summary
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["metadata"].get("blocking_reason") == "failed_parent", state

    rendered = "\n".join(stuck_lines(_node_row("extract.join", state), _RUN_ID))
    assert str(crashed_parent) in rendered, (
        "THE STAMP WITHOUT ITS PARENT: the sweep stamped blocking_reason="
        f"'failed_parent' but nothing on the row names the parent it blocked "
        f"on (metadata={state['metadata']!r}). docs/guides/workflows.md's "
        "blocking_reason table promises \"the parent's id is stamped beside "
        "it in metadata.failed_parent\" and runbooks.md's "
        'TaskQWorkflowBlockedStuck says "the record names the parent"; the '
        "CLI prints the identity line only when metadata.failed_parent is "
        f"set. What the operator renders instead:\n{rendered}"
    )


async def test_cancelled_parent_is_not_a_healthy_join_wait(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A ``cancelled`` parent can never resolve its join — on any policy — so
    the row must not be left reading as a healthy, still-waiting join.

    Nothing resolves that edge (the cancel resolves nothing, the failed-
    required predicate excludes ``cancelled``, and the flow fence needs a
    terminal root), so a parked ``pending`` row would be a permanent block
    while every operator surface described it as healthy: the guide's
    ``'join'`` entry is *"a HEALTHY join-wait (fires when its parents
    finalize)"* and the CLI's join-wait line promises *"the join fires when
    its parents finalize"*. The sweep terminalizes it instead, and the CLI
    names what happened and who caused it.
    """
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="extract")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="classify")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="extract.join", deps=1)
    await _seed_policy_edge(
        wf_conn, wf_schema, join_id, cancelled_parent, flow_id, policy="fail_closed"
    )
    await _seed_policy_edge(wf_conn, wf_schema, join_id, ok_parent, flow_id, policy="fail_closed")
    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    first = await sweep_join_rederive(wf_pool, wf_sql)
    assert first.fired == (), first
    # a second tick: nothing re-locks the terminal row, and nothing else fires
    second = await sweep_join_rederive(wf_pool, wf_sql)
    assert second.fired == (), second
    assert second.flow_fenced == 0, second

    state = await node_state(wf_conn, wf_schema, join_id)
    assert state["status"] == "cancelled", state
    assert state["deps_pending"] == 1, state
    assert await fire_count(wf_conn, wf_schema, join_id) == 0

    root_status = (await node_state(wf_conn, wf_schema, flow_id))["status"]
    assert root_status == "cancelled", (
        f"the cancelled-parent join must let the run converge: the root is {root_status!r}"
    )

    rendered = "\n".join(
        stuck_lines(
            _node_row(
                "extract.join",
                state,
                error_class=str(
                    await wf_conn.fetchval(
                        f'SELECT error_class FROM "{wf_schema}".jobs WHERE id = $1', join_id
                    )
                ),
            ),
            _RUN_ID,
        )
    )
    assert "the join fires when its parents finalize" not in rendered, (
        "THE FALSE ALL-CLEAR: this join's unresolved parent-edge is a "
        "CANCELLED node — no future finalize resolves it. The CLI still "
        f"promises a fire that cannot happen:\n{rendered}"
    )
    assert "JOIN-WAIT" not in rendered, rendered
    assert "CANCELLED" in rendered and "CancelledByCancelledParent" in rendered, rendered

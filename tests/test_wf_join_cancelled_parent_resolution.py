# ruff: noqa: S608  # Why: the schema is a fixture-derived test identifier; every value is $-bound.
"""Probe: the one cell of the join parent-edge contract no arm used to resolve.

``_sql_status.join_parent_unresolved_predicate`` says an edge resolves only on
a ``succeeded`` parent or on a failure terminal its policy absorbs, and names
``cancelled`` as resolving nothing. Every OTHER unresolvable class has an arm
that stamps a terminal ``blocking_reason`` and lets the run finish
(``orphan_parent``, ``failed_parent``, ``flow_dead``). A ``cancelled`` parent
had none: ``REDERIVE_SWEEP_SQL``'s ``blocked``/``blocked_required`` arms do not
match it (not a missing parent, not a failure terminal) and ``flow_fenced``
requires a terminal flow root.

So the join row rested as ``status='pending'`` + ``blocking_reason='join'`` +
``deps_pending > 0``. Two consequences followed from statements this file
drives:

* ``REDERIVE_SWEEP_SQL``'s ``locked`` CTE admits exactly that shape on every
  pass, so the row is re-locked (and, at ``batch_size``, re-charged a slot)
  forever while no arm can progress it;
* ``WORKFLOW_ROOT_MAINTAIN_SQL``'s completed/cancelled branch requires
  ``NOT has_live``, and a ``pending`` row IS live — so the run could never
  reach the ``has_cancelled`` verdict its own derivation holds for this shape.

These probes pin the property every other unresolvable class already
satisfied — that some arm gives the row a terminal resolution instead of
leaving the run live forever — which the ``cancelled_parent`` arm now does.
The edge itself stays UNRESOLVED: treating a cancel as a resolved parent would
re-open the wrong-fire defect the shared predicate closed.

The second test shows the state is REACHABLE, not theoretical: the documented
recovery for a `failed_parent` join (``taskq flows retry`` of the failed parent
→ ``retry_workflow_node``) re-opens the root and resets the descendants' stamp
to ``'join'``, but the peer the fail-closed cascade cancelled is terminal and
cannot be re-armed — so the recovery lands the sweep on exactly this cell.
"""

from __future__ import annotations

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.workflows import retry_workflow_node
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import sweep_join_rederive
from tests._wf_fixtures import node_state, seed_flow, seed_join, seed_running_node

pytestmark = pytest.mark.integration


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


async def test_join_over_a_cancelled_parent_gets_no_terminal_resolution(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    flow_id = await seed_flow(wf_conn, wf_schema)
    cancelled_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="peer")
    ok_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="ok")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    # seed_edge's DB default is the non-absorbing policy: a cancelled parent
    # resolves nothing on it, and it is not a failure terminal either.
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        join_id,
        cancelled_parent,
        flow_id,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
        join_id,
        ok_parent,
        flow_id,
    )
    await _set_status(wf_conn, wf_schema, cancelled_parent, "cancelled")
    await _set_status(wf_conn, wf_schema, ok_parent, "succeeded")

    # Every other member of the run is terminal: the join is the run's only
    # live row, exactly the state the root derivation resolves.
    for _ in range(3):
        await sweep_join_rederive(wf_pool, wf_sql)

    join_state = await node_state(wf_conn, wf_schema, join_id)
    root_state = await node_state(wf_conn, wf_schema, flow_id)

    # The sweep did its cache work: the succeeded parent's edge resolved and the
    # cancelled one never will — so the row itself is TERMINAL, not parked.
    assert join_state["deps_pending"] == 1, join_state
    assert join_state["status"] == "cancelled", (
        "after three sweep passes the join over a cancelled parent is still "
        f"{join_state['status']!r} with blocking_reason="
        f"{join_state['metadata'].get('blocking_reason')!r} and the run root is "
        f"{root_state['status']!r}: no arm gives the row a terminal resolution, "
        "so it is re-locked by every pass and the run can never finish"
    )
    assert root_state["status"] == "cancelled", root_state


async def test_the_documented_retry_of_a_failed_parent_lands_in_the_same_cell(
    wf_pool: asyncpg.Pool[asyncpg.Record],
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The operator's own recovery verb is a producer for the SAME state.

    ``docs/guides/workflows.md`` tells the operator that a join blocked
    ``failed_parent`` "re-opens when the failed parent's retry lands"
    (``taskq flows retry <run_id> <node>`` → ``retry_workflow_node``). That
    verb re-arms the *failed* row and resets the descendants'
    ``blocking_reason`` to ``'join'`` so the sweep re-derives them — but a peer
    the cascade already CANCELLED is terminal and cannot be re-armed, so the
    re-derive lands on a cancelled parent with the root re-opened to running.
    """

    flow_id = await seed_flow(wf_conn, wf_schema)
    failed_parent = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="a")
    cancelled_sibling = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="b")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=2)
    for parent in (failed_parent, cancelled_sibling):
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_edge (child_id, parent_id, flow_id) VALUES ($1, $2, $3)',
            join_id,
            parent,
            flow_id,
        )
    await _set_status(wf_conn, wf_schema, failed_parent, "failed")
    # the fail_closed cascade's peer settle: a resting peer of a blocked join
    # is cancelled outright (`_sql_finalize`'s peer_targets)
    await _set_status(wf_conn, wf_schema, cancelled_sibling, "cancelled")

    await sweep_join_rederive(wf_pool, wf_sql)
    join_state = await node_state(wf_conn, wf_schema, join_id)
    root_state = await node_state(wf_conn, wf_schema, flow_id)
    assert join_state["metadata"].get("blocking_reason") == "failed_parent", join_state
    assert root_state["status"] == "failed", root_state

    reopened = await retry_workflow_node(wf_pool, schema=wf_schema, flow_id=flow_id, node_key="a")
    assert reopened == 1
    root_state = await node_state(wf_conn, wf_schema, flow_id)
    join_state = await node_state(wf_conn, wf_schema, join_id)
    assert root_state["status"] == "running", root_state
    assert join_state["metadata"].get("blocking_reason") == "join", join_state

    # the retried parent's re-run succeeds; the cancelled peer stays cancelled
    await _set_status(wf_conn, wf_schema, failed_parent, "succeeded")
    for _ in range(3):
        await sweep_join_rederive(wf_pool, wf_sql)

    join_state = await node_state(wf_conn, wf_schema, join_id)
    root_state = await node_state(wf_conn, wf_schema, flow_id)
    reason = join_state["metadata"].get("blocking_reason")
    assert root_state["status"] != "running", (
        "after the documented recovery (`taskq flows retry` of the failed parent) "
        f"the run is still {root_state['status']!r} with the join resting "
        f"blocking_reason={reason!r} deps_pending={join_state['deps_pending']} over a "
        "peer the cascade cancelled and no verb can re-arm: the retry re-opened the "
        "run onto a state no sweep arm resolves"
    )

# ruff: noqa: S608  # Why: the schema interpolation is the fixture's validated per-module identifier; every value is $N-bound.
"""Positive guard for W9: the legacy single-job cancel templates must leave
workflow nodes untouched.

``SqlTemplates.cancel_pending_scheduled`` and ``cancel_running`` are public
attributes of the rendered SQL bundle. Both must enforce the same
``WORKFLOW_CANCEL_EXCLUDED_ROW_SQL`` ownership partition as ``cancel_request``
and ``cancel_where`` so no rendered cancel spelling can bypass workflow
settlement and leave a job row cancelled/flagged while its ``wf_step_ledger``
claim stays live.
"""

from __future__ import annotations

import json

import asyncpg
import pytest

from taskq.backend._protocol import JobId
from taskq.backend._sql_templates import render
from tests._wf_fixtures import seed_edge, seed_flow, seed_join, seed_ledger_claim, seed_running_node

pytestmark = pytest.mark.integration


async def test_legacy_cancel_pending_scheduled_leaves_workflow_nodes_untouched(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """``render(schema).cancel_pending_scheduled`` must not terminalise a
    pending/scheduled workflow node."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="parked")
    join_id = await seed_join(wf_conn, wf_schema, flow_id, step_key="join", deps=1)
    await seed_edge(wf_conn, wf_schema, child_id=join_id, parent_id=node_id, flow_id=flow_id)
    row = await wf_conn.fetchrow(
        f"SELECT attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert row is not None
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET status = $$scheduled$$, locked_by_worker = NULL, '
        "lock_expires_at = NULL, last_heartbeat_at = NULL, cancel_phase = 0, "
        "cancel_requested_at = NULL, attempt = 0, scheduled_at = clock_timestamp(), "
        "metadata = (metadata - 'wf_emit_reservation') || $2::jsonb WHERE id = $1",
        node_id,
        json.dumps(
            {
                "blocking_reason": "backpressure",
                "wf_deferral": {
                    "signal": "EmitBackpressure",
                    "consume_budget": False,
                    "attempt": 0,
                },
                "wf_emit_backpressure": {"version": 1},
            }
        ),
    )
    ledger_id, _claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="parked",
        attempt=int(row["attempt"]),
        epoch=int(row["claim_epoch"]),
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".wf_step_ledger SET status = $$awaited$$ WHERE id = $1',
        ledger_id,
    )

    matched = await wf_conn.fetchrow(render(wf_schema).cancel_pending_scheduled, JobId(node_id))

    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    ledger_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1', ledger_id
    )
    deps_pending = await wf_conn.fetchval(
        f'SELECT deps_pending::int FROM "{wf_schema}".jobs WHERE id = $1', join_id
    )
    assert matched is None, (
        "cancel_pending_scheduled matched a workflow node — it must splice "
        "AND NOT WORKFLOW_CANCEL_EXCLUDED_ROW_SQL"
    )
    assert status == "scheduled", (
        f"cancel_pending_scheduled mutated workflow node status to {status!r}"
    )
    assert ledger_status == "awaited"
    assert deps_pending == 1


async def test_legacy_cancel_running_leaves_workflow_nodes_untouched(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """``render(schema).cancel_running`` must not stamp ``cancel_phase`` on a
    running workflow node."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="active")

    matched = await wf_conn.fetchrow(render(wf_schema).cancel_running, JobId(node_id))

    row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, cancel_phase, cancel_requested_at "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert matched is None, (
        "cancel_running matched a workflow node — it must splice "
        "AND NOT WORKFLOW_CANCEL_EXCLUDED_ROW_SQL"
    )
    assert row is not None
    assert row["status"] == "running"
    assert row["cancel_phase"] == 0, (
        f"cancel_running stamped cancel_phase={row['cancel_phase']} on a workflow node"
    )
    assert row["cancel_requested_at"] is None

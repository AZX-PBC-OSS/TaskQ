# ruff: noqa: S608  # Why: the schema identifier comes from the module fixture the migration runner validated.
"""An ARMED chain barrier derives ``state="blocked"`` in the gauge the
``TaskQWorkflowBlockedStuck`` alert reads.

An armed barrier is a HEALTHY row: it is created ``pending`` with
``deps_pending = 1`` and ``metadata.blocking_reason = 'chain_barrier'`` and
stays that way for the whole duration of the chain it covers. The wf-progress
derivation classifies every pending row with ``deps_pending > 0`` as
``blocked`` (``WORKFLOW_PROGRESS_SQL``'s blocked arm), so a healthy
long-running chain contributes a permanently ``blocked`` node to
``taskq_wf_progress_nodes_total{state="blocked"}`` — the operand
``TaskQWorkflowBlockedStuck`` fires on after 30 minutes. That is why the
alert's description and runbook name ``chain_barrier`` among the blocking
reasons, and why the alert alone is not evidence of a fault.
"""

from __future__ import annotations

import json

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.workflows._sql_status import WORKFLOW_PROGRESS_SQL
from tests._wf_fixtures import seed_flow

pytestmark = pytest.mark.integration


async def test_an_armed_barrier_row_derives_blocked(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
) -> None:
    flow_id = await seed_flow(wf_conn, wf_schema, workflow="durable_import")
    barrier_id = new_uuid()
    metadata = {
        "flow_id": str(flow_id),
        "blocking_reason": "chain_barrier",
        "wf_barrier_source": "import",
        "wf_barrier_steps": ["leaf"],
    }
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, metadata, fairness_key, scheduled_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'pending', $2, 1, "
        "$3::jsonb, $4, now())",
        barrier_id,
        "import.barrier",
        json.dumps(metadata),
        str(flow_id),
    )

    rows = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    derived = {(str(r["workflow"]), str(r["state"])): int(r["count"]) for r in rows}
    assert derived.get(("durable_import", "blocked")) == 1, derived

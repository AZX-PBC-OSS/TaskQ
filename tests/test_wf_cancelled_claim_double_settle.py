# ruff: noqa: S608  # Why: every schema interpolation is a fixture-derived test identifier (the conftest's hashed per-module schema), never user input; every value is $-bound.
"""``CANCELLED_CLAIM_CANDIDATES_SQL`` takes no row lock (no ``FOR UPDATE``, no
``SKIP LOCKED``), so two leaders — a hand-off, a drain-and-retry overlap — read
the SAME candidate and both hand it to ``terminalize_operator_cancelled_claim``.
Correctness then rests entirely on that door's fence, exactly as
``reclaim_cancelled_claims``'s docstring claims ("A candidate that a peer
settles first ... answers ``fenced``").

The damage a second settlement would do is not a duplicated log line: the
cancelled terminal writes the ledger's terminal row, the ``state_change``
event, the attempt ledger, the reservation release and the run's dependent
wake-ups. This drives the interleaving and counts those rows.
"""

from __future__ import annotations

import asyncio
import json

import asyncpg
import pytest

from taskq._ids import new_uuid

pytestmark = pytest.mark.integration


async def _seed(conn: asyncpg.Connection, schema: str) -> tuple[object, object]:
    flow_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "$2::jsonb)",
        flow_id,
        json.dumps({"flow_id": str(flow_id), "kind": "loop"}),
    )
    node_id = new_uuid()
    worker_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, locked_by_worker, "
        "attempt, claim_epoch, deps_pending, lock_expires_at, last_heartbeat_at, "
        "heartbeat_timeout, cancel_phase, cancel_requested_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', 'counter', "
        "$2::jsonb, $3, $4, 1, 1, 0, clock_timestamp() - interval '1 hour', "
        "clock_timestamp() - interval '1 hour', interval '30 seconds', 1, "
        "clock_timestamp() - interval '1 hour')",
        node_id,
        json.dumps({"flow_id": str(flow_id), "kind": "loop"}),
        str(flow_id),
        worker_id,
    )
    await conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, 'counter', NULL, 1, 1, 'running')",
        new_uuid(),
        flow_id,
        node_id,
    )
    return flow_id, node_id


async def test_two_leaders_settle_one_cancelled_claim_once(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    from datetime import timedelta

    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id = await _seed(wf_conn, wf_schema)
    wsql = render_workflow_sql(wf_schema)

    settled = await asyncio.gather(
        reclaim_cancelled_claims(
            wf_pool, wsql, cancellation_grace=timedelta(0), cleanup_grace=timedelta(0)
        ),
        reclaim_cancelled_claims(
            wf_pool, wsql, cancellation_grace=timedelta(0), cleanup_grace=timedelta(0)
        ),
    )
    assert sum(settled) == 1, (
        f"the two passes settled {settled} — the door's fence must admit exactly one "
        "cancelled terminal for one claim"
    )

    node = await wf_conn.fetchrow(
        f'SELECT status, error_class FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert node is not None
    assert (node["status"], node["error_class"]) == ("cancelled", "WorkflowCancelled")

    ledger = await wf_conn.fetch(
        f'SELECT status::text AS status FROM "{wf_schema}".wf_step_ledger WHERE job_id = $1',
        node_id,
    )
    assert [row["status"] for row in ledger] == ["cancelled"], (
        f"the claim's ledger history is {[r['status'] for r in ledger]} — a second "
        "settlement wrote a second verdict"
    )

    events = await wf_conn.fetchval(
        f"""SELECT count(*) FROM "{wf_schema}".job_events
            WHERE job_id = $1 AND kind = 'state_change'""",
        node_id,
    )
    assert int(events) == 1, f"the cancelled terminal recorded {events} state_change events"

    attempts = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".job_attempts WHERE job_id = $1', node_id
    )
    assert int(attempts) == 1, f"the cancelled terminal recorded {attempts} attempt rows"

    root = await wf_conn.fetchrow(f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1', flow_id)
    assert root is not None
    assert root["status"] == "running", (
        "the settlement must not terminalize the run root — the cancelled-claim arm owns "
        "the node; the run's own verdict belongs to the cancel protocol"
    )

    # DETERMINISTIC stale candidate: the tuple the loser's un-locked read held.
    # Presented after the winner committed, the door must fence and write
    # nothing — the arm's stated contract for a peer-settled candidate.
    from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim

    stale = await wf_conn.fetchrow(
        f'SELECT locked_by_worker, attempt, claim_epoch FROM "{wf_schema}".jobs WHERE id = $1',
        node_id,
    )
    assert stale is not None
    verdict = await terminalize_operator_cancelled_claim(
        wf_pool,
        schema=wf_schema,
        worker_id=stale["locked_by_worker"],
        job_id=node_id,
        attempt=stale["attempt"],
        claim_epoch=stale["claim_epoch"],
    )
    assert verdict == "fenced", f"a stale cancelled-claim candidate answered {verdict!r}"
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".job_events WHERE job_id = $1', node_id
        )
        == 1
    ), "the fenced stale presentation wrote an event"
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".job_attempts WHERE job_id = $1', node_id
        )
        == 1
    ), "the fenced stale presentation wrote an attempt row"

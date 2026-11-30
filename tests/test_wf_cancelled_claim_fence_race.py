# ruff: noqa: S608  # Why: every schema interpolation is the fixture-validated per-module identifier; every caller value is $N-bound.
"""Cancelled-claim recovery handles a concurrent ledger fence per candidate
without aborting the batch or surfacing as an unexpected loop error.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.workflows import _worker_execution as seam
from taskq.workflows._sweep import reclaim_cancelled_claims
from taskq.workflows.api._runner_errors import WorkflowRunError
from taskq.workflows.engine import ConcurrentLedgerFenceError, render_workflow_sql

pytestmark = pytest.mark.integration


def test_concurrent_ledger_fence_error_stays_outside_the_workflow_run_error_family() -> None:
    """The execution door must not translate this transient recovery race into
    ``WorkflowBodyUnresolvableError`` through its ``WorkflowRunError`` catch.
    """
    assert issubclass(ConcurrentLedgerFenceError, RuntimeError)
    assert not issubclass(ConcurrentLedgerFenceError, WorkflowRunError)


async def _seed_cancelled_candidate(
    conn: asyncpg.Connection, schema: str, *, step_key: str
) -> tuple[Any, Any]:
    """Seed one cancel-marked, lease-lapsed workflow node and its running ledger claim."""
    flow_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata) "
        "VALUES ($1, 'flow', 'default', '{}', 3, 'transient', 'running', '__flow__', "
        "$2::jsonb)",
        flow_id,
        json.dumps({"flow_id": str(flow_id)}),
    )
    node_id = new_uuid()
    worker_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, locked_by_worker, "
        "attempt, claim_epoch, deps_pending, lock_expires_at, last_heartbeat_at, "
        "heartbeat_timeout, cancel_phase, cancel_requested_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', $5, "
        "$2::jsonb, $3, $4, 1, 1, 0, clock_timestamp() - interval '1 hour', "
        "clock_timestamp() - interval '1 hour', interval '30 seconds', 1, "
        "clock_timestamp() - interval '1 hour')",
        node_id,
        json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
        worker_id,
        step_key,
    )
    ledger_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '
        "(id, flow_id, job_id, step_key, map_index, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, $4, NULL, 1, 1, 'running')",
        ledger_id,
        flow_id,
        node_id,
        step_key,
    )
    return node_id, ledger_id


async def test_reclaim_cancelled_claims_handles_concurrent_ledger_fence_without_aborting_batch(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When one candidate loses its exact-claim ledger write to a concurrent
    fence, ``reclaim_cancelled_claims`` logs and continues settling sibling
    candidates in the batch, and the next recovery pass adopts and settles the
    raced row."""
    raced_node_id, raced_ledger_id = await _seed_cancelled_candidate(
        wf_conn, wf_schema, step_key="raced"
    )
    sibling_node_id, _sibling_ledger_id = await _seed_cancelled_candidate(
        wf_conn, wf_schema, step_key="sibling"
    )
    wsql = render_workflow_sql(wf_schema)
    real_fence = seam._fence_operator_cancelled_nested_claims  # pyright: ignore[reportPrivateUsage]  # Why: pre-terminal pause seam to inject a concurrent peer fence on one candidate.
    fenced_once = False

    async def _peer_fence_raced_candidate(*args: object, **kwargs: object) -> None:
        nonlocal fenced_once
        job_id_arg = kwargs.get("job_id")
        if not fenced_once and job_id_arg == raced_node_id:
            fenced_once = True
            instant = await wf_conn.fetchval(
                f'SELECT updated_at FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
                raced_ledger_id,
            )
            await wf_conn.execute(
                wsql.ledger_fence_by_id,
                raced_ledger_id,
                "PhantomFence",
                instant,
            )
        await real_fence(*args, **kwargs)

    monkeypatch.setattr(
        seam, "_fence_operator_cancelled_nested_claims", _peer_fence_raced_candidate
    )

    settled_pass_1 = await reclaim_cancelled_claims(
        wf_pool,
        wsql,
        cancellation_grace=timedelta(0),
        cleanup_grace=timedelta(0),
    )

    assert fenced_once is True, "the concurrent peer fence was never triggered"
    assert settled_pass_1 == 1, (
        f"the sibling candidate should settle in pass 1 while the raced candidate "
        f"rolls back for retry; got settled={settled_pass_1}"
    )

    sibling_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', sibling_node_id
    )
    raced_status_pass_1 = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', raced_node_id
    )
    assert sibling_status == "cancelled", f"sibling was not settled: {sibling_status!r}"
    assert raced_status_pass_1 == "running", (
        f"raced node must stay running after its rolled-back write: {raced_status_pass_1!r}"
    )

    settled_pass_2 = await reclaim_cancelled_claims(
        wf_pool,
        wsql,
        cancellation_grace=timedelta(0),
        cleanup_grace=timedelta(0),
    )
    assert settled_pass_2 == 1, f"second pass must adopt and settle raced node: {settled_pass_2}"
    raced_status_pass_2 = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', raced_node_id
    )
    assert raced_status_pass_2 == "cancelled", (
        f"raced node did not settle on pass 2: {raced_status_pass_2!r}"
    )

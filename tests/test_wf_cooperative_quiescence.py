"""Behavioral regression pins for cooperative workflow quiescence across
fail-closed cascade, loop exhaustion, root failure gating, shared ordinary
graph-member exclusion, effect-only retry guarding, and root-only sweep
draining.

Every test runs against a real migrated PostgreSQL schema and asserts
observable row, ledger, and sweep-drain contracts.
"""

# ruff: noqa: S608  # Why: the only interpolation is the fixture-validated schema identifier; every value is $-bound.

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE, WF_LOOP_ESCALATION_STEP_KEY
from taskq.settings import WorkerSettings
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker._leader_shared import SweepContext
from taskq.worker.deps import WorkerDeps
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._status import reconstruct_workflow_status
from taskq.workflows._sweep import sweep_join_rederive
from taskq.workflows._types import ChildSpec, ForkSpec
from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim
from taskq.workflows.api._runner_exit import retry_workflow_node
from taskq.workflows.api._sql_loop import (
    LOOP_EXHAUST_BATCH_SQL,
    LOOP_EXHAUST_SQL,
    render_loop_sql,
)
from taskq.workflows.api._sql_runner import FLOW_FAILURE_SQL_TEMPLATE, render_sql
from taskq.workflows.engine import finalize_node
from tests._loop_control import managed_loop
from tests._wf_fixtures import (
    claim_view,
    seed_flow,
    seed_join,
    seed_ledger_claim,
    seed_running_node,
)

pytestmark = pytest.mark.integration


def _as_dict(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)
        return parsed
    return {}


async def _wait_for_lock_wait(
    observer: asyncpg.Connection,
    backend_pid: int,
    statement: asyncio.Task[Any],
) -> None:
    """Wait until the raced statement is actually blocked on a database lock,
    rather than assuming a fixed delay got it there."""

    async def is_waiting() -> bool:
        if statement.done():
            await statement
            raise AssertionError("the raced statement completed instead of waiting on a lock")
        return bool(
            await observer.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid = $1 "
                "AND state = 'active' AND wait_event_type = 'Lock'",
                backend_pid,
            )
        )

    await wait_for_condition(
        is_waiting,
        description="the raced statement to wait on the holder's database lock",
        timeout=8.0,
        poll_interval=0.02,
    )


async def _seed_pending_node(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    step_key: str,
    status: str = "pending",
    extra_meta: dict[str, Any] | None = None,
    error_class: str | None = None,
    finished_offset_s: float | None = None,
) -> JobId:
    node_id = new_uuid()
    meta: dict[str, Any] = {"flow_id": str(flow_id)}
    if extra_meta:
        meta.update(extra_meta)
    finished_sql = (
        f"clock_timestamp() + ({finished_offset_s} * interval '1 second')"
        if finished_offset_s is not None
        else ("clock_timestamp()" if status in ("succeeded", "failed", "cancelled") else "NULL")
    )
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, deps_pending, metadata, fairness_key, "
        "scheduled_at, error_class, finished_at) "
        f"VALUES ($1, 'wf', 'default', '{{}}', 3, 'transient', $2, $3, 0, $4::jsonb, "
        f"$5, now() - interval '1 second', $6, {finished_sql})",
        node_id,
        status,
        step_key,
        json.dumps(meta),
        str(flow_id),
        error_class,
    )
    return JobId(node_id)


async def _seed_loop_node(
    conn: asyncpg.Connection,
    schema: str,
    flow_id: JobId,
    *,
    worker_id: JobId,
    step_key: str = "refine",
) -> JobId:
    loop_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs (id, actor, queue, payload, max_attempts, '
        "retry_kind, status, step_key, metadata, fairness_key, locked_by_worker, "
        "attempt, claim_epoch, deps_pending, lock_expires_at) "
        "VALUES ($1, 'wf', 'default', '{}', 3, 'transient', 'running', $2, $3::jsonb, "
        "$4, $5, 1, 1, 0, now() + interval '90 seconds')",
        loop_id,
        step_key,
        json.dumps(
            {
                "flow_id": str(flow_id),
                "kind": "loop",
                "iteration": 3,
                "max_iterations": 3,
                "carry": {"step": 3},
            }
        ),
        str(flow_id),
        worker_id,
    )
    return JobId(loop_id)


async def _seed_fail_closed_branch_peers(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, JobId, JobId, JobId]:
    flow_id = await seed_flow(conn, schema)
    join_id = await seed_join(conn, schema, flow_id, step_key="join_all", deps=3)
    failed_peer = await seed_running_node(conn, schema, flow_id, step_key="branch_failed")
    running_peer = await seed_running_node(conn, schema, flow_id, step_key="branch_running")
    pending_peer = await _seed_pending_node(conn, schema, flow_id, step_key="branch_pending")

    for peer in (failed_peer, running_peer, pending_peer):
        await conn.execute(
            f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '
            "VALUES ($1, $2, $3, 'fail_closed')",
            join_id,
            peer,
            flow_id,
        )
    return flow_id, join_id, failed_peer, running_peer, pending_peer


# ── Defect 1: fail-closed cascade cooperative cancel & no-fork on unwind ──


async def test_fail_closed_cascade_cooperatively_cancels_running_peer_and_withholds_root_failure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A fail-closed peer cascade must cancel pending/scheduled peers
    immediately, leave running peers at status='running' with cooperative
    phase-1 cancel preserving CancelledByPeerFailure/cascade_from, withhold
    root failure until the running peer unwinds, and convert a late return
    with a ForkSpec into a cancelled terminal without forking new work."""
    (
        flow_id,
        _join_id,
        failed_peer,
        running_peer,
        pending_peer,
    ) = await _seed_fail_closed_branch_peers(wf_conn, wf_schema)
    failed_worker, failed_attempt, failed_epoch = await claim_view(wf_conn, wf_schema, failed_peer)
    running_worker, running_attempt, running_epoch = await claim_view(
        wf_conn, wf_schema, running_peer
    )
    failed_ledger, failed_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        attempt=failed_attempt,
        epoch=failed_epoch,
    )
    running_ledger, running_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=running_peer,
        step_key="branch_running",
        attempt=running_attempt,
        epoch=running_epoch,
    )

    await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        worker_id=failed_worker,
        attempt=failed_attempt,
        claim_epoch=failed_epoch,
        outcome="failed",
        error_class="ValueError",
        error_message="peer branch failed",
        ledger_id=failed_ledger,
        ledger_claimed_at=failed_claimed_at,
    )

    # Pending peer is cancelled immediately with peer-failure origin.
    pending_row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        pending_peer,
    )
    assert pending_row is not None
    assert pending_row["status"] == "cancelled", dict(pending_row)
    assert pending_row["error_class"] == CANCEL_ORIGIN_PEER_FAILURE, dict(pending_row)
    pending_meta = _as_dict(pending_row["metadata"])
    assert pending_meta.get("peer_cancel") == {
        "by": "peer_failure",
        "cascade_from": str(failed_peer),
    }, pending_meta

    # Running peer stays running with cooperative phase-1 cancel until it unwinds.
    running_row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, cancel_phase, cancel_requested_at, metadata "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        running_peer,
    )
    assert running_row is not None
    assert running_row["status"] == "running", (
        "FAIL_CLOSED_CASCADE_SQL overwrote a running peer directly to cancelled "
        f"while its worker coroutine was still executing: {dict(running_row)}"
    )
    assert running_row["cancel_phase"] == 1, dict(running_row)
    assert running_row["cancel_requested_at"] is not None, dict(running_row)
    running_meta = _as_dict(running_row["metadata"])
    assert running_meta.get("cancel_phase") == "cooperative", running_meta
    assert running_meta.get("peer_cancel") == {
        "by": "peer_failure",
        "cascade_from": str(failed_peer),
    }, running_meta

    # Running peer's active ledger row stays running while the coroutine unwinds.
    running_ledger_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        running_ledger,
    )
    assert running_ledger_status == "running"

    # Workflow root remains running while the running peer is still unwinding.
    root_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root_status == "running", (
        f"workflow root flipped to {root_status!r} before running peer unwound"
    )

    # If the running peer exits returning a result + ForkSpec, finalize converts
    # it to cancelled with peer-failure origin and never forks new child work.
    unwind_result = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=running_peer,
        step_key="branch_running",
        worker_id=running_worker,
        attempt=running_attempt,
        claim_epoch=running_epoch,
        outcome="succeeded",
        result={"late": True},
        fork=ForkSpec(
            children=(ChildSpec(step_key="forbidden_child", actor="wf", queue="default"),)
        ),
        ledger_id=running_ledger,
        ledger_claimed_at=running_claimed_at,
    )
    assert unwind_result.applied is True
    assert unwind_result.outcome == "cancelled"

    forked_count = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'forbidden_child'",
        flow_id,
    )
    assert forked_count == 0, "cooperatively cancelled peer forked new work on exit"

    settled_peer = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        running_peer,
    )
    assert settled_peer is not None
    assert settled_peer["status"] == "cancelled", dict(settled_peer)
    assert settled_peer["error_class"] == CANCEL_ORIGIN_PEER_FAILURE, dict(settled_peer)
    assert _as_dict(settled_peer["metadata"]).get("peer_cancel") == {
        "by": "peer_failure",
        "cascade_from": str(failed_peer),
    }

    await sweep_join_rederive(wf_pool, wf_sql)
    final_root_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert final_root_status == "failed"


async def test_peer_cancel_committing_while_terminal_waits_on_root_owns_the_outcome(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """The terminal's root-lock wait must not leave its node-cancel reads on
    the pre-wait snapshot. A peer cascade that commits while tx1 waits owns
    the late success and suppresses its fork."""
    from taskq.workflows.engine import _run_tx1

    (
        flow_id,
        _join_id,
        failed_peer,
        running_peer,
        _pending_peer,
    ) = await _seed_fail_closed_branch_peers(wf_conn, wf_schema)
    running_worker, running_attempt, running_epoch = await claim_view(
        wf_conn, wf_schema, running_peer
    )
    running_ledger, running_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=running_peer,
        step_key="branch_running",
        attempt=running_attempt,
        epoch=running_epoch,
    )
    cascade = await wf_pool.acquire()
    terminal = await wf_pool.acquire()
    try:
        async with cascade.transaction():
            assert await cascade.fetchval(wf_sql.emit_root_lock, flow_id) == flow_id
            terminal_pid = await terminal.fetchval("SELECT pg_backend_pid()")
            terminal_task = asyncio.create_task(
                _run_tx1(
                    terminal,
                    wf_sql,
                    flow_id=flow_id,
                    job_id=running_peer,
                    worker_id=running_worker,
                    attempt=running_attempt,
                    claim_epoch=running_epoch,
                    outcome="succeeded",
                    result={"late": True},
                    error_class=None,
                    error_message=None,
                    error_traceback=None,
                    fork=ForkSpec(
                        children=(
                            ChildSpec(step_key="forbidden_child", actor="wf", queue="default"),
                        )
                    ),
                    capture=None,
                    step_key="branch_running",
                    ledger_id=running_ledger,
                    ledger_claimed_at=running_claimed_at,
                )
            )
            await _wait_for_lock_wait(wf_conn, terminal_pid, terminal_task)

            await cascade.fetchrow(
                wf_sql.fail_closed_cascade,
                failed_peer,
                json.dumps(
                    {
                        "blocking_reason": "failed_parent",
                        "failed_parent": str(failed_peer),
                        "failed_step": "branch_failed",
                    }
                ),
                CANCEL_ORIGIN_PEER_FAILURE,
                json.dumps(
                    {
                        "peer_cancel": {
                            "by": "peer_failure",
                            "cascade_from": str(failed_peer),
                        }
                    }
                ),
            )

        committed = await asyncio.wait_for(terminal_task, timeout=8.0)
    finally:
        await wf_pool.release(cascade)
        await wf_pool.release(terminal)

    assert committed.applied is True
    assert committed.outcome == "cancelled", (
        "tx1 read the peer's cancel marks from before its root-lock wait and "
        "committed the late success after the cascade had committed"
    )
    assert committed.error_class == CANCEL_ORIGIN_PEER_FAILURE
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".jobs '
            "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'forbidden_child'",
            flow_id,
        )
        == 0
    )


async def test_fail_closed_cascade_issues_one_post_win_fence_for_the_peer_set(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """The cascade's post-EPQ claim fence is one set-based database write,
    not a duplicate statement over the same cancelled peer set."""
    from taskq.workflows.engine import _resolve_failed_parent

    (
        flow_id,
        _join_id,
        failed_peer,
        _running_peer,
        pending_peer,
    ) = await _seed_fail_closed_branch_peers(wf_conn, wf_schema)

    class FenceCountingConnection:
        def __init__(self, inner: asyncpg.Connection) -> None:
            self._inner = inner
            self.fence_calls = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        async def execute(self, sql: str, *args: object) -> str:
            if sql == wf_sql.fence_cancelled_claims:
                self.fence_calls += 1
            return await self._inner.execute(sql, *args)

    counting = FenceCountingConnection(wf_conn)
    async with wf_conn.transaction():
        await _resolve_failed_parent(
            counting,  # type: ignore[arg-type]  # Why: passthrough delegates the full connection surface and records the real database boundary.
            wf_sql,
            flow_id=flow_id,
            parent_id=failed_peer,
            step_key="branch_failed",
            map_index=None,
            error_class="ValueError",
            error_message="peer branch failed",
            error_traceback=None,
        )

    assert counting.fence_calls == 1
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', pending_peer
        )
        == "cancelled"
    )


async def test_fail_closed_running_peer_unwind_preserves_peer_failure_origin(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """When a running peer cooperatively cancels via the worker cancel path
    (terminalize_operator_cancelled_claim), it must preserve
    CancelledByPeerFailure and cascade_from and allow the root to fail once
    quiesced."""
    (
        flow_id,
        _join_id,
        failed_peer,
        running_peer,
        _pending_peer,
    ) = await _seed_fail_closed_branch_peers(wf_conn, wf_schema)
    failed_worker, failed_attempt, failed_epoch = await claim_view(wf_conn, wf_schema, failed_peer)
    running_worker, running_attempt, running_epoch = await claim_view(
        wf_conn, wf_schema, running_peer
    )
    failed_ledger, failed_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        attempt=failed_attempt,
        epoch=failed_epoch,
    )
    await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=running_peer,
        step_key="branch_running",
        attempt=running_attempt,
        epoch=running_epoch,
    )

    await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        worker_id=failed_worker,
        attempt=failed_attempt,
        claim_epoch=failed_epoch,
        outcome="failed",
        error_class="RuntimeError",
        error_message="peer branch failed",
        ledger_id=failed_ledger,
        ledger_claimed_at=failed_claimed_at,
    )

    verdict = await terminalize_operator_cancelled_claim(
        wf_pool,
        schema=wf_schema,
        worker_id=running_worker,
        job_id=running_peer,
        attempt=running_attempt,
        claim_epoch=running_epoch,
    )
    assert verdict == "applied", (
        "running peer must still be running after fail-closed cascade so "
        f"cooperative unwind can terminalize it, got {verdict!r}"
    )

    peer_row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        running_peer,
    )
    assert peer_row is not None
    assert peer_row["status"] == "cancelled", dict(peer_row)
    assert peer_row["error_class"] == CANCEL_ORIGIN_PEER_FAILURE, dict(peer_row)
    assert _as_dict(peer_row["metadata"]).get("peer_cancel") == {
        "by": "peer_failure",
        "cascade_from": str(failed_peer),
    }

    await sweep_join_rederive(wf_pool, wf_sql)
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
        )
        == "failed"
    )


async def test_operator_cancel_winning_before_unwind_terminal_owns_cancel_origin(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator cancel that commits after the unwind door's initial read
    must outrank the peer class selected by that read. The engine arbitrates
    again under the root lock, so job, ledger, and projection all record the
    operator's committed origin."""
    import taskq.workflows._worker_execution as worker_execution

    flow_id = await seed_flow(wf_conn, wf_schema)
    running_peer = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="peer")
    worker, attempt, epoch = await claim_view(wf_conn, wf_schema, running_peer)
    ledger_id, _ledger_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=running_peer,
        step_key="peer",
        attempt=attempt,
        epoch=epoch,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET cancel_phase = 1, '
        "cancel_requested_at = clock_timestamp(), metadata = metadata || $2::jsonb "
        "WHERE id = $1",
        running_peer,
        json.dumps(
            {
                "cancel_phase": "cooperative",
                "peer_cancel": {"by": "peer_failure", "cascade_from": str(new_uuid())},
            }
        ),
    )
    real_fence = worker_execution._fence_operator_cancelled_nested_claims  # pyright: ignore[reportPrivateUsage]  # Why: the legal operator commit is placed between the door's initial class read and its terminal transaction.

    async def operator_cancel_then_fence(*args: Any, **kwargs: Any) -> None:
        async with wf_pool.acquire() as conn:
            await conn.execute(
                f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
                "error_class = 'WorkflowCancelled', finished_at = clock_timestamp() "
                "WHERE id = $1",
                flow_id,
            )
        await real_fence(*args, **kwargs)

    monkeypatch.setattr(
        worker_execution,
        "_fence_operator_cancelled_nested_claims",
        operator_cancel_then_fence,
    )

    verdict = await terminalize_operator_cancelled_claim(
        wf_pool,
        schema=wf_schema,
        worker_id=worker,
        job_id=running_peer,
        attempt=attempt,
        claim_epoch=epoch,
    )

    assert verdict == "applied"
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class FROM "{wf_schema}".jobs WHERE id = $1',
        running_peer,
    )
    assert row is not None
    assert (row["status"], row["error_class"]) == ("cancelled", "WorkflowCancelled")
    assert (
        await wf_conn.fetchval(
            f'SELECT error_class FROM "{wf_schema}".wf_step_ledger WHERE id = $1', ledger_id
        )
        == "WorkflowCancelled"
    )
    projected = await wf_conn.fetchval(
        f'SELECT payload FROM "{wf_schema}".wf_node_stream '
        "WHERE node_id = $1 AND kind = 'wf.node.terminal'",
        running_peer,
    )
    assert _as_dict(projected).get("error_class") == "WorkflowCancelled"


# ── Defect 2: loop exhaustion lock order & MVCC dispatch race ─────────────


async def test_single_loop_exhaust_serializes_behind_uncommitted_dispatch_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Single-row LOOP_EXHAUST_SQL must lock pending/scheduled ordinary graph
    members FOR UPDATE so an uncommitted dispatch claim serializes via EPQ:
    once the claim commits as running, the sibling is cooperatively marked
    (phase 1) and the workflow root stays running instead of flipping failed."""
    loop_worker = JobId(new_uuid())
    claim_worker = JobId(new_uuid())
    flow_id = await seed_flow(wf_conn, wf_schema)
    loop_id = await _seed_loop_node(wf_conn, wf_schema, flow_id, worker_id=loop_worker)
    claimed_sibling = await _seed_pending_node(wf_conn, wf_schema, flow_id, step_key="claimed_peer")
    idle_sibling = await _seed_pending_node(wf_conn, wf_schema, flow_id, step_key="idle_peer")

    conn_dispatch = await wf_pool.acquire()
    conn_exhaust = await wf_pool.acquire()
    try:
        async with conn_dispatch.transaction():
            # Simulate an uncommitted worker dispatch claim locking claimed_sibling.
            claimed = await conn_dispatch.fetchval(
                f'UPDATE "{wf_schema}".jobs '
                "SET status = 'running', locked_by_worker = $2, "
                "lock_expires_at = now() + interval '90 seconds', "
                "attempt = attempt + 1, claim_epoch = claim_epoch + 1 "
                "WHERE id = $1 AND status = 'pending' RETURNING id",
                claimed_sibling,
                claim_worker,
            )
            assert claimed == claimed_sibling

            exhaust_pid = await conn_exhaust.fetchval("SELECT pg_backend_pid()")
            exhaust_task = asyncio.create_task(
                conn_exhaust.fetchrow(
                    render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
                    loop_id,
                    "IterationLimitExhausted",
                    '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                    "iteration cap reached",
                    loop_worker,
                    1,
                    1,
                    "refine",
                    None,
                )
            )
            await _wait_for_lock_wait(wf_conn, exhaust_pid, exhaust_task)

        exhaust_row = await asyncio.wait_for(exhaust_task, timeout=8.0)
        assert exhaust_row is not None
        assert exhaust_row["loop_exhausted"] == 1
        assert exhaust_row["flow_terminalized"] == 0, (
            "LOOP_EXHAUST_SQL flipped root to failed while a claimed sibling was running"
        )
    finally:
        await wf_pool.release(conn_dispatch)
        await wf_pool.release(conn_exhaust)

    root_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root_status == "running"

    idle_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', idle_sibling
    )
    assert idle_status == "cancelled"
    idle_event = await wf_conn.fetchrow(
        f'SELECT detail FROM "{wf_schema}".job_events '
        "WHERE job_id = $1 AND kind = 'state_change'",
        idle_sibling,
    )
    assert idle_event is not None, (
        "loop exhaustion terminal-cancelled a resting sibling without its state_change event"
    )
    idle_detail = _as_dict(idle_event["detail"])
    assert idle_detail.get("from_state") == "pending", idle_detail
    assert idle_detail.get("to_state") == "cancelled", idle_detail
    assert idle_detail.get("error_class") == CANCEL_ORIGIN_PEER_FAILURE, idle_detail
    assert idle_detail.get("peer_cancel") == {
        "by": "peer_failure",
        "cascade_from": str(loop_id),
    }, idle_detail
    assert (
        await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".job_events '
            "WHERE job_id = $1 AND kind = 'state_change'",
            claimed_sibling,
        )
        == 0
    ), "a cooperatively marked running sibling must not emit a premature terminal event"

    claimed_row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, cancel_phase, cancel_requested_at, metadata "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        claimed_sibling,
    )
    assert claimed_row is not None
    assert claimed_row["status"] == "running", dict(claimed_row)
    assert claimed_row["cancel_phase"] == 1, dict(claimed_row)
    assert claimed_row["cancel_requested_at"] is not None, dict(claimed_row)
    assert _as_dict(claimed_row["metadata"]).get("cancel_phase") == "cooperative"


async def test_batch_loop_exhaust_serializes_behind_uncommitted_dispatch_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Batch LOOP_EXHAUST_BATCH_SQL must serialize behind an uncommitted
    dispatch claim on a pending ordinary graph member, cooperative-mark the
    now-running member, cancel unclaimed pending siblings, and withhold root
    failure for the flow with a running member while failing a quiet flow."""
    loop_worker = JobId(new_uuid())
    claim_worker = JobId(new_uuid())

    flow_active = await seed_flow(wf_conn, wf_schema)
    loop_active = await _seed_loop_node(wf_conn, wf_schema, flow_active, worker_id=loop_worker)
    claimed_sibling = await _seed_pending_node(
        wf_conn, wf_schema, flow_active, step_key="claimed_peer"
    )
    idle_sibling = await _seed_pending_node(wf_conn, wf_schema, flow_active, step_key="idle_peer")

    flow_quiet = await seed_flow(wf_conn, wf_schema)
    loop_quiet = await _seed_loop_node(wf_conn, wf_schema, flow_quiet, worker_id=loop_worker)
    quiet_idle_sibling = await _seed_pending_node(
        wf_conn, wf_schema, flow_quiet, step_key="quiet_idle_peer"
    )

    conn_dispatch = await wf_pool.acquire()
    conn_exhaust = await wf_pool.acquire()
    try:
        async with conn_dispatch.transaction():
            claimed = await conn_dispatch.fetchval(
                f'UPDATE "{wf_schema}".jobs '
                "SET status = 'running', locked_by_worker = $2, "
                "lock_expires_at = now() + interval '90 seconds', "
                "attempt = attempt + 1, claim_epoch = claim_epoch + 1 "
                "WHERE id = $1 AND status = 'pending' RETURNING id",
                claimed_sibling,
                claim_worker,
            )
            assert claimed == claimed_sibling

            exhaust_pid = await conn_exhaust.fetchval("SELECT pg_backend_pid()")
            exhaust_task = asyncio.create_task(
                conn_exhaust.fetch(
                    render_loop_sql(LOOP_EXHAUST_BATCH_SQL, wf_schema),
                    [loop_active, loop_quiet],
                    ["IterationLimitExhausted", "IterationLimitExhausted"],
                    [
                        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                    ],
                    ["iteration cap reached", "iteration cap reached"],
                    [loop_worker, loop_worker],
                    [1, 1],
                    [1, 1],
                    ["refine", "refine"],
                    [None, None],
                )
            )
            await _wait_for_lock_wait(wf_conn, exhaust_pid, exhaust_task)

        winners = await asyncio.wait_for(exhaust_task, timeout=8.0)
        assert {row["id"] for row in winners} == {loop_active, loop_quiet}
    finally:
        await wf_pool.release(conn_dispatch)
        await wf_pool.release(conn_exhaust)

    # Each winner carries only ITS flow's settlement work. The sweep fences
    # and notifies every returned row's sets: repeating the batch-wide sets on
    # each winner would duplicate that work once per winning loop.
    by_winner = {row["id"]: row for row in winners}
    assert set(by_winner[loop_active]["cancelled_sibling_ids"]) == {idle_sibling}
    assert set(by_winner[loop_quiet]["cancelled_sibling_ids"]) == {quiet_idle_sibling}
    active_raw_targets = by_winner[loop_active]["notify_targets"]
    active_targets = (
        json.loads(active_raw_targets)
        if isinstance(active_raw_targets, str)
        else active_raw_targets
    )
    assert [(target["id"], target["locked_by_worker"]) for target in active_targets] == [
        (str(claimed_sibling), str(claim_worker))
    ]
    quiet_raw_targets = by_winner[loop_quiet]["notify_targets"]
    quiet_targets = (
        json.loads(quiet_raw_targets) if isinstance(quiet_raw_targets, str) else quiet_raw_targets
    )
    assert quiet_targets == []

    # Flow with running sibling stays running; quiet flow flips failed immediately.
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_active
        )
        == "running"
    )
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_quiet
        )
        == "failed"
    )
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', idle_sibling
        )
        == "cancelled"
    )
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', quiet_idle_sibling
        )
        == "cancelled"
    )

    claimed_row = await wf_conn.fetchrow(
        f"SELECT status::text AS status, cancel_phase, cancel_requested_at, metadata "
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        claimed_sibling,
    )
    assert claimed_row is not None
    assert claimed_row["status"] == "running", dict(claimed_row)
    assert claimed_row["cancel_phase"] == 1, dict(claimed_row)
    assert claimed_row["cancel_requested_at"] is not None, dict(claimed_row)
    assert _as_dict(claimed_row["metadata"]).get("cancel_phase") == "cooperative"


async def test_batch_loop_sweep_notifies_once_per_sibling_across_same_flow_winners(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two expired loops in one flow both win the batch CAS. Their shared
    sibling must still produce one post-win fence identity and one wake-up,
    not one copy per winning loop."""
    from taskq.workflows._sweep import sweep_loop_budget
    from taskq.workflows.api import _runner_exit

    loop_worker = JobId(new_uuid())
    flow_id = await seed_flow(wf_conn, wf_schema)
    first_loop = await _seed_loop_node(
        wf_conn, wf_schema, flow_id, worker_id=loop_worker, step_key="refine_a"
    )
    second_loop = await _seed_loop_node(
        wf_conn, wf_schema, flow_id, worker_id=loop_worker, step_key="refine_b"
    )
    running_sibling = await seed_running_node(
        wf_conn, wf_schema, flow_id, step_key="running_sibling"
    )
    await _seed_pending_node(wf_conn, wf_schema, flow_id, step_key="idle_sibling")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = now() - interval '1 hour' "
        "WHERE id = ANY($1::uuid[])",
        [first_loop, second_loop],
    )
    notifications: list[list[dict[str, Any]]] = []

    async def capture_notifications(**kwargs: Any) -> None:
        notifications.append(list(kwargs["targets"]))

    monkeypatch.setattr(_runner_exit, "_notify_cancel_targets", capture_notifications)

    assert await sweep_loop_budget(wf_pool, wf_sql) == 2

    assert len(notifications) == 1
    assert [(target["id"], target["locked_by_worker"]) for target in notifications[0]] == [
        (
            running_sibling,
            await wf_conn.fetchval(
                f'SELECT locked_by_worker FROM "{wf_schema}".jobs WHERE id = $1',
                running_sibling,
            ),
        )
    ]


async def test_batch_loop_exhaust_locks_roots_in_deterministic_id_order(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """LOOP_EXHAUST_BATCH_SQL must lock workflow roots in deterministic
    ascending root-id order regardless of input array order, preventing
    root-order deadlocks against transactions that lock roots ascending."""
    loop_worker = JobId(new_uuid())
    first_root = await seed_flow(wf_conn, wf_schema)
    second_root = await seed_flow(wf_conn, wf_schema)
    root_low, root_high = sorted((first_root, second_root))

    loop_low = await _seed_loop_node(wf_conn, wf_schema, root_low, worker_id=loop_worker)
    loop_high = await _seed_loop_node(wf_conn, wf_schema, root_high, worker_id=loop_worker)

    conn_ordered = await wf_pool.acquire()
    conn_batch = await wf_pool.acquire()
    try:
        async with conn_ordered.transaction():
            # Hold root_low first (canonical ascending root-id order).
            assert (
                await conn_ordered.fetchval(
                    f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
                    root_low,
                )
                == root_low
            )

            # Present [loop_high, loop_low] in inverted root-id order.
            # If the batch locks roots by input ordinal instead of ascending root id,
            # it grabs root_high and then waits on root_low, deadlocking when
            # conn_ordered locks root_high next.
            batch_pid = await conn_batch.fetchval("SELECT pg_backend_pid()")
            batch_task = asyncio.create_task(
                conn_batch.fetch(
                    render_loop_sql(LOOP_EXHAUST_BATCH_SQL, wf_schema),
                    [loop_high, loop_low],
                    ["IterationLimitExhausted", "IterationLimitExhausted"],
                    [
                        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
                    ],
                    ["cap reached", "cap reached"],
                    [loop_worker, loop_worker],
                    [1, 1],
                    [1, 1],
                    ["refine", "refine"],
                    [None, None],
                )
            )
            await _wait_for_lock_wait(wf_conn, batch_pid, batch_task)

            # Canonical ascending second lock must succeed without 40P01 deadlock.
            assert (
                await asyncio.wait_for(
                    conn_ordered.fetchval(
                        f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE',
                        root_high,
                    ),
                    timeout=5.0,
                )
                == root_high
            )

        winners = await asyncio.wait_for(batch_task, timeout=8.0)
        assert {row["id"] for row in winners} == {loop_low, loop_high}
    finally:
        await wf_pool.release(conn_ordered)
        await wf_pool.release(conn_batch)


# ── Defect 3: WF_FLOW_FAILED_GATED_SQL running-node blocking_reason bug ───


async def test_flow_failed_gated_withholds_root_failure_when_running_node_carries_blocking_reason(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """Any running ordinary graph member must withhold root failure in
    WF_FLOW_FAILED_GATED_SQL regardless of metadata.blocking_reason (for
    example a fired join row still carrying blocking_reason='join' while
    running)."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    running_join = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="fired_join")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        'SET metadata = metadata || \'{"blocking_reason": "join"}\'::jsonb '
        "WHERE id = $1",
        running_join,
    )

    async with wf_conn.transaction():
        assert await wf_conn.fetchval(wf_sql.emit_root_lock, flow_id) == flow_id
        gated = await wf_conn.fetchrow(
            wf_sql.flow_failed_gated, flow_id, CANCEL_ORIGIN_PEER_FAILURE
        )
        assert gated is not None
        assert gated["flow_failed"] == 0, (
            "WF_FLOW_FAILED_GATED_SQL failed the root while a running ordinary "
            "graph member carrying blocking_reason='join' was still executing"
        )

    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
        )
        == "running"
    )


# ── Defect 4: shared ordinary graph-member exclusion & effect-only retry ──


async def test_reconstruct_workflow_status_excludes_prior_epoch_effects_and_escalations(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """reconstruct_workflow_status must exclude failed or retrying prior-epoch
    wf_after_terminal_effect and loop.escalation rows so reopened runs derive
    'complete' from their ordinary graph members."""
    flow_failed_prior = await seed_flow(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET run_epoch = 2 WHERE id = $1',
        flow_failed_prior,
    )
    await _seed_pending_node(
        wf_conn, wf_schema, flow_failed_prior, step_key="work", status="succeeded"
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_failed_prior,
        step_key="work.__on_exhaustion",
        status="failed",
        extra_meta={"wf_after_terminal_effect": True},
        error_class="EffectFailure",
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_failed_prior,
        step_key=WF_LOOP_ESCALATION_STEP_KEY,
        status="crashed",
        error_class="EscalationCrash",
    )

    verdict = await reconstruct_workflow_status(wf_conn, wf_sql, flow_failed_prior)
    assert verdict == "complete", (
        "reconstruct_workflow_status was poisoned by failed/crashed prior-epoch "
        f"effect/escalation rows: got {verdict!r}"
    )

    flow_retrying_prior = await seed_flow(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET run_epoch = 2 WHERE id = $1',
        flow_retrying_prior,
    )
    await _seed_pending_node(
        wf_conn, wf_schema, flow_retrying_prior, step_key="work", status="succeeded"
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_retrying_prior,
        step_key="work.__on_exhaustion",
        status="pending",
        extra_meta={"wf_after_terminal_effect": True},
    )
    await seed_running_node(
        wf_conn, wf_schema, flow_retrying_prior, step_key=WF_LOOP_ESCALATION_STEP_KEY
    )

    verdict_retrying = await reconstruct_workflow_status(wf_conn, wf_sql, flow_retrying_prior)
    assert verdict_retrying == "complete", (
        "reconstruct_workflow_status treated retrying prior-epoch "
        f"effect/escalation rows as live graph work: got {verdict_retrying!r}"
    )


async def test_root_maintain_excludes_prior_epoch_effects_and_escalations(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """WORKFLOW_ROOT_MAINTAIN_SQL must exclude failed or retrying prior-epoch
    wf_after_terminal_effect and loop.escalation rows so reopened runs
    terminalize to 'succeeded' instead of 'failed' or staying stuck 'running'."""
    flow_failed_prior = await seed_flow(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET run_epoch = 2 WHERE id = $1',
        flow_failed_prior,
    )
    await _seed_pending_node(
        wf_conn, wf_schema, flow_failed_prior, step_key="work", status="succeeded"
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_failed_prior,
        step_key="work.__on_exhaustion",
        status="failed",
        extra_meta={"wf_after_terminal_effect": True},
        error_class="EffectFailure",
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_failed_prior,
        step_key=WF_LOOP_ESCALATION_STEP_KEY,
        status="failed",
        error_class="EscalationFailure",
    )

    flow_retrying_prior = await seed_flow(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET run_epoch = 2 WHERE id = $1',
        flow_retrying_prior,
    )
    await _seed_pending_node(
        wf_conn, wf_schema, flow_retrying_prior, step_key="work", status="succeeded"
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_retrying_prior,
        step_key="work.__on_exhaustion",
        status="pending",
        extra_meta={"wf_after_terminal_effect": True},
    )
    await seed_running_node(
        wf_conn, wf_schema, flow_retrying_prior, step_key=WF_LOOP_ESCALATION_STEP_KEY
    )

    await sweep_join_rederive(wf_pool, wf_sql)

    failed_prior_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',
        flow_failed_prior,
    )
    assert failed_prior_status == "succeeded", (
        "WORKFLOW_ROOT_MAINTAIN_SQL poisoned reopened run with failed prior-epoch "
        f"effect/escalation rows: root became {failed_prior_status!r}"
    )

    retrying_prior_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1',
        flow_retrying_prior,
    )
    assert retrying_prior_status == "succeeded", (
        "WORKFLOW_ROOT_MAINTAIN_SQL left reopened run stuck because of retrying "
        f"prior-epoch effect/escalation rows: root stayed {retrying_prior_status!r}"
    )


async def test_flow_failed_gated_and_failure_attribution_exclude_effects_and_escalations(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """WF_FLOW_FAILED_GATED_SQL must not let a live wf_after_terminal_effect or
    loop.escalation row withhold root failure, and FLOW_FAILURE_SQL_TEMPLATE
    must ignore failed effect/escalation rows when attributing the run failure."""
    flow_attr = await seed_flow(wf_conn, wf_schema)
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_attr,
        step_key="ordinary_step",
        status="failed",
        error_class="OrdinaryStepError",
        finished_offset_s=0.0,
    )
    running_effect = await seed_running_node(
        wf_conn, wf_schema, flow_attr, step_key="older.__on_exhaustion"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET metadata = metadata || '{\"wf_after_terminal_effect\": true}'::jsonb "
        "WHERE id = $1",
        running_effect,
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_attr,
        step_key="newer.__on_exhaustion",
        status="failed",
        extra_meta={"wf_after_terminal_effect": True},
        error_class="EffectError",
        finished_offset_s=30.0,
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_attr,
        step_key=WF_LOOP_ESCALATION_STEP_KEY,
        status="failed",
        error_class="EscalationError",
        finished_offset_s=60.0,
    )

    failure_row = await wf_conn.fetchrow(
        render_sql(FLOW_FAILURE_SQL_TEMPLATE, wf_schema), flow_attr
    )
    assert failure_row is not None
    assert failure_row["step_key"] == "ordinary_step", (
        f"FLOW_FAILURE_SQL_TEMPLATE attributed failure to non-ordinary row: {dict(failure_row)}"
    )
    assert failure_row["error_class"] == "OrdinaryStepError", dict(failure_row)

    # A parent joining this failed child reads the same causal failure, not a
    # post-terminal obligation that happened to fail later.
    from taskq.workflows._childflow import (
        _CHILD_FAILURE_READ_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the spawn handle's production failure-attribution statement is the boundary under test.
    )

    child_failure = await wf_conn.fetchrow(
        render_sql(_CHILD_FAILURE_READ_SQL, wf_schema), flow_attr
    )
    assert child_failure is not None
    assert child_failure["error_class"] == "OrdinaryStepError", dict(child_failure)

    async with wf_conn.transaction():
        assert await wf_conn.fetchval(wf_sql.emit_root_lock, flow_attr) == flow_attr
        gated = await wf_conn.fetchrow(
            wf_sql.flow_failed_gated, flow_attr, CANCEL_ORIGIN_PEER_FAILURE
        )
        assert gated is not None
        assert gated["flow_failed"] == 1, (
            "WF_FLOW_FAILED_GATED_SQL withheld root failure because of a "
            "non-ordinary wf_after_terminal_effect row"
        )


@pytest.mark.parametrize(
    ("node_key", "obligation_meta"),
    [
        ("work.__on_exhaustion", {"wf_after_terminal_effect": True}),
        (WF_LOOP_ESCALATION_STEP_KEY, None),
    ],
    ids=["terminal_effect", "loop_escalation"],
)
async def test_retrying_failed_post_terminal_obligation_does_not_reopen_root(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    node_key: str,
    obligation_meta: dict[str, Any] | None,
) -> None:
    """Retrying either post-terminal obligation through retry_workflow_node
    (shared by CLI and admin node-retry) re-arms that leaf alone: it must not
    reopen a terminal root, bump run_epoch, or re-arm exit-skipped nodes."""
    flow_id = await seed_flow(wf_conn, wf_schema, status="failed")
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET run_epoch = 1, finished_at = clock_timestamp(), error_class = 'StepFailed' "
        "WHERE id = $1",
        flow_id,
    )
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="work",
        status="failed",
        error_class="StepFailed",
    )
    skipped_node = await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="after_exit",
        status="succeeded",
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET result = \'{{"skipped": true}}\'::jsonb WHERE id = $1',
        skipped_node,
    )
    obligation_id = await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key=node_key,
        status="failed",
        extra_meta=obligation_meta,
        error_class="ObligationTransportError",
    )

    retried = await retry_workflow_node(
        wf_pool,
        schema=wf_schema,
        flow_id=flow_id,
        node_key=node_key,
        reason="retry failed post-terminal obligation",
        principal="operator:test",
    )
    assert retried == 1

    obligation_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', obligation_id
    )
    assert obligation_status == "pending"

    root = await wf_conn.fetchrow(
        f'SELECT status::text AS status, run_epoch, finished_at FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root is not None
    assert root["status"] == "failed", (
        f"retrying {node_key} reopened terminal root to {root['status']!r}"
    )
    assert root["run_epoch"] == 1, (
        f"retrying {node_key} bumped run_epoch from 1 to {root['run_epoch']!r}"
    )
    assert root["finished_at"] is not None

    skipped_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', skipped_node
    )
    assert skipped_status == "succeeded", (
        f"retrying {node_key} re-armed exit-skipped node to {skipped_status!r}"
    )


# ── Defect 5: wf_join_rederive_call drains root-only quiescence bursts ───


async def test_wf_join_rederive_drains_root_only_quiescence_burst_in_single_tick(
    wf_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """wf_join_rederive_call must include roots_updated in its returned work
    count so _sweep_loop's drain=True drains a root-only quiescence burst
    larger than one batch within a single sweep tick."""
    from taskq.worker import _leader_sweeps

    schema = module_pg_schema.schema_name
    # Seed 5 quiesced flows (zero join-wait rows, only roots needing terminalization)
    # with event_writer_batch_size=2 and sweep_drain_batches=4 and a 60s sweep interval.
    # One tick must drain all 5 roots (batches of 2 + 2 + 1) without waiting 60s.
    root_ids: list[JobId] = []
    for index in range(5):
        flow_id = await seed_flow(wf_conn, schema)
        await _seed_pending_node(
            wf_conn, schema, flow_id, step_key=f"done_{index}", status="succeeded"
        )
        root_ids.append(flow_id)

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": module_pg_schema.pg_dsn,
            "TASKQ_SCHEMA_NAME": schema,
            "TASKQ_SWEEP_INTERVAL": "60.0",
            "TASKQ_EVENT_WRITER_BATCH_SIZE": "2",
            "TASKQ_SWEEP_DRAIN_BATCHES": "4",
            "TASKQ_HEARTBEAT_INTERVAL": "0.5",
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "0.1",
            "TASKQ_LOCK_LEASE": "3.0",
            "TASKQ_WATCHDOG_LOOP_LAG_BUDGET": "1.2",
            "TASKQ_WATCHDOG_LOOP_LAG_WARN_BUDGET": "0.5",
            "TASKQ_WATCHDOG_CHECK_INTERVAL": "0.25",
            "TASKQ_CANCELLATION_GRACE_PERIOD": "0.0",
            "TASKQ_CLEANUP_GRACE_PERIOD": "0.0",
        },
        validate=False,
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=module_pg_pool,
        heartbeat_pool=module_pg_pool,
        worker_pool=module_pg_pool,
        notify_conn=None,
        leader_conn=None,
    )
    deps.is_leader.set()
    backend = PostgresBackend(
        deps=deps,  # type: ignore[arg-type]  # Why: WorkerDeps is the BackendDeps the runtime uses.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    ctx = SweepContext(
        deps=deps,
        backend=backend,
        clock=SystemClock(),
        worker_id=new_uuid(),
    )

    async def _all_roots_terminal() -> bool:
        statuses = await module_pg_pool.fetch(
            f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',
            root_ids,
        )
        return len(statuses) == len(root_ids) and all(
            row["status"] == "succeeded" for row in statuses
        )

    async with managed_loop(
        lambda shutdown: _leader_sweeps._sweep_loop(ctx, shutdown), name="sweep-loop"
    ):
        await wait_for_condition(
            _all_roots_terminal,
            description=(
                "wf_join_rederive must drain all 5 quiesced roots within a single "
                "tick (batch_size=2, drain_batches=4, sweep_interval=60s)"
            ),
            timeout=5.0,
            poll_interval=0.05,
        )


# ── the deferred-failure and cancel-origin projection contract ────────────


async def test_deferred_root_failure_reports_unabsorbed_while_the_cause_stays_attributed(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A withheld root failure finalizes through the maintenance leg with its
    own documented class ('UnabsorbedNodeFailure'), while the run's failure
    face still attributes the CAUSAL node and its own error class — and the
    peer-cancelled body projects the peer cause on its node-terminal event,
    never the operator's class."""
    (
        flow_id,
        _join_id,
        failed_peer,
        running_peer,
        _pending_peer,
    ) = await _seed_fail_closed_branch_peers(wf_conn, wf_schema)
    failed_worker, failed_attempt, failed_epoch = await claim_view(wf_conn, wf_schema, failed_peer)
    running_worker, running_attempt, running_epoch = await claim_view(
        wf_conn, wf_schema, running_peer
    )
    failed_ledger, failed_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        attempt=failed_attempt,
        epoch=failed_epoch,
    )
    await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=running_peer,
        step_key="branch_running",
        attempt=running_attempt,
        epoch=running_epoch,
    )
    await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        worker_id=failed_worker,
        attempt=failed_attempt,
        claim_epoch=failed_epoch,
        outcome="failed",
        error_class="ValueError",
        error_message="peer branch failed",
        ledger_id=failed_ledger,
        ledger_claimed_at=failed_claimed_at,
    )
    assert (
        await terminalize_operator_cancelled_claim(
            wf_pool,
            schema=wf_schema,
            worker_id=running_worker,
            job_id=running_peer,
            attempt=running_attempt,
            claim_epoch=running_epoch,
        )
        == "applied"
    )

    # The peer's node-terminal projection carries the committed class.
    projected = await wf_conn.fetchrow(
        f"""SELECT payload FROM "{wf_schema}".wf_node_stream
            WHERE node_id = $1 AND kind = 'wf.node.terminal'
            ORDER BY seq DESC LIMIT 1""",
        running_peer,
    )
    assert projected is not None
    payload = _as_dict(projected["payload"])
    assert payload.get("error_class") == CANCEL_ORIGIN_PEER_FAILURE, payload

    await sweep_join_rederive(wf_pool, wf_sql)
    root = await wf_conn.fetchrow(
        f'SELECT status::text AS status, error_class FROM "{wf_schema}".jobs WHERE id = $1',
        flow_id,
    )
    assert root is not None
    assert root["status"] == "failed", dict(root)
    assert root["error_class"] == "UnabsorbedNodeFailure", dict(root)

    # ... and the run's failure face still names the CAUSAL node.
    failure = await wf_conn.fetchrow(render_sql(FLOW_FAILURE_SQL_TEMPLATE, wf_schema), flow_id)
    assert failure is not None
    assert failure["step_key"] == "branch_failed", dict(failure)
    assert failure["error_class"] == "ValueError", dict(failure)


async def test_a_rearmed_peer_cancelled_row_runs_a_fresh_episode(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Re-arming a cooperatively cancelled row starts a fresh episode: the
    phase mark, the request stamp and the peer cause are all cleared, so the
    next running claim is not a cancelled-claim recovery candidate and its
    terminal commits its own outcome instead of being converted again."""
    (
        flow_id,
        _join_id,
        failed_peer,
        called_peer,
        pending_peer,
    ) = await _seed_fail_closed_branch_peers(wf_conn, wf_schema)
    failed_worker, failed_attempt, failed_epoch = await claim_view(wf_conn, wf_schema, failed_peer)
    peer_worker, peer_attempt, peer_epoch = await claim_view(wf_conn, wf_schema, called_peer)
    failed_ledger, failed_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        attempt=failed_attempt,
        epoch=failed_epoch,
    )
    await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=called_peer,
        step_key="branch_running",
        attempt=peer_attempt,
        epoch=peer_epoch,
    )
    await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=failed_peer,
        step_key="branch_failed",
        worker_id=failed_worker,
        attempt=failed_attempt,
        claim_epoch=failed_epoch,
        outcome="failed",
        error_class="ValueError",
        error_message="peer branch failed",
        ledger_id=failed_ledger,
        ledger_claimed_at=failed_claimed_at,
    )
    # The production sequence up to the operator's hand-back: the cascade marks
    # the running body, the body unwinds through the engine's cancelled door.
    assert (
        await terminalize_operator_cancelled_claim(
            wf_pool,
            schema=wf_schema,
            worker_id=peer_worker,
            job_id=called_peer,
            attempt=peer_attempt,
            claim_epoch=peer_epoch,
        )
        == "applied"
    )
    marked = await wf_conn.fetchrow(
        f"""SELECT status::text AS status, cancel_phase, cancel_requested_at, metadata
            FROM "{wf_schema}".jobs WHERE id = $1""",
        called_peer,
    )
    assert marked is not None
    assert marked["status"] == "cancelled", dict(marked)
    assert int(marked["cancel_phase"]) == 1, dict(marked)
    assert marked["cancel_requested_at"] is not None, dict(marked)
    marked_meta = _as_dict(marked["metadata"])
    assert marked_meta.get("cancel_phase") == "cooperative", marked_meta
    assert "peer_cancel" in marked_meta, marked_meta

    # The manual re-arm (the generic job retry an operator holds for a
    # cancelled row) starts a fresh episode.
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": module_pg_schema.pg_dsn,
            "TASKQ_SCHEMA_NAME": wf_schema,
        },
        validate=False,
    )
    deps = WorkerDeps(
        settings=settings,
        dispatcher_pool=module_pg_pool,
        heartbeat_pool=module_pg_pool,
        worker_pool=module_pg_pool,
        notify_conn=None,
        leader_conn=None,
    )
    backend = PostgresBackend(
        deps=deps,  # type: ignore[arg-type]  # Why: WorkerDeps is the BackendDeps the runtime uses.
        clock=SystemClock(),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )
    assert await backend.retry_job(called_peer) is True

    rearmed = await wf_conn.fetchrow(
        f"""SELECT status::text AS status, cancel_phase, cancel_requested_at, metadata
            FROM "{wf_schema}".jobs WHERE id = $1""",
        called_peer,
    )
    assert rearmed is not None
    assert rearmed["status"] == "pending", dict(rearmed)
    assert int(rearmed["cancel_phase"]) == 0, dict(rearmed)
    assert rearmed["cancel_requested_at"] is None, dict(rearmed)
    rearmed_meta = _as_dict(rearmed["metadata"])
    assert "cancel_phase" not in rearmed_meta, rearmed_meta
    assert "peer_cancel" not in rearmed_meta, rearmed_meta

    # The next claim is an ORDINARY expired claim, not the cancelled-claim
    # recovery's subject: the marks that would select it are gone.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', attempt = attempt + 1, "
        "claim_epoch = claim_epoch + 1, locked_by_worker = $2, "
        "lock_expires_at = now() - interval '1 hour' WHERE id = $1",
        called_peer,
        new_uuid(),
    )
    candidates = await wf_conn.fetch(
        wf_sql.cancelled_claim_candidates,
        timedelta(seconds=0),
        timedelta(seconds=0),
        100,
    )
    assert [str(row["id"]) for row in candidates] == [], candidates

    fresh_worker, fresh_attempt, fresh_epoch = await claim_view(wf_conn, wf_schema, called_peer)
    fresh_ledger, fresh_claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=called_peer,
        step_key="branch_running",
        attempt=fresh_attempt,
        epoch=fresh_epoch,
    )
    fresh = await finalize_node(
        wf_pool,
        wf_sql,
        flow_id=flow_id,
        job_id=called_peer,
        step_key="branch_running",
        worker_id=fresh_worker,
        attempt=fresh_attempt,
        claim_epoch=fresh_epoch,
        outcome="succeeded",
        result={"ok": True},
        ledger_id=fresh_ledger,
        ledger_claimed_at=fresh_claimed_at,
    )
    assert fresh.applied is True
    assert fresh.outcome == "succeeded"
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', called_peer
        )
        == "succeeded"
    )
    # The cancelled peer that was never re-armed keeps its terminal verdict.
    untouched = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', pending_peer
    )
    assert untouched == "cancelled", untouched


async def test_batch_loop_exhaust_lets_a_committed_root_cancel_own_the_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The batch exhaust decides the run's verdict from the row version its
    root lock handed it: an operator cancel that commits while the statement
    waits on that lock suppresses the loop's failure write, and the root is
    never overwritten from 'cancelled' to 'failed'."""
    loop_worker = JobId(new_uuid())
    flow_id = await seed_flow(wf_conn, wf_schema)
    loop_id = await _seed_loop_node(wf_conn, wf_schema, flow_id, worker_id=loop_worker)

    conn_cancel = await wf_pool.acquire()
    conn_exhaust = await wf_pool.acquire()
    try:
        cancel_tx = conn_cancel.transaction()
        await cancel_tx.start()
        assert (
            await conn_cancel.fetchval(
                f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
                "finished_at = clock_timestamp() WHERE id = $1 RETURNING id",
                flow_id,
            )
            == flow_id
        )

        exhaust_pid = await conn_exhaust.fetchval("SELECT pg_backend_pid()")
        exhaust_task = asyncio.create_task(
            conn_exhaust.fetch(
                render_loop_sql(LOOP_EXHAUST_BATCH_SQL, wf_schema),
                [loop_id],
                ["IterationLimitExhausted"],
                ['{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}'],
                ["iteration cap reached"],
                [loop_worker],
                [1],
                [1],
                ["refine"],
                [None],
            )
        )
        await _wait_for_lock_wait(wf_conn, exhaust_pid, exhaust_task)
        await cancel_tx.commit()

        winners = await asyncio.wait_for(exhaust_task, timeout=8.0)
    finally:
        await wf_pool.release(conn_cancel)
        await wf_pool.release(conn_exhaust)

    assert winners == [], [dict(row) for row in winners]
    root = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert root == "cancelled", root
    loop_status = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        loop_id,
    )
    assert loop_status is not None
    assert loop_status["status"] == "running", dict(loop_status)
    assert "iteration_state" not in _as_dict(loop_status["metadata"]), dict(loop_status)


async def test_post_terminal_obligations_are_outside_the_run_graph_on_every_read(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    module_pg_schema: ModulePgSchema,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A run's rollup, its fleet progress sample and the CLI's run list all
    count ORDINARY graph members: a failed post-terminal effect leaf and a
    live loop escalation neither fail the run's derived status nor appear as
    graph nodes."""
    flow_id = await seed_flow(wf_conn, wf_schema, workflow="quiescence_graph_scope")
    await _seed_pending_node(wf_conn, wf_schema, flow_id, step_key="work", status="succeeded")
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="work.__on_exhaustion",
        status="failed",
        extra_meta={"wf_after_terminal_effect": True},
        error_class="EffectFailure",
    )
    await seed_running_node(wf_conn, wf_schema, flow_id, step_key=WF_LOOP_ESCALATION_STEP_KEY)

    rollup = await wf_conn.fetch(wf_sql.workflow_rollup, flow_id)
    assert {(row["status"], int(row["count"])) for row in rollup} == {("succeeded", 1)}, [
        dict(row) for row in rollup
    ]

    from taskq.workflows._sql_status import (
        WORKFLOW_PROGRESS_SQL,  # pyright: ignore[reportPrivateImportUsage]  # Why: the sampler is a module constant the leader renders, not a bundle member.
    )

    progress = await wf_conn.fetch(WORKFLOW_PROGRESS_SQL.format(schema=wf_schema))
    scoped = {
        (row["workflow"], row["state"], int(row["count"]))
        for row in progress
        if row["workflow"] == "quiescence_graph_scope"
    }
    assert scoped == {("quiescence_graph_scope", "complete", 1)}, sorted(scoped)

    from taskq.cli import _flows_list
    from taskq.settings import TaskQSettings

    settings = TaskQSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": module_pg_schema.pg_dsn,
            "TASKQ_SCHEMA_NAME": wf_schema,
        },
        validate=False,
    )
    await _flows_list(settings, 50)
    printed = capsys.readouterr().out
    run_line = next(line for line in printed.splitlines() if str(flow_id) in line)
    assert "complete" in run_line, run_line
    assert "nodes=1 " in run_line, run_line


async def test_single_loop_exhaust_leaves_a_resolved_resting_representation_to_its_fence(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A resting row the run's own liveness derivation treats as resolved (a
    join-wait row carrying ``blocking_reason``) is never cancelled by the
    exhaust: it keeps its own resolution, which the terminal-flow fence names
    on the next re-derive pass. The run's failure is not withheld by it."""
    loop_worker = JobId(new_uuid())
    flow_id = await seed_flow(wf_conn, wf_schema)
    loop_id = await _seed_loop_node(wf_conn, wf_schema, flow_id, worker_id=loop_worker)
    join_waiter = await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="waiter",
        extra_meta={"blocking_reason": "join"},
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET deps_pending = 2 WHERE id = $1', join_waiter
    )

    async with wf_conn.transaction():
        result = await wf_conn.fetchrow(
            render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
            loop_id,
            "IterationLimitExhausted",
            '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
            "iteration cap reached",
            loop_worker,
            1,
            1,
            "refine",
            None,
        )
    assert result is not None
    assert result["loop_exhausted"] == 1
    assert result["flow_terminalized"] == 1
    assert list(result["cancelled_sibling_ids"] or ()) == []

    waiter = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        join_waiter,
    )
    assert waiter is not None
    assert waiter["status"] == "pending", dict(waiter)
    assert _as_dict(waiter["metadata"]).get("blocking_reason") == "join", dict(waiter)
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
        )
        == "failed"
    )

    # The terminal-flow fence names the waiter's resolution on the next pass.
    await sweep_join_rederive(wf_pool, wf_sql)
    fenced = await wf_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
        join_waiter,
    )
    assert fenced is not None
    assert fenced["status"] == "pending", dict(fenced)
    assert _as_dict(fenced["metadata"]).get("blocking_reason") in (
        "flow_dead",
        "failed_parent",
        "orphan_parent",
    ), dict(fenced)


@pytest.mark.parametrize("blocking_reason", ["join", "body_unavailable"])
async def test_single_loop_exhaust_cancels_a_claimable_marked_sibling(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    blocking_reason: str,
) -> None:
    """A fired join and a body-unavailable join are claimable pending work,
    not resolved join-wait representations. Loop exhaustion must cancel them
    rather than leaving them dispatch-fenced beneath the failed root."""
    loop_worker = JobId(new_uuid())
    flow_id = await seed_flow(wf_conn, wf_schema)
    loop_id = await _seed_loop_node(wf_conn, wf_schema, flow_id, worker_id=loop_worker)
    claimable = await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="claimable_marked_sibling",
        extra_meta={"blocking_reason": blocking_reason},
    )

    result = await wf_conn.fetchrow(
        render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
        loop_id,
        "IterationLimitExhausted",
        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
        "iteration cap reached",
        loop_worker,
        1,
        1,
        "refine",
        None,
    )

    assert result is not None and result["loop_exhausted"] == 1
    assert list(result["cancelled_sibling_ids"] or ()) == [claimable]
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', claimable
        )
        == "cancelled"
    )


@pytest.mark.parametrize("blocking_reason", ["join", "body_unavailable"])
async def test_root_failure_waits_for_a_claimable_fired_join(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
    blocking_reason: str,
) -> None:
    """A pending fired join (deps_pending=0) remains claimable when it
    carries either its retained ``join`` marker or a ``body_unavailable``
    loudness record. Neither root-failure seat may terminalize the run while
    that work remains dispatchable."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="failed_sibling",
        status="failed",
        error_class="SiblingFailed",
    )
    fired_join = await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="fired_join",
        extra_meta={"blocking_reason": blocking_reason},
    )

    async with wf_conn.transaction():
        assert await wf_conn.fetchval(wf_sql.emit_root_lock, flow_id) == flow_id
        gated = await wf_conn.fetchrow(
            wf_sql.flow_failed_gated, flow_id, CANCEL_ORIGIN_PEER_FAILURE
        )
    assert gated is not None and gated["flow_failed"] == 0

    maintained = await wf_conn.fetchrow(wf_sql.workflow_root_maintain, 100)
    assert maintained is not None and maintained["roots_updated"] == 0
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', fired_join
        )
        == "pending"
    )


async def test_single_loop_exhaust_with_a_live_park_cancels_an_unparked_sibling(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_sql: WorkflowSql,
) -> None:
    """A live capacity park owns its parked source, not every other resting
    node in the run. An ordinary pending sibling still needs its cancelled
    terminal before the root fails closed."""
    loop_worker = JobId(new_uuid())
    flow_id = await seed_flow(wf_conn, wf_schema)
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".wf_emit_capacity (flow_id, bound) VALUES ($1, 1)',
        flow_id,
    )
    loop_id = await _seed_loop_node(wf_conn, wf_schema, flow_id, worker_id=loop_worker)
    parked_source = await _seed_pending_node(
        wf_conn,
        wf_schema,
        flow_id,
        step_key="parked_source",
        status="scheduled",
        extra_meta={
            "blocking_reason": "backpressure",
            "wf_deferral": {
                "signal": "EmitBackpressure",
                "consume_budget": False,
                "attempt": 0,
            },
            "wf_emit_backpressure": {"version": 1, "page_width": 1},
        },
    )
    unparked = await _seed_pending_node(wf_conn, wf_schema, flow_id, step_key="unparked_sibling")
    assert await wf_conn.fetchval(wf_sql.emit_park_exists, flow_id) == 1

    result = await wf_conn.fetchrow(
        render_loop_sql(LOOP_EXHAUST_SQL, wf_schema),
        loop_id,
        "IterationLimitExhausted",
        '{"iteration_state": "iteration_cap_exhausted", "kind": "loop"}',
        "iteration cap reached",
        loop_worker,
        1,
        1,
        "refine",
        None,
    )

    assert result is not None and result["loop_exhausted"] == 1
    assert result["flow_terminalized"] == 1
    assert list(result["cancelled_sibling_ids"] or ()) == [unparked]
    assert (
        await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', unparked
        )
        == "cancelled"
    )
    # The park itself is NOT settled: the capacity contract makes the terminal
    # root the park's owner (the promotion CAS refuses it, the source keeps
    # zero wakes, the intent row stays the operator-facing record), so the
    # exhaust must leave it exactly where the emit machinery put it.
    parked = await wf_conn.fetchrow(
        f"""SELECT status::text AS status, metadata FROM "{wf_schema}".jobs
            WHERE id = $1""",
        parked_source,
    )
    assert parked is not None
    assert parked["status"] == "scheduled", dict(parked)
    parked_meta = _as_dict(parked["metadata"])
    assert parked_meta.get("blocking_reason") == "backpressure", parked_meta
    assert parked_meta.get("wf_emit_backpressure", {}).get("wakes", 0) == 0, parked_meta
    assert await wf_conn.fetchval(wf_sql.emit_park_exists, flow_id) == 1

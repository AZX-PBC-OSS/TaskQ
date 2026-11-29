"""Regression pins for the workflow operator-cancel contracts.

Each test pins one shipped contract, named for the behaviour rather than for
where it was found:

* The unstarted-claim and shutdown-claim workflow doors restore the generic
  ``mark_cancelled`` when the workflow seam answers ``NOT_WORKFLOW``.
* ``mark_snoozed`` and ``mark_interrupted`` carry the workflow-node
  dual-carrier cancel fence, so metadata-only cancels are never laundered.
* The shutdown's RELEASING phase bounds its workflow operator-cancel writes to
  the remaining shutdown budget, settles them concurrently, and starts no
  write once the budget is gone; the operator-cancel door bounds
  ``pool.acquire()`` by ``dispatcher_command_timeout``.
* Reading ``cancel_origin`` or awaiting ``wait_cancelled()`` after a raw
  ``cancel_event.set()`` with ``CancelOrigin.NONE`` raises ``RuntimeError``.
* The internal step doors (``run_fleet_claimed_step``, ``_execute_claimed``,
  ``_execute_claimed_tail``) require ``cancel_state``; the public ``run`` /
  ``FlowRunner`` keep their defaults.
* ``cancel_workflow_run(..., reason=None)`` preserves ``None`` in
  ``metadata.wf_cancel.reason`` (matching ``admin_audit.reason``) while keeping
  ``"cancel_workflow"`` on ``jobs.error_message``, and a lone surrogate in
  ``reason``/``principal`` is sanitized at the ``audit.py`` leaf instead of
  aborting the cancel.
* A ``skip=`` node racing an operator cancel commits and projects the cancelled
  terminal, never a skip record on a stopped run.
* A post-close ``ProgressEmitter.emit`` counts on ``write_errors`` and warns
  (``progress-flush-lost``); a second ``aclose`` is a no-op.
* ``hydrate_operator_record`` reports the first ``CancelledError`` it absorbs
  before succeeding on retry.
* ``tests/test_double_signature_drift.py`` handles ``*args`` two-sidedly and
  carries no stale ``fire_cancel_notify`` allow-list entry.
* Every wall-clock observation-bound test carries
  ``@pytest.mark.load_sensitive``, and the mutation surfaces name the guard
  modules and their killer suites.
* The loop budget sweep's plan walks its budget predicate from an index,
  audited on the shipped statement (the EXPLAIN constant is derived from it).
* ``__all__`` exports match the cross-module contracts in ``_ctx_cancel.py``,
  ``_worker_execution.py`` and ``backend/_sweeps.py``.

The structured-log coverage for the same arms lives in
``tests/test_wf_cancel_log_signals.py``, beside the arms it pins.
"""

# ruff: noqa: S608  # Why: every SQL interpolation is the fixture-validated schema identifier; all values are $-bound.

from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import json
import uuid
from collections.abc import AsyncGenerator
from datetime import timedelta
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend import _sweeps as backend_sweeps
from taskq.backend._cancel_notify import fire_cancel_notify
from taskq.backend._protocol import Backend, CancelPhase, JobId
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import CancelOrigin, JobContext
from taskq.obs import bind_job_context
from taskq.settings import WorkerSettings
from taskq.testing.in_memory import PassthroughPayload
from taskq.testing.settings import make_integration_settings
from taskq.worker import shutdown as shutdown_mod
from taskq.worker._wf_seam import WorkflowCancelVerdict, terminalize_workflow_operator_cancel
from taskq.worker.cancel import _ActiveJob, hydrate_operator_record
from taskq.worker.deps import WorkerDeps
from taskq.worker.run import _release_flow_shutdown_claim, _release_unstarted_claim
from taskq.worker.shutdown import orchestrate_shutdown
from taskq.workflows import Promise, StepContext, WorkflowApp, build, run, step
from taskq.workflows import _worker_execution as wf_exec
from taskq.workflows._progress import ProgressEmitter
from taskq.workflows._progress_read import run_display
from taskq.workflows._sql import WorkflowSql
from taskq.workflows.api import _ctx_cancel as ctx_cancel_mod
from taskq.workflows.api._ctx import build_step_context
from taskq.workflows.api._ctx_cancel import CancelState
from taskq.workflows.api._runner import FlowRunner
from taskq.workflows.api._runner_exit import cancel_workflow_run
from taskq.workflows.api._sql_loop import LOOP_BUDGET_EXPLAIN_SQL, render_loop_sql
from tests._stub_job_row import make_job
from tests._wf_fixtures import seed_flow, seed_ledger_claim, seed_running_node
from tests.test_double_signature_drift import (
    _NARROWER_BY_DESIGN,
    _narrower,
    _params_from_ast,
    _params_from_signature,
)
from tests.test_wf_operator_cancel_channel import (
    _dispatch_one,
    _DoorHarness,
)

_REPO = Path(__file__).resolve().parents[1]

# ── Shared test helpers ──────────────────────────────────────────────────


class _BackendDeps:
    def __init__(self, settings: WorkerSettings, pool: asyncpg.Pool) -> None:
        self.settings = settings
        self.worker_pool = pool
        self.dispatcher_pool = pool
        self.heartbeat_pool = pool


def _pg_backend(pool: asyncpg.Pool, dsn: str, schema: str) -> PostgresBackend:
    settings = make_integration_settings(dsn, SCHEMA_NAME=schema)
    return PostgresBackend(
        deps=cast(Any, _BackendDeps(settings, pool)),
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


def _worker_deps(settings: WorkerSettings, pool: asyncpg.Pool) -> WorkerDeps:
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
        workflow_execution_capable=True,
    )


def _unit_settings(
    *,
    termination_grace: float = 10.0,
    cancellation_grace: float = 0.0,
    cleanup_grace: float = 0.0,
) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://x:x@localhost/x",
            "TASKQ_SCHEMA_NAME": "taskq",
            "TASKQ_TERMINATION_GRACE_PERIOD": str(termination_grace),
            "TASKQ_CANCELLATION_GRACE_PERIOD": str(cancellation_grace),
            "TASKQ_CLEANUP_GRACE_PERIOD": str(cleanup_grace),
            "TASKQ_LOCK_LEASE": "45.0",
            "TASKQ_HEARTBEAT_INTERVAL": "5.0",
        }
    )


def _make_active_workflow_job(*, worker_id: uuid.UUID) -> _ActiveJob:
    job_id = new_uuid()
    fake_task = MagicMock()
    fake_task.done.return_value = False
    fake_task.cancelling.return_value = 0
    ctx: JobContext[BaseModel] = JobContext(
        job_id=job_id,
        actor="flow",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=worker_id,
        payload=PassthroughPayload(),
        jobs=SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=None,
            backend=MagicMock(spec=Backend),
        ),
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=job_id,
            actor="flow",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    ctx._set_cancel_origin(CancelOrigin.OPERATOR)
    ctx.cancel_event.set()
    active = _ActiveJob(
        job_id=JobId(job_id),
        task=fake_task,
        ctx=ctx,
        cancel_phase=CancelPhase.FORCED,
        cancel_origin=CancelOrigin.OPERATOR,
        workflow_claim=True,
    )
    return active


def _step_ctx(state: CancelState) -> StepContext:
    return build_step_context(
        flow_id=uuid.UUID(int=1),
        job_id=uuid.UUID(int=2),
        node_key="solo",
        attempt=1,
        claim_epoch=1,
        pool=cast(Any, None),
        wsql=WorkflowSql.build("wf_cancel_review_pins"),
        input={},
        cancel_state=state,
    )


async def _seed_non_node_with_flow_id(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, int, int, str]:
    flow_id = await seed_flow(conn, schema)
    row_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    await conn.execute(
        f'UPDATE "{schema}".jobs SET step_key = NULL, cancel_phase = 1, '
        "started_at = clock_timestamp(), cancel_requested_at = clock_timestamp() "
        "WHERE id = $1",
        row_id,
    )
    rec = await conn.fetchrow(
        "SELECT locked_by_worker, attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{schema}".jobs WHERE id = $1',
        row_id,
    )
    assert rec is not None and rec["locked_by_worker"] is not None
    return (
        row_id,
        JobId(rec["locked_by_worker"]),
        int(rec["attempt"]),
        int(rec["claim_epoch"]),
        str(flow_id),
    )


# ── the workflow seam's NOT_WORKFLOW restores the generic cancel writer ──


@pytest.mark.integration
async def test_an_unstarted_non_node_claim_still_takes_the_generic_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    row_id, holder, attempt, claim_epoch, flow_id = await _seed_non_node_with_flow_id(
        wf_conn, wf_schema
    )
    job = make_job(job_id=row_id, actor="flow", attempt=attempt)
    object.__setattr__(job, "claim_epoch", claim_epoch)
    object.__setattr__(job, "metadata", {"flow_id": flow_id})
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    backend = _pg_backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    outcome = await _release_unstarted_claim(
        backend,
        job,
        holder,
        deps,
        event_prefix="dispatch-workflow-unresolvable",
        snooze_for=timedelta(seconds=10),
        metadata_update={"released_reason": "workflow-body-unresolvable"},
        workflow_cancel=True,
    )
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', row_id
    )
    assert (outcome, status) == ("cancelled", "cancelled")


@pytest.mark.integration
async def test_a_shutdown_non_node_claim_still_takes_the_generic_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    row_id, holder, attempt, claim_epoch, flow_id = await _seed_non_node_with_flow_id(
        wf_conn, wf_schema
    )
    job = make_job(job_id=row_id, actor="flow", attempt=attempt)
    object.__setattr__(job, "claim_epoch", claim_epoch)
    object.__setattr__(job, "metadata", {"flow_id": flow_id})
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    backend = _pg_backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)
    ctx: JobContext[BaseModel] = JobContext(
        job_id=row_id,
        actor="flow",
        queue="default",
        attempt=attempt,
        claim_epoch=claim_epoch,
        worker_id=holder,
        payload=PassthroughPayload(),
        jobs=SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=None,
            backend=backend,
        ),
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=row_id,
            actor="flow",
            queue="default",
            attempt=attempt,
            identity_key=None,
            trace_id="",
        ),
    )

    await _release_flow_shutdown_claim(
        backend=backend,
        deps=deps,
        job=job,
        worker_id=holder,
        ctx=ctx,
    )
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', row_id
    )
    assert status == "cancelled"


# ── the dual-carrier cancel fence on mark_snoozed / mark_interrupted ─────


async def _seed_metadata_only_cancelled_node(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    rec = await conn.fetchrow(
        "SELECT locked_by_worker, attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{schema}".jobs WHERE id = $1',
        node_id,
    )
    assert rec is not None and rec["locked_by_worker"] is not None
    holder = JobId(rec["locked_by_worker"])
    attempt = int(rec["attempt"])
    claim_epoch = int(rec["claim_epoch"])
    await seed_ledger_claim(
        conn,
        schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=attempt,
        epoch=claim_epoch,
    )
    await conn.execute(
        f'UPDATE "{schema}".jobs SET status = $$cancelled$$, '
        "error_class = 'WorkflowCancelled', finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
    )
    await conn.execute(
        f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    return flow_id, node_id, holder, attempt, claim_epoch


@pytest.mark.integration
async def test_a_metadata_carried_cancel_fences_mark_snoozed(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    _flow_id, node_id, holder, attempt, claim_epoch = await _seed_metadata_only_cancelled_node(
        wf_conn, wf_schema
    )
    backend = _pg_backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    verdict = await backend.mark_snoozed(
        node_id,
        holder,
        timedelta(seconds=5),
        metadata_update={},
        attempt=attempt,
        claim_epoch=claim_epoch,
    )
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert (verdict, status) == ("noop", "running")


@pytest.mark.integration
async def test_a_metadata_carried_cancel_fences_mark_interrupted(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    _flow_id, node_id, holder, attempt, claim_epoch = await _seed_metadata_only_cancelled_node(
        wf_conn, wf_schema
    )
    backend = _pg_backend(wf_pool, module_pg_schema.pg_dsn, wf_schema)

    verdict = await backend.mark_interrupted(
        node_id,
        holder,
        attempt=attempt,
        claim_epoch=claim_epoch,
        hold=timedelta(0),
    )
    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', node_id
    )
    assert (verdict, status) == ("noop", "running")


# ── RELEASING bounds and runs its workflow cancels concurrently ──────────


class _IdleDrainPool:
    """Minimal pool stub for shutdown unit pins (drain executes UPDATE 0)."""

    def acquire(self, *, timeout: float | None = None) -> Any:
        @contextlib.asynccontextmanager
        async def _cm() -> AsyncGenerator[Any, None]:
            conn = MagicMock()
            conn.execute = AsyncMock(return_value="UPDATE 0")
            yield conn

        return _cm()


@pytest.mark.load_sensitive
async def test_releasing_bounds_workflow_cancels_to_the_remaining_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker_id = new_uuid()
    settings = _unit_settings(termination_grace=10.0, cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _worker_deps(settings, cast(Any, _IdleDrainPool()))
    loop = asyncio.get_running_loop()
    deps.shutdown_started_at = loop.time() - 9.85
    for _ in range(2):
        active = _make_active_workflow_job(worker_id=worker_id)
        await deps.active_jobs.register(active.job_id, active.task, active.ctx, workflow_claim=True)
        registered = deps.active_jobs.get(active.job_id)
        assert registered is not None
        registered.cancel_phase = CancelPhase.FORCED
        registered.cancel_origin = CancelOrigin.OPERATOR

    backend = MagicMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="pending")
    backend.mark_cancelled = AsyncMock(return_value=True)

    release_gate = asyncio.Event()

    async def _hung_wf_cancel(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(release_gate.wait(), timeout=0.8)
        return WorkflowCancelVerdict.APPLIED

    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", _hung_wf_cancel)

    shutdown_event = asyncio.Event()
    started = loop.time()
    try:
        await asyncio.wait_for(
            orchestrate_shutdown(deps, settings, worker_id, shutdown_event, backend=backend),
            timeout=3.0,
        )
    finally:
        release_gate.set()
    elapsed = loop.time() - started
    assert shutdown_event.is_set()
    assert elapsed < 0.6, (
        "RELEASING overran the remaining 0.15s shutdown budget while awaiting "
        f"workflow operator-cancel writes (elapsed={elapsed:.3f}s)"
    )


async def test_releasing_settles_workflow_cancels_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker_id = new_uuid()
    settings = _unit_settings(termination_grace=10.0, cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _worker_deps(settings, cast(Any, _IdleDrainPool()))
    deps.shutdown_started_at = asyncio.get_running_loop().time() - 8.5
    for _ in range(3):
        active = _make_active_workflow_job(worker_id=worker_id)
        await deps.active_jobs.register(active.job_id, active.task, active.ctx, workflow_claim=True)
        registered = deps.active_jobs.get(active.job_id)
        assert registered is not None
        registered.cancel_phase = CancelPhase.FORCED
        registered.cancel_origin = CancelOrigin.OPERATOR

    backend = MagicMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="pending")
    backend.mark_cancelled = AsyncMock(return_value=True)

    in_flight = 0
    max_in_flight = 0

    async def _slow_wf_cancel(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            await asyncio.sleep(0.08)
        finally:
            in_flight -= 1
        return WorkflowCancelVerdict.APPLIED

    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", _slow_wf_cancel)

    shutdown_event = asyncio.Event()
    await asyncio.wait_for(
        orchestrate_shutdown(deps, settings, worker_id, shutdown_event, backend=backend),
        timeout=2.0,
    )
    assert max_in_flight >= 2, (
        f"RELEASING settled workflow operator cancels serially (max_in_flight={max_in_flight})"
    )


async def test_an_exhausted_shutdown_budget_starts_no_new_phase_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A phase whose remaining budget is zero must not start fresh DB work."""
    worker_id = new_uuid()
    settings = _unit_settings(termination_grace=10.0, cancellation_grace=0.0, cleanup_grace=0.0)
    deps = _worker_deps(settings, cast(Any, _IdleDrainPool()))
    deps.shutdown_started_at = asyncio.get_running_loop().time() - 11.0
    active = _make_active_workflow_job(worker_id=worker_id)
    await deps.active_jobs.register(active.job_id, active.task, active.ctx, workflow_claim=True)

    backend = MagicMock(spec=Backend)
    backend.write_cancel_escalation = AsyncMock(return_value=False)
    backend.mark_interrupted = AsyncMock(return_value="pending")
    backend.mark_cancelled = AsyncMock(return_value=True)
    workflow_cancel = AsyncMock(return_value=WorkflowCancelVerdict.APPLIED)
    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", workflow_cancel)

    await orchestrate_shutdown(deps, settings, worker_id, asyncio.Event(), backend=backend)

    assert backend.write_cancel_escalation.await_count == 0
    assert workflow_cancel.await_count == 0


@pytest.mark.load_sensitive
async def test_the_operator_cancel_door_bounds_its_pool_acquire() -> None:
    never = asyncio.Event()

    class _HangingPool:
        def acquire(self, *, timeout: float | None = None) -> Any:
            @contextlib.asynccontextmanager
            async def _cm() -> AsyncGenerator[Any, None]:
                if timeout is not None:
                    await asyncio.wait_for(never.wait(), timeout=timeout)
                else:
                    await never.wait()
                yield None

            return _cm()

    deps = Mock()
    deps.workflow_execution_capable = True
    deps.settings.schema_name = "taskq"
    deps.settings.dispatcher_command_timeout = 0.05
    deps.dispatcher_pool = _HangingPool()

    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(
            terminalize_workflow_operator_cancel(
                deps, new_uuid(), job_id=JobId(new_uuid()), attempt=1, claim_epoch=0
            ),
            timeout=0.5,
        )
    elapsed = loop.time() - started
    assert elapsed < 0.35, (
        f"pool.acquire() was not bounded by dispatcher_command_timeout (elapsed={elapsed:.3f}s)"
    )


# ── a set cancel event with no origin refuses loudly ───────────────────────


def test_the_cancel_origin_refuses_a_set_event_with_no_origin() -> None:
    ctx = _step_ctx(CancelState())
    ctx.cancel_event.set()

    with pytest.raises(RuntimeError):
        _ = ctx.cancel_origin


async def test_wait_cancelled_refuses_a_set_event_with_no_origin() -> None:
    ctx = _step_ctx(CancelState())
    waiter = asyncio.create_task(ctx.wait_cancelled())
    await asyncio.sleep(0)
    ctx.cancel_event.set()

    with pytest.raises(RuntimeError):
        await asyncio.wait_for(waiter, timeout=1.0)


# ── the internal step doors require a cancel carrier ───────────────────────


def test_internal_step_doors_require_a_cancel_carrier() -> None:
    for method in (
        FlowRunner.run_fleet_claimed_step,
        FlowRunner._execute_claimed,
        FlowRunner._execute_claimed_tail,
    ):
        param = inspect.signature(method).parameters["cancel_state"]
        assert param.default is inspect.Parameter.empty, (
            f"{method.__qualname__} still provides default {param.default!r} for cancel_state"
        )
    assert inspect.signature(run).parameters["cancel_state"].default is None
    assert inspect.signature(FlowRunner.__init__).parameters["cancel_state"].default is None


# ── the operator cancel's record and its hostile strings ───────────────────


@pytest.mark.integration
async def test_an_absent_cancel_reason_stays_none_in_the_operator_record(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")

    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason=None, principal="alice@example.com"
    )

    row = await wf_conn.fetchrow(
        f'SELECT metadata, error_message FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert row is not None
    meta = json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
    audit_reason = await wf_conn.fetchval(
        f'SELECT reason FROM "{wf_schema}".admin_audit WHERE target_id = $1', str(flow_id)
    )
    assert audit_reason is None
    assert meta["wf_cancel"]["reason"] is None
    assert row["error_message"] == "cancel_workflow"


@pytest.mark.integration
async def test_a_surrogate_codepoint_in_the_reason_does_not_abort_the_cancel(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    flow_id = await seed_flow(wf_conn, wf_schema, status="running")

    await cancel_workflow_run(
        wf_pool,
        schema=wf_schema,
        flow_id=flow_id,
        reason="caf\udce9 stop",
        principal="alice\udce9@example.com",
    )

    status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".jobs WHERE id = $1', flow_id
    )
    assert status == "cancelled"


# ── progress loss and the absorbed cancellation are both signalled ─────────


@pytest.mark.integration
async def test_a_post_close_progress_emission_is_counted_and_warned(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)
    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    await emitter.emit(10, "before-close", None)
    await emitter.aclose()

    with structlog.testing.capture_logs() as logs:
        await emitter.emit(90, "after-close", None)
        await asyncio.sleep(0.1)

    render = await run_display(wf_pool, wf_sql, flow)
    assert render[str(node)]["message"] == "before-close"
    assert emitter.write_errors >= 1
    assert any(
        entry.get("event") == "progress-flush-lost" and entry.get("log_level") == "warning"
        for entry in logs
    ), logs


async def test_the_operator_record_read_warns_when_it_absorbs_a_cancel() -> None:
    class _FlakyConn:
        def __init__(self) -> None:
            self.calls = 0

        async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> dict[str, Any]:
            self.calls += 1
            if self.calls == 1:
                raise asyncio.CancelledError()
            return {"cancel_reason": "offboard", "cancel_principal": "ops"}

    class _FlakyPool:
        def __init__(self, conn: _FlakyConn) -> None:
            self._conn = conn

        def acquire(self, **kwargs: object) -> Any:
            @contextlib.asynccontextmanager
            async def _cm() -> AsyncGenerator[_FlakyConn, None]:
                yield self._conn

            return _cm()

    job = JobId(new_uuid())
    worker = JobId(new_uuid())
    ctx: JobContext[BaseModel] = JobContext(
        job_id=job,
        actor="probe",
        queue="default",
        attempt=1,
        claim_epoch=1,
        worker_id=worker,
        payload=PassthroughPayload(),
        jobs=Mock(),
        log=Mock(),
    )
    active = _ActiveJob(job_id=job, task=Mock(), ctx=ctx, workflow_claim=True)
    conn = _FlakyConn()
    deps = Mock()
    deps.settings.schema_name = "taskq_probe"
    deps.settings.dispatcher_command_timeout = 5.0
    deps.dispatcher_pool = _FlakyPool(conn)

    with structlog.testing.capture_logs() as logs:
        await hydrate_operator_record(deps, worker, active)

    assert conn.calls == 2
    assert ctx.cancel_reason == "offboard" and ctx.cancel_principal == "ops"
    absorbed = [entry for entry in logs if entry.get("event") == "operator-record-read-cancelled"]
    assert absorbed and absorbed[0]["log_level"] == "warning", (
        "the retry absorbed a CancelledError (the shutdown orchestrator's own "
        "cancellation) and reported it nowhere: the record is not the absorbed-"
        f"cancellation signal (events: {[e.get('event') for e in logs]})"
    )
    assert absorbed[0]["error_type"] == "CancelledError"


# ── the double-signature drift scanner handles var-positional two-sidedly ──


def test_double_signature_drift_handles_var_positional_two_sided() -> None:
    real = _params_from_signature(fire_cancel_notify)
    assert real is not None

    identical_node = ast.parse("async def _double(conn, sql, *params): ...").body[0]
    narrowed_node = ast.parse("async def _double(conn, sql): ...").body[0]
    assert isinstance(identical_node, ast.AsyncFunctionDef)
    assert isinstance(narrowed_node, ast.AsyncFunctionDef)

    assert not _narrower(real, _params_from_ast(identical_node))
    assert _narrower(real, _params_from_ast(narrowed_node))
    assert (
        "test_wf_operator_cancel_channel.py",
        "taskq.workflows.api._runner_exit.fire_cancel_notify",
    ) not in _NARROWER_BY_DESIGN


# ── cross-module __all__ declarations ──────────────────────────────────────


def test_cross_module_dunder_all_exports() -> None:
    assert "BodyTaskCarrier" in ctx_cancel_mod.__all__
    assert "CancelHost" not in ctx_cancel_mod.__all__
    assert "CancelVerdictResult" in wf_exec.__all__
    assert "WORKFLOW_NODE_ROW_SQL" in backend_sweeps.__all__


# ── a skip= node racing an operator cancel commits the cancel ─────────────


@pytest.mark.integration
async def test_a_skipped_node_racing_an_operator_cancel_projects_the_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The skip terminal's outcome-gated projection, on the cancelled-run race.

    ``_finalize_skipped`` requests ``succeeded`` with the skip record, but the
    engine's tx1 converts a success landing on an already-cancelled run to
    ``cancelled``. The projection and the claim tail must follow the COMMITTED
    verdict: ``outcome == "cancelled"``, no ``skipped`` key on the node's
    terminal projection, and the row ``cancelled`` — never a skip record on a
    run the operator stopped.
    """
    import taskq.workflows.api._runner as runner_mod

    wf_exec.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "skip_pin_cancel_race")

    async def _never_runs(ctx: StepContext) -> dict[str, int]:
        raise AssertionError("a skip= node must never run its body")

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return build(step(_never_runs, key="guarded", skip=lambda _state: True))

    real_finalize = runner_mod.finalize_node  # pyright: ignore[reportPrivateImportUsage]  # Why: the race probe wraps the exact module-global finalize door it patches.
    cancel_committed = False

    async def _cancel_before_finalize(*args: Any, **kwargs: Any) -> Any:
        nonlocal cancel_committed
        if not cancel_committed:
            cancel_committed = True
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop"
            )
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(runner_mod, "finalize_node", _cancel_before_finalize)
    try:
        flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        execution = await wf_exec.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
        )
        assert cancel_committed, "the probe never reached the skip terminal's finalize"
        row = await wf_conn.fetchrow(
            f'SELECT status::text AS status, result FROM "{wf_schema}".jobs WHERE id = $1',
            node_id,
        )
        projected = await wf_conn.fetchrow(
            f"SELECT payload->>'outcome' AS outcome, payload ? 'skipped' AS skipped "
            f'FROM "{wf_schema}".wf_node_stream WHERE node_id = $1 '
            "AND kind = 'wf.node.terminal'",
            node_id,
        )
        assert row is not None and row["status"] == "cancelled", (
            dict(row) if row else None,
            dict(projected) if projected else None,
        )
        assert execution.outcome == "cancelled", execution
        assert projected is not None, "the skip terminal's projection is missing"
        assert projected["outcome"] == "cancelled", dict(projected)
        assert projected["skipped"] is False, (
            "a cancelled run's terminal projection still carries the skip record"
        )
    finally:
        wf_exec.reset_app_registry_for_tests()


# ── wall-clock guards are marked, and the mutation surfaces name them ────

#: The assertion shapes a wall-clock observation bound takes. A test asserting
#: any of them measures the machine, not only the code, so it belongs in the
#: serial ``load_sensitive`` lane.
_WALL_CLOCK_ASSERTIONS = ("elapsed <", "_assert_within_bound(", "latency <= 1.0")

#: The suites that carry wall-clock bounds (the cancel-path latency pins).
_WALL_CLOCK_SUITES = (
    "tests/test_wf_cancel_origin_fleet.py",
    "tests/test_wf_cancel_park_races.py",
    "tests/test_wf_cancel_contract_pins.py",
)

#: The killer suites every ``[tool.pytest-gremlins]`` reproducible run must
#: name for the cancel-origin guards (the mutation-surface contract).
_REQUIRED_KILLER_SUITES = (
    "test_wf_cancel_contract_pins.py",
    "test_wf_cancel_seam_gate_pins.py",
    "test_wf_cancel_origin_fleet.py",
)


def test_timing_guards_run_in_the_serial_load_sensitive_lane() -> None:
    """Every test that asserts the wall-clock observation bound carries
    ``@pytest.mark.load_sensitive``: the parallel xdist lane's contention would
    flake them, and the serial lane is where wall-clock assertions belong.

    The scan covers every cancel suite that makes the assertion — this file
    included, which is why its own two bound pins carry the marker."""
    scanned_bound_tests = 0
    for name in _WALL_CLOCK_SUITES:
        source = (_REPO / name).read_text()
        tree = ast.parse(source)
        guards = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef)
            and node.name.startswith("test_")
            and any(
                marker in (ast.get_source_segment(source, node) or "")
                for marker in _WALL_CLOCK_ASSERTIONS
            )
        ]
        scanned_bound_tests += len(guards)
        for guard in guards:
            source_segment = ast.get_source_segment(source, guard) or ""
            decorators = ast.unparse(guard.decorator_list) if guard.decorator_list else ""
            assert "load_sensitive" in decorators, (
                f"{name}::{guard.name} asserts a wall-clock bound "
                f"({[m for m in _WALL_CLOCK_ASSERTIONS if m in source_segment]}) without "
                "@pytest.mark.load_sensitive — it will flake in the parallel lane"
            )
    # A scan that finds nothing anywhere is a scan that stopped working: this
    # file alone carries two bound assertions.
    assert scanned_bound_tests >= 2, (
        f"the marker scan found {scanned_bound_tests} bound assertions; the suites it "
        "reads have moved and the guard is vacuous"
    )


def test_the_mutation_surfaces_name_the_guard_modules_and_their_killers() -> None:
    """The ``[tool.pytest-gremlins]`` surfaces must cover the modules this
    change added guards to, or their mutants survive a clean run unnoticed —
    and every ``tests/...py`` path named in a command block must exist, so a
    retired filename cannot be left behind in a run an operator would copy."""
    import tomllib

    config = tomllib.loads((_REPO / "pyproject.toml").read_text())
    paths = set(config["tool"]["pytest-gremlins"]["paths"])
    required = {
        "src/taskq/workflows/api/_ctx_cancel.py",
        "src/taskq/workflows/_worker_execution.py",
        "src/taskq/worker/_wf_seam.py",
        "src/taskq/workflows/api/_sql_loop.py",
    }
    assert required <= paths, (
        f"mutation surfaces omit the guard-bearing modules: {sorted(required - paths)}"
    )
    comment_lines = [
        line
        for line in (_REPO / "pyproject.toml").read_text().splitlines()
        if line.lstrip().startswith("#")
    ]
    comment = "\n".join(comment_lines)
    for killer in _REQUIRED_KILLER_SUITES:
        assert killer in comment, f"the mutation surfaces' reproducible runs do not name {killer}"
    named = {
        token
        for line in comment_lines
        if "uv run pytest" in line or "tests/" in line
        for token in line.split()
        if token.startswith("tests/") and token.endswith(".py")
    }
    assert named, "no tests/ paths found in the mutation surfaces' command blocks"
    missing = sorted(token for token in named if not (_REPO / token).exists())
    assert not missing, f"the mutation surfaces name test files that do not exist: {missing}"


# ── the loop budget sweep's plan walks an index, never a seq scan ────────


def _plan_nodes(plan: Any) -> list[dict[str, Any]]:
    parsed = json.loads(plan) if isinstance(plan, str) else plan
    (entry,) = parsed if isinstance(parsed, list) else [parsed]
    nodes: list[dict[str, Any]] = []

    def _walk(node: dict[str, Any]) -> None:
        nodes.append(node)
        for child in node.get("Plans", []) or []:
            _walk(child)

    _walk(entry["Plan"])
    return nodes


@pytest.mark.integration
async def test_the_loop_budget_sweep_plan_walks_an_index(
    wf_conn: asyncpg.Connection, wf_schema: str
) -> None:
    """The budget sweep's candidate read walks its predicate from an index on a
    production-shaped fleet, never a sequential scan of ``jobs``.

    The audited statement is the shipped one: ``LOOP_BUDGET_EXPLAIN_SQL`` is
    derived from ``LOOP_BUDGET_SWEEP_SQL``, so a predicate drift (the
    cancelled-run exclusion, the workflow-node legs, the value-shape guards)
    cannot hide from this pin.

    The seed is a FLEET RATIO, not a 50/50 split. The arm's population is a
    handful of expired loop nodes among thousands of rows that do not match —
    terminal history plus running vanilla jobs, whose own partial
    ``status = 'running'`` indexes would otherwise rival the metadata GIN
    scan's selectivity and let the planner legitimately choose a
    ``jobs_pkey`` walk with the whole predicate in ``Filter``.
    """
    history_rows = 20_000
    running_vanilla_rows = 20_000
    expired_loop_rows = 25

    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status) "
        "SELECT gen_random_uuid(), 'default', 'history_seed', '{}'::jsonb, 1, 'non_retryable', "
        "'{}'::jsonb, 'succeeded' FROM generate_series(1, $1)",
        history_rows,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status, "
        "started_at, locked_by_worker, lock_expires_at) "
        "SELECT gen_random_uuid(), 'default', 'vanilla_seed', '{}'::jsonb, 1, 'non_retryable', "
        "'{}'::jsonb, 'running', now(), gen_random_uuid(), "
        "clock_timestamp() + interval '1 hour' FROM generate_series(1, $1)",
        running_vanilla_rows,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs '
        "(id, queue, actor, payload, max_attempts, retry_kind, metadata, status, step_key, "
        "budget_deadline) "
        "SELECT gen_random_uuid(), 'default', 'loop_seed', '{}'::jsonb, 1, 'non_retryable', "
        "'{\"kind\": \"loop\"}'::jsonb, 'running', 'loop_step', "
        "clock_timestamp() - interval '1 hour' FROM generate_series(1, $1)",
        expired_loop_rows,
    )
    await wf_conn.execute(f'ANALYZE "{wf_schema}".jobs')

    plan = await wf_conn.fetchval(render_loop_sql(LOOP_BUDGET_EXPLAIN_SQL, wf_schema), 100)
    nodes = _plan_nodes(plan)
    seq_scans = [
        node
        for node in nodes
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs"
    ]
    assert not seq_scans, (
        "the loop budget sweep seq-scans the fleet table (it must walk the "
        f"budget predicate from an index): {nodes}"
    )
    gin_walks = [
        node
        for node in nodes
        if node.get("Index Name") == "jobs_metadata_gin_idx" and node.get("Index Cond")
    ]
    assert gin_walks, (
        "the loop budget sweep's candidate read does not walk "
        "jobs_metadata_gin_idx with an index condition — the metadata predicate is "
        f"being filtered, not sought (nodes: {[n.get('Node Type') for n in nodes]})"
    )

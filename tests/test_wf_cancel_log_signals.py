"""The cancel estate's structured-log signals, pinned by event name.

A swallow-and-warn arm is only honest if the swallow leaves a trace: these
pins assert the event name, its level, and the identity fields
(``job_id`` / ``flow_id`` / ``node``) an operator greps for at 3am. Every
assertion is behavioural — the arm is driven through its real production
function with the one external boundary doubled (the pool, the seam call),
never by asserting on internals.
"""

# ruff: noqa: S608  # Why: every SQL interpolation is the fixture-validated schema identifier; all values are $-bound.

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncGenerator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, Mock

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._protocol import Backend, CancelPhase, JobId
from taskq.constants import CANCEL_ORIGIN_UNREQUESTED
from taskq.context import CancelOrigin, JobContext
from taskq.testing.in_memory import PassthroughPayload
from taskq.worker import run as run_mod
from taskq.worker import shutdown as shutdown_mod
from taskq.worker._wf_seam import WorkflowCancelVerdict
from taskq.worker.cancel import _ActiveJob, hydrate_operator_record
from taskq.worker.run import _release_flow_shutdown_claim
from taskq.workflows import Promise, StepContext, WorkflowApp, build, step
from taskq.workflows import _worker_execution as wf_exec
from taskq.workflows._sweep import reclaim_cancelled_claims
from taskq.workflows.api._ctx_cancel import CancelState
from taskq.workflows.api._runner import FlowRunner
from taskq.workflows.engine import render_workflow_sql
from tests._stub_job_row import make_job
from tests._wf_fixtures import seed_flow, seed_ledger_claim, seed_running_node


def _job_context(job_id: JobId, worker_id: uuid.UUID) -> JobContext[BaseModel]:
    return JobContext(
        job_id=job_id,
        actor="flow",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=worker_id,
        payload=PassthroughPayload(),
        jobs=Mock(),
        log=Mock(),
    )


def _active(job_id: JobId, worker_id: uuid.UUID, *, workflow_claim: bool = True) -> _ActiveJob:
    ctx = _job_context(job_id, worker_id)
    ctx._set_cancel_origin(CancelOrigin.OPERATOR)
    ctx.cancel_event.set()
    task = MagicMock()
    task.done.return_value = False
    task.cancelling.return_value = 0
    return _ActiveJob(
        job_id=job_id,
        task=task,
        ctx=ctx,
        cancel_phase=CancelPhase.FORCED,
        cancel_origin=CancelOrigin.OPERATOR,
        workflow_claim=workflow_claim,
    )


def _events(logs: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    return [entry for entry in logs if entry.get("event") == name]


# ── worker/run.py: every workflow cancel door's failure event ────────────


@pytest.mark.parametrize(
    "event",
    [
        "unstarted-flow-cancel-failed",
        "flow-operator-cancel-terminal-failed",
        "flow-shutdown-cancel-terminal-failed",
    ],
)
async def test_worker_workflow_cancel_door_failures_warn_with_the_job(
    event: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each door's seam failure is logged under its own enumerable name with
    the row it could not settle — and the door answers "no verdict" so the
    caller's fallback/disown owns the row instead of a silent no-op."""

    async def _boom(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        raise RuntimeError("seam unavailable")

    monkeypatch.setattr(run_mod, "terminalize_workflow_operator_cancel", _boom)
    job_id = new_uuid()
    job = make_job(job_id=job_id, actor="flow", attempt=1)

    with structlog.testing.capture_logs() as logs:
        verdict = await run_mod._terminalize_flow_operator_claim(  # pyright: ignore[reportPrivateUsage]  # Why: the door's own failure arm is the subject.
            Mock(), new_uuid(), job, failure_event=event
        )

    assert verdict is None, "a failed seam must not report a verdict the door did not get"
    records = _events(logs, event)
    assert records, f"{event} was never emitted: {[e['event'] for e in logs]}"
    assert records[0]["log_level"] == "warning"
    assert records[0]["job_id"] == str(job_id)
    assert records[0]["error_type"] == "RuntimeError"


# ── worker/run.py: the shutdown release's two dispositions ───────────────


async def test_shutdown_release_logs_the_released_outcome() -> None:
    """A landed shutdown release names the outcome and the hold it carried."""
    job_id = new_uuid()
    worker_id = new_uuid()
    job = make_job(job_id=job_id, actor="flow", attempt=1)
    backend = MagicMock(spec=Backend)
    backend.mark_interrupted = AsyncMock(return_value="scheduled")

    with structlog.testing.capture_logs() as logs:
        await _release_flow_shutdown_claim(
            backend=cast(Any, backend),
            deps=Mock(),
            job=job,
            worker_id=worker_id,
            ctx=_job_context(job_id, worker_id),
        )

    records = _events(logs, "flow-shutdown-released")
    assert records and records[0]["log_level"] == "info"
    assert records[0]["job_id"] == str(job_id)
    assert records[0]["outcome"] == "scheduled"


async def test_shutdown_release_recovers_a_committed_write_whose_acknowledgement_was_lost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The workflow shutdown arm carries the release through a lost ack.

    The first transport call commits and raises, the retry fences, and the
    read-back proves the release. The arm must report that release instead
    of falling through to the operator-cancel writer.
    """
    job_id = new_uuid()
    worker_id = new_uuid()
    job = make_job(job_id=job_id, actor="flow", attempt=1)
    committed = replace(
        job,
        status="scheduled",
        interrupt_count=job.interrupt_count + 1,
    )
    backend = MagicMock(spec=Backend)
    backend.mark_interrupted = AsyncMock(
        side_effect=[OSError("connection reset after COMMIT"), "noop"]
    )
    backend.get = AsyncMock(return_value=committed)
    terminal = AsyncMock(return_value=WorkflowCancelVerdict.FENCED)
    monkeypatch.setattr(run_mod, "terminalize_workflow_operator_cancel", terminal)

    with structlog.testing.capture_logs() as logs:
        await _release_flow_shutdown_claim(
            backend=cast(Any, backend),
            deps=Mock(),
            job=job,
            worker_id=worker_id,
            ctx=_job_context(job_id, worker_id),
        )

    assert backend.mark_interrupted.await_count == 2
    terminal.assert_not_awaited()
    records = _events(logs, "terminal-write-ack-lost-recovered")
    assert [record["attempt"] for record in records] == [2]
    assert _events(logs, "flow-shutdown-released")[0]["outcome"] == "scheduled"


async def test_generic_cancel_recovers_a_committed_write_whose_acknowledgement_was_lost() -> None:
    """The generic fallback returns the committed cancel, not a disown."""
    job_id = new_uuid()
    worker_id = new_uuid()
    job = make_job(job_id=job_id, actor="flow", attempt=1)
    committed = replace(
        job,
        status="cancelled",
        finished_at=datetime(2026, 1, 1, tzinfo=UTC),
        error_class=CANCEL_ORIGIN_UNREQUESTED,
    )
    backend = MagicMock(spec=Backend)
    backend.mark_cancelled = AsyncMock(
        side_effect=[OSError("connection reset after COMMIT"), False]
    )
    backend.get = AsyncMock(return_value=committed)
    deps = Mock(disowned_jobs=set())

    with structlog.testing.capture_logs() as logs:
        landed = await run_mod._terminalize_generic_claim(  # pyright: ignore[reportPrivateUsage]  # Why: the generic fallback's recovery wiring is the behaviour under test.
            deps, cast(Any, backend), job, worker_id
        )

    assert landed is True
    assert deps.disowned_jobs == set()
    assert backend.mark_cancelled.await_count == 2
    assert [record["attempt"] for record in _events(logs, "terminal-write-ack-lost-recovered")] == [
        2
    ]


async def test_shutdown_release_logs_the_fenced_verdict(monkeypatch: pytest.MonkeyPatch) -> None:
    """A declined ``mark_interrupted`` records which verdict the workflow
    door answered, so the row's fate is traceable from the log alone."""
    job_id = new_uuid()
    worker_id = new_uuid()
    job = make_job(job_id=job_id, actor="flow", attempt=1)
    backend = MagicMock(spec=Backend)
    backend.mark_interrupted = AsyncMock(return_value="noop")

    async def _fenced(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        return WorkflowCancelVerdict.FENCED

    monkeypatch.setattr(run_mod, "terminalize_workflow_operator_cancel", _fenced)

    with structlog.testing.capture_logs() as logs:
        await _release_flow_shutdown_claim(
            backend=cast(Any, backend),
            deps=Mock(),
            job=job,
            worker_id=worker_id,
            ctx=_job_context(job_id, worker_id),
        )

    records = _events(logs, "flow-shutdown-release-fenced")
    assert records and records[0]["job_id"] == str(job_id)
    assert records[0]["verdict"] == "fenced"


async def test_shutdown_release_routes_a_refused_row_to_the_generic_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``NOT_WORKFLOW`` is not a no-op: the release falls back to the generic
    fenced ``mark_cancelled`` (a vanilla row carrying a user ``flow_id``),
    which is what keeps the operator's cancel from being dropped."""
    job_id = new_uuid()
    worker_id = new_uuid()
    job = make_job(job_id=job_id, actor="flow", attempt=1)
    backend = MagicMock(spec=Backend)
    backend.mark_interrupted = AsyncMock(return_value="noop")
    backend.mark_cancelled = AsyncMock(return_value=True)

    async def _not_workflow(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        return WorkflowCancelVerdict.NOT_WORKFLOW

    monkeypatch.setattr(run_mod, "terminalize_workflow_operator_cancel", _not_workflow)

    with structlog.testing.capture_logs() as logs:
        await _release_flow_shutdown_claim(
            backend=cast(Any, backend),
            deps=Mock(disowned_jobs=set()),
            job=job,
            worker_id=worker_id,
            ctx=_job_context(job_id, worker_id),
        )

    backend.mark_cancelled.assert_awaited_once()
    assert backend.mark_cancelled.await_args is not None
    assert backend.mark_cancelled.await_args.args[0] == job_id
    records = _events(logs, "flow-shutdown-release-fenced")
    assert records and records[0]["verdict"] == "not_workflow"


# ── worker/shutdown.py: a failed workflow cancel write ───────────────────


async def test_shielded_workflow_cancel_warns_on_an_infra_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shutdown walk continues past a failed workflow cancel, and the
    failure is loud under ``workflow-cancel-write-failed`` with the job.

    The same call also carries the bounded pool checkout the shutdown budget
    requires, so this doubles as the forwarding pin for the seam's
    ``acquire_timeout``."""

    async def _boom(*args: object, **kwargs: object) -> WorkflowCancelVerdict:
        raise RuntimeError("pool saturated")

    monkeypatch.setattr(shutdown_mod, "terminalize_workflow_operator_cancel", _boom)
    deps = Mock()
    deps.workflow_execution_capable = True
    deps.settings.dispatcher_command_timeout = 5.0
    active = _active(new_uuid(), new_uuid())

    with structlog.testing.capture_logs() as logs:
        verdict = await shutdown_mod._shielded_workflow_cancel(  # pyright: ignore[reportPrivateUsage]  # Why: the phase's own shielded write is the subject.
            deps, new_uuid(), active
        )

    # The write did not answer: not a clean refusal, not a verdict.
    assert verdict is None
    records = _events(logs, "workflow-cancel-write-failed")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["job_id"] == str(active.job_id)
    assert records[0]["error_type"] == "RuntimeError"
    assert records[0]["stage"] == "terminalize_workflow_operator_cancel"
    assert records[0]["acquire_timeout_s"] == 5.0


async def test_an_absorbed_phase_cancellation_is_reported() -> None:
    """A phase whose per-entry arms absorb an external cancellation completes,
    and says so: an absorbed cancellation is never silent (a responder asking
    why a drain did not stop needs the trace)."""

    async def _absorbs() -> str:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            return "done"
        raise AssertionError("unreachable")

    job_id = JobId(new_uuid())
    calls = {asyncio.create_task(_absorbs(), name=f"absorb:{job_id}"): job_id}

    async def _phase() -> dict[JobId, str]:
        return await shutdown_mod._run_bounded(  # pyright: ignore[reportPrivateUsage]  # Why: the phase runner's cancellation arm is the subject.
            calls, 30.0, phase="RELEASING"
        )

    orchestrator = asyncio.create_task(_phase())
    await asyncio.sleep(0.05)
    with structlog.testing.capture_logs() as logs:
        orchestrator.cancel()
        settled = await asyncio.wait_for(orchestrator, 5.0)

    assert settled == {job_id: "done"}, settled
    records = _events(logs, "shutdown-phase-cancel-absorbed")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["entries"] == 1
    assert records[0]["phase"] == "RELEASING"


# ── worker/cancel.py: the operator-record read's three traces ────────────


class _RecordConn:
    def __init__(self, outcome: object) -> None:
        self._outcome = outcome
        self.calls = 0

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> Any:
        self.calls += 1
        if isinstance(self._outcome, list):
            outcome, self._outcome = self._outcome[0], self._outcome[1:]
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome
        if isinstance(self._outcome, BaseException):
            raise self._outcome
        return self._outcome


class _RecordPool:
    def __init__(self, conn: _RecordConn) -> None:
        self._conn = conn

    def acquire(self, **kwargs: object) -> Any:
        @contextlib.asynccontextmanager
        async def _cm() -> AsyncGenerator[_RecordConn, None]:
            yield self._conn

        return _cm()


def _hydrate_deps(conn: _RecordConn) -> Mock:
    deps = Mock()
    deps.settings.schema_name = "taskq_log_signals"
    deps.settings.dispatcher_command_timeout = 5.0
    deps.dispatcher_pool = _RecordPool(conn)
    return deps


async def test_operator_record_read_failure_warns() -> None:
    """A failed record read is logged with its cause; the cancel it precedes
    is unaffected (that is the arm's whole contract)."""
    active = _active(new_uuid(), new_uuid())
    conn = _RecordConn(RuntimeError("read exploded"))

    with structlog.testing.capture_logs() as logs:
        await hydrate_operator_record(_hydrate_deps(conn), new_uuid(), active)

    records = _events(logs, "operator-record-read-failed")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["job_id"] == str(active.job_id)
    assert records[0]["error_type"] == "RuntimeError"


async def test_operator_record_unavailable_is_reported() -> None:
    """A row that moved between the probe and the read leaves no record to
    stamp — reported, never silent."""
    active = _active(new_uuid(), new_uuid())
    conn = _RecordConn(None)

    with structlog.testing.capture_logs() as logs:
        await hydrate_operator_record(_hydrate_deps(conn), new_uuid(), active)

    records = _events(logs, "operator-record-unavailable")
    assert records and records[0]["job_id"] == str(active.job_id)


async def test_operator_record_read_reports_the_absorbed_cancellation() -> None:
    """The retry that absorbs a ``CancelledError`` is not silent: a
    respondent investigating an over-long drain can see the orchestrator was
    torn down mid-read."""
    active = _active(new_uuid(), new_uuid())
    conn = _RecordConn(
        [asyncio.CancelledError(), {"cancel_reason": None, "cancel_principal": None}]
    )

    with structlog.testing.capture_logs() as logs:
        await hydrate_operator_record(_hydrate_deps(conn), new_uuid(), active)

    assert conn.calls == 2
    records = _events(logs, "operator-record-read-cancelled")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["job_id"] == str(active.job_id)


# ── workflows/_worker_execution.py: the terminal's two traces ────────────


async def _seed_claimed_node(
    conn: asyncpg.Connection, schema: str, *, workflow_name: str | None = None
) -> tuple[JobId, JobId, JobId, int, int]:
    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    if workflow_name is not None:
        await conn.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
            flow_id,
            json.dumps({"workflow": workflow_name}),
        )
    rec = await conn.fetchrow(
        "SELECT locked_by_worker, attempt::int AS attempt, claim_epoch::int AS claim_epoch "
        f'FROM "{schema}".jobs WHERE id = $1',
        node_id,
    )
    assert rec is not None and rec["locked_by_worker"] is not None
    holder = JobId(rec["locked_by_worker"])
    await seed_ledger_claim(
        conn,
        schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=int(rec["attempt"]),
        epoch=int(rec["claim_epoch"]),
    )
    return node_id, holder, flow_id, int(rec["attempt"]), int(rec["claim_epoch"])


@pytest.mark.integration
async def test_an_uncompiled_run_stamp_is_logged_and_the_cancel_still_lands(
    wf_conn: asyncpg.Connection, wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """A run stamped by a workflow this process never compiled still
    terminalises; only the §4.1 capacity probe is skipped, and the log says
    which stamp could not be resolved."""
    node_id, holder, flow_id, attempt, claim_epoch = await _seed_claimed_node(
        wf_conn, wf_schema, workflow_name="not_compiled_in_this_process"
    )

    with structlog.testing.capture_logs() as logs:
        verdict = await wf_exec.terminalize_operator_cancelled_claim(
            wf_pool,
            schema=wf_schema,
            worker_id=holder,
            job_id=node_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    assert verdict == "applied"
    records = _events(logs, "workflow-cancel-terminal-uncompiled-run")
    assert records, [entry["event"] for entry in logs]
    assert records[0]["flow_id"] == str(flow_id)
    assert records[0]["workflow"] == "not_compiled_in_this_process"


@pytest.mark.integration
async def test_a_failed_cancelled_terminal_inside_the_attempt_task_warns(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The attempt task's own cancelled-claim terminal is a swallow-and-warn:
    the cancellation it is settling must survive, so the failure is logged
    with the job and the flow and re-raised as the original cancellation."""
    from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
    from taskq.backend._records import _job_row_from_record

    wf_exec.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness_name = "log_signals_cancel_terminal_failed"

    async def _body(ctx: StepContext) -> object:
        await asyncio.Event().wait()
        return None

    @app.workflow(harness_name)
    def _flow() -> Promise[object]:
        return build(step(_body, key="solo"))

    worker_id = new_uuid()

    class _CancelThenFail:
        def __init__(self, state: CancelState) -> None:
            self._state = state

        async def run_fleet_claimed_step(self, *args: object, **kwargs: object) -> str:
            self._state.request_cancel(CancelOrigin.OPERATOR)
            raise asyncio.CancelledError()

    state = CancelState()

    async def _boom(*args: object, **kwargs: object) -> str:
        raise RuntimeError("terminal write failed")

    def _runner_for_patch(*args: object, **kwargs: object) -> _CancelThenFail:
        return _CancelThenFail(state)

    try:
        for config in wf_exec.project_workflow_actor_configs():
            await wf_conn.execute(
                f'INSERT INTO "{wf_schema}".actor_config (actor, queue) VALUES ($1, $2) '
                "ON CONFLICT (actor) DO NOTHING",
                config.actor,
                config.queue,
            )
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues, metadata) '
            "VALUES ($1, 'log-signals', 1, '{default}', "
            "'{\"workflow_execution\": true}'::jsonb)",
            worker_id,
        )
        runner = FlowRunner(app.get(harness_name), wf_pool, wf_schema)
        flow_id = (await runner.create_flow()).flow_id
        dispatched = await dispatch_batch(
            wf_conn,
            sql=DISPATCH_STRICT_FIFO_SQL.format(schema=wf_schema),
            queues=["default"],
            limit_n=5,
            worker_id=worker_id,
            lock_lease=timedelta(seconds=30),
        )
        claimed = [
            row for row in dispatched if json.loads(row["metadata"]).get("flow_id") == str(flow_id)
        ]
        assert len(claimed) == 1, dispatched
        job = _job_row_from_record(claimed[0])

        monkeypatch.setattr(wf_exec, "_runner_for", _runner_for_patch)
        monkeypatch.setattr(wf_exec, "terminalize_operator_cancelled_claim", _boom)

        with (
            structlog.testing.capture_logs() as logs,
            pytest.raises(asyncio.CancelledError),
        ):
            await wf_exec.execute_flow_job(
                pool=wf_pool,
                schema=wf_schema,
                worker_id=JobId(worker_id),
                job=job,
                cancel_state=state,
                acquire_timeout=5.0,
            )

        records = _events(logs, "workflow-cancel-terminal-failed")
        assert records and records[0]["log_level"] == "warning"
        assert records[0]["job_id"] == str(job.id)
        assert records[0]["flow_id"] == str(flow_id)
        assert records[0]["error_type"] == "RuntimeError"
        # The failure record names the settlement step and the bound the
        # attempt was dispatched under, so a stalled step and a failing
        # statement are distinguishable at 3am.
        assert records[0]["stage"] == "terminalize_operator_cancelled_claim"
        assert records[0]["acquire_timeout_s"] == 5.0
    finally:
        wf_exec.reset_app_registry_for_tests()


async def test_a_timed_out_cancelled_terminal_names_the_step_and_the_bound(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exhausted pool on the cancelled-claim terminal is diagnosable.

    ``asyncio.timeout`` and ``asyncpg.Pool.acquire(timeout=…)`` both raise a
    ``TimeoutError`` with an empty message, so a log record built from
    ``str(exc)`` alone cannot tell this apart from a Postgres error — nor say
    which settlement step stalled. The door raises a ``TimeoutError`` whose
    message names the step and its bound, tagged with the step's name.
    """
    from taskq.exceptions import settlement_stage_of

    never = asyncio.Event()

    class _HangingPool:
        def acquire(self, *, timeout: float | None = None) -> Any:
            @contextlib.asynccontextmanager
            async def _cm() -> AsyncGenerator[None, None]:
                await asyncio.wait_for(never.wait(), timeout=timeout)
                yield None

            return _cm()

    with pytest.raises(TimeoutError) as caught:
        await asyncio.wait_for(
            wf_exec.terminalize_operator_cancelled_claim(
                cast(Any, _HangingPool()),
                schema=wf_schema,
                worker_id=JobId(new_uuid()),
                job_id=JobId(new_uuid()),
                attempt=1,
                claim_epoch=0,
                acquire_timeout=0.05,
            ),
            timeout=2.0,
        )

    message = str(caught.value)
    assert "read_claim" in message and "0.05" in message, (
        f"the timed-out settlement step does not name itself or its bound: {message!r}"
    )
    assert settlement_stage_of(caught.value) == "read_claim"


@pytest.mark.integration
async def test_a_finalize_timeout_names_the_step_and_the_bound(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The engine-finalize wait carries the same diagnostics as pool acquisition.

    This drives the public cancelled-claim door past its real claim read into
    ``_finalize_within``: the engine statement hangs, the attempt's bound
    expires, and the escaping ``TimeoutError`` names ``finalize_node`` and the
    bound rather than reducing to the empty ``asyncio.timeout`` message.
    """
    from taskq.exceptions import settlement_stage_of
    from taskq.workflows import engine

    node_id, holder, _flow_id, attempt, claim_epoch = await _seed_claimed_node(wf_conn, wf_schema)
    never = asyncio.Event()

    async def _hang(*args: object, **kwargs: object) -> None:
        await never.wait()

    monkeypatch.setattr(engine, "finalize_node", _hang)

    with pytest.raises(TimeoutError) as caught:
        await asyncio.wait_for(
            wf_exec.terminalize_operator_cancelled_claim(
                wf_pool,
                schema=wf_schema,
                worker_id=holder,
                job_id=node_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
                acquire_timeout=0.05,
            ),
            timeout=2.0,
        )

    message = str(caught.value)
    assert "finalize_node" in message and "0.05" in message, (
        f"the engine-finalize timeout does not name its step and bound: {message!r}"
    )
    assert settlement_stage_of(caught.value) == "finalize_node"


# ── workflows/api/_runner_loop.py: the loop's cancellation traces ────────


_loop_compiled: Any = None


def _loop_runner(pool: object, *, acquire_timeout: float | None = None) -> FlowRunner:
    global _loop_compiled
    if _loop_compiled is None:
        app = WorkflowApp()

        async def _body(ctx: StepContext) -> object:
            return None

        @app.workflow("log_signals_loop")
        def _flow() -> Promise[object]:
            return build(step(_body, key="counter"))

        _loop_compiled = app.get("log_signals_loop")
    return FlowRunner(
        _loop_compiled,
        cast(Any, pool),
        "taskq_log_signals",
        worker_id=JobId(new_uuid()),
        acquire_timeout=acquire_timeout,
    )


class _FailingConn:
    async def fetch(self, *args: object, **kwargs: object) -> list[dict[str, Any]]:
        raise RuntimeError("iteration read failed")

    async def execute(self, *args: object, **kwargs: object) -> str:
        raise RuntimeError("ledger fence failed")


class _FailingPool:
    def acquire(self, *, timeout: float | None = None) -> Any:
        @contextlib.asynccontextmanager
        async def _cm() -> AsyncGenerator[_FailingConn, None]:
            yield _FailingConn()

        return _cm()


class _StarvingLoopPool:
    def __init__(self) -> None:
        self.timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> Any:
        self.timeouts.append(timeout)

        @contextlib.asynccontextmanager
        async def _cm() -> AsyncGenerator[None, None]:
            if timeout is None:
                raise RuntimeError("unbounded pool checkout")
            await asyncio.wait_for(asyncio.Event().wait(), timeout=timeout)
            yield None  # pragma: no cover - the starvation wait never answers

        return _cm()


@pytest.mark.parametrize("arm", ["recovery", "single"], ids=["recovery", "single"])
async def test_loop_cancellation_cleanup_bounds_its_pool_checkout(arm: str) -> None:
    """A cancelled loop's nested-claim cleanup cannot park before its terminal.

    Both cleanup arms run on the cancellation unwind ahead of the outer node's
    engine-owned terminal. They must use the runner's dispatcher bound rather
    than leaving the cancelled attempt waiting forever on an exhausted pool.
    """
    pool = _StarvingLoopPool()
    runner = _loop_runner(pool, acquire_timeout=0.05)
    flow_id = JobId(new_uuid())
    row = {"id": new_uuid(), "step_key": "counter"}

    with structlog.testing.capture_logs() as logs:
        if arm == "recovery":
            await runner._fence_live_iteration_claims(  # pyright: ignore[reportPrivateUsage]  # Why: the cancellation cleanup's own bounded failure is the subject.
                flow_id=flow_id,
                row=row,
                attempt=1,
                claim_epoch=0,
                cancelled=asyncio.CancelledError(),
            )
        else:
            from taskq.workflows.ledger import LedgerClaim

            claim = LedgerClaim(
                flow_id=flow_id,
                job_id=JobId(row["id"]),
                step_key="counter",
                map_index=None,
                attempt=1,
                status="running",
                result=None,
                error_class=None,
                error_message=None,
                ledger_id=JobId(new_uuid()),
                claimed_at=Mock(),
            )
            await runner._fence_cancelled_iteration(  # pyright: ignore[reportPrivateUsage]  # Why: the single-iteration cleanup's own bounded failure is the subject.
                flow_id=flow_id,
                row=row,
                iteration=3,
                iteration_claim=claim,
                cancelled=asyncio.CancelledError(),
            )

    assert pool.timeouts == [0.05]
    event = (
        "loop.iteration-claim-recovery-failed"
        if arm == "recovery"
        else "loop.iteration-claim-fence-failed"
    )
    records = _events(logs, event)
    assert records and records[0]["error_type"] == "TimeoutError"


async def test_loop_iteration_claim_recovery_failure_warns() -> None:
    """A failed iteration-claim recovery never replaces the cancellation: it
    is logged with the run and the node, and the door still receives the
    original signal."""
    runner = _loop_runner(_FailingPool())
    flow_id = JobId(new_uuid())
    row = {"id": new_uuid(), "step_key": "counter"}

    with structlog.testing.capture_logs() as logs:
        await runner._fence_live_iteration_claims(  # pyright: ignore[reportPrivateUsage]  # Why: the unwind arm's own log is the subject.
            flow_id=flow_id,
            row=row,
            attempt=1,
            claim_epoch=0,
            cancelled=asyncio.CancelledError(),
        )

    records = _events(logs, "loop.iteration-claim-recovery-failed")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["run_id"] == str(flow_id)
    assert records[0]["node"] == "counter"


async def test_loop_iteration_claim_fence_failure_warns() -> None:
    """The single-iteration fence's failure is distinct from the recovery
    sweep's, and both name the iteration when they have one."""
    from taskq.workflows.ledger import LedgerClaim

    runner = _loop_runner(_FailingPool())
    flow_id = JobId(new_uuid())
    row = {"id": new_uuid(), "step_key": "counter"}
    claim = LedgerClaim(
        flow_id=JobId(new_uuid()),
        job_id=JobId(row["id"]),
        step_key="counter",
        map_index=None,
        attempt=1,
        status="running",
        result=None,
        error_class=None,
        error_message=None,
        ledger_id=JobId(new_uuid()),
        claimed_at=Mock(),
    )

    with structlog.testing.capture_logs() as logs:
        await runner._fence_cancelled_iteration(  # pyright: ignore[reportPrivateUsage]  # Why: the unwind arm's own log is the subject.
            flow_id=flow_id,
            row=row,
            iteration=3,
            iteration_claim=claim,
            cancelled=asyncio.CancelledError(),
        )

    records = _events(logs, "loop.iteration-claim-fence-failed")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["iteration"] == 3
    assert records[0]["node"] == "counter"


async def test_loop_cancelled_terminal_logs_the_door_verdict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop's cancelled terminal records which verdict the operator door
    answered, and a non-applied verdict reports a fence (never a verdict this
    attempt does not hold)."""

    async def _fenced(*args: object, **kwargs: object) -> str:
        return "fenced"

    monkeypatch.setattr(wf_exec, "terminalize_operator_cancelled_claim", _fenced)
    runner = _loop_runner(Mock())
    flow_id = JobId(new_uuid())
    row = {"id": new_uuid(), "step_key": "counter"}

    with structlog.testing.capture_logs() as logs:
        outcome = await runner._terminalize_cancelled_run(  # pyright: ignore[reportPrivateUsage]  # Why: the loop's cancelled-terminal arm is the subject.
            flow_id,
            row,
            worker_id=JobId(new_uuid()),
            attempt=1,
            claim_epoch=0,
        )

    assert outcome == "fenced"
    records = _events(logs, "loop.cancelled-terminal")
    assert records and records[0]["run_id"] == str(flow_id)
    assert records[0]["node"] == "counter"
    assert records[0]["verdict"] == "fenced"


# ── workflows/_sweep.py: the cancelled-claim arm's two traces ────────────


async def _seed_metadata_cancelled_claim(
    conn: asyncpg.Connection, schema: str
) -> tuple[JobId, JobId]:
    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key="run")
    await conn.execute(
        f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb, '
        "lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    return flow_id, node_id


@pytest.mark.integration
async def test_cancelled_claim_fenced_is_logged(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A candidate another writer owns is reported with its verdict, and the
    arm counts nothing it did not settle."""

    async def _fenced(*args: object, **kwargs: object) -> str:
        return "fenced"

    monkeypatch.setattr(wf_exec, "terminalize_operator_cancelled_claim", _fenced)
    await _seed_metadata_cancelled_claim(wf_conn, wf_schema)

    with structlog.testing.capture_logs() as logs:
        settled = await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )

    assert settled == 0
    records = _events(logs, "wf.cancelled-claim-fenced")
    assert records and records[0]["verdict"] == "fenced"
    assert not _events(logs, "wf.cancelled-claims-settled"), (
        "a fenced candidate must never be counted as a settled claim"
    )


@pytest.mark.integration
async def test_cancelled_claims_settled_is_logged_with_the_count(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settled pass says how many rows it took, at warning: the crash
    recovery of a cancelled claim is an operational event, not routine."""
    applied: list[JobId] = []

    async def _applied(pool: object, *, job_id: JobId, **kwargs: object) -> str:
        applied.append(job_id)
        return "applied"

    monkeypatch.setattr(wf_exec, "terminalize_operator_cancelled_claim", _applied)
    _flow_id, node_id = await _seed_metadata_cancelled_claim(wf_conn, wf_schema)

    with structlog.testing.capture_logs() as logs:
        settled = await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )

    assert settled >= 1
    assert JobId(node_id) in applied
    records = _events(logs, "wf.cancelled-claims-settled")
    assert records and records[0]["log_level"] == "warning"
    assert records[0]["count"] == settled

"""Probes for the cancel/terminalisation degradation's SIGNAL surfaces.

The signal surfaces this branch's swallow-and-warn / bounded-wait sites owe an
operator, each driven through the real production function:

* ``test_a_post_close_progress_emission_is_counted_or_logged_as_lost`` —
  ``ProgressEmitter.aclose`` parks a post-close submission in ``_deferred``
  ("only a later explicit close may flush it"). No production path closes an
  emitter twice while a detached body can still revise its progress, so the
  parked emission is dropped — and unlike every other loss in this emitter it
  is neither counted on ``write_errors`` nor logged as ``progress-flush-lost``.
  **Fails on the current tree.**
* ``test_the_hydrate_retry_reports_the_cancellation_it_absorbed`` —
  ``hydrate_operator_record`` retries once after absorbing a
  ``CancelledError`` and reports the absorbed attempt nowhere when the
  retry succeeds.  **Fails on the current tree.**
* ``test_run_cancel_knocks_only_the_rows_it_left_running`` — the guard for
  the run cancel's knock set (``f.to_state = 'running'``) and its counter.
  Raises no finding: it passes, and it pins a required behaviour
  (``taskq.cancel.notify_sent`` counts woken workers, not treated rows)
  that no existing test covered.
"""

# ruff: noqa: S608  # Why: the only SQL interpolation below is the fixture-validated schema identifier.

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from typing import Any
from unittest.mock import Mock

import asyncpg
import pytest
import structlog

from taskq.backend._protocol import JobId
from taskq.context import CancelOrigin, JobContext
from taskq.worker.cancel import _ActiveJob, hydrate_operator_record
from taskq.workflows._progress import ProgressEmitter
from taskq.workflows._progress_read import run_display
from taskq.workflows._sql import WorkflowSql
from tests._wf_fixtures import seed_flow, seed_running_node


# ── 1. the dropped post-close emission ────────────────────────────────
@pytest.mark.integration
async def test_a_post_close_progress_emission_is_counted_or_logged_as_lost(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    wf_sql: WorkflowSql,
) -> None:
    """A deadline-detached body's emission after the attempt's close must
    leave a trace.

    The emitter's own contract (``ProgressEmitter``'s docstring) is that a
    lost write is "counted (``write_errors``) and logged, never raised into
    the body". ``aclose`` enforces that for both of its bounded waits. The
    post-close submission — a body that outlived its attempt's close, the
    shape the deadline enforcement creates on purpose — is parked in
    ``_deferred`` and then never written, because production closes each
    emitter exactly once. It must not be the one loss with no signal.
    """
    flow = await seed_flow(wf_conn, wf_schema)
    node = await seed_running_node(wf_conn, wf_schema, flow)

    emitter = ProgressEmitter(wf_pool, wf_sql, flow_id=flow, node_id=node)
    await emitter.emit(10, "before-close", None)
    await emitter.aclose()

    with structlog.testing.capture_logs() as logs:
        await emitter.emit(90, "after-close", None)
        # No second close: production has exactly one per attempt (every
        # ``emitter.aclose()`` in ``api/_runner.py`` sits in a mutually
        # exclusive branch). Give any armed cadence task room to run.
        await asyncio.sleep(0.15)

    render = await run_display(wf_pool, wf_sql, flow)
    assert render[str(node)]["message"] == "before-close", (
        "probe precondition: the post-close emission must NOT reach the row "
        f"(got {render[str(node)]['message']!r})"
    )
    losses = [entry for entry in logs if entry["event"] == "progress-flush-lost"]
    assert emitter.write_errors > 0 or losses, (
        "a post-close emission was dropped with no signal at all: "
        f"emitted={emitter.emitted} row_message={render[str(node)]['message']!r} "
        f"write_errors={emitter.write_errors} logs={[e['event'] for e in logs]}. "
        "An operator cannot tell 'the body stopped emitting' from 'every "
        "emission after the close is being discarded'."
    )


# ── 1b. the knock set is the whole targeted row set, not the running rows ─
@pytest.mark.integration
async def test_run_cancel_knocks_only_the_rows_it_left_running(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_cancel_one_run``'s own contract: "the rows it left running are the
    wake-up set".

    ``CANCEL_NODES_SQL_TEMPLATE``'s RETURNING hands back EVERY row the
    statement touched — the ones it terminalised included — and the caller
    knocks every one of them, so a run with pending nodes spends a NOTIFY
    per pending node and ``taskq.cancel.notify_sent`` (documented as "the
    ``pg_notify`` calls fired for running-job cancel requests") counts them
    as delivered cancels. That counter is the only metric on the transport,
    so an inflated count is exactly what makes a lost knock undetectable.
    """
    import json

    from taskq.workflows.api import _runner_exit as exit_mod

    flow_id = await seed_flow(wf_conn, wf_schema)
    running = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
    pending = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="later")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'pending', locked_by_worker = NULL, "
        "lock_expires_at = NULL, attempt = 0 WHERE id = $1",
        pending,
    )

    knocks: list[dict[str, Any]] = []
    counted: list[int] = []

    async def _capture_notify(conn: object, sql: str, *params: object) -> None:
        _channels, payloads = params
        for payload in payloads:  # type: ignore[union-attr]  # Why: the caller's channel/payload pair, read as the producer passed it.
            knocks.append(json.loads(payload))

    monkeypatch.setattr(exit_mod, "fire_cancel_notify", _capture_notify)
    monkeypatch.setattr(
        exit_mod, "record_cancel_notify_sent", lambda schema, count=1: counted.append(count)
    )

    await exit_mod.cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id, reason="probe")

    knocked = {knock["job_id"] for knock in knocks}
    assert knocked == {str(running)}, (
        "the cancel knocked rows it had already terminalised: "
        f"{sorted(knocked)} (running row is {running}, terminalised row is {pending}); "
        f"worker_ids knocked = {sorted({knock['worker_id'] for knock in knocks})}"
    )
    assert counted == [1], (
        "taskq.cancel.notify_sent counted the treated row set, not the running "
        f"rows actually woken: {counted}"
    )


# ── 2. the absorbed cancellation in the hydrate retry ─────────────────
class _FlakyRecordConn:
    def __init__(self, row: dict[str, Any]) -> None:
        self._row = row
        self.calls = 0

    async def fetchrow(self, sql: str, *args: object, **kwargs: object) -> dict[str, Any]:
        self.calls += 1
        if self.calls == 1:
            raise asyncio.CancelledError()
        return self._row


class _FlakyRecordPool:
    def __init__(self, conn: _FlakyRecordConn) -> None:
        self._conn = conn

    def acquire(self, **kwargs: object) -> Any:
        @contextlib.asynccontextmanager
        async def _cm() -> AsyncGenerator[_FlakyRecordConn, None]:
            yield self._conn

        return _cm()


async def test_the_hydrate_retry_reports_the_cancellation_it_absorbed() -> None:
    """A retry that swallows a ``CancelledError`` must not be silent.

    The shutdown's forcing probe reads the operator record under
    ``dispatcher_command_timeout`` and retries ONCE when the orchestrator
    itself is cancelled mid-read. When the retry succeeds, the drain
    continues and the operator record is stamped — and nothing anywhere
    records that a cancellation of the shutdown orchestrator was absorbed.
    That is the one fact a responder investigating an over-long drain (the
    SIGKILL-in-drain shape this change is most exposed to) needs.
    """
    job = JobId("33333333-3333-3333-3333-333333333333")
    worker = JobId("44444444-4444-4444-4444-444444444444")
    ctx: JobContext[Any] = JobContext(
        job_id=job,
        actor="probe",
        queue="default",
        attempt=1,
        claim_epoch=1,
        worker_id=worker,
        payload=Mock(),
        jobs=Mock(),
        log=Mock(),
    )
    active = _ActiveJob(job_id=job, task=Mock(), ctx=ctx, workflow_claim=True)

    deps = Mock()
    deps.settings.schema_name = "taskq_probe"
    deps.settings.dispatcher_command_timeout = 5.0
    conn = _FlakyRecordConn({"cancel_reason": "offboard", "cancel_principal": "ops"})
    deps.dispatcher_pool = _FlakyRecordPool(conn)

    with structlog.testing.capture_logs() as logs:
        await hydrate_operator_record(deps, worker, active)

    # The retry worked: the record reached the live context (the behaviour
    # the retry exists for), so this is the silent-success path, not the
    # already-warned double-failure path.
    assert conn.calls == 2
    assert ctx.cancel_reason == "offboard" and ctx.cancel_principal == "ops"
    assert ctx.cancel_origin is CancelOrigin.NONE  # the caller owns the origin flip

    assert logs, (
        "the retry absorbed a CancelledError (the shutdown orchestrator's own "
        "cancellation) and reported it nowhere: no log event at all"
    )

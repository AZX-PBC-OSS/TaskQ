"""The operator-cancel channel for workflow runs, end to end on real PG.

`cancel_workflow_run` must make a run's running nodes *observable* to the
workers holding them (the row's own ``cancel_phase`` / ``cancel_requested_at``
columns the worker's cancel poll reads, plus a post-COMMIT NOTIFY that wakes
that poll immediately), carry the operator's bounded, redacted record on the
rows, and — once a worker acts on the request — land the node's verdict
through the workflow engine's own finalize, never the generic
``mark_abandoned`` / ``mark_cancelled`` that would settle the job row around
the step ledger, the reservation and the completion wake-ups.

The last section drives every operator exit path the ticket names: a
cooperative body raise, a phase-2 forced cancel of the attempt's task, a body
that ignores the flag and returns, the cancel ladder's phase-3 write, and the
shutdown orchestration's RELEASING arm.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import enum
import json
from datetime import timedelta
from typing import Any

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import CancelPhase, JobId, JobRow
from taskq.constants import (
    WF_CANCEL_METADATA_KEY,
    WF_CANCEL_PRINCIPAL_KEY,
    WF_CANCEL_REASON_KEY,
    worker_channel,
)
from taskq.context import CancelOrigin, JobContext
from taskq.obs import bind_job_context
from taskq.settings import WorkerSettings
from taskq.testing.settings import make_integration_settings
from taskq.worker._wf_seam import WorkflowCancelVerdict, terminalize_workflow_operator_cancel
from taskq.worker.cancel import make_cancel_controller
from taskq.worker.deps import WorkerDeps
from taskq.workflows import (
    Chain,
    FlowRunner,
    Promise,
    Step,
    StepContext,
    WorkflowApp,
    build,
    chain_source,
    loop,
    map_source,
    step,
)
from taskq.workflows import _worker_execution as seam
from taskq.workflows.api._runner_exit import cancel_workflow_run
from tests._wf_fixtures import seed_flow, seed_running_node

pytestmark = pytest.mark.integration


class _Payload(BaseModel):
    """Minimal payload for the cancel-path contexts this file builds."""


def _metadata(row: asyncpg.Record) -> dict[str, Any]:
    raw = row["metadata"]
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict)
    return decoded


async def _node(conn: asyncpg.Connection, schema: str, node_id: JobId) -> asyncpg.Record:
    row = await conn.fetchrow(
        f"""SELECT status::text AS status, cancel_phase::int AS cancel_phase,
                   cancel_requested_at, locked_by_worker, lock_expires_at,
                   metadata, attempt::int AS attempt, claim_epoch::int AS claim_epoch,
                   error_class, result
            FROM "{schema}".jobs WHERE id = $1""",
        node_id,
    )
    assert row is not None
    return row


def _decode_meta(raw: object) -> dict[str, Any]:
    """A jsonb column as a dict (the fixture's codec hands back text)."""
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    assert isinstance(decoded, dict), raw
    return decoded


def _record(metadata: dict[str, Any]) -> dict[str, Any]:
    record = metadata.get(WF_CANCEL_METADATA_KEY)
    assert isinstance(record, dict), metadata
    return record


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


# ── the write: columns, operator record, NOTIFY ─────────────────────────


async def test_cancel_stamps_running_nodes_and_records_the_operator(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """One call: the root flips with the operator's record, a non-terminal
    node terminalises with it, and a RUNNING node becomes observable without
    being terminalised — its ``cancel_phase`` / ``cancel_requested_at`` are
    the request the worker's poll reads, its claim and reservation intact."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    running = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
    pending = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="later")
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'pending', locked_by_worker = NULL, "
        "lock_expires_at = NULL, attempt = 0 WHERE id = $1",
        pending,
    )
    running_before = await _node(wf_conn, wf_schema, running)

    stopped = await cancel_workflow_run(
        wf_pool,
        schema=wf_schema,
        flow_id=flow_id,
        reason="retention hold expired",
        principal="alice@example.com",
    )
    assert stopped >= 1

    root = await _node(wf_conn, wf_schema, flow_id)
    assert root["status"] == "cancelled"
    assert _record(_metadata(root)) == {
        WF_CANCEL_REASON_KEY: "retention hold expired",
        WF_CANCEL_PRINCIPAL_KEY: "alice@example.com",
    }

    node = await _node(wf_conn, wf_schema, running)
    assert node["status"] == "running", "a running node is asked, never terminalised"
    assert node["cancel_phase"] == int(CancelPhase.COOPERATIVE)
    assert node["cancel_requested_at"] is not None
    assert node["locked_by_worker"] == running_before["locked_by_worker"]
    assert node["lock_expires_at"] == running_before["lock_expires_at"]
    meta = _metadata(node)
    assert meta.get("cancel_phase") == "cooperative"
    assert _record(meta) == {
        WF_CANCEL_REASON_KEY: "retention hold expired",
        WF_CANCEL_PRINCIPAL_KEY: "alice@example.com",
    }

    later = await _node(wf_conn, wf_schema, pending)
    assert later["status"] == "cancelled"
    assert _record(_metadata(later))[WF_CANCEL_REASON_KEY] == "retention hold expired"

    # The audit row still rides the same transaction as the flip.
    audit = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".admin_audit WHERE target_id = $1',
        str(flow_id),
    )
    assert audit == 1


async def test_the_operator_record_is_bounded_redacted_and_nul_safe(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The record is untrusted text aimed at a jsonb bind that no migration
    guards: a NUL byte must not roll the cancel back, the reason is capped,
    and a credential-shaped principal is masked before it is stored."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id)

    stopped = await cancel_workflow_run(
        wf_pool,
        schema=wf_schema,
        flow_id=flow_id,
        reason="ops\x00poison " + "x" * 5_000,
        principal="Bearer eyJhbGciOiJIUzI1NiJ9.secret-payload",
    )
    assert stopped >= 1, "the NUL-carrying reason rolled the whole cancel back"

    record = _record(_metadata(await _node(wf_conn, wf_schema, node_id)))
    reason = record[WF_CANCEL_REASON_KEY]
    principal = record[WF_CANCEL_PRINCIPAL_KEY]
    assert isinstance(reason, str) and isinstance(principal, str)
    assert "\x00" not in reason, "a raw NUL rode the jsonb bind"
    assert "\\x00" in reason, "the NUL must land as its inert escape"
    assert len(reason) <= 512
    assert "secret-payload" not in principal, f"the credential leaked: {principal!r}"
    assert principal.startswith("Bearer "), principal
    assert len(principal) <= 512


async def test_cancel_wakes_the_holding_worker_on_its_own_channel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The post-COMMIT knock: the worker holding a running node is told, on
    its own channel, with the cancel payload naming the row — what makes the
    observation sub-second instead of one heartbeat interval."""
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id)
    holder = (await _node(wf_conn, wf_schema, node_id))["locked_by_worker"]
    assert holder is not None

    heard: asyncio.Queue[str] = asyncio.Queue()
    channel = worker_channel(wf_schema, str(holder))

    def _on_notify(_conn: asyncpg.Connection, _pid: int, _channel: str, payload: str) -> None:
        heard.put_nowait(payload)

    async with wf_pool.acquire() as listener:
        await listener.add_listener(channel, _on_notify)
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        payload = await asyncio.wait_for(heard.get(), timeout=5.0)
        await listener.remove_listener(channel, _on_notify)

    message = json.loads(payload)
    assert message["type"] == "cancel"
    assert message["job_id"] == str(node_id)
    assert message["worker_id"] == str(holder)


async def test_a_notify_transport_failure_degrades_to_a_warning(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The knock is transport, the row is the request: a transport that never
    answers must not turn a committed cancel into a failed call."""
    import taskq.workflows.api._runner_exit as exit_mod

    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id)

    async def _never_answers(*args: object, **kwargs: object) -> None:
        raise TimeoutError("the notify transport never answered")

    monkeypatch.setattr(exit_mod, "fire_cancel_notify", _never_answers)
    with structlog.testing.capture_logs() as logs:
        stopped = await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop"
        )

    assert stopped >= 1
    node = await _node(wf_conn, wf_schema, node_id)
    assert node["cancel_phase"] == int(CancelPhase.COOPERATIVE)
    assert node["cancel_requested_at"] is not None
    warnings = [entry for entry in logs if entry["event"] == "cancel-run-notify-failed"]
    assert len(warnings) == 1, logs
    assert warnings[0]["target_count"] == 1
    assert warnings[0]["log_level"] == "warning"


async def test_notify_pool_checkout_is_inside_the_transport_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A committed cancel must not hang forever waiting for a NOTIFY
    connection: the transport bound covers pool checkout as well as the
    execute, and checkout failure degrades to the same warning."""
    import taskq.workflows.api._runner_exit as exit_mod

    class _HangingPool:
        def acquire(self) -> _HangingPool:
            return self

        async def __aenter__(self) -> _HangingPool:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        async def __aexit__(self, *_args: object) -> None:
            return None

    monkeypatch.setattr(exit_mod, "CANCEL_NOTIFY_TRANSPORT_TIMEOUT_S", 0.05, raising=False)
    target = {"id": new_uuid(), "locked_by_worker": new_uuid()}
    with structlog.testing.capture_logs() as logs:
        await asyncio.wait_for(
            exit_mod._notify_cancel_targets(  # pyright: ignore[reportPrivateUsage]  # Why: the transport boundary is the behavior under test.
                schema="wf_schema",
                pool=_HangingPool(),
                targets=[target],  # type: ignore[arg-type]
            ),
            timeout=1.0,
        )
    assert any(entry["event"] == "cancel-run-notify-failed" for entry in logs), logs


async def test_a_second_cancel_is_an_idempotent_no_op_without_a_second_knock(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flow_id = await seed_flow(wf_conn, wf_schema)
    await seed_running_node(wf_conn, wf_schema, flow_id)

    import taskq.workflows.api._runner_exit as exit_mod

    fired: list[list[str]] = []

    async def _count(conn: object, sql: str, *params: object) -> None:
        channels, payloads = params
        assert isinstance(channels, list) and isinstance(payloads, list)
        fired.append(channels)

    monkeypatch.setattr(exit_mod, "fire_cancel_notify", _count)
    first = await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id, reason="a")
    second = await cancel_workflow_run(wf_pool, schema=wf_schema, flow_id=flow_id, reason="b")

    assert first >= 1
    assert second == 0, "a terminal run's cancel is the idempotent no-op"
    assert len(fired) == 1, f"the second cancel knocked again: {fired}"


# ── the worker's observation ────────────────────────────────────────────


class _ProbeCancelEvent(asyncio.Event):
    """An ``asyncio.Event`` that samples the context the instant ``set()`` is
    called — the moment a woken body (or a polled sync actor) can first read
    the cancel state."""

    def __init__(self) -> None:
        super().__init__()
        self.seen: list[tuple[CancelOrigin, str | None, str | None]] = []
        self.sample: Any = None

    def set(self) -> None:
        if self.sample is not None:
            self.seen.append(self.sample())
        super().set()


class _PollRow(dict[str, object]):
    pass


class _PollConn:
    """The heartbeat connection's one statement: the cancel poll."""

    def __init__(self, row: dict[str, object]) -> None:
        self._row = row
        self.statements: list[str] = []

    async def fetch(self, sql: str, *args: object) -> list[dict[str, object]]:
        self.statements.append(sql)
        return [self._row] if "cancel_requested_at" in sql else []

    async def execute(self, sql: str, *args: object) -> str:
        raise AssertionError(f"unexpected write on this tick: {sql[:120]!r}")


def _ctx_with_probe(
    job_id: JobId, worker_id: Any
) -> tuple[JobContext[_Payload], _ProbeCancelEvent]:
    probe = _ProbeCancelEvent()
    ctx: JobContext[_Payload] = JobContext(
        job_id=job_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=1,
        worker_id=worker_id,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: no sub-enqueue happens on this poll tick.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=job_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
        cancel_event=probe,
    )
    probe.sample = lambda: (ctx.cancel_origin, ctx.cancel_reason, ctx.cancel_principal)
    return ctx, probe


async def test_the_controller_stamps_origin_and_metadata_before_it_signals(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: Any,
) -> None:
    """Phase 1 stamps the origin and the operator's record BEFORE it sets the
    event: a body woken by ``cancel_event`` never observes a half-stamped
    state (the event's own sampling is the witness)."""
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    worker_id = new_uuid()
    job_id = new_uuid()

    ctx, probe = _ctx_with_probe(JobId(job_id), worker_id)
    task = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    await deps.active_jobs.register(JobId(job_id), task, ctx, workflow_claim=True)
    try:
        conn = _PollConn(
            _PollRow(
                id=job_id,
                cancel_phase=1,
                cancel_reason="operator stop",
                cancel_principal="alice@example.com",
            )
        )
        controller = make_cancel_controller(deps, worker_id, backend=None)  # type: ignore[arg-type]
        await controller.run_in_tx(conn)  # type: ignore[arg-type]

        assert probe.seen == [(CancelOrigin.OPERATOR, "operator stop", "alice@example.com")], (
            f"the event was signalled before the state was stamped: {probe.seen}"
        )
        assert ctx.cancellation_requested is True
        assert ctx.cancel_origin is CancelOrigin.OPERATOR
        assert ctx.cancel_reason == "operator stop"
        assert ctx.cancel_principal == "alice@example.com"
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_operator_metadata_arrives_after_a_shutdown_origin_takeover(
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    module_pg_schema: Any,
) -> None:
    """A shutdown forcing probe can stamp OPERATOR before the poll has
    read the row's record. The next poll must still deliver that record:
    the body's already-set event must not leave it with an operator origin
    and permanently NULL reason/principal."""
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    worker_id = new_uuid()
    job_id = new_uuid()
    ctx, _probe = _ctx_with_probe(JobId(job_id), worker_id)
    task = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    entry = await deps.active_jobs.register(JobId(job_id), task, ctx, workflow_claim=True)
    entry.cancel_phase = CancelPhase.FORCED
    entry.cancel_origin = CancelOrigin.OPERATOR
    ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: mirror shutdown's operator takeover before the poll reads metadata.
    ctx.cancel_event.set()
    try:
        conn = _PollConn(
            _PollRow(
                id=job_id,
                cancel_phase=2,
                cancel_reason="operator stop",
                cancel_principal="alice@example.com",
            )
        )
        controller = make_cancel_controller(deps, worker_id, backend=None)  # type: ignore[arg-type]
        await controller.run_in_tx(conn)  # type: ignore[arg-type]

        assert ctx.cancel_origin is CancelOrigin.OPERATOR
        assert ctx.cancel_reason == "operator stop"
        assert ctx.cancel_principal == "alice@example.com"
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_the_poll_hands_the_operator_record_to_the_holding_attempt(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The real statement on a real row: what ``cancel_workflow_run`` wrote is
    what the holding worker's heartbeat poll reads back, and the woken body
    reads the operator's reason and principal off its own context."""
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")

    await cancel_workflow_run(
        wf_pool,
        schema=wf_schema,
        flow_id=flow_id,
        reason="retention hold expired",
        principal="alice@example.com",
    )
    holder = (await _node(wf_conn, wf_schema, node_id))["locked_by_worker"]

    ctx: JobContext[_Payload] = JobContext(
        job_id=node_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=holder,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: no sub-enqueue happens on this poll tick.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=node_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    parked = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    await deps.active_jobs.register(node_id, parked, ctx, workflow_claim=True)
    try:
        async with wf_pool.acquire() as poll_conn:
            controller = make_cancel_controller(deps, holder, backend=None)  # type: ignore[arg-type]
            await controller.run_in_tx(poll_conn)

        assert ctx.cancellation_requested is True
        assert ctx.cancel_origin is CancelOrigin.OPERATOR
        assert ctx.cancel_reason == "retention hold expired"
        assert ctx.cancel_principal == "alice@example.com"
    finally:
        parked.cancel()
        await asyncio.gather(parked, return_exceptions=True)


async def test_pre_column_cancel_record_reaches_the_live_holder_and_escalates(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A legacy cancel must drive the live ladder, not only crash recovery.

    The pre-column writer left ``metadata.cancel_phase`` without either
    first-class cancel column. A healthy holder must observe that mark,
    signal its body, and persist the forced escalation; otherwise heartbeat
    renews the lease forever and the crash-recovery arm never becomes due.
    """
    settings = make_integration_settings(
        module_pg_schema.pg_dsn,
        SCHEMA_NAME=wf_schema,
        TASKQ_CANCELLATION_GRACE_PERIOD="0",
        TASKQ_CLEANUP_GRACE_PERIOD="1",
    )
    deps = _worker_deps(settings, wf_pool)
    flow_id = await seed_flow(wf_conn, wf_schema)
    node_id = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="run")
    holder = (await _node(wf_conn, wf_schema, node_id))["locked_by_worker"]
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "error_class = 'WorkflowCancelled', finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    ctx, probe = _ctx_with_probe(node_id, holder)
    parked = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    entry = await deps.active_jobs.register(node_id, parked, ctx, workflow_claim=True)
    try:
        async with wf_pool.acquire() as poll_conn:
            controller = make_cancel_controller(deps, holder, backend=None)  # type: ignore[arg-type]
            await controller.run_in_tx(poll_conn)
        after = await _node(wf_conn, wf_schema, node_id)
        assert probe.seen == [(CancelOrigin.OPERATOR, None, None)]
        assert entry.cancel_phase is CancelPhase.FORCED
        assert after["cancel_phase"] == 2
        assert after["cancel_requested_at"] is not None
        await asyncio.gather(parked, return_exceptions=True)
        assert parked.cancelled(), "the legacy request never forced the live attempt"
    finally:
        parked.cancel()
        await asyncio.gather(parked, return_exceptions=True)


async def test_pre_column_metadata_on_a_vanilla_row_does_not_start_the_ladder(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The legacy carrier is recognized only on a genuine workflow node."""
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    holder = new_uuid()
    job_id = JobId(new_uuid())
    await wf_conn.execute(
        f"""INSERT INTO "{wf_schema}".jobs
            (id, actor, queue, payload, max_attempts, retry_kind, status, attempt,
             locked_by_worker, lock_expires_at, claim_epoch, cancel_phase, metadata,
             fairness_key)
            VALUES ($1, 'plain', 'default', '{{}}', 3, 'transient', 'running', 1,
                    $2, now() + interval '90 seconds', 1, 0,
                    '{{"flow_id": "free-form", "cancel_phase": "cooperative"}}',
                    'free-form')""",
        job_id,
        holder,
    )
    ctx, _probe = _ctx_with_probe(job_id, holder)
    parked = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    entry = await deps.active_jobs.register(job_id, parked, ctx)
    try:
        async with wf_pool.acquire() as poll_conn:
            controller = make_cancel_controller(deps, holder, backend=None)  # type: ignore[arg-type]
            await controller.run_in_tx(poll_conn)

        assert not ctx.cancellation_requested
        assert entry.cancel_phase is CancelPhase.NONE
        assert (await _node(wf_conn, wf_schema, job_id))["cancel_phase"] == 0
    finally:
        parked.cancel()
        await asyncio.gather(parked, return_exceptions=True)


async def test_vanilla_cancel_never_adopts_a_workflow_shaped_metadata_record(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Free-form metadata is not proof that a vanilla job is a workflow node.

    Vanilla cancellation keeps its historical ``None`` reason/principal even
    when a caller's metadata happens to use the workflow record's key. Both
    observers—the poll and shutdown hydration—must honor that boundary.
    """
    from taskq.worker.cancel import hydrate_operator_record

    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    holder = new_uuid()
    job_id = JobId(new_uuid())
    await wf_conn.execute(
        f"""INSERT INTO "{wf_schema}".jobs
            (id, actor, queue, payload, max_attempts, retry_kind, status, attempt,
             locked_by_worker, lock_expires_at, claim_epoch, cancel_phase,
             cancel_requested_at, metadata)
            VALUES ($1, 'plain', 'default', '{{}}', 3, 'transient', 'running', 1,
                    $2, now() + interval '90 seconds', 1, 1, clock_timestamp(),
                    '{{"wf_cancel": {{"reason": "not workflow", "principal": "impostor"}}}}')""",
        job_id,
        holder,
    )
    ctx, _probe = _ctx_with_probe(job_id, holder)
    task = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    entry = await deps.active_jobs.register(job_id, task, ctx)
    try:
        async with wf_pool.acquire() as poll_conn:
            controller = make_cancel_controller(deps, holder, backend=None)  # type: ignore[arg-type]
            await controller.run_in_tx(poll_conn)
        await hydrate_operator_record(deps, holder, entry)

        assert ctx.cancel_origin is CancelOrigin.OPERATOR
        assert ctx.cancellation_requested is True
        assert ctx.cancel_reason is None
        assert ctx.cancel_principal is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


# ── the seam: one cancelled verdict, every exit path ────────────────────


async def _assert_cancelled_node(
    conn: asyncpg.Connection, schema: str, node_id: JobId, flow_id: JobId
) -> None:
    """The workflow-aware cancelled terminal, asserted where it matters: the
    row, its claim's ledger row, the released reservation and the lease."""
    node = await _node(conn, schema, node_id)
    assert node["status"] == "cancelled", dict(node)
    assert node["error_class"] == "WorkflowCancelled", dict(node)
    assert node["locked_by_worker"] is None, "the terminal must release the lease"
    assert node["lock_expires_at"] is None
    assert "wf_emit_reservation" not in _metadata(node)
    ledger = await conn.fetchrow(
        f"""SELECT status::text AS status, error_class FROM "{schema}".wf_step_ledger
            WHERE flow_id = $1 AND job_id = $2
              AND step_key = (SELECT step_key FROM "{schema}".jobs WHERE id = $2)
              AND claim_epoch = (SELECT claim_epoch FROM "{schema}".jobs WHERE id = $2)""",
        flow_id,
        node_id,
    )
    assert ledger is not None, "the cancelled claim has no ledger row"
    assert (ledger["status"], ledger["error_class"]) == ("cancelled", "WorkflowCancelled")
    event = await conn.fetchval(
        f"""SELECT count(*) FROM "{schema}".job_events
            WHERE job_id = $1 AND kind = 'state_change'
              AND detail->>'to_state' = 'cancelled'""",
        node_id,
    )
    assert event == 1, f"the terminal wrote {event} state_change events"
    attempt = await conn.fetchval(
        f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1', node_id
    )
    assert attempt == 1, "the terminal must record its attempt row"


async def _seed_claimed_node(
    conn: asyncpg.Connection,
    schema: str,
    *,
    step_key: str = "run",
    reservation_from: int | None = None,
) -> tuple[JobId, JobId, JobId, int]:
    """A run with one CLAIMED node: running, locked by a worker, with its
    current ledger claim. Returns (flow, node, worker, attempt)."""
    from tests._wf_fixtures import seed_ledger_claim

    flow_id = await seed_flow(conn, schema)
    node_id = await seed_running_node(conn, schema, flow_id, step_key=step_key)
    if reservation_from is not None:
        # The canonical reservation key (``version`` + ``width``): a key the
        # terminal's validated capture accepts (a malformed key fails the
        # terminal closed by design, which is a different pin).
        await conn.execute(
            f"""UPDATE "{schema}".jobs
                SET metadata = metadata || jsonb_build_object(
                        'wf_emit_reservation', jsonb_build_object(
                            'version', 1, 'width', $2::int))
                WHERE id = $1""",
            node_id,
            reservation_from,
        )
    row = await _node(conn, schema, node_id)
    await seed_ledger_claim(
        conn,
        schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key=step_key,
        attempt=int(row["attempt"]),
        epoch=int(row["claim_epoch"]),
    )
    holder = row["locked_by_worker"]
    assert holder is not None
    return flow_id, node_id, JobId(holder), int(row["attempt"])


async def test_the_seam_terminalises_a_workflow_claim_through_the_engine(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The out-of-band writer (the ladder's and the shutdown's route): the
    cancelled verdict is the engine's own fenced finalize, applied to the
    claimed row with its ledger, reservation and lease settled together."""
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    flow_id, node_id, holder, attempt = await _seed_claimed_node(
        wf_conn, wf_schema, reservation_from=2
    )
    deps = _worker_deps(settings, wf_pool)

    verdict = await terminalize_workflow_operator_cancel(
        deps, holder, job_id=node_id, attempt=attempt, claim_epoch=0
    )

    assert verdict is WorkflowCancelVerdict.APPLIED, verdict
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)

    # A second call is not a second write (the fence declines, the row stands).
    again = await terminalize_workflow_operator_cancel(
        deps, holder, job_id=node_id, attempt=attempt, claim_epoch=0
    )
    assert again is WorkflowCancelVerdict.FENCED, again
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_stale_claim_cannot_fence_the_reclaimed_attempts_ledger(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The seam reads the CURRENT ledger claim, while a registered caller
    supplies its own claim fence. A stale caller must be refused before
    finalize's fenced arm can stamp that new claim's ledger row."""
    from tests._wf_fixtures import seed_ledger_claim

    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    flow_id, node_id, old_holder, old_attempt = await _seed_claimed_node(wf_conn, wf_schema)
    # Same-worker re-claim: the worker fence alone cannot save the new
    # ledger; the attempt/epoch fence is the behavior under test.
    new_holder = old_holder
    await wf_conn.execute(
        f"""UPDATE "{wf_schema}".jobs
            SET attempt = 2, claim_epoch = 1, locked_by_worker = $2
            WHERE id = $1""",
        node_id,
        new_holder,
    )
    new_ledger, _claimed_at = await seed_ledger_claim(
        wf_conn,
        wf_schema,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        attempt=2,
        epoch=1,
    )
    deps = _worker_deps(settings, wf_pool)

    verdict = await terminalize_workflow_operator_cancel(
        deps, old_holder, job_id=node_id, attempt=old_attempt, claim_epoch=0
    )

    assert verdict is WorkflowCancelVerdict.FENCED, verdict
    row = await _node(wf_conn, wf_schema, node_id)
    assert row["status"] == "running", dict(row)
    current = await wf_conn.fetchrow(
        f'SELECT status::text AS status FROM "{wf_schema}".wf_step_ledger WHERE id = $1',
        new_ledger,
    )
    assert current is not None
    assert current["status"] == "running", dict(current)


async def test_the_seam_leaves_a_vanilla_row_to_the_generic_writers(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A row without a flow link is not a workflow node: the caller keeps the
    generic verdict it always wrote."""
    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    job_id = new_uuid()
    holder = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, max_attempts, retry_kind, '
        "status, attempt, locked_by_worker, lock_expires_at, claim_epoch) "
        "VALUES ($1, 'plain', 'default', '{}', 3, 'transient', 'running', 1, $2, "
        "now() + interval '90 seconds', 1)",
        job_id,
        holder,
    )
    deps = _worker_deps(settings, wf_pool)

    verdict = await terminalize_workflow_operator_cancel(deps, holder, job_id=JobId(job_id))

    assert verdict is WorkflowCancelVerdict.NOT_WORKFLOW, verdict
    row = await wf_conn.fetchrow(
        f'SELECT status::text AS status FROM "{wf_schema}".jobs WHERE id = $1', job_id
    )
    assert row is not None and row["status"] == "running", "the seam wrote a verdict it did not own"


# ── the seam's §4.1 capacity crossing (the bounded-run cancel) ──────────


class _EmitOutcome(enum.Enum):
    """The bounded chain's one child outcome (the body never runs here: the
    estate is seeded, so only the compiled declaration matters)."""

    OK = "ok"


async def _unused_child_body(ctx: StepContext, _item: object) -> _EmitOutcome:
    raise AssertionError("the seeded estate's bodies are never executed")


async def _unused_source_body(ctx: StepContext) -> None:
    raise AssertionError("the seeded estate's bodies are never executed")


async def test_the_seam_crosses_the_emit_bound_and_promotes_the_parked_source(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A bounded run's cancelled node is a §4.1 terminal event like any other.

    The run declares ``max_in_flight`` and parks a ``chain_source`` at the
    bound: one running child (the claim this cancel settles) plus one live
    pending sibling fill it, so the parked page does not fit. Cancelling the
    running child crosses the threshold. The terminal must therefore create
    the durable wake generation and, after its commit, promote the parked
    source — with ``emit_capacity=False`` the intent is never created and the
    source stays parked for the rest of the run.
    """
    from tests._wf_fixtures import seed_ledger_claim

    seam.reset_app_registry_for_tests()
    suffix = new_uuid().hex[:12]
    name = f"cancel_emit_{suffix}"
    chain = Chain(
        name=f"cancel-emit-chain-{suffix}",
        start="screen",
        steps={"screen": Step(body=_unused_child_body, outcomes=_EmitOutcome)},
    )
    try:
        app = WorkflowApp()

        @app.workflow(name, max_in_flight=2)
        def _flow() -> Promise[object]:
            return build(chain_source(chain, _unused_source_body, key="source"))

        # The boot projection is what records the compiled graph the seam's
        # §4.1 predicate reads (the production boot runs it before any row is
        # claimed).
        seam.project_workflow_actor_configs()

        flow_id = await seed_flow(wf_conn, wf_schema, workflow=name)
        # The parked source: a whole page of one that cannot fit beside the two
        # live rows, so the run is genuinely at its bound.
        source_id = new_uuid()
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, attempt, '
            "max_attempts, retry_kind, step_key, metadata, scheduled_at, created_at, "
            "fairness_key, assignment_routed) "
            "VALUES ($1, 'wf', 'default', '{}', 'scheduled', 0, 2, 'transient', 'source', "
            "$2::jsonb, clock_timestamp(), clock_timestamp(), $3, true)",
            source_id,
            json.dumps(
                {
                    "flow_id": str(flow_id),
                    "blocking_reason": "backpressure",
                    "emit_cursor": {"page": 0},
                    "wf_deferral": {
                        "signal": "EmitBackpressure",
                        "consume_budget": False,
                        "attempt": 0,
                    },
                    "wf_emit_backpressure": {
                        "version": 1,
                        "page_width": 1,
                        "bound": 2,
                        "outstanding": 2,
                        "deferrals": 1,
                        "wakes": 0,
                        "deferred_at": "2026-11-15T09:30:00.123456Z",
                    },
                    "wf_source_logical_attempt": 1,
                }
            ),
            str(flow_id),
        )
        # The running child whose cancel crosses the bound, plus the live
        # sibling that keeps the run full before it does.
        running = await seed_running_node(wf_conn, wf_schema, flow_id, step_key="screen")
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".jobs (id, actor, queue, payload, status, attempt, '
            "max_attempts, retry_kind, step_key, map_index, metadata, created_at, "
            "fairness_key) "
            "VALUES ($1, 'wf', 'default', '{}', 'pending', 0, 2, 'transient', 'screen', "
            "1, $2::jsonb, clock_timestamp(), $3)",
            new_uuid(),
            json.dumps({"flow_id": str(flow_id)}),
            str(flow_id),
        )
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".wf_emit_capacity '
            "(flow_id, bound, wake_generation, handled_generation) VALUES ($1, 2, 0, 0)",
            flow_id,
        )
        row = await _node(wf_conn, wf_schema, running)
        await seed_ledger_claim(
            wf_conn,
            wf_schema,
            flow_id=flow_id,
            job_id=running,
            step_key="screen",
            attempt=int(row["attempt"]),
            epoch=int(row["claim_epoch"]),
        )
        assert row["locked_by_worker"] is not None, dict(row)
        deps = _worker_deps(
            make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema), wf_pool
        )

        verdict = await terminalize_workflow_operator_cancel(
            deps,
            JobId(row["locked_by_worker"]),
            job_id=running,
            attempt=int(row["attempt"]),
            claim_epoch=int(row["claim_epoch"]),
        )

        assert verdict is WorkflowCancelVerdict.APPLIED, verdict
        await _assert_cancelled_node(wf_conn, wf_schema, running, flow_id)

        intent = await wf_conn.fetchrow(
            f'SELECT wake_generation, handled_generation FROM "{wf_schema}".wf_emit_capacity '
            "WHERE flow_id = $1",
            flow_id,
        )
        assert intent is not None
        assert int(intent["wake_generation"]) >= 1, (
            "the cancelled node's terminal crossed the bound but created no "
            f"durable wake generation: {dict(intent)}"
        )
        assert int(intent["handled_generation"]) == int(intent["wake_generation"]), (
            f"the post-COMMIT drain never completed the generation it created: {dict(intent)}"
        )

        source = await wf_conn.fetchrow(
            f'SELECT status::text AS status, metadata FROM "{wf_schema}".jobs WHERE id = $1',
            source_id,
        )
        assert source is not None
        assert source["status"] == "pending", (
            "the parked source was never promoted out of `scheduled` after the "
            f"terminal freed capacity: {dict(source)}"
        )
        marker = _decode_meta(source["metadata"])["wf_emit_backpressure"]
        assert marker["wakes"] == 1, marker
        assert _decode_meta(source["metadata"])["wf_emit_reservation"] == {
            "version": 1,
            "width": 1,
        }, "the promotion must attach the page-width reservation"
    finally:
        seam.reset_app_registry_for_tests()


# ── the door: every operator exit path the ticket names ─────────────────


class _DoorHarness:
    """One claimed workflow row, dispatched for real, plus the controls a
    test needs to drive the attempt through its operator exits."""

    def __init__(self, app: WorkflowApp, name: str) -> None:
        self.app = app
        self.name = name
        self.body_started = asyncio.Event()
        self.release_body = asyncio.Event()
        self.observed: list[tuple[CancelOrigin, str | None, str | None]] = []


async def _dispatch_one(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    harness: _DoorHarness,
    pool: asyncpg.Pool,
) -> tuple[JobId, JobId, JobRow]:
    """Register the app's cohorts, create the run, claim its row through the
    production dispatch statement. Returns (flow, claimed node, job row)."""
    from taskq.backend._records import _job_row_from_record

    for config in seam.project_workflow_actor_configs():
        await wf_conn.execute(
            f'INSERT INTO "{wf_schema}".actor_config (actor, queue) VALUES ($1, $2) '
            "ON CONFLICT (actor) DO NOTHING",
            config.actor,
            config.queue,
        )
    worker_id = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues, metadata) '
        "VALUES ($1, 'cancel-channel', 1, '{default}', '{\"workflow_execution\": true}'::jsonb)",
        worker_id,
    )
    runner = FlowRunner(harness.app.get(harness.name), pool, wf_schema)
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
        row for row in dispatched if _decode_meta(row["metadata"]).get("flow_id") == str(flow_id)
    ]
    assert len(claimed) == 1, f"the run's node was not claimed exactly once: {dispatched}"
    return flow_id, JobId(claimed[0]["id"]), _job_row_from_record(claimed[0])


def _cooperative_topology(harness: _DoorHarness) -> Any:
    """A body that honours the flag: it records what it observes at wake time
    and raises, the cooperative exit."""

    async def _body(ctx: StepContext) -> object:
        harness.body_started.set()
        await ctx.wait_cancelled()
        harness.observed.append((ctx.cancel_origin, ctx.cancel_reason, ctx.cancel_principal))
        raise asyncio.CancelledError

    return lambda: build(step(_body, key="solo"))


def _loop_cooperative_topology(harness: _DoorHarness) -> Any:
    """A loop iteration that honours the operator signal and unwinds."""

    async def _body(ctx: StepContext, _carry: object) -> object:
        harness.body_started.set()
        await ctx.wait_cancelled()
        harness.observed.append((ctx.cancel_origin, ctx.cancel_reason, ctx.cancel_principal))
        raise asyncio.CancelledError

    return lambda: build(loop("spin", _body, max_iterations=3))


def _loop_forced_topology(harness: _DoorHarness) -> Any:
    """A loop iteration that never honours the flag: only a delivered
    cancellation (phase 2's own ``task.cancel()``) ends the attempt, so the
    iteration's claim is still live when the loop body unwinds."""
    still_waiting = asyncio.Event()

    async def _body(ctx: StepContext, _carry: object) -> object:
        harness.body_started.set()
        await ctx.wait_cancelled()
        await still_waiting.wait()
        return {}

    return lambda: build(loop("spin", _body, max_iterations=3))


def _waiting_topology(harness: _DoorHarness) -> Any:
    """A body that never honours the flag: it parks on the cancel event and
    then parks again, so only a delivered cancellation (phase 2's own
    ``task.cancel()``) can end the attempt."""
    still_waiting = asyncio.Event()

    async def _body(ctx: StepContext) -> object:
        harness.body_started.set()
        await ctx.wait_cancelled()
        await still_waiting.wait()
        return {}

    return lambda: build(step(_body, key="solo"))


def _ignoring_topology(harness: _DoorHarness) -> Any:
    """A body that never looks at the flag: it parks until released, then
    returns the page it would have fanned out."""
    harness.release_body = asyncio.Event()

    async def _seeds(ctx: StepContext) -> list[int]:
        harness.body_started.set()
        await harness.release_body.wait()
        return [1, 2, 3]

    async def _item(ctx: StepContext, x: int) -> int:
        return x

    return lambda: build(map_source(step(_seeds, key="seeds"), _item))


async def _drive_operator_cancel(
    *,
    key: str,
    make_topology: Any,
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    pool: asyncpg.Pool,
    forced: bool,
    observe: bool = True,
) -> tuple[JobId, JobId, _DoorHarness, asyncio.Task[object]]:
    """Start the door on a real claim, cancel the run through the operator's
    own verb, stamp OPERATOR on the live carrier the way the cancel ladder
    does, and then either let the body honour it (``forced=False``: the body
    raises) or deliver the cancel the way phase 2 does (``forced=True``: the
    attempt's own task is cancelled)."""
    from taskq.workflows.api._ctx_cancel import CancelState

    app = WorkflowApp()
    harness = _DoorHarness(app, f"cancel_channel_{key}")
    topology = make_topology(harness)

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return topology()

    flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, pool)
    carrier = CancelState()
    task = asyncio.create_task(
        seam.execute_flow_job(
            pool=pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
            cancel_state=carrier,
        )
    )
    await asyncio.wait_for(harness.body_started.wait(), timeout=10.0)

    # The operator's own verb, on the real rows.
    await cancel_workflow_run(
        pool,
        schema=wf_schema,
        flow_id=flow_id,
        reason="retention hold expired",
        principal="alice@example.com",
    )
    # What the worker's cancel poll does next: read the operator's record back
    # off the row and stamp it (with the origin) before signalling.
    record = _record(_metadata(await _node(wf_conn, wf_schema, node_id)))
    if observe:
        carrier.request_cancel(
            CancelOrigin.OPERATOR,
            reason=record[WF_CANCEL_REASON_KEY],
            principal=record[WF_CANCEL_PRINCIPAL_KEY],
        )
    if forced:
        await asyncio.sleep(0.05)
        task.cancel()
    return flow_id, node_id, harness, task


async def test_a_cooperative_raise_terminalises_the_node_cancelled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The body observes the operator's cancel through its own StepContext and
    raises: the door lands the workflow-aware cancelled terminal (never
    `abandoned`, never a stranded `running` row) and the body saw the
    operator's record on the way."""
    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, harness, task = await _drive_operator_cancel(
            key="cooperative",
            make_topology=_cooperative_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
        )
        with pytest.raises(asyncio.CancelledError):
            await task

        assert harness.observed == [
            (CancelOrigin.OPERATOR, "retention hold expired", "alice@example.com")
        ], harness.observed
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_cooperative_loop_raise_settles_its_iteration_ledger(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A loop's outer node is not its only live claim: the iteration
    ledger row is running when the body unwinds. Operator terminalization
    must not leave that iteration phantom-running beside the cancelled
    node."""
    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="loop_cooperative",
            make_topology=_loop_cooperative_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
        )
        with pytest.raises(asyncio.CancelledError):
            await task

        row = await _node(wf_conn, wf_schema, node_id)
        assert row["status"] == "cancelled", dict(row)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_loop_body_failure_after_cancel_keeps_the_operator_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A loop body can ignore the signal and then fail ordinarily. The
    operator's already-committed cancel must still own the outer node and run;
    the loop's custom exhaustion writer must not record a second verdict.
    """

    def _topology(harness: _DoorHarness) -> Any:
        async def _body(ctx: StepContext, _carry: object) -> object:
            harness.body_started.set()
            await harness.release_body.wait()
            raise RuntimeError("the body failed after the run was cancelled")

        return lambda: build(loop("spin", _body, max_iterations=3))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, harness, task = await _drive_operator_cancel(
            key="loop_failure_after_cancel",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
            observe=False,
        )
        harness.release_body.set()
        execution: Any = await asyncio.wait_for(task, timeout=15.0)

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        assert execution.outcome == "cancelled", execution
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_cancel_before_loop_deferral_exhaustion_keeps_the_ledger_cancelled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop's real third consuming claim can race its operator cancel.

    Two actual `RetryAfter` burns reach the default three-attempt bound. On
    the third body, cancel lands after the deferral row law but before the
    loop exhaust. No standalone failed-ledger pre-write may turn the later
    cancelled terminal into a false idempotent no-match.
    """
    from taskq.exceptions import RetryAfter
    from taskq.workflows.api._runner_loop import LoopOps

    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    name = f"cancel_loop_deferral_{new_uuid().hex[:8]}"
    third_started = asyncio.Event()
    release_third = asyncio.Event()
    calls = 0

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext, _carry: object) -> object:
            nonlocal calls
            calls += 1
            if calls == 3:
                third_started.set()
                await release_third.wait()
            raise RetryAfter(timedelta(0), consume_budget=True)

        return build(loop("counter", _body, max_iterations=3))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    node_id = await wf_conn.fetchval(
        f'SELECT id FROM "{wf_schema}".jobs '
        "WHERE (metadata->>'flow_id')::uuid = $1 AND step_key = 'counter'",
        flow_id,
    )
    assert node_id is not None
    real_exhaust = LoopOps._exhaust_loop
    cancel_committed = False

    async def _cancel_before_exhaust(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal cancel_committed
        cancel_committed = True
        await cancel_workflow_run(
            wf_pool,
            schema=wf_schema,
            flow_id=flow_id,
            reason="operator stop",
            principal="ops",
        )
        return await real_exhaust(self, *args, **kwargs)

    try:
        assert await runner.tick(flow_id)
        assert await runner.tick(flow_id)
        assert calls == 2
        monkeypatch.setattr(LoopOps, "_exhaust_loop", _cancel_before_exhaust)
        third_tick = asyncio.create_task(runner.tick(flow_id))
        await asyncio.wait_for(third_started.wait(), timeout=10.0)
        release_third.set()
        assert await asyncio.wait_for(third_tick, timeout=15.0)

        assert cancel_committed
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        history = await wf_conn.fetch(
            f"SELECT attempt::int AS attempt, status::text AS status "
            f'FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'counter' ORDER BY attempt",
            flow_id,
            node_id,
        )
        assert [(row["attempt"], row["status"]) for row in history] == [
            (1, "awaited"),
            (2, "awaited"),
            (3, "cancelled"),
        ]
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_cancel_committing_inside_the_loop_exhaust_read_still_owns_the_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The exhaust's root read must serialize with the cancel's root flip.

    A real node-row lock freezes the interleaving: cancel flips the root and
    queues on the node; exhaust then reads the root and queues behind it.
    Once the node lock releases, the cancel commits first. A stale plain
    root read would still let the exhaust record its body failure.
    """
    from taskq.workflows.api._sql_loop import LOOP_ERROR_BODY

    flow_id, node_id, holder, attempt = await _seed_claimed_node(
        wf_conn, wf_schema, step_key="counter"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"kind": "loop", "iteration": 0, "max_iterations": 3}),
    )
    claim = await _node(wf_conn, wf_schema, node_id)
    name = f"cancel_exhaust_race_{new_uuid().hex[:8]}"
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext, _carry: object) -> object:
            return {}

        return build(loop("counter", _body, max_iterations=3))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    blocker = await asyncpg.connect(module_pg_schema.pg_dsn)
    cancel_task: asyncio.Task[int] | None = None
    exhaust_task: asyncio.Task[Any] | None = None
    try:
        blocker_tx = blocker.transaction()
        await blocker_tx.start()
        assert (
            await blocker.fetchval(
                f'SELECT id FROM "{wf_schema}".jobs WHERE id = $1 FOR UPDATE', node_id
            )
            == node_id
        )
        blocker_xid = str(await blocker.fetchval("SELECT pg_current_xact_id()::xid::text"))

        cancel_task = asyncio.create_task(
            cancel_workflow_run(
                wf_pool,
                schema=wf_schema,
                flow_id=flow_id,
                reason="operator stop",
                principal="ops",
            )
        )
        deadline = asyncio.get_running_loop().time() + 10.0
        while True:
            queued = await wf_conn.fetchval(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'transactionid' "
                "AND NOT granted AND transactionid::text = $1",
                blocker_xid,
            )
            if queued:
                break
            if asyncio.get_running_loop().time() >= deadline:
                pytest.fail("the cancel never reached the held node after flipping the root")
            await asyncio.sleep(0.01)

        exhaust_task = asyncio.create_task(
            runner._exhaust_loop(  # pyright: ignore[reportPrivateUsage]  # Why: the loop terminal writer is the race's subject.
                flow_id,
                {"id": node_id, "step_key": "counter", "map_index": None},
                LOOP_ERROR_BODY,
                "the body failed as the operator cancel committed",
                worker_id=holder,
                attempt=attempt,
                claim_epoch=int(claim["claim_epoch"]),
            )
        )
        deadline = asyncio.get_running_loop().time() + 10.0
        while True:
            # The exhaust parks on a lock it cannot pass: its own root
            # arbitration lock (taken at transaction entry, so a fork
            # committed while it waits is visible) or the raced terminal
            # statement itself.
            parked = await wf_conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid <> pg_backend_pid() "
                "AND state = 'active' AND wait_event_type = 'Lock' "
                "AND (query LIKE '%WITH root_state AS MATERIALIZED%' "
                "OR query LIKE '%id = $1::uuid AND step_key = ''__flow__''%')"
            )
            if parked:
                break
            if asyncio.get_running_loop().time() >= deadline:
                pytest.fail("the loop exhaust never reached its raced terminal statement")
            await asyncio.sleep(0.01)

        # Cancel was the first node waiter, so its root flip and cooperative
        # node request commit before the exhaust's terminal write can run.
        await blocker_tx.commit()
        assert await asyncio.wait_for(cancel_task, timeout=15.0) == 1
        assert await asyncio.wait_for(exhaust_task, timeout=15.0) == "cancelled"
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    finally:
        tasks = [task for task in (cancel_task, exhaust_task) if task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await blocker.close()


async def test_the_loop_wall_batch_serializes_with_a_racing_operator_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The batch wall must not hold a node lock ahead of the cancel's root.

    The first real sweep read is paused at its return boundary. If it locked
    the node, the racing cancel demonstrably queues there after flipping the
    root; otherwise the cancel commits before the batch terminal. Either way
    the batch must then preserve the operator's verdict without deadlocking.
    """
    from taskq.workflows._sweep import reclaim_cancelled_claims, sweep_loop_budget
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(
        wf_conn, wf_schema, step_key="counter"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "budget_deadline = clock_timestamp() - interval '1 hour', "
        "lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
        json.dumps({"kind": "loop", "iteration": 3, "max_iterations": 3}),
    )
    wsql = render_workflow_sql(wf_schema)
    real_fetch = asyncpg.Connection.fetch
    cancel_task: asyncio.Task[int] | None = None

    async def _race_after_candidate_read(
        conn: asyncpg.Connection, sql: str, *args: Any, **kwargs: Any
    ) -> Any:
        nonlocal cancel_task
        rows = await real_fetch(conn, sql, *args, **kwargs)
        if "WITH loops AS (" not in sql:
            return rows
        sweep_xid = str(await conn.fetchval("SELECT pg_current_xact_id()::xid::text"))
        cancel_task = asyncio.create_task(
            cancel_workflow_run(
                wf_pool,
                schema=wf_schema,
                flow_id=flow_id,
                reason="operator stop",
                principal="ops",
            )
        )
        deadline = asyncio.get_running_loop().time() + 10.0
        while not cancel_task.done():
            queued = await wf_conn.fetchval(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'transactionid' "
                "AND NOT granted AND transactionid::text = $1",
                sweep_xid,
            )
            if queued:
                # The old shape holds the node and the cancel holds the root:
                # letting the batch continue exposes the root/node deadlock.
                break
            if asyncio.get_running_loop().time() >= deadline:
                pytest.fail("the racing cancel neither committed nor reached the held loop row")
            await asyncio.sleep(0.01)
        return rows

    monkeypatch.setattr(asyncpg.Connection, "fetch", _race_after_candidate_read)
    try:
        assert await sweep_loop_budget(wf_pool, wsql) == 0
        assert cancel_task is not None, "the probe never reached the sweep's candidate read"
        assert await asyncio.wait_for(cancel_task, timeout=15.0) == 1
        settled = await reclaim_cancelled_claims(
            wf_pool,
            wsql,
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        assert settled == 1
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    finally:
        if cancel_task is not None and not cancel_task.done():
            cancel_task.cancel()
        if cancel_task is not None:
            await asyncio.gather(cancel_task, return_exceptions=True)


async def test_the_loop_wall_sweep_leaves_a_cancelled_runs_loop_to_the_cancel_arm(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A loop orphaned at its wall on an already-cancelled run: the wall
    sweep must not terminal-fail it beside the operator's verdict, and the
    cancelled-claims arm must settle it through the engine's own cancelled
    terminal (node, ledger, lease, attempt record, escalation suppressed)."""
    from taskq.workflows._sweep import reclaim_cancelled_claims, sweep_loop_budget
    from taskq.workflows.engine import render_workflow_sql

    async def _body(ctx: StepContext, _carry: object) -> object:
        return {}

    name = f"cancel_loop_wall_{new_uuid().hex[:8]}"
    app = WorkflowApp()

    @app.workflow(name)
    def _flow() -> Promise[object]:
        return build(loop("counter", _body, max_iterations=3, on_exhausted="escalate"))

    compiled = app.get(name)
    runner = FlowRunner(compiled, wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    # The worker died mid-iteration at the wall: the loop row is claimed by a
    # worker that is gone, its budget long elapsed, its lease expired.
    holder = new_uuid()
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', locked_by_worker = $3, "
        "lock_expires_at = clock_timestamp() - interval '2 days', "
        "budget_deadline = clock_timestamp() - interval '1 hour', "
        "attempt = 1, claim_epoch = 1, metadata = metadata || $2::jsonb "
        "WHERE step_key = 'counter' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
        json.dumps({"iteration": 3, "max_iterations": 3, "kind": "loop"}),
        holder,
    )
    node_id = await wf_conn.fetchval(
        f"SELECT id FROM \"{wf_schema}\".jobs WHERE step_key = 'counter' "
        "AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node_id is not None
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )

    assert await sweep_loop_budget(wf_pool, runner.wsql) == 0, (
        "the wall sweep exhausted a loop whose run the operator already cancelled"
    )
    node = await _node(wf_conn, wf_schema, node_id)
    assert (node["status"], node["error_class"]) == ("running", None), dict(node)
    assert "iteration_state" not in _metadata(node), "the wall's named state landed"
    escalated = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_outbox WHERE join_job_id = $1', node_id
    )
    assert escalated == 0, "a cancelled run enqueued fresh work"

    settled = await reclaim_cancelled_claims(
        wf_pool,
        render_workflow_sql(wf_schema),
        cancellation_grace=timedelta(0),
        cleanup_grace=timedelta(0),
    )

    assert settled == 1
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    escalated = await wf_conn.fetchval(
        f'SELECT count(*) FROM "{wf_schema}".wf_outbox WHERE join_job_id = $1', node_id
    )
    assert escalated == 0, "the cancelled terminal enqueued the escalation policy's work"


async def test_a_forced_loop_cancel_settles_its_iteration_ledger(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The delivered cancel (phase 2's own ``task.cancel()``) on a loop whose
    body ignores the flag: the iteration claim is still live when the
    cancellation unwinds the body, and it must not survive the node's
    terminal — the shape most production loop cancels take."""
    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="loop_forced",
            make_topology=_loop_forced_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=True,
        )
        with pytest.raises(asyncio.CancelledError):
            await task

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_loop_clean_return_reports_the_committed_cancel_without_an_origin_stamp(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A loop can finish before the worker observes the operator request.

    Its execution label must come from the committed terminal rather than the
    body's ``Done`` or the still-NONE in-memory origin.
    """
    from taskq.workflows.api._loop import Done

    def _topology(harness: _DoorHarness) -> Any:
        async def _body(ctx: StepContext, _carry: object) -> object:
            harness.body_started.set()
            await harness.release_body.wait()
            return Done("finished")

        return lambda: build(loop("spin", _body, max_iterations=3))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, harness, task = await _drive_operator_cancel(
            key="loop_clean_return_unobserved",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
            observe=False,
        )
        harness.release_body.set()
        execution: Any = await asyncio.wait_for(task, timeout=15.0)

        assert execution.outcome == "cancelled", execution
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_forced_loop_cancel_during_iteration_terminal_leaves_no_live_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The forced cancel can land after the loop body returns but before its
    iteration ledger terminal is written. That is still the same live
    iteration claim: unwinding the outer node must not strand it running."""
    from taskq.workflows.api._loop import Done
    from taskq.workflows.api._runner_loop import LoopOps

    record_entered = asyncio.Event()
    release_record = asyncio.Event()
    original = LoopOps._record_iteration_terminal  # pyright: ignore[reportPrivateUsage]  # Why: pause the production seam at the exact cancellation boundary.

    async def _pause_record(self: object, *args: object, **kwargs: object) -> None:
        record_entered.set()
        await release_record.wait()
        await original(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(LoopOps, "_record_iteration_terminal", _pause_record)

    def _topology(harness: _DoorHarness) -> Any:
        async def _body(ctx: StepContext, _carry: object) -> object:
            harness.body_started.set()
            await ctx.wait_cancelled()
            return Done("finished")

        return lambda: build(loop("spin", _body, max_iterations=3))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="loop_forced_iteration_terminal",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
        )
        await asyncio.wait_for(record_entered.wait(), timeout=10.0)
        task.cancel()
        release_record.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        row = await _node(wf_conn, wf_schema, node_id)
        assert row["status"] == "cancelled", dict(row)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        release_record.set()
        seam.reset_app_registry_for_tests()


async def test_a_forced_loop_cancel_before_the_body_leaves_no_live_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The iteration claim exists before the driver reads the flow input and
    enters its body try/except. A phase-2 cancel at that await must settle the
    claim too; there is no body-frame cancellation to catch it."""
    from taskq.workflows.api._loop import Done

    input_entered = asyncio.Event()
    release_input = asyncio.Event()
    original = FlowRunner._flow_input  # pyright: ignore[reportPrivateUsage]  # Why: pause the production seam after the iteration claim and before the body.
    harnesses: list[_DoorHarness] = []

    async def _pause_input(self: object, *args: object, **kwargs: object) -> object:
        harnesses[-1].body_started.set()
        input_entered.set()
        await release_input.wait()
        return await original(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(FlowRunner, "_flow_input", _pause_input)

    def _topology(harness: _DoorHarness) -> Any:
        harnesses.append(harness)

        async def _body(ctx: StepContext, _carry: object) -> object:
            await ctx.wait_cancelled()
            return Done("finished")

        return lambda: build(loop("spin", _body, max_iterations=3))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="loop_forced_before_body",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
        )
        await asyncio.wait_for(input_entered.wait(), timeout=10.0)
        task.cancel()
        release_input.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        row = await _node(wf_conn, wf_schema, node_id)
        assert row["status"] == "cancelled", dict(row)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        release_input.set()
        seam.reset_app_registry_for_tests()


async def test_a_forced_loop_cancel_after_ledger_commit_leaves_no_live_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation can arrive after the iteration INSERT committed but
    before its caller received the LedgerClaim. The unwind must recover and
    fence that durable row rather than requiring a local claim object that
    the cancelled call never returned."""
    from taskq.workflows import ledger as ledger_mod
    from taskq.workflows.api._loop import Done

    claim_committed = asyncio.Event()
    release_claim = asyncio.Event()
    original = ledger_mod.claim_step_ledger
    harnesses: list[_DoorHarness] = []

    async def _pause_claim(*args: object, **kwargs: object) -> object:
        claim = await original(*args, **kwargs)  # type: ignore[arg-type]
        if str(kwargs["step_key"]).endswith(".iter0"):
            harnesses[-1].body_started.set()
            claim_committed.set()
            await release_claim.wait()
        return claim

    monkeypatch.setattr(ledger_mod, "claim_step_ledger", _pause_claim)

    def _topology(harness: _DoorHarness) -> Any:
        harnesses.append(harness)

        async def _body(ctx: StepContext, _carry: object) -> object:
            await ctx.wait_cancelled()
            return Done("finished")

        return lambda: build(loop("spin", _body, max_iterations=3))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="loop_forced_after_ledger_commit",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
        )
        await asyncio.wait_for(claim_committed.wait(), timeout=10.0)
        task.cancel()
        release_claim.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        row = await _node(wf_conn, wf_schema, node_id)
        assert row["status"] == "cancelled", dict(row)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        release_claim.set()
        seam.reset_app_registry_for_tests()


async def test_a_forced_substep_cancel_leaves_no_live_ledger_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A forced cancel inside ``ctx.substep`` bypasses its ``except
    Exception`` outcome writer. The outer node's operator terminal must not
    leave the substep's own claim running with no later writer."""

    def _topology(harness: _DoorHarness) -> Any:
        async def _body(ctx: StepContext) -> object:
            async def _work() -> object:
                harness.body_started.set()
                await ctx.wait_cancelled()
                await asyncio.Event().wait()
                return None

            return await ctx.substep("work", _work)

        return lambda: build(step(_body, key="solo"))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="substep_forced",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=True,
        )
        with pytest.raises(asyncio.CancelledError):
            await task

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_forced_loop_substep_cancel_leaves_no_live_ledger_claim(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Loop substeps use ``<job_id>.iterN/name`` rather than the plain
    ``<job_id>/name`` key. Cancellation must settle both that nested row and
    the driver-owned iteration row beside the outer node."""

    def _topology(harness: _DoorHarness) -> Any:
        async def _body(ctx: StepContext, _carry: object) -> object:
            async def _work() -> object:
                harness.body_started.set()
                await ctx.wait_cancelled()
                await asyncio.Event().wait()
                return None

            return await ctx.substep("work", _work)

        return lambda: build(loop("spin", _body, max_iterations=3))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="loop_substep_forced",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=True,
        )
        with pytest.raises(asyncio.CancelledError):
            await task

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_phase_two_forced_cancel_terminalises_the_node_cancelled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The same exit under a delivered cancel (the ladder's phase-2
    escalation cancels the attempt's task): the door still lands the
    cancelled terminal rather than letting the row strand under this
    worker's lock."""
    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, _harness, task = await _drive_operator_cancel(
            key="forced",
            make_topology=_waiting_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=True,
        )
        with pytest.raises(asyncio.CancelledError):
            await task
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_body_that_ignores_the_flag_cannot_land_succeeded_or_fork(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A body that returns a result on a cancelled run: the engine's terminal
    writes `cancelled` (no result, no fork), so the run's verdict stands and
    the fan-out the body's value would have forked never materialises."""
    seam.reset_app_registry_for_tests()

    try:
        flow_id, node_id, harness, task = await _drive_operator_cancel(
            key="ignoring",
            make_topology=_ignoring_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
        )
        # The operator cancel lands while the body parks; the body ignores it
        # and returns its page.
        harness.release_body.set()
        execution: Any = await asyncio.wait_for(task, timeout=15.0)
        # The worker's consumed-message label must echo the terminal it
        # actually committed, not the body's ignored success return.
        assert execution.outcome == "cancelled", execution

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        node = await _node(wf_conn, wf_schema, node_id)
        assert _decode_meta(node["result"] or {}) == {}, (
            f"a cancelled node must not publish the body's result: {node['result']!r}"
        )
        children = await wf_conn.fetchval(
            f"""SELECT count(*) FROM "{wf_schema}".jobs
                WHERE (metadata->>'flow_id')::uuid = $1 AND step_key LIKE '%%item%%'""",
            flow_id,
        )
        assert children == 0, f"the cancelled run forked {children} children"
        edges = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_edge WHERE flow_id = $1', flow_id
        )
        assert edges == 0, edges
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_failure_racing_cancel_reports_the_committed_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cancel can commit after the ladder's repend/cancel check but
    before its terminal finalize. The committed conversion, not the body's
    requested failure, must drive both the execution label and projection.
    """
    import taskq.workflows.api._runner_ladder as ladder_mod

    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "cancel_channel_failure_finalize_race")

    async def _body(ctx: StepContext) -> object:
        raise RuntimeError("body failed while the operator cancel raced the terminal")

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return build(step(_body, key="solo", max_attempts=1))

    real_finalize = ladder_mod.finalize_node  # pyright: ignore[reportPrivateImportUsage]  # Why: the race probe wraps the exact module-global finalize door it patches.
    cancel_committed = False

    async def _cancel_before_finalize(*args: Any, **kwargs: Any) -> Any:
        nonlocal cancel_committed
        if not cancel_committed:
            cancel_committed = True
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
            )
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(ladder_mod, "finalize_node", _cancel_before_finalize)
    try:
        flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        execution = await seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
        )

        assert cancel_committed, "the probe never reached the terminal race window"
        assert execution.outcome == "cancelled", execution
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        projected = await wf_conn.fetchrow(
            f"SELECT payload->>'outcome' AS outcome, "
            f"payload->>'error_class' AS error_class FROM \"{wf_schema}\".wf_node_stream "
            "WHERE node_id = $1 AND kind = 'wf.node.terminal'",
            node_id,
        )
        assert projected is not None
        assert (projected["outcome"], projected["error_class"]) == (
            "cancelled",
            "WorkflowCancelled",
        )
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_deferral_racing_cancel_reports_the_committed_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deferral's exhausted route must echo a late converted terminal too."""
    from taskq.exceptions import RetryAfter
    from taskq.workflows import engine

    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "cancel_channel_deferral_finalize_race")

    async def _body(ctx: StepContext) -> object:
        raise RetryAfter(timedelta(0), consume_budget=True)

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return build(step(_body, key="solo", max_attempts=1))

    real_finalize = engine.finalize_node
    cancel_committed = False

    async def _cancel_before_finalize(*args: Any, **kwargs: Any) -> Any:
        nonlocal cancel_committed
        if not cancel_committed:
            cancel_committed = True
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
            )
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(engine, "finalize_node", _cancel_before_finalize)
    try:
        flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        execution = await seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
        )

        assert cancel_committed, "the probe never reached the deferral's terminal race"
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        assert execution.outcome == "cancelled", execution
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_policy_deferral_racing_cancel_reports_the_committed_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The advertised-retry budget route shares the same committed echo law."""
    from taskq.workflows import engine
    from taskq.workflows.api._runner_defer import policy_retry_defer
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, holder, attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"wf_retry": {"non_consuming_count": 0, "non_consuming_limit": 1}}),
    )
    app = WorkflowApp()
    name = f"cancel_policy_deferral_{new_uuid().hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext) -> object:
            return {}

        return build(step(_body, key="run"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    claim_row = await _node(wf_conn, wf_schema, node_id)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        map_index=None,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
    )
    real_finalize = engine.finalize_node

    async def _cancel_before_finalize(*args: Any, **kwargs: Any) -> Any:
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(engine, "finalize_node", _cancel_before_finalize)
    outcome = await policy_retry_defer(
        wf_pool,
        runner.wsql,
        flow_id=flow_id,
        row={"id": node_id, "step_key": "run", "map_index": None},
        worker_id=holder,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
        ledger_id=ledger.ledger_id,
        ledger_claimed_at=ledger.claimed_at,
        exc=RuntimeError("the provider advertised one last free retry"),
        delay=timedelta(0),
        capture_policy=runner.compiled.capture,
        project_auto=runner._project_auto,  # pyright: ignore[reportPrivateUsage]  # Why: the real projection is part of the terminal route.
    )

    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    assert outcome == "cancelled"


async def test_a_deferral_whose_terminal_fence_closes_reports_fenced(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A peer can win the claim after the deferral row law but before its
    terminal CAS. That attempt wrote no failure and must not increment the
    worker's failed-consumption metric under a ``laddered`` echo.
    """
    from taskq.exceptions import RetryAfter
    from taskq.workflows import engine

    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "cancel_channel_deferral_terminal_fence")

    async def _body(ctx: StepContext) -> object:
        raise RetryAfter(timedelta(0), consume_budget=True)

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return build(step(_body, key="solo", max_attempts=1))

    real_finalize = engine.finalize_node

    async def _fence_finalize(*args: Any, **kwargs: Any) -> Any:
        # Run the real finalize with a superseded worker identity: the jobs CAS
        # declines exactly as it does when a peer takes the claim in this window.
        kwargs["worker_id"] = JobId(new_uuid())
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(engine, "finalize_node", _fence_finalize)
    try:
        _flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        execution = await seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
        )

        assert execution.outcome == "fenced", execution
        assert (await _node(wf_conn, wf_schema, node_id))["status"] == "running"
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_policy_deferral_whose_terminal_fence_closes_reports_fenced(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The advertised-retry terminal route has the same fence-loss echo law."""
    from taskq.workflows import engine
    from taskq.workflows.api._runner_defer import policy_retry_defer
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, holder, attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
        node_id,
        json.dumps({"wf_retry": {"non_consuming_count": 0, "non_consuming_limit": 1}}),
    )
    app = WorkflowApp()
    name = f"cancel_policy_deferral_fence_{new_uuid().hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext) -> object:
            return {}

        return build(step(_body, key="run"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    claim_row = await _node(wf_conn, wf_schema, node_id)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        map_index=None,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
    )
    real_finalize = engine.finalize_node

    async def _fence_finalize(*args: Any, **kwargs: Any) -> Any:
        kwargs["worker_id"] = JobId(new_uuid())
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(engine, "finalize_node", _fence_finalize)
    outcome = await policy_retry_defer(
        wf_pool,
        runner.wsql,
        flow_id=flow_id,
        row={"id": node_id, "step_key": "run", "map_index": None},
        worker_id=holder,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
        ledger_id=ledger.ledger_id,
        ledger_claimed_at=ledger.claimed_at,
        exc=RuntimeError("the provider advertised one last free retry"),
        delay=timedelta(0),
        capture_policy=runner.compiled.capture,
        project_auto=runner._project_auto,  # pyright: ignore[reportPrivateUsage]  # Why: the real projection is part of the terminal route.
    )

    assert outcome == "fenced"
    assert (await _node(wf_conn, wf_schema, node_id))["status"] == "running"


async def test_a_loop_cancel_deferral_whose_terminal_fence_closes_reports_fenced(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop's cancel-fenced deferral must not claim a cancelled write
    when a peer wins before the terminal CAS."""
    from taskq.exceptions import RetryAfter
    from taskq.workflows import engine
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, holder, attempt = await _seed_claimed_node(
        wf_conn, wf_schema, step_key="counter"
    )
    app = WorkflowApp()
    name = f"cancel_loop_deferral_fence_{new_uuid().hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext, _carry: object) -> object:
            return {}

        return build(loop("counter", _body, max_iterations=3))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    claim_row = await _node(wf_conn, wf_schema, node_id)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="counter",
        map_index=None,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
    )
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    real_finalize = engine.finalize_node

    async def _fence_finalize(*args: Any, **kwargs: Any) -> Any:
        kwargs["worker_id"] = JobId(new_uuid())
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(engine, "finalize_node", _fence_finalize)
    outcome = await runner._defer_loop_step(  # pyright: ignore[reportPrivateUsage]  # Why: the loop deferral's committed echo is the probe's subject.
        flow_id,
        {"id": node_id, "step_key": "counter", "map_index": None},
        attempt,
        ledger.ledger_id,
        RetryAfter(timedelta(0)),
        claim_epoch=int(claim_row["claim_epoch"]),
        ledger_claimed_at=ledger.claimed_at,
    )

    assert outcome == "fenced"
    assert (await _node(wf_conn, wf_schema, node_id))["status"] == "running"


async def test_a_loop_exhaustion_recovery_fence_is_not_reported_as_a_failure(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop exhaustion door can answer ``fenced`` when its cancelled-run
    recovery loses ownership. The deferral caller must propagate that answer,
    not turn it into a failed consumption under ``laddered``."""
    from taskq.exceptions import RetryAfter
    from taskq.workflows.api._runner_loop import LoopOps
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, holder, attempt = await _seed_claimed_node(
        wf_conn, wf_schema, step_key="counter"
    )
    await wf_conn.execute(f'UPDATE "{wf_schema}".jobs SET max_attempts = 1 WHERE id = $1', node_id)
    app = WorkflowApp()
    name = f"cancel_loop_exhaust_fence_{new_uuid().hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext, _carry: object) -> object:
            return {}

        return build(loop("counter", _body, max_iterations=3))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    claim_row = await _node(wf_conn, wf_schema, node_id)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="counter",
        map_index=None,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
    )
    exhaustion_called = False

    async def _fenced_exhaustion(self: Any, *args: Any, **kwargs: Any) -> str:
        nonlocal exhaustion_called
        exhaustion_called = True
        return "fenced"

    monkeypatch.setattr(LoopOps, "_exhaust_loop", _fenced_exhaustion)
    outcome = await runner._defer_loop_step(  # pyright: ignore[reportPrivateUsage]  # Why: the deferral's propagation of the exhaustion verdict is the probe's subject.
        flow_id,
        {"id": node_id, "step_key": "counter", "map_index": None},
        attempt,
        ledger.ledger_id,
        RetryAfter(timedelta(0), consume_budget=True),
        claim_epoch=int(claim_row["claim_epoch"]),
        ledger_claimed_at=ledger.claimed_at,
    )

    assert exhaustion_called, "the consuming deferral never reached its exhaustion door"
    assert outcome == "fenced"


async def test_a_deadline_cancel_whose_terminal_fence_closes_reports_fenced(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deadline's cancel route shares the deferral door: a peer winning
    before its terminal CAS means this attempt did not write `cancelled`."""
    from taskq.workflows import engine
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, holder, attempt = await _seed_claimed_node(wf_conn, wf_schema)
    app = WorkflowApp()
    name = f"cancel_deadline_fence_{new_uuid().hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext) -> object:
            return {}

        return build(step(_body, key="run"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    claim_row = await _node(wf_conn, wf_schema, node_id)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        map_index=None,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
    )
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    real_finalize = engine.finalize_node

    async def _fence_finalize(*args: Any, **kwargs: Any) -> Any:
        kwargs["worker_id"] = JobId(new_uuid())
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(engine, "finalize_node", _fence_finalize)
    outcome = await runner._deadline_disposition(  # pyright: ignore[reportPrivateUsage]  # Why: the deadline terminal's committed echo is the probe's subject.
        flow_id,
        {"id": node_id, "step_key": "run", "map_index": None},
        attempt,
        runner.compiled.nodes["run"],
        claim_epoch=int(claim_row["claim_epoch"]),
        ledger_id=ledger.ledger_id,
        ledger_claimed_at=ledger.claimed_at,
    )

    assert outcome == "fenced"
    assert (await _node(wf_conn, wf_schema, node_id))["status"] == "running"


async def test_an_exhausted_deadline_whose_terminal_fence_closes_reports_fenced(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exhausted deadline whose CAS declines is a fenced stale attempt,
    not a new `laddered` failure for the worker's consumption metrics."""
    import taskq.workflows.api._runner_ladder as ladder_mod
    from taskq.workflows.ledger import claim_step_ledger

    flow_id, node_id, holder, attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(f'UPDATE "{wf_schema}".jobs SET max_attempts = 1 WHERE id = $1', node_id)
    app = WorkflowApp()
    name = f"cancel_deadline_exhaust_fence_{new_uuid().hex[:8]}"

    @app.workflow(name)
    def _flow() -> Promise[object]:
        async def _body(ctx: StepContext) -> object:
            return {}

        return build(step(_body, key="run", max_attempts=1))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema, worker_id=holder)
    claim_row = await _node(wf_conn, wf_schema, node_id)
    ledger = await claim_step_ledger(
        wf_conn,
        runner.wsql,
        flow_id=flow_id,
        job_id=node_id,
        step_key="run",
        map_index=None,
        attempt=attempt,
        claim_epoch=int(claim_row["claim_epoch"]),
    )
    real_finalize = ladder_mod.finalize_node  # pyright: ignore[reportPrivateImportUsage]  # Why: the fence probe wraps the exact module-global finalize door it patches.

    async def _fence_finalize(*args: Any, **kwargs: Any) -> Any:
        kwargs["worker_id"] = JobId(new_uuid())
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(ladder_mod, "finalize_node", _fence_finalize)
    outcome = await runner._deadline_disposition(  # pyright: ignore[reportPrivateUsage]  # Why: the deadline terminal's fence echo is the probe's subject.
        flow_id,
        {
            "id": node_id,
            "step_key": "run",
            "map_index": None,
            "max_attempts": 1,
            "retry_kind": "transient",
        },
        attempt,
        runner.compiled.nodes["run"],
        claim_epoch=int(claim_row["claim_epoch"]),
        ledger_id=ledger.ledger_id,
        ledger_claimed_at=ledger.claimed_at,
    )

    assert outcome == "fenced"
    assert (await _node(wf_conn, wf_schema, node_id))["status"] == "running"


async def test_a_deadline_racing_cancel_reports_the_committed_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The exhausted deadline arm has the same race after its repend read:
    a cancel before the terminal CAS owns the label and terminal projection.
    """
    import taskq.workflows.api._runner_ladder as ladder_mod

    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "cancel_channel_deadline_finalize_race")

    async def _body(ctx: StepContext) -> object:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return build(
            step(
                _body,
                key="solo",
                max_attempts=1,
                start_to_close=timedelta(milliseconds=20),
            )
        )

    real_finalize = ladder_mod.finalize_node  # pyright: ignore[reportPrivateImportUsage]  # Why: the race probe wraps the exact module-global finalize door it patches.
    cancel_committed = False

    async def _cancel_before_finalize(*args: Any, **kwargs: Any) -> Any:
        nonlocal cancel_committed
        if not cancel_committed:
            cancel_committed = True
            await cancel_workflow_run(
                wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
            )
        return await real_finalize(*args, **kwargs)

    monkeypatch.setattr(ladder_mod, "finalize_node", _cancel_before_finalize)
    try:
        flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        execution = await seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(job.locked_by_worker),  # type: ignore[arg-type]
            job=job,
        )

        assert cancel_committed, "the probe never reached the deadline terminal race"
        assert execution.outcome == "cancelled", execution
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        projected = await wf_conn.fetchrow(
            f"SELECT payload->>'outcome' AS outcome, "
            f"payload->>'error_class' AS error_class FROM \"{wf_schema}\".wf_node_stream "
            "WHERE node_id = $1 AND kind = 'wf.node.terminal'",
            node_id,
        )
        assert projected is not None
        assert (projected["outcome"], projected["error_class"]) == (
            "cancelled",
            "WorkflowCancelled",
        )
    finally:
        seam.reset_app_registry_for_tests()


async def test_a_cancelled_clean_return_publishes_neither_cache_nor_success_projection(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The terminal conversion must govern success-only side effects too.

    A cached body that ignores the flag cannot leave its result for a later
    run, and the auto stream cannot contradict the cancelled jobs/ledger rows
    with a succeeded terminal projection.
    """

    def _topology(harness: _DoorHarness) -> Any:
        async def _body(ctx: StepContext) -> dict[str, int]:
            harness.body_started.set()
            await harness.release_body.wait()
            return {"answer": 42}

        return lambda: build(step(_body, key="solo", cache=True))

    seam.reset_app_registry_for_tests()
    try:
        flow_id, node_id, harness, task = await _drive_operator_cancel(
            key="ignoring_cached",
            make_topology=_topology,
            wf_conn=wf_conn,
            wf_schema=wf_schema,
            pool=wf_pool,
            forced=False,
            # Commit the cancel without giving the attempt an OPERATOR stamp:
            # the body can finish before the heartbeat observes the request.
            observe=False,
        )
        harness.release_body.set()
        execution: Any = await asyncio.wait_for(task, timeout=15.0)
        assert execution.outcome == "cancelled", execution

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        cached = await wf_conn.fetchval(
            f'SELECT count(*) FROM "{wf_schema}".wf_step_cache WHERE run_id = $1',
            flow_id,
        )
        assert cached == 0, "the cancelled body's result escaped into the cross-run cache"
        projections = await wf_conn.fetch(
            f"""SELECT payload->>'outcome' AS outcome FROM "{wf_schema}".wf_node_stream
                WHERE node_id = $1 AND class = 'auto' AND kind = 'wf.node.terminal'""",
            node_id,
        )
        assert [row["outcome"] for row in projections] == ["cancelled"], [
            dict(row) for row in projections
        ]
    finally:
        seam.reset_app_registry_for_tests()


# ── the ladder's phase 3 and the shutdown's RELEASING arm ───────────────


def _zero_grace_settings(module_pg_schema: Any, schema: str) -> WorkerSettings:
    return make_integration_settings(
        module_pg_schema.pg_dsn,
        SCHEMA_NAME=schema,
        CANCELLATION_GRACE_PERIOD="0",
        CLEANUP_GRACE_PERIOD="0",
    )


async def test_phase_three_settles_a_claim_cancelled_before_ledger_registration(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The dispatch claim precedes ``run_fleet_claimed_step``'s ledger
    claim. A phase-2 cancel can therefore arrive with no wf_step_ledger row
    yet; the unheld phase-3 recovery must still settle that workflow row,
    not refuse its only terminal writer forever."""
    from types import SimpleNamespace

    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    flow_id = await seed_flow(wf_conn, wf_schema)
    from tests._wf_fixtures import seed_running_claim

    node_id = await seed_running_claim(wf_conn, wf_schema, flow_id, step_key="run", claim_epoch=1)
    holder = (await _node(wf_conn, wf_schema, node_id))["locked_by_worker"]
    assert holder is not None
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )

    class _RowBackend:
        async def get(self, job_id: JobId) -> Any:
            row = await wf_conn.fetchrow(
                f'SELECT status::text AS status FROM "{wf_schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            return SimpleNamespace(status=row["status"])

        async def mark_abandoned(self, *_args: object, **_kwargs: object) -> bool:
            raise AssertionError("a workflow row must not use the generic abandoned writer")

        async def mark_cancelled(self, *_args: object, **_kwargs: object) -> bool:
            raise AssertionError("a workflow row must not use the generic cancelled writer")

    controller = make_cancel_controller(deps, holder, backend=_RowBackend())  # type: ignore[arg-type]
    async with wf_pool.acquire() as tick_conn:
        await controller.run_in_tx(tick_conn)
    await controller.run_post_tx()
    # The first tick escalates the unheld row; the second queues its
    # post-commit terminal write, exactly as the production ladder does.
    async with wf_pool.acquire() as tick_conn:
        await controller.run_in_tx(tick_conn)
    await controller.run_post_tx()

    row = await _node(wf_conn, wf_schema, node_id)
    assert row["status"] == "cancelled", dict(row)
    assert row["locked_by_worker"] is None
    assert row["lock_expires_at"] is None
    # The adopted claim is the node's terminal record, not a phantom left
    # 'running' beside it: the door took the ledger claim the runner would
    # have taken and settled it in the same fenced route.
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_holder_crash_during_operator_cancel_uses_the_workflow_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A holder can die after the operator's request commits but before its
    own terminal writer runs. The lease-expiry recovery must still settle the
    workflow node's ledger and terminal vocabulary, not route around them —
    and the generic reclaim must not write a workflow node's terminal at all:
    the node belongs to the workflow estate's own cancelled-claim arm, which
    routes it through the engine's operator-cancel door.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    # The holder never observes the request. Its expired lease becomes
    # reclaimable after the cancel protocol's grace ladder has elapsed.
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET lock_expires_at = clock_timestamp() - interval '2 days' "
        "WHERE id = $1",
        node_id,
    )

    # The generic reclaim passes the row BY: a workflow node's terminal is the
    # engine's, not a plain job-row write around its ledger.
    assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) == 0
    node = await _node(wf_conn, wf_schema, node_id)
    assert (node["status"], node["error_class"]) == ("running", None), dict(node)

    settled = await reclaim_cancelled_claims(
        wf_pool,
        render_workflow_sql(wf_schema),
        cancellation_grace=timedelta(0),
        cleanup_grace=timedelta(0),
    )

    assert settled == 1
    node = await _node(wf_conn, wf_schema, node_id)
    ledger_status = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'run'",
        flow_id,
        node_id,
    )
    assert (node["error_class"], ledger_status) == ("WorkflowCancelled", "cancelled")

    # A second pass is not a second write: the row is terminal, so the arm's
    # read finds nothing and the estate stands.
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 0
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_pre_column_cancel_record_reaches_workflow_crash_recovery(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """A rolling upgrade can inherit the old writer's durable cancel shape.

    Before the real column was stamped, ``cancel_workflow_run`` left a running
    node with only ``metadata.cancel_phase``. Recovery must not treat that
    operator request as an ordinary crash and re-pend it past the cancelled
    root; the workflow terminal owns it just as it owns a new-shape request.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "error_class = 'WorkflowCancelled', error_message = 'operator stop', "
        "finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    # This is the old writer's actual durable shape: the metadata fence is
    # present, but the column the new poll/recovery reads was never stamped.
    legacy = await _node(wf_conn, wf_schema, node_id)
    assert legacy["cancel_phase"] == 0 and legacy["cancel_requested_at"] is None

    assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) == 0
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 1
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_pre_column_cancel_record_with_a_live_lease_reaches_workflow_recovery(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The legacy hand-off covers the stale-heartbeat arm independently.

    A live lease keeps this row out of the lease-expiry arm, so this probe
    cannot pass through the other legacy pin's predicate.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "error_class = 'WorkflowCancelled', error_message = 'operator stop', "
        "finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "lock_expires_at = clock_timestamp() + interval '1 hour', "
        "heartbeat_timeout = interval '1 second', "
        "last_heartbeat_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    legacy = await _node(wf_conn, wf_schema, node_id)
    assert legacy["cancel_phase"] == 0 and legacy["cancel_requested_at"] is None

    assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) == 0
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 1
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_heartbeat_isolation_of_an_unheld_cancelled_node_uses_the_workflow_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Heartbeat loss can strand a claimed row after its body deregistered.

    That unheld row is outside every registry exclusion in ``isolate_self``.
    Its operator terminal still belongs to the workflow engine: a generic
    job-row cancel would leave the claim's ledger running beside it.
    """
    from taskq.worker.heartbeat import isolate_self
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    assert deps.active_jobs.held_claims() == []
    assert deps.active_jobs.queued_claims() == []
    # The departed holder's lease has reached the recovery deadline; the
    # workflow arm can settle it immediately after the isolate hand-off.
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )

    shutdown = asyncio.Event()
    await isolate_self(deps, holder, shutdown)

    assert shutdown.is_set()
    # The generic isolate writer must pass the node by, exactly as the
    # leader's generic reclaim does. The workflow recovery arm owns the
    # engine terminal rather than leaving a generic job-row verdict behind.
    isolated = await _node(wf_conn, wf_schema, node_id)
    assert (isolated["status"], isolated["error_class"]) == ("running", None), dict(isolated)
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 1
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_heartbeat_isolation_of_a_pre_column_cancel_record_uses_the_workflow_terminal(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Isolate's hand-off must read the metadata carrier, not the column alone.

    The sibling pin above seeds through ``cancel_workflow_run``, which stamps
    BOTH carriers, so its node is already excluded from the generic isolate
    writer by the ``cancel_phase = 0`` leg. The rolling-upgrade shape needs its
    own pin: ``metadata.cancel_phase`` present, the column never stamped.
    Without the selection guard's metadata leg the isolate writer terminalises
    that node generically, stranding its ``wf_step_ledger`` row running beside
    a settled job — the same defect the generic reclaim's dual-carrier
    exclusion closes, on the isolate seam.
    """
    from taskq.worker.heartbeat import isolate_self
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'cancelled', "
        "error_class = 'WorkflowCancelled', error_message = 'operator stop', "
        "finished_at = clock_timestamp() WHERE id = $1",
        flow_id,
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET metadata = metadata || $2::jsonb, '
        "lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
        json.dumps({"cancel_phase": "cooperative"}),
    )
    # The old writer's actual durable shape: the metadata fence is present, the
    # column the new poll/recovery reads was never stamped.
    legacy = await _node(wf_conn, wf_schema, node_id)
    assert legacy["cancel_phase"] == 0 and legacy["cancel_requested_at"] is None
    assert deps.active_jobs.held_claims() == []
    assert deps.active_jobs.queued_claims() == []

    shutdown = asyncio.Event()
    await isolate_self(deps, holder, shutdown)

    assert shutdown.is_set()
    # The generic isolate writer must pass the metadata-marked node by exactly
    # as it passes a column-marked one; the workflow recovery arm owns the
    # engine terminal rather than a generic job-row verdict.
    isolated = await _node(wf_conn, wf_schema, node_id)
    assert (isolated["status"], isolated["error_class"]) == ("running", None), dict(isolated)
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 1
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_cancel_free_workflow_node_keeps_generic_crash_recovery(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The ownership hand-off is conditional on a cancel mark, not on being
    a workflow node: an ordinary expired claim keeps its generic retry path.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    _flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )

    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 0
    )
    assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) == 1
    row = await _node(wf_conn, wf_schema, node_id)
    assert row["status"] == "pending", dict(row)
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None


async def test_heartbeat_isolation_keeps_a_cancel_free_workflow_node_on_generic_retry(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Isolate's selection guard must not strand an ordinary workflow crash."""
    from taskq.worker.heartbeat import isolate_self

    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    _flow_id, node_id, holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET started_at = COALESCE(started_at, clock_timestamp()), '
        "lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )

    await isolate_self(deps, holder, asyncio.Event())

    row = await _node(wf_conn, wf_schema, node_id)
    assert row["status"] == "pending", dict(row)
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None


async def test_heartbeat_isolation_keeps_vanilla_flow_id_metadata_on_the_generic_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The isolate hand-off keys on a real non-root node shape, not metadata alone.

    Even a vanilla row carrying both ``flow_id`` and a free-form
    ``cancel_phase`` metadata key stays on the generic writer.
    """
    from taskq.worker.heartbeat import isolate_self

    settings = make_integration_settings(module_pg_schema.pg_dsn, SCHEMA_NAME=wf_schema)
    deps = _worker_deps(settings, wf_pool)
    job_id = JobId(new_uuid())
    holder = new_uuid()
    flow_marker = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs ('
        "id, actor, queue, payload, metadata, fairness_key, max_attempts, retry_kind, status, "
        "attempt, started_at, locked_by_worker, lock_expires_at, cancel_phase, "
        "cancel_requested_at) VALUES ("
        "$1, 'vanilla', 'default', '{}'::jsonb, $3::jsonb, $4, 3, 'transient', "
        "'running', 1, clock_timestamp(), $2, "
        "clock_timestamp() - interval '2 days', 1, clock_timestamp())",
        job_id,
        holder,
        json.dumps({"flow_id": str(flow_marker), "cancel_phase": "cooperative"}),
        str(flow_marker),
    )

    await isolate_self(deps, holder, asyncio.Event())

    row = await _node(wf_conn, wf_schema, job_id)
    assert row["status"] == "cancelled", dict(row)
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None


async def test_a_vanilla_job_with_flow_id_metadata_keeps_generic_cancel_recovery(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """Vanilla metadata is free-form: neither a ``flow_id`` key nor a
    user-owned ``cancel_phase`` key makes the row a workflow node. If its
    holder dies after the operator request, the workflow arm must pass it by
    and the generic reclaim must still settle it; otherwise the ownership
    split strands a public vanilla-job shape.
    """
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    job_id = new_uuid()
    holder = new_uuid()
    flow_marker = new_uuid()
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".workers (id, hostname, pid, queues) '
        "VALUES ($1, 'vanilla-flow-metadata', 1, ARRAY['default'])",
        holder,
    )
    await wf_conn.execute(
        f'INSERT INTO "{wf_schema}".jobs ('
        "id, actor, queue, payload, metadata, fairness_key, max_attempts, retry_kind, status, "
        "attempt, scheduled_at, started_at, last_heartbeat_at, locked_by_worker, "
        "lock_expires_at, cancel_phase, cancel_requested_at"
        ") VALUES ("
        "$1, 'vanilla', 'default', '{}'::jsonb, $3::jsonb, $4, 1, 'transient', "
        "'running', 1, clock_timestamp(), clock_timestamp(), clock_timestamp(), $2, "
        "clock_timestamp() - interval '2 days', 1, clock_timestamp() - interval '2 days'"
        ")",
        job_id,
        holder,
        json.dumps({"flow_id": str(flow_marker), "cancel_phase": "cooperative"}),
        str(flow_marker),
    )

    # No step_key means this is not a workflow node: the workflow estate has
    # no terminal to write for it.
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 0
    )
    assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) == 1
    row = await _node(wf_conn, wf_schema, job_id)
    assert row["status"] == "cancelled", dict(row)
    assert row["locked_by_worker"] is None and row["lock_expires_at"] is None


async def test_a_silent_holder_with_a_live_lease_uses_the_workflow_cancel_recovery(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The recovery hand-off covers heartbeat death before lease expiry too."""
    from taskq.backend._sweeps import sweep_expired_locks
    from taskq.workflows._sweep import reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET '
        "lock_expires_at = clock_timestamp() + interval '1 hour', "
        "heartbeat_timeout = interval '1 second', "
        "last_heartbeat_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )

    assert await sweep_expired_locks(wf_conn, timedelta(0), timedelta(0), schema=wf_schema) == 0
    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            render_workflow_sql(wf_schema),
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 1
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_phantom_fence_before_crash_recovery_does_not_steal_the_cancelled_ledger(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
) -> None:
    """The leader runs phantom reap immediately before cancelled-claim recovery.

    On an expired claim whose root is already cancelled, that reap can fence
    the current ledger first. Recovery must still write the claim's cancelled
    terminal; treating the fenced row as an idempotent terminal would leave
    the jobs row and ledger permanently disagreeing.
    """
    from taskq.workflows._sweep import reap_phantom_ledger, reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )
    wsql = render_workflow_sql(wf_schema)

    assert await reap_phantom_ledger(wf_pool, wsql) == 1
    fenced = await wf_conn.fetchval(
        f'SELECT status::text FROM "{wf_schema}".wf_step_ledger '
        "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'run'",
        flow_id,
        node_id,
    )
    assert fenced == "fenced"

    assert (
        await reclaim_cancelled_claims(
            wf_pool,
            wsql,
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        == 1
    )
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_a_phantom_fence_racing_recovery_cannot_steal_the_cancelled_ledger(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reaper can interleave after recovery's claim read, not only before it.

    A fenced no-match is not an idempotent cancelled terminal: the transaction
    must roll back so the next recovery pass can adopt and settle the claim,
    rather than committing a cancelled jobs row beside a fenced ledger row.
    """
    from taskq.workflows._sweep import reap_phantom_ledger, reclaim_cancelled_claims
    from taskq.workflows.engine import render_workflow_sql

    flow_id, node_id, _holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs '
        "SET lock_expires_at = clock_timestamp() - interval '2 days' WHERE id = $1",
        node_id,
    )
    wsql = render_workflow_sql(wf_schema)
    real_nested_fence = seam._fence_operator_cancelled_nested_claims  # pyright: ignore[reportPrivateUsage]  # Why: this is the recovery read→terminal window the race probe occupies.
    reaped = False

    async def _reap_between_read_and_terminal(*args: Any, **kwargs: Any) -> None:
        nonlocal reaped
        if not reaped:
            assert await reap_phantom_ledger(wf_pool, wsql) == 1
            reaped = True
        await real_nested_fence(*args, **kwargs)

    monkeypatch.setattr(
        seam,
        "_fence_operator_cancelled_nested_claims",
        _reap_between_read_and_terminal,
    )
    try:
        # The per-candidate fence handler rolls the raced write back and
        # returns without settling it. The next pass is therefore mandatory,
        # not an exception-handler detail: drive it explicitly and let any
        # unexpected escape fail this test.
        await reclaim_cancelled_claims(
            wf_pool,
            wsql,
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )
        await reclaim_cancelled_claims(
            wf_pool,
            wsql,
            cancellation_grace=timedelta(0),
            cleanup_grace=timedelta(0),
        )

        assert reaped, "the probe never interleaved the phantom reaper"
        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    finally:
        # Keep an honest failure from leaving a cancelled row with a fenced
        # ledger unexamined in the test output.
        row = await _node(wf_conn, wf_schema, node_id)
        ledger = await wf_conn.fetchval(
            f'SELECT status::text FROM "{wf_schema}".wf_step_ledger '
            "WHERE flow_id = $1 AND job_id = $2 AND step_key = 'run'",
            flow_id,
            node_id,
        )
        assert (row["status"], ledger) == ("cancelled", "cancelled"), (dict(row), ledger)


async def test_the_ladder_phase_three_skill_writes_the_workflow_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A worker-held node whose body ignored the cancel past both graces: the
    ladder's post-transaction write is the workflow engine's cancelled
    terminal — not the generic `abandoned` that would settle the job row
    around its step ledger."""
    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )

    ctx: JobContext[_Payload] = JobContext(
        job_id=node_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=holder,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: the ladder never sub-enqueues.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=node_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    stuck = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    # The registration a workflow attempt carries (``_dispatch_flow_job``
    # sets it): the ladder's terminal write routes on this fact, not on a
    # database round trip inside the cancel window.
    entry = await deps.active_jobs.register(node_id, stuck, ctx, workflow_claim=True)
    entry.cancel_phase = CancelPhase.FORCED
    entry.cancel_observed_at = asyncio.get_running_loop().time() - 5.0

    controller = make_cancel_controller(deps, holder, backend=None)  # type: ignore[arg-type]
    async with wf_pool.acquire() as tick_conn:
        await controller.run_in_tx(tick_conn)
    await controller.run_post_tx()

    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
    assert deps.active_jobs.get(node_id) is None, "the settled claim's entry must be dropped"
    with pytest.raises(asyncio.CancelledError):
        await stuck


async def test_phase_three_settles_loop_iterations_when_the_body_swallows_the_forced_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """Phase 3 owns cleanup when phase 2 did not unwind the body.

    A loop body can swallow the delivered ``CancelledError`` and keep running.
    The shared terminal writer must then settle the driver-owned iteration
    itself; the loop's local cancellation arms never execute on this path.
    """
    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    seam.reset_app_registry_for_tests()
    app = WorkflowApp()
    harness = _DoorHarness(app, "cancel_channel_loop_phase_three_swallowed")
    cancel_swallowed = asyncio.Event()

    async def _body(ctx: StepContext, _carry: object) -> object:
        harness.body_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancel_swallowed.set()
        # The phase-2 delivery has been absorbed. No loop unwind arm runs,
        # and deliver_first_cancel will not deliver a second cancel at phase 3.
        await asyncio.Event().wait()
        return {}

    @app.workflow(harness.name)
    def _flow() -> Promise[object]:
        return build(loop("spin", _body, max_iterations=3))

    task: asyncio.Task[object] | None = None
    try:
        flow_id, node_id, job = await _dispatch_one(wf_conn, wf_schema, harness, wf_pool)
        holder = JobId(job.locked_by_worker)  # type: ignore[arg-type]
        ctx, _probe = _ctx_with_probe(node_id, holder)
        task = asyncio.create_task(
            seam.execute_flow_job(
                pool=wf_pool,
                schema=wf_schema,
                worker_id=holder,
                job=job,
                cancel_state=ctx,
            )
        )
        entry = await deps.active_jobs.register(node_id, task, ctx, workflow_claim=True)
        entry.cancel_phase = CancelPhase.FORCED
        entry.cancel_origin = CancelOrigin.OPERATOR
        entry.cancel_observed_at = asyncio.get_running_loop().time() - 5.0
        await asyncio.wait_for(harness.body_started.wait(), timeout=10.0)
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: mirror the controller's origin stamp before phase-2 delivery.
        ctx.cancel_event.set()

        task.cancel()
        await asyncio.wait_for(cancel_swallowed.wait(), timeout=10.0)
        controller = make_cancel_controller(deps, holder, backend=None)  # type: ignore[arg-type]
        async with wf_pool.acquire() as tick_conn:
            await controller.run_in_tx(tick_conn)
        await controller.run_post_tx()

        await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)
        live = await wf_conn.fetch(
            f"""SELECT step_key, status::text AS status FROM "{wf_schema}".wf_step_ledger
                WHERE flow_id = $1 AND job_id = $2
                  AND status IN ('running', 'awaited', 'crashed')""",
            flow_id,
            node_id,
        )
        assert live == [], [dict(item) for item in live]
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        seam.reset_app_registry_for_tests()


async def test_the_shutdown_releasing_arm_writes_the_workflow_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """A node still registered when the shutdown reaches RELEASING under an
    operator cancel: the orchestrator writes the operator's own verdict —
    here, the workflow engine's cancelled terminal with the ledger, the
    reservation and the lease settled together."""
    from unittest.mock import MagicMock

    from taskq.worker.shutdown import orchestrate_shutdown

    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    deps.heartbeat_pool = MagicMock()
    deps.worker_pool = MagicMock()
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(
        wf_conn, wf_schema, reservation_from=2
    )
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )

    ctx: JobContext[_Payload] = JobContext(
        job_id=node_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=holder,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: the shutdown never sub-enqueues.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=node_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    from taskq.worker.cancel import ActiveJobRegistry

    deps.active_jobs = ActiveJobRegistry()
    stubborn = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    entry = await deps.active_jobs.register(node_id, stubborn, ctx, workflow_claim=True)
    entry.cancel_phase = CancelPhase.FORCED
    entry.cancel_origin = CancelOrigin.OPERATOR
    ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: mirror the orchestrator's paired origin stamp.

    try:
        rc = await orchestrate_shutdown(
            deps, settings, holder, asyncio.Event(), None, backend=MagicMock()
        )
    finally:
        stubborn.cancel()
        await asyncio.gather(stubborn, return_exceptions=True)

    assert rc == 0
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_shutdown_releasing_noop_writes_the_workflow_verdict(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An operator cancel landing after FORCING's probe makes RELEASING's
    interrupt write no-op. That fallback is still an operator terminal for a
    workflow node: it must not bypass the ledger with generic mark_cancelled.
    """
    from taskq.backend.clock import SystemClock
    from taskq.backend.postgres import PostgresBackend
    from taskq.worker.cancel import ActiveJobRegistry
    from taskq.worker.shutdown import orchestrate_shutdown

    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(
        wf_conn, wf_schema, reservation_from=2
    )
    await wf_conn.execute(
        f'UPDATE "{wf_schema}".jobs SET started_at = COALESCE(started_at, created_at) '
        "WHERE id = $1",
        node_id,
    )
    ctx: JobContext[_Payload] = JobContext(
        job_id=node_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=holder,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: the shutdown never sub-enqueues.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=node_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    deps.active_jobs = ActiveJobRegistry()
    stubborn = asyncio.get_running_loop().create_task(asyncio.sleep(3600))
    entry = await deps.active_jobs.register(node_id, stubborn, ctx, workflow_claim=True)
    entry.cancel_phase = CancelPhase.COOPERATIVE
    entry.cancel_origin = CancelOrigin.SHUTDOWN
    ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: mirror the shutdown CANCELLING stamp.

    backend = PostgresBackend(deps, SystemClock(), timedelta(0), timedelta(0))
    probe_returned = asyncio.Event()
    finish_probe = asyncio.Event()
    real_probe = backend.write_cancel_escalation

    async def _probe(*args: Any, **kwargs: Any) -> bool:
        escalated = await real_probe(*args, **kwargs)
        probe_returned.set()
        await finish_probe.wait()
        return escalated

    monkeypatch.setattr(backend, "write_cancel_escalation", _probe)
    orchestrator = asyncio.get_running_loop().create_task(
        orchestrate_shutdown(deps, settings, holder, asyncio.Event(), None, backend=backend)
    )
    try:
        # The real probe sees no operator request. The cancel commits after
        # that answer but before RELEASING, so mark_interrupted hits its
        # cancel_phase fence with the entry still stamped SHUTDOWN.
        await asyncio.wait_for(probe_returned.wait(), timeout=10.0)
        await cancel_workflow_run(
            wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
        )
        finish_probe.set()
        rc = await asyncio.wait_for(orchestrator, timeout=10.0)
    finally:
        finish_probe.set()
        orchestrator.cancel()
        stubborn.cancel()
        await asyncio.gather(orchestrator, stubborn, return_exceptions=True)

    assert rc == 0
    await _assert_cancelled_node(wf_conn, wf_schema, node_id, flow_id)


async def test_shutdown_forcing_delivers_operator_metadata_with_the_cancel(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """The shutdown forcing probe can win before the heartbeat poll. Its
    operator takeover must not cancel the body with NULL metadata while the
    committed row already carries the operator's record."""
    from unittest.mock import AsyncMock, MagicMock

    from taskq.worker.shutdown import orchestrate_shutdown

    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    deps.heartbeat_pool = MagicMock()
    deps.worker_pool = MagicMock()
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    ctx: JobContext[_Payload] = JobContext(
        job_id=node_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=holder,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: no sub-enqueue happens in this body.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=node_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    observed: list[tuple[CancelOrigin, str | None, str | None]] = []

    async def _body() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            observed.append((ctx.cancel_origin, ctx.cancel_reason, ctx.cancel_principal))
            raise

    stubborn = asyncio.get_running_loop().create_task(_body())
    entry = await deps.active_jobs.register(node_id, stubborn, ctx, workflow_claim=True)
    entry.cancel_phase = CancelPhase.COOPERATIVE
    entry.cancel_origin = CancelOrigin.SHUTDOWN
    entry.cancel_observed_at = asyncio.get_running_loop().time()
    ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: mirror the shutdown CANCELLING stamp.
    ctx.cancel_event.set()
    backend = MagicMock()
    backend.write_cancel_escalation = AsyncMock(return_value=True)
    try:
        rc = await orchestrate_shutdown(
            deps, settings, holder, asyncio.Event(), None, backend=backend
        )
        await asyncio.gather(stubborn, return_exceptions=True)
    finally:
        stubborn.cancel()
        await asyncio.gather(stubborn, return_exceptions=True)

    assert rc == 0
    assert observed == [(CancelOrigin.OPERATOR, "operator stop", "ops")], observed


async def test_shutdown_forcing_completes_the_operator_delivery_if_hydration_is_cancelled(
    wf_conn: asyncpg.Connection,
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_schema: Any,
) -> None:
    """An external shutdown-task cancellation can land during the metadata
    read. The escalation has already proven the operator request: the bounded
    read must finish or degrade without cancelling the orchestrator before its
    origin stamp and first forced delivery."""
    from unittest.mock import AsyncMock, MagicMock

    from taskq.worker.shutdown import orchestrate_shutdown

    settings = _zero_grace_settings(module_pg_schema, wf_schema)
    deps = _worker_deps(settings, wf_pool)
    deps.heartbeat_pool = MagicMock()
    deps.worker_pool = MagicMock()
    flow_id, node_id, holder, _attempt = await _seed_claimed_node(wf_conn, wf_schema)
    await cancel_workflow_run(
        wf_pool, schema=wf_schema, flow_id=flow_id, reason="operator stop", principal="ops"
    )
    ctx: JobContext[_Payload] = JobContext(
        job_id=node_id,
        actor="wf",
        queue="default",
        attempt=1,
        claim_epoch=0,
        worker_id=holder,
        payload=_Payload(),
        jobs=None,  # type: ignore[arg-type]  # Why: no sub-enqueue happens in this body.
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=node_id,
            actor="wf",
            queue="default",
            attempt=1,
            identity_key=None,
            trace_id="",
        ),
    )
    observed: list[tuple[CancelOrigin, str | None, str | None]] = []

    async def _body() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            observed.append((ctx.cancel_origin, ctx.cancel_reason, ctx.cancel_principal))
            raise

    stubborn = asyncio.get_running_loop().create_task(_body())
    entry = await deps.active_jobs.register(node_id, stubborn, ctx, workflow_claim=True)
    entry.cancel_phase = CancelPhase.COOPERATIVE
    entry.cancel_origin = CancelOrigin.SHUTDOWN
    entry.cancel_observed_at = asyncio.get_running_loop().time()
    ctx._set_cancel_origin(CancelOrigin.SHUTDOWN)  # pyright: ignore[reportPrivateUsage]  # Why: mirror the shutdown CANCELLING stamp.
    ctx.cancel_event.set()

    hydration_started = asyncio.Event()
    release_hydration = asyncio.Event()
    real_pool = deps.dispatcher_pool

    class _Conn:
        def __init__(self, conn: asyncpg.Connection) -> None:
            self._conn = conn

        def __getattr__(self, name: str) -> Any:
            return getattr(self._conn, name)

        async def fetchrow(self, sql: str, *args: Any, **kwargs: Any) -> object:
            if "cancel_reason" in sql and "cancel_phase" not in sql:
                hydration_started.set()
                await release_hydration.wait()
            return await self._conn.fetchrow(sql, *args, **kwargs)

    class _Acquire:
        def __init__(self, acquire: Any) -> None:
            self._acquire = acquire

        async def __aenter__(self) -> _Conn:
            return _Conn(await self._acquire.__aenter__())

        async def __aexit__(self, *args: object) -> object:
            return await self._acquire.__aexit__(*args)

    class _Pool:
        def acquire(self, *args: object, **kwargs: object) -> _Acquire:
            return _Acquire(real_pool.acquire(*args, **kwargs))

    deps.dispatcher_pool = _Pool()  # type: ignore[assignment]  # Why: the proxy pauses only the production single-row record read.
    backend = MagicMock()
    backend.write_cancel_escalation = AsyncMock(return_value=True)
    orchestrator = asyncio.get_running_loop().create_task(
        orchestrate_shutdown(deps, settings, holder, asyncio.Event(), None, backend=backend)
    )
    try:
        await asyncio.wait_for(hydration_started.wait(), timeout=10.0)
        orchestrator.cancel()
        release_hydration.set()
        outcome = await asyncio.wait_for(
            asyncio.gather(orchestrator, return_exceptions=True), timeout=10.0
        )
    finally:
        release_hydration.set()
        orchestrator.cancel()
        stubborn.cancel()
        await asyncio.gather(orchestrator, stubborn, return_exceptions=True)

    assert outcome == [0], outcome
    assert observed == [(CancelOrigin.OPERATOR, "operator stop", "ops")], observed


async def test_the_dispatch_declares_its_attempt_a_workflow_claim() -> None:
    """The producer's own pin: the dispatch intercept registers the attempt
    with ``workflow_claim`` set, which is the zero-I/O fact the cancel
    ladder's terminal write and the shutdown's RELEASING arm route on. A
    regression here would silently send workflow rows back to the generic
    writers — the defect this ticket exists to close — so it is pinned at
    the registration itself."""
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from taskq.backend._protocol import JobRow
    from taskq.worker import run as worker_run
    from taskq.worker.cancel import ActiveJobRegistry
    from taskq.worker.deps import ReloadGate
    from taskq.worker.shutdown import ShutdownPhase

    registry = ActiveJobRegistry()
    seen: dict[str, bool] = {}
    flow_id = str(new_uuid())
    job = JobRow(
        id=JobId(new_uuid()),
        actor="wf",
        queue="default",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=datetime.now(tz=UTC),
        scheduled_at=datetime.now(tz=UTC),
        metadata={"flow_id": flow_id},
    )

    async def _door(**kwargs: Any) -> seam.FlowExecution:
        classify = kwargs.get("on_node_classification")
        assert classify is not None
        classify(True)
        entry = registry.get(JobId(job.id))
        assert entry is not None, "the attempt was not registered before the door ran"
        seen["workflow_claim"] = entry.workflow_claim
        seen["operator_record_claim"] = entry.operator_record_claim
        return seam.FlowExecution(
            outcome="succeeded", step_key="solo", workflow_name="w", flow_id=flow_id
        )

    deps = SimpleNamespace(
        active_jobs=registry,
        dispatcher_pool=object(),
        reload_gate=ReloadGate(),
        settings=SimpleNamespace(
            schema_name="wf_schema",
            default_start_to_close=None,
            dispatcher_command_timeout=5.0,
        ),
        producer_stop_event=asyncio.Event(),
        shutdown_phase=ShutdownPhase.NONE,
    )
    outcome = await worker_run._dispatch_flow_job(  # pyright: ignore[reportPrivateUsage]  # Why: the dispatch intercept is the producer under test.
        deps=deps,  # type: ignore[arg-type]
        backend=AsyncMock(),  # the attempt is never cancelled here: no release write is reached
        job=job,
        worker_id=new_uuid(),
        enqueuer=Any,
        flow_seam=SimpleNamespace(execute_flow_job=_door),
    )

    assert outcome == "succeeded"
    assert seen == {"workflow_claim": True, "operator_record_claim": True}, seen

"""Workflow definitions and scenario support tables for the workflow recovery
system scenarios.

One module is imported by both the test process and the worker subprocesses
(:mod:`tests.system_e2e._wf_recovery_entry`) so the compiled workflow graph,
workflow actor names, queue placement, and scenario support tables cannot drift
between the producer and the executing workers.

These scenarios cover the assembled multi-process composition only. Detailed
workflow validation, admission, reservation, streaming, and barrier edge-case
matrices stay in the fast unit and integration suites
(``tests/test_wf_unique_for.py``, ``tests/test_wf_max_active_runs.py``,
``tests/test_wf_on_terminal_hook.py``, ``tests/test_wf_run_reservations_*.py``,
``tests/test_wf_emit_parking_controls.py``, and
``tests/test_wf_chain_barrier_runtime.py``). The streaming proofs here stay
separate from static-DAG fork and review proofs.
"""

# ruff: noqa: S608  # Why: every query's schema identifier comes from the fixture-validated schema name and every value is $-bound; only the f-string interpolation of the schema is flagged.

from __future__ import annotations

import asyncio
import enum
import json
import os
from datetime import timedelta
from pathlib import Path

import asyncpg
from pydantic import BaseModel

from taskq.ratelimit.refs import KeyedReservationRef
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import RetryPolicy
from taskq.workflows import (
    DONE,
    Chain,
    ChainBarrierSummary,
    CompiledWorkflow,
    ExecutionPolicy,
    Expired,
    GateDecl,
    Promise,
    RetrySpec,
    Route,
    RunReservationAncestorConflictError,
    RunTerminalEvent,
    Step,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    chain_barrier,
    chain_source,
    chain_start,
    step,
)

# ── workflow names, queues, and buckets ──────────────────────────────────

ADMISSION_WORKFLOW = "recovery_admission_window"
TERMINAL_HOOK_WORKFLOW = "recovery_terminal_hook_epoch"
RESERVATION_WORKFLOW = "recovery_run_reservation_lifecycle"
RESERVATION_COMPETITOR_WORKFLOW = "recovery_run_reservation_competitor"
RESERVATION_PARENT_WORKFLOW = "recovery_child_reservation_parent"
RESERVATION_CHILD_STATIC_WORKFLOW = "recovery_child_reservation_static"
RESERVATION_CHILD_DYNAMIC_WORKFLOW = "recovery_child_reservation_dynamic"
STREAM_COMMIT_WORKFLOW = "recovery_stream_stage_commit"
STREAM_ROLLBACK_WORKFLOW = "recovery_stream_stage_rollback"
STREAM_PARKING_WORKFLOW = "recovery_stream_backpressure_parking"
STREAM_BARRIER_KILL_WORKFLOW = "recovery_stream_barrier_kill"
STREAM_BARRIER_FAILURE_WORKFLOW = "recovery_stream_barrier_branch_failure"

TERMINAL_EFFECT_ACTOR = "recovery_terminal_effect"
WORKER_QUEUES = "default"

RESERVATION_BUCKET_NAME = "recovery_run_reservation_bucket"
CHILD_STATIC_BUCKET_NAME = "recovery_child_static_bucket"
CHILD_SHARED_RESERVATION_BASE = "recovery_child_shared_reservation"

RESERVATION_BUCKET = ConcurrencyReservation(
    name=RESERVATION_BUCKET_NAME,
    slots=1,
    lease=timedelta(seconds=30),
)
CHILD_STATIC_BUCKET = ConcurrencyReservation(
    name=CHILD_STATIC_BUCKET_NAME,
    slots=1,
    lease=timedelta(seconds=30),
)

TERMINAL_LEAF_ATTEMPTS = 1
STAGE_RECORD_COUNT = 2
PARKING_BOUND = 2
PARKING_PAGES: tuple[tuple[int, ...], ...] = ((0, 1), (2, 3))
BARRIER_KILL_RECORDS: tuple[int, ...] = (0, 1, 2)
BARRIER_FAILURE_RECORDS: tuple[int, ...] = (0, 1)

_SUPPORT_TABLES_SQL = """
DROP TABLE IF EXISTS "{schema}".wf_recovery_events;
CREATE TABLE "{schema}".wf_recovery_events (
    id         BIGSERIAL PRIMARY KEY,
    flow_id    UUID NOT NULL,
    node_key   TEXT NOT NULL,
    map_index  INT,
    attempt    INT NOT NULL,
    event      TEXT NOT NULL,
    detail     JSONB NOT NULL DEFAULT '{{}}'::jsonb
);
CREATE INDEX wf_recovery_events_flow_idx ON "{schema}".wf_recovery_events (flow_id, id);
DROP TABLE IF EXISTS "{schema}".wf_recovery_staging;
CREATE TABLE "{schema}".wf_recovery_staging (
    flow_id UUID NOT NULL,
    item    TEXT NOT NULL,
    PRIMARY KEY (flow_id, item)
);
"""


async def reset_support_tables(conn: asyncpg.Connection, schema: str) -> None:
    """Recreate the scenario-owned support tables on a clean schema."""
    await conn.execute(_SUPPORT_TABLES_SQL.format(schema=schema))


# ── bodies' cross-process event log and gate channel ─────────────────────


async def record_event(
    ctx: StepContext,
    event: str,
    *,
    detail: dict[str, object] | None = None,
    flow_id: object | None = None,
    node_key: str | None = None,
) -> None:
    """Append one body observation to the scenario event log."""
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        await conn.execute(
            f'INSERT INTO "{schema}".wf_recovery_events '
            "(flow_id, node_key, map_index, attempt, event, detail) "
            "VALUES ($1, $2, $3, $4, $5, $6::jsonb)",
            flow_id if flow_id is not None else ctx.flow_id,
            node_key if node_key is not None else ctx.node_key,
            ctx.map_index,
            ctx.attempt,
            event,
            json.dumps(detail or {}, sort_keys=True, default=str),
        )
    finally:
        await conn.close()


_GATE_WAIT_TIMEOUT_S = 180.0


async def _await_gate(ctx: StepContext, label: str) -> None:
    """Wait for the test's release file for this run, failing with TimeoutError if orphaned."""
    path = Path(os.environ["TASKQ_WF_RECOVERY_GATES"]) / f"{label}-{ctx.flow_id}.release"
    async with asyncio.timeout(_GATE_WAIT_TIMEOUT_S):
        while not path.exists():  # noqa: ASYNC110  # Why: a file created by the test process is the cross-process release channel; polling every 20 ms inside the bounded timeout is the wait mechanism.
            await asyncio.sleep(0.02)


# ── shared payload and result models ────────────────────────────────────


class AdmissionPayload(BaseModel):
    gate: str = "hold"


class AdmissionResult(BaseModel):
    ok: bool = True


class TerminalLeafResult(BaseModel):
    ok: bool = True


class ReservationDecision(BaseModel):
    verdict: str = "approved"


class ReservationStepResult(BaseModel):
    ok: bool = True


class ChildReservationPayload(BaseModel):
    tenant: str = "acme"


class ChildResult(BaseModel):
    ok: bool = True


class ChildJoinReport(BaseModel):
    outcome: str
    child_flow_id: str
    static_spawn_refused: bool


class StreamStagePayload(BaseModel):
    mode: str = "commit"


class StreamRecordResult(BaseModel):
    index: int


class StagingAbortError(RuntimeError):
    """Injected failure that aborts the caller-owned staging transaction."""


class BranchFailureError(RuntimeError):
    """Injected permanent failure on one streaming chain branch."""


class RecordOutcome(enum.Enum):
    OK = "ok"


ONE_SHOT_POLICY = ExecutionPolicy(
    retry=RetrySpec(policy=RetryPolicy(max_attempts=1, kind="transient"))
)


# ── workflow admission: windowed unique_for and max_active_runs ──────────


async def _admission_work(ctx: StepContext) -> AdmissionResult:
    params = AdmissionPayload.model_validate(ctx.input)
    await record_event(
        ctx, "admission_work_start", detail={"pid": os.getpid(), "gate": params.gate}
    )
    if params.gate == "hold":
        await _await_gate(ctx, "admission")
    await record_event(ctx, "admission_work_done", detail={"pid": os.getpid()})
    return AdmissionResult()


# ── terminal hook: once per epoch and reopened by manual retry ────────────


async def _terminal_leaf(ctx: StepContext) -> TerminalLeafResult:
    await record_event(ctx, "terminal_leaf_start", detail={"pid": os.getpid()})
    if ctx.attempt == 1:
        await record_event(ctx, "terminal_leaf_fail", detail={"attempt": ctx.attempt})
        raise RuntimeError("epoch one leaf failure")
    await record_event(ctx, "terminal_leaf_done", detail={"attempt": ctx.attempt})
    return TerminalLeafResult()


async def _terminal_hook_body(ctx: StepContext, event: RunTerminalEvent) -> None:
    await record_event(
        ctx,
        "terminal_hook",
        flow_id=event.flow_id,
        detail={
            "run_epoch": event.run_epoch,
            "outcome": event.outcome,
            "failed_node_key": event.failed_node_key,
            "terminal_node_key": event.terminal_node_key,
            "pid": os.getpid(),
        },
    )


TERMINAL_EFFECT = TerminalEffect(
    body=_terminal_hook_body,
    policy=ExecutionPolicy(actor=TERMINAL_EFFECT_ACTOR, queue=WORKER_QUEUES),
)


# ── run reservations: held across HITL, timer, and worker SIGKILL ────────


async def _reservation_wait_human(ctx: StepContext) -> ReservationStepResult:
    await record_event(ctx, "human_holding", detail={"pid": os.getpid(), "attempt": ctx.attempt})
    outcome = await ctx.wait_signal((ReservationDecision,), timeout_s=600.0)
    await record_event(
        ctx,
        "human_delivered",
        detail={
            "verdict": getattr(outcome, "verdict", None),
            "expired": isinstance(outcome, Expired),
            "attempt": ctx.attempt,
        },
    )
    return ReservationStepResult()


async def _reservation_wait_timer(
    ctx: StepContext, _prior: ReservationStepResult
) -> ReservationStepResult:
    await record_event(ctx, "timer_holding", detail={"pid": os.getpid(), "attempt": ctx.attempt})
    wake = await ctx.wait_until(5.0, key="reservation_nap")
    await record_event(
        ctx,
        "timer_woken",
        detail={"fired_by": wake.fired_by, "attempt": ctx.attempt},
    )
    return ReservationStepResult()


async def _reservation_crash_target(
    ctx: StepContext, _prior: ReservationStepResult
) -> ReservationStepResult:
    await record_event(
        ctx,
        "crash_target_entered",
        detail={"pid": os.getpid(), "attempt": ctx.attempt},
    )
    if ctx.attempt == 1:
        await _await_gate(ctx, "reservation-crash")
    elif ctx.attempt == 2:
        await _await_gate(ctx, "reservation-reclaimed")
    await record_event(
        ctx,
        "crash_target_done",
        detail={"pid": os.getpid(), "attempt": ctx.attempt},
    )
    return ReservationStepResult()


async def _reservation_finish(
    ctx: StepContext, _prior: ReservationStepResult
) -> ReservationStepResult:
    await record_event(ctx, "reservation_finished", detail={"pid": os.getpid()})
    return ReservationStepResult()


async def _reservation_competitor(ctx: StepContext) -> ReservationStepResult:
    await record_event(ctx, "competitor_started", detail={"pid": os.getpid()})
    return ReservationStepResult()


# ── child flow ancestor reservation conflict ─────────────────────────────


_CHILD_RUN_RESERVATION = KeyedReservationRef.typed(
    ChildReservationPayload,
    base_name=CHILD_SHARED_RESERVATION_BASE,
    key_fn=lambda payload: payload.tenant,
    slots=1,
    lease=timedelta(seconds=30),
)
_DYNAMIC_CHILD_STEP_RESERVATION = KeyedReservationRef.typed(
    ChildReservationPayload,
    base_name=CHILD_SHARED_RESERVATION_BASE,
    key_fn=lambda payload: payload.tenant,
    slots=1,
    lease=timedelta(seconds=30),
)


async def _child_parent_spawn(ctx: StepContext) -> ChildJoinReport:
    params = ChildReservationPayload.model_validate(ctx.input)
    await record_event(ctx, "parent_spawn_start", detail={"pid": os.getpid()})
    static_refused = False
    try:
        await ctx.spawn_flow(
            RESERVATION_CHILD_STATIC_WORKFLOW,
            input=params,
            result=ChildResult,
        )
    except RunReservationAncestorConflictError as exc:
        static_refused = True
        await record_event(
            ctx,
            "static_spawn_refused",
            detail={
                "buckets": list(exc.buckets),
                "flow_id": str(exc.flow_id),
                "child_workflow": exc.child_workflow,
            },
        )
    handle = await ctx.spawn_flow(
        RESERVATION_CHILD_DYNAMIC_WORKFLOW,
        input=params,
        result=ChildResult,
    )
    await record_event(
        ctx,
        "dynamic_child_spawned",
        detail={"child_flow_id": str(handle.flow_id), "pid": os.getpid()},
    )
    outcome = await handle.wait()
    outcome_name = type(outcome).__name__
    await record_event(
        ctx,
        "dynamic_child_joined",
        detail={"outcome": outcome_name, "child_flow_id": str(handle.flow_id)},
    )
    return ChildJoinReport(
        outcome=outcome_name,
        child_flow_id=str(handle.flow_id),
        static_spawn_refused=static_refused,
    )


async def _child_static_body(ctx: StepContext) -> ChildResult:
    await record_event(ctx, "static_child_body_entered", detail={"pid": os.getpid()})
    return ChildResult()


async def _child_dynamic_source(ctx: StepContext) -> None:
    params = ChildReservationPayload.model_validate(ctx.input)
    child = chain_start(
        CHILD_DYNAMIC_CHAIN,
        {"tenant": params.tenant, "index": 0},
        map_index=0,
        trace_id=str(ctx.flow_id),
    )
    await ctx.emit_batch([child], cursor={"page": 0})


async def _child_dynamic_record(ctx: StepContext, item: dict[str, object]) -> RecordOutcome:
    await record_event(
        ctx,
        "dynamic_child_record_entered",
        detail={"pid": os.getpid(), "item": item},
    )
    return RecordOutcome.OK


CHILD_DYNAMIC_CHAIN = Chain(
    name="recovery_child_dynamic_chain",
    start="record",
    steps={
        "record": Step(
            body=_child_dynamic_record,
            outcomes=RecordOutcome,
            route=Route({RecordOutcome.OK: DONE}),
            policy=ExecutionPolicy(reservations=(_DYNAMIC_CHILD_STEP_RESERVATION,)),
        )
    },
)


# ── streaming staging: caller-owned transaction commit and rollback ──────


async def _stage_record(ctx: StepContext, item: dict[str, object]) -> RecordOutcome:
    index = int(item["index"])
    await record_event(ctx, "stage_record", detail={"index": index, "pid": os.getpid()})
    return RecordOutcome.OK


STAGE_CHAIN = Chain(
    name="recovery_stage_chain",
    start="record",
    steps={
        "record": Step(
            body=_stage_record,
            outcomes=RecordOutcome,
            route=Route({RecordOutcome.OK: DONE}),
        )
    },
)


async def _stage_source(ctx: StepContext) -> None:
    params = StreamStagePayload.model_validate(ctx.input)
    schema = os.environ["TASKQ_SCHEMA_NAME"]
    conn = await asyncpg.connect(os.environ["TASKQ_PG_DSN"])
    try:
        async with conn.transaction():
            await conn.execute(
                f'INSERT INTO "{schema}".wf_recovery_staging (flow_id, item) VALUES ($1, $2)',
                ctx.flow_id,
                f"staged-{params.mode}",
            )
            before = await ctx.cursor(conn=conn)
            if before != {}:
                raise RuntimeError(f"caller cursor was not empty before the page: {before!r}")
            children = [
                chain_start(
                    STAGE_CHAIN,
                    {"index": index},
                    map_index=index,
                    trace_id=f"{ctx.flow_id}:{index}",
                )
                for index in range(STAGE_RECORD_COUNT)
            ]
            await ctx.emit_batch(children, cursor={"page": 0}, conn=conn)
            after = await ctx.cursor(conn=conn)
            if after != {"page": 0}:
                raise RuntimeError(f"caller cursor did not advance inside the page: {after!r}")
            if params.mode == "rollback":
                raise StagingAbortError("injected abort rolls the caller transaction back")
    finally:
        await conn.close()


# ── streaming backpressure parking and cursor resume ─────────────────────


async def _parking_record(ctx: StepContext, item: dict[str, object]) -> RecordOutcome:
    index = int(item["index"])
    await record_event(ctx, "parking_child_start", detail={"index": index, "pid": os.getpid()})
    if index < PARKING_BOUND:
        await _await_gate(ctx, "parking-child")
    elif index == PARKING_BOUND:
        # Keep the root live while the test reads the pre-terminal ledger pair.
        await _await_gate(ctx, "parking-resumed")
    await record_event(ctx, "parking_child_done", detail={"index": index, "pid": os.getpid()})
    return RecordOutcome.OK


PARKING_CHAIN = Chain(
    name="recovery_parking_chain",
    start="record",
    steps={
        "record": Step(
            body=_parking_record,
            outcomes=RecordOutcome,
            route=Route({RecordOutcome.OK: DONE}),
        )
    },
)


async def _parking_source(ctx: StepContext) -> None:
    while True:
        cursor = await ctx.cursor()
        page = int(cursor.get("page", -1)) + 1
        if page >= len(PARKING_PAGES):
            return
        await record_event(
            ctx,
            "parking_source_enter",
            detail={"page": page, "pid": os.getpid(), "attempt": ctx.attempt},
        )
        children = [
            chain_start(
                PARKING_CHAIN,
                {"index": index},
                map_index=index,
                trace_id=f"{ctx.flow_id}:{index}",
            )
            for index in PARKING_PAGES[page]
        ]
        await ctx.emit_batch(children, cursor={"page": page})
        await record_event(
            ctx,
            "parking_source_emitted",
            detail={"page": page, "pid": os.getpid(), "attempt": ctx.attempt},
        )


# ── streaming chain barrier: SIGKILL recovery and fail-closed failure ────


async def _barrier_kill_record(ctx: StepContext, item: dict[str, object]) -> RecordOutcome:
    index = int(item["index"])
    await record_event(ctx, "kill_chain_record_start", detail={"index": index, "pid": os.getpid()})
    if index == 1 and ctx.attempt == 1:
        await _await_gate(ctx, "barrier-kill")
    elif index == 1 and ctx.attempt == 2:
        # Hold recovery here so the interrupted barrier estate cannot settle early.
        await _await_gate(ctx, "barrier-reclaimed")
    await record_event(ctx, "kill_chain_record_done", detail={"index": index, "pid": os.getpid()})
    return RecordOutcome.OK


BARRIER_KILL_CHAIN = Chain(
    name="recovery_barrier_kill_chain",
    start="record",
    steps={
        "record": Step(
            body=_barrier_kill_record,
            outcomes=RecordOutcome,
            route=Route({RecordOutcome.OK: DONE}),
        )
    },
)


async def _barrier_kill_source(ctx: StepContext) -> None:
    children = [
        chain_start(
            BARRIER_KILL_CHAIN,
            {"index": index},
            map_index=index,
            trace_id=f"{ctx.flow_id}:{index}",
        )
        for index in BARRIER_KILL_RECORDS
    ]
    await ctx.emit_batch(children, cursor={"page": 0})


async def _barrier_failure_record(ctx: StepContext, item: dict[str, object]) -> RecordOutcome:
    index = int(item["index"])
    await record_event(
        ctx,
        "failure_chain_record_start",
        detail={"index": index, "pid": os.getpid()},
    )
    if index == 1:
        raise BranchFailureError("injected permanent branch failure")
    await record_event(
        ctx,
        "failure_chain_record_done",
        detail={"index": index, "pid": os.getpid()},
    )
    return RecordOutcome.OK


BARRIER_FAILURE_CHAIN = Chain(
    name="recovery_barrier_failure_chain",
    start="record",
    steps={
        "record": Step(
            body=_barrier_failure_record,
            outcomes=RecordOutcome,
            route=Route({RecordOutcome.OK: DONE}),
            policy=ONE_SHOT_POLICY,
        )
    },
)


async def _barrier_failure_source(ctx: StepContext) -> None:
    children = [
        chain_start(
            BARRIER_FAILURE_CHAIN,
            {"index": index},
            map_index=index,
            trace_id=f"{ctx.flow_id}:{index}",
        )
        for index in BARRIER_FAILURE_RECORDS
    ]
    await ctx.emit_batch(children, cursor={"page": 0})


async def _barrier_commit(ctx: StepContext, summary: ChainBarrierSummary) -> ChainBarrierSummary:
    await record_event(
        ctx,
        "barrier_commit",
        detail={"pid": os.getpid(), **summary.model_dump(mode="json")},
    )
    return summary


# ── the app's registered workflows ───────────────────────────────────────


app = WorkflowApp()


@app.workflow(
    ADMISSION_WORKFLOW,
    max_active_runs=1,
    unique_for=timedelta(minutes=10),
)
def _admission_flow() -> Promise[object]:
    return build(step(_admission_work, key="work"))


@app.workflow(TERMINAL_HOOK_WORKFLOW, on_terminal=TERMINAL_EFFECT)
def _terminal_hook_flow() -> Promise[object]:
    return build(step(_terminal_leaf, key="leaf", max_attempts=TERMINAL_LEAF_ATTEMPTS))


@app.workflow(RESERVATION_WORKFLOW, run_reservations=(RESERVATION_BUCKET,))
def _reservation_flow() -> Promise[object]:
    held = step(
        _reservation_wait_human,
        key="wait_human",
        gates=(
            GateDecl(
                name="ReservationDecision",
                payload_models=(ReservationDecision,),
                timeout_s=600.0,
            ),
        ),
    )
    timed = step(_reservation_wait_timer, held, key="wait_timer")
    crashed = step(_reservation_crash_target, timed, key="crash_target")
    done = step(_reservation_finish, crashed, key="finish")
    return build(done)


@app.workflow(RESERVATION_COMPETITOR_WORKFLOW, run_reservations=(RESERVATION_BUCKET,))
def _reservation_competitor_flow() -> Promise[object]:
    return build(step(_reservation_competitor, key="compete"))


@app.workflow(
    RESERVATION_PARENT_WORKFLOW,
    run_reservations=(CHILD_STATIC_BUCKET, _CHILD_RUN_RESERVATION),
)
def _reservation_parent_flow() -> Promise[object]:
    return build(step(_child_parent_spawn, key="spawn"))


@app.workflow(RESERVATION_CHILD_STATIC_WORKFLOW)
def _reservation_child_static_flow() -> Promise[object]:
    return build(step(_child_static_body, key="leaf", reservations=(CHILD_STATIC_BUCKET,)))


@app.workflow(RESERVATION_CHILD_DYNAMIC_WORKFLOW)
def _reservation_child_dynamic_flow() -> Promise[object]:
    return build(chain_source(CHILD_DYNAMIC_CHAIN, _child_dynamic_source, key="source"))


@app.workflow(STREAM_COMMIT_WORKFLOW)
def _stream_commit_flow() -> Promise[object]:
    return build(chain_source(STAGE_CHAIN, _stage_source, key="source", max_attempts=1))


@app.workflow(STREAM_ROLLBACK_WORKFLOW)
def _stream_rollback_flow() -> Promise[object]:
    return build(chain_source(STAGE_CHAIN, _stage_source, key="source", max_attempts=1))


@app.workflow(STREAM_PARKING_WORKFLOW, max_in_flight=PARKING_BOUND)
def _stream_parking_flow() -> Promise[object]:
    return build(chain_source(PARKING_CHAIN, _parking_source, key="source", max_attempts=4))


@app.workflow(STREAM_BARRIER_KILL_WORKFLOW)
def _stream_barrier_kill_flow() -> Promise[object]:
    source = chain_source(BARRIER_KILL_CHAIN, _barrier_kill_source, key="source")
    return build(step(_barrier_commit, chain_barrier(source), key="commit"))


@app.workflow(STREAM_BARRIER_FAILURE_WORKFLOW)
def _stream_barrier_failure_flow() -> Promise[object]:
    source = chain_source(BARRIER_FAILURE_CHAIN, _barrier_failure_source, key="source")
    return build(step(_barrier_commit, chain_barrier(source), key="commit"))


WORKFLOW_NAMES: tuple[str, ...] = (
    ADMISSION_WORKFLOW,
    TERMINAL_HOOK_WORKFLOW,
    RESERVATION_WORKFLOW,
    RESERVATION_COMPETITOR_WORKFLOW,
    RESERVATION_PARENT_WORKFLOW,
    RESERVATION_CHILD_STATIC_WORKFLOW,
    RESERVATION_CHILD_DYNAMIC_WORKFLOW,
    STREAM_COMMIT_WORKFLOW,
    STREAM_ROLLBACK_WORKFLOW,
    STREAM_PARKING_WORKFLOW,
    STREAM_BARRIER_KILL_WORKFLOW,
    STREAM_BARRIER_FAILURE_WORKFLOW,
)

COMPILED: dict[str, CompiledWorkflow] = {name: app.get(name) for name in WORKFLOW_NAMES}

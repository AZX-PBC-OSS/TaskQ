"""The ``StepContext`` cancellation surface (#720): the live cancel state a
workflow body observes, across every body kind and both doors.

Two production producers stamp one carrier, and both are exercised here
through their real wiring rather than a double:

* **the fleet** — ``_dispatch_flow_job`` builds the attempt's
  ``JobContext``, registers it in ``deps.active_jobs`` (where the
  shutdown orchestrator, the isolate path and the cancel controller
  mutate it) and threads that SAME object into ``execute_flow_job`` →
  ``FlowRunner`` → ``build_step_context``. The pin drives the dispatch
  function itself and signals the REGISTERED entry, then asserts what the
  running body recorded;
* **the direct door** — ``FlowRunner``/``run(...)`` default to an unset
  event at ``CancelOrigin.NONE`` and honour an injected ``CancelState``,
  including a mid-run transition.

The body kinds are covered where the contexts are BUILT (the step tail and
the loop driver's per-iteration build), not per kind of SQL: a static
step, a map item, a chain step, a chain source and a loop iteration all
record the carrier identity they were handed, so a disconnected fresh
``asyncio.Event`` at any site is a red.
"""

from __future__ import annotations

import asyncio
import dataclasses
import enum
import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import asyncpg
import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.backend._dispatch_sql import DISPATCH_STRICT_FIFO_SQL, dispatch_batch
from taskq.backend._protocol import JobId, JobRow
from taskq.backend._records import _job_row_from_record
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.context import CancelOrigin
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.worker.deps import WorkerDeps
from taskq.worker.run import _dispatch_flow_job
from taskq.workflows import (
    CancelState,
    ChildOk,
    Done,
    ExecutionPolicy,
    ExhaustionEvent,
    FlowRunner,
    Promise,
    Refine,
    RetrySpec,
    RouteArm,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    chain_source,
    loop,
    map_source,
    run,
    sink,
    step,
)
from taskq.workflows import _worker_execution as seam
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._sweep import drain_outbox
from taskq.workflows.api._ctx import build_step_context
from taskq.workflows.chain import DONE, Chain, Route, Step, chain_start

if TYPE_CHECKING:
    from taskq.workflows.api._ctx_cancel import CancelCarrier

_FLEET_WORKER = new_uuid()


class _Ingest(BaseModel):
    doc_id: str


class _ChildReport(BaseModel):
    finding: str


class _BranchImage(BaseModel):
    ref: str


class _BranchAudio(BaseModel):
    ref: str


# ── the surface itself (no database needed) ───────────────────────────────


def _context(*, cancel_state: CancelCarrier | None = None) -> StepContext:
    return build_step_context(
        flow_id=JobId(new_uuid()),
        job_id=JobId(new_uuid()),
        node_key="solo",
        attempt=1,
        claim_epoch=1,
        pool=None,  # type: ignore[arg-type]  # Why: the cancellation reads never touch the pool; the surface probe needs no claim.
        wsql=WorkflowSql.build("wf_cancel_surface"),
        input={},
        cancel_state=cancel_state,
    )


def test_a_direct_context_defaults_to_an_unset_event_and_no_origin() -> None:
    """A direct/unit build with no injected carrier carries a fresh unset
    event and ``CancelOrigin.NONE`` — the direct door's safe default."""
    ctx = _context()

    assert isinstance(ctx.cancel_event, asyncio.Event)
    assert ctx.cancel_event.is_set() is False
    assert ctx.cancellation_requested is False
    assert ctx.cancel_origin is CancelOrigin.NONE
    assert ctx.cancel_reason is None
    assert ctx.cancel_principal is None


def test_an_injected_carrier_is_read_live_through_the_frozen_context() -> None:
    """The frozen context reads THROUGH the carrier: a transition
    ``NONE → SHUTDOWN → OPERATOR`` and late-arriving operator metadata are
    observed without the context being rebuilt."""
    state = CancelState()
    ctx = _context(cancel_state=state)
    assert ctx.cancel_origin is CancelOrigin.NONE

    state.request_cancel(CancelOrigin.SHUTDOWN)
    assert ctx.cancellation_requested is True
    assert ctx.cancel_origin is CancelOrigin.SHUTDOWN
    assert ctx.cancel_reason is None, "a shutdown carries no operator metadata"

    state.request_cancel(CancelOrigin.OPERATOR, reason="bad record", principal="ops@example.com")
    assert ctx.cancel_origin is CancelOrigin.OPERATOR
    assert ctx.cancel_reason == "bad record"
    assert ctx.cancel_principal == "ops@example.com"


async def test_wait_cancelled_returns_the_origin_read_at_wake_time() -> None:
    """``wait_cancelled`` suspends until the carrier is signalled and
    returns the origin standing at WAKE time, not the one at call time."""
    state = CancelState()
    ctx = _context(cancel_state=state)

    waiter = asyncio.create_task(ctx.wait_cancelled())
    await asyncio.sleep(0)
    assert waiter.done() is False, "an un-signalled attempt must not wake"

    state.request_cancel(CancelOrigin.SHUTDOWN)
    assert await asyncio.wait_for(waiter, 5.0) is CancelOrigin.SHUTDOWN

    # Already set: the next wait returns the CURRENT origin immediately.
    state.request_cancel(CancelOrigin.OPERATOR, reason="drain escalated", principal="ops")
    assert await asyncio.wait_for(ctx.wait_cancelled(), 5.0) is CancelOrigin.OPERATOR


def test_request_cancel_refuses_the_none_origin() -> None:
    """A set event with no origin is a state no cancel path produces —
    refused loudly rather than reported to a body as 'cancelled by
    nobody'."""
    with pytest.raises(ValueError, match="NONE"):
        CancelState().request_cancel(CancelOrigin.NONE)


def test_a_set_event_with_no_origin_is_refused_on_the_read_side() -> None:
    """``cancel_event`` publishes the raw ``asyncio.Event``, so a direct
    ``set()`` can bypass ``request_cancel``'s refusal. Both reads that would
    otherwise report the impossible 'cancelled, by nobody' state (``NONE``
    beside a set event) fail loudly instead: the guide's two-channel pattern
    branches on the origin, and treating ``NONE`` as a resumable drain would
    checkpoint and raise for a run that was never drained."""
    state = CancelState()
    ctx = _context(cancel_state=state)

    ctx.cancel_event.set()

    with pytest.raises(RuntimeError, match="without an origin"):
        _ = ctx.cancel_origin


async def test_wait_cancelled_refuses_a_set_event_with_no_origin() -> None:
    """The same refusal where a body reads it: ``wait_cancelled`` must not
    return ``NONE`` for a signalled carrier nobody owns."""
    state = CancelState()
    ctx = _context(cancel_state=state)
    waiter = asyncio.create_task(ctx.wait_cancelled())
    await asyncio.sleep(0)

    ctx.cancel_event.set()

    with pytest.raises(RuntimeError, match="without an origin"):
        await asyncio.wait_for(waiter, 1.0)


async def test_wait_cancelled_propagates_its_own_tasks_cancellation() -> None:
    """``CancelledError`` aimed at the awaiting task is that task's, not the
    run's: it must propagate, and the carrier must not be reported as
    cancelled by the unwind."""
    state = CancelState()
    ctx = _context(cancel_state=state)
    waiter = asyncio.create_task(ctx.wait_cancelled())
    await asyncio.sleep(0)
    assert waiter.done() is False

    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert ctx.cancellation_requested is False
    assert state.cancel_event.is_set() is False


async def test_two_bodies_awaiting_the_same_carrier_both_wake() -> None:
    """Two contexts on one carrier both observe one signal."""
    state = CancelState()
    first = _context(cancel_state=state)
    second = _context(cancel_state=state)

    w1 = asyncio.create_task(first.wait_cancelled())
    w2 = asyncio.create_task(second.wait_cancelled())
    await asyncio.sleep(0)
    assert (w1.done(), w2.done()) == (False, False)

    state.request_cancel(CancelOrigin.OPERATOR, reason="stop", principal="ops")
    assert await asyncio.wait_for(w1, 5.0) is CancelOrigin.OPERATOR
    assert await asyncio.wait_for(w2, 5.0) is CancelOrigin.OPERATOR


def test_the_context_stays_frozen_with_the_carrier_composed_in() -> None:
    """``frozen=True, slots=True`` must survive the cancellation mixin: no
    duplicate slot, and the freeze must still refuse assignment to the
    carrier field."""
    assert len(StepContext.__slots__) == len(set(StepContext.__slots__))
    assert "_cancel" in StepContext.__slots__

    ctx = _context()
    with pytest.raises(dataclasses.FrozenInstanceError):
        ctx._cancel = CancelState()  # pyright: ignore[reportAttributeAccessIssue]  # Why: the refusal IS the assertion; the frozen dataclass raises at runtime.


def test_a_later_shutdown_does_not_downgrade_an_operator_cancel() -> None:
    """The direct carrier has the worker's origin precedence: a deploy
    racing an already-observed operator cancel must not make the body
    treat the attempt as a resumable shutdown or erase the operator's
    metadata."""
    state = CancelState()
    state.request_cancel(CancelOrigin.OPERATOR, reason="bad record", principal="ops")

    state.request_cancel(CancelOrigin.SHUTDOWN)

    assert state.cancel_event.is_set() is True
    assert state.cancel_origin is CancelOrigin.OPERATOR
    assert state.cancel_reason == "bad record"
    assert state.cancel_principal == "ops"


def test_a_shutdown_request_does_not_expose_operator_metadata() -> None:
    """Metadata supplied with a shutdown signal is not an operator record.
    The direct carrier must match the fleet's shutdown surface: both fields
    remain ``None`` rather than inventing an operator story for a deploy."""
    state = CancelState()

    state.request_cancel(CancelOrigin.SHUTDOWN, reason="deploy", principal="deployer")

    assert state.cancel_origin is CancelOrigin.SHUTDOWN
    assert state.cancel_reason is None
    assert state.cancel_principal is None


# ── every body kind reads the carrier it was handed ───────────────────────


class _Outcome(enum.Enum):
    OK = "ok"


async def test_every_body_kind_reads_the_injected_live_carrier(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A static step, a map item, a chain step, a chain source and a loop
    iteration each record the carrier their context reads — the SAME
    object the direct door injected, at ``CancelOrigin.NONE``. A body kind
    whose context were built with a fresh event would record ``False``
    here."""
    state = CancelState()
    seen: list[tuple[str, bool, CancelOrigin]] = []

    def observe(kind: str, ctx: StepContext) -> None:
        seen.append((kind, ctx.cancel_event is state.cancel_event, ctx.cancel_origin))

    async def src_body(ctx: StepContext, params: _Ingest) -> list[dict[str, object]]:
        observe("static_step", ctx)
        return [{"record": 0}]

    async def item_body(ctx: StepContext, item: dict[str, object]) -> dict[str, object]:
        observe("map_item", ctx)
        return {"value": item.get("record")}

    async def leaf(ctx: StepContext, item: dict[str, object]) -> _Outcome:
        observe("chain_step", ctx)
        return _Outcome.OK

    async def chain_body(ctx: StepContext) -> None:
        observe("chain_source", ctx)
        await ctx.emit_batch(
            [chain_start(chain, {"record": 0}, map_index=0, trace_id="cancel-surface-0")],
            cursor={"page": 0},
        )

    async def loop_body(ctx: StepContext, carry: Any) -> Done[Any]:
        observe("loop_body", ctx)
        return Done(carry)

    async def typed_source(ctx: StepContext) -> list[_BranchImage | _BranchAudio]:
        observe("route_source", ctx)
        return [_BranchImage(ref="i"), _BranchAudio(ref="a")]

    async def image_arm(ctx: StepContext, item: _BranchImage) -> dict[str, str]:
        observe("route_arm", ctx)
        return {"arm": "image", "ref": item.ref}

    async def audio_arm(ctx: StepContext, item: _BranchAudio) -> dict[str, str]:
        observe("route_arm", ctx)
        return {"arm": "audio", "ref": item.ref}

    chain = Chain(
        name="cancel-surface-chain",
        start="leaf",
        steps={"leaf": Step(body=leaf, outcomes=_Outcome, route=Route({_Outcome.OK: DONE}))},
    )
    app = WorkflowApp()

    @app.workflow("wf_cancel_surface_body_kinds", max_in_flight=2)
    def flow() -> Promise[object]:
        src = step(src_body, _Ingest(doc_id="d1"), key="src")
        sink(map_source(src, item_body))
        typed = step(typed_source, key="typed")
        sink(
            map_source(
                typed,
                {
                    _BranchImage: RouteArm(body=image_arm),
                    _BranchAudio: RouteArm(body=audio_arm),
                },
            )
        )
        sink(chain_source(chain, chain_body, key="chain_src"))
        sink(loop("spin", loop_body, max_iterations=1))
        return build(src)

    runner = FlowRunner(
        app.get("wf_cancel_surface_body_kinds"), wf_pool, wf_schema, cancel_state=state
    )
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id, max_ticks=200) == "terminal"

    kinds = {kind for kind, _same, _origin in seen}
    assert kinds == {
        "static_step",
        "map_item",
        "route_source",
        "route_arm",
        "chain_step",
        "chain_source",
        "loop_body",
    }, f"a body kind never ran or never recorded its context: {sorted(kinds)}"
    assert all(same for _kind, same, _origin in seen), (
        f"a body kind read a DISCONNECTED cancel event instead of the injected carrier: {seen}"
    )
    assert all(origin is CancelOrigin.NONE for _kind, _same, origin in seen), seen


async def test_an_escalation_body_reads_the_injected_live_carrier(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The outbox-drained escalation consumer has no compiled ``NodeDecl``;
    its body still receives the direct runner's carrier rather than a fresh
    disconnected event."""
    state = CancelState()
    observed: list[tuple[bool, CancelOrigin]] = []

    async def refine_forever(ctx: StepContext, carry: object) -> Refine[dict[str, int]]:
        return Refine({"n": 1})

    async def escalation_body(ctx: StepContext, escalation: dict[str, object]) -> dict[str, object]:
        observed.append((ctx.cancel_event is state.cancel_event, ctx.cancel_origin))
        return escalation

    app = WorkflowApp()

    @app.workflow("wf_cancel_surface_escalation")
    def flow() -> Promise[object]:
        return build(
            loop(
                "counter",
                refine_forever,
                max_iterations=1,
                on_exhausted="escalate",
                escalates_to=escalation_body,
            )
        )

    runner = FlowRunner(
        app.get("wf_cancel_surface_escalation"), wf_pool, wf_schema, cancel_state=state
    )
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id, max_ticks=200) == "terminal"
    await runner.tick(flow_id)

    assert observed == [(True, CancelOrigin.NONE)], observed


async def test_a_direct_body_observes_a_mid_run_operator_cancel(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The direct door's live face (through the packaged ``run(...)``
    door): a body parked on ``wait_cancelled()`` wakes on the embedder's
    signal and reads the operator metadata the signal carried."""
    state = CancelState()
    parked = asyncio.Event()
    observed: list[tuple[CancelOrigin, str | None, str | None]] = []

    async def waiting_body(ctx: StepContext) -> str:
        parked.set()
        origin = await ctx.wait_cancelled()
        observed.append((origin, ctx.cancel_reason, ctx.cancel_principal))
        return "observed"

    app = WorkflowApp()

    @app.workflow("wf_cancel_surface_direct_live")
    def flow() -> Promise[object]:
        return build(step(waiting_body, key="wait"))

    async def _signal() -> None:
        await parked.wait()
        state.request_cancel(
            CancelOrigin.OPERATOR, reason="bad record", principal="ops@example.com"
        )

    signaller = asyncio.create_task(_signal())
    try:
        landed = await asyncio.wait_for(
            run(
                app.get("wf_cancel_surface_direct_live"),
                wf_pool,
                wf_schema,
                max_ticks=200,
                cancel_state=state,
            ),
            20.0,
        )
        await asyncio.wait_for(signaller, 5.0)
    finally:
        signaller.cancel()

    assert landed.outcome == "terminal", landed
    # Direct injection is an observation seam, not cancel_workflow_run: it
    # does not flip the durable root, so this clean return still publishes.
    assert landed.result == "observed", landed
    assert observed == [(CancelOrigin.OPERATOR, "bad record", "ops@example.com")], observed


async def test_a_spawned_child_flows_bodies_read_the_injected_carrier(
    wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """A spawn tree is still ONE run from the caller's seat: the child
    flow's bodies are executed by the descendant runner, so the injected
    carrier must reach them too — otherwise a ``CancelState`` would
    silently govern only part of the tree the caller drove."""
    state = CancelState()
    seen: dict[str, list[bool]] = {"parent": [], "child": []}

    async def child_body(ctx: StepContext) -> _ChildReport:
        seen["child"].append(ctx.cancel_event is state.cancel_event)
        return _ChildReport(finding="ok")

    async def parent_body(ctx: StepContext) -> str:
        seen["parent"].append(ctx.cancel_event is state.cancel_event)
        handle = await ctx.spawn_flow("wf_cancel_surface_child", input={}, result=_ChildReport)
        match await handle.wait():
            case ChildOk():
                return "child-ok"
            case _:
                return "not-ok"

    child_app = WorkflowApp()

    @child_app.workflow("wf_cancel_surface_child")
    def child_flow() -> Promise[object]:
        return build(step(child_body, key="child_step"))

    parent_app = WorkflowApp()

    @parent_app.workflow("wf_cancel_surface_parent")
    def parent_flow() -> Promise[object]:
        return build(step(parent_body, key="spawn_join"))

    # the child's compile must be recorded (D1 — the descendant runner
    # resolves the child by its registered name).
    child_app.get("wf_cancel_surface_child")
    runner = FlowRunner(
        parent_app.get("wf_cancel_surface_parent"), wf_pool, wf_schema, cancel_state=state
    )
    flow_id = (await runner.create_flow()).flow_id

    assert await runner.drive(flow_id, max_ticks=4000) == "terminal"

    assert seen["parent"], "the parent body never ran"
    assert all(seen["parent"]), f"the parent body read a disconnected event: {seen}"
    assert seen["child"], "the spawned child flow never ran"
    assert all(seen["child"]), f"the child body read a disconnected event: {seen}"


# ── the fleet: the dispatch's own JobContext is the carrier ───────────────


def _settings(schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "schema_name": schema,
            "LOCK_LEASE": 60,
            "HEARTBEAT_INTERVAL": 10,
        }
    )


def _deps(pool: asyncpg.Pool, schema: str) -> WorkerDeps:
    return WorkerDeps(
        settings=_settings(schema),
        dispatcher_pool=pool,
        heartbeat_pool=pool,
        worker_pool=pool,
        notify_conn=None,
        leader_conn=None,
    )


def _backend(deps: WorkerDeps) -> PostgresBackend:
    """The claim's non-terminal write door, over the fixture's own pool."""
    return PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


class _NoEnqueuer:
    """The dispatch's enqueuer knob: these flows write no sub-jobs."""


async def _register_fleet_worker(conn: asyncpg.Connection, schema: str) -> None:
    """The boot's own shape: a ``workflow_execution``-capable worker row
    plus the workflow cohort's ``actor_config`` row (the dispatch LATERAL's
    capacity term)."""
    await conn.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues, metadata) '  # noqa: S608  # Why: the schema is the fixture's own identifier; asyncpg cannot bind identifiers.
        "VALUES ($1, 'wf-cancel-surface', 1, '{default}', $2::jsonb)",
        _FLEET_WORKER,
        json.dumps({"workflow_execution": True, "workflow_execution_schema": 2}),
    )
    await conn.execute(
        f"INSERT INTO \"{schema}\".actor_config (actor, queue) VALUES ('wf', 'default') "  # noqa: S608  # Why: same fixture-owned identifier.
        "ON CONFLICT (actor) DO NOTHING"
    )


async def _dispatch_one_row(pool: asyncpg.Pool, schema: str) -> asyncpg.Record:
    """One workflow row through the production dispatch SQL."""
    rows = await dispatch_batch(
        pool,
        sql=DISPATCH_STRICT_FIFO_SQL.format(schema=schema),
        queues=["default"],
        limit_n=1,
        worker_id=JobId(_FLEET_WORKER),
        lock_lease=timedelta(seconds=30),
    )
    assert rows, "the workflow row was not dispatchable — the seed's capability/cohort shape is off"
    return rows[0]


async def _registered_ctx(deps: WorkerDeps, job_id: JobId) -> Any:
    """The attempt's registered ``JobContext`` (the carrier the shutdown
    and cancel writers stamp). Polls the window between the child task's
    creation and its registration."""
    for _attempt in range(2000):
        entry = deps.active_jobs.get(job_id)
        if entry is not None:
            return entry.ctx
        await asyncio.sleep(0.005)
    raise AssertionError(f"job {job_id} was never registered in deps.active_jobs")


@pytest.mark.parametrize(
    ("origin", "reason", "principal"),
    [
        (CancelOrigin.SHUTDOWN, None, None),
        (CancelOrigin.OPERATOR, "bad record", "ops@example.com"),
    ],
    ids=["shutdown", "operator"],
)
async def test_the_fleet_dispatch_threads_the_registered_carrier_into_the_body(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
    origin: CancelOrigin,
    reason: str | None,
    principal: str | None,
) -> None:
    """The production chain, end to end: ``_dispatch_flow_job`` registers
    the attempt's ``JobContext`` in ``deps.active_jobs`` and threads that
    same object to the body. Signalling the REGISTERED entry (exactly what
    the shutdown orchestrator and the cancel controller do) wakes the
    body's ``wait_cancelled()`` and stamps the origin — and, on the
    operator channel, the bounded metadata — the body reads."""
    parked = asyncio.Event()
    observed: list[tuple[bool, CancelOrigin, str | None, str | None]] = []

    async def waiting_body(ctx: StepContext) -> str:
        parked.set()
        origin = await ctx.wait_cancelled()
        observed.append(
            (ctx.cancellation_requested, origin, ctx.cancel_reason, ctx.cancel_principal)
        )
        return "observed"

    name = f"wf_cancel_surface_fleet_step_{origin.name.lower()}"
    app = WorkflowApp()

    @app.workflow(name)
    def flow() -> Promise[object]:
        return build(step(waiting_body, key="wait"))

    runner = FlowRunner(app.get(name), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await _register_fleet_worker(wf_conn, wf_schema)
    job = _job_row_from_record(await _dispatch_one_row(wf_pool, wf_schema))
    deps = _deps(wf_pool, wf_schema)

    dispatch = asyncio.create_task(
        _dispatch_flow_job(
            deps=deps,
            backend=_backend(deps),
            job=job,
            worker_id=_FLEET_WORKER,
            enqueuer=_NoEnqueuer(),
            flow_seam=seam,
        )
    )
    try:
        await asyncio.wait_for(parked.wait(), 20.0)
        registered = await _registered_ctx(deps, job.id)
        # the writers' own paired stamp: origin AND metadata BEFORE the event,
        # so a body woken by it reads a coherent state.
        registered._set_cancel_origin(origin)
        registered._set_cancel_metadata(reason=reason, principal=principal)
        registered.cancel_event.set()
        assert await asyncio.wait_for(dispatch, 20.0) == "succeeded"
    finally:
        dispatch.cancel()

    assert str(flow_id) == job.metadata["flow_id"]
    assert observed == [(True, origin, reason, principal)], observed


async def test_fleet_terminal_effect_reads_its_registered_attempts_carrier(
    wf_conn: asyncpg.Connection,
    wf_pool: asyncpg.Pool,
    wf_schema: str,
) -> None:
    """A guarded terminal-effect row is a fleet-only body with no compiled
    node. After its source and exhausted chain step run, signalling the
    effect attempt's registered ``JobContext`` must wake its handler with
    the operator's live origin and metadata."""
    parked = asyncio.Event()
    observed: list[tuple[bool, CancelOrigin, str | None, str | None]] = []

    async def source(ctx: StepContext) -> None:
        await ctx.emit_batch(
            [chain_start(chain, {"record": 0}, map_index=0, trace_id="cancel-effect-0")],
            cursor={"page": 0},
        )

    async def work(ctx: StepContext, item: object) -> _Outcome:
        raise RuntimeError("exhaust to the terminal effect")

    async def effect_body(ctx: StepContext, event: ExhaustionEvent) -> None:
        parked.set()
        origin = await ctx.wait_cancelled()
        observed.append(
            (ctx.cancellation_requested, origin, ctx.cancel_reason, ctx.cancel_principal)
        )

    effect = TerminalEffect(
        body=effect_body,
        policy=ExecutionPolicy(actor="wf", queue="default"),
    )
    chain = Chain(
        name="cancel-surface-effect-chain",
        start="work",
        steps={
            "work": Step(
                body=work,
                outcomes=_Outcome,
                policy=ExecutionPolicy(
                    actor="wf",
                    retry=RetrySpec(
                        policy=RetryPolicy(max_attempts=1, jitter=0),
                        on_exhaustion=effect,
                    ),
                ),
            )
        },
    )
    app = WorkflowApp()

    @app.workflow("wf_cancel_surface_fleet_terminal_effect")
    def flow() -> Promise[object]:
        return build(chain_source(chain, source, key="source"))

    runner = FlowRunner(app.get("wf_cancel_surface_fleet_terminal_effect"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    await _register_fleet_worker(wf_conn, wf_schema)
    deps = _deps(wf_pool, wf_schema)

    async def dispatch_next(expected_step: str) -> tuple[JobRow, asyncio.Task[str]]:
        claimed = await _dispatch_one_row(wf_pool, wf_schema)
        assert claimed["step_key"] == expected_step, dict(claimed)
        job = _job_row_from_record(claimed)
        task = asyncio.create_task(
            _dispatch_flow_job(
                deps=deps,
                backend=_backend(deps),
                job=job,
                worker_id=_FLEET_WORKER,
                enqueuer=_NoEnqueuer(),
                flow_seam=seam,
            )
        )
        return job, task

    _source_job, source_dispatch = await dispatch_next("source")
    assert await asyncio.wait_for(source_dispatch, 20.0) == "succeeded"
    _work_job, work_dispatch = await dispatch_next("work")
    assert await asyncio.wait_for(work_dispatch, 20.0) == "laddered"
    assert await drain_outbox(wf_pool, runner.wsql) == 1

    effect_job, effect_dispatch = await dispatch_next("work.__on_exhaustion")
    try:
        await asyncio.wait_for(parked.wait(), 20.0)
        registered = await _registered_ctx(deps, effect_job.id)
        registered._set_cancel_origin(CancelOrigin.OPERATOR)
        registered._set_cancel_metadata(reason="close the record", principal="ops")
        registered.cancel_event.set()
        assert await asyncio.wait_for(effect_dispatch, 20.0) == "succeeded"
    finally:
        effect_dispatch.cancel()

    assert str(flow_id) == effect_job.metadata["flow_id"]
    assert observed == [(True, CancelOrigin.OPERATOR, "close the record", "ops")], observed


async def test_fleet_loop_iterations_read_the_claim_attempts_carrier(
    wf_conn: asyncpg.Connection, wf_pool: asyncpg.Pool, wf_schema: str
) -> None:
    """The loop driver builds a FRESH context per iteration — the site
    where a disconnect would silently hide cancellation. Both iterations
    read the claim attempt's one carrier: iteration 0 parks on
    ``wait_cancelled()`` and the following iteration still sees
    ``cancellation_requested`` with the same origin."""
    state = CancelState()
    parked = asyncio.Event()
    calls = 0
    observed: list[tuple[bool, CancelOrigin]] = []

    async def loop_body(ctx: StepContext, carry: Any) -> Done[Any] | Refine[Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            parked.set()
            origin = await ctx.wait_cancelled()
        else:
            origin = ctx.cancel_origin
        observed.append((ctx.cancellation_requested, origin))
        return Refine({"iteration": calls}) if calls == 1 else Done(carry)

    app = WorkflowApp()

    @app.workflow("wf_cancel_surface_fleet_loop")
    def flow() -> Promise[object]:
        return build(loop("spin", loop_body, max_iterations=3))

    runner = FlowRunner(app.get("wf_cancel_surface_fleet_loop"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    row = await wf_conn.fetchrow(
        f'SELECT id, payload, attempt, claim_epoch FROM "{wf_schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier.
        "WHERE step_key = 'spin' AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert row is not None, "the loop node row was never created"
    await wf_conn.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', locked_by_worker = $2, "  # noqa: S608  # Why: fixture-owned schema identifier.
        "lock_expires_at = now() + interval '60 seconds' WHERE id = $1",
        row["id"],
        _FLEET_WORKER,
    )
    payload = json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]
    job = JobRow(
        id=JobId(row["id"]),
        actor="wf",
        queue="default",
        identity_key=None,
        fairness_key=None,
        payload=payload,
        payload_schema_ver=0,
        status="running",
        priority=0,
        attempt=int(row["attempt"]),
        max_attempts=3,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=None,  # type: ignore[arg-type]  # Why: the door reads the claim view below, never the timestamps.
        scheduled_at=None,  # type: ignore[arg-type]
        metadata={"flow_id": str(flow_id)},
        trace_id=None,
    )

    execution = asyncio.create_task(
        seam.execute_flow_job(
            pool=wf_pool,
            schema=wf_schema,
            worker_id=JobId(_FLEET_WORKER),
            job=job,
            cancel_state=state,
        )
    )
    try:
        await asyncio.wait_for(parked.wait(), 20.0)
        state.request_cancel(CancelOrigin.SHUTDOWN)
        landed = await asyncio.wait_for(execution, 20.0)
    finally:
        execution.cancel()

    # the row is the truth (the tail's label is its own echo): the loop node
    # committed succeeded, and every iteration read the claim's carrier.
    status = await wf_conn.fetchval(
        f'SELECT status FROM "{wf_schema}".jobs WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema identifier.
        row["id"],
    )
    assert status == "succeeded", (landed, status)
    assert observed == [(True, CancelOrigin.SHUTDOWN), (True, CancelOrigin.SHUTDOWN)], observed

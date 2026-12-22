"""The queue's rate limit on the workflow path (the DI lane's blocker
#2 fix): a workflow row's claim honors the same queue rate limits the
vanilla actors honor — one mechanism, not a second one.

The vanilla path's queue rate limit: a queue whose ``max_concurrent``
column is set rides a fleet-wide queue-cap reservation
(``taskq:global:queue:<name>``), prepended per job by
``_effective_reservations`` and acquired post-claim by the consumer's
pre-flight (``acquire_for_actor`` — the admission authority); a denial
snoozes the row (budget-free) and the deny is observable (the
``taskq.ratelimit.denials`` counter). The WORKFLOW path had no such
acquire: every claimed flow row executed unconditionally — a
rate-limited queue's flow BURST past the cap its vanilla siblings
honored.

The fix pins (the intercept's gate — ``taskq.worker.run.
_flow_rate_limit_gate`` — and the door's slot release):

* the DENY — the cap's slots held, the gate denies, the counter bumps
  (``postgres`` backend label): the deny is observable;
* the CADENCE — one slot, sequential acquire-release-acquire: the
  second acquire succeeds only after the first release (never a burst);
* the no-CAPS FAST PATH — no registry, no cap: the gate passes
  everything through (the vanilla shape, zero per-job cost);
* the FAIL-CLOSED DEPENDENCY ARM — a store outage is the limiter's own
  denial shape (the snooze, budget-free), never a job outcome;
* the DOOR'S SLOT LAW — a HELD outcome releases too (the wait is not
  occupancy): the flow step that holds on a human gate gives the
  queue's capacity back while it waits, and the wake's re-execution
  re-acquires cleanly.

The reservations are PG-BACKED (the production shape — the boot's
``sync_slots`` materializes the slot rows, the acquire's lease/reclaim
read them), on the module's own schema; each pin's own queue (the
bucket namespace is the PG table — a pin's held slot must never leak
into the next pin's acquire).
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import ModuleType
from typing import Literal
from unittest.mock import patch
from uuid import UUID

import asyncpg
import pytest
import structlog
from pydantic import BaseModel

from taskq._ids import new_job_id
from taskq.backend._protocol import DenialReason, JobId, JobRow, SnoozeOutcome
from taskq.backend.clock import Clock, SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.ratelimit.composition import AcquiredResource
from taskq.ratelimit.registry import (
    RateLimitRegistry,
    queue_concurrency_reservation_name,
)
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.settings import WorkerSettings
from taskq.testing.actor import FakeBackend, as_backend
from taskq.testing.clock import FakeClock
from taskq.worker.deps import ReloadGate, WorkerDeps
from taskq.worker.queue_ops import set_queue_max_concurrent
from taskq.worker.run import _dispatch_flow_job, _flow_rate_limit_gate, _snooze_flow_denial
from taskq.workflows import (
    FlowRunner,
    GateDecl,
    Promise,
    StepContext,
    WorkflowApp,
    build,
    step,
)
from taskq.workflows._worker_execution import FlowExecution
from taskq.workflows.api._hitl import HitlClient
from tests.conftest import unique_health_sock_path

_START = datetime(2025, 1, 1, tzinfo=UTC)

CAPABLE_WORKER = UUID(int=7)

JOB_LOG = structlog.get_logger("wf_rate_limit_pins")

RAN: list[str] = []


class Ingest(BaseModel):
    doc_id: str


class Report(BaseModel):
    ref: str


class Approval(BaseModel):
    verdict: str


def _queue(pin: str) -> str:
    """Each pin's own queue (its own cap bucket, its own slot rows)."""
    return f"pin-wf-{pin}"


def _backend(deps: WorkerDeps) -> PostgresBackend:
    """The claim's release writer, over the fixture's own pool."""
    return PostgresBackend(
        deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
    )


def _settings(schema: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "schema_name": schema,
            "LOCK_LEASE": 60,
            "HEARTBEAT_INTERVAL": 10,
            "TASKQ_HEALTH_SOCKET_PATH": unique_health_sock_path("wf_rate_limit_pins"),
        }
    )


def _deps(real_pool: asyncpg.Pool, schema: str) -> WorkerDeps:
    """The door's deps: every pool the REAL pg fixture, the schema the
    module's own (the queue-cap reservation's slot rows are PG-backed —
    the production shape, the fleet's one mechanism)."""
    return WorkerDeps(
        settings=_settings(schema),
        dispatcher_pool=real_pool,
        heartbeat_pool=real_pool,
        worker_pool=real_pool,
        notify_conn=None,
        leader_conn=None,
    )


async def _capped_registry(
    pin: str, slots: int, clock: Clock, schema: str, pool: asyncpg.Pool
) -> RateLimitRegistry:
    queue_name = _queue(pin)
    async with pool.acquire() as conn, conn.transaction():
        await set_queue_max_concurrent(conn, queue_name, slots, schema=schema)
    registry = RateLimitRegistry()
    reservation = ConcurrencyReservation(
        name=queue_concurrency_reservation_name(queue_name),
        slots=slots,
        lease=timedelta(seconds=30),
        clock=clock,
        schema=schema,
    )
    registry.register_queue_cap_reservation(reservation)
    return registry


def _flow_job(
    pin: str,
    flow_id: JobId,
    node_id: JobId,
    payload: object,
    attempt: int = 1,
    claim_epoch: int = 1,
) -> JobRow:
    return JobRow(
        id=node_id,
        actor="wf-pin",
        queue=_queue(pin),
        identity_key=None,
        fairness_key=None,
        payload=payload,  # type: ignore[arg-type]  # Why: the door's payload is the engine's envelope dict — the test's literal is that shape.
        payload_schema_ver=0,
        status="running",
        priority=0,
        attempt=attempt,
        max_attempts=3,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
        heartbeat_timeout=None,
        created_at=_START,
        scheduled_at=_START,
        metadata={"flow_id": str(flow_id)},
        trace_id=None,
        claim_epoch=claim_epoch,
    )


def _door_seam() -> ModuleType:
    """The lazily-imported execution seam module (the intercept's own
    resolution — imported here for the door call)."""
    from taskq.workflows import _worker_execution

    return _worker_execution


class _NoEnqueuer:
    """The door's enqueuer knob: the pin's flow writes no sub-jobs."""


# ── the gate's unit pins ─────────────────────────────────────────────────


async def test_the_deny_is_observable_and_names_the_bucket(
    wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The deny: the cap's one slot held, the gate denies with the
    queue-cap bucket's name, and the denial counter bumps (the
    observable). No claim, no attempt, no budget: the row parks."""
    pin_queue = _queue("deny")
    clock = FakeClock(_START)
    registry = await _capped_registry("deny", 1, clock, wf_schema, wf_pool)
    cap = queue_concurrency_reservation_name(pin_queue)
    holder = await registry.acquire_for_actor(
        rate_limits=(),
        reservations=[cap],
        job_id=new_job_id(),
        worker_id=CAPABLE_WORKER,
        pg_pool=wf_pool,  # the same table the gate's acquire reads (PG-backed, the production shape)
    )
    assert holder  # the fixture held the slot

    denials: list[str] = []
    with patch("taskq.worker.run.record_ratelimit_denial", side_effect=denials.append):
        gate = await _flow_rate_limit_gate(
            registry,
            clock,
            _flow_job("deny", JobId(new_job_id()), JobId(new_job_id()), {}),
            CAPABLE_WORKER,
            _deps(wf_pool, wf_schema),
            job_log=JOB_LOG,
        )
    assert gate.denied is not None
    assert gate.denied.bucket_name == cap
    assert gate.acquired == []
    assert denials == ["postgres"]


async def test_flow_denial_tallies_the_job_row(wf_schema: str, wf_pool: asyncpg.Pool) -> None:
    """A denied workflow claim refunds its attempt, counts the capacity denial,
    and names the denied bucket on the row without charging a snooze."""
    clock = FakeClock(_START)
    registry = await _capped_registry("deny-row", 1, clock, wf_schema, wf_pool)
    cap = queue_concurrency_reservation_name(_queue("deny-row"))
    holder = await registry.acquire_for_actor(
        rate_limits=(),
        reservations=[cap],
        job_id=new_job_id(),
        worker_id=CAPABLE_WORKER,
        pg_pool=wf_pool,
    )
    assert holder

    app = WorkflowApp()

    @app.workflow("rate_limit_denial_flow")
    def rate_limit_denial_flow() -> Promise[object]:
        async def work(ctx: StepContext) -> object:
            return Report(ref="unused")

        return build(step(work, key="work", queue=_queue("deny-row")))

    runner = FlowRunner(app.get("rate_limit_denial_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    node = await wf_pool.fetchrow(
        f"SELECT id, payload FROM \"{wf_schema}\".jobs WHERE step_key = 'work' "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers as parameters.
        "AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    await wf_pool.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', attempt = 1, "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers as parameters.
        "claim_epoch = 1, locked_by_worker = $2, "
        "lock_expires_at = now() + interval '60 seconds' WHERE id = $1",
        node["id"],
        CAPABLE_WORKER,
    )
    payload = json.loads(node["payload"]) if isinstance(node["payload"], str) else node["payload"]
    job = _flow_job("deny-row", JobId(flow_id), JobId(node["id"]), payload)
    deps = _deps(wf_pool, wf_schema)
    gate = await _flow_rate_limit_gate(registry, clock, job, CAPABLE_WORKER, deps, job_log=JOB_LOG)
    assert gate.denied is not None

    await _snooze_flow_denial(_backend(deps), job, CAPABLE_WORKER, deps, gate)

    row = await wf_pool.fetchrow(
        f"SELECT status::text AS status, attempt, snooze_count, rate_limit_blocked_count, metadata "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers as parameters.
        f'FROM "{wf_schema}".jobs WHERE id = $1',
        node["id"],
    )
    assert row is not None
    assert row["status"] == "scheduled"
    assert row["attempt"] == 0
    assert row["snooze_count"] == 0
    assert row["rate_limit_blocked_count"] == 1
    metadata = json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
    assert metadata["released_reason"] == "flow-rate-limit-denied"
    assert metadata["released_bucket"] == cap


async def test_the_cadence_one_slot_never_bursts(wf_schema: str, wf_pool: asyncpg.Pool) -> None:
    """The cadence: one slot; acquire → (deny) → release → acquire. The
    release RE-OPENS the gate — a flow on a rate-limited queue fires at
    the limit's cadence, never a burst."""
    clock = FakeClock(_START)
    registry = await _capped_registry("cadence", 1, clock, wf_schema, wf_pool)
    job = _flow_job("cadence", JobId(new_job_id()), JobId(new_job_id()), {})

    first = await _flow_rate_limit_gate(
        registry, clock, job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert first.denied is None and first.acquired, "the first acquire passes"

    second = await _flow_rate_limit_gate(
        registry, clock, job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert second.denied is not None, "the held slot DENIES the second (never a burst)"
    assert second.acquired == []

    assert first.registry is not None
    await first.registry.release_for_actor(first.acquired)
    third = await _flow_rate_limit_gate(
        registry, clock, job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert third.denied is None and third.acquired, "the RELEASE re-opens the gate"


async def test_the_no_caps_fast_path_passes_through(wf_schema: str, wf_pool: asyncpg.Pool) -> None:
    """No registry (the scope never resolved one) and no cap on the
    queue: the gate passes everything through — the vanilla shape, zero
    per-job cost, nothing denied."""
    clock = FakeClock(_START)
    job = _flow_job("nocaps", JobId(new_job_id()), JobId(new_job_id()), {})
    none_gate = await _flow_rate_limit_gate(
        None, clock, job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert none_gate.acquired == [] and none_gate.denied is None
    bare = await _flow_rate_limit_gate(
        RateLimitRegistry(), clock, job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert bare.acquired == [] and bare.denied is None


async def test_the_dependency_failure_is_fail_closed(wf_schema: str, wf_pool: asyncpg.Pool) -> None:
    """A store outage is the limiter's own denial shape (the gate's
    fail-closed arm), never a job outcome — the row parks budget-free."""
    clock = FakeClock(_START)
    registry = await _capped_registry("outage", 1, clock, wf_schema, wf_pool)
    job = _flow_job("outage", JobId(new_job_id()), JobId(new_job_id()), {})

    class _StoreDownError(ConnectionError):
        pass

    async def _down(*args: object, **kwargs: object) -> object:
        raise _StoreDownError("the limiter's store is unreachable")

    with patch.object(RateLimitRegistry, "acquire_for_actor", _down):
        gate = await _flow_rate_limit_gate(
            registry, clock, job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
        )
    assert gate.dependency_failure is not None
    assert isinstance(gate.dependency_failure, _StoreDownError)
    assert gate.denied is None and gate.acquired == []


# ── the door's slot law: a held outcome releases ─────────────────────────


@pytest.mark.integration
async def test_the_door_releases_the_slot_while_the_flow_holds(
    wf_schema: str, wf_pool: asyncpg.Pool
) -> None:
    """The slot law (the holds'): the flow step that holds on a human
    gate gives the queue's capacity back — the slot is re-acquirable
    while the run waits — and the wake's re-execution acquires again
    cleanly."""
    clock = FakeClock(_START)
    registry = await _capped_registry("hold", 1, clock, wf_schema, wf_pool)
    RAN.clear()

    app = WorkflowApp()

    @app.workflow("rate_limit_hold_flow")
    def rate_limit_hold_flow() -> Promise[object]:
        async def review(ctx: StepContext, params: Ingest) -> object:
            if ctx.attempt < 2:
                return await ctx.wait_signal(Approval, timeout_s=120.0)
            RAN.append("woke")
            return Report(ref=params.doc_id)

        return build(
            step(
                review,
                Ingest(doc_id="d1"),
                key="review",
                queue=_queue("hold"),
                gates=(GateDecl(name="Approval", payload_models=(Approval,), timeout_s=120.0),),
            )
        )

    runner = FlowRunner(app.get("rate_limit_hold_flow"), wf_pool, wf_schema)
    flow_id = (await runner.create_flow()).flow_id
    node = await wf_pool.fetchrow(
        f"SELECT id, payload FROM \"{wf_schema}\".jobs WHERE step_key = 'review' "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers as parameters.
        "AND (metadata->>'flow_id')::uuid = $1",
        flow_id,
    )
    assert node is not None
    await wf_pool.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', attempt = 1, "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers as parameters.
        "claim_epoch = 1, locked_by_worker = $2, "
        "lock_expires_at = now() + interval '60 seconds' WHERE id = $1",
        node["id"],
        CAPABLE_WORKER,
    )
    payload = json.loads(node["payload"]) if isinstance(node["payload"], str) else node["payload"]

    gate = await _flow_rate_limit_gate(
        registry,
        clock,
        _flow_job("hold", JobId(flow_id), JobId(node["id"]), payload),
        CAPABLE_WORKER,
        _deps(wf_pool, wf_schema),
        job_log=JOB_LOG,
    )
    assert gate.acquired, "the capped queue admits the first flow attempt"
    assert gate.registry is not None

    door_deps = _deps(wf_pool, wf_schema)
    execution = await _dispatch_flow_job(
        deps=door_deps,
        backend=_backend(door_deps),
        job=_flow_job("hold", JobId(flow_id), JobId(node["id"]), payload),
        worker_id=CAPABLE_WORKER,
        enqueuer=_NoEnqueuer(),
        flow_seam=_door_seam(),
        flow_slot=(gate.acquired, gate.registry),
    )
    assert execution == "held"
    # the wait is not occupancy.
    next_job = _flow_job("hold", JobId(flow_id), JobId(node["id"]), payload)
    next_gate = await _flow_rate_limit_gate(
        registry, clock, next_job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert next_gate.acquired, "the hold RELEASED the queue's slot"
    assert next_gate.registry is not None
    await next_gate.registry.release_for_actor(next_gate.acquired)

    # deliver through the hitl door, re-execute — the re-execution acquires
    # cleanly and terminalizes.
    client = HitlClient(wf_pool, schema=wf_schema)
    holds = await client.list(JobId(flow_id))
    assert holds
    resolved = await client.resolve(holds[0].hold_id, {"verdict": "approve"})
    assert resolved.status == "delivered"

    wake_gate = await _flow_rate_limit_gate(
        registry, clock, next_job, CAPABLE_WORKER, _deps(wf_pool, wf_schema), job_log=JOB_LOG
    )
    assert wake_gate.acquired and wake_gate.registry is not None
    await wf_pool.execute(
        f"UPDATE \"{wf_schema}\".jobs SET status = 'running', attempt = 2, "  # noqa: S608  # Why: the schema identifier is the fixture's own (module_pg_schema); asyncpg cannot bind identifiers as parameters.
        "claim_epoch = 2, locked_by_worker = $2, "
        "lock_expires_at = now() + interval '60 seconds' WHERE id = $1",
        node["id"],
        CAPABLE_WORKER,
    )
    wake_deps = _deps(wf_pool, wf_schema)
    execution = await _dispatch_flow_job(
        deps=wake_deps,
        backend=_backend(wake_deps),
        job=_flow_job("hold", JobId(flow_id), JobId(node["id"]), payload, attempt=2, claim_epoch=2),
        worker_id=CAPABLE_WORKER,
        enqueuer=_NoEnqueuer(),
        flow_seam=_door_seam(),
        flow_slot=(wake_gate.acquired, wake_gate.registry),
    )
    assert execution == "succeeded"
    assert RAN == ["woke"]


# ── the door's slot release across a credential reload ───────────────────
#
# A credential reload swaps ``deps.worker_pool`` in place and closes the pool
# it replaced. The step body holds its own claim on that pool for as long as it
# runs, but the slot release is a SEPARATE round trip that happens after the
# body: it must resolve the live pool and hold it under ``deps.reload_gate``,
# or the drain closes the pool under the release statement and the queue's
# capacity is stranded until the lease expires.


class _RecordingReloadGate(ReloadGate):
    """A real reload gate that records every hold it grants, in order.

    :class:`_RecordingSlotRegistry` appends its ``slot-released`` entry to the
    same log while its store call runs, so the sequence proves the release ran
    INSIDE the hold (``hold`` → ``slot-released`` → ``unhold``) rather than
    later: a claim that ends first is a pool the drain is free to close
    underneath the statement.
    """

    def __init__(self) -> None:
        super().__init__()
        self.events: list[tuple[str, object]] = []

    @asynccontextmanager
    async def claim(self, pool: object) -> AsyncGenerator[object, None]:
        self.events.append(("hold", pool))
        try:
            async with super().claim(pool) as held_pool:
                yield held_pool
        finally:
            self.events.append(("unhold", pool))


class _RecordingSlotRegistry(RateLimitRegistry):
    """The door's slot registry: records the pool each release used."""

    def __init__(self, gate: _RecordingReloadGate) -> None:
        super().__init__()
        self._gate = gate
        self.released_on: list[asyncpg.Pool | None] = []

    async def release_for_actor(
        self,
        acquired: list[AcquiredResource],
        *,
        pg_pool: asyncpg.Pool | None = None,
    ) -> None:
        self.released_on.append(pg_pool)
        self._gate.events.append(("slot-released", pg_pool))


class _RotatingSnoozeBackend(FakeBackend):
    """The shutdown arm's release writer, playing a reload mid-write.

    The swap lands while the arm is still inside its ``mark_snoozed`` await,
    so anything the arm captured before that write is already the retired
    pool by the time the slot release runs.
    """

    def __init__(self, rotate: Callable[[], None]) -> None:
        super().__init__()
        self._rotate = rotate

    async def mark_snoozed(
        self,
        job_id: UUID,
        worker_id: UUID,
        delay: timedelta,
        *,
        metadata_update: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        outcome: SnoozeOutcome = "snoozed",
        attempt: int | None = None,
        claim_epoch: int | None = None,
        denial_reason: DenialReason = "capacity",
    ) -> Literal["scheduled", "failed", "noop"]:
        self._rotate()
        return await super().mark_snoozed(
            job_id,
            worker_id,
            delay,
            metadata_update=metadata_update,
            progress_seq=progress_seq,
            progress_state=progress_state,
            outcome=outcome,
            attempt=attempt,
            claim_epoch=claim_epoch,
            denial_reason=denial_reason,
        )


def _parked_flow_seam(
    flow_id: JobId,
    entered: asyncio.Event,
    allow_finish: asyncio.Event,
    *,
    step_error: str | None = None,
) -> ModuleType:
    """The door's execution seam, parked mid-step until the test releases it."""

    async def execute_flow_job(**_kwargs: object) -> FlowExecution:
        entered.set()
        await allow_finish.wait()
        if step_error is not None:
            raise RuntimeError(step_error)
        return FlowExecution(
            outcome="succeeded",
            step_key="step",
            workflow_name="rotation-flow",
            flow_id=str(flow_id),
        )

    seam = ModuleType("wf-flow-rate-limit-parked-seam")
    seam.execute_flow_job = execute_flow_job  # type: ignore[attr-defined]  # Why: the stand-in seam module installs the real seam's own attribute; ModuleType does not declare it statically.
    return seam


async def test_the_gate_admits_on_the_live_pool_under_the_reload_gate(
    wf_schema: str, wf_pool: asyncpg.Pool, module_pg_pool: asyncpg.Pool
) -> None:
    """The queue-cap admission the workflow gate makes is a short PG round trip
    like any other: it reads the live worker pool and holds it under the reload
    gate, so a reload's drain waits for the acquire instead of closing the pool
    mid-statement.

    The pool is rotated before the claim, as a reload that landed while the row
    waited would leave it; the gate's own hold is what the drain waits on.
    """
    clock = FakeClock(_START)
    registry = await _capped_registry("admit", 1, clock, wf_schema, wf_pool)
    gate = _RecordingReloadGate()
    deps = _deps(wf_pool, wf_schema)
    deps.reload_gate = gate
    deps.worker_pool = module_pg_pool
    job = _flow_job("admit", JobId(new_job_id()), JobId(new_job_id()), {})

    admitted = await _flow_rate_limit_gate(
        registry, clock, job, CAPABLE_WORKER, deps, job_log=JOB_LOG
    )

    assert admitted.denied is None and admitted.acquired, "the capped queue admits the row"
    assert gate.events == [("hold", module_pg_pool), ("unhold", module_pg_pool)], gate.events
    bucket = queue_concurrency_reservation_name(_queue("admit"))
    assert await registry.get_reservation(bucket).peek(module_pg_pool) == {
        "free_count": 0,
        "total_slots": 1,
        "held_count": 1,
    }, "the admission took the queue's real slot through the live pool"
    assert admitted.registry is not None
    await admitted.registry.release_for_actor(admitted.acquired, pg_pool=module_pg_pool)


@pytest.mark.parametrize("step_error", [None, "step failed"], ids=["succeeded", "failed"])
async def test_the_door_releases_on_the_live_pool_after_a_mid_step_rotation(
    wf_schema: str,
    wf_pool: asyncpg.Pool,
    module_pg_pool: asyncpg.Pool,
    step_error: str | None,
) -> None:
    """A pool swap that lands while the step body runs leaves the slot release
    on the live pool, held under the reload gate, whether the step succeeds or
    raises out of the execution door's ``finally`` cleanup.

    By the time the body exits, the retired pool is what a reload is already
    draining; a release that falls back to the acquisition-time pool fails on
    the closed pool and strands the queue's capacity.
    """
    gate = _RecordingReloadGate()
    deps = _deps(wf_pool, wf_schema)
    deps.reload_gate = gate
    registry = _RecordingSlotRegistry(gate)
    entered, allow_finish = asyncio.Event(), asyncio.Event()
    flow_id = JobId(new_job_id())

    task = asyncio.create_task(
        _dispatch_flow_job(
            deps=deps,
            backend=_backend(deps),
            job=_flow_job("rotation", flow_id, JobId(new_job_id()), {}),
            worker_id=CAPABLE_WORKER,
            enqueuer=_NoEnqueuer(),
            flow_seam=_parked_flow_seam(flow_id, entered, allow_finish, step_error=step_error),
            flow_slot=([], registry),
        )
    )
    await entered.wait()
    deps.worker_pool = module_pg_pool
    allow_finish.set()

    if step_error is None:
        assert await task == "succeeded"
    else:
        with pytest.raises(RuntimeError, match=step_error):
            await task
    assert registry.released_on == [module_pg_pool]
    assert gate.events == [
        ("hold", wf_pool),
        ("unhold", wf_pool),
        ("hold", module_pg_pool),
        ("slot-released", module_pg_pool),
        ("unhold", module_pg_pool),
    ], gate.events


async def test_the_shutdown_arm_releases_on_the_live_pool(
    wf_schema: str, wf_pool: asyncpg.Pool, module_pg_pool: asyncpg.Pool
) -> None:
    """The take-to-register shutdown arm hands the fresh claim back and then
    releases its slot on the pool the reload left on ``deps``, held under the
    reload gate."""
    gate = _RecordingReloadGate()
    deps = _deps(wf_pool, wf_schema)
    deps.reload_gate = gate
    deps.shutdown_started_at = asyncio.get_running_loop().time()
    registry = _RecordingSlotRegistry(gate)
    backend = _RotatingSnoozeBackend(lambda: setattr(deps, "worker_pool", module_pg_pool))
    flow_id = JobId(new_job_id())

    outcome = await _dispatch_flow_job(
        deps=deps,
        backend=as_backend(backend),
        job=_flow_job("shutdown", flow_id, JobId(new_job_id()), {}),
        worker_id=CAPABLE_WORKER,
        enqueuer=_NoEnqueuer(),
        flow_seam=_door_seam(),
        flow_slot=([], registry),
    )

    assert outcome == "scheduled"
    assert [call["outcome"] for call in backend.mark_snoozed_calls] == ["released"], (
        "the shutdown arm hands the claimed row back before releasing its slot"
    )
    assert registry.released_on == [module_pg_pool]
    assert gate.events == [
        ("hold", module_pg_pool),
        ("slot-released", module_pg_pool),
        ("unhold", module_pg_pool),
    ], gate.events

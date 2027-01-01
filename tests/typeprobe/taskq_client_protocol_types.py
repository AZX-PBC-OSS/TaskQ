"""Static conformance of ``TaskQClient`` under pyright and ty.

Run:  uv run --no-sync python tests/typeprobe/_gate.py

``TaskQClient`` is the structural injection type for application services:
a production ``TaskQ`` and a test ``JobsClient(InMemoryBackend(FakeClock(...)))``
must both satisfy it, and the typed return values must survive the protocol
boundary across every operation group (core jobs, batches, schedules, DLQ and
operational reads, Redis readiness).

The red face pins what the protocol must reject: a shape that does not
implement the surface, a shape whose operation signature is incompatible, and
a caller reaching for lifecycle or backend-specific escape hatches outside the
portable injection seam.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, assert_type

from pydantic import BaseModel, TypeAdapter

from taskq import (
    AbortBatchAfter,
    BackpressureSnapshot,
    BatchFilter,
    BatchLookup,
    BatchRow,
    BatchSummary,
    BulkCancelResult,
    CancelResult,
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DecisionPage,
    DiscardBatchResult,
    EnqueueItem,
    IdempotencyKey,
    IdentityKey,
    JobFilter,
    JobHandle,
    JobPage,
    JobRow,
    JobTreeView,
    LineageNode,
    Page,
    QueueSummary,
    RedriveBatchResult,
    RedriveOutcome,
    ScheduleConvergenceResult,
    TaskQ,
    TaskQClient,
    WorkerFleetSummary,
    actor,
)
from taskq._ids import new_job_id, new_uuid
from taskq.batch import BatchHandle
from taskq.client import JobsClient
from taskq.cron import CronScheduleSpec, ScheduleHandle, ScheduleRecord
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend


class Payload(BaseModel):
    value: int = 0


class Result(BaseModel):
    total: int = 0


class OtherPayload(BaseModel):
    other: str = ""


class OtherResult(BaseModel):
    other: str = ""


@actor(name="taskq_client_protocol_produce")
async def produce(payload: Payload) -> Result:
    return Result(total=payload.value)


def accepts_taskq_client(client: TaskQClient) -> None:
    """A service's injection point: anything satisfying the protocol is accepted."""
    _ = client


async def inspection_operations_preserve_their_types(
    client: TaskQClient,
) -> tuple[JobTreeView | None, Page[LineageNode], DecisionPage]:
    return (
        await client.get_job_tree("job-id"),
        await client.list_children("job-id"),
        await client.list_decisions("job-id"),
    )


def expects_result_batch(handle: BatchHandle[Result]) -> None:
    """The typed-batch consumer's slot (its body never runs)."""
    _ = handle


def expects_other_result(result: OtherResult) -> None:
    """A consumer that rejects an erased or differently specialized result."""
    _ = result


# ── Valid usage ──────────────────────────────────────────────────────────


def production_taskq_satisfies_the_protocol() -> None:
    """Green face: the production facade is a ``TaskQClient``."""
    accepts_taskq_client(TaskQ(dsn="postgresql://localhost/taskq"))


def in_memory_client_satisfies_the_protocol() -> None:
    """Green face: the canonical unit-test client injects cleanly."""
    clock = FakeClock(start=datetime(2025, 1, 1, tzinfo=UTC))
    client: TaskQClient = JobsClient(InMemoryBackend(clock=clock))
    accepts_taskq_client(client)


async def enqueue_operations_preserve_their_types(
    client: TaskQClient,
) -> tuple[
    JobHandle[Result], JobRow | None, JobPage, CancelResult, BulkCancelResult, BackpressureSnapshot
]:
    """Green face: the core job operations keep their typed returns."""
    handle = await client.enqueue(
        produce,
        Payload(value=1),
        queue="default",
        durable=False,
        allow_unregistered=True,
        scheduled_at=datetime(2025, 1, 1, tzinfo=UTC),
        priority=1,
        schedule_to_close=datetime(2025, 1, 2, tzinfo=UTC),
        start_to_close=timedelta(seconds=1),
        heartbeat_timeout=timedelta(seconds=2),
        identity_key=IdentityKey("identity"),
        fairness_key="tenant",
        idempotency_key=IdempotencyKey("idempotency"),
        idempotency_scope="scope",
        trace_id="trace",
        span_id="span",
        metadata={"source": "test"},
        tags=["tag"],
        connection=None,
    )
    assert_type(handle, JobHandle[Result])

    row = await client.get_row(new_job_id())
    assert_type(row, JobRow | None)

    fetched = await client.get(new_job_id(), result_adapter=TypeAdapter(Result))
    assert_type(fetched, JobHandle[Result] | None)

    page = await client.list(JobFilter(status="pending"))
    assert_type(page, JobPage)

    cancelled = await client.cancel(new_job_id(), "duplicate")
    assert_type(cancelled, CancelResult)

    bulk = await client.cancel_where(
        JobFilter(status="failed"), "duplicate", allow_empty_filter=True
    )
    assert_type(bulk, BulkCancelResult)

    snapshot = await client.backpressure(["default"], parent_id=new_job_id())
    assert_type(snapshot, BackpressureSnapshot)

    row_count = await client.enqueue_batch_fast(
        [EnqueueItem(actor_ref=produce, payload=Payload(value=2), queue="default")],
        batch_id=new_uuid(),
        connection=None,
    )
    assert_type(row_count, int)
    return handle, row, page, cancelled, bulk, snapshot


async def batch_operations_preserve_their_types(
    client: TaskQClient,
) -> tuple[BatchHandle[Result], BatchRow | None, BatchLookup, list[BatchSummary]]:
    """Green face: the batch operations keep their typed returns."""
    batch = await client.enqueue_batch(
        [EnqueueItem(actor_ref=produce, payload=Payload(value=3), queue="default")],
        batch_id=new_uuid(),
        connection=None,
        failure_policy=AbortBatchAfter(1),
        finalizer=EnqueueItem(actor_ref=produce, payload=Payload()),
    )
    expects_result_batch(batch)

    streamed = await client.enqueue_batch_streaming(
        iter([EnqueueItem(actor_ref=produce, payload=Payload(value=4))]),
        batch_id=new_uuid(),
        connection=None,
        failure_policy=AbortBatchAfter(1),
        finalizer=EnqueueItem(actor_ref=produce, payload=Payload()),
        chunk_size=100,
    )
    expects_result_batch(streamed)

    batch_row = await client.get_batch(new_uuid())
    assert_type(batch_row, BatchRow | None)

    lookup = await client.lookup_batch(new_uuid(), timeout=0.5)
    assert_type(lookup, BatchLookup)

    summaries = await client.list_batches(BatchFilter())
    assert_type(summaries, list[BatchSummary])
    return batch, batch_row, lookup, summaries


async def schedule_operations_preserve_their_types(
    client: TaskQClient,
) -> tuple[ScheduleHandle, list[ScheduleRecord], ScheduleConvergenceResult, ScheduleRecord]:
    """Green face: the schedule operations keep their typed returns."""
    handle = await client.create_schedule(
        produce,
        "0 * * * *",
        timezone="UTC",
        dst_strategy="skip",
        payload_factory=None,
        static_payload={"value": 1},
        name="hourly",
        identity_key=IdentityKey("identity"),
        enabled=True,
        owner="operator",
    )
    assert_type(handle, ScheduleHandle)

    schedules = await client.list_schedules(
        actor=produce.name,
        enabled=True,
        disabled_by="auto",
        limit=25,
        cursor=new_uuid(),
    )
    assert_type(schedules, list[ScheduleRecord])
    _ = await client.list_schedules(
        actor=produce,
        enabled=False,
        disabled_by="operator",
        limit=1,
        cursor=str(new_uuid()),
    )
    _ = await client.list_schedules(disabled_by=None, limit=None, cursor=None)

    fetched = await client.get_schedule_by_name(produce, "hourly")
    assert_type(fetched, ScheduleRecord | None)

    fetched_by_name = await client.get_schedule_by_name(produce.name)
    assert_type(fetched_by_name, ScheduleRecord | None)

    converged = await client.converge_schedule(
        produce.name,
        "0 * * * *",
        timezone="UTC",
        dst_strategy="skip",
        payload_factory=None,
        static_payload={"value": 1},
        name="hourly",
        identity_key=IdentityKey("identity"),
        enabled=True,
        owner="operator",
    )
    assert_type(converged, ScheduleConvergenceResult)

    updated = await client.update_schedule(
        new_uuid(),
        cron_expr="0 * * * *",
        timezone="UTC",
        dst_strategy="skip",
        enabled=False,
        payload_factory=None,
        static_payload={"value": 2},
        clear_payload_factory=False,
    )
    assert_type(updated, ScheduleRecord)

    await client.delete_schedule(new_uuid())

    deleted = await client.delete_schedule_by_name(produce, "hourly")
    assert_type(deleted, bool)

    disabled = await client.disable_schedules_for_actors([produce.name], batch_size=100)
    assert_type(disabled, int)

    recovered = await client.recover_auto_disabled_schedules(
        [produce.name], names=["hourly"], batch_size=100
    )
    assert_type(recovered, int)

    pruned = await client.prune_orphan_schedules(
        [
            CronScheduleSpec(
                actor=produce.name,
                name="hourly",
                cron_expr="0 * * * *",
            ),
            ("produce", ""),
        ],
        owned_actors=[produce.name],
        removed_actors=["retired"],
        batch_size=100,
    )
    assert_type(pruned, int)
    return handle, schedules, converged, updated


async def dead_letter_and_operational_reads_preserve_their_types(
    client: TaskQClient,
) -> tuple[
    DeadLetterEntry | None,
    DeadLetterPage,
    RedriveOutcome,
    RedriveBatchResult,
    DiscardBatchResult,
    QueueSummary,
    WorkerFleetSummary,
    DeadLetterSummary,
]:
    """Green face: the DLQ and operational reads keep their typed returns."""
    entry = await client.get_dead_letter(new_uuid())
    assert_type(entry, DeadLetterEntry | None)

    page = await client.list_dead_letters(DeadLetterFilter(), limit=10, cursor=None)
    assert_type(page, DeadLetterPage)

    outcome = await client.redrive_dead_letter(
        new_uuid(),
        request_id=new_uuid(),
        actor_by="operator",
        max_attempts=3,
        time_budget=timedelta(seconds=5),
    )
    assert_type(outcome, RedriveOutcome)

    redriven = await client.redrive_dead_letters(
        DeadLetterFilter(),
        limit=10,
        batch_size=5,
        request_id=new_uuid(),
        actor_by="operator",
        max_attempts=3,
        time_budget=timedelta(seconds=5),
        dry_run=True,
    )
    assert_type(redriven, RedriveBatchResult)

    discarded = await client.discard_dead_letters(
        [new_uuid()],
        reason="duplicate",
        actor_by="operator",
        limit=10,
        batch_size=5,
        dry_run=True,
    )
    assert_type(discarded, DiscardBatchResult)

    queues = await client.queue_summary(limit=100, timeout=1.0)
    assert_type(queues, QueueSummary)

    workers = await client.list_workers(liveness_seconds=60, limit=100, timeout=1.0)
    assert_type(workers, WorkerFleetSummary)

    dead_letters = await client.dead_letter_summary(sample_cap=100, timeout=1.0)
    assert_type(dead_letters, DeadLetterSummary)
    return entry, page, outcome, redriven, discarded, queues, workers, dead_letters


async def queue_resolution_and_acquire_timeout_preserve_their_types(
    client: TaskQClient,
) -> None:
    """The optional checkout bound preserves the handle type and strict queue
    resolution returns the stored queue name as ``str``."""
    handle = await client.enqueue(produce, Payload(), acquire_timeout=1.5)
    assert_type(handle, JobHandle[Result])
    queue = await client.resolve_actor_queue(produce)
    assert_type(queue, str)


async def redis_readiness_operations_preserve_their_types(client: TaskQClient) -> tuple[bool, bool]:
    """Green face: Redis readiness keeps its boolean contract."""
    configured = client.redis_configured
    assert_type(configured, bool)

    reachable = await client.ping_redis(timeout=0.5)
    assert_type(reachable, bool)
    return configured, reachable


class SurfaceWithoutScheduleRecovery:
    """The protocol surface less one operation, every member typed ``Any``.

    Assigned to ``TaskQClient`` directly by the missing-operation probe, and
    completed below so the incompatible-signature probe differs in exactly one
    member.
    """

    redis_configured: Any = None
    enqueue: Any = None
    enqueue_batch: Any = None
    enqueue_batch_fast: Any = None
    enqueue_batch_streaming: Any = None
    get_row: Any = None
    get: Any = None
    list: Any = None
    cancel: Any = None
    cancel_where: Any = None
    backpressure: Any = None
    get_batch: Any = None
    lookup_batch: Any = None
    list_batches: Any = None
    create_schedule: Any = None
    converge_schedule: Any = None
    list_schedules: Any = None
    get_schedule_by_name: Any = None
    update_schedule: Any = None
    delete_schedule: Any = None
    delete_schedule_by_name: Any = None
    disable_schedules_for_actors: Any = None
    prune_orphan_schedules: Any = None
    get_dead_letter: Any = None
    list_dead_letters: Any = None
    redrive_dead_letter: Any = None
    redrive_dead_letters: Any = None
    discard_dead_letters: Any = None
    queue_summary: Any = None
    list_workers: Any = None
    dead_letter_summary: Any = None
    ping_redis: Any = None
    resolve_actor_queue: Any = None


class CompleteSurface(SurfaceWithoutScheduleRecovery):
    """The full protocol surface, so one overridden member is the only mismatch."""

    recover_auto_disabled_schedules: Any = None


class ShapeWithIncompatibleEnqueue(CompleteSurface):
    """A client whose operation signature differs is not a ``TaskQClient``."""

    async def enqueue(self, times: int) -> int:
        return times


# ── Invalid usage ────────────────────────────────────────────────────────


def rejects_a_shape_missing_a_required_operation() -> None:
    accepts_taskq_client(
        SurfaceWithoutScheduleRecovery()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): recover_auto_disabled_schedules is absent


def rejects_a_shape_with_an_incompatible_operation() -> None:
    accepts_taskq_client(
        ShapeWithIncompatibleEnqueue()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): enqueue's signature is incompatible


async def rejects_an_unknown_disabled_by_filter(client: TaskQClient) -> None:
    await client.list_schedules(
        disabled_by="bogus"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): disabled_by is auto or operator


async def rejects_a_non_int_schedule_limit(client: TaskQClient) -> None:
    await client.list_schedules(
        limit="5"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): limit is an int or None


async def rejects_an_invalid_schedule_cursor_type(client: TaskQClient) -> None:
    await client.list_schedules(
        cursor=123
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): cursor is a UUID or canonical string


async def rejects_a_payload_from_another_actor(client: TaskQClient) -> None:
    """The protocol preserves the relationship between an actor and its payload."""
    await client.enqueue(
        produce, OtherPayload()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): produce accepts Payload, not OtherPayload


async def generic_results_do_not_erase_to_any(client: TaskQClient) -> None:
    """Wrong-result consumers fail if a generic handle's result becomes ``Any``."""
    enqueued = await client.enqueue(produce, Payload())
    expects_other_result(
        await enqueued.wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): enqueue returns Result, not Any

    fetched = await client.get(new_job_id(), result_adapter=TypeAdapter(Result))
    assert fetched is not None
    expects_other_result(
        await fetched.wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): get returns Result, not Any

    items: list[EnqueueItem[Result]] = [EnqueueItem(actor_ref=produce, payload=Payload())]
    batch = await client.enqueue_batch(items)
    expects_other_result(
        await batch.item_handles[0].wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the batch returns Result, not Any

    streamed = await client.enqueue_batch_streaming(items)
    expects_other_result(
        await streamed.item_handles[0].wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the streamed batch returns Result, not Any


async def rejects_lifecycle_escape_hatches(client: TaskQClient) -> None:
    """The protocol excludes lifecycle and backend-only surfaces."""
    await client.open()  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): lifecycle
    await client.close()  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): lifecycle
    _ = (
        client.__aenter__
    )  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): async lifecycle
    _ = (
        client.__aexit__
    )  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): async lifecycle
    _ = client.pg_pool  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): Postgres only
    _ = client.stream  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute): escape hatch
    _ = client.watch_events  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute)
    _ = client.retry_job  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute)
    _ = client.actors  # MUST_ERROR(reportAttributeAccessIssue, missing-attribute)

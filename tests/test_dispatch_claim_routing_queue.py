"""Claim-time routing queue: what a claimed row is routed through, and the
queue cap that admission applies to it.

An actor moved from queue ``A`` to queue ``B`` keeps ``A`` as the immutable
historical placement label on rows that were already running when the move
landed. When such a row re-pends (a retry, a snooze, a lease reclaim) it is
``assignment_routed``: dispatch routes it through the actor's *current*
assignment ``B`` while the row still carries ``A``.

Two facts have to hold for that tail to run correctly, and both are pinned
here against real PostgreSQL:

* ``dispatch_batch`` projects each claimed row's claim-time routing queue as
  ``JobRow.claimed_routing_queue`` (``B`` on a re-pended row, the row's own
  label on a producer-placed one), while every non-claim read leaves it
  ``None``. ``queue`` -- the label -- is untouched everywhere.
* the vanilla worker's admission gate enforces the cap of the queue the row
  was ROUTED through. A worker subscribed to ``B`` admits the moved row
  against ``B``'s bucket; a worker subscribed to ``A`` and ``B`` still does,
  and a saturated retired ``A`` never throttles it. Nothing in the job
  context or the row's label changes: the actor keeps seeing ``A``.

The execution half drives ``dispatch_one_job`` -- the function the worker's
consumer loop calls for every claimed row -- so the admission prepend, the
registry acquire, the denial write, and the slot release are all the
production path.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel

from taskq._di.registry import ProviderRegistry
from taskq._ids import new_base62, new_uuid
from taskq.actor import ActorRef
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._protocol import EnqueueArgs, JobFilter, JobId, JobRow
from taskq.backend.clock import SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.ratelimit._provider import register_rate_limit_registry
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.retry import RetryPolicy
from taskq.worker.dispatch import dispatch_one_job
from taskq.worker.queue_ops import set_queue_max_concurrent
from tests._di_scopes import BootstrappedScopes
from tests._fleet import Fleet, Pod, fleet_actor_config, open_fleet

pytestmark = pytest.mark.integration

_ACTOR = "claim_routing_actor"
_SOURCE_QUEUE = "claim_routing_source"
_TARGET_QUEUE = "claim_routing_target"
_LEASE = timedelta(minutes=5)


class _RoutingPayload(BaseModel):
    marker: str = ""


class _Handler:
    """Shared observation state and the async handler dispatched for it.

    ``run`` is a bound method, the call shape the DI solver introspects for
    every actor registered on a worker.  It records the queue its context
    named and can hold one job open so a sibling dispatch meets a genuinely
    occupied cap slot.  ``live`` / ``peak`` are the concurrency observation
    the cap assertion reads: the handler increments on entry and decrements
    on exit, so ``peak`` is how many of this actor's jobs ever ran at the
    same instant.
    """

    def __init__(self, hold_job_id: JobId | None = None) -> None:
        self.hold_job_id = hold_job_id
        self.holding = asyncio.Event()
        self.release = asyncio.Event()
        self.observed_queue: dict[JobId, str] = {}
        self.live = 0
        self.peak = 0

    async def run(self, payload: _RoutingPayload, ctx: JobContext[_RoutingPayload]) -> None:
        del payload
        self.observed_queue[ctx.job_id] = ctx.queue
        self.live += 1
        self.peak = max(self.peak, self.live)
        try:
            if self.hold_job_id is not None and ctx.job_id == self.hold_job_id:
                self.holding.set()
                await self.release.wait()
        finally:
            self.live -= 1


def _actor_ref(handler: _Handler) -> ActorRef[_RoutingPayload, None]:
    return ActorRef(
        name=_ACTOR,
        queue=_SOURCE_QUEUE,
        fn=handler.run,
        wants_ctx=True,
        dependencies={},
        payload_type=_RoutingPayload,
        result_adapter=None,  # type: ignore[arg-type]  # Why: test-only; result_adapter is not read by dispatch_one_job.
        retry=RetryPolicy(),
        result_ttl=None,
    )


async def _dispatch(
    pod: Pod,
    job: JobRow,
    *,
    handler: _Handler,
    registry: RateLimitRegistry,
) -> str:
    """Run one claimed row through the worker's DI dispatch path."""
    di_registry = ProviderRegistry()
    register_rate_limit_registry(di_registry, registry)
    async with BootstrappedScopes(di_registry, settings=pod.deps.settings) as scopes:
        return await dispatch_one_job(
            backend=pod.backend,
            deps=pod.deps,
            job=job,
            worker_id=pod.worker_id,
            registry=scopes.registry,
            process_scope=scopes.process_scope,
            thread_scope=scopes.thread_scope,
            loop_scope=scopes.loop_scope,
            actor_ref=_actor_ref(handler),  # type: ignore[arg-type]  # Why: ActorRef[P, R] cannot widen to the BaseModel-generic parameter pyright infers, the runtime contract is sound.
            actor_config=fleet_actor_config(),
            clock=SystemClock(),
            enqueuer=SubJobEnqueuer(
                backend=pod.backend,
                loop_scope_resolved=None,
                worker_pool=pod.deps.worker_pool,
            ),
        )


async def _claimed_then_repended_after_move(fleet: Fleet, pod: Pod, *, count: int) -> list[JobRow]:
    """Enqueue *count* jobs on the source queue, claim them, move the actor
    to the target queue, then hand the claimed rows back through the
    production re-pend path.

    The result is the moved-actor tail the routing contract is about: rows
    still labelled with the retired source queue, due, and
    ``assignment_routed`` so dispatch follows the actor's new assignment.
    """
    job_ids = set(await fleet.enqueue(count, actor=_ACTOR, queue=_SOURCE_QUEUE))
    claimed = await pod.claim([_SOURCE_QUEUE], count)
    assert {job.id for job in claimed} == job_ids, (
        "setup: the source-queue round must claim every seeded row"
    )

    async with pod.deps.worker_pool.acquire() as conn:
        await move_actor_queue(conn, _ACTOR, _TARGET_QUEUE, schema=fleet.schema)

    for job in claimed:
        await pod.backend.mark_retry_after(
            job.id,
            pod.worker_id,
            timedelta(0),
            attempt=job.attempt,
            claim_epoch=job.claim_epoch,
        )

    rows = await fleet.fetch(
        'SELECT status::text AS status, queue, assignment_routed FROM "{schema}".jobs '
        "WHERE id = ANY($1::uuid[])",
        sorted(job_ids),
    )
    assert {(row["status"], row["queue"], row["assignment_routed"]) for row in rows} == {
        ("pending", _SOURCE_QUEUE, True)
    }, (
        "setup: a re-pend must return the rows to pending, routed by the new "
        "assignment, label unchanged"
    )
    return claimed


async def _queue_cap(
    pod: Pod, queue: str, *, slots: int, registry: RateLimitRegistry
) -> ConcurrencyReservation:
    """Store *queue*'s cap and register it in *registry* as the worker's
    refresh loop would, backed by the real ``reservation_slots`` bucket."""
    async with pod.deps.worker_pool.acquire() as conn:
        await set_queue_max_concurrent(conn, queue, slots, schema=pod.schema)
    reservation = ConcurrencyReservation(
        name=queue_concurrency_reservation_name(queue),
        slots=slots,
        lease=_LEASE,
        schema=pod.schema,
    )
    registry.register_queue_cap_reservation(reservation)
    return reservation


async def _bucket_holders(fleet: Fleet, queue: str) -> dict[int, UUID | None]:
    """``slot_index -> job_id`` for *queue*'s cap bucket (None = free)."""
    rows = await fleet.fetch(
        'SELECT slot_index, job_id FROM "{schema}".reservation_slots '
        "WHERE bucket_name = $1 ORDER BY slot_index",
        queue_concurrency_reservation_name(queue),
    )
    return {int(row["slot_index"]): row["job_id"] for row in rows}


async def _rows(fleet: Fleet, job_ids: Sequence[JobId]) -> dict[JobId, dict[str, Any]]:
    records = await fleet.fetch(
        "SELECT id, status::text AS status, queue, rate_limit_blocked_count, attempt, "
        "metadata->>'awaiting' AS awaiting FROM \"{schema}\".jobs "
        "WHERE id = ANY($1::uuid[])",
        sorted(job_ids),
    )
    return {record["id"]: dict(record) for record in records}


def _enqueue_args(*, queue: str, marker: str) -> EnqueueArgs:
    return EnqueueArgs(
        id=JobId(new_uuid()),
        actor=_ACTOR,
        queue=queue,
        payload={"marker": marker},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=datetime.now(UTC) - timedelta(seconds=1),
    )


async def test_claim_projects_the_routing_queue_and_ordinary_reads_do_not(pg_dsn: str) -> None:
    """``dispatch_batch`` is the only producer of ``claimed_routing_queue``:
    a re-pended row projects the actor's current assignment while a
    producer-placed row projects its own label, and ``get``/``list``/an
    enqueue round-trip leave the field ``None`` with ``queue`` unchanged."""
    schema = f"claim_routing_projection_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _SOURCE_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        moved = await _claimed_then_repended_after_move(fleet, pod, count=2)
        moved_ids = {job.id for job in moved}

        # A producer still placing rows on the actor's current queue: the
        # placement label governs its routing, so its projection is its own
        # label.
        placed = await fleet.enqueue(1, actor=_ACTOR, queue=_TARGET_QUEUE)

        claimed = await pod.claim([_TARGET_QUEUE], 10)
        by_id = {job.id: job for job in claimed}
        assert moved_ids | set(placed) <= set(by_id), (
            "the target queue's round must claim the re-pended tail and the producer-placed row"
        )
        for job_id in moved_ids:
            assert by_id[job_id].queue == _SOURCE_QUEUE
            assert by_id[job_id].claimed_routing_queue == _TARGET_QUEUE, (
                "a re-pended row's claimed_routing_queue must be the actor's "
                "current assignment, not the historical label it carries"
            )
        for job_id in placed:
            assert by_id[job_id].queue == _TARGET_QUEUE
            assert by_id[job_id].claimed_routing_queue == _TARGET_QUEUE

        # Non-claim reads carry no routing projection at all.
        for job_id in moved_ids:
            row = await pod.backend.get(job_id)
            assert row is not None
            assert row.queue == _SOURCE_QUEUE
            assert row.claimed_routing_queue is None, (
                "get() is not a claim-scoped read; it must not fabricate a "
                "routing queue for a pending moved-actor row"
            )

        listed = await pod.backend.list_jobs(JobFilter(actor=_ACTOR, limit=10))
        assert listed, "setup: the actor's rows must be listed"
        assert all(row.claimed_routing_queue is None for row in listed)

        enqueued = await pod.backend.enqueue(
            _enqueue_args(queue=_SOURCE_QUEUE, marker="enqueue-read")
        )
        assert enqueued.queue == _SOURCE_QUEUE
        assert enqueued.claimed_routing_queue is None


@pytest.mark.parametrize(
    "subscribed",
    [(_TARGET_QUEUE,), (_SOURCE_QUEUE, _TARGET_QUEUE)],
    ids=["target_only", "source_and_target"],
)
async def test_vanilla_admission_enforces_the_routing_queues_cap(
    pg_dsn: str, subscribed: tuple[str, ...]
) -> None:
    """Moving an actor ``A -> B`` and re-pending rows labelled ``A``: vanilla
    admission enforces ``B``'s ``max_concurrent`` cap, names ``B``'s bucket
    on a denial, frees the slot on completion, and ignores a saturated
    retired ``A``. The actor keeps seeing ``A``."""
    schema = f"claim_routing_admission_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _SOURCE_QUEUE),),
        # One consumer slot, matching the one-slot cap under test, keeps the
        # denial's local re-probe budget (two attempts per slot) short.
        settings_overrides={"max_concurrency": "1"},
    ) as fleet:
        pod = fleet.pod("pod-1")
        registry = RateLimitRegistry()

        moved = await _claimed_then_repended_after_move(fleet, pod, count=3)
        moved_ids = [job.id for job in moved]

        # B's cap is enforced by admission; A is retired but still capped
        # and saturated, which must not throttle rows routed through B.
        await _queue_cap(pod, _TARGET_QUEUE, slots=1, registry=registry)
        source_cap = await _queue_cap(pod, _SOURCE_QUEUE, slots=1, registry=registry)
        if _SOURCE_QUEUE not in subscribed:
            # A target-only worker's refresh never loads the retired queue's
            # reservation; its durable holder still participates in claim SQL.
            registry.unregister_queue_cap_reservation(source_cap.name)
        # A separate producer-placed row remains running on the retired queue
        # and holds its only slot. Neither the claim-time damper nor post-claim
        # admission may bind the moved rows to that saturated historical label.
        await fleet.enqueue(1, actor=_ACTOR, queue=_SOURCE_QUEUE)
        (source_holder,) = await pod.claim([_SOURCE_QUEUE], 1)
        await source_cap.acquire(source_holder.id, pod.worker_id, pod.deps.worker_pool)

        claimed = await pod.claim(list(subscribed), 10)
        by_id = {job.id: job for job in claimed}
        assert set(moved_ids) <= set(by_id), (
            f"a round subscribed to {subscribed} must claim the re-pended tail "
            "routed through the actor's assignment"
        )
        assert all(by_id[job_id].queue == _SOURCE_QUEUE for job_id in moved_ids)
        assert all(by_id[job_id].claimed_routing_queue == _TARGET_QUEUE for job_id in moved_ids)

        holder, denied, later = (by_id[job_id] for job_id in moved_ids)
        handler = _Handler(hold_job_id=holder.id)
        holder_task = asyncio.create_task(
            _dispatch(pod, holder, handler=handler, registry=registry)
        )
        try:
            await asyncio.wait_for(handler.holding.wait(), timeout=10.0)
            assert await _bucket_holders(fleet, _TARGET_QUEUE) == {0: holder.id}, (
                "the admitted job must hold the routing queue's only cap slot"
            )

            denied_outcome = await _dispatch(pod, denied, handler=handler, registry=registry)
            assert denied_outcome == "scheduled", (
                "the second job on the capped routing queue must be denied and rescheduled, not run"
            )

            # The holder finishes, freeing the cap's only slot.
            handler.release.set()
            holder_outcome = await asyncio.wait_for(holder_task, timeout=10.0)
            assert holder_outcome == "succeeded"
        finally:
            if not holder_task.done():
                handler.release.set()
                holder_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await holder_task

        rows = await _rows(fleet, moved_ids)
        assert rows[holder.id]["status"] == "succeeded"
        assert rows[denied.id]["awaiting"] == (
            f"reservation:{queue_concurrency_reservation_name(_TARGET_QUEUE)}"
        ), (
            "the denial must name the ROUTING queue's cap bucket; naming the "
            "retired label's bucket is the queue-cap bypass this pins"
        )
        assert int(rows[denied.id]["rate_limit_blocked_count"]) == 1

        # The freed slot admits the next queued job cleanly.
        later_outcome = await _dispatch(pod, later, handler=handler, registry=registry)
        assert later_outcome == "succeeded"

        # The cap is what bounded the actor's concurrency: never two at once.
        assert handler.peak == 1, (
            f"{handler.peak} moved-actor jobs ran concurrently against "
            f"{_TARGET_QUEUE!r}'s one-slot cap"
        )
        assert set(handler.observed_queue) == {holder.id, later.id}
        assert set(handler.observed_queue.values()) == {_SOURCE_QUEUE}, (
            "the job context must keep the row's historical queue label"
        )

        rows = await _rows(fleet, moved_ids)
        assert {row["queue"] for row in rows.values()} == {_SOURCE_QUEUE}, (
            "jobs.queue is the immutable historical placement label and must "
            "never be rewritten by dispatch or admission"
        )
        # The denial was admission control, not a failed attempt.
        assert int(rows[denied.id]["attempt"]) == 1

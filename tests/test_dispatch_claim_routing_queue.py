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

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.actor_config_ops import move_actor_queue
from taskq.backend._protocol import EnqueueArgs, JobFilter, JobId, JobRow
from taskq.backend.clock import SystemClock
from taskq.constants import queue_partition_bucket_name
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation, sync_slots
from taskq.worker.queue_caps import refresh_subscribed_queue_caps
from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode
from tests._dispatch_admission import (
    QueueObservingHandler,
    dispatch_claimed_row,
    register_pg_queue_cap,
)
from tests._fleet import Fleet, Pod, fleet_actor_config, open_fleet

pytestmark = pytest.mark.integration

_ACTOR = "claim_routing_actor"
_SOURCE_QUEUE = "claim_routing_source"
_TARGET_QUEUE = "claim_routing_target"
_LEASE = timedelta(minutes=5)


async def _claimed_then_repended_after_move(fleet: Fleet, pod: Pod, *, count: int) -> list[JobRow]:
    """Enqueue *count* jobs on the source queue, then route them through the
    moved-actor tail (see :func:`_claim_then_repend_routed`)."""
    job_ids = await fleet.enqueue(count, actor=_ACTOR, queue=_SOURCE_QUEUE)
    return await _claim_then_repend_routed(fleet, pod, job_ids)


async def _claim_then_repend_routed(
    fleet: Fleet, pod: Pod, job_ids: Sequence[JobId]
) -> list[JobRow]:
    """Claim the already-enqueued *job_ids*, move the actor to the target
    queue, then hand the claimed rows back through the production re-pend path.

    The result is the moved-actor tail the routing contract is about: rows
    still labelled with the retired source queue, due, and
    ``assignment_routed`` so dispatch follows the actor's new assignment.
    """
    claimed = await pod.claim([_SOURCE_QUEUE], len(job_ids))
    assert {job.id for job in claimed} == set(job_ids), (
        "setup: the source-queue round must claim every seeded row"
    )

    conn = await asyncpg.connect(fleet.dsn)
    try:
        await move_actor_queue(conn, _ACTOR, _TARGET_QUEUE, schema=fleet.schema)
    finally:
        if not conn.is_closed():
            await conn.close()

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


async def _partition_holders(fleet: Fleet, queue: str, fairness_key: str) -> dict[int, UUID | None]:
    """``slot_index -> job_id`` for one partition bucket of *queue*."""
    rows = await fleet.fetch(
        'SELECT slot_index, job_id FROM "{schema}".reservation_slots '
        "WHERE bucket_name = $1 ORDER BY slot_index",
        queue_partition_bucket_name(queue, fairness_key),
    )
    return {int(row["slot_index"]): row["job_id"] for row in rows}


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
        # One consumer slot matches the one-slot cap under test; the denial's
        # fixed local re-probe budget does not scale with consumer count.
        settings_overrides={"max_concurrency": "1"},
    ) as fleet:
        pod = fleet.pod("pod-1")
        registry = RateLimitRegistry()

        moved = await _claimed_then_repended_after_move(fleet, pod, count=3)
        moved_ids = [job.id for job in moved]

        # B's cap is enforced by admission; A is retired but still capped
        # and saturated, which must not throttle rows routed through B.
        await register_pg_queue_cap(
            pod.deps.worker_pool,
            pod.schema,
            _TARGET_QUEUE,
            slots=1,
            lease=_LEASE,
            registry=registry,
        )
        source_cap = await register_pg_queue_cap(
            pod.deps.worker_pool,
            pod.schema,
            _SOURCE_QUEUE,
            slots=1,
            lease=_LEASE,
            registry=registry,
        )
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
        handler = QueueObservingHandler(hold_job_id=holder.id)
        holder_task = asyncio.create_task(
            dispatch_claimed_row(
                backend=pod.backend,
                deps=pod.deps,
                job=holder,
                worker_id=pod.worker_id,
                actor_name=_ACTOR,
                actor_queue=_SOURCE_QUEUE,
                handler=handler,
                registry=registry,
                clock=SystemClock(),
                actor_config=fleet_actor_config(),
            )
        )
        try:
            await asyncio.wait_for(handler.holding.wait(), timeout=10.0)
            assert await _bucket_holders(fleet, _TARGET_QUEUE) == {0: holder.id}, (
                "the admitted job must hold the routing queue's only cap slot"
            )

            denied_outcome = await dispatch_claimed_row(
                backend=pod.backend,
                deps=pod.deps,
                job=denied,
                worker_id=pod.worker_id,
                actor_name=_ACTOR,
                actor_queue=_SOURCE_QUEUE,
                handler=handler,
                registry=registry,
                clock=SystemClock(),
                actor_config=fleet_actor_config(),
            )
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
        later_outcome = await dispatch_claimed_row(
            backend=pod.backend,
            deps=pod.deps,
            job=later,
            worker_id=pod.worker_id,
            actor_name=_ACTOR,
            actor_queue=_SOURCE_QUEUE,
            handler=handler,
            registry=registry,
            clock=SystemClock(),
            actor_config=fleet_actor_config(),
        )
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


async def test_vanilla_admission_enforces_the_routing_queues_partition_budget(
    pg_dsn: str,
) -> None:
    """Moving an actor ``A -> B`` and re-pending rows labelled ``A``: vanilla
    admission enforces ``B``'s ``max_concurrent_per_key`` for each row's
    fairness key. A saturated tenant partition on ``B`` denies the second row of
    that tenant and names ``B``'s partition bucket, a second tenant of the same
    queue is admitted concurrently, the freed slot admits the denied row, and a
    saturated tenant partition on the retired label ``A`` never binds any of
    them. The job context keeps seeing ``A``.

    Mutation target: the dispatch call site's admission queue and fairness key.
    Admission built for the row's historical label, or with the key dropped,
    takes ``A``'s saturated bucket or ``B``'s unkeyed ``__null__`` bucket here
    instead of ``B``'s per-tenant bucket, and this test fails.
    """
    schema = f"claim_routing_partition_{new_base62()}".lower()
    noisy_key, quiet_key = "tenant-noisy", "tenant-quiet"
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_ACTOR, _SOURCE_QUEUE),),
        settings_overrides={"max_concurrency": "1"},
    ) as fleet:
        pod = fleet.pod("pod-1")
        registry = RateLimitRegistry()

        noisy_ids = await fleet.enqueue(
            2, actor=_ACTOR, queue=_SOURCE_QUEUE, fairness_key=noisy_key
        )
        quiet_ids = await fleet.enqueue(
            1, actor=_ACTOR, queue=_SOURCE_QUEUE, fairness_key=quiet_key
        )
        moved = await _claim_then_repend_routed(fleet, pod, [*noisy_ids, *quiet_ids])
        moved_ids = [job.id for job in moved]

        # The operator's writes, through the worker's own queue-config seam, and
        # the policy the worker's real refresh pass publishes from the same read.
        # Both queues are capped at one slot per tenant; only B's budget may bind.
        async with pod.deps.worker_pool.acquire() as conn:
            await set_queue_mode(conn, _TARGET_QUEUE, "round_robin", schema=pod.schema)
            await set_queue_max_concurrent_per_key(conn, _TARGET_QUEUE, 1, schema=pod.schema)
            await set_queue_mode(conn, _SOURCE_QUEUE, "round_robin", schema=pod.schema)
            await set_queue_max_concurrent_per_key(conn, _SOURCE_QUEUE, 1, schema=pod.schema)
        await refresh_subscribed_queue_caps(
            pod.deps.dispatcher_pool,
            registry,
            [_TARGET_QUEUE, _SOURCE_QUEUE],
            lease=_LEASE,
            schema=pod.schema,
            acquire_timeout=pod.deps.settings.dispatcher_command_timeout,
        )
        assert registry.queue_partition_policy(_TARGET_QUEUE) is not None, (
            "the worker's own config refresh must publish the stored policy; a test "
            "that published it itself would pass with the producer broken"
        )
        # A running row on the retired label holds its only tenant-noisy slot,
        # so a label-routed admission would deny the moved rows instead of
        # enforcing B's budget.
        label_bucket = queue_partition_bucket_name(_SOURCE_QUEUE, noisy_key)
        label_holder = ConcurrencyReservation(
            name=label_bucket, slots=1, lease=_LEASE, schema=pod.schema
        )
        await sync_slots([label_holder], pod.deps.worker_pool, schema=pod.schema)
        label_job_id = JobId(new_uuid())
        await label_holder.acquire(label_job_id, pod.worker_id, pod.deps.worker_pool)

        claimed = await pod.claim([_TARGET_QUEUE], 10)
        by_id = {job.id: job for job in claimed}
        assert set(moved_ids) <= set(by_id), (
            "a round subscribed to the target must claim the re-pended tail routed "
            "through the actor's assignment"
        )
        assert all(by_id[job_id].claimed_routing_queue == _TARGET_QUEUE for job_id in moved_ids)
        assert {by_id[job_id].fairness_key for job_id in moved_ids} == {noisy_key, quiet_key}
        holder, denied = (by_id[job_id] for job_id in noisy_ids)
        (quiet,) = (by_id[job_id] for job_id in quiet_ids)

        handler = QueueObservingHandler(hold_job_id=holder.id)
        holder_task = asyncio.create_task(
            dispatch_claimed_row(
                backend=pod.backend,
                deps=pod.deps,
                job=holder,
                worker_id=pod.worker_id,
                actor_name=_ACTOR,
                actor_queue=_SOURCE_QUEUE,
                handler=handler,
                registry=registry,
                clock=SystemClock(),
                actor_config=fleet_actor_config(),
            )
        )
        try:
            await asyncio.wait_for(handler.holding.wait(), timeout=10.0)
            assert await _partition_holders(fleet, _TARGET_QUEUE, noisy_key) == {0: holder.id}, (
                "the admitted row must hold the ROUTING queue's tenant-noisy slot"
            )
            assert await _partition_holders(fleet, _SOURCE_QUEUE, noisy_key) == {0: label_job_id}, (
                "no admitted row may take a slot on the retired label's partition"
            )

            denied_outcome = await dispatch_claimed_row(
                backend=pod.backend,
                deps=pod.deps,
                job=denied,
                worker_id=pod.worker_id,
                actor_name=_ACTOR,
                actor_queue=_SOURCE_QUEUE,
                handler=handler,
                registry=registry,
                clock=SystemClock(),
                actor_config=fleet_actor_config(),
            )
            assert denied_outcome == "scheduled", (
                "the second row of a saturated tenant on the routing queue must be "
                "denied and rescheduled, not run"
            )

            # A different tenant of the same queue has its own budget.
            quiet_outcome = await dispatch_claimed_row(
                backend=pod.backend,
                deps=pod.deps,
                job=quiet,
                worker_id=pod.worker_id,
                actor_name=_ACTOR,
                actor_queue=_SOURCE_QUEUE,
                handler=handler,
                registry=registry,
                clock=SystemClock(),
                actor_config=fleet_actor_config(),
            )
            assert quiet_outcome == "succeeded"
            assert await _partition_holders(fleet, _TARGET_QUEUE, quiet_key) == {0: None}, (
                "the quiet tenant's slot is taken and handed back by its own row"
            )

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
        target_noisy_bucket = queue_partition_bucket_name(_TARGET_QUEUE, noisy_key)
        assert rows[denied.id]["awaiting"] == f"reservation:{target_noisy_bucket}", (
            "the denial must name the ROUTING queue's partition bucket; naming the "
            "retired label's bucket or the unkeyed bucket is the budget bypass this pins"
        )
        assert int(rows[denied.id]["rate_limit_blocked_count"]) == 1
        assert int(rows[denied.id]["attempt"]) == 1, (
            "the denial was admission control, not a failed attempt"
        )
        assert {row["queue"] for row in rows.values()} == {_SOURCE_QUEUE}, (
            "jobs.queue is the immutable historical placement label"
        )

        # The holder's completion hands its slot back to the bucket, free for
        # the tenant's next claim.
        assert await _partition_holders(fleet, _TARGET_QUEUE, noisy_key) == {0: None}, (
            "the holder's release must free the routing queue's tenant slot"
        )

        assert handler.peak == 2, (
            f"{handler.peak} moved-actor jobs ran concurrently: B's one-slot tenant "
            "budget bounds each tenant separately, so the quiet tenant runs beside "
            "the noisy holder while the noisy tenant never runs twice"
        )
        assert set(handler.observed_queue.values()) == {_SOURCE_QUEUE}, (
            "the job context must keep the row's historical queue label"
        )

"""Consumer-slot isolation and slot-release recovery for saturated actors.

TaskQ workers drain subscribed queues through one shared pool of
``max_concurrency`` consumer coroutines. Admission happens in two layers:
the claim SQL in ``src/taskq/backend/_dispatch_sql.py`` and the post-claim
``acquire_for_actor`` check in ``consume_one_job``.

To stop an actor stuck on an exhausted static ``ConcurrencyReservation``
from spending consumer turns on doomed claim-deny-snooze cycles, the claim
SQL derives live ``reservation_holdings`` and ``reservation_headroom`` and
caps admission for full buckets to zero. This test verifies both halves of
that contract against PostgreSQL:

1. While a holder pod holds the single reservation slot, a large pending
   flood for the saturated actor sits ahead of healthy jobs on the same
   queue. Every healthy job drains through the shared consumer pool with
   zero saturated claims, zero saturated consumer turns, zero denials, and
   the entire saturated flood left untouched in ``pending``.
2. As soon as the holder finishes and releases the slot, the gate re-opens
   and the saturated actor resumes claiming and completing jobs from its
   pending backlog.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field
from datetime import timedelta

import asyncpg
import pytest

from taskq._ids import new_base62
from taskq.backend._protocol import JobRow
from taskq.backend.clock import SystemClock
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.worker._consumer import consume_one_job
from tests._fleet import FleetPayload, Pod, fleet_actor_config, open_fleet

pytestmark = [pytest.mark.integration]

_QUEUE = "fleet_saturation_isolation_q"
_SATURATED_ACTOR = "saturation_isolation_saturated"
_HEALTHY_ACTOR = "saturation_isolation_healthy"
_RESERVATION_NAME = "saturation_isolation_slot"

_MAX_CONCURRENCY = 4
_N_FLOOD_JOBS = 120
_N_HEALTHY_JOBS = 120
_N_RECOVERY_COMPLETIONS = 10
_PHASE_TIMEOUT_SECONDS = 30.0


@dataclass(slots=True)
class _DrainStats:
    claimed_by_actor: dict[str, int] = field(default_factory=dict)
    consumer_turns_by_actor: dict[str, int] = field(default_factory=dict)
    succeeded_by_actor: dict[str, int] = field(default_factory=dict)


async def _noop_actor(_row: JobRow, _ctx: object) -> None:
    return None


async def _drain_until(
    pod: Pod,
    *,
    registry: RateLimitRegistry,
    reservation_name: str,
    target_actor: str,
    target_completions: int,
) -> _DrainStats:
    """Run one shared ``_MAX_CONCURRENCY`` worker pool until *target_actor*
    reaches *target_completions* succeeded jobs, then stop cleanly.
    """
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=_MAX_CONCURRENCY)
    stop_producer = asyncio.Event()
    stop_consumers = asyncio.Event()
    done = asyncio.Event()
    stats = _DrainStats()
    in_flight = 0
    task_error: BaseException | None = None

    def _on_task_done(task: asyncio.Task[None]) -> None:
        nonlocal task_error
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None and task_error is None:
            task_error = exc
            stop_producer.set()
            done.set()

    async def producer() -> None:
        while not stop_producer.is_set():
            available = _MAX_CONCURRENCY - local_queue.qsize() - in_flight
            if available <= 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_producer.wait(), timeout=0.01)
                continue
            claimed = await pod.claim([_QUEUE], available)
            for job in claimed:
                stats.claimed_by_actor[job.actor] = stats.claimed_by_actor.get(job.actor, 0) + 1
                local_queue.put_nowait(job)
            if not claimed:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_producer.wait(), timeout=0.02)

    async def consumer() -> None:
        nonlocal in_flight
        while not stop_consumers.is_set():
            try:
                job = await asyncio.wait_for(local_queue.get(), timeout=0.02)
            except TimeoutError:
                continue
            in_flight += 1
            try:
                stats.consumer_turns_by_actor[job.actor] = (
                    stats.consumer_turns_by_actor.get(job.actor, 0) + 1
                )

                # Only the saturated actor declares the reservation; the healthy
                # actor carries no reservation lookup, matching production wiring.
                rl_registry: RateLimitRegistry | None = None
                rl_reservations: list[str] | None = None
                rl_pool: asyncpg.Pool | None = None
                if job.actor == _SATURATED_ACTOR:
                    rl_registry = registry
                    rl_reservations = [reservation_name]
                    rl_pool = pod.deps.worker_pool

                outcome = await consume_one_job(
                    pod.backend,
                    job,
                    pod.worker_id,
                    deps=pod.deps,
                    run_actor=_noop_actor,
                    actor_config=fleet_actor_config(),
                    payload_type=FleetPayload,
                    clock=SystemClock(),
                    active_jobs=pod.deps.active_jobs,
                    rate_limit_registry=rl_registry,
                    reservations=rl_reservations,
                    worker_pool=rl_pool,
                )

                if outcome == "succeeded":
                    completed = stats.succeeded_by_actor.get(job.actor, 0) + 1
                    stats.succeeded_by_actor[job.actor] = completed
                    if job.actor == target_actor and completed >= target_completions:
                        stop_producer.set()
                        done.set()
            finally:
                in_flight -= 1

    prod_task = asyncio.create_task(producer())
    prod_task.add_done_callback(_on_task_done)
    cons_tasks = [asyncio.create_task(consumer()) for _ in range(_MAX_CONCURRENCY)]
    for task in cons_tasks:
        task.add_done_callback(_on_task_done)

    try:
        await asyncio.wait_for(done.wait(), timeout=_PHASE_TIMEOUT_SECONDS)
    finally:
        stop_producer.set()
        try:
            await asyncio.wait_for(prod_task, timeout=5.0)
        except (TimeoutError, asyncio.CancelledError):
            prod_task.cancel()
            await asyncio.gather(prod_task, return_exceptions=True)

        stop_consumers.set()
        try:
            await asyncio.wait_for(asyncio.gather(*cons_tasks), timeout=5.0)
        except (TimeoutError, asyncio.CancelledError):
            for task in cons_tasks:
                task.cancel()
            await asyncio.gather(*cons_tasks, return_exceptions=True)

    if task_error is not None:
        raise task_error
    return stats


async def test_saturated_actor_is_isolated_from_healthy_consumer_pool_and_recovers(
    pg_dsn: str,
) -> None:
    """A saturated actor must not spend shared consumer slots while its
    reservation is full, and must resume claiming immediately once capacity
    frees.
    """
    schema = f"fleet_sat_iso_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-holder", "pod-1"),
        actors=((_HEALTHY_ACTOR, _QUEUE), (_SATURATED_ACTOR, _QUEUE)),
    ) as fleet:
        holder_pod = fleet.pod("pod-holder")
        worker_pod = fleet.pod("pod-1")

        registry = RateLimitRegistry()
        reservation = ConcurrencyReservation(
            name=_RESERVATION_NAME,
            slots=1,
            lease=timedelta(minutes=10),
            schema=fleet.schema,
        )
        await reservation.ensure_slots(holder_pod.deps.worker_pool)
        registry.register(reservation)

        hog_acquired = asyncio.Event()
        release_hog = asyncio.Event()
        hog_task: asyncio.Task[str] | None = None

        try:
            # Phase A setup: hold the single reservation slot on pod-holder via a
            # real running job so pod-1 devotes all _MAX_CONCURRENCY consumers to
            # the contended drain.
            (hog_job_id,) = await fleet.enqueue(1, actor=_SATURATED_ACTOR, queue=_QUEUE)
            claimed_hog = await holder_pod.claim([_QUEUE], 1)
            assert len(claimed_hog) == 1
            assert claimed_hog[0].id == hog_job_id

            async def _hog_until_released(_row: JobRow, _ctx: object) -> None:
                hog_acquired.set()
                await release_hog.wait()

            hog_task = asyncio.create_task(
                consume_one_job(
                    holder_pod.backend,
                    claimed_hog[0],
                    holder_pod.worker_id,
                    deps=holder_pod.deps,
                    run_actor=_hog_until_released,
                    actor_config=fleet_actor_config(),
                    payload_type=FleetPayload,
                    clock=SystemClock(),
                    active_jobs=holder_pod.deps.active_jobs,
                    rate_limit_registry=registry,
                    reservations=[_RESERVATION_NAME],
                    worker_pool=holder_pod.deps.worker_pool,
                )
            )
            await asyncio.wait_for(hog_acquired.wait(), timeout=_PHASE_TIMEOUT_SECONDS)

            held_rows = await fleet.fetch(
                'SELECT job_id, held_by_worker_id FROM "{schema}".reservation_slots '
                "WHERE bucket_name = $1 AND job_id IS NOT NULL",
                _RESERVATION_NAME,
            )
            assert len(held_rows) == 1
            assert held_rows[0]["job_id"] == hog_job_id
            assert held_rows[0]["held_by_worker_id"] == holder_pod.worker_id

            # Enqueue the saturated flood ahead of the healthy batch so saturated
            # rows sort first by (scheduled_at, id) on the shared queue.
            flood_ids = await fleet.enqueue(_N_FLOOD_JOBS, actor=_SATURATED_ACTOR, queue=_QUEUE)
            await fleet.enqueue(_N_HEALTHY_JOBS, actor=_HEALTHY_ACTOR, queue=_QUEUE)

            # Phase A: drain every healthy job on pod-1 while the slot stays full.
            phase_a = await _drain_until(
                worker_pod,
                registry=registry,
                reservation_name=_RESERVATION_NAME,
                target_actor=_HEALTHY_ACTOR,
                target_completions=_N_HEALTHY_JOBS,
            )

            healthy_completed = phase_a.succeeded_by_actor.get(_HEALTHY_ACTOR, 0)
            saturated_claims_during_drain = phase_a.claimed_by_actor.get(_SATURATED_ACTOR, 0)
            saturated_turns_during_drain = phase_a.consumer_turns_by_actor.get(_SATURATED_ACTOR, 0)

            assert healthy_completed == _N_HEALTHY_JOBS, (
                f"expected {_N_HEALTHY_JOBS} healthy completions, got {healthy_completed}"
            )
            assert saturated_claims_during_drain == 0, (
                f"expected 0 saturated claims while reservation slot was full, "
                f"got {saturated_claims_during_drain}"
            )
            assert saturated_turns_during_drain == 0, (
                f"expected 0 consumer turns spent on the saturated actor while its "
                f"reservation slot was full, got {saturated_turns_during_drain}"
            )

            denied_rows = await fleet.fetch(
                'SELECT count(*) AS n FROM "{schema}".jobs '
                "WHERE actor = $1 AND rate_limit_blocked_count > 0",
                _SATURATED_ACTOR,
            )
            denied_during_drain = int(denied_rows[0]["n"])
            assert denied_during_drain == 0, (
                f"{denied_during_drain} saturated jobs were claimed and denied while the "
                "reservation slot was full"
            )

            flood_status_rows = await fleet.fetch(
                'SELECT status, count(*) AS n FROM "{schema}".jobs '
                "WHERE id = ANY($1::uuid[]) GROUP BY status",
                list(flood_ids),
            )
            flood_statuses = {str(row["status"]): int(row["n"]) for row in flood_status_rows}
            assert flood_statuses == {"pending": _N_FLOOD_JOBS}, (
                f"expected all {_N_FLOOD_JOBS} saturated flood rows to stay pending "
                f"during the healthy drain, got {flood_statuses!r}"
            )

            # Phase B: release the held slot and verify the saturated actor resumes
            # claiming and completing jobs immediately (no starvation inversion).
            release_hog.set()
            hog_outcome = await asyncio.wait_for(hog_task, timeout=_PHASE_TIMEOUT_SECONDS)
            hog_task = None
            assert hog_outcome == "succeeded"

            phase_b = await _drain_until(
                worker_pod,
                registry=registry,
                reservation_name=_RESERVATION_NAME,
                target_actor=_SATURATED_ACTOR,
                target_completions=_N_RECOVERY_COMPLETIONS,
            )

            saturated_recovered = phase_b.succeeded_by_actor.get(_SATURATED_ACTOR, 0)
            assert saturated_recovered >= _N_RECOVERY_COMPLETIONS, (
                f"expected at least {_N_RECOVERY_COMPLETIONS} saturated completions after "
                f"slot release, got {saturated_recovered}"
            )

            recovered_rows = await fleet.fetch(
                'SELECT count(*) AS n FROM "{schema}".jobs '
                "WHERE id = ANY($1::uuid[]) AND status = 'succeeded'",
                list(flood_ids),
            )
            persisted_recovered = int(recovered_rows[0]["n"])
            assert persisted_recovered >= _N_RECOVERY_COMPLETIONS, (
                f"expected at least {_N_RECOVERY_COMPLETIONS} flood rows persisted as "
                f"succeeded after slot release, got {persisted_recovered}"
            )
        finally:
            release_hog.set()
            if hog_task is not None:
                if not hog_task.done():
                    try:
                        await asyncio.wait_for(hog_task, timeout=5.0)
                    except TimeoutError:
                        hog_task.cancel()
                        await asyncio.gather(hog_task, return_exceptions=True)
                else:
                    await asyncio.gather(hog_task, return_exceptions=True)

"""Claim-time reservation headroom: a reservation-saturated actor's rows
are not claimed into consumer slots that can only deny them.

The dispatch CTE (``src/taskq/backend/_dispatch_sql.py``,
``reservation_holdings`` / ``reservation_headroom``) folds live
reservation-slot occupancy into per-actor admission, derived from holder
state alone (``reservation_slots.job_id`` → ``jobs.actor`` - the database
carries no actor→bucket declaration mapping). The contract pinned
here, through the production claim path:

* an actor whose every held STATIC bucket is full is admitted nothing:
  its pending rows stay pending instead of churning a shared consumer
  coroutine per row into a denied ``acquire_for_actor`` (the measured
  25-45% neighbour-throughput regression of the un-gated shape);
* the gate is a damper, not an authority: the post-claim acquire remains
  the decision of record, the first claim of a never-running actor is
  never gated (NULL headroom leaves the residual untouched), and the
  moment capacity frees - release, or lease expiry, which the acquire
  path treats as acquirable - the actor's rows flow again (no starvation
  inversion);
* a co-located actor sharing the queue is untouched throughout;
* a partially free held bucket bounds the candidate window to
  headroom x oversample, never to zero.

Two scoping rules extend the contract:

* KEYED buckets are excluded from the claim-time fold: their concrete
  names are payload-derived per job (``f"{base_name}:{key}"``), so the
  claim cannot know which pending row needs which key; one saturated
  tenant must not block every other tenant of the same actor. Their caps
  stay enforced where the key IS known: the consumer's post-claim
  ``acquire_for_actor`` resolves the concrete name from the validated
  payload and denies (snooze) when that key's bucket is full, pinned
  here end-to-end (a saturated tenant's extra jobs deny while its
  sibling tenant's jobs complete).
* QUEUE-CAP buckets fold per (actor, queue), not per actor: the
  fleet-wide queue cap binds per queue, so queue X's saturation must not
  zero the same actor's claims on queue Y. Both routing arms carry the
  fold: a re-pended row is damped on the queue its actor's assignment
  routes it through, never on its historical label.
* PARTITION buckets fold per (queue, fairness key), through the
  ``partition_headroom`` CTE: a round-robin
  queue's ``max_concurrent_per_key`` budget binds one tenant's live
  slots, so a saturated tenant is admitted nothing while its
  neighbours on the same queue keep flowing. Absent means full
  headroom (a never-held or idle tenant is admitted on its first
  claim), an expired lease and a row above the cap are not occupancy,
  and the bucket identity is the UTF-8 SHA-256 digest of the
  ``COALESCE(fairness_key, '__null__')`` partition that both backends
  hash (tests/test_dispatch_partition_headroom_plan.py pins the plan
  shape).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel

from taskq._ids import new_base62, new_uuid
from taskq.backend._protocol import EnqueueArgs, JobId, JobRow
from taskq.backend.clock import SystemClock
from taskq.constants import normalize_fairness_key, queue_partition_bucket_name
from taskq.ratelimit.refs import KeyedReservationRef, QueuePartitionPolicy
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.worker._consumer import consume_one_job
from taskq.worker.queue_ops import set_queue_max_concurrent_per_key, set_queue_mode
from tests._fleet import Fleet, fleet_actor_config, open_fleet

pytestmark = pytest.mark.integration

_QUEUE = "headroom_q"
_QUEUE_ALT = "headroom_alt_q"
_SATURATED = "headroom_saturated"
_HEALTHY = "headroom_healthy"


async def _held_reservation(
    fleet: Fleet,
    *,
    slots: int,
    keyed: bool = False,
    name: str | None = None,
) -> ConcurrencyReservation:
    reservation = ConcurrencyReservation(
        name=name or f"headroom_slot_{new_base62()}".lower(),
        slots=slots,
        lease=timedelta(minutes=10),
        schema=fleet.schema,
        keyed=keyed,
    )
    await reservation.ensure_slots(fleet.any_pod().deps.worker_pool)
    return reservation


async def test_full_held_bucket_excludes_actor_until_capacity_frees(pg_dsn: str) -> None:
    """While the actor's only slot is live-held, its pending rows are not
    claimed; the moment the slot frees, they are."""
    schema = f"headroom_gate_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE), (_HEALTHY, _QUEUE)),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = await _held_reservation(fleet, slots=1)

        # The first claim of a never-running actor is never gated: the
        # holder job itself must be claimable, or capacity could never be
        # taken in the first place.
        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 4)
        assert [job.id for job in first] == [holder_id]
        slot = await reservation.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        saturated_ids = set(await fleet.enqueue(5, actor=_SATURATED, queue=_QUEUE))
        healthy_ids = set(await fleet.enqueue(3, actor=_HEALTHY, queue=_QUEUE))

        claimed = await pod.claim([_QUEUE], 10)
        assert {job.id for job in claimed} == healthy_ids, (
            "the saturated actor's rows must not be claimed while its only "
            "reservation bucket is full - each would be claimed straight into "
            "a denied acquire, churning a shared consumer slot per row"
        )
        # The gated rows were never touched: still pending, never claimed.
        states = await fleet.job_states()
        assert all(states[job_id] == "pending" for job_id in saturated_ids)

        # Capacity frees: the gate opens on the same live state the
        # acquire path reads, so the actor drains immediately.
        await reservation.release(slot, pod.worker_id, pod.deps.worker_pool)
        claimed_after = await pod.claim([_QUEUE], 10)
        assert {job.id for job in claimed_after} == saturated_ids, (
            "a saturated actor whose capacity freed must be claimed again - "
            "the gate is a damper against un-runnable claims, never a "
            "starvation mechanism"
        )


async def test_expired_lease_does_not_gate(pg_dsn: str) -> None:
    """An expired-lease slot is acquirable (the acquire CTE hands it out
    on the spot), so it must not close the gate either - the claim's
    occupancy read is the acquire path's own free/held definition."""
    schema = f"headroom_expired_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = await _held_reservation(fleet, slots=1)

        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 1)
        assert len(first) == 1
        await reservation.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)
        # The holder's worker vanishes without a release: the lease runs
        # out, which is the design's abandonment signal.
        await fleet.fetch(
            'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1",
            reservation.name,
        )

        saturated_ids = set(await fleet.enqueue(3, actor=_SATURATED, queue=_QUEUE))
        claimed = await pod.claim([_QUEUE], 10)
        assert saturated_ids <= {job.id for job in claimed}, (
            "an expired-lease slot is acquirable capacity; treating it as "
            "held would strand the actor behind a dead holder's lease row"
        )


async def test_gate_covers_both_routing_arms(pg_dsn: str) -> None:
    """A re-pended saturated-actor row (assignment_routed=true - the shape
    a denied job returns in) is gated exactly like a producer-placed one:
    the fold sits in both capacity CTEs, so neither routing arm leaks a
    claim into a consumer slot while the bucket is full."""
    schema = f"headroom_arms_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE), (_HEALTHY, _QUEUE)),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = await _held_reservation(fleet, slots=1)

        # Holder takes the slot; one further saturated row stays
        # producer-placed, one is re-pended (assignment_routed - the
        # routing contract's marker for a row a re-pend path handed back).
        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 1)
        assert len(first) == 1
        slot = await reservation.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        (label_routed_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        (repended_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        await fleet.fetch(
            'UPDATE "{schema}".jobs SET assignment_routed = true, started_at = clock_timestamp() '
            "WHERE id = $1",
            repended_id,
        )
        (healthy_id,) = await fleet.enqueue(1, actor=_HEALTHY, queue=_QUEUE)

        claimed = await pod.claim([_QUEUE], 10)
        assert {job.id for job in claimed} == {healthy_id}, (
            "while the bucket is full, neither the producer-placed nor the "
            "re-pended saturated row may be claimed - the gate lives in "
            "per_actor_capacity AND repend_capacity"
        )
        states = await fleet.job_states()
        assert states[label_routed_id] == "pending" and states[repended_id] == "pending"

        await reservation.release(slot, pod.worker_id, pod.deps.worker_pool)
        claimed_after = await pod.claim([_QUEUE], 10)
        assert {label_routed_id, repended_id} <= {job.id for job in claimed_after}, (
            "both routing arms re-open the moment capacity frees"
        )


async def test_partial_headroom_bounds_the_candidate_window(pg_dsn: str) -> None:
    """A partially free held bucket admits at most headroom x oversample
    rows of that actor per round - enough to fill the real capacity, never
    the whole round's backlog of an actor that can mostly not run."""
    schema = f"headroom_partial_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE), (_HEALTHY, _QUEUE)),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = await _held_reservation(fleet, slots=2)

        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 1)
        assert len(first) == 1
        await reservation.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        await fleet.enqueue(6, actor=_SATURATED, queue=_QUEUE)
        healthy_ids = set(await fleet.enqueue(2, actor=_HEALTHY, queue=_QUEUE))

        claimed = await pod.claim([_QUEUE], 8)
        claimed_saturated = [job for job in claimed if job.actor == _SATURATED]
        # headroom = 1 free slot; the candidate window is residual x
        # oversample (1 x 2), the same best-effort over-admission doctrine
        # max_concurrent keeps - the post-claim acquire stays the
        # authority for the final slot.
        assert 0 < len(claimed_saturated) <= 2, (
            f"with one of two slots free the claim admitted "
            f"{len(claimed_saturated)} saturated rows; the window bound is "
            "headroom x oversample (2), never the full backlog"
        )
        assert {job.id for job in claimed if job.actor == _HEALTHY} == healthy_ids


async def test_keyed_bucket_never_gates_its_holder_actor(pg_dsn: str) -> None:
    """A KEYED bucket held full by one tenant must not gate the actor's
    other rows: the claim cannot know which payload-derived key a
    pending row needs, so the keyed occupancy leaves the headroom fold
    entirely: the per-key cap stays with the consumer's post-claim
    acquire. A STATIC full bucket gates the same actor (the first test);
    the keyed twin of the same shape must not."""
    schema = f"headroom_keyed_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE), (_HEALTHY, _QUEUE)),
    ) as fleet:
        pod = fleet.pod("pod-1")
        reservation = await _held_reservation(fleet, slots=1, keyed=True)
        # Fixture validity: the keyed mark is what the claim's exclusion
        # keys off: an unmarked row would ride the static fold and the
        # test would pin the wrong thing.
        marked = await fleet.fetch(
            'SELECT count(*) AS n FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1 AND keyed",
            reservation.name,
        )
        assert int(marked[0]["n"]) == 1

        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 4)
        assert [job.id for job in first] == [holder_id]
        slot = await reservation.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        # Sibling rows of the same actor: at claim time these are
        # indistinguishable from the holder tenant's own extra rows, and
        # that is exactly why the keyed bucket must not gate them: the
        # other tenants' rows would be stranded behind a tenant they do
        # not belong to.
        sibling_ids = set(await fleet.enqueue(5, actor=_SATURATED, queue=_QUEUE))
        healthy_ids = set(await fleet.enqueue(2, actor=_HEALTHY, queue=_QUEUE))

        claimed = await pod.claim([_QUEUE], 10)
        assert sibling_ids <= {job.id for job in claimed}, (
            "a keyed bucket held full by one tenant gated the actor's "
            "other rows, the claim cannot know which pending row needs "
            "which payload-derived key, so keyed occupancy must leave the "
            "headroom fold entirely"
        )
        assert healthy_ids <= {job.id for job in claimed}

        # The keyed cap itself still bites where the key is known: the
        # post-claim acquire (the consumer-level test below pins it
        # end-to-end; this claim-level pin keeps the fixture honest by
        # showing the slot is genuinely held full while the rows flow).
        states = await fleet.job_states()
        assert states[holder_id] == "running"
        await reservation.release(slot, pod.worker_id, pod.deps.worker_pool)


async def test_queue_cap_saturation_scopes_to_its_queue(pg_dsn: str) -> None:
    """A full QUEUE-CAP bucket gates its holder actors' claims on THAT
    queue only, the same actor's claims on every other queue flow
    untouched (unguarded the per-actor MIN fold zeroes the actor's
    admission everywhere once any one queue's cap saturated)."""
    schema = f"headroom_qcap_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        cap = await _held_reservation(
            fleet,
            slots=1,
            name=queue_concurrency_reservation_name(_QUEUE),
        )

        # The holder job runs on _QUEUE and takes the queue's only cap
        # slot; the same actor also holds pending rows on _QUEUE_ALT.
        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 4)
        assert [job.id for job in first] == [holder_id]
        slot = await cap.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        gated_ids = set(await fleet.enqueue(3, actor=_SATURATED, queue=_QUEUE))
        alt_ids = set(await fleet.enqueue(3, actor=_SATURATED, queue=_QUEUE_ALT))

        claimed = await pod.claim([_QUEUE, _QUEUE_ALT], 10)
        assert {job.id for job in claimed} == alt_ids, (
            "a full queue-cap bucket on one queue gated the SAME actor's "
            "claims on another queue, the queue cap binds per queue, so "
            "its headroom fold must be scoped to the queue being probed"
        )

        # Capacity frees on the saturated queue: its rows flow again,
        # exactly like the static gate (no starvation inversion).
        await cap.release(slot, pod.worker_id, pod.deps.worker_pool)
        claimed_after = await pod.claim([_QUEUE, _QUEUE_ALT], 10)
        assert gated_ids <= {job.id for job in claimed_after}


_REPENDED_LABEL = "headroom_repended_label_q"


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_queue_cap_fold_damps_re_pended_rows_on_the_routing_queue(
    pg_dsn: str, mode: str
) -> None:
    """A holder actor sitting at the target queue's cap is damped on its
    RE-PENDED rows too, under both dispatch variants.

    A re-pended row routes through the actor's current assignment, not its
    historical label, so the queue-cap fold in ``repend_capacity`` must key
    on the assignment queue: otherwise the holder's re-pended rows are
    claimed straight into a saturated cap and each churns a consumer slot
    into a denial. The queue's cap is per (actor, queue), never per actor:
    a non-holder actor whose rows route through the same queue has no
    holding there and still makes first-claim progress.
    """
    schema = f"headroom_qcap_repend_{mode}_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE), (_HEALTHY, _QUEUE)),
    ) as fleet:
        pod = fleet.pod("pod-1")
        await fleet.fetch(
            'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '
            "ON CONFLICT (name) DO UPDATE SET mode = $2",
            _QUEUE,
            mode,
        )
        cap = await _held_reservation(
            fleet,
            slots=1,
            name=queue_concurrency_reservation_name(_QUEUE),
        )

        # The holder runs one job on the queue and takes its only cap slot.
        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 4)
        assert [job.id for job in first] == [holder_id]
        slot = await cap.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        # Both actors' re-pended rows carry a foreign historical label:
        # only the actor's assignment makes them candidates this round.
        holder_repended = set(await fleet.enqueue(3, actor=_SATURATED, queue=_REPENDED_LABEL))
        healthy_repended = set(await fleet.enqueue(2, actor=_HEALTHY, queue=_REPENDED_LABEL))
        await fleet.fetch(
            'UPDATE "{schema}".jobs SET assignment_routed = true, '
            "started_at = clock_timestamp() WHERE id = ANY($1::uuid[])",
            sorted(holder_repended | healthy_repended),
        )

        claimed = await pod.claim([_QUEUE], 10)
        assert {job.id for job in claimed} == healthy_repended, (
            "a holder actor's re-pended rows were claimed while its queue-cap "
            "bucket was full: the queue-cap fold in repend_capacity must key "
            "on the actor's routing queue, and a non-holder actor sharing "
            "that queue must still make first-claim progress"
        )
        assert all(job.queue == _REPENDED_LABEL for job in claimed), (
            "the claim must keep the re-pended row's historical queue label"
        )

        # Capacity frees: the damped holder rows flow again, no inversion.
        await cap.release(slot, pod.worker_id, pod.deps.worker_pool)
        claimed_after = await pod.claim([_QUEUE], 10)
        assert holder_repended <= {job.id for job in claimed_after}


async def test_queue_cap_fold_covers_the_round_robin_arm(pg_dsn: str) -> None:
    """The round-robin variant's per-cohort admission LIMIT carries the
    same queue-scoped fold (its LEAST(residual, queue_cap_headroom)
    bound), so a full queue-cap bucket gates its holder actor's
    round-robin claims on that queue while the other queue flows."""
    schema = f"headroom_qcap_rr_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        for queue in (_QUEUE, _QUEUE_ALT):
            await fleet.fetch(
                'INSERT INTO "{schema}".queues (name, mode) VALUES ($1, $2) '
                "ON CONFLICT (name) DO UPDATE SET mode = $2",
                queue,
                "round_robin",
            )

        cap = await _held_reservation(
            fleet,
            slots=1,
            name=queue_concurrency_reservation_name(_QUEUE),
        )
        (holder_id,) = await fleet.enqueue(1, actor=_SATURATED, queue=_QUEUE)
        first = await pod.claim([_QUEUE], 4)
        assert [job.id for job in first] == [holder_id]
        slot = await cap.acquire(holder_id, pod.worker_id, pod.deps.worker_pool)

        gated_ids = set(await fleet.enqueue(3, actor=_SATURATED, queue=_QUEUE))
        alt_ids = set(await fleet.enqueue(3, actor=_SATURATED, queue=_QUEUE_ALT))

        claimed = await pod.claim([_QUEUE, _QUEUE_ALT], 10)
        assert {job.id for job in claimed} == alt_ids, (
            "the round-robin arm's admission window ignored the queue-cap "
            "headroom fold, a full cap bucket must gate its holder actor's "
            "claims on that queue in BOTH dispatch variants"
        )

        await cap.release(slot, pod.worker_id, pod.deps.worker_pool)
        claimed_after = await pod.claim([_QUEUE, _QUEUE_ALT], 10)
        assert gated_ids <= {job.id for job in claimed_after}


# ── Per-partition damper (round-robin queues) ──────────────────────────
#
# A round-robin queue's ``max_concurrent_per_key`` bounds how many leased
# slots one fairness-key partition (tenant) may hold at once. The claim
# folds each partition's remaining budget, keyed by the bucket name the
# admission path itself derives, so a tenant at its cap is admitted
# nothing while its neighbours on the same queue keep flowing.

_PARTITION_QUEUE = "headroom_partition_q"
_PARTITION_CAP = 2


def _partition_bucket(queue: str, fairness_key: str | None) -> str:
    return queue_partition_bucket_name(queue, normalize_fairness_key(fairness_key))


async def _partitioned_queue(fleet: Fleet, *, cap: int = _PARTITION_CAP) -> None:
    """Create the round-robin queue and its per-partition cap as an operator
    would."""
    pod = fleet.any_pod()
    async with pod.deps.worker_pool.acquire() as conn:  # type: ignore[union-attr]  # Why: deps is object-typed in the non-TYPE_CHECKING JobsApp shim; WorkerDeps has worker_pool at runtime.
        await set_queue_mode(conn, _PARTITION_QUEUE, "round_robin", schema=fleet.schema)
        await set_queue_max_concurrent_per_key(conn, _PARTITION_QUEUE, cap, schema=fleet.schema)


async def _saturate_partition(
    fleet: Fleet, *, fairness_key: str | None, queue: str = _PARTITION_QUEUE
) -> ConcurrencyReservation:
    """Drive one partition to its cap through the production paths: its
    bucket is materialised empty, its first claims are admitted (an empty
    bucket is full headroom), and every claimed job takes one of its slots.
    """
    pod = fleet.any_pod()
    reservation = ConcurrencyReservation(
        name=_partition_bucket(queue, fairness_key),
        slots=_PARTITION_CAP,
        lease=timedelta(minutes=10),
        schema=fleet.schema,
        keyed=True,
    )
    await reservation.ensure_slots(pod.deps.worker_pool)
    holder_ids = await fleet.enqueue(
        _PARTITION_CAP, actor=_SATURATED, queue=queue, fairness_key=fairness_key
    )
    claimed = await pod.claim([queue], _PARTITION_CAP)
    assert {job.id for job in claimed} == set(holder_ids), (
        "setup: a partition whose bucket holds no slot row must be admitted on "
        "its first claim (absent headroom means full capacity)"
    )
    for job in claimed:
        await reservation.acquire(job.id, pod.worker_id, pod.deps.worker_pool)
    return reservation


async def test_saturated_partition_is_skipped_while_sibling_partitions_flow(pg_dsn: str) -> None:
    """One tenant at its partition cap is claimed nothing while another
    tenant's rows on the same queue are claimed, and the moment the cap frees
    the damped rows flow again."""
    schema = f"headroom_partition_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _PARTITION_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _partitioned_queue(fleet)
        saturated = await _saturate_partition(fleet, fairness_key="tenant_a")

        damped_ids = set(
            await fleet.enqueue(
                3, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_a"
            )
        )
        # tenant_b has no bucket at all: the never-held partition that must be
        # admitted immediately.
        healthy_ids = set(
            await fleet.enqueue(
                3, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_b"
            )
        )

        claimed = await pod.claim([_PARTITION_QUEUE], 10)
        assert {job.id for job in claimed} == healthy_ids, (
            "a saturated tenant's rows were claimed (or a healthy tenant's were "
            "suppressed): the partition headroom fold must admit every "
            "partition with budget left, and none that has spent its cap"
        )
        states = await fleet.job_states()
        assert all(states[job_id] == "pending" for job_id in damped_ids), (
            "a damped row was claimed: it would be handed to a consumer whose "
            "post-claim partition acquire can only deny it"
        )

        # Releasing one unit of the partition's budget re-opens it.
        await saturated.release(0, pod.worker_id, pod.deps.worker_pool)
        claimed_after = await pod.claim([_PARTITION_QUEUE], 10)
        assert claimed_after, (
            "the damped tenant's rows never flowed after its partition budget "
            "freed: the damper must not invert into starvation"
        )
        assert {job.id for job in claimed_after} <= damped_ids


async def test_expired_leases_and_surplus_rows_do_not_suppress(pg_dsn: str) -> None:
    """Only live held slots INSIDE the budget occupy a partition: an expired
    lease is acquirable capacity (the acquire hands it out on the spot) and a
    row at or above ``max_concurrent_per_key`` is the surplus a shrunken cap
    drains."""
    schema = f"headroom_partition_states_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _PARTITION_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _partitioned_queue(fleet)
        reservation = await _saturate_partition(fleet, fairness_key="tenant_a")
        bucket = reservation.name

        # Slot 0: its lease ran out (its worker vanished). Slot 1: exclusive,
        # live, in budget. Slot 2: surplus to the cap, live held.
        await fleet.fetch(
            'UPDATE "{schema}".reservation_slots '
            "SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE bucket_name = $1 AND slot_index = 0",
            bucket,
        )
        await fleet.fetch(
            'INSERT INTO "{schema}".reservation_slots '
            "(bucket_name, slot_index, job_id, held_by_worker_id, acquired_at, "
            "lease_expires_at, keyed) "
            "VALUES ($1, $2, gen_random_uuid(), $3, clock_timestamp(), "
            "clock_timestamp() + interval '10 minutes', true)",
            bucket,
            _PARTITION_CAP,
            pod.worker_id,
        )

        gated_ids = set(
            await fleet.enqueue(
                2, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_a"
            )
        )
        claimed = await pod.claim([_PARTITION_QUEUE], 10)
        assert {job.id for job in claimed} == gated_ids, (
            "an expired lease or a slot above the partition budget suppressed a "
            "healthy claim: the headroom count must read only live held rows "
            "with slot_index < max_concurrent_per_key"
        )


@pytest.mark.parametrize(
    "fairness_key",
    [None, "__null__", "tenant-\u00fc\u00f1\u00eec\u00f6de-\u30c6\u30ca\u30f3\u30c8-" * 20],
    ids=["absent-key", "explicit-null-key", "long-unicode-key"],
)
async def test_partition_bucket_identity_matches_the_python_digest(
    pg_dsn: str, fairness_key: str | None
) -> None:
    """A partition's bucket is the UTF-8 SHA-256 digest the Python identity
    helper derives: saturating the bucket built from that helper damps exactly
    the rows carrying the partition's key, an absent key and an explicit
    ``'__null__'`` share one partition, and a long non-ASCII key hashes
    byte-for-byte."""
    schema = f"headroom_partition_identity_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _PARTITION_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _partitioned_queue(fleet)
        await _saturate_partition(fleet, fairness_key=fairness_key)

        damped_ids = set(
            await fleet.enqueue(
                2, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key=fairness_key
            )
        )
        if fairness_key in (None, "__null__"):
            # The other spelling of the unkeyed partition: one bucket, so the
            # rows are damped whichever spelling the declaration used.
            other_null = "__null__" if fairness_key is None else None
            damped_ids |= set(
                await fleet.enqueue(
                    1, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key=other_null
                )
            )
        control_ids = set(
            await fleet.enqueue(
                2, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_b"
            )
        )

        claimed = await pod.claim([_PARTITION_QUEUE], 10)
        assert {job.id for job in claimed} == control_ids, (
            "the dispatch's partition bucket digest does not match "
            "queue_partition_bucket_name / normalize_fairness_key: the claim "
            "damped a partition the admission path does not share, or missed "
            "the one it does (candidate rows: "
            f"{sorted(job.fairness_key for job in claimed)})"
        )


async def test_partition_bucket_materialised_by_admission_damps_the_claim(pg_dsn: str) -> None:
    """The bucket the admission authority materialises is the bucket the claim
    reads.

    Driving the production registry admission to the budget (the real
    producer of partition slot rows) damps the tenant's next claim, so the
    producer and the consumer of the partition identity cannot drift: the
    claim's held-slot predicate reads the ``keyed`` mark and the worker lease
    exactly as the admission path writes them.
    """
    schema = f"headroom_partition_wiring_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _PARTITION_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _partitioned_queue(fleet)
        registry = RateLimitRegistry()
        registry.set_queue_partition_policies(
            {
                _PARTITION_QUEUE: QueuePartitionPolicy(
                    mode="round_robin", max_concurrent_per_key=_PARTITION_CAP
                )
            }
        )

        holder_ids = await fleet.enqueue(
            _PARTITION_CAP, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_a"
        )
        holders = await pod.claim([_PARTITION_QUEUE], _PARTITION_CAP)
        assert {job.id for job in holders} == set(holder_ids), (
            "setup: a partition whose bucket is not materialised yet admits its first claims"
        )
        for job in holders:
            ref = registry.partition_admission_ref(
                _PARTITION_QUEUE, job.fairness_key, lease=timedelta(minutes=10)
            )
            assert ref is not None, "the published budget must produce an admission term"
            await registry.acquire_for_actor(
                rate_limits=[],
                reservations=[ref],
                job_id=job.id,
                worker_id=pod.worker_id,
                pg_pool=pod.deps.worker_pool,
                settings=pod.deps.settings,
            )

        bucket = _partition_bucket(_PARTITION_QUEUE, "tenant_a")
        held_rows = await fleet.fetch(
            'SELECT keyed, job_id, held_by_worker_id FROM "{schema}".reservation_slots '
            "WHERE bucket_name = $1",
            bucket,
        )
        assert len(held_rows) == _PARTITION_CAP, (
            f"the admission path materialised {len(held_rows)} rows for a budget of "
            f"{_PARTITION_CAP}"
        )
        assert all(row["keyed"] and row["held_by_worker_id"] for row in held_rows), (
            "the admission path's partition rows must carry the keyed mark and a "
            "worker lease: those are exactly the columns the claim's held-slot "
            "predicate filters on, so a drift here silently disables the damper"
        )

        damped_ids = set(
            await fleet.enqueue(
                3, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_a"
            )
        )
        healthy_ids = set(
            await fleet.enqueue(
                2, actor=_SATURATED, queue=_PARTITION_QUEUE, fairness_key="tenant_b"
            )
        )
        claimed = await pod.claim([_PARTITION_QUEUE], 10)
        assert {job.id for job in claimed} == healthy_ids, (
            "the claim did not see the partition slots the admission path holds: "
            "the claim-time damper and the post-claim authority disagree on the "
            "bucket, so every one of the capped tenant's claims churns a consumer "
            "slot into a denial"
        )
        states = await fleet.job_states()
        assert all(states[job_id] == "pending" for job_id in damped_ids)


async def test_partition_fold_damps_re_pended_rows_on_the_assignment_queue(pg_dsn: str) -> None:
    """A re-pended row routes by its actor's current assignment, so the
    partition damper keys on ``repend_capacity.routing_queue``: a tenant at
    its cap on that queue is admitted nothing there while another tenant's
    re-pended rows flow."""
    schema = f"headroom_partition_repend_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _PARTITION_QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        await _partitioned_queue(fleet)
        await _saturate_partition(fleet, fairness_key="tenant_a")

        # Both populations carry a foreign historical label: only the actor's
        # stored assignment makes them candidates this round.
        damped_ids = set(
            await fleet.enqueue(3, actor=_SATURATED, queue=_REPENDED_LABEL, fairness_key="tenant_a")
        )
        healthy_ids = set(
            await fleet.enqueue(2, actor=_SATURATED, queue=_REPENDED_LABEL, fairness_key="tenant_b")
        )
        await fleet.fetch(
            'UPDATE "{schema}".jobs SET assignment_routed = true, '
            "started_at = clock_timestamp() WHERE id = ANY($1::uuid[])",
            sorted(damped_ids | healthy_ids),
        )

        claimed = await pod.claim([_PARTITION_QUEUE], 10)
        assert {job.id for job in claimed} == healthy_ids, (
            "the assignment-routed arm ignored the partition headroom on its "
            "routing queue, or damped a partition with budget left"
        )
        assert all(job.queue == _REPENDED_LABEL for job in claimed), (
            "a re-pended row keeps its historical queue label"
        )
        states = await fleet.job_states()
        assert all(states[job_id] == "pending" for job_id in damped_ids)


# ── Consumer-level: the keyed cap still enforces post-claim ─────────────
#
# The claim-level exclusion above is only safe because the keyed limit
# still bites somewhere the key is known: the consumer's post-claim
# acquire_for_actor resolves f"{base_name}:{key}" from the validated
# payload and denies (snooze/reschedule) when that key's bucket is full.
# This is the adversarial-review pin for that: one tenant saturates its keyed
# bucket, and the other tenant's jobs of the same actor complete anyway
# while the saturated tenant's extra jobs are denied by the acquire,
# never by the claim.


class _TenantPayload(BaseModel):
    tenant_id: str
    marker: str = ""


_KEYED_REF = KeyedReservationRef.typed(
    _TenantPayload,
    base_name="headroom_session",
    key_fn=lambda p: p.tenant_id,
    slots=1,
    lease=timedelta(minutes=10),
)
_MAX_CONCURRENCY = 4
_N_TENANT_A_FLOOD = 6
_N_TENANT_B = 6
_RUN_CEILING_SECONDS = 45.0


async def _enqueue_tenant(fleet: Fleet, *, actor: str, queue: str, tenant: str) -> JobId:
    """One due job carrying a tenant-scoped payload, as a producer would."""
    pod = fleet.any_pod()
    job_id = JobId(new_uuid())
    await pod.backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor=actor,
            queue=queue,
            payload={"tenant_id": tenant, "marker": f"{actor}-{tenant}"},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=datetime.now(UTC) - timedelta(seconds=1),
        )
    )
    return job_id


async def _hog_forever(payload: _TenantPayload, ctx: object) -> None:
    await asyncio.sleep(3600)


async def _noop(payload: _TenantPayload, ctx: object) -> None:
    return None


async def test_keyed_limit_enforces_post_claim_per_tenant(pg_dsn: str) -> None:
    """end-to-end: tenant A saturates its keyed session bucket (one
    hog job holds the only slot); tenant B's jobs of the same actor
    complete (the claim never gated them on A's keyed occupancy), while
    A's further jobs are denied by the consumer's acquire, rescheduled,
    never run, so the per-key cap is enforced exactly where the
    exclusion moved it."""
    schema = f"headroom_keyed_e2e_{new_base62()}".lower()
    async with open_fleet(
        pg_dsn,
        schema=schema,
        pods=("pod-1",),
        actors=((_SATURATED, _QUEUE),),
    ) as fleet:
        pod = fleet.pod("pod-1")
        registry = RateLimitRegistry()

        job_ids: dict[str, list[JobId]] = {"a": [], "b": []}
        for tenant, count in (("a", 1 + _N_TENANT_A_FLOOD), ("b", _N_TENANT_B)):
            for _ in range(count):
                job_ids[tenant].append(
                    await _enqueue_tenant(fleet, actor=_SATURATED, queue=_QUEUE, tenant=tenant)
                )

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=_MAX_CONCURRENCY)
        stop = asyncio.Event()
        b_done: list[JobId] = []

        async def producer() -> None:
            while not stop.is_set():
                available = local_queue.maxsize - local_queue.qsize()
                if available <= 0:
                    await asyncio.sleep(0.01)
                    continue
                claimed = await pod.claim([_QUEUE], available)
                for job in claimed:
                    await local_queue.put(job)
                if not claimed:
                    await asyncio.sleep(0.02)

        async def consumer() -> None:
            while not stop.is_set():
                try:
                    job = await asyncio.wait_for(local_queue.get(), timeout=0.05)
                except TimeoutError:
                    continue
                payload = _TenantPayload.model_validate(job.payload)
                handler: Callable[[_TenantPayload, object], Awaitable[None]] = (
                    _hog_forever if payload.tenant_id == "a" else _noop
                )

                async def _run_actor(
                    _row: JobRow,
                    ctx: object,
                    _h: Callable[[_TenantPayload, object], Awaitable[None]] = handler,
                    _p: _TenantPayload = payload,
                ) -> None:
                    return await _h(_p, ctx)

                await consume_one_job(
                    pod.backend,
                    job,
                    pod.worker_id,
                    deps=pod.deps,
                    run_actor=_run_actor,
                    actor_config=fleet_actor_config(),
                    payload_type=_TenantPayload,
                    clock=SystemClock(),
                    active_jobs=pod.deps.active_jobs,
                    rate_limit_registry=registry,
                    reservations=[_KEYED_REF],
                    worker_pool=pod.deps.worker_pool,
                    # The keyed ref's materialization needs the schema
                    # source for its reservation_slots rows (a static
                    # name does not: the isolation sibling omits it).
                    settings=pod.deps.settings,
                )

                if payload.tenant_id == "b":
                    b_done.append(job.id)
                    if len(b_done) >= _N_TENANT_B:
                        stop.set()

        prod_task = asyncio.create_task(producer())
        cons_tasks = [asyncio.create_task(consumer()) for _ in range(_MAX_CONCURRENCY)]
        try:
            deadline = time.monotonic() + _RUN_CEILING_SECONDS
            while not stop.is_set() and time.monotonic() < deadline:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=0.05)
        finally:
            stop.set()

        # Snapshot before cancelling the consumers, after a short drain
        # for in-flight denial writes to land: the hog job is parked
        # mid-actor-body and cancelling its consumer task terminalises
        # it (the production cancellation path), so the running-state
        # assertion must read it while it still holds the session slot.
        await asyncio.sleep(0.3)
        states = await fleet.job_states()
        denied_rows = await fleet.fetch(
            'SELECT count(*) AS n FROM "{schema}".jobs '
            "WHERE payload->>'tenant_id' = 'a' AND rate_limit_blocked_count > 0",
        )
        denied_states = await fleet.fetch(
            'SELECT status, count(*) AS n FROM "{schema}".jobs '
            "WHERE payload->>'tenant_id' = 'a' AND rate_limit_blocked_count > 0 "
            "GROUP BY status",
        )
        prod_task.cancel()
        for task in cons_tasks:
            task.cancel()
        await asyncio.gather(prod_task, *cons_tasks, return_exceptions=True)

        assert len(b_done) == _N_TENANT_B, (
            f"tenant B completed only {len(b_done)}/{_N_TENANT_B} jobs within the "
            f"{_RUN_CEILING_SECONDS}s ceiling while tenant A's keyed bucket was "
            "saturated, one tenant's keyed occupancy must not strand the "
            "actor's other tenants"
        )

        # The keyed cap still bites for the saturated tenant: of A's
        # jobs, exactly one holds the session slot (running the hog);
        # every other A job was denied by the acquire and rescheduled,
        # the claim-level exclusion above is safe because this half holds.
        a_running = [jid for jid in job_ids["a"] if states[jid] == "running"]
        assert len(a_running) == 1, (
            f"{len(a_running)} tenant-A jobs are running against a "
            "single-slot keyed session bucket, the per-key cap is not "
            "enforcing"
        )
        denied_count = int(denied_rows[0]["n"])
        assert denied_count >= _N_TENANT_A_FLOOD, (
            f"only {denied_count} tenant-A jobs were ever denied, the keyed "
            "cap must keep denying the saturated tenant's extra jobs from "
            "the consumer's post-claim acquire (the authority the claim's "
            "exclusion relies on)"
        )
        # And the denial is admission control, not failure: the denied
        # rows are scheduled (snoozed), never terminalised by the denial.
        assert {row["status"] for row in denied_states} <= {"scheduled"}, denied_states

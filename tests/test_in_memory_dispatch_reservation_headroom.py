"""The in-memory dispatch twin mirrors the claim-time reservation
headroom gate (parity with
``src/taskq/backend/_dispatch_sql.py``'s ``reservation_holdings`` /
``reservation_headroom`` CTEs).

The twin reads the same holder-state signal PG reads - the backend's
slot table (the ``reservation_slots`` mirror) joined to the jobs store
for the holder's actor - because neither store carries an actor→bucket
declaration mapping. Pinned behavior, identical to the PG gate's
(tests/test_dispatch_reservation_headroom.py):

* a live-held, full STATIC bucket gates its holder's actor out of the
  round, across every queue the actor holds rows on, because the
  static fold is per actor;
* an actor holding nothing is never gated (the first claim gets
  through - capacity can always be taken);
* a freed or expired-lease slot re-opens admission (no starvation
  inversion);
* a co-located actor's rows are claimed throughout;
* a live-held, full KEYED bucket gates nothing: the keyed mark
  on its slot rows (the twin of the PG ``reservation_slots.keyed``
  column) excludes the bucket from the fold, because claim time cannot
  know which payload-derived key a pending row needs;
* a live-held, full QUEUE-CAP bucket gates its holder actor's claims on
  THAT queue only: the same actor's claims on every other queue flow
, in strict-FIFO and round-robin alike.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from taskq.backend._protocol import JobRow
from taskq.backend.clock import Clock
from taskq.constants import (
    QUEUE_CONCURRENCY_PREFIX,
    normalize_fairness_key,
    queue_partition_bucket_name,
)
from taskq.testing._runner import set_queue_max_concurrent_per_key, set_queue_mode
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args

_START = datetime(2025, 1, 1, tzinfo=UTC)
_LOCK_LEASE = timedelta(seconds=30)
_LABEL_QUEUE = "retired_q"
_ASSIGNMENT_QUEUE = "assigned_q"


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(
        clock=FakeClock(_START),
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )


async def _enqueue(
    backend: InMemoryBackend, *, actor: str, queue: str = "q", fairness_key: str | None = None
) -> None:
    await backend.enqueue(
        replace(
            make_enqueue_args(actor=actor, queue=queue, scheduled_at=_START),
            fairness_key=fairness_key,
        )
    )


def _register(backend: InMemoryBackend, *actors: str) -> None:
    for actor in actors:
        backend.register_actor_config(actor=actor, queue="q")


async def _repended_rows_after_move(
    backend: InMemoryBackend,
    *,
    actor: str,
    count: int,
    label_queue: str = _LABEL_QUEUE,
    assignment_queue: str = _ASSIGNMENT_QUEUE,
    fairness_key: str | None = None,
) -> list[JobRow]:
    """Seed the moved-actor tail the routing contract is about: *count* rows
    claimed for *actor* on *label_queue*, then handed back through the
    production re-pend seam once the actor's assignment moved on.

    The twin's move is its actor_config registry row, the stored assignment
    dispatch routes a re-pended row through. The rows keep the label, which
    is the historical placement audit trail.
    """
    backend.register_actor_config(actor=actor, queue=label_queue)
    for _ in range(count):
        await _enqueue(backend, actor=actor, queue=label_queue, fairness_key=fairness_key)
    claimed = await backend.dispatch_batch(backend._worker_id, [label_queue], count, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    assert len(claimed) == count, "setup: the label round must claim every seeded row"
    backend.register_actor_config(actor=actor, queue=assignment_queue)
    for row in claimed:
        outcome = await backend.mark_retry_after(
            row.id,
            backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: same fixture worker identity as the claim above.
            timedelta(0),
            attempt=row.attempt,
            claim_epoch=row.claim_epoch,
        )
        assert outcome == "scheduled", (
            f"setup: the hand-back must reschedule the row, got {outcome}"
        )
        stored = await backend.get(row.id)
        assert stored is not None and stored.status == "pending"
        assert stored.queue == label_queue, "a re-pend keeps the historical placement label"
        assert stored.assignment_routed, "a re-pend routes by the actor's current assignment"
    return claimed


async def test_full_held_bucket_gates_only_the_holder_actor() -> None:
    backend = _make_backend()
    _register(backend, "sat", "healthy")
    await _enqueue(backend, actor="sat")

    # The first claim is never gated: nothing is held yet, so the
    # saturated actor's head job is admitted (and becomes the holder).
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    assert [row.actor for row in first] == ["sat"]
    holder = first[0]

    # The running saturated job now holds the bucket's only slot.
    table = backend.slot_table
    table.ensure_slots("bucket", 1)
    acquired = table.acquire("bucket", holder.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert acquired >= 0

    # Two saturated rows wait behind the full bucket beside a healthy
    # sibling; only the healthy rows may be claimed while it is full.
    await _enqueue(backend, actor="sat")
    await _enqueue(backend, actor="sat")
    await _enqueue(backend, actor="healthy")
    await _enqueue(backend, actor="healthy")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert [row.actor for row in claimed] == ["healthy", "healthy"]

    # Release re-opens the gate immediately: the saturated rows are claimed.
    assert table.release("bucket", acquired, backend._worker_id)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    claimed_after = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert [row.actor for row in claimed_after] == ["sat", "sat"]


async def test_expired_lease_does_not_gate() -> None:
    """An expired lease is acquirable capacity, matching the acquire
    path's free/held definition; it must not close the gate."""
    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("bucket", 1)
    table.acquire("bucket", holder.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    # The holder's worker vanishes; the lease lapses (the abandonment
    # signal the acquire path also treats as acquirable).
    clock: Clock = backend._clock  # pyright: ignore[reportPrivateUsage]  # Why: driving the injected clock is the twin's documented time control.
    assert isinstance(clock, FakeClock)
    clock.advance(timedelta(minutes=11))

    await _enqueue(backend, actor="sat")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert [row.actor for row in claimed] == ["sat"]


async def test_repended_row_is_gated_like_a_producer_placed_one() -> None:
    """The fold sits in the residual both routing arms read: a re-pended
    (assignment_routed) saturated row waits while the bucket is full, and
    is claimed when it frees - PG's repend_capacity fold mirrored."""
    from dataclasses import replace as _replace

    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("bucket", 1)
    acquired = table.acquire("bucket", holder.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    # A pending saturated row carrying the re-pend marker (the shape a
    # denied job returns in after the snooze/promote round trip).
    await _enqueue(backend, actor="sat")
    repended = next(
        row
        for row in backend._jobs.values()
        if row.status == "pending"  # pyright: ignore[reportPrivateUsage]  # Why: the twin's own store, adjusted the way the backend's own tests adjust it.
    )
    backend._jobs[repended.id] = _replace(repended, assignment_routed=True)  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert claimed == []

    assert table.release("bucket", acquired, backend._worker_id)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    claimed_after = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert [row.id for row in claimed_after] == [repended.id]


async def test_partial_headroom_bounds_admission() -> None:
    """Two slots, one live-held: the free slot admits at most
    headroom x oversample (1 x 2) further rows of the holder's actor per
    round - never the whole pending set."""
    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("bucket", 2)
    table.acquire("bucket", holder.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    for _ in range(5):
        await _enqueue(backend, actor="sat")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert 0 < len(claimed) <= 2


async def test_keyed_full_bucket_does_not_gate() -> None:
    """A keyed bucket held full leaves the actor's admission untouched
    : the keyed mark on the slot rows excludes the bucket from the
        headroom fold, the per-key cap is the consumer's post-claim
        acquire's to enforce, where the payload-derived key is known."""
    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("session:a", 1, keyed=True)
    acquired = table.acquire(
        "session:a", holder.id, backend._worker_id, timedelta(minutes=10), _START
    )  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert acquired >= 0

    await _enqueue(backend, actor="sat")
    await _enqueue(backend, actor="sat")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert len(claimed) == 2, (
        "a keyed bucket held full gated the actor's rows, the keyed mark "
        "must exclude the bucket from the headroom fold (claim time cannot "
        "know which pending row needs which payload-derived key)"
    )


async def test_static_sync_retires_a_keyed_mark_for_the_headroom_fold() -> None:
    """A static reconcile makes a formerly keyed bucket gate like static PG rows."""
    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("session:a", 1, keyed=True)
    acquired = table.acquire(
        "session:a", holder.id, backend._worker_id, timedelta(minutes=10), _START
    )  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert acquired >= 0
    table.sync_slots("session:a", 1, _START, keyed=False)

    await _enqueue(backend, actor="sat")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    assert claimed == [], (
        "the static reconcile retired the keyed mark, so the twin must include "
        "the bucket in the static headroom fold just as PostgreSQL does"
    )


async def test_static_full_bucket_gates_across_queues() -> None:
    """The static fold is per ACTOR: a full static bucket gates the
    actor's claims on every queue, the complement of the queue-cap
    scoping pin below, and the behavior a static (non-keyed,
    non-queue-cap) reservation has always owed."""
    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    table = backend.slot_table
    table.ensure_slots("static-bucket", 1)
    table.acquire("static-bucket", holder.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    await _enqueue(backend, actor="sat", queue="q")
    await _enqueue(backend, actor="sat", queue="q2")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q", "q2"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert claimed == []


async def test_queue_cap_full_bucket_gates_only_its_queue() -> None:
    """A full queue-cap bucket gates the holder actor's claims on ITS
    queue only; the same actor's claims on another queue flow (,
    the twin of tests/test_dispatch_reservation_headroom.py's PG pin)."""
    backend = _make_backend()
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    cap_bucket = f"{QUEUE_CONCURRENCY_PREFIX}q"
    table = backend.slot_table
    table.ensure_slots(cap_bucket, 1)
    acquired = table.acquire(
        cap_bucket, holder.id, backend._worker_id, timedelta(minutes=10), _START
    )  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    await _enqueue(backend, actor="sat", queue="q")
    await _enqueue(backend, actor="sat", queue="q")
    await _enqueue(backend, actor="sat", queue="q2")
    await _enqueue(backend, actor="sat", queue="q2")
    claimed = await backend.dispatch_batch(backend._worker_id, ["q", "q2"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert {row.queue for row in claimed} == {"q2"}, (
        "a full queue-cap bucket on one queue gated the actor's claims on "
        "another queue, the queue cap binds per queue, so its fold must be "
        "scoped to the queue being probed"
    )

    assert table.release(cap_bucket, acquired, backend._worker_id)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    claimed_after = await backend.dispatch_batch(backend._worker_id, ["q", "q2"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert {row.queue for row in claimed_after} == {"q"}


async def test_queue_cap_fold_applies_in_round_robin_mode() -> None:
    """The round-robin arm carries the same per-queue queue-cap fold
    (PG: the RR candidates lateral's LEAST(residual, queue_cap_headroom)
    cohort LIMIT), so a full cap bucket gates its queue's claims under
    round_robin dispatch too."""
    from taskq.testing._runner import set_queue_mode

    backend = _make_backend()
    set_queue_mode(backend, "q", "round_robin")
    set_queue_mode(backend, "q2", "round_robin")
    _register(backend, "sat")
    await _enqueue(backend, actor="sat")
    first = await backend.dispatch_batch(backend._worker_id, ["q"], 1, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
    holder = first[0]

    cap_bucket = f"{QUEUE_CONCURRENCY_PREFIX}q"
    table = backend.slot_table
    table.ensure_slots(cap_bucket, 1)
    table.acquire(cap_bucket, holder.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.

    # Rows on both queues (unkeyed rows share the "__null__ cohort,
    # the per-cohort windows are where the queue-cap bound rides).
    for queue in ("q", "q2"):
        await _enqueue(backend, actor="sat", queue=queue)
        await _enqueue(backend, actor="sat", queue=queue)
    claimed = await backend.dispatch_batch(backend._worker_id, ["q", "q2"], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert {row.queue for row in claimed} == {"q2"}, (
        "the round-robin arm's cohort windows ignored the queue-cap "
        "headroom fold, both dispatch variants must scope the queue-cap "
        "gate to the queue being probed"
    )


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_queue_cap_headroom_damps_repended_rows_on_the_assignment_queue(mode: str) -> None:
    """A holder actor's re-pended rows are damped on the cap of the queue
    their stored assignment routes them through, never on their historical
    label's (PG: ``repend_capacity``'s queue-cap fold on ``ac.queue``).

    A saturated assignment-queue bucket admits none of the holder's
    re-pended rows while a non-holder actor sharing that queue still makes
    first-claim progress; releasing the slot admits them again. Both
    dispatch variants carry the fold, so the pin runs under each.
    """
    backend = _make_backend()
    set_queue_mode(backend, _ASSIGNMENT_QUEUE, mode)
    holder_rows = await _repended_rows_after_move(backend, actor="holder", count=3)
    healthy_rows = await _repended_rows_after_move(backend, actor="healthy", count=2)

    cap_bucket = f"{QUEUE_CONCURRENCY_PREFIX}{_ASSIGNMENT_QUEUE}"
    table = backend.slot_table
    table.ensure_slots(cap_bucket, 1)
    slot = table.acquire(
        cap_bucket,
        holder_rows[0].id,
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
        timedelta(minutes=10),
        _START,
    )
    assert slot >= 0

    claimed = await backend.dispatch_batch(backend._worker_id, [_ASSIGNMENT_QUEUE], 10, _LOCK_LEASE)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert {row.id for row in claimed} == {row.id for row in healthy_rows}, (
        "a holder actor's re-pended rows were claimed into a saturated "
        "assignment-queue cap: the queue-cap fold must key on the queue the "
        "assignment routes them through, never their historical label, and "
        "a non-holder actor sharing that queue must still take first claims"
    )
    assert all(row.queue == _LABEL_QUEUE for row in claimed)
    assert all(row.claimed_routing_queue == _ASSIGNMENT_QUEUE for row in claimed)

    # Capacity frees: the damped rows flow immediately (no starvation
    # inversion - the gate damps un-runnable claims, it never holds work).
    assert table.release(
        cap_bucket,
        slot,
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    )
    claimed_after = await backend.dispatch_batch(
        backend._worker_id, [_ASSIGNMENT_QUEUE], 10, _LOCK_LEASE
    )  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    assert {row.id for row in claimed_after} == {row.id for row in holder_rows}


@pytest.mark.parametrize("mode", ["strict_fifo", "round_robin"])
async def test_historical_label_cap_does_not_damp_assignment_routed_rows(mode: str) -> None:
    """A saturated cap on the retired label is irrelevant to the moved tail.

    Claim-time damping and post-claim admission share the same routing queue:
    the actor's current assignment. Keying either one off the historical label
    would stall work whose actual destination has capacity.
    """
    backend = _make_backend()
    set_queue_mode(backend, _ASSIGNMENT_QUEUE, mode)
    rows = await _repended_rows_after_move(backend, actor="holder", count=2)
    retired_bucket = f"{QUEUE_CONCURRENCY_PREFIX}{_LABEL_QUEUE}"
    table = backend.slot_table
    table.ensure_slots(retired_bucket, 1)
    slot = table.acquire(
        retired_bucket,
        rows[0].id,
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
        timedelta(minutes=10),
        _START,
    )
    assert slot >= 0

    claimed = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        [_ASSIGNMENT_QUEUE],
        10,
        _LOCK_LEASE,
    )

    assert {row.id for row in claimed} == {row.id for row in rows}
    assert all(row.queue == _LABEL_QUEUE for row in claimed)
    assert all(row.claimed_routing_queue == _ASSIGNMENT_QUEUE for row in claimed)


# ── Per-partition damper (round-robin queues) ──────────────────────────
#
# A round-robin queue's ``max_concurrent_per_key`` bounds one fairness-key
# partition (tenant), so the twin folds each partition's remaining budget into
# both arms' cohort bounds, keyed by the same bucket name the admission path
# derives (``queue_partition_bucket_name``). Absent means full headroom, and
# only live held rows inside the budget occupy a partition.

_PARTITION_QUEUE = "partition_q"
_PARTITION_CAP = 2


def _partition_bucket(fairness_key: str | None, queue: str = _PARTITION_QUEUE) -> str:
    return queue_partition_bucket_name(queue, normalize_fairness_key(fairness_key))


def _partitioned_queue(backend: InMemoryBackend, *, cap: int = _PARTITION_CAP) -> None:
    set_queue_mode(backend, _PARTITION_QUEUE, "round_robin")
    set_queue_max_concurrent_per_key(backend, _PARTITION_QUEUE, cap)


async def _saturate_partition(
    backend: InMemoryBackend, *, actor: str, fairness_key: str | None
) -> str:
    """Drive one partition to its cap through the production seams: its bucket
    is materialised empty, its first claims are admitted (an empty bucket is
    full headroom), and every claimed job takes one of its slots."""
    bucket = _partition_bucket(fairness_key)
    table = backend.slot_table
    table.ensure_slots(bucket, _PARTITION_CAP, keyed=True)
    backend.register_actor_config(actor=actor, queue=_PARTITION_QUEUE)
    for _ in range(_PARTITION_CAP):
        await _enqueue(backend, actor=actor, queue=_PARTITION_QUEUE, fairness_key=fairness_key)
    claimed = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.
        [_PARTITION_QUEUE],
        _PARTITION_CAP,
        _LOCK_LEASE,
    )
    assert len(claimed) == _PARTITION_CAP, (
        "setup: a partition whose bucket holds no slot row must be admitted on "
        "its first claim (absent headroom means full capacity)"
    )
    for row in claimed:
        assert (
            table.acquire(
                bucket,
                row.id,
                backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
                timedelta(minutes=10),
                _START,
            )
            >= 0
        )
    return bucket


async def test_saturated_partition_gates_only_that_partition() -> None:
    """One tenant at its partition cap is claimed nothing while another
    tenant's rows on the same queue are claimed, and the damped rows flow once
    the partition's budget frees."""
    backend = _make_backend()
    _partitioned_queue(backend)
    bucket = await _saturate_partition(backend, actor="sat", fairness_key="tenant_a")

    for _ in range(3):
        await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key="tenant_a")
    for _ in range(3):
        await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key="tenant_b")

    claimed = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        [_PARTITION_QUEUE],
        10,
        _LOCK_LEASE,
    )
    assert [row.fairness_key for row in claimed] == ["tenant_b"] * 3, (
        "a saturated tenant's rows were claimed (or a healthy tenant's were "
        "suppressed): the twin's partition fold must mirror PG's per "
        "(queue, fairness key) headroom admission"
    )

    assert backend.slot_table.release(bucket, 0, backend._worker_id)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
    claimed_after = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        [_PARTITION_QUEUE],
        10,
        _LOCK_LEASE,
    )
    assert len(claimed_after) == 2, (
        "one free unit of the partition's budget must admit headroom x oversample "
        f"(1 x 2) of its backlog, claimed {len(claimed_after)}"
    )
    assert {row.fairness_key for row in claimed_after} == {"tenant_a"}, (
        "the damped tenant's rows never flowed after its partition budget freed"
    )


async def test_expired_lease_and_surplus_slot_do_not_gate() -> None:
    """Only live held rows INSIDE the budget occupy a partition: an expired
    lease is acquirable capacity and a row at or above the cap is the surplus a
    shrunken cap drains."""
    backend = _make_backend()
    _partitioned_queue(backend)
    backend.register_actor_config(actor="sat", queue=_PARTITION_QUEUE)
    wid = backend._worker_id  # pyright: ignore[reportPrivateUsage]  # Why: the fixture worker identity, same seam the backend's own tests use.

    # Three held rows on the tenant's budget: a live one inside the cap, one
    # inside the cap whose lease lapses, and one above the cap (the surplus a
    # shrunken cap leaves behind). Only the first may occupy the partition.
    bucket = _partition_bucket("tenant_a")
    for _ in range(3):
        await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key="tenant_a")
    holders = await backend.dispatch_batch(wid, [_PARTITION_QUEUE], 3, _LOCK_LEASE)
    assert len(holders) == 3, "setup: the partition's first claims must be admitted"
    table = backend.slot_table
    table.ensure_slots(bucket, _PARTITION_CAP + 1, keyed=True)
    assert table.acquire(bucket, holders[0].id, wid, timedelta(minutes=10), _START) == 0
    assert table.acquire(bucket, holders[1].id, wid, timedelta(0), _START) == 1
    assert table.acquire(bucket, holders[2].id, wid, timedelta(minutes=10), _START) == 2
    clock: Clock = backend._clock  # pyright: ignore[reportPrivateUsage]  # Why: driving the injected clock is the twin's documented time control.
    assert isinstance(clock, FakeClock)
    clock.advance(timedelta(seconds=1))

    for _ in range(2):
        await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key="tenant_a")
    claimed = await backend.dispatch_batch(wid, [_PARTITION_QUEUE], 10, _LOCK_LEASE)
    assert len(claimed) == 2, (
        "an expired lease or a slot above the partition budget suppressed a "
        "healthy claim: the twin's headroom count must read only live held rows "
        "with slot_index < max_concurrent_per_key, exactly as PG's index read"
    )


async def test_partition_fold_damps_re_pended_rows_on_the_assignment_queue() -> None:
    """A re-pended row routes by the actor's current assignment, so the
    partition damper keys on that queue: a tenant at its cap there is admitted
    nothing of its re-pended tail while another tenant's flows."""
    backend = _make_backend()
    set_queue_mode(backend, _ASSIGNMENT_QUEUE, "round_robin")
    set_queue_max_concurrent_per_key(backend, _ASSIGNMENT_QUEUE, _PARTITION_CAP)

    # The partition's budget is consumed by running work on the assignment
    # queue. The bucket is keyed by (queue, fairness key), never by actor, so
    # one holder saturates it for every actor on the queue.
    backend.register_actor_config(actor="holder", queue=_ASSIGNMENT_QUEUE)
    bucket = _partition_bucket("tenant_a", queue=_ASSIGNMENT_QUEUE)
    table = backend.slot_table
    table.ensure_slots(bucket, _PARTITION_CAP, keyed=True)
    for _ in range(_PARTITION_CAP):
        await _enqueue(backend, actor="holder", queue=_ASSIGNMENT_QUEUE, fairness_key="tenant_a")
    holder_rows = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        [_ASSIGNMENT_QUEUE],
        _PARTITION_CAP,
        _LOCK_LEASE,
    )
    assert len(holder_rows) == _PARTITION_CAP
    for row in holder_rows:
        assert (
            table.acquire(bucket, row.id, backend._worker_id, timedelta(minutes=10), _START)  # pyright: ignore[reportPrivateUsage]  # Why: see above.
            >= 0
        )

    damped_rows = await _repended_rows_after_move(
        backend, actor="damped", count=3, fairness_key="tenant_a"
    )
    healthy_rows = await _repended_rows_after_move(
        backend, actor="healthy", count=2, fairness_key="tenant_b"
    )

    claimed = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        [_ASSIGNMENT_QUEUE],
        10,
        _LOCK_LEASE,
    )
    assert {row.id for row in claimed} == {row.id for row in healthy_rows}, (
        "the assignment-routed arm ignored the partition headroom on its "
        "routing queue, or damped a partition with budget left"
    )
    assert all(row.queue == _LABEL_QUEUE for row in claimed)
    assert {row.id for row in damped_rows}.isdisjoint({row.id for row in claimed})


@pytest.mark.parametrize(
    "fairness_key",
    [None, "__null__", "tenant-üñïcöde-テナント-" * 20],
    ids=["absent-key", "explicit-null-key", "long-unicode-key"],
)
async def test_partition_bucket_identity_matches_the_python_digest(
    fairness_key: str | None,
) -> None:
    """The twin damps by the same bucket name the Python identity helper
    derives, so one partition's occupancy is shared by an absent key and an
    explicit ``'__null__'`` and survives a long non-ASCII key."""
    backend = _make_backend()
    _partitioned_queue(backend)
    await _saturate_partition(backend, actor="sat", fairness_key=fairness_key)

    for _ in range(2):
        await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key=fairness_key)
    if fairness_key in (None, "__null__"):
        other_spelling = "__null__" if fairness_key is None else None
        await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key=other_spelling)
    await _enqueue(backend, actor="sat", queue=_PARTITION_QUEUE, fairness_key="tenant_b")

    claimed = await backend.dispatch_batch(
        backend._worker_id,  # pyright: ignore[reportPrivateUsage]  # Why: see above.
        [_PARTITION_QUEUE],
        10,
        _LOCK_LEASE,
    )
    assert [row.fairness_key for row in claimed] == ["tenant_b"], (
        "the twin's partition bucket lookup does not match "
        "queue_partition_bucket_name / normalize_fairness_key: it damped a "
        "partition the admission path does not share, or missed the one it does"
    )

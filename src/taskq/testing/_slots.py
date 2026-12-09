"""In-memory reservation slot table for InMemoryBackend.

``_SlotTable`` mirrors the PG ``reservation_slots`` model: a
``dict[str, dict[int, _SlotState]]`` keyed by bucket name, where each
bucket maps a persistent ``slot_index`` to slot state. ``(bucket_name,
slot_index)`` is the primary key. Thread-safe via ``threading.Lock`` so
the slot table can be consulted from the heartbeat path.

The ``keyed`` mark on each slot state mirrors the PG ``keyed`` column
(migration 01.00.10_02): rows created by a keyed materialisation carry
it, and the dispatch twin's reservation-headroom gate reads it to
exclude keyed buckets from the per-actor fold, the same exclusion the
PG claim's ``reservation_holdings`` CTE applies (a keyed bucket's
concrete name is payload-derived per job, so claim time cannot know
which pending row needs it).

The ``draining`` mark mirrors the PG ``draining`` column (migration
01.00.50_01): a row surplus to a cap that shrank below its slot index (or
was cleared). Acquire skips it, the dispatch twin's headroom gate counts
it as no capacity, and the release deletes it instead of freeing it, so
the shrunken cap cannot creep back one released slot at a time.
"""

import threading
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from uuid import UUID

from taskq.ratelimit.reservation import SlotLease, _fence_of, plan_slot_sync

__all__ = ["_SlotState", "_SlotTable"]


@dataclass(frozen=True, slots=True)
class _SlotState:
    """Single reservation slot row in the in-memory table."""

    job_id: UUID | None = None
    worker_id: UUID | None = None
    acquired_at: datetime | None = None
    lease_expires_at: datetime | None = None
    keyed: bool = False
    draining: bool = False

    def is_free(self, now: datetime) -> bool:
        """No live claim: unheld, or a lease that has expired."""
        if self.job_id is None:
            return True
        return self.lease_expires_at is not None and self.lease_expires_at < now


class _SlotTable:
    """In-memory reservation slot storage used by InMemoryBackend.

    Used by ``extend_reservation_leases`` to extend lease durations for
    slots held by a given worker.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._buckets: dict[str, dict[int, _SlotState]] = {}

    def ensure_slots(self, bucket_name: str, slots: int, *, keyed: bool = False) -> None:
        """Materialise *slots* rows for *bucket_name*, stamping the keyed mark.

        Existing rows are untouched (the PG ``ensure_slots`` conflict arm
        never touches holder state, and the mark converges toward false,
        born-true rows keep it here exactly as PG's
        ``keyed = existing and EXCLUDED`` keeps theirs).
        """
        with self._lock:
            bucket = self._buckets.setdefault(bucket_name, {})
            for i in range(slots):
                if i not in bucket:
                    bucket[i] = _SlotState(keyed=keyed)

    def acquire(
        self,
        bucket_name: str,
        job_id: UUID,
        worker_id: UUID,
        lease: timedelta,
        now: datetime,
    ) -> int:
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return -1

            for i in sorted(bucket):
                slot = bucket[i]
                if slot.draining:
                    continue
                free = slot.job_id is None
                expired = slot.lease_expires_at is not None and slot.lease_expires_at < now
                if free or expired:
                    bucket[i] = _SlotState(
                        job_id=job_id,
                        worker_id=worker_id,
                        acquired_at=now,
                        lease_expires_at=now + lease,
                        keyed=slot.keyed,
                    )
                    return SlotLease(i, now)

            return -1

    def release(
        self,
        bucket_name: str,
        slot_index: int,
        worker_id: UUID,
    ) -> bool:
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if bucket is None:
                return False
            slot = bucket.get(slot_index)
            if slot is None or slot.worker_id != worker_id:
                return False
            fence = _fence_of(slot_index)
            if fence is not None and slot.acquired_at != fence:
                return False
            if slot.draining:
                del bucket[slot_index]
                return True
            bucket[slot_index] = _SlotState(keyed=slot.keyed)
            return True

    def sync_slots(
        self,
        bucket_name: str,
        desired_slots: int,
        now: datetime,
        *,
        keyed: bool = False,
    ) -> None:
        """Reconcile *bucket_name* to *desired_slots*, the twin of the PG
        ``sync_slots`` statement (the ``ConcurrencyReservation`` twin,
        ``_InMemorySlotTable.sync_slots``, also owns the report).

        Held rows the cap no longer covers stay allocated and are marked
        ``draining``; free excess rows are deleted; a cap that grows back
        clears the mark from the rows below it and materialises the missing
        indices without shifting existing ones. ``desired_slots=0`` is the
        cleared-cap state.
        """
        with self._lock:
            bucket = self._buckets.setdefault(bucket_name, {})
            plan = plan_slot_sync(
                bucket.keys(),
                {i for i, slot in bucket.items() if not slot.is_free(now)},
                desired_slots,
            )
            for i in plan.skipped_held:
                bucket[i] = replace(bucket[i], draining=True)
            for i in plan.delete:
                del bucket[i]
            for i in plan.insert:
                bucket[i] = _SlotState(keyed=keyed)
            for i, slot in list(bucket.items()):
                if i < desired_slots and (slot.draining or slot.keyed != keyed):
                    bucket[i] = replace(slot, draining=False, keyed=slot.keyed and keyed)

    def active_slot_count(self, bucket_name: str) -> int:
        """Count non-draining slots in *bucket_name* (0 when absent or cleared)."""
        with self._lock:
            bucket = self._buckets.get(bucket_name)
            if not bucket:
                return 0
            return sum(1 for slot in bucket.values() if not slot.draining)

    def extend_leases_for_job(
        self,
        job_id: UUID,
        now: datetime,
        lock_lease: timedelta,
    ) -> int:
        """Renew the leases of *job_id*'s worker-leased slots.

        Non-worker holds carry no lease. Stamping one would let a durable
        hold expire into takeover when nobody renews it.
        """
        with self._lock:
            count = 0
            for bucket in self._buckets.values():
                for i, slot in bucket.items():
                    if slot.job_id == job_id and slot.worker_id is not None:
                        bucket[i] = replace(slot, lease_expires_at=now + lock_lease)
                        count += 1
        return count

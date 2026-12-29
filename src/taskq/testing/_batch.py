"""Batch operations for InMemoryBackend.

All 11 batch protocol methods live here as module-level functions taking
``self: InMemoryBackend`` as the first parameter, following the companion-
module pattern (``_enqueue.py``, ``_terminal.py``, etc.).
"""

from collections.abc import Callable, Iterable
from dataclasses import replace
from datetime import datetime
from typing import TYPE_CHECKING, get_args
from uuid import UUID

from taskq.backend._batch_atomic import run_atomic_batch_plan
from taskq.backend._cursor import decode_batch_cursor
from taskq.backend._protocol import (
    BatchCounts,
    BatchFilter,
    BatchFound,
    BatchLookup,
    BatchMembersRetained,
    BatchNotRetained,
    BatchRow,
    BatchStatus,
    CancelPhase,
    EnqueueArgs,
    JobRow,
    validate_batch_lookup_bounds,
)
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import DEFAULT_CHUNK_SIZE, ERROR_CLASS_BATCH_ABORTED
from taskq.testing._enqueue import (
    _enqueue_batch,
    _InsertedRow,
    _rollback_inserted_rows,
)
from taskq.testing._reads import _batch_row_read_copy

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "_abort_batch",
    "_complete_batch",
    "_count_batch_non_terminal",
    "_create_batch",
    "_enqueue_batch_atomic",
    "_get_batch",
    "_increment_batch_failures",
    "_list_batches",
    "_lookup_batch",
    "_prune_old_batches",
    "_reset_batch_failures",
]

_BATCH_STATUSES = frozenset(get_args(BatchStatus.__value__))
_BATCH_TERMINAL_STATUSES: frozenset[str] = _BATCH_STATUSES - {"active"}


def _batch_counts_for(backend: "InMemoryBackend", batch_id: UUID) -> BatchCounts:
    batch_id_str = str(batch_id)
    total = pending = succeeded = failed = cancelled = crashed = abandoned = 0
    for r in backend._jobs.values():
        if r.metadata.get("batch_id") != batch_id_str:
            continue
        total += 1
        if r.status == "succeeded":
            succeeded += 1
        elif r.status == "failed":
            failed += 1
        elif r.status == "cancelled":
            cancelled += 1
        elif r.status == "crashed":
            crashed += 1
        elif r.status == "abandoned":
            abandoned += 1
        else:
            pending += 1
    return BatchCounts(
        total=total,
        pending=pending,
        succeeded=succeeded,
        failed=failed,
        cancelled=cancelled,
        crashed=crashed,
        abandoned=abandoned,
    )


def _create_batch(
    backend: "InMemoryBackend",
    batch_id: UUID,
    queue: str,
    expected_size: int,
    failure_threshold: int | None,
    finalizer_job_id: UUID | None,
    originating_actor: str | None,
    connection: object | None = None,
) -> None:
    if failure_threshold is not None and failure_threshold < 1:
        raise ValueError(f"failure_threshold must be >= 1 when set, got {failure_threshold}")
    if batch_id in backend._batches:
        from taskq.exceptions import BatchIdExistsError

        raise BatchIdExistsError(batch_id)
    row = BatchRow(
        id=batch_id,
        queue=queue,
        status="active",
        expected_size=expected_size,
        consecutive_failures=0,
        failure_threshold=failure_threshold,
        finalizer_job_id=finalizer_job_id,
        originating_actor=originating_actor,
        created_at=backend._clock.now(),
        completed_at=None,
        metadata={},
    )
    backend._batches[batch_id] = row


def _get_batch(backend: "InMemoryBackend", batch_id: UUID) -> BatchRow | None:
    row = backend._batches.get(batch_id)
    return None if row is None else _batch_row_read_copy(row)


def _lookup_batch(
    backend: "InMemoryBackend",
    batch_id: UUID,
    *,
    timeout: float = 5.0,
) -> BatchLookup:
    """Mirror ``Backend.lookup_batch`` over the in-memory stores.

    The same strict probe order as PostgreSQL: batch row, live hot member,
    then archived member. The returned row is a read copy so nested metadata
    cannot alias stored state.
    """
    validate_batch_lookup_bounds(timeout=timeout)
    row = backend._batches.get(batch_id)
    if row is not None:
        return BatchFound(row=_batch_row_read_copy(row))
    batch_id_str = str(batch_id)
    if any(job.metadata.get("batch_id") == batch_id_str for job in backend._jobs.values()):
        return BatchMembersRetained(batch_id, tier="live")
    if any(
        archived.row.metadata.get("batch_id") == batch_id_str
        for archived in backend._archive.values()
    ):
        return BatchMembersRetained(batch_id, tier="archive")
    return BatchNotRetained(batch_id)


def _increment_batch_failures(
    backend: "InMemoryBackend",
    batch_id: UUID,
    connection: object | None = None,
) -> tuple[int, int | None, int]:
    row = backend._batches.get(batch_id)
    if row is None:
        return (0, None, 0)
    if row.status != "active":
        return (0, None, 0)

    new_count = row.consecutive_failures + 1
    backend._batches[batch_id] = replace(row, consecutive_failures=new_count)

    remaining = _count_batch_non_terminal(backend, batch_id)
    return (new_count, row.failure_threshold, remaining)


def _reset_batch_failures(
    backend: "InMemoryBackend",
    batch_id: UUID,
    connection: object | None = None,
) -> int:
    row = backend._batches.get(batch_id)
    if row is None:
        return 0
    if row.status != "active":
        return 0
    # The PG statement's consecutive_failures <> 0 guard, mirrored: a
    # zero counter has nothing to reset, so the write is skipped and the
    # skipped shape (0) is returned, not the member count.
    if row.consecutive_failures == 0:
        return 0

    backend._batches[batch_id] = replace(row, consecutive_failures=0)
    return _count_batch_non_terminal(backend, batch_id)


def _abort_batch(
    backend: "InMemoryBackend",
    batch_id: UUID,
    connection: object | None = None,
) -> int:
    batch_id_str = str(batch_id)
    now = backend._clock.now()
    cancelled = 0

    for job_id, row in list(backend._jobs.items()):
        if row.metadata.get("batch_id") == batch_id_str and row.status in ("pending", "scheduled"):
            backend._jobs[job_id] = replace(
                row,
                status="cancelled",
                finished_at=now,
                error_class=ERROR_CLASS_BATCH_ABORTED,
                error_message="Batch aborted due to consecutive failures",
                cancel_requested_at=now,
                cancel_phase=CancelPhase.FORCED,
            )
            cancelled += 1

    batch_row = backend._batches.get(batch_id)
    if batch_row is not None and batch_row.status == "active":
        backend._batches[batch_id] = replace(
            batch_row,
            status="aborted",
            completed_at=now,
        )

    return cancelled


def _complete_batch(
    backend: "InMemoryBackend",
    batch_id: UUID,
    connection: object | None = None,
) -> None:
    row = backend._batches.get(batch_id)
    if row is None or row.status in _BATCH_TERMINAL_STATUSES:
        return

    # Mirror of the PG NOT EXISTS guard: the completion decision reads
    # the live member set at the moment of the write, never a count the
    # caller computed earlier. Under read committed a count statement's
    # snapshot can predate a concurrent member's terminal write, so an
    # over-counted "members remain" must delay completion (the stale-
    # batch sweep is the safety net) while the attempt itself stays safe
    # to issue after any terminal outcome, the same call that was
    # vetoed lands once the last member turns terminal.
    if _count_batch_non_terminal(backend, batch_id) > 0:
        return

    backend._batches[batch_id] = replace(
        row,
        status="complete",
        completed_at=backend._clock.now(),
    )


def _count_batch_non_terminal(backend: "InMemoryBackend", batch_id: UUID) -> int:
    batch_id_str = str(batch_id)
    return sum(
        1
        for r in backend._jobs.values()
        if r.metadata.get("batch_id") == batch_id_str and r.status not in TERMINAL_STATUSES
    )


def _list_batches(
    backend: "InMemoryBackend",
    filter: BatchFilter,
) -> list[tuple[BatchRow, BatchCounts]]:
    candidates = list(backend._batches.values())

    if filter.queue is not None:
        candidates = [b for b in candidates if b.queue == filter.queue]
    if filter.active is not None:
        if filter.active:
            candidates = [b for b in candidates if b.status == "active"]
        else:
            candidates = [b for b in candidates if b.status in _BATCH_TERMINAL_STATUSES]
    if filter.batch_id is not None:
        candidates = [b for b in candidates if b.id == filter.batch_id]

    # Mirror of the PG keyset: (created_at, id) desc as one total order,
    # with id -- UUIDv7, so time-ordered -- carrying the rows a FakeClock
    # (or PG's transaction-timestamp now()) stamps identically.
    candidates.sort(key=lambda b: (b.created_at, b.id), reverse=True)

    if filter.cursor is not None:
        cursor_key = decode_batch_cursor(filter.cursor)
        candidates = [b for b in candidates if (b.created_at, b.id) < cursor_key]

    candidates = candidates[: filter.limit]

    return [(_batch_row_read_copy(b), _batch_counts_for(backend, b.id)) for b in candidates]


async def _enqueue_batch_atomic(
    backend: "InMemoryBackend",
    items: Iterable[EnqueueArgs],
    *,
    batch_id: UUID,
    batch_row: BatchRow | None,
    finalizer_args: EnqueueArgs | None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    connection: object = None,
) -> list[JobRow]:
    """Enqueue every item plus the optional batch row and finalizer as one
    all-or-nothing unit, returning ``[*members, finalizer]``.

    The sized/streaming write order, chunk coordinates and finalizer linkage
    are the shared driver-free plan in :mod:`taskq.backend._batch_atomic`
    (the same plan PostgreSQL runs). This function supplies the two
    in-memory pieces - chunk inserts through the shared bulk tier and the
    ``_create_batch`` row write - plus the compensating rollback the mirror
    uses in place of SQL transaction rollback. *connection* is accepted for
    protocol parity; the mirror owns no connections and does not simulate
    caller-transaction rollback joins.
    """
    # The call-wide rollback record every chunk appends to: the atomic
    # contract is the whole call's, not one chunk's.
    journal: list[_InsertedRow] = []
    # Batch rows this call created, so the rollback removes only those: a
    # duplicate-id failure must never delete the pre-existing row.
    created_batch_ids: list[UUID] = []

    async def _write_chunk(chunk: list[EnqueueArgs], index_base: int) -> list[JobRow]:
        return await _enqueue_atomic_chunk(backend, chunk, index_base=index_base, journal=journal)

    async def _write_batch_row(
        row: BatchRow, expected_size: int, finalizer_job_id: UUID | None
    ) -> None:
        # Record the id only after _create_batch succeeds, so a duplicate-id
        # failure leaves the pre-existing batch intact.
        _create_atomic_batch_row(
            backend, row, expected_size=expected_size, finalizer_job_id=finalizer_job_id
        )
        created_batch_ids.append(row.id)

    try:
        return await run_atomic_batch_plan(
            items,
            batch_id=batch_id,
            batch_row=batch_row,
            finalizer_args=finalizer_args,
            chunk_size=chunk_size,
            enqueue_chunk=_write_chunk,
            create_batch_row=_write_batch_row,
        )
    except BaseException:
        _rollback_inserted_rows(backend, journal)
        for created_batch_id in created_batch_ids:
            backend._batches.pop(created_batch_id, None)
        raise


async def _enqueue_atomic_chunk(
    backend: "InMemoryBackend",
    chunk: list[EnqueueArgs],
    *,
    index_base: int,
    journal: list[_InsertedRow],
) -> list[JobRow]:
    """Insert one chunk of an atomic batch.

    *index_base* is the chunk's stream-global coordinate for the bulk
    tier's per-item annotations; *journal* is the call-wide rollback record
    this chunk's rows join.
    """
    return await _enqueue_batch(
        backend,
        chunk,
        enforce_max_pending=True,
        refuse_whole_batch_on_cap=True,
        index_base=index_base,
        rollback_journal=journal,
    )


def _create_atomic_batch_row(
    backend: "InMemoryBackend",
    batch_row: BatchRow,
    *,
    expected_size: int,
    finalizer_job_id: UUID | None,
) -> None:
    """Write the atomic call's batch row.

    *finalizer_job_id* names the row that actually landed: an idempotency
    collision returns the stored holder's id, not the never-inserted
    ``finalizer_args.id`` (the shared plan resolves it).
    """
    _create_batch(
        backend,
        batch_row.id,
        batch_row.queue,
        expected_size,
        batch_row.failure_threshold,
        finalizer_job_id,
        batch_row.originating_actor,
    )


def _prune_old_batches(
    backend: "InMemoryBackend",
    cutoff: datetime,
    drain_gate: Callable[[], bool] | None = None,
) -> int:
    """Delete completed batches past *cutoff* that have no member job left.

    The in-memory twin of the PostgreSQL drain: *drain_gate* is evaluated
    once before any deletion, the protocol parity a caller relies on, and a
    ``False`` return leaves every batch in place.
    """
    if drain_gate is not None and not drain_gate():
        return 0
    to_delete: list[UUID] = []
    batch_ids_with_jobs: set[str] = set()

    for row in backend._jobs.values():
        batch_id_val = row.metadata.get("batch_id")
        if isinstance(batch_id_val, str):
            batch_ids_with_jobs.add(batch_id_val)

    for batch_id, batch_row in backend._batches.items():
        if (
            batch_row.completed_at is not None
            and batch_row.completed_at < cutoff
            and str(batch_id) not in batch_ids_with_jobs
        ):
            to_delete.append(batch_id)

    for bid in to_delete:
        del backend._batches[bid]

    return len(to_delete)

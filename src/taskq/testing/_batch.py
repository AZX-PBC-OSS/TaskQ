"""Batch operations for InMemoryBackend.

All 10 batch protocol methods live here as module-level functions taking
``self: InMemoryBackend`` as the first parameter, following the companion-
module pattern (``_enqueue.py``, ``_terminal.py``, etc.).
"""

from collections.abc import Iterable
from dataclasses import replace
from datetime import datetime
from itertools import islice
from typing import TYPE_CHECKING, get_args
from uuid import UUID

from taskq.backend._cursor import decode_batch_cursor
from taskq.backend._protocol import (
    BatchCounts,
    BatchFilter,
    BatchRow,
    BatchStatus,
    CancelPhase,
    EnqueueArgs,
    JobRow,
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
    queue: str,
    batch_row: BatchRow | None,
    finalizer_args: EnqueueArgs | None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    connection: object = None,
) -> list[JobRow]:
    """Enqueue every item plus the optional batch row and finalizer as one
    all-or-nothing unit, returning ``[*members, finalizer]``.

    Write order follows what the batch row already knows, exactly as the PG
    arm orders it: a sized batch (``expected_size > 0``) writes the
    finalizer, then the batch row, then the member chunks, so a duplicate
    ``batch_id`` refuses before any member admission or insert work; a
    streaming batch (``expected_size == 0``, or no batch row) drains the
    members first because its final size is only known once the iterable is
    exhausted.

    Every chunk goes through the shared bulk tier (``_enqueue_batch``) with
    ``refuse_whole_batch_on_cap``, so the aggregate cap kernel and the
    whole-call preflights are the ones ``enqueue_batch`` uses, cap admission
    stays all-or-nothing, and ``unique_for`` is ignored for bulk writes as
    PG's bulk tiers ignore it. *connection* is accepted for protocol parity;
    the mirror owns no connections. *queue* is too: the batch row is written
    with its own ``batch_row.queue``, the same column the PG arm reads.
    """
    batch_id_str = str(batch_id)
    sized_batch_row = batch_row if batch_row is not None and batch_row.expected_size > 0 else None
    member_rows: list[JobRow] = []
    finalizer_row: JobRow | None = None
    # The call-wide rollback record every chunk appends to: the atomic
    # contract is the whole call's, not one chunk's.
    journal: list[_InsertedRow] = []
    created_batch_id: UUID | None = None

    try:
        if sized_batch_row is not None:
            finalizer_row = await _enqueue_atomic_finalizer(
                backend, finalizer_args, index_base=sized_batch_row.expected_size, journal=journal
            )
            _create_atomic_batch_row(
                backend,
                sized_batch_row,
                expected_size=sized_batch_row.expected_size,
                finalizer_row=finalizer_row,
            )
            created_batch_id = sized_batch_row.id

        # PG-tier parity for the chunked consumption + per-item failure
        # coordinates: the PG atomic arm re-chunks the stream inside the
        # backend and each chunk crosses the bulk build loop, whose
        # per-item jsonb NUL guard annotates at index_base + the chunk
        # position, i.e. stream-global indices, before the chunk's
        # INSERT. The mirror consumes the same chunks (same islice, same
        # chunk_size) and preflights each stamped chunk through the same
        # shared guards at the same base, so a NUL-bearing item surfaces
        # as the same annotated PayloadValidationError naming the same
        # caller-global index on both backends.
        item_count = 0
        it = iter(items)
        while True:
            chunk_raw = list(islice(it, chunk_size))
            if not chunk_raw:
                break
            chunk_base = item_count
            item_count += len(chunk_raw)
            chunk = [
                replace(
                    args,
                    metadata={**args.metadata, "batch_id": batch_id_str},
                )
                for args in chunk_raw
            ]
            member_rows.extend(
                await _enqueue_atomic_chunk(backend, chunk, index_base=chunk_base, journal=journal)
            )

        if sized_batch_row is None:
            finalizer_row = await _enqueue_atomic_finalizer(
                backend, finalizer_args, index_base=item_count, journal=journal
            )
            if batch_row is not None:
                _create_atomic_batch_row(
                    backend,
                    batch_row,
                    expected_size=item_count,
                    finalizer_row=finalizer_row,
                )
                created_batch_id = batch_row.id
    except BaseException:
        _rollback_inserted_rows(backend, journal)
        if created_batch_id is not None:
            backend._batches.pop(created_batch_id, None)
        raise

    if finalizer_row is None:
        return member_rows
    return [*member_rows, finalizer_row]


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


async def _enqueue_atomic_finalizer(
    backend: "InMemoryBackend",
    finalizer_args: EnqueueArgs | None,
    *,
    index_base: int,
    journal: list[_InsertedRow],
) -> JobRow | None:
    """Enqueue the atomic batch's finalizer, or ``None`` when there is none.

    *index_base* is the finalizer's caller-global coordinate: one past the
    last member (``expected_size`` on a sized batch, the consumed count on a
    streaming one); 0 would falsely accuse an innocent member.
    """
    if finalizer_args is None:
        return None
    rows = await _enqueue_atomic_chunk(
        backend, [finalizer_args], index_base=index_base, journal=journal
    )
    return rows[0]


def _create_atomic_batch_row(
    backend: "InMemoryBackend",
    batch_row: BatchRow,
    *,
    expected_size: int,
    finalizer_row: JobRow | None,
) -> None:
    """Write the atomic call's batch row.

    The row names the finalizer row that actually landed: an idempotency
    collision returns the stored holder's id, not the never-inserted
    ``finalizer_args.id``.
    """
    _create_batch(
        backend,
        batch_row.id,
        batch_row.queue,
        expected_size,
        batch_row.failure_threshold,
        finalizer_row.id if finalizer_row is not None else batch_row.finalizer_job_id,
        batch_row.originating_actor,
    )


def _prune_old_batches(
    backend: "InMemoryBackend",
    cutoff: datetime,
) -> int:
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

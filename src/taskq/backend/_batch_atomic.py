"""Driver-free write-order plan shared by both atomic batch backends.

:meth:`~taskq.backend.postgres.PostgresBackend.enqueue_batch_atomic` and
:meth:`~taskq.testing.in_memory.InMemoryBackend.enqueue_batch_atomic` must
agree, item for item, on the sized-vs-streaming write order, the
``batch_id`` stamping, the chunk coordinates, the finalizer linkage and the
``[*members, finalizer]`` return shape. This module owns that plan once;
each backend supplies two callbacks for the parts that genuinely differ
(SQL statements vs in-memory storage, and their own rollback envelope), so
the ordering rules cannot drift between the two production paths.

Deliberately imports only the standard library, :mod:`taskq.backend._protocol`,
and :mod:`taskq.constants`: importing ``taskq.backend._batch_sql`` here
would pull in ``asyncpg`` and break the driver-free testing boundary
(``tests/test_memory_jobs_fixture.py::test_testing_surface_imports_without_heavy_dependencies``).
"""

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from itertools import islice
from uuid import UUID

from taskq.backend._protocol import BatchRow, EnqueueArgs, JobRow
from taskq.constants import DEFAULT_CHUNK_SIZE

__all__ = ["AtomicBatchRowWriter", "AtomicChunkWriter", "run_atomic_batch_plan"]

type AtomicChunkWriter = Callable[[list[EnqueueArgs], int], Awaitable[list[JobRow]]]
"""Insert one chunk (already stamped with ``batch_id``) at *index_base*."""

type AtomicBatchRowWriter = Callable[[BatchRow, int, UUID | None], Awaitable[None]]
"""Write the ``batches`` row with the resolved size and finalizer link."""


async def _write_finalizer(
    finalizer_args: EnqueueArgs | None,
    *,
    index_base: int,
    enqueue_chunk: AtomicChunkWriter,
) -> JobRow | None:
    """Insert the finalizer through the same chunk writer, or return ``None``.

    *index_base* is the finalizer's caller-global coordinate: one past the
    last member (``expected_size`` on a sized batch, the consumed count on a
    streaming one); 0 would falsely accuse an innocent member.
    """
    if finalizer_args is None:
        return None
    rows = await enqueue_chunk([finalizer_args], index_base)
    return rows[0]


async def run_atomic_batch_plan(
    items: Iterable[EnqueueArgs],
    *,
    batch_id: UUID,
    batch_row: BatchRow | None,
    finalizer_args: EnqueueArgs | None,
    enqueue_chunk: AtomicChunkWriter,
    create_batch_row: AtomicBatchRowWriter,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> list[JobRow]:
    """Execute the shared atomic batch write plan, returning ``[*members, finalizer]``.

    Write order follows what the batch row already knows. A sized batch
    (``expected_size > 0``) writes the finalizer, then the batch row, then
    the member chunks, so a duplicate ``batch_id`` refuses before any member
    admission or insert work runs. A streaming batch (``expected_size == 0``,
    or no batch row) writes the members first, because its final size is only
    known once the iterable is drained.

    The finalizer is deliberately not stamped with ``batch_id`` metadata (it
    would count as its own batch's member and deadlock ``wait_for_batch``).
    The batch row names the finalizer row that actually landed: an
    idempotency collision returns the stored holder's id, not the
    never-inserted ``finalizer_args.id``.

    The callbacks own storage and cleanup: a backend that rolls back on
    exception (PostgreSQL's transaction/savepoint, the in-memory mirror's
    compensating journal) wraps this call, so the plan itself allocates no
    transaction and performs no rollback.
    """
    batch_id_str = str(batch_id)
    sized_batch_row = batch_row if batch_row is not None and batch_row.expected_size > 0 else None
    member_rows: list[JobRow] = []
    finalizer_row: JobRow | None = None

    if sized_batch_row is not None:
        finalizer_row = await _write_finalizer(
            finalizer_args,
            index_base=sized_batch_row.expected_size,
            enqueue_chunk=enqueue_chunk,
        )
        await create_batch_row(
            sized_batch_row,
            sized_batch_row.expected_size,
            finalizer_row.id if finalizer_row is not None else sized_batch_row.finalizer_job_id,
        )

    # Consume the iterable lazily in chunks, tracking each chunk's base in the
    # caller's coordinate space: the bulk tier's per-item annotations (the
    # jsonb NUL guard) name stream-global indices, and a chunk-local index
    # from inside this loop is unfixable at the client layer.
    item_count = 0
    it = iter(items)
    while True:
        chunk_raw = list(islice(it, chunk_size))
        if not chunk_raw:
            break
        chunk_base = item_count
        item_count += len(chunk_raw)
        chunk = [
            replace(args, metadata={**args.metadata, "batch_id": batch_id_str})
            for args in chunk_raw
        ]
        member_rows.extend(await enqueue_chunk(chunk, chunk_base))

    if sized_batch_row is None:
        finalizer_row = await _write_finalizer(
            finalizer_args,
            index_base=item_count,
            enqueue_chunk=enqueue_chunk,
        )
        if batch_row is not None:
            await create_batch_row(
                batch_row,
                item_count,
                finalizer_row.id if finalizer_row is not None else batch_row.finalizer_job_id,
            )

    if finalizer_row is None:
        return member_rows
    return [*member_rows, finalizer_row]

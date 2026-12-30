"""Shared builders for the in-memory dead-letter tests and parity suite.

Drives the twin's real writers (``enqueue`` → ``dispatch_batch`` →
``mark_failed_or_retry``), so capture is exercised through the same choke
point production code uses rather than a hand-inserted entry.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs, ErrorInfo, JobId
from taskq.dlq import DeadLetterEntry, DeadLetterFilter
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

START = datetime(2025, 1, 1, tzinfo=UTC)


def make_backend() -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(START))
    backend.register_actor_config(actor="test_actor")
    return backend


def evict_hot_source_job(backend: InMemoryBackend, job_id: JobId) -> None:
    """Remove one source job from the twin's hot store.

    The in-memory mirror of a source row leaving hot ``jobs`` on PostgreSQL
    (an archive move, a prune, or an operator's delete). No public backend
    seam removes a row, so the dead-letter suites reach into the private
    store through this one helper instead of repeating the access at every
    call site.
    """
    backend._jobs.pop(job_id, None)  # pyright: ignore[reportPrivateUsage]  # Why: the twin's hot store is the only representation of "still in jobs"; there is no public removal seam to use instead.


def args(
    *,
    metadata: dict[str, object] | None = None,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    schedule_to_close: datetime | None = None,
    queue: str = "default",
    queue_override: str | None = None,
) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor="test_actor",
        queue=queue,
        payload={"key": "value"},
        max_attempts=max_attempts,
        retry_kind=retry_kind,  # type: ignore[arg-type]  # Why: tests use the closed RetryKind vocabulary.
        scheduled_at=START,
        metadata=metadata if metadata is not None else {},
        schedule_to_close=schedule_to_close,
        queue_override=queue_override,
    )


async def failed_job(
    backend: InMemoryBackend,
    *,
    metadata: dict[str, object] | None = None,
    max_attempts: int = 3,
    retry_kind: str = "transient",
    schedule_to_close: datetime | None = None,
    error_class: str = "ValueError",
    queue: str = "default",
    queue_override: str | None = None,
) -> tuple[JobId, UUID]:
    row = await backend.enqueue(
        args(
            metadata=metadata,
            max_attempts=max_attempts,
            retry_kind=retry_kind,
            schedule_to_close=schedule_to_close,
            queue=queue,
            queue_override=queue_override,
        )
    )
    worker_id = new_uuid()
    claim_queues = [queue] if queue_override is None else [queue, queue_override]
    claimed = await backend.dispatch_batch(worker_id, claim_queues, 10, timedelta(seconds=60))
    assert [job.id for job in claimed] == [row.id]
    await backend.mark_failed_or_retry(
        row.id,
        worker_id,
        ErrorInfo(error_class=error_class, error_message="boom", error_traceback=None),
        None,
        attempt=1,
        claim_epoch=1,
    )
    return row.id, worker_id


async def single_open_entry(backend: InMemoryBackend) -> DeadLetterEntry:
    page = await backend.list_dead_letters(DeadLetterFilter(), limit=100)
    assert len(page.entries) == 1, page
    return page.entries[0]


async def entry_for(backend: InMemoryBackend, source_job_id: JobId) -> DeadLetterEntry:
    page = await backend.list_dead_letters(DeadLetterFilter(), limit=100)
    return next(entry for entry in page.entries if entry.source_job_id == source_job_id)

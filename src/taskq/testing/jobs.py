from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final
from uuid import UUID

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import (
    DEFAULT_UNIQUE_STATES,
    CancelPhase,
    EnqueueArgs,
    ErrorInfo,
    IdempotencyKey,
    IdentityKey,
    JobId,
    JobRow,
    JobStatus,
    RetryKind,
)
from taskq.testing.in_memory import InMemoryBackend

if TYPE_CHECKING:
    from taskq.backend.postgres import PostgresBackend

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()


class _UnsetType:
    """Type of the private omit-marker for ``make_job_row(locked_by_worker=...)``.

    Distinguishes "argument omitted: derive the lock from the status" from an
    explicit ``None`` (an unlocked running row).  Never exported.
    """


_UNSET: Final = _UnsetType()


def make_job_row(
    *,
    attempt: int = 1,
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
    schedule_to_close: datetime | None = None,
    identity_key: IdentityKey | None = None,
    trace_id: str | None = None,
    span_id: str | None = None,
    start_to_close: timedelta | None = None,
    heartbeat_timeout: timedelta | None = None,
    cancel_phase: int | CancelPhase | None = None,
    status: JobStatus = "running",
    priority: int = 0,
    error_class: str | None = None,
    error_message: str | None = None,
    payload: dict[str, object] | None = None,
    queue: str = "default",
    actor: str = "test_actor",
    progress_seq: int = 0,
    job_id: JobId | UUID | None = None,
    locked_by_worker: UUID | _UnsetType | None = _UNSET,
    last_heartbeat_at: datetime | None = None,
    queue_override: str | None = None,
) -> JobRow:
    """Build a JobRow with sensible defaults.

    ``job_id`` pins the row's id (normalized to ``JobId``); omit it (or pass
    ``None``) to mint a fresh UUIDv7.  ``locked_by_worker`` overrides the
    worker lock verbatim; omit it to keep the status-derived default
    (the module's own worker id when running, ``None`` otherwise) — pass ``None``
    explicitly for an unlocked running row.  ``last_heartbeat_at`` sets the
    heartbeat timestamp directly (default ``None``).
    """
    phase: CancelPhase
    if cancel_phase is None:
        phase = CancelPhase.NONE
    elif isinstance(cancel_phase, CancelPhase):
        phase = cancel_phase
    else:
        phase = CancelPhase(cancel_phase)

    row_id = JobId(job_id) if job_id is not None else new_job_id()

    locked_by: UUID | None
    if isinstance(locked_by_worker, _UnsetType):
        locked_by = _WORKER_ID if status == "running" else None
    else:
        locked_by = locked_by_worker

    return JobRow(
        id=row_id,
        actor=actor,
        queue=queue,
        identity_key=identity_key,
        fairness_key=None,
        payload=payload or {},
        payload_schema_ver=1,
        status=status,
        priority=priority,
        attempt=attempt,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        schedule_to_close=schedule_to_close,
        start_to_close=start_to_close,
        heartbeat_timeout=heartbeat_timeout,
        created_at=_NOW,
        scheduled_at=_NOW,
        started_at=_NOW if status == "running" else None,
        finished_at=None,
        last_heartbeat_at=last_heartbeat_at,
        locked_by_worker=locked_by,
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=phase,
        error_class=error_class,
        error_message=error_message,
        error_traceback=None,
        progress_state={},
        progress_seq=progress_seq,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=trace_id,
        span_id=span_id,
        metadata={},
        tags=(),
        queue_override=queue_override,
    )


def make_enqueue_args(
    *,
    actor: str = "test_actor",
    queue: str = "default",
    payload: dict[str, object] | None = None,
    idempotency_key: str | None = None,
    idempotency_scope: str = "",
    identity_key: str | None = None,
    scheduled_at: datetime | None = None,
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
    priority: int = 0,
    schedule_to_close: datetime | None = None,
    unique_for: timedelta | None = None,
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES,
    metadata: dict[str, object] | None = None,
    tags: tuple[str, ...] | None = None,
    retry_jitter: float | None = None,
    queue_override: str | None = None,
) -> EnqueueArgs:
    """Build EnqueueArgs with sensible defaults.

    ``scheduled_at`` defaults to 1 second in the past (relative to the
    Python wall clock) so freshly-enqueued test jobs can never classify
    as a future-"scheduled" job: the enqueue SQL compares against PG's
    ``clock_timestamp()``, and Python's monotonic/wall clock can diverge
    from PG's realtime clock enough under parallel load that a "now"
    computed here reads as still-future by the time the row lands.

    ``retry_jitter`` defaults to the ``EnqueueArgs`` field's own default;
    pass ``0.0`` to make a test's reclaim/retry timing assertions exact ,
    jitter is fleet randomness, and the suite doubles randomness at the
    boundary rather than sampling it.
    """
    base = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload=payload if payload is not None else {"value": 1},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=scheduled_at or (datetime.now(UTC) - timedelta(seconds=1)),
        priority=priority,
        schedule_to_close=schedule_to_close,
        idempotency_key=IdempotencyKey(idempotency_key) if idempotency_key is not None else None,
        idempotency_scope=idempotency_scope,
        identity_key=IdentityKey(identity_key) if identity_key is not None else None,
        unique_for=unique_for,
        unique_states=unique_states,
        metadata=metadata or {},
        tags=tags if tags is not None else (),
        queue_override=queue_override,
    )
    if retry_jitter is None:
        return base
    return replace(base, retry_jitter=retry_jitter)


def error_info(
    error_class: str = "ValueError",
    error_message: str = "boom",
) -> ErrorInfo:
    """Shorthand for ErrorInfo with error_traceback=None."""
    return ErrorInfo(
        error_class=error_class,
        error_message=error_message,
        error_traceback=None,
    )


async def enqueue_and_dispatch_memory(
    backend: InMemoryBackend,
    *,
    actor: str = "test_actor",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
) -> tuple[JobId, UUID]:
    """Enqueue and dispatch a job on the in-memory backend.

    Returns ``(job_id, worker_id)`` for the dispatched job.
    """
    now = backend._clock.now()  # type: ignore[reportPrivateUsage]  # Why: test-only
    args = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload={"key": "value"},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=now,
        tags=(),
    )
    await backend.enqueue(args)
    worker_id = backend.worker_id
    dispatched = await backend.dispatch_batch(
        worker_id,
        [queue],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    assert len(dispatched) == 1
    return dispatched[0].id, worker_id


async def enqueue_and_dispatch_pg(
    backend: PostgresBackend,
    worker_id: UUID | None = None,
    *,
    actor: str = "test_actor",
    queue: str = "default",
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
) -> tuple[JobId, UUID]:
    """Enqueue and dispatch a job on the Postgres backend through the real
    claim path, returning ``(job_id, worker_id)``.

    Twin of :func:`enqueue_and_dispatch_memory` for the PG side of an
    equivalence test. The claim goes through ``dispatch_batch`` rather
    than a hand-written fixture row because the events diet made the two
    paths observably different: a claim deliberately writes no
    ``job_events`` row (``backend/_dispatch.py``), so a fixture that
    inserts one leaves the PG event stream one row ahead of everything
    the memory twin can produce and breaks the cross-backend comparison.

    The worker row records the queue it claims, so the fleet reads that
    report workers' queues (``list_workers``, queue coverage) match the
    jobs this helper hands it.

    Requires a matching ``actor_config`` row for *actor* on *queue* before
    claiming: PostgreSQL's dispatch CTE joins ``actor_config`` even for
    uncapped actors. ``test_actor`` on ``"default"`` is included in
    :data:`~taskq.testing.pg.DEFAULT_ACTORS`; custom actors or queues must be
    seeded first via :func:`~taskq.testing.pg.seed_actors` or
    :func:`~taskq.testing.pg.reset_schema`.
    """
    from taskq.testing.pg import create_worker

    wid = worker_id or new_uuid()
    async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: test-only helper; the worker row must exist before dispatch claims against it, and the pool is the fixture's connection source.
        await create_worker(conn, backend._schema_name, wid, queues=[queue])  # pyright: ignore[reportPrivateUsage]  # Why: same test-only access to the rendered schema name.
    args = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload={"key": "value"},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=None,
    )
    row = await backend.enqueue(args)
    dispatched = await backend.dispatch_batch(
        wid,
        [queue],
        limit=1,
        lock_lease=timedelta(seconds=60),
    )
    if len(dispatched) != 1:
        raise AssertionError(
            f"enqueue_and_dispatch_pg expected to claim 1 job for actor {actor!r} on queue "
            f"{queue!r}, got {len(dispatched)} dispatched row(s). "
            f"Ensure an actor_config row exists for {actor!r} on queue {queue!r} "
            "(for example via seed_actors(conn, schema, actors=[...]))."
        )
    if dispatched[0].id != row.id:
        raise AssertionError(
            f"enqueue_and_dispatch_pg claimed job {dispatched[0].id} instead of newly enqueued "
            f"job {row.id} for actor {actor!r} on queue {queue!r}"
        )
    return row.id, wid


__all__ = [
    "enqueue_and_dispatch_memory",
    "enqueue_and_dispatch_pg",
    "error_info",
    "make_enqueue_args",
    "make_job_row",
]

"""Shared builders for the dead-letter-queue integration suites.

Every helper drives the real production path (``enqueue`` → ``dispatch_batch``
→ a terminal write / a raw status UPDATE that impersonates a writer's final
statement). They exist so the DLQ suites do not each re-grow the same
five-step job setup; the SQL they do carry is confined to the column states
whose *capture or deadline* behaviour is under test (a crash stamp, a
workflow node's ``step_key``, an elapsed ``schedule_to_close``), none of
which a public backend method exposes directly.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from uuid import UUID

import asyncpg

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import (
    EnqueueArgs,
    ErrorInfo,
    IdempotencyKey,
    IdentityKey,
    JobId,
    RetryKind,
)
from taskq.backend.postgres import PostgresBackend
from taskq.dlq import DeadLetterFilter, DeadLetterPage
from taskq.testing.pg import create_worker

DEFAULT_ACTOR = "test_actor"
DEFAULT_QUEUE = "default"


async def ensure_worker(backend: PostgresBackend, worker_id: UUID) -> None:
    async with backend._worker_pool.acquire() as conn:  # pyright: ignore[reportPrivateUsage]  # Why: the test-only worker registration seam the shared jobs helper uses too.
        await create_worker(conn, backend._schema_name, worker_id)  # pyright: ignore[reportPrivateUsage]


async def enqueue_and_claim(
    backend: PostgresBackend,
    worker_id: UUID,
    *,
    actor: str = DEFAULT_ACTOR,
    queue: str = DEFAULT_QUEUE,
    metadata: dict[str, object] | None = None,
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
    schedule_to_close: datetime | None = None,
    payload: dict[str, object] | None = None,
    identity_key: str | None = None,
    fairness_key: str | None = None,
    idempotency_key: str | None = None,
    idempotency_scope: str = "",
    priority: int = 0,
    tags: tuple[str, ...] = (),
    queue_override: str | None = None,
) -> JobId:
    """Enqueue one job and claim it through the real dispatch path."""
    args = EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue=queue,
        payload=payload if payload is not None else {"key": "value"},
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        scheduled_at=None,
        metadata=metadata if metadata is not None else {},
        schedule_to_close=schedule_to_close,
        identity_key=None if identity_key is None else IdentityKey(identity_key),
        fairness_key=fairness_key,
        idempotency_key=None if idempotency_key is None else IdempotencyKey(idempotency_key),
        idempotency_scope=idempotency_scope,
        priority=priority,
        tags=tags,
        queue_override=queue_override,
    )
    row = await backend.enqueue(args)
    claim_queues = [queue] if queue_override is None else [queue, queue_override]
    claimed = await backend.dispatch_batch(
        worker_id, claim_queues, limit=1, lock_lease=timedelta(seconds=60)
    )
    assert [r.id for r in claimed] == [row.id], "dispatch claimed an unexpected row"
    return row.id


async def fail_running_job(
    backend: PostgresBackend,
    job_id: JobId,
    worker_id: UUID,
    *,
    error_class: str = "ValueError",
    error_message: str = "boom",
    retry_delay: timedelta | None = None,
) -> None:
    await backend.mark_failed_or_retry(
        job_id,
        worker_id,
        ErrorInfo(error_class=error_class, error_message=error_message, error_traceback=None),
        retry_delay,
        attempt=1,
        claim_epoch=1,
    )


async def failed_job(
    backend: PostgresBackend,
    worker_id: UUID,
    *,
    actor: str = DEFAULT_ACTOR,
    metadata: dict[str, object] | None = None,
    max_attempts: int = 3,
    retry_kind: RetryKind = "transient",
    schedule_to_close: datetime | None = None,
    error_class: str = "ValueError",
    error_message: str = "boom",
    identity_key: str | None = None,
    fairness_key: str | None = None,
    idempotency_key: str | None = None,
    idempotency_scope: str = "",
    priority: int = 0,
    tags: tuple[str, ...] = (),
    queue_override: str | None = None,
) -> JobId:
    """Enqueue, claim, and terminalise one job through the real writers."""
    job_id = await enqueue_and_claim(
        backend,
        worker_id,
        actor=actor,
        metadata=metadata,
        max_attempts=max_attempts,
        retry_kind=retry_kind,
        schedule_to_close=schedule_to_close,
        identity_key=identity_key,
        fairness_key=fairness_key,
        idempotency_key=idempotency_key,
        idempotency_scope=idempotency_scope,
        priority=priority,
        tags=tags,
        queue_override=queue_override,
    )
    await fail_running_job(
        backend, job_id, worker_id, error_class=error_class, error_message=error_message
    )
    return job_id


async def stamp_terminal_status(
    conn: asyncpg.Connection,
    schema: str,
    job_id: JobId,
    *,
    status: str = "failed",
    error_class: str | None = "ValueError",
    retry_kind: str | None = None,
    step_key: str | None = None,
    attempt: int | None = None,
) -> None:
    """Impersonate a writer's final statement when the writer is not the
    subject under test (a crash stamp, a workflow node, a root)."""
    assignments = [
        "status = $2::" + f'"{schema}".job_status',
        "finished_at = clock_timestamp()",
        "error_class = $3",
        "locked_by_worker = NULL",
        "lock_expires_at = NULL",
    ]
    params: list[object] = [job_id, status, error_class]
    if retry_kind is not None:
        params.append(retry_kind)
        assignments.append(f"retry_kind = ${len(params)}")
    if step_key is not None:
        params.append(step_key)
        assignments.append(f"step_key = ${len(params)}")
    if attempt is not None:
        params.append(attempt)
        assignments.append(f"attempt = ${len(params)}")
    await conn.execute(
        f'UPDATE "{schema}".jobs SET {", ".join(assignments)} WHERE id = $1',  # noqa: S608  # Why: fixture-owned schema name; every caller value is a $N bind.
        *params,
    )


async def elapse_schedule_to_close(conn: asyncpg.Connection, schema: str, job_id: JobId) -> None:
    """Move a job's ``schedule_to_close`` into the past.

    The deadline predicates (the redrive refusal and the deadline sweep) read
    ``schedule_to_close <= clock_timestamp()`` on the server, so a suite that
    needs an elapsed budget stamps the column the same way a slow attempt
    would have left it. Real time cannot produce this within a test, which is
    why the write lives here rather than in the public backend surface.
    """
    await conn.execute(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: fixture-owned schema identifier; the id is a $1 bind.
        "SET schedule_to_close = clock_timestamp() - interval '1 second' WHERE id = $1",
        job_id,
    )


async def backdate_open_episode(
    conn: asyncpg.Connection,
    schema: str,
    dead_letter_id: UUID,
    *,
    age: timedelta,
) -> None:
    """Move one OPEN episode's ``entered_at`` *age* into the past.

    The oldest-episode-age gauge is computed from the database clock, so a
    suite that needs an age it can tell apart from "just arrived" stamps the
    column the way elapsed time would have left it. Real time cannot produce
    hours inside a test, which is why the write lives here rather than in the
    public backend surface (the ``elapse_schedule_to_close`` precedent).
    """
    await conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; every value is a $N bind.
        "SET entered_at = clock_timestamp() - $2::interval "
        "WHERE dead_letter_id = $1 AND state = 'open'",
        dead_letter_id,
        age,
    )


async def age_closed_episodes(
    conn: asyncpg.Connection,
    schema: str,
    *,
    age: timedelta,
    dead_letter_ids: Sequence[UUID] | None = None,
) -> None:
    """Move CLOSED episodes' ``closed_at`` *age* into the past.

    The retention prune compares ``closed_at`` against the database clock; an
    episode closed by a real operator action carries "now", so a suite that
    needs it past the retention window stamps the closed timestamp. Open
    episodes are left untouched: the prune never age-deletes them, and a
    redriven episode is retained separately while its source is still hot.

    *dead_letter_ids* ages only those episodes, so a suite can order its
    closed population by age — the prune's candidate window is oldest-first,
    and whether an eligible row sits in front of or behind the rows it must
    skip is exactly what starvation depends on.
    """
    only = "" if dead_letter_ids is None else "AND dead_letter_id = ANY($2::uuid[])"
    params: list[object] = [age]
    if dead_letter_ids is not None:
        params.append(list(dead_letter_ids))
    await conn.execute(
        f'UPDATE "{schema}".dead_letter_entries '  # noqa: S608  # Why: fixture-owned schema identifier; the age and ids are binds.
        "SET closed_at = clock_timestamp() - $1::interval "
        f"WHERE state <> 'open' {only}",
        *params,
    )


async def entries_for(
    conn: asyncpg.Connection,
    schema: str,
    source_job_id: JobId | None = None,
) -> list[asyncpg.Record]:
    where = "" if source_job_id is None else "WHERE source_job_id = $1"
    params: tuple[object, ...] = () if source_job_id is None else (source_job_id,)
    return await conn.fetch(
        f'SELECT * FROM "{schema}".dead_letter_entries {where} '  # noqa: S608
        "ORDER BY entered_at, dead_letter_id",
        *params,
    )


async def open_entries(
    backend: PostgresBackend,
    *,
    actor: str | None = None,
) -> DeadLetterPage:
    return await backend.list_dead_letters(DeadLetterFilter(actor=actor), limit=1000, cursor=None)


def fresh_worker_id() -> UUID:
    """A worker id for one test; named so the call sites read as intent."""
    return new_uuid()

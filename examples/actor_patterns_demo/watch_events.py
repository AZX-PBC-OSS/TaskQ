"""Resumable event consumption: persisted cursor, dedupe, and retention gaps.

A consumer tails the fleet's ``job_events`` feed from a persisted cursor
while a burst of jobs churns through a real worker. The first pass
processes one event but stops before persisting its cursor, modelling a
crash between delivery and checkpointing. The resumed consumer starts at
the last persisted cursor, sees the duplicate delivery, deduplicates it
by ``event_id``, and catches up on every committed event. The scenario
then ages the consumed events, runs the production retention deleter, and
resumes from the stale cursor to show the feed fails loudly with
``EventRetentionGapError`` instead of skipping to live.
"""

from __future__ import annotations

import asyncio
import contextlib
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from examples._demo_runtime import (
    DemoEnvironment,
    WorkerProcess,
    close_connection,
    finish_cleanup,
    say,
    wait_for_job_terminal,
    wait_until,
    write_text_atomic,
)
from examples.actor_patterns_demo.runtime import running_worker
from taskq import ActorRef, TaskQ, actor
from taskq.backend.postgres import PostgresBackend
from taskq.exceptions import EventRetentionGapError

QUEUE = "actor_events_demo"
ACTOR_NAME = "demo_event_job"
JOB_TAG = "actor-events-demo"
BURST_SIZE = 6


class EventJobPayload(BaseModel):
    seq: int


@actor(name=ACTOR_NAME, queue=QUEUE)
async def event_job(payload: EventJobPayload) -> dict[str, int]:
    return {"seq": payload.seq}


ACTORS: dict[str, ActorRef[Any, Any]] = {ACTOR_NAME: event_job}


@dataclass(frozen=True, slots=True)
class EventsEvidence:
    """Observed cursor, delivery, dedupe, and retention-gap behaviour."""

    job_ids: tuple[str, ...]
    expected_event_ids: tuple[int, ...]
    first_seen_event_ids: tuple[int, ...]
    duplicate_event_ids: tuple[int, ...]
    raw_delivery_count: int
    resume_cursor: int
    persisted_cursor: int
    cursor_file_value: int
    swept_event_count: int
    gap_error_cursor: int
    gap_error_pruned_through_id: int


def _write_cursor(path: Path, cursor: int) -> None:
    """Persist the consumer cursor atomically."""
    write_text_atomic(path, f"{cursor}\n")


def _read_cursor(path: Path) -> int:
    if not path.exists():
        return 0
    text = path.read_text(encoding="utf-8").strip()
    return int(text) if text else 0


@dataclass(slots=True)
class CursorConsumer:
    """A cursor-persisting consumer that deduplicates delivery by event id."""

    cursor_path: Path
    persisted_cursor: int
    processed_event_ids: set[int]
    first_seen_event_ids: list[int]
    duplicate_event_ids: list[int]
    raw_deliveries: list[int]

    def record(self, event_id: int, *, persist: bool = True) -> None:
        self.raw_deliveries.append(event_id)
        if event_id in self.processed_event_ids:
            self.duplicate_event_ids.append(event_id)
        else:
            self.processed_event_ids.add(event_id)
            self.first_seen_event_ids.append(event_id)
        self.persisted_cursor = max(self.persisted_cursor, event_id)
        if persist:
            _write_cursor(self.cursor_path, self.persisted_cursor)


def _new_consumer(cursor_path: Path) -> CursorConsumer:
    return CursorConsumer(
        cursor_path=cursor_path,
        persisted_cursor=_read_cursor(cursor_path),
        processed_event_ids=set(),
        first_seen_event_ids=[],
        duplicate_event_ids=[],
        raw_deliveries=[],
    )


async def _events_for_jobs(
    conn: asyncpg.Connection, schema: str, job_ids: Sequence[UUID]
) -> list[int]:
    rows = await conn.fetch(
        f'SELECT id::bigint AS id FROM "{schema}".job_events '  # noqa: S608  # Why: only the validated schema name is interpolated; the job ids are bound.
        "WHERE job_id = ANY($1::uuid[]) ORDER BY id",
        list(job_ids),
    )
    return [int(row["id"]) for row in rows]


class EventConsumerError(RuntimeError):
    """Raised when the background live event consumer stops before catching up."""


def _consumer_failed_error(exc: Exception) -> EventConsumerError:
    return EventConsumerError(f"live event consumer failed with {type(exc).__name__}: {exc}")


def _raise_if_consumer_stopped(consumer_task: asyncio.Task[None]) -> None:
    """Fail fast when the background consumer exits before catching up."""
    if not consumer_task.done():
        return
    if consumer_task.cancelled():
        raise EventConsumerError("live event consumer was cancelled before catching up")
    exc = consumer_task.exception()
    if exc is not None:
        if isinstance(exc, Exception):
            raise _consumer_failed_error(exc) from exc
        raise exc
    raise EventConsumerError("live event consumer exited unexpectedly before catching up")


async def _stop_consumer(
    consumer_task: asyncio.Task[None],
    *,
    reraise_failure: bool,
) -> None:
    """Cancel the live consumer task, finish its teardown, and surface unobserved failures."""
    if consumer_task.done():
        failure = None if consumer_task.cancelled() else consumer_task.exception()
    else:
        consumer_task.cancel()

        async def _wait_done() -> BaseException | None:
            await asyncio.wait({consumer_task})
            return None if consumer_task.cancelled() else consumer_task.exception()

        failure = await finish_cleanup(_wait_done())

    if failure is not None and reraise_failure:
        if isinstance(failure, Exception):
            raise _consumer_failed_error(failure) from failure
        raise failure


async def _consume_live(client: TaskQ, consumer: CursorConsumer) -> None:
    stream = client.watch_events(
        after_id=consumer.persisted_cursor,
        poll_interval=0.02,
        batch_size=4,
    )
    async with contextlib.aclosing(stream):
        async for event in stream:
            consumer.record(event.event_id)


async def run_events(environment: DemoEnvironment) -> EventsEvidence:
    """Run the event stream scenario against *environment*."""
    with tempfile.TemporaryDirectory(prefix="actor-patterns-events-") as tmp:
        workdir = Path(tmp)
        async with running_worker(
            environment,
            scenario="events",
            queues=[QUEUE],
            log_path=workdir / "worker.log",
            extra_env={
                "TASKQ_MAX_CONCURRENCY": "4",
                # The scenario's explicit production sweep is the only deleter.
                "TASKQ_EVENT_RETENTION_PERIOD": "0",
            },
        ) as worker:
            return await _run_events(environment, worker, workdir / "consumer-cursor.txt")


async def _run_events(
    environment: DemoEnvironment, worker: WorkerProcess, cursor_path: Path
) -> EventsEvidence:
    schema = environment.schema
    _write_cursor(cursor_path, 0)
    conn = await asyncpg.connect(environment.dsn)
    try:
        async with TaskQ(dsn=environment.dsn, schema=schema, enable_redis=False) as client:
            anchor = await client.enqueue(event_job, EventJobPayload(seq=0), tags=[JOB_TAG])
            anchor_row = await wait_for_job_terminal(
                conn, schema, anchor.job_id, label="anchor", worker=worker
            )
            if str(anchor_row["status"]) != "succeeded":
                raise RuntimeError(f"the anchor job finished {anchor_row['status']!r}")
            job_ids: list[UUID] = [anchor.job_id]

            consumer = _new_consumer(cursor_path)

            # First pass: process one event, then stop before persisting the
            # cursor. The persisted file still reads 0 when this stream closes.
            first_stream = client.watch_events(
                after_id=0,
                poll_interval=0.02,
                batch_size=4,
            )
            async with contextlib.aclosing(first_stream):
                first_event = await anext(first_stream)
                consumer.record(first_event.event_id, persist=False)
            consumer.persisted_cursor = _read_cursor(cursor_path)
            resume_cursor = consumer.persisted_cursor
            say(
                "The first consumer pass processed an event and stopped before "
                "persisting its cursor."
            )

            consumer_task = asyncio.create_task(_consume_live(client, consumer))
            try:
                burst = []
                for index in range(BURST_SIZE):
                    burst.append(
                        await client.enqueue(
                            event_job, EventJobPayload(seq=index + 1), tags=[JOB_TAG]
                        )
                    )
                job_ids.extend(handle.job_id for handle in burst)
                for handle in burst:
                    burst_row = await wait_for_job_terminal(
                        conn, schema, handle.job_id, label="burst", worker=worker
                    )
                    if str(burst_row["status"]) != "succeeded":
                        raise RuntimeError(
                            f"burst job {handle.job_id} finished {burst_row['status']!r}"
                        )

                async def _caught_up() -> list[int] | None:
                    _raise_if_consumer_stopped(consumer_task)
                    expected = await _events_for_jobs(conn, schema, job_ids)
                    if not expected:
                        return None
                    if not set(expected) <= consumer.processed_event_ids:
                        return None
                    if consumer.persisted_cursor < expected[-1]:
                        return None
                    return expected

                expected_ids = await wait_until(
                    "the resumed consumer to catch up with every committed event",
                    _caught_up,
                    worker=worker,
                )
            except BaseException:
                await _stop_consumer(consumer_task, reraise_failure=False)
                raise
            else:
                await _stop_consumer(consumer_task, reraise_failure=True)

            say(
                "The resumed consumer caught up under churn, deduplicating the "
                "redelivered event by event_id."
            )

            cursor_file_value = _read_cursor(cursor_path)

            # Age the consumed events past a 1-day retention window and run the
            # production retention deleter once. The cursor now points behind
            # the advanced prune watermark.
            stale_cursor = consumer.first_seen_event_ids[0]
            await conn.execute(
                f'UPDATE "{schema}".job_events '  # noqa: S608  # Why: only the validated schema name is interpolated; values are bound.
                "SET occurred_at = clock_timestamp() - interval '365 days' "
                "WHERE job_id = ANY($1::uuid[])",
                job_ids,
            )
            swept_event_count = await PostgresBackend.sweep_expired_events(
                conn,
                schema=schema,
                retention=timedelta(days=1),
                batch_size=1000,
            )
            if swept_event_count != len(expected_ids):
                raise RuntimeError(
                    f"retention sweep deleted {swept_event_count} events, expected "
                    f"{len(expected_ids)}"
                )

            gap_stream = client.watch_events(
                after_id=stale_cursor,
                poll_interval=0.02,
            )
            async with contextlib.aclosing(gap_stream):
                try:
                    await anext(gap_stream)
                except EventRetentionGapError as exc:
                    gap_error_cursor = exc.cursor
                    gap_error_pruned_through_id = exc.pruned_through_id
                else:
                    raise RuntimeError(
                        "watch_events yielded an event instead of reporting the retention gap"
                    )
            say(
                "Resuming from the stale cursor raised EventRetentionGapError with the "
                "deleted watermark named."
            )

            return EventsEvidence(
                job_ids=tuple(str(job_id) for job_id in job_ids),
                expected_event_ids=tuple(expected_ids),
                first_seen_event_ids=tuple(consumer.first_seen_event_ids),
                duplicate_event_ids=tuple(consumer.duplicate_event_ids),
                raw_delivery_count=len(consumer.raw_deliveries),
                resume_cursor=resume_cursor,
                persisted_cursor=consumer.persisted_cursor,
                cursor_file_value=cursor_file_value,
                swept_event_count=swept_event_count,
                gap_error_cursor=gap_error_cursor,
                gap_error_pruned_through_id=gap_error_pruned_through_id,
            )
    finally:
        await finish_cleanup(close_connection(conn))

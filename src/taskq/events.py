"""Resumable, poll-only subscription to the fleet's job-lifecycle events.

TaskQ's recorded job transitions are appended to ``taskq.job_events``. Today's
writers emit ``state_change`` and ``cancel_request``; the column also documents
``heartbeat_miss`` and ``progress`` for future or third-party writers. This
module tails that log from a caller-persisted ``event_id`` cursor and yields
:class:`EventRow` objects::

    cursor = await load_cursor()          # 0 replays from the oldest retained row
    async for event in tq.watch_events(after_id=cursor):   # tq: an open TaskQ
        await deliver(event)              # at-least-once: dedupe on event_id
        cursor = event.event_id
        await save_cursor(cursor)         # persist AFTER processing

:meth:`TaskQ.stream <taskq.TaskQ.stream>` (``taskq.JobEvent``) is the other
half of the surface and is untouched: it follows one job's live state from
now, this feed follows the whole fleet's event log from a cursor.

Poll-only by design
-------------------
No ``LISTEN`` registration and no dedicated connection: every read goes
through the client's existing backend pool, so any number of subscribers can
sit behind a transaction-pooling proxy and a stopped subscriber returns its
checkout immediately. When caught up the feed costs one bounded event-page
scan per ``poll_interval``, plus two singleton prune-watermark reads once the
cursor is above ``0`` on backends with the retention gate. A batch that fills
``batch_size`` is re-polled immediately, so a consumer resuming far behind
catches up at query speed instead of at one batch per interval.

Cursor modes
------------
``after_id="latest"`` (the default) starts at the tail: the current
``GREATEST(MAX(id), pruned_through_id)`` is snapshotted once when iteration
starts, so only events written afterwards are delivered. ``after_id=0``
replays from the oldest retained event. ``after_id=N > 0`` resumes a
persisted cursor.

Filters
-------
``kinds``, ``actors``, ``queues`` and ``job_ids`` narrow the feed; ``None``
means unfiltered on that dimension, a bare string is one filter value, and an
empty collection matches nothing. ``actors``/``queues`` are attributes of the
owning job, resolved through its
``jobs`` row by primary key on the bounded batch, and only when one of the
two filters is given. The cursor advances over the whole scanned window, not
just the delivered rows, so a sparse filter neither starves nor re-reads.

Nothing is delivered for a transition TaskQ does not record: ``pending ->
running`` writes no ``job_events`` row. A job that succeeds on its first
attempt therefore has no earlier ``state_change``; a retry or ``Snooze``
writes ``running -> scheduled`` before the terminal event, and cancel requests
are separate rows. The ``jobs`` row is the current-state source of truth;
this feed is the history.

Loss, and how loudly the feed reports it
----------------------------------------
*Retention.* Event retention deletes rows by age and the terminal prune
cascades them away with their job; both record the highest deleted id in the
event-prune watermark. A cursor strictly behind that watermark has lost
events no poll can refill, so the feed ends with
:class:`~taskq.exceptions.EventRetentionGapError` before yielding anything
rather than silently skipping to live.

*Late-committing writers.* Ids are allocated at INSERT time but commit out of
order, so a ``job_events`` writer transaction open longer than the
visibility-delay margin (``visibility_delay``, 2 s by default) can commit a
lower-id row behind an already-advanced cursor. The scan holds back rows
inside the margin, and a long-open writer is reported as a structured
``watch-events-visibility-delay-at-risk`` warning on a slow cadence; the
assumption itself is enforced by nothing in SQL.
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterator, Sequence
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Literal

from taskq.backend._protocol import (
    DEFAULT_EVENT_POLL_LIMIT,
    DEFAULT_EVENT_VISIBILITY_DELAY,
    EVENT_KIND_CANCEL_REQUEST,
    EVENT_KIND_HEARTBEAT_MISS,
    EVENT_KIND_PROGRESS,
    EVENT_KIND_STATE_CHANGE,
    EventKind,
    EventRow,
    JobId,
)
from taskq.client._event_cursor import maybe_probe_visibility_risk, poll_durable_events
from taskq.exceptions import EventRetentionGapError

if TYPE_CHECKING:
    from taskq.client._taskq import TaskQ

__all__ = [
    "DEFAULT_EVENT_POLL_LIMIT",
    "DEFAULT_EVENT_VISIBILITY_DELAY",
    "EVENT_KIND_CANCEL_REQUEST",
    "EVENT_KIND_HEARTBEAT_MISS",
    "EVENT_KIND_PROGRESS",
    "EVENT_KIND_STATE_CHANGE",
    "EventKind",
    "EventRetentionGapError",
    "EventRow",
    "watch_events",
]

_STREAM_NAME = "watch_events"
"""This stream's name for the shared durability-cursor signals: the
retention-gap message and the ``watch-events-*`` visibility-probe log
events."""


async def watch_events(
    tq: TaskQ,
    after_id: int | Literal["latest"] = "latest",
    *,
    kinds: Sequence[str] | None = None,
    actors: Sequence[str] | None = None,
    queues: Sequence[str] | None = None,
    job_ids: Sequence[JobId] | None = None,
    poll_interval: float = 1.0,
    batch_size: int = DEFAULT_EVENT_POLL_LIMIT,
    visibility_delay: timedelta | None = None,
) -> AsyncIterator[EventRow]:
    """Yield lifecycle events after *after_id*, fleet-wide, as they commit.

    Delivery is at-least-once, ordered by the monotonic ``event_id``: persist
    the cursor *after* processing an event and dedupe on ``event_id``, since a
    crash between processing and persisting re-delivers that one event.

    Args:
        tq: The open client whose backend pool every poll reads through.
        after_id: Where to start. ``"latest"`` snapshots the tail when
            iteration starts and delivers only later events; ``0`` replays
            from the oldest retained event; ``N > 0`` resumes a persisted
            cursor.
        kinds: Accept only these ``job_events.kind`` values.
        actors: Accept only events of jobs owned by these actors.
        queues: Accept only events of jobs in these queues.
        job_ids: Accept only events of these jobs.
        poll_interval: Seconds to wait between polls while caught up.
        batch_size: Rows per poll; a full batch is drained immediately.
        visibility_delay: Trailing-watermark margin held back from the scan
            (backend default, 2 s, when ``None``); see the module docstring.

    Raises:
        RuntimeError: The client is not open (``await tq.open()`` /
            ``async with TaskQ(...)``).
        ValueError: *after_id* is not ``"latest"`` or a non-negative integer,
            *poll_interval* is not a positive finite number of seconds,
            *batch_size* is not positive, or *visibility_delay* is negative.
            Raised at the first iteration, before any polling.
        EventRetentionGapError: The cursor fell behind the event-prune
            watermark, so retention deleted events that were never delivered.
            Raised before the surviving events are yielded: the feed ends
            loudly instead of skipping to live.
    """
    start_cursor = _parse_start_cursor(after_id)
    _validate_poll_settings(poll_interval, batch_size, visibility_delay)
    backend = tq.backend
    cursor = await backend.latest_event_id() if start_cursor is None else start_cursor
    next_page = partial(
        backend.poll_job_events,
        kinds=kinds,
        actors=actors,
        queues=queues,
        job_ids=job_ids,
        limit=batch_size,
        visibility_delay=visibility_delay,
    )
    last_risk_probe = asyncio.get_running_loop().time()
    while True:
        page = await poll_durable_events(tq, cursor, next_page, stream_name=_STREAM_NAME)
        for event in page.events:
            yield event
        # The page's cursor covers the whole visible raw window (not just the
        # rows the filters delivered), so a window that matched nothing advances
        # instead of being re-read; it moves only once the page is fully
        # delivered, so a consumer that stops mid-page resumes from its own
        # persisted event_id and re-reads the rest.
        cursor = page.next_cursor
        last_risk_probe = await maybe_probe_visibility_risk(
            tq,
            last_risk_probe,
            stream_name=_STREAM_NAME,
            visibility_delay=visibility_delay,
        )
        if not page.has_more:
            await asyncio.sleep(poll_interval)


def _parse_start_cursor(after_id: object) -> int | None:
    """Validate the caller's cursor; ``None`` means "snapshot the tail".

    ``bool`` is rejected explicitly: it is an ``int`` subclass, so
    ``after_id=True`` would otherwise silently mean "resume after event 1".
    """
    if after_id == "latest":
        return None
    if isinstance(after_id, bool) or not isinstance(after_id, int):
        raise ValueError(f'after_id must be "latest" or a non-negative integer, got {after_id!r}')
    if after_id < 0:
        raise ValueError(f"after_id must be >= 0, got {after_id}")
    return after_id


def _validate_poll_settings(
    poll_interval: float,
    batch_size: int,
    visibility_delay: timedelta | None,
) -> None:
    """Reject a poll loop that could not run or would spin."""
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValueError(
            f"poll_interval must be a positive, finite number of seconds, got {poll_interval!r}"
        )
    if batch_size <= 0:
        raise ValueError(f"batch_size must be > 0, got {batch_size}")
    if visibility_delay is not None and visibility_delay < timedelta(0):
        raise ValueError(f"visibility_delay must be >= 0, got {visibility_delay}")

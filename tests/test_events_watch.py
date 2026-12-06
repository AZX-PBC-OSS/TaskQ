"""Behavioural pins for the public lifecycle-events subscriber.

``TaskQ.watch_events`` / ``taskq.events.watch_events`` tail ``job_events``
through the client's backend pool. These tests drive the real subscriber over
the in-memory backend - the same client code production runs, with
``InMemoryBackend.poll_job_events`` supplying the pages - and assert what a
consumer can observe: which events arrive, in what order, how the cursor
advances (including over windows the filters reject), when the loop sleeps and
when it drains, how loudly retention loss ends the stream, and what stopping
the stream leaves behind.

The assembled real-Postgres proof of the same surface (late-committing
writers, forced and concurrent prunes, many concurrent subscribers) belongs to
the container-backed suite; this module is the fast, hermetic half.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from structlog.testing import capture_logs

from taskq.backend._protocol import (
    EVENT_KIND_CANCEL_REQUEST,
    EVENT_KIND_PROGRESS,
    EVENT_KIND_STATE_CHANGE,
    EventBatch,
    EventRow,
    JobId,
    LongRunningJobEventsWriter,
)
from taskq.client._jobs import JobsClient
from taskq.client._taskq import TaskQ
from taskq.events import EventRetentionGapError, watch_events
from taskq.settings import TaskQSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args

_START = datetime(2025, 1, 1, tzinfo=UTC)
_GRACE_TIMEOUT = 2.0
"""Upper bound for an operation that completes in milliseconds: a bound, not
a pace. A stream that paces a drain instead of re-polling breaches it."""

_MARGIN_CLEARANCE = timedelta(seconds=5)
"""How far a ``"latest"`` fixture advances ``FakeClock`` past the default
2 s visibility margin after seeding pre-subscription history: the startup
anchor then skips that history (it sits outside the margin) exactly as a
real fleet's does, while post-subscription writes are stamped at the
later clock time."""

_ALPHA = "watch_alpha"
_BETA = "watch_beta"
_Q_ALPHA = "watch_q_alpha"
_Q_BETA = "watch_q_beta"


# ── Fixtures and helpers ───────────────────────────────────────────


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(start=_START))


def _make_taskq(backend: InMemoryBackend) -> TaskQ:
    """A ``TaskQ`` whose backend is *backend*.

    ``TaskQ`` builds its backend from a Postgres pool, so the in-memory
    transport suite injects one instead - the pattern ``test_watch_reclaims``
    established. ``watch_events`` reads only the client's backend.
    """
    tq = TaskQ.__new__(TaskQ)
    tq._client = JobsClient(  # pyright: ignore[reportPrivateUsage]  # Why: the injection seam above; TaskQ's constructor cannot take an in-memory backend.
        backend,
        settings=TaskQSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"}),
    )
    return tq


async def _enqueue_job(backend: InMemoryBackend, *, actor: str, queue: str) -> JobId:
    row = await backend.enqueue(make_enqueue_args(actor=actor, queue=queue, scheduled_at=_START))
    return row.id


def _append_event(backend: InMemoryBackend, event_id: int, job_id: JobId, kind: str) -> None:
    # Stamped at the backend's own clock so a fixture that advances
    # FakeClock past the visibility margin controls each row's age the way
    # the startup anchor reads it.
    backend._events.append(  # pyright: ignore[reportPrivateUsage]  # Why: the in-memory log is the seam under test; its writers mint ids in insertion order only.
        EventRow(
            event_id=event_id,
            job_id=job_id,
            occurred_at=backend._clock.now(),  # pyright: ignore[reportPrivateUsage]  # Why: the injected clock is the fixture's age control.
            kind=kind,
            detail={},
        )
    )
    backend._event_seq = event_id  # pyright: ignore[reportPrivateUsage]  # Why: keep the backend's own append counter in step with the seeded log.


def _seed_event_log(
    backend: InMemoryBackend,
    rows: Sequence[tuple[int, JobId, str]],
) -> None:
    """Replace the backend's event log with *rows* of ``(id, job, kind)``.

    The in-memory writers mint ids in insertion order and only write the kinds
    TaskQ itself writes, so a test that needs a known id/kind sequence writes
    the stored rows directly - the fixture technique
    ``test_events_poll_parity_pg`` uses for the same reason.
    """
    backend._events.clear()  # pyright: ignore[reportPrivateUsage]  # Why: the page starts from this fixture's log, not whatever the enqueue path left.
    for event_id, job_id, kind in rows:
        _append_event(backend, event_id, job_id, kind)


def _prune_inside_each_non_empty_scan(backend: InMemoryBackend, *, prune_through: int) -> None:
    """Model a retention sweep committing between a poll's scan and its
    post-scan watermark re-read, behind a cursor that has already advanced
    past zero.

    The page is built from the pre-sweep log, then the watermark jumps past
    the consumer's pre-poll cursor: the interleaving in which a poll would hand
    over survivors and advance the cursor over rows retention already deleted,
    with nothing raised anywhere unless the stream refuses the page.

    Fires only on scans whose ``after_id`` is past zero: a sweep racing a
    cursor-0 replay's first page is the post-startup gap the replay baseline
    gate must refuse outright, and is pinned separately by
    ``test_a_replay_cursor_at_zero_reports_a_post_startup_prune``.
    """
    scan = InMemoryBackend.poll_job_events

    async def _scan_then_prune(after_id: int, **kwargs: Any) -> EventBatch:
        page = await scan(backend, after_id, **kwargs)
        if page.events and after_id > 0:
            backend._events_pruned_through = prune_through  # pyright: ignore[reportPrivateUsage]  # Why: the concurrent deleter's committed watermark.
        return page

    backend.poll_job_events = _scan_then_prune  # type: ignore[method-assign]  # Why: the instance seam a concurrent sweep commits through; no backend API advances the watermark on demand.


def _signal_latest_snapshot(backend: InMemoryBackend) -> asyncio.Event:
    """Signal when a ``"latest"`` stream has read its startup watermark.

    Lets a test append the next event strictly *after* the snapshot, so the
    snapshot stays what it claims to be - the tail at subscription time - and
    not what the test happened to seed.
    """
    snapshotted = asyncio.Event()
    latest = InMemoryBackend.latest_event_id

    async def _latest_then_signal(*args: Any, **kwargs: Any) -> int:
        value = await latest(backend, *args, **kwargs)
        snapshotted.set()
        return value

    backend.latest_event_id = _latest_then_signal  # type: ignore[method-assign]  # Why: observation of the startup snapshot, which the public surface deliberately performs once.
    return snapshotted


async def _take(stream: AsyncIterator[EventRow], n: int) -> list[EventRow]:
    """Take exactly *n* events and stop iterating (the caller closes)."""
    collected: list[EventRow] = []
    async for event in stream:
        collected.append(event)
        if len(collected) >= n:
            break
    return collected


async def _collect(tq: TaskQ, *, n: int, **kwargs: Any) -> list[EventRow]:
    """The public stream read as a consumer sees it, with an overall bound."""
    async with _opened(tq.watch_events(**kwargs)) as stream:
        return await asyncio.wait_for(_take(stream, n), timeout=_GRACE_TIMEOUT)


def _open_via_method(tq: TaskQ, **kwargs: Any) -> AsyncIterator[EventRow]:
    return tq.watch_events(**kwargs)


def _open_via_module(tq: TaskQ, **kwargs: Any) -> AsyncIterator[EventRow]:
    return watch_events(tq, **kwargs)


@contextlib.asynccontextmanager
async def _opened(stream: AsyncIterator[EventRow]) -> AsyncGenerator[AsyncIterator[EventRow]]:
    """Iterate *stream* and close it on every exit, so a failing assertion
    never leaves a suspended generator for the GC to finalise."""
    async with contextlib.aclosing(stream):
        yield stream


_ENTRY_POINTS = pytest.mark.parametrize(
    "open_stream",
    [_open_via_method, _open_via_module],
    ids=["taskq-method", "events-module"],
)
"""Both public doors: the method must reach the module function, so every
boundary contract is pinned through each of them."""


# ── Cursor modes ───────────────────────────────────────────────────


async def test_replay_from_zero_delivers_the_retained_log_in_order() -> None:
    """``after_id=0`` is replay: the whole retained log, ascending."""
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(
        backend,
        [
            (1, job, EVENT_KIND_STATE_CHANGE),
            (2, job, EVENT_KIND_PROGRESS),
            (3, job, EVENT_KIND_STATE_CHANGE),
        ],
    )

    events = await _collect(_make_taskq(backend), n=3, after_id=0)

    assert [event.event_id for event in events] == [1, 2, 3]
    assert [event.kind for event in events] == [
        EVENT_KIND_STATE_CHANGE,
        EVENT_KIND_PROGRESS,
        EVENT_KIND_STATE_CHANGE,
    ]


async def test_resuming_from_a_persisted_cursor_skips_delivered_events() -> None:
    """``after_id=N`` resumes where the consumer persisted: no re-delivery of
    N or anything below it, and the surviving tail in cursor order."""
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(
        backend,
        [(1, job, EVENT_KIND_STATE_CHANGE), (2, job, EVENT_KIND_PROGRESS)],
    )

    events = await _collect(_make_taskq(backend), n=1, after_id=1)

    assert [event.event_id for event in events] == [2]


async def test_latest_delivers_only_events_written_after_it_started() -> None:
    """``"latest"`` snapshots the tail once, then follows it: rows already
    stored when iteration starts are history the subscriber asked to skip."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(backend, [(1, job, EVENT_KIND_STATE_CHANGE)])
    # Pre-subscription history must sit outside the visibility margin the
    # startup anchor applies, or the anchor replays it (by design).
    clock.advance(_MARGIN_CLEARANCE)
    snapshotted = _signal_latest_snapshot(backend)

    async def _write_after_the_snapshot() -> None:
        await asyncio.wait_for(snapshotted.wait(), timeout=_GRACE_TIMEOUT)
        _append_event(backend, 2, job, EVENT_KIND_STATE_CHANGE)

    producer = asyncio.create_task(_write_after_the_snapshot())
    try:
        events = await _collect(_make_taskq(backend), n=1, after_id="latest", poll_interval=0.01)
    finally:
        await producer

    assert [event.event_id for event in events] == [2], (
        "a latest-tail stream delivered history that predates its subscription"
    )


async def test_latest_keeps_tailing_from_the_delivered_cursor() -> None:
    """The startup snapshot is not refreshed after delivery begins: an event
    written after the first live delivery must be read from the established
    cursor, not skipped by taking a new tail snapshot."""
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(backend, [(1, job, EVENT_KIND_STATE_CHANGE)])
    clock.advance(_MARGIN_CLEARANCE)
    snapshotted = _signal_latest_snapshot(backend)

    async def _write_after_the_snapshot() -> None:
        await asyncio.wait_for(snapshotted.wait(), timeout=_GRACE_TIMEOUT)
        _append_event(backend, 2, job, EVENT_KIND_STATE_CHANGE)

    producer = asyncio.create_task(_write_after_the_snapshot())
    try:
        async with _opened(
            _make_taskq(backend).watch_events(after_id="latest", poll_interval=0.01)
        ) as stream:
            first = await asyncio.wait_for(anext(stream), timeout=_GRACE_TIMEOUT)
            await producer
            _append_event(backend, 3, job, EVENT_KIND_STATE_CHANGE)
            second = await asyncio.wait_for(anext(stream), timeout=_GRACE_TIMEOUT)
    finally:
        await producer

    assert [first.event_id, second.event_id] == [2, 3]


async def test_latest_startup_snapshot_delivers_a_late_committing_lower_id() -> None:
    """``after_id="latest"`` must apply the visibility-delay margin at startup.

    A writer can allocate a lower id before the startup snapshot and commit
    immediately after it, while a higher-id sibling is already committed inside
    the visibility window. Anchoring at raw ``max(id)`` skips that lower id
    permanently; anchoring behind the visibility cutoff skips genuine older
    history while delivering the in-margin window in ascending id order.
    """
    clock = FakeClock(start=_START)
    backend = InMemoryBackend(clock=clock)
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)

    old_history_id = 999
    late_lower_id = 1000
    committed_sibling_id = 1001
    control_id = 1002

    backend._events.extend(  # pyright: ignore[reportPrivateUsage]  # Why: seed one older-than-margin history row and one fresh sibling inside the visibility window.
        [
            EventRow(
                event_id=old_history_id,
                job_id=job,
                occurred_at=_START - timedelta(seconds=10),
                kind=EVENT_KIND_STATE_CHANGE,
                detail={},
            ),
            EventRow(
                event_id=committed_sibling_id,
                job_id=job,
                occurred_at=_START,
                kind=EVENT_KIND_STATE_CHANGE,
                detail={},
            ),
        ]
    )
    backend._event_seq = committed_sibling_id  # pyright: ignore[reportPrivateUsage]

    latest = InMemoryBackend.latest_event_id

    async def _snapshot_then_commit_lower_id(*args: Any, **kwargs: Any) -> int:
        value = await latest(backend, *args, **kwargs)
        # Simulate the open lower-id writer committing immediately after the
        # startup snapshot, followed by a positive-control tail event.
        backend._events.insert(  # pyright: ignore[reportPrivateUsage]
            1,
            EventRow(
                event_id=late_lower_id,
                job_id=job,
                occurred_at=_START,
                kind=EVENT_KIND_STATE_CHANGE,
                detail={},
            ),
        )
        backend._events.append(  # pyright: ignore[reportPrivateUsage]
            EventRow(
                event_id=control_id,
                job_id=job,
                occurred_at=_START,
                kind=EVENT_KIND_STATE_CHANGE,
                detail={},
            )
        )
        backend._event_seq = control_id  # pyright: ignore[reportPrivateUsage]
        clock.advance(timedelta(seconds=5))
        return value

    backend.latest_event_id = _snapshot_then_commit_lower_id  # type: ignore[method-assign]  # Why: models the concurrent commit landing immediately after the startup snapshot.

    delivered: list[int] = []

    async def _read_until_control(stream: AsyncIterator[EventRow]) -> None:
        async for event in stream:
            delivered.append(event.event_id)
            if event.event_id == control_id:
                break

    async with _opened(
        _make_taskq(backend).watch_events(after_id="latest", poll_interval=0.01)
    ) as stream:
        await asyncio.wait_for(_read_until_control(stream), timeout=_GRACE_TIMEOUT)

    assert delivered == [late_lower_id, committed_sibling_id, control_id], (
        "after_id='latest' anchored without the visibility margin and skipped "
        f"the late-committing lower id: delivered {delivered!r}"
    )


# ── Filters ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("filters", "expected_ids"),
    [
        pytest.param({"kinds": [EVENT_KIND_CANCEL_REQUEST]}, [2], id="one-kind"),
        pytest.param({"kinds": EVENT_KIND_CANCEL_REQUEST}, [2], id="single-kind-string"),
        pytest.param({"job_ids": ["beta"]}, [2, 4], id="one-job"),
        pytest.param({"actors": [_ALPHA]}, [1, 3], id="one-actor"),
        pytest.param({"actors": _ALPHA}, [1, 3], id="single-actor-string"),
        pytest.param({"queues": [_Q_BETA]}, [2, 4], id="one-queue"),
        pytest.param({"queues": _Q_BETA}, [2, 4], id="single-queue-string"),
        pytest.param(
            {"kinds": [EVENT_KIND_STATE_CHANGE], "actors": [_BETA]},
            [4],
            id="kind-and-actor-must-both-match",
        ),
    ],
)
async def test_filters_select_only_matching_events(
    filters: dict[str, Sequence[str]],
    expected_ids: list[int],
) -> None:
    """Each filter dimension narrows the feed to the events it names; an
    event of the wrong kind, job, actor or queue is filtered out of delivery
    (while still advancing the cursor underneath)."""
    backend = _make_backend()
    jobs = {
        name: await _enqueue_job(backend, actor=actor, queue=queue)
        for name, actor, queue in (
            ("alpha", _ALPHA, _Q_ALPHA),
            ("beta", _BETA, _Q_BETA),
        )
    }
    _seed_event_log(
        backend,
        [
            (1, jobs["alpha"], EVENT_KIND_STATE_CHANGE),
            (2, jobs["beta"], EVENT_KIND_CANCEL_REQUEST),
            (3, jobs["alpha"], EVENT_KIND_PROGRESS),
            (4, jobs["beta"], EVENT_KIND_STATE_CHANGE),
        ],
    )
    resolved: dict[str, Any] = {
        name: ([jobs[value] for value in values] if name == "job_ids" else values)
        for name, values in filters.items()
    }

    events = await _collect(_make_taskq(backend), n=len(expected_ids), after_id=0, **resolved)

    assert [event.event_id for event in events] == expected_ids


# ── Drain versus sleep ─────────────────────────────────────────────


@pytest.mark.parametrize("batch_size", [1, 2], ids=["one-row-pages", "two-row-pages"])
async def test_a_full_batch_is_drained_without_waiting_out_the_poll_interval(
    batch_size: int,
) -> None:
    """A batch that fills ``batch_size`` is re-polled immediately.

    ``poll_interval`` is 30 s here: pacing the backlog at one batch per
    interval would deliver these five events in minutes, so arriving inside
    the bound proves the drain, not the sleep. ``batch_size=1`` is the tightest
    legal page, so it also pins that a one-row page is honoured rather than
    refused.
    """
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(backend, [(event_id, job, EVENT_KIND_STATE_CHANGE) for event_id in range(1, 6)])

    events = await _collect(
        _make_taskq(backend), n=5, after_id=0, batch_size=batch_size, poll_interval=30.0
    )

    assert [event.event_id for event in events] == [1, 2, 3, 4, 5]


async def test_a_filtered_window_with_no_matches_still_advances_and_drains() -> None:
    """The starvation contract at the public seam: a raw window whose rows all
    fail the filter must advance the cursor past itself and trigger the next
    immediate poll, or a sparse filter would re-read the same window forever
    and never reach the matching event at the end of the log.
    """
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(
        backend,
        [(event_id, job, EVENT_KIND_STATE_CHANGE) for event_id in range(1, 6)]
        + [(6, job, EVENT_KIND_CANCEL_REQUEST)],
    )

    events = await _collect(
        _make_taskq(backend),
        n=1,
        after_id=0,
        kinds=[EVENT_KIND_CANCEL_REQUEST],
        batch_size=2,
        poll_interval=30.0,
    )

    assert [event.event_id for event in events] == [6]


async def test_a_caught_up_feed_polls_once_per_poll_interval() -> None:
    """With nothing to deliver the loop sleeps ``poll_interval`` instead of
    busy-polling: an idle subscriber costs one index scan per interval, not a
    hot loop against the primary key."""
    backend = _make_backend()
    polls = 0
    scan = InMemoryBackend.poll_job_events

    async def _counting_scan(after_id: int, **kwargs: Any) -> EventBatch:
        nonlocal polls
        polls += 1
        return await scan(backend, after_id, **kwargs)

    backend.poll_job_events = _counting_scan  # type: ignore[method-assign]  # Why: counts the scan the loop issues; the loop's only backend read.
    tq = _make_taskq(backend)

    async with _opened(tq.watch_events(after_id=0, poll_interval=10.0)) as stream:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(stream), timeout=0.3)

    assert polls == 1, "an idle feed must sleep, not re-poll"


# ── Boundary validation ────────────────────────────────────────────


@_ENTRY_POINTS
@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"after_id": -1}, id="negative-cursor"),
        pytest.param({"after_id": True}, id="bool-cursor"),
        pytest.param({"after_id": "oldest"}, id="unknown-cursor-word"),
        pytest.param({"poll_interval": 0.0}, id="zero-poll-interval"),
        pytest.param({"poll_interval": -1.0}, id="negative-poll-interval"),
        pytest.param({"poll_interval": float("inf")}, id="infinite-poll-interval"),
        pytest.param({"poll_interval": float("nan")}, id="nan-poll-interval"),
        pytest.param({"batch_size": 0}, id="zero-batch-size"),
        pytest.param({"batch_size": -5}, id="negative-batch-size"),
        pytest.param({"visibility_delay": timedelta(seconds=-1)}, id="negative-visibility-delay"),
        pytest.param({"job_ids": "not-a-uuid"}, id="malformed-bare-job-id"),
        pytest.param({"job_ids": [123]}, id="non-uuid-job-id-element"),
    ],
)
async def test_out_of_range_bounds_are_rejected_before_any_poll(
    open_stream: Callable[..., AsyncIterator[EventRow]], kwargs: dict[str, Any]
) -> None:
    """An unusable request fails closed at entry, identically through both
    public doors - and before a single scan is issued, so a misconfigured
    subscriber never leaves a poll loop running behind the caller's back."""
    backend = _make_backend()
    scans = 0
    scan = InMemoryBackend.poll_job_events

    async def _counting_scan(after_id: int, **scan_kwargs: Any) -> EventBatch:
        nonlocal scans
        scans += 1
        return await scan(backend, after_id, **scan_kwargs)

    backend.poll_job_events = _counting_scan  # type: ignore[method-assign]  # Why: proves the rejection happens before the poll loop starts.

    with pytest.raises(ValueError):
        await anext(open_stream(_make_taskq(backend), **kwargs))

    assert scans == 0


@_ENTRY_POINTS
async def test_a_closed_client_is_refused(
    open_stream: Callable[..., AsyncIterator[EventRow]],
) -> None:
    """``watch_events`` before ``open()`` raises, matching
    ``watch_reclaims``: an unopened client has no backend pool to poll."""
    tq = TaskQ.__new__(TaskQ)
    tq._client = None  # pyright: ignore[reportPrivateUsage]  # Why: the closed-client state, without opening a pool.

    with pytest.raises(RuntimeError):
        await anext(open_stream(tq))


async def test_zero_visibility_delay_is_a_legal_margin() -> None:
    """A zero margin means "hold nothing back", which is a configuration a
    reader that has proven its writers fast may choose; only a negative one
    asks for rows from the future."""
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(backend, [(1, job, EVENT_KIND_STATE_CHANGE)])

    events = await _collect(_make_taskq(backend), n=1, after_id=0, visibility_delay=timedelta(0))

    assert [event.event_id for event in events] == [1]


# ── Retention gaps ─────────────────────────────────────────────────


class TestRetentionGapIsFailVisible:
    """Retention deletes events by age; the prune cascades them away with
    their job. Either way the highest deleted id lands in the event-prune
    watermark, and a cursor behind it has lost events no poll can refill.
    The feed must end loudly before delivering the survivors - a silent skip
    to live is a consumer believing it saw everything."""

    async def test_a_resumed_cursor_behind_the_horizon_raises_before_yielding(self) -> None:
        """The resumed case: the very first poll refuses, so the surviving
        later event is never handed over."""
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(backend, [(3, job, EVENT_KIND_STATE_CHANGE)])
        backend._events_pruned_through = 2  # pyright: ignore[reportPrivateUsage]  # Why: retention already deleted ids 1..2 before the consumer resumed.

        with pytest.raises(EventRetentionGapError) as exc_info:
            await anext(_make_taskq(backend).watch_events(after_id=1))

        assert exc_info.value.cursor == 1
        assert exc_info.value.pruned_through_id == 2
        assert "watch_events cursor 1" in str(exc_info.value)

    async def test_a_prune_inside_a_resumed_poll_refuses_the_surviving_event(self) -> None:
        """The race: the page is scanned, then a sweep commits the horizon
        past the pre-poll cursor. Without the post-scan re-read the consumer
        would receive the survivor and advance over the hole."""
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(
            backend,
            [
                (1, job, EVENT_KIND_STATE_CHANGE),
                (2, job, EVENT_KIND_STATE_CHANGE),
                (3, job, EVENT_KIND_STATE_CHANGE),
            ],
        )
        _prune_inside_each_non_empty_scan(backend, prune_through=3)
        tq = _make_taskq(backend)

        async with _opened(tq.watch_events(after_id=2, poll_interval=0.01)) as stream:
            with pytest.raises(EventRetentionGapError) as exc_info:
                await asyncio.wait_for(anext(stream), timeout=_GRACE_TIMEOUT)

        assert exc_info.value.cursor == 2
        assert exc_info.value.pruned_through_id == 3

    async def test_a_prune_inside_a_latest_stream_poll_refuses_the_surviving_event(
        self,
    ) -> None:
        """The post-startup ``"latest"`` case: a tail subscriber that stalls
        past retention ends with the gap error instead of quietly resuming at
        the new horizon."""
        clock = FakeClock(start=_START)
        backend = InMemoryBackend(clock=clock)
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(
            backend,
            [
                (1, job, EVENT_KIND_STATE_CHANGE),
                (2, job, EVENT_KIND_STATE_CHANGE),
                (3, job, EVENT_KIND_STATE_CHANGE),
            ],
        )
        clock.advance(_MARGIN_CLEARANCE)
        snapshotted = _signal_latest_snapshot(backend)
        _prune_inside_each_non_empty_scan(backend, prune_through=4)
        tq = _make_taskq(backend)
        stream = tq.watch_events(after_id="latest", poll_interval=0.01)

        async def _write_after_the_snapshot() -> None:
            await asyncio.wait_for(snapshotted.wait(), timeout=_GRACE_TIMEOUT)
            _append_event(backend, 4, job, EVENT_KIND_STATE_CHANGE)

        producer = asyncio.create_task(_write_after_the_snapshot())
        try:
            async with _opened(stream) as opened:
                with pytest.raises(EventRetentionGapError) as exc_info:
                    await asyncio.wait_for(anext(opened), timeout=_GRACE_TIMEOUT)
        finally:
            await producer

        assert exc_info.value.cursor == 3, "the snapshot, not the new tail, is the pre-poll cursor"
        assert exc_info.value.pruned_through_id == 4

    async def test_a_latest_cursor_at_zero_still_reports_a_post_startup_prune(self) -> None:
        """A never-written log gives ``"latest"`` a zero startup cursor.

        That cursor is a subscribed tail, not an opt-in replay: if retention
        deletes the first post-startup event before its first delivery, the
        feed must refuse the later survivor rather than treating zero as the
        replay-mode bypass and silently skipping the hole.
        """
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        latest = InMemoryBackend.latest_event_id

        async def _snapshot_then_prune_first_event(*args: Any, **kwargs: Any) -> int:
            cursor = await latest(backend, *args, **kwargs)
            assert cursor == 0
            _append_event(backend, 1, job, EVENT_KIND_STATE_CHANGE)
            backend._events.clear()  # pyright: ignore[reportPrivateUsage]  # Why: the first post-startup event is pruned before delivery.
            backend._events_pruned_through = 1  # pyright: ignore[reportPrivateUsage]  # Why: the concurrent deleter commits its watermark with the deletion.
            _append_event(backend, 2, job, EVENT_KIND_STATE_CHANGE)
            return cursor

        backend.latest_event_id = _snapshot_then_prune_first_event  # type: ignore[method-assign]  # Why: models retention committing after the startup snapshot and before the first poll.

        async with _opened(_make_taskq(backend).watch_events(after_id="latest")) as stream:
            with pytest.raises(EventRetentionGapError) as exc_info:
                await anext(stream)

        assert exc_info.value.cursor == 0
        assert exc_info.value.pruned_through_id == 1

    async def test_a_replay_cursor_at_zero_reports_a_post_startup_prune(self) -> None:
        """Replay bypasses the gate only for its initial read of retained rows.

        If that read is empty, the cursor remains zero. A prune after the
        subscription started must not turn the initial-replay exception into a
        permanent bypass that silently skips the first post-startup event.
        """
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        scan = InMemoryBackend.poll_job_events
        first_scan = True

        async def _empty_scan_then_prune(after_id: int, **kwargs: Any) -> EventBatch:
            nonlocal first_scan
            page = await scan(backend, after_id, **kwargs)
            if first_scan:
                first_scan = False
                _append_event(backend, 1, job, EVENT_KIND_STATE_CHANGE)
                backend._events.clear()  # pyright: ignore[reportPrivateUsage]  # Why: the first post-startup event is pruned before delivery.
                backend._events_pruned_through = 1  # pyright: ignore[reportPrivateUsage]  # Why: the concurrent deleter commits its watermark with the deletion.
                _append_event(backend, 2, job, EVENT_KIND_STATE_CHANGE)
            return page

        backend.poll_job_events = _empty_scan_then_prune  # type: ignore[method-assign]  # Why: models retention committing after the first empty scan.

        async with _opened(
            _make_taskq(backend).watch_events(after_id=0, poll_interval=0.01)
        ) as stream:
            with pytest.raises(EventRetentionGapError) as exc_info:
                await anext(stream)

        assert exc_info.value.cursor == 0
        assert exc_info.value.pruned_through_id == 1

    async def test_a_replayed_feed_is_gated_once_it_advances(self) -> None:
        """The post-advance ``after_id=0`` case: replay is ungated at
        startup, but as soon as the cursor moves past 0 a prune behind it
        ends the stream - replay must not become a permanent bypass."""
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(
            backend,
            [
                (1, job, EVENT_KIND_STATE_CHANGE),
                (2, job, EVENT_KIND_STATE_CHANGE),
                (3, job, EVENT_KIND_STATE_CHANGE),
            ],
        )
        _prune_inside_each_non_empty_scan(backend, prune_through=4)
        tq = _make_taskq(backend)

        async with _opened(tq.watch_events(after_id=0, poll_interval=0.01)) as stream:
            delivered = [
                await asyncio.wait_for(anext(stream), timeout=_GRACE_TIMEOUT) for _ in range(3)
            ]
            _append_event(backend, 4, job, EVENT_KIND_STATE_CHANGE)
            with pytest.raises(EventRetentionGapError) as exc_info:
                await asyncio.wait_for(anext(stream), timeout=_GRACE_TIMEOUT)

        assert [event.event_id for event in delivered] == [1, 2, 3]
        assert exc_info.value.cursor == 3
        assert exc_info.value.pruned_through_id == 4

    async def test_replay_from_zero_never_fails_at_startup(self) -> None:
        """A fresh replay has delivered nothing yet, so an already-pruned
        schema must not refuse its initial read - otherwise replay would be
        impossible on every schema retention has ever swept."""
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(backend, [(3, job, EVENT_KIND_STATE_CHANGE)])
        backend._events_pruned_through = 2  # pyright: ignore[reportPrivateUsage]  # Why: retention swept ids 1..2 before this subscriber ever existed.

        events = await _collect(_make_taskq(backend), n=1, after_id=0, poll_interval=0.01)

        assert [event.event_id for event in events] == [3]

    @pytest.mark.parametrize(
        "survivor_ids",
        [[3], [3, 6]],
        ids=["only-below-watermark", "crosses-watermark-in-a-later-page"],
    )
    async def test_replay_reads_survivors_below_the_preexisting_watermark(
        self, survivor_ids: list[int]
    ) -> None:
        """The prune watermark is a maximum deleted id, not a contiguous boundary.

        Replay must not reinterpret its initial baseline as a new gap when a page
        advances the cursor to a surviving id below that baseline. It drains every
        survivor, then keeps waiting whether or not it eventually crosses the mark.
        """
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(
            backend,
            [(event_id, job, EVENT_KIND_STATE_CHANGE) for event_id in survivor_ids],
        )
        backend._events_pruned_through = 5  # pyright: ignore[reportPrivateUsage]  # Why: retention deleted id 5 before subscription while leaving these survivors.

        async with _opened(
            _make_taskq(backend).watch_events(after_id=0, batch_size=1, poll_interval=0.01)
        ) as stream:
            delivered = [
                await asyncio.wait_for(anext(stream), timeout=_GRACE_TIMEOUT) for _ in survivor_ids
            ]
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(stream), timeout=0.1)

        assert [event.event_id for event in delivered] == survivor_ids

    async def test_a_caught_up_cursor_keeps_waiting_instead_of_failing(self) -> None:
        """A cursor at or above the watermark is safe by construction: every
        deleted id was at or below a position the consumer already passed. An
        off-by-one here would kill every caught-up subscriber the first time
        retention caught up with the tail."""
        backend = _make_backend()
        job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
        _seed_event_log(backend, [(1, job, EVENT_KIND_STATE_CHANGE)])
        backend._events_pruned_through = 1  # pyright: ignore[reportPrivateUsage]  # Why: retention deleted exactly the ids this consumer has passed.

        async with _opened(
            _make_taskq(backend).watch_events(after_id=1, poll_interval=0.01)
        ) as stream:
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(stream), timeout=0.3)


# ── Visibility-delay risk probe ────────────────────────────────────


async def test_a_long_open_event_writer_is_reported_without_stopping_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The trailing-watermark contract assumes every ``job_events`` writer
    commits within the margin. The diagnostic runs by default on a slow
    cadence and reports violators loudly, while delivery carries on."""
    monkeypatch.setattr("taskq.client._event_cursor.VISIBILITY_RISK_CHECK_INTERVAL", 0.0)
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    probe_ran = asyncio.Event()
    probe_margins: list[timedelta | None] = []

    async def _long_open_writer(
        *, visibility_delay: timedelta | None = None
    ) -> list[LongRunningJobEventsWriter]:
        probe_margins.append(visibility_delay)
        probe_ran.set()
        return [
            LongRunningJobEventsWriter(pid=4242, xact_start=_START, xact_age_seconds=7.5),
        ]

    backend.check_reclaim_visibility_delay_risk = _long_open_writer  # type: ignore[attr-defined]  # Why: the in-memory backend implements no diagnostic; the probe discovers it by getattr, exactly as on a backend that does.

    async def _write_after_the_probe() -> None:
        await asyncio.wait_for(probe_ran.wait(), timeout=_GRACE_TIMEOUT)
        _append_event(backend, 1, job, EVENT_KIND_STATE_CHANGE)

    producer = asyncio.create_task(_write_after_the_probe())
    requested_margin = timedelta(seconds=17)
    with capture_logs() as captured:
        try:
            events = await _collect(
                _make_taskq(backend),
                n=1,
                after_id=0,
                poll_interval=0.01,
                visibility_delay=requested_margin,
            )
        finally:
            await producer

    assert [event.event_id for event in events] == [1], "the probe must not interrupt delivery"
    assert probe_margins == [requested_margin], (
        "the risk probe must measure writers against the same margin the scan is using"
    )
    warnings = [
        entry for entry in captured if entry["event"] == "watch-events-visibility-delay-at-risk"
    ]
    assert warnings, "the built-in probe must warn about the long-open writer"
    assert warnings[0]["pid"] == 4242
    assert warnings[0]["xact_age_seconds"] == 7.5


async def test_a_failing_risk_probe_is_logged_and_swallowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A probe that raises (permissions on ``pg_locks``, a transient pool
    error) is reported and swallowed: a monitoring path must never take down
    the delivery path it monitors."""
    monkeypatch.setattr("taskq.client._event_cursor.VISIBILITY_RISK_CHECK_INTERVAL", 0.0)
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    probe_attempted = asyncio.Event()

    async def _failing_check(*_args: Any, **_kwargs: Any) -> list[LongRunningJobEventsWriter]:
        probe_attempted.set()
        raise OSError("simulated probe failure")

    backend.check_reclaim_visibility_delay_risk = _failing_check  # type: ignore[attr-defined]  # Why: same getattr-discovered diagnostic as the companion test above.

    async def _write_after_the_probe() -> None:
        await asyncio.wait_for(probe_attempted.wait(), timeout=_GRACE_TIMEOUT)
        _append_event(backend, 1, job, EVENT_KIND_STATE_CHANGE)

    producer = asyncio.create_task(_write_after_the_probe())
    with capture_logs() as captured:
        try:
            events = await _collect(_make_taskq(backend), n=1, after_id=0, poll_interval=0.01)
        finally:
            await producer

    assert [event.event_id for event in events] == [1], "probe failure must not end the stream"
    assert any(entry["event"] == "watch-events-visibility-risk-probe-failed" for entry in captured)


# ── Stopping the stream ────────────────────────────────────────────


async def test_the_feed_opens_no_dedicated_connection() -> None:
    """Strictly poll-only: the feed reads through the client's backend and
    nothing else, so a client holding a LISTEN transport still tails the log
    without a dedicated connection. That is what lets a fleet of subscribers
    sit inside a transaction-pooling proxy's connection budget - and the DSN
    here is unreachable, so any dedicated-connection path fails loudly rather
    than quietly opening one."""
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(backend, [(1, job, EVENT_KIND_STATE_CHANGE)])
    tq = _make_taskq(backend)
    tq._dsn = "postgresql://unreachable.invalid/taskq"  # pyright: ignore[reportPrivateUsage]  # Why: the LISTEN-capable transport config a dedicated connection would be opened from.

    events = await _collect(tq, n=1, after_id=0)

    assert [event.event_id for event in events] == [1]


async def test_cancelling_an_idle_subscriber_returns_promptly_and_leaves_no_task() -> None:
    """The poll-only feed owns no connection and no listener, so cancelling
    its consumer must unwind at once and leave nothing running: a leaked poll
    task would keep scanning the primary key forever after the caller left."""
    backend = _make_backend()
    first_scan = asyncio.Event()
    scan = InMemoryBackend.poll_job_events

    async def _signal_first_scan(after_id: int, **kwargs: Any) -> EventBatch:
        first_scan.set()
        return await scan(backend, after_id, **kwargs)

    backend.poll_job_events = _signal_first_scan  # type: ignore[method-assign]  # Why: proves cancellation lands while the feed is idle, not mid-delivery.

    async def _consume() -> None:
        async with _opened(tq.watch_events(after_id=0, poll_interval=10.0)) as stream:
            async for _ in stream:
                pass

    tq = _make_taskq(backend)
    tasks_before = asyncio.all_tasks()
    consumer = asyncio.create_task(_consume())
    await asyncio.wait_for(first_scan.wait(), timeout=_GRACE_TIMEOUT)

    consumer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await consumer

    assert asyncio.all_tasks() == tasks_before, "cancelling a subscriber left a task behind"


async def test_closing_the_stream_stops_polling() -> None:
    """Closing the stream is the ordinary exit path (``break`` inside
    ``aclosing``): it must stop the polling and leave the generator
    exhausted, not park it until the garbage collector runs it down."""
    backend = _make_backend()
    job = await _enqueue_job(backend, actor=_ALPHA, queue=_Q_ALPHA)
    _seed_event_log(backend, [(1, job, EVENT_KIND_STATE_CHANGE)])
    scans = 0
    scan = InMemoryBackend.poll_job_events

    async def _counting_scan(after_id: int, **kwargs: Any) -> EventBatch:
        nonlocal scans
        scans += 1
        return await scan(backend, after_id, **kwargs)

    backend.poll_job_events = _counting_scan  # type: ignore[method-assign]  # Why: counts the polls the closed stream issues.
    tq = _make_taskq(backend)
    stream = tq.watch_events(after_id=0, poll_interval=0.01)

    async with _opened(stream) as opened:
        events = await asyncio.wait_for(_take(opened, 1), timeout=_GRACE_TIMEOUT)

    assert [event.event_id for event in events] == [1]
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    assert scans == 1, "a closed stream must not keep polling"

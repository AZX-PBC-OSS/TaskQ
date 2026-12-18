# ruff: noqa: S608  # Why: the schema name is a migration-validated fixture identifier; every value is $-bound.
"""Assembled real-Postgres proof for the public lifecycle-events feed.

``TaskQ.watch_events`` / ``taskq.events.watch_events`` is the surface a
consumer runs in production: a poll-only cursor over ``job_events`` read
through the client's own pool and gated by the event-prune watermark. The
in-memory half of that behaviour lives in ``tests/test_events_watch.py``;
this module is the real-Postgres half. It opens a real ``TaskQ`` against a
schema built from the shipped migrations and drives the public feed through
the mechanics only PostgreSQL produces:

* rows whose ids were allocated before, but committed after, their siblings
  (the trailing-watermark contract, both halves),
* both retention deleters advancing ``job_events_prune_state`` while a
  consumer is resumed at, stalled at, or polling over the deletion,
* a large backlog drained at query speed, including windows a sparse filter
  rejects,
* fifty concurrent subscribers sharing one bounded pool with zero dedicated
  ``LISTEN`` connections, released cleanly on cancellation.

The population is seeded with SQL because the feed reads whatever the table
holds, and each event's ``occurred_at`` age is an explicit fixture input so
the trailing watermark is decided by the fixture rather than by wall-clock
racing.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from datetime import timedelta
from typing import Any

import asyncpg
import pytest

from taskq import TaskQ
from taskq._ids import new_uuid
from taskq.backend._protocol import (
    EVENT_KIND_CANCEL_REQUEST,
    EVENT_KIND_PROGRESS,
    EVENT_KIND_STATE_CHANGE,
    Backend,
    EventRow,
    JobId,
)
from taskq.backend.postgres import PostgresBackend
from taskq.events import EventRetentionGapError, watch_events
from taskq.testing.assertions import wait_for_condition
from taskq.testing.fixtures import ModulePgSchema
from taskq.worker.leader import prune_terminal_jobs

pytestmark = pytest.mark.integration

_GRACE = 5.0
"""Upper bound for work that completes in milliseconds: a bound, not a pace."""

_HOLDBACK_GRACE = 0.25
"""How long a subscriber is watched for a row the default margin must hold
back. An eighth of the 2 s shipped margin, so only a violated margin can
produce a delivery."""

_RETENTION = timedelta(days=1)
"""The sweep's retention age: events older than this are deletable."""

_VISIBLE_AGE = timedelta(hours=1)
"""Inside retention, far outside any visibility margin: a deliverable row."""

_SWEPT_AGE = timedelta(days=2)
"""Past :data:`_RETENTION`: a row the age sweep deletes."""

_TERMINAL_AGE = timedelta(days=30)
"""A finished-at old enough for the terminal prune at :data:`_RETENTION`."""

_STALL_MARGIN = timedelta(minutes=5)
"""A visibility margin wide enough that no scheduler stall clears it mid-test."""

_SUBSCRIBERS = 50
_POOL_MAX = 5

_ALPHA = "watch_events_pg_alpha"
_BETA = "watch_events_pg_beta"
_Q_ALPHA = "watch_events_pg_q_alpha"
_Q_BETA = "watch_events_pg_q_beta"

_CONNECTION_COUNT_SQL = """
SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database()
  AND backend_type = 'client backend'
  AND pid <> pg_backend_pid()
"""

_LISTEN_CONNECTION_COUNT_SQL = """
SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database()
  AND backend_type = 'client backend'
  AND pid <> pg_backend_pid()
  AND query ~* '^\\s*LISTEN'
"""


# ── Fixtures and helpers ───────────────────────────────────────────


@pytest.fixture
async def tq(module_pg_schema: ModulePgSchema) -> AsyncIterator[TaskQ]:
    """A real client on the module's migrated schema, production pool shape."""
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as client:
        yield client


async def _seed_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str = _ALPHA,
    queue: str = _Q_ALPHA,
    status: str = "pending",
) -> JobId:
    """Insert one job row: the ``job_events.job_id`` foreign key, plus the
    ``actor``/``queue`` columns the feed's job filters join to."""
    job_id = JobId(new_uuid())
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind) "
        f"""VALUES ($1, $2, $3, '{{}}'::jsonb, $4::"{schema}".job_status, 3, 'transient')""",
        job_id,
        actor,
        queue,
        status,
    )
    return job_id


async def _seed_event(
    conn: asyncpg.Connection,
    schema: str,
    job_id: JobId,
    *,
    kind: str = EVENT_KIND_STATE_CHANGE,
    age: timedelta = _VISIBLE_AGE,
) -> int:
    """Append one ``job_events`` row *age* old and return its id.

    ``occurred_at`` is the insertion stamp a real writer takes, so
    back-dating it is how a fixture declares "this row is already outside
    the visibility margin" without sleeping.
    """
    return int(
        await conn.fetchval(
            f'INSERT INTO "{schema}".job_events (job_id, occurred_at, kind, detail) '
            "VALUES ($1, clock_timestamp() - $2::interval, $3, '{}'::jsonb) RETURNING id",
            job_id,
            age,
            kind,
        )
    )


async def _sweep_events(conn: asyncpg.Connection, schema: str) -> int:
    """Run the production event-retention deleter once.

    One call deletes one bounded batch of every row past
    :data:`_RETENTION` and advances the event-prune watermark in the same
    statement, which is exactly the deletion a live fleet's leader performs.
    """
    return await PostgresBackend.sweep_expired_events(conn, schema=schema, retention=_RETENTION)


@contextlib.asynccontextmanager
async def _opened(stream: AsyncIterator[EventRow]) -> AsyncGenerator[AsyncIterator[EventRow]]:
    """Iterate *stream* and close it on every exit path, so a failing
    assertion never leaves a suspended generator for the GC to finalise."""
    async with contextlib.aclosing(stream):
        yield stream


async def _take(stream: AsyncIterator[EventRow], count: int) -> list[EventRow]:
    """Take exactly *count* events, then close the stream."""
    collected: list[EventRow] = []
    async with _opened(stream) as opened:
        async for event in opened:
            collected.append(event)
            if len(collected) >= count:
                break
    return collected


async def _collect(
    tq: TaskQ,
    *,
    count: int,
    **filters: Any,
) -> list[EventRow]:
    """The public feed read as a consumer sees it, with an overall bound."""
    return await asyncio.wait_for(_take(tq.watch_events(**filters), count), timeout=_GRACE)


def _postgres(tq: TaskQ) -> PostgresBackend:
    """The client's backend, narrowed: this module drives real PostgreSQL."""
    backend = tq.backend
    assert isinstance(backend, PostgresBackend), "this module drives the Postgres backend"
    return backend


async def _watch_one_event_written_after_the_snapshot(
    tq: TaskQ,
    *,
    snapshotted: asyncio.Event,
    write: Callable[[], Awaitable[int]],
    **filters: Any,
) -> tuple[int, EventRow]:
    """Read one event of a stream started with *filters*, written after its
    startup snapshot.

    *write* runs only once the stream has snapshotted its cursor, so a
    ``"latest"`` tail never has to race the fixture's own write. Returns the
    written id with the delivered event (the caller asserts they agree).
    """
    consumer = asyncio.create_task(_take(tq.watch_events(**filters), 1))
    try:
        await asyncio.wait_for(snapshotted.wait(), timeout=_GRACE)
        written = await write()
        delivered = await asyncio.wait_for(consumer, timeout=_GRACE)
    finally:
        consumer.cancel()
        await asyncio.gather(consumer, return_exceptions=True)
    return written, delivered[0]


def _signal_latest_snapshots(
    monkeypatch: pytest.MonkeyPatch,
    backend: Backend,
    *,
    expected: int,
) -> asyncio.Event:
    """Signal once *expected* ``"latest"`` streams have read their startup
    watermark.

    Lets a test write the next event strictly *after* the snapshot, so the
    snapshot stays what it claims to be - the tail at subscription time - and
    not what the test happened to seed.
    """
    snapshotted = asyncio.Event()
    reads = 0
    latest = backend.latest_event_id

    async def _latest_then_signal(*args: Any, **kwargs: Any) -> int:
        nonlocal reads
        value = await latest(*args, **kwargs)
        reads += 1
        if reads >= expected:
            snapshotted.set()
        return value

    monkeypatch.setattr(backend, "latest_event_id", _latest_then_signal)
    return snapshotted


# ── Cursor modes ───────────────────────────────────────────────────


async def test_replay_then_resume_delivers_the_retained_log_once_in_order(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``after_id=0`` replays the retained log ascending; ``after_id=N``
    resumes from a persisted cursor without re-delivering N or anything
    below it."""
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    seeded = [
        await _seed_event(clean_pg_conn, schema, job, kind=kind)
        for kind in (
            EVENT_KIND_STATE_CHANGE,
            EVENT_KIND_CANCEL_REQUEST,
            EVENT_KIND_STATE_CHANGE,
        )
    ]

    replayed = await _collect(tq, count=3, after_id=0)

    assert [event.event_id for event in replayed] == seeded
    assert [event.kind for event in replayed] == [
        EVENT_KIND_STATE_CHANGE,
        EVENT_KIND_CANCEL_REQUEST,
        EVENT_KIND_STATE_CHANGE,
    ]
    assert {event.job_id for event in replayed} == {job}

    resumed = await _collect(tq, count=1, after_id=seeded[1])

    assert [event.event_id for event in resumed] == [seeded[2]]


async def test_both_public_doors_deliver_the_same_events(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``TaskQ.watch_events`` and ``taskq.events.watch_events`` are one feed:
    the method delegates to the module function, and both read the same real
    log through the same cursor."""
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    seeded = [await _seed_event(clean_pg_conn, schema, job) for _ in range(2)]

    via_method = await _collect(tq, count=2, after_id=0)
    via_module = await asyncio.wait_for(_take(watch_events(tq, after_id=0), 2), timeout=_GRACE)

    assert [event.event_id for event in via_method] == seeded
    assert [event.event_id for event in via_module] == seeded


async def test_latest_tails_only_events_written_after_it_starts(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``after_id="latest"`` snapshots the tail once, then follows it: rows
    stored before iteration starts are history the subscriber asked to
    skip."""
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    history = await _seed_event(clean_pg_conn, schema, job)
    snapshotted = _signal_latest_snapshots(monkeypatch, tq.backend, expected=1)

    written, delivered = await _watch_one_event_written_after_the_snapshot(
        tq,
        snapshotted=snapshotted,
        write=lambda: _seed_event(clean_pg_conn, schema, job),
        after_id="latest",
        poll_interval=0.02,
    )

    assert delivered.event_id == written, "a latest-tail stream delivered history that predates it"
    assert written > history


async def test_latest_starts_cleanly_on_an_empty_and_already_pruned_log(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pruned, empty ``job_events`` table is a legitimate place to start a
    tail: the snapshot is the prune horizon, so no retention gap is reported
    and the next committed event is delivered."""
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE)
    await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE)
    assert await _sweep_events(clean_pg_conn, schema) == 2

    backend = _postgres(tq)
    horizon = await backend.event_prune_watermark()
    assert horizon > 0, "the sweep must have advanced the prune horizon"
    assert await backend.latest_event_id() == horizon, (
        "on an emptied log the startup watermark must be the prune horizon, "
        "not zero, or every tail subscriber would replay a swept table"
    )
    assert await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == 0

    snapshotted = _signal_latest_snapshots(monkeypatch, tq.backend, expected=1)

    written, delivered = await _watch_one_event_written_after_the_snapshot(
        tq,
        snapshotted=snapshotted,
        write=lambda: _seed_event(clean_pg_conn, schema, job),
        after_id="latest",
        poll_interval=0.02,
    )

    assert delivered.event_id == written
    assert written > horizon


# ── Commit ordering ────────────────────────────────────────────────


async def test_a_late_committing_lower_id_writer_waits_for_its_sibling(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Ids are allocated at INSERT time but commit out of order.

    A lower-id writer that has not committed yet is invisible to any scan,
    so a poll that served its committed higher-id sibling would advance the
    cursor past it and lose it forever. The trailing watermark holds the
    sibling back while the writer is open; once it commits, both rows are
    delivered ascending, with no skip.
    """
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    dsn = module_pg_schema.pg_dsn
    lower_writer = await asyncpg.connect(dsn)
    sibling_writer = await asyncpg.connect(dsn)
    try:
        async with lower_writer.transaction():
            # Both rows are stamped now, inside the shipped 2 s margin: the
            # writer transactions are the only thing deciding delivery order.
            lower = await _seed_event(lower_writer, schema, job, age=timedelta(0))
            sibling = await _seed_event(sibling_writer, schema, job, age=timedelta(0))
            assert lower < sibling, "the fixture must allocate the lower id first"

            # The shipped 2 s margin holds the committed sibling back while
            # the lower-id writer is still open.
            async with _opened(tq.watch_events(after_id=0, poll_interval=0.02)) as stream:
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(anext(stream), timeout=_HOLDBACK_GRACE)

            # What the margin buys, stated directly: at zero margin the
            # committed sibling is served while its lower-id sibling is
            # still uncommitted - the loss the default margin prevents.
            premature = await _collect(
                tq, count=1, after_id=0, visibility_delay=timedelta(0), poll_interval=0.02
            )
            assert [event.event_id for event in premature] == [sibling]

        ordered = await _collect(
            tq, count=2, after_id=0, visibility_delay=timedelta(0), poll_interval=0.02
        )
    finally:
        await lower_writer.close()
        await sibling_writer.close()

    assert [event.event_id for event in ordered] == [lower, sibling], (
        "the feed must deliver the late-committing lower id before its sibling, not skip it"
    )


async def test_latest_startup_snapshot_delivers_a_late_committing_lower_id(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``after_id="latest"`` must honour the nonzero visibility delay at startup.

    Connection 1 allocates a lower id inside an open transaction while
    connection 2 commits a higher-id sibling. The subscriber starts with a
    nonzero visibility delay, snapshots its startup cursor, and then
    connection 1 commits followed by a positive-control tail event. The stream
    must skip genuine older history while delivering the late-committing lower
    id, its committed sibling, and the control event in ascending id order.
    """
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    history = await _seed_event(clean_pg_conn, schema, job, age=_VISIBLE_AGE)
    dsn = module_pg_schema.pg_dsn
    lower_writer = await asyncpg.connect(dsn)
    sibling_writer = await asyncpg.connect(dsn)
    snapshotted = asyncio.Event()
    latest = tq.backend.latest_event_id

    async def _latest_then_signal(*args: Any, **kwargs: Any) -> int:
        value = await latest(*args, **kwargs)
        snapshotted.set()
        return value

    monkeypatch.setattr(tq.backend, "latest_event_id", _latest_then_signal)

    delivered: list[int] = []
    margin = timedelta(seconds=1)
    try:
        await lower_writer.execute("BEGIN")
        in_flight = await _seed_event(lower_writer, schema, job, age=timedelta(0))
        sibling = await _seed_event(sibling_writer, schema, job, age=timedelta(0))
        assert history < in_flight < sibling, "fixture must allocate history < lower < sibling"

        async def _drain(stream: AsyncIterator[EventRow]) -> None:
            async for event in stream:
                delivered.append(event.event_id)

        async with _opened(
            tq.watch_events(after_id="latest", poll_interval=0.02, visibility_delay=margin)
        ) as stream:
            consumer = asyncio.create_task(_drain(stream))
            try:
                await asyncio.wait_for(snapshotted.wait(), timeout=_GRACE)
                await lower_writer.execute("COMMIT")
                tail = await _seed_event(sibling_writer, schema, job, age=timedelta(0))
                await wait_for_condition(
                    lambda: tail in delivered,
                    description="positive-control event written after commit to arrive",
                    timeout=_GRACE,
                )
            finally:
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)
    finally:
        await lower_writer.close()
        await sibling_writer.close()

    assert delivered == [in_flight, sibling, tail], (
        "after_id='latest' anchored past an in-flight lower id instead of "
        f"holding the startup cursor behind the visibility margin: delivered {delivered!r}, "
        f"expected {[in_flight, sibling, tail]!r} (history={history})"
    )


# ── Retention gaps ─────────────────────────────────────────────────


async def test_a_resumed_cursor_behind_a_retention_sweep_fails_before_any_survivor(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Retention deleted events the resumed cursor never received.

    The sweep commits below a cursor parked at the oldest swept id, a later
    event survives the sweep, and the feed ends loudly instead of handing
    that survivor over and letting the consumer believe it saw everything.
    """
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    swept = [
        await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE),
        await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE),
    ]
    survivor = await _seed_event(clean_pg_conn, schema, job, age=_VISIBLE_AGE)
    assert await _sweep_events(clean_pg_conn, schema) == 2

    with pytest.raises(EventRetentionGapError) as exc_info:
        await anext(tq.watch_events(after_id=swept[0]))

    error = exc_info.value
    assert error.cursor == swept[0]
    assert error.pruned_through_id == swept[-1]
    assert error.pruned_through_id < survivor, "the survivor must sit past the horizon"
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE id = $1', survivor
        )
        == 1
    ), "the refused page must not have consumed the surviving event"

    # A fresh replay is ungated at startup and still delivers what
    # retention left behind.
    replayed = await _collect(tq, count=1, after_id=0, poll_interval=0.02)

    assert [event.event_id for event in replayed] == [survivor]


async def test_a_stalled_latest_consumer_reports_the_prune_that_passed_it(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tail subscriber that stalls while its own unfinished work is pruned.

    The events written after the snapshot are stamped fresh, so a wide
    explicit margin keeps them undeliverable while the terminal prune deletes
    their job (and, by cascade, them). The next poll finds a cursor behind
    the advanced horizon and ends with the gap error instead of quietly
    resuming at the new tail.
    """
    schema = module_pg_schema.schema_name
    surviving_job = await _seed_job(clean_pg_conn, schema)
    snapshot = await _seed_event(clean_pg_conn, schema, surviving_job)
    doomed_job = await _seed_job(clean_pg_conn, schema, status="succeeded")
    snapshotted = _signal_latest_snapshots(monkeypatch, tq.backend, expected=1)
    pruned: list[int] = []

    async def _write_then_prune_the_doomed_job() -> int:
        pruned.extend(
            [
                await _seed_event(clean_pg_conn, schema, doomed_job, age=timedelta(0)),
                await _seed_event(clean_pg_conn, schema, doomed_job, age=timedelta(0)),
            ]
        )
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET finished_at = clock_timestamp() - $1::interval '
            "WHERE id = $2",
            _TERMINAL_AGE,
            doomed_job,
        )
        result = await prune_terminal_jobs(
            clean_pg_conn,
            retention_per_status={"succeeded": _RETENTION},
            archive_retention=timedelta(days=365),
            batch_size=100,
            schema=schema,
        )
        assert result.total_deleted == 1, "the terminal prune must have removed the job"
        return pruned[-1]

    with pytest.raises(EventRetentionGapError) as exc_info:
        await _watch_one_event_written_after_the_snapshot(
            tq,
            snapshotted=snapshotted,
            write=_write_then_prune_the_doomed_job,
            after_id="latest",
            poll_interval=0.02,
            visibility_delay=_STALL_MARGIN,
        )

    assert exc_info.value.cursor == snapshot
    assert exc_info.value.pruned_through_id == pruned[-1]


async def test_a_prune_committed_during_a_poll_refuses_the_surviving_later_event(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The race a pre-scan retention check cannot close.

    The consumer's cursor passes the pre-scan check, the sweep commits the
    deletion of ``cursor+1..K`` while the page scan is in flight, and the
    scan answers with the survivors - including an event past ``K``. Without
    the post-scan re-read the consumer would be handed that survivor and
    advance the cursor over the hole. The poll must refuse the page instead.
    """
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    delivered = await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE)
    swept = [
        await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE),
        await _seed_event(clean_pg_conn, schema, job, age=_SWEPT_AGE),
    ]
    survivor = await _seed_event(clean_pg_conn, schema, job, age=_VISIBLE_AGE)
    scan = tq.backend.poll_job_events

    async def _scan_then_sweep(after_id: int, **kwargs: Any) -> Any:
        page = await scan(after_id, **kwargs)
        deleted = await _sweep_events(clean_pg_conn, schema)
        assert deleted == len(swept) + 1, (
            "the sweep must commit every aged row (the delivered cursor row plus "
            "the swept window) during the scan, or the race being pinned never happened"
        )
        return page

    monkeypatch.setattr(tq.backend, "poll_job_events", _scan_then_sweep)

    async with _opened(tq.watch_events(after_id=delivered, poll_interval=0.02)) as stream:
        with pytest.raises(EventRetentionGapError) as exc_info:
            await asyncio.wait_for(anext(stream), timeout=_GRACE)

    error = exc_info.value
    assert error.cursor == delivered
    assert error.pruned_through_id == swept[-1]
    assert error.pruned_through_id < survivor, (
        "the surviving event must sit past the horizon for this interleaving "
        "to prove the refusal rather than an empty page"
    )
    assert (
        await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events WHERE id = $1', survivor
        )
        == 1
    ), "the surviving event must never have been consumed by the refused page"


# ── Backlog drain ──────────────────────────────────────────────────


async def test_a_backlog_larger_than_the_batch_drains_without_pacing(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A full page is re-polled immediately.

    ``poll_interval`` is 30 s: pacing this backlog at one batch per interval
    would take minutes, so arriving inside the bound proves the drain.
    """
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    backlog = [await _seed_event(clean_pg_conn, schema, job) for _ in range(12)]

    delivered = await _collect(tq, count=12, after_id=0, batch_size=5, poll_interval=30.0)

    assert [event.event_id for event in delivered] == backlog


async def test_a_sparse_filter_drains_over_windows_that_match_nothing(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A window whose rows all fail the filter must advance the cursor past
    itself and trigger the next immediate poll, or a sparse filter would
    re-read the same window forever and never reach the matching event at the
    end of the log."""
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)
    for _ in range(5):
        await _seed_event(clean_pg_conn, schema, job)
    cancel_request = await _seed_event(clean_pg_conn, schema, job, kind=EVENT_KIND_CANCEL_REQUEST)

    delivered = await _collect(
        tq,
        count=1,
        after_id=0,
        kinds=[EVENT_KIND_CANCEL_REQUEST],
        batch_size=2,
        poll_interval=30.0,
    )

    assert [event.event_id for event in delivered] == [cancel_request]


# ── Filters ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("filters", "expected_slots"),
    [
        pytest.param({"kinds": [EVENT_KIND_CANCEL_REQUEST]}, [2], id="one-kind"),
        pytest.param({"actors": [_ALPHA]}, [0, 2], id="one-actor"),
        pytest.param({"queues": [_Q_BETA]}, [1, 3], id="one-queue"),
        pytest.param({"job_ids": ["beta"]}, [1, 3], id="one-job"),
        pytest.param(
            {"kinds": [EVENT_KIND_STATE_CHANGE], "actors": [_BETA]},
            [3],
            id="kind-and-actor-must-both-match",
        ),
    ],
)
async def test_filters_select_only_matching_events(
    tq: TaskQ,
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    filters: dict[str, Sequence[str]],
    expected_slots: list[int],
) -> None:
    """Each filter dimension narrows the feed to the events it names; an
    event of the wrong kind, job, actor or queue is filtered out of delivery
    while still advancing the cursor underneath."""
    schema = module_pg_schema.schema_name
    jobs = {
        "alpha": await _seed_job(clean_pg_conn, schema, actor=_ALPHA, queue=_Q_ALPHA),
        "beta": await _seed_job(clean_pg_conn, schema, actor=_BETA, queue=_Q_BETA),
    }
    seeded = [
        await _seed_event(clean_pg_conn, schema, jobs["alpha"], kind=EVENT_KIND_STATE_CHANGE),
        await _seed_event(clean_pg_conn, schema, jobs["beta"], kind=EVENT_KIND_PROGRESS),
        await _seed_event(clean_pg_conn, schema, jobs["alpha"], kind=EVENT_KIND_CANCEL_REQUEST),
        await _seed_event(clean_pg_conn, schema, jobs["beta"], kind=EVENT_KIND_STATE_CHANGE),
    ]
    resolved: dict[str, object] = {
        name: ([jobs[value] for value in values] if name == "job_ids" else values)
        for name, values in filters.items()
    }

    delivered = await _collect(tq, count=len(expected_slots), after_id=0, **resolved)

    assert [event.event_id for event in delivered] == [seeded[slot] for slot in expected_slots]


# ── Many concurrent subscribers ────────────────────────────────────


async def test_fifty_concurrent_subscribers_hold_no_dedicated_listen_connection(
    module_pg_schema: ModulePgSchema,
    clean_pg_conn: asyncpg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fifty subscribers, one bounded pool, zero dedicated connections.

    The pool bound and the ``LISTEN`` count are read from the PostgreSQL
    catalogs while all fifty are tailing, and the pool is proven released
    after they are cancelled - the properties that let a subscriber fleet sit
    behind a transaction-pooling proxy.
    """
    schema = module_pg_schema.schema_name
    job = await _seed_job(clean_pg_conn, schema)

    async def _connections() -> int:
        return int(await clean_pg_conn.fetchval(_CONNECTION_COUNT_SQL))

    async def _listen_connections() -> int:
        return int(await clean_pg_conn.fetchval(_LISTEN_CONNECTION_COUNT_SQL))

    async def _listen_connections_gone() -> bool:
        return await _listen_connections() == 0

    # The instrument must be able to see a dedicated LISTEN connection, or
    # the zero asserted below proves nothing.
    control = await asyncpg.connect(module_pg_schema.pg_dsn)
    try:
        await control.add_listener("watch_events_catalog_control", lambda *_args: None)
        assert await _listen_connections() == 1, "the catalog view missed a real LISTEN"
    finally:
        await control.close()
    await wait_for_condition(
        _listen_connections_gone,
        description="the control LISTEN connection to disappear",
    )
    baseline = await _connections()

    async def _pool_released() -> bool:
        return await _connections() <= baseline

    seen = [asyncio.Event() for _ in range(_SUBSCRIBERS)]
    received: list[list[int]] = [[] for _ in range(_SUBSCRIBERS)]
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema, max_pool_size=_POOL_MAX) as tq:
        snapshotted = _signal_latest_snapshots(monkeypatch, tq.backend, expected=_SUBSCRIBERS)

        async def _subscribe(index: int) -> None:
            async for event in tq.watch_events(after_id="latest", poll_interval=0.01):
                received[index].append(event.event_id)
                seen[index].set()

        subscribers = [asyncio.create_task(_subscribe(index)) for index in range(_SUBSCRIBERS)]
        try:
            await asyncio.wait_for(snapshotted.wait(), timeout=_GRACE)
            written = await _seed_event(clean_pg_conn, schema, job)
            await asyncio.wait_for(
                asyncio.gather(*(observed.wait() for observed in seen)), timeout=_GRACE
            )

            assert received == [[written]] * _SUBSCRIBERS, (
                "every subscriber must observe the new lifecycle event"
            )
            assert await _connections() <= baseline + _POOL_MAX, (
                "fifty subscribers opened dedicated connections instead of sharing the client pool"
            )
            assert await _listen_connections() == 0, (
                "a subscriber fleet must not open dedicated LISTEN connections"
            )
        finally:
            for subscriber in subscribers:
                subscriber.cancel()
            outcomes = await asyncio.gather(*subscribers, return_exceptions=True)
            assert all(isinstance(outcome, asyncio.CancelledError) for outcome in outcomes), (
                "cancelling the subscriber fleet must unwind every subscriber"
            )

    await wait_for_condition(
        _pool_released,
        description="the client pool to release its connections after cancellation",
        timeout=_GRACE,
    )

# ruff: noqa: S608  # Why: the schema name is a fixture-derived identifier; every value is $-bound.

"""Real-Postgres vs InMemoryBackend parity for the general ``job_events`` cursor.

``Backend.poll_job_events`` and ``Backend.latest_event_id`` are the read seams
the lifecycle event feed sits on, so the in-memory mirror must answer them
exactly as production does: the same rows in the same order, the same page
cursor, the same ``ValueError`` for a bad request. The backend-semantic-parity
registry pins this module as the proof for both seams.

Method: one identical job/event population is seeded into both backends with
EXPLICIT event ids (``job_events.id`` is what the cursor compares) and one
deliberately old ``occurred_at`` (so the trailing watermark holds nothing
back on either side), then the same request drives both. Comparison is on
``(events, next_cursor, has_more)`` - the whole page contract, not just the
selected rows.

The scenario covers both halves of the page contract that are easy to get
wrong in a mirror: filters that match nothing must still advance
``next_cursor`` past the window they scanned, and ``has_more`` must report the
raw scan reaching ``limit`` even when the filter delivered nothing.

Also pinned here, on real PostgreSQL: the ``EXPLAIN`` proof that an
unfiltered/kinds/job_ids page reads ``job_events`` alone, and that the
actor/queue page joins ``jobs`` by primary key on the bounded page rather
than scanning it.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq._json import dumps_jsonb_str
from taskq.backend._protocol import (
    EVENT_KIND_CANCEL_REQUEST,
    EVENT_KIND_PROGRESS,
    EVENT_KIND_STATE_CHANGE,
    EventBatch,
    EventRow,
    JobId,
)
from taskq.backend._sql_templates import render as sql_render
from taskq.backend.clock import SystemClock
from taskq.backend.postgres import PostgresBackend
from taskq.testing.clock import FakeClock
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args

pytestmark = pytest.mark.integration

_ENQUEUE_TIME = datetime(2026, 1, 1, tzinfo=UTC)
#: Older than any visibility margin either backend could be configured with,
#: so the trailing watermark holds none of these rows back.
_EVENT_TIME = datetime(2025, 12, 31, tzinfo=UTC)
_VISIBILITY_DELAY = timedelta(seconds=1)

#: A kind TaskQ does not write. ``job_events.kind`` is unconstrained text, and
#: the read model is honestly ``str`` so a consumer reading a third-party or
#: future writer's row gets it verbatim instead of a ``Literal`` mismatch.
_UNKNOWN_KIND = "future_lifecycle_kind"

_ALPHA = "parity_alpha"
_BETA = "parity_beta"
_JOBS: dict[str, tuple[str, str]] = {
    "alpha": (_ALPHA, "parity_q_alpha"),
    "beta": (_BETA, "parity_q_beta"),
}

#: (event id, job slot, kind, detail). Ascending ids, as the real writer's
#: bigserial allocates them.
_SCENARIO: tuple[tuple[int, str, str, dict[str, object]], ...] = (
    (1, "alpha", EVENT_KIND_STATE_CHANGE, {"from_state": "pending", "to_state": "running"}),
    (2, "alpha", EVENT_KIND_CANCEL_REQUEST, {"reason": "operator"}),
    (3, "beta", EVENT_KIND_PROGRESS, {"percent": 50}),
    (4, "beta", _UNKNOWN_KIND, {}),
    (5, "beta", EVENT_KIND_STATE_CHANGE, {"from_state": "running", "to_state": "succeeded"}),
    (6, "beta", EVENT_KIND_CANCEL_REQUEST, {}),
)
_LAST_EVENT_ID = _SCENARIO[-1][0]


@dataclass(frozen=True)
class Seeded:
    """The same population, loaded into each backend, plus the job ids."""

    pg: PostgresBackend
    memory: InMemoryBackend
    jobs: dict[str, JobId]


async def _seed(backend: PostgresBackend, conn: Any, schema: str) -> Seeded:
    memory = InMemoryBackend(clock=FakeClock(_ENQUEUE_TIME))
    jobs: dict[str, JobId] = {}
    for slot, (actor, queue) in _JOBS.items():
        args = replace(
            make_enqueue_args(actor=actor, queue=queue, scheduled_at=_ENQUEUE_TIME),
            id=new_job_id(),
        )
        await backend.enqueue(args)
        await memory.enqueue(args)
        jobs[slot] = args.id

    rows = [
        (event_id, jobs[slot], _EVENT_TIME, kind, detail)
        for event_id, slot, kind, detail in _SCENARIO
    ]
    # The page starts from a log this fixture fully controls: any event an
    # earlier producer in this schema left behind would shift the explicit
    # ids the two backends compare.
    await conn.execute(f'DELETE FROM "{schema}".job_events')
    await conn.executemany(
        f'INSERT INTO "{schema}".job_events (id, job_id, occurred_at, kind, detail) '
        "VALUES ($1, $2, $3, $4, $5::jsonb)",
        [
            (event_id, job_id, ts, kind, dumps_jsonb_str(detail))
            for event_id, job_id, ts, kind, detail in rows
        ],
    )
    # The twin has no producer for an arbitrary kind (its writers mint
    # state_change/cancel_request only), and this seam serves whatever the
    # table holds, so its log is seeded with the same rows. ``_event_seq``
    # follows the highest id, exactly as its own append path leaves it.
    memory._events.clear()  # pyright: ignore[reportPrivateUsage]  # Why: the page starts from the fixture's own log, not whatever the enqueue path left.
    memory._events.extend(  # pyright: ignore[reportPrivateUsage]  # Why: the twin has no arbitrary-kind writer; this read seam's input is the stored row.
        EventRow(
            event_id=event_id,
            job_id=job_id,
            occurred_at=ts,
            kind=kind,
            detail=dict(detail),
        )
        for event_id, job_id, ts, kind, detail in rows
    )
    memory._event_seq = _LAST_EVENT_ID  # pyright: ignore[reportPrivateUsage]
    return Seeded(pg=backend, memory=memory, jobs=jobs)


@pytest.fixture()
async def seeded(
    clean_jobs_app: JobsApp,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> AsyncIterator[Seeded]:
    yield await _seed(clean_jobs_app.backend, clean_pg_conn, module_pg_schema.schema_name)


def _page_signature(
    batch: EventBatch,
) -> tuple[list[tuple[int, JobId, str, dict[str, object]]], int, bool]:
    """Everything a consumer of one page can observe, in comparable form."""
    return (
        [(event.event_id, event.job_id, event.kind, event.detail) for event in batch.events],
        batch.next_cursor,
        batch.has_more,
    )


async def _both(seeded: Seeded, after_id: int, **filters: object) -> list[EventBatch]:
    """Drive the identical request through both backends."""
    pg_page = await seeded.pg.poll_job_events(  # pyright: ignore[reportArgumentType]  # Why: the parametrized filter dict is unpacked into typed keywords.
        after_id, visibility_delay=_VISIBILITY_DELAY, **filters
    )
    memory_page = await seeded.memory.poll_job_events(  # pyright: ignore[reportArgumentType]  # Why: same unpacked filter dict as the PG call above.
        after_id, visibility_delay=_VISIBILITY_DELAY, **filters
    )
    return [pg_page, memory_page]


async def _both_latest(seeded: Seeded, **kwargs: object) -> list[int]:
    """Read the startup anchor through both backends with the same request."""
    return [
        # Why the ignore: the parametrized keyword dict is unpacked into the
        # typed signature, exactly as _both unpacks its filter dict.
        await backend.latest_event_id(**kwargs)  # pyright: ignore[reportArgumentType]
        for backend in (seeded.pg, seeded.memory)
    ]


@pytest.mark.parametrize(
    ("after_id", "filters", "limit", "expected_ids"),
    [
        pytest.param(0, {}, 100, [1, 2, 3, 4, 5, 6], id="unfiltered"),
        pytest.param(0, {"kinds": [EVENT_KIND_STATE_CHANGE]}, 100, [1, 5], id="one-kind"),
        pytest.param(0, {"kinds": EVENT_KIND_STATE_CHANGE}, 100, [1, 5], id="single-kind-string"),
        pytest.param(
            0,
            {"kinds": [EVENT_KIND_STATE_CHANGE, EVENT_KIND_CANCEL_REQUEST]},
            100,
            [1, 2, 5, 6],
            id="two-kinds",
        ),
        pytest.param(0, {"kinds": [_UNKNOWN_KIND]}, 100, [4], id="unknown-kind"),
        pytest.param(0, {"kinds": []}, 100, [], id="empty-kinds-matches-nothing"),
        pytest.param(0, {"job_ids": ["alpha"]}, 100, [1, 2], id="one-job"),
        pytest.param(0, {"job_ids": []}, 100, [], id="empty-job-ids-matches-nothing"),
        pytest.param(0, {"actors": [_ALPHA]}, 100, [1, 2], id="one-actor"),
        pytest.param(0, {"actors": _ALPHA}, 100, [1, 2], id="single-actor-string"),
        pytest.param(0, {"actors": [_ALPHA, _BETA]}, 100, [1, 2, 3, 4, 5, 6], id="both-actors"),
        pytest.param(0, {"actors": ["parity_nobody"]}, 100, [], id="unknown-actor"),
        pytest.param(0, {"actors": []}, 100, [], id="empty-actors-matches-nothing"),
        pytest.param(0, {"queues": ["parity_q_beta"]}, 100, [3, 4, 5, 6], id="one-queue"),
        pytest.param(0, {"queues": "parity_q_beta"}, 100, [3, 4, 5, 6], id="single-queue-string"),
        pytest.param(0, {"queues": []}, 100, [], id="empty-queues-matches-nothing"),
        pytest.param(
            0,
            {"actors": [_BETA], "queues": ["parity_q_alpha"]},
            100,
            [],
            id="actor-and-queue-must-both-match",
        ),
        pytest.param(
            0,
            {"kinds": [EVENT_KIND_CANCEL_REQUEST], "job_ids": ["beta"]},
            100,
            [6],
            id="kinds-and-job-ids",
        ),
        pytest.param(4, {}, 100, [5, 6], id="resume-from-mid-log"),
        pytest.param(_LAST_EVENT_ID, {}, 100, [], id="caught-up"),
    ],
)
async def test_poll_job_events_page_matches_between_backends(
    seeded: Seeded,
    after_id: int,
    filters: dict[str, Sequence[object]],
    limit: int,
    expected_ids: list[int],
) -> None:
    """Same request, same page: rows, ``next_cursor`` and ``has_more`` must
    agree between production and the mirror, and both must select exactly
    the scenario rows the filter names."""
    resolved = {
        key: (
            [seeded.jobs[value] for value in values]
            if key == "job_ids"
            else values
            if isinstance(values, str)
            else list(values)
        )
        for key, values in filters.items()
    }
    pg_page, memory_page = await _both(seeded, after_id, limit=limit, **resolved)

    assert [event.event_id for event in pg_page.events] == expected_ids, (
        "PostgreSQL selected the wrong rows for this filter: "
        f"{[event.event_id for event in pg_page.events]} != {expected_ids}"
    )
    assert _page_signature(memory_page) == _page_signature(pg_page), (
        "InMemoryBackend diverged from PostgresBackend at poll_job_events "
        f"(after_id={after_id}, filters={sorted(filters)}): mirror "
        f"{_page_signature(memory_page)!r} vs PG {_page_signature(pg_page)!r}"
    )


async def test_sparse_filter_advances_the_raw_scan_cursor_and_drains(
    seeded: Seeded,
) -> None:
    """A window whose rows all fail the filter must still advance the cursor
    past itself and report the full-batch ``has_more``.

    This is the starvation contract: a cursor that only advanced to the
    highest *matched* id would re-read the same window on every poll forever.
    Driven page by page to exhaustion so the drain provably terminates.
    """
    cursor = 0
    pages: list[tuple[list[int], int, bool]] = []
    for _ in range(4):
        pg_page, memory_page = await _both(
            seeded, cursor, kinds=[EVENT_KIND_CANCEL_REQUEST], limit=2
        )
        assert _page_signature(memory_page) == _page_signature(pg_page)
        pages.append(
            ([event.event_id for event in pg_page.events], pg_page.next_cursor, pg_page.has_more)
        )
        cursor = pg_page.next_cursor

    assert pages == [
        # Window [1, 2]: only event 2 is a cancel request, the scan still
        # consumed both and a full batch is waiting.
        ([2], 2, True),
        # Window [3, 4]: nothing matches, the cursor still moves past it.
        ([], 4, True),
        # Window [5, 6]: event 6 matches; the scan reached the limit again,
        # but nothing is left behind it.
        ([6], 6, True),
        # Caught up: no window, no page, cursor unchanged.
        ([], 6, False),
    ]


async def test_visibility_delay_holds_back_fresh_rows_and_their_higher_id_tail(
    seeded: Seeded,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A fresh row is a ceiling for the whole higher-id page, not merely
    an excluded row: serving an older-stamped sibling above it would advance
    the cursor past the fresh row before it became eligible.

    The parity fixture's timestamps are all old, so this real-PG case is what
    exercises the trailing watermark and held-back ceiling themselves.
    """
    await clean_pg_conn.execute(
        f'UPDATE "{module_pg_schema.schema_name}".job_events '
        "SET occurred_at = clock_timestamp() WHERE id = 2"
    )

    # Put the held-back row at the raw-page boundary: the visible prefix must
    # advance, and the next bounded page must still refuse to skip over it.
    withheld = await seeded.pg.poll_job_events(0, limit=2, visibility_delay=timedelta(hours=1))

    assert [event.event_id for event in withheld.events] == [1]
    assert withheld.next_cursor == 1
    assert withheld.has_more is False

    resumed = await seeded.pg.poll_job_events(
        withheld.next_cursor, limit=2, visibility_delay=timedelta(hours=1)
    )
    assert resumed.events == ()
    assert resumed.next_cursor == 1
    assert resumed.has_more is False

    visible = await seeded.pg.poll_job_events(0, visibility_delay=timedelta(0))
    assert [event.event_id for event in visible.events] == list(range(1, _LAST_EVENT_ID + 1))
    assert visible.next_cursor == _LAST_EVENT_ID


async def test_poll_job_events_uses_the_backend_configured_visibility_delay(
    seeded: Seeded,
    clean_jobs_app: JobsApp,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An omitted per-call delay uses the margin supplied to the backend
    constructor, which is how TaskQ's configured writer bound reaches this
    seam. Zero is a real configured value, not a request for the default."""
    await clean_pg_conn.execute(
        f'UPDATE "{module_pg_schema.schema_name}".job_events SET occurred_at = clock_timestamp()'
    )
    configured = PostgresBackend(
        clean_jobs_app.deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
        reclaim_event_visibility_delay=timedelta(0),
    )
    withholding = PostgresBackend(
        clean_jobs_app.deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
        reclaim_event_visibility_delay=timedelta(hours=1),
    )

    page = await configured.poll_job_events(0)

    assert [event.event_id for event in page.events] == list(range(1, _LAST_EVENT_ID + 1))
    withheld_by_the_configured_margin = await withholding.poll_job_events(0)
    assert withheld_by_the_configured_margin.events == ()


async def test_latest_event_id_matches_the_stored_head(seeded: Seeded) -> None:
    """A live tail's startup watermark is the newest stored id on both."""
    assert await seeded.pg.latest_event_id() == _LAST_EVENT_ID
    assert await seeded.memory.latest_event_id() == _LAST_EVENT_ID


async def test_latest_event_id_is_zero_on_a_never_written_table(
    clean_jobs_app: JobsApp,
) -> None:
    """A schema that never stored an event and never pruned one answers 0 on
    both: no eligible id or prune horizon exists, so a live tail snapshots
    the zero sentinel as "start here"."""
    assert await clean_jobs_app.backend.latest_event_id() == 0
    assert await InMemoryBackend(clock=FakeClock(_ENQUEUE_TIME)).latest_event_id() == 0


async def test_latest_event_id_reads_the_prune_watermark_past_the_stored_head(
    clean_jobs_app: JobsApp,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Retention can delete the NEWEST events (a pruned job's cascade) or the
    whole table, so the startup watermark must answer the horizon whenever it
    is ahead of ``max(id)``.

    Both backends run their own real deleter (the PG prune's cascade, the
    twin's ``archive_terminal_jobs`` mirror) rather than a hand-written
    DELETE, so the state read here is the state those writers leave. The job
    pruned first owns the highest event ids, so it leaves the watermark
    above the ids still stored; pruning the rest then leaves it alone as the
    table empties.
    """
    schema = module_pg_schema.schema_name
    seeded = await _seed(clean_jobs_app.backend, clean_pg_conn, schema)

    from taskq.testing._runner import archive_terminal_jobs
    from taskq.worker.leader import prune_terminal_jobs

    def _age_memory_job(slot: str) -> None:
        # Each backend's deleter compares against its own clock: the twin's is
        # the injected FakeClock, PostgreSQL's is its server clock.
        job_id = seeded.jobs[slot]
        row = seeded.memory._jobs[job_id]  # pyright: ignore[reportPrivateUsage]  # Why: the twin's row store is its only write seam for a terminal-age fixture.
        seeded.memory._jobs[job_id] = replace(  # pyright: ignore[reportPrivateUsage]
            row, status="succeeded", finished_at=_ENQUEUE_TIME - timedelta(days=2)
        )

    async def _age_pg_job(slot: str) -> None:
        await clean_pg_conn.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'succeeded', finished_at = $1 WHERE id = $2",
            datetime.now(UTC) - timedelta(days=2),
            seeded.jobs[slot],
        )

    async def _prune() -> None:
        pruned = await prune_terminal_jobs(
            clean_pg_conn,
            retention_per_status={"succeeded": timedelta(days=1)},
            archive_retention=timedelta(days=365),
            batch_size=100,
            schema=schema,
        )
        assert pruned.total_deleted == 1
        archived = archive_terminal_jobs(
            seeded.memory, retention=timedelta(days=1), archive_retention=timedelta(days=365)
        )
        assert archived.total_deleted == 1

    # ``beta``'s events are ids 3..6, the highest in the log.
    await _age_pg_job("beta")
    _age_memory_job("beta")
    await _prune()

    stored_max = await clean_pg_conn.fetchval(f'SELECT max(id) FROM "{schema}".job_events')
    assert stored_max == 2, "only the alpha job's events (1, 2) should remain"
    assert await seeded.pg.latest_event_id() == _LAST_EVENT_ID
    assert await seeded.memory.latest_event_id() == _LAST_EVENT_ID

    # Emptied: the horizon still answers, and the finished prune cannot move
    # it back.
    await _age_pg_job("alpha")
    _age_memory_job("alpha")
    await _prune()

    assert await clean_pg_conn.fetchval(f'SELECT count(*) FROM "{schema}".job_events') == 0
    assert await seeded.pg.latest_event_id() == _LAST_EVENT_ID
    assert await seeded.memory.latest_event_id() == _LAST_EVENT_ID


async def test_latest_event_id_anchors_behind_the_visibility_margin_on_both_backends(
    seeded: Seeded,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The startup anchor applies the same visibility margin the poll does:
    a fresh row inside the margin must not move it on either backend.

    Each backend gets one fresh row stamped at its own clock's "now"
    (PostgreSQL's server clock, the twin's injected ``FakeClock``), so the
    same margin covers the same rows relative to each clock. A nonzero
    margin holds the fresh row out of the anchor (strictly older rows
    answer instead); a zero margin admits it on both - including on the
    frozen FakeClock, whose inclusive boundary is exactly the case its
    ``<=`` comparison exists for.
    """
    schema = module_pg_schema.schema_name
    fresh_id = _LAST_EVENT_ID + 1
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".job_events (id, job_id, occurred_at, kind, detail) '
        "VALUES ($1, $2, clock_timestamp(), $3, '{}'::jsonb)",
        fresh_id,
        seeded.jobs["alpha"],
        EVENT_KIND_STATE_CHANGE,
    )
    seeded.memory._events.append(  # pyright: ignore[reportPrivateUsage]  # Why: the twin's log is the fixture's write seam for a fresh row at its own clock.
        EventRow(
            event_id=fresh_id,
            job_id=seeded.jobs["alpha"],
            occurred_at=seeded.memory._clock.now(),  # pyright: ignore[reportPrivateUsage]  # Why: the injected FakeClock is the twin's "now", the fixture's age control.
            kind=EVENT_KIND_STATE_CHANGE,
            detail={},
        )
    )
    seeded.memory._event_seq = fresh_id  # pyright: ignore[reportPrivateUsage]

    withheld = await _both_latest(seeded, visibility_delay=timedelta(hours=1))
    assert withheld == [_LAST_EVENT_ID, _LAST_EVENT_ID], (
        "a fresh row inside the visibility margin moved the startup anchor: "
        f"PG {withheld[0]}, mirror {withheld[1]} (expected {_LAST_EVENT_ID})"
    )
    admitted = await _both_latest(seeded, visibility_delay=timedelta(0))
    assert admitted == [fresh_id, fresh_id], (
        "a zero margin must anchor at the fresh row on both backends: "
        f"PG {admitted[0]}, mirror {admitted[1]} (expected {fresh_id})"
    )


@pytest.mark.parametrize(
    ("visibility_delay", "held_row_offset"),
    [
        pytest.param(timedelta(hours=1), timedelta(0), id="inside-nonzero-margin"),
        pytest.param(timedelta(0), timedelta(seconds=1), id="future-row-at-zero-margin"),
    ],
)
async def test_latest_event_id_does_not_advance_past_a_held_back_lower_id(
    seeded: Seeded,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
    visibility_delay: timedelta,
    held_row_offset: timedelta,
) -> None:
    """The startup anchor needs the poll's held-back ceiling, not just its age filter.

    A backward clock step can stamp a lower-id row later than its higher-id
    sibling. If the lower row is still inside the margin while the sibling is
    eligible, anchoring at the sibling would skip the lower row forever. Zero
    disables the ordinary trailing margin, not the ceiling for a future stamp.
    """
    await clean_pg_conn.execute(
        f'DELETE FROM "{module_pg_schema.schema_name}".job_events WHERE id > 2'
    )
    await clean_pg_conn.execute(
        f'UPDATE "{module_pg_schema.schema_name}".job_events '
        "SET occurred_at = clock_timestamp() + $1::interval WHERE id = 1",
        held_row_offset,
    )
    seeded.memory._events = [  # pyright: ignore[reportPrivateUsage]  # Why: the stored log is the only seam for an inverted id/timestamp fixture.
        replace(  # pyright: ignore[reportPrivateUsage]  # Why: the injected clock controls visibility.
            event,
            occurred_at=seeded.memory._clock.now() + held_row_offset,  # pyright: ignore[reportPrivateUsage]
        )
        if event.event_id == 1
        else event
        for event in seeded.memory._events[:2]  # pyright: ignore[reportPrivateUsage]
    ]

    anchors = await _both_latest(seeded, visibility_delay=visibility_delay)

    assert anchors == [0, 0], (
        "the startup anchor passed held-back id 1 and anchored at eligible id 2; "
        "every later id > cursor poll would skip id 1"
    )


async def test_latest_event_id_uses_the_backend_configured_visibility_delay(
    seeded: Seeded,
    clean_jobs_app: JobsApp,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An omitted per-call delay uses the margin supplied to the backend
    constructor - the same knob ``poll_job_events`` reads - so a configured
    wide margin keeps the anchor behind a row the shipped default would
    admit."""
    schema = module_pg_schema.schema_name
    aged_id = _LAST_EVENT_ID + 1
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".job_events (id, job_id, occurred_at, kind, detail) '
        "VALUES ($1, $2, clock_timestamp() - $3::interval, $4, '{}'::jsonb)",
        aged_id,
        seeded.jobs["alpha"],
        timedelta(minutes=30),
        EVENT_KIND_STATE_CHANGE,
    )
    default_margin = PostgresBackend(
        clean_jobs_app.deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
        reclaim_event_visibility_delay=timedelta(seconds=2),
    )
    withholding = PostgresBackend(
        clean_jobs_app.deps,
        clock=SystemClock(),
        cancellation_grace_period=timedelta(0),
        cleanup_grace_period=timedelta(0),
        reclaim_event_visibility_delay=timedelta(hours=1),
    )

    assert await default_margin.latest_event_id() == aged_id
    assert await withholding.latest_event_id() == _LAST_EVENT_ID


async def test_latest_event_id_rejects_a_negative_visibility_delay_identically(
    seeded: Seeded,
) -> None:
    """A negative margin would anchor ahead of every stored row; both
    backends refuse it at the boundary with the field named, before storage
    is touched."""
    for backend in (seeded.pg, seeded.memory):
        with pytest.raises(ValueError, match="visibility_delay"):
            await backend.latest_event_id(visibility_delay=timedelta(seconds=-1))


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param({"after_id": -1}, "after_id", id="negative-after-id"),
        pytest.param({"after_id": 0, "limit": 0}, "limit", id="zero-limit"),
        pytest.param({"after_id": 0, "limit": -5}, "limit", id="negative-limit"),
        pytest.param(
            {"after_id": 0, "visibility_delay": timedelta(seconds=-1)},
            "visibility_delay",
            id="negative-visibility-delay",
        ),
    ],
)
async def test_invalid_requests_are_refused_identically(
    seeded: Seeded, kwargs: dict[str, object], message: str
) -> None:
    """Both backends refuse a malformed request at the boundary, with the
    offending field named, instead of querying with it."""
    for backend in (seeded.pg, seeded.memory):
        with pytest.raises(ValueError, match=message):
            await backend.poll_job_events(**kwargs)  # pyright: ignore[reportArgumentType]  # Why: the parametrized request is deliberately malformed.


@pytest.mark.parametrize(
    "shape",
    ["string-list", "bare-string", "bare-job-id", "bare-uuid"],
    ids=["uuid-string-elements", "bare-uuid-string", "bare-job-id", "bare-uuid-object"],
)
async def test_poll_job_events_normalizes_string_and_bare_job_ids_identically(
    seeded: Seeded,
    shape: str,
) -> None:
    """UUID-string elements, a bare UUID string, a bare ``JobId``, and a bare
    ``UUID`` must be normalized identically on PostgreSQL and InMemoryBackend
    rather than diverging or character-splitting."""
    alpha = seeded.jobs["alpha"]
    if shape == "string-list":
        job_ids_arg: object = [str(alpha)]
    elif shape == "bare-string":
        job_ids_arg = str(alpha)
    elif shape == "bare-job-id":
        job_ids_arg = alpha
    else:
        job_ids_arg = UUID(str(alpha))

    pg_page, memory_page = await _both(seeded, 0, job_ids=job_ids_arg)

    assert [event.event_id for event in pg_page.events] == [1, 2]
    assert _page_signature(memory_page) == _page_signature(pg_page), (
        f"InMemoryBackend diverged from PostgresBackend on job_ids ({shape}): "
        f"mirror {_page_signature(memory_page)!r} vs PG {_page_signature(pg_page)!r}"
    )


@pytest.mark.parametrize(
    "bad_job_ids",
    [
        pytest.param(["not-a-uuid"], id="malformed-uuid-in-list"),
        pytest.param("not-a-uuid", id="malformed-bare-string"),
        pytest.param([123], id="non-uuid-element"),
    ],
)
async def test_poll_job_events_rejects_malformed_job_ids_identically(
    seeded: Seeded,
    bad_job_ids: object,
) -> None:
    """Malformed ``job_ids`` inputs must raise ``ValueError`` before storage
    is touched on both PostgreSQL and InMemoryBackend."""
    for backend in (seeded.pg, seeded.memory):
        with pytest.raises(ValueError, match="job_ids"):
            await backend.poll_job_events(
                0,
                job_ids=bad_job_ids,  # type: ignore[arg-type]  # Why: intentionally malformed caller input.
                visibility_delay=_VISIBILITY_DELAY,
            )


async def test_terminal_writer_event_detail_is_json_native_and_matches_between_backends(
    clean_jobs_app: JobsApp,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Real terminal writers on both backends must produce identical,
    JSON-serializable ``EventRow.detail`` payloads with ``worker_id`` stored
    as ``str``, not raw ``UUID``."""
    schema = module_pg_schema.schema_name
    pg = clean_jobs_app.backend
    memory = InMemoryBackend(clock=FakeClock(_ENQUEUE_TIME))
    worker_id = new_uuid()
    actor = "parity_terminal_actor"
    queue = "parity_terminal_queue"

    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".workers (id, hostname, pid, queues) VALUES ($1, $2, $3, $4)',
        worker_id,
        "parity-host",
        1234,
        [queue],
    )
    await clean_pg_conn.execute(
        f"""INSERT INTO "{schema}".actor_config (actor, max_concurrent, queue, metadata)
            VALUES ($1, NULL, $2, '{{}}'::jsonb)""",
        actor,
        queue,
    )
    memory.register_actor_config(actor=actor, queue=queue)

    args = replace(
        make_enqueue_args(actor=actor, queue=queue, scheduled_at=_ENQUEUE_TIME),
        id=new_job_id(),
    )
    await pg.enqueue(args)
    await memory.enqueue(args)

    pg_claimed = await pg.dispatch_batch(
        worker_id, [queue], limit=1, lock_lease=timedelta(seconds=60)
    )
    mem_claimed = await memory.dispatch_batch(
        worker_id, [queue], limit=1, lock_lease=timedelta(seconds=60)
    )
    assert len(pg_claimed) == 1 and len(mem_claimed) == 1

    await pg.mark_succeeded(
        args.id,
        worker_id,
        {"ok": True},
        attempt=pg_claimed[0].attempt,
        claim_epoch=pg_claimed[0].claim_epoch,
    )
    await memory.mark_succeeded(
        args.id,
        worker_id,
        {"ok": True},
        attempt=mem_claimed[0].attempt,
        claim_epoch=mem_claimed[0].claim_epoch,
    )

    pg_events = (
        await pg.poll_job_events(0, job_ids=[args.id], visibility_delay=timedelta(0))
    ).events
    mem_events = (
        await memory.poll_job_events(0, job_ids=[args.id], visibility_delay=timedelta(0))
    ).events
    assert len(pg_events) == 1 and len(mem_events) == 1

    pg_detail = pg_events[0].detail
    mem_detail = mem_events[0].detail
    assert isinstance(pg_detail["worker_id"], str)
    assert isinstance(mem_detail["worker_id"], str), (
        f"InMemoryBackend stored worker_id as {type(mem_detail['worker_id']).__name__} "
        "instead of JSON-native str"
    )
    assert mem_detail == pg_detail
    assert json.dumps(mem_detail, sort_keys=True) == json.dumps(pg_detail, sort_keys=True)


# ── Index-plan pins (real PostgreSQL) ──────────────────────────────────


def _plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten one ``EXPLAIN (FORMAT JSON)`` plan tree into its nodes."""
    nodes = [plan]
    for child in plan.get("Plans", []):
        nodes.extend(_plan_nodes(child))
    return nodes


def _node_holds(node: dict[str, Any], predicate: Any) -> bool:
    """Whether *node* or any node below it satisfies *predicate*."""
    return predicate(node) or any(_node_holds(child, predicate) for child in node.get("Plans", []))


async def _explain(
    conn: Any, statement: str, arguments: str, *, analyze: bool = False
) -> dict[str, Any]:
    """Plan *statement* with bound arguments, optionally executing it.

    Seq scans are disabled: these statements only read a handful of rows in
    the test schema, so the planner's cost choice on a tiny table says nothing
    about applicability. With them disabled the plan proves the statement
    CAN use the indexes - which is what the pin is about.
    """
    await conn.execute("SET enable_seqscan = off")
    try:
        await conn.execute(f"PREPARE event_page AS {statement}")
        prefix = "EXPLAIN (ANALYZE, FORMAT JSON)" if analyze else "EXPLAIN (FORMAT JSON)"
        rows = await conn.fetch(f"{prefix} EXECUTE event_page({arguments})")
    finally:
        await conn.execute("DEALLOCATE event_page")
        await conn.execute("SET enable_seqscan = on")
    # asyncpg hands a `json` column back as its text; EXPLAIN's top level is a
    # one-element array holding the plan.
    payload: list[dict[str, Any]] = json.loads(rows[0]["QUERY PLAN"])
    return payload[0]["Plan"]


def _relation_names(plan: dict[str, Any]) -> set[str]:
    return {str(node["Relation Name"]) for node in _plan_nodes(plan) if "Relation Name" in node}


def _index_names(plan: dict[str, Any]) -> set[str]:
    return {str(node["Index Name"]) for node in _plan_nodes(plan) if "Index Name" in node}


def _node_types(plan: dict[str, Any]) -> list[str]:
    return [str(node["Node Type"]) for node in _plan_nodes(plan)]


async def test_page_scan_reads_only_the_requested_batch_when_no_rows_are_held_back(
    seeded: Seeded,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A small page over an old backlog must not inspect the whole tail.

    The trailing-watermark ceiling has to find the first held-back row, but
    when no such row exists an unbounded probe would read every remaining
    event on every page. That turns a bounded backlog drain into quadratic
    database work even though delivery still returns the right rows.
    """
    extra_event_ids = range(_LAST_EVENT_ID + 1, 507)
    await clean_pg_conn.executemany(
        f'INSERT INTO "{module_pg_schema.schema_name}".job_events '
        "(id, job_id, occurred_at, kind, detail) "
        "VALUES ($1, $2, $3, $4, '{}'::jsonb)",
        [
            (event_id, seeded.jobs["alpha"], _EVENT_TIME, EVENT_KIND_STATE_CHANGE)
            for event_id in extra_event_ids
        ],
    )
    statements = sql_render(module_pg_schema.schema_name)

    plan = await _explain(
        clean_pg_conn,
        statements.poll_job_events,
        "0, 5, '1 second', NULL::text[], NULL::uuid[]",
        analyze=True,
    )

    assert int(plan["Actual Rows"]) == 5, "the fixture must produce a full five-row page"
    scan_rows = [
        (int(node.get("Actual Rows", 0)) + int(node.get("Rows Removed by Filter", 0)))
        * int(node.get("Actual Loops", 1))
        for node in _plan_nodes(plan)
        if node.get("Relation Name") == "job_events"
        or str(node.get("Index Name", "")).startswith("job_events")
    ]
    assert scan_rows and max(scan_rows) <= 5, (
        "a five-row page read the remaining event log while looking for a "
        f"held-back row: per-node rows inspected {scan_rows}; plan: {plan}"
    )


async def test_unfiltered_page_plan_reads_job_events_alone(
    clean_pg_conn: Any, module_pg_schema: ModulePgSchema
) -> None:
    """An unfiltered page must walk the ``job_events`` primary key and never
    touch ``jobs``: the join exists only for the actor/queue filters, and a
    rewrite that joins unconditionally would pay an index probe per row for
    every consumer of the plain feed."""
    statements = sql_render(module_pg_schema.schema_name)
    plan = await _explain(
        clean_pg_conn,
        statements.poll_job_events,
        "0, 100, '1 second', NULL::text[], NULL::uuid[]",
    )

    assert "job_events_pkey" in _index_names(plan), (
        f"the forward page must be served by the job_events primary key: {plan}"
    )
    assert "Seq Scan" not in _node_types(plan), f"the page fell back to a table scan: {plan}"
    assert _relation_names(plan) == {"job_events"}, (
        "the unfiltered page must read job_events alone; only the actor/queue "
        f"filters may join jobs: {sorted(_relation_names(plan))}"
    )


async def test_actor_filtered_page_plan_joins_jobs_inside_the_page_bound(
    clean_pg_conn: Any, module_pg_schema: ModulePgSchema
) -> None:
    """The actor/queue render resolves each admitted row's job inside the
    already-bounded page: the page CTE keeps its ``LIMIT``, and ``jobs`` is
    joined to that materialized page and reached through an index - never a
    scan of the whole table, and never a join over the unbounded event log.

    Which index (``jobs_pkey`` on a full table, the actor index on a tiny
    one) is the planner's call; the page bound in front of the join is the
    query's.
    """
    statements = sql_render(module_pg_schema.schema_name)
    plan = await _explain(
        clean_pg_conn,
        statements.poll_job_events_with_actor_queue_filter,
        "0, 100, '1 second', NULL::text[], NULL::uuid[], ARRAY['parity_alpha']::text[], "
        "NULL::text[]",
    )

    assert "job_events_pkey" in _index_names(plan), (
        f"the forward page must be served by the job_events primary key: {plan}"
    )
    assert "jobs" in _relation_names(plan), "the actor filter must join the owning job"
    assert "Seq Scan" not in _node_types(plan), f"the joined page has a table scan: {plan}"
    jobs_access = [node for node in _plan_nodes(plan) if node.get("Relation Name") == "jobs"]
    assert all("Index Name" in node for node in jobs_access), (
        f"the actor filter must reach jobs through an index, never a table scan: {jobs_access}"
    )

    # The LIMIT survives as a materialized raw-page CTE, so the visibility
    # ceiling and the join both consume one bounded page rather than the log.
    def _is_page_cte_scan(node: dict[str, Any]) -> bool:
        return node.get("CTE Name") == "event_page" and node.get("Alias") == "w"

    assert any(
        node.get("Node Type") == "Limit" and node.get("Subplan Name") == "CTE raw_page"
        for node in _plan_nodes(plan)
    ), f"the page bound is gone: the join would read an unbounded log: {plan}"

    job_joins = [
        node
        for node in _plan_nodes(plan)
        if "Loop" in str(node.get("Node Type"))
        and _node_holds(node, lambda node: node.get("Relation Name") == "jobs")
    ]
    assert job_joins, f"jobs is not joined in a nested loop: {plan}"
    for join in job_joins:
        assert _node_holds(join, _is_page_cte_scan), (
            "the jobs join must consume the bounded event_page CTE, never the "
            f"raw event log: {join}"
        )


async def test_latest_event_id_anchor_scans_the_primary_key_backward_and_stops_at_the_margin(
    seeded: Seeded,
    clean_pg_conn: Any,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The startup anchor's newest-eligible-id subquery must be a backward
    ``job_events_pkey`` scan that stops at the first row older than the
    margin - never a walk of the retained backlog behind it, which would
    make every subscriber's startup cost grow with retention.

    The anchor's held-back ceiling probe is pinned apart from that scan:
    its deletable-slice arm must be an occurred_at range scan bounded by
    its ``Index Cond`` on ``job_events_occurred_at_idx`` (a volatile cutoff
    or a min() rewrite would drop the boundary and read the whole retained
    slice), and its outbox arm must stay on the outbox's own partial
    indexes, which the outbox retention cap bounds either way. The
    prune-state singleton read that GREATESTs with the anchor is outside
    this pin: it is a one-row table, and how the planner reaches a
    singleton says nothing about the anchor's cost.
    """
    extra_event_ids = range(_LAST_EVENT_ID + 1, 507)
    await clean_pg_conn.executemany(
        f'INSERT INTO "{module_pg_schema.schema_name}".job_events '
        "(id, job_id, occurred_at, kind, detail) "
        "VALUES ($1, $2, $3, $4, '{}'::jsonb)",
        [
            (event_id, seeded.jobs["alpha"], _EVENT_TIME, EVENT_KIND_STATE_CHANGE)
            for event_id in extra_event_ids
        ],
    )
    statements = sql_render(module_pg_schema.schema_name)

    plan = await _explain(
        clean_pg_conn,
        statements.latest_event_id,
        "'1 second'",
        analyze=True,
    )

    def _rows_inspected(node: dict[str, Any]) -> int:
        return (int(node.get("Actual Rows", 0)) + int(node.get("Rows Removed by Filter", 0))) * int(
            node.get("Actual Loops", 1)
        )

    event_nodes = [node for node in _plan_nodes(plan) if node.get("Relation Name") == "job_events"]
    assert event_nodes, f"the anchor never read job_events: {plan}"

    anchor_nodes = [node for node in event_nodes if node.get("Index Name") == "job_events_pkey"]
    assert anchor_nodes, f"the startup anchor is not served by job_events_pkey: {plan}"
    for node in anchor_nodes:
        assert node.get("Scan Direction") == "Backward", (
            "the startup anchor must scan the primary key backward (newest "
            f"first), or a wide margin reads the whole index forward: {plan}"
        )
    anchor_rows = [_rows_inspected(node) for node in anchor_nodes]
    assert max(anchor_rows) <= 2, (
        "the startup anchor walked the retained backlog instead of stopping "
        "at the first row older than the margin: per-node rows inspected "
        f"{anchor_rows}; plan: {plan}"
    )

    # The held-back ceiling probe: one arm per retention slice, each a
    # heap-level scan of job_events. The deletable slice (where the
    # retained backlog lives) must be an occurred_at range scan on
    # job_events_occurred_at_idx - the Index Cond is the boundary that
    # keeps it to the margin's rows, and a volatile cutoff or a min()
    # rewrite would drop it and read the whole slice. The outbox arm must
    # use one of its two partial indexes - both contain outbox rows only,
    # so either is bounded by the outbox retention cap, the same bound
    # poll_reclaim_events' own ceiling probe accepts. A primary-key or
    # table scan in either arm is the retained backlog walking back into
    # every subscriber's startup.
    probe_arms = [node for node in event_nodes if node.get("Index Name") != "job_events_pkey"]
    assert probe_arms, f"the held-back ceiling probe never read job_events: {plan}"
    allowed_probe_indexes = {
        "job_events_occurred_at_idx",
        "job_events_reclaim_idx",
        "job_events_reclaim_age_idx",
    }
    for arm in probe_arms:
        assert _index_names(arm) <= allowed_probe_indexes, (
            "the held-back ceiling probe left the per-slice partial indexes "
            f"({_index_names(arm)}): {plan}"
        )

    deletable_arms = [
        arm
        for arm in probe_arms
        if _node_holds(arm, lambda node: node.get("Index Name") == "job_events_occurred_at_idx")
    ]
    assert deletable_arms, (
        f"the deletable slice's probe does not scan job_events_occurred_at_idx: {plan}"
    )
    assert any(
        _node_holds(arm, lambda node: "occurred_at" in str(node.get("Index Cond", "")))
        for arm in deletable_arms
    ), (
        "the deletable slice's probe lost its occurred_at index boundary and "
        f"would read the whole retained slice: {plan}"
    )

    probe_rows = [_rows_inspected(node) for arm in probe_arms for node in _plan_nodes(arm)]
    assert probe_rows and max(probe_rows) <= 2, (
        "the held-back ceiling probe read past the in-margin rows: "
        f"per-node rows inspected {probe_rows}; plan: {plan}"
    )

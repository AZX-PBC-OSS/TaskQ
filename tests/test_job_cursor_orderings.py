"""A job ordering and the cursor that pages it are one object.

The rejection this replaces existed because ``JobFilter``'s orderings
tie-broke on ``id`` in the *opposite* direction to their primary column
(``created_at DESC, id ASC``).  A keyset cursor is a row-wise tuple
comparison, which can only express a page seam when every column of the
tuple sorts the same way, so no cursor could be written for those sorts
and the boundary refused them instead.

These are the codec-level pins.  End-to-end paging under every ordering,
on both backends, lives in ``test_backend_equivalence`` -- that is where
completeness (every job seen exactly once) is asserted.
"""

from datetime import UTC, datetime

import pytest

from taskq._ids import new_job_id
from taskq.backend._cursor import (
    JobOrdering,
    SortColumn,
    decode_batch_cursor,
    decode_cursor,
    decode_job_cursor,
    encode_cursor,
    encode_job_cursor,
    ordering_for,
)
from taskq.backend._protocol import JobSortField
from tests.test_backend_protocol import _make_job_row

_AT = datetime(2025, 6, 1, 12, 30, 45, 123456, tzinfo=UTC)

_ORDER_BYS: tuple[JobSortField | None, ...] = (None, *JobSortField)


@pytest.mark.parametrize("order_by", _ORDER_BYS)
def test_cursor_round_trips_to_the_columns_real_types(
    order_by: JobSortField | None,
) -> None:
    """Decoding must yield the columns' own Python types, never the text.

    asyncpg infers each placeholder's type from its ``::`` cast and
    refuses a ``str`` bound to ``timestamptz``/``uuid``/``int`` -- the
    ``DataError`` that 500'd every admin job-list page turn before
    2569da5.  Extending the cursor to the other orderings must not
    reintroduce it for them.
    """
    row = _make_job_row(
        id=new_job_id(), priority=7, created_at=_AT, scheduled_at=_AT, finished_at=_AT
    )
    ordering = ordering_for(order_by)

    values = decode_job_cursor(encode_job_cursor(row, order_by), order_by)

    assert values == ordering.values(row)
    assert not any(isinstance(v, str) for v in values), values


@pytest.mark.parametrize("order_by", _ORDER_BYS)
def test_naive_timestamp_cursor_fields_are_read_as_utc(
    order_by: JobSortField | None,
) -> None:
    """An ISO cursor without an offset denotes UTC, not the database
    session's local zone; otherwise asyncpg shifts the keyset seam."""
    row = _make_job_row(
        id=new_job_id(), priority=7, created_at=_AT, scheduled_at=_AT, finished_at=_AT
    )
    naive_cursor = encode_job_cursor(row, order_by).replace("+00:00", "")

    values = decode_job_cursor(naive_cursor, order_by)

    assert values == ordering_for(order_by).values(row)


def test_default_ordering_cursor_matches_the_loose_argument_encoder() -> None:
    """``encode_cursor`` and the default ordering must render one format.

    Two entry points produce the default cursor -- this one, and
    ``JobOrdering.encode`` from a row.  Pinning them together is what
    stops the ordering's own encoding from drifting away from the
    callers that still hold three loose values.
    """
    row = _make_job_row(id=new_job_id(), priority=3, scheduled_at=_AT)

    assert encode_job_cursor(row, None) == encode_cursor(row.priority, row.scheduled_at, row.id)


def test_finished_at_cursor_carries_a_null_seam() -> None:
    """``finished_at DESC NULLS last`` pages through unfinished rows too.

    The seam between two NULL rows is a cursor whose leading field has no
    value; it must survive the round trip as ``None`` rather than as the
    string ``"None"``, which would then be bound against a
    ``timestamptz`` placeholder.
    """
    row = _make_job_row(id=new_job_id(), finished_at=None)

    values = decode_job_cursor(
        encode_job_cursor(row, JobSortField.FINISHED_AT_DESC), JobSortField.FINISHED_AT_DESC
    )

    assert values == (None, row.id)


@pytest.mark.parametrize("order_by", _ORDER_BYS)
def test_malformed_cursor_is_rejected(order_by: JobSortField | None) -> None:
    with pytest.raises(ValueError, match=r"[Cc]ursor"):
        decode_job_cursor("not-a-cursor", order_by)


def test_a_cursor_is_only_meaningful_under_its_own_ordering() -> None:
    """Cursor shapes are per-ordering and are not interchangeable.

    ``(created_at, id)`` has one field fewer than the default's
    ``(priority, scheduled_at, id)``.  Reading one as the other must
    fail at the codec rather than silently page against the wrong
    columns.
    """
    row = _make_job_row(id=new_job_id(), created_at=_AT)
    cursor = encode_job_cursor(row, JobSortField.CREATED_AT_DESC)

    with pytest.raises(ValueError, match=r"[Cc]ursor"):
        decode_job_cursor(cursor, None)


@pytest.mark.parametrize(
    "overflow_ts",
    ["0001-01-01T00:00:00+05:30", "9999-12-31T23:59:59-05:00"],
    ids=["utc-underflow", "utc-overflow"],
)
def test_cursor_codecs_reject_utc_overflow_as_value_error(overflow_ts: str) -> None:
    """Offset-bearing timestamps that overflow UTC bounds translate to
    ``ValueError`` in both job and dead-letter codecs rather than surfacing an
    unhandled ``OverflowError`` during asyncpg parameter encoding."""
    from taskq.dlq import decode_dead_letter_cursor

    job_id = new_job_id()
    with pytest.raises(ValueError, match="UTC range"):
        decode_job_cursor(f"{overflow_ts}|{job_id}", JobSortField.CREATED_AT_DESC)
    with pytest.raises(ValueError, match="UTC range"):
        decode_dead_letter_cursor(f"{overflow_ts}|{job_id}")


def test_cursor_codecs_normalize_offset_timestamps_to_aware_utc() -> None:
    """Offset-bearing cursor timestamps normalize to aware UTC in both codecs."""
    from datetime import UTC, datetime

    from taskq.dlq import decode_dead_letter_cursor

    job_id = new_job_id()
    cursor = f"2026-06-01T17:30:00+05:30|{job_id}"
    expected = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)

    ts, parsed_id = decode_job_cursor(cursor, JobSortField.CREATED_AT_DESC)
    assert ts == expected
    assert isinstance(ts, datetime) and ts.tzinfo is UTC
    assert parsed_id == job_id

    dlq_ts, dlq_id = decode_dead_letter_cursor(cursor)
    assert dlq_ts == expected
    assert dlq_ts.tzinfo is UTC
    assert dlq_id == job_id


@pytest.mark.parametrize(
    "nul_ts",
    [
        "2026-01-01T00:00:00+00:00\x00",
        "2026-01-01T00:00:00Z\x00",
        "2026-01-01T00:00:00\x00+00:00",
        "2026-01-01\x0000:00:00+00:00",
    ],
    ids=["trailing-offset", "trailing-z", "before-offset", "separator"],
)
def test_cursor_codecs_reject_nul_byte_in_timestamp_as_value_error(nul_ts: str) -> None:
    """A NUL byte in a cursor timestamp fails as ``ValueError`` across job,
    batch, and dead-letter cursor codecs."""
    from taskq.dlq import decode_dead_letter_cursor

    job_id = new_job_id()
    with pytest.raises(ValueError):
        decode_job_cursor(f"{nul_ts}|{job_id}", JobSortField.CREATED_AT_DESC)
    with pytest.raises(ValueError):
        decode_cursor(f"0|{nul_ts}|{job_id}")
    with pytest.raises(ValueError):
        decode_batch_cursor(f"{nul_ts}|{job_id}")
    with pytest.raises(ValueError):
        decode_dead_letter_cursor(f"{nul_ts}|{job_id}")


@pytest.mark.parametrize(
    "raw_value",
    ["\x00", "a\x00b", "\x00leading", "trailing\x00"],
    ids=["bare-nul", "embedded-nul", "leading-nul", "trailing-nul"],
)
@pytest.mark.parametrize("nullable", [False, True], ids=["non-nullable", "nullable"])
def test_text_sort_column_rejects_nul_bytes(raw_value: str, nullable: bool) -> None:
    """Text cursor fields must reject NUL bytes with ValueError before binding.

    PostgreSQL text parameters reject U+0000 with SQLSTATE 22021; rejecting at
    ``SortColumn.parse`` keeps malformed cursors on the ``ValueError`` contract
    shared by the int, timestamp, and UUID kinds.
    """
    col = SortColumn("actor", "text", descending=False, nullable=nullable)
    with pytest.raises(ValueError, match="NUL"):
        col.parse(raw_value)

    ordering = JobOrdering((col, SortColumn("id", "uuid", descending=False)))
    with pytest.raises(ValueError, match="NUL"):
        ordering.decode(f"{raw_value}|{new_job_id()}")


def test_text_sort_column_accepts_valid_text_and_respects_nullability() -> None:
    """Valid text cursor values pass through unchanged; empty obeys nullability."""
    non_nullable = SortColumn("actor", "text", descending=False, nullable=False)
    nullable = SortColumn("actor", "text", descending=False, nullable=True)

    assert non_nullable.parse("send_email") == "send_email"
    assert non_nullable.parse("café:tenant") == "café:tenant"
    assert nullable.parse("send_email") == "send_email"
    assert nullable.parse("") is None
    with pytest.raises(ValueError, match="empty cursor field"):
        non_nullable.parse("")

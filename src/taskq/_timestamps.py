"""Shared ISO-8601 timestamp parsing with aware-UTC normalization.

Cursor parsers (including :mod:`taskq.backend._cursor`, :mod:`taskq.dlq`,
:mod:`taskq.inspection`, and :mod:`taskq.workflows.review`) and admin filter
parsers (:mod:`taskq.web.admin._constants`) all bind parsed timestamps to
asyncpg ``timestamptz`` parameters. Normalizing to aware UTC here converts
offset-induced range overflow (such as ``0001-01-01T00:00:00+05:30`` or
``9999-12-31T23:59:59-05:00``) into ``ValueError`` before the value reaches
asyncpg's encoder, which would otherwise raise an unhandled ``OverflowError``.
"""

from datetime import UTC, datetime

__all__ = ["parse_iso_utc"]


def parse_iso_utc(text: str, *, require_offset: bool = False) -> datetime:
    """Parse an ISO-8601 timestamp string and normalize it to aware UTC.

    Raises :class:`ValueError` on malformed input (including embedded NUL
    bytes, which ``datetime.fromisoformat`` silently accepts in several
    positions), a missing UTC offset when *require_offset* is ``True``, or
    an offset conversion that overflows Python's :class:`datetime` range.
    """
    if "\x00" in text:
        raise ValueError(f"Invalid timestamp (must not contain NUL bytes): {text!r}")
    try:
        parsed = datetime.fromisoformat(text)
        if parsed.utcoffset() is None:
            if require_offset:
                raise ValueError(f"Invalid timestamp (an offset is required): {text!r}")
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    except OverflowError as exc:
        raise ValueError(f"Timestamp out of UTC range: {text!r}") from exc

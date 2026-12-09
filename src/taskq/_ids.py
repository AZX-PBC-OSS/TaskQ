"""UUID and base62 generation helpers for TaskQ.

Uses UUIDv7 (time-ordered) so job and worker IDs are monotonically
increasing, which improves B-tree locality for PostgreSQL index inserts
and makes IDs naturally sortable by creation time.

Also provides :func:`new_base62` for short identifiers where a full UUID
is overkill.  Three precision modes are available:

- ``"random"``, pure random, no timestamp.  Good for test bucket names
  and other labels where sortability doesn't matter.
- ``"second"``, timestamp with second precision + random suffix.
  IDs generated in different seconds sort correctly; within the same
  second, order is arbitrary but IDs are still unique.
- ``"millisecond"``, timestamp with millisecond precision + random suffix.
  Finer-grained sortability at the cost of more timestamp characters.

:func:`canonical_job_id` is the inverse direction: it accepts a stored or
supplied value only in the canonical UUID text form TaskQ writes, so callers
that must agree about a job id (the root-lineage parser and the descendant
read) share one parse instead of each inventing an acceptance rule.
"""

from __future__ import annotations

import os
import time as _time
from enum import Enum
from uuid import UUID

import uuid_utils

from taskq.backend._protocol import JobId

__all__ = ["canonical_job_id", "new_base62", "new_job_id", "new_uuid"]

_BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_BASE62_LEN = len(_BASE62)

_TS_CHARS_SECOND = 6
_TS_CHARS_MILLISECOND = 8
_MIN_LEN_SECOND = _TS_CHARS_SECOND + 1
_MIN_LEN_MILLISECOND = _TS_CHARS_MILLISECOND + 1
_MIN_LEN_RANDOM = 1


class _Precision(Enum):
    RANDOM = "random"
    SECOND = "second"
    MILLISECOND = "millisecond"


def _encode_int(value: int, width: int) -> str:
    out: list[str] = []
    for _ in range(width):
        out.append(_BASE62[value % _BASE62_LEN])
        value //= _BASE62_LEN
    if value:
        raise ValueError(f"value {value} does not fit in {width} base62 characters")
    return "".join(reversed(out))


_MODULO_HEADROOM_BYTES = 8
"""Surplus random bytes drawn before the modulo reduction.

Reducing a b-bit random integer modulo ``62**count`` favours the low
residues whenever ``2**b`` is not a multiple of the modulus; with the
integer sized to the modulus alone the headroom is 0-7 bits, and at the
default length the leading character comes out of the low half of the
alphabet half again as often as it should. Eight extra bytes put the
range at least ``2**64`` times the modulus, so the bias is below
``2**-64``, one ``os.urandom`` call as before, and no retry loop.
"""


def _random_base62(count: int) -> str:
    n = _BASE62_LEN**count
    width = (n.bit_length() + 7) // 8 + _MODULO_HEADROOM_BYTES
    rand = int.from_bytes(os.urandom(width), "big") % n
    return _encode_int(rand, count)


def new_base62(
    length: int = 8,
    *,
    precision: str = "random",
    _now: float | None = None,
) -> str:
    """Return a base62 identifier of *length* characters.

    Three *precision* modes control the timestamp prefix:

    ``"random"``
        Pure random, no timestamp.  Minimum length 1.
        Good for test bucket names and labels.

    ``"second"``
        Leading chars encode the current Unix timestamp at second
        precision; remaining chars are random.  IDs from different
        seconds sort correctly (same B-tree locality benefit as UUIDv7).
        Minimum length 7 (6 timestamp + 1 random).

    ``"millisecond"``
        Same as ``"second"`` but with millisecond timestamp precision.
        Minimum length 9 (8 timestamp + 1 random).

    :param length: total character count (must be >= minimum for *precision*).
    :param precision: ``"random"``, ``"second"``, or ``"millisecond"``.
    :param _now: override the current time as a Unix timestamp (seconds).
        For testing only; production callers should omit this parameter.
    :raises ValueError: if *length* is below the minimum for *precision*.
    """
    prec = _Precision(precision)

    if prec is _Precision.RANDOM:
        if length < _MIN_LEN_RANDOM:
            raise ValueError(
                f"length must be >= {_MIN_LEN_RANDOM} for random precision, got {length}"
            )
        return _random_base62(length)

    now = _now if _now is not None else _time.time()

    if prec is _Precision.SECOND:
        ts_chars = _TS_CHARS_SECOND
        ts_val = int(now)
        min_len = _MIN_LEN_SECOND
    else:
        ts_chars = _TS_CHARS_MILLISECOND
        ts_val = int(now * 1000)
        min_len = _MIN_LEN_MILLISECOND

    if length < min_len:
        raise ValueError(f"length must be >= {min_len} for {precision} precision, got {length}")

    rand_chars = length - ts_chars
    return _encode_int(ts_val, ts_chars) + _random_base62(rand_chars)


def new_uuid() -> UUID:
    """Return a new UUIDv7 as a stdlib :class:`~uuid.UUID`."""
    return UUID(bytes=uuid_utils.uuid7().bytes)  # noqa: TID251  # Why: the single generation seam the UUIDv7 invariant is enforced at.


def new_job_id() -> JobId:
    """Return a new UUIDv7 wrapped as a :data:`JobId`."""
    return JobId(new_uuid())


def canonical_job_id(value: object) -> JobId | None:
    """Return *value* as a :data:`JobId` only when it is canonical UUID text.

    Canonical is the lowercase, hyphenated 36-character RFC 4122 rendering
    ``str(uuid)`` produces: the only form TaskQ writes, because every stamp is
    ``str(job_id)``. A UUID-parseable rendering such as uppercase, hyphenless,
    or braced is *not* canonical and yields ``None``.

    The distinction is a contract, not a formality. The root-lineage liveness
    read compares the stored marker as text - ``(metadata->>'root_job_id') =
    $1`` against ``str(root_id)`` - so a non-canonical legacy marker can never
    match it. Accepting such a marker as lineage would make the running job's
    parser and the descendant read disagree about the same row, and the stream
    could close while a descendant is still publishing into its tree; both
    sides therefore apply this one rule.
    """
    if not isinstance(value, str) or len(value) != 36:
        return None
    try:
        parsed = UUID(value)
    except ValueError:
        return None
    return JobId(parsed) if str(parsed) == value else None

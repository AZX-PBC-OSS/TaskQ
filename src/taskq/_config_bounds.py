"""Shared validation for numeric and duration configuration bounds.

Configuration surfaces across the package accept operator-authored values that
later drive arithmetic: token capacities, refill rates, window sizes, slot
counts, lease durations, client poll timeouts, and progress SSE limits. They
share three hazards that bare relational comparisons miss:

* ``bool`` is an ``int`` subclass, so ``True`` silently becomes one token,
  one slot, or a one-second lease;
* ``nan`` compares false against everything (``nan < 1`` is false, so a window
  limit of ``nan`` admits forever) and ``inf`` defeats every bound;
* an ``int`` past the float range raises ``OverflowError`` from ``float()``,
  leaking a crash where the caller contract promises a ``ValueError``.

Rejecting them in one stdlib-only module keeps every configuration surface on
one contract without importing any higher-level package, and gives each
rejection a field-specific message. The helpers return the normalised value so
each caller can store the representation its contract requires.
"""

import math
from datetime import timedelta

__all__ = [
    "require_finite_float",
    "require_non_negative_float",
    "require_positive_duration",
    "require_positive_float",
    "require_positive_int",
    "require_positive_timedelta",
]


def require_finite_float(value: object, *, field: str) -> float:
    """Return *value* as a finite ``float``, or raise a field-specific ``ValueError``.

    Rejects ``bool`` before the numeric check (``bool`` is an ``int``
    subclass), every non-numeric type, non-finite floats, and integers past
    the float range.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a number, got {type(value).__name__}")
    try:
        number = float(value)
    except OverflowError as exc:
        raise ValueError(f"{field} must be finite, got an int past the float range") from exc
    if not math.isfinite(number):
        raise ValueError(f"{field} must be finite, got {value!r}")
    return number


def require_positive_float(value: object, *, field: str) -> float:
    """Return *value* as a finite ``float > 0``, or raise ``ValueError``."""
    number = require_finite_float(value, field=field)
    if number <= 0.0:
        raise ValueError(f"{field} must be > 0, got {value}")
    return number


def require_non_negative_float(value: object, *, field: str) -> float:
    """Return *value* as a finite ``float >= 0``, or raise ``ValueError``."""
    number = require_finite_float(value, field=field)
    if number < 0.0:
        raise ValueError(f"{field} must be >= 0, got {value}")
    return number


def require_positive_int(value: object, *, field: str) -> int:
    """Return *value* as an ``int >= 1``, or raise ``ValueError``.

    Strictly integral: a float (even a whole one like ``1.0``) is rejected
    rather than coerced, so a window limit or slot count is never
    fractionally or silently reinterpreted. ``bool``, ``nan``, ``inf``, and
    integers past the backends' float range are rejected for the same reason.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an integer >= 1, got {value!r}")
    if value < 1:
        raise ValueError(f"{field} must be >= 1, got {value}")
    try:
        float(value)
    except OverflowError as exc:
        raise ValueError(
            f"{field} must be an integer >= 1, got an int past the float range"
        ) from exc
    return value


def require_positive_timedelta(value: object, *, field: str) -> timedelta:
    """Return *value* as a ``timedelta > 0``, or raise ``ValueError``."""
    if not isinstance(value, timedelta):
        raise ValueError(f"{field} must be a timedelta > 0, got {value!r}")
    if value <= timedelta(0):
        raise ValueError(f"{field} must be > timedelta(0), got {value!r}")
    return value


def require_positive_duration(value: object, *, field: str) -> timedelta:
    """Return *value* as a positive ``timedelta``, accepting seconds as a number.

    ``timedelta`` is returned unchanged; an ``int``/``float`` is interpreted
    as seconds. Rejects ``bool``, non-numeric values, non-finite numbers,
    integers past the float range, non-positive values, magnitudes a
    ``timedelta`` cannot hold (``1e308`` seconds), and positive seconds that
    round to a zero-length ``timedelta``.
    """
    if isinstance(value, timedelta):
        if value <= timedelta(0):
            raise ValueError(f"{field} must be > 0, got {value!r}")
        return value
    seconds = require_finite_float(value, field=field)
    if seconds <= 0.0:
        raise ValueError(f"{field} must be > 0, got {value}")
    try:
        duration = timedelta(seconds=seconds)
    except OverflowError as exc:
        raise ValueError(f"{field} must be a duration a timedelta can hold, got {value!r}") from exc
    if duration <= timedelta(0):
        raise ValueError(f"{field} must be > 0, got {value}")
    return duration

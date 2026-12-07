"""Negative tests for TokenBucket constructor validation.

A bucket whose capacity or refill rate cannot drive the admission arithmetic
must fail at construction with a field-specific ``ValueError``. A ``bool``
would silently become zero or one token, ``nan``/``inf`` defeat every later
comparison, and an int past the float range used to escape as a bare
``OverflowError``.
"""

from datetime import timedelta

import pytest

from taskq.ratelimit import TokenBucket


@pytest.mark.parametrize(
    "capacity",
    [float("nan"), float("inf"), float("-inf"), True, False, "10", None, 10**400],
    ids=[
        "nan",
        "inf",
        "-inf",
        "bool-true",
        "bool-false",
        "str",
        "none",
        "int-past-float-range",
    ],
)
def test_capacity_must_be_a_finite_number(capacity: object) -> None:
    """A non-numeric, non-finite, bool, or overflowing capacity is rejected."""
    with pytest.raises(ValueError, match="capacity must be"):
        TokenBucket(name="b", capacity=capacity, refill_per_second=10, backend="memory")  # type: ignore[arg-type]  # Why: hostile runtime values are the guard's subject.


@pytest.mark.parametrize(
    ("capacity", "message"),
    [(0, "capacity must be > 0, got 0"), (-1, "capacity must be > 0, got -1")],
)
def test_capacity_out_of_range_names_the_offending_value(capacity: int, message: str) -> None:
    """A non-positive capacity keeps its value-specific message."""
    with pytest.raises(ValueError, match=message):
        TokenBucket(name="b", capacity=capacity, refill_per_second=10, backend="memory")


@pytest.mark.parametrize(
    "refill_per_second",
    [float("nan"), float("inf"), float("-inf"), True, False, "0.5", None, 10**400],
    ids=[
        "nan",
        "inf",
        "-inf",
        "bool-true",
        "bool-false",
        "str",
        "none",
        "int-past-float-range",
    ],
)
def test_refill_per_second_must_be_a_finite_number(refill_per_second: object) -> None:
    """A non-numeric, non-finite, bool, or overflowing refill rate is rejected."""
    with pytest.raises(ValueError, match="refill_per_second must be"):
        TokenBucket(name="b", capacity=100, refill_per_second=refill_per_second, backend="memory")  # type: ignore[arg-type]  # Why: hostile runtime values are the guard's subject.


def test_refill_negative_raises_value_error() -> None:
    """refill_per_second=-0.01 is rejected with its value in the message."""
    with pytest.raises(ValueError, match=r"refill_per_second must be >= 0, got -0.01"):
        TokenBucket(name="b", capacity=100, refill_per_second=-0.01, backend="memory")


def test_refill_zero_no_error_ttl_86400() -> None:
    """refill_per_second=0 is valid; ttl defaults to 86400s."""
    tb = TokenBucket(name="fixed", capacity=50, refill_per_second=0, backend="memory")
    assert tb.ttl == timedelta(seconds=86400)


@pytest.mark.parametrize(
    "ttl",
    [
        timedelta(0),
        timedelta(seconds=-1),
        timedelta(milliseconds=500),
        timedelta(milliseconds=1500),
        True,
        False,
        60,
        60.0,
        "60s",
    ],
    ids=[
        "zero-timedelta",
        "negative-timedelta",
        "sub-second",
        "fractional-second",
        "bool-true",
        "bool-false",
        "int-seconds",
        "float-seconds",
        "str",
    ],
)
def test_explicit_ttl_must_be_a_positive_timedelta(ttl: object) -> None:
    """Explicit ``ttl=`` must be a positive ``timedelta`` rather than clamping
    zero/negative values to a 1 s Redis key lifetime or crashing later."""
    with pytest.raises(ValueError, match="ttl"):
        TokenBucket(
            name="b",
            capacity=10,
            refill_per_second=1.0,
            backend="memory",
            ttl=ttl,  # type: ignore[arg-type]  # Why: invalid runtime values are the guard's subject.
        )


def test_explicit_ttl_accepts_whole_seconds_at_the_one_second_boundary() -> None:
    """``ttl=timedelta(seconds=1)`` is the accepted minimum: whole seconds
    match Redis ``EXPIRE`` exactly, so nothing is clamped or truncated."""
    tb = TokenBucket(
        name="b",
        capacity=10,
        refill_per_second=1.0,
        backend="memory",
        ttl=timedelta(seconds=1),
    )
    assert tb.ttl == timedelta(seconds=1)

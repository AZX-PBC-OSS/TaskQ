"""The human-duration module's presentation contracts, pinned.

Three operator surfaces render elapsed time; the unit cascade lives once
in :mod:`taskq._humantime` and each surface's output shape is a pinned
contract (the admin pages' parity tests and the CLI's table format
assert exact strings against them).  These tests pin both layers:

* each formatter's EXACT output strings — a change to a surface's
  rendering is a visible-contract change and must edit a pin here, not
  silently rewrite the shared split;
* the admin constants' status sets are DERIVED from the state machine,
  not hand-copied — the drift the derivation removes (the admin pages'
  filters tracking a new status without a second literal) is the point,
  so the pin asserts identity with the statemachine's frozensets, and the
  literal sets below pin the vocabulary those consumers were built for;
* the TimescaleDB report's own whole-unit formatter shares the same split,
  so its boundary shapes are pinned here beside it.

Negative inputs are pinned as they render, not "improved": both formatters
floor through ``divmod``, so ``humanize_age(-90000)`` reads ``23h0m`` and
``humanize_wait(-5)`` floors at the ``<1s`` sentinel. An operator surface
receives a server-computed age, so a negative one is a clock-skew artifact;
these pins keep a refactor from silently changing that shape either way.
"""

from datetime import timedelta

import pytest

from taskq._humantime import humanize_age, humanize_wait, split_seconds
from taskq.backend._protocol import JOB_STATUS_VALUES
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.timescale import _format_interval  # pyright: ignore[reportPrivateUsage]  # Why: the report's formatter is module-private; its output shape is the contract pinned here.


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (None, None),
        (0, "<1s"),
        (0.4, "<1s"),
        (0.5, "<1s"),  # banker's: round(0.5) → 0, under the <1s floor
        (0.9, "1s"),  # rounds first: 0.9 → 1s, the <1s floor is post-round
        (1, "1s"),
        (45, "45s"),
        (59, "59s"),
        (59.5, "1m"),  # banker's: round(59.5) → 60, the minute boundary
        (60, "1m"),
        (60.5, "1m"),  # banker's rounds the even way: 60.5 → 60
        (61, "1m"),
        (799, "13m"),
        (3600, "1h"),
        (3661, "1h 1m"),
        (86399, "23h 59m"),
        (86400, "1d"),
        (90000, "1d 1h"),
        (90061, "1d 1h"),
        (172800, "2d"),
        (-5, "<1s"),  # negative floors at the same <1s sentinel
    ],
)
def test_humanize_wait_pinned(seconds: float | None, expected: str | None) -> None:
    """The dashboard's wait columns render exactly these strings."""
    assert humanize_wait(seconds) == expected


def test_nan_is_rejected_by_both_formatters() -> None:
    """NaN is a caller bug, not a renderable duration: ``round``/``int`` raise.

    Both formatters must fail loudly on NaN rather than render a plausible
    string for a value no server-computed age or wait can legitimately be.
    """
    nan = float("nan")
    with pytest.raises(ValueError):
        humanize_wait(nan)
    with pytest.raises(ValueError):
        humanize_age(nan)


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (0, "0s"),
        (-5, "23h59m"),  # floors through divmod, not a clamped zero
        (0.5, "0s"),  # truncates: the CLI column never rounds up
        (45, "45s"),
        (59, "59s"),
        (59.5, "59s"),
        (60, "1m0s"),
        (61, "1m1s"),
        (330, "5m30s"),
        (3600, "1h0m"),
        (12900, "3h35m"),
        (86399, "23h59m"),
        (86400, "1d0h"),
        (90000, "1d1h"),
        (90061, "1d1h"),
        (194400, "2d6h"),
        (-90000, "23h0m"),
    ],
)
def test_humanize_age_pinned(seconds: float, expected: str) -> None:
    """The CLI depth table's age column renders exactly these strings."""
    assert humanize_age(seconds) == expected


@pytest.mark.parametrize(
    ("total", "expected"),
    [
        (0, (0, 0, 0, 0)),
        (61, (0, 0, 1, 1)),
        (3600, (0, 1, 0, 0)),
        (86399, (0, 23, 59, 59)),
        (86400, (1, 0, 0, 0)),
        (90061, (1, 1, 1, 1)),
        (194400, (2, 6, 0, 0)),
    ],
)
def test_split_seconds_cascade(total: int, expected: tuple[int, int, int, int]) -> None:
    """The one split every formatter composes: days/hours/minutes/seconds."""
    assert split_seconds(total) == expected


@pytest.mark.parametrize(
    ("td", "expected"),
    [
        (timedelta(0), "0 seconds"),
        (timedelta(seconds=1), "1 seconds"),
        (timedelta(seconds=59), "59 seconds"),
        (timedelta(minutes=90), "5400 seconds"),
        (timedelta(hours=25), "1 hours"),
        (timedelta(days=1), "1 days"),
        (timedelta(days=7), "7 days"),
        (timedelta(days=30), "30 days"),
        (timedelta(days=30, seconds=1), "2592001 seconds"),
        (timedelta(seconds=-90), "-90 seconds"),
    ],
)
def test_format_interval_pinned(td: timedelta, expected: str) -> None:
    """The TimescaleDB report's whole-unit shape over the shared split.

    A whole day/hour renders as pluralised units (naively so: ``1 days``);
    anything with a remainder falls back to raw seconds rather than mixing
    units. Pinned exactly — these strings are what the deploy report and the
    retention-policy listing print.
    """
    assert _format_interval(td) == expected


def test_admin_status_sets_derive_from_the_state_machine() -> None:
    """The admin constants' status closed sets ARE the statemachine's.

    The pre-derivation shape hand-copied both string sets here; the pin
    asserts object identity so a future literal re-introduced next to
    this module's import fails loudly instead of drifting silently.
    """
    from taskq.web.admin import _constants

    assert _constants._TERMINAL_STATUSES is TERMINAL_STATUSES
    assert _constants._ACTIVE_STATUSES is ACTIVE_STATUSES
    assert _constants._ALL_STATUSES == TERMINAL_STATUSES | ACTIVE_STATUSES


def test_status_sets_are_the_job_status_vocabulary() -> None:
    """The closed sets spell out the job-status vocabulary, disjointly.

    A status added to the state machine changes these literals, so the red
    forces the admin consumers' filters (built for this vocabulary) to be
    reconsidered in the same change instead of silently widening a page.
    """
    assert {"succeeded", "failed", "cancelled", "crashed", "abandoned"} == TERMINAL_STATUSES
    assert {"pending", "scheduled", "running"} == ACTIVE_STATUSES
    assert TERMINAL_STATUSES.isdisjoint(ACTIVE_STATUSES)
    assert frozenset(JOB_STATUS_VALUES) == TERMINAL_STATUSES | ACTIVE_STATUSES
    for status in ("succeeded", "failed", "cancelled", "crashed", "abandoned"):
        assert status in TERMINAL_STATUSES
        assert status not in ACTIVE_STATUSES
    for status in ("pending", "scheduled", "running"):
        assert status in ACTIVE_STATUSES
        assert status not in TERMINAL_STATUSES

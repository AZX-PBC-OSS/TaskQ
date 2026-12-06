"""``make_rate_limit_aware_classifier``: the rate-limit built-in's claim
kind is configurable.

The adoption blocker this fixes: ``rate_limit_aware_classifier`` returned
``RetryOverride(kind="indefinite")`` UNCONDITIONALLY on a claimed 429, so
a consumer whose actors are ``transient`` with no ``time_budget`` (a
six-job media feed) met a sustained 429 storm with indefinite
retries and no deadline — the haunt the §5 danger block documents — and
could not say "429 → BOUNDED retry" without hand-rolling a classifier.
The factory makes the claim a construction-time knob:

* ``claim_kind="indefinite"`` (default) — the built-in, unchanged;
* ``claim_kind="transient"`` — ``RetryOverride(kind="transient",
  delay=hint)``: ``max_attempts`` stays the stopper, the hint sets when;
* ``claim_kind=None`` — the classifier never claims (identity for
  composition).

The parsing, the garbage rules, and the bounds are SHARED across modes
(never forked). This file pins: the red/green storm shape, every
mode's exact override shape, the identity of the built-in with the
factory at defaults, the verbatim-delay invariant, and the parser's
finite-hint grammar (huge-but-finite clamps to the operator's ceiling —
it is not garbage; decimal fractions are honored; the rest of the
grammar deliberately stays closed).
"""

import email.utils
import itertools
from datetime import UTC, datetime, timedelta
from typing import Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from taskq._ids import new_job_id
from taskq.backend._protocol import EnqueueArgs
from taskq.constants import MIN_DEFERRAL_INTERVAL
from taskq.exceptions import ReservationUnavailable
from taskq.retry import (
    Fail,
    JobRetryState,
    Retry,
    RetryClassifier,
    RetryClassifierHook,
    RetryKind,
    RetryOverride,
    RetryPolicy,
    compose_retry_classifiers,
    decide_after_failure,
    make_rate_limit_aware_classifier,
    rate_limit_aware_classifier,
)
from taskq.testing.actor import EmptyPayload, StubActorConfig
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

_NOW = datetime(2026, 1, 1, tzinfo=UTC)

#: The fix under test, at the bounded mode.
_BOUNDED = make_rate_limit_aware_classifier(claim_kind="transient")

#: The factory at defaults — the identity-pin twin of the built-in.
_FACTORY_DEFAULT = make_rate_limit_aware_classifier()


class _Response:
    def __init__(self, status_code: int, headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        self.headers = headers if headers is not None else {}


class _HttpxStyleError(Exception):
    """The httpx.HTTPStatusError / requests.HTTPError shape."""

    def __init__(self, status_code: int, headers: dict[str, str] | None = None) -> None:
        self.response = _Response(status_code, headers)
        super().__init__(f"HTTP {status_code}")


class _AiohttpStyleError(Exception):
    """The aiohttp.ClientResponseError shape: bare ``.headers`` + ``.status``."""

    def __init__(self, status: int, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self.headers = headers if headers is not None else {}
        super().__init__(f"HTTP {status}")


class _NamedRateLimitError(Exception):
    """The openai/anthropic SDK shape: the class NAME is the signal."""

    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self.headers = headers if headers is not None else {}
        super().__init__("rate limited")


def _with_retry_after(value: str) -> _HttpxStyleError:
    return _HttpxStyleError(429, {"Retry-After": value})


def _http_date(offset: timedelta, *, base: datetime = _NOW) -> str:
    return email.utils.format_datetime(base + offset, usegmt=True)


def _job_state(*, attempt: int = 1, max_attempts: int = 3) -> JobRetryState:
    return JobRetryState(
        attempt=attempt,
        max_attempts=max_attempts,
        retry_kind="transient",
        schedule_to_close=None,
        start_to_close=None,
    )


def _storm_policy() -> RetryPolicy:
    """The storm shape: a transient policy, no ``time_budget`` (a
    transient actor's budget is dropped at enqueue anyway) — the config
    the rev lane was disqualified on."""
    return RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)


# ── the red/green: the storm, bounded at last ───────────────────────


def test_red_builtin_cannot_bound_the_storm() -> None:
    """RED (the adoption blocker, the haunt pin's shape replayed as a
    storm walk): the storm shape — a transient policy, no
    time_budget, the BUILT-IN — meets a sustained 429 storm and the
    decision ladder never terminates. The built-in cannot express
    '429 → bounded'; every attempt retries, past max_attempts forever."""
    actor = StubActorConfig(
        retry=_storm_policy(),
        retry_classifier=rate_limit_aware_classifier,
    )
    storm = _HttpxStyleError(429)

    for attempt in range(1, 40):
        decision = decide_after_failure(actor, storm, _job_state(attempt=attempt, max_attempts=3))
        assert isinstance(decision, Retry), (
            f"attempt {attempt}: the built-in's indefinite claim keeps the "
            "storm alive — the haunt, exactly as documented"
        )


def test_green_transient_mode_terminates_with_hint_honored() -> None:
    """GREEN: the same storm through the factory's transient mode
    terminates at max_attempts, and every retry along the way carries the
    server's hint end-to-end (jitter=0.0: the hint's own number, subject
    to the documented bounds — the 24 h default ceiling above it, the
    MIN_DEFERRAL_INTERVAL floor below it)."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=_BOUNDED)
    storm = _with_retry_after("90")

    for attempt in (1, 2):
        decision = decide_after_failure(actor, storm, _job_state(attempt=attempt, max_attempts=3))
        assert isinstance(decision, Retry), f"attempt {attempt} must retry"
        assert decision.retry_delay == timedelta(seconds=90), "the hint's delay honored end-to-end"

    decision = decide_after_failure(actor, storm, _job_state(attempt=3, max_attempts=3))
    assert isinstance(decision, Fail), "max_attempts is the stopper in transient mode"


def test_green_transient_mode_terminates_along_the_curve_fallback() -> None:
    """GREEN, hintless variant: a 429 with no Retry-After header gets the
    kind-only override (the declared curve computes *when* — 5 s base,
    jitter=0) and max_attempts still stops the storm."""
    policy = RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=5), jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=_BOUNDED)
    storm = _HttpxStyleError(429)

    decision = decide_after_failure(actor, storm, _job_state(attempt=1, max_attempts=3))
    assert isinstance(decision, Retry)
    assert decision.retry_delay == timedelta(seconds=5)

    decision = decide_after_failure(actor, storm, _job_state(attempt=3, max_attempts=3))
    assert isinstance(decision, Fail)


# ── mode pins: each claim_kind's exact override shape ──────────────


@pytest.mark.parametrize(
    ("classifier", "kind"),
    [
        (rate_limit_aware_classifier, "indefinite"),
        (_BOUNDED, "transient"),
    ],
    ids=["builtin-indefinite", "factory-transient"],
)
class TestModeOverrideShapes:
    """The exact override shape per mode — kind plus delay presence — so
    reverting the factory's wiring turns these red. Every hint here is
    seconds-form, so no clock injection is needed (the date form is
    pinned in test_retry_after_header_sniffing.py; the parse is shared,
    not forked)."""

    def test_hint_parsed_to_delay(self, classifier: RetryClassifierHook, kind: RetryKind) -> None:
        result = classifier(_with_retry_after("90"), 1)
        assert result == RetryOverride(kind=kind, delay=timedelta(seconds=90))

    def test_hint_seconds_and_x_form(
        self, classifier: RetryClassifierHook, kind: RetryKind
    ) -> None:
        result = classifier(_HttpxStyleError(429, {"X-Retry-After": "45"}), 1)
        assert result == RetryOverride(kind=kind, delay=timedelta(seconds=45))

    def test_no_header_kind_only(self, classifier: RetryClassifierHook, kind: RetryKind) -> None:
        result = classifier(_HttpxStyleError(429), 1)
        assert result == RetryOverride(kind=kind)
        assert result is not None and result.delay is None

    def test_library_rate_limit_signal(
        self, classifier: RetryClassifierHook, kind: RetryKind
    ) -> None:
        exc = ReservationUnavailable("partner-api", timedelta(seconds=30), source="rate_limit")
        result = classifier(exc, 1)
        assert result == RetryOverride(kind=kind)

    def test_reservation_signal_not_recognized(
        self, classifier: RetryClassifierHook, kind: RetryKind
    ) -> None:
        exc = ReservationUnavailable("pool", timedelta(seconds=30), source="reservation")
        assert classifier(exc, 1) is None

    def test_garbage_hint_degrades_the_delay_never_the_kind(
        self, classifier: RetryClassifierHook, kind: RetryKind
    ) -> None:
        """The garbage rules are IDENTICAL across modes (the parsing is
        shared, not forked): zero / negative-shape / unparsable degrade
        to the kind-only override — the curve fallback."""
        for value in ("0", "0.0", "-30", "", "soon", "12 34"):
            result = classifier(_with_retry_after(value), 1)
            assert result == RetryOverride(kind=kind), f"{value!r} must curve-fallback"

    def test_unrecognized_signals_return_none(
        self, classifier: RetryClassifierHook, kind: RetryKind
    ) -> None:
        assert classifier(_HttpxStyleError(500), 1) is None
        assert classifier(_HttpxStyleError(404), 1) is None
        assert classifier(RuntimeError("x"), 1) is None


def test_mode_none_never_claims() -> None:
    """``claim_kind=None``: the identity for composition — the classifier
    returns None for every input, recognized signals included."""
    identity = make_rate_limit_aware_classifier(claim_kind=None)
    recognized = [
        _with_retry_after("90"),
        _with_retry_after("0"),
        _HttpxStyleError(429),
        ReservationUnavailable("partner-api", timedelta(seconds=30), source="rate_limit"),
        _NamedRateLimitError(),
    ]
    for exc in recognized:
        for attempt in (1, 50):
            assert identity(exc, attempt) is None, "the None mode must never claim"


@pytest.mark.parametrize("bad", ["bounded", "INDEFINITE", "transient ", 429, object()])
def test_fail_loud_on_garbage_claim_kind(bad: object) -> None:
    """A claim kind outside the three modes raises at CONSTRUCTION —
    fail loud at build time, never a silently-misclaiming classifier at
    override time."""
    with pytest.raises(ValueError, match="claim_kind"):
        make_rate_limit_aware_classifier(bad)  # type: ignore[arg-type]  # Why: the test feeds deliberately off-contract values to pin the fail-loud validation


# ── the identity pin: the built-in is the factory at defaults ──────


_IDENTITY_BATTERY: list[BaseException] = [
    _HttpxStyleError(429),
    _with_retry_after("120"),
    _with_retry_after("0"),
    _with_retry_after("0.5"),
    _with_retry_after("-30"),
    _with_retry_after(""),
    _with_retry_after("soon"),
    _with_retry_after("86400"),
    _with_retry_after("100000"),
    _with_retry_after("1" + "0" * 20),
    _HttpxStyleError(429, {"X-Retry-After": "45"}),
    _AiohttpStyleError(429, {"Retry-After": "90"}),
    _NamedRateLimitError(),
    _NamedRateLimitError({"Retry-After": "15"}),
    _HttpxStyleError(500),
    _HttpxStyleError(404),
    RuntimeError("no signal at all"),
    ReservationUnavailable("partner-api", timedelta(seconds=30), source="rate_limit"),
    ReservationUnavailable("pool", timedelta(seconds=30), source="reservation"),
]
# (The battery is seconds-form only: the HTTP-date parse reads the clock,
# and the identity pin runs both classifiers against the same inputs
# without injection. The date form's identity is structural — the two
# share one parse — and its behavior is pinned in
# test_retry_after_header_sniffing.py.)


def test_identity_builtin_equals_factory_at_defaults() -> None:
    """IDENTITY PIN: the module-level built-in and the factory at
    defaults produce IDENTICAL decisions over the whole recognized-signal
    surface — the built-in is exactly ``make_rate_limit_aware_classifier()``,
    so zero behavior changed and every existing pin carries over."""
    for exc in _IDENTITY_BATTERY:
        for attempt in (1, 7, 999):
            built = rate_limit_aware_classifier(exc, attempt)
            factory = _FACTORY_DEFAULT(exc, attempt)
            assert built == factory, f"{exc!r} at attempt {attempt}"


@settings(max_examples=100)
@given(attempt=st.integers(min_value=1, max_value=2**20))
def test_identity_builtin_equals_factory_at_defaults_any_attempt(attempt: int) -> None:
    """The identity holds at any attempt number (the classifier never
    reads it — but the pin keeps a signature drift honest)."""
    exc = _with_retry_after("90")
    assert rate_limit_aware_classifier(exc, attempt) == _FACTORY_DEFAULT(exc, attempt)


def test_factory_hooks_compose() -> None:
    """A factory-built classifier is a hook like any other: it composes,
    first-override-wins, and the None-mode instance contributes nothing."""
    from taskq.retry import compose_retry_classifiers

    composed = compose_retry_classifiers(_BOUNDED, make_rate_limit_aware_classifier(None))
    result = composed(_with_retry_after("90"), 1)

    assert result == RetryOverride(kind="transient", delay=timedelta(seconds=90))
    assert composed(_HttpxStyleError(500), 1) is None


# ── the verbatim-delay invariant (transient mode) ──────────────────


def test_verbatim_hint_at_classifier_level() -> None:
    """The override delay IS the hint — the classifier hands the server's
    number through untouched (90 s in, 90 s out)."""
    result = _BOUNDED(_with_retry_after("90"), 1)

    assert result == RetryOverride(kind="transient", delay=timedelta(seconds=90))


def test_verbatim_hint_end_to_end() -> None:
    """End-to-end through the decision ladder (jitter=0.0 policy): the
    retry lands exactly on the hint — the documented ceiling (the 24 h
    default, far above) and floor (MIN_DEFERRAL_INTERVAL, far below) do
    not touch a human-scale hint."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=_BOUNDED)

    decision = decide_after_failure(
        actor, _with_retry_after("90"), _job_state(attempt=1, max_attempts=3)
    )

    assert isinstance(decision, Retry)
    assert decision.retry_delay == timedelta(seconds=90)


def test_verbatim_hint_clamped_by_max_retry_backoff_end_to_end() -> None:
    """The ceiling is the operator's knob and it bounds the transient
    mode's hint exactly as it bounds the built-in's: hint 90 s against
    ``max_retry_backoff=60 s`` → Retry(60 s)."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=_BOUNDED)

    decision = decide_after_failure(
        actor,
        _with_retry_after("90"),
        _job_state(attempt=1, max_attempts=3),
        max_retry_backoff=timedelta(seconds=60),
    )

    assert isinstance(decision, Retry)
    assert decision.retry_delay == timedelta(seconds=60)


# ── parser alignment 1: huge-but-finite hints clamp, not fall back ─


def test_huge_but_finite_hint_is_honored_verbatim_at_classifier_level() -> None:
    """A finite hint beyond the old one-day parse cap is a DELAY, not
    garbage: 100000 s (~27.8 h) flows through verbatim. Bounding it is
    the operator's ``max_retry_backoff`` ceiling's job — the ceiling is
    the knob that exists to express exactly this, so a hard-coded parse
    cap would steal the clamp from the only place an operator can tune
    it. (The old behavior treated the hint as garbage and curve-fell-
    back — red before the fix.)"""
    result = rate_limit_aware_classifier(_with_retry_after("100000"), 1, now=_NOW)

    assert result == RetryOverride(kind="indefinite", delay=timedelta(seconds=100000))


def test_huge_hint_saturates_never_overflows() -> None:
    """A '1e20'-class hint (beyond timedelta's representable range)
    saturates at the documented parse-level bound instead of crashing a
    classifier with OverflowError — the saturation is not a semantic
    cap, it only keeps the parse crash-free."""
    huge = "1" + "0" * 20

    result = rate_limit_aware_classifier(_with_retry_after(huge), 1, now=_NOW)

    assert result is not None
    assert result.delay == timedelta.max


def test_huge_hint_clamps_to_max_retry_backoff_end_to_end() -> None:
    """END-TO-END PIN: ``max_retry_backoff=120 s`` + a '1e20'-class hint →
    the decision is Retry(EXACTLY 120 s) — the ceiling clamping an
    oversized hint, not the curve fallback the old parse produced."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=rate_limit_aware_classifier)

    decision = decide_after_failure(
        actor,
        _with_retry_after("1" + "0" * 20),
        _job_state(attempt=1, max_attempts=3),
        max_retry_backoff=timedelta(seconds=120),
    )

    assert isinstance(decision, Retry)
    assert decision.retry_delay == timedelta(seconds=120), (
        "an oversized-but-finite hint clamps to the operator's ceiling; "
        "curve fallback (the old behavior) would land on the 5 s base"
    )


def test_http_date_beyond_ceiling_clamps_end_to_end() -> None:
    """The HTTP-date twin: a date hint beyond the ceiling parses to its
    delay verbatim (classifier level) and CLAMPS to the ceiling on the
    decision path — the date form and the seconds form share one rule."""
    ten_days_out = _http_date(timedelta(days=10))

    classifier_level = rate_limit_aware_classifier(_with_retry_after(ten_days_out), 1, now=_NOW)
    assert classifier_level == RetryOverride(kind="indefinite", delay=timedelta(days=10))

    # End-to-end: the classifier's default clock reads now(); a date ten
    # days out from the real clock parses to ~ten days and clamps.
    real_soon = email.utils.format_datetime(datetime.now(UTC) + timedelta(days=10), usegmt=True)
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=rate_limit_aware_classifier)

    decision = decide_after_failure(
        actor,
        _with_retry_after(real_soon),
        _job_state(attempt=1, max_attempts=3),
        max_retry_backoff=timedelta(seconds=120),
    )

    assert isinstance(decision, Retry)
    assert decision.retry_delay == timedelta(seconds=120)


# ── parser alignment 2: the decimal-fraction grammar ───────────────


def test_sub_second_decimal_hint_accepted() -> None:
    """``"0.5"`` is a valid seconds-fraction: the parse honors 0.5 s
    (red before the fix — int() curve-fell-back on it)."""
    result = rate_limit_aware_classifier(_with_retry_after("0.5"), 1, now=_NOW)

    assert result == RetryOverride(kind="indefinite", delay=timedelta(seconds=0.5))


def test_decimal_fraction_end_to_end_floored_at_min_deferral() -> None:
    """The 0.5 s hint end-to-end: the decision floor
    (MIN_DEFERRAL_INTERVAL = 1 s) is the monopolisation bound — the
    sub-second hint cannot degenerate the failure cycle into a
    no-period loop."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=rate_limit_aware_classifier)

    decision = decide_after_failure(actor, _with_retry_after("0.5"), _job_state())

    assert isinstance(decision, Retry)
    assert decision.retry_delay == timedelta(seconds=1)


@pytest.mark.parametrize("value", ["30.5", "1.25", "00.5", "08"])
def test_decimal_fraction_grammar_honored(value: str) -> None:
    """The fraction part of the grammar: digits, an optional dot, more
    digits — the parsed value is the delay. Leading zeros are ordinary
    digits (``"08"`` is 8 s; there is no octal history in a
    ``1*DIGIT`` grammar)."""
    result = rate_limit_aware_classifier(_with_retry_after(value), 1, now=_NOW)

    assert result is not None
    assert result.delay == timedelta(seconds=float(value))


def test_edge_whitespace_is_stripped_then_honored() -> None:
    """Leading/trailing whitespace is the HTTP framing's to strip, not the
    grammar's: ``.strip()`` runs before the match, so ``"  120"`` and
    ``"120 "`` (spaces, tabs, NBSP — anything ``str.strip`` trims) honor
    120 s. Embedded whitespace (``"12 34"``) stays garbage — the pinned
    distinction: strip is an edge trim, never an embedded-token license."""
    for value in ("  120", "120 ", "\t120\n", " 120 ", "\u00a0120\u00a0"):
        result = rate_limit_aware_classifier(_with_retry_after(value), 1, now=_NOW)

        assert result is not None, f"{value!r} must classify"
        assert result.delay == timedelta(seconds=120), f"{value!r}: edge whitespace stripped"


@pytest.mark.parametrize(
    "value", ["\uff11\uff12\uff13", "一二三", "12\x00", "\x00", "1\n2", "1.2.3"]
)
def test_non_ascii_nul_and_internal_newline_forms_are_garbage(value: str) -> None:
    """Beyond the §١٢٣ pin: fullwidth digits, CJK numerals, embedded NUL,
    an internal newline, and a double dot are all outside the closed
    grammar — curve fallback, never a bogus delay, never a crash (the
    seconds pattern admits ASCII ``[0-9]`` and one dot only; the NUL
    forms also fail the HTTP-date parse and fall through)."""
    result = rate_limit_aware_classifier(_with_retry_after(value), 1, now=_NOW)

    assert result == RetryOverride(kind="indefinite")
    assert result is not None and result.delay is None


@pytest.mark.parametrize(
    "value", ["1,5", "1e3", "+30", "-30", "1_000", "١٢٣", "12 34", "NaN", "soon", "0x10"]
)
def test_grammar_limits_are_garbage_and_fall_back_to_the_curve(value: str) -> None:
    """The grammar stays deliberately closed — a comma decimal, scientific
    notation, signs, underscore separators, non-ASCII digits, embedded
    whitespace, hex — every non-grammar value degrades to the kind-only
    override (the curve fallback), never to a bogus delay and never to a
    crash.

    RED ON BASE for ``"+30"``, ``"1_000"``, and ``"١٢٣"``: the pre-#659
    ``int()`` parse silently honored those (30 s / 1000 s / 123 s —
    ``int()`` takes a leading sign, underscore separators, and non-ASCII
    decimal digits). None is an RFC 9110 delta-seconds form (``1*DIGIT``,
    ASCII), so the closed grammar is a deliberate TIGHTENING of exactly
    those accidents, not a preservation — this pin exists so the
    tightening is a reviewed decision, never an unnoticed drift."""
    result = rate_limit_aware_classifier(_with_retry_after(value), 1, now=_NOW)

    assert result == RetryOverride(kind="indefinite")
    assert result is not None and result.delay is None


def test_zero_hint_keeps_the_curve_fallback_rule() -> None:
    """The zero rule is unchanged by both parser alignments: a parsed
    zero is garbage (the monopolisation hazard the decision floor exists
    to prevent), so it curve-falls-back — while the DECISION path's
    explicit-zero floor (an override carrying delay=timedelta(0) is
    honored as 'as fast as the deferral floor allows') remains the
    decision path's rule, untouched by the parse."""
    result = rate_limit_aware_classifier(_with_retry_after("0"), 1, now=_NOW)

    assert result == RetryOverride(kind="indefinite")
    assert result is not None and result.delay is None


# ── hardening: the hook-return guard sees through model_construct ──
#
# The seams (decide_after_failure, compose_retry_classifiers) guard a
# broken hook's return with isinstance(override, RetryOverride) — but a
# RetryOverride built through ``model_construct`` bypasses pydantic
# validation while passing that isinstance. Two hostile shapes reached
# the decision path before this hardening:
#
# * a non-timedelta ``delay`` raised AttributeError/TypeError inside
#   ``RetryClassifier._retry_decision``'s ceiling arithmetic — out of
#   ``decide_after_failure``, whose contract is that a broken hook is
#   logged and skipped, never propagated (the dispatch loop's failure
#   path died);
# * an off-vocabulary ``kind`` fell through the decision ladder's kind
#   comparisons into its final branch — silently governed as
#   ``indefinite``, the haunt class — instead of the declared policy.
#
# A validated construction can never produce either shape (the model's
# own validators enforce both fields), so the guard only rejects the
# bypass; honest overrides pass unchanged, subclasses included.


def test_model_construct_garbage_delay_never_escapes_the_adapter() -> None:
    """A hook returning a ``model_construct``'d RetryOverride with a
    non-timedelta delay is logged and skipped — the declared policy
    governs — and the exception never escapes ``decide_after_failure``."""
    from unittest.mock import Mock

    for bad_delay in ("not-a-timedelta", Mock(), 90.0, object()):
        bogus = RetryOverride.model_construct(kind="transient", delay=bad_delay)
        actor = StubActorConfig(retry=_storm_policy(), retry_classifier=lambda e, a, _b=bogus: _b)

        decision = decide_after_failure(actor, Exception("x"), _job_state())

        assert isinstance(decision, Retry), f"delay={bad_delay!r}: the policy must govern"
        assert decision.retry_delay == timedelta(seconds=5), (
            "the curve fallback (transient, attempt 1, base 5 s, jitter 0)"
        )


def test_model_construct_garbage_kind_never_resolves_to_indefinite() -> None:
    """A hook returning a ``model_construct``'d RetryOverride whose kind is
    outside the RetryKind vocabulary is skipped: the declared policy
    governs (transient at max_attempts → Fail), never the decision
    ladder's final branch silently resolving garbage as ``indefinite`` —
    the haunt."""
    bogus = RetryOverride.model_construct(kind=42, delay=None)
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=lambda e, a: bogus)

    decision = decide_after_failure(actor, Exception("x"), _job_state(attempt=3, max_attempts=3))

    assert isinstance(decision, Fail), "an off-vocabulary kind must not govern as indefinite"


@pytest.mark.parametrize(
    "garbage_kind", [42, "nonsense", "INDEFINITE", ["transient"], None.__class__]
)
def test_model_construct_garbage_kinds_all_fall_back(garbage_kind: object) -> None:
    """The kind half of the shape guard across the hostile spectrum —
    including an unhashable kind (a list), which a naive frozenset
    membership test would have crashed on with TypeError."""
    bogus = RetryOverride.model_construct(kind=garbage_kind, delay=None)  # type: ignore[arg-type]  # Why: the test feeds deliberately off-contract values to pin the fail-closed guard
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=lambda e, a: bogus)

    decision = decide_after_failure(actor, Exception("x"), _job_state(attempt=3, max_attempts=3))

    assert isinstance(decision, Fail)


def test_compose_skips_a_model_construct_garbage_override_and_falls_through() -> None:
    """The composer's return contract is a RUNTIME-usable override: a
    validation-bypassed one is logged and skipped, and the next
    classifier in the composition still gets its say."""
    from taskq.retry import compose_retry_classifiers

    bogus = RetryOverride.model_construct(kind="transient", delay="nope")
    composed = compose_retry_classifiers(lambda e, a: bogus, _BOUNDED)

    result = composed(_with_retry_after("90"), 1)

    assert result == RetryOverride(kind="transient", delay=timedelta(seconds=90)), (
        "the healthy classifier after the broken one must decide"
    )


def test_the_shape_guard_never_rejects_an_honest_override() -> None:
    """The guard's false-positive freedom: every shape a VALIDATED
    RetryOverride can carry passes the seams untouched — kind set/delay
    None, delay set/kind None, the timedelta.max saturation, the
    explicit-zero floor, and a timedelta subclass (a hook's hand-rolled
    delta type)."""

    class MyDelta(timedelta):
        pass

    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    cases: list[RetryOverride] = [
        RetryOverride(kind="transient"),
        RetryOverride(kind=None, delay=timedelta(0)),
        RetryOverride(kind="transient", delay=timedelta.max),
        RetryOverride(kind="non_retryable"),
        RetryOverride.model_construct(kind="transient", delay=MyDelta(seconds=90)),
    ]
    for override in cases:
        actor = StubActorConfig(retry=policy, retry_classifier=lambda e, a, _o=override: _o)
        decision = decide_after_failure(actor, Exception("x"), _job_state())
        if override.kind == "non_retryable":
            assert isinstance(decision, Fail)
        elif override.delay is not None and override.delay > timedelta(0):
            expected = min(override.delay, timedelta(days=1))  # default max_retry_backoff
            assert isinstance(decision, Retry) and decision.retry_delay == max(
                expected, MIN_DEFERRAL_INTERVAL
            )
        else:
            # kind=transient, no delay (or the explicit zero, floored):
            # the curve (5 s base, jitter 0) or the floor governs.
            assert isinstance(decision, Retry)
            assert decision.retry_delay >= MIN_DEFERRAL_INTERVAL
        # (The timedelta.max case asserts the ceiling clamp: min(24 h, 24 h) —
        # no overflow in the min/comparison arithmetic.)


# ── property: the parse can never crash, only degrade ──────────────


@settings(max_examples=300)
@given(
    value=st.one_of(
        st.integers(min_value=-(2**200), max_value=2**200).map(str),
        st.text(alphabet="0123456789 -:.GMUTWabcdefghiklmnoprstuy,", max_size=40),
    )
)
def test_property_any_header_value_never_crashes_and_stays_finite(value: str) -> None:
    """Property: for any header value, a claimed 429 always classifies,
    and the delay — when present — is a finite positive timedelta. No
    input can crash the classifier (the OverflowError saturation), and
    garbage degrades to delay=None, never to a bogus delay."""
    result = rate_limit_aware_classifier(_with_retry_after(value), 1, now=_NOW)

    assert result is not None, "a claimed 429 must always classify"
    assert result.kind == "indefinite"
    assert result.delay is None or (result.delay > timedelta(0) and result.delay <= timedelta.max)


# ── max_rate_limited_attempts: bounded ceiling on indefinite claims ──


@pytest.mark.parametrize(
    "bad_cap",
    [True, False, 0, -1, -100, 1.5, "3", object()],
    ids=["true", "false", "zero", "neg-one", "neg-hundred", "float", "str", "object"],
)
def test_max_rate_limited_attempts_rejects_invalid_values(bad_cap: object) -> None:
    """Construction rejects bool, non-int, zero, and negative attempt ceilings."""
    with pytest.raises(ValueError, match="max_rate_limited_attempts"):
        make_rate_limit_aware_classifier(
            max_rate_limited_attempts=bad_cap  # type: ignore[arg-type]  # Why: exercising runtime validation against off-contract types
        )


@pytest.mark.parametrize(
    "claim_kind",
    ["transient", None],
    ids=["transient-with-ceiling", "none-with-ceiling"],
)
def test_max_rate_limited_attempts_rejects_non_indefinite_claim_kind(
    claim_kind: Literal["transient"] | None,
) -> None:
    """A ceiling on indefinite overrides is contradictory with transient or None modes."""
    with pytest.raises(ValueError, match="max_rate_limited_attempts"):
        make_rate_limit_aware_classifier(claim_kind=claim_kind, max_rate_limited_attempts=5)


def test_max_rate_limited_attempts_is_keyword_only() -> None:
    """max_rate_limited_attempts must be passed by keyword so call sites stay explicit."""
    with pytest.raises(TypeError):
        make_rate_limit_aware_classifier("indefinite", 5)  # type: ignore[misc]  # Why: exercising keyword-only signature enforcement


def test_ceiling_hook_returns_indefinite_below_and_none_kind_at_or_past_ceiling() -> None:
    """1-based attempt boundary on the hook directly: attempts < N get
    kind='indefinite'; attempts >= N fall back to kind=None while preserving
    any parsed Retry-After delay."""
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=3)
    with_hint = _with_retry_after("45")
    without_hint = _HttpxStyleError(429)

    for attempt in (1, 2):
        assert capped(with_hint, attempt) == RetryOverride(
            kind="indefinite", delay=timedelta(seconds=45)
        )
        assert capped(without_hint, attempt) == RetryOverride(kind="indefinite")

    for attempt in (3, 4, 20):
        assert capped(with_hint, attempt) == RetryOverride(kind=None, delay=timedelta(seconds=45))
        assert capped(without_hint, attempt) == RetryOverride(kind=None)


def test_ceiling_applies_to_all_recognized_signals_and_ignores_others() -> None:
    """Every recognized rate-limit signal respects the ceiling, while
    unrecognized exceptions continue to return None at every attempt."""

    class RateLimitError(Exception):
        def __init__(self, headers: dict[str, str] | None = None) -> None:
            self.headers = headers if headers is not None else {}
            super().__init__("rate limited")

    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=2)
    sdk_exc = RateLimitError({"Retry-After": "15"})
    lib_exc = ReservationUnavailable("partner-api", timedelta(seconds=10), source="rate_limit")
    slot_exc = ReservationUnavailable("pool", timedelta(seconds=10), source="reservation")

    assert capped(sdk_exc, 1) == RetryOverride(kind="indefinite", delay=timedelta(seconds=15))
    assert capped(sdk_exc, 2) == RetryOverride(kind=None, delay=timedelta(seconds=15))
    assert capped(lib_exc, 1) == RetryOverride(kind="indefinite")
    assert capped(lib_exc, 2) == RetryOverride(kind=None)

    for attempt in (1, 2, 5):
        assert capped(slot_exc, attempt) is None
        assert capped(_HttpxStyleError(500), attempt) is None
        assert capped(_HttpxStyleError(404), attempt) is None
        assert capped(RuntimeError("boom"), attempt) is None


def test_ceiling_of_one_delegates_from_first_attempt_while_keeping_delay() -> None:
    """max_rate_limited_attempts=1 never promotes to indefinite; attempt 1
    already falls back to the static policy while preserving Retry-After."""
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=1)
    exc = _with_retry_after("30")

    assert capped(exc, 1) == RetryOverride(kind=None, delay=timedelta(seconds=30))

    policy_one = RetryPolicy(kind="transient", max_attempts=1, jitter=0.0)
    decision_one = RetryClassifier.classify(policy_one, (), exc, attempt=1, override=capped(exc, 1))
    assert isinstance(decision_one, Fail)

    policy_three = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    decision_three = RetryClassifier.classify(
        policy_three, (), exc, attempt=1, override=capped(exc, 1)
    )
    assert isinstance(decision_three, Retry)
    assert decision_three.retry_delay == timedelta(seconds=30)


def test_ceiling_terminates_sustained_rate_limit_storm_at_exact_attempt_count() -> None:
    """End-to-end through RetryClassifier and decide_after_failure: a transient
    actor with max_attempts=3 and max_rate_limited_attempts=5 retries through
    attempts 1..4 (past max_attempts=3) honoring Retry-After and fails on attempt 5."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=5)
    actor = StubActorConfig(retry=policy, retry_classifier=capped)
    storm = _with_retry_after("60")

    for attempt in range(1, 5):
        override = capped(storm, attempt)
        direct = RetryClassifier.classify(policy, (), storm, attempt=attempt, override=override)
        adapted = decide_after_failure(actor, storm, _job_state(attempt=attempt, max_attempts=3))
        assert direct == Retry(retry_delay=timedelta(seconds=60))
        assert adapted == Retry(retry_delay=timedelta(seconds=60))

    override_at_cap = capped(storm, 5)
    direct_final = RetryClassifier.classify(policy, (), storm, attempt=5, override=override_at_cap)
    adapted_final = decide_after_failure(actor, storm, _job_state(attempt=5, max_attempts=3))
    assert isinstance(direct_final, Fail)
    assert isinstance(adapted_final, Fail)


def test_ceiling_below_static_max_attempts_still_honors_retry_after_on_fallback() -> None:
    """When attempt >= max_rate_limited_attempts but attempt < policy.max_attempts,
    the static transient policy continues retrying and STILL honors Retry-After."""
    policy = RetryPolicy(kind="transient", max_attempts=5, base=timedelta(seconds=5), jitter=0.0)
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=2)
    actor = StubActorConfig(retry=policy, retry_classifier=capped)
    exc = _with_retry_after("75")

    # Attempt 1 is under the indefinite ceiling; attempts 2..4 fall back to
    # static transient policy (kind=None) while retaining the 75s delay override.
    for attempt in (1, 2, 3, 4):
        decision = decide_after_failure(actor, exc, _job_state(attempt=attempt, max_attempts=5))
        assert decision == Retry(retry_delay=timedelta(seconds=75))

    final = decide_after_failure(actor, exc, _job_state(attempt=5, max_attempts=5))
    assert isinstance(final, Fail)


def test_ceiling_with_non_retryable_static_policy_fails_at_ceiling() -> None:
    """On a non_retryable actor, attempts under the ceiling retry via indefinite,
    and the attempt at the ceiling falls back to kind=None -> Fail."""
    policy = RetryPolicy(kind="non_retryable", max_attempts=1, jitter=0.0)
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=3)
    actor = StubActorConfig(retry=policy, retry_classifier=capped)
    exc = _with_retry_after("20")

    def state(attempt: int) -> JobRetryState:
        return JobRetryState(
            attempt=attempt,
            max_attempts=1,
            retry_kind="non_retryable",
            schedule_to_close=None,
            start_to_close=None,
        )

    assert decide_after_failure(actor, exc, state(1)) == Retry(retry_delay=timedelta(seconds=20))
    assert decide_after_failure(actor, exc, state(2)) == Retry(retry_delay=timedelta(seconds=20))
    assert isinstance(decide_after_failure(actor, exc, state(3)), Fail)


def test_default_none_ceiling_preserves_unbounded_indefinite_behavior() -> None:
    """max_rate_limited_attempts=None (the default) stays indefinite at any attempt."""
    uncapped = make_rate_limit_aware_classifier(max_rate_limited_attempts=None)
    exc = _with_retry_after("30")

    for attempt in (1, 10, 1000):
        assert uncapped(exc, attempt) == RetryOverride(
            kind="indefinite", delay=timedelta(seconds=30)
        )


def test_capped_classifier_short_circuits_downstream_unbounded_classifier() -> None:
    """At/past the ceiling the capped classifier still returns a RetryOverride
    (with kind=None), preventing a later unbounded classifier in a composition
    from re-promoting the 429 to indefinite."""
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=2)
    composed = compose_retry_classifiers(capped, rate_limit_aware_classifier)
    exc = _with_retry_after("30")

    assert composed(exc, 1) == RetryOverride(kind="indefinite", delay=timedelta(seconds=30))
    assert composed(exc, 2) == RetryOverride(kind=None, delay=timedelta(seconds=30))
    assert composed(_HttpxStyleError(429), 2) == RetryOverride(kind=None)


def test_huge_retry_after_at_and_below_ceiling_clamps_without_overflow() -> None:
    """Huge finite Retry-After values saturate safely both below and at/past the
    attempt ceiling, and clamping works even when max_retry_backoff is timedelta.max."""
    capped = make_rate_limit_aware_classifier(max_rate_limited_attempts=2)
    policy = RetryPolicy(kind="transient", max_attempts=4, jitter=0.0)
    actor = StubActorConfig(retry=policy, retry_classifier=capped)

    for raw in ("1" + "0" * 20, "9" * 400):
        exc = _with_retry_after(raw)
        assert capped(exc, 1) == RetryOverride(kind="indefinite", delay=timedelta.max)
        assert capped(exc, 2) == RetryOverride(kind=None, delay=timedelta.max)

        clamped_normal = decide_after_failure(
            actor,
            exc,
            _job_state(attempt=2, max_attempts=4),
            max_retry_backoff=timedelta(seconds=120),
        )
        assert clamped_normal == Retry(retry_delay=timedelta(seconds=120))

        clamped_max = decide_after_failure(
            actor,
            exc,
            _job_state(attempt=2, max_attempts=4),
            max_retry_backoff=timedelta.max,
        )
        assert clamped_max == Retry(retry_delay=timedelta.max)


async def test_ceiling_worker_lifecycle_executes_exact_attempts_and_fails() -> None:
    """Full worker retry lifecycle through InMemoryBackend + FakeClock: a transient
    actor (max_attempts=3) with max_rate_limited_attempts=5 executes exactly 5
    attempts spaced by the advertised Retry-After delay and terminates as failed."""
    clock = FakeClock(start=_NOW)
    backend = InMemoryBackend(clock=clock)
    observed_attempts: list[datetime] = []

    def always_rate_limited(payload: object, ctx: object) -> None:
        observed_attempts.append(clock.now())
        raise _with_retry_after("30")

    backend.register_stub(
        "throttled",
        always_rate_limited,
        payload_type=EmptyPayload,
        retry=RetryPolicy(kind="transient", max_attempts=3, base=timedelta(seconds=5), jitter=0.0),
        retry_classifier=make_rate_limit_aware_classifier(max_rate_limited_attempts=5),
    )

    job_id = new_job_id()
    await backend.enqueue(
        EnqueueArgs(
            id=job_id,
            actor="throttled",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=clock.now(),
        )
    )

    await backend.run_until_drained()

    final_row = await backend.get(job_id)
    assert final_row is not None
    assert final_row.status == "failed"
    assert final_row.attempt == 5
    assert len(observed_attempts) == 5
    for prev, curr in itertools.pairwise(observed_attempts):
        assert curr - prev == timedelta(seconds=30)

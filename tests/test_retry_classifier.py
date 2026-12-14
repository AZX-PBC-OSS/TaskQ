"""Unit tests for RetryClassifier.classify (no PG required).

The classifier decides retry-kind and backoff only - it is not a deadline
arbiter.  ``schedule_to_close`` is arbitrated by the SQL guard in
``mark_failed_or_retry`` (single arbiter, the backend's clock); the
deadline-outcome pins live in tests/test_clock_domain_isolation.py and the
state-transition suites.
"""

import inspect
from datetime import timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from taskq.exceptions import (
    PayloadValidationError,
    RateLimitBucketKindConflictError,
    RateLimitCostError,
    RateLimitCostExceededError,
)
from taskq.retry import Fail, Retry, RetryClassifier, RetryPolicy, compute_backoff

# ── non_retryable_exceptions tuple match ──────────────────────────


def test_non_retryable_exceptions_tuple_match() -> None:
    """non_retryable_exceptions=(ValueError,), policy=transient, exception=ValueError → Fail."""
    policy = RetryPolicy(kind="transient", max_attempts=5, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(ValueError,),
        exception=ValueError("test"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False
    assert decision.error_class == "ValueError"


# ── PayloadValidationError always non-retryable ───────────────────


def test_payload_validation_error_always_non_retryable() -> None:
    """PayloadValidationError with empty non_retryable_exceptions and transient policy → Fail."""
    policy = RetryPolicy(kind="transient", max_attempts=5, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=PayloadValidationError("bad payload"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False
    assert decision.error_class == "PayloadValidationError"


# ── kind='non_retryable' policy path ──────────────────────────────


def test_non_retryable_policy_path() -> None:
    """policy.kind='non_retryable', empty non_retryable_exceptions, RuntimeError → Fail."""
    policy = RetryPolicy(kind="non_retryable", jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("oops"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False


# ── transient under budget ─────────────────────────────────────────


def test_transient_under_budget() -> None:
    """transient, max_attempts=3, attempt=1 → Retry with a positive delay."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=1,
    )
    assert isinstance(decision, Retry)
    assert decision.retry_delay > timedelta(0)


# ── transient exhausted ────────────────────────────────────────────


def test_transient_exhausted() -> None:
    """transient, max_attempts=3, attempt=3 → Fail(retryable=False)."""
    policy = RetryPolicy(kind="transient", max_attempts=3, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=3,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False


# ── max_attempts=1 edge case (single-attempt actors) ─────────────────────


def test_max_attempts_one_immediate_fail() -> None:
    """max_attempts=1: attempt=1 is already at the limit → Fail immediately (no retries)."""
    policy = RetryPolicy(kind="transient", max_attempts=1, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("once"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False


# ── the deadline is not a classifier input ────────────────────────


def test_deadline_is_not_a_classifier_input() -> None:
    """C2: classify takes no ``schedule_to_close`` and no ``now`` parameter -
    a Python-side deadline pre-check computed from the worker's clock
    disagrees with the SQL guard under app↔DB skew and kills jobs early
    (or rubber-stamps them).  The structural pin keeps the arbiter from
    silently returning: re-adding either input must be a conscious,
    reviewed change.  The deadline-outcome behavior is pinned against the
    SQL in tests/test_clock_domain_isolation.py
    (test_retry_deadline_arbitrated_server_side)."""
    params = inspect.signature(RetryClassifier.classify).parameters
    assert "schedule_to_close" not in params
    assert "now" not in params


# ── indefinite tier ignores max_attempts and deadlines ───────────


def test_indefinite_future_deadline_retry() -> None:
    """indefinite, attempt=1 → Retry(retry_delay=backoff) - the deadline is
    the SQL guard's business, not the classifier's."""
    policy = RetryPolicy(kind="indefinite", time_budget=timedelta(hours=4), jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=1,
    )
    assert isinstance(decision, Retry)
    assert decision.retry_delay > timedelta(0)


def test_indefinite_ignores_max_attempts() -> None:
    """indefinite, attempt=1000, max_attempts=3 → Retry(...) - max_attempts ignored."""
    policy = RetryPolicy(
        kind="indefinite",
        max_attempts=3,
        time_budget=timedelta(hours=4),
        jitter=0.0,
    )
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=1000,
    )
    assert isinstance(decision, Retry)


# ── non_retryable_exceptions override indefinite ─────────────────


def test_indefinite_non_retryable_exceptions_override() -> None:
    """indefinite + non_retryable_exceptions=(ValueError,)
    raising ValueError → Fail immediately; error_class is 'ValueError'."""
    policy = RetryPolicy(kind="indefinite", time_budget=timedelta(hours=4))
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(ValueError,),
        exception=ValueError("test"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.error_class == "ValueError"
    assert decision.retryable is False


# ── indefinite backoff cap at high attempt counts ────────────────


def test_indefinite_backoff_capped() -> None:
    """indefinite, cap=timedelta(hours=1), attempt=100,
    max_retry_backoff=timedelta(hours=24) → Retry with capped backoff."""
    cap = timedelta(hours=1)
    policy = RetryPolicy(kind="indefinite", cap=cap)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=100,
        max_retry_backoff=timedelta(hours=24),
    )
    assert isinstance(decision, Retry)
    # The band is fitted under the cap (_capped_jitter_band): the upper
    # edge is clamped to the cap itself, so the drawn delay never exceeds
    # it. (The historical bound here, cap * (1 + jitter), was weaker than
    # the invariant - a regression leaking the band 20% past the cap
    # passed.)
    assert decision.retry_delay <= cap
    assert decision.retry_delay >= cap * (1 - policy.jitter)


# ── subclass of non_retryable matched ─────────────────────────────


def test_subclass_of_non_retryable_matched() -> None:
    """MyValueError(ValueError) with non_retryable_exceptions=(ValueError,) → Fail."""

    class MyValueError(ValueError):
        pass

    policy = RetryPolicy(kind="transient", max_attempts=5, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(ValueError,),
        exception=MyValueError("sub"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False


# ── Hypothesis property ───────────────────────────────────────────


@settings(max_examples=200)
@given(
    max_attempts=st.integers(min_value=1, max_value=10),
    attempt=st.integers(min_value=1, max_value=10),
)
def test_classify_transient_retry_vs_fail(max_attempts: int, attempt: int) -> None:
    """for any transient policy, classify returns Retry iff attempt < max_attempts, Fail iff attempt >= max_attempts."""
    policy = RetryPolicy(kind="transient", max_attempts=max_attempts, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=attempt,
    )
    if attempt < max_attempts:
        assert isinstance(decision, Retry)
    else:
        assert isinstance(decision, Fail)
        assert decision.retryable is False


# ── Hypothesis property - indefinite retry invariant ────────────


@settings(max_examples=200)
@given(attempt=st.integers(min_value=1, max_value=1000))
def test_indefinite_retry_invariant(attempt: int) -> None:
    """indefinite-retry invariant: for any attempt (max_attempts is ignored)
    the decision is Retry with exactly the computed backoff - the tier has
    no budget to exhaust and no deadline opinion (the SQL guard owns the
    deadline; one arbiter per predicate)."""
    policy = RetryPolicy(kind="indefinite", time_budget=timedelta(hours=4), jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=RuntimeError("fail"),
        attempt=attempt,
    )
    assert isinstance(decision, Retry), f"indefinite must always Retry, got {decision}"
    expected = compute_backoff(policy, attempt)
    assert decision.retry_delay == expected, (
        f"retry_delay mismatch: expected {expected}, got {decision.retry_delay}"
    )


# ── RateLimitCostError family always non-retryable ────────────────────


@pytest.mark.parametrize(
    "exception",
    [
        RateLimitCostError("cost_fn returned a non-finite value"),
        RateLimitCostExceededError(
            bucket_name="api-per-tenant:acme", requested=11.0, capacity=10.0
        ),
    ],
    ids=["invalid-cost", "cost-exceeds-capacity"],
)
def test_rate_limit_cost_errors_are_always_non_retryable(exception: BaseException) -> None:
    """A cost defect is a property of the job's payload, so a re-run
    reproduces it exactly and waiting never satisfies an over-capacity cost.
    Registered beside PayloadValidationError so no retry policy can retry it
    (which would burn attempts or wedge in a claim/deny loop)."""
    policy = RetryPolicy(kind="indefinite", max_attempts=5, jitter=0.0)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=exception,
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False
    assert decision.error_class == type(exception).__name__


@pytest.mark.parametrize(
    ("policy", "attempt"),
    [
        pytest.param(RetryPolicy(kind="transient", max_attempts=3, jitter=0.0), 1, id="transient"),
        pytest.param(
            RetryPolicy(kind="indefinite", time_budget=timedelta(hours=4), jitter=0.0),
            1000,
            id="indefinite",
        ),
    ],
)
def test_rate_limit_bucket_kind_conflict_is_always_non_retryable(
    policy: RetryPolicy,
    attempt: int,
) -> None:
    """A bucket-kind collision is permanent configuration drift: classify it as
    terminal failure under both transient and indefinite retry policies while
    preserving ``RuntimeError`` catch compatibility."""
    exc = RateLimitBucketKindConflictError(
        "shared-bucket",
        expected_kind="token_bucket",
        actual_kind="gcra",
    )
    assert isinstance(exc, RuntimeError)
    decision = RetryClassifier.classify(
        policy=policy,
        non_retryable_exceptions=(),
        exception=exc,
        attempt=attempt,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False
    assert decision.error_class == "RateLimitBucketKindConflictError"

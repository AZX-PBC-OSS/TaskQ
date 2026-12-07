"""The cron fire path enqueues on the actor's declared retry curve.

cron fires build their ``EnqueueArgs`` from the stored ``actor_config`` row
through the shared ``taskq._fire_policy.build_fire_enqueue_args``.
Before migration 01.00.18 the row carried only max_attempts and retry_kind,
so the curve scalars took the EnqueueArgs dataclass defaults on every
server-side fire: an actor declaring base=600s/fixed/jitter=0.0 was fired by
cron with base=5s/exponential/jitter=0.2 (measured: cron re-pend delay 5.2s
against the declared 600.0s). These pins hold the stored curve's resolution
into the shared builder's args, plus the NULL back-compat (rows predating the
migration keep the enqueue defaults).
"""

from dataclasses import fields as dc_fields
from datetime import timedelta
from typing import Any

from taskq._fire_policy import (
    _DEFAULT_RETRY_BACKOFF,
    _DEFAULT_RETRY_BASE,
    _DEFAULT_RETRY_CAP,
    _DEFAULT_RETRY_JITTER,
    ActorFireConfig,
    _fire_default_curve,
    _RetryCurve,
    build_fire_enqueue_args,
)
from taskq.backend._protocol import EnqueueArgs
from taskq.retry import RetryPolicy

_DECLARED = RetryPolicy(
    kind="transient",
    max_attempts=5,
    base=timedelta(seconds=600),
    cap=timedelta(seconds=7200),
    backoff="fixed",
    jitter=0.0,
)


def _stored_config(retry: RetryPolicy | None) -> ActorFireConfig:
    """One stored actor_config row: the declared curve, or the NULL columns
    of a row that predates migration 01.00.18."""
    return ActorFireConfig(
        queue="default",
        max_attempts=5,
        retry_kind="transient",
        retry_base=retry.base if retry else None,
        retry_cap=retry.cap if retry else None,
        retry_backoff=retry.backoff if retry else None,
        retry_jitter=retry.jitter if retry else None,
    )


def _fire(config: ActorFireConfig) -> EnqueueArgs:
    return build_fire_enqueue_args(
        actor="curve_actor",
        payload={},
        config=config,
        policy=None,
        scheduled_at=None,
        metadata={},
    )


def _enqueue_defaults() -> dict[str, Any]:
    return {f.name: f.default for f in dc_fields(EnqueueArgs)}


def test_the_stored_row_carries_the_declared_curve() -> None:
    """The fire's EnqueueArgs read the curve stored for the actor."""
    args = _fire(_stored_config(_DECLARED))

    assert args.retry_base == timedelta(seconds=600)
    assert args.retry_cap == timedelta(seconds=7200)
    assert args.retry_backoff == "fixed"
    assert args.retry_jitter == 0.0


def test_a_null_stored_curve_keeps_the_enqueue_defaults() -> None:
    """Rows predating migration 01.00.18 (NULL columns) keep the
    EnqueueArgs defaults: the back-compat contract."""
    args = _fire(_stored_config(None))
    defaults = _enqueue_defaults()

    assert args.retry_base == defaults["retry_base"]
    assert args.retry_cap == defaults["retry_cap"]
    assert args.retry_backoff == defaults["retry_backoff"]
    assert args.retry_jitter == defaults["retry_jitter"]


def test_a_zero_stored_curve_is_not_mistaken_for_null() -> None:
    """Only NULL selects the enqueue defaults. Zero intervals are valid on
    legacy or operator-corrected rows, and the retry writes floor their delays;
    replacing the stored values would silently change that contract."""
    args = _fire(
        ActorFireConfig(
            queue="default",
            max_attempts=5,
            retry_kind="transient",
            retry_base=timedelta(0),
            retry_cap=timedelta(0),
        )
    )

    assert args.retry_base == timedelta(0)
    assert args.retry_cap == timedelta(0)


def test_the_null_curve_fallback_matches_enqueue_defaults_exactly() -> None:
    """The NULL-curve constants must equal EnqueueArgs's own defaults: a
    default change there fails here instead of drifting the server-side fire
    paths silently.  The fallback arrives as the typed ``_RetryCurve``
    carrier, so the comparison is carrier-to-carrier and the drift check
    walks its attributes against EnqueueArgs's fields."""
    fallback = _fire_default_curve()
    defaults = _enqueue_defaults()

    assert fallback == _RetryCurve(
        base=_DEFAULT_RETRY_BASE,
        cap=_DEFAULT_RETRY_CAP,
        backoff=_DEFAULT_RETRY_BACKOFF,
        jitter=_DEFAULT_RETRY_JITTER,
    )
    for attr, key in (
        ("base", "retry_base"),
        ("cap", "retry_cap"),
        ("backoff", "retry_backoff"),
        ("jitter", "retry_jitter"),
    ):
        value = getattr(fallback, attr)
        assert value == defaults[key], (
            f"the NULL-curve fallback for {attr} drifted from EnqueueArgs's "
            f"default: {value!r} != {defaults[key]!r}"
        )

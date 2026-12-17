"""Operator-configured bounded-wait budgets for the Postgres admission path.

Every admission lock the PG paths take, the token bucket's and the GCRA
style's ``rate_limit_buckets`` row lock, the log style's per-bucket
advisory lock, waits for a bounded budget so contention surfaces as a
denial with a truthful retry hint instead of an indefinite block. The
pool checkout that precedes those locks is bounded too, so a saturated
pool surfaces as the same dependency failure instead of parking the
caller. This module holds the one place those budgets are read off the
settings object, so the acquire and refund arms of both limiter shapes
cannot drift onto different values.
"""

from typing import TYPE_CHECKING

from taskq.ratelimit._config_validation import require_finite_float, require_non_negative_float

if TYPE_CHECKING:
    from taskq.settings import WorkerSettings

__all__ = [
    "resolve_pool_checkout_timeout",
    "resolve_sliding_window_lock_timeout_ms",
    "resolve_token_bucket_lock_timeout_ms",
]


def resolve_pool_checkout_timeout(settings: "WorkerSettings | None") -> float | None:
    """The bound on one admission-path pool checkout.

    ``None`` means no settings object was supplied, so the checkout keeps
    asyncpg's unbounded wait. Every PG delegate resolves its settings
    through ``_require_pg`` before reaching a pool, so production always
    carries the operator's ``dispatcher_command_timeout`` here.
    """
    return settings.dispatcher_command_timeout if settings is not None else None


def _resolve(
    override: float | None,
    settings: "WorkerSettings | None",
    field: str,
    default: float,
) -> float:
    """Pick the budget an admission lock waits for.

    An explicit *override* wins so a caller can bound a single acquire
    more tightly than the deployment-wide knob. It must be a finite,
    non-negative number: a negative override would silently select the
    ``<= 0`` indefinite-wait branch, and a ``nan``/``inf`` override would
    defeat the ``> 0`` bound the caller asked for. Otherwise the
    operator's settings value governs, read without a fallback: the field
    is declared on WorkerSettings and that declaration is pinned by the
    settings contract tests, so a settings object lacking it is a wiring
    bug. The resulting AttributeError surfaces that bug at the acquire, a
    silent fallback to the shipped constant would ignore the operator's
    setting while looking like success. A settings value may be zero or
    negative (the ``lock_timeout`` GUC convention: no server-side bound),
    but must still be a finite number.
    """
    if override is not None:
        return require_non_negative_float(override, field=field)
    if settings is None:
        return default
    return require_finite_float(getattr(settings, field), field=field)


def resolve_token_bucket_lock_timeout_ms(
    override: float | None,
    settings: "WorkerSettings | None",
    default: float,
) -> float:
    """Budget for the token bucket's ``rate_limit_buckets`` row lock."""
    return _resolve(override, settings, "token_bucket_lock_timeout_ms", default)


def resolve_sliding_window_lock_timeout_ms(
    override: float | None,
    settings: "WorkerSettings | None",
    default: float,
) -> float:
    """Budget for the sliding window's advisory (log) or row (GCRA) lock."""
    return _resolve(override, settings, "sliding_window_lock_timeout_ms", default)

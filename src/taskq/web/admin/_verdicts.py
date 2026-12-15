"""The admin import path for the shared queue triage verdicts.

The implementation lives in driver-free :mod:`taskq._verdicts` because the CLI
needs the same rule without importing this optional-FastAPI package. Both admin
fleet views keep this stable local import path.
"""

from taskq._verdicts import (  # pyright: ignore[reportPrivateUsage]  # Why: the admin package and CLI deliberately share one driver-free verdict contract.
    OVER_CAPACITY,
    PAUSED,
    PROMOTION_STALL_AGE_S,
    PROMOTION_STALLED,
    UNSERVABLE,
    queue_verdicts,
)

__all__ = [
    "OVER_CAPACITY",
    "PAUSED",
    "PROMOTION_STALLED",
    "PROMOTION_STALL_AGE_S",
    "UNSERVABLE",
    "queue_verdicts",
]

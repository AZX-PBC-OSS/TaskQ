"""The bounded Redis connectivity probe shared by :class:`JobsClient` and
:class:`TaskQ`.

``ping_redis()`` is a readiness probe, not a command: it must return,
raise, or time out within its budget and must never close or replace the
client it probes (a caller-owned ``redis_client=`` is the caller's to
manage; a URL-managed one belongs to the owner's exit stack). It never
calls ``initialize()`` itself; on a lazily opened handle the driver's
first command may perform that deferred initialization. Both public
entry points delegate here so the ``timeout``
validation and the bounded execution live in exactly one place.
"""

import asyncio
import math
from typing import Any


def _validate_ping_timeout(timeout: object) -> None:
    """Reject ``timeout`` values that cannot bound a probe.

    ``bool`` is rejected even though it subclasses ``int`` (``True`` as a
    timeout is an accident, not a budget), as are non-numeric values,
    ``nan``/``inf``, and non-positive values. Only a finite, positive
    ``int``/``float`` supplies a real delay bound. Takes ``object``
    deliberately — this is the boundary that narrows whatever the caller
    actually passed.
    """
    bounds_a_probe = (
        not isinstance(timeout, bool)
        and isinstance(timeout, (int, float))
        and math.isfinite(timeout)
        and timeout > 0
    )
    if not bounds_a_probe:
        raise ValueError(f"timeout must be a finite, positive number of seconds, got {timeout!r}")


async def ping_redis_bounded(
    redis_client: Any | None,
    *,
    timeout: float,  # noqa: ASYNC109  # Why: the callers' public timeout contract; enforced with asyncio.timeout here
    source: str,
) -> bool:
    """Ping ``redis_client`` once, bounded by ``timeout`` seconds.

    Raises :class:`RuntimeError` (fail closed) when ``redis_client`` is
    ``None`` — an unconfigured probe must never report ``False``, which
    would conflate a PG-only deployment with a broker outage. On expiry
    the scheduler's :class:`TimeoutError` is re-raised naming the probe
    and its budget, chained from the original so the cause survives.
    Driver errors and :class:`asyncio.CancelledError` propagate
    unchanged; the client is left exactly as it was found.

    ``source`` names the public entry point the caller invoked (used in
    the timeout message), since the two clients raise this from their own
    names.
    """
    _validate_ping_timeout(timeout)
    if redis_client is None:
        raise RuntimeError("Redis is not configured on this client")
    timeout_scope = asyncio.timeout(timeout)
    try:
        async with timeout_scope:
            return bool(await redis_client.ping())
    except TimeoutError as exc:
        # Drivers can raise TimeoutError themselves; only translate this scope's own expiry.
        if not timeout_scope.expired():
            raise
        raise TimeoutError(f"{source}.ping_redis() timed out after {timeout}s") from exc

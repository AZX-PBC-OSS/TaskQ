"""Doubles for a progress flush checkout that never finishes on its own.

A stall is the one failure the checkout budget cannot express and the one the
background flush loop's whole-tick deadline exists to bound, so it gets its own
double. The saturated and budget-honouring pool shapes are shared with the
rate-limit suites and live in ``tests._ratelimit_pool_doubles``.
"""

import asyncio


class StallingCheckoutPool:
    """A pool whose checkout or flush statement stalls, recording each budget.

    ``stall="checkout"`` parks inside the checkout itself: a pool whose own
    timer cannot fire, which is exactly what the background flush loop's
    whole-tick deadline exists to bound, because nothing below it ends the
    wait. ``stall="statement"`` hands out a connection whose statement never
    returns (a slow UPDATE), which no checkout budget can reach either.
    """

    def __init__(self, *, stall: str = "statement") -> None:
        if stall not in ("checkout", "statement"):
            raise ValueError(f"unknown stall kind {stall!r}")
        self.stall = stall
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, timeout: float | None = None) -> "StallingCheckout":
        self.acquire_timeouts.append(timeout)
        return StallingCheckout(self)

    async def fetch(self, *_args: object) -> list[dict[str, object]]:
        await asyncio.Event().wait()
        return []  # pragma: no cover  # Why: the statement never returns.

    async def fetchrow(self, *_args: object) -> dict[str, object] | None:
        await asyncio.Event().wait()
        return None  # pragma: no cover  # Why: the statement never returns.


class StallingCheckout:
    def __init__(self, pool: StallingCheckoutPool) -> None:
        self._pool = pool

    async def __aenter__(self) -> StallingCheckoutPool:
        if self._pool.stall == "checkout":
            await asyncio.Event().wait()
        return self._pool

    async def __aexit__(self, *_exc_info: object) -> None:
        return None

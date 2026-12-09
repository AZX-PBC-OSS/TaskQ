"""A Redis client double whose ``ping()`` behaviour each test configures.

Both client suites drive the bounded broker probe (``JobsClient.ping_redis``
and ``TaskQ.ping_redis``, which share one implementation) through the ``ping()``
round trip: a test flips it to hang, raise, or answer ``False`` to reach the
probe's timeout, driver-error, and cancellation paths without a broker.
``aclose()`` counts its calls, which is how a test proves the probe left the
handle it was given untouched.

``initialize()`` serves the URL-managed wiring: ``JobsClient._open_redis``
performs that eager first round trip on the client ``redis.asyncio.from_url``
handed back.
"""

from __future__ import annotations

import asyncio

__all__ = ["RedisProbeDouble"]


class RedisProbeDouble:
    """Redis stand-in for the broker probe: scriptable ``ping()``, counted ``aclose()``."""

    def __init__(self) -> None:
        self.aclose_calls = 0
        #: Set the first time ``ping()`` is entered, so a test can wait until
        #: the probe is genuinely blocked in the broker round trip.
        self.ping_entered = asyncio.Event()
        #: When set, ``ping()`` waits on it — leave it unset for a black-holed broker.
        self.ping_hang: asyncio.Event | None = None
        #: When set, ``ping()`` raises it instead of answering.
        self.ping_error: Exception | None = None
        self.ping_result: bool = True

    async def initialize(self) -> RedisProbeDouble:
        return self

    async def ping(self) -> bool:
        self.ping_entered.set()
        if self.ping_error is not None:
            raise self.ping_error
        if self.ping_hang is not None:
            await self.ping_hang.wait()
        return self.ping_result

    async def aclose(self) -> None:
        self.aclose_calls += 1

"""Doubles for the rate-limit store boundaries the bounded-checkout tests drive.

The Postgres pool and the Redis script client are true external boundaries, so
they are the two things doubled here. Each double models the documented driver
contract the production code relies on: ``Pool.acquire(timeout=None)`` waits
forever, a set timeout raises ``TimeoutError`` once it lapses, and every
checkout exposes the bound it was handed so a test can assert the forwarding.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager


class StarvableCheckoutPool:
    """A pool with no free connection whose checkout honours its budget.

    Mirrors asyncpg's own contract: ``acquire(timeout=None)`` never resolves
    under starvation, and a set timeout raises bare ``TimeoutError()`` once
    the budget lapses. Callers use ``run_virtual`` so the timer consumes no
    wall-clock time.
    """

    def __init__(self) -> None:
        self.acquire_timeouts: list[float | None] = []

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncGenerator[object, None]:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature, the driver contract this double models.
        self.acquire_timeouts.append(timeout)
        if timeout is None:
            await asyncio.Event().wait()  # never resolves: the unbounded hang
        await asyncio.sleep(timeout)
        raise TimeoutError()
        yield  # pragma: no cover - unreachable, keeps the generator a generator


class CheckoutTimeout:
    """A checkout that lapses at entry, the state asyncpg reaches once its
    bounded wait expires."""

    async def __aenter__(self) -> object:
        raise TimeoutError()

    async def __aexit__(self, *exc: object) -> None:
        return None


class ReleaseTimeoutPool:
    """Awaitable pool double whose ``release(conn, timeout=...)`` times out.

    Models asyncpg's awaitable ``Pool.acquire(timeout=...)`` paired with a
    post-commit ``Pool.release(conn, timeout=...)`` whose reset times out
    against a stalled connection.
    """

    def __init__(self, conn: object) -> None:
        self._conn = conn
        self.acquire_timeouts: list[float | None] = []
        self.release_timeouts: list[float | None] = []

    async def acquire(self, *, timeout: float | None = None) -> object:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire's signature, the driver contract this double models.
        self.acquire_timeouts.append(timeout)
        return self._conn

    async def release(self, conn: object, *, timeout: float | None = None) -> None:  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.release's signature, the driver contract this double models.
        assert conn is self._conn
        self.release_timeouts.append(timeout)
        raise TimeoutError()


class RecordingCheckout:
    """A successful checkout yielding the test's connection double."""

    def __init__(self, conn: object) -> None:
        self._conn = conn

    async def __aenter__(self) -> object:
        return self._conn

    async def __aexit__(self, *exc: object) -> None:
        return None


class RecordingCheckoutPool:
    """A pool that records every checkout bound it is handed.

    Yields *conn* on a healthy checkout, or raises ``TimeoutError`` at entry
    when *times_out* models a saturated pool.
    """

    def __init__(self, conn: object | None = None, *, times_out: bool = False) -> None:
        self._conn = conn
        self._times_out = times_out
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> CheckoutTimeout | RecordingCheckout:
        self.acquire_timeouts.append(timeout)
        if self._times_out:
            return CheckoutTimeout()
        return RecordingCheckout(self._conn)


class LyingRedisClient:
    """A Redis client whose script answers a reply no honest acquire could emit.

    That is the store-lie family ``with_pg_fallback`` degrades on first sight,
    so the fallback runs without a transient-retry backoff.
    """

    def register_script(self, script: bytes) -> object:
        class _LyingScript:
            async def __call__(self, **kwargs: object) -> list[object]:
                return [True]

        return _LyingScript()

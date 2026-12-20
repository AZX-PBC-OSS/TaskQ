"""Regression test: a transient unlock failure must not strand the prune advisory lock.

The prune loop acquires its session-level advisory lock with
``pg_try_advisory_lock`` and releases it in ``finally`` via
``worker/_leader_sweeps.py::_release_session_lock`` (which delegates verdict-reading
and bounded reentrant draining to
``taskq._advisory.release_session_advisory_lock_bounded``). When the initial
``pg_advisory_unlock`` attempt fails with a transient error
(``QueryCanceledError`` or ``TimeoutError``) while the pooled session survives,
the retry/drain loop must still release the lock so another pod can acquire it.
"""

import asyncio
import contextlib
from datetime import datetime
from typing import Any

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.constants import schema_lock_name
from taskq.migrate import apply_pending
from taskq.testing.settings import make_integration_settings
from taskq.worker import _leader_sweeps
from taskq.worker._leader_shared import SweepContext
from taskq.worker._leader_sweeps import _prune_loop
from taskq.worker.deps import WorkerDeps

pytestmark = pytest.mark.integration


class _UnlockFailingConn:
    """Delegates everything to the wrapped real conn; raises *fail_with* on
    the ``pg_advisory_unlock`` statement before it reaches PG - a cancel
    arriving mid-unlock - and records the failure plus lock attempts."""

    def __init__(self, conn: asyncpg.Connection, fail_with: type[BaseException]) -> None:
        self._conn = conn
        self._fail_with = fail_with
        self.unlock_failed = asyncio.Event()
        self.lock_attempts = 0

    def transaction(self, **kwargs: object) -> Any:
        return self._conn.transaction(**kwargs)

    def is_in_transaction(self) -> bool:
        return self._conn.is_in_transaction()

    def is_closed(self) -> bool:
        return self._conn.is_closed()

    async def execute(
        self,
        query: str,
        *args: object,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg's per-statement timeout parameter (and ChaosConnection's own signature) - a delegating wrapper, not a waitable-with-deadline API.
    ) -> str:
        if "pg_advisory_unlock" in query:
            self.unlock_failed.set()
            raise self._fail_with("chaos: unlock canceled mid-statement")
        return await self._conn.execute(query, *args, timeout=timeout)

    async def fetchval(
        self,
        query: str,
        *args: object,
        column: int = 0,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg's per-statement timeout parameter - a delegating wrapper, not a waitable-with-deadline API.
    ) -> object | None:
        if "pg_try_advisory_lock" in query:
            self.lock_attempts += 1
        return await self._conn.fetchval(query, *args, column=column, timeout=timeout)

    async def fetchrow(
        self,
        query: str,
        *args: object,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg's per-statement timeout parameter - a delegating wrapper, not a waitable-with-deadline API.
    ) -> object:
        return await self._conn.fetchrow(query, *args, timeout=timeout)

    async def fetch(
        self,
        query: str,
        *args: object,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg's per-statement timeout parameter - a delegating wrapper, not a waitable-with-deadline API.
    ) -> list[Any]:
        return await self._conn.fetch(query, *args, timeout=timeout)


class _HeldPool:
    """Pool double yielding the wrapper conn - the dispatcher pool handing
    out (and taking back) the session that holds the prune lock. Release is
    a no-op: the wrapped real conn is test-owned and stays ALIVE, exactly
    the leak shape (the conn returns to the pool with the lock held)."""

    def __init__(self, conn: _UnlockFailingConn) -> None:
        self._conn = conn

    def acquire(self, *, timeout: float | None = None) -> "_PoolAcquireCtx":
        return _PoolAcquireCtx(self._conn)


class _PoolAcquireCtx:
    def __init__(self, conn: _UnlockFailingConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _UnlockFailingConn:
        return self._conn

    async def __aexit__(self, *args: object) -> None:
        return None


class _StubBackend:
    """SweepContext.backend stand-in reporting no deleted batch rows."""

    async def prune_old_batches(self, cutoff: object, **_bounds: object) -> int:
        return 0


@pytest.mark.parametrize(
    ("fail_with", "label"),
    [
        (asyncpg.QueryCanceledError, "server-side 57014 cancel (pg_cancel_backend mid-unlock)"),
        (TimeoutError, "client-side command timeout mid-unlock"),
    ],
)
async def test_failed_unlock_leaks_prune_lock_on_live_pooled_session(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch, fail_with: type[BaseException], label: str
) -> None:
    """A transient failure on the initial ``pg_advisory_unlock`` attempt on a
    still-live pooled session must not strand the fleet's prune lock.

    Drives the real ``_prune_loop`` end-to-end against PostgreSQL (patching
    only the cron sleep cadence so the attempt runs immediately), injects a
    transient error into the initial ``execute`` unlock call, and verifies from
    a second session that the verdict-reading release drain freed the lock.
    """
    schema = f"tlck_{new_base62()}".lower()
    conn_c: asyncpg.Connection | None = None
    conn_d: asyncpg.Connection | None = None
    loop_task: asyncio.Task[None] | None = None
    shutdown = asyncio.Event()
    lock_name = schema_lock_name("prune", schema)
    try:
        conn_c = await asyncpg.connect(pg_dsn)
        await apply_pending(conn_c, schema=schema)
        wrapper = _UnlockFailingConn(conn_c, fail_with)
        pool = _HeldPool(wrapper)
        settings = make_integration_settings(pg_dsn, schema_name=schema, prune_schedule_utc="03:00")
        deps = WorkerDeps(
            settings=settings,
            dispatcher_pool=pool,  # pyright: ignore[reportArgumentType]  # Why: pool double stands in for asyncpg.Pool at the loop's only pool touchpoint.
            heartbeat_pool=pool,  # pyright: ignore[reportArgumentType]  # Why: same stand-in.
            worker_pool=pool,  # pyright: ignore[reportArgumentType]  # Why: same stand-in.
            notify_conn=None,
            leader_conn=None,
        )
        deps.is_leader.set()
        ctx = SweepContext(
            deps=deps, backend=_StubBackend(), clock=SystemClock(), worker_id=new_uuid()
        )

        async def _immediate_sleep(
            shutdown: asyncio.Event,
            next_fire: datetime,
            retry_backoff: float | None,
            *,
            tick_period_secs: float | None = None,
            demoted: asyncio.Event | None = None,
        ) -> bool:
            await asyncio.sleep(0.05)
            return False

        monkeypatch.setattr(_leader_sweeps, "_sleep_until_next_attempt", _immediate_sleep)
        loop_task = asyncio.create_task(_prune_loop(ctx, shutdown), name="prune-unlock-leak")
        conn_d = await asyncpg.connect(pg_dsn)

        await asyncio.wait_for(wrapper.unlock_failed.wait(), timeout=30.0)
        await asyncio.sleep(0.5)
        assert wrapper.lock_attempts == 1, (
            "fixture fidelity: the prune attempt itself must have SUCCEEDED - a failed "
            "attempt retries immediately under the patched sleep and re-acquires the "
            "session lock (attempt count "
            f"{wrapper.lock_attempts})"
        )
        assert conn_c is not None
        c_alive = (await conn_c.fetchval("SELECT 1")) == 1
        acquired = await conn_d.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", lock_name
        )
        assert acquired is True or not c_alive, (
            f"a transient initial pg_advisory_unlock failure ({label}) must not strand "
            "the fleet's prune lock on a live pooled session "
            f"(SELECT 1 -> {c_alive}, second-session pg_try_advisory_lock -> {acquired})"
        )
        if acquired is True:
            await conn_d.execute("SELECT pg_advisory_unlock(hashtextextended($1, 0))", lock_name)
    finally:
        shutdown.set()
        if loop_task is not None and not loop_task.done():
            with contextlib.suppress(asyncio.TimeoutError, asyncio.CancelledError, Exception):
                await asyncio.wait_for(loop_task, timeout=5.0)
        if conn_d is not None:
            with contextlib.suppress(Exception):
                await conn_d.close()
        if conn_c is not None:
            with contextlib.suppress(Exception):
                await conn_c.close()
        with contextlib.suppress(Exception):
            conn = await asyncpg.connect(pg_dsn)
            try:
                await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            finally:
                with contextlib.suppress(Exception):
                    await conn.close()

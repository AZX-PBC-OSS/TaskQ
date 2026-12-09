"""``worker_main_async`` - the supported async worker entrypoint.

The gap this guards: ``worker_main`` owns its ``asyncio.Runner``, and asyncpg
pools are loop-bound. A consumer that must build dependencies on the running
loop *before* its actors are constructed (actors close over those deps) could
not use ``worker_main`` at all, and imported ``taskq.worker._bootstrap._main``
instead - a private name, with the private ``_cron_registry`` /``_registry``
test seams in its signature.

``worker_main_async`` is that entrypoint with ``worker_main``'s public
signature, and ``worker_main`` is now the thin sync wrapper over it. Its one
async-only addition is ``ready_event``, the startup signal a caller that
backgrounds the worker on its own loop waits on instead of polling or
sleeping.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import TaskQ, actor
from taskq._ids import new_base62
from taskq.migrate import apply_pending
from taskq.settings import WorkerSettings
from taskq.testing.health import unique_health_sock_path
from taskq.worker import worker_main_async as worker_main_async_pkg
from taskq.worker.health import UnixHealthProbeResult, probe_unix_health_socket
from taskq.worker.run import worker_main, worker_main_async

_SCHEMA_LABEL = f"twma_{new_base62()}".lower()


class _ReadyPayload(BaseModel):
    marker: str


class _ReadyResult(BaseModel):
    marker: str


# Module-level so the actor decorator can resolve the annotations: this
# module imports ``from __future__ import annotations``, and a payload model
# defined inside a test function is not resolvable from the handler's globals.
@actor(name="ready_roundtrip", queue="default")
async def ready_roundtrip(payload: _ReadyPayload) -> _ReadyResult:
    return _ReadyResult(marker=payload.marker)


def _settings(pg_dsn: str, **overrides: str) -> WorkerSettings:
    data: dict[str, str] = {"pg_dsn": pg_dsn, "schema_name": _SCHEMA_LABEL}
    data.setdefault("health_socket_path", unique_health_sock_path("worker_main_async"))
    data.update(overrides)
    return WorkerSettings.load_from_dict(data)


# ── Public surface ────────────────────────────────────────────────────


def test_worker_main_async_is_exported() -> None:
    """Reachable from both the module and the package, and in both ``__all__``."""
    import taskq.worker as worker_pkg
    import taskq.worker.run as run_mod

    assert worker_main_async_pkg is worker_main_async
    assert "worker_main_async" in run_mod.__all__
    assert "worker_main_async" in worker_pkg.__all__


def test_worker_main_async_is_a_coroutine_function() -> None:
    assert inspect.iscoroutinefunction(worker_main_async)


def test_signature_matches_worker_main() -> None:
    """Full parity with the sync entrypoint, minus the one async-only addition.

    A divergent signature would push every caller back to ``_main`` for
    whatever the async form dropped, which is the bug this closes. The
    exception is ``ready_event``: an ``asyncio.Event`` is bound to the loop
    that created it, and ``worker_main`` owns its loop and returns only once
    the worker is done, so the synchronous form has nothing to hand a caller.
    """
    sync_params = inspect.signature(worker_main).parameters
    async_params = inspect.signature(worker_main_async).parameters

    assert [name for name in async_params if name not in sync_params] == ["ready_event"]
    assert "ready_event" not in sync_params
    ready_event = async_params["ready_event"]
    assert ready_event.kind is inspect.Parameter.KEYWORD_ONLY
    assert ready_event.default is None

    shared_async = [name for name in async_params if name != "ready_event"]
    assert shared_async == list(sync_params)
    for name in shared_async:
        assert async_params[name].kind == sync_params[name].kind, name
        assert async_params[name].default == sync_params[name].default, name
    assert "configure_logging" in sync_params
    assert sync_params["configure_logging"].kind is inspect.Parameter.KEYWORD_ONLY
    assert sync_params["configure_logging"].default is True


def test_signature_exposes_no_private_seams() -> None:
    """``_registry`` / ``_cron_registry`` / ``_local_queue_seed`` stay private."""
    params = inspect.signature(worker_main_async).parameters
    assert not [p for p in params if p.startswith("_")]
    assert "cron_registry" in params
    assert "connections" in params
    assert "actor_registry" in params


# ── Runs to completion on a caller-owned loop ─────────────────────────


@pytest.mark.integration
async def test_runs_to_completion_on_a_caller_owned_loop(pg_dsn: str) -> None:
    """The consumer's real shape: a pool built on THIS loop, then the worker.

    ``worker_main`` cannot express this - it would drive the worker under its
    own ``Runner``, on a different loop from the pool the actors close over.
    """
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA_LABEL}" CASCADE')
        await apply_pending(conn, schema=_SCHEMA_LABEL)
    finally:
        await conn.close()

    running_loop = asyncio.get_running_loop()
    # Built before the worker starts, bound to the caller's loop - exactly the
    # ordering constraint that forced the private import.
    caller_pool = await asyncpg.create_pool(dsn=pg_dsn, min_size=1, max_size=2)
    assert caller_pool is not None
    try:
        async with caller_pool.acquire() as c:
            assert await c.fetchval("SELECT 1") == 1

        code = await worker_main_async(
            _settings(pg_dsn),
            actor_registry={},
            cron_registry=[],
            until_idle=True,
            idle_settle_window=0.2,
            idle_poll_interval=0.1,
            idle_max_runtime=30.0,
        )
        assert code == 0
        # The pool outlives the worker and is still usable on this loop -
        # an asyncpg pool bound to a different (or finished) loop cannot be.
        assert asyncio.get_running_loop() is running_loop
        assert not caller_pool.is_closing()
        async with caller_pool.acquire() as c:
            assert await c.fetchval("SELECT 1") == 1
    finally:
        await caller_pool.close()
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{_SCHEMA_LABEL}" CASCADE')
        finally:
            await conn.close()


# ── ready_event: launching the worker as a background task ────────────


async def _await_worker_ready(
    ready_event: asyncio.Event,
    worker: asyncio.Task[int],
    *,
    timeout: float,  # noqa: ASYNC109  # Why: forwarded straight to asyncio.timeout; naming the bound keeps the caller's deadline visible.
) -> None:
    """Wait for *ready_event* without hanging on a worker that never gets there.

    The documented embedder pattern: ``FIRST_COMPLETED`` over the event and the
    worker task, so a boot that raises surfaces its own exception through the
    task instead of leaving the caller parked until the timeout.
    """
    ready_waiter = asyncio.create_task(ready_event.wait())
    try:
        async with asyncio.timeout(timeout):
            await asyncio.wait({ready_waiter, worker}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        if not ready_waiter.done():
            ready_waiter.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ready_waiter
    if ready_event.is_set():
        return
    # The worker finished without ever signalling: hand its own outcome to
    # the test (a startup exception re-raises here) rather than guessing.
    code = await worker
    pytest.fail(f"the worker exited with {code} before it signalled readiness")


@pytest.mark.integration
async def test_ready_event_signals_a_worker_that_runs_enqueued_work(pg_dsn: str) -> None:
    """A backgrounded worker is live by the time ``ready_event`` is raised.

    At the signal the workers row already exists (a caller that reacts to the
    event cannot race registration), the health listener serves ``/live``,
    and the worker is still running: readiness precedes the drain monitor's
    exit. A job enqueued from there round-trips, and the drain-mode worker
    then exits with code 0 - with no sleep of this test's own.
    """
    schema = f"twma_ready_{new_base62()}".lower()
    socket_path = unique_health_sock_path("worker_main_async_ready")
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()

    ready_event = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            _settings(pg_dsn, schema_name=schema, health_socket_path=socket_path),
            actor_registry={"ready_roundtrip": ready_roundtrip},  # type: ignore[dict-item]  # Why: the same Mapping variance suppression every registry-passing test carries.
            cron_registry=[],
            until_idle=True,
            idle_settle_window=2.0,
            idle_poll_interval=0.1,
            idle_max_runtime=60.0,
            ready_event=ready_event,
        )
    )
    try:
        await _await_worker_ready(ready_event, worker, timeout=60.0)
        assert not worker.done(), "readiness must precede the drain monitor's exit"

        check = await asyncpg.connect(pg_dsn)
        try:
            registered = await check.fetchval(
                f'SELECT count(*) FROM "{schema}".workers'  # noqa: S608  # Why: schema validated as a PG identifier by the settings validator.
            )
        finally:
            await check.close()
        assert registered == 1, (
            "ready_event fired before the worker registered its row, so a caller "
            "reacting to it can race the registration"
        )
        assert await probe_unix_health_socket(socket_path, path="/live") == UnixHealthProbeResult(
            outcome="ready", status_code=200
        ), "a caller woken by ready_event must find the health listener serving"

        async with TaskQ(dsn=pg_dsn, schema=schema) as tq:
            handle = await tq.enqueue(ready_roundtrip, _ReadyPayload(marker="ready"))
            assert await handle.wait(timeout=60.0) == _ReadyResult(marker="ready")

        assert await worker == 0
    finally:
        if not worker.done():
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await conn.close()


@pytest.mark.integration
async def test_startup_failure_before_the_live_loop_leaves_ready_unset(pg_dsn: str) -> None:
    """A boot that fails before the loop never raises ``ready_event``.

    The failure is an unmigrated schema, which refuses boot before any step
    writes to the database. The wait wakes on the worker task itself, not the
    event and not the timeout, so the caller sees the real startup error; the
    event stays clear and the readiness waiter is left unset and reaped.
    """
    schema = f"twma_unmigrated_{new_base62()}".lower()
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
    finally:
        await conn.close()

    settings = _settings(pg_dsn, schema_name=schema)
    ready_event = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(settings, actor_registry={}, cron_registry=[], ready_event=ready_event)
    )
    ready_waiter = asyncio.create_task(ready_event.wait())
    try:
        async with asyncio.timeout(60.0):
            done, pending = await asyncio.wait(
                {ready_waiter, worker}, return_when=asyncio.FIRST_COMPLETED
            )
        assert worker in done, "a failed boot must complete the worker task, never hang"
        assert ready_waiter in pending, "a failed boot must not raise the readiness event"
        assert ready_event.is_set() is False
        with pytest.raises(RuntimeError, match="pre-phase migration"):
            worker.result()
    finally:
        if not ready_waiter.done():
            ready_waiter.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ready_waiter
        if not worker.done():
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await conn.close()

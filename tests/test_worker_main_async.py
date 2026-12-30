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

The consumer-testing workflow's end-to-end proof - one ``TaskQClient``-typed
service driven on both the in-memory backend and a live worker started here -
lives in this module because its live half is this entrypoint's contract.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
from datetime import UTC, datetime

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import (
    JobContext,
    JobFilter,
    JobHandle,
    JobsClient,
    SubJobEnqueuer,
    TaskQ,
    TaskQClient,
    actor,
)
from taskq._ids import new_base62
from taskq.migrate import apply_pending
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.health import unique_health_sock_path
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.pg import drop_schema_bounded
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


# ── The consumer-testing workflow, end to end ────────────────────────


class _ChargePayload(BaseModel):
    order_id: str


class _ChargeResult(BaseModel):
    receipt: str


class _LedgerPayload(BaseModel):
    receipt: str


class _LedgerResult(BaseModel):
    recorded: bool


async def charge_order_body(payload: _ChargePayload, jobs: SubJobEnqueuer) -> _ChargeResult:
    """The application's charging logic, shared by the real actor and the unit stub.

    The ledger sub-job goes out through the caller's ``ctx.jobs`` enqueuer
    under the ambient parent context, so the child inherits the parent's
    tags and carries its ``parent_id`` - the propagation asserted
    identically on both paths.
    """
    await jobs.enqueue(record_ledger_entry, _LedgerPayload(receipt=f"charged:{payload.order_id}"))
    return _ChargeResult(receipt=f"charged:{payload.order_id}")


@actor(name="charge_order", queue="default")
async def charge_order(payload: _ChargePayload, ctx: JobContext[_ChargePayload]) -> _ChargeResult:
    return await charge_order_body(payload, ctx.jobs)


@actor(name="record_ledger_entry", queue="default")
async def record_ledger_entry(payload: _LedgerPayload) -> _LedgerResult:
    return _LedgerResult(recorded=True)


async def submit_charge_order(
    client: TaskQClient, payload: _ChargePayload
) -> JobHandle[_ChargeResult]:
    """The application service under test.

    Typed against the structural ``TaskQClient`` protocol: the same
    function serves the unit test (``JobsClient`` over ``InMemoryBackend``)
    and the integration test (the live ``TaskQ`` facade) unchanged.
    """
    return await client.enqueue(charge_order, payload, tags=["tenant:acme"])


async def _assert_charge_workflow_completes(
    client: TaskQClient, handle: JobHandle[_ChargeResult]
) -> None:
    """The one observable outcome, asserted identically on both backends.

    The parent succeeds with its result and tags; the sub-job it fanned
    out succeeded too, inheriting the parent's tags and carrying the
    parent's id on the fan-out ledger.
    """
    result = await handle.wait(timeout=60.0)
    assert result == _ChargeResult(receipt="charged:ord-7")

    parent = await client.get_row(handle.job_id)
    assert parent is not None
    assert parent.status == "succeeded"
    assert parent.tags == ("tenant:acme",)

    page = await client.list(JobFilter(actor=record_ledger_entry.name))
    assert len(page.jobs) == 1
    child = page.jobs[0]
    assert child.status == "succeeded"
    assert child.tags == ("tenant:acme",), "the sub-job must inherit the parent's tags"
    assert child.parent_id == handle.job_id, "the fan-out ledger must stamp the parent id"


def _register_unit_stubs(backend: InMemoryBackend) -> None:
    """Register the unit-test stubs that mirror the production bodies.

    The charge stub shares ``charge_order_body`` with the real actor, so
    the sub-job fan-out under test is the application's own logic, not a
    stub-shaped approximation of it.
    """

    async def charge_stub(raw_payload: dict[str, object], ctx: object) -> dict[str, str]:
        # The runner hands a stub its own duck-typed context; its ``jobs`` is
        # the production ``SubJobEnqueuer`` bound to the runner's backend.
        jobs = getattr(ctx, "jobs", None)
        assert isinstance(jobs, SubJobEnqueuer), (
            "the in-memory runner must hand an actor body the sub-job enqueuer"
        )
        result = await charge_order_body(_ChargePayload.model_validate(raw_payload), jobs)
        return result.model_dump()

    async def ledger_stub(_payload: dict[str, object], _ctx: object) -> dict[str, bool]:
        return {"recorded": True}

    backend.register_stub(charge_order, charge_stub)
    backend.register_stub(record_ledger_entry, ledger_stub)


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
    exception is ``ready_event``: ``worker_main`` owns its loop and returns
    only once the worker is done, so the synchronous form has no live-loop
    readiness handoff to offer its caller.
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
    assert "actor_fire_policies" in sync_params
    assert sync_params["actor_fire_policies"].kind is inspect.Parameter.KEYWORD_ONLY
    assert sync_params["actor_fire_policies"].default is None


def test_signature_exposes_no_private_seams() -> None:
    """``_registry`` / ``_cron_registry`` / ``_local_queue_seed`` stay private."""
    params = inspect.signature(worker_main_async).parameters
    assert not [p for p in params if p.startswith("_")]
    assert "cron_registry" in params
    assert "connections" in params
    assert "actor_registry" in params
    assert "actor_fire_policies" in params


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
        await drop_schema_bounded(pg_dsn, _SCHEMA_LABEL)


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
        await drop_schema_bounded(pg_dsn, schema)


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
        await drop_schema_bounded(pg_dsn, schema)


@pytest.mark.integration
async def test_client_typed_service_runs_identically_in_memory_and_on_postgres(
    pg_dsn: str,
) -> None:
    """One ``TaskQClient``-typed service, one outcome, two real runtimes.

    The full consumer-testing workflow, end to end: an application service typed
    against the structural ``TaskQClient`` protocol is unit-tested through
    ``JobsClient`` over ``InMemoryBackend`` (its sub-job fan-out executed by
    the in-memory runner through a real ``SubJobEnqueuer``), then
    integration-tested through the live ``TaskQ`` facade against real
    PostgreSQL, with an embedded worker started via
    ``worker_main_async(..., ready_event=ev)`` waited on with the documented
    ``FIRST_COMPLETED`` pattern. Both paths must produce the same observable
    outcome - parent result and tags, inherited child tags, and the
    fan-out ledger's ``parent_id`` - through the same public reads.
    """
    unit_backend = InMemoryBackend(clock=FakeClock(start=datetime(2026, 1, 1, tzinfo=UTC)))
    _register_unit_stubs(unit_backend)
    unit_client: TaskQClient = JobsClient(unit_backend)
    unit_handle = await submit_charge_order(unit_client, _ChargePayload(order_id="ord-7"))
    await unit_backend.run_until_drained()
    await _assert_charge_workflow_completes(unit_client, unit_handle)

    # The runner executes attempts inline in this task. A follow-up enqueue
    # must therefore observe the consumer's finally-reset, not the last
    # attempt's parent context.
    standalone = await unit_client.enqueue(
        record_ledger_entry, _LedgerPayload(receipt="standalone")
    )
    standalone_row = await unit_client.get_row(standalone.job_id)
    assert standalone_row is not None
    assert standalone_row.parent_id is None
    assert standalone_row.tags == ()

    schema = f"twma_charge_{new_base62()}".lower()
    socket_path = unique_health_sock_path("worker_main_async_charge")
    conn = await asyncpg.connect(pg_dsn)
    try:
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()

    tasks_before = set(asyncio.all_tasks())
    ready_event = asyncio.Event()
    worker = asyncio.create_task(
        worker_main_async(
            _settings(pg_dsn, schema_name=schema, health_socket_path=socket_path),
            actor_registry={
                "charge_order": charge_order,  # type: ignore[dict-item]  # Why: the same Mapping variance suppression every registry-passing test carries.
                "record_ledger_entry": record_ledger_entry,  # type: ignore[dict-item]  # Why: the same Mapping variance suppression every registry-passing test carries.
            },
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

        async with TaskQ(dsn=pg_dsn, schema=schema) as live_client:
            live_handle = await submit_charge_order(live_client, _ChargePayload(order_id="ord-7"))
            await _assert_charge_workflow_completes(live_client, live_handle)

        assert await worker == 0
        # ``all_tasks()`` is the loop's unfinished tasks, so the difference is
        # exactly what this worker started and never finished.
        leaked = asyncio.all_tasks() - tasks_before
        assert not leaked, f"the worker left tasks behind: {leaked}"
    finally:
        if not worker.done():
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
        await drop_schema_bounded(pg_dsn, schema)

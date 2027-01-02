"""Unit tests for producer_loop_stub and consumer_loop_stub.

- producer exits on producer_stop_event / shutdown_event.
- consumer deregister-ordering and exception paths.
- except-chain ordering (CancelledError not routed to generic Exception).
- race-winner cleanup, no pending-task leaks.
- consumer stops dequeuing once DRAINING cedes its rows to another worker.
"""

import asyncio
import contextlib
from collections.abc import Callable, Coroutine
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, cast
from unittest.mock import create_autospec

import pytest
from pydantic import BaseModel

import taskq.worker.run as run_module
from taskq._di import ProviderRegistry
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import Backend, JobId, JobRow
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.worker.cancel import _ActiveJob
from taskq.worker.deps import WorkerDeps
from taskq.worker.run import consumer_loop_stub, di_consumer_loop, producer_loop_stub
from tests._stub_job_row import make_job as _make_job


def _stub_deps() -> WorkerDeps:
    settings = WorkerSettings.load_from_dict({})
    pool: object = object()
    return WorkerDeps(
        settings=settings,
        dispatcher_pool=pool,  # type: ignore[arg-type]
        heartbeat_pool=pool,  # type: ignore[arg-type]
        worker_pool=pool,  # type: ignore[arg-type]
        notify_conn=None,
        leader_conn=None,
    )


class _BackendMethods:
    async def mark_succeeded(
        self,
        job_id: object,
        worker_id: object,
        result: object,
        fallback_result_ttl: object = None,
        *,
        result_bytes: object = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool:
        return True

    async def mark_succeeded_with_conn(
        self,
        conn: object,
        job_id: object,
        worker_id: object,
        result: object,
        fallback_result_ttl: object = None,
        *,
        result_bytes: object = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool:
        return True

    async def mark_cancelled(
        self,
        job_id: object,
        worker_id: object,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> bool:
        return True


def _make_backend_mock() -> Backend:
    raw = create_autospec(_BackendMethods, instance=True)
    raw.mark_succeeded.return_value = True  # type: ignore[attr-defined] # Why: create_autospec returns Any; attribute correctly typed at runtime.
    raw.mark_cancelled.return_value = True  # type: ignore[attr-defined]
    return cast(Backend, raw)


def _install_call_tracker(
    deps: WorkerDeps,
    backend: Backend,
    call_seq: list[str],
    shutdown_event: asyncio.Event | None = None,
) -> None:
    """Wrap backend methods and deregister to record call order into call_seq.

    When shutdown_event is provided, each backend call also sets it so the
    consumer's outer while loop exits after the job's finally runs.
    """

    original_dereg = deps.active_jobs.deregister

    async def _tracked_dereg(entry_id: JobId, entry: object) -> None:
        await original_dereg(entry_id, entry)
        call_seq.append("deregister")

    deps.active_jobs.deregister = _tracked_dereg  # type: ignore[method-assign] # Why: injecting tracking wrapper for call-order assertion.

    def _tracked_succeeded(*args: object, **kwargs: object) -> bool | None:
        call_seq.append("mark_succeeded")
        if shutdown_event is not None:
            shutdown_event.set()
        return None

    backend.mark_succeeded.side_effect = _tracked_succeeded  # type: ignore[attr-defined]

    def _tracked_cancelled(*args: object, **kwargs: object) -> bool | None:
        call_seq.append("mark_cancelled")
        if shutdown_event is not None:
            shutdown_event.set()
        return None

    backend.mark_cancelled.side_effect = _tracked_cancelled  # type: ignore[attr-defined]


# ── producer exits on events ───────────────────────────────────────


async def test_producer_exits_on_producer_stop_event() -> None:
    """Producer returns when producer_stop_event is set."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    producer_stop_event = asyncio.Event()
    backend = _make_backend_mock()
    worker_id = new_uuid()

    producer_stop_event.set()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            producer_loop_stub(
                deps,
                queue,
                shutdown_event,
                producer_stop_event,
                backend=backend,
                worker_id=worker_id,
            ),
        )

    assert not queue.qsize()


async def test_producer_exits_on_shutdown_event() -> None:
    """Producer returns when shutdown_event is set."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    producer_stop_event = asyncio.Event()
    backend = _make_backend_mock()
    worker_id = new_uuid()

    shutdown_event.set()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            producer_loop_stub(
                deps,
                queue,
                shutdown_event,
                producer_stop_event,
                backend=backend,
                worker_id=worker_id,
            ),
        )

    assert not queue.qsize()


# ── natural completion ───────────────────────────────────────────


async def test_consumer_natural_completion_deregisters_in_finally() -> None:
    """Natural completion: mark_succeeded shielded before deregister."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    job = _make_job()
    await queue.put(job)

    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    call_seq: list[str] = []
    _install_call_tracker(deps, backend, call_seq, shutdown_event)

    worker_id = new_uuid()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            consumer_loop_stub(
                deps,
                queue,
                shutdown_event,
                backend=backend,
                worker_id=worker_id,
                stub_work_timeout=0.01,
            ),
        )

    assert call_seq == ["mark_succeeded", "deregister"]
    assert deps.active_jobs.count() == 0


# ── cooperative cancel ───────────────────────────────────────────


async def test_consumer_cooperative_cancel_deregisters_in_finally() -> None:
    """Cooperative cancel: mark_cancelled shielded before deregister."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    job = _make_job()
    await queue.put(job)

    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    call_seq: list[str] = []
    _install_call_tracker(deps, backend, call_seq, shutdown_event)

    worker_id = new_uuid()

    async def _set_cancel() -> None:
        for _ in range(20):
            await asyncio.sleep(0)
        entry = deps.active_jobs.get(job.id)
        if entry is not None:
            entry.ctx.cancel_event.set()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            consumer_loop_stub(
                deps,
                queue,
                shutdown_event,
                backend=backend,
                worker_id=worker_id,
                stub_work_timeout=60.0,
            ),
        )
        tg.create_task(_set_cancel())

    assert call_seq == ["mark_cancelled", "deregister"]


# ── task.cancel() ────────────────────────────────────────────────


async def test_consumer_task_cancel_deregisters_in_finally() -> None:
    """task.cancel() marks cancelled before deregister; CancelledError re-raised."""
    deps = _stub_deps()
    registered: asyncio.Event = asyncio.Event()
    original_register = deps.active_jobs.register

    async def _gate_register(
        job_id: object,
        task: object,
        ctx: object,
        *,
        routing_queue: str | None = None,
    ) -> _ActiveJob:
        entry = await original_register(job_id, task, ctx, routing_queue=routing_queue)  # type: ignore[arg-type]
        registered.set()
        return entry

    deps.active_jobs.register = _gate_register  # type: ignore[method-assign] # Why: injecting gate event for synchronised test cancellation.

    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    job = _make_job()
    await queue.put(job)

    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    call_seq: list[str] = []
    _install_call_tracker(deps, backend, call_seq)

    worker_id = new_uuid()

    consumer_task = asyncio.create_task(
        consumer_loop_stub(
            deps,
            queue,
            shutdown_event,
            backend=backend,
            worker_id=worker_id,
            stub_work_timeout=60.0,
        ),
    )

    await registered.wait()
    consumer_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await consumer_task

    assert "mark_cancelled" in call_seq
    assert "deregister" in call_seq
    assert "mark_succeeded" not in call_seq
    assert call_seq.index("mark_cancelled") < call_seq.index("deregister")


# ── except-chain ordering ──────────────────────────────────────


async def test_consumer_except_chain_ordering() -> None:
    """CancelledError triggers mark_cancelled + re-raise, not generic branch."""
    deps = _stub_deps()
    registered: asyncio.Event = asyncio.Event()
    original_register = deps.active_jobs.register

    async def _gate_register(
        job_id: object,
        task: object,
        ctx: object,
        *,
        routing_queue: str | None = None,
    ) -> _ActiveJob:
        entry = await original_register(job_id, task, ctx, routing_queue=routing_queue)  # type: ignore[arg-type]
        registered.set()
        return entry

    deps.active_jobs.register = _gate_register  # type: ignore[method-assign] # Why: injecting gate event for synchronised test cancellation.

    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    job = _make_job()
    await queue.put(job)

    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    call_seq: list[str] = []
    _install_call_tracker(deps, backend, call_seq)

    worker_id = new_uuid()

    consumer_task = asyncio.create_task(
        consumer_loop_stub(
            deps,
            queue,
            shutdown_event,
            backend=backend,
            worker_id=worker_id,
            stub_work_timeout=60.0,
        ),
    )

    await registered.wait()
    consumer_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await consumer_task

    assert "mark_cancelled" in call_seq
    assert "deregister" in call_seq
    assert "mark_succeeded" not in call_seq
    assert call_seq.index("mark_cancelled") < call_seq.index("deregister")


# ── Generic exception path ─────────────────────────────────────────────────


async def test_consumer_generic_exception_deregisters_in_finally() -> None:
    """Generic exception from mark_succeeded: deregister still runs in finally."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    job = _make_job()
    await queue.put(job)

    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    call_seq: list[str] = []
    _install_call_tracker(deps, backend, call_seq, shutdown_event)

    # Override the mark_succeeded side effect to raise after tracking and setting shutdown.
    def _boom_and_track(*args: object, **kwargs: object) -> None:
        call_seq.append("mark_succeeded")
        shutdown_event.set()
        raise RuntimeError("mark_succeeded failure")

    backend.mark_succeeded.side_effect = _boom_and_track  # type: ignore[attr-defined]

    worker_id = new_uuid()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            consumer_loop_stub(
                deps,
                queue,
                shutdown_event,
                backend=backend,
                worker_id=worker_id,
                stub_work_timeout=0.01,
            ),
        )

    assert call_seq == ["mark_succeeded", "deregister"]
    assert deps.active_jobs.count() == 0


# ── Race-winner cleanup ────────────────────────────────────────────────────


async def test_no_pending_task_leak_producer() -> None:
    """Producer race-winner cleanup: no pending tasks left behind."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    producer_stop_event = asyncio.Event()
    backend = _make_backend_mock()
    worker_id = new_uuid()

    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    async def _set_later() -> None:
        await asyncio.sleep(0.01)
        producer_stop_event.set()

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            producer_loop_stub(
                deps,
                queue,
                shutdown_event,
                producer_stop_event,
                backend=backend,
                worker_id=worker_id,
            ),
        )
        tg.create_task(_set_later())

    after = len(asyncio.all_tasks(loop))
    assert before == after


async def test_no_pending_task_leak_consumer() -> None:
    """Consumer race-winner cleanup: no pending tasks left behind after shutdown."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    call_seq: list[str] = []
    _install_call_tracker(deps, backend, call_seq, shutdown_event)
    worker_id = new_uuid()

    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    job = _make_job()
    await queue.put(job)

    async with asyncio.TaskGroup() as tg:
        tg.create_task(
            consumer_loop_stub(
                deps,
                queue,
                shutdown_event,
                backend=backend,
                worker_id=worker_id,
                stub_work_timeout=0.01,
            ),
        )

    after = len(asyncio.all_tasks(loop))
    assert before == after


async def test_no_pending_task_leak_consumer_cancelled_before_dequeue() -> None:
    """Cancel consumer while blocked on empty queue: no pending tasks leaked."""
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    worker_id = new_uuid()

    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    consumer_task = asyncio.create_task(
        consumer_loop_stub(
            deps,
            queue,
            shutdown_event,
            backend=backend,
            worker_id=worker_id,
            stub_work_timeout=60.0,
        ),
    )

    await asyncio.sleep(0.01)
    consumer_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await consumer_task

    after = len(asyncio.all_tasks(loop))
    assert before == after


async def test_consumer_claim_intent_carries_the_reclaimed_jobs_epoch() -> None:
    """The take forwards the row's claim identity into the drain exclusion.

    Park registration so the intent is the only coverage. A constant
    first-claim epoch would pass every first-claim fixture but let a drain
    re-pend this re-claimed row while its consumer is about to execute it.
    """
    deps = _stub_deps()
    job = replace(_make_job(), claim_epoch=2)
    backend = _make_backend_mock()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    queue.put_nowait(job)
    shutdown_event = asyncio.Event()
    register_started = asyncio.Event()
    original_register = deps.active_jobs.register

    async def _park_register(
        job_id: JobId,
        task: asyncio.Task[object],
        ctx: JobContext[BaseModel],
        *,
        routing_queue: str | None = None,
    ) -> _ActiveJob:
        register_started.set()
        await asyncio.Event().wait()
        return await original_register(job_id, task, ctx, routing_queue=routing_queue)

    deps.active_jobs.register = _park_register  # type: ignore[method-assign]  # Why: park the real registry at the production register boundary so the standing intent is observable.
    consumer = asyncio.create_task(
        consumer_loop_stub(
            deps,
            queue,
            shutdown_event,
            backend=backend,
            worker_id=new_uuid(),
        )
    )
    try:
        await asyncio.wait_for(register_started.wait(), timeout=1.0)
        assert deps.active_jobs.held_claims() == [(job.id, 2)], (
            "the consumer must forward the re-claim's epoch into its intent; "
            "a stale or constant epoch makes the hand-back exclusion miss the "
            "live take-to-register claim"
        )
    finally:
        consumer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await consumer


# ── draining ownership handoff ───────────────────────────────────


async def test_consumer_stub_stops_dequeuing_once_producer_stop_is_set() -> None:
    """A job still in local_queue when DRAINING begins must not be run here.

    Shutdown re-pends every local_queue row this worker holds back to
    status='pending' immediately after setting producer_stop_event, which cedes
    ownership of those rows to whatever worker claims them next. The in-memory
    copy sitting in local_queue is then stale: running it executes the same job
    body twice, once under this worker's attempt and once under the claimer's.

    producer_stop_event is the only signal available at that moment.
    shutdown_event fires only after the full DRAINING/CANCELLING/FORCING/
    RELEASING sequence completes, so a consumer that guards on shutdown_event
    alone keeps dequeuing for the entire length of the shutdown.
    """
    deps = _stub_deps()
    job = _make_job(actor="drain_handoff_actor")

    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    queue.put_nowait(job)

    shutdown_event = asyncio.Event()
    backend = _make_backend_mock()
    worker_id = new_uuid()

    consumer_task = asyncio.create_task(
        consumer_loop_stub(
            deps,
            queue,
            shutdown_event,
            backend=backend,
            worker_id=worker_id,
            stub_work_timeout=60.0,
        ),
    )

    # draining entry: producer_stop_event without shutdown_event.
    await asyncio.sleep(0)
    deps.producer_stop_event.set()

    # Several turns for the loop to act on (or ignore) the signal.
    for _ in range(10):
        await asyncio.sleep(0)
        if deps.active_jobs.count() > 0:
            break

    registered_while_draining = deps.active_jobs.count() > 0

    shutdown_event.set()
    consumer_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(consumer_task, timeout=1.0)

    assert not registered_while_draining, (
        "consumer_loop_stub registered a local_queue job after "
        "producer_stop_event was set with shutdown_event still unset. That row "
        "has already been re-pended and handed to another worker, so running it "
        "here executes the job body twice."
    )

    # No terminal write for a job this worker no longer owns.
    backend.mark_succeeded.assert_not_called()  # type: ignore[attr-defined]
    backend.mark_cancelled.assert_not_called()  # type: ignore[attr-defined]


# ── shared take-waiter task allocation and exit cleanup ────────────────────


class _DiScopeStub:
    """Duck-typed DI scope providing the Clock the DI consumer loop reads."""

    def __init__(self) -> None:
        self._clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))

    def get(self, key: object) -> object:
        return self._clock


class _TaskCreationCounter:
    """Records every ``asyncio.create_task`` allocation while installed."""

    def __init__(self) -> None:
        self.tasks: list[asyncio.Task[Any]] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        real_create_task = asyncio.create_task

        def _counting_create_task(
            coro: Coroutine[Any, Any, Any], **kwargs: Any
        ) -> asyncio.Task[Any]:
            task = real_create_task(coro, **kwargs)
            self.tasks.append(task)
            return task

        monkeypatch.setattr(asyncio, "create_task", _counting_create_task)


class _TrickleQueue(asyncio.Queue[JobRow]):
    """Queue that signals when a consumer is blocked in ``await get()``."""

    def __init__(self) -> None:
        super().__init__()
        self.get_awaited = asyncio.Event()

    async def get(self) -> JobRow:
        self.get_awaited.set()
        return await super().get()


def _make_actor_ref() -> ActorRef[Any, Any]:
    async def _actor_fn(payload: object, ctx: object) -> None:
        return None

    return ActorRef(
        name="test_actor",
        queue="default",
        fn=_actor_fn,
        wants_ctx=True,
        dependencies={},
        payload_type=None,  # type: ignore[arg-type]  # Why: dispatch_one_job is doubled at the execution boundary; payload_type is never read.
        result_adapter=None,  # type: ignore[arg-type]  # Why: dispatch_one_job is doubled at the execution boundary; result_adapter is never read.
        retry=RetryPolicy(),
        result_ttl=None,
    )


def _start_consumer_for_loop(
    kind: str,
    deps: WorkerDeps,
    queue: asyncio.Queue[JobRow],
    shutdown_event: asyncio.Event,
    monkeypatch: pytest.MonkeyPatch,
    on_consumed: Callable[[JobId], None],
    *,
    fail_dispatch: bool = False,
) -> asyncio.Task[None]:
    """Start either consumer loop on the real production entry point."""
    loop = asyncio.get_running_loop()
    backend = _make_backend_mock()
    if kind == "stub":

        def _on_succeeded(job_id: object, *args: object, **kwargs: object) -> None:
            on_consumed(cast(JobId, job_id))
            if fail_dispatch:
                raise RuntimeError("mark_succeeded failure")

        backend.mark_succeeded.side_effect = _on_succeeded  # type: ignore[attr-defined]
        return loop.create_task(
            consumer_loop_stub(
                deps,
                queue,
                shutdown_event,
                backend=backend,
                worker_id=new_uuid(),
                stub_work_timeout=0.0,
            )
        )

    async def _dispatch_one_job(**kwargs: object) -> str:
        job = cast(JobRow, kwargs["job"])
        on_consumed(job.id)
        if fail_dispatch:
            raise RuntimeError("dispatch failure")
        return "succeeded"

    monkeypatch.setattr(run_module, "dispatch_one_job", _dispatch_one_job)
    scope = _DiScopeStub()
    return loop.create_task(
        di_consumer_loop(
            deps,
            queue,
            shutdown_event,
            backend=backend,
            worker_id=new_uuid(),
            registry=ProviderRegistry(),
            process_scope=scope,  # type: ignore[arg-type]  # Why: duck-typed scope stub exposes only the Clock provider this loop reads.
            thread_scope=scope,  # type: ignore[arg-type]  # Why: duck-typed scope stub is passed through the doubled dispatch seam.
            loop_scope=scope,  # type: ignore[arg-type]  # Why: duck-typed scope stub is passed through the doubled dispatch seam.
            actor_registry={"test_actor": _make_actor_ref()},
            enqueuer=SubJobEnqueuer(loop_scope_resolved=None, worker_pool=None, backend=backend),
        )
    )


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_prequeued_takes_allocate_only_loop_scoped_waiters(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    count = 5
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    for _ in range(count):
        queue.put_nowait(_make_job())
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []

    def _on_consumed(job_id: JobId) -> None:
        consumed.append(job_id)
        if len(consumed) == count:
            shutdown_event.set()

    counter = _TaskCreationCounter()
    counter.install(monkeypatch)
    task = _start_consumer_for_loop(kind, deps, queue, shutdown_event, monkeypatch, _on_consumed)
    await task
    assert len(consumed) == count

    # di_consumer_loop spawns one pre-existing per-job dispatch child task;
    # subtract those so the bound covers only the take-waiter mechanism.
    dispatch_tasks = count if kind == "di" else 0
    waiter_tasks = len(counter.tasks) - dispatch_tasks
    assert waiter_tasks <= 2, (
        f"{kind} pre-queued takes allocated {waiter_tasks} waiter tasks; "
        "queued fast-path takes must allocate none and only the two loop-scoped "
        "stop waiters should exist"
    )
    assert waiter_tasks < 3 * count


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_trickled_takes_allocate_one_get_task_per_idle_take(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    count = 5
    deps = _stub_deps()
    queue = _TrickleQueue()
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []
    job_done = asyncio.Event()

    def _on_consumed(job_id: JobId) -> None:
        consumed.append(job_id)
        job_done.set()
        if len(consumed) == count:
            shutdown_event.set()

    counter = _TaskCreationCounter()
    counter.install(monkeypatch)
    task = _start_consumer_for_loop(kind, deps, queue, shutdown_event, monkeypatch, _on_consumed)
    for _ in range(count):
        await queue.get_awaited.wait()
        queue.get_awaited.clear()
        queue.put_nowait(_make_job())
        await job_done.wait()
        job_done.clear()
    await task
    assert len(consumed) == count

    # di_consumer_loop spawns one pre-existing per-job dispatch child task;
    # subtract those so the bound covers only the take-waiter mechanism.
    dispatch_tasks = count if kind == "di" else 0
    waiter_tasks = len(counter.tasks) - dispatch_tasks
    assert waiter_tasks <= 2 + count, (
        f"{kind} trickled takes allocated {waiter_tasks} waiter tasks for "
        f"{count} jobs; expected at most one queue-get task per idle take plus "
        "the two loop-scoped stop waiters"
    )
    assert waiter_tasks < 3 * count


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_prequeued_shutdown_race_still_dispatches_the_taken_job(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    job = _make_job()
    queue.put_nowait(job)
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []

    task = _start_consumer_for_loop(kind, deps, queue, shutdown_event, monkeypatch, consumed.append)
    # Let the consumer enter its pre-take scheduler yield, then win the same
    # turn as the already-queued row. A shutdown-only both-done turn must run
    # that row rather than leaving it locked until lease expiry.
    await asyncio.sleep(0)
    shutdown_event.set()
    await task

    assert consumed == [job.id]
    assert queue.qsize() == 0


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_shutdown_fallthrough_leaves_no_pending_tasks(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []
    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    task = _start_consumer_for_loop(kind, deps, queue, shutdown_event, monkeypatch, consumed.append)
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    job = _make_job()
    queue.put_nowait(job)
    shutdown_event.set()
    await task

    assert consumed == [job.id]
    assert len(asyncio.all_tasks(loop)) == before


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_producer_stop_leaves_no_pending_tasks(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []
    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    task = _start_consumer_for_loop(kind, deps, queue, shutdown_event, monkeypatch, consumed.append)
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    job = _make_job()
    queue.put_nowait(job)
    deps.producer_stop_event.set()
    await task

    assert consumed == []
    assert queue.qsize() == 0, "the queue get and drain signal must complete in the same turn"
    assert len(asyncio.all_tasks(loop)) == before


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_cancel_while_idle_leaves_no_pending_tasks(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []
    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    task = _start_consumer_for_loop(kind, deps, queue, shutdown_event, monkeypatch, consumed.append)
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert consumed == []
    assert len(asyncio.all_tasks(loop)) == before


@pytest.mark.parametrize("kind", ["stub", "di"])
async def test_consumer_loop_dispatch_failure_leaves_no_pending_tasks(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    deps = _stub_deps()
    queue: asyncio.Queue[JobRow] = asyncio.Queue()
    job = _make_job()
    queue.put_nowait(job)
    shutdown_event = asyncio.Event()
    consumed: list[JobId] = []
    loop = asyncio.get_running_loop()
    before = len(asyncio.all_tasks(loop))

    def _on_consumed(job_id: JobId) -> None:
        consumed.append(job_id)
        shutdown_event.set()

    task = _start_consumer_for_loop(
        kind,
        deps,
        queue,
        shutdown_event,
        monkeypatch,
        _on_consumed,
        fail_dispatch=True,
    )
    await task

    assert consumed == [job.id]
    assert len(asyncio.all_tasks(loop)) == before

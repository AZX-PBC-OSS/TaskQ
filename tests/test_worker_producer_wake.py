"""Producer slot-refill wake and poll-jitter pins.

Two dispatch-loop latencies these pins hold:

* Slot refill under saturation - when every consumer slot is busy and the
  local queue is full, the producer waits on the slot-freed event the
  consumer loops set on every real slot release: any exit path that
  lowers active jobs plus claim intents (a completion's deregister, an
  early release's resolve_claim), bounded by the fallback interval so a
  never-set event cannot park the producer. A queue-to-intent take
  (``local_queue.get()`` + ``mark_claimed()``) moves a slot between the
  two counters and changes net availability by zero, so it signals
  nothing - a saturated producer woken on a take would only re-park.
  Waking on a slot-release event is the mechanism to remove latency when
  slots free: the producer claims the next job the instant a slot
  releases, not after waiting out a poll interval.
* Fallback poll jitter - an idle fleet polling the same interval in
  phase re-synchronizes after any transient event into periodic DB load
  spikes; the empty-dispatch wait is jittered ±10% to spread the fleet's
  polls across the interval rather than ticking in unison, seeded
  per-producer like the retry RNG.

Timing is deliberately not the gate: the wake pin asserts the producer
needed no poll sleep at all (a sleep recorder - the event wake is
µs-fast while a poll wake lands anywhere inside the interval, so a
timing race would flake exactly on the distinction under test), and the
jitter pins assert on seeded RNG draws, which are deterministic.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import time
import types
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock, patch

import asyncpg
import pytest
import structlog.testing
from pydantic import BaseModel

from taskq._di import ProviderRegistry
from taskq._di.scope import Scope
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import Backend, JobId, JobRow
from taskq.backend.clock import Clock, SystemClock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.retry import RetryPolicy
from taskq.testing.actor import FakeBackend, as_backend
from taskq.testing.assertions import wait_for_condition
from taskq.testing.clock import FakeClock
from taskq.testing.jobs import make_job_row
from taskq.worker import run as run_mod
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import JobDmlWindow
from taskq.worker.dispatch import SlotPoolAcquireError
from taskq.worker.run import (
    _POLL_JITTER_FRACTION,
    _SLOT_REFILL_POLL_SECONDS,
    _jittered_poll_interval,
    consumer_loop_stub,
    di_consumer_loop,
    producer_loop,
)
from taskq.workflows._worker_execution import (
    FlowExecution,
    WorkflowBodyUnresolvableError,
    WorkflowRootMissingError,
)
from tests._di_scopes import BootstrappedScopes, scope_settings
from tests._ns_patch import module_ns_proxy

_PROMPT_WAKE_BOUND_S = 1.0
_EPS = 1e-9


class _ProducerWakePayload(BaseModel):
    value: int = 0


class _NoopPool:
    """asyncpg.Pool stand-in for the producer's exit hand-back.

    The producer hands its held rows back on the drain path's way out
    (``drain_local_queue_to_pending``); these tests drive the loop with a
    namespace deps, so the pool answers the one bounded statement with an
    empty UPDATE tag.
    """

    class _Conn:
        async def __aenter__(self) -> _NoopPool._Conn:
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def execute(self, *_args: object) -> str:
            return "UPDATE 0"

    def acquire(self, *, timeout: float | None = None) -> _NoopPool._Conn:
        return self._Conn()


def _producer_deps(
    *, poll_interval: float = 5.0, maxsize: int = 1, pooled: bool = False
) -> SimpleNamespace:
    settings = SimpleNamespace(
        queues=["default"],
        lock_lease=30.0,
        notify_enabled=False,
        poll_interval=poll_interval,
        notify_poll_interval=poll_interval,
        max_concurrency=maxsize,
        schema_name="taskq",
        pg_is_pooled=pooled,
    )
    liveness = SimpleNamespace(tick=lambda *args, **kwargs: None, forget=lambda *a, **k: None)
    # A real registry backs the claim-coverage marks: the producer's
    # mark_enqueued lands here, and the tests read queued_ids() through
    # the same object.
    registry = ActiveJobRegistry()
    return SimpleNamespace(
        settings=settings,
        liveness=liveness,
        # `all` feeds the drain-path hand-back; `count` the producer's
        # availability accounting. Tests that need a live count
        # override it on the namespace.
        active_jobs=SimpleNamespace(
            all=list,
            count=lambda: 0,
            intent_count=lambda: 0,
            mark_enqueued=registry.mark_enqueued,
            queued_ids=registry.queued_ids,
            mark_claimed=registry.mark_claimed,
            held_ids=registry.held_ids,
            held_claims=registry.held_claims,
            queued_claims=registry.queued_claims,
        ),
        disowned_jobs=set(),
        job_dml_window=JobDmlWindow(),
        dispatcher_pool=_NoopPool(),
        redis_client=None,
        progress_buffers={},
    )


class _RecordingBackend:
    """dispatch_batch that records call times and answers from a list."""

    def __init__(self, jobs: list[JobRow] | None = None) -> None:
        self.jobs = jobs if jobs is not None else []
        self.dispatch_calls: list[float] = []

    async def dispatch_batch(
        self,
        *,
        worker_id: object,
        queues: object,
        limit: int,
        lock_lease: object,
    ) -> list[JobRow]:
        self.dispatch_calls.append(time.monotonic())
        if self.jobs and limit > 0:
            return [self.jobs.pop(0)]
        return []


class _RaisingBackend:
    """dispatch_batch that raises a fixed exception every round and
    counts the rounds - the pooler-remap storm's stand-in."""

    def __init__(self, exc: Exception) -> None:
        self.exc = exc
        self.rounds = 0

    async def dispatch_batch(
        self,
        *,
        worker_id: object,
        queues: object,
        limit: int,
        lock_lease: object,
    ) -> list[JobRow]:
        self.rounds += 1
        raise self.exc


# ── Slot refill: the producer wakes on the consumer's release ───────────


async def test_slot_release_wakes_the_saturated_producer_without_a_poll_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A saturated producer (all slots busy, local queue full) claims the
    next job on the consumer's slot-release event - without any poll
    sleep. The sleep recorder is the gate: an event wake needs no timer,
    while a poll-loop producer must sleep inside the interval to notice
    the freed slot, which is exactly the fallback-poll claim latency this
    seam removes.

    The fallback bound is patched to 3600 s so a producer that missed
    the set entirely cannot pass by waking on the old 100 ms cadence -
    it would hang and fail the prompt-wait wait, loudly.
    """
    backend = _RecordingBackend(jobs=[make_job_row(status="pending") for _ in range(3)])
    deps = _producer_deps(poll_interval=5.0, maxsize=1)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(make_job_row(status="pending"))  # saturated: queue full, no consumer

    slot_freed = asyncio.Event()
    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()

    # (calling task, duration): the patch is global to the asyncio module,
    # so the test's own waits and the wait helper's polls land here too -
    # filtered by task identity, the producer's own waits are the gate.
    # Signature mirrors asyncio.sleep(delay, result): a narrower double would
    # keep passing after the real signature changes.
    sleeps: list[tuple[object, float]] = []
    real_sleep = asyncio.sleep

    async def _recording_sleep(delay: float, result: object = None) -> object:
        # Record, then yield once without sleeping the delay: the producer
        # keeps cycling so the test coroutine stays scheduled, while the
        # recorder still sees every timer-based wait.
        sleeps.append((asyncio.current_task(), delay))
        await real_sleep(0)
        return result

    monkeypatch.setattr(run_mod, "_SLOT_REFILL_POLL_SECONDS", 3600.0, raising=False)
    # Patch where the name is looked up - run.py's own ``asyncio`` binding -
    # not through to the global asyncio module (tests/_ns_patch.py).
    monkeypatch.setattr(run_mod, "asyncio", module_ns_proxy(asyncio, sleep=_recording_sleep))

    task = asyncio.create_task(
        producer_loop(
            deps,  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in for WorkerDeps, the established producer-loop unit pattern (tests/test_watchdog_safety.py).
            local_queue,
            shutdown_event,
            stop_event,
            backend=cast(Backend, backend),
            worker_id=new_uuid(),
            slot_freed_event=slot_freed,
        )
    )
    try:
        await asyncio.sleep(0.05)
        assert backend.dispatch_calls == [], "a saturated producer must not dispatch"

        # The consumer-side release: the event the consumer loop sets
        # when a claim's occupancy ends. The set itself is the release
        # signal; the get() that preceded it is not the release point.
        await local_queue.get()
        released_at = time.monotonic()
        slot_freed.set()

        await wait_for_condition(
            lambda: len(backend.dispatch_calls) >= 1,
            description="dispatch after slot release",
            timeout=2.0,
        )

        assert backend.dispatch_calls[0] - released_at < _PROMPT_WAKE_BOUND_S, (
            "the slot-release event must wake the producer promptly - a "
            "producer still waiting out a poll interval after a slot freed "
            "is the latency this seam exists to remove"
        )
        producer_sleeps = [duration for caller, duration in sleeps if caller is task]
        assert producer_sleeps == [], (
            f"the saturated producer slept {producer_sleeps} - the slot-release "
            "wake is not working; the producer is back to timer-polling while "
            "consumers wait for the next claim"
        )
    finally:
        # The 3600 s bound makes a clean stop-event exit take an hour;
        # cancelling is this test's own cleanup, not production behaviour
        # (the real bound is 1 s).
        stop_event.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_saturated_producer_still_notices_stop_within_the_fallback_bound() -> None:
    """The saturation wait is bounded, not bare: with no consumer ever
    setting the event, a stop must still be noticed within the fallback
    interval - a bare ``event.wait()`` parks the producer until a
    consumer acts and the drain path stalls."""
    backend = _RecordingBackend()
    deps = _producer_deps(poll_interval=5.0, maxsize=1)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(make_job_row(status="pending"))

    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()

    task = asyncio.create_task(
        producer_loop(
            deps,  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in, as above.
            local_queue,
            shutdown_event,
            stop_event,
            backend=cast(Backend, backend),
            worker_id=new_uuid(),
        )
    )
    await asyncio.sleep(0.05)
    assert backend.dispatch_calls == []

    stop_event.set()
    await asyncio.wait_for(task, timeout=_SLOT_REFILL_POLL_SECONDS * 5)


async def test_saturated_producer_refill_fallback_is_one_second(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A saturated worker's only timer-based refill check uses the 1 s
    safety cadence, not the retired 100 ms poll. The clock boundary is
    doubled so three fallback expiries are deterministic and immediate;
    no wall-clock timing assertion is involved."""
    backend = _RecordingBackend()
    deps = _producer_deps(maxsize=1)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(make_job_row(status="pending"))
    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()
    fallback_timeouts: list[float] = []
    real_wait_for = asyncio.wait_for

    async def _expire_fallback_immediately(
        awaitable: object,
        timeout: float,  # noqa: ASYNC109  # Why: this double mirrors asyncio.wait_for's signature and delegates to its real wait/cancel cleanup.
    ) -> object:
        fallback_timeouts.append(timeout)
        if len(fallback_timeouts) == 3:
            stop_event.set()
        # A zero timeout drives the real wait/cancel cleanup without
        # spending the recorded production interval.
        return await real_wait_for(cast(Any, awaitable), timeout=0)

    monkeypatch.setattr(
        run_mod,
        "asyncio",
        module_ns_proxy(asyncio, wait_for=_expire_fallback_immediately),
    )

    await producer_loop(
        deps,  # type: ignore[arg-type]  # Why: the established producer-loop namespace stand-in.
        local_queue,
        shutdown_event,
        stop_event,
        backend=cast(Backend, backend),
        worker_id=new_uuid(),
    )

    assert fallback_timeouts == [1.0, 1.0, 1.0]
    assert backend.dispatch_calls == [], "a saturated worker must not run a claim round"


# ── Slot refill: the consumer loops signal the release point ────────────


def _record_wake_accounting(
    slot_freed: asyncio.Event, active_jobs: ActiveJobRegistry
) -> list[tuple[int, int]]:
    """Capture registered/intent occupancy at every release signal."""
    wake_accounting: list[tuple[int, int]] = []
    original_set = slot_freed.set

    def _recording_set() -> None:
        wake_accounting.append((active_jobs.count(), active_jobs.intent_count()))
        original_set()

    slot_freed.set = _recording_set  # type: ignore[method-assign]  # Why: the test witness observes the real event's transition without replacing its wait/wake behavior.
    return wake_accounting


async def test_di_consumer_loop_signals_slot_release_on_the_release_not_the_take() -> None:
    """The production consumer loop signals the slot-freed event on the
    release, not the take: driven through the actor-not-found branch
    (the loop's full race/get/processing shape with no DI scaffolding),
    the event is still unset once the take has moved the slot from the
    queue to the claim intent (get + mark_claimed, net availability
    unchanged), and set once the release write's resolve_claim ends the
    claim's occupancy. Signalling at the take would wake a saturated
    producer only to re-park it.
    """
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    process_scope = SimpleNamespace(get=lambda t: clock if t is Clock else None)
    shutdown_event = asyncio.Event()
    snoozed: list[JobId] = []
    event_at_release_write: list[bool] = []

    class _SnoozingBackend:
        async def mark_snoozed(
            self,
            job_id: JobId,
            worker_id: object,
            delay: object,
            *,
            metadata_update: dict[str, object] | None = None,
            progress_seq: int = 0,
            outcome: str = "snoozed",
            denial_reason: str = "capacity",
            attempt: int | None = None,
            claim_epoch: int | None = None,
        ) -> str:
            snoozed.append(job_id)
            event_at_release_write.append(slot_freed.is_set())
            shutdown_event.set()  # one job is enough - exit after it
            return "scheduled"

    job = make_job_row(status="pending")
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(job)

    slot_freed = asyncio.Event()

    await asyncio.wait_for(
        di_consumer_loop(
            # The loop reads the draining signal off deps on every
            # iteration (the consumer stop-pulling gate) and records the
            # claim intent on active_jobs at the take, resolving it on the
            # actor-not-found release; the rest of deps is unused here.
            SimpleNamespace(
                producer_stop_event=asyncio.Event(),
                active_jobs=ActiveJobRegistry(),
                disowned_jobs=set(),
                drain_failures=0,
                settings=SimpleNamespace(),
                redis_client=None,
                progress_buffers={},
            ),  # type: ignore[arg-type]  # Why: minimal stand-in carrying the fields the loop reads on this path; the signature still requires the full WorkerDeps.
            local_queue,
            shutdown_event,
            backend=cast(Backend, _SnoozingBackend()),  # type: ignore[arg-type]  # Why: structural stand-in satisfying the mark_snoozed call the loop makes.
            worker_id=new_uuid(),
            registry=cast(Any, SimpleNamespace()),
            process_scope=cast(Any, process_scope),
            thread_scope=cast(Any, SimpleNamespace()),
            loop_scope=cast(Any, SimpleNamespace()),
            actor_registry={},
            enqueuer=cast(Any, Mock()),
            slot_freed_event=slot_freed,
        ),
        timeout=2.0,
    )

    assert snoozed == [job.id], "the loop must have processed the job it took"
    assert event_at_release_write == [False], (
        "the take (get + mark_claimed) moved the slot from the queue to "
        "the claim intent - net availability unchanged, so the event must "
        "still be unset when the release write runs; signalling at the "
        "take wakes a saturated producer only to re-park it"
    )
    assert slot_freed.is_set(), (
        "the consumer loop did not signal the slot release at the "
        "resolve_claim that ended the claim's occupancy - a saturated "
        "producer polls on the fallback cadence instead of claiming the "
        "moment this loop freed a slot"
    )


async def test_di_consumer_loop_signals_after_vanilla_actor_completion() -> None:
    """A vanilla actor's successful completion emits exactly one wake,
    after both its registration and take intent have left the registry.
    The actor body itself observes no take-side signal."""
    from taskq.worker.deps import WorkerDeps

    slot_freed = asyncio.Event()
    event_in_actor: list[bool] = []

    async def _actor(payload: _ProducerWakePayload) -> None:
        event_in_actor.append(slot_freed.is_set())

    actor_ref = ActorRef(
        name="test_actor",
        queue="default",
        fn=_actor,
        wants_ctx=False,
        dependencies={},
        payload_type=_ProducerWakePayload,
        result_adapter=None,
        retry=RetryPolicy(),
        result_ttl=None,
        rate_limits=[],
        reservations=[],
    )
    backend = FakeBackend()
    deps = WorkerDeps(  # type: ignore[arg-type]  # Why: the in-memory backend and scopes need no real pools on this dispatch path.
        settings=scope_settings(),
        dispatcher_pool=object(),
        heartbeat_pool=object(),
        worker_pool=object(),
        notify_conn=None,
        leader_conn=None,
    )
    wake_accounting = _record_wake_accounting(slot_freed, deps.active_jobs)
    job = make_job_row(payload={"value": 1})
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(job)
    shutdown_event = asyncio.Event()
    di_registry = ProviderRegistry()
    di_registry.register_value(Clock, Scope.PROCESS, SystemClock())

    async with BootstrappedScopes(di_registry) as scopes:
        loop_task = asyncio.create_task(
            di_consumer_loop(
                deps,
                local_queue,
                shutdown_event,
                backend=as_backend(backend),
                worker_id=new_uuid(),
                registry=di_registry,
                process_scope=scopes.process_scope,
                thread_scope=scopes.thread_scope,
                loop_scope=scopes.loop_scope,
                actor_registry={"test_actor": actor_ref},
                enqueuer=SubJobEnqueuer(
                    backend=as_backend(backend), loop_scope_resolved=None, worker_pool=None
                ),
                slot_freed_event=slot_freed,
            )
        )
        try:
            await wait_for_condition(
                lambda: bool(backend.mark_succeeded_calls) and slot_freed.is_set(),
                description="vanilla actor completed and signalled its release",
                timeout=2.0,
            )
        finally:
            shutdown_event.set()
            await asyncio.wait_for(loop_task, timeout=2.0)

    assert len(backend.mark_succeeded_calls) == 1
    assert event_in_actor == [False]
    assert wake_accounting == [(0, 0)]


async def test_consumer_loop_stub_signals_slot_release_on_the_release_not_the_take() -> None:
    """The stub consumer signals the event on the release, not the take:
    unset once the take has moved the slot into the claim intent (net
    availability unchanged), set once the finally's resolve/deregister
    end the claim's occupancy (the bootstrap wires one event into
    whichever consumer loop it spawns)."""
    from taskq.worker.deps import WorkerDeps

    deps = WorkerDeps(  # type: ignore[arg-type]  # Why: real ActiveJobRegistry via the default factory; pools and settings are never touched on the stub path.
        settings=SimpleNamespace(),
        dispatcher_pool=object(),
        heartbeat_pool=object(),
        worker_pool=object(),
        notify_conn=None,
        leader_conn=None,
    )
    shutdown_event = asyncio.Event()
    event_at_terminal_write: list[bool] = []

    class _StubBackend:
        async def mark_succeeded(
            self,
            job_id: object,
            worker_id: object,
            result: object,
            fallback_result_ttl: object = None,
            *,
            attempt: int | None = None,
            claim_epoch: int | None = None,
        ) -> bool:
            event_at_terminal_write.append(slot_freed.is_set())
            shutdown_event.set()  # exit after one job
            return True

    job = make_job_row(status="pending")
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(job)

    slot_freed = asyncio.Event()

    await asyncio.wait_for(
        consumer_loop_stub(
            deps,
            local_queue,
            shutdown_event,
            backend=cast(Backend, _StubBackend()),  # type: ignore[arg-type]  # Why: structural stand-in satisfying mark_succeeded.
            worker_id=new_uuid(),
            stub_work_timeout=0.01,
            slot_freed_event=slot_freed,
        ),
        timeout=2.0,
    )

    assert event_at_terminal_write == [False], (
        "the take (get + mark_claimed) moved the slot from the queue to "
        "the claim intent - net availability unchanged, so the event must "
        "still be unset when the terminal write runs"
    )
    assert slot_freed.is_set(), (
        "the stub consumer did not signal the slot release at the "
        "resolve/deregister that ended the claim's occupancy"
    )


async def test_consumer_loop_stub_carries_actor_defaults_into_the_job_context() -> None:
    """The stub's production construction site gives ``ctx.jobs`` the
    configured actor-defaults mode rather than silently using ``literal``."""
    from taskq.worker.deps import WorkerDeps

    deps = WorkerDeps(  # type: ignore[arg-type]  # Why: the stub path uses no pools, and its settings reads are limited to enqueue behaviour.
        settings=SimpleNamespace(actor_defaults="stored"),
        dispatcher_pool=object(),
        heartbeat_pool=object(),
        worker_pool=object(),
        notify_conn=None,
        leader_conn=None,
    )
    shutdown_event = asyncio.Event()
    observed_actor_defaults: list[str] = []

    class _StubBackend:
        async def mark_succeeded(
            self,
            job_id: object,
            worker_id: object,
            result: object,
            fallback_result_ttl: object = None,
            *,
            attempt: int | None = None,
            claim_epoch: int | None = None,
        ) -> bool:
            entry = deps.active_jobs.get(cast(JobId, job_id))
            assert entry is not None
            observed_actor_defaults.append(entry.ctx.jobs.actor_defaults)
            shutdown_event.set()
            return True

    job = make_job_row(status="pending")
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(job)

    await asyncio.wait_for(
        consumer_loop_stub(
            deps,
            local_queue,
            shutdown_event,
            backend=cast(Backend, _StubBackend()),  # type: ignore[arg-type]  # Why: structural stand-in satisfying mark_succeeded.
            worker_id=new_uuid(),
            stub_work_timeout=0.01,
        ),
        timeout=2.0,
    )

    assert observed_actor_defaults == ["stored"]


# ── Flow-path slot releases: every exit door signals the producer ──────


class _FlowReleaseBackend:
    """The release writes the flow doors make: a snooze that always
    lands ('scheduled' — no operator cancel is in play, so the fenced
    cancel fall-through never runs) and the generic cancel writer."""

    def __init__(self, shutdown_event: asyncio.Event) -> None:
        self.snoozed: list[object] = []
        self._shutdown_event = shutdown_event

    async def mark_snoozed(
        self,
        job_id: object,
        worker_id: object,
        delay: object,
        *,
        metadata_update: dict[str, object] | None = None,
        progress_seq: int = 0,
        attempt: int | None = None,
        claim_epoch: int | None = None,
        outcome: str = "snoozed",
        denial_reason: str = "capacity",
    ) -> str:
        self.snoozed.append(job_id)
        self._shutdown_event.set()
        return "scheduled"

    async def mark_cancelled(self, job_id: object, worker_id: object) -> bool:
        return True


#: A flow door's own arm fingerprint: the door's log events, its release
#: writes, and whether it disowned the row. No two of the five arms share
#: one triple, so a door that collapses into a sibling arm (an exception
#: built with the wrong signature, a seam vocabulary drift) fails loudly
#: instead of quietly pinning a different release path and leaving the
#: named one undefended.
_FlowArm = tuple[tuple[str, ...], int, bool]


def _flow_door_events(captured: list[dict[str, Any]]) -> tuple[str, ...]:
    """The consumer's flow-door log events, in order: each arm's own name."""
    return tuple(
        str(entry["event"])
        for entry in captured
        if str(entry.get("event", "")).startswith(("dispatch-flow", "dispatch-workflow"))
    )


async def _drive_one_flow_job_through_di_loop(
    door: Any | None,
    *,
    rate_limit_registry: RateLimitRegistry | None = None,
    job_metadata: dict[str, object] | None = None,
) -> tuple[asyncio.Event, list[tuple[int, int]], _FlowReleaseBackend, Any]:
    """Drive one flow row through the real consumer loop. *door* is the
    patched execution boundary; a denying rate-limit registry can instead
    stop the row before that boundary. Return the release event, occupancy
    at each signal, the release-write witness, and the deps the loop ran
    against (the disown record each arm writes)."""
    from taskq.worker.deps import WorkerDeps

    slot_freed = asyncio.Event()
    shutdown_event = asyncio.Event()
    deps = WorkerDeps(  # type: ignore[arg-type]  # Why: real registry/gate/shutdown defaults via the factories; only the settings fields the flow paths read are supplied, and the pools are never dialed on these paths.
        settings=SimpleNamespace(
            schema_name="taskq",
            default_start_to_close=30.0,
            dispatcher_command_timeout=5.0,
            max_concurrency=1,
            # The flow door threads the worker's claim lease into the runner
            # (a caller-owned emit re-stamps the source's lease with it).
            lock_lease=60.0,
        ),
        dispatcher_pool=object(),
        heartbeat_pool=object(),
        worker_pool=object(),
        notify_conn=None,
        leader_conn=None,
    )
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    wake_accounting = _record_wake_accounting(slot_freed, deps.active_jobs)

    seam = types.ModuleType("wf-exec-seam-stub")

    async def _execute(**kwargs: object) -> object:
        assert door is not None, "a denied row must never reach the execution door"
        return await door(shutdown_event)

    async def _read_header(*args: object, **kwargs: object) -> None:
        return None

    seam.execute_flow_job = _execute  # type: ignore[attr-defined]  # Why: the module stand-in installs the real seam's own name — the stub's dynamism is the subject, not a type surprise.
    seam.read_claimed_flow_header = _read_header  # type: ignore[attr-defined]  # Why: isolates the consumer-wake unit test from Postgres; unguarded flow header.
    seam.WorkflowRootMissingError = WorkflowRootMissingError  # type: ignore[attr-defined]  # Why: the stub's exception vocabulary is copied VERBATIM from the real seam (the identity law the loop's except arms read).
    seam.WorkflowBodyUnresolvableError = WorkflowBodyUnresolvableError  # type: ignore[attr-defined]  # Why: as above.

    job = make_job_row(status="pending")
    job.metadata["flow_id"] = str(new_uuid())
    job.metadata.update(job_metadata or {})
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    await local_queue.put(job)

    backend = _FlowReleaseBackend(shutdown_event)
    with patch.object(run_mod, "_workflow_execution_seam", return_value=seam):
        await asyncio.wait_for(
            di_consumer_loop(
                deps,
                local_queue,
                shutdown_event,
                backend=cast(Backend, backend),
                worker_id=new_uuid(),
                registry=cast(Any, SimpleNamespace()),
                process_scope=cast(
                    Any, SimpleNamespace(get=lambda t: clock if t is Clock else None)
                ),
                thread_scope=cast(Any, SimpleNamespace()),
                loop_scope=cast(
                    Any,
                    SimpleNamespace(
                        resolved_cache=lambda: SimpleNamespace(
                            get=lambda t: rate_limit_registry if t is RateLimitRegistry else None
                        )
                    ),
                ),
                actor_registry={},
                enqueuer=cast(Any, Mock()),
                slot_freed_event=slot_freed,
            ),
            timeout=10.0,
        )
    return slot_freed, wake_accounting, backend, deps


async def _completing_door(shutdown_event: asyncio.Event) -> object:
    shutdown_event.set()  # one job is enough - exit after it
    return FlowExecution(outcome="succeeded", step_key="s", workflow_name="w", flow_id="f")


def _failing_door(exc_factory: Any) -> Any:
    """A door that parks/fails the job: raises *exc_factory()* (the
    root-missing, body-unresolvable, pool, and generic failure shapes)
    after marking the iteration done."""

    async def _door(shutdown_event: asyncio.Event) -> object:
        shutdown_event.set()  # one job is enough - exit after it
        raise exc_factory()

    return _door


@pytest.mark.parametrize(
    ("door_name", "door", "arm"),
    [
        # Normal completion: the door returns the execution tail's record.
        pytest.param("flow-completion", _completing_door, ((), 0, False), id="flow-completion"),
        pytest.param(
            "workflow-root-missing",
            # The real raise site's own construction: the execution-door
            # seat's (flow_id, parent_id, seat) signature.
            _failing_door(
                lambda: WorkflowRootMissingError("flow-id", "parent-id", seat="execution-door")
            ),
            (("dispatch-workflow-root-missing",), 1, False),
            id="workflow-root-missing",
        ),
        pytest.param(
            "workflow-body-unresolvable",
            _failing_door(lambda: WorkflowBodyUnresolvableError("the stamped name")),
            (("dispatch-workflow-body-unresolvable",), 1, False),
            id="workflow-body-unresolvable",
        ),
        pytest.param(
            "flow-slot-pool-acquire-error",
            # The real raise site's own construction: acquire_timeout is a
            # required keyword. Building it bare raises TypeError, which the
            # generic arm catches - the param would then pin the wrong door.
            _failing_door(lambda: SlotPoolAcquireError(acquire_timeout=1.0)),
            ((), 0, True),
            id="flow-slot-pool-acquire-error",
        ),
        pytest.param(
            "flow-generic-door-failure",
            _failing_door(lambda: ConnectionError("the door's pool died")),
            (("dispatch-flow-failed",), 0, False),
            id="flow-generic-door-failure",
        ),
    ],
)
async def test_flow_exit_paths_signal_the_slot_release(
    door_name: str, door: Any, arm: _FlowArm
) -> None:
    """Every flow-door exit path that releases a claimed slot — normal
    completion, the root-missing and body-unresolvable parks, the pool
    acquire failure, and the generic door failure — signals the
    slot-freed event, so a saturated producer claims the freed slot
    immediately instead of waiting out the 1 s fallback poll. Each door
    is pinned to its OWN arm as well: every arm sets the event, so a door
    that lands in a sibling's handler would still pass and leave the
    release path it names with no coverage at all."""
    with structlog.testing.capture_logs() as captured:
        slot_freed, wake_accounting, backend, deps = await _drive_one_flow_job_through_di_loop(door)
    expected_events, expected_snoozes, expected_disown = arm
    reached = _flow_door_events(captured)
    assert reached == expected_events, (
        f"the {door_name} door reached {reached}, not {expected_events} - it is "
        "exercising a sibling arm, so the release path this param names is "
        "undefended (deleting that arm's signal would stay green)"
    )
    assert len(backend.snoozed) == expected_snoozes, (
        f"the {door_name} arm wrote {backend.snoozed}, expected {expected_snoozes} release(s)"
    )
    assert bool(deps.disowned_jobs) is expected_disown, (
        f"the {door_name} arm left disowned_jobs={sorted(str(j) for j in deps.disowned_jobs)}"
    )
    assert slot_freed.is_set(), (
        f"the {door_name} exit released the claim but never signalled the "
        "slot-freed event - a saturated producer would stall for the "
        "fallback poll interval after this path freed a slot"
    )
    assert wake_accounting == [(0, 0)], (
        f"the {door_name} wake fired before the claim's occupancy settled: "
        f"{wake_accounting}; a producer can otherwise re-park on the stale "
        "intent and miss the release until the fallback poll"
    )


async def test_flow_rate_limit_denial_signals_after_the_claim_release() -> None:
    """A real in-memory bucket is exhausted before the flow row arrives,
    so its denial takes the pre-execution release arm. That arm must emit
    one wake only after the denied row's claim intent is gone."""
    clock = FakeClock(datetime(2025, 1, 1, tzinfo=UTC))
    registry = RateLimitRegistry()
    registry.register(TokenBucket("flow-denial", 1, 0, backend="memory"))
    holder = await registry.acquire_for_actor(
        rate_limits=["flow-denial"],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        clock=clock,
    )
    assert holder, "the fixture must hold the bucket's only token"

    slot_freed, wake_accounting, backend, _deps = await _drive_one_flow_job_through_di_loop(
        None,
        rate_limit_registry=registry,
        job_metadata={"rate_limits": ["flow-denial"]},
    )

    assert len(backend.snoozed) == 1, "the denied row must take the release/snooze arm"
    assert slot_freed.is_set()
    assert wake_accounting == [(0, 0)]


def test_jittered_poll_interval_stays_within_the_jitter_band() -> None:
    """Every draw stays inside ±_POLL_JITTER_FRACTION of the configured
    interval - jitter spreads the fleet, it never lengthens or shortens
    the cadence beyond the band."""
    rng = random.Random(1234)
    interval = 5.0
    lo = interval * (1.0 - _POLL_JITTER_FRACTION) - _EPS
    hi = interval * (1.0 + _POLL_JITTER_FRACTION) + _EPS
    draws = [_jittered_poll_interval(interval, rng) for _ in range(1000)]
    assert all(lo <= d <= hi for d in draws)
    assert len(set(draws)) > 1, "jitter must actually vary, not return the interval"


def test_same_settings_different_producers_draw_different_waits() -> None:
    """Two producers with identical settings draw different wait
    sequences: each carries its own RNG (seeded from the OS entropy pool
    in production), so an idle fleet dephases instead of ticking in
    unison. Seeded RNGs make the pin deterministic - fixed seeds, fixed
    (distinct) sequences."""
    interval = 5.0
    lo = interval * (1.0 - _POLL_JITTER_FRACTION) - _EPS
    hi = interval * (1.0 + _POLL_JITTER_FRACTION) + _EPS

    waits_a = [_jittered_poll_interval(interval, random.Random(1)) for _ in range(20)]
    waits_b = [_jittered_poll_interval(interval, random.Random(2)) for _ in range(20)]

    assert waits_a != waits_b, (
        "two producers with the same settings produced identical wait "
        "sequences - the fleet polls in lockstep and any transient event "
        "re-synchronizes it into periodic DB load spikes"
    )
    assert all(lo <= w <= hi for w in waits_a + waits_b)


async def test_producer_loop_poll_waits_are_jittered_not_fixed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The loop itself sleeps the jittered interval, not the configured
    constant: every empty-dispatch wait lands somewhere inside the band,
    and no two consecutive waits are the same fixed value."""
    poll_interval = 0.05
    backend = _RecordingBackend()
    deps = _producer_deps(poll_interval=poll_interval, maxsize=4)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=4)
    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()

    sleeps: list[float] = []
    real_sleep = asyncio.sleep

    async def _recording_sleep(delay: float, result: object = None) -> object:
        # Signature mirrors asyncio.sleep(delay, result) - the
        # signature-drift guard fails narrower doubles. Records, then
        # yields once without sleeping the delay so the producer keeps
        # cycling and this test's await still returns.
        sleeps.append(delay)
        await real_sleep(0)
        if len(sleeps) >= 6:
            stop_event.set()
        return result

    monkeypatch.setattr(run_mod, "asyncio", module_ns_proxy(asyncio, sleep=_recording_sleep))

    await producer_loop(
        deps,  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in, as above.
        local_queue,
        shutdown_event,
        stop_event,
        backend=cast(Backend, backend),
        worker_id=new_uuid(),
        rng=random.Random(42),
    )

    assert len(sleeps) >= 5, "the producer must have waited between empty polls"
    lo = poll_interval * (1.0 - _POLL_JITTER_FRACTION) - _EPS
    hi = poll_interval * (1.0 + _POLL_JITTER_FRACTION) + _EPS
    assert all(lo <= d <= hi for d in sleeps), (
        f"poll waits {sleeps} fall outside the ±{_POLL_JITTER_FRACTION:.0%} "
        f"band around {poll_interval}s"
    )
    assert len(set(sleeps)) > 1, (
        f"every poll wait was the same value {sleeps[0]} - the fallback poll "
        "lost its jitter and an idle fleet ticks in lockstep"
    )


# ── Pooler-remap dispatch errors: the pooled gate at the dispatch round ──


async def _run_producer_over_raising_backend(
    monkeypatch: pytest.MonkeyPatch,
    *,
    pooled: bool,
) -> list[Any]:
    """Drive producer_loop until a raising backend has failed 3 rounds.

    Returns every captured log record. The real poll sleep is replaced by
    a recorder that raises the stop flag once the round count is met, so
    the test terminates deterministically without timing sleeps.
    """
    backend = _RaisingBackend(
        asyncpg.InvalidSQLStatementNameError("unnamed prepared statement does not exist")
    )
    deps = _producer_deps(poll_interval=0.05, maxsize=1, pooled=pooled)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()

    real_sleep = asyncio.sleep

    async def _round_counting_sleep(delay: float, result: object = None) -> object:
        if backend.rounds >= 3:
            stop_event.set()
        await real_sleep(0)
        return result

    monkeypatch.setattr(run_mod, "asyncio", module_ns_proxy(asyncio, sleep=_round_counting_sleep))

    with structlog.testing.capture_logs() as captured:
        await producer_loop(
            deps,  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in for WorkerDeps, the established producer-loop unit pattern.
            local_queue,
            shutdown_event,
            stop_event,
            backend=cast(Backend, backend),
            worker_id=new_uuid(),
        )
    return captured


async def test_pooler_remap_error_degrades_quietly_under_pooled_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SQLSTATE 26000 from a transaction-mode pooler is a warning plus a
    retry next tick, not a loud dispatch-batch-error per round.

    With the pooled topology declared (TASKQ_PG_IS_POOLED), a pooler remap
    that split a prepared statement's Parse from its Bind degrades the
    round quietly: every round stays on the record as
    dispatch-batch-transient and the loud exception-level record never
    fires.
    """
    captured = await _run_producer_over_raising_backend(monkeypatch, pooled=True)

    transient = [e for e in captured if e.get("event") == "dispatch-batch-transient"]
    assert len(transient) >= 3, f"every failed round is on the record: {captured}"
    assert all(e["log_level"] == "warning" for e in transient), (
        f"the degradation must be quiet, not exception-level: {transient}"
    )
    assert all(e.get("error_class") == "InvalidSQLStatementNameError" for e in transient), (
        f"the record names the shape that failed: {transient}"
    )
    assert not [e for e in captured if e.get("event") == "dispatch-batch-error"], (
        f"no loud record under the pooled gate: {captured}"
    )


async def test_remap_error_stays_loud_when_the_pooled_gate_is_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the pooled declaration the same error keeps the loud record.

    On a direct connection 26000 cannot be a pooling artifact: only an
    asyncpg bug produces it, and a bug must stay visible, so the default
    (pooled=False) must never launder the round into a quiet retry.
    """
    captured = await _run_producer_over_raising_backend(monkeypatch, pooled=False)

    loud = [e for e in captured if e.get("event") == "dispatch-batch-error"]
    assert len(loud) >= 3, f"every failed round is loud on a direct DSN: {captured}"
    assert all(e["log_level"] == "error" for e in loud), f"loud means exception-level: {loud}"
    assert not [e for e in captured if e.get("event") == "dispatch-batch-transient"], (
        f"no quiet degradation with the gate closed: {captured}"
    )


# ── The claim's enqueued mark: the lost-batch orphan's fence ─────────────


async def test_claim_marks_enqueued_before_the_queue_put() -> None:
    """Every claimed row is fenced from the heartbeat's lost-claim probe
    from the instant its claim commits: the producer marks it enqueued
    before the first put await, the id stays in queued_ids() while it
    waits in local_queue, and it is invisible to held_ids() (the exit
    hand-back must keep re-pending queued rows). The unfenced claim is
    exactly the dispatch batch whose response died with the connection:
    the probe would disown a row this worker is about to run."""
    # A re-claim, not the first claim: forwarding a constant epoch 1 here
    # would corrupt the pair isolate_self binds for this parked row.
    job = replace(make_job_row(status="pending"), claim_epoch=2)
    backend = _RecordingBackend(jobs=[job])
    deps = _producer_deps(poll_interval=5.0, maxsize=1)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)

    slot_freed = asyncio.Event()
    shutdown_event = asyncio.Event()
    stop_event = asyncio.Event()
    task = asyncio.create_task(
        producer_loop(
            deps,  # type: ignore[arg-type]  # Why: SimpleNamespace stand-in for WorkerDeps, the established producer-loop unit pattern.
            local_queue,
            shutdown_event,
            stop_event,
            backend=cast(Backend, backend),
            worker_id=new_uuid(),
            slot_freed_event=slot_freed,
        )
    )
    try:
        await wait_for_condition(
            lambda: local_queue.qsize() == 1,
            description="the claim lands in the local queue",
            timeout=2.0,
        )
        assert deps.active_jobs.queued_ids() == [job.id], (
            "the claimed row must be fenced as queued from the put onward"
        )
        assert deps.active_jobs.queued_claims() == [(job.id, 2)], (
            "the producer must forward the claim's own epoch, not a first-claim "
            "constant: isolate_self's exclusion names (job_id, claim_epoch)"
        )
        assert job.id not in deps.active_jobs.held_ids()
    finally:
        stop_event.set()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)

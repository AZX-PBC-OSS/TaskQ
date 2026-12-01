"""The `subscribe_wf_emit_capacity` protocol member's lifecycle controls
(RULING_718_DIFF's L-4 as superseded by correction layer 1's C5).

The capacity notification seam is a REQUIRED `Backend` member beside
`subscribe_leader_wake` (no capability probe remains in the leader — a
missing member is a protocol violation, not a warning arm), and both
built-in backends expose the same typed subscription contract:
entering the context manager registers a fresh `asyncio.Event` in the
backend's own subscriber registry, exiting discards it (no stale
subscribers), and delivery is a hint only — the durable pending intents
and the bounded maintenance selection remain the correctness authority
(no LISTEN is invented in-memory; the PG backend's events are set by the
capacity NOTIFY callback's registry walk).

Mutation notes (each control names what going red proves):
* removing the protocol member reds the protocol inventory gates
  (`tests/test_backend_protocol.py`'s exact 52-member set) and the typed
  call in `worker/leader.py` (pyright);
* removing the in-memory implementation or its registry reds the
  in-memory lifecycle control here;
* removing the subscription cleanup (the context manager's exit
  discard) reds the no-stale-subscriber assertions on both backends.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

import pytest

from taskq.backend._protocol import Backend
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.worker import leader as leader_mod
from tests._ns_patch import patch_ns

pytestmark = pytest.mark.integration


class _RecordingLoopProxy:
    """The loop-spelled creation seam's stand-in: ``create_task`` feeds
    the probe's recorder and every other loop attribute delegates to the
    real running loop (the same delegating semantics
    :func:`tests._ns_patch.module_ns_proxy` gives the module proxy).

    Why it exists: ``asyncio.create_task(...)`` and
    ``asyncio.get_running_loop().create_task(...)`` are two spellings of
    the same waiter-task creation. A probe that records only one leaves
    the residual law vacuously green after a refactor to the other — the
    single-spelling probe's own blind spot, closed here.
    """

    def __init__(
        self,
        real: asyncio.AbstractEventLoop,
        record: Callable[..., asyncio.Task[object]],
    ) -> None:
        self._real = real
        self._record = record

    def create_task(self, coro: Coroutine[Any, Any, object], **kwargs: Any) -> asyncio.Task[object]:
        return self._record(coro, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


class TestWfEmitCapacitySubscriptionLifecycle:
    """The typed subscription lifecycle on both built-in backends."""

    def test_protocol_member_is_typed_and_documented(self) -> None:
        """The member sits beside its sibling on the protocol with the
        hint-only contract's docstring (the ruled text)."""
        import inspect

        assert hasattr(Backend, "subscribe_wf_emit_capacity")
        assert hasattr(Backend, "subscribe_leader_wake")
        doc = inspect.getdoc(Backend.subscribe_wf_emit_capacity) or ""
        assert "hint" in doc, doc
        assert "correctness authority" in doc, doc

    def test_removal_of_the_warning_arm_is_complete(self) -> None:
        """The deleted capability probe leaves nothing behind: no
        `getattr` probe, no `wf-emit-capacity-subscribe-missing` warning
        kind anywhere in the product (the unpinned warning kind's removal
        reds nothing and is required)."""
        from pathlib import Path

        src = Path("src/taskq")
        for path in src.rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            assert "wf-emit-capacity-subscribe-missing" not in text, path
            assert "wf_emit_capacity_subscribe_missing" not in text, path

    async def test_in_memory_subscription_lifecycle(self) -> None:
        """The in-memory backend: enter registers a FRESH event, the
        registry carries it, exit discards it (the sibling's
        subscriber-event/context-manager discipline; no LISTEN
        invented)."""
        from datetime import UTC, datetime

        from taskq.testing.clock import FakeClock
        from taskq.testing.in_memory import InMemoryBackend

        backend = InMemoryBackend(clock=FakeClock(datetime.now(UTC)))
        async with backend.subscribe_wf_emit_capacity() as event:
            assert isinstance(event, asyncio.Event)
            assert not event.is_set()
            assert event in backend._wf_emit_capacity_subscribers
            # The hint discipline: a delivered notification only SETS the
            # event — durability is never carried by it.
            event.set()
            assert event.is_set()
        assert not backend._wf_emit_capacity_subscribers, (
            "a stale subscriber survived the subscription's exit"
        )

    async def test_in_memory_subscription_yields_fresh_events_per_enter(
        self,
    ) -> None:
        """Two concurrent subscriptions carry two distinct events (the
        fan-out shape the leader's and tests' registrations rely on)."""
        from datetime import UTC, datetime

        from taskq.testing.clock import FakeClock
        from taskq.testing.in_memory import InMemoryBackend

        backend = InMemoryBackend(clock=FakeClock(datetime.now(UTC)))
        async with backend.subscribe_wf_emit_capacity() as first:
            async with backend.subscribe_wf_emit_capacity() as second:
                assert first is not second
                assert len(backend._wf_emit_capacity_subscribers) == 2
                second.set()
                assert first.is_set() is False
            assert len(backend._wf_emit_capacity_subscribers) == 1
        assert len(backend._wf_emit_capacity_subscribers) == 0

    async def test_postgres_subscription_lifecycle(
        self,
        module_pg_schema: ModulePgSchema,
        clean_jobs_app: JobsApp,
    ) -> None:
        """The PG backend: the same typed contract — enter registers a
        fresh unset event, exit discards it; the registry is the one the
        capacity NOTIFY callback's walk sets (the notification plumbing
        classification the semantic parity registry records)."""
        backend = clean_jobs_app.backend
        registry = getattr(backend, "_wf_emit_capacity_subscribers", None)
        assert registry is not None, "the PG backend lost its capacity subscriber registry"
        async with backend.subscribe_wf_emit_capacity() as event:
            assert isinstance(event, asyncio.Event)
            assert not event.is_set()
            assert event in registry
            # THE CALLBACK WALK: the capacity NOTIFY callback's own
            # registry walk (worker/notify.py) sets every subscriber —
            # the exact production delivery path, driven by hand here
            # (no LISTEN wire is needed to prove the registration face).
            for sub in list(registry):
                sub.set()
            assert event.is_set()
        assert event not in registry, "a stale subscriber survived the subscription's exit"

    async def test_leader_loop_uses_the_typed_member_directly(
        self,
        module_pg_schema: ModulePgSchema,
        clean_jobs_app: JobsApp,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The maintenance leader's drain loop subscribes through the
        typed member (no getattr probe, no cast) and still runs its
        leadership-gated initial reconciliation + the event-driven drain —
        the periodic fallback is preserved (the sweep table's own
        pending-intent selection is a separate arm; a failing drain
        resumes waiting). The loop's own waiter tasks never outlive the
        loop: every task created while the loop ran is DONE at the end
        (a leaked ``Event.wait`` would still be pending here)."""
        from types import SimpleNamespace

        from taskq.worker.leader import MaintenanceLeader
        from tests._leader_stub_deps import stub_deps

        backend = clean_jobs_app.backend
        drained: list[str] = []

        async def _fake_drain_once() -> None:
            drained.append("once")

        is_leader = asyncio.Event()
        is_leader.set()  # the reconciliation drain is the ELECTED pod's
        leader = MaintenanceLeader.__new__(MaintenanceLeader)
        leader._backend = backend  # type: ignore[attr-defined]  # Why: the control drives the loop's own subscription face; the leader's real __init__ owns the full deps graph this control does not need.
        leader._deps = stub_deps(SimpleNamespace(is_leader=is_leader))  # type: ignore[attr-defined]  # Why: same - the loop consults only the leadership surface.
        leader._wf_emit_capacity_drain_once = _fake_drain_once  # type: ignore[method-assign]  # Why: the drain-once seam is the loop's own arm; the control asserts the subscription + event discipline, not the SQL.
        shutdown = asyncio.Event()

        # THE RESIDUAL-TASK PROBE: record every task the loop's OWN code
        # creates while it ran, through EITHER creation spelling — the
        # owner module's ``asyncio.create_task`` binding AND a
        # ``get_running_loop()`` override whose loop proxy records a
        # loop-spelled ``loop.create_task(...)`` too (two spellings, one
        # recorder); at the end each must be done (the loop's own finally
        # cancels and awaits its waiter tasks). The probe patches the
        # OWNER's own ``asyncio`` binding (taskq.worker.leader's - the
        # module whose code resolves the name), never the stdlib module
        # object: a process-global create_task patch is visible to every
        # coroutine in the process for the patch's length (the suite
        # hygiene control's own violation class) - tests/_ns_patch.py.
        # The recorded population is exactly the owner module's own task
        # creations: tasks created in OTHER namespaces (the backend's
        # subscription internals) resolve ``asyncio`` there and are
        # outside this probe's scope.
        recorded: list[asyncio.Task[object]] = []
        real_create_task = asyncio.create_task
        real_get_running_loop = asyncio.get_running_loop

        def _recording_create_task(
            coro: Coroutine[Any, Any, object], **kwargs: Any
        ) -> asyncio.Task[object]:
            task = real_create_task(coro, **kwargs)
            recorded.append(task)
            return task

        def _recording_get_running_loop() -> _RecordingLoopProxy:
            return _RecordingLoopProxy(real_get_running_loop(), _recording_create_task)

        patch_ns(
            monkeypatch,
            leader_mod,
            "asyncio",
            create_task=_recording_create_task,
            get_running_loop=_recording_get_running_loop,
        )

        async def _notify_and_stop() -> None:
            # Wait for the loop's own registration (the handshake — never
            # a sleep-based race), then deliver: every registered event is
            # set (the callback walk's face), the loop's own drain arm
            # runs again; then the stop arrives.
            while not backend._wf_emit_capacity_subscribers:  # noqa: ASYNC110  # Why: bounded registration poll - the registry fills on the loop task's own enter, not a signal this task can await.
                await asyncio.sleep(0.01)
            registry = backend._wf_emit_capacity_subscribers
            for sub in list(registry):
                sub.set()
            await asyncio.sleep(0.05)
            shutdown.set()

        stopper = asyncio.create_task(_notify_and_stop())
        loop_task = asyncio.create_task(leader._wf_emit_capacity_drain_loop(shutdown))
        await asyncio.wait_for(asyncio.shield(loop_task), timeout=10)
        await stopper
        # The initial reconciliation (leadership assumption's R term) ran,
        # then the event-driven arm ran again on the delivered event.
        assert drained == ["once", "once"], drained
        # THE PROBE'S OWN NON-VACUITY PIN: the law below is only as
        # strong as the recording — a probe that recorded nothing would
        # assert nothing (the exact blind spot the single-spelling probe
        # had: a refactor to the loop-spelled create_task left
        # ``recorded`` empty and the residual law green). Any refactor
        # that stops the loop's task creations being recorded must red
        # HERE and be diagnosed — never silently pass.
        assert recorded, "the residual probe recorded no task; the leak law below is vacuous"
        # THE RESIDUAL-TASK LAW: the loop's own waiters never outlive the
        # loop's frames (the finally's cancel-and-await); a leaked
        # Event.wait task would still be pending here.
        residual = [task for task in recorded if not task.done()]
        assert not residual, residual

    async def test_follower_holds_no_capacity_subscriber(
        self,
        clean_jobs_app: JobsApp,
    ) -> None:
        """The PG backend's registry is the leadership gate: while this pod
        does not lead the registry stays empty (so the capacity NOTIFY
        callback's walk reaches nothing), promotion registers exactly one
        subscriber, and demotion discards it without any notification."""
        from datetime import UTC, datetime
        from types import SimpleNamespace

        from taskq.testing.assertions import wait_for_condition
        from taskq.worker.deps import LeaderTerm
        from taskq.worker.leader import MaintenanceLeader
        from tests._leader_stub_deps import stub_deps

        backend = clean_jobs_app.backend
        registry = backend._wf_emit_capacity_subscribers  # type: ignore[reportPrivateUsage]  # Why: the registry is the delivery face the notify callback walks; its membership is the contract under test.
        deps = stub_deps(SimpleNamespace(is_leader=asyncio.Event()))
        leader = MaintenanceLeader.__new__(MaintenanceLeader)
        leader._backend = backend  # type: ignore[attr-defined]  # Why: the loop's own subscription face is the piece under test; the full deps graph is not needed here.
        leader._deps = deps  # type: ignore[attr-defined]  # Why: same - the loop consults only the leadership surface.

        async def _noop_drain() -> None:
            return None

        leader._wf_emit_capacity_drain_once = _noop_drain  # type: ignore[method-assign]  # Why: the drain's SQL is a different contract; this control pins the subscription lifecycle.
        shutdown = asyncio.Event()
        task = asyncio.create_task(leader._wf_emit_capacity_drain_loop(shutdown))
        try:
            # One scheduler step takes the loop to its follower park.
            await asyncio.sleep(0)
            assert not registry, f"a follower holds capacity subscribers: {registry}"

            deps.lead(
                LeaderTerm(
                    elected_at=datetime.now(UTC),
                    trusted_until=asyncio.get_running_loop().time() + 60.0,
                )
            )
            await wait_for_condition(
                lambda: len(registry) == 1,
                description="promotion must register exactly one capacity subscriber",
            )

            deps.stop_leading()
            await wait_for_condition(
                lambda: not registry,
                description=(
                    "demotion must discard the capacity subscriber without waiting "
                    "for a notification or shutdown"
                ),
            )
        finally:
            shutdown.set()
            await asyncio.wait_for(task, timeout=10)

    async def test_event_drain_and_interval_sweep_share_drain_mutex(
        self,
        clean_jobs_app: JobsApp,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The event/backfill drain arm and ``_sweep_loop``'s periodic
        ``wf_emit_intent_drain`` fallback share a single ``asyncio.Lock`` on
        ``MaintenanceLeader`` so they never run concurrently on the same pod:
        while the event arm holds the lock, the periodic fallback skips cleanly
        without overlapping; once released, the next sweep tick drains normally."""
        import taskq.workflows._emit as emit_mod
        from taskq._ids import new_uuid
        from taskq.backend.clock import SystemClock
        from taskq.worker._leader_sweeps import _sweep_loop
        from taskq.worker.leader import MaintenanceLeader

        leader = MaintenanceLeader(
            clean_jobs_app.deps,
            worker_id=new_uuid(),
            backend=clean_jobs_app.backend,
            clock=SystemClock(),
        )
        assert leader._sweep_ctx.wf_emit_drain_lock is leader._wf_emit_drain_lock

        entered = asyncio.Event()
        release = asyncio.Event()
        interval_ran = asyncio.Event()
        active = 0
        max_active = 0
        triggers: list[str] = []

        async def _fake_drain(pool: Any, wsql: Any, *, trigger: str = "notification") -> int:
            nonlocal active, max_active
            del pool, wsql
            active += 1
            max_active = max(max_active, active)
            triggers.append(trigger)
            try:
                if trigger == "notification":
                    entered.set()
                    await release.wait()
                elif trigger == "interval":
                    interval_ran.set()
                return 1
            finally:
                active -= 1

        monkeypatch.setattr(emit_mod, "drain_pending_emit_intents", _fake_drain)
        monkeypatch.setattr(clean_jobs_app.deps, "leading", lambda: True)

        event_task = asyncio.create_task(leader._wf_emit_capacity_drain_once())
        await asyncio.wait_for(entered.wait(), timeout=5.0)

        # While the event arm holds the mutex, a sweep pass must skip the
        # interval fallback rather than running concurrently.
        shutdown = asyncio.Event()

        async def _stop_after_one_tick() -> None:
            await asyncio.sleep(0.15)
            shutdown.set()

        stopper = asyncio.create_task(_stop_after_one_tick())
        await asyncio.wait_for(_sweep_loop(leader._sweep_ctx, shutdown), timeout=10.0)
        await stopper
        assert triggers == ["notification"], triggers
        assert max_active == 1

        release.set()
        await asyncio.wait_for(event_task, timeout=5.0)

        # After the event arm releases the mutex, the interval fallback runs.
        shutdown2 = asyncio.Event()

        async def _stop_after_interval() -> None:
            await asyncio.wait_for(interval_ran.wait(), timeout=5.0)
            shutdown2.set()

        stopper2 = asyncio.create_task(_stop_after_interval())
        await asyncio.wait_for(_sweep_loop(leader._sweep_ctx, shutdown2), timeout=10.0)
        await stopper2
        assert "interval" in triggers, triggers
        assert max_active == 1

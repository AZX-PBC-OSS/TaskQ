"""Behavioural tests for the public DI test harness (``taskq.testing.di``).

The harness exists so a downstream test can resolve a DI-wired actor's
dependencies the way a worker does, without a database or worker process.
These tests drive it through its public surface and assert the observable
contract: worker-identical scope order, LIFO teardown on normal and failing
exit, non-mutating up-front validation, scope caching, transient freshness,
and the post-exit guard.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, datetime
from itertools import count
from typing import Any

import pytest

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq.actor import ActorRef, actor
from taskq.backend.clock import Clock
from taskq.clock import FakeClock
from taskq.context import JobContext
from taskq.exceptions import DependencyCycle, MissingProvider, ScopeViolation
from taskq.settings import WorkerSettings
from taskq.testing.actor import EmptyPayload
from taskq.testing.di import DITestHarness, di_test_harness

# ── Provider and actor fixtures ────────────────────────────────────────────


class _ProcessDep:
    """PROCESS-scoped provider type."""


class _ThreadDep:
    """THREAD-scoped provider type."""


class _LoopDep:
    """LOOP-scoped provider type."""


class _TransientDep:
    """TRANSIENT-scoped provider type."""


class _Unprovided:
    """A type no test registry registers."""


class _NeedsMissing:
    """A provider whose own dependency has no registration."""


class _CycleA:
    """First half of a provider dependency cycle."""


class _CycleB:
    """Second half of a provider dependency cycle."""


class _WideDep:
    """LOOP-scoped provider that reaches a TRANSIENT dependency."""


class _LoopWithProcessDep:
    """LOOP-scoped provider whose own factory depends on a PROCESS provider."""

    def __init__(self, process: _ProcessDep) -> None:
        self.process = process


class _TransientWithLoopDep:
    """TRANSIENT-scoped provider whose own factory depends on a LOOP provider."""

    def __init__(self, loop_dep: _LoopDep, token: str) -> None:
        self.loop_dep = loop_dep
        self.token = token


def _make_loop_with_process_dep(process: _ProcessDep) -> _LoopWithProcessDep:
    return _LoopWithProcessDep(process)


def _make_needs_missing(missing: _Unprovided) -> _NeedsMissing:
    return _NeedsMissing()


def _make_cycle_a(b: _CycleB) -> _CycleA:
    return _CycleA()


def _make_cycle_b(a: _CycleA) -> _CycleB:
    return _CycleB()


def _make_wide_dep(transient: _TransientDep) -> _WideDep:
    return _WideDep()


async def _hang_forever() -> _LoopDep:
    await asyncio.sleep(30)
    return _LoopDep()


def _register_logged(
    registry: ProviderRegistry,
    type_: type[Any],
    scope: Scope,
    name: str,
    events: list[str],
) -> None:
    """Register an async-generator provider that records open/close order."""

    async def factory() -> AsyncIterator[Any]:
        events.append(f"start:{name}")
        yield type_()
        events.append(f"stop:{name}")

    registry.register_factory(type_, scope, factory)


def _registry_with_loop_dep(dep: _LoopDep | None = None) -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(_LoopDep, Scope.LOOP, dep if dep is not None else _LoopDep())
    return registry


def _actor_collection(
    shape: str, ref: ActorRef[Any, Any]
) -> Mapping[str, ActorRef[Any, Any]] | list[ActorRef[Any, Any]]:
    """The two public ``actors`` shapes for one ref."""
    return {"ref": ref} if shape == "mapping" else [ref]


def _registry_with_missing_provider() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_factory(_NeedsMissing, Scope.LOOP, _make_needs_missing)
    return registry


def _registry_with_cycle() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_factory(_CycleA, Scope.LOOP, _make_cycle_a)
    registry.register_factory(_CycleB, Scope.LOOP, _make_cycle_b)
    return registry


def _registry_with_scope_violation() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(_TransientDep, Scope.TRANSIENT, _TransientDep())
    registry.register_factory(_WideDep, Scope.LOOP, _make_wide_dep)
    return registry


@actor
async def _dep_actor(payload: EmptyPayload, dep: _LoopDep) -> None:
    del payload, dep


@actor
async def _ctx_dep_actor(
    payload: EmptyPayload, ctx: JobContext[EmptyPayload], dep: _LoopDep
) -> None:
    del payload, ctx, dep


@actor
async def _actor_with_missing_dep(payload: EmptyPayload, missing: _Unprovided) -> None:
    del payload, missing


@actor
async def _actor_requiring_clock(payload: EmptyPayload, clock: Clock) -> None:
    del payload, clock


@actor
async def _actor_requiring_settings(payload: EmptyPayload, settings: WorkerSettings) -> None:
    del payload, settings


async def _lookup_dep(dep: _LoopDep) -> _LoopDep:
    return dep


async def _lookup_transient_dep(dep: _TransientDep) -> _TransientDep:
    return dep


async def _lookup_transient_with_loop(dep: _TransientWithLoopDep) -> _TransientWithLoopDep:
    return dep


async def _callable_with_unprovided(
    provided: _LoopDep, injected: _Unprovided
) -> tuple[_LoopDep, _Unprovided]:
    return provided, injected


# ── Scope order and teardown ───────────────────────────────────────────────


async def test_scope_chain_starts_widest_first_and_tears_down_lifo() -> None:
    events: list[str] = []
    registry = ProviderRegistry()
    _register_logged(registry, _ProcessDep, Scope.PROCESS, "process", events)
    _register_logged(registry, _ThreadDep, Scope.THREAD, "thread", events)
    _register_logged(registry, _LoopDep, Scope.LOOP, "loop", events)
    _register_logged(registry, _TransientDep, Scope.TRANSIENT, "transient", events)

    async with di_test_harness(registry) as di:
        assert events == ["start:process", "start:thread", "start:loop"]
        assert registry.is_sealed is False
        assert isinstance(await di.get(_ProcessDep), _ProcessDep)
        assert isinstance(await di.get(_ThreadDep), _ThreadDep)
        assert isinstance(await di.get(_LoopDep), _LoopDep)
        await di.get(_TransientDep)
        assert events[-1] == "start:transient"

    assert events == [
        "start:process",
        "start:thread",
        "start:loop",
        "start:transient",
        "stop:transient",
        "stop:loop",
        "stop:thread",
        "stop:process",
    ]
    assert registry.is_sealed is False


async def test_body_exception_still_tears_down_every_scope_lifo() -> None:
    events: list[str] = []
    registry = ProviderRegistry()
    _register_logged(registry, _ProcessDep, Scope.PROCESS, "process", events)
    _register_logged(registry, _ThreadDep, Scope.THREAD, "thread", events)
    _register_logged(registry, _LoopDep, Scope.LOOP, "loop", events)
    _register_logged(registry, _TransientDep, Scope.TRANSIENT, "transient", events)

    with pytest.raises(ValueError, match="test body exploded"):
        async with di_test_harness(registry) as di:
            await di.get(_TransientDep)
            raise ValueError("test body exploded")

    assert events == [
        "start:process",
        "start:thread",
        "start:loop",
        "start:transient",
        "stop:transient",
        "stop:loop",
        "stop:thread",
        "stop:process",
    ]


async def test_cancellation_still_tears_down_every_scope_lifo() -> None:
    events: list[str] = []
    registry = ProviderRegistry()
    _register_logged(registry, _ProcessDep, Scope.PROCESS, "process", events)
    _register_logged(registry, _LoopDep, Scope.LOOP, "loop", events)
    _register_logged(registry, _TransientDep, Scope.TRANSIENT, "transient", events)
    body_started = asyncio.Event()

    async def run_until_cancelled() -> None:
        async with di_test_harness(registry) as di:
            await di.get(_TransientDep)
            body_started.set()
            await asyncio.Future()

    task = asyncio.create_task(run_until_cancelled())
    await asyncio.wait_for(body_started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == [
        "start:process",
        "start:loop",
        "start:transient",
        "stop:transient",
        "stop:loop",
        "stop:process",
    ]


async def test_cancellation_during_transient_teardown_still_closes_outer_scopes() -> None:
    """Cancellation delivered while the innermost provider is closing must let
    its async cleanup complete before outer scopes close, then re-raise."""
    events: list[str] = []
    transient_teardown_started = asyncio.Event()
    allow_transient_teardown_finish = asyncio.Event()
    registry = ProviderRegistry()
    _register_logged(registry, _ProcessDep, Scope.PROCESS, "process", events)
    _register_logged(registry, _ThreadDep, Scope.THREAD, "thread", events)
    _register_logged(registry, _LoopDep, Scope.LOOP, "loop", events)

    async def make_transient() -> AsyncIterator[_TransientDep]:
        events.append("start:transient")
        try:
            yield _TransientDep()
        finally:
            transient_teardown_started.set()
            # Must cross this await point to completion before any outer scope
            # closes, rather than being truncated by the outer cancellation.
            await allow_transient_teardown_finish.wait()
            events.append("stop:transient")

    registry.register_factory(_TransientDep, Scope.TRANSIENT, make_transient)

    async def run_until_cancelled() -> None:
        async with di_test_harness(registry) as di:
            await di.get(_TransientDep)

    task = asyncio.create_task(run_until_cancelled())
    await asyncio.wait_for(transient_teardown_started.wait(), timeout=1)
    task.cancel()
    # Let the cancellation reach the awaiting exit before unblocking cleanup:
    # outer scopes must not begin closing while transient cleanup is in flight.
    await asyncio.sleep(0)
    assert events == ["start:process", "start:thread", "start:loop", "start:transient"]
    assert not task.done()

    allow_transient_teardown_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert events == [
        "start:process",
        "start:thread",
        "start:loop",
        "start:transient",
        "stop:transient",
        "stop:loop",
        "stop:thread",
        "stop:process",
    ]


@pytest.mark.parametrize("failing_scope", [Scope.THREAD, Scope.LOOP], ids=["thread", "loop"])
async def test_mid_bootstrap_failure_tears_down_already_opened_scopes(
    failing_scope: Scope,
) -> None:
    events: list[str] = []
    registry = ProviderRegistry()
    _register_logged(registry, _ProcessDep, Scope.PROCESS, "process", events)
    _register_logged(registry, _ThreadDep, Scope.THREAD, "thread", events)

    async def explode() -> _LoopDep:
        raise RuntimeError("provider factory exploded")

    registry.register_factory(_LoopDep, failing_scope, explode)

    with pytest.raises(RuntimeError, match="provider factory exploded"):
        async with di_test_harness(registry):
            pytest.fail("a failed bootstrap must not reach the harness body")

    assert events == ["start:process", "start:thread", "stop:thread", "stop:process"]


# ── Up-front validation ────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("build_registry", "expected_error"),
    [
        pytest.param(_registry_with_missing_provider, MissingProvider, id="missing-provider"),
        pytest.param(_registry_with_cycle, DependencyCycle, id="dependency-cycle"),
        pytest.param(_registry_with_scope_violation, ScopeViolation, id="scope-violation"),
    ],
)
async def test_entry_rejects_an_invalid_provider_graph_without_sealing(
    build_registry: Callable[[], ProviderRegistry],
    expected_error: type[Exception],
) -> None:
    registry = build_registry()

    with pytest.raises(expected_error):
        async with di_test_harness(registry):
            pytest.fail("an invalid graph must not reach the harness body")

    assert registry.is_sealed is False


@pytest.mark.parametrize("actor_shape", ["mapping", "iterable"], ids=["mapping", "iterable"])
async def test_entry_rejects_a_missing_actor_dependency(actor_shape: str) -> None:
    registry = _registry_with_loop_dep()
    actors = _actor_collection(actor_shape, _actor_with_missing_dep)

    with pytest.raises(MissingProvider, match="_Unprovided"):
        async with di_test_harness(registry, actors=actors):
            pytest.fail("an unresolvable actor dependency must fail at entry")

    assert registry.is_sealed is False


async def test_sealed_registry_resolves_without_being_revalidated() -> None:
    dep = _LoopDep()
    registry = _registry_with_loop_dep(dep)
    registry.validate()
    assert registry.is_sealed is True

    async with di_test_harness(registry) as di:
        assert await di.get(_LoopDep) is dep

    assert registry.is_sealed is True


async def test_sealed_registry_still_validates_the_supplied_actors() -> None:
    registry = _registry_with_loop_dep()
    registry.validate()

    with pytest.raises(MissingProvider, match="_Unprovided"):
        async with di_test_harness(registry, actors=[_actor_with_missing_dep]):
            pytest.fail("actor validation must not be skipped for a sealed registry")


@pytest.mark.parametrize(
    "actors",
    ["actor-name", b"actor-name", _dep_actor, [object()]],
    ids=["bare-str", "bare-bytes", "single-actor-ref", "non-ref-entry"],
)
def test_harness_rejects_actors_that_are_not_a_collection_of_refs(actors: object) -> None:
    build: Callable[..., DITestHarness] = di_test_harness

    with pytest.raises(TypeError):
        build(ProviderRegistry(), actors=actors)


# ── Settings and factory timeout ───────────────────────────────────────────


async def test_custom_settings_factory_timeout_bounds_a_hung_factory() -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "TASKQ_RELOAD_FACTORY_TIMEOUT": "0.05",
        }
    )
    registry = ProviderRegistry()
    registry.register_factory(_LoopDep, Scope.LOOP, _hang_forever)

    started = time.monotonic()
    with pytest.raises(TimeoutError):
        async with di_test_harness(registry, settings=settings):
            pytest.fail("a hung factory must fail the harness at entry")

    assert time.monotonic() - started < 10


async def test_factory_timeout_override_bounds_a_hung_factory() -> None:
    registry = ProviderRegistry()
    registry.register_factory(_LoopDep, Scope.LOOP, _hang_forever)

    started = time.monotonic()
    with pytest.raises(TimeoutError):
        async with di_test_harness(registry, factory_timeout=0.05):
            pytest.fail("a hung factory must fail the harness at entry")

    assert time.monotonic() - started < 10


async def test_factory_timeout_override_bounds_a_hung_transient_factory() -> None:
    async def hang_forever() -> _TransientDep:
        await asyncio.sleep(30)
        return _TransientDep()

    registry = ProviderRegistry()
    registry.register_factory(_TransientDep, Scope.TRANSIENT, hang_forever)

    async with di_test_harness(registry, factory_timeout=0.05) as di:
        try:
            async with asyncio.timeout(1):
                with pytest.raises(TimeoutError):
                    await di.get(_TransientDep)
        except TimeoutError:
            pytest.fail("the transient factory escaped the configured factory timeout")


# ── resolve / get ──────────────────────────────────────────────────────────


async def test_resolve_actor_ref_returns_only_its_di_kwargs() -> None:
    dep = _LoopDep()
    registry = _registry_with_loop_dep(dep)

    async with di_test_harness(registry) as di:
        kwargs = await di.resolve(_dep_actor)
        assert kwargs == {"dep": dep}
        await _dep_actor(EmptyPayload(), **kwargs)

        ctx_kwargs = await di.resolve(_ctx_dep_actor)
        assert ctx_kwargs == {"dep": dep}


async def test_resolve_plain_callable_returns_its_di_kwargs() -> None:
    dep = _LoopDep()
    registry = _registry_with_loop_dep(dep)

    async with di_test_harness(registry) as di:
        kwargs = await di.resolve(_lookup_dep)

    assert kwargs == {"dep": dep}
    assert await _lookup_dep(**kwargs) is dep


async def test_resolve_passthrough_supplies_values_and_is_not_returned() -> None:
    dep = _LoopDep()
    injected = _Unprovided()
    registry = _registry_with_loop_dep(dep)

    async with di_test_harness(registry) as di:
        kwargs = await di.resolve(_callable_with_unprovided, passthrough={"injected": injected})

    assert kwargs == {"provided": dep}
    assert await _callable_with_unprovided(**kwargs, injected=injected) == (dep, injected)


@pytest.mark.parametrize(
    ("actor_ref", "expected_name"),
    [
        pytest.param(_actor_requiring_clock, "Clock", id="clock"),
        pytest.param(_actor_requiring_settings, "WorkerSettings", id="worker-settings"),
    ],
)
async def test_worker_builtin_providers_are_not_auto_registered_and_require_explicit_registration(
    actor_ref: ActorRef[Any, Any],
    expected_name: str,
) -> None:
    """The harness never mutates the caller's registry, so worker-injected
    built-ins (Clock, WorkerSettings) must be registered explicitly when an
    actor requires them."""
    registry = ProviderRegistry()
    settings = WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "LOCK_LEASE": "60",
            "HEARTBEAT_INTERVAL": "10",
        }
    )

    with pytest.raises(MissingProvider, match=expected_name):
        async with di_test_harness(registry, actors=[actor_ref], settings=settings):
            pytest.fail("unregistered worker built-in must fail validation at entry")
    assert registry.is_sealed is False


async def test_explicitly_registered_clock_and_settings_resolve_through_the_harness() -> None:
    fake_clock = FakeClock(datetime(2026, 1, 1, tzinfo=UTC))
    settings = WorkerSettings.load_from_dict(
        {
            "PG_DSN": "postgres://u:p@localhost:5432/db",
            "LOCK_LEASE": "60",
            "HEARTBEAT_INTERVAL": "10",
        }
    )
    registry = ProviderRegistry()
    registry.register_value(Clock, Scope.PROCESS, fake_clock)
    registry.register_value(WorkerSettings, Scope.PROCESS, settings)

    async with di_test_harness(
        registry,
        actors=[_actor_requiring_clock, _actor_requiring_settings],
    ) as di:
        assert await di.resolve(_actor_requiring_clock) == {"clock": fake_clock}
        assert await di.resolve(_actor_requiring_settings) == {"settings": settings}
        assert await di.get(Clock) is fake_clock
        assert await di.get(WorkerSettings) is settings
    assert registry.is_sealed is False


async def test_nested_provider_dependencies_resolve_through_the_chain() -> None:
    process = _ProcessDep()
    registry = ProviderRegistry()
    registry.register_value(_ProcessDep, Scope.PROCESS, process)
    registry.register_factory(_LoopWithProcessDep, Scope.LOOP, _make_loop_with_process_dep)

    async with di_test_harness(registry) as di:
        resolved = await di.get(_LoopWithProcessDep)

    assert resolved.process is process


async def test_loop_providers_are_cached_across_resolve_and_get() -> None:
    created: list[_LoopDep] = []

    async def factory() -> _LoopDep:
        instance = _LoopDep()
        created.append(instance)
        return instance

    registry = ProviderRegistry()
    registry.register_factory(_LoopDep, Scope.LOOP, factory)

    async with di_test_harness(registry) as di:
        first = await di.resolve(_lookup_dep)
        second = await di.resolve(_lookup_dep)
        assert first["dep"] is second["dep"]
        assert await di.get(_LoopDep) is first["dep"]

    assert len(created) == 1


async def test_transient_resolve_and_get_are_fresh_and_torn_down_lifo() -> None:
    created: list[str] = []
    closed: list[str] = []
    tokens = count(1)

    async def factory() -> AsyncIterator[_TransientDep]:
        token = f"transient-{next(tokens)}"
        created.append(token)
        yield _TransientDep()
        closed.append(token)

    registry = ProviderRegistry()
    registry.register_factory(_TransientDep, Scope.TRANSIENT, factory)

    async with di_test_harness(registry) as di:
        first = (await di.resolve(_lookup_transient_dep))["dep"]
        second = await di.get(_TransientDep)
        assert first is not second
        assert created == ["transient-1", "transient-2"]
        assert closed == []

    assert closed == ["transient-2", "transient-1"]


async def test_transient_provider_depending_on_loop_provider_shares_loop_and_tears_down_lifo() -> (
    None
):
    loop_dep = _LoopDep()
    closed: list[str] = []
    tokens = count(1)

    async def factory(dep: _LoopDep) -> AsyncIterator[_TransientWithLoopDep]:
        token = f"transient-{next(tokens)}"
        yield _TransientWithLoopDep(dep, token)
        closed.append(token)

    registry = ProviderRegistry()
    registry.register_value(_LoopDep, Scope.LOOP, loop_dep)
    registry.register_factory(_TransientWithLoopDep, Scope.TRANSIENT, factory)

    async with di_test_harness(registry) as di:
        first = (await di.resolve(_lookup_transient_with_loop))["dep"]
        second = await di.get(_TransientWithLoopDep)
        assert isinstance(first, _TransientWithLoopDep)
        assert first is not second
        assert first.loop_dep is loop_dep
        assert second.loop_dep is loop_dep
        assert await di.get(_LoopDep) is loop_dep
        assert closed == []

    assert closed == ["transient-2", "transient-1"]


async def test_resolve_and_get_are_rejected_after_exit() -> None:
    registry = _registry_with_loop_dep()
    harness = di_test_harness(registry)
    async with harness:
        pass

    with pytest.raises(RuntimeError, match="async with di_test_harness"):
        await harness.get(_LoopDep)
    with pytest.raises(RuntimeError, match="async with di_test_harness"):
        await harness.resolve(_lookup_dep)


@pytest.mark.parametrize("actor_shape", ["mapping", "iterable"], ids=["mapping", "iterable"])
async def test_actors_accept_mapping_and_iterable_forms(actor_shape: str) -> None:
    registry = _registry_with_loop_dep()
    async with di_test_harness(registry, actors=_actor_collection(actor_shape, _dep_actor)) as di:
        kwargs = await di.resolve(_dep_actor)
        assert kwargs["dep"] is await di.get(_LoopDep)


async def test_harness_rejects_a_second_entry() -> None:
    registry = _registry_with_loop_dep()
    harness = di_test_harness(registry)
    async with harness:
        pass

    with pytest.raises(RuntimeError, match="only be entered once"):
        async with harness:
            pass

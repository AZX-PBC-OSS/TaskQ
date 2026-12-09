"""Unit tests for ProviderRegistry registration API."""

import warnings
from collections.abc import AsyncIterator, Iterator
from typing import Annotated, Any, cast

import pytest
from pydantic import BaseModel

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import LifecycleDetectionWarning, Scope
from taskq._di.types import FactoryShape, ProviderLifecycle
from taskq.backend.clock import Clock, SystemClock
from taskq.context import JobContext
from taskq.exceptions import DIError, MissingProvider


class _Settings:
    pass


class _AsyncGraphClient:
    pass


class _PortfolioClient:
    def __init__(self, settings: _Settings, client: _AsyncGraphClient) -> None:
        self.settings = settings
        self.client = client


class _Payload(BaseModel):
    x: int


# ── register_value resolution ──────────────────────────────────────────


def test_register_value_resolution() -> None:
    registry = ProviderRegistry()
    value = _Settings()
    registry.register_value(_Settings, Scope.PROCESS, value)

    entry = registry.get(_Settings)
    assert entry.impl is value
    assert entry.scope == Scope.PROCESS
    assert entry.kind == "value"
    assert entry.factory_shape == FactoryShape.VALUE


# ── process-scope register_value(Clock,...) preserves object identity ──


def test_clock_process_scope_object_identity() -> None:
    """PROCESS-scope register_value(Clock,...) preserves object identity."""
    registry = ProviderRegistry()
    s = SystemClock()
    registry.register_value(Clock, Scope.PROCESS, s)

    entry = registry.get(Clock)
    assert entry.impl is s
    assert entry.scope == Scope.PROCESS
    assert entry.kind == "value"


# ── register_class resolution ──────────────────────────────────────────


def test_register_class_resolution() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry.register_value(_AsyncGraphClient, Scope.LOOP, _AsyncGraphClient())
    registry.register_class(_PortfolioClient, Scope.LOOP)

    entry = registry.get(_PortfolioClient)
    assert entry.factory_shape == FactoryShape.CLASS
    assert entry.kind == "class"
    assert entry.impl is _PortfolioClient
    assert entry.lifecycle == ProviderLifecycle.Plain

    assert (_PortfolioClient, _Settings, None) in registry._dep_edges
    assert (_PortfolioClient, _AsyncGraphClient, None) in registry._dep_edges


# ── duplicate registration raises ValueError ──────────────────────────


def test_register_value_duplicate_raises_value_error() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    with pytest.raises(ValueError, match="already registered"):
        registry.register_value(_Settings, Scope.PROCESS, _Settings())


def test_register_factory_duplicate_raises_value_error() -> None:
    registry = ProviderRegistry()

    def factory() -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.PROCESS, factory)

    def factory2() -> _Settings:
        return _Settings()

    with pytest.raises(ValueError, match="already registered"):
        registry.register_factory(_Settings, Scope.PROCESS, factory2)


def test_register_class_duplicate_raises_value_error() -> None:
    registry = ProviderRegistry()
    registry.register_class(_Settings, Scope.PROCESS)
    with pytest.raises(ValueError, match="already registered"):
        registry.register_class(_Settings, Scope.PROCESS)


# ── registry sealed after validate() ──────────────────────────────────


def test_sealed_registry_rejects_registration() -> None:
    registry = ProviderRegistry()
    registry.validate()
    with pytest.raises(RuntimeError, match="sealed"):
        registry.register_value(_Settings, Scope.PROCESS, _Settings())


def test_is_sealed_reports_the_validate_outcome() -> None:
    """``is_sealed`` is the public read of the seal that registration enforces.

    A resolver of a ``module:attr`` registry reference reads it to refuse a
    registry its application already validated: bootstrap still has providers
    of its own to register, and a sealed registry refuses them. It is
    read-only, so no caller can unseal the invariant.
    """
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    assert registry.is_sealed is False

    registry.validate()

    assert registry.is_sealed is True
    with pytest.raises(AttributeError):
        cast(Any, registry).is_sealed = False


# ── has_provider ──────────────────────────────────────────────────────


def test_has_provider() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    assert registry.has_provider(_Settings) is True
    assert registry.has_provider(_AsyncGraphClient) is False


# ── acm class registration: no warning, lifecycle set ─────────────────────────


class _ContextManagerClass:
    async def __aenter__(self) -> "_ContextManagerClass":
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        pass


def test_register_class_aenter_no_warning_lifecycle_set() -> None:
    registry = ProviderRegistry()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        registry.register_class(_ContextManagerClass, Scope.LOOP)

    entry = registry.get(_ContextManagerClass)
    assert entry.lifecycle == ProviderLifecycle.AsyncContextManager


# ── SyncCloseable warning fires at registration ────────────────────────


class _SyncCloseableClass:
    def close(self) -> None:
        pass


def test_sync_closeable_warning_at_registration() -> None:
    """SyncCloseable registration emits dual-signal warning exactly once."""
    registry = ProviderRegistry()
    with pytest.warns(LifecycleDetectionWarning, match="close") as record:
        registry.register_class(_SyncCloseableClass, Scope.LOOP)

    assert len(record) == 1
    entry = registry.get(_SyncCloseableClass)
    assert entry.lifecycle == ProviderLifecycle.SyncCloseable


# ── sync-acm warning fires at registration ────────────────────


class _SyncContextManagerClass:
    def __enter__(self) -> "_SyncContextManagerClass":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        pass


def test_sync_acm_warning_at_registration() -> None:
    """sync-only context manager → Plain + dual-signal warning."""
    registry = ProviderRegistry()
    with pytest.warns(LifecycleDetectionWarning, match="__enter__") as record:
        registry.register_class(_SyncContextManagerClass, Scope.LOOP)

    assert len(record) == 1
    entry = registry.get(_SyncContextManagerClass)
    assert entry.lifecycle == ProviderLifecycle.Plain


# ── explicit lifecycle= override suppresses auto-detection ────────────


class _HybridAcmAndEnter:
    async def __aenter__(self) -> "_HybridAcmAndEnter":
        return self

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        pass

    def __enter__(self) -> "_HybridAcmAndEnter":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        pass


def test_explicit_lifecycle_override_suppresses_detection() -> None:
    """explicit lifecycle=Plain suppresses auto-detection and warnings."""
    registry = ProviderRegistry()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        registry.register_class(_HybridAcmAndEnter, Scope.LOOP, lifecycle=ProviderLifecycle.Plain)

    entry = registry.get(_HybridAcmAndEnter)
    assert entry.lifecycle == ProviderLifecycle.Plain


# ── Factory shape detection ───────────────────────────────────────────────────


def _sync_factory() -> _Settings:
    return _Settings()


async def _async_factory() -> _Settings:
    return _Settings()


def _sync_gen_factory() -> Iterator[_Settings]:
    yield _Settings()


async def _async_gen_factory() -> AsyncIterator[_Settings]:
    yield _Settings()


@pytest.mark.parametrize(
    ("factory", "expected_shape"),
    [
        (_sync_factory, FactoryShape.SYNC_CALLABLE),
        (_async_factory, FactoryShape.ASYNC_CALLABLE),
        (_sync_gen_factory, FactoryShape.SYNC_GENERATOR),
        (_async_gen_factory, FactoryShape.ASYNC_GENERATOR),
    ],
)
def test_factory_shape_detection(factory: object, expected_shape: FactoryShape) -> None:
    registry = ProviderRegistry()
    unique_type = type(f"_{expected_shape.name}", (), {})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", LifecycleDetectionWarning)
        registry.register_factory(unique_type, Scope.LOOP, factory)
    assert registry.get(unique_type).factory_shape == expected_shape


# ── sync-generator factory warning fires at registration ─────────────────


def test_sync_generator_warning_at_registration() -> None:
    """sync-generator factory registration emits dual-signal warning exactly once."""
    registry = ProviderRegistry()
    with pytest.warns(LifecycleDetectionWarning, match="sync generator") as record:
        registry.register_factory(_Settings, Scope.LOOP, _sync_gen_factory)

    assert len(record) == 1
    entry = registry.get(_Settings)
    assert entry.lifecycle == ProviderLifecycle.SyncGenerator


# ── Factory entry.lifecycle values ──────────────────────────────────────────────


def test_factory_lifecycle_async_generator() -> None:
    registry = ProviderRegistry()
    registry.register_factory(_Settings, Scope.LOOP, _async_gen_factory)
    assert registry.get(_Settings).lifecycle == ProviderLifecycle.AsyncGenerator


def test_factory_lifecycle_sync_generator() -> None:
    registry = ProviderRegistry()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", LifecycleDetectionWarning)
        registry.register_factory(_Settings, Scope.LOOP, _sync_gen_factory)
    assert registry.get(_Settings).lifecycle == ProviderLifecycle.SyncGenerator


def test_factory_lifecycle_plain_factory() -> None:
    registry = ProviderRegistry()
    registry.register_factory(_Settings, Scope.LOOP, _sync_factory)
    assert registry.get(_Settings).lifecycle == ProviderLifecycle.PlainFactory


# ── Annotated scope override capture ──────────────────────────────────────────


def _factory_with_annotated(
    client: Annotated[_AsyncGraphClient, Scope.PROCESS],
) -> _Settings:
    return _Settings()


def test_annotated_scope_override_capture() -> None:
    registry = ProviderRegistry()
    registry.register_factory(_Settings, Scope.LOOP, _factory_with_annotated)
    assert (_Settings, _AsyncGraphClient, Scope.PROCESS) in registry._dep_edges


# ── Multiple Scope markers raise DIError ──────────────────────────────────────


def _factory_with_multiple_scopes(
    client: Annotated[_AsyncGraphClient, Scope.LOOP, Scope.PROCESS],
) -> _Settings:
    return _Settings()


def test_multiple_scope_markers_raises_di_error() -> None:
    registry = ProviderRegistry()
    with pytest.raises(DIError, match="multiple Scope markers"):
        registry.register_factory(_Settings, Scope.LOOP, _factory_with_multiple_scopes)


# ── Passthrough parameter exclusion ────────────────────────────────────────────


def _factory_with_ctx(ctx: JobContext[_Payload]) -> _Settings:
    return _Settings()


def test_passthrough_parameter_exclusion() -> None:
    registry = ProviderRegistry()
    registry.register_factory(_Settings, Scope.LOOP, _factory_with_ctx)
    for owner, dep, _ in registry._dep_edges:
        if owner is _Settings:
            assert dep is not JobContext


def test_payload_name_passthrough_exclusion() -> None:
    def factory(payload: _Payload) -> _Settings:
        return _Settings()

    registry = ProviderRegistry()
    registry.register_factory(_Settings, Scope.LOOP, factory)
    for owner, dep, _ in registry._dep_edges:
        if owner is _Settings:
            assert dep is not _Payload


def test_variadic_params_excluded_by_kind_not_name() -> None:
    def factory(*deps: int, **options: str) -> _Settings:
        return _Settings()

    registry = ProviderRegistry()
    registry.register_factory(_Settings, Scope.LOOP, factory)
    for _owner, dep, _ in registry._dep_edges:
        assert dep is not int
        assert dep is not str


# ── get of an unregistered type raises MissingProvider ─────────────────────────


def test_get_unregistered_raises_missing_provider() -> None:
    registry = ProviderRegistry()
    with pytest.raises(MissingProvider, match="Settings"):
        registry.get(_Settings)


# ── providers property returns a copy ──────────────────────────────────────────


def test_providers_property_returns_copy() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    copy = registry.providers
    copy.clear()
    assert _Settings in registry._providers


# ── Non-callable factory raises TypeError ─────────────────────────────────────


def test_non_callable_factory_raises_type_error() -> None:
    registry = ProviderRegistry()
    with pytest.raises(TypeError, match="callable"):
        registry.register_factory(_Settings, Scope.LOOP, "not_a_callable")


# ── validate() stub raises NotImplementedError ─────────────────────────────────


def test_validate_succeeds_on_valid_registry() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry.validate()
    assert registry._validated is True
    assert registry._sealed is True


# ── Shadow-derived provider closure ─────────────────────────────────


class _SlotConnection:
    pass


class _ConnectionHelper:
    def __init__(self, conn: _SlotConnection) -> None:
        self.conn = conn


class _UnrelatedHelper:
    def __init__(self, settings: _Settings) -> None:
        self.settings = settings


class _CycleA:
    def __init__(
        self, b: "_CycleB"
    ) -> (
        None
    ):  # Why: the cycle is the point; both names exist at module scope by introspection time.
        self.b = b


class _CycleB:
    def __init__(self, a: _CycleA, conn: _SlotConnection) -> None:
        self.a = a
        self.conn = conn


def _shadow_registry() -> ProviderRegistry:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry.register_value(_SlotConnection, Scope.LOOP, _SlotConnection())
    registry.register_class(_ConnectionHelper, Scope.LOOP)
    registry.register_class(_UnrelatedHelper, Scope.LOOP)
    return registry


def test_shadow_derived_providers_walks_the_provider_graph() -> None:
    registry = _shadow_registry()
    registry.validate()

    derived = registry.shadow_derived_providers(frozenset({_SlotConnection}))

    assert derived == frozenset({_ConnectionHelper})


def test_shadow_derived_providers_is_memoized_once_sealed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The closure is a pure function of (sealed graph, shadowed types) and
    the per-slot dispatch path asks for it on every job; the second call
    must not walk the graph again."""
    from taskq._di import _shadow

    calls: list[object] = []
    real = _shadow._cached_introspection  # type: ignore[reportPrivateUsage]  # Why: the spy must wrap the name the walk resolves through.

    def spy(func: object) -> object:
        calls.append(func)
        return real(func)  # type: ignore[arg-type]  # Why: passthrough spy; the real helper's signature is the contract.

    monkeypatch.setattr(_shadow, "_cached_introspection", spy)

    registry = _shadow_registry()
    registry.validate()

    first = registry.shadow_derived_providers(frozenset({_SlotConnection}))
    walked = len(calls)
    assert walked > 0
    second = registry.shadow_derived_providers(frozenset({_SlotConnection}))

    assert second == first == frozenset({_ConnectionHelper})
    assert len(calls) == walked


def test_shadow_derived_providers_before_seal_sees_later_registrations() -> None:
    """Before ``validate()`` seals the graph, a registration can still change
    the answer, so nothing may be memoized yet."""
    registry = ProviderRegistry()
    registry.register_value(_SlotConnection, Scope.LOOP, _SlotConnection())

    assert registry.shadow_derived_providers(frozenset({_SlotConnection})) == frozenset()

    registry.register_class(_ConnectionHelper, Scope.LOOP)

    assert registry.shadow_derived_providers(frozenset({_SlotConnection})) == frozenset(
        {_ConnectionHelper}
    )


def test_shadow_derived_cycle_verdict_does_not_depend_on_entry_point() -> None:
    """Two providers in a dependency cycle, one of which also reaches a
    shadowed type: the walk must answer the same for either entry point.

    Entering the walk at the non-shadow member must answer the same for
    its partner (a walk truncated by the cycle's back-edge before the
    shadow dependency is visible must not cache that artifact, or a later
    query at the clean entry point returns the poisoned memo).
    """
    registry = ProviderRegistry()
    registry.register_value(_SlotConnection, Scope.LOOP, _SlotConnection())
    registry.register_class(_CycleA, Scope.LOOP)
    registry.register_class(_CycleB, Scope.LOOP)

    first = registry.shadow_derived_providers(frozenset({_SlotConnection}))
    second = registry.shadow_derived_providers(frozenset({_SlotConnection}))

    assert first == second
    assert _CycleA in second
    assert _CycleB in second

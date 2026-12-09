"""Unit tests for ProviderRegistry five-phase validate() algorithm.


(idempotency), (seal enforcement), (plan cache),
(empty plans omitted), (deterministic ordering), (re-entrant guard).
"""

from datetime import timedelta
from typing import Annotated, Any

import pytest
from pydantic import BaseModel, TypeAdapter

from taskq._di.registry import ProviderRegistry
from taskq._di.scope import Scope
from taskq.actor import ActorRef, actor
from taskq.context import JobContext
from taskq.exceptions import DependencyCycle, DIError, MissingProvider, ScopeViolation
from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.retry import RetryPolicy


class _Settings:
    pass


class _AsyncGraphClient:
    pass


class _DbPool:
    pass


class _HttpClient:
    pass


class _Payload(BaseModel):
    x: int
    session_id: str = ""
    tenant_id: str = ""


class _Result(BaseModel):
    y: int


def _make_actor_ref(
    name: str,
    fn: Any,
) -> ActorRef[Any, Any]:
    """Construct an ActorRef test double with minimal wiring."""
    return ActorRef(
        name=name,
        queue="default",
        fn=fn,
        wants_ctx=False,
        dependencies={},
        payload_type=_Payload,
        result_adapter=TypeAdapter(_Result),
        retry=RetryPolicy(),
        result_ttl=None,
    )


def _make_actor_ref_with_ctx(
    name: str,
    fn: Any,
) -> ActorRef[Any, Any]:
    """Construct an ActorRef test double that wants ctx."""
    return ActorRef(
        name=name,
        queue="default",
        fn=fn,
        wants_ctx=True,
        dependencies={},
        payload_type=_Payload,
        result_adapter=TypeAdapter(_Result),
        retry=RetryPolicy(),
        result_ttl=None,
    )


# ── MissingProvider on undefined dependency ─────────────────────────────


def test_missing_provider_on_undefined_dep() -> None:
    registry = ProviderRegistry()

    def factory(client: _AsyncGraphClient) -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.TRANSIENT, factory)
    with pytest.raises(MissingProvider) as exc_info:
        registry.validate()
    assert "AsyncGraphClient" in exc_info.value.type_name
    assert exc_info.value.required_by == _Settings.__qualname__


# ── DependencyCycle on circular dependency ──────────────────────────────


def test_dependency_cycle_on_circular_dep() -> None:
    registry = ProviderRegistry()

    def factory_a(b: _AsyncGraphClient) -> _Settings:
        return _Settings()

    def factory_b(a: _Settings) -> _AsyncGraphClient:
        return _AsyncGraphClient()

    registry.register_factory(_Settings, Scope.LOOP, factory_a)
    registry.register_factory(_AsyncGraphClient, Scope.LOOP, factory_b)

    with pytest.raises(DependencyCycle) as exc_info:
        registry.validate()
    assert len(exc_info.value.cycle_path) == 3


# ── ScopeViolation on loop→transient reverse edge ───────────────────────


def test_scope_violation_loop_to_transient() -> None:
    registry = ProviderRegistry()

    def factory(client: Annotated[_DbPool, Scope.TRANSIENT]) -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.LOOP, factory)
    registry.register_value(_DbPool, Scope.TRANSIENT, _DbPool())

    with pytest.raises(ScopeViolation) as exc_info:
        registry.validate()
    assert exc_info.value.from_scope == Scope.LOOP
    assert exc_info.value.to_scope == Scope.TRANSIENT


# ── ScopeViolation message quality ──────────────────────────────────────


def test_scope_violation_message_quality() -> None:
    registry = ProviderRegistry()

    def factory(client: Annotated[_DbPool, Scope.TRANSIENT]) -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.LOOP, factory)
    registry.register_value(_DbPool, Scope.TRANSIENT, _DbPool())

    with pytest.raises(ScopeViolation) as exc_info:
        registry.validate()
    msg = str(exc_info.value)
    assert "LOOP" in msg
    assert "TRANSIENT" in msg
    assert "DbPool" in exc_info.value.type_name
    assert "Settings" in exc_info.value.dependent


# ── Valid scope direction ───────────────────────────────────────────────


def test_valid_scope_direction() -> None:
    registry = ProviderRegistry()

    def factory_thread(settings: _Settings) -> _AsyncGraphClient:
        return _AsyncGraphClient()

    def factory_loop(client: _AsyncGraphClient) -> _DbPool:
        return _DbPool()

    def factory_transient(pool: _DbPool) -> _HttpClient:
        return _HttpClient()

    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry.register_factory(_AsyncGraphClient, Scope.THREAD, factory_thread)
    registry.register_factory(_DbPool, Scope.LOOP, factory_loop)
    registry.register_factory(_HttpClient, Scope.TRANSIENT, factory_transient)

    registry.validate()
    assert registry._validated is True
    assert registry._sealed is True


# ── process cannot depend on loop ──────────────────────────────────────


def test_process_cannot_depend_on_loop() -> None:
    registry = ProviderRegistry()

    def factory(pool: Annotated[_DbPool, Scope.LOOP]) -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.PROCESS, factory)
    registry.register_value(_DbPool, Scope.LOOP, _DbPool())

    with pytest.raises(ScopeViolation) as exc_info:
        registry.validate()
    assert exc_info.value.from_scope == Scope.PROCESS
    assert exc_info.value.to_scope == Scope.LOOP


# ── Validation timing - validate-only ────────────────────────────────


def test_validate_only_timing() -> None:
    registry = ProviderRegistry()

    async def my_actor(payload: _Payload, dep: _AsyncGraphClient) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("my_actor", my_actor)
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    registry.validate()
    assert registry._validated is True

    registry2 = ProviderRegistry()
    registry2.register_value(_Settings, Scope.PROCESS, _Settings())
    with pytest.raises(MissingProvider) as exc_info:
        registry2.validate(actors=[actor])
    assert "AsyncGraphClient" in exc_info.value.type_name
    assert exc_info.value.required_by == "my_actor"


# ── Self-dependency cycle ───────────────────────────────────────────────


def test_self_dependency_cycle() -> None:
    registry = ProviderRegistry()

    class _Self:
        pass

    def factory(self_dep: _Self) -> _Self:
        return _Self()

    registry.register_factory(_Self, Scope.LOOP, factory)
    with pytest.raises(DependencyCycle) as exc_info:
        registry.validate()
    assert len(exc_info.value.cycle_path) == 2
    assert exc_info.value.cycle_path[0] == exc_info.value.cycle_path[1]


# ── Idempotency ───────────────────────────────────────────────────────


def test_validate_idempotent() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    registry.validate()
    registry.validate()

    assert registry._validated is True


# ── Seal enforcement ─────────────────────────────────────────────────────


def test_seal_enforcement_after_validate() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry.validate()

    with pytest.raises(RuntimeError, match="sealed"):
        registry.register_value(_AsyncGraphClient, Scope.LOOP, _AsyncGraphClient())


# ── check_valid: the same walk without sealing or caching ────────────────


def test_check_valid_leaves_the_registry_unsealed_and_unmutated() -> None:
    """A configuration check must not consume the registry it inspects.

    ``taskq workgroup validate`` may run in a process that also holds the
    application's module-level registry; a sealed or plan-cached registry
    could no longer accept the providers a later in-process worker owns.
    """
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    def factory(dep: _AsyncGraphClient) -> _HttpClient:
        return _HttpClient()

    registry.register_factory(_HttpClient, Scope.LOOP, factory)

    async def needs_client(payload: _Payload, client: _HttpClient) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("needs_client", needs_client)
    providers_before = registry.providers

    registry.check_valid(actors=[actor], extra_provided={_AsyncGraphClient: Scope.LOOP})

    assert registry.is_sealed is False
    assert registry.providers == providers_before
    # Re-running without extra_provided still runs fresh validation rather than
    # trusting the earlier pass.
    with pytest.raises(MissingProvider):
        registry.check_valid(actors=[actor])

    # The registry is still usable by the worker that comes after the check.
    registry.register_value(_AsyncGraphClient, Scope.LOOP, _AsyncGraphClient())
    registry.validate(actors=[actor])
    assert registry.is_sealed is True


def test_check_valid_refuses_an_already_sealed_registry() -> None:
    """A sealed registry is rejected rather than silently trusted against new inputs."""
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry.validate()

    async def needs_missing(payload: _Payload, dep: _AsyncGraphClient) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("needs_missing", needs_missing)
    with pytest.raises(DIError, match="already sealed"):
        registry.check_valid(actors=[actor])


def test_check_valid_catches_missing_provider() -> None:
    registry = ProviderRegistry()

    def factory(dep: _AsyncGraphClient) -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.TRANSIENT, factory)

    with pytest.raises(MissingProvider) as exc_info:
        registry.check_valid()

    assert "AsyncGraphClient" in exc_info.value.type_name
    assert registry.is_sealed is False

    # A failed check leaves the registry exactly as usable as it found it.
    registry.register_value(_AsyncGraphClient, Scope.LOOP, _AsyncGraphClient())
    registry.validate()
    assert registry.is_sealed is True


def test_check_valid_catches_dependency_cycle() -> None:
    registry = ProviderRegistry()

    def factory_a(b: _AsyncGraphClient) -> _Settings:
        return _Settings()

    def factory_b(a: _Settings) -> _AsyncGraphClient:
        return _AsyncGraphClient()

    registry.register_factory(_Settings, Scope.TRANSIENT, factory_a)
    registry.register_factory(_AsyncGraphClient, Scope.TRANSIENT, factory_b)

    with pytest.raises(DependencyCycle):
        registry.check_valid()


def test_check_valid_catches_scope_violation() -> None:
    registry = ProviderRegistry()
    registry.register_value(_DbPool, Scope.LOOP, _DbPool())

    def factory(pool: _DbPool) -> _Settings:
        return _Settings()

    registry.register_factory(_Settings, Scope.PROCESS, factory)

    with pytest.raises(ScopeViolation):
        registry.check_valid()


def test_check_valid_accepts_worker_injected_providers() -> None:
    """The worker registers ``asyncpg.Pool`` (and friends) itself before
    validating, so a graph depending on one is valid in a child."""
    registry = ProviderRegistry()

    def factory(pool: _DbPool) -> _HttpClient:
        return _HttpClient()

    registry.register_factory(_HttpClient, Scope.LOOP, factory)

    with pytest.raises(MissingProvider):
        registry.check_valid()

    registry.check_valid(extra_provided={_DbPool: Scope.LOOP})
    assert registry.is_sealed is False


def test_check_valid_keeps_a_registered_provider_over_extra_provided() -> None:
    """The application's own registration wins, exactly as it does in the
    worker's bootstrap, so the scope it chose is the scope checked."""
    registry = ProviderRegistry()
    registry.register_value(_DbPool, Scope.LOOP, _DbPool())

    def factory(pool: _DbPool) -> _HttpClient:
        return _HttpClient()

    registry.register_factory(_HttpClient, Scope.LOOP, factory)

    # The registered LOOP provider is a valid dependency of a LOOP provider;
    # the supplied TRANSIENT entry would be a violation if it were applied.
    registry.check_valid(extra_provided={_DbPool: Scope.TRANSIENT})
    assert registry.is_sealed is False


def test_check_valid_catches_missing_actor_dependency() -> None:
    registry = ProviderRegistry()

    async def needs_missing(payload: _Payload, dep: _AsyncGraphClient) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("needs_missing", needs_missing)

    with pytest.raises(MissingProvider) as exc_info:
        registry.check_valid(actors=[actor])

    assert exc_info.value.required_by == "needs_missing"


# ── Plan cache populated ────────────────────────────────────────────────


def test_plan_cache_populated() -> None:
    registry = ProviderRegistry()

    class A:
        pass

    class B:
        def __init__(self, a: A) -> None:
            self.a = a

    class C:
        def __init__(self, b: B) -> None:
            self.b = b

    registry.register_class(A, Scope.LOOP)
    registry.register_class(B, Scope.LOOP)
    registry.register_class(C, Scope.LOOP)

    async def my_actor(payload: _Payload, dep: C) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("my_actor", my_actor)
    registry.validate(actors=[actor])

    plan = registry._plan_cache[("my_actor", Scope.LOOP)]
    assert plan == [A, B, C]


# ── Empty plans omitted ────────────────────────────────────────────────────────


def test_empty_plans_omitted() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    async def no_dep_actor(payload: _Payload) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("no_dep_actor", no_dep_actor)
    registry.validate(actors=[actor])

    assert ("no_dep_actor", Scope.PROCESS) not in registry._plan_cache
    assert ("no_dep_actor", Scope.THREAD) not in registry._plan_cache
    assert ("no_dep_actor", Scope.LOOP) not in registry._plan_cache
    assert ("no_dep_actor", Scope.TRANSIENT) not in registry._plan_cache


# ── Plan cache deterministic ordering ─────────────────────────────────────────


def test_plan_cache_deterministic_ordering() -> None:
    class A1:
        pass

    class B1:
        pass

    class C1:
        def __init__(self, a: A1, b: B1) -> None:
            pass

    def build_registry() -> ProviderRegistry:
        registry = ProviderRegistry()
        registry.register_class(A1, Scope.LOOP)
        registry.register_class(B1, Scope.LOOP)
        registry.register_class(C1, Scope.LOOP)

        async def actor1(payload: _Payload, dep: C1) -> _Result:
            return _Result(y=1)

        actor = _make_actor_ref("actor1", actor1)
        registry.validate(actors=[actor])
        return registry

    r1 = build_registry()
    r2 = build_registry()
    assert r1._plan_cache[("actor1", Scope.LOOP)] == r2._plan_cache[("actor1", Scope.LOOP)]


# ── Multi-actor plan cache ─────────────────────────────────────────────────────


def test_multi_actor_plan_cache() -> None:
    registry = ProviderRegistry()

    class A:
        pass

    class B:
        def __init__(self, a: A) -> None:
            pass

    registry.register_class(A, Scope.LOOP)
    registry.register_class(B, Scope.LOOP)

    async def actor_1(payload: _Payload, dep: A) -> _Result:
        return _Result(y=1)

    async def actor_2(payload: _Payload, dep: B) -> _Result:
        return _Result(y=1)

    ref1 = _make_actor_ref("actor_1", actor_1)
    ref2 = _make_actor_ref("actor_2", actor_2)
    registry.validate(actors=[ref1, ref2])

    plan_1 = registry._plan_cache[("actor_1", Scope.LOOP)]
    plan_2 = registry._plan_cache[("actor_2", Scope.LOOP)]
    assert A in plan_1
    assert A in plan_2
    assert B not in plan_1
    assert B in plan_2


# ── Validation phases run in prescribed order ───────────────────────────────────


def test_missing_provider_raised_before_cycle() -> None:
    registry = ProviderRegistry()

    class _Missing:
        pass

    class _A2:
        pass

    class _B2:
        pass

    def factory_a(missing: _Missing, b: _B2) -> _A2:
        return _A2()

    def factory_b(a: _A2) -> _B2:
        return _B2()

    registry.register_factory(_A2, Scope.LOOP, factory_a)
    registry.register_factory(_B2, Scope.LOOP, factory_b)

    with pytest.raises(MissingProvider):
        registry.validate()


def test_cycle_raised_before_scope_violation() -> None:
    registry = ProviderRegistry()

    class _X2:
        pass

    class _Y2:
        pass

    def factory_x(y: _Y2) -> _X2:
        return _X2()

    def factory_y(x: _X2) -> _Y2:
        return _Y2()

    registry.register_factory(_X2, Scope.PROCESS, factory_x)
    registry.register_factory(_Y2, Scope.TRANSIENT, factory_y)

    with pytest.raises(DependencyCycle):
        registry.validate()


# ── validate() seals and caches ────────────────────────────────────────────


def test_validate_seals_and_caches_plan() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    registry.validate()

    assert registry._validated is True
    assert registry._sealed is True
    assert registry._plan_cache == {}


def test_validate_with_actors_seals_registry() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    async def my_actor(payload: _Payload, dep: _Settings) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("my_actor", my_actor)

    registry.validate(actors=[actor])

    assert registry._validated is True
    assert registry._sealed is True


# ── Defensive invariant (G5) - re-entrant validate() ───────────────────────────


def test_reentrant_validate_raises() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())
    registry._validating = True
    try:
        with pytest.raises(RuntimeError, match="recursively or concurrently"):
            registry.validate()
    finally:
        registry._validating = False


# ── Actor with ctx parameter - ctx excluded from edges ──────────────────────────


def test_actor_ctx_excluded_from_edges() -> None:
    registry = ProviderRegistry()
    registry.register_value(_Settings, Scope.PROCESS, _Settings())

    async def my_actor(payload: _Payload, ctx: JobContext[_Payload], dep: _Settings) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref_with_ctx("my_actor", my_actor)
    registry.validate(actors=[actor])

    plan = registry._plan_cache.get(("my_actor", Scope.PROCESS))
    assert plan is not None
    assert _Settings in plan


# ── Actor with Annotated scope override ─────────────────────────────────────────


def test_actor_annotated_scope_override_in_plan() -> None:
    registry = ProviderRegistry()

    class A:
        pass

    registry.register_value(A, Scope.LOOP, A())

    async def my_actor(payload: _Payload, dep: Annotated[A, Scope.LOOP]) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("my_actor", my_actor)
    registry.validate(actors=[actor])

    plan = registry._plan_cache.get(("my_actor", Scope.LOOP))
    assert plan is not None
    assert A in plan


# ── Regression: _actor_deps_at_scope raises DIError on unresolvable annotation ────


def test_actor_deps_at_scope_raises_on_unresolvable_annotation() -> None:
    from taskq._di._validate import _actor_deps_at_scope

    registry = ProviderRegistry()

    async def bad_actor(
        payload: _Payload,
        dep: "NonexistentType",  # noqa: F821 # Why: intentionally unresolvable forward ref to exercise NameError path in _actor_deps_at_scope # type: ignore[name-defined]
    ) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref("bad_actor", bad_actor)
    with pytest.raises(DIError, match="unresolvable annotation"):
        _actor_deps_at_scope(actor, Scope.LOOP, registry._providers)


def _make_actor_ref_with_rl(
    name: str,
    fn: Any,
    rate_limits: list[str | KeyedRateLimitRef] | None = None,
    reservations: list[str | KeyedReservationRef] | None = None,
) -> ActorRef[Any, Any]:
    """Construct an ActorRef test double with rate_limits/reservations."""
    return ActorRef(
        name=name,
        queue="default",
        fn=fn,
        wants_ctx=False,
        dependencies={},
        payload_type=_Payload,
        result_adapter=TypeAdapter(_Result),
        retry=RetryPolicy(),
        result_ttl=None,
        rate_limits=rate_limits,
        reservations=reservations,
    )


# ── MissingProvider on unknown rate_limits name ──────────────────────────


def test_missing_provider_on_unknown_rate_limit_name() -> None:
    rl_registry = RateLimitRegistry()

    async def my_actor(payload: _Payload) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref_with_rl("my_actor", my_actor, rate_limits=["missing"])
    di_registry = ProviderRegistry()
    di_registry.register_value(_Settings, Scope.PROCESS, _Settings())

    with pytest.raises(MissingProvider) as exc_info:
        di_registry.validate(actors=[actor], rate_limit_registry=rl_registry)
    assert exc_info.value.type_name == "RateLimit"
    assert "my_actor" in exc_info.value.required_by
    assert "missing" in exc_info.value.required_by


@pytest.mark.parametrize(
    ("rate_limits", "reservations"),
    [(["missing"], None), (None, ["missing"])],
    ids=["rate-limit", "reservation"],
)
def test_check_valid_rejects_an_unknown_actor_primitive_name_without_sealing(
    rate_limits: list[str] | None, reservations: list[str] | None
) -> None:
    """The non-mutating pre-flight retains both worker name checks."""
    rl_registry = RateLimitRegistry()

    async def my_actor(payload: _Payload) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref_with_rl(
        "my_actor", my_actor, rate_limits=rate_limits, reservations=reservations
    )
    di_registry = ProviderRegistry()

    with pytest.raises(MissingProvider, match="missing"):
        di_registry.check_valid(actors=[actor], rate_limit_registry=rl_registry)

    assert di_registry.is_sealed is False


def test_check_valid_treats_actor_primitives_as_bootstrap_registered() -> None:
    """Primitives declared on an actor need no separate pre-registration."""
    limit = TokenBucket(name="api", capacity=10, refill_per_second=1, backend="memory")
    reservation = ConcurrencyReservation(name="database", slots=2, lease=30)

    @actor(rate_limits=[limit], reservations=[reservation])
    async def my_actor(payload: _Payload) -> None:
        pass

    @actor(rate_limits=["api"], reservations=["database"])
    async def named_reference_actor(payload: _Payload) -> None:
        pass

    di_registry = ProviderRegistry()
    rl_registry = RateLimitRegistry()

    di_registry.check_valid(
        actors=[my_actor, named_reference_actor], rate_limit_registry=rl_registry
    )

    assert di_registry.is_sealed is False
    assert rl_registry.rate_limits == {}
    assert rl_registry.reservations == {}


def test_check_valid_rejects_conflicting_actor_primitive_configs() -> None:
    """Pre-flight applies bootstrap's duplicate-name configuration guard."""

    @actor(
        rate_limits=[TokenBucket(name="shared", capacity=1, refill_per_second=1, backend="memory")]
    )
    async def first_actor(payload: _Payload) -> None:
        pass

    @actor(
        rate_limits=[TokenBucket(name="shared", capacity=2, refill_per_second=1, backend="memory")]
    )
    async def second_actor(payload: _Payload) -> None:
        pass

    with pytest.raises(ValueError, match="different config"):
        ProviderRegistry().check_valid(
            actors=[first_actor, second_actor], rate_limit_registry=RateLimitRegistry()
        )


# ── MissingProvider on unknown reservations name ─────────────────────────


def test_missing_provider_on_unknown_reservation_name() -> None:
    rl_registry = RateLimitRegistry()

    async def my_actor(payload: _Payload) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref_with_rl("my_actor", my_actor, reservations=["missing"])
    di_registry = ProviderRegistry()
    di_registry.register_value(_Settings, Scope.PROCESS, _Settings())

    with pytest.raises(MissingProvider) as exc_info:
        di_registry.validate(actors=[actor], rate_limit_registry=rl_registry)
    assert exc_info.value.type_name == "ConcurrencyReservation"
    assert "my_actor" in exc_info.value.required_by
    assert "missing" in exc_info.value.required_by


# ── Valid rate-limit and reservation names pass validation ───────────────────────


def test_valid_rate_limit_names_pass_validation() -> None:
    rl_registry = RateLimitRegistry()
    rl_registry.register(
        TokenBucket(name="openai", capacity=10, refill_per_second=1, backend="memory")
    )
    rl_registry.register(ConcurrencyReservation(name="gpu_pool", slots=4, lease=30))

    async def my_actor(payload: _Payload) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref_with_rl(
        "my_actor",
        my_actor,
        rate_limits=["openai"],
        reservations=["gpu_pool"],
    )
    di_registry = ProviderRegistry()
    di_registry.register_value(_Settings, Scope.PROCESS, _Settings())

    di_registry.validate(actors=[actor], rate_limit_registry=rl_registry)
    assert di_registry._validated is True


# ── validate() with rate_limit_registry=None skips name-check (backward compat) ─


def test_validate_without_rate_limit_registry_skips_name_check() -> None:
    async def my_actor(payload: _Payload) -> _Result:
        return _Result(y=1)

    actor = _make_actor_ref_with_rl("my_actor", my_actor, rate_limits=["missing"])
    di_registry = ProviderRegistry()
    di_registry.register_value(_Settings, Scope.PROCESS, _Settings())

    di_registry.validate(actors=[actor])
    assert di_registry._validated is True


# ── Regression: KeyedReservationRef / KeyedRateLimitRef through validate() ──────
# Why: Phase 2b's ``x not in some_dict`` membership test crashes with
# TypeError on unhashable pydantic BaseModel ref instances.  These tests
# exercise the real ``@actor`` decoration → ``ProviderRegistry.validate()``
# end-to-end path (the same path ``_bootstrap.py`` calls at every worker
# startup) with keyed refs present - the gap that let the bug ship.


def test_keyed_reservation_ref_through_validate_does_not_raise_typeerror() -> None:
    """A real @actor with reservations=[KeyedReservationRef(...)] must survive
    ProviderRegistry.validate() without TypeError - the ref is unhashable, so
    the Phase 2b membership test must be guarded by isinstance(x, str)."""
    ref = KeyedReservationRef.typed(
        _Payload,
        base_name="geocode-session",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )

    @actor(reservations=[ref])
    async def my_actor(payload: _Payload) -> None:
        pass

    di_registry = ProviderRegistry()
    rl_registry = RateLimitRegistry()

    di_registry.validate(actors=[my_actor], rate_limit_registry=rl_registry)
    assert di_registry._validated is True


def test_keyed_rate_limit_ref_through_validate_does_not_raise_typeerror() -> None:
    """A real @actor with rate_limits=[KeyedRateLimitRef(...)] must survive
    ProviderRegistry.validate() without TypeError - same reason as the
    reservation equivalent above."""
    ref = KeyedRateLimitRef.typed(
        _Payload,
        base_name="api-per-tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=10,
        refill_per_second=1.0,
    )

    @actor(rate_limits=[ref])
    async def my_actor(payload: _Payload) -> None:
        pass

    di_registry = ProviderRegistry()
    rl_registry = RateLimitRegistry()

    di_registry.validate(actors=[my_actor], rate_limit_registry=rl_registry)
    assert di_registry._validated is True


def test_static_unregistered_name_alongside_keyed_ref_still_raises_missing_provider() -> None:
    """The isinstance(x, str) guard must not silence real MissingProvider
    errors for co-declared static names - only ref instances are skipped."""
    res_ref = KeyedReservationRef.typed(
        _Payload,
        base_name="geocode-session",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )
    rl_ref = KeyedRateLimitRef.typed(
        _Payload,
        base_name="api-per-tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=10,
        refill_per_second=1.0,
    )

    @actor(rate_limits=["missing-rl", rl_ref], reservations=["missing-res", res_ref])
    async def my_actor(payload: _Payload) -> None:
        pass

    di_registry = ProviderRegistry()
    rl_registry = RateLimitRegistry()

    with pytest.raises(MissingProvider) as exc_info:
        di_registry.validate(actors=[my_actor], rate_limit_registry=rl_registry)
    assert exc_info.value.type_name in ("RateLimit", "ConcurrencyReservation")
    assert "missing-" in exc_info.value.required_by


def test_worker_startup_shaped_validate_with_keyed_refs_succeeds() -> None:
    """Mirror _bootstrap.py's actual ``registry.validate(actors=actors_list,
    rate_limit_registry=rl_registry)`` call shape with keyed refs present.

    validate() itself is pure Python (no PG/Redis needed - the asyncpg
    scaffolding in _bootstrap.py wraps this call but is not required to
    exercise the validation path), so a focused unit test using
    ProviderRegistry.validate directly satisfies the end-to-end-through-
    the-documented-entry-point requirement."""
    res_ref = KeyedReservationRef.typed(
        _Payload,
        base_name="geocode-session",
        key_fn=lambda p: p.session_id,
        slots=3,
        lease=timedelta(minutes=5),
    )
    rl_ref = KeyedRateLimitRef.typed(
        _Payload,
        base_name="api-per-tenant",
        key_fn=lambda p: p.tenant_id,
        capacity=10,
        refill_per_second=1.0,
    )

    @actor(rate_limits=[rl_ref], reservations=[res_ref])
    async def my_actor(payload: _Payload) -> None:
        pass

    actors_list: list[ActorRef[Any, Any]] = [my_actor]
    di_registry = ProviderRegistry()
    rl_registry = RateLimitRegistry()

    di_registry.validate(actors=actors_list, rate_limit_registry=rl_registry)
    assert di_registry._validated is True
    assert di_registry._sealed is True

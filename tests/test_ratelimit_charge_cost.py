"""Behavioural tests for per-job variable cost on keyed rate limits.

Owns the feature end to end at the admission boundary:
``KeyedRateLimitRef.cost_fn`` / ``cost_for`` validation, the registry's
charge resolution (one validated payload model for both ``key_fn`` and
``cost_fn``), the cost-over-capacity refusal and its rollback, exact
rollback refunds, and the one-config-per-base_name registration law.

In-memory ``TokenBucket``s driven by ``FakeClock`` keep the suite hermetic;
the real store arms live in the owning integration modules
(``test_ratelimit_keyed_rate_limits_pg.py`` / the token-bucket Redis suite).
"""

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel

from taskq._ids import new_uuid
from taskq.exceptions import RateLimitCostError, RateLimitCostExceededError, ReservationUnavailable
from taskq.ratelimit.composition import AcquiredResource, RateLimitHandle
from taskq.ratelimit.refs import KeyedRateLimitRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.testing.clock import FakeClock

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _CostPayload(BaseModel):
    tenant_id: str
    tokens: float = 1.0
    #: Never a cost input; used to prove error messages do not leak payloads.
    secret: str = ""


def _fixed_ref(
    base_name: str = "api-per-tenant",
    capacity: float = 10.0,
    refill_per_second: float = 0.0,
) -> KeyedRateLimitRef:
    return KeyedRateLimitRef.typed(
        _CostPayload,
        base_name=base_name,
        key_fn=lambda p: p.tenant_id,
        capacity=capacity,
        refill_per_second=refill_per_second,
        backend="memory",
    )


def _tokens_of(payload: _CostPayload) -> float:
    return payload.tokens


def _cost_ref(
    base_name: str = "api-per-tenant",
    capacity: float = 10.0,
    refill_per_second: float = 0.0,
    cost_fn: object = _tokens_of,
) -> KeyedRateLimitRef:
    return KeyedRateLimitRef.typed(
        _CostPayload,
        base_name=base_name,
        key_fn=lambda p: p.tenant_id,
        capacity=capacity,
        refill_per_second=refill_per_second,
        backend="memory",
        cost_fn=cost_fn,  # type: ignore[arg-type]  # Why: tests deliberately pass non-callables/bad return values to exercise cost_for's guard.
    )


async def _acquire(
    reg: RateLimitRegistry,
    rate_limits: list[KeyedRateLimitRef],
    payload: _CostPayload,
    clock: FakeClock,
) -> list[AcquiredResource]:
    return await reg.acquire_for_actor(
        rate_limits=rate_limits,
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=payload,
        clock=clock,
    )


# ── cost_for: default and accepted values ──────────────────────────────


def test_cost_for_returns_one_when_no_cost_fn_is_declared() -> None:
    payload = _CostPayload(tenant_id="acme", tokens=99)
    assert _fixed_ref().cost_for(payload) == 1.0


@pytest.mark.parametrize("raw", [0, 7, 2.5])
def test_cost_for_accepts_finite_non_negative_numbers_as_float(raw: int | float) -> None:
    payload = _CostPayload(tenant_id="acme")
    ref = _cost_ref(cost_fn=lambda _p: raw)
    cost = ref.cost_for(payload)
    assert isinstance(cost, float)
    assert cost == float(raw)


# ── cost_for: rejected values ──────────────────────────────────────────


@pytest.mark.parametrize(
    "raw",
    [True, "5", None],
    ids=["bool", "str", "none"],
)
def test_cost_for_rejects_non_numeric_and_bool_values(raw: object) -> None:
    with pytest.raises(RateLimitCostError, match="finite float >= 0"):
        _cost_ref(cost_fn=lambda _p: raw).cost_for(_CostPayload(tenant_id="acme"))


@pytest.mark.parametrize(
    "raw",
    [float("nan"), float("inf"), -0.5, 10**400],
    ids=["nan", "inf", "negative", "int-overflow"],
)
def test_cost_for_rejects_non_finite_negative_and_out_of_range_values(raw: object) -> None:
    with pytest.raises(RateLimitCostError, match=r"finite float >= 0|past the float range"):
        _cost_ref(cost_fn=lambda _p: raw).cost_for(_CostPayload(tenant_id="acme"))


def test_cost_for_error_does_not_leak_payload_values() -> None:
    """The error is persisted as the job's error_message; payload values are
    caller-controlled and must never appear in it."""
    canary = "canary-tenant-7f3a"
    ref = _cost_ref(cost_fn=lambda _p: -1)
    with pytest.raises(RateLimitCostError) as exc_info:
        ref.cost_for(_CostPayload(tenant_id=canary, secret=canary))
    assert canary not in str(exc_info.value)
    # It names the ref type and namespace instead.
    assert "api-per-tenant" in str(exc_info.value)


# ── registry charge resolution ─────────────────────────────────────────


async def test_resolve_charge_plain_name_costs_one() -> None:
    reg = RateLimitRegistry()
    reg.register(TokenBucket(name="static", capacity=5.0, refill_per_second=0.0, backend="memory"))

    name, cost = await reg._resolve_rate_limit_charge(  # pyright: ignore[reportPrivateUsage]
        "static", payload=None, settings=None
    )

    assert name == "static"
    assert cost == 1.0


async def test_resolve_charge_keyed_ref_without_cost_fn_costs_one() -> None:
    reg = RateLimitRegistry()
    name, cost = await reg._resolve_rate_limit_charge(  # pyright: ignore[reportPrivateUsage]
        _fixed_ref(), payload=_CostPayload(tenant_id="acme"), settings=None
    )

    assert name == "api-per-tenant:acme"
    assert cost == 1.0


async def test_key_fn_and_cost_fn_receive_the_same_validated_model() -> None:
    """The payload is validated once; both callables see the identical
    model instance, so aliases/defaults cannot diverge between the key and
    the cost."""
    key_args: list[BaseModel] = []
    cost_args: list[BaseModel] = []

    def key_fn(p: _CostPayload) -> str:
        key_args.append(p)
        return p.tenant_id

    def cost_fn(p: _CostPayload) -> float:
        cost_args.append(p)
        return p.tokens

    reg = RateLimitRegistry()
    ref = KeyedRateLimitRef.typed(
        _CostPayload,
        base_name="api-per-tenant",
        key_fn=key_fn,
        capacity=10.0,
        refill_per_second=0.0,
        backend="memory",
        cost_fn=cost_fn,
    )

    name, cost = await reg._resolve_rate_limit_charge(  # pyright: ignore[reportPrivateUsage]
        ref, payload={"tenant_id": "acme", "tokens": 4}, settings=None
    )

    assert name == "api-per-tenant:acme"
    assert cost == 4.0
    assert key_args[0] is cost_args[0]
    assert isinstance(key_args[0], _CostPayload)


async def test_invalid_cost_fails_before_the_bucket_is_materialized() -> None:
    reg = RateLimitRegistry()
    ref = _cost_ref(cost_fn=lambda _p: float("nan"))

    with pytest.raises(RateLimitCostError):
        await reg._resolve_rate_limit_charge(  # pyright: ignore[reportPrivateUsage]
            ref, payload=_CostPayload(tenant_id="acme"), settings=None
        )

    assert not reg.has_rate_limit("api-per-tenant:acme")


# ── acquire_for_actor: charging the evaluated cost ────────────────────


async def test_acquire_for_actor_charges_the_payload_derived_cost() -> None:
    reg = RateLimitRegistry()
    ref = _cost_ref(capacity=10.0)
    clock = FakeClock(_START)

    acquired = await _acquire(reg, [ref], _CostPayload(tenant_id="acme", tokens=4), clock)

    assert len(acquired) == 1
    handle = acquired[0]
    assert isinstance(handle, RateLimitHandle)
    assert handle.count == 4.0
    assert handle.decision.requested == 4.0
    # 10 - 4:
    state = await reg.peek("api-per-tenant:acme", clock=clock)
    assert state.tokens_remaining == 6.0


async def test_zero_cost_consumes_no_tokens() -> None:
    reg = RateLimitRegistry()
    ref = _cost_ref(capacity=1.0, cost_fn=lambda _p: 0)
    clock = FakeClock(_START)

    acquired = await _acquire(reg, [ref], _CostPayload(tenant_id="acme"), clock)

    assert isinstance(acquired[0], RateLimitHandle)
    assert acquired[0].count == 0.0
    state = await reg.peek("api-per-tenant:acme", clock=clock)
    assert state.tokens_remaining == 1.0


async def test_fixed_cost_keyed_ref_still_charges_one() -> None:
    reg = RateLimitRegistry()
    clock = FakeClock(_START)

    acquired = await _acquire(
        reg, [_fixed_ref(capacity=5.0)], _CostPayload(tenant_id="acme"), clock
    )

    assert isinstance(acquired[0], RateLimitHandle)
    assert acquired[0].count == 1.0
    state = await reg.peek("api-per-tenant:acme", clock=clock)
    assert state.tokens_remaining == 4.0


# ── acquire_for_actor: unsatisfiable cost ─────────────────────────────


async def test_cost_over_capacity_raises_and_leaves_the_bucket_untouched() -> None:
    reg = RateLimitRegistry()
    ref = _cost_ref(capacity=10.0, cost_fn=lambda p: p.tokens)
    clock = FakeClock(_START)

    with pytest.raises(RateLimitCostExceededError) as exc_info:
        await _acquire(reg, [ref], _CostPayload(tenant_id="acme", tokens=11), clock)

    error = exc_info.value
    assert error.bucket_name == "api-per-tenant:acme"
    assert error.requested == 11.0
    assert error.capacity == 10.0
    assert "11" in str(error) and "10" in str(error)

    state = await reg.peek("api-per-tenant:acme", clock=clock)
    assert state.tokens_remaining == 10.0


async def test_cost_over_capacity_rolls_back_earlier_buckets_and_reservations() -> None:
    """A cost refusal on the second rate limit refunds the first at its exact
    cost and frees the reservation taken before it."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reservation = ConcurrencyReservation(
        name="res", slots=1, lease=timedelta(seconds=10), clock=clock
    )
    reg.register(reservation)
    refundable = _cost_ref(base_name="first", capacity=10.0, cost_fn=lambda _p: 3)
    unsatisfiable = _cost_ref(base_name="second", capacity=2.0, cost_fn=lambda _p: 5)

    with pytest.raises(RateLimitCostExceededError):
        await reg.acquire_for_actor(
            rate_limits=[refundable, unsatisfiable],
            reservations=["res"],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_CostPayload(tenant_id="acme"),
            clock=clock,
        )

    first = await reg.peek("first:acme", clock=clock)
    assert first.tokens_remaining == 10.0, (
        "the first bucket's 3-token charge was not refunded exactly"
    )
    slot = reservation.table.get_slot("res", 0)
    assert slot is not None
    assert slot.job_id is None


async def test_rollback_after_a_denial_refunds_the_exact_cost() -> None:
    """A later bucket's ordinary denial rolls back the earlier bucket at the
    evaluated cost, not the fixed 1.0."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    refundable = _cost_ref(base_name="first", capacity=10.0, cost_fn=lambda _p: 3)
    exhausted = _cost_ref(base_name="second", capacity=1.0, cost_fn=lambda _p: 1)

    # Drain the second bucket so its acquire denies.
    await reg.acquire_for_actor(
        rate_limits=[exhausted],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=_CostPayload(tenant_id="acme"),
        clock=clock,
    )

    with pytest.raises(ReservationUnavailable):
        await reg.acquire_for_actor(
            rate_limits=[refundable, exhausted],
            reservations=[],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=_CostPayload(tenant_id="acme"),
            clock=clock,
        )

    first = await reg.peek("first:acme", clock=clock)
    assert first.tokens_remaining == 10.0, "rolled back 1.0 instead of the charged 3.0"


async def test_successful_composition_does_not_refund_after_release() -> None:
    """Post-actor release consumes the cost permanently, exactly as for the
    fixed-cost path."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    ref = _cost_ref(capacity=10.0, cost_fn=lambda _p: 6)

    acquired = await _acquire(reg, [ref], _CostPayload(tenant_id="acme"), clock)
    await reg.release_for_actor(acquired)

    state = await reg.peek("api-per-tenant:acme", clock=clock)
    assert state.tokens_remaining == 4.0


# ── SlidingWindow stays fixed-cost ────────────────────────────────────


async def test_cost_bearing_ref_colliding_with_a_static_sliding_window_fails_loudly() -> None:
    """A keyed ref materializes a TokenBucket; if its concrete name already
    holds a static SlidingWindow the cost cannot be charged, so the
    admission fails loudly instead of silently charging 1.0."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(
        SlidingWindow(name="api:acme", limit=5, window=timedelta(seconds=10), backend="memory")
    )

    with pytest.raises(RateLimitCostError, match="SlidingWindow"):
        await _acquire(
            reg,
            [_cost_ref(base_name="api", cost_fn=lambda _p: 2)],
            _CostPayload(tenant_id="acme"),
            clock,
        )


# ── one config per base_name ──────────────────────────────────────────


def test_same_ref_content_registers_idempotently() -> None:
    def shared_cost(_payload: BaseModel) -> float:
        return 2.0

    reg = RateLimitRegistry()
    reg.register_keyed_rate_limit_ref(_cost_ref(cost_fn=shared_cost))
    reg.register_keyed_rate_limit_ref(_cost_ref(cost_fn=shared_cost))


def test_mixing_cost_and_fixed_refs_on_one_base_name_is_refused() -> None:
    reg = RateLimitRegistry()
    reg.register_keyed_rate_limit_ref(_fixed_ref())

    with pytest.raises(ValueError, match=r"cost_fn"):
        reg.register_keyed_rate_limit_ref(_cost_ref(cost_fn=lambda _p: 2))


def test_mixing_fixed_and_cost_refs_on_one_base_name_is_refused_in_reverse() -> None:
    reg = RateLimitRegistry()
    reg.register_keyed_rate_limit_ref(_cost_ref(cost_fn=lambda _p: 2))

    with pytest.raises(ValueError, match=r"cost_fn"):
        reg.register_keyed_rate_limit_ref(_fixed_ref())


def test_two_distinct_cost_fns_on_one_base_name_are_refused() -> None:
    reg = RateLimitRegistry()
    reg.register_keyed_rate_limit_ref(_cost_ref(cost_fn=lambda _p: 2))

    with pytest.raises(ValueError, match=r"cost_fn"):
        reg.register_keyed_rate_limit_ref(_cost_ref(cost_fn=lambda _p: 3))

"""A refund must go back to the store that actually paid.

With ``backend="redis"`` and the default ``rate_limit_pg_fallback_enabled``,
an acquire during a Redis outage falls through to Postgres and consumes a
token THERE. The refund is dispatched from the decision that acquire
returned, so it has to follow that decision's backend -- not the
primitive's static configuration.

Getting it wrong costs twice. Postgres, which actually paid, is never
repaid: for a fixed-quota bucket (``refill_per_second == 0``) nothing ever
puts that token back, so the loss is PERMANENT. And Redis, which never
spent anything, is credited a token out of thin air -- quota inflation on
one store and quota destruction on the other, from one failed job.

Needs both stores: a mock of either one would not exercise the fallback.
"""

import asyncio
from datetime import timedelta

import asyncpg
import pytest
import redis as _redis_mod
import redis.asyncio as redis_async
from pydantic import BaseModel

from taskq._ids import new_base62, new_uuid
from taskq.backend.clock import SystemClock
from taskq.exceptions import RateLimitCostExceededError
from taskq.ratelimit import TokenBucket
from taskq.ratelimit.refs import KeyedRateLimitRef, KeyedReservationRef
from taskq.ratelimit.registry import RateLimitRegistry
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema
from tests._ratelimit_store_gates import GatedTokenBucket

pytestmark = [pytest.mark.integration, pytest.mark.redis]


class _CostPayload(BaseModel):
    tenant_id: str


class _OutageScript:
    async def __call__(self, **kwargs: object) -> object:
        raise _redis_mod.ConnectionError("connection lost")


class _OutageRedis:
    """A Redis client whose every scripted call fails, as in a real outage.

    Each primitive caches the script object it registered, so the process
    that rides out the outage has to be a DIFFERENT instance from the one
    that spent against a healthy Redis -- which is also how it looks in
    production: two workers, one of which loses its Redis connection.
    """

    def register_script(self, script: bytes) -> object:
        return _OutageScript()


def _settings(schema: ModulePgSchema, redis_url: str) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {
            "pg_dsn": schema.pg_dsn,
            "schema_name": schema.schema_name,
            "redis_url": redis_url,
        },
    )


async def test_fixed_quota_refund_repays_postgres_after_a_redis_outage(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    redis_url: str,
) -> None:
    """The sharpest case: a bucket that never refills, so a lost token is lost forever."""
    settings = _settings(module_pg_schema, redis_url)
    name = f"refund_tb_{new_base62()}"
    clock = SystemClock()

    # The worker that still has Redis, and the one whose Redis went away.
    connected = TokenBucket(name, capacity=2.0, refill_per_second=0.0, backend="redis")
    bucket = TokenBucket(name, capacity=2.0, refill_per_second=0.0, backend="redis")
    # A read-only view of the same bucket's Postgres state.
    pg_view = TokenBucket(name, capacity=2.0, refill_per_second=0.0, backend="postgres")
    client = redis_async.from_url(redis_url, decode_responses=False, socket_timeout=None)

    try:
        healthy = await connected.acquire(
            redis_client=client, pg_pool=module_pg_pool, clock=clock, settings=settings
        )
        assert healthy.allowed and healthy.backend == "redis"

        during_outage = await bucket.acquire(
            redis_client=_OutageRedis(),
            pg_pool=module_pg_pool,
            clock=clock,
            settings=settings,
        )
        assert during_outage.allowed
        assert during_outage.backend == "postgres", "the outage must fall back to Postgres"

        pg_after_acquire = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
        assert pg_after_acquire.tokens_remaining == 1.0, "Postgres paid the token"

        # The job fails and its token is handed back. Redis is healthy again by
        # now -- the outage was transient -- which is exactly when refunding to
        # the wrong store is silent.
        await bucket.refund(
            during_outage,
            redis_client=client,
            pg_pool=module_pg_pool,
            clock=clock,
            settings=settings,
        )

        pg_after_refund = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
        assert pg_after_refund.tokens_remaining == 2.0, (
            f"Postgres spent the token and was never repaid: "
            f"{pg_after_refund.tokens_remaining} of 2.0 left, permanently"
        )

        redis_after_refund = await connected.peek(redis_client=client, settings=settings)
        assert redis_after_refund.tokens_remaining == 1.0, (
            f"Redis was credited a token it never spent: "
            f"{redis_after_refund.tokens_remaining} of 2.0"
        )
    finally:
        await client.aclose()


async def test_variable_cost_composition_rollback_repays_postgres_after_a_redis_outage(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    redis_url: str,
) -> None:
    """A keyed variable charge falls back to PG, and a later composition
    refusal refunds that exact charge to PG rather than the fixed 1.0."""
    settings = _settings(module_pg_schema, redis_url)
    base = f"refund_keyed_{new_base62()}"
    first_name = f"{base}-first"
    registry = RateLimitRegistry()
    first = KeyedRateLimitRef.typed(
        _CostPayload,
        base_name=first_name,
        key_fn=lambda p: p.tenant_id,
        capacity=10,
        refill_per_second=0,
        backend="redis",
        cost_fn=lambda _p: 4,
    )
    unsatisfiable = KeyedRateLimitRef.typed(
        _CostPayload,
        base_name=f"{base}-second",
        key_fn=lambda p: p.tenant_id,
        capacity=2,
        refill_per_second=0,
        backend="redis",
        cost_fn=lambda _p: 5,
    )
    payload = _CostPayload(tenant_id="acme")
    clock = SystemClock()

    acquired = await registry.acquire_for_actor(
        rate_limits=[first],
        reservations=[],
        job_id=new_uuid(),
        worker_id=new_uuid(),
        payload=payload,
        redis_client=_OutageRedis(),
        pg_pool=module_pg_pool,
        clock=clock,
        settings=settings,
    )
    assert acquired[0].name == f"{first_name}:acme"

    pg_view = TokenBucket(acquired[0].name, capacity=10, refill_per_second=0, backend="postgres")
    after_charge = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
    assert after_charge.tokens_remaining == 6.0, "Postgres must pay the 4-token cost"

    with pytest.raises(RateLimitCostExceededError):
        await registry.acquire_for_actor(
            rate_limits=[first, unsatisfiable],
            reservations=[],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            payload=payload,
            redis_client=_OutageRedis(),
            pg_pool=module_pg_pool,
            clock=clock,
            settings=settings,
        )

    after_rollback = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
    assert after_rollback.tokens_remaining == 6.0, (
        "the rolled-back composition must repay all 4 tokens to the PG store that paid them"
    )


@pytest.mark.parametrize("style", ["log", "gcra"])
async def test_sliding_window_refund_repays_postgres_after_a_redis_outage(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    redis_url: str,
    style: str,
) -> None:
    """SlidingWindow carries the identical defect and must behave identically."""
    settings = _settings(module_pg_schema, redis_url)
    name = f"refund_sw_{style}_{new_base62()}"
    clock = SystemClock()

    connected = SlidingWindow(
        name, limit=2, window=timedelta(seconds=60), backend="redis", style=style
    )
    window = SlidingWindow(
        name, limit=2, window=timedelta(seconds=60), backend="redis", style=style
    )
    pg_view = SlidingWindow(
        name, limit=2, window=timedelta(seconds=60), backend="postgres", style=style
    )
    client = redis_async.from_url(redis_url, decode_responses=False, socket_timeout=None)

    try:
        healthy = await connected.acquire(
            redis_client=client, pg_pool=module_pg_pool, clock=clock, settings=settings
        )
        assert healthy.allowed and healthy.backend == "redis"

        during_outage = await window.acquire(
            redis_client=_OutageRedis(),
            pg_pool=module_pg_pool,
            clock=clock,
            settings=settings,
        )
        assert during_outage.allowed
        assert during_outage.backend == "postgres"

        assert (await pg_view.peek(pg_pool=module_pg_pool, settings=settings)).remaining == 1.0

        await window.refund(
            during_outage,
            redis_client=client,
            pg_pool=module_pg_pool,
            clock=clock,
            settings=settings,
        )

        pg_after = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
        assert pg_after.remaining == 2.0, (
            f"the Postgres window kept the admission it was refunded for: "
            f"{pg_after.remaining} of 2 left"
        )

        redis_after = await connected.peek(redis_client=client, settings=settings)
        assert redis_after.remaining == 1.0, (
            f"the Redis window was credited an admission it never held: {redis_after.remaining}"
        )
    finally:
        await client.aclose()


async def test_cancelled_composition_refunds_variable_cost_charge_to_postgres(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    redis_url: str,
) -> None:
    """A cancelled composition repays a multi-token fallback charge to PG.

    The keyed bucket spends four tokens in Postgres because Redis is down.
    The cancellation arrives while a later acquire is in flight, so the keyed
    handles are rolled back through the composition's cancellation path. The
    refund must land on the store the decision names, for the exact cost: a
    fixed-quota bucket never refills, so a default one-token refund, or one
    credited to the healthy Redis, loses quota in Postgres permanently. The
    keyed reservation acquired ahead of the charge must free its real slot too.
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema, redis_url)
    base = f"refund_cancelled_{new_base62()}"
    keyed_name = f"{base}:acme"
    reservation_name = f"{base}-session:acme"
    pending_name = f"{base}-pending"
    clock = SystemClock()
    payload = _CostPayload(tenant_id="acme")
    released: list[str] = []

    keyed = KeyedRateLimitRef.typed(
        _CostPayload,
        base_name=base,
        key_fn=lambda p: p.tenant_id,
        capacity=10,
        refill_per_second=0,
        backend="redis",
        cost_fn=lambda _p: 4,
    )
    reservation = KeyedReservationRef.typed(
        _CostPayload,
        base_name=f"{base}-session",
        key_fn=lambda p: p.tenant_id,
        slots=1,
        lease=timedelta(seconds=10),
    )
    # A healthy Redis view of the same bucket: a refund wrongly credited to
    # Redis would carry it from 1.0 back to its 2.0 cap.
    redis_view = TokenBucket(keyed_name, capacity=2.0, refill_per_second=0.0, backend="redis")
    # The acquire the cancellation lands in: a real PG write that commits
    # before the cancellation, recovered and refunded ahead of the keyed charge.
    pending = GatedTokenBucket(
        pending_name,
        capacity=2.0,
        refill_per_second=0.0,
        backend="postgres",
        release_log=released,
    )
    registry = RateLimitRegistry()
    registry.register(pending)
    client = redis_async.from_url(redis_url, decode_responses=False, socket_timeout=None)

    try:
        healthy = await redis_view.acquire(
            redis_client=client, pg_pool=module_pg_pool, clock=clock, settings=settings
        )
        assert healthy.allowed and healthy.backend == "redis"

        composition = asyncio.create_task(
            registry.acquire_for_actor(
                rate_limits=[keyed, pending_name],
                reservations=[reservation],
                job_id=new_uuid(),
                worker_id=new_uuid(),
                payload=payload,
                redis_client=_OutageRedis(),
                pg_pool=module_pg_pool,
                clock=clock,
                settings=settings,
            )
        )
        await pending.acquire_started.wait()

        pg_view = TokenBucket(keyed_name, capacity=10, refill_per_second=0, backend="postgres")
        after_charge = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
        assert after_charge.tokens_remaining == 6.0, "Postgres must pay the 4-token cost"

        reason = "cancelled after the fallback charge"
        composition.cancel(reason)
        await asyncio.sleep(0)
        pending.return_gate.set()
        with pytest.raises(asyncio.CancelledError) as cancelled:
            await composition
        assert cancelled.value.args == (reason,)

        after_rollback = await pg_view.peek(pg_pool=module_pg_pool, settings=settings)
        assert after_rollback.tokens_remaining == 10.0, (
            "the cancelled composition must repay all four tokens to the PG store that paid them"
        )
        redis_after = await redis_view.peek(redis_client=client, settings=settings)
        assert redis_after.tokens_remaining == 1.0, (
            f"Redis never spent this charge and must not be credited it: "
            f"{redis_after.tokens_remaining} of 2.0"
        )
        pending_after = await pending.peek(pg_pool=module_pg_pool, settings=settings)
        assert pending_after.tokens_remaining == 2.0, (
            "the in-flight acquire's committed spend must be refunded too"
        )
        assert released == [pending_name], (
            "released records the gated in-flight bucket's refund (the keyed "
            "bucket and reservation were refunded too, asserted above via "
            "their store reads rather than the gated double's log)"
        )

        async with module_pg_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT job_id FROM {schema}.reservation_slots "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
                "WHERE bucket_name = $1",
                reservation_name,
            )
        assert len(rows) == 1
        assert rows[0]["job_id"] is None, (
            "the cancelled composition must free the keyed reservation's real slot"
        )
    finally:
        await client.aclose()

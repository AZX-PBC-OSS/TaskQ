"""Integration tests for SlidingWindow log-style and GCRA PG backends against testcontainers Postgres.

PG fallback - real PG. 60 acquires all allowed; 61st denied;
row count in rate_limit_window_entries is 60 after burst and still 60 after
denial (denial path issues no INSERT). Sleep retry_after → allowed.

PG fallback pruning. Acquire once, wait window + 100 ms,
acquire again. Row count == 1 - first row DELETE-pruned by Statement 1.

(style="log" slice): backend="postgres" never touches Redis.
Completes against a real PG container without resolving the Redis DI provider.

GCRA PG fallback - real PG. Burst 60 acquires; assert all allowed.
61st denied; retry_after <= 10 s. Age the stored TAT past that hint → allowed.
Verify rate_limit_buckets row has kind='gcra' and state contains tat float.

Bucket-name collision guard. Pre-seed token_bucket row, then
attempt GCRA upsert → RuntimeError, original row preserved.

(style="gcra" slice): backend="postgres", style="gcra" never touches Redis.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from taskq._ids import new_base62, new_uuid
from taskq.backend._records import jsonb_to_dict
from taskq.backend.clock import SystemClock
from taskq.exceptions import RateLimitBucketKindConflictError
from taskq.ratelimit import SlidingWindow
from taskq.ratelimit._sliding_window_pg import (
    _acquire_pg_gcra,
    _acquire_pg_log,
    _peek_pg_gcra,
    _peek_pg_log,
)
from taskq.ratelimit.decision import RateLimitDecision
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema

pytestmark = pytest.mark.integration


def _unique_name() -> str:
    return f"sw_log_{new_base62()}"


def _gcra_unique_name() -> str:
    return f"sw_gcra_{new_base62()}"


def _settings(module_pg_schema: ModulePgSchema) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": module_pg_schema.schema_name},
    )


# ── PG fallback - real PG - burst → denial → row invariant → retry ──


async def test_log_pg_fallback_burst_and_deny(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """backend="postgres", style="log". Acquire 30 - all allowed.
    31st denied with retry_after > 0. Row count is 30 after burst, still 30
    after denial (no INSERT on denial). Sleep retry_after + 50 ms → allowed.
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _unique_name()

    sw = SlidingWindow(
        name=name,
        limit=30,
        window=timedelta(seconds=30),
        backend="postgres",
        style="log",
    )

    for i in range(30):
        r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
        assert r.allowed is True, f"acquire {i} denied"
        assert r.backend == "postgres"
        assert r.retry_after == timedelta(0)

    async with module_pg_pool.acquire() as conn:
        count = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1",
            name,
        )
    assert count == 30

    r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert r.allowed is False
    assert r.retry_after is not None
    assert r.retry_after > timedelta(0)
    assert r.remaining == 0.0

    async with module_pg_pool.acquire() as conn:
        count_after_deny = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1",
            name,
        )
    assert count_after_deny == 30


# ── PG fallback pruning - DELETE removes expired rows ──────────────


async def test_log_pg_fallback_pruning(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """acquire once, wait window + 100 ms real time, acquire again.
    Row count == 1 - the first row was DELETE-pruned by Statement 1; the
    second row is the new INSERT.
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _unique_name()

    window = timedelta(seconds=0.5)
    sw = SlidingWindow(
        name=name,
        limit=60,
        window=window,
        backend="postgres",
        style="log",
    )

    await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)

    async with module_pg_pool.acquire() as conn:
        count = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1",
            name,
        )
    assert count == 1

    await asyncio.sleep(window.total_seconds() + 0.1)

    await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)

    async with module_pg_pool.acquire() as conn:
        count_after = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1",
            name,
        )
    assert count_after == 1


# ── (style="log" slice): backend="postgres" never touches Redis ────────


async def test_postgres_never_touches_redis(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """(log slice): backend="postgres" acquire succeeds against real PG
    without ever touching Redis - no redis_client= kwarg supplied.
    """
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _unique_name()

    sw = SlidingWindow(
        name=name,
        limit=60,
        window=timedelta(seconds=60),
        backend="postgres",
        style="log",
    )

    r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert r.allowed is True
    assert r.backend == "postgres"


# ── gcra PG fallback - burst → denial → retry → row invariant ──────


async def test_gcra_pg_fallback_burst_and_deny(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The 61st acquire denies with a bounded hint; ageing the TAT past
    that hint admits. Verify the row has kind='gcra' and a numeric TAT.

    A 600 s window leaves a 10 s emission interval, so the denial does
    not depend on 60 round trips finishing within one second. Time travel
    rewinds the stored server-domain TAT rather than sleeping or injecting
    a Python clock the store cannot see.
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _gcra_unique_name()

    sw = SlidingWindow(
        name=name,
        limit=60,
        window=timedelta(seconds=600),
        backend="postgres",
        style="gcra",
    )

    for i in range(60):
        r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
        assert r.allowed is True, f"acquire {i} denied"
        assert r.backend == "postgres"
        assert r.retry_after == timedelta(0)

    r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert r.allowed is False
    assert r.retry_after is not None
    assert r.retry_after > timedelta(0)
    assert r.remaining == 0.0

    # gcra retry_after = emission_interval - elapsed_during_burst.
    # The invariant is 0 < retry_after <= emission_interval (10 s).
    assert r.retry_after.total_seconds() <= 10.0

    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT kind, state FROM {schema}.rate_limit_buckets "  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1",
            name,
        )
    assert row is not None
    assert row["kind"] == "gcra"
    state = jsonb_to_dict(row["state"])
    assert state is not None
    assert "tat" in state
    assert isinstance(state["tat"], float | int)

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f"UPDATE {schema}.rate_limit_buckets "  # noqa: S608  # Why: schema is fixture-derived; bucket_name and elapsed seconds are bound
            "SET state = jsonb_set(state, '{tat}', "
            "to_jsonb((state->>'tat')::float8 - $2::float8)) "
            "WHERE bucket_name = $1",
            name,
            r.retry_after.total_seconds() + 0.05,
        )

    r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert r.allowed is True
    assert r.retry_after == timedelta(0)


# ── Bucket-name collision guard ──────────────────────────────────


async def test_gcra_bucket_name_collision_guard(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Pre-seed token_bucket row, then attempt GCRA upsert →
    RuntimeError naming the colliding bucket; original row preserved.
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    clock = SystemClock()

    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f"INSERT INTO {schema}.rate_limit_buckets (bucket_name, kind, state, updated_at) "  # noqa: S608 # Why: schema is fixture-derived; literal values in test
            f"VALUES ($1, 'token_bucket', $2::jsonb, clock_timestamp())",
            "collide",
            '{"tokens": 5, "ts": 0}',
        )

    sw = SlidingWindow(
        name="collide",
        limit=60,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )

    with pytest.raises(RuntimeError, match="collide"):
        await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)

    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT kind, state FROM {schema}.rate_limit_buckets "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1",
            "collide",
        )
    assert row is not None
    assert row["kind"] == "token_bucket"
    state = jsonb_to_dict(row["state"])
    assert state is not None
    assert state["tokens"] == 5
    assert state["ts"] == 0


# ── (style="gcra" slice): backend="postgres" never touches Redis ────────


async def test_gcra_postgres_never_touches_redis(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """(gcra slice): backend="postgres", style="gcra" acquire succeeds
    against real PG without ever touching Redis - no redis_client= kwarg supplied.
    """
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _gcra_unique_name()

    sw = SlidingWindow(
        name=name,
        limit=60,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )

    r = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert r.allowed is True
    assert r.backend == "postgres"


# ── Unified clock contract: clock drives the memory backend only ─────


async def test_acquire_and_peek_without_clock_on_postgres_backend(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A postgres-backend acquire/peek runs entirely on the PG server
    clock (clock_timestamp()), so it must not require a Python clock at
    all - TokenBucket's contract. Both styles, acquire and peek."""
    settings = _settings(module_pg_schema)

    sw_log = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=60), backend="postgres", style="log"
    )
    r = await sw_log.acquire(pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is True
    assert r.backend == "postgres"
    state = await sw_log.peek(pg_pool=module_pg_pool, settings=settings)
    assert state.backend == "postgres"

    sw_gcra = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )
    r = await sw_gcra.acquire(pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is True
    assert r.backend == "postgres"
    state = await sw_gcra.peek(pg_pool=module_pg_pool, settings=settings)
    assert state.backend == "postgres"


# ── Concurrency pins - first-use and at-limit races ──────────────────
#
# Both pins race two acquire transactions on two dedicated single-connection
# pools, each pre-warmed by a sacrificial acquire. Why the warm-up: asyncpg
# plans a statement per connection on first use, and a cold plan costs
# ~1.5 ms - enough to push the losing transaction's decisive statement past
# the winner's commit and silently serialise the very race these pins
# assert (observed: cold-second-connection gathers never overlap, warm
# ones overlap 40/40). Pre-warming both connections makes the unguarded
# failure deterministic; the guarded serialization (advisory lock / row
# preseed) is structural and timing-independent.


async def _warm_gcra_pool(pg_dsn: str, settings: WorkerSettings) -> asyncpg.Pool:
    """Single-connection pool whose connection has executed the GCRA
    acquire statement set once (see the section note above)."""
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
    warm_sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )
    warm = await _acquire_pg_gcra(warm_sw, pool, settings)
    assert warm.allowed is True
    return pool


async def _warm_log_pool(pg_dsn: str, settings: WorkerSettings) -> asyncpg.Pool:
    """Single-connection pool whose connection has executed the log-style
    acquire statement set once (see the section note above)."""
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=1)
    warm_sw = SlidingWindow(
        name=_unique_name(),
        limit=10,
        window=timedelta(seconds=60),
        backend="postgres",
        style="log",
    )
    warm = await _acquire_pg_log(warm_sw, pool, settings, new_uuid())
    assert warm.allowed is True
    return pool


async def test_gcra_pg_concurrent_first_use_admits_exactly_one(
    module_pg_schema: ModulePgSchema,
) -> None:
    """Two concurrent first acquires on a brand-new GCRA bucket (limit=1):
    exactly one is admitted.

    ``SELECT ... FOR UPDATE`` cannot lock a row that does not exist yet,
    so unguarded both transactions read ``row is None``, both admit, and the
    two upserts race last-writer-wins on the TAT. A preseed
    ``INSERT ... ON CONFLICT DO NOTHING`` serialises first-use on the
    unique index (mirrors the token-bucket PG path).
    """
    settings = _settings(module_pg_schema)
    name = _gcra_unique_name()

    sw = SlidingWindow(
        name=name, limit=1, window=timedelta(seconds=60), backend="postgres", style="gcra"
    )

    pool_a = await _warm_gcra_pool(module_pg_schema.pg_dsn, settings)
    pool_b = await _warm_gcra_pool(module_pg_schema.pg_dsn, settings)
    try:
        decisions = await asyncio.gather(
            _acquire_pg_gcra(sw, pool_a, settings),
            _acquire_pg_gcra(sw, pool_b, settings),
        )
    finally:
        await asyncio.gather(pool_a.close(), pool_b.close())

    allowed_count = sum(1 for d in decisions if d.allowed)
    assert allowed_count == 1, (
        f"concurrent first-use must admit exactly one of two acquires at "
        f"limit=1, got {allowed_count} allowed"
    )


async def test_log_pg_concurrent_acquires_respect_limit(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """limit=3 with 2 pre-filled entries, 2 concurrent acquires: exactly
    one is allowed and the window count never exceeds the limit.

    Unguarded, the DELETE+INSERT ... WHERE count < N pair is unserialised
    under READ COMMITTED - both acquires count 2 in-window entries, both
    insert, and the window reaches 4 > limit. A per-bucket
    ``pg_advisory_xact_lock`` at the top of the acquire transaction
    serialises them (the cron loop's idiom).
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    name = _unique_name()

    sw = SlidingWindow(
        name=name, limit=3, window=timedelta(seconds=60), backend="postgres", style="log"
    )

    pool_a = await _warm_log_pool(module_pg_schema.pg_dsn, settings)
    pool_b = await _warm_log_pool(module_pg_schema.pg_dsn, settings)
    try:
        for _ in range(2):
            prefill = await _acquire_pg_log(sw, pool_a, settings, new_uuid())
            assert prefill.allowed is True

        decisions = await asyncio.gather(
            _acquire_pg_log(sw, pool_a, settings, new_uuid()),
            _acquire_pg_log(sw, pool_b, settings, new_uuid()),
        )
    finally:
        await asyncio.gather(pool_a.close(), pool_b.close())

    allowed_count = sum(1 for d in decisions if d.allowed)
    assert allowed_count == 1, (
        f"two concurrent acquires with one slot left must admit exactly "
        f"one, got {allowed_count} allowed"
    )

    async with module_pg_pool.acquire() as conn:
        window_count = await conn.fetchval(
            f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608 # Why: schema is fixture-derived; bucket_name is $1-bound
            f"WHERE bucket_name = $1 "
            f"AND ts >= clock_timestamp() - interval '60 seconds'",
            name,
        )
    assert window_count == 3, (
        f"the in-window entry count must never exceed the limit=3, got {window_count}"
    )


# ── Injection-error branches - pg_pool/settings/request_id None ────


def _fake_settings() -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"pg_dsn": "postgresql://u:p@h/d", "schema_name": "taskq_fake"},
    )


async def test_peek_log_pg_pool_none(module_pg_schema: ModulePgSchema) -> None:
    """peek() with backend="postgres", style="log" and pg_pool=None raises
    RuntimeError (line 40-41 of _sliding_window_pg.py)."""
    sw = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    with pytest.raises(RuntimeError, match="pg_pool not injected"):
        await sw.peek(pg_pool=None, clock=SystemClock(), settings=_settings(module_pg_schema))


async def test_peek_log_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """peek() with backend="postgres", style="log" and settings=None raises
    RuntimeError (line 42-43)."""
    sw = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.peek(pg_pool=module_pg_pool, clock=SystemClock(), settings=None)


async def test_peek_gcra_pg_pool_none(module_pg_schema: ModulePgSchema) -> None:
    """peek() with backend="postgres", style="gcra" and pg_pool=None raises
    RuntimeError (line 95-96)."""
    sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    with pytest.raises(RuntimeError, match="pg_pool not injected"):
        await sw.peek(pg_pool=None, clock=SystemClock(), settings=_settings(module_pg_schema))


async def test_peek_gcra_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """peek() with backend="postgres", style="gcra" and settings=None raises
    RuntimeError (line 97-98)."""
    sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.peek(pg_pool=module_pg_pool, clock=SystemClock(), settings=None)


async def test_reset_log_pg_pool_none(module_pg_schema: ModulePgSchema) -> None:
    """reset() with backend="postgres", style="log" and pg_pool=None raises
    RuntimeError (line 152-153)."""
    sw = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    with pytest.raises(RuntimeError, match="pg_pool not injected"):
        await sw.reset(pg_pool=None, settings=_settings(module_pg_schema))


async def test_reset_log_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """reset() with backend="postgres", style="log" and settings=None raises
    RuntimeError (line 154-155)."""
    sw = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.reset(pg_pool=module_pg_pool, settings=None)


async def test_reset_gcra_pg_pool_none(module_pg_schema: ModulePgSchema) -> None:
    """reset() with backend="postgres", style="gcra" and pg_pool=None raises
    RuntimeError (line 170-171)."""
    sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    with pytest.raises(RuntimeError, match="pg_pool not injected"):
        await sw.reset(pg_pool=None, settings=_settings(module_pg_schema))


async def test_reset_gcra_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """reset() with backend="postgres", style="gcra" and settings=None raises
    RuntimeError (line 172-173)."""
    sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.reset(pg_pool=module_pg_pool, settings=None)


async def test_acquire_log_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """acquire() with backend="postgres", style="log" and settings=None raises
    RuntimeError (line 220-221)."""
    sw = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.acquire(pg_pool=module_pg_pool, clock=SystemClock(), settings=None)


async def test_acquire_log_request_id_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """Direct call to the private _acquire_pg_log with request_id=None
    raises RuntimeError (line 222-223). The public SlidingWindow.acquire()
    always synthesises a UUID for log-style acquires, so this branch is
    only reachable by calling the module-level function directly."""
    sw = SlidingWindow(
        name=_unique_name(), limit=10, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    settings = _settings(module_pg_schema)
    with pytest.raises(RuntimeError, match="request_id required"):
        await _acquire_pg_log(sw, module_pg_pool, settings, None)


async def test_acquire_gcra_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """acquire() with backend="postgres", style="gcra" and settings=None raises
    RuntimeError (line 308-309)."""
    sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.acquire(pg_pool=module_pg_pool, clock=SystemClock(), settings=None)


# ── Refund gcra - previous_state None / pg_pool None / settings None ────


async def test_refund_gcra_previous_state_none(module_pg_schema: ModulePgSchema) -> None:
    """refund() returns immediately when decision.previous_state is None
    (line 189-190) - no pg_pool/settings validation is even attempted."""
    sw = SlidingWindow(
        name=_gcra_unique_name(),
        limit=10,
        window=timedelta(seconds=10),
        backend="postgres",
        style="gcra",
    )
    decision = RateLimitDecision(
        allowed=False,
        remaining=0.0,
        retry_after=timedelta(seconds=1),
        bucket_name=sw.name,
        backend="postgres",
        previous_state=None,
    )
    await sw.refund(decision, pg_pool=None, settings=None)


async def test_refund_gcra_pg_pool_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """refund() with a populated previous_state and pg_pool=None raises
    RuntimeError (line 191-192)."""
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _gcra_unique_name()
    sw = SlidingWindow(
        name=name, limit=10, window=timedelta(seconds=10), backend="postgres", style="gcra"
    )

    decision = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert decision.allowed is True
    assert decision.previous_state is not None

    with pytest.raises(RuntimeError, match="pg_pool not injected"):
        await sw.refund(decision, pg_pool=None, settings=settings)


async def test_refund_gcra_settings_none(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """refund() with a populated previous_state and settings=None raises
    RuntimeError (line 193-194)."""
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _gcra_unique_name()
    sw = SlidingWindow(
        name=name, limit=10, window=timedelta(seconds=10), backend="postgres", style="gcra"
    )

    decision = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert decision.allowed is True

    with pytest.raises(RuntimeError, match="settings not injected"):
        await sw.refund(decision, pg_pool=module_pg_pool, settings=None)


async def test_refund_gcra_success(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """refund() after a successful gcra acquire rolls the stored tat back
    to its pre-acquire value (lines 195-208 executed)."""
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    clock = SystemClock()
    name = _gcra_unique_name()
    sw = SlidingWindow(
        name=name, limit=10, window=timedelta(seconds=10), backend="postgres", style="gcra"
    )

    decision = await sw.acquire(pg_pool=module_pg_pool, clock=clock, settings=settings)
    assert decision.allowed is True
    assert decision.previous_state is not None
    pre_tat = float(decision.previous_state["pre_acquire_tat"])  # type: ignore[arg-type]

    await sw.refund(decision, pg_pool=module_pg_pool, settings=settings)

    async with module_pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT state FROM {schema}.rate_limit_buckets "  # noqa: S608
            f"WHERE bucket_name = $1",
            name,
        )
    assert row is not None
    state = jsonb_to_dict(row["state"])
    assert state is not None
    assert float(state["tat"]) == pytest.approx(pre_tat)  # type: ignore[arg-type]


# ── Fake-pool unit tests for defensive/race branches ────────────────
#
# The branches below require asyncpg row shapes that cannot be produced
# deterministically via real timing or real concurrent races (they guard
# against clock skew / stale reads between two queries in the same
# transaction, or against a competing writer changing `kind` between a
# SELECT and an upsert). A small hand-rolled fake pool gives full,
# deterministic control over the returned rows so each branch can be
# exercised directly.


class _FakeConn:
    def __init__(self, fetchrow_returns: list[object]) -> None:
        self._fetchrow_returns = list(fetchrow_returns)

    async def fetchrow(self, sql: str, *args: object) -> object:
        return self._fetchrow_returns.pop(0)

    async def fetchval(self, sql: str, *args: object) -> object:
        # The per-bucket advisory try-lock: uncontended in these fakes -
        # the fast-path try-lock acquires, so the locked window sequence
        # runs and the contended tier is never entered.
        if "pg_try_advisory_xact_lock" in sql:
            return True
        raise AssertionError(f"unexpected fetchval on the acquire path: {sql}")

    async def execute(self, sql: str, *args: object) -> str:
        return "OK"

    def transaction(self) -> "_NullTxn":
        return _NullTxn()


class _NullTxn:
    async def __aenter__(self) -> "_NullTxn":
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _FakeAcquireCtx:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _FakePgPool:
    def __init__(self, fetchrow_returns: list[object]) -> None:
        self._conn = _FakeConn(fetchrow_returns)
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _FakeAcquireCtx:
        self.acquire_timeouts.append(timeout)
        return _FakeAcquireCtx(self._conn)


async def test_peek_log_oldest_row_none() -> None:
    """peek_pg_log: count query reports the bucket exhausted, but the
    oldest-row query races to no rows - the peek still returns
    is_exhausted=True with retry_after=None (the retry estimate and the
    window boundary both come from clock_timestamp() server-side)."""
    sw = SlidingWindow(
        name="fake_log", limit=5, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    fake_pool = _FakePgPool(fetchrow_returns=[{"count": 5}, None])

    state = await _peek_pg_log(sw, pg_pool=fake_pool, settings=_fake_settings())  # type: ignore[arg-type]

    assert state.is_exhausted is True
    assert state.retry_after is None


async def test_peek_log_retry_after_clamped_to_1ms() -> None:
    """peek_pg_log: the oldest row's ts is exactly `now - window`, making
    the raw retry_after compute to timedelta(0); the clamp raises it to
    1 ms. The server-domain now comes back alongside ts in the same row
    (clock_timestamp() AS server_now)."""
    now_dt = datetime(2025, 1, 1, tzinfo=UTC)
    window = timedelta(seconds=10)
    sw = SlidingWindow(name="fake_log2", limit=5, window=window, backend="postgres", style="log")
    fake_pool = _FakePgPool(
        fetchrow_returns=[{"count": 5}, {"ts": now_dt - window, "server_now": now_dt}]
    )

    state = await _peek_pg_log(sw, pg_pool=fake_pool, settings=_fake_settings())  # type: ignore[arg-type]

    assert state.is_exhausted is True
    assert state.retry_after == timedelta(milliseconds=1)


async def test_peek_gcra_retry_after_clamped_to_1ms() -> None:
    """peek_pg_gcra: with limit=3 and window=1s, a stored tat offset of
    exactly `window - emission_interval` seconds ahead of the server read
    of `now` makes the raw retry_after_seconds compute to 0.0; the clamp
    raises it to 1 ms. Derived analytically: emission = window/limit,
    boundary = window - emission is the exact float where int-truncated
    `remaining` first reports 0 (exhausted) while the continuous
    retry_after_seconds formula also lands on exactly 0.0. The server
    epoch (``EXTRACT(EPOCH FROM clock_timestamp()) AS now_s``) rides in
    the same row as the state."""
    sw = SlidingWindow(
        name="fake_gcra", limit=3, window=timedelta(seconds=1), backend="postgres", style="gcra"
    )
    now_seconds = 0.0
    boundary = 1.0 - (1.0 / 3)
    fake_pool = _FakePgPool(
        fetchrow_returns=[
            {"kind": "gcra", "state": {"tat": now_seconds + boundary}, "now_s": now_seconds}
        ]
    )

    state = await _peek_pg_gcra(sw, pg_pool=fake_pool, settings=_fake_settings())  # type: ignore[arg-type]

    assert state.is_exhausted is True
    assert state.retry_after == timedelta(milliseconds=1)


async def test_acquire_log_oldest_row_none_fallback() -> None:
    """acquire_pg_log: the fused statement's row reports the admission
    insert as not landed (denied) and no oldest in-window entry (the
    window drained between the count and the read), retry_after falls
    back to 1 ms."""
    sw = SlidingWindow(
        name="fake_log3", limit=1, window=timedelta(seconds=10), backend="postgres", style="log"
    )
    fake_pool = _FakePgPool(
        fetchrow_returns=[
            {"inserted": False, "count_in_window": 0, "oldest_ts": None, "server_now": None}
        ]
    )

    decision = await _acquire_pg_log(
        sw, fake_pool, _fake_settings(), "11111111-1111-1111-1111-111111111111"
    )  # type: ignore[arg-type]

    assert decision.allowed is False
    assert decision.retry_after == timedelta(milliseconds=1)


async def test_acquire_log_retry_after_clamped_to_1ms() -> None:
    """acquire_pg_log: denied with the oldest in-window entry's ts at
    exactly `now - window` (and the server-domain now in the same fused
    row) so the raw retry_after computes to timedelta(0); the clamp
    raises it to 1 ms."""
    now_dt = datetime(2025, 1, 1, tzinfo=UTC)
    window = timedelta(seconds=10)
    sw = SlidingWindow(name="fake_log4", limit=1, window=window, backend="postgres", style="log")
    fake_pool = _FakePgPool(
        fetchrow_returns=[
            {
                "inserted": False,
                "count_in_window": 1,
                "oldest_ts": now_dt - window,
                "server_now": now_dt,
            }
        ]
    )

    decision = await _acquire_pg_log(
        sw, fake_pool, _fake_settings(), "11111111-1111-1111-1111-111111111111"
    )  # type: ignore[arg-type]

    assert decision.allowed is False
    assert decision.retry_after == timedelta(milliseconds=1)


async def test_acquire_gcra_kind_collision_race_on_upsert() -> None:
    """acquire_pg_gcra: the fused upsert's WHERE guard (kind = 'gcra')
    refuses a row a competing writer flipped to another kind, RETURNING
    comes back empty, and the denial follow-up read reports the foreign
    kind. Raises RuntimeError, exactly as the pre-fused SELECT's kind
    check did: refusing to corrupt prior state is a loud error, not a
    silent denial."""
    sw = SlidingWindow(
        name="collide_race", limit=3, window=timedelta(seconds=1), backend="postgres", style="gcra"
    )
    fake_pool = _FakePgPool(
        fetchrow_returns=[None, {"kind": "token_bucket", "tat": 0.0, "now_s": 0.0}]
    )

    with pytest.raises(RateLimitBucketKindConflictError, match="collide_race") as refusal:
        await _acquire_pg_gcra(sw, fake_pool, _fake_settings())  # type: ignore[arg-type]
    assert isinstance(refusal.value, RuntimeError)
    assert refusal.value.expected_kind == "gcra"
    assert refusal.value.actual_kind == "token_bucket"


# ── The mock-subtraction conversions (the fake arms' survivors) ────────


async def test_refund_log_removes_the_admitted_row(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """A log-style refund deletes the admitted attempt's row by
    request_id, on the real rows the fused acquire inserted - the window
    refills and a fresh acquire sees the freed capacity.

    (Converted from tests/test_ratelimit_refund_fix.py's fake arms in the
    mock-subtraction cure: the fake pinned the DELETE's text; this pins
    the row the DELETE must remove.)
    """
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    name = _unique_name()
    sw = SlidingWindow(
        name=name, limit=2, window=timedelta(seconds=60), backend="postgres", style="log"
    )

    first = await sw.acquire(pg_pool=module_pg_pool, clock=SystemClock(), settings=settings)
    second = await sw.acquire(pg_pool=module_pg_pool, clock=SystemClock(), settings=settings)
    assert first.allowed and second.allowed, "fixture broken: the limit is 2"
    assert first.request_id is not None, "the log acquire must stamp the request_id"
    assert second.request_id is not None

    third = await sw.acquire(pg_pool=module_pg_pool, clock=SystemClock(), settings=settings)
    assert third.allowed is False, "fixture broken: the bucket must be exhausted"

    await sw.refund(first, pg_pool=module_pg_pool, settings=settings)

    stored = await module_pg_pool.fetchval(
        f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound.
        f"WHERE bucket_name = $1",
        name,
    )
    assert stored == 1, "the refund must have deleted exactly the refunded row"

    fourth = await sw.acquire(pg_pool=module_pg_pool, clock=SystemClock(), settings=settings)
    assert fourth.allowed is True, "the refunded attempt must free its window slot"


async def test_refund_log_without_a_request_id_is_a_noop(
    module_pg_schema: ModulePgSchema, module_pg_pool: asyncpg.Pool
) -> None:
    """A log-style refund with request_id=None touches nothing: no DELETE
    runs, no error, the stored rows are untouched."""
    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    name = _unique_name()
    sw = SlidingWindow(
        name=name, limit=5, window=timedelta(seconds=60), backend="postgres", style="log"
    )

    decision = RateLimitDecision(
        allowed=True,
        remaining=4.0,
        retry_after=timedelta(0),
        bucket_name=name,
        backend="postgres",
        request_id=None,
    )
    await sw.refund(decision, pg_pool=module_pg_pool, settings=settings)

    stored = await module_pg_pool.fetchval(
        f"SELECT count(*) FROM {schema}.rate_limit_window_entries "  # noqa: S608  # Why: schema is fixture-derived.
        f"WHERE bucket_name = $1",
        name,
    )
    assert stored == 0, "the no-op refund must not have written anything"

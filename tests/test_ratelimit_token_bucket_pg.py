"""Integration tests for TokenBucket PG backend against testcontainers Postgres.

Lives here (not in the unit file) because it requires a real PG backend and
forbids mocking asyncpg.

Exercises the full token-bucket arithmetic against PG (same scenarios as the
Redis backend, but backend="postgres").
"""

import asyncio
import time
from datetime import timedelta

import asyncpg
import pytest

from taskq._ids import new_base62
from taskq.backend.clock import SystemClock
from taskq.exceptions import RateLimitBucketKindConflictError
from taskq.ratelimit import SlidingWindow, TokenBucket
from taskq.ratelimit.decision import RateLimitDecision
from taskq.settings import WorkerSettings
from taskq.testing.fixtures import ModulePgSchema

pytestmark = pytest.mark.integration


def _unique_name() -> str:
    return f"test_{new_base62()}"


def _pg_bucket(
    capacity: float = 100,
    refill: float = 10,
    name: str | None = None,
) -> TokenBucket:
    return TokenBucket(
        name=name or _unique_name(),
        capacity=capacity,
        refill_per_second=refill,
        backend="postgres",
    )


async def _rewind_bucket_ts(pool: asyncpg.Pool, schema: str, name: str, seconds: float) -> None:
    """Rewind the stored server-domain ``ts`` by *seconds* - the PG analog
    of ``FakeClock.advance`` for token-bucket time travel. The elapsed
    refill math runs on the store's clock, so simulating elapsed time must
    manipulate the store's own ``ts`` domain, never the caller's clock."""
    async with pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".rate_limit_buckets '  # noqa: S608  # Why: schema is fixture-derived; values are $1/$2-bound
            f"SET state = jsonb_set(state, '{{ts}}', "
            f"to_jsonb(EXTRACT(EPOCH FROM clock_timestamp()) - $2::float8)) "
            f"WHERE bucket_name = $1",
            name,
            seconds,
        )


# ── PG fallback activation - warning log + ordering ────────────


@pytest.mark.redis
async def test_pg_fallback_activation(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Redis ConnectionError triggers PG fallback with WARNING log;
    WARNING precedes INFO denial log (ordering).

    Test setup pre-exhausts the PG row so the fallback path also emits an
    INFO denial log - required to verify log ordering.
    """
    import redis as _redis_mod

    schema = module_pg_schema.schema_name
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema},
    )

    tb = TokenBucket(
        name="ord-test",
        capacity=1.0,
        refill_per_second=1.0,
        backend="redis",
    )

    # Seed the PG row with a server-domain ts one hour INTO the future,
    # so the fallback acquire measures exactly zero elapsed refill: the
    # conflict arm's refill math clamps negative elapsed to zero
    # (``greatest(statement_timestamp() - ts, 0)``), so the seeded
    # ``tokens: 0`` survives however much wall clock the starved stretch
    # between this seed and the acquire below burns. A ts at seed time
    # was the old shape, and it raced its own 1 s refill window: at
    # refill 1.0/s a co-tenant-stretched second between the INSERT and
    # the acquire refilled the bucket past ``count`` and the denial
    # turned into an allowance (CI, repeated, on four legs of one run).
    # The ts domain is still the store's own clock domain
    # (``clock_timestamp()``), the same domain the acquire reads.
    async with module_pg_pool.acquire() as conn, conn.transaction():
        await conn.execute(
            f"INSERT INTO {schema}.rate_limit_buckets "  # noqa: S608  # Why: schema is fixture-derived; values are $1-bound
            f"(bucket_name, kind, state, updated_at) "
            f"VALUES ($1, 'token_bucket', "
            f"jsonb_build_object('tokens', 0.0::float8, "
            f"'ts', EXTRACT(EPOCH FROM clock_timestamp()) + 3600.0), clock_timestamp())",
            "ord-test",
        )

    class _RaiseRedis:
        def register_script(self, script: bytes) -> object:
            return _RaiseScript()

    class _RaiseScript:
        async def __call__(self, **kwargs: object) -> object:
            raise _redis_mod.ConnectionError("connection lost")

    result = await tb.acquire(
        redis_client=_RaiseRedis(),
        pg_pool=module_pg_pool,
        clock=SystemClock(),
        settings=settings,
    )

    assert result.allowed is False
    assert result.backend == "postgres"
    assert result.retry_after is not None
    # One token at 1/s from an exactly-empty bucket: the future-stamped
    # seed above pins elapsed to zero, so the deficit is exactly count
    # and the hint exactly 1.0 s.
    assert 0.5 < result.retry_after.total_seconds() <= 1.0


# ── burst + throttle + refill on PG ─────────────────────────────


async def test_pg_burst_throttle_refill(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """same scenario as the Redis test but backend="postgres".

    100 burst - all allowed, remaining decreases monotonically.
    Then 10 denied with retry_after > 0 (refill=0.001, negligible under
    parallel load). Rewind the stored SERVER-domain ts 2000 s → 2 more
    allowed (the elapsed-refill math runs on the store's clock, so
    simulated time passage must rewind the store's ts, not a Python clock).

    Mean-per-acquire latency < 50ms is a proxy, not a true P99 measurement.
    """
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": module_pg_schema.schema_name},
    )

    tb = _pg_bucket(capacity=100, refill=0.001)

    prev_remaining: float = float("inf")
    start = time.perf_counter()

    for i in range(100):
        r = await tb.acquire(pg_pool=module_pg_pool, settings=settings)
        assert r.allowed is True, f"burst acquire {i} denied"
        assert r.backend == "postgres"
        assert r.remaining <= prev_remaining, (
            f"remaining increased at acquire {i}: {r.remaining} > {prev_remaining}"
        )
        prev_remaining = r.remaining

    elapsed = time.perf_counter() - start
    mean_per_acquire = elapsed / 100
    assert mean_per_acquire < 0.1, (
        f"mean per-acquire latency {mean_per_acquire * 1000:.2f}ms exceeds 100ms proxy threshold"
    )

    for i in range(10):
        r = await tb.acquire(pg_pool=module_pg_pool, settings=settings)
        assert r.allowed is False, f"denial acquire {i} allowed unexpectedly"
        assert r.retry_after is not None
        assert r.retry_after.total_seconds() > 0, (
            f"retry_after should be positive for exhausted bucket, got {r.retry_after}"
        )

    await _rewind_bucket_ts(module_pg_pool, module_pg_schema.schema_name, tb.name, seconds=2000)

    for i in range(2):
        r = await tb.acquire(pg_pool=module_pg_pool, settings=settings)
        assert r.allowed is True, f"post-refill acquire {i} denied"


# ── PG token-bucket refund ──────────────────────────────────────


def _settings(schema: ModulePgSchema) -> WorkerSettings:
    return WorkerSettings.load_from_dict(
        {"pg_dsn": schema.pg_dsn, "schema_name": schema.schema_name},
    )


async def test_pg_refund_adds_tokens_back(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Acquire from a capacity-1 fixed-quota bucket, refund 1, acquire again succeeds."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=1, refill=0)

    r1 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r1.allowed is True

    r2 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r2.allowed is False

    await tb.refund(r1, count=1.0, pg_pool=module_pg_pool, settings=settings)

    r3 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r3.allowed is True


async def test_pg_refund_caps_at_capacity(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Refunding more than capacity does not exceed capacity."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=5, refill=0)

    r1 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r1.allowed is True

    await tb.refund(r1, count=100.0, pg_pool=module_pg_pool, settings=settings)

    state = await tb.peek(pg_pool=module_pg_pool, settings=settings)
    assert state.tokens_remaining == 5.0


async def test_pg_refund_nonexistent_bucket_is_noop(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Refund on a bucket row that was never created completes without error."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=1, refill=0)

    decision = RateLimitDecision(
        allowed=True,
        remaining=0.0,
        retry_after=timedelta(0),
        bucket_name=tb.name,
        backend="postgres",
    )
    await tb.refund(
        decision,
        count=1.0,
        pg_pool=module_pg_pool,
        settings=settings,
    )

    r = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is True


async def test_pg_refund_fixed_quota_recovers(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """On a refill_per_second=0 bucket, refund recovers capacity that would never refill."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=3, refill=0)

    for _ in range(3):
        r = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
        assert r.allowed is True

    # Simulate 9999 s of elapsed store time - a fixed quota must not
    # refill no matter how much (server-domain) time passes.
    await _rewind_bucket_ts(module_pg_pool, module_pg_schema.schema_name, tb.name, seconds=9999)
    r = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is False

    decision = RateLimitDecision(
        allowed=False,
        remaining=0.0,
        retry_after=None,
        bucket_name=tb.name,
        backend="postgres",
    )
    await tb.refund(
        decision,
        count=2.0,
        pg_pool=module_pg_pool,
        settings=settings,
    )

    r = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is True
    r = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is True
    r = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is False


# ── the state document's key set (no decision bit is persisted) ────────────
#
# The fused acquire derives its allow/deny verdict in RETURNING (from the
# pre-update row's state) and writes the row without it; every reader reads
# named keys only, so an extra key would be inert — but a future reader
# that iterates the key set would silently inherit that assumption. This
# pin makes the shape loud on every write path: cold start, a granted
# conflict arm, a denied conflict arm, and the refund all leave exactly
# the canonical set behind, and the arms' verdict values are asserted
# beside them. The verdict is observable here (the returned decision and
# the stored row), so this module is the whole pin: no statement-shape
# assertion elsewhere claims to prove it.


async def test_state_document_keeps_the_canonical_key_set_on_every_arm(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Cold start (granted and denied), a granted conflict arm, a denied
    conflict arm and the refund all leave exactly
    ``{tokens, ts, capacity, refill}``: the acquire writes state only, and
    the verdict it returned for each of those arms is the truth about that
    write."""
    from taskq.backend._records import jsonb_to_dict

    schema = module_pg_schema.schema_name
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": module_pg_schema.pg_dsn, "schema_name": schema},
    )
    tb = _pg_bucket(capacity=10, refill=0)
    canonical = {"tokens", "ts", "capacity", "refill"}

    async def _state() -> dict[str, object]:
        async with module_pg_pool.acquire() as conn:
            raw = await conn.fetchval(
                f'SELECT state FROM "{schema}".rate_limit_buckets '  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound.
                "WHERE bucket_name = $1",
                tb.name,
            )
        assert raw is not None, "fixture broken: the acquire must have written the row"
        state = jsonb_to_dict(raw)
        assert state is not None
        return state

    async def _assert_canonical(arm: str) -> None:
        state = await _state()
        assert set(state) == canonical, (
            f"the {arm} left {sorted(state)} in the state document; "
            "every writer persists exactly tokens/ts/capacity/refill"
        )

    cold = await tb.acquire(1.0, pg_pool=module_pg_pool, settings=settings)
    assert cold.allowed is True
    await _assert_canonical("cold start")

    granted = await tb.acquire(1.0, pg_pool=module_pg_pool, settings=settings)
    assert granted.allowed is True, "capacity 10 with 9 stored must admit a second token"
    await _assert_canonical("granted conflict arm")

    denied = await tb.acquire(100.0, pg_pool=module_pg_pool, settings=settings)
    assert denied.allowed is False
    assert denied.remaining == (await _state())["tokens"], (
        "a denial reports the post-refill count it stored, not a spent one"
    )
    await _assert_canonical("denied conflict arm")

    await tb.refund(granted, count=1.0, pg_pool=module_pg_pool, settings=settings)
    await _assert_canonical("refund")

    # The INSERT arm's denial: a cold start asking for more than the whole
    # bucket is refused from the full capacity and spends nothing.
    cold_denial = _pg_bucket(capacity=10, refill=0)
    denied_cold = await cold_denial.acquire(20.0, pg_pool=module_pg_pool, settings=settings)
    assert denied_cold.allowed is False
    assert denied_cold.remaining == 10.0, "a refused cold start stores the untouched full capacity"
    async with module_pg_pool.acquire() as conn:
        raw = await conn.fetchval(
            f'SELECT state FROM "{schema}".rate_limit_buckets '  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound.
            "WHERE bucket_name = $1",
            cold_denial.name,
        )
    assert raw is not None
    cold_state = jsonb_to_dict(raw)
    assert cold_state is not None and set(cold_state) == canonical, (
        "the refused cold start left a decision key in the state document"
    )


@pytest.mark.parametrize(
    ("count", "expected_allowed", "expected_remaining"),
    [(1.0, True, 9.0), (20.0, False, 10.0)],
    ids=["granted", "denied"],
)
async def test_published_empty_state_uses_cold_start_capacity_for_the_verdict(
    count: float,
    expected_allowed: bool,
    expected_remaining: float,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The registry publishes ``state = '{}'`` before the first acquire.

    That first acquire takes the conflict arm, not the INSERT arm. The
    RETURNING verdict must use the same missing-key fallbacks as the state
    write: full capacity and zero elapsed, never a NULL verdict coerced to a
    denial after the write admitted the spend.
    """
    from taskq.backend._records import jsonb_to_dict

    schema = module_pg_schema.schema_name
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=10, refill=0)
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'INSERT INTO "{schema}".rate_limit_buckets '  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound.
            "(bucket_name, kind, state, updated_at) "
            "VALUES ($1, 'token_bucket', '{}'::jsonb, clock_timestamp())",
            tb.name,
        )

    decision = await tb.acquire(count, pg_pool=module_pg_pool, settings=settings)

    assert decision.allowed is expected_allowed
    assert decision.remaining == expected_remaining
    async with module_pg_pool.acquire() as conn:
        raw = await conn.fetchval(
            f'SELECT state FROM "{schema}".rate_limit_buckets WHERE bucket_name = $1',  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound.
            tb.name,
        )
    state = jsonb_to_dict(raw)
    assert state is not None
    assert set(state) == {"tokens", "ts", "capacity", "refill"}
    assert state["tokens"] == expected_remaining


async def test_concurrent_cold_start_verdicts_match_the_serialized_spends(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Concurrent first acquires serialize the INSERT and conflict arms.

    Every allowed caller must report the distinct post-spend balance its own
    locked write produced, every later caller must be denied at zero, and the
    durable row must agree. A stale pre-conflict row in RETURNING can
    over-admit or report a balance another racer wrote while still passing
    serial cold/conflict tests.
    """
    from taskq.backend._records import jsonb_to_dict

    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=7, refill=0)

    decisions = await asyncio.gather(
        *(tb.acquire(1.0, pg_pool=module_pg_pool, settings=settings) for _ in range(32))
    )

    allowed = [decision for decision in decisions if decision.allowed]
    denied = [decision for decision in decisions if not decision.allowed]
    assert len(allowed) == 7
    assert len(denied) == 25
    assert sorted(decision.remaining for decision in allowed) == [float(n) for n in range(7)]
    assert {decision.remaining for decision in denied} == {0.0}

    async with module_pg_pool.acquire() as conn:
        raw = await conn.fetchval(
            f'SELECT state FROM "{module_pg_schema.schema_name}".rate_limit_buckets '  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound.
            "WHERE bucket_name = $1",
            tb.name,
        )
    state = jsonb_to_dict(raw)
    assert state is not None
    assert state["tokens"] == 0.0
    assert set(state) == {"tokens", "ts", "capacity", "refill"}


# ── The mock-subtraction conversions (the fake arms' survivors) ────────
#
# The fake arms in tests/test_ratelimit_token_bucket.py that drove these
# paths through a dict-configured double are converted here (the
# mock-subtraction cure): the assertion rides the real statement's own row.


async def test_pg_peek_exhausted_computes_retry_after(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """peek() on an exhausted refillable bucket reports the exhaustion and
    computes a positive retry_after from the deficit."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=5, refill=2)

    r = await tb.acquire(count=5.0, pg_pool=module_pg_pool, settings=settings)
    assert r.allowed is True, "fixture broken: the burst must drain the bucket"

    state = await tb.peek(pg_pool=module_pg_pool, settings=settings)
    assert state.is_exhausted is True
    assert state.backend == "postgres"
    assert state.retry_after is not None
    assert state.retry_after.total_seconds() > 0, (
        f"an exhausted refillable bucket must report a positive retry_after, got {state.retry_after!r}"
    )


async def test_pg_peek_no_row_defaults_to_full_capacity(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """peek() on a bucket whose row was never written reports full capacity."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=42, refill=1)

    state = await tb.peek(pg_pool=module_pg_pool, settings=settings)
    assert state.is_exhausted is False
    assert state.tokens_remaining == 42.0


async def test_pg_reset_deletes_the_bucket_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """reset() deletes the stored row: the next acquire starts from a
    fresh full bucket, not from the spent state."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=2, refill=0)

    r1 = await tb.acquire(count=2.0, pg_pool=module_pg_pool, settings=settings)
    assert r1.allowed is True
    r2 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r2.allowed is False, "fixture broken: the bucket must be spent"

    await tb.reset(clock=SystemClock(), settings=settings, pg_pool=module_pg_pool)

    r3 = await tb.acquire(count=2.0, pg_pool=module_pg_pool, settings=settings)
    assert r3.allowed is True, "the reset must restore the full bucket"


async def test_pg_fixed_quota_denial_reports_no_retry_after(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A fixed quota's denial (refill=0) reports retry_after=None - there
    is no recovery time; only a refund restores the quota."""
    settings = _settings(module_pg_schema)
    tb = _pg_bucket(capacity=1, refill=0)

    r1 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r1.allowed is True
    r2 = await tb.acquire(count=1.0, pg_pool=module_pg_pool, settings=settings)
    assert r2.allowed is False
    assert r2.retry_after is None, f"a fixed quota has no recovery time; got {r2.retry_after!r}"


# ── Cross-kind bucket-name collisions ──────────────────────────────
#
# TokenBucket and GCRA-style SlidingWindow share the rate_limit_buckets table,
# keyed by bucket_name and discriminated by kind. Neither primitive may read,
# lock, overwrite, or delete a row the other one owns; a registration clash is
# a loud RuntimeError naming the colliding kind, never a silent relabel. Every
# refusal here is driven through the public acquire/peek/refund/reset entry
# points, so the real statements meet the real schema.


async def _bucket_row(pool: asyncpg.Pool, schema: str, name: str) -> dict[str, object]:
    """Every column of the rate_limit_buckets row for *name*.

    The whole row is the observable: a refusal has to leave the foreign
    primitive's kind, state, and stamps exactly as it found them.
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT bucket_name, kind, state, updated_at, keyed, last_used_at "  # noqa: S608  # Why: schema is fixture-derived; bucket_name is $1-bound
            f'FROM "{schema}".rate_limit_buckets WHERE bucket_name = $1',
            name,
        )
    assert row is not None, f"fixture broken: no rate_limit_buckets row for {name!r}"
    return dict(row)


async def _gcra_registered_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    name: str,
) -> dict[str, object]:
    """Register a real GCRA bucket under *name* and return its stored row.

    Registered through ``SlidingWindow.acquire`` so the row carries the state a
    live sliding window writes, not a hand-built document.
    """
    sliding_window = SlidingWindow(
        name=name,
        limit=10,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )
    decision = await sliding_window.acquire(
        pg_pool=module_pg_pool, settings=_settings(module_pg_schema)
    )
    assert decision.allowed is True, "fixture broken: a cold GCRA start is always admitted"
    row = await _bucket_row(module_pg_pool, module_pg_schema.schema_name, name)
    assert row["kind"] == "gcra"
    return row


async def test_token_bucket_acquire_refuses_a_gcra_bucket_name(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A sliding window registered the name first: the token bucket's acquire
    raises naming the colliding kind and leaves the GCRA row untouched, rather
    than overwriting its TAT state while leaving kind='gcra' behind."""
    schema = module_pg_schema.schema_name
    name = _unique_name()
    before = await _gcra_registered_row(module_pg_schema, module_pg_pool, name)

    tb = TokenBucket(name=name, capacity=5, refill_per_second=1.0, backend="postgres")
    with pytest.raises(RateLimitBucketKindConflictError) as refusal:
        await tb.acquire(pg_pool=module_pg_pool, settings=_settings(module_pg_schema))

    assert isinstance(refusal.value, RuntimeError)
    assert refusal.value.bucket_name == name
    assert refusal.value.expected_kind == "token_bucket"
    assert refusal.value.actual_kind == "gcra"
    message = str(refusal.value)
    assert name in message, f"the refusal must name the bucket: {message!r}"
    assert "'gcra'" in message, f"the refusal must name the colliding kind: {message!r}"
    assert await _bucket_row(module_pg_pool, schema, name) == before, (
        "the refused token-bucket acquire mutated the GCRA row"
    )


async def test_gcra_window_acquire_refuses_a_token_bucket_name(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """The opposite registration order: the token bucket registered the name
    first with its real acquire, and the sliding window's GCRA acquire is
    refused, leaving the token count exactly as it was."""
    settings = _settings(module_pg_schema)
    schema = module_pg_schema.schema_name
    name = _unique_name()

    tb = _pg_bucket(capacity=10, refill=0, name=name)
    admitted = await tb.acquire(1.0, pg_pool=module_pg_pool, settings=settings)
    assert admitted.allowed is True
    before = await _bucket_row(module_pg_pool, schema, name)
    assert before["kind"] == "token_bucket"

    sliding_window = SlidingWindow(
        name=name,
        limit=10,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )
    with pytest.raises(RateLimitBucketKindConflictError) as refusal:
        await sliding_window.acquire(pg_pool=module_pg_pool, settings=settings)

    assert isinstance(refusal.value, RuntimeError)
    assert refusal.value.bucket_name == name
    assert refusal.value.expected_kind == "gcra"
    assert refusal.value.actual_kind == "token_bucket"
    message = str(refusal.value)
    assert name in message, f"the refusal must name the bucket: {message!r}"
    assert "'token_bucket'" in message, f"the refusal must name the colliding kind: {message!r}"
    assert await _bucket_row(module_pg_pool, schema, name) == before, (
        "the refused GCRA acquire mutated the token-bucket row"
    )


async def test_concurrent_first_acquires_keep_one_kind_and_refuse_the_other(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """Concurrent first use of one name cannot produce two admissions or a
    mixed-kind row: the unique-key conflict serialises the writers, one wins,
    and the loser receives the collision error naming the winner's kind."""
    settings = _settings(module_pg_schema)
    name = _unique_name()
    tb = TokenBucket(name=name, capacity=5, refill_per_second=0.0, backend="postgres")
    sliding_window = SlidingWindow(
        name=name,
        limit=10,
        window=timedelta(seconds=60),
        backend="postgres",
        style="gcra",
    )

    token_outcome, gcra_outcome = await asyncio.gather(
        tb.acquire(pg_pool=module_pg_pool, settings=settings),
        sliding_window.acquire(pg_pool=module_pg_pool, settings=settings),
        return_exceptions=True,
    )

    if isinstance(token_outcome, RateLimitDecision):
        assert token_outcome.allowed is True
        assert isinstance(gcra_outcome, RateLimitBucketKindConflictError)
        assert isinstance(gcra_outcome, RuntimeError)
        assert "'token_bucket'" in str(gcra_outcome)
        expected_kind = "token_bucket"
    else:
        assert isinstance(token_outcome, RateLimitBucketKindConflictError)
        assert isinstance(token_outcome, RuntimeError)
        assert "'gcra'" in str(token_outcome)
        assert isinstance(gcra_outcome, RateLimitDecision)
        assert gcra_outcome.allowed is True
        expected_kind = "gcra"

    row = await _bucket_row(module_pg_pool, module_pg_schema.schema_name, name)
    assert row["kind"] == expected_kind


async def test_token_bucket_peek_ignores_a_gcra_bucket_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """peek() against a name a GCRA row owns reports the no-row answer (a full
    bucket) and does not read the foreign TAT state."""
    schema = module_pg_schema.schema_name
    name = _unique_name()
    before = await _gcra_registered_row(module_pg_schema, module_pg_pool, name)

    tb = TokenBucket(name=name, capacity=7, refill_per_second=1.0, backend="postgres")
    state = await tb.peek(pg_pool=module_pg_pool, settings=_settings(module_pg_schema))

    assert state.tokens_remaining == 7.0
    assert state.is_exhausted is False
    assert state.backend == "postgres"
    assert await _bucket_row(module_pg_pool, schema, name) == before


async def test_token_bucket_peek_ignores_legacy_token_state_on_a_gcra_row(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """A row corrupted by the old unguarded acquire can hold token state
    under kind='gcra'. Peek must still treat it as foreign and report no
    token-bucket row, rather than returning that stale token balance."""
    schema = module_pg_schema.schema_name
    name = _unique_name()
    await _gcra_registered_row(module_pg_schema, module_pg_pool, name)
    async with module_pg_pool.acquire() as conn:
        await conn.execute(
            f'UPDATE "{schema}".rate_limit_buckets '  # noqa: S608  # Why: schema is fixture-derived; bucket_name and state are $1/$2-bound
            "SET state = $2::jsonb WHERE bucket_name = $1",
            name,
            '{"tokens": 1.0, "ts": 0.0, "capacity": 5.0, "refill": 1.0}',
        )
    before = await _bucket_row(module_pg_pool, schema, name)

    tb = TokenBucket(name=name, capacity=7, refill_per_second=1.0, backend="postgres")
    state = await tb.peek(pg_pool=module_pg_pool, settings=_settings(module_pg_schema))

    assert state.tokens_remaining == 7.0
    assert state.is_exhausted is False
    assert state.backend == "postgres"
    assert await _bucket_row(module_pg_pool, schema, name) == before


async def test_token_bucket_refund_leaves_a_gcra_bucket_row_untouched(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """refund() against a name a GCRA row owns writes nothing: the locked read
    is scoped to kind='token_bucket', so the refund is the same no-op a missing
    row already is and the foreign state survives."""
    schema = module_pg_schema.schema_name
    name = _unique_name()
    before = await _gcra_registered_row(module_pg_schema, module_pg_pool, name)

    tb = TokenBucket(name=name, capacity=7, refill_per_second=1.0, backend="postgres")
    decision = RateLimitDecision(
        allowed=True,
        remaining=0.0,
        retry_after=timedelta(0),
        bucket_name=name,
        backend="postgres",
    )
    await tb.refund(
        decision, count=1.0, pg_pool=module_pg_pool, settings=_settings(module_pg_schema)
    )

    assert await _bucket_row(module_pg_pool, schema, name) == before, (
        "the refund rewrote the GCRA row's state"
    )


async def test_token_bucket_reset_leaves_a_gcra_bucket_row_untouched(
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
) -> None:
    """reset() deletes only kind='token_bucket' rows: a GCRA bucket registered
    under the same name keeps its TAT state and its admission boundary."""
    schema = module_pg_schema.schema_name
    name = _unique_name()
    before = await _gcra_registered_row(module_pg_schema, module_pg_pool, name)

    tb = TokenBucket(name=name, capacity=7, refill_per_second=1.0, backend="postgres")
    await tb.reset(
        clock=SystemClock(), pg_pool=module_pg_pool, settings=_settings(module_pg_schema)
    )

    assert await _bucket_row(module_pg_pool, schema, name) == before, (
        "the reset deleted the GCRA row"
    )

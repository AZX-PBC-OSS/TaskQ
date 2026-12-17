"""Unit tests for TokenBucket in-memory, Redis, and postgres-backend dispatch.

In-memory tests use ``FakeClock`` injected via ``clock=`` so that refill is
deterministic and zero-real-time.

Redis unit tests use a lightweight fake that records calls to
``register_script`` and the script ``__call__`` - no network, no
testcontainers.

Postgres-backend dispatch tests verify routing only - the SQL behaviour
is exercised in the integration test file.
"""

import asyncio
import math
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import structlog.testing

from taskq.connections import (
    _POOL_RELEASE_RESET_TIMEOUT_SECS,  # pyright: ignore[reportPrivateUsage]  # Why: asserts the exact driver release timeout contract forwarded by _bounded_checkout.
)
from taskq.constants import DEFAULT_DISPATCHER_COMMAND_TIMEOUT
from taskq.exceptions import RateLimitDependencyUnavailable
from taskq.ratelimit import TokenBucket
from taskq.ratelimit._scripts import TOKEN_BUCKET_SCRIPT
from taskq.ratelimit._sliding_window_pg import DEFAULT_SLIDING_WINDOW_LOCK_TIMEOUT_MS
from taskq.ratelimit.decision import RateLimitDecision
from taskq.ratelimit.token_bucket import DEFAULT_TOKEN_BUCKET_LOCK_TIMEOUT_MS
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from tests._ratelimit_pool_doubles import (
    LyingRedisClient,
    ReleaseTimeoutPool,
    StarvableCheckoutPool,
)
from tests._virtual_clock import run_virtual

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _bucket(
    capacity: float = 100,
    refill: float = 10,
    name: str = "test",
) -> TokenBucket:
    return TokenBucket(name=name, capacity=capacity, refill_per_second=refill, backend="memory")


def _redis_bucket(
    capacity: float = 100,
    refill: float = 10,
    name: str = "test",
) -> TokenBucket:
    return TokenBucket(name=name, capacity=capacity, refill_per_second=refill, backend="redis")


# ── basic burst ────────────────────────────────────────────────────────


async def test_basic_burst() -> None:
    """100 acquires at capacity=100, refill=10 → all allowed, remaining=0."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)
    for i in range(100):
        r = await tb.acquire(clock=clock)
        assert r.allowed is True, f"acquire {i} denied"
        assert r.backend == "memory"
    r = await tb.acquire(clock=clock)
    assert r.remaining == 0.0


# ── throttle after burst ────────────────────────────────────────────────


async def test_throttle_after_burst() -> None:
    """101st acquire returns allowed=False, retry_after≈0.1s."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)
    for _ in range(100):
        await tb.acquire(clock=clock)

    r = await tb.acquire(clock=clock)
    assert r.allowed is False
    assert r.backend == "memory"
    assert r.retry_after is not None
    assert abs(r.retry_after.total_seconds() - 0.1) < 0.01


# ── refill via FakeClock ──────────────────────────────────────────────


async def test_refill_after_advance() -> None:
    """advance 1s → 10 more allowed, remaining=0."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)
    for _ in range(100):
        await tb.acquire(clock=clock)

    clock.advance(timedelta(seconds=1))
    for i in range(10):
        r = await tb.acquire(clock=clock)
        assert r.allowed is True, f"refill acquire {i} denied"
    r = await tb.acquire(clock=clock)
    assert r.remaining == 0.0
    assert r.backend == "memory"


# ── partial-fill acquire ─────────────────────────────────────────────


async def test_partial_fill_acquire() -> None:
    """acquire 50 then 60 → retry_after≈1.0s."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    r1 = await tb.acquire(count=50, clock=clock)
    assert r1.allowed is True
    assert r1.remaining == 50.0

    r2 = await tb.acquire(count=60, clock=clock)
    assert r2.allowed is False
    assert r2.retry_after is not None
    assert abs(r2.retry_after.total_seconds() - 1.0) < 0.01


# ── count > capacity always denied ────────────────────────────────────


async def test_count_exceeds_capacity_denied() -> None:
    """count > capacity → always denied; retry_after finite."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    r = await tb.acquire(count=200, clock=clock)
    assert r.allowed is False
    assert r.retry_after is not None
    assert r.retry_after.total_seconds() > 0


# ── count validation at the shared entry ──────────────────────────────


@pytest.mark.parametrize(
    ("bad_count", "message"),
    [
        (True, "acquire count must be a number, got bool"),
        ("2", "acquire count must be a number, got str"),
        (None, "acquire count must be a number, got NoneType"),
        (float("nan"), "acquire count must be finite, got nan"),
        (float("inf"), "acquire count must be finite, got inf"),
        (-0.5, "acquire count must be >= 0, got -0.5"),
        (10**400, "acquire count must be finite, got an int past the float range"),
    ],
    ids=[
        "bool",
        "str",
        "none",
        "nan",
        "inf",
        "negative",
        "int-overflow",
    ],
)
async def test_acquire_rejects_invalid_count(bad_count: object, message: str) -> None:
    """A bool, non-number, non-finite, negative, or out-of-range count is a
    ValueError before any token arithmetic (negative would ADD tokens,
    nan/inf would corrupt the stored state), with the shared validator's
    message (the same one every numeric config field raises)."""
    tb = _bucket(capacity=10, refill=0)
    with pytest.raises(ValueError) as exc_info:
        await tb.acquire(bad_count, clock=FakeClock(_START))  # type: ignore[arg-type]  # Why: hostile runtime values are the guard's subject.

    assert str(exc_info.value) == message
    state = await tb.peek(clock=FakeClock(_START))
    assert state.tokens_remaining == 10.0


async def test_acquire_zero_count_is_a_no_op_spend() -> None:
    """``count=0`` spends nothing, including on an already-drained bucket.

    Zero is the documented no-op end of the ``>= 0`` count contract (the
    same value a ``cost_fn`` may legitimately return for a zero-cost job);
    it must neither deny nor move the balance, or a zero-cost charge would
    surface as a denial and a zero-cost refund would credit tokens.
    """
    clock = FakeClock(_START)
    tb = _bucket(capacity=4, refill=0)
    drained = await tb.acquire(count=4.0, clock=clock)
    assert drained.allowed
    assert drained.remaining == 0.0

    zero_cost = await tb.acquire(count=0.0, clock=clock)

    assert zero_cost.allowed is True
    assert zero_cost.requested == 0.0
    assert zero_cost.remaining == 0.0
    state = await tb.peek(clock=clock)
    assert state.tokens_remaining == 0.0


@pytest.mark.parametrize(
    "bad_count",
    [True, float("nan"), float("inf"), -1],
    ids=["bool", "nan", "inf", "negative"],
)
async def test_refund_rejects_invalid_count_without_touching_the_balance(bad_count: object) -> None:
    tb = _bucket(capacity=5, refill=0)
    clock = FakeClock(_START)
    decision = await tb.acquire(clock=clock)

    with pytest.raises(ValueError, match=r"refund count must be"):
        await tb.refund(decision, count=bad_count)  # type: ignore[arg-type]  # Why: hostile runtime values are the guard's subject.

    state = await tb.peek(clock=clock)
    assert state.tokens_remaining == 4.0


async def test_count_validation_precedes_the_store_dependency_check() -> None:
    """The guard runs at the shared entry, so an invalid count fails as a
    ValueError on every backend even where the store is unwired (a
    regression here would surface a hostile count as a confusing
    dependency error)."""
    with pytest.raises(ValueError, match=r"acquire count must be"):
        await _redis_bucket().acquire(count=-1, clock=FakeClock(_START))
    with pytest.raises(ValueError, match=r"acquire count must be"):
        await _pg_bucket().acquire(count=float("nan"), clock=FakeClock(_START))


async def test_decision_records_the_requested_count() -> None:
    """``RateLimitDecision.requested`` carries the charged count for the
    log/observability surface; the fixed-cost default is 1.0."""
    tb = _bucket(capacity=10, refill=0)
    clock = FakeClock(_START)

    fixed = await tb.acquire(clock=clock)
    assert fixed.requested == 1.0

    variable = await tb.acquire(count=4, clock=clock)
    assert variable.allowed is True
    assert variable.requested == 4.0


# ── fixed quota refill=0; retry_after=None after exhaustion ───────────


async def test_fixed_quota_retry_after_none() -> None:
    """refill_per_second=0; after exhaustion retry_after=None."""
    tb = _bucket(capacity=5, refill=0)
    clock = FakeClock(_START)

    for _ in range(5):
        r = await tb.acquire(clock=clock)
        assert r.allowed is True

    r = await tb.acquire(clock=clock)
    assert r.allowed is False
    assert r.retry_after is None
    assert r.backend == "memory"


# ── memory backend - no redis/pg; result.backend="memory" ─────────────


async def test_memory_backend_no_external_deps() -> None:
    """backend="memory" needs no redis_client/pg_pool; result.backend="memory"."""
    tb = _bucket()
    clock = FakeClock(_START)

    r = await tb.acquire(clock=clock)
    assert r.allowed is True
    assert r.backend == "memory"


# ── FakeClock backward step is safe ────────────────────────────────────


async def test_backward_clock_step_safe() -> None:
    """A backward clock step must cost the bucket nothing and credit it
    nothing: the elapsed clamp turns 30 unaccountable seconds into zero
    refill, so the balance is exactly the pre-step balance less what this
    call consumes.

    Unclamped, ``elapsed`` would be -30s and the refill term would run in
    reverse (50 - 30*10 - 1 = -251), leaving a token debt that outlives the
    clock recovering, because ``ts`` is stamped forward on every acquire.
    Asserting only ``remaining <= 50`` would accept that debt.
    """
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    r1 = await tb.acquire(count=50, clock=clock)
    assert r1.allowed is True
    assert r1.remaining == 50.0

    clock.advance(timedelta(seconds=-30))
    r2 = await tb.acquire(count=1, clock=clock)
    assert r2.allowed is True
    assert r2.remaining == pytest.approx(49.0)


# ── Logging: allowed acquire ──────────────────────────────────────────


async def test_logging_allowed_acquire() -> None:
    """Allowed acquire returns a valid decision with retry_after=0."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    r = await tb.acquire(clock=clock)

    assert r.allowed is True
    assert r.retry_after == timedelta(0)
    assert r.remaining > 0


# ── Logging: denied acquire with positive refill ──────────────────────


async def test_logging_denied_positive_refill() -> None:
    """Denied acquire with positive refill returns retry_after > 0."""
    tb = _bucket(capacity=1, refill=10)
    clock = FakeClock(_START)

    await tb.acquire(clock=clock)

    r = await tb.acquire(clock=clock)

    assert r.allowed is False
    assert r.retry_after is not None
    assert r.retry_after > timedelta(0)
    assert abs(r.retry_after.total_seconds() - 0.1) < 0.01


# ── Logging: denied acquire with refill=0 (fixed quota exhausted) ─────


async def test_logging_denied_fixed_quota_retry_after_none() -> None:
    """Denied acquire with refill=0 returns retry_after=None."""
    tb = _bucket(capacity=1, refill=0)
    clock = FakeClock(_START)

    await tb.acquire(clock=clock)

    r = await tb.acquire(clock=clock)

    assert r.allowed is False
    assert r.retry_after is None


# ── RuntimeError when clock is None for memory backend ────────────────


async def test_acquire_memory_without_clock_raises() -> None:
    """backend="memory" requires clock; RuntimeError when absent."""
    tb = _bucket()

    with pytest.raises(RuntimeError, match="clock not injected for memory backend"):
        await tb.acquire()


# ── RuntimeError when dependencies missing for postgres backend ─────────


def _pg_bucket(
    capacity: float = 100,
    refill: float = 10,
    name: str = "pg-test",
) -> TokenBucket:
    return TokenBucket(name=name, capacity=capacity, refill_per_second=refill, backend="postgres")


async def test_acquire_postgres_without_pg_pool_raises() -> None:
    """backend="postgres" requires pg_pool; RuntimeError when absent."""
    tb = _pg_bucket()
    with pytest.raises(RuntimeError, match="pg_pool not injected for postgres backend"):
        await tb.acquire(clock=FakeClock(_START), settings=_FakeSettings())


async def test_acquire_postgres_no_pool_raises_typed_dependency_error() -> None:
    """The no-pool branch raises the typed ``RateLimitDependencyUnavailable``
    - the store-dependency family member the consumer's acquire boundary
    recognises - instead of a bare ``RuntimeError`` that escapes the family
    and is misattributed to the job as a failure. A ``RuntimeError``
    subclass, so the wording pins above and the chaos tier's
    ``pytest.raises(RuntimeError)`` hold unchanged."""
    tb = _pg_bucket(name="pg-typed-test")
    with pytest.raises(RateLimitDependencyUnavailable, match="pg_pool not injected"):
        await tb.acquire(  # type: ignore[arg-type]  # Why: duck-typed settings stand-in, the same seam the wording pin above uses - the acquire only reads schema_name, and no connection is ever made.
            clock=FakeClock(_START), settings=_FakeSettings()
        )


async def test_acquire_postgres_without_settings_raises() -> None:
    """backend="postgres" requires settings; RuntimeError when absent."""
    tb = _pg_bucket()
    with pytest.raises(RuntimeError, match="settings not injected for postgres backend"):
        await tb.acquire(clock=FakeClock(_START), pg_pool=_FakePgPool())


async def test_acquire_postgres_works_without_python_clock() -> None:
    """C8 pin: the postgres acquire path never consults a Python clock -
    the epoch math runs on the server clock folded into the locked read -
    so a missing *clock* argument is not an error (the memory backend is
    the only path that requires one)."""
    pool = _FakeFullPgPool(
        fetchrow_result={"tokens_after": 9.0, "granted": True, "last_used_at": None}
    )
    tb = _pg_bucket(capacity=10, refill=1, name="pg-no-clock")

    r = await tb.acquire(count=1, pg_pool=pool, settings=_FakeSettings())

    assert r.allowed is True
    assert r.backend == "postgres"


# ── backend="postgres" never touches Redis ─────────────────────────────


async def test_postgres_backend_never_touches_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """backend="postgres" dispatches to PG without any Redis call."""
    tb = _pg_bucket()
    pg_calls: list[str] = []

    async def _fake_acquire_pg(
        self: TokenBucket,
        count: float,
        pg_pool: object,
        settings: WorkerSettings,
        *,
        lock_timeout_ms: float = 5000.0,
    ) -> RateLimitDecision:
        pg_calls.append("called")
        return RateLimitDecision(
            allowed=True,
            remaining=99.0,
            retry_after=timedelta(0),
            bucket_name=self.name,
            backend="postgres",
        )

    monkeypatch.setattr(TokenBucket, "_acquire_pg", _fake_acquire_pg)
    r = await tb.acquire(pg_pool=_FakePgPool(), clock=FakeClock(_START), settings=_FakeSettings())

    assert r.backend == "postgres"
    assert r.allowed is True
    assert pg_calls == ["called"]


# ── bounded pool checkout: the operator budget reaches the driver ─────


async def test_postgres_acquire_bounds_every_pool_checkout() -> None:
    """Both checkouts on the PG admission path (the fused statement and the
    no-row/kind follow-up) carry the operator's ``dispatcher_command_timeout``."""
    settings = _FakeSettings()
    settings.dispatcher_command_timeout = 2.5
    pool = _FakeFullPgPool(fetchrow_results=[None, {"kind": "token_bucket"}])
    tb = _pg_bucket(name="pg-bounded-checkouts")

    decision = await tb.acquire(pg_pool=pool, settings=settings)

    assert decision.allowed is False, "a write we never observed is never an admission"
    assert pool.acquire_timeouts == [2.5, 2.5]


async def test_postgres_acquire_returns_committed_decision_when_pool_release_times_out() -> None:
    """A post-commit release reset timeout logs ``pool-release-failed`` and keeps the decision."""

    class _Tx:
        async def __aenter__(self) -> None:
            return None

        async def __aexit__(self, *exc: object) -> None:
            return None

    class _GrantConn:
        def transaction(self) -> _Tx:
            return _Tx()

        async def execute(self, *_args: object) -> str:
            return "SET"

        async def fetchrow(self, *_args: object) -> dict[str, object]:
            return {"tokens_after": 9.0, "granted": True, "last_used_at": _START}

    settings = _FakeSettings()
    settings.dispatcher_command_timeout = 2.5
    pool = ReleaseTimeoutPool(_GrantConn())
    tb = _pg_bucket(name="pg-release-timeout")

    with structlog.testing.capture_logs() as logs:
        decision = await tb.acquire(pg_pool=pool, settings=settings)  # type: ignore[arg-type]  # Why: awaitable pool double modeling asyncpg's acquire/release contract.

    assert decision.allowed is True
    assert decision.backend == "postgres"
    assert decision.remaining == 9.0
    assert pool.acquire_timeouts == [2.5]
    assert pool.release_timeouts == [_POOL_RELEASE_RESET_TIMEOUT_SECS]
    [warning] = [entry for entry in logs if entry.get("event") == "pool-release-failed"]
    assert warning["kind"] == "pool_release_failed"
    assert warning["operation"] == "token_bucket_acquire"


def test_postgres_acquire_starved_pool_checkout_is_bounded() -> None:
    """A saturated pool raises ``TimeoutError`` at the configured budget
    instead of parking the caller: the fail-closed dependency signal the
    consumer already handles."""

    async def scenario() -> None:
        settings = _FakeSettings()
        settings.dispatcher_command_timeout = 0.05
        pool = StarvableCheckoutPool()
        tb = _pg_bucket(name="pg-starved-checkout")
        loop = asyncio.get_running_loop()
        started = loop.time()

        with pytest.raises(TimeoutError):
            await tb.acquire(pg_pool=pool, settings=settings)

        assert loop.time() - started == pytest.approx(0.05)
        assert pool.acquire_timeouts == [0.05]

    run_virtual(scenario)


def test_redis_fallback_pg_checkout_is_bounded() -> None:
    """A Redis outage funnels admission to the PG fallback; that checkout
    carries the same operator budget instead of hanging on a saturated pool."""

    async def scenario() -> None:
        settings = _FakeSettings()
        settings.dispatcher_command_timeout = 0.05
        pool = StarvableCheckoutPool()
        tb = _redis_bucket(name="fallback-bounded-checkout")
        loop = asyncio.get_running_loop()
        started = loop.time()

        with pytest.raises(TimeoutError):
            await tb.acquire(redis_client=LyingRedisClient(), pg_pool=pool, settings=settings)

        assert loop.time() - started == pytest.approx(0.05)
        assert pool.acquire_timeouts == [0.05]

    run_virtual(scenario)


# ── rate_limit_pg_fallback_enabled=False re-raises ────────────────────


@pytest.mark.redis
async def test_pg_fallback_disabled_re_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """when rate_limit_pg_fallback_enabled=False, Redis errors
    propagate; PG path is not called."""
    import redis as _redis_mod

    tb = _redis_bucket(name="fallback-off")

    class _RaiseRedis:
        """redis_client stub that raises ConnectionError on any script call."""

        def register_script(self, script: bytes) -> object:
            return _RaiseScript()

    class _RaiseScript:
        async def __call__(self, **kwargs: object) -> object:
            raise _redis_mod.ConnectionError("connection lost")

    pg_calls: list[str] = []

    async def _fake_acquire_pg(
        self: TokenBucket,
        count: float,
        pg_pool: object,
        settings: WorkerSettings,
        *,
        lock_timeout_ms: float = 5000.0,
    ) -> RateLimitDecision:
        pg_calls.append("called")
        return RateLimitDecision(
            allowed=True,
            remaining=99.0,
            retry_after=timedelta(0),
            bucket_name=self.name,
            backend="postgres",
        )

    class _NoFallbackSettings(_FakeSettings):
        rate_limit_pg_fallback_enabled: bool = False

    monkeypatch.setattr(TokenBucket, "_acquire_pg", _fake_acquire_pg)
    with pytest.raises(_redis_mod.ConnectionError, match="connection lost"):
        await tb.acquire(
            redis_client=_RaiseRedis(),
            pg_pool=_FakePgPool(),
            clock=FakeClock(_START),
            settings=_NoFallbackSettings(),
        )

    assert pg_calls == []


# ── RuntimeError when dependencies missing for redis backend ──────────


async def test_acquire_redis_without_client_raises() -> None:
    """backend="redis" requires redis_client; RuntimeError when absent."""
    tb = _redis_bucket()
    with pytest.raises(RuntimeError, match="redis_client not injected for redis backend"):
        await tb.acquire(clock=FakeClock(_START), settings=_FakeSettings())


async def test_acquire_redis_without_settings_raises() -> None:
    """backend="redis" requires settings; RuntimeError when absent."""
    tb = _redis_bucket()
    with pytest.raises(RuntimeError, match="settings not injected for redis backend"):
        await tb.acquire(redis_client=_FakeRedisClient(), clock=FakeClock(_START))


async def test_acquire_redis_works_without_python_clock() -> None:
    """C8 pin: the redis acquire path never consults a Python clock - the
    script derives now from redis TIME - so a missing *clock* argument is
    not an error (the memory backend is the only path that requires one)."""
    tb = _redis_bucket()
    r = await tb.acquire(redis_client=_FakeRedisClient(), settings=_FakeSettings())

    assert r.backend == "redis"
    assert r.allowed is True


# ── Redis fake: argv order, key format, register_script once ─────────


class _FakeAsyncScript:
    """Records calls made to the Lua script for unit-test assertions."""

    def __init__(self, script: bytes) -> None:
        self.script = script
        self.calls: list[dict[str, Any]] = []

    async def __call__(
        self,
        *,
        keys: list[str] | None = None,
        args: list[float | int] | None = None,
    ) -> list[object]:
        self.calls.append({"keys": keys, "args": args})
        return [1, "99.0", "0.0"]


class _FakeRedisClient:
    """Minimal fake that records ``register_script`` calls and returns a
    controllable ``_FakeAsyncScript``.
    """

    def __init__(self) -> None:
        self.register_script_calls: list[bytes] = []
        self._custom_script: _FakeAsyncScript | None = None
        self.hmget_return: list[object] | None = None
        self.hmget_calls: list[tuple[str, list[str]]] = []
        self.deleted_keys: list[str] = []
        # time-domain clock served to redis_time_seconds(); defaults to
        # _START's epoch so ts-vs-now deltas are exactly zero unless a
        # test overrides it.
        self.time_return: list[int] = [int(_START.timestamp()), 0]

    def register_script(self, script: bytes) -> _FakeAsyncScript:
        self.register_script_calls.append(script)
        if self._custom_script is not None:
            return self._custom_script
        return _FakeAsyncScript(script)

    async def time(self) -> list[int]:
        return self.time_return

    async def hmget(self, key: str, fields: list[str]) -> list[object]:
        self.hmget_calls.append((key, fields))
        if self.hmget_return is not None:
            return self.hmget_return
        return [None, None]

    async def delete(self, key: str) -> None:
        self.deleted_keys.append(key)


class _FakeSettings:
    """Minimal settings stub exposing ``schema_name`` and ``rate_limit_pg_fallback_enabled``.

    The lock budgets and the pool-checkout budget mirror WorkerSettings'
    shipped defaults: the PG acquire/refund resolution seams read them
    without a fallback, so a double lacking one fails loud instead of
    silently pinning the wait.
    """

    schema_name: str = "taskq_test"
    rate_limit_pg_fallback_enabled: bool = True
    token_bucket_lock_timeout_ms: float = DEFAULT_TOKEN_BUCKET_LOCK_TIMEOUT_MS
    sliding_window_lock_timeout_ms: float = DEFAULT_SLIDING_WINDOW_LOCK_TIMEOUT_MS
    dispatcher_command_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT


class _FakePgPool:
    """Placeholder pool for dispatch-only unit tests; never used for SQL."""


class _NullAsyncCtx:
    """No-op async context manager standing in for ``conn.transaction()``."""

    async def __aenter__(self) -> "_NullAsyncCtx":
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _FakePgConn:
    """Hand-rolled connection stub mimicking the asyncpg.Connection surface
    used by TokenBucket's PG paths (fetchrow/fetchval/execute/transaction)."""

    def __init__(self, pool: "_FakeFullPgPool") -> None:
        self._pool = pool

    async def fetchrow(self, sql: str, *args: object) -> Any:
        return self._pool.next_fetchrow()

    async def fetchval(self, sql: str, *args: object) -> Any:
        return self._pool.fetchval_result

    async def execute(self, sql: str, *args: object) -> None:
        self._pool.execute_calls.append((sql, args))

    def transaction(self) -> _NullAsyncCtx:
        return _NullAsyncCtx()


class _FakeAcquireCtx:
    def __init__(self, pool: "_FakeFullPgPool") -> None:
        self._pool = pool

    async def __aenter__(self) -> _FakePgConn:
        return _FakePgConn(self._pool)

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _FakeFullPgPool:
    """Fake asyncpg.Pool supporting both ``pool.acquire()`` and
    direct ``pool.execute()`` (used by ``_reset_pg``). ``fetchrow_result``
    controls what ``conn.fetchrow`` returns regardless of what SQL is
    executed beforehand (e.g. simulating a row disappearing after preseed);
    ``fetchrow_results`` queues one answer per call for paths that read twice
    (the fused acquire, then the no-row follow-up)."""

    def __init__(
        self,
        fetchrow_result: object = None,
        fetchval_result: object = None,
        fetchrow_results: list[object] | None = None,
    ) -> None:
        self.fetchrow_result = fetchrow_result
        self._queued_fetchrows: list[object] = list(fetchrow_results or [])
        self.fetchval_result = (
            fetchval_result if fetchval_result is not None else _START.timestamp()
        )
        self.execute_calls: list[tuple[str, tuple[object, ...]]] = []
        self.acquire_timeouts: list[float | None] = []

    def next_fetchrow(self) -> object:
        """The next queued answer, or the constant one once the queue drains."""
        if self._queued_fetchrows:
            return self._queued_fetchrows.pop(0)
        return self.fetchrow_result

    def acquire(self, *, timeout: float | None = None) -> _FakeAcquireCtx:
        self.acquire_timeouts.append(timeout)
        return _FakeAcquireCtx(self)

    async def execute(self, sql: str, *args: object) -> None:
        self.execute_calls.append((sql, args))


async def test_redis_argv_order_and_key_format() -> None:
    """Redis acquire passes ARGV in canonical order and constructs the key with hash tag."""
    client = _FakeRedisClient()
    tb = _redis_bucket(capacity=100, refill=10, name="my_bucket")
    clock = FakeClock(_START)

    await tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings())

    assert len(client.register_script_calls) == 1
    assert client.register_script_calls[0] == TOKEN_BUCKET_SCRIPT

    script_obj = tb._redis_script
    assert isinstance(script_obj, _FakeAsyncScript)
    assert len(script_obj.calls) == 1

    call = script_obj.calls[0]

    key = call["keys"][0]
    assert key == "taskq:taskq_test:rl:tb:{my_bucket}"

    # argv carries no clock: the script reads redis time for now.
    argv = call["args"]
    assert len(argv) == 4
    assert argv[0] == 100.0
    assert argv[1] == 10.0
    assert argv[2] == 1.0
    ttl_val = argv[3]
    assert ttl_val == math.ceil(100 / 10 * 2) + 60


async def test_redis_register_script_called_once_across_multiple_acquires() -> None:
    """register_script is invoked exactly once per TokenBucket instance."""
    client = _FakeRedisClient()
    tb = _redis_bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    await tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings())
    await tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings())
    await tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings())

    assert len(client.register_script_calls) == 1

    script_obj = tb._redis_script
    assert isinstance(script_obj, _FakeAsyncScript)
    assert len(script_obj.calls) == 3


async def test_redis_register_script_once_under_concurrent_first_acquires() -> None:
    """Two concurrent first-acquires still register the script only once."""
    client = _FakeRedisClient()
    tb = _redis_bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    import asyncio

    await asyncio.gather(
        tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings()),
        tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings()),
    )

    assert len(client.register_script_calls) == 1


async def test_redis_fixed_quota_refill_zero_retry_after_none() -> None:
    """Redis path with refill=0: denied acquire returns retry_after=None."""
    client = _FakeRedisClient()

    class _DenyScript(_FakeAsyncScript):
        async def __call__(  # type: ignore[override]  # Why: test override with specific return shape
            self,
            *,
            keys: list[str] | None = None,
            args: list[float | int] | None = None,
        ) -> list[object]:
            return [0, "4.0", "nan"]

    client._custom_script = _DenyScript(TOKEN_BUCKET_SCRIPT)

    tb = _redis_bucket(capacity=5, refill=0, name="fixed")
    clock = FakeClock(_START)
    r = await tb.acquire(redis_client=client, clock=clock, settings=_FakeSettings())
    assert r.allowed is False
    assert r.retry_after is None
    assert r.remaining == 4.0
    assert r.backend == "redis"


# ── TTL default for positive refill ───────────────────────────────────


def test_ttl_default_positive_refill() -> None:
    """Default ttl for positive refill is ceil(capacity/refill*2)+60 seconds."""
    tb = _bucket(capacity=100, refill=10)
    expected = timedelta(seconds=math.ceil(100 / 10 * 2) + 60)
    assert tb.ttl == expected


# ── Re-export from taskq.ratelimit ────────────────────────────────────


def test_token_bucket_reexported() -> None:
    """TokenBucket is importable from taskq.ratelimit."""
    import taskq.ratelimit as rl

    assert rl.TokenBucket is TokenBucket


# ── TokenBucket refund (in-memory) ──────────────────────────────────────


async def test_refund_restores_tokens() -> None:
    """In-memory refund adds count tokens back (refund amount = count, not decision.remaining)."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    r = await tb.acquire(count=5, clock=clock)
    assert r.allowed is True
    assert r.remaining == 95.0

    await tb.refund(r, count=5, clock=clock)

    r2 = await tb.acquire(count=5, clock=clock)
    assert r2.allowed is True
    assert r2.remaining == 95.0


async def test_refund_caps_at_capacity() -> None:
    """In-memory refund caps tokens at capacity; prevents over-refund."""
    tb = _bucket(capacity=10, refill=10)
    clock = FakeClock(_START)

    r = await tb.acquire(count=1, clock=clock)
    assert r.allowed is True
    assert r.remaining == 9.0

    await tb.refund(r, count=50, clock=clock)

    r2 = await tb.acquire(count=1, clock=clock)
    assert r2.remaining == 9.0


async def test_refund_count_two_adds_exactly_two() -> None:
    """In-memory refund with count=2 adds exactly 2 tokens back."""
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)

    r = await tb.acquire(count=10, clock=clock)
    assert r.allowed is True
    assert r.remaining == 90.0

    await tb.refund(r, count=2, clock=clock)

    r2 = await tb.acquire(count=1, clock=clock)
    assert r2.allowed is True
    assert r2.remaining == 91.0


# ── TokenBucket refund (postgres guard clauses) ────────────────────────


async def test_refund_postgres_without_pg_pool_raises() -> None:
    """backend="postgres" refund requires pg_pool; RuntimeError when absent."""
    tb = _pg_bucket()
    decision = RateLimitDecision(
        allowed=True,
        remaining=99.0,
        retry_after=timedelta(0),
        bucket_name="pg-test",
        backend="postgres",
    )
    with pytest.raises(RuntimeError, match="pg_pool not injected for postgres backend refund"):
        await tb.refund(decision, clock=FakeClock(_START), settings=_FakeSettings())


async def test_refund_postgres_works_without_python_clock() -> None:
    """C8 pin: the postgres refund path never consults a Python clock -
    a missing *clock* argument is not an error (the memory backend is the
    only path that requires one). Row-absent refund is a no-op."""
    tb = _pg_bucket()
    decision = RateLimitDecision(
        allowed=True,
        remaining=99.0,
        retry_after=timedelta(0),
        bucket_name="pg-test",
        backend="postgres",
    )
    await tb.refund(
        decision, pg_pool=_FakeFullPgPool(fetchrow_result=None), settings=_FakeSettings()
    )


async def test_refund_postgres_without_settings_raises() -> None:
    """backend="postgres" refund requires settings; RuntimeError when absent."""
    tb = _pg_bucket()
    decision = RateLimitDecision(
        allowed=True,
        remaining=99.0,
        retry_after=timedelta(0),
        bucket_name="pg-test",
        backend="postgres",
    )
    with pytest.raises(RuntimeError, match="settings not injected for postgres backend refund"):
        await tb.refund(decision, pg_pool=_FakePgPool(), clock=FakeClock(_START))


# ── constructor validation errors ──────────────────────────────────────


def test_constructor_rejects_non_positive_capacity() -> None:
    with pytest.raises(ValueError, match="capacity must be > 0, got 0"):
        TokenBucket(name="bad-capacity", capacity=0, refill_per_second=1, backend="memory")


def test_constructor_rejects_negative_refill() -> None:
    with pytest.raises(ValueError, match="refill_per_second must be >= 0, got -1"):
        TokenBucket(name="bad-refill", capacity=10, refill_per_second=-1, backend="memory")


# ── properties ──────────────────────────────────────────────────────────


def test_capacity_and_refill_properties() -> None:
    tb = _bucket(capacity=42, refill=7)
    assert tb.capacity == 42
    assert tb.refill_per_second == 7


# ── memory peek/reset: success paths + clock-None guards ──────────────


async def test_peek_memory_before_any_acquire_reports_full_capacity() -> None:
    """peek() before any acquire (internal ``_ts`` still None) reports full capacity."""
    tb = _bucket(capacity=30, refill=5)
    clock = FakeClock(_START)

    state = await tb.peek(clock=clock)

    assert state.tokens_remaining == 30.0
    assert state.is_exhausted is False


async def test_peek_memory_returns_state_when_not_exhausted() -> None:
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)
    await tb.acquire(count=40, clock=clock)

    state = await tb.peek(clock=clock)

    assert state.backend == "memory"
    assert state.is_exhausted is False
    assert state.tokens_remaining == 60.0
    assert state.retry_after is None


async def test_peek_memory_exhausted_computes_retry_after() -> None:
    tb = _bucket(capacity=5, refill=2)
    clock = FakeClock(_START)
    await tb.acquire(count=5, clock=clock)

    state = await tb.peek(clock=clock)

    assert state.is_exhausted is True
    assert state.retry_after is not None
    assert abs(state.retry_after.total_seconds() - 0.5) < 1e-9


async def test_peek_memory_without_clock_raises() -> None:
    tb = _bucket()
    with pytest.raises(RuntimeError, match="clock not injected for memory backend"):
        await tb.peek()


async def test_reset_memory_restores_full_capacity() -> None:
    tb = _bucket(capacity=100, refill=10)
    clock = FakeClock(_START)
    await tb.acquire(count=100, clock=clock)

    await tb.reset(clock=clock)

    r = await tb.acquire(clock=clock)
    assert r.allowed is True
    assert r.remaining == 99.0


async def test_reset_memory_without_clock_raises() -> None:
    tb = _bucket()
    with pytest.raises(RuntimeError, match="clock not injected for memory backend"):
        await tb.reset()


# ── redis acquire: denied with positive refill (retry_after computed) ──


async def test_redis_denied_with_positive_refill_computes_retry_after() -> None:
    client = _FakeRedisClient()

    class _DenyScript(_FakeAsyncScript):
        async def __call__(  # type: ignore[override]  # Why: test override with specific return shape
            self,
            *,
            keys: list[str] | None = None,
            args: list[float | int] | None = None,
        ) -> list[object]:
            return [0, "0.0", "2.5"]

    client._custom_script = _DenyScript(TOKEN_BUCKET_SCRIPT)

    tb = _redis_bucket(capacity=5, refill=2, name="redis-denied-refill")
    r = await tb.acquire(redis_client=client, clock=FakeClock(_START), settings=_FakeSettings())

    assert r.allowed is False
    assert r.retry_after == timedelta(seconds=2.5)
    assert r.remaining == 0.0


# ── explicit ttl override (line 241) ──────────────────────────────────


def test_explicit_ttl_overrides_default() -> None:
    """Passing ttl= explicitly bypasses the default-ttl computation."""
    tb = TokenBucket(
        name="ttl-explicit",
        capacity=100,
        refill_per_second=10,
        backend="memory",
        ttl=timedelta(seconds=123),
    )
    assert tb.ttl == timedelta(seconds=123)


# ── unknown backend dispatch (defensive; requires mutated state) ──────


async def test_acquire_unknown_backend_raises() -> None:
    """acquire() raises RuntimeError for an unrecognised backend value."""
    tb = _bucket()
    tb._backend = "bogus"  # type: ignore[assignment]  # Why: force the defensive else-raise; unreachable via public API
    with pytest.raises(RuntimeError, match="unknown backend: 'bogus'"):
        await tb.acquire(clock=FakeClock(_START))


async def test_peek_unknown_backend_raises() -> None:
    """peek() raises RuntimeError for an unrecognised backend value."""
    tb = _bucket()
    tb._backend = "bogus"  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="unknown backend: 'bogus'"):
        await tb.peek(clock=FakeClock(_START))


async def test_reset_unknown_backend_raises() -> None:
    """reset() raises RuntimeError for an unrecognised backend value."""
    tb = _bucket()
    tb._backend = "bogus"  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="unknown backend: 'bogus'"):
        await tb.reset(clock=FakeClock(_START))


# ── refund() redis dispatch + unknown-backend silent no-op ────────────


async def test_refund_redis_dispatches_to_refund_script() -> None:
    """refund() with backend="redis" invokes the refund Lua script exactly once."""
    client = _FakeRedisClient()
    tb = _redis_bucket(name="refund-redis")
    clock = FakeClock(_START)
    decision = RateLimitDecision(
        allowed=True,
        remaining=95.0,
        retry_after=timedelta(0),
        bucket_name="refund-redis",
        backend="redis",
    )

    await tb.refund(decision, count=5, redis_client=client, clock=clock, settings=_FakeSettings())

    assert len(client.register_script_calls) == 1
    script_obj = tb._redis_refund_script
    assert isinstance(script_obj, _FakeAsyncScript)
    assert len(script_obj.calls) == 1
    call = script_obj.calls[0]
    assert call["keys"][0] == "taskq:taskq_test:rl:tb:{refund-redis}"
    # argv carries no clock: the script reads redis time for now.
    assert call["args"] == [5, 100.0, 10.0]


async def test_refund_unknown_backend_is_silent_noop() -> None:
    """refund() with an unrecognised backend takes no branch and returns None."""
    tb = _bucket()
    tb._backend = "bogus"  # type: ignore[assignment]
    decision = RateLimitDecision(
        allowed=True,
        remaining=1.0,
        retry_after=timedelta(0),
        bucket_name="test",
        backend="memory",
    )
    result = await tb.refund(decision, clock=FakeClock(_START))
    assert result is None


# ── refund_redis missing-dependency errors ─────────────────────────────


async def test_refund_redis_without_client_raises() -> None:
    tb = _redis_bucket()
    decision = RateLimitDecision(
        allowed=True, remaining=1.0, retry_after=timedelta(0), bucket_name="test", backend="redis"
    )
    with pytest.raises(RuntimeError, match="redis_client not injected for redis backend refund"):
        await tb.refund(decision, clock=FakeClock(_START), settings=_FakeSettings())


async def test_refund_redis_works_without_python_clock() -> None:
    """C8 pin: the redis refund path never consults a Python clock - the
    script reads redis TIME - so a missing *clock* argument is not an
    error."""
    tb = _redis_bucket()
    decision = RateLimitDecision(
        allowed=True, remaining=1.0, retry_after=timedelta(0), bucket_name="test", backend="redis"
    )
    await tb.refund(decision, redis_client=_FakeRedisClient(), settings=_FakeSettings())


async def test_refund_redis_without_settings_raises() -> None:
    tb = _redis_bucket()
    decision = RateLimitDecision(
        allowed=True, remaining=1.0, retry_after=timedelta(0), bucket_name="test", backend="redis"
    )
    with pytest.raises(RuntimeError, match="settings not injected for redis backend refund"):
        await tb.refund(decision, redis_client=_FakeRedisClient(), clock=FakeClock(_START))


# ── memory: defensive mem_bucket-not-initialised guards ────────────────


async def test_acquire_memory_bucket_not_initialised_raises() -> None:
    tb = _bucket()
    tb._mem_bucket = None
    with pytest.raises(RuntimeError, match="memory bucket not initialised"):
        await tb.acquire(clock=FakeClock(_START))


async def test_peek_memory_bucket_not_initialised_raises() -> None:
    tb = _bucket()
    tb._mem_bucket = None
    with pytest.raises(RuntimeError, match="memory bucket not initialised"):
        await tb.peek(clock=FakeClock(_START))


async def test_reset_memory_bucket_not_initialised_raises() -> None:
    tb = _bucket()
    tb._mem_bucket = None
    with pytest.raises(RuntimeError, match="memory bucket not initialised"):
        await tb.reset(clock=FakeClock(_START))


async def test_refund_memory_bucket_not_initialised_raises() -> None:
    tb = _bucket()
    tb._mem_bucket = None
    decision = RateLimitDecision(
        allowed=True, remaining=1.0, retry_after=timedelta(0), bucket_name="test", backend="memory"
    )
    with pytest.raises(RuntimeError, match="memory bucket not initialised"):
        await tb.refund(decision, clock=FakeClock(_START))


# ── peek() redis: missing-dependency errors + exhausted retry calc ────


async def test_peek_redis_without_client_raises() -> None:
    tb = _redis_bucket()
    with pytest.raises(RuntimeError, match="redis_client not injected for redis backend"):
        await tb.peek(clock=FakeClock(_START), settings=_FakeSettings())


async def test_peek_redis_works_without_python_clock() -> None:
    """C8 pin: the redis peek path never consults a Python clock - the
    elapsed estimate runs on the store's clock (TIME)."""
    client = _FakeRedisClient()
    client.hmget_return = ["5.0", str(_START.timestamp())]
    tb = _redis_bucket(capacity=5, refill=1, name="peek-no-clock")

    state = await tb.peek(redis_client=client, settings=_FakeSettings())

    assert state.is_exhausted is False
    assert state.tokens_remaining == 5.0


async def test_peek_redis_without_settings_raises() -> None:
    tb = _redis_bucket()
    with pytest.raises(RuntimeError, match="settings not injected for redis backend"):
        await tb.peek(redis_client=_FakeRedisClient(), clock=FakeClock(_START))


async def test_peek_redis_exhausted_computes_retry_after() -> None:
    """peek() on redis with tokens<=0 and refill>0 computes a positive retry_after.

    The elapsed math runs on the store's clock: the fake serves _START's
    epoch from time() and the same ts from hmget, so elapsed is exactly
    zero."""
    client = _FakeRedisClient()
    client.hmget_return = ["0.0", str(_START.timestamp())]
    tb = _redis_bucket(capacity=5, refill=2, name="peek-exhausted")

    state = await tb.peek(redis_client=client, settings=_FakeSettings())

    assert state.is_exhausted is True
    assert state.backend == "redis"
    assert state.retry_after is not None
    assert abs(state.retry_after.total_seconds() - 0.5) < 1e-9


async def test_peek_redis_missing_key_defaults_to_full_capacity() -> None:
    """peek() with no existing Redis key (hmget returns [None, None]) reports full capacity."""
    client = _FakeRedisClient()
    tb = _redis_bucket(capacity=42, refill=1, name="peek-fresh")

    state = await tb.peek(redis_client=client, settings=_FakeSettings())

    assert state.is_exhausted is False
    assert state.tokens_remaining == 42.0


# ── reset() redis: missing-dependency errors + success path ────────────


async def test_reset_redis_without_client_raises() -> None:
    tb = _redis_bucket()
    with pytest.raises(RuntimeError, match="redis_client not injected for redis backend"):
        await tb.reset(clock=FakeClock(_START), settings=_FakeSettings())


async def test_reset_redis_without_settings_raises() -> None:
    tb = _redis_bucket()
    with pytest.raises(RuntimeError, match="settings not injected for redis backend"):
        await tb.reset(redis_client=_FakeRedisClient(), clock=FakeClock(_START))


async def test_reset_redis_deletes_key() -> None:
    client = _FakeRedisClient()
    tb = _redis_bucket(name="reset-me")

    await tb.reset(redis_client=client, clock=FakeClock(_START), settings=_FakeSettings())

    assert client.deleted_keys == ["taskq:taskq_test:rl:tb:{reset-me}"]


# ── peek()/reset() postgres: missing-dependency errors ─────────────────


async def test_peek_pg_without_pool_raises() -> None:
    tb = _pg_bucket()
    with pytest.raises(RuntimeError, match="pg_pool not injected for postgres backend"):
        await tb.peek(clock=FakeClock(_START), settings=_FakeSettings())


async def test_peek_pg_without_settings_raises() -> None:
    tb = _pg_bucket()
    with pytest.raises(RuntimeError, match="settings not injected for postgres backend"):
        await tb.peek(pg_pool=_FakeFullPgPool(), clock=FakeClock(_START))


async def test_peek_pg_works_without_python_clock() -> None:
    """C8 pin: the postgres peek path never consults a Python clock - the
    elapsed estimate runs on the server epoch returned with the state."""
    now = _START.timestamp()
    pool = _FakeFullPgPool(
        fetchrow_result={"state": f'{{"tokens": 5.0, "ts": {now}}}', "now_s": now}
    )
    tb = _pg_bucket(capacity=5, refill=1, name="pg-peek-no-clock")

    state = await tb.peek(pg_pool=pool, settings=_FakeSettings())

    assert state.is_exhausted is False
    assert state.tokens_remaining == 5.0


async def test_peek_pg_exhausted_computes_retry_after() -> None:
    """peek() on postgres with tokens<=0 and refill>0 computes a positive retry_after."""
    now = _START.timestamp()
    pool = _FakeFullPgPool(
        fetchrow_result={"state": f'{{"tokens": 0.0, "ts": {now}}}', "now_s": now}
    )
    tb = _pg_bucket(capacity=5, refill=2, name="pg-peek-exhausted")

    state = await tb.peek(pg_pool=pool, clock=FakeClock(_START), settings=_FakeSettings())

    assert state.is_exhausted is True
    assert state.backend == "postgres"
    assert state.retry_after is not None
    assert abs(state.retry_after.total_seconds() - 0.5) < 1e-9


async def test_peek_pg_no_row_defaults_to_full_capacity() -> None:
    """peek() on postgres with no existing row reports full capacity."""
    pool = _FakeFullPgPool(fetchrow_result=None)
    tb = _pg_bucket(capacity=42, refill=1, name="pg-peek-fresh")

    state = await tb.peek(pg_pool=pool, clock=FakeClock(_START), settings=_FakeSettings())

    assert state.is_exhausted is False
    assert state.tokens_remaining == 42.0


async def test_reset_pg_without_pool_raises() -> None:
    tb = _pg_bucket()
    with pytest.raises(RuntimeError, match="pg_pool not injected for postgres backend"):
        await tb.reset(clock=FakeClock(_START), settings=_FakeSettings())


async def test_reset_pg_without_settings_raises() -> None:
    tb = _pg_bucket()
    with pytest.raises(RuntimeError, match="settings not injected for postgres backend"):
        await tb.reset(pg_pool=_FakeFullPgPool(), clock=FakeClock(_START))


async def test_reset_pg_executes_delete() -> None:
    pool = _FakeFullPgPool()
    tb = _pg_bucket(name="pg-reset-me")

    await tb.reset(pg_pool=pool, clock=FakeClock(_START), settings=_FakeSettings())

    assert len(pool.execute_calls) == 1
    sql, args = pool.execute_calls[0]
    assert "DELETE FROM" in sql
    assert args == ("pg-reset-me",)


# ── acquire() postgres: defensive no-RETURNING-row fallback (unreachable
#    in normal operation: the fused statement's RETURNING always yields
#    the written row, insert arm or conflict arm; this fake pool returns
#    None from fetchrow to force the defensive branch, e.g. a trigger
#    swallowing RETURNING) ──


async def test_acquire_pg_defensive_row_none_denies_never_admits() -> None:
    """A missing RETURNING row is a defensive DENIAL: the pre-fused shape
    could compute a decision from a full-capacity assumption because its
    preseed had written the row it then failed to re-read, the fused
    statement IS the write, so a row it did not observe is a write that
    did not happen, and never an admission."""
    pool = _FakeFullPgPool(fetchrow_result=None)
    tb = _pg_bucket(capacity=10, refill=1, name="pg-row-none")

    r = await tb.acquire(count=3, pg_pool=pool, clock=FakeClock(_START), settings=_FakeSettings())

    assert r.allowed is False
    assert r.remaining == 0.0
    assert r.backend == "postgres"


async def test_acquire_pg_no_returning_row_of_our_own_kind_still_denies() -> None:
    """The no-row follow-up discriminates: a row of this primitive's own kind
    that the statement did not return (a trigger swallowing RETURNING) stays
    the defensive denial. Only a foreign kind is the loud refusal, so the guard
    cannot turn an existing token bucket into an error."""
    pool = _FakeFullPgPool(fetchrow_results=[None, {"kind": "token_bucket"}])
    tb = _pg_bucket(capacity=10, refill=1, name="pg-row-none-own-kind")

    r = await tb.acquire(count=3, pg_pool=pool, clock=FakeClock(_START), settings=_FakeSettings())

    assert r.allowed is False
    assert r.remaining == 0.0
    assert r.backend == "postgres"


# NOTE (the mock-subtraction cure): the acquire-decode fake arms (the fused
# statement's RETURNING row decoded into allowed/remaining/retry_after) are
# deleted — tests/test_ratelimit_token_bucket_pg.py owns the decode against
# real rows (test_pg_burst_throttle_refill: the allowed/remaining monotone
# decode, the denial's positive retry_after under refill, the rewind-refill).
# The peek/reset/fixed-quota arms had no real sibling; they converted there
# (peek-exhausted, peek-no-row, reset-delete, fixed-quota retry_after None).
# The defensive no-RETURNING-row arm stays as the fault injection it is (a
# trigger swallowing RETURNING is not a state real rows can produce).


# ── acquire() postgres: existing-row decode (allowed + denied) ────────


# NOTE (the mock-subtraction cure): the remaining decode arms converted to
# tests/test_ratelimit_token_bucket_pg.py (see the note above the defensive
# arm). The fake answered the fused statement's row from a configured dict -
# the real pack answers with the real statement's own row.

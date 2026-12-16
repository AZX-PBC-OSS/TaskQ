"""Unit tests for RateLimitRegistry - data structure, register, acquire context manager.

Tests All tests use in-memory backends
(``backend="memory"``) with ``FakeClock`` - no
Redis or PG instance required.
"""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from taskq.constants import queue_partition_bucket_name
from taskq.ratelimit.registry import RateLimitRegistry, sync_rate_limit_buckets
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.ratelimit.sliding_window import SlidingWindow
from taskq.ratelimit.token_bucket import TokenBucket
from taskq.testing.clock import FakeClock

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _token_bucket(
    name: str = "tb",
    capacity: float = 10.0,
    refill: float = 1.0,
) -> TokenBucket:
    return TokenBucket(name=name, capacity=capacity, refill_per_second=refill, backend="memory")


def _sliding_window(
    name: str = "sw",
    limit: int = 5,
    window: timedelta = timedelta(minutes=1),
) -> SlidingWindow:
    return SlidingWindow(name=name, limit=limit, window=window, backend="memory")


def _reservation(
    name: str = "res",
    slots: int = 4,
    lease: timedelta = timedelta(seconds=10),
    clock: FakeClock | None = None,
) -> ConcurrencyReservation:
    if clock is None:
        clock = FakeClock(_START)
    return ConcurrencyReservation(name=name, slots=slots, lease=lease, clock=clock)


# ── Register and lookup ─────────────────────────────────────────


async def test_register_token_bucket() -> None:
    """Register a TokenBucket and look it up."""
    reg = RateLimitRegistry()
    tb = _token_bucket("openai")
    reg.register(tb)

    assert reg.rate_limits["openai"] is tb
    assert reg.get_rate_limit("openai") is tb


async def test_register_sliding_window() -> None:
    """Register a SlidingWindow and look it up."""
    reg = RateLimitRegistry()
    sw = _sliding_window("vendor_x")
    reg.register(sw)

    assert reg.rate_limits["vendor_x"] is sw
    assert reg.get_rate_limit("vendor_x") is sw


async def test_register_reservation() -> None:
    """Register a ConcurrencyReservation and look it up."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    res = _reservation("gpu", clock=clock)
    reg.register(res)

    assert reg.reservations["gpu"] is res
    assert reg.get_reservation("gpu") is res


def test_register_refuses_a_queue_partition_bucket_name() -> None:
    """A queue partition's budget is materialized by the admission path from
    the queue's stored ``max_concurrent_per_key``, never declared: a
    hand-registered bucket could shadow a tenant's budget."""
    reg = RateLimitRegistry()
    name = queue_partition_bucket_name("orders", "tenant-a")

    with pytest.raises(ValueError, match="reserved prefix"):
        reg.register(_reservation(name))
    assert not reg.has_reservation(name)


async def test_properties_are_read_only() -> None:
    """rate_limits and reservations properties return copies."""
    reg = RateLimitRegistry()
    tb = _token_bucket("tb")
    reg.register(tb)

    rl = reg.rate_limits
    rl["injected"] = _token_bucket("injected")

    assert "injected" not in reg.rate_limits


# ── Duplicate name raises ValueError ────────────────────────────


async def test_duplicate_rate_limit_identical_is_noop() -> None:
    """Identical re-registration preserves the original bucket; conflict does too."""
    reg = RateLimitRegistry()
    original = _token_bucket("dup")
    reg.register(original)

    reg.register(_token_bucket("dup"))

    assert reg.get_rate_limit("dup") is original
    with pytest.raises(ValueError, match="rate-limit name already registered"):
        reg.register(_token_bucket("dup", capacity=99.0))
    assert reg.get_rate_limit("dup") is original


async def test_duplicate_reservation_identical_is_noop() -> None:
    """Identical re-registration preserves the original reservation; conflict does too."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    original = _reservation("dup", clock=clock)
    reg.register(original)

    reg.register(_reservation("dup", clock=clock))

    assert reg.get_reservation("dup") is original
    with pytest.raises(ValueError, match="reservation name already registered"):
        reg.register(_reservation("dup", slots=99, clock=clock))
    assert reg.get_reservation("dup") is original


@pytest.mark.parametrize(
    ("first_schema", "second_schema"),
    [("taskq", "custom_schema"), ("custom_schema", "taskq")],
    ids=["default_then_custom", "custom_then_default"],
)
async def test_duplicate_reservation_schema_rebind_last_registration_wins(
    first_schema: str,
    second_schema: str,
) -> None:
    """A same-config ``ConcurrencyReservation`` with a differing ``schema``
    rebinds the stored entry to the incoming copy in both registration orders
    (last registration wins), while a differing config still fails closed."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    first = _reservation("gpu", clock=clock).rebind_schema(first_schema)
    second = _reservation("gpu", clock=clock).rebind_schema(second_schema)

    reg.register(first)
    assert reg.get_reservation("gpu") is first
    assert reg.get_reservation("gpu").schema == first_schema

    reg.register(second)
    assert reg.get_reservation("gpu") is second
    assert reg.get_reservation("gpu").schema == second_schema

    # Config conflict with a differing schema still raises and preserves the stored entry.
    with pytest.raises(ValueError, match="slots"):
        reg.register(_reservation("gpu", slots=99, clock=clock).rebind_schema(first_schema))
    assert reg.get_reservation("gpu") is second


async def test_duplicate_sliding_window_identical_is_noop() -> None:
    """Identical re-registration preserves the original window; conflict does too."""
    reg = RateLimitRegistry()
    original = _sliding_window("dup")
    reg.register(original)

    reg.register(_sliding_window("dup"))

    assert reg.get_rate_limit("dup") is original
    with pytest.raises(ValueError, match="rate-limit name already registered"):
        reg.register(_sliding_window("dup", limit=99))
    assert reg.get_rate_limit("dup") is original


# ── Cross-dict name collision is allowed ────────────────────────


async def test_cross_dict_collision_allowed() -> None:
    """Same name in rate_limits and reservations is allowed."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(_token_bucket("x"))
    reg.register(_reservation("x", clock=clock))

    assert "x" in reg.rate_limits
    assert "x" in reg.reservations
    assert isinstance(reg.get_rate_limit("x"), TokenBucket)
    assert isinstance(reg.get_reservation("x"), ConcurrencyReservation)


# ── registry.acquire() for non-job code ────────────────────────


async def test_acquire_returns_decision() -> None:
    """registry.acquire() returns RateLimitDecision, no release on exit."""
    reg = RateLimitRegistry()
    reg.register(_token_bucket("tb", capacity=10.0, refill=1.0))
    clock = FakeClock(_START)

    async with reg.acquire("tb", count=1.0, clock=clock) as decision:
        assert decision.allowed is True
        assert decision.remaining == 9.0
        assert decision.bucket_name == "tb"


async def test_acquire_no_release_on_exit() -> None:
    """Tokens consumed permanently - no release on context exit."""
    reg = RateLimitRegistry()
    reg.register(_token_bucket("tb", capacity=5.0, refill=0.0))
    clock = FakeClock(_START)

    async with reg.acquire("tb", count=1.0, clock=clock) as decision:
        assert decision.allowed is True
        assert decision.remaining == 4.0

    async with reg.acquire("tb", count=1.0, clock=clock) as decision:
        assert decision.remaining == 3.0


async def test_acquire_sliding_window() -> None:
    """registry.acquire() works for SlidingWindow."""
    reg = RateLimitRegistry()
    reg.register(_sliding_window("sw", limit=3))
    clock = FakeClock(_START)

    async with reg.acquire("sw", clock=clock) as decision:
        assert decision.allowed is True
        assert decision.remaining == 2.0


# ── registry.acquire() raises TypeError for reservation name ──


async def test_acquire_raises_typeerror_for_reservation() -> None:
    """registry.acquire() raises TypeError for reservation name."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(_reservation("gpu", clock=clock))

    with pytest.raises(TypeError, match="ConcurrencyReservation"):
        async with reg.acquire("gpu") as _:
            pass


# ── registry.acquire() yields allowed=False when exhausted ────


async def test_acquire_yields_denied_decision() -> None:
    """registry.acquire() yields decision with allowed=False when exhausted."""
    reg = RateLimitRegistry()
    reg.register(_token_bucket("tb", capacity=2.0, refill=0.0))
    clock = FakeClock(_START)

    async with reg.acquire("tb", count=1.0, clock=clock) as d1:
        assert d1.allowed is True

    async with reg.acquire("tb", count=1.0, clock=clock) as d2:
        assert d2.allowed is True

    async with reg.acquire("tb", count=1.0, clock=clock) as d3:
        assert d3.allowed is False
        assert d3.retry_after is None


# ── get_rate_limit("unknown") raises KeyError ───────────────────


async def test_get_rate_limit_unknown_raises() -> None:
    """get_rate_limit raises KeyError for unknown name."""
    reg = RateLimitRegistry()
    with pytest.raises(KeyError):
        reg.get_rate_limit("unknown")


# ── get_reservation("unknown") raises KeyError ──────────────────


async def test_get_reservation_unknown_raises() -> None:
    """get_reservation raises KeyError for unknown name."""
    reg = RateLimitRegistry()
    with pytest.raises(KeyError):
        reg.get_reservation("unknown")


# ── registry.acquire() raises KeyError for unregistered name ─


async def test_acquire_unregistered_name_raises_keyerror() -> None:
    """registry.acquire() raises KeyError for unregistered name."""
    reg = RateLimitRegistry()
    with pytest.raises(KeyError):
        async with reg.acquire("nonexistent") as _:
            pass


# ── _same_config falls through to False for mismatched types ────


async def test_duplicate_name_mismatched_kind_raises() -> None:
    """Registering a SlidingWindow under a name already holding a TokenBucket
    is a config mismatch (different types never compare equal) -
    _same_config falls through to False and register() raises ValueError."""
    reg = RateLimitRegistry()
    reg.register(_token_bucket("dup"))
    with pytest.raises(ValueError, match="rate-limit name already registered"):
        reg.register(_sliding_window("dup"))


# ── peek() ───────────────────────────────────────────────────────


async def test_peek_raises_typeerror_for_reservation() -> None:
    """peek() raises TypeError when name refers to a ConcurrencyReservation."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(_reservation("gpu", clock=clock))

    with pytest.raises(TypeError, match="ConcurrencyReservation"):
        await reg.peek("gpu")


async def test_peek_unregistered_name_raises_keyerror() -> None:
    """peek() raises KeyError for unregistered name."""
    reg = RateLimitRegistry()
    with pytest.raises(KeyError):
        await reg.peek("unknown")


async def test_peek_sliding_window() -> None:
    """peek() dispatches to SlidingWindow.peek() for non-TokenBucket primitives."""
    reg = RateLimitRegistry()
    reg.register(_sliding_window("sw", limit=3))
    clock = FakeClock(_START)

    state = await reg.peek("sw", clock=clock)

    assert state.remaining == 3.0


# ── peek_all() ───────────────────────────────────────────────────


async def test_peek_all_catches_and_logs_failures() -> None:
    """peek_all() catches per-bucket exceptions, logs a warning, and
    continues - a redis-backend bucket peeked without a redis_client raises
    RuntimeError internally, which peek_all() must swallow while still
    returning results for the other (healthy) buckets."""
    reg = RateLimitRegistry()
    reg.register(_token_bucket("healthy", capacity=5.0))
    broken = TokenBucket(name="broken", capacity=5.0, refill_per_second=1.0, backend="redis")
    reg.register(broken)
    clock = FakeClock(_START)

    results = await reg.peek_all(clock=clock)

    assert "healthy" in results
    assert "broken" not in results


# ── reset() ────────────────────────────────────────────────────


async def test_reset_raises_typeerror_for_reservation() -> None:
    """reset() raises TypeError when name refers to a ConcurrencyReservation."""
    clock = FakeClock(_START)
    reg = RateLimitRegistry()
    reg.register(_reservation("gpu", clock=clock))

    with pytest.raises(TypeError, match="ConcurrencyReservation"):
        await reg.reset("gpu")


async def test_reset_unregistered_name_raises_keyerror() -> None:
    """reset() raises KeyError for unregistered name."""
    reg = RateLimitRegistry()
    with pytest.raises(KeyError):
        await reg.reset("unknown")


async def test_reset_sliding_window() -> None:
    """reset() dispatches to SlidingWindow.reset() for non-TokenBucket primitives."""
    reg = RateLimitRegistry()
    reg.register(_sliding_window("sw", limit=2))
    clock = FakeClock(_START)

    async with reg.acquire("sw", clock=clock) as d1:
        assert d1.remaining == 1.0

    await reg.reset("sw", clock=clock)

    async with reg.acquire("sw", clock=clock) as d2:
        assert d2.remaining == 1.0


# ── sync_rate_limit_buckets() ───────────────────────────────────


class _FakeConn:
    """Connection double for the publish statement.

    ``execute`` mirrors asyncpg's variadic ``(sql, *args)`` contract; the
    publish binds ``(name, kind, keyed)`` - the fleet-reclaim mark - so
    the recorded calls carry all three bind values.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[object, ...]] = []

    async def execute(self, sql: str, *args: object) -> None:
        self.calls.append((sql, *args))


class _FakeAcquireCtx:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


class _FakePool:
    """Pool double for the typed-boundary arm: the schema validation must
    raise before any statement reaches the connection, so this double
    answers nothing and no SQL ever flows through it.

    It records the checkout bound so the sync entry point's forwarding is
    observable without a database.
    """

    def __init__(self) -> None:
        self.conn = _FakeConn()
        self.acquire_timeouts: list[float | None] = []

    def acquire(self, *, timeout: float | None = None) -> _FakeAcquireCtx:
        self.acquire_timeouts.append(timeout)
        return _FakeAcquireCtx(self.conn)


async def test_sync_rate_limit_buckets_invalid_schema_raises() -> None:
    """sync_rate_limit_buckets() raises ValueError for a schema identifier
    that fails the shared _IDENT_RE validation."""
    reg = RateLimitRegistry()
    pool: Any = _FakePool()

    with pytest.raises(ValueError, match="invalid schema identifier"):
        await sync_rate_limit_buckets(reg, pool, schema="not valid; drop table")


async def test_sync_rate_limit_buckets_forwards_the_checkout_bound() -> None:
    """Every startup publish checkout carries the caller's budget, so a
    saturated pool surfaces as a ``TimeoutError`` under the boot's
    ``rate_limit_sync_failure_policy`` instead of parking startup."""
    reg = RateLimitRegistry()
    reg.register(
        TokenBucket("bounded-sync", capacity=5.0, refill_per_second=1.0, backend="postgres")
    )
    pool = _FakePool()

    await sync_rate_limit_buckets(reg, pool, schema="taskq_test", acquire_timeout=1.5)  # type: ignore[arg-type]  # Why: duck-typed pool stub

    assert pool.acquire_timeouts == [1.5]


async def test_sync_rate_limit_buckets_without_a_budget_stays_unbounded() -> None:
    """The public helper preserves asyncpg's unbounded default when no
    budget is supplied; only the production caller's settings bound it."""
    reg = RateLimitRegistry()
    reg.register(
        TokenBucket("unbounded-sync", capacity=5.0, refill_per_second=1.0, backend="postgres")
    )
    pool = _FakePool()

    await sync_rate_limit_buckets(reg, pool, schema="taskq_test")  # type: ignore[arg-type]  # Why: duck-typed pool stub

    assert pool.acquire_timeouts == [None]


def test_rate_limit_config_diff_reports_real_token_bucket_fields() -> None:
    """Conflicting TokenBucket registrations report every differing config field."""
    from taskq.ratelimit.registry import rate_limit_config_diff

    base = TokenBucket(
        "tb", capacity=10.0, refill_per_second=1.0, backend="memory", ttl=timedelta(seconds=30)
    )
    # ``keyed`` only governs a PG-state bucket's fleet reclaim, so its case
    # compares two ``backend="postgres"`` declarations.
    pg_base = TokenBucket(
        "tb", capacity=10.0, refill_per_second=1.0, backend="postgres", ttl=timedelta(seconds=30)
    )
    cases = [
        (
            base,
            TokenBucket(
                "tb",
                capacity=20.0,
                refill_per_second=1.0,
                backend="memory",
                ttl=timedelta(seconds=30),
            ),
            "capacity: 10.0 vs 20.0",
        ),
        (
            base,
            TokenBucket(
                "tb",
                capacity=10.0,
                refill_per_second=5.0,
                backend="memory",
                ttl=timedelta(seconds=30),
            ),
            "refill_per_second: 1.0 vs 5.0",
        ),
        (
            base,
            TokenBucket(
                "tb",
                capacity=10.0,
                refill_per_second=1.0,
                backend="postgres",
                ttl=timedelta(seconds=30),
            ),
            "backend: 'memory' vs 'postgres'",
        ),
        (
            base,
            TokenBucket("tb", capacity=10.0, refill_per_second=1.0, backend="memory", ttl=None),
            "ttl:",
        ),
        (
            pg_base,
            TokenBucket(
                "tb",
                capacity=10.0,
                refill_per_second=1.0,
                backend="postgres",
                ttl=timedelta(seconds=30),
                keyed=True,
            ),
            "keyed: False vs True",
        ),
    ]
    for case_base, other, expected in cases:
        diff = rate_limit_config_diff(case_base, other)
        assert any(expected in entry for entry in diff), diff
        assert not any("identical" in entry for entry in diff), diff

        reg = RateLimitRegistry()
        reg.register(case_base)
        with pytest.raises(ValueError, match="rate-limit name already registered") as exc_info:
            reg.register(other)
        assert expected in str(exc_info.value)


def test_rate_limit_config_diff_reports_real_sliding_window_fields_and_type_mismatch() -> None:
    """Conflicting SlidingWindow registrations and type mismatches name exact fields."""
    from taskq.ratelimit.registry import rate_limit_config_diff

    base = SlidingWindow(
        "sw",
        limit=10,
        window=timedelta(seconds=60),
        backend="memory",
        style="log",
        ttl=timedelta(seconds=120),
    )
    cases = [
        (
            SlidingWindow(
                "sw",
                limit=25,
                window=timedelta(seconds=60),
                backend="memory",
                style="log",
                ttl=timedelta(seconds=120),
            ),
            "limit: 10 vs 25",
        ),
        (
            SlidingWindow(
                "sw",
                limit=10,
                window=timedelta(seconds=30),
                backend="memory",
                style="log",
                ttl=timedelta(seconds=120),
            ),
            "window:",
        ),
        (
            SlidingWindow(
                "sw",
                limit=10,
                window=timedelta(seconds=60),
                backend="postgres",
                style="log",
                ttl=timedelta(seconds=120),
            ),
            "backend: 'memory' vs 'postgres'",
        ),
        (
            SlidingWindow(
                "sw",
                limit=10,
                window=timedelta(seconds=60),
                backend="memory",
                style="gcra",
                ttl=timedelta(seconds=120),
            ),
            "style: 'log' vs 'gcra'",
        ),
        (
            SlidingWindow(
                "sw",
                limit=10,
                window=timedelta(seconds=60),
                backend="memory",
                style="log",
                ttl=None,
            ),
            "ttl:",
        ),
    ]
    for other, expected in cases:
        diff = rate_limit_config_diff(base, other)
        assert any(expected in entry for entry in diff), diff
        assert not any("identical" in entry for entry in diff), diff

        reg = RateLimitRegistry()
        reg.register(base)
        with pytest.raises(ValueError, match="rate-limit name already registered") as exc_info:
            reg.register(other)
        assert expected in str(exc_info.value)

    tb = TokenBucket("sw", capacity=10.0, refill_per_second=1.0, backend="memory")
    assert rate_limit_config_diff(base, tb) == ["type: SlidingWindow vs TokenBucket"]


# NOTE (the mock-subtraction cure): the upsert-recording fake arm
# (which kinds sync, the keyed=False mark) converted to the real fixture in
# tests/test_keyed_row_fleet_reclaim.py
# (test_startup_sync_publishes_pg_backed_kinds_only): the assertion counts
# the rows the upserts wrote on real PG and the log-style window's absence,
# not the recorded calls.

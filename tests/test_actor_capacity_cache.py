"""Tests for operator-owned ``max_pending`` resolution at enqueue time.

``max_pending`` is a capacity field: the ``@actor(max_pending=...)``
literal only seeds the stored ``actor_config`` row; once a row exists, a
non-NULL stored value is authoritative. Because ``enqueue()`` is a hot
path, the client does not query ``actor_config`` per enqueue - it holds
a TTL-bounded :class:`~taskq.client._capacity.ActorCapacityCache`
snapshot of the table (default 5s staleness bound, explicit invalidation
via ``JobsClient.invalidate_actor_capacity_cache``).

Resolution rule: **a non-NULL stored value wins over the code literal**
(no row → literal; row with NULL → literal - "clear" reverts to the
code default). An explicit per-call ``max_pending=`` argument is honored
in the tightening direction against a stored cap (``min(stored,
per_call)`` - load shedding is never widened by an operator override),
and wins outright against the literal when nothing is stored
(historical behavior - actor code may loosen its own declaration, never
an operator's cap).

Unit tier here uses ``InMemoryBackend`` whose ``_actor_configs_meta``
map plays the role of the stored table; PG integration coverage lives in
``test_actor_config_ops.py`` / ``test_dispatch_pg.py``-style integration
tests.
"""

import asyncio
import math
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import pytest
from pydantic import BaseModel

from taskq.actor import ActorRef, actor
from taskq.backend._protocol import ActorSnapshot, Backend
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._capacity import ActorCapacityCache
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.client._jobs import JobsClient
from taskq.exceptions import (
    ActorQueueResolutionUnavailableError,
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
    PartialBatchError,
)
from taskq.settings import ActorDefaultsMode
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend

if TYPE_CHECKING:
    import asyncpg

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _Payload(BaseModel):
    value: int


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(clock=FakeClock(_START))


def _uncapped(name: str) -> ActorRef[_Payload, None]:
    @actor(name=name)
    async def _a(payload: _Payload) -> None: ...

    return _a


def _literal_capped(name: str, max_pending: int) -> ActorRef[_Payload, None]:
    @actor(name=name, max_pending=max_pending)
    async def _a(payload: _Payload) -> None: ...

    return _a


def _queued(name: str, queue: str) -> ActorRef[_Payload, None]:
    @actor(name=name, queue=queue)
    async def _a(payload: _Payload) -> None: ...

    return _a


# ── Resolution semantics ────────────────────────────────────────────────


async def test_stored_max_pending_wins_over_literal() -> None:
    """Stored value (operator-tuned) beats the @actor literal.

    Literal is 100 but the stored row says 2: the third enqueue must
    raise. Using the literal sails through.
    """
    backend = _make_backend()
    backend.register_actor_config(actor="cap_stored_wins", max_pending=2)
    client = JobsClient(backend)
    ref = _literal_capped("cap_stored_wins", 100)

    await client.enqueue(ref, _Payload(value=1))
    await client.enqueue(ref, _Payload(value=2))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=3))


async def test_stored_null_reverts_to_literal() -> None:
    """Row exists but max_pending is NULL (cleared override) → literal applies."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_stored_null")  # NULL max_pending
    client = JobsClient(backend)
    ref = _literal_capped("cap_stored_null", 1)

    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))


async def test_no_stored_row_uses_literal() -> None:
    """No actor_config row at all (never synced) → literal applies."""
    backend = _make_backend()
    client = JobsClient(backend)
    ref = _literal_capped("cap_no_row", 1)

    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))


async def test_operator_can_cap_actor_with_no_literal() -> None:
    """The capability this feature adds: an actor declared without
    max_pending can be capped live by the operator - no redeploy."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_fresh", max_pending=1)
    client = JobsClient(backend)
    ref = _uncapped("cap_fresh")

    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))


async def test_stored_zero_rejects_every_enqueue() -> None:
    """Boundary: max_pending=0 means 'shed all load' - even the first
    enqueue raises (0 >= 0)."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_zero", max_pending=0)
    client = JobsClient(backend)
    ref = _literal_capped("cap_zero", 100)

    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=1))


# ── Per-call argument resolution ────────────────────────────────────────


async def test_per_call_tighter_than_stored_is_honored() -> None:
    """Load shedding: an explicit per-call cap tighter than the stored
    (operator) value must be honored - ``min(stored, per_call)``.

    The stored value here is 100 only because the seeding path copied a
    literal into the row; that must not widen a caller explicitly asking
    to admit at most 1 pending job.
    """
    backend = _make_backend()
    backend.register_actor_config(actor="cap_shed", max_pending=100)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=cast(
            "asyncpg.Pool", object()
        ),  # Why: only the None-check reads the pool on this path; the backend does the work.
        backend=backend,
    )
    ref = _uncapped("cap_shed")

    await enqueuer.enqueue(ref, _Payload(value=1), max_pending=1)
    with pytest.raises(MaxPendingExceededError):
        await enqueuer.enqueue(ref, _Payload(value=2), max_pending=1)


async def test_per_call_looser_than_stored_does_not_widen() -> None:
    """The other direction of the same rule: no code path can raise an
    operator's fleet cap - min(stored=1, per_call=100) stays 1."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_sub", max_pending=1)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=cast(
            "asyncpg.Pool", object()
        ),  # Why: only the None-check reads the pool on this path; the backend does the work.
        backend=backend,
        capacity_cache=ActorCapacityCache(backend),
    )
    ref = _uncapped("cap_sub")

    await enqueuer.enqueue(ref, _Payload(value=1), max_pending=100)
    with pytest.raises(MaxPendingExceededError):
        await enqueuer.enqueue(ref, _Payload(value=2), max_pending=100)


async def test_per_call_widens_past_literal_when_nothing_stored() -> None:
    """Historical behavior preserved: with no stored cap, an explicit
    per-call argument may loosen the actor's own literal - actor code
    owns its declaration; only the operator cap is a hard ceiling."""
    backend = _make_backend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=cast("asyncpg.Pool", object()),  # Why: see above.
        backend=backend,
    )
    ref = _literal_capped("cap_loosen", 1)

    await enqueuer.enqueue(ref, _Payload(value=1), max_pending=100)
    # Literal is 1 - pre-change resolution would raise here; the explicit
    # per-call widening wins because nothing is stored.
    await enqueuer.enqueue(ref, _Payload(value=2), max_pending=100)


async def test_per_call_without_stored_row_keeps_tighter_param() -> None:
    """No stored row: the explicit per-call param behaves exactly as before."""
    backend = _make_backend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=cast("asyncpg.Pool", object()),  # Why: see above.
        backend=backend,
    )
    ref = _uncapped("cap_sub_param")

    await enqueuer.enqueue(ref, _Payload(value=1), max_pending=1)
    with pytest.raises(MaxPendingExceededError):
        await enqueuer.enqueue(ref, _Payload(value=2), max_pending=1)


# ── Construction guards ────────────────────────────────────────────────


async def test_first_use_rejects_backend_without_get_actor_max_pending() -> None:
    """Contract drift fails fast at first use, not silently.

    A backend built before ``get_actor_max_pending`` existed would
    otherwise hit AttributeError inside the fail-open handler on every
    refresh and silently enforce code literals forever - the exact
    silent drift the protocol version exists to prevent. Construction
    stays cheap and harmless for partial doubles; the first capacity
    resolution raises.
    """

    class _LegacyBackend:
        pass

    cache = ActorCapacityCache(cast("Backend", _LegacyBackend()))
    with pytest.raises(TypeError, match="get_actor_max_pending"):
        await cache.effective_max_pending("any_actor", None)


async def test_stored_mode_fails_fast_on_backend_without_get_actor_snapshots() -> None:
    """Stored actor defaults require the folded snapshot read: a capability-less
    v3 double fails fast with TypeError at first use instead of silently
    falling back to declaration literals."""

    class _LegacyBackend:
        async def get_actor_max_pending(self) -> dict[str, int | None]:
            return {}

    cache = ActorCapacityCache(cast("Backend", _LegacyBackend()), actor_defaults="stored")
    with pytest.raises(TypeError, match="get_actor_snapshots") as exc_info:
        await cache.effective_max_pending("any_actor", None)
    message = str(exc_info.value)
    assert 'actor_defaults="stored"' in message
    assert "_LegacyBackend" in message

    peek_cache = ActorCapacityCache(cast("Backend", _LegacyBackend()), actor_defaults="stored")
    with pytest.raises(TypeError, match="get_actor_snapshots"):
        peek_cache.peek_actor_defaults("any_actor", literal_priority=0, literal_tags=())

    batch_calls = 0

    class _CountingLegacyBackend:
        async def get_actor_max_pending(self) -> dict[str, int | None]:
            nonlocal batch_calls
            batch_calls += 1
            return {}

    class _Spec:
        name = "any_actor"
        queue = "default"
        max_pending: int | None = None

    batch_cache = ActorCapacityCache(
        cast("Backend", _CountingLegacyBackend()), actor_defaults="stored"
    )
    with pytest.raises(TypeError, match="get_actor_snapshots"):
        await batch_cache.resolve_batch_max_pending([_Spec()], effective={"any_actor": 5})
    assert batch_calls == 0


async def test_literal_mode_falls_back_to_legacy_v3_reads() -> None:
    """A capability-less v3 double under literal mode keeps working through
    ``get_actor_max_pending`` and the optional ``get_actor_queues``, and ignores
    stored actor defaults."""

    class _LegacyBackend:
        def __init__(self) -> None:
            self.max_pending_reads = 0
            self.queue_reads = 0

        async def get_actor_max_pending(self) -> dict[str, int | None]:
            self.max_pending_reads += 1
            return {"legacy_actor": 2}

        async def get_actor_queues(self) -> dict[str, str]:
            self.queue_reads += 1
            return {"legacy_actor": "email"}

    backend = _LegacyBackend()
    cache = ActorCapacityCache(cast("Backend", backend))
    assert cache.actor_defaults == "literal"
    assert await cache.effective_max_pending("legacy_actor", None) == 2
    assert cache.peek_actor_defaults("legacy_actor", literal_priority=9, literal_tags=("ref",)) == (
        9,
        ("ref",),
    )
    assert (backend.max_pending_reads, backend.queue_reads) == (1, 1)

    await cache.refresh()
    assert (backend.max_pending_reads, backend.queue_reads) == (1, 1)
    cache.invalidate()
    await cache.refresh()
    assert (backend.max_pending_reads, backend.queue_reads) == (2, 2)


@pytest.mark.parametrize(
    "payload",
    [["not", "a", "dict"], {"legacy_actor": "2"}, {"legacy_actor": -1}, {1: 2}],
    ids=["not-a-dict", "non-int-cap", "negative-cap", "non-string-actor"],
)
async def test_literal_mode_malformed_legacy_rows_fail_open(payload: object) -> None:
    """The v3 fallback validates its payload before caching it, just as the
    folded path does, and a malformed answer never becomes a success snapshot."""

    class _LegacyBackend:
        async def get_actor_max_pending(self) -> object:
            return payload

    cache = ActorCapacityCache(cast("Backend", _LegacyBackend()))

    assert await cache.effective_max_pending("legacy_actor", 11) == 11
    assert cache.snapshot_age() is None


async def test_literal_mode_malformed_legacy_queues_fail_open() -> None:
    """A malformed legacy queue mapping must not reach strict queue validation."""

    class _LegacyBackend:
        async def get_actor_max_pending(self) -> dict[str, int | None]:
            return {"legacy_actor": 2}

        async def get_actor_queues(self) -> object:
            return {"legacy_actor": "email", 7: 9}

    cache = ActorCapacityCache(cast("Backend", _LegacyBackend()), queues_strict=True)

    assert await cache.effective_max_pending("legacy_actor", None) == 2
    cache.maybe_warn_unserved_queue("ghost", actor="legacy_actor")
    assert cache.peek_queue_caps("email") is None


async def test_literal_mode_tolerates_backend_without_get_actor_queues() -> None:
    """The optional queue read absent from a v3 double leaves the note off and
    capacity resolution intact."""

    class _LegacyBackend:
        async def get_actor_max_pending(self) -> dict[str, int | None]:
            return {"legacy_actor": 4}

    cache = ActorCapacityCache(cast("Backend", _LegacyBackend()))
    assert await cache.effective_max_pending("legacy_actor", None) == 4
    assert cache.peek_queue_caps("email") is None


def test_constructor_rejects_non_positive_read_timeout() -> None:
    backend = _make_backend()
    with pytest.raises(ValueError, match="read_timeout"):
        ActorCapacityCache(backend, read_timeout=0.0)


# ── Staleness, invalidation, refresh ────────────────────────────────────


async def test_change_within_ttl_is_stale_then_invalidate_picks_it_up() -> None:
    """Bounded staleness: an operator change inside the TTL window is not
    visible until the snapshot refreshes; explicit invalidation forces it."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_tuned", max_pending=1)
    client = JobsClient(backend)  # default TTL: 5s - the test runs well within it
    ref = _uncapped("cap_tuned")

    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))

    # Operator raises the cap. The client must not see it yet (stale).
    backend.register_actor_config(actor="cap_tuned", max_pending=100)
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))

    # After invalidation the new cap applies.
    client.invalidate_actor_capacity_cache()
    await client.enqueue(ref, _Payload(value=2))


async def test_zero_ttl_refreshes_on_every_enqueue() -> None:
    """ttl=0 disables reuse: every enqueue sees the latest stored value."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_live", max_pending=1)
    client = JobsClient(backend, capacity_cache_ttl=0.0)
    ref = _uncapped("cap_live")

    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))

    backend.register_actor_config(actor="cap_live", max_pending=100)
    await client.enqueue(ref, _Payload(value=2))


async def test_positive_ttl_expires_naturally_then_refresh_picks_it_up() -> None:
    """A positive TTL bounds staleness: once the window elapses, the next
    read refreshes on its own - no explicit invalidation required.

    The within-TTL staleness test and the ttl=0 tests both survive the
    narrower mutation (a positive-TTL snapshot that never expires) -
    only a test that lets the window actually elapse catches it.
    """
    backend = _make_backend()
    backend.register_actor_config(actor="cap_aging", max_pending=1)
    client = JobsClient(backend, capacity_cache_ttl=0.05)
    ref = _uncapped("cap_aging")

    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))

    # Operator raises the cap; nobody invalidates. Once the TTL has
    # elapsed, the very next enqueue must see the new value.
    backend.register_actor_config(actor="cap_aging", max_pending=100)
    await asyncio.sleep(0.1)
    await client.enqueue(ref, _Payload(value=2))


async def test_refresh_failure_falls_back_to_literal_then_recovers() -> None:
    """A failed refresh must not break enqueue: fall back to the literal
    (or last-known snapshot), log, and retry no sooner than the TTL."""
    backend = _make_backend()
    real_impl = backend.get_actor_snapshots
    calls = 0

    async def flaky() -> dict[str, ActorSnapshot]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("simulated transient PG failure")
        return await real_impl()

    object.__setattr__(backend, "get_actor_snapshots", flaky)

    client = JobsClient(backend, capacity_cache_ttl=0.0)
    ref = _literal_capped("cap_flaky", 1)

    # First enqueue: refresh fails → literal (1) applies, enqueue succeeds.
    await client.enqueue(ref, _Payload(value=1))
    # Second enqueue (ttl=0 → refresh retried, succeeds, table empty):
    # literal 1 still applies and the queue is full → raises.
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))
    assert calls == 2


async def test_failed_refresh_retains_last_good_snapshot() -> None:
    """The module's fail-open contract is 'fall back to the last GOOD
    SNAPSHOT' - not to an empty table.

    Prime a good snapshot (stored cap 1), then make every refresh fail:
    the retained rows must keep enforcing the cap. A regression that
    reset ``_rows`` on failure would silently drop enforcement to the
    (uncapped) literal - and the previous suite could not see it because
    every failure test started from an empty table, where {} and
    'retained' look identical.
    """
    backend = _make_backend()
    backend.register_actor_config(actor="cap_retain", max_pending=1)
    client = JobsClient(backend, capacity_cache_ttl=0.0)  # refresh on every call
    ref = _uncapped("cap_retain")

    # Prime the snapshot: stored cap 1 is enforced.
    await client.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=2))

    async def always_fails() -> dict[str, ActorSnapshot]:
        raise OSError("down")

    object.__setattr__(backend, "get_actor_snapshots", always_fails)

    # Refresh now fails on every call: the retained snapshot (cap 1)
    # must still reject the overflow - not silently reset to uncapped.
    with pytest.raises(MaxPendingExceededError):
        await client.enqueue(ref, _Payload(value=3))


async def test_concurrent_enqueues_share_one_refresh() -> None:
    """Single-flight: N concurrent enqueues with a cold cache trigger
    exactly one backend read, not N.

    The backend double genuinely suspends (an asyncio.Event gate), so
    ``calls == 1`` holds because of the single-flight lock, not because
    the in-memory read happens to complete without yielding - deleting
    the lock makes every waiter start its own read and this fails.
    """
    backend = _make_backend()
    real_impl = backend.get_actor_snapshots
    calls = 0
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated() -> dict[str, ActorSnapshot]:
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()  # genuine suspension point
        return await real_impl()

    object.__setattr__(backend, "get_actor_snapshots", gated)

    client = JobsClient(backend)  # default TTL; cache cold at gather time
    ref = _uncapped("cap_single_flight")

    tasks = [asyncio.create_task(client.enqueue(ref, _Payload(value=i))) for i in range(10)]
    # Let the first task reach the gated read and the rest queue on the
    # single-flight lock before releasing the gate.
    await started.wait()
    await asyncio.sleep(0)
    release.set()
    await asyncio.gather(*tasks)
    assert calls == 1


async def test_invalidate_during_in_flight_refresh_discards_result() -> None:
    """Behavioral contract of ``invalidate()``: "the next read refreshes
    from the backend" - even when a read was already in flight.

    Scenario: a refresh reads cap=1 and the old actor defaults, but its
    response is delayed; while it is in flight the operator replaces all three
    values and invalidates the cache. When the delayed read completes it
    carries the PRE-change snapshot. If that result were allowed to re-stamp
    the cache, every caller would keep seeing the old values for another full
    TTL - the opposite of what the invalidation was for. Callers must see the
    replacements on the very next read.
    """
    backend = _make_backend()
    backend.register_actor_config(
        actor="cap_inv", max_pending=1, default_priority=1, actor_tags=("before",)
    )
    real_impl = backend.get_actor_snapshots
    started = asyncio.Event()
    release = asyncio.Event()

    async def delayed() -> dict[str, ActorSnapshot]:
        snapshot = await real_impl()  # reads cap=1 ...
        started.set()
        await release.wait()  # ... but the response lands later
        return snapshot

    object.__setattr__(backend, "get_actor_snapshots", delayed)

    cache = ActorCapacityCache(backend, actor_defaults="stored")  # default 5s TTL
    first = asyncio.create_task(cache.effective_max_pending("cap_inv", None))
    await started.wait()

    # Operator raises the cap and tells the cache to drop its snapshot.
    backend.register_actor_config(
        actor="cap_inv", max_pending=5, default_priority=5, actor_tags=("after",)
    )
    cache.invalidate()

    # The delayed pre-change read now completes.
    release.set()
    await first
    assert cache.peek_actor_defaults("cap_inv", literal_priority=9, literal_tags=("literal",)) == (
        9,
        ("literal",),
    )

    # The next caller must see the operator's new values, not the
    # pre-invalidation snapshot - inside the TTL window.
    assert await cache.effective_max_pending("cap_inv", None) == 5
    assert cache.peek_actor_defaults("cap_inv", literal_priority=9, literal_tags=("literal",)) == (
        5,
        ("after",),
    )


async def test_invalidate_during_legacy_queue_read_discards_capacity_rows() -> None:
    """The legacy fallback must not publish capacity rows before its queue read
    has passed the same invalidation epoch check."""

    class _LegacyBackend:
        def __init__(self) -> None:
            self.cap = 1
            self.queue_read_started = asyncio.Event()
            self.release_queue_read = asyncio.Event()

        async def get_actor_max_pending(self) -> dict[str, int | None]:
            return {"legacy_inv": self.cap}

        async def get_actor_queues(self) -> dict[str, str]:
            self.queue_read_started.set()
            await self.release_queue_read.wait()
            return {"legacy_inv": "default"}

    backend = _LegacyBackend()
    cache = ActorCapacityCache(cast("Backend", backend))
    first = asyncio.create_task(cache.effective_max_pending("legacy_inv", None))
    await backend.queue_read_started.wait()

    backend.cap = 5
    cache.invalidate()
    backend.release_queue_read.set()
    await first

    assert cache.snapshot_age() is None
    assert cache.peek_max_pending("legacy_inv", 9) == 9
    assert await cache.effective_max_pending("legacy_inv", None) == 5


async def test_refresh_read_timeout_fails_open_instead_of_hanging() -> None:
    """An exhausted/dead backend pool must not wedge enqueue behind the
    single-flight lock.

    Without the wait_for, a pool whose connections are all checked out
    blocks the refresh indefinitely *while holding the lock*, stacking
    up every other enqueue in the process. The timeout turns the hang
    into the module's documented fail-open, and the lock is released.
    """
    backend = _make_backend()
    never = asyncio.Event()

    async def hangs() -> dict[str, ActorSnapshot]:
        await never.wait()
        return {}

    object.__setattr__(backend, "get_actor_snapshots", hangs)

    cache = ActorCapacityCache(backend, read_timeout=0.05)
    start = time.monotonic()
    # Literal fallback applies and the call returns promptly.
    assert await cache.effective_max_pending("cap_timeout", 7) == 7
    # Derived bound: the read budget is read_timeout=50 ms; each call costs at
    # most one failed read + one literal fallback (a couple of loop turns).
    # 2.0 s = 40x the budget — co-tenancy slack for the loop turns, while
    # still pinning fail-open (the unbounded shape parked on the dead lock).
    assert time.monotonic() - start < 2.0
    # The lock was released: the next caller takes the same bounded
    # fail-open path (failure stamped → no retry within the TTL).
    assert await cache.effective_max_pending("cap_timeout", 7) == 7
    assert time.monotonic() - start < 2.0  # same 40x-budget arithmetic as above


async def test_refresh_failure_is_retried_no_more_often_than_ttl() -> None:
    """A sick backend must not turn every enqueue into a failing query:
    after a failure, further enqueues reuse the fallback until the TTL."""
    backend = _make_backend()
    calls = 0

    async def always_fails() -> dict[str, ActorSnapshot]:
        nonlocal calls
        calls += 1
        raise OSError("down")

    object.__setattr__(backend, "get_actor_snapshots", always_fails)

    client = JobsClient(backend)  # default TTL 5s
    ref = _uncapped("cap_backoff")

    for i in range(5):
        await client.enqueue(ref, _Payload(value=i))
    assert calls == 1


# ── Strict stored-queue resolution ─────────────────────────────────────


async def test_resolve_actor_queue_returns_stored_and_declared_fallback() -> None:
    """A stored row wins; an actor with no stored row falls back to its
    declared queue only because the latest queue snapshot succeeded."""
    backend = _make_backend()
    backend.register_actor_config(actor="resolve_stored", queue="email")
    client = JobsClient(backend)

    stored_ref = _queued("resolve_stored", "declared")
    assert await client.resolve_actor_queue(stored_ref) == "email"

    missing_ref = _queued("resolve_missing", "declared-missing")
    assert await client.resolve_actor_queue(missing_ref) == "declared-missing"


async def test_taskq_facade_resolves_actor_queue_through_its_client() -> None:
    """``TaskQ.resolve_actor_queue`` delegates to the open client's resolver."""
    from taskq.client._taskq import TaskQ

    backend = _make_backend()
    backend.register_actor_config(actor="resolve_facade", queue="stored_via_facade")
    tq = TaskQ.__new__(TaskQ)  # Why: facade-only wiring; no pool is opened or used.
    tq._client = JobsClient(backend)  # pyright: ignore[reportPrivateUsage]  # Why: inject the real JobsClient so the genuine facade path runs.

    assert await tq.resolve_actor_queue(_queued("resolve_facade", "declared")) == (
        "stored_via_facade"
    )


async def test_resolve_actor_queue_follows_move_queue_within_ttl() -> None:
    """The stored assignment is bounded by the cache TTL and converges after
    an explicit invalidation; a zero TTL refreshes on every resolve."""
    backend = _make_backend()
    backend.register_actor_config(actor="resolve_move", queue="old_queue")
    ref = _queued("resolve_move", "declared")
    client = JobsClient(backend)

    assert await client.resolve_actor_queue(ref) == "old_queue"
    backend.register_actor_config(actor="resolve_move", queue="new_queue")
    assert await client.resolve_actor_queue(ref) == "old_queue"
    client.invalidate_actor_capacity_cache()
    assert await client.resolve_actor_queue(ref) == "new_queue"

    backend.register_actor_config(actor="resolve_move", queue="third_queue")
    zero_ttl_client = JobsClient(backend, capacity_cache_ttl=0.0)
    assert await zero_ttl_client.resolve_actor_queue(ref) == "third_queue"


async def test_resolve_actor_queue_legacy_fallback_uses_get_actor_queues() -> None:
    """When the folded snapshot read is absent, the optional legacy queue
    read answers strict resolution inside the same single-flight refresh."""

    class _LegacyBackend:
        def __init__(self) -> None:
            self.max_reads = 0
            self.queue_reads = 0

        async def get_actor_max_pending(self) -> dict[str, int | None]:
            self.max_reads += 1
            return {}

        async def get_actor_queues(self) -> dict[str, str]:
            self.queue_reads += 1
            return {"legacy_resolve": "events"}

    backend = _LegacyBackend()
    client = JobsClient(cast("Backend", backend))

    assert await client.resolve_actor_queue(_queued("legacy_resolve", "declared")) == "events"
    assert await client.resolve_actor_queue(_queued("legacy_missing", "declared")) == "declared"
    assert (backend.max_reads, backend.queue_reads) == (1, 1)


async def test_resolve_actor_queue_legacy_queue_read_survives_capacity_failure() -> None:
    """Queue resolution depends only on the queue capability: an absent or
    failing legacy capacity read must not hide a healthy get_actor_queues."""

    class _QueueOnlyBackend:
        async def get_actor_queues(self) -> dict[str, str]:
            return {"queue_only_actor": "events"}

    client = JobsClient(cast("Backend", _QueueOnlyBackend()))

    assert await client.resolve_actor_queue(_queued("queue_only_actor", "declared")) == "events"
    assert await client.resolve_actor_queue(_queued("missing_actor", "declared")) == "declared"


async def test_resolve_actor_queue_legacy_stale_failure_raises_with_cause() -> None:
    """A failed latest legacy queue read fails closed even after a good read."""
    failure = OSError("database unavailable")

    class _LegacyBackend:
        def __init__(self) -> None:
            self.queue_reads = 0

        async def get_actor_max_pending(self) -> dict[str, int | None]:
            return {}

        async def get_actor_queues(self) -> dict[str, str]:
            self.queue_reads += 1
            if self.queue_reads > 1:
                raise failure
            return {"legacy_stale": "events"}

    client = JobsClient(cast("Backend", _LegacyBackend()), capacity_cache_ttl=0.0)
    ref = _queued("legacy_stale", "declared")
    assert await client.resolve_actor_queue(ref) == "events"

    with pytest.raises(ActorQueueResolutionUnavailableError) as exc_info:
        await client.resolve_actor_queue(ref)
    assert exc_info.value.__cause__ is failure


async def test_resolve_actor_queue_cold_refresh_failure_raises_with_cause() -> None:
    """A cold queue refresh failure fails closed and preserves the cause."""
    failure = OSError("database unavailable")

    class _Unreadable(InMemoryBackend):
        async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
            raise failure

    client = JobsClient(_Unreadable(clock=FakeClock(_START)))

    with pytest.raises(ActorQueueResolutionUnavailableError, match="resolve_down") as exc_info:
        await client.resolve_actor_queue(_queued("resolve_down", "declared"))
    assert exc_info.value.__cause__ is failure


async def test_resolve_actor_queue_stale_failed_refresh_raises_while_enqueue_fails_open() -> None:
    """After a successful snapshot, a failed latest refresh raises the strict
    error even though capacity resolution keeps its fail-open contract."""
    backend = _make_backend()
    backend.register_actor_config(actor="resolve_stale", queue="email")
    client = JobsClient(backend, capacity_cache_ttl=0.0)
    ref = _queued("resolve_stale", "declared")

    assert await client.resolve_actor_queue(ref) == "email"
    failure = OSError("database unavailable")

    async def fails() -> dict[str, ActorSnapshot]:
        raise failure

    object.__setattr__(backend, "get_actor_snapshots", fails)

    with pytest.raises(ActorQueueResolutionUnavailableError) as exc_info:
        await client.resolve_actor_queue(ref)
    assert exc_info.value.__cause__ is failure

    handle = await client.enqueue(ref, _Payload(value=1))
    assert handle.row.actor == ref.name


async def test_resolve_actor_queue_capability_less_backend_raises() -> None:
    """A backend exposing neither get_actor_snapshots nor get_actor_queues
    cannot confirm a queue, so strict resolution fails closed."""

    class _CapabilityLessBackend:
        async def get_actor_max_pending(self) -> dict[str, int | None]:
            return {}

    client = JobsClient(cast("Backend", _CapabilityLessBackend()))

    with pytest.raises(
        ActorQueueResolutionUnavailableError, match="capability_less_actor"
    ) as exc_info:
        await client.resolve_actor_queue(_queued("capability_less_actor", "declared"))
    assert exc_info.value.__cause__ is None


async def test_resolve_actor_queue_is_independent_of_actor_defaults_mode() -> None:
    """``TASKQ_ACTOR_DEFAULTS=stored`` governs priority and tags only; queue
    resolution reads the same stored assignment as literal mode."""
    from tests._actor_defaults import stored_defaults_client

    backend = _make_backend()
    backend.register_actor_config(
        actor="resolve_stored_mode",
        queue="stored_queue",
        default_priority=5,
        actor_tags=("ci",),
    )
    client = stored_defaults_client(backend, FakeClock(_START))

    assert await client.resolve_actor_queue(_queued("resolve_stored_mode", "declared")) == (
        "stored_queue"
    )


# ── Batch path ──────────────────────────────────────────────────────────


async def test_enqueue_batch_honors_stored_limit() -> None:
    """The backend's per-actor admission uses the same resolution: stored 2
    with no literal → a single-actor batch of 3 is refused whole (every
    item belongs to the over-cap actor, so the partition admits nothing)
    and raises the typed batch refusal."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_batch", max_pending=2)
    client = JobsClient(backend)
    ref = _uncapped("cap_batch")

    items = [EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i in range(3)]
    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch(items)
    assert exc_info.value.admitted_count == 0


async def test_enqueue_batch_stored_null_uses_literal() -> None:
    """Batch path, cleared override: literal 2 still bounds the batch - the
    whole single-actor batch is refused with the typed batch error."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_batch_null")
    client = JobsClient(backend)
    ref = _literal_capped("cap_batch_null", 2)

    items = [EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i in range(3)]
    with pytest.raises(BatchMaxPendingExceededError):
        await client.enqueue_batch(items)


async def test_enqueue_batch_operator_raised_cap_above_literal() -> None:
    """Operator raises the cap ABOVE the literal: the batch must fit.

    The aggregated phase-2 check resolves the effective (stored) limit;
    the per-item check inside the backend must see the same resolved
    value - if the items carried the stale literal, the in-memory
    backend's per-item check would reject the batch the client just
    admitted (a divergence the PG batch INSERT does not have)."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_batch_raised", max_pending=10)
    client = JobsClient(backend)
    ref = _literal_capped("cap_batch_raised", 1)

    items = [EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i in range(5)]
    handle = await client.enqueue_batch(items)
    assert handle.size == 5


async def test_sub_enqueuer_batch_honors_stored_limit() -> None:
    """Sub-enqueued batches resolve the same way: the per-item args carry
    the effective (stored) limit, so the autonomous loop's per-item check
    rejects the overflow - surfaced as PartialBatchError with the
    MaxPendingExceededError inside (documented autonomous-path semantics)."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_sub_batch", max_pending=2)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=cast("asyncpg.Pool", object()),  # Why: see above.
        backend=backend,
    )
    ref = _uncapped("cap_sub_batch")

    items = [EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i in range(3)]
    with pytest.raises(PartialBatchError) as exc_info:
        await enqueuer.enqueue_batch(items)
    assert any(isinstance(exc, MaxPendingExceededError) for _, exc in exc_info.value.failed_items)


def _stored_count(backend: InMemoryBackend, actor_name: str) -> int:
    return sum(1 for row in backend._jobs.values() if row.actor == actor_name)


async def test_enqueue_batch_streaming_honors_stored_limit() -> None:
    """The streaming chunked arm resolves the same effective caps as
    ``enqueue_batch``: a stored override on a literal-less actor must
    refuse. An arm that builds its chunk args with no resolved
    caps, so the actor carried ``max_pending=None`` and was invisible to
    the backend's cap groups - the override was silently unenforced while
    the docs claimed partition parity with ``enqueue_batch``.

    Chunking is deliberate: the capped actor first appears in chunk 2,
    pinning that resolution happens per NEW actor across chunks, and that
    the committed prefix counts toward the stream-global refusal."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_stream_capped", max_pending=1)
    client = JobsClient(backend)
    capped = _uncapped("cap_stream_capped")
    healthy = _uncapped("cap_stream_healthy")

    def _stream():
        yield EnqueueItem(actor_ref=healthy, payload=_Payload(value=0))
        yield EnqueueItem(actor_ref=healthy, payload=_Payload(value=1))
        yield EnqueueItem(actor_ref=capped, payload=_Payload(value=2))
        yield EnqueueItem(actor_ref=capped, payload=_Payload(value=3))

    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch_streaming(_stream(), chunk_size=2)

    err = exc_info.value
    # Stream-global indices into the caller's stream (chunk 2 = offset 2).
    assert err.refused_indices == {"cap_stream_capped": [2, 3]}
    # The committed prefix (chunk 1's two healthy items) plus this
    # chunk's admitted items (none - the only actor here is refused).
    assert err.admitted_count == 2
    assert _stored_count(backend, "cap_stream_healthy") == 2
    assert _stored_count(backend, "cap_stream_capped") == 0


async def test_enqueue_batch_streaming_atomic_honors_stored_limit() -> None:
    """The streaming ATOMIC arm (failure_policy, no connection) resolves
    the same effective caps and keeps its all-or-nothing contract: a
    stored override on a literal-less actor raises plain
    ``MaxPendingExceededError`` and the whole single transaction rolls
    back - nothing stored. Same arm gap as the chunked path: without
    resolution the override was invisible and the batch silently
    succeeded."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_stream_atomic", max_pending=2)
    client = JobsClient(backend)
    ref = _uncapped("cap_stream_atomic")

    items = [EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i in range(3)]
    with pytest.raises(MaxPendingExceededError) as exc_info:
        await client.enqueue_batch_streaming(items, failure_policy=AbortBatchAfter(3))

    assert exc_info.value.actor == "cap_stream_atomic"
    assert exc_info.value.max_pending == 2
    assert _stored_count(backend, "cap_stream_atomic") == 0


async def test_enqueue_batch_fast_honors_stored_limit() -> None:
    """The COPY arm resolves the same effective caps: a stored override on
    a literal-less actor refuses the whole single-actor batch. Same arm
    gap as the other two: no resolution, no carried cap, no enforcement
    - while the method's docstring claims partition parity with
    ``enqueue_batch``."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_fast", max_pending=2)
    client = JobsClient(backend)
    ref = _uncapped("cap_fast")

    items = [EnqueueItem(actor_ref=ref, payload=_Payload(value=i)) for i in range(3)]
    with pytest.raises(BatchMaxPendingExceededError) as exc_info:
        await client.enqueue_batch_fast(items)

    assert exc_info.value.admitted_count == 0
    assert exc_info.value.refused_indices == {"cap_fast": [0, 1, 2]}
    assert _stored_count(backend, "cap_fast") == 0


# ── Multi-process agreement ─────────────────────────────────────────────


async def test_two_clients_enforce_the_same_stored_limit() -> None:
    """Each process keeps its own snapshot, but both read the same table:
    a job enqueued through client A counts against client B's limit."""
    backend = _make_backend()
    backend.register_actor_config(actor="cap_fleet", max_pending=1)
    client_a = JobsClient(backend)
    client_b = JobsClient(backend)
    ref = _uncapped("cap_fleet")

    await client_a.enqueue(ref, _Payload(value=1))
    with pytest.raises(MaxPendingExceededError):
        await client_b.enqueue(ref, _Payload(value=2))


# ── Backend surface ─────────────────────────────────────────────────────


async def test_in_memory_get_actor_max_pending_mirrors_registered_meta() -> None:
    """The in-memory backend exposes its registered actor_config meta,
    including the row-exists-with-NULL case."""
    backend = _make_backend()
    backend.register_actor_config(actor="mp_a", max_pending=3)
    backend.register_actor_config(actor="mp_b")

    assert await backend.get_actor_max_pending() == {"mp_a": 3, "mp_b": None}


async def test_in_memory_get_actor_snapshots_includes_actor_defaults() -> None:
    """The folded snapshot carries queue, max_pending, default_priority and
    actor_tags, preserving authoritative ``0`` and ``()`` while NULL stays None."""
    backend = _make_backend()
    backend.register_actor_config(
        actor="snap_a",
        queue="priority",
        max_pending=3,
        default_priority=0,
        actor_tags=(),
    )
    backend.register_actor_config(actor="snap_b")

    assert await backend.get_actor_snapshots() == {
        "snap_a": ActorSnapshot(queue="priority", max_pending=3, default_priority=0, actor_tags=()),
        "snap_b": ActorSnapshot(
            queue="default", max_pending=None, default_priority=None, actor_tags=None
        ),
    }


async def test_register_actor_config_validates_actor_defaults() -> None:
    backend = _make_backend()
    with pytest.raises(ValueError, match="default_priority"):
        backend.register_actor_config(actor="bad_priority", default_priority=40_000)
    with pytest.raises(ValueError, match="actor_tags"):
        backend.register_actor_config(actor="bad_tags", actor_tags=["bad tag"])
    with pytest.raises(TypeError, match="actor_tags"):
        backend.register_actor_config(actor="bare_string", actor_tags=cast("Any", "ci"))
    assert await backend.get_actor_snapshots() == {}


@pytest.mark.parametrize("mode", ["literal", "stored"])
async def test_refresh_reads_folded_snapshots_once_per_ttl(mode: ActorDefaultsMode) -> None:
    """In either mode the primary path is ONE folded RPC per TTL: no legacy
    max_pending or queue read, and a warm read or same-TTL refresh performs none."""
    backend = _make_backend()
    backend.register_actor_config(
        actor="snap_once",
        queue="email",
        max_pending=2,
        default_priority=3,
        actor_tags=("ci",),
    )
    calls = {"snapshots": 0, "max_pending": 0, "queues": 0}
    original_snapshots = backend.get_actor_snapshots
    original_max_pending = backend.get_actor_max_pending
    original_queues = backend.get_actor_queues

    async def counting_snapshots() -> dict[str, ActorSnapshot]:
        calls["snapshots"] += 1
        return await original_snapshots()

    async def counting_max_pending() -> dict[str, int | None]:
        calls["max_pending"] += 1
        return await original_max_pending()

    async def counting_queues() -> dict[str, str]:
        calls["queues"] += 1
        return await original_queues()

    object.__setattr__(backend, "get_actor_snapshots", counting_snapshots)
    object.__setattr__(backend, "get_actor_max_pending", counting_max_pending)
    object.__setattr__(backend, "get_actor_queues", counting_queues)

    cache = ActorCapacityCache(backend, actor_defaults=mode)
    assert await cache.effective_max_pending("snap_once", None) == 2
    expected_defaults = (3, ("ci",)) if mode == "stored" else (9, ("ref",))
    assert (
        cache.peek_actor_defaults("snap_once", literal_priority=9, literal_tags=("ref",))
        == expected_defaults
    )
    assert calls == {"snapshots": 1, "max_pending": 0, "queues": 0}

    assert await cache.effective_max_pending("snap_once", None) == 2
    await cache.refresh()
    assert calls == {"snapshots": 1, "max_pending": 0, "queues": 0}

    cache.invalidate()
    await cache.refresh()
    assert calls == {"snapshots": 2, "max_pending": 0, "queues": 0}


async def test_peek_actor_defaults_literal_mode_ignores_stored_defaults() -> None:
    backend = _make_backend()
    backend.register_actor_config(actor="stored_actor", default_priority=0, actor_tags=())
    cache = ActorCapacityCache(backend, actor_defaults="literal")
    await cache.refresh()

    assert cache.peek_actor_defaults("stored_actor", literal_priority=7, literal_tags=("ref",)) == (
        7,
        ("ref",),
    )


async def test_peek_actor_defaults_prefers_stored_non_null_and_falls_back() -> None:
    backend = _make_backend()
    backend.register_actor_config(
        actor="zero_defaults",
        max_pending=1,
        default_priority=0,
        actor_tags=(),
    )
    backend.register_actor_config(
        actor="tagged_defaults", default_priority=5, actor_tags=("stored", "ci")
    )
    backend.register_actor_config(actor="priority_only", default_priority=2)
    backend.register_actor_config(actor="tags_only", actor_tags=("stored",))
    backend.register_actor_config(actor="null_defaults")
    cache = ActorCapacityCache(backend, actor_defaults="stored")

    # Cold cache falls back to the declaration.
    assert cache.peek_actor_defaults(
        "zero_defaults", literal_priority=9, literal_tags=("ref",)
    ) == (9, ("ref",))

    await cache.refresh()
    assert cache.peek_actor_defaults(
        "zero_defaults", literal_priority=9, literal_tags=("ref",)
    ) == (0, ())
    assert cache.peek_actor_defaults(
        "tagged_defaults", literal_priority=9, literal_tags=("ref",)
    ) == (5, ("stored", "ci"))
    assert cache.peek_actor_defaults(
        "priority_only", literal_priority=9, literal_tags=("ref",)
    ) == (2, ("ref",))
    assert cache.peek_actor_defaults("tags_only", literal_priority=9, literal_tags=("ref",)) == (
        9,
        ("stored",),
    )
    assert cache.peek_actor_defaults(
        "null_defaults", literal_priority=9, literal_tags=("ref",)
    ) == (9, ("ref",))
    assert cache.peek_actor_defaults(
        "missing_actor", literal_priority=9, literal_tags=("ref",)
    ) == (9, ("ref",))

    cache.invalidate()
    assert cache.peek_actor_defaults(
        "zero_defaults", literal_priority=9, literal_tags=("ref",)
    ) == (9, ("ref",))


async def test_malformed_snapshot_response_fails_open_without_poisoning_state() -> None:
    """A malformed folded snapshot fails open: last good data survives, a cold
    cache falls back to literals, and invalid entries never enter the cache."""
    backend = _make_backend()
    backend.register_actor_config(
        actor="malformed_actor", max_pending=2, default_priority=4, actor_tags=("stored",)
    )
    cache = ActorCapacityCache(backend, ttl=0.0, actor_defaults="stored")
    assert await cache.effective_max_pending("malformed_actor", None) == 2

    async def malformed_entry() -> object:
        return {"malformed_actor": "not a snapshot"}

    object.__setattr__(backend, "get_actor_snapshots", malformed_entry)
    assert await cache.effective_max_pending("malformed_actor", None) == 2
    assert cache.peek_actor_defaults(
        "malformed_actor", literal_priority=9, literal_tags=("ref",)
    ) == (4, ("stored",))

    cold = _make_backend()
    cold.register_actor_config(
        actor="malformed_actor", max_pending=2, default_priority=4, actor_tags=("stored",)
    )

    async def malformed_payload() -> object:
        return ["not", "a", "dict"]

    object.__setattr__(cold, "get_actor_snapshots", malformed_payload)
    cold_cache = ActorCapacityCache(cold, actor_defaults="stored")
    assert await cold_cache.effective_max_pending("malformed_actor", 11) == 11
    assert cold_cache.peek_actor_defaults(
        "malformed_actor", literal_priority=11, literal_tags=("literal",)
    ) == (11, ("literal",))


@pytest.mark.parametrize(
    "snapshot",
    [
        ActorSnapshot(queue=cast("Any", 7)),
        ActorSnapshot(queue="default", max_pending=cast("Any", "2")),
        ActorSnapshot(queue="default", default_priority=cast("Any", "4")),
        ActorSnapshot(queue="default", actor_tags=cast("Any", ["stored"])),
        ActorSnapshot(queue="default", actor_tags=cast("Any", ("stored", 7))),
        ActorSnapshot(queue="not a queue"),
        ActorSnapshot(queue="default", max_pending=-1),
        ActorSnapshot(queue="default", default_priority=40_000),
        ActorSnapshot(queue="default", actor_tags=("not a tag",)),
    ],
    ids=[
        "queue",
        "max-pending",
        "default-priority",
        "tag-container",
        "tag-element",
        "queue-domain",
        "negative-max-pending",
        "priority-domain",
        "tag-grammar",
    ],
)
async def test_malformed_snapshot_fields_fail_open_without_caching(
    snapshot: ActorSnapshot,
) -> None:
    """A field-level contract violation rejects the whole folded read rather
    than admitting a partial snapshot whose bad field breaks a later caller."""
    backend = _make_backend()

    async def malformed_fields() -> dict[str, ActorSnapshot]:
        return {"malformed_actor": snapshot}

    object.__setattr__(backend, "get_actor_snapshots", malformed_fields)
    cache = ActorCapacityCache(backend, actor_defaults="stored")

    assert await cache.effective_max_pending("malformed_actor", 11) == 11
    assert cache.snapshot_age() is None
    assert cache.peek_actor_defaults(
        "malformed_actor", literal_priority=11, literal_tags=("literal",)
    ) == (11, ("literal",))


async def test_validated_actor_snapshots_caches_deduplicated_tags() -> None:
    """When a custom backend returns duplicate tags in ``ActorSnapshot.actor_tags``,
    the cache stores the deduplicated tuple in first-occurrence order."""
    backend = _make_backend()

    async def duplicate_tags() -> dict[str, ActorSnapshot]:
        return {
            "dup_actor": ActorSnapshot(
                queue="default",
                default_priority=3,
                actor_tags=("billing", "urgent", "billing", "eu", "urgent"),
            )
        }

    object.__setattr__(backend, "get_actor_snapshots", duplicate_tags)
    cache = ActorCapacityCache(backend, actor_defaults="stored")

    await cache.effective_max_pending("dup_actor", None)
    assert cache.peek_actor_defaults(
        "dup_actor", literal_priority=0, literal_tags=("literal",)
    ) == (3, ("billing", "urgent", "eu"))


async def test_cancelling_refresh_propagates_and_leaves_no_snapshot() -> None:
    """Cancellation is control flow, not a transient backend failure: it must
    reach the caller, release single-flight, and leave the next read uncached."""
    backend = _make_backend()
    real_impl = backend.get_actor_snapshots
    started = asyncio.Event()
    never = asyncio.Event()

    async def hangs() -> dict[str, ActorSnapshot]:
        started.set()
        await never.wait()
        return {}

    object.__setattr__(backend, "get_actor_snapshots", hangs)
    cache = ActorCapacityCache(backend, actor_defaults="stored")
    refresh = asyncio.create_task(cache.refresh())
    await started.wait()

    refresh.cancel()
    with pytest.raises(asyncio.CancelledError):
        await refresh
    assert cache.snapshot_age() is None
    assert cache.peek_actor_defaults(
        "cancelled_refresh", literal_priority=7, literal_tags=("literal",)
    ) == (7, ("literal",))

    object.__setattr__(backend, "get_actor_snapshots", real_impl)
    assert await cache.effective_max_pending("cancelled_refresh", 7) == 7


# ── Constructor validation ──────────────────────────────────────────────


def test_read_timeout_inf_rejected() -> None:
    """inf passes `> 0` but asyncio.wait_for(timeout=inf) doesn't bound
    the wait - the exact indefinite lock-held hang the timeout was added
    to prevent.  Same isfinite guard as result_ttl validation."""
    backend = _make_backend()
    with pytest.raises(ValueError, match="read_timeout"):
        ActorCapacityCache(backend, read_timeout=math.inf)


def test_read_timeout_nan_rejected() -> None:
    """NaN passes `> 0` (nan comparisons are always False, but nan > 0 is
    False so it *would* be caught by `<= 0`) - however it should still be
    rejected for the same reason as inf: a non-finite timeout provides no
    bound, and NaN in asyncio.wait_for is undefined behavior."""
    backend = _make_backend()
    with pytest.raises(ValueError, match="read_timeout"):
        ActorCapacityCache(backend, read_timeout=math.nan)


def test_constructor_rejects_unknown_actor_defaults_mode() -> None:
    backend = _make_backend()
    with pytest.raises(ValueError, match="actor_defaults"):
        ActorCapacityCache(backend, actor_defaults=cast("Any", "bogus"))
    assert ActorCapacityCache(backend, actor_defaults="stored").actor_defaults == "stored"
    assert ActorCapacityCache(backend).actor_defaults == "literal"

"""Partition cardinality budgets: isolated from every keyed budget.

The partition namespace is created by the admission path out of a
caller-controlled fairness key, one bucket per ``(round-robin queue, key)``
pair this worker has admitted. Two things follow, and this module pins both:

* its tracked entries and its pending reclaims are bounded by
  ``WorkerSettings.max_partition_reservations``: a bucket that is over budget
  is refused with a ``key_capacity`` denial (an operator action, not
  contention), and eviction records rows for reclamation until that record cap
  is reached, at which point the eviction is vetoed rather than orphaning rows;
* a noisy tenant population can neither evict nor refuse a user's declared
  keyed reservations, and keyed churn cannot refuse partitions, because the
  three keyed budgets are independent.
"""

from __future__ import annotations

import asyncio
import importlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import pytest
import structlog.testing

from taskq._ids import new_uuid
from taskq.constants import queue_partition_bucket_name, queue_partition_digest
from taskq.exceptions import ReservationUnavailable
from taskq.ratelimit.refs import QueuePartitionPolicy
from taskq.ratelimit.registry import (
    RateLimitRegistry,
    queue_concurrency_reservation_name,
    report_partition_denial,
)
from taskq.ratelimit.reservation import ConcurrencyReservation, SlotLease, SyncResult
from taskq.settings import WorkerSettings
from taskq.worker._consumer import (  # pyright: ignore[reportPrivateUsage]  # Why: verifies materialization TimeoutError classifies into the worker's dependency-failure family.
    _RATE_LIMIT_DEPENDENCY_EXCEPTIONS,
)

_LEASE = timedelta(seconds=30)


def _settings(**overrides: int) -> WorkerSettings:
    data = {"pg_dsn": "postgresql://budget-unused", "schema_name": "taskq"}
    data.update({key: str(value) for key, value in overrides.items()})
    return WorkerSettings.load_from_dict(data)


def _publish(registry: RateLimitRegistry, queue: str, budget: int) -> None:
    registry.set_queue_partition_policies(
        {queue: QueuePartitionPolicy(mode="round_robin", max_concurrent_per_key=budget)}
    )


def _install_partition(
    registry: RateLimitRegistry, queue: str, fairness_key: str, *, slots: int = 1
) -> str:
    """Register one materialized partition bucket without a database.

    The real materialization owns the same two dict writes; this test needs the
    state, not the reconcile, and no PG fixture should stand between a
    cardinality budget and its assertion.
    """
    name = queue_partition_bucket_name(queue, fairness_key)
    registry._install_partition_reservation(  # pyright: ignore[reportPrivateUsage]  # Why: the registration half of the materialization, asserted without a store.
        ConcurrencyReservation(name=name, slots=slots, lease=_LEASE, keyed=True)
    )
    return name


# ── the tracked-entry ceiling ─────────────────────────────────────────


async def test_the_partition_budget_refuses_a_new_partition_at_the_ceiling() -> None:
    """Two tracked partitions with a ceiling of two: the third NEW key is a
    guardrail denial, labelled ``key_capacity`` so a caller can tell it from a
    saturated bucket that clears when a holder releases."""
    queue = "bookings"
    registry = RateLimitRegistry()
    _install_partition(registry, queue, "tenant-a")
    _install_partition(registry, queue, "tenant-b")
    _publish(registry, queue, 1)
    ref = registry.partition_admission_ref(queue, "tenant-c", lease=_LEASE)
    assert ref is not None

    with pytest.raises(ReservationUnavailable) as denial:
        await registry.acquire_for_actor(
            rate_limits=[],
            reservations=[ref],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            settings=_settings(max_partition_reservations=2),
        )

    assert denial.value.reason == "key_capacity"
    assert denial.value.bucket_name == queue_partition_bucket_name(queue, "tenant-c")


async def test_a_tracked_partition_rebinds_when_the_worker_schema_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A matching budget and lease do not make another schema's slot table
    reusable: the registry re-reconciles and rebinds the partition first."""
    queue = "bookings"
    registry = RateLimitRegistry()
    name = _install_partition(registry, queue, "tenant-a")
    _publish(registry, queue, 1)
    ref = registry.partition_admission_ref(queue, "tenant-a", lease=_LEASE)
    assert ref is not None
    settings = WorkerSettings.load_from_dict(
        {"pg_dsn": "postgresql://schema-unused", "schema_name": "sibling"}
    )
    synced_schemas: list[str] = []
    registry_module = importlib.import_module("taskq.ratelimit.registry")

    async def sync_without_store(conn: Any, targets: list[Any], *, schema: str) -> SyncResult:
        synced_schemas.append(schema)
        return SyncResult(inserted=[], deleted=[], skipped_held=[])

    class Pool:
        @asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[object, None]:
            yield object()

    monkeypatch.setattr(registry_module, "sync_slots_with_conn", sync_without_store)
    resolved = await registry._materialize_partition_reservation(  # pyright: ignore[reportPrivateUsage]  # Why: the schema binding is this resolver's own contract.
        ref,
        settings=settings,
        pg_pool=Pool(),  # type: ignore[arg-type]  # Why: minimal pool-shaped checkout; the store call is doubled above.
    )

    assert resolved == name
    assert synced_schemas == ["sibling"]
    assert registry.get_reservation(name).schema == "sibling"


async def test_an_already_tracked_partition_is_never_refused_by_the_ceiling() -> None:
    """The ceiling bounds NEW keys: re-admitting a tenant this worker already
    tracks resolves to its registered bucket, with no store work at all."""
    queue = "bookings"
    registry = RateLimitRegistry()
    name = _install_partition(registry, queue, "tenant-a")
    _install_partition(registry, queue, "tenant-b")
    _publish(registry, queue, 1)
    ref = registry.partition_admission_ref(queue, "tenant-a", lease=_LEASE)
    assert ref is not None

    resolved = await registry._materialize_partition_reservation(  # pyright: ignore[reportPrivateUsage]  # Why: the steady-state answer is this method's own, asserted without a store.
        ref, settings=_settings(max_partition_reservations=2), pg_pool=None
    )

    assert resolved == name


# ── the pending-reclaim ceiling ───────────────────────────────────────


def test_eviction_is_vetoed_rather_than_orphaning_rows_at_the_record_cap() -> None:
    """At its record cap the pending set vetoes the eviction: the bucket stays
    registered and is re-scanned, so no rows are orphaned by an eviction that
    could not be recorded."""
    queue = "bookings"
    registry = RateLimitRegistry()
    first = _install_partition(registry, queue, "tenant-a")
    second = _install_partition(registry, queue, "tenant-b")

    evicted = registry.evict_idle_partition_reservations(
        idle_for=timedelta(0), max_pending_reclaims=1
    )

    assert evicted == 1
    assert registry.has_pending_reservation_reclaims
    assert registry.has_reservation(second), "the vetoed bucket must stay registered"
    assert not registry.has_reservation(first)


def test_eviction_records_a_tracked_bucket_for_reclamation_and_drops_its_state() -> None:
    queue = "bookings"
    registry = RateLimitRegistry()
    name = _install_partition(registry, queue, "tenant-a")

    assert registry.has_partition_reservations
    assert (
        registry.evict_idle_partition_reservations(idle_for=timedelta(0), max_pending_reclaims=10)
        == 1
    )

    assert not registry.has_partition_reservations
    assert not registry.has_reservation(name)
    assert registry.has_pending_reservation_reclaims


# ── independence from the keyed budgets ───────────────────────────────


def test_a_full_partition_budget_does_not_touch_keyed_reservations() -> None:
    """Two partitions at the partition ceiling, and a keyed reservation is still
    registered and never evicted by partition churn: the two budgets count
    different structures."""
    queue = "bookings"
    registry = RateLimitRegistry()
    _install_partition(registry, queue, "tenant-a")
    _install_partition(registry, queue, "tenant-b")
    keyed = ConcurrencyReservation(name="geocode-session:s1", slots=1, lease=_LEASE)
    registry.register(keyed)
    registry._keyed_reservation_last_used[keyed.name] = 0.0  # pyright: ignore[reportPrivateUsage]  # Why: the recency stamp the keyed lifecycle owns; the point is that partition churn leaves it alone.

    registry.evict_idle_partition_reservations(idle_for=timedelta(0), max_pending_reclaims=10)

    assert registry.has_reservation(keyed.name), (
        "partition eviction reached into the keyed lifecycle"
    )


def test_partition_policies_are_replaced_never_merged() -> None:
    """A cleared budget leaves the live view in the same refresh pass, so the
    very next dispatch stops building a partition term for that queue."""
    registry = RateLimitRegistry()
    _publish(registry, "bookings", 2)
    assert registry.partition_admission_ref("bookings", "t", lease=_LEASE) is not None

    registry.set_queue_partition_policies(
        {"bookings": QueuePartitionPolicy(mode="strict_fifo", max_concurrent_per_key=None)}
    )

    assert registry.partition_admission_ref("bookings", "t", lease=_LEASE) is None
    assert registry.queue_partition_policy("bookings") is not None


def test_clear_resets_every_partition_structure() -> None:
    queue = "bookings"
    registry = RateLimitRegistry()
    _install_partition(registry, queue, "tenant-a")
    _publish(registry, queue, 1)
    registry.evict_idle_partition_reservations(idle_for=timedelta(0), max_pending_reclaims=1)
    assert registry.has_pending_reservation_reclaims

    registry.clear()

    assert not registry.has_partition_reservations
    assert not registry.has_pending_reservation_reclaims
    assert registry.queue_partition_policy(queue) is None
    assert registry.partition_admission_ref(queue, "tenant-a", lease=_LEASE) is None


# ── the denial's telemetry ────────────────────────────────────────────


def test_a_partition_denial_logs_the_queue_digest_hint_and_reason_only() -> None:
    """The denial line is privacy-safe by construction: the queue, a truncated
    digest, the retry hint, and the reason - never the fairness key, never the
    full bucket name, and never the job's payload."""
    queue = "bookings"
    fairness_key = "customer-42-internal-tenant"
    name = queue_partition_bucket_name(queue, fairness_key)
    denial = ReservationUnavailable(name, timedelta(seconds=7), reason="concurrency")

    with structlog.testing.capture_logs() as captured:
        report_partition_denial(denial)

    (event,) = [e for e in captured if e.get("event") == "queue-partition-denied"]
    assert event["queue"] == queue
    assert event["partition_digest"] == queue_partition_digest(name)
    assert event["reason"] == "concurrency"
    assert event["retry_after_seconds"] == 7.0
    rendered = repr(event)
    assert fairness_key not in rendered
    assert name not in rendered


def test_a_denial_on_any_other_bucket_records_nothing() -> None:
    """A keyed reservation, a queue cap, or a static bucket is not a partition
    denial, and must not be counted or logged as one."""
    with structlog.testing.capture_logs() as captured:
        report_partition_denial(
            ReservationUnavailable(
                queue_concurrency_reservation_name("bookings"), timedelta(seconds=1)
            )
        )

    assert [e for e in captured if e.get("event") == "queue-partition-denied"] == []


# ── bounded pool checkouts and reconcile-stripe release ───────────────


def _same_stripe_keys(registry: RateLimitRegistry, queue: str) -> tuple[str, str]:
    """Return two distinct fairness keys that hash to the same reconcile stripe."""
    first_key = "tenant-stripe-0"
    first_lock = registry._partition_reconcile_lock(queue_partition_bucket_name(queue, first_key))  # pyright: ignore[reportPrivateUsage]  # Why: deterministic stripe collision without depending on PYTHONHASHSEED.
    for idx in range(1, 2048):
        candidate = f"tenant-stripe-{idx}"
        if (
            registry._partition_reconcile_lock(queue_partition_bucket_name(queue, candidate))  # pyright: ignore[reportPrivateUsage]
            is first_lock
        ):
            return first_key, candidate
    raise AssertionError("failed to find two keys sharing a reconcile lock stripe")


async def test_partition_materialization_bounds_pool_checkout_and_releases_stripe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exhausted pool during partition materialization must fail with a
    bounded ``TimeoutError`` (classified as a rate-limit dependency failure)
    and release its reconcile stripe so another tenant on the same stripe
    proceeds immediately."""
    queue = "bookings"
    registry = RateLimitRegistry()
    _publish(registry, queue, 2)
    key_a, key_b = _same_stripe_keys(registry, queue)
    bucket_a = queue_partition_bucket_name(queue, key_a)
    bucket_b = queue_partition_bucket_name(queue, key_b)
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": "postgresql://timeout-unused",
            "schema_name": "taskq",
            "dispatcher_command_timeout": "2.5",
        }
    )

    first_checkout_entered = asyncio.Event()
    release_first_timeout = asyncio.Event()
    observed_timeouts: list[float | None] = []
    registry_module = importlib.import_module("taskq.ratelimit.registry")

    class _ExhaustedOncePool:
        def __init__(self) -> None:
            self.calls = 0

        @asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[object, None]:
            self.calls += 1
            observed_timeouts.append(timeout)
            if self.calls == 1:
                first_checkout_entered.set()
                await release_first_timeout.wait()
                raise TimeoutError("pool exhausted")
            yield object()

    async def _sync_ok(conn: Any, targets: list[Any], *, schema: str) -> SyncResult:
        return SyncResult(inserted=[], deleted=[], skipped_held=[])

    async def _acquire_ok(
        self: ConcurrencyReservation,
        job_id: Any,
        worker_id: Any,
        pool: Any = None,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors ConcurrencyReservation.acquire signature.
    ) -> SlotLease:
        from datetime import UTC, datetime

        return SlotLease(0, datetime.now(UTC))

    monkeypatch.setattr(registry_module, "sync_slots_with_conn", _sync_ok)
    monkeypatch.setattr(ConcurrencyReservation, "acquire", _acquire_ok)

    pool = _ExhaustedOncePool()
    ref_a = registry.partition_admission_ref(queue, key_a, lease=_LEASE)
    ref_b = registry.partition_admission_ref(queue, key_b, lease=_LEASE)
    assert ref_a is not None and ref_b is not None

    task_a = asyncio.create_task(
        registry.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_a],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            pg_pool=pool,  # type: ignore[arg-type]  # Why: minimal pool double testing checkout timeout propagation.
            settings=settings,
        )
    )
    await asyncio.wait_for(first_checkout_entered.wait(), timeout=2.0)

    # A peer hashing to the same stripe queues on the lock while task_a waits
    # for its bounded checkout; releasing task_a with TimeoutError must unblock
    # task_b immediately.
    task_b = asyncio.create_task(
        registry.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_b],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            pg_pool=pool,  # type: ignore[arg-type]
            settings=settings,
        )
    )
    await asyncio.sleep(0)
    assert not task_b.done(), "peer on the same reconcile stripe must wait while task_a holds it"
    assert pool.calls == 1, (
        "peer on the same reconcile stripe must block on the stripe lock before "
        "entering pg_pool.acquire"
    )

    release_first_timeout.set()
    with pytest.raises(TimeoutError) as exc_info:
        await asyncio.wait_for(task_a, timeout=2.0)
    assert isinstance(exc_info.value, _RATE_LIMIT_DEPENDENCY_EXCEPTIONS)

    handles_b = await asyncio.wait_for(task_b, timeout=2.0)
    assert len(handles_b) == 1
    assert observed_timeouts == [2.5, 2.5], (
        "every partition materialization checkout must receive settings.dispatcher_command_timeout"
    )
    assert not registry.has_reservation(bucket_a)
    assert bucket_a not in registry._partition_reservation_last_used  # pyright: ignore[reportPrivateUsage]  # Why: aborted materialization must not leak its cardinality slot.
    assert registry.has_reservation(bucket_b)


async def test_partition_heal_bounds_pool_checkout_and_releases_stripe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An exhausted pool during partition bucket heal must fail with a bounded
    ``TimeoutError``, preserve the original ``ReservationUnavailable`` denial,
    and release its reconcile stripe so a peer on the same stripe proceeds."""
    queue = "bookings"
    registry = RateLimitRegistry()
    _publish(registry, queue, 2)
    key_a, key_b = _same_stripe_keys(registry, queue)
    bucket_a = _install_partition(registry, queue, key_a, slots=2)
    bucket_b = queue_partition_bucket_name(queue, key_b)
    settings = WorkerSettings.load_from_dict(
        {
            "pg_dsn": "postgresql://timeout-unused",
            "schema_name": "taskq",
            "dispatcher_command_timeout": "3.25",
        }
    )

    heal_checkout_entered = asyncio.Event()
    release_heal_timeout = asyncio.Event()
    probe_timeouts: list[float | None] = []
    pool_timeouts: list[float | None] = []
    registry_module = importlib.import_module("taskq.ratelimit.registry")

    class _ExhaustedHealPool:
        def __init__(self) -> None:
            self.calls = 0

        @asynccontextmanager
        async def acquire(
            self,
            *,
            timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg.Pool.acquire signature.
        ) -> AsyncGenerator[object, None]:
            self.calls += 1
            pool_timeouts.append(timeout)
            if self.calls == 1:
                heal_checkout_entered.set()
                await release_heal_timeout.wait()
                raise TimeoutError("pool exhausted on heal")
            yield object()

    async def _acquire_behavior(
        self: ConcurrencyReservation,
        job_id: Any,
        worker_id: Any,
        pool: Any = None,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors ConcurrencyReservation.acquire signature.
    ) -> SlotLease:
        from datetime import UTC, datetime

        if self.name == bucket_a:
            raise ReservationUnavailable(bucket_a, timedelta(seconds=1), source="reservation")
        return SlotLease(0, datetime.now(UTC))

    async def _probe_empty(
        self: ConcurrencyReservation,
        pool: Any,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors ConcurrencyReservation.slot_rows_exist signature.
    ) -> bool:
        probe_timeouts.append(timeout)
        return False

    async def _sync_ok(conn: Any, targets: list[Any], *, schema: str) -> SyncResult:
        return SyncResult(inserted=[], deleted=[], skipped_held=[])

    monkeypatch.setattr(ConcurrencyReservation, "acquire", _acquire_behavior)
    monkeypatch.setattr(ConcurrencyReservation, "slot_rows_exist", _probe_empty)
    monkeypatch.setattr(registry_module, "sync_slots_with_conn", _sync_ok)

    pool = _ExhaustedHealPool()
    ref_a = registry.partition_admission_ref(queue, key_a, lease=_LEASE)
    ref_b = registry.partition_admission_ref(queue, key_b, lease=_LEASE)
    assert ref_a is not None and ref_b is not None

    task_a = asyncio.create_task(
        registry.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_a],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            pg_pool=pool,  # type: ignore[arg-type]
            settings=settings,
        )
    )
    await asyncio.wait_for(heal_checkout_entered.wait(), timeout=2.0)

    task_b = asyncio.create_task(
        registry.acquire_for_actor(
            rate_limits=[],
            reservations=[ref_b],
            job_id=new_uuid(),
            worker_id=new_uuid(),
            pg_pool=pool,  # type: ignore[arg-type]
            settings=settings,
        )
    )
    await asyncio.sleep(0)
    assert not task_b.done(), "peer on the same reconcile stripe must wait while heal holds it"
    assert pool.calls == 1, (
        "peer on the same reconcile stripe must block on the stripe lock before "
        "entering pg_pool.acquire"
    )

    release_heal_timeout.set()
    with pytest.raises(ReservationUnavailable) as denial:
        await asyncio.wait_for(task_a, timeout=2.0)
    assert denial.value.bucket_name == bucket_a

    handles_b = await asyncio.wait_for(task_b, timeout=2.0)
    assert len(handles_b) == 1
    assert probe_timeouts == [3.25], (
        "zero-row probe must receive settings.dispatcher_command_timeout"
    )
    assert pool_timeouts == [3.25, 3.25], (
        "heal checkout and subsequent peer checkout must receive "
        "settings.dispatcher_command_timeout"
    )
    assert bucket_a not in registry._keyed_reservation_heal_attempted  # pyright: ignore[reportPrivateUsage]  # Why: a timed-out heal rolls its window stamp back so the next denial can retry.
    assert registry.has_reservation(bucket_b)

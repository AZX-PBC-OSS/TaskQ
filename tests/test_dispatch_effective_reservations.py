"""Unit tests for ``dispatch._effective_reservations`` (queue admission terms).

The helper prepends the fleet-wide admission terms for the queue a row was
claimed on, the queue-wide cap and the row's per-partition budget, when - and
only when - this worker's registry says they exist. The end-to-end acquire
behaviour through ``dispatch_one_job`` is pinned in
``tests/test_dispatch_one_job.py`` (queue-cap wiring section) and the
multi-worker enforcement in ``tests/test_queue_partition_admission_pg.py``;
these tests pin the helper's prepend/membership/no-copy semantics directly.
"""

from collections.abc import Sequence
from datetime import timedelta

from pydantic import BaseModel

from taskq.constants import queue_partition_bucket_name
from taskq.ratelimit.refs import (
    KeyedReservationRef,
    QueuePartitionPolicy,
    QueuePartitionReservationRef,
)
from taskq.ratelimit.registry import RateLimitRegistry, queue_concurrency_reservation_name
from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.worker.dispatch import (
    _effective_reservations,  # pyright: ignore[reportPrivateUsage]  # Why: unit-testing the documented prepend helper directly
)

_LEASE = timedelta(seconds=30)


class _TenantPayload(BaseModel):
    tenant: str


def _keyed_ref() -> KeyedReservationRef:
    return KeyedReservationRef.typed(
        _TenantPayload,
        base_name="tenants",
        key_fn=lambda payload: payload.tenant,
        slots=1,
        lease=timedelta(seconds=30),
    )


def _register_cap(rl: RateLimitRegistry, queue: str) -> str:
    cap_name = queue_concurrency_reservation_name(queue)
    rl.register_queue_cap_reservation(
        ConcurrencyReservation(name=cap_name, slots=2, lease=timedelta(minutes=5))
    )
    return cap_name


def _set_partition_budget(
    rl: RateLimitRegistry, queue: str, budget: int | None, *, mode: str = "round_robin"
) -> None:
    """Publish one queue's policy exactly as the config refresh does."""
    rl.set_queue_partition_policies(
        {queue: QueuePartitionPolicy(mode=mode, max_concurrent_per_key=budget)}
    )


def _partition_term(
    effective: Sequence[str | KeyedReservationRef | ConcurrencyReservation], index: int = 0
) -> QueuePartitionReservationRef:
    """The partition term at *index*, narrowed from the mixed admission list."""
    term = list(effective)[index]
    assert isinstance(term, QueuePartitionReservationRef)
    return term


def test_prepends_queue_cap_and_preserves_entries_in_order() -> None:
    """With the queue cap registered, its name is prepended; the mixed
    str / KeyedReservationRef / ConcurrencyReservation entries are preserved
    in declaration order - instances stay instances (normalization to names
    happens in acquire_for_actor, not here)."""
    rl = RateLimitRegistry()
    cap_name = _register_cap(rl, "default")

    keyed = _keyed_ref()
    instance = ConcurrencyReservation(name="own", slots=1, lease=timedelta(seconds=30))
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = [
        "static_name",
        keyed,
        instance,
    ]

    effective = _effective_reservations(declared, "default", None, rl, lease=_LEASE)

    assert len(effective) == 4
    assert effective[0] == cap_name
    assert effective[1] == "static_name"
    assert effective[2] is keyed
    assert effective[3] is instance


def test_no_cap_registered_returns_declared_unchanged() -> None:
    """No queue cap and no partition budget (the common case): the actor's own
    list is returned unchanged - same object, no per-job copy."""
    rl = RateLimitRegistry()
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = ["static_name"]

    assert _effective_reservations(declared, "default", None, rl, lease=_LEASE) is declared


def test_cap_registered_for_other_queue_only_returns_declared_unchanged() -> None:
    """A cap registered for a DIFFERENT queue does not leak into this one."""
    rl = RateLimitRegistry()
    _register_cap(rl, "other")
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = ["static_name"]

    assert _effective_reservations(declared, "default", None, rl, lease=_LEASE) is declared


def test_none_registry_returns_declared_unchanged() -> None:
    """rl_registry=None (rate limiting not wired): unchanged, no copy."""
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = ["static_name"]

    assert _effective_reservations(declared, "default", "tenant-a", None, lease=_LEASE) is declared


def test_partition_budget_prepends_a_partition_term_for_the_rows_key() -> None:
    """A queue carrying a per-partition budget adds one partition term,
    ahead of the actor's own declarations and after the queue-wide cap."""
    rl = RateLimitRegistry()
    cap_name = _register_cap(rl, "default")
    _set_partition_budget(rl, "default", 2)
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = ["static_name"]

    effective = _effective_reservations(declared, "default", "tenant-a", rl, lease=_LEASE)

    assert next(iter(effective)) == cap_name
    partition_ref = _partition_term(effective, 1)
    assert partition_ref.queue == "default"
    assert partition_ref.normalized_fairness_key == "tenant-a"
    assert partition_ref.slots == 2
    assert partition_ref.lease == _LEASE
    assert list(effective)[2] == "static_name"


def test_partition_budget_without_a_queue_cap_prepends_only_the_partition_term() -> None:
    """The two internal terms are independent: a partition-only capped queue
    still admits through its partition term."""
    rl = RateLimitRegistry()
    _set_partition_budget(rl, "default", 3)
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = ["static_name"]

    effective = _effective_reservations(declared, "default", None, rl, lease=_LEASE)

    assert len(effective) == 2
    assert _partition_term(effective).slots == 3
    assert list(effective)[1] == "static_name"


def test_partition_term_folds_a_missing_fairness_key_onto_the_null_partition() -> None:
    """An unkeyed row is its own partition, and the term carries the
    normalized identity rather than the raw key."""
    rl = RateLimitRegistry()
    _set_partition_budget(rl, "default", 1)

    effective = _effective_reservations(["own"], "default", None, rl, lease=_LEASE)

    term = _partition_term(effective)
    assert term.normalized_fairness_key == "__null__"
    assert queue_partition_bucket_name("default", term.normalized_fairness_key).startswith(
        "taskq:global:partition:default:"
    )


def test_partition_budget_is_enforced_whatever_mode_the_policy_reports() -> None:
    """The stored budget is the admission term, not the mode: a row the schema
    guarantees cannot exist (a ``strict_fifo`` queue with a cap) still enforces
    the cap rather than silently admitting uncapped. Failing closed on the
    budget is the only safe direction."""
    rl = RateLimitRegistry()
    _set_partition_budget(rl, "default", 2, mode="strict_fifo")
    declared: list[str | KeyedReservationRef | ConcurrencyReservation] = ["own"]

    effective = _effective_reservations(declared, "default", "tenant-a", rl, lease=_LEASE)

    assert _partition_term(effective).slots == 2
    assert list(effective)[1] == "own"

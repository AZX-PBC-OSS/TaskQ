"""Per-queue worker capacity budgets, pure-Python DRR scheduler, and wake signal.

Driver-free domain module (no asyncpg/redis imports) shared across settings
validation, CLI/workgroup parsing, both backends' budgeted dispatch paths,
and the worker producer loop.

Capacity model
--------------
For a worker with ``max_concurrency = C`` subscribed to unique queues ``Q``:

* ``R = sum(reserved.values()) <= C`` slots are reserved for their configured
  queues and are **non-borrowable**: idle reserved slots are never lent to
  peer queues.
* ``E = C - R`` slots form the shared elastic pool, distributed across active
  queues by weighted Deficit Round Robin (DRR) using integer weights ``W_q >= 1``
  (omitted subscribed queues default to weight ``1``).
* When ``E == 0``, every subscribed queue must declare a reservation and
  explicit weights are rejected as inert.
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal, cast

from taskq._json import loads_strict_json_object
from taskq.obs import record_worker_queue_claims

__all__ = [
    "BudgetedDispatchState",
    "BudgetedPassStage",
    "Pass1Plan",
    "QueueCapacityBudgets",
    "QueueCapacityPolicy",
    "QueueCapacityValidationError",
    "QueueWakeSignal",
    "allocate_drr",
    "execute_budgeted_round",
    "parse_queue_int_mapping",
    "plan_pass1",
    "validate_queue_int_mapping",
    "validate_subscribed_queue_names",
]

type BudgetedPassStage = Literal["pass1", "pass2"]
"""Which pass of a budgeted worker dispatch round a claim belongs to."""


class QueueCapacityValidationError(ValueError):
    """Configuration error for subscribed queues and their capacity budgets.

    Subclasses :class:`ValueError` so callers catching ``ValueError`` (CLI,
    workgroup loader, unit tests) handle it uniformly, while carrying
    ``field_name`` so ``WorkerSettings.post_load`` can attach the exact
    offending field to ``dotenvmodel.ValidationError``.
    """

    def __init__(self, message: str, *, field_name: str = "queue_concurrency_reserved") -> None:
        self.field_name = field_name
        super().__init__(message)


def _validate_queue_name_charset(name: str) -> None:
    from taskq.backend._protocol import (
        _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: single canonical queue-name validator; lazy import keeps this module cycle-free when _protocol imports our carriers.
    )

    _validate_queue_name(name)


def _check_queue_name(name: str, *, where: str, field_name: str) -> None:
    try:
        _validate_queue_name_charset(name)
    except ValueError as exc:
        raise QueueCapacityValidationError(f"{where}: {exc}", field_name=field_name) from exc


def validate_subscribed_queue_names(
    queues: Sequence[object], *, field_name: str = "queues"
) -> list[str]:
    """Validate a subscribed queue list against the one shared policy.

    Every list entry must be a string satisfying the canonical queue-name
    charset, and the list must not repeat a queue. Settings load, workgroup
    config, and the capacity-policy builder all call this helper, so their
    charset and duplicate-queue acceptance cannot drift. Returns a fresh
    ``list[str]`` in the caller's original order.
    """
    validated: list[str] = []
    seen: set[str] = set()
    reported_duplicates: set[str] = set()
    duplicates: list[str] = []
    for idx, item in enumerate(queues):
        if type(item) is not str:
            raise QueueCapacityValidationError(
                f"{field_name}[{idx}] must be a string, got {item!r}",
                field_name=field_name,
            )
        try:
            _validate_queue_name_charset(item)
        except ValueError as exc:
            raise QueueCapacityValidationError(
                f"{field_name}[{idx}] must be a valid queue name (letters, "
                f"digits, '_', '.', '-'; no ':'), got {item!r}",
                field_name=field_name,
            ) from exc
        if item in seen and item not in reported_duplicates:
            reported_duplicates.add(item)
            duplicates.append(item)
        seen.add(item)
        validated.append(item)
    if duplicates:
        raise QueueCapacityValidationError(
            "subscribed queues must be unique; duplicate queue(s): "
            f"{', '.join(repr(q) for q in duplicates)}. List each queue once.",
            field_name=field_name,
        )
    return validated


def validate_queue_int_mapping[K, V](
    raw: Mapping[K, V],
    *,
    field_name: str,
) -> dict[str, int]:
    """Validate a queue-name -> positive-integer mapping and return a fresh copy.

    Rejects non-string keys, invalid queue names, booleans (``bool`` subclasses
    ``int`` in Python), non-integers, and values ``< 1``.
    """
    result: dict[str, int] = {}
    for key, value in raw.items():
        if not isinstance(key, str):
            raise QueueCapacityValidationError(
                f"{field_name} keys must be queue-name strings, got {key!r} ({type(key).__name__})",
                field_name=field_name,
            )
        _check_queue_name(key, where=f"{field_name}[{key!r}]", field_name=field_name)
        if isinstance(value, bool) or not isinstance(value, int):
            raise QueueCapacityValidationError(
                f"{field_name}[{key!r}] must be a positive integer (>= 1), "
                f"got {value!r} ({type(value).__name__})",
                field_name=field_name,
            )
        if value < 1:
            raise QueueCapacityValidationError(
                f"{field_name}[{key!r}] must be >= 1, got {value}",
                field_name=field_name,
            )
        result[key] = value
    return result


def parse_queue_int_mapping(
    raw: object,
    *,
    field_name: str,
) -> dict[str, int]:
    """Parse and validate a queue-name -> positive-integer mapping from JSON or dict.

    Accepts a JSON object string (rejecting duplicate keys and non-standard
    constants via :func:`taskq._json.loads_strict_json_object`) or a Python
    :class:`~collections.abc.Mapping`.
    """
    if isinstance(raw, str):
        try:
            decoded = loads_strict_json_object(raw, what=field_name)
        except ValueError as exc:
            raise QueueCapacityValidationError(str(exc), field_name=field_name) from exc
        return validate_queue_int_mapping(decoded, field_name=field_name)
    if isinstance(raw, Mapping):
        return validate_queue_int_mapping(
            cast("Mapping[object, object]", raw), field_name=field_name
        )
    raise QueueCapacityValidationError(
        f"{field_name} must be a JSON object string or mapping, got {type(raw).__name__}",
        field_name=field_name,
    )


@dataclass(frozen=True, slots=True)
class QueueCapacityPolicy:
    """Validated per-queue reserved-slot and elastic-weight policy for one worker.

    Construct via :meth:`from_settings` or :meth:`from_values`, which return
    ``None`` when both ``queue_concurrency_reserved`` and
    ``queue_concurrency_weights`` are empty (budgeted dispatch disabled).
    """

    queues: tuple[str, ...]
    max_concurrency: int
    reserved: Mapping[str, int]
    weights: Mapping[str, int]
    effective_weights: Mapping[str, int]
    total_reserved: int
    elastic_slots: int

    @classmethod
    def from_values(
        cls,
        *,
        queues: Sequence[str],
        max_concurrency: int,
        reserved: Mapping[str, object],
        weights: Mapping[str, object],
    ) -> QueueCapacityPolicy | None:
        """Validate and resolve a capacity policy, or return ``None`` if disabled."""
        clean_reserved = validate_queue_int_mapping(
            reserved, field_name="queue_concurrency_reserved"
        )
        clean_weights = validate_queue_int_mapping(weights, field_name="queue_concurrency_weights")

        # Subscribed queue names are validated even when budgeted dispatch is
        # disabled: settings, workgroups, and direct policy callers share one
        # charset and uniqueness contract.
        queue_list = validate_subscribed_queue_names(queues, field_name="queues")
        if not clean_reserved and not clean_weights:
            return None

        if type(max_concurrency) is not int or max_concurrency < 1:
            raise QueueCapacityValidationError(
                f"max_concurrency must be a positive integer (>= 1), got {max_concurrency!r}",
                field_name="max_concurrency",
            )

        if not queue_list:
            raise QueueCapacityValidationError(
                "queue capacity budgets require at least one subscribed queue",
                field_name="queues",
            )

        seen = set(queue_list)

        unsubscribed_reserved = sorted(q for q in clean_reserved if q not in seen)
        if unsubscribed_reserved:
            raise QueueCapacityValidationError(
                f"queue_concurrency_reserved names unsubscribed queue(s): "
                f"{', '.join(repr(q) for q in unsubscribed_reserved)} "
                f"(subscribed queues: {queue_list})",
                field_name="queue_concurrency_reserved",
            )

        unsubscribed_weights = sorted(q for q in clean_weights if q not in seen)
        if unsubscribed_weights:
            raise QueueCapacityValidationError(
                f"queue_concurrency_weights names unsubscribed queue(s): "
                f"{', '.join(repr(q) for q in unsubscribed_weights)} "
                f"(subscribed queues: {queue_list})",
                field_name="queue_concurrency_weights",
            )

        total_reserved = sum(clean_reserved.values())
        if total_reserved > max_concurrency:
            raise QueueCapacityValidationError(
                f"sum(queue_concurrency_reserved.values()) ({total_reserved}) exceeds "
                f"max_concurrency ({max_concurrency})",
                field_name="queue_concurrency_reserved",
            )

        elastic_slots = max_concurrency - total_reserved
        if elastic_slots == 0:
            unreserved = [q for q in queue_list if q not in clean_reserved]
            if unreserved:
                raise QueueCapacityValidationError(
                    f"sum(queue_concurrency_reserved.values()) equals max_concurrency "
                    f"({max_concurrency}), leaving 0 elastic slots; unreserved subscribed "
                    f"queue(s) {unreserved} would be permanently starved. Either reserve "
                    "slots for every subscribed queue or leave elastic capacity.",
                    field_name="queue_concurrency_reserved",
                )
            if clean_weights:
                raise QueueCapacityValidationError(
                    f"queue_concurrency_weights is inert when sum(queue_concurrency_reserved) "
                    f"equals max_concurrency ({max_concurrency}) because elastic_slots == 0; "
                    "remove queue_concurrency_weights or lower reserved totals.",
                    field_name="queue_concurrency_weights",
                )

        resolved_reserved: dict[str, int] = {q: clean_reserved.get(q, 0) for q in queue_list}
        if elastic_slots > 0:
            resolved_weights: dict[str, int] = {q: clean_weights.get(q, 1) for q in queue_list}
            divisor = math.gcd(*resolved_weights.values())
            effective_weights: dict[str, int] = {
                q: w // divisor for q, w in resolved_weights.items()
            }
        else:
            resolved_weights = {}
            effective_weights = {}

        return cls(
            queues=tuple(queue_list),
            max_concurrency=max_concurrency,
            reserved=resolved_reserved,
            weights=resolved_weights,
            effective_weights=effective_weights,
            total_reserved=total_reserved,
            elastic_slots=elastic_slots,
        )

    @classmethod
    def from_settings(cls, settings: object) -> QueueCapacityPolicy | None:
        """Build a :class:`QueueCapacityPolicy` from a ``WorkerSettings``-like object."""
        raw_reserved = getattr(settings, "queue_concurrency_reserved", None)
        raw_weights = getattr(settings, "queue_concurrency_weights", None)
        reserved_map = (
            parse_queue_int_mapping(raw_reserved, field_name="queue_concurrency_reserved")
            if raw_reserved is not None
            else {}
        )
        weights_map = (
            parse_queue_int_mapping(raw_weights, field_name="queue_concurrency_weights")
            if raw_weights is not None
            else {}
        )
        if not reserved_map and not weights_map:
            return None
        queues: Sequence[str] = getattr(settings, "queues", ())
        max_concurrency: int = getattr(settings, "max_concurrency", 0)
        return cls.from_values(
            queues=queues,
            max_concurrency=max_concurrency,
            reserved=reserved_map,
            weights=weights_map,
        )


@dataclass(frozen=True, slots=True)
class QueueCapacityBudgets:
    """Per-round non-borrowable capacity snapshot derived from policy and occupancy."""

    policy: QueueCapacityPolicy
    phase_a: Mapping[str, int]
    elastic_used: int
    elastic_free: int
    total_occupancy: int

    @classmethod
    def from_occupancy(
        cls,
        policy: QueueCapacityPolicy,
        occupancy: Mapping[str, int],
    ) -> QueueCapacityBudgets:
        """Compute Phase-A reserved gaps and Phase-B elastic headroom from live occupancy.

        Occupancy counts every slot currently held on this worker (queued,
        claimed-intent, or active) keyed by claim-time routing queue. Idle
        reserved slots stay bound to their owning queue and never increase
        ``elastic_free``.
        """
        phase_a: dict[str, int] = {
            q: max(policy.reserved.get(q, 0) - occupancy.get(q, 0), 0) for q in policy.queues
        }
        elastic_used = sum(
            max(0, count - policy.reserved.get(q, 0)) for q, count in occupancy.items() if count > 0
        )
        total_occupancy = sum(count for count in occupancy.values() if count > 0)
        free_global = max(0, policy.max_concurrency - total_occupancy)
        elastic_free = min(free_global, max(0, policy.elastic_slots - elastic_used))
        return cls(
            policy=policy,
            phase_a=phase_a,
            elastic_used=elastic_used,
            elastic_free=elastic_free,
            total_occupancy=total_occupancy,
        )

    def max_claimable_for(self, queues: Sequence[str], *, capacity: int) -> int:
        """Upper bound on rows claimable across *queues* in this round."""
        free_total = min(capacity, max(0, self.policy.max_concurrency - self.total_occupancy))
        if free_total <= 0 or not queues:
            return 0
        reserved_for_set = sum(self.phase_a.get(q, 0) for q in queues)
        return min(free_total, reserved_for_set + self.elastic_free)


@dataclass(slots=True)
class BudgetedDispatchState:
    """Persistent per-producer DRR deficit, rotation cursor, and follow-up state."""

    deficit: dict[str, int] = field(default_factory=dict[str, int])
    cursor_idx: int = 0
    needs_followup: bool = False
    idle_probed_queues: set[str] = field(default_factory=set[str])

    def begin_round(
        self,
        policy: QueueCapacityPolicy,
        candidate_queues: Sequence[str] | None,
    ) -> list[str]:
        """Consume any pending follow-up flag and filter *candidate_queues* in policy order."""
        is_followup = self.needs_followup
        self.needs_followup = False
        if not is_followup:
            self.idle_probed_queues.clear()
        if candidate_queues is not None:
            cand_set = set(candidate_queues)
            return [q for q in policy.queues if q in cand_set]
        return list(policy.queues)

    def reset_queue(self, queue: str, policy_queues: tuple[str, ...]) -> None:
        """Zero *queue*'s deficit and advance the rotation cursor if it points at *queue*."""
        self.deficit[queue] = 0
        if policy_queues and policy_queues[self.cursor_idx % len(policy_queues)] == queue:
            self.cursor_idx = (self.cursor_idx + 1) % len(policy_queues)


@dataclass(frozen=True, slots=True)
class Pass1Plan:
    """Upfront Pass-1 allocation targets across active queues."""

    ordered_queues: tuple[str, ...]
    phase_a: Mapping[str, int]
    phase_b: Mapping[str, int]
    target: Mapping[str, int]


def allocate_drr(
    policy: QueueCapacityPolicy,
    state: BudgetedDispatchState,
    active_queues: Sequence[str],
    slots: int,
) -> dict[str, int]:
    """Distribute *slots* elastic slots across *active_queues* via exact integer DRR.

    Runs in ``O(|Q|)`` regardless of *slots* or weight magnitude: full weighted
    cycles are folded in one integer division, and the remainder ``< total_weight``
    is distributed in at most one pass over ``policy.queues`` starting from
    ``state.cursor_idx``. Each queue's persisted deficit is strictly bounded by
    ``policy.elastic_slots + policy.weights[q]``.
    """
    if slots <= 0 or not active_queues or policy.elastic_slots <= 0:
        return {}

    active_set = {q for q in active_queues if q in policy.effective_weights}
    if not active_set:
        return {}

    policy_queues = policy.queues
    n_all = len(policy_queues)
    active_ordered = [q for q in policy_queues if q in active_set]
    total_weight = sum(policy.effective_weights[q] for q in active_ordered)
    if total_weight <= 0:
        return {}

    alloc: dict[str, int] = dict.fromkeys(active_ordered, 0)
    remaining = slots

    if remaining >= total_weight:
        full_cycles = remaining // total_weight
        for q in active_ordered:
            alloc[q] += full_cycles * policy.effective_weights[q]
        remaining -= full_cycles * total_weight

    idx = state.cursor_idx % n_all
    while remaining > 0:
        # Advance to the next active queue in circular subscription order.
        while policy_queues[idx] not in active_set:
            idx = (idx + 1) % n_all

        q = policy_queues[idx]
        eff_w = policy.effective_weights[q]
        max_deficit = policy.elastic_slots + policy.weights[q]
        cur = min(max(state.deficit.get(q, 0), 0), max_deficit)
        if cur == 0:
            cur = min(eff_w, max_deficit)
        take = min(cur, remaining)
        alloc[q] += take
        cur -= take
        remaining -= take
        state.deficit[q] = cur

        if cur == 0:
            idx = (idx + 1) % n_all
            state.cursor_idx = idx
        else:
            state.cursor_idx = idx

    return {q: count for q, count in alloc.items() if count > 0}


def plan_pass1(
    policy: QueueCapacityPolicy,
    budgets: QueueCapacityBudgets,
    state: BudgetedDispatchState,
    active_queues: Sequence[str],
    *,
    capacity: int,
) -> Pass1Plan:
    """Compute the combined Pass-1 allocation vector ``phase_a + phase_b``."""
    free_total = min(capacity, max(0, policy.max_concurrency - budgets.total_occupancy))
    if free_total <= 0 or not active_queues:
        return Pass1Plan(ordered_queues=(), phase_a={}, phase_b={}, target={})

    policy_queues = policy.queues
    n_all = len(policy_queues)
    active_set = set(active_queues)
    start_idx = state.cursor_idx % n_all
    ordered = tuple(
        policy_queues[(start_idx + offset) % n_all]
        for offset in range(n_all)
        if policy_queues[(start_idx + offset) % n_all] in active_set
    )
    if not ordered:
        return Pass1Plan(ordered_queues=(), phase_a={}, phase_b={}, target={})

    raw_phase_a: dict[str, int] = {q: budgets.phase_a.get(q, 0) for q in ordered}
    sum_phase_a = sum(raw_phase_a.values())
    if sum_phase_a > free_total:
        # Rare conservative-occupancy overlap where raw reserved gaps exceed
        # free_total: cap Phase A round-robin from the current cursor so the
        # round never over-claims past free_total.
        phase_a: dict[str, int] = dict.fromkeys(ordered, 0)
        rem = free_total
        while rem > 0:
            progressed = False
            for q in ordered:
                if rem <= 0:
                    break
                if phase_a[q] < raw_phase_a[q]:
                    phase_a[q] += 1
                    rem -= 1
                    progressed = True
            if not progressed:
                break
        elastic_budget = 0
    else:
        phase_a = raw_phase_a
        elastic_budget = min(budgets.elastic_free, free_total - sum_phase_a)

    phase_b = allocate_drr(policy, state, ordered, elastic_budget) if elastic_budget > 0 else {}
    target: dict[str, int] = {q: phase_a[q] + phase_b.get(q, 0) for q in ordered}
    non_zero_ordered = tuple(q for q in ordered if target[q] > 0)
    return Pass1Plan(
        ordered_queues=non_zero_ordered,
        phase_a=phase_a,
        phase_b={q: phase_b.get(q, 0) for q in ordered},
        target=target,
    )


async def execute_budgeted_round[RowT](
    *,
    budgets: QueueCapacityBudgets,
    state: BudgetedDispatchState,
    claimable_queues: Sequence[str],
    capacity: int,
    claim_queue: Callable[[str, int, BudgetedPassStage], Awaitable[list[RowT]]],
) -> list[RowT]:
    """Run Pass-1 accounting, Pass-2 shortfall redistribution, and follow-up tracking.

    Driver-free round state machine shared by both the PostgreSQL and in-memory
    budgeted dispatch backends. Callers handle paused-queue resolution and
    connection/error staging, then supply ``claim_queue(queue, limit, pass_stage)``
    to execute each per-queue claim.
    """
    policy = budgets.policy
    if (
        capacity <= 0
        or not claimable_queues
        or budgets.max_claimable_for(claimable_queues, capacity=capacity) <= 0
    ):
        state.idle_probed_queues.clear()
        return []

    plan = plan_pass1(policy, budgets, state, claimable_queues, capacity=capacity)
    if not plan.ordered_queues:
        state.idle_probed_queues.clear()
        return []

    claimed_rows: list[RowT] = []
    unused_elastic = 0
    short_queues: set[str] = set()
    for q in plan.ordered_queues:
        target_q = plan.target[q]
        rows = await claim_queue(q, target_q, "pass1")
        claimed_rows.extend(rows)
        n = len(rows)
        claimed_reserved = min(n, plan.phase_a[q])
        claimed_elastic = n - claimed_reserved
        # Reserved shortfall (phase_a[q] - claimed_reserved) is never added to
        # unused_elastic (non-borrowable guarantee).
        unused_elastic += plan.phase_b[q] - claimed_elastic
        if claimed_reserved > 0:
            record_worker_queue_claims(q, tranche="reserved", count=claimed_reserved)
        if claimed_elastic > 0:
            record_worker_queue_claims(q, tranche="elastic", count=claimed_elastic)
        if n < target_q:
            state.reset_queue(q, policy.queues)
            short_queues.add(q)

    eligible_pass2 = [q for q in claimable_queues if q not in short_queues]
    remaining_capacity = capacity - len(claimed_rows)
    pass2_elastic = min(unused_elastic, remaining_capacity)
    if pass2_elastic > 0 and eligible_pass2 and policy.elastic_slots > 0:
        extra_targets = allocate_drr(policy, state, eligible_pass2, pass2_elastic)
        pass2_short: set[str] = set()
        pass2_unused = 0
        for q in eligible_pass2:
            extra_q = extra_targets.get(q, 0)
            if extra_q <= 0:
                continue
            rows = await claim_queue(q, extra_q, "pass2")
            claimed_rows.extend(rows)
            n = len(rows)
            if n > 0:
                record_worker_queue_claims(q, tranche="elastic", count=n)
            if n < extra_q:
                state.reset_queue(q, policy.queues)
                pass2_short.add(q)
                pass2_unused += extra_q - n
        if claimed_rows:
            state.idle_probed_queues.clear()
            if (
                pass2_unused > 0
                and (capacity - len(claimed_rows)) > 0
                and any(q not in pass2_short for q in eligible_pass2)
            ):
                state.needs_followup = True
        else:
            before_probed = len(state.idle_probed_queues)
            state.idle_probed_queues.update(short_queues)
            state.idle_probed_queues.update(pass2_short)
            if (
                len(state.idle_probed_queues) > before_probed
                and pass2_unused > 0
                and capacity > 0
                and any(q not in state.idle_probed_queues for q in eligible_pass2)
            ):
                state.needs_followup = True
            else:
                state.idle_probed_queues.clear()
    else:
        state.idle_probed_queues.clear()

    return claimed_rows


class QueueWakeSignal(asyncio.Event):
    """``asyncio.Event`` subclass recording which queue(s) woke the producer.

    Backward-compatible with plain ``asyncio.Event`` callers: ``set()`` marks
    ``wake_all=True`` (broadcast wake: empty NOTIFY payload from lock-expiry
    reclaim or admin retry, where an unpinned re-pended row follows the actor's
    current assignment while a durable override keeps its target, a
    rolling-deploy producer or trigger, a manual wake, reconnect backfill, or
    ``slot_freed_event``).
    ``notify_queue(queue)`` records a targeted queue payload without
    losing earlier queued payloads.
    :meth:`consume` atomically snapshots ``(wake_all, frozenset(queues))`` and
    clears both the payload buffer and the event flag in one non-awaiting step.
    """

    def __init__(self) -> None:
        super().__init__()
        self._queues: set[str] = set()
        self._wake_all: bool = False

    def notify_queue(self, queue: str) -> None:
        """Record a targeted wake for *queue* (or broadcast if *queue* is empty)."""
        if not queue:
            self._wake_all = True
            self._queues.clear()
        elif not self._wake_all:
            self._queues.add(queue)
        super().set()

    def set(self) -> None:
        """Record a broadcast wake across all subscribed queues."""
        self._wake_all = True
        self._queues.clear()
        super().set()

    def clear(self) -> None:
        """Clear both the wake flag and any buffered queue payloads."""
        self._wake_all = False
        self._queues.clear()
        super().clear()

    def consume(self) -> tuple[bool, frozenset[str]]:
        """Atomically snapshot ``(wake_all, queues)`` and clear the signal."""
        wake_all = self._wake_all
        queues = frozenset(self._queues)
        self._wake_all = False
        self._queues.clear()
        super().clear()
        return wake_all, queues

"""Unit and differential tests for the pure-Python DRR budgeted scheduler,
InMemoryBackend.dispatch_budgeted, and producer_loop budgeted wiring."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import JobRow
from taskq.exceptions import BudgetedDispatchError
from taskq.queue_capacity import (
    BudgetedDispatchState,
    QueueCapacityBudgets,
    QueueCapacityPolicy,
    QueueWakeSignal,
    allocate_drr,
    plan_pass1,
)
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args
from taskq.worker._watchdog import LoopLiveness
from taskq.worker.cancel import ActiveJobRegistry
from taskq.worker.deps import JobDmlWindow
from taskq.worker.run import producer_loop

_START = datetime(2026, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=60)


def _make_backend() -> InMemoryBackend:
    return InMemoryBackend(FakeClock(_START))


async def _seed_jobs(
    backend: InMemoryBackend,
    *,
    actor: str,
    queue: str,
    count: int,
) -> list[JobRow]:
    backend.register_actor_config(actor=actor, queue=queue)
    rows: list[JobRow] = []
    for i in range(count):
        rows.append(
            await backend.enqueue(
                make_enqueue_args(
                    actor=actor,
                    queue=queue,
                    payload={"i": i},
                    scheduled_at=_START,
                )
            )
        )
    return rows


# ── Pure DRR scheduler properties & differential checks ────────────────────


def test_drr_weighted_shares_converge_and_preserve_deficit_bounds() -> None:
    policy = QueueCapacityPolicy.from_values(
        queues=["high", "med", "low"],
        max_concurrency=6,
        reserved={},
        weights={"high": 5, "med": 2, "low": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    totals = {"high": 0, "med": 0, "low": 0}

    # 80 rounds * 3 slots = 240 slots -> exact 5:2:1 ratio = 150:60:30.
    for _ in range(80):
        alloc = allocate_drr(policy, state, policy.queues, 3)
        assert sum(alloc.values()) == 3
        for q, n in alloc.items():
            totals[q] += n
        for q in policy.queues:
            assert 0 <= state.deficit.get(q, 0) <= policy.elastic_slots + policy.weights[q]

    assert totals == {"high": 150, "med": 60, "low": 30}


def test_drr_unreduced_weights_smoothly_reduce_by_gcd() -> None:
    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b"],
        max_concurrency=4,
        reserved={},
        weights={"a": 30, "b": 10},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    # Every single round of 4 slots allocates exactly 3:1 (never clumping 30 in a row).
    for _ in range(10):
        alloc = allocate_drr(policy, state, policy.queues, 4)
        assert alloc == {"a": 3, "b": 1}


def test_drr_remainder_rotation_with_equal_weights() -> None:
    policy = QueueCapacityPolicy.from_values(
        queues=["q1", "q2", "q3"],
        max_concurrency=4,
        reserved={},
        weights={"q1": 1, "q2": 1, "q3": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    rounds = [allocate_drr(policy, state, policy.queues, 4) for _ in range(3)]
    assert rounds == [
        {"q1": 2, "q2": 1, "q3": 1},
        {"q1": 1, "q2": 2, "q3": 1},
        {"q1": 1, "q2": 1, "q3": 2},
    ]


def test_drr_starvation_freedom_and_randomized_deficit_bounds() -> None:
    rng = random.Random(20260401)  # noqa: S311  # Why: deterministic seeded PRNG for scheduler property test, not crypto.
    policy = QueueCapacityPolicy.from_values(
        queues=["q0", "q1", "q2", "q3"],
        max_concurrency=10,
        reserved={"q0": 2},
        weights={"q0": 4, "q1": 3, "q2": 2, "q3": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    received = dict.fromkeys(policy.queues, 0)

    for _ in range(200):
        # Random subset of active queues + random occupancy respecting non-borrowable math.
        occ = {q: rng.randint(0, 2) for q in policy.queues}
        budgets = QueueCapacityBudgets.from_occupancy(policy, occ)
        free_cap = max(0, policy.max_concurrency - sum(occ.values()))
        active = [q for q in policy.queues if rng.random() > 0.2] or list(policy.queues)
        plan = plan_pass1(policy, budgets, state, active, capacity=free_cap)

        assert sum(plan.target.values()) <= free_cap
        # Elastic allocation never exceeds elastic_free.
        assert sum(plan.phase_b.values()) <= budgets.elastic_free
        for q, n in plan.target.items():
            received[q] += n
        for q in policy.queues:
            assert 0 <= state.deficit.get(q, 0) <= policy.elastic_slots + policy.weights[q]

    # Every queue must receive work (starvation freedom).
    assert all(count > 0 for count in received.values())


# ── InMemoryBackend.dispatch_budgeted behavioral matrix ────────────────────


@pytest.mark.asyncio
async def test_non_borrowable_idle_reservations_never_lent_to_peers() -> None:
    backend = _make_backend()
    # Reserved queue 'critical' is EMPTY; unreserved 'bulk' has 20 pending jobs.
    backend.register_actor_config(actor="crit_actor", queue="critical")
    await _seed_jobs(backend, actor="bulk_actor", queue="bulk", count=20)

    policy = QueueCapacityPolicy.from_values(
        queues=["critical", "bulk"],
        max_concurrency=8,
        reserved={"critical": 3},
        weights={"critical": 1, "bulk": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    budgets = QueueCapacityBudgets.from_occupancy(policy, {})

    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=8,
        budgets=budgets,
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    # Only the 5 elastic slots may be used by 'bulk'; the 3 idle reserved slots
    # for 'critical' stay strictly non-borrowable.
    assert len(claimed) == 5
    assert all(r.queue == "bulk" for r in claimed)


@pytest.mark.asyncio
async def test_zero_elastic_slots_static_partitioning() -> None:
    backend = _make_backend()
    await _seed_jobs(backend, actor="a_actor", queue="a", count=10)
    await _seed_jobs(backend, actor="b_actor", queue="b", count=10)

    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b"],
        max_concurrency=5,
        reserved={"a": 2, "b": 3},
        weights={},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    budgets = QueueCapacityBudgets.from_occupancy(policy, {})

    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=5,
        budgets=budgets,
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    assert sum(1 for r in claimed if r.queue == "a") == 2
    assert sum(1 for r in claimed if r.queue == "b") == 3


@pytest.mark.asyncio
async def test_single_slot_worker_c1_weighted_rotation_and_pass2_shortfall() -> None:
    backend = _make_backend()
    await _seed_jobs(backend, actor="a_actor", queue="a", count=1)
    await _seed_jobs(backend, actor="b_actor", queue="b", count=3)

    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b"],
        max_concurrency=1,
        reserved={},
        weights={"a": 1, "b": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    worker_id = new_uuid()

    order: list[str] = []
    for _ in range(4):
        budgets = QueueCapacityBudgets.from_occupancy(policy, {})
        claimed = await backend.dispatch_budgeted(
            worker_id,
            capacity=1,
            budgets=budgets,
            state=state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        assert len(claimed) == 1
        order.append(claimed[0].queue)

    # Round 1: a (1), Round 2: b (1), Round 3: a empty -> Pass 2 redistributes to b!
    assert order == ["a", "b", "b", "b"]


@pytest.mark.asyncio
async def test_pause_resume_skips_paused_queue_and_redistributes_elastic() -> None:
    backend = _make_backend()
    await _seed_jobs(backend, actor="a_actor", queue="a", count=10)
    await _seed_jobs(backend, actor="b_actor", queue="b", count=10)
    await backend.set_queue_paused("a", True)

    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b"],
        max_concurrency=6,
        reserved={"a": 2},
        weights={"a": 1, "b": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    budgets = QueueCapacityBudgets.from_occupancy(policy, {})

    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=6,
        budgets=budgets,
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    # 'a' is paused (0 claimed, its 2 reserved slots remain non-borrowable);
    # 'b' receives all 4 elastic slots.
    assert len(claimed) == 4
    assert all(r.queue == "b" for r in claimed)

    # Resume 'a' -> now 'a' claims its 2 reserved slots even when 'b' holds 4 elastic.
    await backend.set_queue_paused("a", False)
    budgets_after = QueueCapacityBudgets.from_occupancy(policy, {"b": 4})
    resumed_claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=2,
        budgets=budgets_after,
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    assert len(resumed_claimed) == 2
    assert all(r.queue == "a" for r in resumed_claimed)


@pytest.mark.asyncio
async def test_two_pass_shortfall_redistribution_and_followup_flag() -> None:
    backend = _make_backend()
    # 3 queues, C=6, E=6, equal weights (1:1:1).
    # Pass 1 targets: a=2, b=2, c=2.
    # a has 0 rows (short by 2), b has 3 rows (fills Pass 1 with 2, has only 1 left),
    # c has 10 rows (fills Pass 1 with 2, has 8 left).
    # Pass 2 redistributes unused_elastic=2 -> extra targets: b=1, c=1 (or b=2 if cursor).
    # Construct a case where Pass 2 itself returns short while c still has backlog:
    # C=6, weights a=1, b=2, c=1. Pass 1: a=1, b=3, c=2 -> wait:
    # With a=0 rows, b=4 rows, c=10 rows and weights a=2, b=2, c=1, C=10:
    # Pass 1 targets: a=4, b=4, c=2 -> a claims 0 (unused=4), b claims 4, c claims 2.
    # Pass 2 distributes 4 across [b, c] (weights 2:1): b gets 3 (0 left -> short by 3!), c gets 1 (claims 1).
    # Pass 2 had unused=3, remaining_capacity=3, and c was NOT short -> state.needs_followup=True!
    backend.register_actor_config(actor="a_actor", queue="a")
    await _seed_jobs(backend, actor="b_actor", queue="b", count=4)
    await _seed_jobs(backend, actor="c_actor", queue="c", count=10)

    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b", "c"],
        max_concurrency=10,
        reserved={},
        weights={"a": 2, "b": 2, "c": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    budgets = QueueCapacityBudgets.from_occupancy(policy, {})

    # Use candidate_queues=["a", "b", "c"] to skip the prefilter and exercise
    # Pass 1 short on 'a' -> Pass 2 short on 'b' -> needs_followup for 'c'.
    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=10,
        budgets=budgets,
        state=state,
        candidate_queues=["a", "b", "c"],
        lock_lease=_LEASE,
    )
    assert sum(1 for r in claimed if r.queue == "b") == 4
    assert sum(1 for r in claimed if r.queue == "c") == 3
    assert state.needs_followup is True


# ── producer_loop wiring: unconfigured untouched, BudgetedDispatchError, cancellation ──


def _make_producer_deps(settings: WorkerSettings) -> Any:
    return SimpleNamespace(
        settings=settings,
        active_jobs=ActiveJobRegistry(),
        disowned_jobs=set(),
        liveness=LoopLiveness(),
        job_dml_window=JobDmlWindow(),
        producer_stop_event=asyncio.Event(),
    )


@pytest.mark.asyncio
async def test_producer_loop_unconfigured_worker_never_calls_dispatch_budgeted() -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "a,b",
            "TASKQ_MAX_CONCURRENCY": "4",
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_POLL_INTERVAL": "0.05",
        }
    )
    deps = _make_producer_deps(settings)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()

    calls: list[str] = []

    class _SpyBackend:
        async def dispatch_batch(
            self, worker_id: UUID, queues: list[str], limit: int, lock_lease: timedelta
        ) -> list[JobRow]:
            del worker_id, queues, limit, lock_lease
            calls.append("dispatch_batch")
            shutdown.set()
            return []

        async def dispatch_budgeted(self, *_args: Any, **_kwargs: Any) -> list[JobRow]:
            calls.append("dispatch_budgeted")
            raise AssertionError("unconfigured worker must never call dispatch_budgeted")

    await producer_loop(
        deps,
        local_queue,
        shutdown,
        stop,
        backend=_SpyBackend(),  # type: ignore[arg-type]
        worker_id=new_uuid(),
    )
    assert calls == ["dispatch_batch"]


@pytest.mark.asyncio
async def test_producer_loop_preserves_partial_claims_on_budgeted_dispatch_error() -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "a,b",
            "TASKQ_MAX_CONCURRENCY": "4",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"a": 2}',
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_POLL_INTERVAL": "0.02",
        }
    )
    deps = _make_producer_deps(settings)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()

    committed_row = JobRow(
        id=new_job_id(),
        actor="a_actor",
        queue="old_label",
        payload={},
        payload_schema_ver=1,
        status="running",
        priority=0,
        attempt=1,
        max_attempts=3,
        retry_kind="transient",
        created_at=_START,
        scheduled_at=_START,
        claim_epoch=1,
        claimed_routing_queue="a",
    )

    class _PartialFailBackend:
        def __init__(self) -> None:
            self.calls = 0

        async def dispatch_budgeted(
            self,
            worker_id: UUID,
            *,
            capacity: int,
            budgets: QueueCapacityBudgets,
            state: BudgetedDispatchState,
            candidate_queues: Sequence[str] | None,
            lock_lease: timedelta,
        ) -> list[JobRow]:
            del worker_id, capacity, budgets, state, candidate_queues, lock_lease
            self.calls += 1
            if self.calls == 1:
                raise BudgetedDispatchError(
                    [committed_row],
                    "b",
                    TimeoutError("transient timeout on queue b"),
                )
            shutdown.set()
            return []

    backend = _PartialFailBackend()
    await producer_loop(
        deps,
        local_queue,
        shutdown,
        stop,
        backend=backend,  # type: ignore[arg-type]
        worker_id=new_uuid(),
    )

    # Committed row from queue 'a' must be preserved in local_queue AND fenced in active_jobs
    # under its claim-time routing_queue ('a', never historical label 'old_label').
    assert local_queue.qsize() == 1
    queued_job = local_queue.get_nowait()
    assert queued_job.id == committed_row.id
    assert deps.active_jobs.occupancy_by_queue() == {"a": 1}


@pytest.mark.asyncio
async def test_producer_loop_budgeted_first_round_stop_runs_exit_handback(
    monkeypatch: Any,
) -> None:
    """Setting made_a_claim=True before awaiting dispatch_budgeted ensures a
    stop arriving during the very first round still drains local hand-back."""
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "a,b",
            "TASKQ_MAX_CONCURRENCY": "4",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"a": 2}',
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_POLL_INTERVAL": "0.05",
        }
    )
    deps = _make_producer_deps(settings)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()

    handback_calls: list[str] = []

    async def fake_handback(_deps: Any, _worker_id: UUID, *, call_site: str = "") -> int:
        handback_calls.append(call_site)
        return 0

    monkeypatch.setattr("taskq.worker.run.drain_local_queue_to_pending", fake_handback)

    class _StopDuringFirstRoundBackend:
        async def dispatch_budgeted(
            self,
            worker_id: UUID,
            *,
            capacity: int,
            budgets: QueueCapacityBudgets,
            state: BudgetedDispatchState,
            candidate_queues: Sequence[str] | None,
            lock_lease: timedelta,
        ) -> list[JobRow]:
            del worker_id, capacity, budgets, state, candidate_queues, lock_lease
            stop.set()
            return []

    await producer_loop(
        deps,
        local_queue,
        shutdown,
        stop,
        backend=_StopDuringFirstRoundBackend(),  # type: ignore[arg-type]
        worker_id=new_uuid(),
    )
    assert handback_calls == ["producer_exit"]


@pytest.mark.asyncio
async def test_producer_loop_forwards_targeted_wake_queues_to_dispatch_budgeted() -> None:
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "a,b,c",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"a": 2, "b": 1, "c": 1}',
            "TASKQ_NOTIFY_ENABLED": "true",
            "TASKQ_NOTIFY_POLL_INTERVAL": "5.0",
        }
    )
    deps = _make_producer_deps(settings)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()
    wake_signal = QueueWakeSignal()
    seen_candidates: list[list[str] | None] = []
    first_round_done = asyncio.Event()

    class _WakeRecordingBackend:
        @asynccontextmanager
        async def subscribe_wake(self, queues: Any = None) -> AsyncGenerator[QueueWakeSignal, None]:
            del queues
            yield wake_signal

        async def dispatch_budgeted(
            self,
            worker_id: UUID,
            *,
            capacity: int,
            budgets: QueueCapacityBudgets,
            state: BudgetedDispatchState,
            candidate_queues: Sequence[str] | None,
            lock_lease: timedelta,
        ) -> list[JobRow]:
            del worker_id, capacity, budgets, state, lock_lease
            seen_candidates.append(list(candidate_queues) if candidate_queues is not None else None)
            if len(seen_candidates) == 1:
                first_round_done.set()
            elif len(seen_candidates) == 2:
                shutdown.set()
            return []

    task = asyncio.create_task(
        producer_loop(
            deps,
            local_queue,
            shutdown,
            stop,
            backend=_WakeRecordingBackend(),  # type: ignore[arg-type]
            worker_id=new_uuid(),
        )
    )
    await first_round_done.wait()
    # Allow producer to enter wait, then fire targeted wake for 'b'.
    await asyncio.sleep(0.06)
    wake_signal.notify_queue("b")
    await asyncio.wait_for(task, timeout=2.0)

    # First round is full poll (None); second round is targeted wake (['b']).
    assert seen_candidates == [None, ["b"]]

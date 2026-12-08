"""Unit and differential tests for the pure-Python DRR budgeted scheduler,
InMemoryBackend.dispatch_budgeted, and producer_loop budgeted wiring."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal
from uuid import UUID

import pytest
import structlog

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import JobRow
from taskq.exceptions import BudgetedDispatchError
from taskq.obs import set_otel_enabled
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
from taskq.testing.otel import counter_data_points, setup_meter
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
async def test_single_slot_worker_weighted_rotation_and_pass2_shortfall() -> None:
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
    # C=10, weights a=2, b=2, c=1; queue 'a' is empty, 'b' has 4 jobs, 'c' has 10.
    # Pass 1 targets a=4, b=4, c=2: 'a' returns short by 4 (unused_elastic=4),
    # 'b' claims 4 (now empty), and 'c' claims 2 (8 remain).
    # Pass 2 distributes 4 across [b, c] (weights 2:1): 'b' targets 3 and returns
    # short by 3, 'c' claims 1, leaving unused elastic capacity and backlogged 'c' ->
    # state.needs_followup is set for an immediate follow-up round.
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

    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=10,
        budgets=budgets,
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    assert sum(1 for r in claimed if r.queue == "b") == 4
    assert sum(1 for r in claimed if r.queue == "c") == 3
    assert state.needs_followup is True


@pytest.mark.asyncio
async def test_in_memory_dispatch_budgeted_emits_reserved_and_elastic_claim_metrics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_otel_enabled(True)
    reader = setup_meter(monkeypatch)
    backend = _make_backend()
    await _seed_jobs(backend, actor="crit_actor", queue="critical", count=5)
    backend.register_actor_config(actor="short_actor", queue="short_q")
    await _seed_jobs(backend, actor="bulk_actor", queue="bulk", count=5)

    # C=6, R=2 (critical=2), E=4 split 1:1:1 across [critical, short_q, bulk].
    # Pass 1: critical targets 2 reserved + 2 elastic (claims 4), short_q targets
    # 1 elastic (claims 0, short by 1), bulk targets 1 elastic (claims 1).
    # Pass 2 redistributes the 1 unused elastic slot across [critical, bulk].
    policy = QueueCapacityPolicy.from_values(
        queues=["critical", "short_q", "bulk"],
        max_concurrency=6,
        reserved={"critical": 2},
        weights={"critical": 1, "short_q": 1, "bulk": 1},
    )
    assert policy is not None
    claimed = await backend.dispatch_budgeted(
        new_uuid(),
        capacity=6,
        budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
        state=BudgetedDispatchState(),
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    assert len(claimed) == 6

    points = {
        (str((p.attributes or {}).get("queue")), str((p.attributes or {}).get("tranche"))): int(
            p.value
        )
        for p in counter_data_points(reader, "taskq.worker.queue_claims")
    }
    assert points.get(("critical", "reserved")) == 2
    assert ("bulk", "reserved") not in points
    assert ("short_q", "reserved") not in points
    assert points.get(("critical", "elastic"), 0) + points.get(("bulk", "elastic"), 0) == 4
    assert points.get(("critical", "elastic"), 0) >= 2
    assert points.get(("bulk", "elastic"), 0) >= 1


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
    """Setting made_a_claim before awaiting dispatch_budgeted ensures a
    stop-in-progress exit during the first round still runs post-loop hand-back
    (while task cancellation unwinds and relies on lease-aged heartbeat
    reconciliation gated by job_dml_window)."""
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
    wait_entered = asyncio.Event()

    class _BarrierWakeSignal(QueueWakeSignal):
        async def wait(self) -> Literal[True]:
            wait_entered.set()
            return await super().wait()

    wake_signal = _BarrierWakeSignal()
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
    await asyncio.wait_for(first_round_done.wait(), timeout=2.0)
    await asyncio.wait_for(wait_entered.wait(), timeout=2.0)
    wake_signal.notify_queue("b")
    await asyncio.wait_for(task, timeout=2.0)

    # First round is full poll (None); second round is targeted wake (['b']).
    assert seen_candidates == [None, ["b"]]


@pytest.mark.asyncio
async def test_producer_loop_sizes_budgeted_claims_from_live_occupancy_through_in_memory_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real producer_loop -> QueueCapacityBudgets.from_occupancy -> InMemoryBackend.dispatch_budgeted.

    Preloads active_jobs so the shared elastic pool is already full ('bulk' holds
    all 3 elastic slots) while 'critical' still has 2 free reserved slots.
    producer_loop must claim strictly 2 'critical' jobs and 0 'bulk' jobs, and
    must never call dispatch_batch.
    """
    backend = _make_backend()
    await _seed_jobs(backend, actor="crit_actor", queue="critical", count=6)
    await _seed_jobs(backend, actor="bulk_actor", queue="bulk", count=6)

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "critical,bulk",
            "TASKQ_MAX_CONCURRENCY": "6",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"critical": 3}',
            "TASKQ_QUEUE_CONCURRENCY_WEIGHTS": '{"critical": 1, "bulk": 1}',
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_POLL_INTERVAL": "0.05",
        }
    )
    deps = _make_producer_deps(settings)
    # Preload live occupancy: 1 critical (leaving 2 reserved free) + 3 bulk (filling all 3 elastic slots).
    deps.active_jobs.mark_claimed(new_job_id(), claim_epoch=1, routing_queue="critical")
    for _ in range(3):
        deps.active_jobs.mark_claimed(new_job_id(), claim_epoch=1, routing_queue="bulk")

    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()

    async def _forbid_dispatch_batch(*_args: Any, **_kwargs: Any) -> list[JobRow]:
        raise AssertionError("budgeted producer_loop must bypass dispatch_batch")

    real_dispatch_budgeted = backend.dispatch_budgeted

    async def _one_round_dispatch_budgeted(*args: Any, **kwargs: Any) -> list[JobRow]:
        rows = await real_dispatch_budgeted(*args, **kwargs)
        shutdown.set()
        return rows

    monkeypatch.setattr(backend, "dispatch_batch", _forbid_dispatch_batch)
    monkeypatch.setattr(backend, "dispatch_budgeted", _one_round_dispatch_budgeted)

    await producer_loop(
        deps,
        local_queue,
        shutdown,
        stop,
        backend=backend,
        worker_id=new_uuid(),
    )

    claimed: list[JobRow] = []
    while not local_queue.empty():
        claimed.append(local_queue.get_nowait())
    assert len(claimed) == 2
    assert all(job.queue == "critical" for job in claimed)
    assert deps.active_jobs.occupancy_by_queue() == {"critical": 3, "bulk": 3}


@pytest.mark.asyncio
async def test_producer_loop_budgeted_partial_failure_after_stop_skips_enqueue_and_runs_single_handback(
    monkeypatch: pytest.MonkeyPatch,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """When producer_stop_event is set before a partial BudgetedDispatchError,
    already-committed rows are not enqueued locally, the skip count is logged,
    and producer_exit hand-back runs exactly once."""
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

    committed_rows = [
        JobRow(
            id=new_job_id(),
            actor="a_actor",
            queue="a",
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
        for _ in range(2)
    ]

    handback_calls: list[str] = []

    async def fake_handback(_deps: Any, _worker_id: UUID, *, call_site: str = "") -> int:
        handback_calls.append(call_site)
        return len(committed_rows)

    monkeypatch.setattr("taskq.worker.run.drain_local_queue_to_pending", fake_handback)

    class _StopThenPartialFailBackend:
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
            raise BudgetedDispatchError(
                committed_rows,
                "b",
                TimeoutError("transient timeout on queue b"),
            )

    await producer_loop(
        deps,
        local_queue,
        shutdown,
        stop,
        backend=_StopThenPartialFailBackend(),  # type: ignore[arg-type]
        worker_id=new_uuid(),
    )

    assert local_queue.qsize() == 0
    assert dict(deps.active_jobs.occupancy_by_queue()) == {}
    assert handback_calls == ["producer_exit"]
    skipped = [e for e in structlog_capture if e["event"] == "producer-post-stop-round-skipped"]
    assert len(skipped) == 1
    assert skipped[0]["rows_skipped"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("queues", "reserved"),
    [
        pytest.param("a,b", '{"a": 1}', id="two-queues-control"),
        pytest.param("a,b,c,d", '{"a": 1}', id="four-queues-one-elastic-slot"),
    ],
)
async def test_idle_budgeted_producer_terminates_followups_and_parks_on_poll_cadence(
    queues: str,
    reserved: str,
) -> None:
    """On drained queues with fewer elastic slots than eligible queues,
    consecutive zero-claim follow-up rounds probe each eligible queue at most
    once and then clear needs_followup so producer_loop parks on its normal
    poll cadence instead of spinning."""
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": queues,
            "TASKQ_MAX_CONCURRENCY": "2",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": reserved,
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_POLL_INTERVAL": "0.05",
        }
    )
    backend = _make_backend()
    deps = _make_producer_deps(settings)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()
    followup_history: list[bool] = []

    class _CountingBackend:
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
            followup_history.append(state.needs_followup)
            await asyncio.sleep(0)
            if len(followup_history) >= 500:
                shutdown.set()
                return []
            return await backend.dispatch_budgeted(
                worker_id,
                capacity=capacity,
                budgets=budgets,
                state=state,
                candidate_queues=candidate_queues,
                lock_lease=lock_lease,
            )

        async def dispatch_batch(self, *_args: Any, **_kwargs: Any) -> list[JobRow]:
            raise AssertionError("a budgeted worker must never call dispatch_batch")

    task = asyncio.create_task(
        producer_loop(
            deps,
            local_queue,
            shutdown,
            stop,
            backend=_CountingBackend(),  # type: ignore[arg-type]
            worker_id=new_uuid(),
        )
    )
    await asyncio.sleep(0.25)
    shutdown.set()
    await asyncio.wait_for(task, timeout=10.0)

    # Healthy 50ms poll cadence over 0.25s runs at most a handful of cycles
    # (each cycle at most 2 bounded rounds for 4 queues); a busy loop hits the
    # 500-round safety cap in milliseconds.
    assert len(followup_history) < 25, (
        f"{len(followup_history)} budgeted rounds in 0.25s on drained {queues!r}; "
        f"needs_followup history {followup_history[:12]}"
    )
    # Consecutive True follow-up runs must stay strictly bounded by queue count.
    max_followup_streak = 0
    current_streak = 0
    for was_followup in followup_history:
        if was_followup:
            current_streak += 1
            max_followup_streak = max(max_followup_streak, current_streak)
        else:
            current_streak = 0
    assert max_followup_streak < len(queues.split(","))


@pytest.mark.asyncio
async def test_budgeted_followup_discovers_work_on_unprobed_queue_before_parking() -> None:
    """When a and b are empty and c holds a job under queues=[a,b,c,d] with
    max_concurrency=2 and reserved={a: 1}, round 1 probes a and b and arms
    needs_followup=True; round 2 immediately discovers and claims c's job
    without waiting for poll_interval, clears idle_probed_queues, and later
    empty rounds terminate cleanly."""
    backend = _make_backend()
    for q in ("a", "b", "c", "d"):
        backend.register_actor_config(actor=f"act_{q}", queue=q)
    seeded = await _seed_jobs(backend, actor="act_c", queue="c", count=1)

    policy = QueueCapacityPolicy.from_values(
        queues=["a", "b", "c", "d"],
        max_concurrency=2,
        reserved={"a": 1},
        weights={"a": 1, "b": 1, "c": 1, "d": 1},
    )
    assert policy is not None
    state = BudgetedDispatchState()
    worker_id = new_uuid()

    # Round 1: probes a (Pass 1) and b (Pass 2); arms immediate follow-up.
    round1 = await backend.dispatch_budgeted(
        worker_id,
        capacity=2,
        budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    assert round1 == []
    assert state.needs_followup is True
    assert state.idle_probed_queues == {"a", "b"}

    # Round 2 (immediate follow-up): probes c in Pass 1 and claims its job.
    round2 = await backend.dispatch_budgeted(
        worker_id,
        capacity=2,
        budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
        state=state,
        candidate_queues=None,
        lock_lease=_LEASE,
    )
    assert [r.id for r in round2] == [seeded[0].id]
    assert state.idle_probed_queues == set()
    assert state.needs_followup is False

    # Subsequent idle cycle on all-empty queues terminates in <= len(policy.queues) rounds.
    idle_rounds = 0
    while True:
        idle_rounds += 1
        rows = await backend.dispatch_budgeted(
            worker_id,
            capacity=2,
            budgets=QueueCapacityBudgets.from_occupancy(policy, {}),
            state=state,
            candidate_queues=None,
            lock_lease=_LEASE,
        )
        assert rows == []
        if not state.needs_followup:
            break
        assert idle_rounds <= len(policy.queues)
    assert idle_rounds <= len(policy.queues)
    assert state.idle_probed_queues == set()


@pytest.mark.asyncio
async def test_producer_loop_honors_needs_followup_immediately_without_cooldown_or_poll_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When dispatch_budgeted arms state.needs_followup=True, producer_loop must
    immediately run the follow-up round without waiting on either the short-round
    cooldown or poll_interval."""
    monkeypatch.setattr("taskq.worker.run._CLAIM_COOLDOWN_SECONDS", 60.0)

    backend = _make_backend()
    for q in ("a", "b", "c", "d"):
        backend.register_actor_config(actor=f"act_{q}", queue=q)
    seeded = await _seed_jobs(backend, actor="act_c", queue="c", count=1)

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_QUEUES": "a,b,c,d",
            "TASKQ_MAX_CONCURRENCY": "2",
            "TASKQ_QUEUE_CONCURRENCY_RESERVED": '{"a": 1}',
            "TASKQ_NOTIFY_ENABLED": "false",
            "TASKQ_POLL_INTERVAL": "60.0",
        }
    )
    deps = _make_producer_deps(settings)
    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=settings.max_concurrency)
    shutdown = asyncio.Event()
    stop = asyncio.Event()

    post_round_followup: list[bool] = []
    seen_candidates: list[list[str] | None] = []
    real_dispatch_budgeted = backend.dispatch_budgeted

    async def _observing_dispatch_budgeted(
        worker_id: UUID,
        *,
        capacity: int,
        budgets: QueueCapacityBudgets,
        state: BudgetedDispatchState,
        candidate_queues: Sequence[str] | None,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        seen_candidates.append(list(candidate_queues) if candidate_queues is not None else None)
        rows = await real_dispatch_budgeted(
            worker_id,
            capacity=capacity,
            budgets=budgets,
            state=state,
            candidate_queues=candidate_queues,
            lock_lease=lock_lease,
        )
        post_round_followup.append(state.needs_followup)
        if rows:
            shutdown.set()
        return rows

    monkeypatch.setattr(backend, "dispatch_budgeted", _observing_dispatch_budgeted)

    # Both poll_interval and _CLAIM_COOLDOWN_SECONDS are 60s, so this 2s bound
    # fails immediately if producer_loop sleeps on either instead of running the
    # follow-up round right away.
    await asyncio.wait_for(
        producer_loop(
            deps,
            local_queue,
            shutdown,
            stop,
            backend=backend,
            worker_id=new_uuid(),
        ),
        timeout=2.0,
    )

    assert post_round_followup == [True, False]
    assert seen_candidates == [None, None]
    assert local_queue.qsize() == 1
    assert local_queue.get_nowait().id == seeded[0].id

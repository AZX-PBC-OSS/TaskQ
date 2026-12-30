"""Behavioural tests for ``Backend.queue_summary`` on the in-memory mirror.

The Postgres implementation and its plan/history-independence oracles live in
``tests/test_queue_summary_pg.py``. This module owns the fast contract:
the live-status buckets, exact due age and expired-lease predicates against
an injected clock, the paused-first bounded queue page, eager boundary
validation on both backends, and the ``JobsClient`` wiring.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import ErrorInfo, QueueSummary
from taskq.client import JobsClient, TaskQ
from taskq.constants import MAX_QUEUE_MAX_CONCURRENT, QUEUE_CONCURRENCY_PREFIX
from taskq.exceptions import ClientNotOpenError, SchemaNotMigratedError
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args

from ._read_bounds import (
    INVALID_TIMEOUT_BOUND_IDS,
    INVALID_TIMEOUT_BOUNDS,
    AcquireTimeoutPool,
    RefusingPool,
    postgres_backend,
)
from ._read_bounds import queue_summary_projection as _projection

_NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _memory_backend() -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor")
    return backend


async def _enqueue(
    backend: InMemoryBackend,
    queue: str,
    scheduled_at: datetime,
) -> None:
    await backend.enqueue(
        make_enqueue_args(actor="test_actor", queue=queue, scheduled_at=scheduled_at)
    )


async def test_queue_summary_reports_live_depths_and_due_age() -> None:
    """Only the three live statuses are counted, and the due age is measured
    from the injected clock against the oldest already-due scheduled row."""
    backend = _memory_backend()
    await _enqueue(backend, "alpha", _NOW)
    await _enqueue(backend, "alpha", _NOW)
    await _enqueue(backend, "beta", _NOW)
    terminal = await backend.enqueue(
        make_enqueue_args(actor="test_actor", queue="terminal", scheduled_at=_NOW)
    )
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["terminal"], 1, timedelta(seconds=60))
    assert [row.id for row in claimed] == [terminal.id]
    assert await backend.mark_succeeded(terminal.id, worker_id, None, attempt=1, claim_epoch=1)
    # Enqueued while still in the future, so they are 'scheduled'; the clock
    # then moves past both, making the oldest due by 30 seconds.
    await _enqueue(backend, "alpha", _NOW + timedelta(seconds=10))
    await _enqueue(backend, "alpha", _NOW + timedelta(seconds=20))
    await _enqueue(backend, "alpha", _NOW + timedelta(hours=1))
    backend.advance_clock_to(_NOW + timedelta(seconds=40))

    summary = await backend.queue_summary()

    assert summary.captured_at == _NOW + timedelta(seconds=40)
    assert summary.pending_jobs == 3
    assert summary.scheduled_jobs == 3
    assert summary.running_jobs == 0
    assert summary.oldest_due_age_seconds == pytest.approx(30.0)
    assert summary.expired_lease_jobs == 0
    assert summary.truncated is False
    assert _projection(summary) == (
        3,
        3,
        0,
        0,
        False,
        (("alpha", 2, 3, 0, False, None), ("beta", 1, 0, 0, False, None)),
    )


async def test_queue_summary_routes_live_statuses_by_effective_queue() -> None:
    """Pending, scheduled, and running rows are attributed to their effective
    routing queue (durable override first, then the actor's current
    assignment), never to the recorded placement label. Only terminal
    history keeps the label."""
    backend = _memory_backend()
    backend.register_actor_config(actor="home_actor", queue="home_q")
    future = _NOW + timedelta(hours=2)

    await backend.enqueue(
        make_enqueue_args(
            actor="test_actor",
            queue="placed_q",
            queue_override="override_q",
            scheduled_at=_NOW,
        )
    )
    await backend.enqueue(
        make_enqueue_args(
            actor="test_actor",
            queue="placed_q",
            queue_override="override_q",
            scheduled_at=future,
        )
    )
    # A claimed override row keeps its pin through the attempt: while it
    # runs, the target queue stays occupied, not the placement label.
    await backend.enqueue(
        make_enqueue_args(
            actor="test_actor",
            queue="placed_q",
            queue_override="override_q",
            scheduled_at=_NOW,
        )
    )
    [claimed] = await backend.dispatch_batch(
        backend.worker_id, ["override_q"], 1, timedelta(seconds=60)
    )
    assert claimed.queue_override == "override_q"

    error = ErrorInfo(error_class="TransientError", error_message="boom", error_traceback=None)
    for delay in (timedelta(seconds=1), timedelta(hours=5)):
        args = make_enqueue_args(actor="home_actor", queue="placed_q", scheduled_at=_NOW)
        await backend.enqueue(args)
        [claimed] = await backend.dispatch_batch(
            backend.worker_id, ["placed_q"], 1, timedelta(seconds=60)
        )
        await backend.mark_failed_or_retry(
            args.id,
            backend.worker_id,
            error,
            delay,
            attempt=claimed.attempt,
            claim_epoch=claimed.claim_epoch,
        )
    backend.advance_clock_to(_NOW + timedelta(seconds=5))
    await backend.scheduled_to_pending()

    summary = await backend.queue_summary()
    counts = {row.queue: (row.pending, row.scheduled, row.running) for row in summary.queues}

    assert counts == {
        "home_q": (1, 1, 0),
        "override_q": (1, 1, 1),
    }
    assert summary.pending_jobs == 2
    assert summary.scheduled_jobs == 2
    assert summary.running_jobs == 1


async def test_queue_summary_orders_paused_queues_first_and_truncates() -> None:
    """Paused queues lead regardless of name, configured-but-idle queues are
    still reported, and ``limit`` is exact via the ``limit + 1`` probe."""
    backend = _memory_backend()
    await _enqueue(backend, "aaa", _NOW)
    await _enqueue(backend, "paused_b", _NOW)
    await backend.set_queue_paused("paused_b", True)
    backend.set_queue_max_concurrent("zzz", 7)

    limited = await backend.queue_summary(limit=2)
    assert limited.truncated is True
    assert [row.queue for row in limited.queues] == ["paused_b", "aaa"]
    assert [row.paused for row in limited.queues] == [True, False]

    full = await backend.queue_summary(limit=3)
    assert full.truncated is False
    assert [row.queue for row in full.queues] == ["paused_b", "aaa", "zzz"]
    assert [(row.queue, row.max_concurrent) for row in full.queues] == [
        ("paused_b", None),
        ("aaa", None),
        ("zzz", 7),
    ]


async def test_queue_summary_counts_only_expired_running_leases() -> None:
    """A running job whose lease elapsed is counted; a live lease is not, and
    with no scheduled row the due age is ``None``."""
    backend = _memory_backend()
    worker_id = new_uuid()
    await _enqueue(backend, "default", _NOW)
    claimed = await backend.dispatch_batch(worker_id, ["default"], 1, timedelta(seconds=1))
    assert len(claimed) == 1

    backend.advance_clock_to(_NOW + timedelta(seconds=2))
    await _enqueue(backend, "default", _NOW + timedelta(seconds=2))
    claimed_live = await backend.dispatch_batch(worker_id, ["default"], 1, timedelta(seconds=60))
    assert len(claimed_live) == 1

    summary = await backend.queue_summary()

    assert summary.pending_jobs == 0
    assert summary.scheduled_jobs == 0
    assert summary.running_jobs == 2
    assert summary.expired_lease_jobs == 1
    assert summary.oldest_due_age_seconds is None


async def test_queue_summary_keeps_a_configured_queue_after_resume_and_cleared_cap() -> None:
    """A ``queues`` row survives a resume and a cleared cap on both backends,
    so the queue stays in the summary with zero depth."""
    backend = _memory_backend()
    await backend.set_queue_paused("resumed", True)
    await backend.set_queue_paused("resumed", False)
    backend.set_queue_max_concurrent("cleared", 5)
    backend.set_queue_max_concurrent("cleared", None)

    summary = await backend.queue_summary()

    assert [(row.queue, row.paused, row.max_concurrent) for row in summary.queues] == [
        ("cleared", False, None),
        ("resumed", False, None),
    ]


async def test_queue_summary_reports_no_due_age_when_nothing_is_due() -> None:
    backend = _memory_backend()
    await _enqueue(backend, "future", _NOW + timedelta(hours=1))

    summary = await backend.queue_summary()

    assert summary.scheduled_jobs == 1
    assert summary.oldest_due_age_seconds is None


_INVALID_BOUNDS = [
    {"limit": 0},
    {"limit": -1},
    {"limit": True},
    {"limit": 1.5},
    *INVALID_TIMEOUT_BOUNDS,
]
_INVALID_BOUND_IDS = [
    "limit_zero",
    "limit_negative",
    "limit_bool",
    "limit_float",
    *INVALID_TIMEOUT_BOUND_IDS,
]


@pytest.mark.parametrize("bounds", _INVALID_BOUNDS, ids=_INVALID_BOUND_IDS)
async def test_queue_summary_rejects_invalid_bounds_in_memory(
    bounds: dict[str, object],
) -> None:
    backend = _memory_backend()
    with pytest.raises(ValueError):
        await backend.queue_summary(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("bounds", _INVALID_BOUNDS, ids=_INVALID_BOUND_IDS)
async def test_queue_summary_rejects_invalid_bounds_before_pool_checkout(
    bounds: dict[str, object],
) -> None:
    """Postgres validation runs before the pool is touched, so a rejected
    request cannot leak or park a connection."""
    backend = postgres_backend(RefusingPool("queue_summary"))
    with pytest.raises(ValueError):
        await backend.queue_summary(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


class _EmptyQueueSummaryPool:
    """A pool/connection double that returns an empty, valid summary."""

    def __init__(self) -> None:
        self.statement_timeout: str | None = None

    @asynccontextmanager
    async def acquire(
        self,
        *,
        timeout: float | None = None,  # noqa: ASYNC109  # Why: mirrors asyncpg's pool-acquisition boundary.
    ) -> AsyncGenerator[_EmptyQueueSummaryPool, None]:
        del timeout
        yield self

    @asynccontextmanager
    async def transaction(self, **_: object) -> AsyncGenerator[_EmptyQueueSummaryPool, None]:
        yield self

    async def execute(self, _: str, statement_timeout: str) -> None:
        self.statement_timeout = statement_timeout

    async def fetch(self, _: str, __: int) -> list[dict[str, object]]:
        return [
            {
                "is_total": True,
                "queue": None,
                "pending": 0,
                "scheduled": 0,
                "running": 0,
                "paused": False,
                "max_concurrent": None,
            }
        ]

    async def fetchrow(self, _: str) -> dict[str, object]:
        return {
            "captured_at": _NOW,
            "oldest_due_age_seconds": None,
            "expired_lease_jobs": 0,
        }


async def test_queue_summary_timeout_bounds_pool_acquisition() -> None:
    """A saturated pool must not park the read before its statement starts."""
    pool = AcquireTimeoutPool()
    backend = postgres_backend(pool)

    with pytest.raises(TimeoutError):
        await backend.queue_summary(timeout=0.25)

    assert pool.seen_timeout == 0.25


async def test_queue_summary_timeout_clamps_large_finite_values_without_overflow() -> None:
    """A finite timeout remains valid when seconds-to-ms conversion would
    overflow a float; it clamps to PostgreSQL's int4 millisecond ceiling."""
    pool = _EmptyQueueSummaryPool()
    backend = postgres_backend(pool)

    summary = await backend.queue_summary(timeout=1e308)

    assert pool.statement_timeout == "2147483647ms"
    assert summary.captured_at == _NOW
    assert summary.queues == ()


async def test_jobs_client_queue_summary_wires_the_backend_read() -> None:
    backend = _memory_backend()
    await _enqueue(backend, "alpha", _NOW)
    client = JobsClient(backend, clock=FakeClock(_NOW))

    summary = await client.queue_summary(limit=10, timeout=2.0)

    assert summary.pending_jobs == 1
    assert [row.queue for row in summary.queues] == ["alpha"]

    with pytest.raises(ValueError):
        await client.queue_summary(limit=0)


async def test_jobs_client_queue_summary_translates_a_missing_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _memory_backend()

    async def missing_schema(**_: object) -> QueueSummary:
        raise asyncpg.exceptions.UndefinedTableError('relation "taskq.jobs" does not exist')

    monkeypatch.setattr(backend, "queue_summary", missing_schema)
    client = JobsClient(backend)

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await client.queue_summary()

    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)


async def test_taskq_queue_summary_requires_an_open_client() -> None:
    taskq = TaskQ(dsn="postgresql://localhost/taskq")

    with pytest.raises(ClientNotOpenError):
        await taskq.queue_summary()


async def test_in_memory_queue_cap_setter_reconciles_slot_table_for_set_shrink_and_clear() -> None:
    """``set_queue_max_concurrent`` materialises ``_SlotTable`` rows on set,
    marks held surplus rows ``draining`` on shrink, and deletes free rows while
    leaving held rows draining on clear — sharing one source of truth with
    ``queue_summary`` and admission."""
    backend = _memory_backend()
    bucket = f"{QUEUE_CONCURRENCY_PREFIX}capped"
    worker_id = new_uuid()
    lease = timedelta(seconds=60)

    # Set cap to 5: 5 active slots materialised and reported by queue_summary.
    backend.set_queue_max_concurrent("capped", 5)
    assert backend.slot_table.active_slot_count(bucket) == 5
    summary = await backend.queue_summary()
    assert [(row.queue, row.max_concurrent) for row in summary.queues] == [("capped", 5)]

    # Acquire all 5 slots (held by live jobs).
    job_ids = [new_uuid() for _ in range(5)]
    acquired = [backend.slot_table.acquire(bucket, jid, worker_id, lease, _NOW) for jid in job_ids]
    assert acquired == [0, 1, 2, 3, 4]
    assert backend.slot_table.acquire(bucket, new_uuid(), worker_id, lease, _NOW) == -1

    # Shrink to 3: active cap drops to 3, held surplus slots 3 and 4 become
    # draining, and releasing a draining slot removes it rather than freeing it.
    backend.set_queue_max_concurrent("capped", 3)
    assert backend.slot_table.active_slot_count(bucket) == 3
    shrunk = await backend.queue_summary()
    assert [(row.queue, row.max_concurrent) for row in shrunk.queues] == [("capped", 3)]
    assert backend.slot_table.release(bucket, acquired[3], worker_id) is True
    assert backend.slot_table.acquire(bucket, new_uuid(), worker_id, lease, _NOW) == -1
    assert backend.slot_table.release(bucket, acquired[0], worker_id) is True
    assert backend.slot_table.acquire(bucket, new_uuid(), worker_id, lease, _NOW) == 0

    # Clear with None: free slots deleted, held slots marked draining, summary
    # reports uncapped (None) while keeping the configured queue visible.
    assert backend.slot_table.release(bucket, acquired[1], worker_id) is True
    backend.set_queue_max_concurrent("capped", None)
    assert backend.slot_table.active_slot_count(bucket) == 0
    cleared = await backend.queue_summary()
    assert [(row.queue, row.max_concurrent) for row in cleared.queues] == [("capped", None)]
    assert backend.slot_table.acquire(bucket, new_uuid(), worker_id, lease, _NOW) == -1


async def test_in_memory_queue_cap_setter_and_dispatch_admission_share_one_bucket() -> None:
    """Setting a cap through ``set_queue_max_concurrent`` governs dispatch
    headroom through the same slot bucket, and direct slot-table mutations
    surface in ``queue_summary`` without a second cap map."""
    backend = _memory_backend()
    worker_id = new_uuid()
    lease = timedelta(seconds=60)
    bucket = f"{QUEUE_CONCURRENCY_PREFIX}admit"

    backend.set_queue_max_concurrent("admit", 2)
    for _ in range(4):
        await _enqueue(backend, "admit", _NOW)

    # First claim takes two jobs and holds both queue-cap slots; while both
    # slots are held, dispatch_batch admits no further work from that queue.
    first_two = await backend.dispatch_batch(worker_id, ["admit"], 2, lease)
    assert len(first_two) == 2
    for row in first_two:
        assert backend.slot_table.acquire(bucket, row.id, worker_id, lease, _NOW) >= 0

    blocked = await backend.dispatch_batch(worker_id, ["admit"], 2, lease)
    assert blocked == []

    # Clearing the cap unblocks dispatch even while the prior holders still
    # hold their draining rows, matching Postgres's active_by_bucket gate.
    backend.set_queue_max_concurrent("admit", None)
    after_clear = await backend.dispatch_batch(worker_id, ["admit"], 2, lease)
    assert len(after_clear) == 2

    # Direct slot-table updates on a queue are reflected directly by queue_summary.
    backend.slot_table.sync_slots(bucket, 4, _NOW)
    summary = await backend.queue_summary()
    row = next(entry for entry in summary.queues if entry.queue == "admit")
    assert row.max_concurrent == 4


@pytest.mark.parametrize(
    "bad_cap",
    [0, -1, True, False, MAX_QUEUE_MAX_CONCURRENT + 1],
    ids=["zero", "negative", "bool_true", "bool_false", "above_ceiling"],
)
async def test_in_memory_set_queue_max_concurrent_rejects_invalid_domain(
    bad_cap: int,
) -> None:
    """The in-memory cap setter enforces the same domain as the production
    operator seam and mutates nothing on refusal."""
    backend = _memory_backend()

    with pytest.raises(ValueError):
        backend.set_queue_max_concurrent("valid_q", bad_cap)

    summary = await backend.queue_summary()
    assert summary.queues == ()

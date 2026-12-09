"""Assembled operational reads over one real client lifecycle.

Each operational read has its own suite pinning the read in isolation (the
in-memory mirror, the SQL plan, the cost bound). This module pins the seam
*between* them: one migrated schema, one real ``TaskQ`` client reading it, and
one fleet state produced entirely by production writers — ``enqueue`` for
pending and scheduled work, the worker's ``dispatch_batch`` for running work,
``set_queue_paused`` for a held queue, the terminal-failure writer (whose
``01.00.48`` capture trigger opens the dead-letter episode), ``register_worker``
for the fleet rows and the leader loop's own elect statement for the lease.

What that buys: the reads are only useful together on an operator dashboard, so
the fleet totals, the per-queue page, the per-worker running counts and the
dead-letter depth must cross-check against the same state, and an operator's
redrive/discard must be visible in the very next snapshot rather than a cached
or independently maintained one.

The worker-side writes go through a ``PostgresBackend`` built from real
``WorkerDeps`` (the process that owns dispatch and the pause) and the reads
through a real ``TaskQ`` client (the process an operator uses) — the two-process
split production has.
"""

from __future__ import annotations

import os
import socket
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from pydantic import BaseModel

from taskq import JobHandle, TaskQ
from taskq.actor import actor
from taskq.backend import ErrorInfo, JobRow
from taskq.backend.postgres import PostgresBackend
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.settings import make_integration_settings
from taskq.worker.leader import build_leader_lease_sql
from taskq.worker.run import register_worker

from ._read_bounds import worker_fleet_projection as _worker_projection

pytestmark = pytest.mark.integration

_ACTOR = "test_actor"
_LIVE_QUEUE = "default"
_HELD_QUEUE = "reports"
_LOCK_LEASE = timedelta(seconds=60)
_LEADER_LEASE_SECONDS = 60.0
_LEADER_SLACK_SECONDS = 10.0
_LIVENESS_SECONDS = 30
#: Generous ceiling for "the episode was just opened"; anything near it means
#: the age was measured against the wrong instant.
_OLDEST_AGE_CEILING_SECONDS = 120.0


class _Receipt(BaseModel):
    """The payload every assembled job carries."""

    marker: str


@actor(name=_ACTOR, queue=_LIVE_QUEUE)
async def deliver_receipt(payload: _Receipt) -> _Receipt:
    """The actor the assembled jobs are addressed to; nothing runs it here."""
    return payload


async def _enqueue_receipts(
    tq: TaskQ,
    queue: str,
    count: int,
    *,
    scheduled_at: datetime | None = None,
) -> list[JobHandle[_Receipt]]:
    """Enqueue *count* jobs through the client's real producer path."""
    handles: list[JobHandle[_Receipt]] = []
    for index in range(count):
        handles.append(
            await tq.enqueue(
                deliver_receipt,
                _Receipt(marker=f"{queue}-{index}"),
                queue=queue,
                scheduled_at=scheduled_at,
            )
        )
    return handles


async def _register_worker(app: JobsApp, schema: ModulePgSchema, label: str) -> UUID:
    """Register one worker through the boot's own registration seam."""
    return await register_worker(
        app.deps.dispatcher_pool,
        make_integration_settings(
            schema.pg_dsn, schema_name=schema.schema_name, worker_label=label
        ),
    )


async def _register_fleet(app: JobsApp, schema: ModulePgSchema) -> tuple[UUID, UUID]:
    """Register two workers and elect the second as maintenance leader with
    the leader loop's own elect statement."""
    first = await _register_worker(app, schema, "blue")
    second = await _register_worker(app, schema, "green")
    elect_sql, _renew_sql, _resign_sql = build_leader_lease_sql(schema.schema_name)
    async with app.deps.dispatcher_pool.acquire() as conn:
        elected_at = await conn.fetchval(
            elect_sql, second, _LEADER_LEASE_SECONDS, _LEADER_SLACK_SECONDS
        )
    assert elected_at is not None, "the elect statement must win the empty singleton row"
    return first, second


async def _fail_running_job(backend: PostgresBackend, claimed: JobRow, worker_id: UUID) -> None:
    """Terminalise one claimed job, opening its dead-letter episode."""
    await backend.mark_failed_or_retry(
        claimed.id,
        worker_id,
        ErrorInfo(
            error_class="ValueError",
            error_message="report provider rejected the receipt",
            error_traceback=None,
        ),
        None,
        attempt=claimed.attempt,
        claim_epoch=claimed.claim_epoch,
    )


async def test_queue_summary_list_workers_and_dead_letter_summary_agree_over_a_live_fleet(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """One fleet state, written by the shipped writers, read by all three.

    Job text (pending/scheduled/running/failed), a paused queue, two registered
    workers with one holding the leader lease, and one captured dead-letter
    episode: every read must describe that same state, and an operator discard
    must be visible to the next snapshot.
    """
    backend = clean_jobs_app.backend
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
        busy_worker, leader_worker = await _register_fleet(clean_jobs_app, module_pg_schema)

        await _enqueue_receipts(tq, _LIVE_QUEUE, 4)
        await _enqueue_receipts(
            tq, _LIVE_QUEUE, 1, scheduled_at=datetime.now(UTC) + timedelta(hours=1)
        )
        await _enqueue_receipts(tq, _HELD_QUEUE, 2)

        await backend.set_queue_paused(_HELD_QUEUE, True)

        # A paused queue holds its backlog: the claim statement must hand back
        # nothing, so the pending counts below are the pause's own doing.
        held_claims = await backend.dispatch_batch(
            busy_worker, [_HELD_QUEUE], limit=10, lock_lease=_LOCK_LEASE
        )
        assert held_claims == [], "a paused queue must not be dispatched"

        running = await backend.dispatch_batch(
            busy_worker, [_LIVE_QUEUE], limit=2, lock_lease=_LOCK_LEASE
        )
        assert len(running) == 2, "the dispatch must claim the two queued jobs"
        assert {row.queue for row in running} == {_LIVE_QUEUE}
        poison = running[0]
        await _fail_running_job(backend, poison, busy_worker)

        queues = await tq.queue_summary()
        fleet = await tq.list_workers(liveness_seconds=_LIVENESS_SECONDS)
        dead_letters = await tq.dead_letter_summary()

    # ── the queue snapshot ──────────────────────────────────────────────
    # Four queued minus two claimed is two left pending; the paused queue
    # never moved, and the failed job left the live set entirely.
    assert queues.pending_jobs == 4
    assert queues.scheduled_jobs == 1
    assert queues.running_jobs == 1
    assert queues.expired_lease_jobs == 0
    assert queues.oldest_due_age_seconds is None, "a future scheduled job is not late"
    assert queues.truncated is False
    assert [row.queue for row in queues.queues] == [_HELD_QUEUE, _LIVE_QUEUE], (
        "the paused queue comes first"
    )
    held, live = queues.queues
    assert (held.paused, held.pending, held.scheduled, held.running) == (True, 2, 0, 0)
    assert held.max_concurrent is None, "a pause-only queue row carries no cap"
    assert (live.paused, live.pending, live.scheduled, live.running) == (False, 2, 1, 1)

    # ── the fleet snapshot ──────────────────────────────────────────────
    assert fleet.liveness_window_seconds == _LIVENESS_SECONDS
    assert {worker.worker_id for worker in fleet.workers} == {busy_worker, leader_worker}
    assert (fleet.active_count, fleet.stale_count, fleet.truncated) == (2, 0, False)
    assert fleet.has_live_leader is True
    by_worker = {worker.worker_id: worker for worker in fleet.workers}
    assert by_worker[busy_worker].running_jobs == 1
    assert by_worker[leader_worker].running_jobs == 0
    assert [worker.worker_id for worker in fleet.workers if worker.is_leader] == [leader_worker], (
        "exactly the elected worker holds the leader row"
    )
    assert {worker.worker_label for worker in fleet.workers} == {"blue", "green"}
    for worker in fleet.workers:
        assert (worker.hostname, worker.pid) == (socket.gethostname(), os.getpid())
        assert worker.queues == (_LIVE_QUEUE,)
        assert worker.is_alive is True

    # ── the dead-letter snapshot ────────────────────────────────────────
    assert dead_letters.installed is True
    assert dead_letters.open_count == 1
    assert dead_letters.truncated is False
    assert dead_letters.sample_cap == DEAD_LETTER_DEPTH_SAMPLE_CAP
    oldest_age = dead_letters.oldest_open_age_seconds
    assert oldest_age is not None
    assert 0.0 <= oldest_age < _OLDEST_AGE_CEILING_SECONDS

    # ── the cross-checks the dashboard depends on ───────────────────────
    # One state, described three ways: the fleet totals, the per-queue page
    # (with every queue on it) and the per-worker running counts must never
    # disagree.
    assert sum(row.running for row in queues.queues) == queues.running_jobs
    assert sum(row.pending for row in queues.queues) == queues.pending_jobs
    assert sum(row.scheduled for row in queues.queues) == queues.scheduled_jobs
    assert sum(worker.running_jobs for worker in fleet.workers) == queues.running_jobs
    assert queues.captured_at <= fleet.captured_at, "each read is a fresh server-clock snapshot"

    # A second client reads the operator phase: the snapshots above are the
    # database's state, not state cached in the client that wrote them.
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
        page = await tq.list_dead_letters()
        source = await tq.get_row(poison.id)
        discarded = await tq.discard_dead_letters(
            [entry.dead_letter_id for entry in page.entries],
            reason="report provider contract retired",
        )
        after_discard = await tq.dead_letter_summary()
        queues_after = await tq.queue_summary()
        fleet_after = await tq.list_workers(liveness_seconds=_LIVENESS_SECONDS)

    assert [(entry.source_job_id, entry.queue) for entry in page.entries] == [
        (poison.id, _LIVE_QUEUE)
    ]
    assert source is not None
    assert source.status == "failed", "discarding an episode never touches its source row"
    assert discarded.discarded == 1

    # The operator write reaches the read: the queue is empty of open
    # episodes, while the job and fleet state it never touched is unchanged.
    assert after_discard.installed is True
    assert after_discard.open_count == 0
    assert after_discard.oldest_open_age_seconds is None, "an empty queue has no age"
    assert queues_after.queues == queues.queues
    assert _worker_projection(fleet_after) == _worker_projection(fleet)


async def test_dead_letter_summary_tracks_an_operator_redrive_into_the_queue_totals(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A redrive closes the episode and re-queues its source as a fresh pending
    job, so the dead-letter read must drop by one while the queue read's pending
    count rises by one — the two reads agree about the same operator action."""
    backend = clean_jobs_app.backend
    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=module_pg_schema.schema_name) as tq:
        worker_id = await _register_worker(clean_jobs_app, module_pg_schema, "blue")
        # Two jobs: one is claimed and fails, one stays queued as the
        # baseline the redrive's clone joins.
        await _enqueue_receipts(tq, _LIVE_QUEUE, 2)
        claimed = await backend.dispatch_batch(
            worker_id, [_LIVE_QUEUE], limit=1, lock_lease=_LOCK_LEASE
        )
        assert len(claimed) == 1, "the dispatch must claim the queued job"
        await _fail_running_job(backend, claimed[0], worker_id)

        before = await tq.dead_letter_summary()
        queues_before = await tq.queue_summary()
        (open_entry,) = (await tq.list_dead_letters()).entries

        outcome = await tq.redrive_dead_letter(
            open_entry.dead_letter_id, actor_by="ops@example.com"
        )

        after = await tq.dead_letter_summary()
        queues_after = await tq.queue_summary()
        fleet_after = await tq.list_workers(liveness_seconds=_LIVENESS_SECONDS)
        assert outcome.redriven_job_id is not None
        clone = await tq.get_row(outcome.redriven_job_id)
        source = await tq.get_row(open_entry.source_job_id)

    assert before.open_count == 1
    assert queues_before.pending_jobs == 1
    assert outcome.ok is True

    assert after.open_count == 0
    assert after.oldest_open_age_seconds is None
    assert queues_after.pending_jobs == 2
    assert [(depth.queue, depth.pending) for depth in queues_after.queues] == [(_LIVE_QUEUE, 2)]
    assert queues_after.running_jobs == 0

    assert clone is not None
    assert (clone.id, clone.status, clone.queue) == (
        outcome.redriven_job_id,
        "pending",
        _LIVE_QUEUE,
    )
    assert source is not None
    assert source.status == "failed", "the redrive clones the source; it never re-pends it"

    # The clone is queued work, not running work: the fleet read's per-worker
    # running count and the queue read's total still agree on zero.
    assert sum(worker.running_jobs for worker in fleet_after.workers) == 0
    assert sum(worker.running_jobs for worker in fleet_after.workers) == queues_after.running_jobs

"""Integration tests for PostgresBackend terminal writes against real PG.

Covers mark_succeeded, mark_failed_or_retry,
mark_cancelled, mark_abandoned, mark_snoozed,
job_attempts, job_events,
WorkerOwnershipMismatch, and PayloadValidationError write surface.
"""

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import asyncpg
import pytest

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import AttemptRow, ErrorInfo
from taskq.exceptions import WorkerOwnershipMismatch
from taskq.testing.assertions import (
    assert_has_event,
    assert_job_status,
    assert_job_terminal,
)
from taskq.testing.fixtures import JobsApp
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import enqueue_and_dispatch_memory, enqueue_and_dispatch_pg
from taskq.testing.pg import create_running_job, create_worker, setup_running_job

if TYPE_CHECKING:
    from asyncpg.pool import PoolConnectionProxy

    type _Conn = asyncpg.Connection | PoolConnectionProxy
else:
    type _Conn = object  # pyright: ignore[reportInvalidTypeForm] # Why: runtime fallback - asyncpg is TYPE_CHECKING-only to avoid transitive import

pytestmark = pytest.mark.integration

# ── Helpers ────────────────────────────────────────────────────────────

_GRACE = timedelta(seconds=30)

# (Local enqueue_and_dispatch_memory removed - now in taskq.testing.jobs)


# ── terminal writes actually update the row in PG ───────────────


class TestTerminalWritesUpdateRow:
    """each terminal write actually updates the row in PG."""

    async def test_mark_succeeded(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        result = await backend.mark_succeeded(
            job_id, worker_id, {"ok": True}, attempt=1, claim_epoch=1
        )
        # The write's own answer is the row it wrote: terminal status, the
        # result, a finish stamp, and the claim released - captured by the
        # statement itself, with no read-back an operator retry_job replay
        # can race for the row.
        assert result is not None
        assert result.id == job_id
        assert result.status == "succeeded"
        assert result.result == {"ok": True}
        assert result.finished_at is not None
        assert result.locked_by_worker is None
        assert result.lock_expires_at is None

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, finished_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        assert_job_terminal(row, "succeeded")

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "succeeded"
        assert_has_event(events, "state_change")

    async def test_mark_cancelled(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        result = await backend.mark_cancelled(job_id, worker_id, attempt=1, claim_epoch=1)
        # Same doctrine as mark_succeeded: the row the write produced is
        # the write's own answer.
        assert result is not None
        assert result.id == job_id
        assert result.status == "cancelled"
        assert result.finished_at is not None
        assert result.locked_by_worker is None
        assert result.lock_expires_at is None

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, finished_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        assert_job_terminal(row, "cancelled")

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "cancelled"
        assert_has_event(events, "state_change")

    async def test_mark_abandoned(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            _, job_id = await setup_running_job(conn, schema, cancel_phase=2)

        result = await backend.mark_abandoned(job_id)
        assert result is True

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, finished_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert_job_terminal(row, "abandoned")
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "cancelled"
        assert_has_event(events, "state_change")

    async def test_mark_abandoned_counts_on_the_abandoned_series(
        self, clean_jobs_app: JobsApp, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The applied abandon write records taskq.jobs.abandoned{actor}
        once - the series TaskQAbandonedJobs pages on - and a predicate
        miss (second call, row already terminal) records nothing more."""
        from taskq.testing.otel import counter_data_points, setup_meter

        reader = setup_meter(monkeypatch)
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            _, job_id = await setup_running_job(conn, schema, cancel_phase=2)
            actor = await conn.fetchval(f'SELECT actor FROM "{schema}".jobs WHERE id = $1', job_id)

        assert await backend.mark_abandoned(job_id) is True
        assert await backend.mark_abandoned(job_id) is False

        points = counter_data_points(reader, "taskq.jobs.abandoned")
        assert [(p.value, dict(p.attributes or {})) for p in points] == [(1, {"actor": actor})]

    async def test_mark_failed_terminal(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, max_attempts=1)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        row = await backend.mark_failed_or_retry(
            job_id, worker_id, error_info, None, attempt=1, claim_epoch=1
        )
        assert row.status == "failed"
        assert row.finished_at is not None

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert_has_event(events, "state_change")

    async def test_mark_failed_retry(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, max_attempts=3)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="transient",
            error_traceback=None,
        )
        # The decision is a delay - the server derives scheduled_at from it.
        row = await backend.mark_failed_or_retry(
            job_id, worker_id, error_info, timedelta(seconds=10), attempt=1, claim_epoch=1
        )
        assert row.status == "scheduled"
        assert row.locked_by_worker is None
        assert row.lock_expires_at is None

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert_has_event(events, "state_change")

    async def test_mark_snoozed(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        result = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, locked_by_worker FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        row = assert_job_status(row, "scheduled")
        assert row["locked_by_worker"] is None
        # A snooze is a deferral, not an execution: no attempt row; the
        # seed's pending→running event is the only state_change.
        assert len(attempts) == 0
        assert_has_event(events, "state_change")

    async def test_mark_snoozed_drifted_branch_raises_after_terminalising(
        self,
        clean_jobs_app: JobsApp,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A drifted RETURNING arm literal fails loudly on an already-terminal
        row; the post-write raise is the intended contract, not a defect.

        The drift: mark_snoozed's deadline arm renamed out of step with its
        Python reader, its ``outcome_branch`` literal emits ``released``
        where the reader handles ``failed``. Before the typed branches this
        masqueraded as the fall-through ``failed`` contract; now the caller
        raises once the fused statement has already run, so the pinned
        behavior is a raised error over a row that is nonetheless
        terminalised ``failed`` in PG, never a silent fall-through nor a
        stranded ``running`` row.
        """
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(
                conn, schema, schedule_to_close=datetime.now(UTC) - timedelta(seconds=1)
            )

        sql = backend._sql
        drifted = sql.mark_snoozed.replace(
            "'failed'::text AS outcome_branch", "'released'::text AS outcome_branch"
        )
        assert drifted != sql.mark_snoozed  # the drift actually applied
        monkeypatch.setattr(backend, "_sql", replace(sql, mark_snoozed=drifted))

        with pytest.raises(AssertionError, match="mark_snoozed cannot emit outcome branch"):
            await backend.mark_snoozed(
                job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
            )

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, finished_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        # The raise is post-write: the drifted deadline arm committed before
        # the parsed branch reached the caller's match.
        assert_job_terminal(row, "failed")


# ── check constraints fire ─────────────────────────────────────


class TestCheckConstraints:
    """CHECK constraints fire on invalid data."""

    async def test_cancel_phase_3_raises(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    f'INSERT INTO "{schema}".jobs '
                    "(id, actor, queue, payload, max_attempts, retry_kind, "
                    "status, scheduled_at, cancel_phase) "
                    "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'pending', now(), 3)",
                    new_uuid(),
                    "a",
                    "q",
                    "{}",
                    3,
                    "transient",
                )

    async def test_retry_kind_bogus_raises(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    f'INSERT INTO "{schema}".jobs '
                    "(id, actor, queue, payload, max_attempts, retry_kind, "
                    "status, scheduled_at) "
                    "VALUES ($1, $2, $3, $4::jsonb, $5, $6, 'pending', now())",
                    new_uuid(),
                    "a",
                    "q",
                    "{}",
                    3,
                    "bogus",
                )


# ── job_events rows match transitions ──────────────────────────


class TestJobEventsMatchTransitions:
    """job_events rows match state transitions."""

    async def test_mark_succeeded_event(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        await backend.mark_succeeded(job_id, worker_id, {"ok": True}, attempt=1, claim_epoch=1)

        async with deps.worker_pool.acquire() as conn:
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
                job_id,
            )
        ev = assert_has_event(events, "state_change", from_state="running", to_state="succeeded")
        assert str(worker_id) in str(ev["detail"])


# ── job_attempts cascade on parent delete ──────────────────────


class TestJobAttemptsCascadeDelete:
    """job_attempts cascade on parent delete (ON DELETE CASCADE)."""

    async def test_cascade_delete(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        await backend.mark_succeeded(job_id, worker_id, {"ok": True}, attempt=1, claim_epoch=1)

        async with deps.worker_pool.acquire() as conn:
            # Verify attempt and event rows exist
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert_has_event(events, "state_change")

        async with deps.worker_pool.acquire() as conn:
            # Delete the jobs row directly
            await conn.execute(f'DELETE FROM "{schema}".jobs WHERE id = $1', job_id)
            # Verify cascade
            attempts_after = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events_after = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', job_id
            )
        assert len(attempts_after) == 0
        assert len(events_after) == 0


# ── (PG side): worker row deleted before the terminal write ────────


class TestWorkerRowDeletedBeforeTerminalWrite:
    """Terminal writes whose authoring worker's row is already deleted.

    cleanup_stale_workers (a different worker's leader sweep) deletes a
    row once its heartbeat is stale heartbeat_interval *
    (max_heartbeat_failures + 3) - a live-but-blocked loop can cross that
    threshold (watchdog off, or a lag budget above it) and still write its
    terminal state afterwards. The attempt INSERT must then record a NULL
    worker_id (mirroring the column's ON DELETE SET NULL) instead of
    FK-violating: a constraint violation is non-transient, so in the
    unguarded shape the true outcome is rolled back and the job re-executes
    or is stranding-reclaimed as 'crashed'."""

    async def test_mark_succeeded_after_worker_row_cleanup(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)
            # The stale-worker sweep beat the terminal write to it.
            await conn.execute(f'DELETE FROM "{schema}".workers WHERE id = $1', worker_id)

        assert (
            await backend.mark_succeeded(job_id, worker_id, {"ok": True}, attempt=1, claim_epoch=1)
            is not None
        )

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(f'SELECT status FROM "{schema}".jobs WHERE id = $1', job_id)
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert row is not None
        assert row["status"] == "succeeded"
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "succeeded"
        assert attempts[0]["worker_id"] is None

    async def test_mark_failed_or_retry_after_worker_row_cleanup(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, max_attempts=3)
            await conn.execute(f'DELETE FROM "{schema}".workers WHERE id = $1', worker_id)

        row = await backend.mark_failed_or_retry(
            job_id,
            worker_id,
            ErrorInfo(
                error_class="ValueError",
                error_message="transient",
                error_traceback=None,
            ),
            timedelta(seconds=10),
            attempt=1,
            claim_epoch=1,
        )
        assert row.status == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert attempts[0]["worker_id"] is None

    async def test_write_attempt_after_worker_row_cleanup(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)
            await conn.execute(f'DELETE FROM "{schema}".workers WHERE id = $1', worker_id)

        await backend.write_attempt(
            AttemptRow(
                job_id=job_id,
                attempt=1,
                started_at=datetime.now(UTC),
                finished_at=datetime.now(UTC),
                outcome="crashed",
                error_class="WorkerCrashed",
                error_message="simulated",
                error_traceback=None,
                duration_ms=10,
                worker_id=worker_id,
                metadata={},
            )
        )

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1
        assert attempts[0]["worker_id"] is None


# ── (PG side): wrong worker_id handling ─────────────────────────


class TestWrongWorkerIdPG:
    """(PG): wrong worker_id on bool-returning methods returns False;
    mark_failed_or_retry raises WorkerOwnershipMismatch."""

    async def test_mark_succeeded_wrong_worker_none(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        wrong_worker = new_uuid()

        async with deps.worker_pool.acquire() as conn:
            _, job_id = await setup_running_job(conn, schema)

        result = await backend.mark_succeeded(job_id, wrong_worker, None, attempt=1, claim_epoch=1)
        assert result is None

    async def test_mark_cancelled_wrong_worker_none(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        wrong_worker = new_uuid()

        async with deps.worker_pool.acquire() as conn:
            _, job_id = await setup_running_job(conn, schema)

        result = await backend.mark_cancelled(job_id, wrong_worker, attempt=1, claim_epoch=1)
        assert result is None

    async def test_mark_failed_or_retry_wrong_worker_raises(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        wrong_worker = new_uuid()

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch) as exc_info:
            await backend.mark_failed_or_retry(
                job_id, wrong_worker, error_info, None, attempt=1, claim_epoch=1
            )
        assert exc_info.value.job_id == job_id
        assert exc_info.value.expected == wrong_worker
        assert exc_info.value.actual == worker_id

    @pytest.mark.parametrize(
        ("arm", "schedule_to_close"),
        [
            ("retried", None),
            ("deadline_failed", datetime(2020, 1, 1, tzinfo=UTC)),
        ],
    )
    async def test_mark_retry_wrong_worker_raises_on_both_arms(
        self,
        clean_jobs_app: JobsApp,
        arm: str,
        schedule_to_close: datetime | None,
    ) -> None:
        """Both ``mark_retry`` arms are fenced on ``locked_by_worker``.

        Why this needs its own test: ``mark_failed_or_retry`` routes on
        ``retry_delay is None`` alone, so the sibling wrong-worker test above
        - which passes ``None`` - only ever reaches ``mark_failed``.  Neither
        arm of the ``mark_retry`` CTE was covered by any wrong-worker test.

        The exposure is a double-execution, not a bookkeeping slip: a worker
        whose lease expired has had its job reclaimed by sweep 1 and
        re-dispatched to a *different* worker.  If its late
        ``mark_failed_or_retry`` were unfenced it would push that live
        attempt back to pending/scheduled, and the actor would run twice
        concurrently.  ``retry_delay`` past ``schedule_to_close`` takes the
        ``deadline_failed`` arm instead, which would clobber the live attempt
        into a terminal ``failed`` - so both arms are pinned here.
        """
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        wrong_worker = new_uuid()

        async with deps.worker_pool.acquire() as conn:
            # A registered worker, not a bare UUID: the scenario is a job the
            # sweep re-dispatched to a real second worker, and only a real
            # workers row lets an unfenced write land instead of tripping the
            # job_attempts FK - which would mask the fence failure as an
            # unrelated database error.
            await create_worker(conn, schema, wrong_worker)
            worker_id, job_id = await setup_running_job(
                conn,
                schema,
                attempt=1,
                max_attempts=3,
                retry_kind="transient",
                schedule_to_close=schedule_to_close,
            )
            before = await conn.fetchrow(
                "SELECT status, attempt, scheduled_at, locked_by_worker "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch) as exc_info:
            await backend.mark_failed_or_retry(
                job_id, wrong_worker, error_info, timedelta(seconds=30), attempt=1, claim_epoch=1
            )
        assert exc_info.value.actual == worker_id

        async with deps.worker_pool.acquire() as conn:
            after = await conn.fetchrow(
                "SELECT status, attempt, scheduled_at, locked_by_worker "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )

        assert before is not None and after is not None
        assert dict(after) == dict(before), (
            f"{arm} arm: a non-owning worker mutated the row it does not hold"
        )

    async def test_mark_failed_or_retry_missing_job_raises_with_none(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """When the job row doesn't exist at all, actual should be None."""
        backend = clean_jobs_app.backend
        worker_id = new_uuid()
        missing_job = new_job_id()

        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        with pytest.raises(WorkerOwnershipMismatch) as exc_info:
            await backend.mark_failed_or_retry(
                missing_job, worker_id, error_info, None, attempt=1, claim_epoch=1
            )
        assert exc_info.value.actual is None


# ── (PG side): PayloadValidationError write surface ────


class TestPayloadValidationErrorPG:
    """(PG side): PayloadValidationError path through
    mark_failed_or_retry. Verifies the write surface - the
    non-retryable classifier is enforced by the dispatch layer,
    not this write surface."""

    async def test_payload_validation_error_terminal_failure(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, max_attempts=1)

        raw_payload = {"bad": "data"}
        error_info = ErrorInfo(
            error_class="PayloadValidationError",
            error_message=str(raw_payload),
            error_traceback=None,
        )
        result = await backend.mark_failed_or_retry(
            job_id, worker_id, error_info, None, attempt=1, claim_epoch=1
        )

        assert result.status == "failed"
        assert result.error_class == "PayloadValidationError"
        assert str(raw_payload) in (result.error_message or "")

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
                job_id,
            )
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert attempts[0]["error_class"] == "PayloadValidationError"

        assert_has_event(events, "state_change", to_state="failed")


# ── Equivalence harness check ──────────────────────────────────


class TestEquivalence:
    """exercise both backends in the same test and assert final
    row state is identical (status, finished_at presence, attempt count,
    event count) for mark_succeeded and mark_failed_or_retry."""

    async def test_mark_succeeded_equivalence(
        self, clean_jobs_app: JobsApp, memory_jobs: InMemoryBackend
    ) -> None:
        # ── Memory backend ─────────────────────────────────────────
        mem_job_id, mem_worker = await enqueue_and_dispatch_memory(memory_jobs)
        mem_result = await memory_jobs.mark_succeeded(
            mem_job_id, mem_worker, {"ok": True}, attempt=1, claim_epoch=1
        )
        assert mem_result is not None
        mem_row = await memory_jobs.get(mem_job_id)
        mem_attempts = await memory_jobs.get_attempts(mem_job_id)
        mem_events = await memory_jobs.get_events(mem_job_id)

        # ── PG backend ───────────────────────────────────────────
        # Real enqueue + dispatch, exactly like the memory side: a claim
        # deliberately writes no job_events row (the events diet -
        # backend/_dispatch.py), so a fixture-injected claim event would
        # leave the PG stream one row ahead of anything the memory twin
        # can produce and break the event-count equivalence below.
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        pg_job_id, pg_worker = await enqueue_and_dispatch_pg(backend)

        pg_result = await backend.mark_succeeded(
            pg_job_id, pg_worker, {"ok": True}, attempt=1, claim_epoch=1
        )
        assert pg_result is not None

        async with deps.worker_pool.acquire() as conn:
            pg_row = await conn.fetchrow(f'SELECT * FROM "{schema}".jobs WHERE id = $1', pg_job_id)
            pg_attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', pg_job_id
            )
            pg_events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', pg_job_id
            )

        # ── Equivalence checks ────────────────────────────────────
        assert mem_row is not None
        assert pg_row is not None
        assert mem_row.status == pg_row["status"]
        assert mem_row.finished_at is not None
        assert pg_row["finished_at"] is not None
        assert len(mem_attempts) == len(pg_attempts)
        assert len(mem_events) == len(pg_events)

    async def test_mark_failed_or_retry_equivalence(
        self, clean_jobs_app: JobsApp, memory_jobs: InMemoryBackend
    ) -> None:
        # ── Memory backend ─────────────────────────────────────────
        mem_job_id, mem_worker = await enqueue_and_dispatch_memory(memory_jobs, max_attempts=1)
        error_info = ErrorInfo(
            error_class="ValueError",
            error_message="boom",
            error_traceback=None,
        )
        mem_row = await memory_jobs.mark_failed_or_retry(
            mem_job_id, mem_worker, error_info, None, attempt=1, claim_epoch=1
        )
        assert mem_row.status == "failed"
        mem_attempts = await memory_jobs.get_attempts(mem_job_id)
        mem_events = await memory_jobs.get_events(mem_job_id)

        # ── PG backend ───────────────────────────────────────────
        # Real enqueue + dispatch - see test_mark_succeeded_equivalence
        # for why a fixture-injected claim event cannot work here.
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        pg_job_id, pg_worker = await enqueue_and_dispatch_pg(backend, max_attempts=1)

        pg_row = await backend.mark_failed_or_retry(
            pg_job_id, pg_worker, error_info, None, attempt=1, claim_epoch=1
        )
        assert pg_row.status == "failed"

        async with deps.worker_pool.acquire() as conn:
            pg_attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', pg_job_id
            )
            pg_events = await conn.fetch(
                f'SELECT * FROM "{schema}".job_events WHERE job_id = $1', pg_job_id
            )

        # ── Equivalence checks ────────────────────────────────────
        assert mem_row.status == pg_row.status
        assert mem_row.finished_at is not None
        assert pg_row.finished_at is not None
        assert len(mem_attempts) == len(pg_attempts)
        assert len(mem_events) == len(pg_events)


# ── mark_snoozed refunds the claim's attempt increment ──────


class TestMarkSnoozedRefundsAttempt:
    """snooze refunds the claim's attempt increment - budget-free."""

    async def test_mark_snoozed_refunds_attempt(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, attempt=1)

        result = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT attempt, status FROM "{schema}".jobs WHERE id = $1', job_id
            )
        row = assert_job_status(row, "scheduled")
        # The refund returns the pre-claim value: 1 → 0.
        assert row["attempt"] == 0

    async def test_mark_snoozed_attempt_record_refunds_attempt(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, attempt=1)

        result = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT attempt, outcome FROM "{schema}".job_attempts WHERE job_id = $1',
                job_id,
            )
            row = await conn.fetchrow(
                f"SELECT attempt, snooze_count, rate_limit_blocked_count "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
        # The deferral's whole durable record is the row: attempt refunded
        # to its pre-claim value, the snooze counter incremented, no
        # attempt row.
        assert row is not None
        assert row["attempt"] == 0
        assert row["snooze_count"] == 1
        assert row["rate_limit_blocked_count"] == 0
        assert len(attempts) == 0


# ── mark_snoozed clears last_heartbeat_at ────────────────────────


class TestMarkSnoozedHeartbeat:
    """running→scheduled transition clears last_heartbeat_at."""

    async def test_mark_snoozed_clears_last_heartbeat_at(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

            pre = await conn.fetchrow(
                f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        assert pre is not None
        assert pre["last_heartbeat_at"] is not None

        result = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        assert row is not None
        assert row["last_heartbeat_at"] is None


# ── snooze-past-deadline guard ───────────────────────────────────


class TestMarkSnoozedDeadline:
    """snooze past schedule_to_close transitions to failed."""

    async def test_mark_snoozed_past_deadline_fails(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        close_at = datetime.now(UTC) + timedelta(seconds=5)

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, schedule_to_close=close_at)

        result = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result == "failed"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT status, error_class, error_message, finished_at, last_heartbeat_at "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        row = assert_job_terminal(row, "failed", error_class="DeadlineExceeded")
        assert row["error_message"] == "schedule_to_close reached before next dispatch"
        assert row["last_heartbeat_at"] is None
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert attempts[0]["error_class"] == "DeadlineExceeded"

    async def test_mark_snoozed_within_deadline_succeeds(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        close_at = datetime.now(UTC) + timedelta(seconds=30)

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, schedule_to_close=close_at)

        result = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=5), attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, error_class FROM "{schema}".jobs WHERE id = $1', job_id
            )
        row = assert_job_status(row, "scheduled")
        assert row["error_class"] is None


# ── outcome='reservation_denied' parameter ────────────────────────


class TestMarkSnoozedReservationDenied:
    """mark_snoozed with outcome='reservation_denied' reschedules the job on
    429 semantics: the retry budget is untouched, no terminal failure is
    written, and the denial is recorded only as the aggregated count on the
    row plus the metadata annotation - no attempt row (a denial is admission
    control, not an execution)."""

    async def test_mark_snoozed_outcome_reservation_denied(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        result = await backend.mark_snoozed(
            job_id,
            worker_id,
            timedelta(seconds=30),
            metadata_update={"awaiting": "reservation:gpu_pool"},
            outcome="reservation_denied",
            attempt=1,
            claim_epoch=1,
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
            row = await conn.fetchrow(
                f"SELECT metadata, rate_limit_blocked_count, snooze_count, attempt "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
        assert row is not None
        assert len(attempts) == 0
        assert row["rate_limit_blocked_count"] == 1
        assert row["snooze_count"] == 0
        # 429 semantics: the actor never ran, so the claim's attempt
        # increment is refunded and the budget is intact for the attempt
        # that eventually gets capacity.
        assert row["attempt"] == 0, (
            f"a denial must not consume the retry budget; got attempt={row['attempt']}"
        )

        metadata: object = row["metadata"]
        if isinstance(metadata, str):
            from taskq._json import loads

            metadata = loads(metadata)
        assert isinstance(metadata, dict) and metadata.get("awaiting") == "reservation:gpu_pool"

    async def test_mark_snoozed_reservation_denied_at_max_attempts_reschedules(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """A denial never spends retry budget and never terminalises a job.

        An admission denial is "come back later", exactly like an HTTP 429
        with Retry-After: the actor never ran, so nothing about the job was
        proven and nothing of its budget was used. A job already sitting at
        its last attempt must therefore still be rescheduled when a
        reservation is denied - not failed as MaxAttemptsExceeded - and its
        attempt counter must come back to the pre-claim value so the budget
        is intact for the attempt that eventually gets a slot. A queue or
        rate-limit misconfiguration must not be able to kill work that
        never got capacity; only the schedule-to-close deadline ends
        such a job, through the normal deadline path.

        The denial stays visible in the aggregated counter on the row, which
        is the only record a denial writes.
        """
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, attempt=1, max_attempts=1)

        result = await backend.mark_snoozed(
            job_id,
            worker_id,
            timedelta(seconds=30),
            outcome="reservation_denied",
            attempt=1,
            claim_epoch=1,
        )
        assert result == "scheduled", (
            "a denial at the last attempt must reschedule the job, not "
            f"terminalise it; got {result!r}"
        )

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT status, error_class, attempt, rate_limit_blocked_count "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert row is not None
        assert row["status"] == "scheduled"
        assert row["error_class"] is None, (
            "a denial by itself must never write a terminal error class; got "
            f"{row['error_class']!r}"
        )
        assert row["attempt"] == 0, (
            "a denial must not consume the retry budget: the claim's attempt "
            f"increment is refunded; got attempt={row['attempt']}"
        )
        assert row["rate_limit_blocked_count"] == 1, (
            "contention must stay observable through the aggregated denial "
            f"count on the row; got {row['rate_limit_blocked_count']}"
        )
        assert len(attempts) == 0, "a denial is admission control, not an execution"


# ── Idempotent noop: second call returns "noop" ────────────────────────


class TestMarkSnoozedIdempotent:
    """Second mark_snoozed call on an already-moved row returns 'noop'."""

    async def test_mark_snoozed_idempotent_returns_noop(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        result1 = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result1 == "scheduled"

        result2 = await backend.mark_snoozed(
            job_id, worker_id, timedelta(seconds=30), attempt=1, claim_epoch=1
        )
        assert result2 == "noop"

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert len(attempts) == 0


# ── mark_retry_after consume_budget=True increments attempt ──────


class TestMarkRetryAfterConsumeTrue:
    """mark_retry_after with consume_budget=True preserves attempt
    (dispatch CTE is the sole increment point), transitions to scheduled,
    and writes RetryAfter attempt row."""

    async def test_mark_retry_after_consume_budget_true_increments_attempt(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, attempt=1)

        result = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT attempt, status FROM "{schema}".jobs WHERE id = $1', job_id
            )
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        row = assert_job_status(row, "scheduled")
        assert row["attempt"] == 1
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "snoozed"
        assert attempts[0]["error_class"] == "RetryAfter"


# ── mark_retry_after consume_budget=False refunds attempt ──────


class TestMarkRetryAfterConsumeFalse:
    """mark_retry_after with consume_budget=False refunds the claim's
    attempt increment - same deferral contract as a Snooze."""

    async def test_mark_retry_after_consume_budget_false_refunds_attempt(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, attempt=1)

        result = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=False, attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT attempt, status FROM "{schema}".jobs WHERE id = $1', job_id
            )
        row = assert_job_status(row, "scheduled")
        # The refund returns the pre-claim value: 1 → 0.
        assert row["attempt"] == 0


# ── mark_retry_after max-attempts exceeded ──────────────────────


class TestMarkRetryAfterMaxAttempts:
    """mark_retry_after with exhausted budget transitions to failed."""

    async def test_mark_retry_after_max_attempts_exceeded_transitions_to_failed(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(
                conn, schema, max_attempts=3, retry_kind="transient", attempt=3
            )

        result = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=3, claim_epoch=3
        )
        assert result == "failed:MaxAttemptsExceeded"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT status, error_class, error_message, finished_at "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert_job_terminal(row, "failed", error_class="MaxAttemptsExceeded")
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert attempts[0]["error_class"] == "MaxAttemptsExceeded"

    async def test_mark_retry_after_indefinite_tier_ignores_max_attempts(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(
                conn, schema, max_attempts=2, retry_kind="indefinite", attempt=5
            )

        result = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=5, claim_epoch=5
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT status, attempt FROM "{schema}".jobs WHERE id = $1', job_id
            )
        row = assert_job_status(row, "scheduled")
        assert row["attempt"] == 5


# ── mark_retry_after past deadline ──────────────────────────────


class TestMarkRetryAfterDeadline:
    """mark_retry_after past schedule_to_close transitions to failed."""

    async def test_mark_retry_after_past_deadline_fails(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        close_at = datetime.now(UTC) + timedelta(seconds=5)

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema, schedule_to_close=close_at)

        result = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result == "failed:DeadlineExceeded"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT status, error_class, error_message, finished_at, last_heartbeat_at, attempt "
                f'FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        row = assert_job_terminal(row, "failed", error_class="DeadlineExceeded")
        assert row["error_message"] == "schedule_to_close reached before next dispatch"
        assert row["last_heartbeat_at"] is None
        assert row["attempt"] == 1
        assert len(attempts) == 1
        assert attempts[0]["outcome"] == "failed"
        assert attempts[0]["error_class"] == "DeadlineExceeded"


# ── Idempotent noop: second mark_retry_after returns "noop" ──────────────


class TestMarkRetryAfterIdempotent:
    """Second mark_retry_after call on an already-moved row returns 'noop'."""

    async def test_mark_retry_after_idempotent_returns_noop(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

        result1 = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result1 == "scheduled"

        result2 = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result2 == "noop"

        async with deps.worker_pool.acquire() as conn:
            attempts = await conn.fetch(
                f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
            )
        assert len(attempts) == 1


# ── mark_retry_after clears last_heartbeat_at ───────────────────────────


class TestMarkRetryAfterHeartbeat:
    """mark_retry_after clears last_heartbeat_at on running→scheduled."""

    async def test_mark_retry_after_clears_last_heartbeat_at(self, clean_jobs_app: JobsApp) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await setup_running_job(conn, schema)

            pre = await conn.fetchrow(
                f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        assert pre is not None
        assert pre["last_heartbeat_at"] is not None

        result = await backend.mark_retry_after(
            job_id, worker_id, timedelta(seconds=30), consume_budget=True, attempt=1, claim_epoch=1
        )
        assert result == "scheduled"

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT last_heartbeat_at FROM "{schema}".jobs WHERE id = $1', job_id
            )
        assert row is not None
        assert row["last_heartbeat_at"] is None


class TestMarkSucceededResultExpiryFallback:
    """result_expires_at resolution at completion against real PG:
    stored override → fallback literal ($7) → enqueue-time value.

    Regression tier for the cleared-result_ttl bug: with the stored
    override cleared to NULL, the terminal write must re-read the
    row's effective ttl (NULL -> the default), never keep the
    enqueue-pinned expiry — keeping it, a job that sits in the queue longer than
    its TTL completes already expired and the sweep eats its result
    milliseconds later.
    """

    async def _seed_cleared_ttl_and_aged_job(
        self,
        jobs_app: JobsApp,
        conn: "_Conn",
        *,
        ttl_seconds: float = 5.0,
        queue_wait_seconds: float = 45.0,
    ) -> tuple[object, object]:
        """Run the reported repro's setup: an operator sets then CLEARS the
        stored result_ttl override, and a running job whose
        result_expires_at is pinned in the past - the state the enqueue
        path leaves behind (enqueue_now + literal) after the job sat in
        the queue longer than its TTL."""
        from taskq.actor_config_ops import set_actor_config_capacity

        deps = jobs_app.deps
        schema = deps.settings.schema_name
        await set_actor_config_capacity(conn, "test_actor", result_ttl=ttl_seconds, schema=schema)
        row = await set_actor_config_capacity(conn, "test_actor", result_ttl=None, schema=schema)
        assert row is not None and row.result_ttl is None

        worker_id, job_id = await setup_running_job(conn, schema)
        await conn.execute(
            f'UPDATE "{schema}"."jobs" SET result_expires_at = now() + make_interval(secs => $1) WHERE id = $2',
            ttl_seconds - queue_wait_seconds,  # negative → pinned in the past
            job_id,
        )
        return worker_id, job_id

    async def test_cleared_result_ttl_falls_back_to_literal_at_completion(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await self._seed_cleared_ttl_and_aged_job(clean_jobs_app, conn)

        ttl = timedelta(seconds=5)
        ok = await backend.mark_succeeded(
            job_id, worker_id, {"ok": True}, fallback_result_ttl=ttl, attempt=1, claim_epoch=1
        )
        assert ok is not None

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT result, result_expires_at, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            assert row["result"] is not None
            # Expiry recomputed from completion (clock_timestamp() at the
            # write - it may lead finished_at = now() by statement
            # execution time): ≈ completion+5s, never 40s in the past.
            skew = row["result_expires_at"] - row["finished_at"]
            assert timedelta(seconds=4) < skew < timedelta(seconds=6)

            # The sweep must leave the result alone.
            swept = await backend.sweep_expired_results(conn, schema=schema)
            assert swept == 0
            row2 = await conn.fetchrow(f'SELECT result FROM "{schema}".jobs WHERE id = $1', job_id)
            assert row2 is not None and row2["result"] is not None

    async def test_cleared_result_ttl_without_fallback_is_reaped(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """Control: no fallback (a completing worker that has no literal)
        keeps the enqueue-pinned expiry - the old bug path - and the
        sweep reaps the result. Pins both what the fallback fixes and
        that the fix, not something else, is what saves the result."""
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, job_id = await self._seed_cleared_ttl_and_aged_job(clean_jobs_app, conn)

        ok = await backend.mark_succeeded(job_id, worker_id, {"ok": True}, attempt=1, claim_epoch=1)
        assert ok is not None

        async with deps.worker_pool.acquire() as conn:
            swept = await backend.sweep_expired_results(conn, schema=schema)
            assert swept == 1
            row = await conn.fetchrow(f'SELECT result FROM "{schema}".jobs WHERE id = $1', job_id)
            assert row is not None and row["result"] is None

    async def test_stored_result_ttl_wins_over_fallback_at_completion(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """Operator override (stored 300s) beats the worker's fallback
        literal (5s) for jobs completing after the override."""
        from taskq.actor_config_ops import set_actor_config_capacity

        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            await set_actor_config_capacity(conn, "test_actor", result_ttl=300.0, schema=schema)
            worker_id, job_id = await setup_running_job(conn, schema)
            await conn.execute(
                f'UPDATE "{schema}"."jobs" SET result_expires_at = now() - interval \'40 seconds\' WHERE id = $1',
                job_id,
            )

        ok = await backend.mark_succeeded(
            job_id,
            worker_id,
            {"ok": True},
            fallback_result_ttl=timedelta(seconds=5),
            attempt=1,
            claim_epoch=1,
        )
        assert ok is not None

        async with deps.worker_pool.acquire() as conn:
            row = await conn.fetchrow(
                f'SELECT result_expires_at, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None
            skew = row["result_expires_at"] - row["finished_at"]
            assert timedelta(seconds=299) < skew < timedelta(seconds=301)

    async def test_clock_timestamp_used_in_transactional_path(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """``clock_timestamp()`` not ``now()`` in the LOOP-scope
        transactional path: ``now()`` is frozen at transaction start, so
        an actor whose runtime exceeds its TTL would complete
        already-expired. ``clock_timestamp()`` is the wall-clock time the
        write executes.

        This test opens a transaction, sleeps past the TTL, then calls
        ``mark_succeeded_with_conn`` on the same connection - the
        LOOP-scope pattern. If the SQL used ``now()`` the expiry would
        be pinned at txn start (before the sleep) and the result would
        be immediately expired. With ``clock_timestamp()`` the expiry is
        computed at completion.

        Also asserts ``finished_at`` uses ``clock_timestamp()`` too - a
        long-running actor in the transactional path should record when
        it actually finished, not when the transaction started, so the
        two timestamp columns don't disagree by the full runtime.
        """
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        ttl_seconds = 2.0
        sleep_seconds = 3.0  # > ttl so now()-based expiry would be in the past

        async with (
            deps.worker_pool.acquire() as conn,
            conn.transaction(),
        ):
            worker_id, job_id = await setup_running_job(conn, schema)

            # Record the transaction start time as PG sees it.
            txn_start = await conn.fetchval("SELECT now()")

            # Sleep past the TTL - simulates a long-running actor.
            # now() stays frozen at txn_start; clock_timestamp() advances.
            await conn.execute(f"SELECT pg_sleep({sleep_seconds})")

            ok = await backend.mark_succeeded_with_conn(
                conn,
                job_id,
                worker_id,
                {"ok": True},
                fallback_result_ttl=timedelta(seconds=ttl_seconds),
                attempt=1,
                claim_epoch=1,
            )
            assert ok is not None

            row = await conn.fetchrow(
                f'SELECT result_expires_at, finished_at FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert row is not None

            finished_at: datetime = row["finished_at"]
            result_expires_at: datetime = row["result_expires_at"]

            # finished_at must be after the sleep, not frozen at txn
            # start. If it used now() it would equal txn_start.
            assert finished_at > txn_start + timedelta(seconds=sleep_seconds - 0.5)

            # result_expires_at must be ≈ finished_at + ttl, not
            # txn_start + ttl (which would be in the past).
            skew = result_expires_at - finished_at
            assert (
                timedelta(seconds=ttl_seconds - 0.5) < skew < timedelta(seconds=ttl_seconds + 0.5)
            )

            # The result must not be already expired.
            clock_now = await conn.fetchval("SELECT clock_timestamp()")
            assert result_expires_at > clock_now

    async def test_mark_failed_finished_at_uses_clock_timestamp_in_tx(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """``finished_at = now()`` in ``mark_failed`` is a latent bug: in a
        LOOP-scope transaction ``now()`` is frozen at txn start, so a
        long-running actor that fails would record the wrong completion
        time. All terminal-write SET clauses must use
        ``clock_timestamp()`` for the same reason ``mark_succeeded``
        does.

        This test runs the ``mark_failed`` SQL directly inside a
        long-lived transaction to prove the ``now()`` is wrong.
        """

        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        sql = backend._sql  # pyright: ignore[reportPrivateUsage]  # Why: test-only private access

        async with deps.worker_pool.acquire() as conn, conn.transaction():
            worker_id, job_id = await setup_running_job(conn, schema)
            txn_start = await conn.fetchval("SELECT now()")
            await conn.execute("SELECT pg_sleep(3)")

            # Execute the mark_failed SQL directly on the txn conn.
            # The trailing 1 is the attempt-epoch fence bind ($8) -
            # the seeded row is at attempt 1.
            rec = await conn.fetchrow(
                sql.mark_failed,
                job_id,
                worker_id,
                "TestError",
                "test",
                None,
                0,
                None,
                1,
                1,
            )
            assert rec is not None
            finished_at: datetime = rec["finished_at"]
            # If finished_at used now() it would be frozen at txn_start.
            assert finished_at > txn_start + timedelta(seconds=2)

    async def test_mark_snoozed_scheduled_at_uses_clock_timestamp_in_tx(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """``scheduled_at = now() + delay`` in ``mark_snoozed`` is
        inconsistent with the WHERE clause which already uses
        ``clock_timestamp() + delay`` to check the deadline. In a
        LOOP-scope transaction these would disagree: the deadline check
        uses wall-clock time but the scheduled_at is computed from
        txn-start time, so the job could be scheduled in the past
        relative to the deadline that was just checked.

        This test runs the snooze SQL directly inside a long-lived
        transaction to prove the ``now()`` in the SET clause is wrong.
        """
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name
        sql = backend._sql  # pyright: ignore[reportPrivateUsage]  # Why: test-only private access
        delay = timedelta(seconds=10)

        async with deps.worker_pool.acquire() as conn, conn.transaction():
            worker_id, job_id = await setup_running_job(conn, schema)
            txn_start = await conn.fetchval("SELECT now()")
            await conn.execute("SELECT pg_sleep(3)")

            rec = await conn.fetchrow(
                sql.mark_snoozed,
                job_id,
                worker_id,
                delay,
                None,
                0,
                None,
                "snoozed",
                # The fence binds: $8 the attempt epoch, $10 the claim
                # epoch - the seeded row is at attempt 1, claimed once
                # (the seeding helper stamps the epoch beside the
                # attempt).
                1,
                # $9 is the denial reason the caller reported. The statement
                # binds it on every path (the deadline arm's terminal event
                # reads it, the conditional detail build omits the key for a
                # non-denial exit), so a direct caller binds the same default
                # the backend's mark_snoozed binds for a plain actor snooze.
                "capacity",
                1,
            )
            assert rec is not None
            assert rec["outcome_branch"] == "snoozed"
            scheduled_at: datetime = rec["scheduled_at"]
            # If scheduled_at used now() it would be txn_start + delay,
            # but the deadline check used clock_timestamp() + delay.
            # The scheduled_at must be after txn_start + sleep + delay - 1s tolerance.
            assert scheduled_at > txn_start + timedelta(seconds=10)


# ── the caller-held-page mark's episode exits ──────────────────────────

_WORKFLOW_FLOW_ID = "01900000-0000-7000-8000-00000000cafe"


async def _seed_running_pair(conn: "_Conn", schema: str) -> tuple[object, object, object]:
    """A workflow-node row and a vanilla row, both claimed by one worker."""
    worker_id = new_uuid()
    await create_worker(conn, schema, worker_id)
    node_id = await create_running_job(conn, schema, worker_id, with_events=False)
    vanilla_id = await create_running_job(conn, schema, worker_id, with_events=False)
    return worker_id, node_id, vanilla_id


async def _seed_mark(
    conn: "_Conn",
    schema: str,
    job_id: object,
    *,
    workflow_node: bool,
    after_terminal: bool = False,
) -> None:
    """Stamp ``wf_caller_emit_hold`` on *job_id*, as the canonical workflow
    node shape when *workflow_node* (the gate every spender reads).

    ``after_terminal`` seeds the same node as an exempt
    ``wf_after_terminal_effect`` leaf, one of the two workflow shapes the
    generic retry still reaches (the other is ``loop.escalation``).
    """
    if workflow_node:
        metadata: dict[str, object] = {
            "flow_id": _WORKFLOW_FLOW_ID,
            "step_key": "source",
            "wf_caller_emit_hold": True,
        }
        if after_terminal:
            metadata["wf_after_terminal_effect"] = True
        await conn.execute(
            f'UPDATE "{schema}".jobs SET step_key = $2, fairness_key = $3, '
            "metadata = metadata || $4::jsonb WHERE id = $1",
            job_id,
            "source",
            _WORKFLOW_FLOW_ID,
            json.dumps(metadata),
        )
    else:
        await conn.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',
            job_id,
            '{"app_key": "kept", "wf_caller_emit_hold": true}',
        )


async def _metadata_of(conn: "_Conn", schema: str, job_id: object) -> dict[str, object]:
    raw = await conn.fetchval(f'SELECT metadata FROM "{schema}".jobs WHERE id = $1', job_id)
    return json.loads(raw) if isinstance(raw, str) else dict(raw)


class TestCallerPageMarkEpisodeExits:
    """The caller-held-page mark is spent by each transition that ends the
    claim's episode it belonged to — and never on a vanilla job row, whose
    metadata belongs to the application."""

    async def test_mark_interrupted_spends_the_mark_on_a_workflow_node_only(
        self, clean_jobs_app: JobsApp
    ) -> None:
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            worker_id, node_id, vanilla_id = await _seed_running_pair(conn, schema)
            await _seed_mark(conn, schema, node_id, workflow_node=True)
            await _seed_mark(conn, schema, vanilla_id, workflow_node=False)

            assert (
                await backend.mark_interrupted(
                    node_id, worker_id, attempt=1, hold=timedelta(0), claim_epoch=1
                )
                == "pending"
            )
            assert (
                await backend.mark_interrupted(
                    vanilla_id, worker_id, attempt=1, hold=timedelta(0), claim_epoch=1
                )
                == "pending"
            )

            node_meta = await _metadata_of(conn, schema, node_id)
            vanilla_meta = await _metadata_of(conn, schema, vanilla_id)

        assert "wf_caller_emit_hold" not in node_meta, node_meta
        assert node_meta["step_key"] == "source", node_meta
        assert vanilla_meta == {"app_key": "kept", "wf_caller_emit_hold": True}, vanilla_meta

    async def test_retry_job_spends_the_mark_on_an_after_terminal_leaf_only(
        self, clean_jobs_app: JobsApp
    ) -> None:
        """The generic retry's strip reaches the exempt workflow leaf, never vanilla.

        A graph node is refused by the ownership partition, while an exempt
        ``wf_after_terminal_effect`` leaf still re-arms here. Its stale
        caller-held-page mark is spent by that re-pend, while a vanilla job
        (whose metadata belongs to the application) keeps the coincidental key.
        """
        deps = clean_jobs_app.deps
        backend = clean_jobs_app.backend
        schema = deps.settings.schema_name

        async with deps.worker_pool.acquire() as conn:
            _, node_id, vanilla_id = await _seed_running_pair(conn, schema)
            await _seed_mark(conn, schema, node_id, workflow_node=True, after_terminal=True)
            await _seed_mark(conn, schema, vanilla_id, workflow_node=False)
            # An operator re-runs a row that came to rest in a terminal state;
            # the mark's strip rides that re-pend.
            await conn.execute(
                f'UPDATE "{schema}".jobs SET status = $2 WHERE id = ANY($1::uuid[])',
                [node_id, vanilla_id],
                "failed",
            )

        assert await backend.retry_job(node_id) is True
        assert await backend.retry_job(vanilla_id) is True

        async with deps.worker_pool.acquire() as conn:
            node_meta = await _metadata_of(conn, schema, node_id)
            vanilla_meta = await _metadata_of(conn, schema, vanilla_id)

        assert "wf_caller_emit_hold" not in node_meta, node_meta
        assert node_meta["step_key"] == "source", node_meta
        assert vanilla_meta == {"app_key": "kept", "wf_caller_emit_hold": True}, vanilla_meta

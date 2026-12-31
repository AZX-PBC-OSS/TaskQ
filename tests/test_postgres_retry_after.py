"""Integration tests for PostgresBackend mark_retry_after() and mark_snoozed()
multi-arm CTE branch selection.

Covers:
- mark_retry_after with consume_budget=True (three-arm CTE): snoozed,
  max_attempts_failed, deadline_failed, noop. This is a real execution
  the job spent an attempt on, so the retry budget governs it.
- mark_retry_after with consume_budget=False (two-arm CTE): snoozed,
  deadline_failed, attempt-not-incremented
- mark_snoozed (two-arm CTE): snoozed, deadline_failed, event/attempt
  row verification
- mark_snoozed under an admission denial outcome, which carries
  HTTP-429 semantics: never spends retry budget, never terminalises the
  job on its own, writes no per-denial audit rows, and stays visible
  only through the aggregated denial counter on the job row.
"""

# ruff: noqa: S608 Why: schema name validated by WorkerSettings.post_load against _IDENT_RE before reaching SQL; asyncpg has no parameter binding for identifiers; matches existing integration test pattern

from datetime import UTC, datetime, timedelta

import pytest

from taskq._ids import new_uuid
from taskq.backend._protocol import JobId
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.pg import create_running_job, create_worker

pytestmark = pytest.mark.integration


# ── mark_retry_after consume_budget=True (three-arm CTE) ────────────────


async def test_mark_retry_after_consume_budget_true_snoozed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """snoozed branch: job with retry budget remaining, schedule_to_close
    far in the future → transitions to 'scheduled'."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        consume_budget=True,
        attempt=1,
        claim_epoch=1,
    )
    assert result == "scheduled"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, attempt, locked_by_worker, lock_expires_at, finished_at, error_class FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "scheduled"
    assert row["attempt"] == 1  # attempt unchanged by snooze
    assert row["locked_by_worker"] is None
    assert row["lock_expires_at"] is None
    assert row["finished_at"] is None
    assert row["error_class"] is None

    # Two events: pending→running (from create_running_job) + running→scheduled (from mark_retry_after)
    assert len(events) == 2
    snooze_event = events[-1]
    assert snooze_event["kind"] == "state_change"
    detail = snooze_event["detail"]
    if isinstance(detail, str):
        from taskq._json import loads

        detail = loads(detail)
    assert detail["from_state"] == "running"
    assert detail["to_state"] == "scheduled"

    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "snoozed"
    assert attempts[0]["error_class"] == "RetryAfter"
    assert attempts[0]["worker_id"] == worker_id


async def test_mark_retry_after_consume_budget_true_zero_delay_goes_pending(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """snoozed branch with a ZERO delay: consuming RetryAfter(0) is the
    documented exemption to MIN_DEFERRAL_INTERVAL (constants.py: a
    consuming retry is a real execution bounded by the budget it spends,
    not a deferral competing for the head of the dispatch order), so the
    arm maps it to status 'pending' claimable at clock_timestamp(), the
    ``ELSE 'pending'`` half of the CASE. The non-consuming arm floors the
    same delay (pinned in test_mark_snoozed_boundary.py); this pin holds
    the consuming arm's exemption open so a future floor cannot silently
    close it, and the twin's matching behaviour
    (testing/_terminal.py: 0 → pending at now) stays honest."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
        )

    before = datetime.now(UTC)
    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(0),
        consume_budget=True,
        attempt=1,
        claim_epoch=1,
    )
    assert result == "scheduled"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, attempt, scheduled_at, locked_by_worker FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )

    assert row is not None
    assert row["status"] == "pending"
    # Zero delay: claimable from `now`, the monopolisation exemption the
    # budget's consumption pays for. (The row is not floorable here: a
    # 'pending' row has no scheduled_at deferral to read.)
    assert row["attempt"] == 1  # consuming: the claim's increment stands
    assert row["locked_by_worker"] is None
    assert (
        before - timedelta(seconds=5)
        <= row["scheduled_at"].replace(tzinfo=UTC)
        <= datetime.now(UTC) + timedelta(seconds=5)
    )


async def test_mark_retry_after_consume_budget_true_zero_delay_at_budget_fails(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The zero-delay exemption does not bypass the budget: a consuming
    RetryAfter(0) on a transient job at attempt >= max_attempts still
    takes the max_attempts_failed arm, it never reschedules."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=3,
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(0),
        consume_budget=True,
        attempt=3,
        claim_epoch=3,
    )
    assert result == "failed:MaxAttemptsExceeded"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "MaxAttemptsExceeded"


async def test_mark_retry_after_consume_budget_true_max_attempts_failed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """max_attempts_failed branch: transient job with attempt >= max_attempts
    → fails with MaxAttemptsExceeded."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=3,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        consume_budget=True,
        attempt=3,
        claim_epoch=3,
    )
    assert result == "failed:MaxAttemptsExceeded"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class, error_message, finished_at, locked_by_worker FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "MaxAttemptsExceeded"
    assert row["error_message"] == "retry budget exhausted"
    assert row["finished_at"] is not None
    assert row["locked_by_worker"] is None

    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "failed"
    assert attempts[0]["error_class"] == "MaxAttemptsExceeded"
    assert attempts[0]["worker_id"] == worker_id

    assert len(events) == 2
    fail_event = events[-1]
    assert fail_event["kind"] == "state_change"
    detail = fail_event["detail"]
    if isinstance(detail, str):
        from taskq._json import loads

        detail = loads(detail)
    assert detail["from_state"] == "running"
    assert detail["to_state"] == "failed"
    assert detail["error_class"] == "MaxAttemptsExceeded"


async def test_mark_retry_after_consume_budget_true_noop_for_cancel_at_budget_in_window(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """An in-flight cancel on a budget-exhausted job whose deadline has NOT
    lapsed no-ops the consuming deferral: the cancelled arm only owns
    lapsed-deadline rows, so the max_attempts arm's own cancel_phase = 0
    conjunct is what keeps the row 'running' for the cancel ladder instead
    of stamping MaxAttemptsExceeded on a cancel in flight."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=3,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )
        await conn.execute(
            f'UPDATE "{schema}".jobs SET cancel_phase = 1, '
            "cancel_requested_at = clock_timestamp() WHERE id = $1",
            job_id,
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        consume_budget=True,
        attempt=3,
        claim_epoch=3,
    )
    assert result == "noop", (
        "a budget-exhausted in-window cancel was terminalised by the "
        "max_attempts arm instead of left for the cancel ladder"
    )

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT status::text AS status, cancel_phase::int AS cancel_phase, "
            f'error_class FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempt_rows = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )

    assert row is not None
    assert row["status"] == "running"
    assert row["cancel_phase"] == 1
    assert row["error_class"] is None
    assert int(attempt_rows) == 0


async def test_mark_retry_after_consume_budget_true_deadline_failed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """deadline_failed branch: schedule_to_close in the past takes priority
    over retry budget → fails with DeadlineExceeded."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    # schedule_to_close is in the past; even though budget remains (attempt=1, max=3),
    # the deadline arm should fire because now() + delay > schedule_to_close
    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) - timedelta(seconds=60),
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=30),
        consume_budget=True,
        attempt=1,
        claim_epoch=1,
    )
    assert result == "failed:DeadlineExceeded"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class, error_message, finished_at FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "DeadlineExceeded"
    assert row["error_message"] == "schedule_to_close reached before next dispatch"
    assert row["finished_at"] is not None

    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "failed"
    assert attempts[0]["error_class"] == "DeadlineExceeded"
    assert attempts[0]["worker_id"] == worker_id

    assert len(events) == 2
    fail_event = events[-1]
    assert fail_event["kind"] == "state_change"
    detail = fail_event["detail"]
    if isinstance(detail, str):
        from taskq._json import loads

        detail = loads(detail)
    assert detail["from_state"] == "running"
    assert detail["to_state"] == "failed"
    assert detail["error_class"] == "DeadlineExceeded"


async def test_mark_retry_after_consume_budget_true_deadline_wins_over_budget(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Arm arbitration when both gates lapse at once: a consuming
    RetryAfter whose delay lands past schedule_to_close on a job whose
    attempt is already at max_attempts. The max_attempts arm's own
    deadline conjunct (delay <= schedule_to_close) refuses it first, so
    the deadline arm owns the row: the stamp is DeadlineExceeded, never
    MaxAttemptsExceeded. Pins the arm ORDER - a reorder silently flips
    the terminal taxonomy and the hook exception the job's consumers
    see."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=3,
            schedule_to_close=datetime.now(UTC) + timedelta(seconds=30),
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(hours=1),  # lands past schedule_to_close
        consume_budget=True,
        attempt=3,
        claim_epoch=3,
    )
    assert result == "failed:DeadlineExceeded"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "DeadlineExceeded"


async def test_mark_retry_after_consume_budget_true_noop(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Concurrency guard: calling mark_retry_after on a job already moved
    to 'succeeded' by another worker returns 'noop'."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
        )
        # Simulate another worker having already completed the job
        await conn.execute(
            f'UPDATE "{schema}".jobs SET status = $1, locked_by_worker = NULL, lock_expires_at = NULL, finished_at = now() WHERE id = $2',
            "succeeded",
            job_id,
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        consume_budget=True,
        attempt=1,
        claim_epoch=1,
    )
    assert result == "noop"

    # Verify the job is still succeeded
    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(f'SELECT status FROM "{schema}".jobs WHERE id = $1', job_id)

    assert row is not None
    assert row["status"] == "succeeded"


# ── mark_retry_after consume_budget=False (two-arm CTE) ──────────────────


async def test_mark_retry_after_no_consume_snoozed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """snoozed branch with consume_budget=False: schedule_to_close in the
    future → transitions to 'scheduled'."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        consume_budget=False,
        attempt=1,
        claim_epoch=1,
    )
    assert result == "scheduled"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, attempt, max_attempts, snooze_count, rate_limit_blocked_count, error_class FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "scheduled"
    assert row["attempt"] == 0
    # consume_budget=False does not touch the ceiling: the claim's
    # attempt increment is refunded and the deferral is counted on the
    # row's snooze counter instead.
    assert row["max_attempts"] == 3
    assert row["snooze_count"] == 1
    assert row["rate_limit_blocked_count"] == 0
    assert row["error_class"] is None

    # A non-consuming deferral is not an execution: no attempt row, and
    # the only event is create_running_job's pending→running seed.
    assert len(attempts) == 0
    assert len(events) == 1
    assert events[0]["kind"] == "state_change"


async def test_mark_retry_after_no_consume_deadline_failed(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """deadline_failed branch with consume_budget=False: schedule_to_close
    in the past → fails with DeadlineExceeded."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) - timedelta(seconds=60),
        )

    result = await backend.mark_retry_after(
        JobId(job_id),
        worker_id,
        timedelta(seconds=30),
        consume_budget=False,
        attempt=1,
        claim_epoch=1,
    )
    assert result == "failed:DeadlineExceeded"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class, error_message, finished_at FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "DeadlineExceeded"
    assert row["error_message"] == "schedule_to_close reached before next dispatch"
    assert row["finished_at"] is not None

    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "failed"
    assert attempts[0]["error_class"] == "DeadlineExceeded"

    assert len(events) == 2
    fail_event = events[-1]
    assert fail_event["kind"] == "state_change"
    detail = fail_event["detail"]
    if isinstance(detail, str):
        from taskq._json import loads

        detail = loads(detail)
    assert detail["from_state"] == "running"
    assert detail["to_state"] == "failed"
    assert detail["error_class"] == "DeadlineExceeded"


async def test_mark_retry_after_consume_budget_true_attempt_not_incremented(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """After snoozed branch with consume_budget=True, the attempt count on
    the jobs row is unchanged (dispatch CTE is the sole increment point)."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=10,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )

    for cycle in range(3):
        # Capture attempt before mark_retry_after
        async with deps.worker_pool.acquire() as conn:
            before = await conn.fetchrow(
                f'SELECT attempt, claim_epoch FROM "{schema}".jobs WHERE id = $1',
                job_id,
            )
            assert before is not None
            expected_attempt = before["attempt"]
            expected_epoch = before["claim_epoch"]

        # The attempt-epoch fence: the write carries the row's current
        # attempt (the re-dispatch below increments it every cycle).
        result = await backend.mark_retry_after(
            JobId(job_id),
            worker_id,
            timedelta(seconds=1),
            consume_budget=True,
            attempt=expected_attempt,
            claim_epoch=expected_epoch,
        )
        assert result == "scheduled"

        # Verify attempt unchanged by mark_retry_after itself
        async with deps.worker_pool.acquire() as conn:
            after = await conn.fetchrow(
                f'SELECT attempt FROM "{schema}".jobs WHERE id = $1', job_id
            )
            assert after is not None
            assert after["attempt"] == expected_attempt, (
                f"cycle {cycle}: attempt changed from {expected_attempt} to {after['attempt']}"
            )

        # Re-dispatch to move back to running for next cycle
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(
                f"""UPDATE "{schema}".jobs
                SET status = 'running',
                    attempt = attempt + 1,
                    locked_by_worker = $1,
                    lock_expires_at = now() + interval '60 seconds',
                    started_at = now(),
                    last_heartbeat_at = now()
                WHERE id = $2""",
                worker_id,
                job_id,
            )

    # After 3 snooze + re-dispatch cycles, attempt should be 4
    # (initial=1 + 3 dispatch increments)
    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(f'SELECT attempt FROM "{schema}".jobs WHERE id = $1', job_id)
    assert row is not None
    assert row["attempt"] == 4

    # Verify all attempts are recorded
    attempts = await backend.get_attempts(job_id)
    assert len(attempts) == 3
    for a in attempts:
        assert a.outcome == "snoozed"
        assert a.error_class == "RetryAfter"


# ── mark_snoozed two-arm CTE ─────────────────────────────────────────────


async def test_mark_snoozed_snoozed_branch(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """snoozed branch: schedule_to_close in the future → transitions to
    'scheduled'."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )

    result = await backend.mark_snoozed(
        JobId(job_id), worker_id, timedelta(seconds=5), attempt=1, claim_epoch=1
    )
    assert result == "scheduled"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, attempt, max_attempts, snooze_count, rate_limit_blocked_count, error_class, locked_by_worker FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "scheduled"
    assert row["attempt"] == 0  # the snooze refunds the claim's increment
    assert row["max_attempts"] == 3  # the ceiling is a bound, not a counter
    assert row["snooze_count"] == 1
    assert row["rate_limit_blocked_count"] == 0
    assert row["error_class"] is None
    assert row["locked_by_worker"] is None

    # A snooze is a deferral, not an execution: no attempt row, and the
    # only event is create_running_job's pending→running seed.
    assert len(attempts) == 0
    assert len(events) == 1
    assert events[0]["kind"] == "state_change"


async def test_mark_snoozed_deadline_failed_branch(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """deadline_failed branch: schedule_to_close in the past → fails with
    DeadlineExceeded."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) - timedelta(seconds=60),
        )

    result = await backend.mark_snoozed(
        JobId(job_id), worker_id, timedelta(seconds=5), attempt=1, claim_epoch=1
    )
    assert result == "failed"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class, error_message, finished_at FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "DeadlineExceeded"
    assert row["error_message"] == "schedule_to_close reached before next dispatch"
    assert row["finished_at"] is not None

    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "failed"
    assert attempts[0]["error_class"] == "DeadlineExceeded"
    assert attempts[0]["worker_id"] == worker_id

    assert len(events) == 2
    fail_event = events[-1]
    assert fail_event["kind"] == "state_change"
    detail = fail_event["detail"]
    if isinstance(detail, str):
        from taskq._json import loads

        detail = loads(detail)
    assert detail["from_state"] == "running"
    assert detail["to_state"] == "failed"
    assert detail["error_class"] == "DeadlineExceeded"


async def test_mark_snoozed_job_events_and_attempts_both_branches(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Verification: job_events and job_attempts rows are written correctly
    for each branch of mark_snoozed (snoozed vs deadline_failed)."""
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name

    async with deps.worker_pool.acquire() as conn:
        # ── snoozed branch job ──
        worker_s = new_uuid()
        await create_worker(conn, schema, worker_s)
        snoozed_job_id = await create_running_job(
            conn,
            schema,
            worker_s,
            max_attempts=5,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) + timedelta(hours=1),
        )

        # ── deadline_failed branch job ──
        worker_d = new_uuid()
        await create_worker(conn, schema, worker_d)
        deadline_job_id = await create_running_job(
            conn,
            schema,
            worker_d,
            max_attempts=5,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=datetime.now(UTC) - timedelta(seconds=60),
        )

    # Exercise both branches
    result_s = await backend.mark_snoozed(
        JobId(snoozed_job_id), worker_s, timedelta(seconds=5), attempt=1, claim_epoch=1
    )
    result_d = await backend.mark_snoozed(
        JobId(deadline_job_id), worker_d, timedelta(seconds=5), attempt=1, claim_epoch=1
    )
    assert result_s == "scheduled"
    assert result_d == "failed"

    async with deps.worker_pool.acquire() as conn:
        # ── Check snoozed branch rows ──
        s_row = await conn.fetchrow(
            f'SELECT status, attempt, max_attempts FROM "{schema}".jobs WHERE id = $1',
            snoozed_job_id,
        )
        s_attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', snoozed_job_id
        )
        s_events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            snoozed_job_id,
        )

        assert s_row is not None
        assert s_row["status"] == "scheduled"
        assert s_row["attempt"] == 0  # the snooze refunds the claim's increment
        assert s_row["max_attempts"] == 5  # the ceiling is a bound, not a counter

        # The snoozed branch writes no rows: no attempt, and the only
        # event is create_running_job's pending→running seed.
        assert len(s_attempts) == 0

        assert len(s_events) == 1
        assert s_events[0]["kind"] == "state_change"

        # ── Check deadline_failed branch rows ──
        d_row = await conn.fetchrow(
            f'SELECT status, error_class, finished_at FROM "{schema}".jobs WHERE id = $1',
            deadline_job_id,
        )
        d_attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', deadline_job_id
        )
        d_events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            deadline_job_id,
        )

        assert d_row is not None
        assert d_row["status"] == "failed"
        assert d_row["error_class"] == "DeadlineExceeded"
        assert d_row["finished_at"] is not None

        assert len(d_attempts) == 1
        assert d_attempts[0]["outcome"] == "failed"
        assert d_attempts[0]["error_class"] == "DeadlineExceeded"
        assert d_attempts[0]["error_message"] == "schedule_to_close reached before next dispatch"
        assert d_attempts[0]["worker_id"] == worker_d
        assert d_attempts[0]["started_at"] is not None
        assert d_attempts[0]["duration_ms"] is not None

        assert len(d_events) == 2
        d_fail_event = d_events[-1]
        assert d_fail_event["kind"] == "state_change"
        d_detail = d_fail_event["detail"]
        if isinstance(d_detail, str):
            from taskq._json import loads

            d_detail = loads(d_detail)
        assert d_detail["from_state"] == "running"
        assert d_detail["to_state"] == "failed"
        assert d_detail["error_class"] == "DeadlineExceeded"


# ── mark_snoozed under an admission denial: 429 semantics ───────────────


@pytest.mark.parametrize("outcome", ["rate_limit_denied", "reservation_denied"])
async def test_admission_denial_never_terminally_fails_an_exhausted_job(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    outcome: str,
) -> None:
    """An admission denial is "come back later", not a failure: a job
    that never got a slot is rescheduled however many times it is
    denied, even at attempt >= max_attempts and with no
    schedule_to_close to bound it.

    Why it matters: a denial says nothing about the job, only about the
    system's capacity at that instant. Letting one spend the retry
    budget means a rate-limit or reservation pool sized too small can
    terminally kill work that would have run perfectly, and the
    operator's only signal is jobs dying with an error class that
    claims the actor ran and failed. Capacity pressure must degrade to
    waiting, never to data loss.
    """
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=3,
            schedule_to_close=None,
        )

    result = await backend.mark_snoozed(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        outcome=outcome,  # pyright: ignore[reportArgumentType]
        attempt=3,
        claim_epoch=3,
    )
    assert result == "scheduled", (
        "a denied job has no budget to spend: admission control must reschedule it, not fail it"
    )

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, attempt, max_attempts, error_class, finished_at, rate_limit_blocked_count FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )

    assert row is not None
    assert row["status"] == "scheduled"
    assert row["error_class"] is None
    assert row["finished_at"] is None
    # The denial neither spends nor extends the budget: it refunds the
    # claim's attempt increment (greatest(attempt - 1, 0)), returning the
    # row to the attempt it held before this dispatch claimed it. The gap
    # `max_attempts - attempt` is exactly what it was before the claim, so
    # a job denied without bound never walks its attempt counter toward
    # max_attempts or the smallint ceiling.
    assert row["attempt"] == 2
    assert row["max_attempts"] == 3
    assert row["rate_limit_blocked_count"] == 1


@pytest.mark.parametrize("retry_kind", ["transient", "non_retryable"])
async def test_repeated_admission_denials_reschedule_without_bound(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
    retry_kind: str,
) -> None:
    """Denials are survivable indefinitely: a job held out of a
    saturated bucket keeps being rescheduled for as long as the
    saturation lasts, whatever its retry tier, and the only thing that
    moves is the aggregated denial counter on its row.

    Why it matters: a bucket can stay full longer than any retry budget
    is deep. If the Nth denial behaved differently from the first, the
    job's survival would depend on how long the outage happened to run,
    which is exactly the misconfiguration-kills-work failure the 429
    contract exists to prevent. The counter is also the only remaining
    signal of that contention, since a denial writes no audit rows, so
    it has to accumulate across every one of them.
    """
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=2,
            retry_kind=retry_kind,
            attempt=2,
            schedule_to_close=None,
        )

    # Each cycle mirrors one real claim→denial round: mark_snoozed refunds
    # the claim's attempt increment (greatest(attempt - 1, 0)), and the
    # raw re-claim below plays the dispatcher's own increment before the
    # next denial - the attempt oscillates between N and N+1 and never
    # walks toward max_attempts or the smallint ceiling, however many
    # denials occur.
    denials = 5
    claimed_attempt = 2
    # Each simulated re-claim advances the epoch beside the attempt: a
    # real dispatch bumps both, and only the attempt is refunded.
    claimed_epoch = 2
    for cycle in range(denials):
        result = await backend.mark_snoozed(
            JobId(job_id),
            worker_id,
            timedelta(seconds=1),
            outcome="rate_limit_denied",
            attempt=claimed_attempt,
            claim_epoch=claimed_epoch,
        )
        assert result == "scheduled", f"denial {cycle + 1} must reschedule, not terminalise"

        # Re-claim: a real dispatch increments attempt exactly as the
        # initial claim did, re-admitting the refunded row.
        claimed_attempt += 1
        claimed_epoch += 1
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(
                f"""UPDATE "{schema}".jobs
                SET status = 'running',
                    attempt = $3,
                    claim_epoch = $4,
                    locked_by_worker = $1,
                    lock_expires_at = now() + interval '60 seconds',
                    started_at = now(),
                    last_heartbeat_at = now()
                WHERE id = $2""",
                worker_id,
                job_id,
                claimed_attempt,
                claimed_epoch,
            )

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT attempt, max_attempts, rate_limit_blocked_count, snooze_count FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )

    assert row is not None
    assert row["attempt"] == claimed_attempt
    assert row["max_attempts"] == 2
    assert row["snooze_count"] == 0  # a denial is not a voluntary deferral
    assert row["rate_limit_blocked_count"] == denials, (
        "contention is only visible through the aggregated denial "
        "counter, so every denial must be counted on the job row"
    )


async def test_admission_denial_writes_no_attempt_or_event_rows(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A denial leaves no per-denial audit trail: no job_attempts row
    and no job_events row, however many times the job is denied.

    Why it matters: a job held behind a saturated bucket can be denied
    thousands of times, and one audit row per denial is an unbounded
    growth vector on the two highest-volume tables in the schema.
    Admission control is not an execution, so it has nothing to record
    per occurrence; the aggregated counter on the job row carries the
    contention signal instead.
    """
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=1,
            retry_kind="transient",
            attempt=1,
            schedule_to_close=None,
        )

    # mark_snoozed refunds the claim's attempt increment on every denial;
    # the raw re-claim below plays the dispatcher's own increment, exactly
    # as test_repeated_admission_denials_reschedule_without_bound does.
    claimed_attempt = 1
    # The epoch rides the re-claims beside the attempt: a real dispatch
    # bumps both, and only the attempt is refunded.
    claimed_epoch = 1
    for _ in range(3):
        assert (
            await backend.mark_snoozed(
                JobId(job_id),
                worker_id,
                timedelta(seconds=1),
                outcome="reservation_denied",
                attempt=claimed_attempt,
                claim_epoch=claimed_epoch,
            )
            == "scheduled"
        )
        claimed_attempt += 1
        claimed_epoch += 1
        async with deps.worker_pool.acquire() as conn:
            await conn.execute(
                f"""UPDATE "{schema}".jobs
                SET status = 'running',
                    attempt = $3,
                    claim_epoch = $4,
                    locked_by_worker = $1,
                    lock_expires_at = now() + interval '60 seconds',
                    started_at = now(),
                    last_heartbeat_at = now()
                WHERE id = $2""",
                worker_id,
                job_id,
                claimed_attempt,
                claimed_epoch,
            )

    async with deps.worker_pool.acquire() as conn:
        attempts = await conn.fetch(
            f'SELECT * FROM "{schema}".job_attempts WHERE job_id = $1', job_id
        )
        events = await conn.fetch(
            f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY occurred_at',
            job_id,
        )
        row = await conn.fetchrow(
            f'SELECT rate_limit_blocked_count FROM "{schema}".jobs WHERE id = $1', job_id
        )

    assert len(attempts) == 0
    # Only create_running_job's pending→running seed.
    assert len(events) == 1
    assert row is not None
    assert row["rate_limit_blocked_count"] == 3


async def test_admission_denial_past_schedule_to_close_fails_on_the_deadline_path(
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The schedule-to-close deadline is the one thing that terminates a
    perpetually denied job, and it fails it as DeadlineExceeded through
    the ordinary deadline path.

    Why it matters: "rescheduled indefinitely" needs a floor that is
    honest about why the job died. The deadline is the operator's own
    statement of how long the work stays worth doing, so a job that ran
    out of that window reports DeadlineExceeded - never an error class
    asserting the actor ran and exhausted its retries, which would send
    whoever reads it looking for a bug in code that never executed.
    """
    deps = clean_jobs_app.deps
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        job_id = await create_running_job(
            conn,
            schema,
            worker_id,
            max_attempts=3,
            retry_kind="transient",
            attempt=3,
            schedule_to_close=datetime.now(UTC) - timedelta(seconds=60),
        )

    result = await backend.mark_snoozed(
        JobId(job_id),
        worker_id,
        timedelta(seconds=5),
        outcome="rate_limit_denied",
        attempt=3,
        claim_epoch=3,
    )
    assert result == "failed"

    async with deps.worker_pool.acquire() as conn:
        row = await conn.fetchrow(
            f'SELECT status, error_class, error_message, finished_at FROM "{schema}".jobs WHERE id = $1',
            job_id,
        )

    assert row is not None
    assert row["status"] == "failed"
    assert row["error_class"] == "DeadlineExceeded"
    assert row["error_message"] == "schedule_to_close reached before next dispatch"
    assert row["finished_at"] is not None

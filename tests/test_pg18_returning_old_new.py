"""The core retry and cancel statements take pre-update values from the locked
row (PG 18 ``RETURNING OLD``), against real PostgreSQL.

The defect these pins exist for is a Read Committed visibility one. A
statement that recovers a pre-update value from an unlocked pre-read CTE
(``SELECT ... FROM jobs WHERE id = ...``) sees only the statement's
snapshot. When a concurrent transaction commits a ``scheduled -> pending``
wake against the same row after that snapshot and before the UPDATE takes
the row lock, the UPDATE's EPQ re-check accepts the row on its NEW version
(``pending`` still matches the arm) and mutates it, while the CTE still
reports the stale ``scheduled``. The audit record then names a status the
row never had when the cancel reached it.

PG 18's ``RETURNING OLD.<col>`` closes that by construction: ``OLD`` is the
row version the row lock actually handed the write, so it is post-EPQ by
definition. These tests build the race deterministically (the same
interposition point ``tests/test_rt_cancel_window_race.py`` uses): a second
connection holds the row lock with an UNCOMMITTED wake, the cancel statement
parks on that lock - provably after its own snapshot, observed through a
database-scoped ``pg_stat_activity`` poll - and the wake's COMMIT then lands
between the snapshot and the row lock.

The public ``write_cancel_request`` probes cover both EPQ directions: a
``scheduled -> pending`` wake must be truthful in the event, and a
``pending -> running`` claim must reselect the cooperative arm rather than
terminalising the live claim. ``test_cancel_where_records_the_post_epq_status_it_cancelled``
covers the bulk pending/scheduled arm and
``test_deregister_cancel_records_the_post_epq_status_it_cancelled`` the actor
deregistration drain - the two statements whose pre-read CTE was unlocked.
The same race is pinned for the retry path: ``mark_retry``'s attempt ledger
stamps the claim-time due time, which
``test_mark_retry_records_the_post_epq_due_time`` races a concurrent
reschedule against.

The workflow terminal mark and the PG token bucket (Track 3 / Task 5) take the
same conversion in two different shapes. ``TERMINAL_MARK_SQL`` reports the
reservation width it charges from the write's own ``OLD.metadata``;
``test_terminal_mark_captures_the_post_epq_reservation_width`` stages the
metadata rewrite that an unlocked pre-read loses, and
``test_terminal_mark_refuses_a_malformed_reservation_width`` keeps the
capture's fail-closed validation pinned where it now lives. The token bucket's
``INSERT … ON CONFLICT DO UPDATE`` computes its allow/deny verdict in
``RETURNING`` over ``OLD.state`` - which is all-NULL on the INSERT arm, so one
expression covers the cold-start decision and the conflict arm - and persists
no decision key; the durable key set and the exact cold-start/exhausted/refill
verdicts are pinned on real PostgreSQL in
``tests/test_ratelimit_token_bucket_pg.py``.

The maintenance sweeps take the same pre-update values from their write's own
``OLD`` row. Their windowing CTEs already lock their rows (``FOR UPDATE SKIP
LOCKED``), so unlike ``cancel_where`` there is no unlocked pre-read to race:
their observable contract is that the audit record names the status and due
time the write actually replaced, which
``test_deadline_sweep_records_the_status_and_due_time_it_replaced`` and
``test_scheduled_to_pending_logs_the_status_the_promotion_replaced`` pin.
"""

from __future__ import annotations

import asyncio
import json as _json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest
import structlog

from taskq._ids import new_uuid
from taskq.actor_config import ActorConfig
from taskq.actor_config_ops import deregister_actor
from taskq.backend._cancel_bulk import _cancel_where
from taskq.backend._protocol import ErrorInfo, JobFilter, JobId, ScheduleCreateArgs
from taskq.backend._sweeps import (
    sweep_deadline_exceeded,
    sweep_expired_locks,
    sweep_scheduled_to_pending,
)
from taskq.testing.assertions import parse_detail
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.pg import create_pending_job, create_running_job, create_worker
from taskq.worker.heartbeat import isolate_self
from taskq.worker.startup import sync_actor_config
from taskq.workflows.engine import render_workflow_sql

pytestmark = pytest.mark.integration

_WAKE_TAG = "pg18-old-new-wake"
_CANCEL_ACTOR = "pg18_old_new_cancel"
_DEREGISTER_ACTOR = "pg18_old_new_actor"


async def _seed_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str,
    actor: str,
    tags: tuple[str, ...],
) -> UUID:
    """One job, due in the past, tagged for the statement's filter."""
    job_id = new_uuid()
    await conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller; every value below is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, tags) "
        f"VALUES ($1, $2, 'default', '{{}}'::jsonb, $3::\"{schema}\".job_status, 3, 'transient', "
        "clock_timestamp() - interval '10 seconds', $4::text[])",
        job_id,
        actor,
        status,
        list(tags),
    )
    return job_id


async def _wake_scheduled_row_uncommitted(
    pg_dsn: str,
    schema: str,
    job_id: UUID,
) -> tuple[asyncpg.Connection, Any]:
    """Take *job_id*'s row lock by committing-nowhere ``scheduled -> pending``.

    The status transition is the one every wake path performs
    (``workflows/_sql_finalize.EMIT_BACKPRESSURE_WAKE_SQL``'s core, and the
    pending landings of the deferral/interrupt arms). Returns the open
    connection and transaction; the caller COMMITs once the cancel statement
    has parked on the lock, which is what lands the race.
    """
    waker = await asyncpg.connect(pg_dsn)
    wake_tx = waker.transaction()
    await wake_tx.start()
    tag = await waker.execute(
        f"UPDATE \"{schema}\".jobs SET status = 'pending', "  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        "scheduled_at = clock_timestamp() WHERE id = $1 AND status = 'scheduled'",
        job_id,
    )
    assert tag == "UPDATE 1", "the wake must take a still-scheduled row"
    return waker, wake_tx


async def _wait_for_parked_statement(
    conn: asyncpg.Connection,
    *,
    query_marker: str = "%matching AS MATERIALIZED%",
    budget: float = 10.0,
) -> None:
    """Block until the statement matching *query_marker* is parked on a row
    lock.

    Scoped to THIS database (every xdist worker has its own database on the
    invocation's shared container) and to the driving statement's own shape,
    the same gate ``test_rt_cancel_window_race.py`` documents. Parking on the
    lock is what proves the statement already took its snapshot: the racing
    writer's commit then lands strictly between that snapshot and the row
    lock. The marker must appear in the first kilobyte of the statement's
    text - ``pg_stat_activity`` truncates ``query`` at
    ``track_activity_query_size``.
    """
    deadline = asyncio.get_running_loop().time() + budget
    while asyncio.get_running_loop().time() < deadline:
        parked: int = await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND state = 'active' "
            "AND pid <> pg_backend_pid() "
            "AND query LIKE $1",
            query_marker,
        )
        if parked:
            return
        await asyncio.sleep(0.02)
    pytest.fail(f"the {query_marker} statement never parked on the racing writer's lock")


async def _state_change_detail(
    conn: asyncpg.Connection,
    schema: str,
    job_id: UUID,
) -> dict[str, object]:
    detail = await conn.fetchval(
        f"SELECT detail FROM \"{schema}\".job_events WHERE job_id = $1 AND kind = 'state_change'",  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        job_id,
    )
    assert detail is not None, "the cancel must record its state_change event"
    return parse_detail(detail)


async def test_write_cancel_request_records_the_post_epq_status_it_cancelled(
    clean_pg_conn: asyncpg.Connection,
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The public single-job cancel must audit the locked row, not its
    statement snapshot, when a scheduled row is woken while cancel waits.
    """
    schema = module_pg_schema.schema_name
    job_id = await _seed_job(
        clean_pg_conn, schema, status="scheduled", actor=_CANCEL_ACTOR, tags=(_WAKE_TAG,)
    )

    waker, wake_tx = await _wake_scheduled_row_uncommitted(module_pg_schema.pg_dsn, schema, job_id)
    try:
        cancel_task = asyncio.create_task(
            clean_jobs_app.backend.write_cancel_request(job_id, "operator")
        )
        await _wait_for_parked_statement(clean_pg_conn, query_marker="%upd AS (%")
        await wake_tx.commit()
    finally:
        await waker.close()

    assert await asyncio.wait_for(cancel_task, timeout=30) is True
    row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        job_id,
    )
    assert row is not None and row["status"] == "cancelled"
    detail = await _state_change_detail(clean_pg_conn, schema, job_id)
    assert detail == {"from_state": "pending", "to_state": "cancelled"}


async def test_write_cancel_request_reselects_the_running_arm_after_epq(
    clean_pg_conn: asyncpg.Connection,
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A pending row claimed while the fused cancel waits must take the
    running arm after EPQ: terminalising it from the snapshot's pending
    status would clobber a live dispatch instead of requesting cancellation.
    """
    schema = module_pg_schema.schema_name
    job_id = await _seed_job(
        clean_pg_conn, schema, status="pending", actor=_CANCEL_ACTOR, tags=(_WAKE_TAG,)
    )
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)

    claimer = await asyncpg.connect(module_pg_schema.pg_dsn)
    claim_tx = claimer.transaction()
    await claim_tx.start()
    tag = await claimer.execute(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        "SET status = 'running', locked_by_worker = $1, started_at = clock_timestamp(), "
        "lock_expires_at = clock_timestamp() + interval '30 seconds', "
        "attempt = attempt + 1, claim_epoch = claim_epoch + 1 "
        "WHERE id = $2 AND status = 'pending'",
        worker_id,
        job_id,
    )
    assert tag == "UPDATE 1", "the claim must take a still-pending row"

    try:
        cancel_task = asyncio.create_task(
            clean_jobs_app.backend.write_cancel_request(job_id, "operator")
        )
        await _wait_for_parked_statement(clean_pg_conn, query_marker="%upd AS (%")
        await claim_tx.commit()
    finally:
        await claimer.close()

    assert await asyncio.wait_for(cancel_task, timeout=30) is True
    row = await clean_pg_conn.fetchrow(
        f"SELECT status::text AS status, cancel_phase, locked_by_worker "  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None
    assert row["status"] == "running"
    assert row["cancel_phase"] == 1
    assert row["locked_by_worker"] == worker_id
    events = await clean_pg_conn.fetch(
        f'SELECT kind FROM "{schema}".job_events WHERE job_id = $1 ORDER BY id',  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        job_id,
    )
    assert [event["kind"] for event in events] == ["cancel_request"]


async def test_cancel_where_records_the_post_epq_status_it_cancelled(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A wake committing between ``cancel_where``'s snapshot and its row lock
    must be visible in the event it writes: the cancel replaced a 'pending'
    row, so ``from_state`` is 'pending', never the stale snapshot 'scheduled'.
    """
    schema = module_pg_schema.schema_name
    job_id = await _seed_job(
        clean_pg_conn, schema, status="scheduled", actor=_CANCEL_ACTOR, tags=(_WAKE_TAG,)
    )

    waker, wake_tx = await _wake_scheduled_row_uncommitted(module_pg_schema.pg_dsn, schema, job_id)
    try:
        cancel_task = asyncio.create_task(
            _cancel_where(
                module_pg_pool,
                schema,
                JobFilter(tags=(_WAKE_TAG,)),
                "operator",
            )
        )
        await _wait_for_parked_statement(clean_pg_conn)
        await wake_tx.commit()
    finally:
        await waker.close()
    result, _notify_targets = await asyncio.wait_for(cancel_task, timeout=30)

    row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() above.
        job_id,
    )
    assert row is not None
    assert row["status"] == "cancelled"
    assert result.cancelled_directly == 1
    assert result.cancelled_ids == (job_id,)

    detail = await _state_change_detail(clean_pg_conn, schema, job_id)
    assert detail == {"from_state": "pending", "to_state": "cancelled"}, (
        f"the event records {detail!r} - a pre-read snapshot reports the "
        "'scheduled' the row carried before the concurrent wake committed, "
        "not the 'pending' the cancel actually replaced"
    )


async def test_deregister_cancel_records_the_post_epq_status_it_cancelled(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The same race through ``deregister_actor(force=True)``'s drain: the
    event records the row's post-EPQ pre-cancel status."""
    schema = module_pg_schema.schema_name
    job_id = await _seed_job(
        clean_pg_conn,
        schema,
        status="scheduled",
        actor=_DEREGISTER_ACTOR,
        tags=(_WAKE_TAG,),
    )
    await sync_actor_config(
        clean_pg_conn,
        [ActorConfig(actor=_DEREGISTER_ACTOR, max_concurrent=5, queue="default")],
        schema=schema,
    )

    waker, wake_tx = await _wake_scheduled_row_uncommitted(module_pg_schema.pg_dsn, schema, job_id)
    try:
        async with module_pg_pool.acquire() as drain_conn:
            deregister_task = asyncio.create_task(
                deregister_actor(drain_conn, _DEREGISTER_ACTOR, force=True, schema=schema)
            )
            await _wait_for_parked_statement(clean_pg_conn)
            await wake_tx.commit()
            result = await asyncio.wait_for(deregister_task, timeout=30)
    finally:
        await waker.close()

    assert result.jobs_cancelled == 1
    row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() above.
        job_id,
    )
    assert row is not None
    assert row["status"] == "cancelled"

    detail = await _state_change_detail(clean_pg_conn, schema, job_id)
    assert detail == {
        "from_state": "pending",
        "to_state": "cancelled",
        "reason": "actor_deregistered",
    }, (
        f"the event records {detail!r} - the deregistration must report the "
        "status its UPDATE replaced, not the pre-wake snapshot's 'scheduled'"
    )


async def test_mark_retry_records_the_post_epq_due_time(
    clean_pg_conn: asyncpg.Connection,
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The retried attempt's ``due_at`` is the due time the row lock handed the
    retry, never the statement's snapshot.

    A concurrent reschedule commits while the retry waits for the row lock -
    strictly after the retry's snapshot and before its write. ``OLD`` is the
    row version that write modified, so it reports the rescheduled instant; a
    pre-read CTE keeps the snapshot's, and the attempt ledger then records a
    due time the attempt was never claimed against.
    """
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    job_id = await create_running_job(clean_pg_conn, schema, worker_id, attempt=1)
    snapshot_due = await clean_pg_conn.fetchval(
        f'SELECT scheduled_at FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        job_id,
    )

    rescheduler = await asyncpg.connect(module_pg_schema.pg_dsn)
    reschedule_tx = rescheduler.transaction()
    await reschedule_tx.start()
    locked_due = await rescheduler.fetchval(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "SET scheduled_at = clock_timestamp() - interval '3 minutes' "
        "WHERE id = $1 RETURNING scheduled_at",
        job_id,
    )
    assert locked_due != snapshot_due, "the racing reschedule must change the due time"

    error = ErrorInfo(error_class="TransientError", error_message="boom", error_traceback=None)
    try:
        retry_task = asyncio.create_task(
            clean_jobs_app.backend.mark_failed_or_retry(  # type: ignore[attr-defined]  # Why: JobsApp types deps/backend as object, as throughout the suite.
                job_id,
                worker_id,
                error,
                timedelta(seconds=30),
                attempt=1,
                claim_epoch=1,
            )
        )
        await _wait_for_parked_statement(clean_pg_conn, query_marker="%WITH params AS%")
        await reschedule_tx.commit()
    finally:
        await rescheduler.close()

    assert await asyncio.wait_for(retry_task, timeout=30) is not None
    row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status, scheduled_at FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier.
        job_id,
    )
    assert row is not None and row["status"] == "scheduled", row
    assert row["scheduled_at"] != locked_due, "the retry rescheduled the row"

    attempt = await clean_pg_conn.fetchrow(
        f'SELECT due_at FROM "{schema}".job_attempts WHERE job_id = $1 AND attempt = 1',  # noqa: S608  # Why: schema is a test-fixture identifier.
        job_id,
    )
    assert attempt is not None
    assert attempt["due_at"] == locked_due, (
        f"the attempt records due_at={attempt['due_at']!r} - the statement "
        f"snapshot's {snapshot_due!r}, not the {locked_due!r} the retry's row "
        "lock handed it"
    )


# ── The reclaim sweeps and isolate_self (Track 3 / Task 5) ────────────


async def test_deadline_sweep_records_the_status_and_due_time_it_replaced(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The deadline sweep's audit names the row it actually failed.

    ``from_state`` is the pre-update status - here 'pending', one of the two
    statuses this sweep admits, and never the 'failed' the write stamped - and
    the attempt row's ``due_at`` is the due time the never-dispatched row
    waited against, which the write does not touch.
    """
    schema = module_pg_schema.schema_name
    job_id = await create_pending_job(clean_pg_conn, schema)
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "SET scheduled_at = statement_timestamp() - interval '5 minutes', "
        "schedule_to_close = statement_timestamp() - interval '1 second' "
        "WHERE id = $1",
        job_id,
    )
    due = await clean_pg_conn.fetchval(
        f'SELECT scheduled_at FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier.
        job_id,
    )

    swept = await sweep_deadline_exceeded(clean_pg_conn, schema=schema, batch_size=10)

    assert swept == 1
    detail = await _state_change_detail(clean_pg_conn, schema, job_id)
    assert detail == {
        "from_state": "pending",
        "to_state": "failed",
        "error_class": "DeadlineExceeded",
    }, f"the event records {detail!r}"
    attempt = await clean_pg_conn.fetchrow(
        f'SELECT outcome::text AS outcome, due_at FROM "{schema}".job_attempts '  # noqa: S608  # Why: schema is a test-fixture identifier.
        "WHERE job_id = $1",
        job_id,
    )
    assert attempt is not None and attempt["outcome"] == "failed"
    assert attempt["due_at"] == due, (
        f"the attempt must stamp the due time the row waited against, not {attempt['due_at']!r}"
    )


async def test_scheduled_to_pending_logs_the_status_the_promotion_replaced(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    structlog_capture: list[structlog.types.EventDict],
) -> None:
    """The promotion writes no row, so its state-change log line is the whole
    record of the transition - and it must name the status the write replaced
    ('scheduled'), never the 'pending' it wrote.
    """
    schema = module_pg_schema.schema_name
    job_id = await create_pending_job(clean_pg_conn, schema, status="scheduled")
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET scheduled_at = statement_timestamp() '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "- interval '1 second' WHERE id = $1",
        job_id,
    )

    promoted = await sweep_scheduled_to_pending(clean_pg_conn, schema=schema, batch_size=10)

    assert promoted == 1
    row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier.
        job_id,
    )
    assert row is not None and row["status"] == "pending"
    transitions = [
        event
        for event in structlog_capture
        if event.get("kind") == "state_change" and event.get("job_id") == str(job_id)
    ]
    assert len(transitions) == 1, transitions
    assert transitions[0]["from_state"] == "scheduled", (
        f"the promotion logged {transitions[0]['from_state']!r} as the state it "
        "replaced - the row was 'scheduled' when the write locked it"
    )
    assert transitions[0]["to_state"] == "pending"


async def test_sweep_1_attempt_records_the_pre_transition_holder_and_due_time(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Sweep 1 reports the row as it stood before the reclaim, not as the
    reclaim left it: the attempt row names the holder it reclaimed from and
    the due time the crashed attempt was claimed against, while the job row
    itself is re-pended onto a new instant with no holder at all.
    """
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    job_id = await create_running_job(
        clean_pg_conn, schema, worker_id, max_attempts=3, attempt=1, retry_kind="transient"
    )
    # Server-side stamps for both clocks the sweep compares: the lease is
    # gone and the claim's due time is a fixed value the re-pend overwrites.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET scheduled_at = statement_timestamp() '  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        "- interval '2 minutes', lock_expires_at = statement_timestamp() "
        "- interval '10 seconds' WHERE id = $1",
        job_id,
    )
    due_at = await clean_pg_conn.fetchval(
        f'SELECT scheduled_at FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier, validated by render() in every caller.
        job_id,
    )

    reclaimed = await sweep_expired_locks(
        clean_pg_conn,
        schema=schema,
        cancel_grace=timedelta(0),
        cleanup_grace=timedelta(0),
        batch_size=10,
        max_retry_backoff=timedelta(seconds=5),
    )
    assert reclaimed == 1

    row = await clean_pg_conn.fetchrow(
        f"SELECT status::text AS status, locked_by_worker, scheduled_at "  # noqa: S608  # Why: schema is a test-fixture identifier.
        f'FROM "{schema}".jobs WHERE id = $1',
        job_id,
    )
    assert row is not None
    assert row["status"] == "pending"
    assert row["locked_by_worker"] is None, "the re-pend hands the row back unheld"
    assert row["scheduled_at"] != due_at, "the re-pend rescheduled the row"

    attempt = await clean_pg_conn.fetchrow(
        f'SELECT worker_id, due_at, outcome::text AS outcome FROM "{schema}".job_attempts '  # noqa: S608  # Why: schema is a test-fixture identifier.
        "WHERE job_id = $1 AND attempt = 1",
        job_id,
    )
    assert attempt is not None
    assert attempt["outcome"] == "crashed"
    assert attempt["worker_id"] == worker_id, (
        "the attempt row must name the holder the reclaim took the row from - "
        "the pre-update locked_by_worker, which the same statement clears"
    )
    assert attempt["due_at"] == due_at, (
        "the attempt row must stamp the due time the crashed attempt was "
        "claimed against, not the instant the re-pend moved the row to"
    )


class _CountingIsolateConn:
    """Delegating proxy over a real connection: counts every statement the
    isolate sends, so the round-trip count is the observation instead of
    wall-clock timing (the shape ``tests/test_sweep_deadline_exceeded_bounded.py``
    uses for the sweeps)."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn
        self.statements: list[str] = []

    async def fetch(self, sql: str, *args: object) -> list[Any]:
        self.statements.append(sql)
        return await self._conn.fetch(sql, *args)

    async def execute(self, sql: str, *args: object) -> str:
        self.statements.append(sql)
        return await self._conn.execute(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


async def test_isolate_self_round_trips_do_not_grow_with_the_jobs(pg_dsn: str) -> None:
    """One isolate, N running rows: the statements it sends are constant in N.

    The walk-away runs exactly when the database link is already degraded,
    so a per-row statement is a per-row timeout on the worst possible path.
    The former shape paid ``1 + 2N`` round trips (a per-job arbiter UPDATE
    plus a per-job attempt INSERT); the batched form pays the same handful
    for one running row as for twenty.
    """
    from taskq.testing.fixtures import pg_backend_on_throwaway_schema

    async with pg_backend_on_throwaway_schema(
        pg_dsn,
        prefix="pg18rtt",
        settings_overrides={
            "TASKQ_HEARTBEAT_COMMAND_TIMEOUT": "5.0",
            "TASKQ_LOCK_LEASE": "60.0",
        },
    ) as app:
        deps = app.deps
        schema = deps.settings.schema_name

        async def isolate_rows(job_count: int) -> list[str]:
            worker_id = new_uuid()
            await create_worker(deps.heartbeat_pool, schema, worker_id)
            for _ in range(job_count):
                await create_running_job(deps.heartbeat_pool, schema, worker_id)

            recorded: list[_CountingIsolateConn] = []

            async def fake_connect(dsn: str, **kwargs: object) -> _CountingIsolateConn:
                proxy = _CountingIsolateConn(await real_connect(dsn))
                recorded.append(proxy)
                return proxy

            import asyncpg as apg

            real_connect = apg.connect
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(apg, "connect", fake_connect)
                await isolate_self(deps, worker_id, asyncio.Event())
            return [sql for proxy in recorded for sql in proxy.statements]

        statements = await isolate_rows(1)
        many = await isolate_rows(20)

        assert len(many) == len(statements), (
            f"the isolate sent {len(many)} statements for 20 running rows and "
            f"{len(statements)} for 1: the round-trip count still grows with "
            "the job count. The path runs on a degraded link, so every extra "
            "statement is an extra timeout budget spent before the worker can "
            "walk away."
        )
        # The batch's own size, named: a candidate snapshot, one arbiter
        # statement for the whole set, the batched attempt insert and the
        # batched event insert. Anything per-row shows up as a larger count
        # above; the constant is what the walk-away pays on a degraded link.
        assert len(statements) == 4, statements


# ── The workflow terminal mark and the PG token-bucket verdict ─────────


async def test_terminal_mark_captures_the_post_epq_reservation_width(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A reservation rewrite that commits while the terminal mark waits for
    the row lock is the width the terminal charges.

    The race is the one an unlocked pre-read CTE loses: the concurrent
    rewrite takes the row lock and commits after the terminal's snapshot,
    so a pre-read reports the snapshot's 3 while ``OLD`` reports the row
    version the lock handed the write - 7. The written event is the
    durable consumer of that capture, so the assertion is on the row the
    operator's audit reads.
    """
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    job_id = await create_running_job(clean_pg_conn, schema, worker_id, attempt=1)
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".jobs SET metadata = $2::jsonb WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        job_id,
        _json.dumps({"wf_emit_reservation": {"version": 1, "width": 3}}),
    )

    rewriter = await asyncpg.connect(module_pg_schema.pg_dsn)
    rewrite_tx = rewriter.transaction()
    await rewrite_tx.start()
    rewritten = await rewriter.execute(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
        "SET metadata = jsonb_set(metadata, '{wf_emit_reservation}', $2::jsonb) "
        "WHERE id = $1",
        job_id,
        _json.dumps({"version": 1, "width": 7}),
    )
    assert rewritten == "UPDATE 1", "the rewrite must take a still-running row"

    wsql = render_workflow_sql(schema)
    try:
        terminal_task = asyncio.create_task(
            module_pg_pool.fetchrow(
                wsql.terminal_mark, job_id, "succeeded", "{}", 2, None, None, None, worker_id, 1, 1
            )
        )
        await _wait_for_parked_statement(clean_pg_conn, query_marker="%THE RESERVATION CAPTURE%")
        await rewrite_tx.commit()
    finally:
        await rewriter.close()

    row = await asyncio.wait_for(terminal_task, timeout=30)
    assert row is not None, "the terminal mark must win once the rewrite commits"
    detail = await clean_pg_conn.fetchval(
        f'SELECT detail FROM "{schema}".job_events '  # noqa: S608  # Why: schema is a test-fixture identifier.
        "WHERE job_id = $1 AND kind = 'state_change' AND detail->>'to_state' = 'succeeded'",
        job_id,
    )
    assert detail is not None, "the terminal must record its state_change event"
    captured = parse_detail(detail)
    assert captured["released_emit_reservation_width"] == 7, (
        f"the terminal charged {captured.get('released_emit_reservation_width')!r}, "
        "not the width the concurrent rewrite committed under the row lock: "
        "the capture read a pre-lock snapshot instead of the write's OLD row"
    )
    job = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status, metadata FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier.
        job_id,
    )
    assert job is not None and job["status"] == "succeeded", job
    assert "wf_emit_reservation" not in parse_detail(job["metadata"])


async def test_terminal_mark_refuses_a_malformed_reservation_width(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The capture keeps its fail-closed validation where it now lives:
    a malformed reservation key aborts the terminal statement (never a
    silent default or a coerced width), and the rollback leaves the row
    running with its key untouched.
    """
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    wsql = render_workflow_sql(schema)

    for malformed in ({"version": 1, "width": "abc"}, {"version": 2, "width": 3}):
        job_id = await create_running_job(clean_pg_conn, schema, worker_id, attempt=1)
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET metadata = $2::jsonb WHERE id = $1',  # noqa: S608  # Why: schema is a test-fixture identifier; values are $-bound.
            job_id,
            _json.dumps({"wf_emit_reservation": malformed}),
        )
        # The fail-closed arm is the row-dependent id-to-integer cast: the
        # statement raises rather than coerce a width, and nothing it wrote
        # survives.
        with pytest.raises(asyncpg.exceptions.DataError):
            await module_pg_pool.fetchrow(
                wsql.terminal_mark, job_id, "succeeded", "{}", 2, None, None, None, worker_id, 1, 1
            )
        job = await clean_pg_conn.fetchrow(
            f'SELECT status::text AS status, metadata FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a test-fixture identifier.
            "WHERE id = $1",
            job_id,
        )
        assert job is not None and job["status"] == "running", job
        assert parse_detail(job["metadata"])["wf_emit_reservation"] == malformed


# ── The workflow cancel, the fail-closed cascade, and the retry: the
#    post-EPQ row is the one these statements read ─────────────────────
#
# CANCEL_NODES and FAIL_CLOSED_CASCADE identify the ledger claim to fence by
# the cancelled row's own claim identity. That identity is only the CURRENT
# one if it comes from the row version the write actually locked: a worker
# that claims and then defers the row (one committed burst) while the cancel
# waits moves the row to a NEW claim epoch, and a snapshot re-read would
# fence the OLD epoch's ledger history instead of the live claim. The same
# race exists for the reserved-width and from_state captures, which is why
# every one of them is read off the write's own OLD/NEW row.


def _ledger_status(rows: list[asyncpg.Record]) -> dict[int, str]:
    return {int(row["claim_epoch"]): str(row["status"]) for row in rows}


async def _xid_text(conn: asyncpg.Connection) -> str:
    """The connection's own transaction id in the plain xid domain (the same
    textual domain ``pg_locks.transactionid`` carries)."""
    return str(await conn.fetchval("SELECT pg_current_xact_id()::xid::text"))


async def _wait_for_xid_waiter(
    monitor: asyncpg.Connection, xid: str, *, budget: float = 20.0
) -> list[int]:
    """Block until a backend is queued on *xid*'s transaction-id lock.

    A granted row lock leaves no ``pg_locks`` row (ownership lives in the
    tuple header), so the waiter is the evidence: the statement has taken its
    snapshot and is parked on the writer's lock, which is what lets the
    writer's later COMMIT land between the two.
    """
    loop = asyncio.get_running_loop()
    end = loop.time() + budget
    while loop.time() < end:
        rows = await monitor.fetch(
            "SELECT pid FROM pg_locks "
            "WHERE locktype = 'transactionid' AND NOT granted "
            "AND transactionid::text = $1 AND pid <> pg_backend_pid()",
            xid,
        )
        if rows:
            return [int(row["pid"]) for row in rows]
        await asyncio.sleep(0.02)
    pytest.fail("no backend ever queued on the racing writer's transaction id")


async def test_cancel_audits_the_post_epq_root_and_fences_the_post_epq_node_claim(
    clean_pg_conn: asyncpg.Connection,
    module_pg_pool: asyncpg.Pool,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The cancel's root event and the node claim it fences describe the rows
    the two writes actually locked, not the statement's snapshot.

    Two racing writers hold uncommitted transitions, one per statement:

    * the ROOT is woken (``scheduled -> pending``) before the cancel reaches
    it, so the root's ``state_change`` must say ``from_state='pending'``;
    * the NODE is claimed and then deferred back (one committed burst: a
      claim that mints claim epoch 2, then the deferral that returns it to
      ``pending``) before ``CANCEL_NODES`` reaches it, so the ledger fence
      must land on the epoch-2 claim and leave the epoch-1 history untouched.

    A snapshot re-read of the node's ``claim_epoch`` would fence epoch 1.
    """
    schema = module_pg_schema.schema_name
    flow_id = new_uuid()
    node_id = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'wf-root', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "'__flow__', $2::jsonb, $3)",
        flow_id,
        _json.dumps({"flow_id": str(flow_id), "workflow": "pg18_epq"}),
        f"flow:{flow_id}",
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, attempt, claim_epoch) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "'step', $2::jsonb, $3, 1, 1)",
        node_id,
        _json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    for attempt, epoch in ((1, 1), (2, 2)):
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
            "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
            "VALUES ($1, $2, $3, 'step', $4, $5, 'running')",
            new_uuid(),
            flow_id,
            node_id,
            attempt,
            epoch,
        )

    from taskq.workflows.api._runner_exit import _cancel_one_run

    root_writer = await asyncpg.connect(module_pg_schema.pg_dsn)
    node_writer = await asyncpg.connect(module_pg_schema.pg_dsn)
    cancel_task: asyncio.Task[Any] | None = None
    try:
        root_tx = root_writer.transaction()
        await root_tx.start()
        await root_writer.execute(
            f"UPDATE \"{schema}\".jobs SET status = 'pending' WHERE id = $1",  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
            flow_id,
        )
        root_xid = await _xid_text(root_writer)

        node_tx = node_writer.transaction()
        await node_tx.start()
        # The claim, then the deferral that hands the row back: one committed
        # burst, epoch 2, final status pending.
        await node_writer.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
            "SET status = 'running', attempt = 2, claim_epoch = 2 WHERE id = $1",
            node_id,
        )
        await node_writer.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
            "SET status = 'pending', scheduled_at = clock_timestamp() WHERE id = $1",
            node_id,
        )
        node_xid = await _xid_text(node_writer)

        cancel_task = asyncio.create_task(
            _cancel_one_run(
                module_pg_pool,
                schema=schema,
                flow_id=JobId(flow_id),
                reason="post-EPQ audit",
                principal=None,
            )
        )
        await _wait_for_xid_waiter(clean_pg_conn, root_xid)
        await root_tx.commit()
        await _wait_for_xid_waiter(clean_pg_conn, node_xid)
        await node_tx.commit()
    finally:
        await root_writer.close()
        await node_writer.close()

    assert cancel_task is not None
    assert await asyncio.wait_for(cancel_task, timeout=30) is not None

    events = {
        row["job_id"]: parse_detail(row["detail"])
        for row in await clean_pg_conn.fetch(
            f"SELECT job_id, detail FROM \"{schema}\".job_events WHERE kind = 'state_change'"  # noqa: S608  # Why: schema is a fixture-validated identifier.
        )
    }
    assert events[flow_id]["from_state"] == "pending", (
        f"the root event reports {events[flow_id]!r} - the wake that committed "
        "while the cancel waited is the state it actually replaced"
    )
    assert events[node_id]["from_state"] == "pending"
    ledger = _ledger_status(
        await clean_pg_conn.fetch(
            f'SELECT claim_epoch, status FROM "{schema}".wf_step_ledger WHERE job_id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
            node_id,
        )
    )
    assert ledger == {1: "running", 2: "fenced"}, (
        f"the cancel fenced {ledger!r} - the claim that committed while it waited "
        "is a NEW epoch, and the old epoch's history is not the current claim"
    )


async def test_the_post_win_fence_does_not_fence_a_second_sibling_attempt(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The post-win fence is a FALLBACK, not a second decision.

    Two ledger rows share the one claim generation (same job, same epoch,
    same step/map, attempts 1 and 2): the flip's own strict single-row
    maximality fences attempt 2 and leaves attempt 1 alone. The fallback
    statement then sees a wider snapshot in which attempt 1 is the only
    row still in the running domain — re-deciding the association would
    fence it too, two fences for one winner. It must skip a job whose
    current epoch already carries a fenced claim.
    """
    from taskq.workflows.api._sql_runner import cancel_run_nodes

    schema = module_pg_schema.schema_name
    flow_id = new_uuid()
    node_id = new_uuid()
    await clean_pg_conn.execute(
        'INSERT INTO "' + schema + '".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, attempt, claim_epoch) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "'step', $2::jsonb, $3, 2, 2)",
        node_id,
        _json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    for attempt in (1, 2):
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
            "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
            "VALUES ($1, $2, $3, 'step', $4, 2, 'awaited')",
            new_uuid(),
            flow_id,
            node_id,
            attempt,
        )

    async with clean_pg_conn.transaction():
        await cancel_run_nodes(clean_pg_conn, schema=schema, flow_id=JobId(flow_id))

    by_attempt = {
        int(row["attempt"]): str(row["status"])
        for row in await clean_pg_conn.fetch(
            f'SELECT attempt, status FROM "{schema}".wf_step_ledger WHERE job_id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
            node_id,
        )
    }
    assert by_attempt == {1: "awaited", 2: "fenced"}, (
        f"the pair fenced {by_attempt!r}: one winner owns ONE fence, and only "
        "the flip decides which sibling attempt is the current claim"
    )


async def test_the_post_win_fence_fences_a_newer_attempt_at_the_same_epoch(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A live claim can be a HIGHER attempt in the SAME generation.

    The flip's snapshot sees only the older sibling attempt of the current
    epoch and fences it; a stale worker's late claim then records the next
    attempt of that same epoch, which the flip could not see. A fence that
    skipped the whole generation on "some row here is already fenced"
    would leave the real live claim running beside a terminal job, so the
    skip uses the same total order as the strict single-row maximality:
    fence when the candidate is NEWER than what the flip already fenced.

    The two statements are driven directly, in order, because the property
    under test is what the SECOND one decides from a snapshot that follows
    the first - the late claim only has to be committed by then, which a
    sequential construction states exactly (the interleaved form is the
    same ordering with a lock wait in between, and is pinned for the
    cross-epoch case by the EPQ control above).
    """
    from taskq.workflows.api._runner_defer import WORKFLOW_CANCELLED_CLASS
    from taskq.workflows.api._sql_runner import (
        _CANCEL_NODES_FENCE_TEMPLATE,
        CANCEL_NODES_SQL_TEMPLATE,
        render_sql,
    )

    schema = module_pg_schema.schema_name
    flow_id = new_uuid()
    node_id = new_uuid()
    await clean_pg_conn.execute(
        'INSERT INTO "' + schema + '".jobs '
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, attempt, claim_epoch) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "'step', $2::jsonb, $3, 2, 2)",
        node_id,
        _json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, 'step', 1, 2, 'awaited')",
        new_uuid(),
        flow_id,
        node_id,
    )

    async with clean_pg_conn.transaction():
        flipped = await clean_pg_conn.fetch(
            render_sql(CANCEL_NODES_SQL_TEMPLATE, schema), flow_id, "{}"
        )
        winners = [row["id"] for row in flipped if str(row["to_state"]) == "cancelled"]
        assert winners == [node_id], flipped
        # The late claim lands AFTER the flip: invisible to its snapshot.
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
            "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
            "VALUES ($1, $2, $3, 'step', 2, 2, 'awaited')",
            new_uuid(),
            flow_id,
            node_id,
        )
        await clean_pg_conn.execute(
            render_sql(_CANCEL_NODES_FENCE_TEMPLATE, schema),
            winners,
            WORKFLOW_CANCELLED_CLASS,
        )

    by_attempt = {
        int(row["attempt"]): str(row["status"])
        for row in await clean_pg_conn.fetch(
            f'SELECT attempt, status FROM "{schema}".wf_step_ledger WHERE job_id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
            node_id,
        )
    }
    assert by_attempt == {1: "fenced", 2: "fenced"}, (
        f"the pair left {by_attempt!r}: the newer attempt of the same epoch is "
        "the live claim the flip could not see, and it must be fenced too"
    )


async def test_cancel_fences_a_claim_whose_ledger_commits_after_its_snapshot(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The post-EPQ claim identity is insufficient when its ledger row is
    newer than the cancel statement's snapshot.

    Dispatch commits the job claim and the worker stalls before its ledger
    claim. A leader reclaims the expired row to pending, and the worker's
    late ledger insert commits while the leader still holds the row. Queue
    the reclaim and cancel behind dispatch in that order, then let the
    cancel resume after the late ledger commit. Its RETURNING sees epoch 2,
    but its statement snapshot cannot contain that insert. The current claim
    must nevertheless be fenced.
    """
    from taskq.workflows.api._sql_runner import cancel_run_nodes
    from taskq.workflows.ledger import claim_step_ledger

    schema = module_pg_schema.schema_name
    flow_id = new_uuid()
    node_id = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, attempt, claim_epoch) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "'step', $2::jsonb, $3, 1, 1)",
        node_id,
        _json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, 'step', 1, 1, 'running')",
        new_uuid(),
        flow_id,
        node_id,
    )

    dispatch = await asyncpg.connect(module_pg_schema.pg_dsn)
    deferrer = await asyncpg.connect(module_pg_schema.pg_dsn)
    cancel_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    ledger_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    cancel_task: asyncio.Task[list[Any]] | None = None
    try:
        dispatch_tx = dispatch.transaction()
        await dispatch_tx.start()
        await dispatch.execute(
            f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
            "SET status = 'running', attempt = 2, claim_epoch = 2 WHERE id = $1",
            node_id,
        )
        dispatch_xid = await _xid_text(dispatch)

        # The leader's lock-expiry reclaim queues first, so it (not the
        # cancel) gets the row when dispatch commits. The stalled worker's
        # late ledger claim commits while the leader holds the re-pended row,
        # before the cancel's EPQ re-check runs.
        deferral_tx = deferrer.transaction()
        await deferral_tx.start()
        deferral_update = asyncio.create_task(
            deferrer.execute(
                f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
                "SET status = 'pending', scheduled_at = clock_timestamp() WHERE id = $1",
                node_id,
            )
        )
        await _wait_for_xid_waiter(clean_pg_conn, dispatch_xid)

        cancel_pid = int(await cancel_conn.fetchval("SELECT pg_backend_pid()"))
        cancel_task = asyncio.create_task(
            cancel_run_nodes(cancel_conn, schema=schema, flow_id=JobId(flow_id))
        )
        async with asyncio.timeout(20):
            while not await clean_pg_conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND pid = $1 AND wait_event_type = 'Lock'",
                cancel_pid,
            ):
                if cancel_task.done():
                    await cancel_task
                    pytest.fail("the cancel completed instead of queueing behind dispatch")
                if deferral_update.done():
                    await deferral_update
                    pytest.fail("the deferral completed before dispatch committed")
                await asyncio.sleep(0.02)

        await dispatch_tx.commit()
        await asyncio.wait_for(deferral_update, timeout=30)
        await claim_step_ledger(
            ledger_conn,
            render_workflow_sql(schema),
            flow_id=JobId(flow_id),
            job_id=JobId(node_id),
            step_key="step",
            map_index=None,
            attempt=2,
            claim_epoch=2,
        )
        await deferral_tx.commit()
        await asyncio.wait_for(cancel_task, timeout=30)
    finally:
        await dispatch.close()
        await deferrer.close()
        await cancel_conn.close()
        await ledger_conn.close()

    ledger = _ledger_status(
        await clean_pg_conn.fetch(
            f'SELECT claim_epoch, status FROM "{schema}".wf_step_ledger WHERE job_id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
            node_id,
        )
    )
    assert ledger == {1: "running", 2: "fenced"}, (
        f"the cancel left the post-snapshot claim {ledger!r}: RETURNING saw "
        "epoch 2, but the ledger CTE's older statement snapshot did not"
    )


@pytest.mark.parametrize("peer_after", ["running", "scheduled"])
async def test_fail_closed_cascade_settles_the_post_epq_peer_claim(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    peer_after: str,
) -> None:
    """The peer cancel decides on the row version the write locks, not on the
    snapshot's older epoch.

    The peer's claim moves to epoch 2 while an independent heartbeat renewal
    holds its row, so the cascade waits; the worker's epoch-2 ledger claim
    commits, then the cascade proceeds. Two directions ride the same estate:

    * ``running`` — the peer became a running body while the cascade waited.
      It takes the cooperative phase-1 mark only: the row keeps ``running``
      and its epoch-2 claim, and no terminal event is written (its own writer
      records that).
    * ``scheduled`` — the peer stayed resting. It is cancelled outright and
      the fence lands on the EPOCH-2 claim, leaving epoch 1's history alone.
    """
    from taskq.workflows.engine import _resolve_failed_parent, render_workflow_sql

    schema = module_pg_schema.schema_name
    flow_id = new_uuid()
    failed_parent = new_uuid()
    child = new_uuid()
    peer = new_uuid()
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key) "
        "VALUES ($1, 'wf-root', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
        "'__flow__', $2::jsonb, $3)",
        flow_id,
        _json.dumps({"flow_id": str(flow_id), "workflow": "pg18_epq"}),
        f"flow:{flow_id}",
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, attempt, claim_epoch) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'running', 3, 'transient', "
        "'parent', $2::jsonb, $3, 1, 1)",
        failed_parent,
        _json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, deps_pending) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'pending', 3, 'transient', "
        "'join', $2::jsonb, $3, 2)",
        child,
        _json.dumps({"flow_id": str(flow_id), "blocking_reason": "join"}),
        str(flow_id),
    )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, actor, queue, payload, status, max_attempts, retry_kind, step_key, "
        "metadata, fairness_key, attempt, claim_epoch) "
        "VALUES ($1, 'wf-node', 'default', '{}'::jsonb, 'scheduled', 3, 'transient', "
        "'peer', $2::jsonb, $3, 1, 1)",
        peer,
        _json.dumps({"flow_id": str(flow_id)}),
        str(flow_id),
    )
    for parent in (failed_parent, peer):
        await clean_pg_conn.execute(
            f'INSERT INTO "{schema}".wf_edge (child_id, parent_id, flow_id, failure_policy) '  # noqa: S608  # Why: schema is a fixture-validated identifier.
            "VALUES ($1, $2, $3, 'fail_closed')",
            child,
            parent,
            flow_id,
        )
    await clean_pg_conn.execute(
        f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
        "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
        "VALUES ($1, $2, $3, 'peer', 1, 1, 'running')",
        new_uuid(),
        flow_id,
        peer,
    )

    wsql = render_workflow_sql(schema)
    cascade_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    peer_writer = await asyncpg.connect(module_pg_schema.pg_dsn)
    deferrer = await asyncpg.connect(module_pg_schema.pg_dsn)
    ledger_conn = await asyncpg.connect(module_pg_schema.pg_dsn)
    cascade_task: asyncio.Task[list[dict[str, Any]]] | None = None
    try:
        peer_tx = peer_writer.transaction()
        await peer_tx.start()
        if peer_after == "running":
            await peer_writer.execute(
                f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
                "SET status = 'running', attempt = 2, claim_epoch = 2 WHERE id = $1",
                peer,
            )
        else:
            # The resting direction: the claim generation moves, the row stays
            # scheduled (a parked peer claimed at its awaited row).
            await peer_writer.execute(
                f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
                "SET attempt = 2, claim_epoch = 2 WHERE id = $1",
                peer,
            )
        peer_xid = await _xid_text(peer_writer)

        # Queue an independent heartbeat renewal before the cascade. Once
        # dispatch commits, that renewal owns the peer row while the worker's
        # epoch-2 ledger claim commits; the cascade's snapshot predates that
        # insert, but its EPQ re-check sees the running row after the renewal
        # commits. Heartbeat and ledger claiming run on separate tasks, so
        # this ordering needs no artificial deferral before the ledger claim.
        deferral_tx = deferrer.transaction()
        await deferral_tx.start()
        deferral_update = asyncio.create_task(
            deferrer.execute(
                f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
                "SET lock_expires_at = clock_timestamp() + interval '90 seconds' "
                "WHERE id = $1",
                peer,
            )
        )
        await _wait_for_xid_waiter(clean_pg_conn, peer_xid)

        cascade_pid = int(await cascade_conn.fetchval("SELECT pg_backend_pid()"))
        cascade_task = asyncio.create_task(
            _resolve_failed_parent(
                cascade_conn,
                wsql,
                flow_id=JobId(flow_id),
                parent_id=JobId(failed_parent),
                step_key="parent",
                map_index=None,
                error_class="Boom",
                error_message="boom",
                error_traceback=None,
            )
        )
        async with asyncio.timeout(20):
            while not await clean_pg_conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND pid = $1 AND wait_event_type = 'Lock'",
                cascade_pid,
            ):
                if cascade_task.done():
                    await cascade_task
                    pytest.fail("the cascade completed instead of queueing behind dispatch")
                await asyncio.sleep(0.02)

        await peer_tx.commit()
        await asyncio.wait_for(deferral_update, timeout=30)
        if peer_after == "running":
            from taskq.workflows.ledger import claim_step_ledger

            await claim_step_ledger(
                ledger_conn,
                wsql,
                flow_id=JobId(flow_id),
                job_id=JobId(peer),
                step_key="peer",
                map_index=None,
                attempt=2,
                claim_epoch=2,
            )
        else:
            # A resting peer's claim is the awaited row the park/defer wrote.
            await ledger_conn.execute(
                f'INSERT INTO "{schema}".wf_step_ledger '  # noqa: S608  # Why: schema is a fixture-validated identifier; every value is $-bound.
                "(id, flow_id, job_id, step_key, attempt, claim_epoch, status) "
                "VALUES ($1, $2, $3, 'peer', 2, 2, 'awaited')",
                new_uuid(),
                flow_id,
                peer,
            )
        await deferral_tx.commit()
    finally:
        await peer_writer.close()
        await deferrer.close()
        await ledger_conn.close()

    assert cascade_task is not None
    await asyncio.wait_for(cascade_task, timeout=30)
    await cascade_conn.close()

    peer_row = await clean_pg_conn.fetchrow(
        f'SELECT status::text AS status, cancel_phase, metadata FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier.
        "WHERE id = $1",
        peer,
    )
    assert peer_row is not None
    ledger = _ledger_status(
        await clean_pg_conn.fetch(
            f'SELECT claim_epoch, status FROM "{schema}".wf_step_ledger WHERE job_id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
            peer,
        )
    )
    if peer_after == "running":
        assert peer_row["status"] == "running", dict(peer_row)
        assert int(peer_row["cancel_phase"]) == 1, dict(peer_row)
        peer_meta = (
            _json.loads(peer_row["metadata"])
            if isinstance(peer_row["metadata"], str)
            else dict(peer_row["metadata"])
        )
        record = peer_meta.get("peer_cancel") or {}
        assert record.get("by") == "peer_failure", peer_meta
        assert record.get("cascade_from") == str(failed_parent), peer_meta
        events = await clean_pg_conn.fetchval(
            f'SELECT count(*) FROM "{schema}".job_events '  # noqa: S608  # Why: schema is a fixture-validated identifier.
            "WHERE job_id = $1 AND kind = 'state_change'",
            peer,
        )
        assert int(events) == 0, "a cooperatively marked running peer writes no terminal event"
        assert ledger == {1: "running", 2: "running"}, (
            f"the running peer kept {ledger!r}: the claim that committed while the "
            "cascade waited is its own, and the cascade never fences it"
        )
    else:
        assert peer_row["status"] == "cancelled", dict(peer_row)
        detail = await clean_pg_conn.fetchval(
            f'SELECT detail FROM "{schema}".job_events '  # noqa: S608  # Why: schema is a fixture-validated identifier.
            "WHERE job_id = $1 AND kind = 'state_change'",
            peer,
        )
        assert detail is not None, "the peer cancel must record its state_change event"
        captured = parse_detail(detail)
        assert captured["from_state"] == "scheduled", captured
        assert captured["to_state"] == "cancelled", captured
        assert ledger == {1: "running", 2: "fenced"}, (
            f"the cascade fenced {ledger!r} - the claim that committed while it waited "
            "is a NEW epoch, and the old epoch's history is not the current claim"
        )


async def test_mark_retry_after_consume_records_the_post_epq_due_time(
    clean_pg_conn: asyncpg.Connection,
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The consuming retry's attempt row stamps the due time the row lock
    handed it, not the statement snapshot's.

    A concurrent reschedule commits while the retry waits for the row lock, so
    ``OLD.scheduled_at`` is the rescheduled instant; a pre-read would have the
    attempt record a due time the attempt was never claimed against.
    """
    schema = module_pg_schema.schema_name
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    job_id = await create_running_job(clean_pg_conn, schema, worker_id, attempt=1)
    snapshot_due = await clean_pg_conn.fetchval(
        f'SELECT scheduled_at FROM "{schema}".jobs WHERE id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
        job_id,
    )

    rescheduler = await asyncpg.connect(module_pg_schema.pg_dsn)
    reschedule_tx = rescheduler.transaction()
    await reschedule_tx.start()
    locked_due = await rescheduler.fetchval(
        f'UPDATE "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
        "SET scheduled_at = clock_timestamp() - interval '3 minutes' "
        "WHERE id = $1 RETURNING scheduled_at",
        job_id,
    )
    assert locked_due != snapshot_due, "the racing reschedule must change the due time"

    try:
        retry_task = asyncio.create_task(
            clean_jobs_app.backend.mark_retry_after(  # type: ignore[attr-defined]  # Why: JobsApp types deps/backend as object, as throughout the suite.
                JobId(job_id),
                worker_id,
                timedelta(seconds=30),
                consume_budget=True,
                attempt=1,
                claim_epoch=1,
            )
        )
        await _wait_for_xid_waiter(clean_pg_conn, await _xid_text(rescheduler))
        await reschedule_tx.commit()
    finally:
        await rescheduler.close()

    assert await asyncio.wait_for(retry_task, timeout=30) == "scheduled"
    attempt = await clean_pg_conn.fetchrow(
        f'SELECT due_at FROM "{schema}".job_attempts WHERE job_id = $1 AND attempt = 1',  # noqa: S608  # Why: schema is a fixture-validated identifier.
        job_id,
    )
    assert attempt is not None
    assert attempt["due_at"] == locked_due, (
        f"the attempt records due_at={attempt['due_at']!r} - the statement "
        f"snapshot's {snapshot_due!r}, not the {locked_due!r} the retry's row "
        "lock handed it"
    )


async def test_write_cancel_request_removes_the_reservation_key_only_when_terminal(
    clean_pg_conn: asyncpg.Connection,
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The cancel's terminal arm drops the page-width reservation; the running
    arm only stamps the request and keeps the row's live charge."""
    schema = module_pg_schema.schema_name
    reservation = _json.dumps({"version": 1, "width": 5})

    pending_id = await _seed_job(
        clean_pg_conn, schema, status="scheduled", actor=_CANCEL_ACTOR, tags=(_WAKE_TAG,)
    )
    worker_id = new_uuid()
    await create_worker(clean_pg_conn, schema, worker_id)
    running_id = await create_running_job(clean_pg_conn, schema, worker_id, attempt=1)
    for job_id in (pending_id, running_id):
        await clean_pg_conn.execute(
            f'UPDATE "{schema}".jobs SET metadata = metadata || $2::jsonb WHERE id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
            job_id,
            _json.dumps({"wf_emit_reservation": _json.loads(reservation)}),
        )

    assert await clean_jobs_app.backend.write_cancel_request(pending_id, "operator") is True
    assert await clean_jobs_app.backend.write_cancel_request(running_id, "operator") is True

    rows = {
        row["id"]: row
        for row in await clean_pg_conn.fetch(
            f'SELECT id, status::text AS status, metadata FROM "{schema}".jobs '  # noqa: S608  # Why: schema is a fixture-validated identifier.
            "WHERE id = ANY($1::uuid[])",
            [pending_id, running_id],
        )
    }
    assert rows[pending_id]["status"] == "cancelled"
    assert "wf_emit_reservation" not in parse_detail(rows[pending_id]["metadata"]), (
        "the terminalising arm must drop the reservation key, or the cancelled "
        "row keeps charging the run's derived capacity forever"
    )
    assert rows[running_id]["status"] == "running"
    assert parse_detail(rows[running_id]["metadata"])["wf_emit_reservation"] == (
        _json.loads(reservation)
    ), "the running arm only requests cancellation: the live row keeps its charge"


async def test_converge_schedule_reports_created_via_returning_old_and_new(
    clean_pg_conn: asyncpg.Connection,
    clean_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``_SCHEDULE_CONVERGE_SQL`` uses PostgreSQL 18 ``RETURNING (OLD.id IS NULL) AS created, NEW.*``
    to distinguish inserts from conflict updates atomically on PostgreSQL 18.6+."""
    backend = clean_jobs_app.backend
    schema = module_pg_schema.schema_name
    first_fire = datetime(2027, 1, 1, 3, 0, tzinfo=UTC)
    second_fire = datetime(2027, 1, 1, 5, 0, tzinfo=UTC)
    seeded_last_fired_at = datetime(2026, 12, 15, 3, 0, tzinfo=UTC)

    inserted = await backend.converge_schedule(
        ScheduleCreateArgs(
            actor="pg18_converge_actor",
            name="daily",
            cron_expr="0 3 * * *",
            timezone="UTC",
            dst_strategy="skip",
            next_fire_at=first_fire,
            enabled=False,
            owner="operator",
            metadata={"static_payload": {"v": 1}, "retained": "yes"},
        )
    )
    assert inserted.created is True
    assert inserted.schedule.cron_expr == "0 3 * * *"
    assert inserted.schedule.timezone == "UTC"
    assert inserted.schedule.dst_strategy == "skip"
    assert inserted.schedule.next_fire_at == first_fire
    assert inserted.schedule.enabled is False
    assert inserted.schedule.disabled_by == "operator"
    assert inserted.schedule.metadata == {"static_payload": {"v": 1}, "retained": "yes"}

    # Seed a non-NULL last_fired_at to verify conflict convergence preserves it.
    await clean_pg_conn.execute(
        f'UPDATE "{schema}".cron_schedules SET last_fired_at = $2 WHERE id = $1',  # noqa: S608  # Why: schema is a fixture-validated identifier; values are $-bound.
        inserted.schedule.id,
        seeded_last_fired_at,
    )

    # Conflict update with unchanged timing: OLD.id IS NOT NULL -> created=False,
    # NEW.* reflects merged metadata while preserving stored next_fire_at, last_fired_at, and disabled state.
    unchanged_timing = await backend.converge_schedule(
        ScheduleCreateArgs(
            actor="pg18_converge_actor",
            name="daily",
            cron_expr="0 3 * * *",
            timezone="UTC",
            dst_strategy="skip",
            next_fire_at=second_fire,
            enabled=True,
            owner="code",
            metadata={"static_payload": {"v": 2}},
        )
    )
    assert unchanged_timing.created is False
    assert unchanged_timing.schedule.id == inserted.schedule.id
    assert unchanged_timing.schedule.next_fire_at == first_fire
    assert unchanged_timing.schedule.last_fired_at == seeded_last_fired_at
    assert unchanged_timing.schedule.enabled is False
    assert unchanged_timing.schedule.disabled_by == "operator"
    assert unchanged_timing.schedule.metadata == {"static_payload": {"v": 2}, "retained": "yes"}

    # Conflict update with changed timing: created=False, NEW.* returns the new timing and next_fire_at
    # while preserving last_fired_at and lifecycle state.
    changed_timing = await backend.converge_schedule(
        ScheduleCreateArgs(
            actor="pg18_converge_actor",
            name="daily",
            cron_expr="0 5 * * *",
            timezone="America/New_York",
            dst_strategy="allof",
            next_fire_at=second_fire,
            enabled=True,
            owner="code",
            metadata={},
        )
    )
    assert changed_timing.created is False
    assert changed_timing.schedule.id == inserted.schedule.id
    assert changed_timing.schedule.cron_expr == "0 5 * * *"
    assert changed_timing.schedule.timezone == "America/New_York"
    assert changed_timing.schedule.dst_strategy == "allof"
    assert changed_timing.schedule.next_fire_at == second_fire
    assert changed_timing.schedule.last_fired_at == seeded_last_fired_at
    assert changed_timing.schedule.enabled is False
    assert changed_timing.schedule.disabled_by == "operator"
    assert changed_timing.schedule.metadata == {"retained": "yes"}

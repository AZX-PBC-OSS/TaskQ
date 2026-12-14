"""Real-PostgreSQL proofs for operator snooze.

The production verb is one guarded statement: it classifies the locked row,
reschedules it when eligible, and appends the ``admin_snooze`` state_change
event in the same transaction. This module drives that statement against a
schema built from the shipped migrations, so the facts only PostgreSQL can
produce are proven here rather than assumed:

* the atomic ``pending -> scheduled`` and monotonic ``scheduled -> scheduled``
  deferrals, including the counters the verb must leave alone,
* every refusal reason, including the ones the in-memory mirror cannot
  represent (``workflow``, ``deps_pending``) and the ones only a real row can
  carry (``cancelling``, ``deadline``, ``running``),
* the caller-supplied-connection form owning no transaction of its own,
* the three-write rollback: an ``admin_audit`` insert that fails inside the
  route's transaction takes the job row and its ``job_events`` row with it,
* the public lifecycle feed surfacing the deferral's event, and
* the two backends answering identical inputs identically.
"""

# ruff: noqa: S608  # Why: every schema interpolation is a fixture-validated
# test identifier and every value is $-bound.

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg
import pytest

from taskq import TaskQ
from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import Backend, EnqueueArgs, OperatorSnoozeRefusal
from taskq.backend._sql_fragments import ADMIN_SNOOZE_EVENT_REASON
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from tests.web_admin._fixtures import admin_app, get_csrf_then_post

pytestmark = pytest.mark.integration

#: A fixed past instant: ``pending`` on every backend, whatever its clock.
_PAST = datetime(2020, 1, 1, tzinfo=UTC)

_OPERATOR = "ops@example.com"

#: Tolerance on a deferral target computed from the server clock.
_CLOCK_TOLERANCE = timedelta(seconds=30)


class _RollbackError(Exception):
    """Raised inside a caller-owned transaction to prove the write joined it."""


def _args(
    *,
    actor: str = "test_actor",
    scheduled_at: datetime = _PAST,
    schedule_to_close: datetime | None = None,
) -> EnqueueArgs:
    return EnqueueArgs(
        id=new_job_id(),
        actor=actor,
        queue="default",
        payload={},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=scheduled_at,
        schedule_to_close=schedule_to_close,
    )


async def _insert_job(
    conn: asyncpg.Connection,
    schema: str,
    *,
    status: str = "pending",
    scheduled_at_sql: str = "clock_timestamp()",
    schedule_to_close_sql: str | None = None,
    step_key: str | None = None,
    fairness_key: str | None = None,
    metadata_sql: str = "'{}'::jsonb",
    deps_pending: int = 0,
    cancel_phase: int = 0,
    cancel_requested: bool = False,
    snooze_count: int = 0,
    assignment_routed: bool = False,
) -> UUID:
    """Seed one ``jobs`` row in a state the public writers cannot reach.

    The workflow, join-wait and in-flight-cancel refusals describe states an
    operator's hand-written SQL or another owner's writer can leave a queued row
    in; seeding them directly is how this suite exercises the guards that keep
    the deferral from laundering them.
    """
    job_id = new_job_id()
    schedule_to_close = f"{schedule_to_close_sql}" if schedule_to_close_sql is not None else "NULL"
    await conn.execute(
        f'INSERT INTO "{schema}".jobs ('
        "id, actor, queue, payload, status, max_attempts, retry_kind, scheduled_at, "
        "schedule_to_close, step_key, fairness_key, metadata, deps_pending, cancel_phase, "
        "cancel_requested_at, snooze_count, assignment_routed"
        ") VALUES ("
        f"$1, 'test_actor', 'default', '{{}}'::jsonb, $2::\"{schema}\".job_status, "
        "3, 'transient', "
        f"{scheduled_at_sql}, {schedule_to_close}, $3, $4, {metadata_sql}, $5, $6, "
        "CASE WHEN $7 THEN clock_timestamp() ELSE NULL END, $8, $9"
        ")",
        job_id,
        status,
        step_key,
        fairness_key,
        deps_pending,
        cancel_phase,
        cancel_requested,
        snooze_count,
        assignment_routed,
    )
    return job_id


async def _row(conn: asyncpg.Connection, schema: str, job_id: UUID) -> asyncpg.Record:
    row = await conn.fetchrow(f'SELECT * FROM "{schema}".jobs WHERE id = $1', job_id)
    assert row is not None
    return row


async def _events(conn: asyncpg.Connection, schema: str, job_id: UUID) -> list[asyncpg.Record]:
    return await conn.fetch(
        f'SELECT * FROM "{schema}".job_events WHERE job_id = $1 ORDER BY id', job_id
    )


def _detail(raw: Any) -> dict[str, Any]:
    from taskq._json import loads

    return loads(raw) if isinstance(raw, str) else dict(raw)


# ── The applied deferrals ──────────────────────────────────────────────


async def test_a_pending_job_is_deferred_onto_a_timer(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    args = _args()
    await backend.enqueue(args)

    before = datetime.now(UTC)
    outcome = await backend.snooze_job(
        args.id,
        delay_seconds=600,
        operator_subject=_OPERATOR,
        operator_reason="waiting on upstream",
    )
    after = datetime.now(UTC)

    assert outcome.applied
    assert outcome.scheduled_at is not None
    row = await _row(clean_pg_conn, schema, args.id)
    assert row["status"] == "scheduled"
    assert row["scheduled_at"] == outcome.scheduled_at
    assert before + timedelta(seconds=600) - _CLOCK_TOLERANCE <= row["scheduled_at"]
    assert row["scheduled_at"] <= after + timedelta(seconds=600) + _CLOCK_TOLERANCE
    # The operator verb moves the schedule and nothing else: the actor-visible
    # counter and the producer's routing marker stay exactly where they were.
    assert row["snooze_count"] == 0
    assert row["assignment_routed"] is False

    events = await _events(clean_pg_conn, schema, args.id)
    assert len(events) == 1
    assert events[0]["kind"] == "state_change"
    detail = _detail(events[0]["detail"])
    assert detail["from_state"] == "pending"
    assert detail["to_state"] == "scheduled"
    assert detail["reason"] == ADMIN_SNOOZE_EVENT_REASON
    assert detail["requested_delay_seconds"] == 600
    assert detail["effective_delay_seconds"] == 600
    assert detail["operator_reason"] == "waiting on upstream"
    assert detail["principal_subject"] == _OPERATOR
    assert datetime.fromisoformat(detail["scheduled_at"]) == row["scheduled_at"]


async def test_an_already_scheduled_job_is_pushed_further_out(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    args = _args(scheduled_at=datetime.now(UTC) + timedelta(hours=1))
    assert (await backend.enqueue(args)).status == "scheduled"

    before = datetime.now(UTC)
    outcome = await backend.snooze_job(args.id, delay_seconds=7200, operator_subject=_OPERATOR)

    assert outcome.applied
    row = await _row(clean_pg_conn, schema, args.id)
    assert row["status"] == "scheduled"
    assert row["scheduled_at"] >= before + timedelta(seconds=7200 - 30)
    events = await _events(clean_pg_conn, schema, args.id)
    assert _detail(events[0]["detail"])["from_state"] == "scheduled"


async def test_a_deferral_that_is_not_later_writes_nothing(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """Monotonic in both directions: an already-later schedule is reported, not
    pulled earlier, and the refusal leaves zero rows behind (no event, no
    admin-audit-shaped write, no row change)."""
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    args = _args(scheduled_at=datetime.now(UTC) + timedelta(hours=1))
    await backend.enqueue(args)
    before = await _row(clean_pg_conn, schema, args.id)

    outcome = await backend.snooze_job(args.id, delay_seconds=60, operator_subject=_OPERATOR)

    assert not outcome.applied
    assert outcome.refusal == "already_deferred_later"
    assert outcome.scheduled_at == before["scheduled_at"]
    assert await _row(clean_pg_conn, schema, args.id) == before
    assert await _events(clean_pg_conn, schema, args.id) == []


async def test_the_deferral_preserves_the_actor_counters(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    job_id = await _insert_job(clean_pg_conn, schema, snooze_count=7, assignment_routed=False)

    outcome = await backend.snooze_job(job_id, delay_seconds=30, operator_subject=_OPERATOR)

    assert outcome.applied
    row = await _row(clean_pg_conn, schema, job_id)
    assert row["snooze_count"] == 7
    assert row["assignment_routed"] is False


# ── Refusals ───────────────────────────────────────────────────────────


#: The workflow run the seeded node belongs to. A flow id is a UUID, and the
#: fairness-cohort constraint requires a node's ``fairness_key`` to equal it.
_FLOW_ID = str(new_uuid())


@dataclass(frozen=True)
class _RefusalCase:
    """One seeded pre-state and the refusal it must produce."""

    seed: dict[str, Any]
    refusal: OperatorSnoozeRefusal


_REFUSAL_CASES: dict[str, _RefusalCase] = {
    "terminal": _RefusalCase(seed={"status": "failed"}, refusal="terminal"),
    "running": _RefusalCase(seed={"status": "running"}, refusal="running"),
    "workflow": _RefusalCase(
        seed={
            "step_key": "charge",
            "fairness_key": _FLOW_ID,
            "metadata_sql": f"""'{{"flow_id": "{_FLOW_ID}"}}'::jsonb""",
        },
        refusal="workflow",
    ),
    "deps_pending": _RefusalCase(
        seed={
            "step_key": "join",
            "fairness_key": _FLOW_ID,
            "metadata_sql": f"""'{{"flow_id": "{_FLOW_ID}"}}'::jsonb""",
            "deps_pending": 2,
        },
        refusal="deps_pending",
    ),
    "cancelling": _RefusalCase(
        seed={"cancel_phase": 1, "cancel_requested": True}, refusal="cancelling"
    ),
}


@pytest.mark.parametrize("case_name", sorted(_REFUSAL_CASES))
async def test_an_ineligible_row_is_refused_and_left_untouched(
    case_name: str,
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    job_id = await _insert_job(clean_pg_conn, schema, **_REFUSAL_CASES[case_name].seed)
    before = await _row(clean_pg_conn, schema, job_id)

    outcome = await backend.snooze_job(
        job_id,
        delay_seconds=600,
        operator_subject=_OPERATOR,
        operator_reason="please defer",
    )

    assert outcome.refusal == _REFUSAL_CASES[case_name].refusal
    assert not outcome.applied
    assert await _row(clean_pg_conn, schema, job_id) == before
    assert await _events(clean_pg_conn, schema, job_id) == []


async def test_the_deadline_guard_refuses_a_deferral_beyond_the_budget(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    job_id = await _insert_job(
        clean_pg_conn,
        schema,
        schedule_to_close_sql="clock_timestamp() + interval '30 seconds'",
    )

    outcome = await backend.snooze_job(job_id, delay_seconds=600, operator_subject=_OPERATOR)

    assert outcome.refusal == "deadline"
    assert await _events(clean_pg_conn, schema, job_id) == []


async def test_the_deadline_guard_and_the_written_target_share_one_instant(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """A deferral must never land beyond the deadline the guard just accepted.

    The candidate instant is computed once and shared by the deadline check,
    the monotonicity check, and the written schedule. If PostgreSQL inlines the
    CTEs and re-evaluates the volatile clock, the accepted write can otherwise
    land a few microseconds past ``schedule_to_close``.
    """
    schema = module_pg_schema.schema_name
    backend = module_jobs_app.backend
    job_id = await _insert_job(
        clean_pg_conn,
        schema,
        schedule_to_close_sql="clock_timestamp() + interval '1 second'",
    )

    outcome = await backend.snooze_job(job_id, delay_seconds=1, operator_subject=_OPERATOR)

    row = await _row(clean_pg_conn, schema, job_id)
    assert row["scheduled_at"] <= row["schedule_to_close"], (
        "the deadline guard accepted one instant and the write used a later one"
    )
    if outcome.applied:
        assert outcome.scheduled_at == row["scheduled_at"]
    else:
        assert outcome.refusal == "deadline"


async def test_a_missing_job_is_not_found(module_jobs_app: JobsApp) -> None:
    outcome = await module_jobs_app.backend.snooze_job(
        new_job_id(), delay_seconds=60, operator_subject=_OPERATOR
    )
    assert outcome.refusal == "not_found"


# ── The caller-supplied-connection form ────────────────────────────────


async def test_the_connection_form_joins_the_callers_transaction(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """``snooze_job_with_conn`` owns no transaction: the caller's rollback takes
    the reschedule and its event with it, which is what makes the admin route's
    single transaction able to span the write and its audit row."""
    backend = module_jobs_app.backend
    args = _args()
    await backend.enqueue(args)

    with pytest.raises(_RollbackError):
        async with clean_pg_conn.transaction():
            outcome = await backend.snooze_job_with_conn(
                clean_pg_conn, args.id, delay_seconds=600, operator_subject=_OPERATOR
            )
            assert outcome.applied
            # Visible inside the caller's transaction...
            assert (await _row(clean_pg_conn, module_pg_schema.schema_name, args.id))[
                "status"
            ] == "scheduled"
            raise _RollbackError

    # ...and gone once the caller rolls back.
    row = await _row(clean_pg_conn, module_pg_schema.schema_name, args.id)
    assert row["status"] == "pending"
    assert row["scheduled_at"] == _PAST
    assert await _events(clean_pg_conn, module_pg_schema.schema_name, args.id) == []


# ── The route's three-write transaction ────────────────────────────────


async def test_a_failing_audit_insert_rolls_back_the_job_and_its_event(
    jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The route writes the job row, its ``job_events`` row and its
    ``admin_audit`` row in one transaction. With the audit table missing (a
    schema the migration has not reached, the one failure this transaction can
    genuinely hit), the whole deferral must roll back: a landed reschedule with
    no audit record is exactly the split-brain the same-transaction rule exists
    to prevent."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    # jobs_app owns a schema of its own (dropped and rebuilt per test), so the
    # damaged table below never outlives this test.
    backend = jobs_app.backend
    schema = backend.schema
    pool = jobs_app.deps.worker_pool
    args = _args()
    await backend.enqueue(args)

    app = admin_app(pool, schema, backend=backend)
    async with pool.acquire() as setup_conn:
        await setup_conn.execute(f'DROP TABLE "{schema}".admin_audit')

    with pytest.raises(asyncpg.exceptions.UndefinedTableError):
        await get_csrf_then_post(
            app,
            "/jobs",
            f"/jobs/{args.id}/snooze",
            data={"delay_seconds": "600"},
        )

    async with pool.acquire() as check_conn:
        row = await _row(check_conn, schema, args.id)
        assert row["status"] == "pending"
        assert await _events(check_conn, schema, args.id) == []


async def test_the_route_defers_the_job_and_records_who_asked(
    clean_pg_conn: asyncpg.Connection,
    module_pg_schema: ModulePgSchema,
    module_pg_pool: asyncpg.Pool,
    module_jobs_app: JobsApp,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End to end through the served route: one audit row naming the operator,
    the requested delay and the deferral target, and one lifecycle event."""
    monkeypatch.setenv("TASKQ_ENVIRONMENT", "dev")
    monkeypatch.setenv("TASKQ_ADMIN_ACTIONS_ENABLED", "true")
    monkeypatch.setenv("TASKQ_ADMIN_UI_SECURE_COOKIES", "false")
    schema = module_pg_schema.schema_name
    args = _args()
    await module_jobs_app.backend.enqueue(args)
    app = admin_app(module_pg_pool, schema, backend=module_jobs_app.backend)

    resp = await get_csrf_then_post(
        app,
        "/jobs",
        f"/jobs/{args.id}/snooze",
        data={"delay_seconds": "600", "reason": "maintenance window"},
    )

    assert resp.status_code == 303
    assert resp.headers["location"] == f"/jobs/{args.id}"
    audit = await clean_pg_conn.fetch(
        f'SELECT * FROM "{schema}".admin_audit WHERE target_id = $1', str(args.id)
    )
    assert len(audit) == 1
    assert audit[0]["action"] == "job.snooze"
    assert audit[0]["target_type"] == "job"
    assert audit[0]["reason"] == "maintenance window"
    detail = _detail(audit[0]["detail"])
    assert detail["requested_delay_seconds"] == 600
    assert (
        datetime.fromisoformat(detail["scheduled_at"])
        == (await _row(clean_pg_conn, schema, args.id))["scheduled_at"]
    )

    events = await _events(clean_pg_conn, schema, args.id)
    assert [_detail(e["detail"])["reason"] for e in events] == [ADMIN_SNOOZE_EVENT_REASON]


# ── The public lifecycle feed ──────────────────────────────────────────


async def test_watch_events_surfaces_the_deferral(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    module_pg_schema: ModulePgSchema,
) -> None:
    """The deferral is a lifecycle event like any other transition: a consumer
    tailing ``watch_events`` sees it, with the reason that says an operator
    (not the actor, not a sweep) rescheduled the job."""
    schema = module_pg_schema.schema_name
    args = _args()
    await module_jobs_app.backend.enqueue(args)
    outcome = await module_jobs_app.backend.snooze_job(
        args.id, delay_seconds=600, operator_subject=_OPERATOR
    )
    assert outcome.applied
    # Age the row past the feed's visibility margin instead of waiting for it.
    await clean_pg_conn.execute(
        f"UPDATE \"{schema}\".job_events SET occurred_at = clock_timestamp() - interval '1 hour' "
        "WHERE job_id = $1",
        args.id,
    )

    async with TaskQ(dsn=module_pg_schema.pg_dsn, schema=schema) as client:
        stream = client.watch_events(after_id=0, job_ids=[args.id], poll_interval=0.02)
        async with contextlib.aclosing(stream):
            event = await asyncio.wait_for(anext(stream), timeout=10)

    assert event.job_id == args.id
    assert event.kind == "state_change"
    assert event.detail["reason"] == ADMIN_SNOOZE_EVENT_REASON
    assert event.detail["principal_subject"] == _OPERATOR


# ── Backend parity ─────────────────────────────────────────────────────


async def test_both_backends_answer_the_same_operator_snooze_inputs(
    backend_pair: Backend,
) -> None:
    """The mirror must be observably equivalent at this seam, so the same
    inputs are driven through both backends and the answers compared: the
    applied deferral's row state, the terminal refusal, the missing-row
    refusal, and the loud delay validation. Clock-independent pre-states keep
    the comparison honest (a fixed past instant is ``pending`` on both)."""
    backend = backend_pair

    pending = _args()
    await backend.enqueue(pending)
    applied = await backend.snooze_job(pending.id, delay_seconds=600, operator_subject=_OPERATOR)
    assert applied.applied
    row = await backend.get(pending.id)
    assert row is not None
    assert row.status == "scheduled"
    assert row.scheduled_at == applied.scheduled_at
    assert row.snooze_count == 0
    assert row.assignment_routed is False

    cancelled = _args()
    await backend.enqueue(cancelled)
    assert await backend.write_cancel_request(cancelled.id, "offboard")
    terminal = await backend.snooze_job(cancelled.id, delay_seconds=60, operator_subject=_OPERATOR)
    assert terminal.refusal == "terminal"
    assert terminal.scheduled_at is None

    missing = await backend.snooze_job(new_job_id(), delay_seconds=60, operator_subject=_OPERATOR)
    assert missing.refusal == "not_found"
    assert missing.scheduled_at is None

    with pytest.raises(ValueError, match="operator snooze delay"):
        await backend.snooze_job(pending.id, delay_seconds=0, operator_subject=_OPERATOR)


async def test_both_backends_answer_the_connection_form_identically(
    clean_pg_conn: asyncpg.Connection,
    module_jobs_app: JobsApp,
    memory_jobs: InMemoryBackend,
) -> None:
    """The caller-supplied-connection form answers the same on both backends.

    PostgreSQL writes on the handle inside the caller's transaction; the mirror
    acknowledges the handle and mutates its own store. The answers (applied,
    row status, and the refusal for a finished row) must still agree, or a test
    driving the admin route against the mirror certifies a path production
    would answer differently.
    """
    pg_backend = module_jobs_app.backend
    pg_args = _args()
    await pg_backend.enqueue(pg_args)
    async with clean_pg_conn.transaction():
        pg_applied = await pg_backend.snooze_job_with_conn(
            clean_pg_conn, pg_args.id, delay_seconds=600, operator_subject=_OPERATOR
        )
    pg_row = await pg_backend.get(pg_args.id)
    assert pg_row is not None

    mem_args = _args()
    await memory_jobs.enqueue(mem_args)
    mem_applied = await memory_jobs.snooze_job_with_conn(
        object(), mem_args.id, delay_seconds=600, operator_subject=_OPERATOR
    )
    mem_row = await memory_jobs.get(mem_args.id)
    assert mem_row is not None

    assert pg_applied.refusal == mem_applied.refusal is None
    assert pg_applied.applied and mem_applied.applied
    assert (pg_row.status, mem_row.status) == ("scheduled", "scheduled")

    assert await pg_backend.write_cancel_request(pg_args.id, "offboard")
    assert await memory_jobs.write_cancel_request(mem_args.id, "offboard")
    async with clean_pg_conn.transaction():
        pg_refused = await pg_backend.snooze_job_with_conn(
            clean_pg_conn, pg_args.id, delay_seconds=60, operator_subject=_OPERATOR
        )
    mem_refused = await memory_jobs.snooze_job_with_conn(
        object(), mem_args.id, delay_seconds=60, operator_subject=_OPERATOR
    )
    assert pg_refused.refusal == mem_refused.refusal == "terminal"
    assert pg_refused.scheduled_at is None and mem_refused.scheduled_at is None

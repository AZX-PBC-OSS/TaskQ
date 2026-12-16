"""PG integration tests for sub-enqueue transactional behavior.

Uses testcontainers PostgreSQL to verify that the sub-enqueue transactional
guarantee holds under real PG MVCC snapshot
visibility: child job INSERTs share the parent's transaction on the LOOP-scope
connection, and roll back atomically when the parent raises.

Scenarios:
  Transactional sub-job: parent succeeds, child visible
  Transactional sub-job: parent raises, child not in PG
  Snooze: child re-enqueued outside tx; parent transitions to scheduled
  Managed batch on commit: rows written once, the real-transaction log is
    cleared and never replayed
  Managed batch rolled back whole when the parent raises
  Refused inner batch (duplicate batch_id, exhausted cap): the parent's
    transaction stays usable and commits its own writes
  Snooze / RetryAfter: interleaved scalars and a managed batch roll back with
    the savepoint and are replayed in the actor's call order
  In-actor managed batch whose members fail: the batch aborts, its finalizer
    runs against the aborted batch, and each failed member is dead-lettered as
    a batch member
  Autonomous fallback: child persists even if parent fails
  Explicit connection override: child enqueued independently
  Startup warning fires when no LOOP-scope DB connection registered
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import replace as _dc_replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from pydantic import BaseModel, TypeAdapter

from taskq._di.registry import ProviderRegistry
from taskq._ids import new_job_id, new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import (
    EnqueueArgs,
    JobRow,
)
from taskq.backend.clock import Clock, SystemClock
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.dlq import DeadLetterFilter
from taskq.exceptions import (
    BatchIdExistsError,
    MaxPendingExceededError,
    RetryAfter,
    Snooze,
)
from taskq.retry import RetryPolicy
from taskq.settings import WorkerSettings
from taskq.testing.actor import StubActorConfig, default_actor_config
from taskq.testing.fixtures import JobsApp
from taskq.testing.jobs import make_job_row
from taskq.testing.pg import create_worker, seed_actors
from taskq.testing.spy import WarningSpy
from taskq.worker._consumer import consume_one_job
from taskq.worker.dispatch import dispatch_one_job
from tests._di_scopes import BootstrappedScopes

if TYPE_CHECKING:
    from taskq.backend.postgres import PostgresBackend

pytestmark = pytest.mark.integration

_NOW = datetime(2025, 1, 1, tzinfo=UTC)


class _ParentPayload(BaseModel):
    name: str = "parent"


class _ChildPayload(BaseModel):
    name: str = "child"


class _Result(BaseModel):
    ok: bool = True


def _child_actor_ref(
    *,
    name: str = "child_actor",
    queue: str = "default",
    retry: RetryPolicy | None = None,
    max_pending: int | None = None,
    unique_for: timedelta | None = None,
    fn: Callable[[_ChildPayload], Awaitable[_Result]] | None = None,
) -> ActorRef[_ChildPayload, _Result]:
    async def _succeeding_handler(payload: _ChildPayload) -> _Result:
        return _Result()

    return ActorRef(
        name=name,
        queue=queue,
        fn=fn if fn is not None else _succeeding_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=_ChildPayload,
        result_adapter=TypeAdapter(_Result),
        retry=retry if retry is not None else RetryPolicy(),
        result_ttl=None,
        singleton=False,
        unique_for=unique_for,
        max_pending=max_pending,
    )


_CHILD_REF = _child_actor_ref()
_FINALIZER_REF = _child_actor_ref(name="batch_finalizer")


def _batch_members(
    count: int, actor_ref: ActorRef[_ChildPayload, _Result] = _CHILD_REF
) -> list[EnqueueItem[_Result]]:
    return [EnqueueItem(actor_ref=actor_ref, payload=_ChildPayload()) for _ in range(count)]


async def _dispatch_job(
    conn: asyncpg.Connection,
    schema: str,
    worker_id: UUID,
    job_id: UUID,
) -> None:
    await conn.execute(
        f"UPDATE \"{schema}\".jobs SET status='running', attempt=attempt+1, locked_by_worker=$1, lock_expires_at=now()+interval '60 seconds', started_at=now(), last_heartbeat_at=now() WHERE id=$2 AND status='pending'",  # noqa: S608 # Why: schema validated by WorkerSettings; asyncpg has no parameter binding for identifiers
        worker_id,
        job_id,
    )


async def _enqueue_parent(backend: "PostgresBackend") -> JobRow:
    return await backend.enqueue(
        EnqueueArgs(
            id=new_job_id(),
            actor="parent_actor",
            queue="default",
            payload={"name": "parent"},
            max_attempts=3,
            retry_kind="transient",
            # None = immediate, in the server clock domain. An absolute
            # datetime.now() races the enqueue SQL's status boundary
            # (COALESCE($n, clock_timestamp()) > clock_timestamp()) -
            # with the testcontainer clock a fraction of a millisecond
            # behind the host, a warm asyncpg statement cache (sub-ms
            # sample→execute latency, as in the parallel suite) lands the
            # row 'scheduled', which _dispatch_job below cannot claim.
            scheduled_at=None,
        )
    )


async def _count_jobs(
    conn: asyncpg.Connection,
    schema: str,
    *,
    actor: str | None = None,
    status: str | None = None,
) -> int:
    where_parts: list[str] = []
    args: list[object] = []
    if actor is not None:
        where_parts.append("actor = $1")
        args.append(actor)
    if status is not None:
        idx = len(args) + 1
        where_parts.append(f"status = ${idx}")
        args.append(status)
    where = " AND ".join(where_parts) if where_parts else "TRUE"
    row = await conn.fetchrow(
        f'SELECT count(*) AS cnt FROM "{schema}".jobs WHERE {where}',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
        *args,
    )
    assert row is not None
    return row["cnt"]


async def _get_job_status(
    conn: asyncpg.Connection,
    schema: str,
    job_id: UUID,
) -> str | None:
    row = await conn.fetchrow(
        f'SELECT status FROM "{schema}".jobs WHERE id = $1',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
        job_id,
    )
    if row is None:
        return None
    return row["status"]


@dataclass
class _ParentAttempt:
    """What one transactional parent attempt leaves behind."""

    job_id: UUID
    enqueuer: SubJobEnqueuer


async def _run_parent_attempt(
    jobs_app: JobsApp,
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
) -> _ParentAttempt:
    """Run one attempt of a fresh parent job through the transactional
    consumer on a dedicated connection: the shape ``dispatch_one_job``
    builds for a slot (its own connection, its own ``SubJobEnqueuer``
    bound to it).

    The parent row is marked ``running`` by the same UPDATE a claim's final
    statement performs, so the attempt's fenced terminal writes land.
    """
    deps = jobs_app.deps
    backend = jobs_app.backend
    schema = deps.settings.schema_name
    worker_id = new_uuid()
    parent_job = await _enqueue_parent(backend)

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        await _dispatch_job(conn, schema, worker_id, parent_job.id)

    job_row = _dc_replace(
        make_job_row(actor="parent_actor", payload={"name": "parent"}),
        id=parent_job.id,
        locked_by_worker=worker_id,
    )
    async with deps.worker_pool.acquire() as transaction_conn:
        enqueuer = SubJobEnqueuer(
            loop_scope_resolved={asyncpg.Connection: transaction_conn},
            worker_pool=deps.worker_pool,
            backend=backend,
        )
        clk: Clock = SystemClock()
        with suppress(asyncio.CancelledError):
            await consume_one_job(
                backend,
                job_row,
                worker_id,
                run_actor=run_actor,
                actor_config=default_actor_config(),
                payload_type=_ParentPayload,
                clock=clk,
                enqueuer=enqueuer,
                transaction_conn=transaction_conn,
            )
    return _ParentAttempt(job_id=parent_job.id, enqueuer=enqueuer)


# ── Transactional sub-job: parent succeeds, child visible ──────


async def test_parent_succeeds_child_visible(
    jobs_app: JobsApp,
) -> None:
    """Parent succeeds with LOOP-scope conn; child row is visible in PG."""
    schema = jobs_app.deps.settings.schema_name

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())
        return {"ok": True}

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor", status="pending")
        parent_status = await _get_job_status(check_conn, schema, attempt.job_id)

    assert child_count == 1, "child row should exist in PG with status='pending'"
    assert parent_status == "succeeded", "parent should have status='succeeded'"


async def test_parent_raises_child_not_in_pg(
    jobs_app: JobsApp,
) -> None:
    """Parent raises after enqueueing child; child not in PG (rolled back)."""
    schema = jobs_app.deps.settings.schema_name

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())
        raise RuntimeError("parent failed")

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")
        parent_status = await _get_job_status(check_conn, schema, attempt.job_id)

    assert child_count == 0, "child row should NOT exist in PG after rollback"
    assert parent_status in ("failed", "scheduled"), (
        f"parent should be failed or scheduled for retry, got {parent_status!r}"
    )


# ── Snooze: savepoint rollback + child re-enqueue; parent transitions to scheduled ──


async def test_snooze_re_enqueues_child(
    jobs_app: JobsApp,
) -> None:
    """Parent enqueues child then raises Snooze; child re-enqueued outside tx, parent scheduled."""
    schema = jobs_app.deps.settings.schema_name

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())
        raise Snooze(timedelta(seconds=60))

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")
        parent_row = await check_conn.fetchrow(
            f'SELECT status, scheduled_at FROM "{schema}".jobs WHERE id = $1',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            attempt.job_id,
        )

    assert child_count == 1, "child row should exist in PG (re-enqueued outside tx) after Snooze"
    assert parent_row is not None
    assert parent_row["status"] == "scheduled", (
        f"parent should be 'scheduled' after Snooze, got {parent_row['status']!r}"
    )


# ── Managed batch on the parent's commit ──────────────────────────────


async def test_managed_batch_commits_once_and_is_never_replayed(
    jobs_app: JobsApp,
) -> None:
    """A managed batch and the scalars beside it are written inside the
    parent's transaction and land exactly once on its commit.

    The batch and each scalar are already stored at commit time, so the
    post-commit ``flush_buffer()`` must only clear the real-transaction log.
    Replaying it would re-insert the scalars at their written ids (a primary
    key violation) and re-create the batch row, surfacing as
    ``sub_enqueue_flush_error`` lines and a ``sub_enqueue_flush_failed``
    event on a job the caller was told succeeded.
    """
    backend = jobs_app.backend
    schema = jobs_app.deps.settings.schema_name
    batch_id = new_uuid()
    before: list[UUID] = []
    after: list[UUID] = []
    members: list[UUID] = []
    finalizers: list[UUID] = []

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        before.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        batch = await ctx.jobs.enqueue_batch(
            _batch_members(2),
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(2),
            finalizer=EnqueueItem(actor_ref=_FINALIZER_REF, payload=_ChildPayload()),
        )
        members.extend(handle.job_id for handle in batch.item_handles[:2])
        assert batch.finalizer_handle is not None
        finalizers.append(batch.finalizer_handle.job_id)
        after.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        return {"ok": True}

    with structlog.testing.capture_logs() as logs:
        attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")
        finalizer_count = await _count_jobs(check_conn, schema, actor="batch_finalizer")
        parent_status = await _get_job_status(check_conn, schema, attempt.job_id)

    assert parent_status == "succeeded"
    # before + after + the two members, each written once.
    assert child_count == 4, (
        f"expected 4 child rows, found {child_count} (a replay duplicated work)"
    )
    assert finalizer_count == 1, f"expected one finalizer row, found {finalizer_count}"
    assert attempt.enqueuer.drain_for_re_enqueue() == [], (
        "the commit left operations in the real-transaction log: a later "
        "Snooze on this enqueuer would replay work that is already stored"
    )
    replay_failures = [
        entry
        for entry in logs
        if entry["event"] in ("sub_enqueue_flush_error", "sub_enqueue_flush_failed")
    ]
    assert replay_failures == [], (
        "the post-commit flush replayed the real-transaction log instead of "
        f"clearing it: {replay_failures}"
    )

    batch_row = await backend.get_batch(batch_id)
    assert batch_row is not None
    assert batch_row.expected_size == 2
    assert batch_row.finalizer_job_id == finalizers[0]

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        member_rows = await check_conn.fetch(
            f"SELECT id, metadata FROM \"{schema}\".jobs WHERE metadata->>'batch_id' = $1",  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            str(batch_id),
        )
    assert sorted(str(row["id"]) for row in member_rows) == sorted(str(m) for m in members), (
        "the stored members must be exactly the two the actor enqueued"
    )
    for job_id in (*before, *after, *finalizers):
        stored = await backend.get(job_id)
        assert stored is not None, (
            f"job {job_id} was written inside the transaction but did not commit"
        )


async def test_parent_failure_rolls_back_the_managed_batch_atomically(
    jobs_app: JobsApp,
) -> None:
    """A parent that raises after enqueuing a managed batch leaves no trace of
    it: no batches row, no members, no finalizer."""
    backend = jobs_app.backend
    schema = jobs_app.deps.settings.schema_name
    batch_id = new_uuid()

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        await ctx.jobs.enqueue_batch(
            _batch_members(2),
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(2),
            finalizer=EnqueueItem(actor_ref=_FINALIZER_REF, payload=_ChildPayload()),
        )
        raise RuntimeError("parent failed")

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")
        finalizer_count = await _count_jobs(check_conn, schema, actor="batch_finalizer")
        parent_status = await _get_job_status(check_conn, schema, attempt.job_id)

    assert await backend.get_batch(batch_id) is None, (
        "the batches row outlived the parent's rollback"
    )
    assert child_count == 0, f"the batch members outlived the rollback ({child_count} rows)"
    assert finalizer_count == 0, f"the finalizer outlived the rollback ({finalizer_count} rows)"
    assert parent_status in ("failed", "scheduled")


async def test_duplicate_batch_refusal_leaves_the_parent_transaction_usable(
    jobs_app: JobsApp,
) -> None:
    """A managed batch that loses to an existing batch row is refused inside
    its own savepoint; the parent catches the refusal and still commits its
    own sub-job and its success."""
    backend = jobs_app.backend
    schema = jobs_app.deps.settings.schema_name
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        queue="default",
        expected_size=1,
        failure_threshold=2,
        finalizer_job_id=None,
        originating_actor=None,
    )
    refusals: list[Exception] = []
    committed: list[UUID] = []

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        try:
            await ctx.jobs.enqueue_batch(
                _batch_members(2),
                batch_id=batch_id,
                failure_policy=AbortBatchAfter(2),
                finalizer=EnqueueItem(actor_ref=_FINALIZER_REF, payload=_ChildPayload()),
            )
        except BatchIdExistsError as exc:
            refusals.append(exc)
        committed.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        return {"ok": True}

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    assert len(refusals) == 1, "the duplicate batch_id must be refused, not silently accepted"
    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")
        finalizer_count = await _count_jobs(check_conn, schema, actor="batch_finalizer")
        parent_status = await _get_job_status(check_conn, schema, attempt.job_id)

    assert parent_status == "succeeded", (
        "the parent's own transaction did not survive the refused inner batch: "
        f"status is {parent_status!r}"
    )
    stored = await backend.get(committed[0])
    assert stored is not None and stored.status == "pending", (
        "the sub-job written after the caught refusal did not commit with the parent"
    )
    assert child_count == 1, f"the refused members were stored after all ({child_count} rows)"
    assert finalizer_count == 0, "the refused batch's finalizer survived the savepoint rollback"
    batch_row = await backend.get_batch(batch_id)
    assert batch_row is not None and batch_row.expected_size == 1, (
        "the pre-existing batches row must be untouched by the refused call"
    )


async def test_cap_refusal_leaves_the_parent_transaction_usable(
    jobs_app: JobsApp,
) -> None:
    """A managed batch refused at a member actor's ``max_pending`` cap is
    refused inside its own savepoint; the parent catches the refusal and still
    commits its own sub-job and its success."""
    backend = jobs_app.backend
    schema = jobs_app.deps.settings.schema_name
    capped_ref = _child_actor_ref(name="capped_child", max_pending=1)
    # Fill the actor's one-job budget so the batch's members cannot be admitted.
    await backend.enqueue(
        EnqueueArgs(
            id=new_job_id(),
            actor="capped_child",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=None,
        )
    )
    refusals: list[Exception] = []

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        try:
            await ctx.jobs.enqueue_batch(
                _batch_members(2, actor_ref=capped_ref),
                failure_policy=AbortBatchAfter(2),
            )
        except MaxPendingExceededError as exc:
            refusals.append(exc)
        await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())
        return {"ok": True}

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    assert len(refusals) == 1, "the over-cap batch must be refused, not silently accepted"
    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        capped_count = await _count_jobs(check_conn, schema, actor="capped_child")
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")
        parent_status = await _get_job_status(check_conn, schema, attempt.job_id)

    assert parent_status == "succeeded", (
        f"the parent's transaction did not survive the refused batch (status {parent_status!r})"
    )
    assert child_count == 1, "the sub-job written after the caught refusal did not commit"
    assert capped_count == 1, f"the refused members were stored after all ({capped_count} rows)"


# ── Snooze / RetryAfter: interleaved scalars and a managed batch replay ──


def _sub_signal(signal: type[Snooze] | type[RetryAfter]) -> Snooze | RetryAfter:
    return signal(timedelta(seconds=60))


@pytest.mark.parametrize(
    "signal",
    [Snooze, RetryAfter],
    ids=["snooze", "retry_after"],
)
async def test_rollback_replays_interleaved_scalars_and_a_managed_batch_in_call_order(
    jobs_app: JobsApp,
    signal: type[Snooze] | type[RetryAfter],
) -> None:
    """A ``Snooze`` / ``RetryAfter`` rolls the parent's savepoint back and
    replays the batch as one atomic unit in the actor's call order: the
    scalars enqueued before it are stored first, the scalars enqueued after it
    last, and every replayed job is attributed to this parent."""
    schema = jobs_app.deps.settings.schema_name
    batch_id = new_uuid()
    before: list[UUID] = []
    after: list[UUID] = []
    members: list[UUID] = []
    finalizers: list[UUID] = []

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        before.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        batch = await ctx.jobs.enqueue_batch(
            _batch_members(2),
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(2),
            finalizer=EnqueueItem(actor_ref=_FINALIZER_REF, payload=_ChildPayload()),
        )
        members.extend(handle.job_id for handle in batch.item_handles[:2])
        assert batch.finalizer_handle is not None
        finalizers.append(batch.finalizer_handle.job_id)
        after.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        raise _sub_signal(signal)

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        parent_row = await check_conn.fetchrow(
            f'SELECT status, error_class FROM "{schema}".jobs WHERE id = $1',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            attempt.job_id,
        )
        replayed = await check_conn.fetch(
            f'SELECT id, actor, created_at, parent_id FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            [*before, *after, *members, *finalizers],
        )
        batch_row = await check_conn.fetchrow(
            f'SELECT expected_size, finalizer_job_id FROM "{schema}".batches WHERE id = $1',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            batch_id,
        )

    # The deferral was honoured: a replay failure would have routed the attempt
    # to the failure handler and stamped error_class instead.
    assert parent_row is not None
    assert parent_row["status"] == "scheduled"
    assert parent_row["error_class"] is None

    by_id = {row["id"]: row for row in replayed}
    for job_id in (*before, *after, *members, *finalizers):
        assert job_id in by_id, f"job {job_id} was lost by the savepoint rollback and replayed"

    # Attributed to the right job: a sibling's work replayed from this
    # enqueuer would carry, or be missing, this parent's id.
    for row in replayed:
        assert row["parent_id"] == attempt.job_id
    assert sorted(str(row["id"]) for row in replayed if row["actor"] == "child_actor") == sorted(
        str(job_id) for job_id in (*before, *members, *after)
    )

    assert batch_row is not None, "the batch row was not replayed with its members"
    assert batch_row["expected_size"] == 2
    assert batch_row["finalizer_job_id"] == finalizers[0]

    # Call order, observed on the rows' server-side transaction timestamps:
    # each replayed operation commits separately, so the batch's writes
    # (finalizer, row, members) sit between the scalars around it.
    batch_writes = [by_id[job_id]["created_at"] for job_id in (*members, *finalizers)]
    assert by_id[before[0]]["created_at"] < min(batch_writes), (
        "the managed batch was replayed before the scalar the actor enqueued before it"
    )
    assert max(batch_writes) < by_id[after[0]]["created_at"], (
        "the managed batch was replayed after the scalar the actor enqueued after it"
    )


@pytest.mark.parametrize(
    "signal",
    [Snooze, RetryAfter],
    ids=["snooze", "retry_after"],
)
async def test_rollback_replays_a_plain_batch_as_one_bulk_write_in_call_order(
    jobs_app: JobsApp,
    signal: type[Snooze] | type[RetryAfter],
) -> None:
    """A plain sub-batch replays through one bulk insert after the savepoint
    rollback, between the scalars around it, and every member lands once.

    The bulk write is what keeps the replay identical to the call the actor
    made inside the transaction: a member-by-member replay through scalar
    enqueues would re-decide ``unique_for`` and ordering per item. The two
    members share an identity inside that window, so scalar replay would
    collapse them onto one row instead of restoring both writes.
    """
    backend = jobs_app.backend
    schema = jobs_app.deps.settings.schema_name
    batch_id = new_uuid()
    windowed_ref = _child_actor_ref(unique_for=timedelta(minutes=15))
    before: list[UUID] = []
    after: list[UUID] = []
    members: list[UUID] = []

    async def run_actor(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        before.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        batch = await ctx.jobs.enqueue_batch(
            [
                EnqueueItem(
                    actor_ref=windowed_ref,
                    payload=_ChildPayload(),
                    identity_key="shared-child-identity",
                ),
                EnqueueItem(
                    actor_ref=windowed_ref,
                    payload=_ChildPayload(),
                    identity_key="shared-child-identity",
                ),
            ],
            batch_id=batch_id,
        )
        members.extend(handle.job_id for handle in batch.item_handles)
        after.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)
        raise _sub_signal(signal)

    attempt = await _run_parent_attempt(jobs_app, run_actor)

    async with jobs_app.deps.worker_pool.acquire() as check_conn:
        parent_row = await check_conn.fetchrow(
            f'SELECT status, error_class FROM "{schema}".jobs WHERE id = $1',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            attempt.job_id,
        )
        replayed = await check_conn.fetch(
            f'SELECT id, created_at, parent_id FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',  # noqa: S608 # Why: test-only; schema validated by WorkerSettings
            [*before, *members, *after],
        )
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")

    # The replay succeeded: a replay failure would have routed the attempt to
    # the failure handler and stamped error_class instead of re-scheduling it.
    assert parent_row is not None
    assert parent_row["status"] == "scheduled"
    assert parent_row["error_class"] is None
    assert child_count == 4, (
        f"expected the two scalars and two members once each, found {child_count}"
    )

    by_id = {row["id"]: row for row in replayed}
    assert set(by_id) == {*before, *members, *after}
    for row in replayed:
        assert row["parent_id"] == attempt.job_id
    for member_id in members:
        stored = await backend.get(member_id)
        assert stored is not None
        assert stored.metadata.get("batch_id") == str(batch_id)

    # Call order, observed on the rows' server-side transaction timestamps:
    # the batch's writes sit between the scalars around it.
    member_writes = [by_id[job_id]["created_at"] for job_id in members]
    assert by_id[before[0]]["created_at"] < min(member_writes), (
        "the plain batch was replayed before the scalar the actor enqueued before it"
    )
    assert max(member_writes) < by_id[after[0]]["created_at"], (
        "the plain batch was replayed after the scalar the actor enqueued after it"
    )


# ── In-actor managed batch: member failure aborts, finalizer runs, DLQ ──


async def test_in_actor_batch_failure_aborts_the_batch_and_dead_letters_its_members(
    jobs_app: JobsApp,
) -> None:
    """A managed batch enqueued from inside an actor, whose members fail
    terminally, aborts at its threshold; the finalizer then runs against the
    aborted batch and each failed member enters the dead-letter queue marked
    as a batch member."""
    backend = jobs_app.backend
    deps = jobs_app.deps
    schema = deps.settings.schema_name
    batch_id = new_uuid()
    members: list[UUID] = []
    finalizers: list[UUID] = []
    batch_status_at_finalizer: list[str | None] = []

    async def always_fails(payload: _ChildPayload) -> _Result:
        raise RuntimeError("member failed")

    async def finalizer(payload: _ChildPayload) -> _Result:
        batch_row = await backend.get_batch(batch_id)
        batch_status_at_finalizer.append(None if batch_row is None else batch_row.status)
        return _Result()

    member_ref = _child_actor_ref(
        name="abort_member", retry=RetryPolicy(max_attempts=1), fn=always_fails
    )
    finalizer_ref = _child_actor_ref(name=_FINALIZER_REF.name, fn=finalizer)
    actor_refs = {member_ref.name: member_ref, finalizer_ref.name: finalizer_ref}

    async def fan_out(_job: JobRow, ctx: JobContext[BaseModel]) -> object:
        batch = await ctx.jobs.enqueue_batch(
            _batch_members(2, actor_ref=member_ref),
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(1),
            finalizer=EnqueueItem(actor_ref=finalizer_ref, payload=_ChildPayload()),
        )
        members.extend(handle.job_id for handle in batch.item_handles[:2])
        assert batch.finalizer_handle is not None
        finalizers.append(batch.finalizer_handle.job_id)
        return {"ok": True}

    attempt = await _run_parent_attempt(jobs_app, fan_out)
    parent_row = await backend.get(attempt.job_id)
    assert parent_row is not None and parent_row.status == "succeeded"

    # Both members and the finalizer are claimable; the parent is terminal.
    seed_conn = await asyncpg.connect(str(deps.settings.pg_dsn))
    try:
        await seed_actors(seed_conn, schema, actors=list(actor_refs))
    finally:
        await seed_conn.close()
    claim_worker = new_uuid()
    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, claim_worker)
    claimed = await backend.dispatch_batch(claim_worker, ["default"], 10, timedelta(seconds=120))
    assert {row.id for row in claimed} == {*members, *finalizers}

    registry = ProviderRegistry()
    async with BootstrappedScopes(registry) as scopes:
        enqueuer = SubJobEnqueuer(
            loop_scope_resolved=scopes.loop_scope.resolved_cache(),
            worker_pool=deps.worker_pool,
            backend=backend,
        )
        # The members run first: the first terminal failure aborts the batch,
        # which the finalizer must then observe.
        ordered = [
            *(row for row in claimed if row.id in members),
            *(row for row in claimed if row.id not in members),
        ]
        for row in ordered:
            outcome = await dispatch_one_job(
                backend=backend,
                deps=deps,
                job=row,
                worker_id=claim_worker,
                registry=registry,
                process_scope=scopes.process_scope,
                thread_scope=scopes.thread_scope,
                loop_scope=scopes.loop_scope,
                actor_ref=actor_refs[row.actor],
                actor_config=StubActorConfig(retry=RetryPolicy(max_attempts=1)),
                clock=SystemClock(),
                active_jobs=deps.active_jobs,
                enqueuer=enqueuer,
            )
            expected = "failed" if row.id in members else "succeeded"
            assert outcome == expected, f"{row.actor} ended {outcome!r}, expected {expected!r}"

    batch_row = await backend.get_batch(batch_id)
    assert batch_row is not None
    assert batch_row.status == "aborted", (
        "the first terminal member failure must abort an AbortBatchAfter(1) batch, "
        f"batch status is {batch_row.status!r}"
    )
    assert batch_status_at_finalizer == ["aborted"], (
        "the finalizer ran before the batch reached its aborted state"
    )

    page = await backend.list_dead_letters(DeadLetterFilter(), limit=10)
    assert {entry.source_job_id for entry in page.entries} == set(members), (
        "both terminal members must be dead-lettered exactly once"
    )
    assert all(entry.has_batch_id for entry in page.entries), (
        "a member of an in-actor managed batch must be recorded as a batch member"
    )


# ── Autonomous fallback: child persists even if parent fails ──


async def test_autonomous_fallback_child_persists(
    jobs_app: JobsApp,
) -> None:
    """No LOOP-scope conn; child is committed autonomously even if parent raises."""

    deps = jobs_app.deps
    backend = jobs_app.backend
    schema = deps.settings.schema_name
    worker_id = new_uuid()

    parent_job = await _enqueue_parent(backend)

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        await _dispatch_job(conn, schema, worker_id, parent_job.id)

    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=deps.worker_pool,
        backend=backend,
    )

    job_row = _dc_replace(
        make_job_row(actor="parent_actor", payload={"name": "parent"}),
        id=parent_job.id,
        locked_by_worker=worker_id,
    )

    async def run_actor(_job: JobRow, _ctx: JobContext[BaseModel]) -> object:
        await _ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())
        raise RuntimeError("parent failed")

    clk: Clock = SystemClock()
    with suppress(asyncio.CancelledError):
        await consume_one_job(
            backend,
            job_row,
            worker_id,
            run_actor=run_actor,
            actor_config=default_actor_config(),
            payload_type=_ParentPayload,
            clock=clk,
            enqueuer=enqueuer,
            transaction_conn=None,
        )

    async with deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")

    assert child_count >= 1, (
        "child row should exist in PG (autonomous commit, independent of parent)"
    )


# ── Explicit connection override: child enqueued independently ──


async def test_explicit_connection_override_child_persists(
    jobs_app: JobsApp,
) -> None:
    """Parent passes connection= to enqueue; child commits independently."""

    deps = jobs_app.deps
    backend = jobs_app.backend
    schema = deps.settings.schema_name
    worker_id = new_uuid()

    parent_job = await _enqueue_parent(backend)

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        await _dispatch_job(conn, schema, worker_id, parent_job.id)

    async with (
        deps.worker_pool.acquire() as transaction_conn,
        deps.worker_pool.acquire() as separate_conn,
    ):
        enqueuer = SubJobEnqueuer(
            loop_scope_resolved={asyncpg.Connection: transaction_conn},
            worker_pool=deps.worker_pool,
            backend=backend,
        )

        job_row = _dc_replace(
            make_job_row(actor="parent_actor", payload={"name": "parent"}),
            id=parent_job.id,
            locked_by_worker=worker_id,
        )

        async def run_actor(_job: JobRow, _ctx: JobContext[BaseModel]) -> object:
            await _ctx.jobs.enqueue(
                _CHILD_REF,
                _ChildPayload(),
                connection=separate_conn,
            )
            raise RuntimeError("parent failed")

        clk: Clock = SystemClock()
        with suppress(asyncio.CancelledError):
            await consume_one_job(
                backend,
                job_row,
                worker_id,
                run_actor=run_actor,
                actor_config=default_actor_config(),
                payload_type=_ParentPayload,
                clock=clk,
                enqueuer=enqueuer,
                transaction_conn=transaction_conn,
            )

    async with deps.worker_pool.acquire() as check_conn:
        child_count = await _count_jobs(check_conn, schema, actor="child_actor")

    assert child_count >= 1, "child row should exist in PG (independent commit from explicit conn)"


# ── Explicit worker transaction connection replays on Snooze ──


async def _run_snoozing_parent_on_slot_conn(
    jobs_app: JobsApp,
    scenario: Callable[[JobContext[_ParentPayload], asyncpg.Connection], Awaitable[None]],
    *,
    bind_transaction_conn: bool = False,
) -> UUID:
    """Run one transactional parent attempt that snoozes after executing *scenario*."""
    deps = jobs_app.deps
    backend = jobs_app.backend
    schema = deps.settings.schema_name
    worker_id = new_uuid()
    parent_job = await _enqueue_parent(backend)

    async with deps.worker_pool.acquire() as conn:
        await create_worker(conn, schema, worker_id)
        await _dispatch_job(conn, schema, worker_id, parent_job.id)

    job_row = _dc_replace(
        make_job_row(actor="parent_actor", payload={"name": "parent"}),
        id=parent_job.id,
        locked_by_worker=worker_id,
    )
    async with deps.worker_pool.acquire() as transaction_conn:

        async def run_actor(_job: JobRow, ctx: JobContext[_ParentPayload]) -> object:
            await scenario(ctx, transaction_conn)  # type: ignore[arg-type]  # Why: PoolConnectionProxy is asyncpg's runtime Connection wrapper passed to actors.
            raise Snooze(timedelta(seconds=60))

        enqueuer = (
            SubJobEnqueuer(
                loop_scope_resolved=None,
                worker_pool=deps.worker_pool,
                backend=backend,
                transaction_conn=transaction_conn,
            )
            if bind_transaction_conn
            else SubJobEnqueuer(
                loop_scope_resolved={asyncpg.Connection: transaction_conn},
                worker_pool=deps.worker_pool,
                backend=backend,
            )
        )
        with suppress(asyncio.CancelledError):
            await consume_one_job(
                backend,
                job_row,
                worker_id,
                run_actor=run_actor,
                actor_config=default_actor_config(),
                payload_type=_ParentPayload,
                clock=SystemClock(),
                enqueuer=enqueuer,
                transaction_conn=transaction_conn,
            )
    return parent_job.id


async def _count_jobs_by_ids(jobs_app: JobsApp, job_ids: list[UUID]) -> int:
    schema = jobs_app.deps.settings.schema_name
    async with jobs_app.deps.worker_pool.acquire() as conn:
        count: int = await conn.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE id = ANY($1::uuid[])',  # noqa: S608  # Why: test-only; schema is a validated identifier and ids are bound.
            job_ids,
        )
    return count


async def test_inferred_slot_connection_replays_scalar_child_on_snooze(jobs_app: JobsApp) -> None:
    """Control: a sub-job enqueued without ``connection=`` replays after ``Snooze``."""
    child_ids: list[UUID] = []

    async def scenario(ctx: JobContext[_ParentPayload], _conn: asyncpg.Connection) -> None:
        child_ids.append((await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload())).job_id)

    await _run_snoozing_parent_on_slot_conn(jobs_app, scenario)

    assert await _count_jobs_by_ids(jobs_app, child_ids) == 1


@pytest.mark.parametrize(
    "bind_transaction_conn",
    [False, True],
    ids=["loop_scope_conn", "bound_slot_conn"],
)
async def test_explicit_worker_transaction_connection_replays_scalar_child_on_snooze(
    jobs_app: JobsApp,
    bind_transaction_conn: bool,
) -> None:
    """Passing the worker's own transaction connection explicitly still records replay state."""
    child_ids: list[UUID] = []

    async def scenario(ctx: JobContext[_ParentPayload], conn: asyncpg.Connection) -> None:
        handle = await ctx.jobs.enqueue(_CHILD_REF, _ChildPayload(), connection=conn)
        child_ids.append(handle.job_id)

    await _run_snoozing_parent_on_slot_conn(
        jobs_app, scenario, bind_transaction_conn=bind_transaction_conn
    )

    assert await _count_jobs_by_ids(jobs_app, child_ids) == 1


@pytest.mark.parametrize(
    "bind_transaction_conn",
    [False, True],
    ids=["loop_scope_conn", "bound_slot_conn"],
)
async def test_explicit_worker_transaction_connection_replays_managed_batch_on_snooze(
    jobs_app: JobsApp,
    bind_transaction_conn: bool,
) -> None:
    """Passing the worker's own transaction connection explicitly replays managed batches on ``Snooze``."""
    batch_ids: list[UUID] = []

    async def scenario(ctx: JobContext[_ParentPayload], conn: asyncpg.Connection) -> None:
        batch = await ctx.jobs.enqueue_batch(
            [
                EnqueueItem(actor_ref=_CHILD_REF, payload=_ChildPayload()),
                EnqueueItem(actor_ref=_CHILD_REF, payload=_ChildPayload()),
            ],
            failure_policy=AbortBatchAfter(2),
            connection=conn,
        )
        batch_ids.append(batch.batch_id)

    await _run_snoozing_parent_on_slot_conn(
        jobs_app, scenario, bind_transaction_conn=bind_transaction_conn
    )

    schema = jobs_app.deps.settings.schema_name
    async with jobs_app.deps.worker_pool.acquire() as check:
        batch_row = await check.fetchrow(
            f'SELECT expected_size FROM "{schema}".batches WHERE id = $1',  # noqa: S608  # Why: test-only; schema is a validated identifier and id is bound.
            batch_ids[0],
        )
        members = await check.fetchval(
            f'SELECT count(*) FROM "{schema}".jobs WHERE metadata @> $1::jsonb',  # noqa: S608  # Why: test-only; schema is a validated identifier and filter is bound.
            f'{{"batch_id": "{batch_ids[0]}"}}',
        )
    assert batch_row is not None and batch_row["expected_size"] == 2
    assert members == 2


# ── Startup warning fires when no loop-scope DB connection registered ──


async def test_startup_warning_no_loop_scope_conn(pg_dsn: str) -> None:
    """Starting a worker with no LOOP-scope Connection emits the startup warning."""
    from taskq._di.scopes import LoopScope
    from taskq.worker.run import _emit_sub_enqueue_startup_warnings

    settings = WorkerSettings.load_from_dict({"pg_dsn": pg_dsn, "schema_name": "taskq_test"})

    def _stub_resolver(func: object) -> object:
        return None

    loop_scope = LoopScope(resolver=_stub_resolver)

    actor_registry = {"parent_actor": _child_actor_ref(name="parent_actor")}

    spy = WarningSpy()
    _emit_sub_enqueue_startup_warnings(loop_scope, settings, actor_registry, spy)
    assert spy.warning_count >= 1

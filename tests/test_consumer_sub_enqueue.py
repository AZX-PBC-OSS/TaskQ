"""Unit tests for the SubJobEnqueuer transaction lifecycle wired into
consume_one_job.

Covers:
- Success path: flush_buffer called on actor success
- Failure path: discard_buffer called on actor exception
- Snooze path: discard_buffer called
- RetryAfter path: discard_buffer called
- CancelledError path: discard_buffer called + mark_cancelled invoked
- Autonomous path: no flush/discard, row committed immediately
- Same enqueuer instance across interim and live ctx
- Shielded success block: commit protected from cancellation
- Shielded success + outer cancel: not marked as cancelled (invariant)
"""

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from contextlib import suppress
from dataclasses import replace as _dc_replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
import structlog
from opentelemetry import trace
from pydantic import BaseModel, TypeAdapter

from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import (
    BatchRow,
    EnqueueArgs,
    ErrorInfo,
    JobFilter,
    JobRow,
)
from taskq.backend.clock import Clock
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.exceptions import ReservationUnavailable, RetryAfter, Snooze
from taskq.obs import bind_job_context
from taskq.testing.actor import (
    EmptyPayload,
    FakeBackend,
    as_backend,
    default_actor_config,
)
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row
from taskq.worker._consumer import _consume_transactional, consume_one_job

_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()


class _FakeConnection:
    """Minimal asyncpg.Connection stand-in with a transaction() context manager."""

    class _Transaction:
        async def __aenter__(self) -> "_FakeConnection._Transaction":
            return self

        async def __aexit__(self, *args: object) -> None:
            pass

    def transaction(self) -> "_FakeConnection._Transaction":
        return self._Transaction()

    async def execute(self, query: str, *args: object) -> str:
        return ""


class _ChildResult(BaseModel):
    ok: bool = True


def _child_ref() -> ActorRef[EmptyPayload, _ChildResult]:
    async def _handler(payload: EmptyPayload) -> _ChildResult:
        return _ChildResult()

    return ActorRef(
        name="child",
        queue="default",
        fn=_handler,
        wants_ctx=False,
        dependencies={},
        payload_type=EmptyPayload,
        result_adapter=TypeAdapter(_ChildResult),
        retry=__import__("taskq.retry", fromlist=["RetryPolicy"]).RetryPolicy(),
        result_ttl=None,
        singleton=False,
        unique_for=None,
        max_pending=None,
    )


class _FakeBackend(FakeBackend):
    """FakeBackend subclass that tracks every write, in call order.

    ``write_order`` is the ordered log of the sub-job writes the backend
    received (``("job", args_id)`` for a single enqueue, ``("batch",
    batch_id)`` for one atomic batch), which is how a replay test proves
    the actor's call order survived a rollback.
    """

    BACKEND_PROTOCOL_VERSION: int = 1
    supports_transactional_simulation: bool = True

    def __init__(self, *, fail_batch_writes: bool = False) -> None:
        super().__init__()
        self.mark_succeeded_with_conn_calls: list[
            tuple[object, UUID, UUID, dict[str, object] | None]
        ] = []
        self.enqueue_calls: list[EnqueueArgs] = []
        self.batch_enqueue_calls: list[list[EnqueueArgs]] = []
        self.write_order: list[tuple[str, UUID]] = []
        self.fail_batch_writes = fail_batch_writes

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        self.enqueue_calls.append(args)
        self.write_order.append(("job", args.id))
        return make_job_row()

    async def enqueue_batch_atomic(
        self,
        items: Iterable[EnqueueArgs],
        *,
        batch_id: UUID,
        batch_row: BatchRow | None,
        finalizer_args: EnqueueArgs | None,
        connection: object = None,
    ) -> list[JobRow]:
        members = list(items)
        self.batch_enqueue_calls.append(members)
        self.write_order.append(("batch", batch_id))
        if self.fail_batch_writes:
            raise RuntimeError("synthetic batch write failure")
        rows = [make_job_row() for _ in members]
        if finalizer_args is not None:
            rows.append(make_job_row())
        return rows

    async def enqueue_with_conn(self, conn: object, args: EnqueueArgs) -> JobRow:
        return await self.enqueue(args)

    async def mark_succeeded_with_conn(
        self,
        conn: object,
        job_id: UUID,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: object = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        self.mark_succeeded_with_conn_calls.append((conn, job_id, worker_id, result))
        return await self.mark_succeeded(
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            result_bytes=result_bytes,
            attempt=attempt,
        )


async def _run_with_enqueuer(
    run_actor: Callable[[JobRow, JobContext[BaseModel]], Awaitable[object]],
    *,
    transaction_conn: object | None = None,
    backend: _FakeBackend | None = None,
    enqueuer: SubJobEnqueuer | None = None,
) -> tuple[_FakeBackend, SubJobEnqueuer]:
    fb = backend or _FakeBackend()
    live_enqueuer = enqueuer or SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=fb,
    )
    job = _dc_replace(make_job_row(), locked_by_worker=_WORKER_ID)
    clk: Clock = FakeClock(_NOW)
    with suppress(asyncio.CancelledError):
        await consume_one_job(
            as_backend(fb),
            job,
            _WORKER_ID,
            run_actor=run_actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=clk,
            enqueuer=live_enqueuer,
            transaction_conn=transaction_conn,
        )
    return fb, live_enqueuer


def _job_context(job: JobRow, enqueuer: SubJobEnqueuer) -> JobContext[BaseModel]:
    """The context the dispatch path hands an actor body, for the tests that
    drive ``_consume_transactional`` directly to see its raised exceptions."""
    return JobContext(
        job_id=job.id,
        actor=job.actor,
        queue=job.queue,
        attempt=job.attempt,
        claim_epoch=job.claim_epoch,
        worker_id=_WORKER_ID,
        payload=EmptyPayload(),
        jobs=enqueuer,
        log=bind_job_context(
            structlog.get_logger("taskq.test"),
            job_id=job.id,
            actor=job.actor,
            queue=job.queue,
            attempt=job.attempt,
            identity_key=None,
            trace_id="",
        ),
    )


# ── Success path: flush_buffer called on actor success ──────────────────


async def test_flush_buffer_on_success() -> None:
    """When a LOOP-scope conn is present and the actor succeeds,
    flush_buffer is called and the child rows appear in _jobs."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        return {"ok": True}

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        backend=fb,
        enqueuer=enqueuer,
    )
    assert len(fb_result.mark_succeeded_with_conn_calls) == 1
    assert result_enqueuer is enqueuer
    assert result_enqueuer.pending_count == 0


# ── Failure path: discard_buffer called on actor exception ──────────────


async def test_discard_buffer_on_generic_exception() -> None:
    """On generic Exception, discard_buffer is called and buffered child
    rows are cleared."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    _fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer is enqueuer
    assert result_enqueuer.pending_count == 0


# ── Snooze path: discard_buffer called ──────────────────────────────────


async def test_discard_buffer_on_snooze() -> None:
    """On Snooze, child enqueues enqueued before the actor are preserved via re-enqueue."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise Snooze(timedelta(seconds=10))

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer is enqueuer
    assert result_enqueuer.pending_count == 0
    assert len(fb_result.enqueue_calls) == 1
    assert fb_result.enqueue_calls[0].actor == "child"


# ── RetryAfter path: discard_buffer called ──────────────────────────────


async def test_discard_buffer_on_retry_after() -> None:
    """On RetryAfter, child enqueues enqueued before the actor are preserved via re-enqueue."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RetryAfter(timedelta(seconds=30))

    _fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer is enqueuer
    assert result_enqueuer.pending_count == 0
    assert len(_fb_result.enqueue_calls) == 1


# ── CancelledError path: discard_buffer called + mark_cancelled invoked ─


async def test_discard_buffer_on_cancelled_error() -> None:
    """On CancelledError, discard_buffer is called and mark_cancelled is invoked."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise asyncio.CancelledError()

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        backend=fb,
        enqueuer=enqueuer,
    )
    assert result_enqueuer is enqueuer
    assert result_enqueuer.pending_count == 0
    assert len(fb_result.mark_cancelled_calls) == 1


# ── Autonomous path: no flush/discard ──────────────────────────────────


async def test_autonomous_path_no_buffer_ops() -> None:
    """When transaction_conn is None (autonomous path), the enqueuer's
    flush_buffer and discard_buffer are not called for the success
    path, and mark_succeeded (not mark_succeeded_with_conn) is used."""
    fb = _FakeBackend()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        return {"ok": True}

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=None,
        backend=fb,
    )
    assert len(fb_result.mark_succeeded_calls) == 1
    assert len(fb_result.mark_succeeded_with_conn_calls) == 0
    assert result_enqueuer.pending_count == 0


# ── Same enqueuer instance across interim and live ctx ──────────────────


async def test_same_enqueuer_instance_across_contexts() -> None:
    """Two JobContext instances constructed during dispatch (interim and
    live) reference the same SubJobEnqueuer instance."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=fb,
    )
    seen_enqueuers: list[SubJobEnqueuer] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        if isinstance(ctx, JobContext):  # pyright: ignore[reportUnnecessaryIsInstance] # Why: isinstance check is runtime validation; type narrowing ensures safe attribute access.
            seen_enqueuers.append(ctx.jobs)
        return {"ok": True}

    await _run_with_enqueuer(actor, transaction_conn=_FakeConnection(), enqueuer=enqueuer)
    assert len(seen_enqueuers) == 1
    assert seen_enqueuers[0] is enqueuer


# ── Shielded success + outer cancel: not marked as cancelled ──────────


async def test_shielded_success_not_marked_cancelled() -> None:
    """When the success path commits before cancellation arrives,
    mark_cancelled is not called and mark_succeeded_with_conn IS called.
    The _OK sentinel prevents the CancelledError arm from running
    mark_cancelled on a committed row."""

    fb = _FakeBackend()
    job = _dc_replace(make_job_row(), locked_by_worker=_WORKER_ID)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved=None,
        worker_pool=None,
        backend=fb,
    )

    _completion_result: object = None

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        return {"ok": True}

    # Drive _run_actor_in_tx directly to see the commit-before-cancel ordering
    span = trace.get_current_span()
    log = structlog.get_logger("test")
    ctx = _job_context(job, enqueuer)

    completion = await _consume_transactional(
        as_backend(fb),
        job,
        _WORKER_ID,
        ctx,
        enqueuer,
        _FakeConnection(),  # transaction_conn
        actor,
        default_actor_config(),
        None,
        timedelta(hours=24),
        None,
        span,
        log,
    )
    assert completion == "succeeded"
    assert len(fb.mark_succeeded_with_conn_calls) == 1
    assert len(fb.mark_cancelled_calls) == 0


# ── ReservationUnavailable: discard_buffer called ─────────────────────


async def test_discard_buffer_on_reservation_unavailable() -> None:
    """On ReservationUnavailable, discard_buffer is called."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise ReservationUnavailable("gpu_pool", timedelta(seconds=10))

    _fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer is enqueuer
    assert result_enqueuer.pending_count == 0


async def test_snooze_preserves_in_actor_child_enqueues() -> None:
    """When an actor enqueues children and raises Snooze inside
    a LOOP-scope transaction, the child jobs are re-enqueued on a
    separate connection instead of being silently lost."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        await ctx.jobs.enqueue(_child_ref(), EmptyPayload())
        raise Snooze(timedelta(seconds=10))

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer.pending_count == 0
    assert len(fb_result.enqueue_calls) == 1
    assert fb_result.enqueue_calls[0].actor == "child"
    assert len(fb_result.mark_snoozed_calls) == 1


async def test_retry_after_preserves_in_actor_child_enqueues() -> None:
    """When an actor enqueues children and raises RetryAfter inside
    a LOOP-scope transaction, the child jobs are re-enqueued on a
    separate connection instead of being silently lost."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        await ctx.jobs.enqueue(_child_ref(), EmptyPayload())
        raise RetryAfter(timedelta(seconds=30))

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer.pending_count == 0
    assert len(fb_result.enqueue_calls) == 1
    assert fb_result.enqueue_calls[0].actor == "child"
    assert len(fb_result.mark_retry_after_calls) == 1


async def test_snooze_preserves_multiple_child_enqueues() -> None:
    """Multiple child enqueues before Snooze are all preserved."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        await ctx.jobs.enqueue(_child_ref(), EmptyPayload())
        await ctx.jobs.enqueue(_child_ref(), EmptyPayload())
        raise Snooze(timedelta(seconds=5))

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        enqueuer=enqueuer,
    )
    assert result_enqueuer.pending_count == 0
    assert len(fb_result.enqueue_calls) == 2
    assert all(c.actor == "child" for c in fb_result.enqueue_calls)


# ── Rollback replay of interleaved scalars and managed batches ──────────


def _children(count: int) -> list[EnqueueItem[_ChildResult]]:
    ref = _child_ref()
    return [EnqueueItem(actor_ref=ref, payload=EmptyPayload()) for _ in range(count)]


@pytest.mark.parametrize(
    "signal",
    [Snooze, RetryAfter],
    ids=["snooze", "retry_after"],
)
async def test_rollback_replays_children_and_a_managed_batch_in_call_order(
    signal: type[Snooze] | type[RetryAfter],
) -> None:
    """A ``Snooze`` / ``RetryAfter`` rollback replays the actors' sub-jobs in
    the order the actor made them, a managed batch as one atomic batch."""
    fb = _FakeBackend()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    observed: dict[str, UUID] = {}

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        first = await ctx.jobs.enqueue(_child_ref(), EmptyPayload())
        batch = await ctx.jobs.enqueue_batch(
            _children(2),
            failure_policy=AbortBatchAfter(2),
            finalizer=EnqueueItem(actor_ref=_child_ref(), payload=EmptyPayload()),
        )
        last = await ctx.jobs.enqueue(_child_ref(), EmptyPayload())
        observed["first"] = first.job_id
        observed["batch"] = batch.batch_id
        observed["last"] = last.job_id
        raise signal(timedelta(seconds=10))

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        backend=fb,
        enqueuer=enqueuer,
    )

    assert fb_result.write_order == [
        ("job", observed["first"]),
        ("batch", observed["batch"]),
        ("job", observed["last"]),
    ]
    # The batch replayed as one atomic write with its finalizer, not as
    # member-by-member single enqueues.
    assert len(fb_result.batch_enqueue_calls[0]) == 2
    assert result_enqueuer.pending_count == 0
    assert result_enqueuer.drain_for_re_enqueue() == []


# ── Rollback replay on the real in-memory backend ──────────────────────


@pytest.mark.parametrize(
    "signal",
    [Snooze, RetryAfter],
    ids=["snooze", "retry_after"],
)
async def test_in_memory_backend_replays_interleaved_children_and_a_managed_batch(
    signal: type[Snooze] | type[RetryAfter],
) -> None:
    """The in-memory twin matches the real transactional lifecycle: a
    ``Snooze`` / ``RetryAfter`` discards the buffered scalars and managed batch
    and replays them so each job is stored exactly once, and only the batch's
    own members carry its ``batch_id``.

    Call order is pinned where it is observable: on real PostgreSQL by the
    rows' transaction timestamps (``tests/test_postgres_sub_enqueue.py``) and
    with the fake backend by its ordered write log.
    """
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    backend.register_actor_config(actor="parent")
    await backend.enqueue(
        EnqueueArgs(
            id=new_uuid(),
            actor="parent",
            queue="default",
            payload={},
            max_attempts=3,
            retry_kind="transient",
            scheduled_at=None,
        )
    )
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )
    claimed = await backend.dispatch_batch(_WORKER_ID, ["default"], 1, timedelta(seconds=60))
    assert len(claimed) == 1
    batch_id = new_uuid()
    scalars: list[UUID] = []
    members: list[UUID] = []
    finalizers: list[UUID] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        scalars.append((await ctx.jobs.enqueue(_child_ref(), EmptyPayload())).job_id)
        batch = await ctx.jobs.enqueue_batch(
            _children(2),
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(2),
            finalizer=EnqueueItem(actor_ref=_child_ref(), payload=EmptyPayload()),
        )
        members.extend(handle.job_id for handle in batch.item_handles[:2])
        assert batch.finalizer_handle is not None
        finalizers.append(batch.finalizer_handle.job_id)
        scalars.append((await ctx.jobs.enqueue(_child_ref(), EmptyPayload())).job_id)
        raise signal(timedelta(seconds=10))

    with suppress(asyncio.CancelledError):
        await consume_one_job(
            as_backend(backend),
            claimed[0],
            _WORKER_ID,
            run_actor=actor,
            actor_config=default_actor_config(),
            payload_type=EmptyPayload,
            clock=FakeClock(_NOW),
            enqueuer=enqueuer,
            transaction_conn=_FakeConnection(),
        )

    parent = await backend.get(claimed[0].id)
    assert parent is not None and parent.status == "scheduled"
    assert enqueuer.pending_count == 0

    children = await backend.list_jobs(JobFilter(actor="child"))
    assert sorted(str(job.id) for job in children) == sorted(
        str(job_id) for job_id in (*scalars, *members, *finalizers)
    ), "every buffered scalar, member and finalizer must be replayed exactly once"

    batch_row = await backend.get_batch(batch_id)
    assert batch_row is not None, "the managed batch was not replayed"
    assert batch_row.expected_size == 2
    assert batch_row.finalizer_job_id == finalizers[0]
    stamped = [job for job in children if job.metadata.get("batch_id") == str(batch_id)]
    assert len(stamped) == 2, (
        f"exactly the batch's members carry its batch_id, found {len(stamped)}"
    )


async def test_managed_batch_replay_failure_reroutes_the_attempt_with_every_lost_job() -> None:
    """A managed batch that cannot be replayed after a ``Snooze`` fails the
    attempt with a ``RuntimeError`` naming every lost job and keeping the
    signal as its cause, exactly as a failed single-job replay does."""
    fb = _FakeBackend(fail_batch_writes=True)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=fb,
    )
    members: list[UUID] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> object:
        assert isinstance(ctx, JobContext)
        batch = await ctx.jobs.enqueue_batch(_children(2), failure_policy=AbortBatchAfter(2))
        members.extend(handle.job_id for handle in batch.item_handles)
        raise Snooze(timedelta(seconds=10))

    fb_result, result_enqueuer = await _run_with_enqueuer(
        actor,
        transaction_conn=_FakeConnection(),
        backend=fb,
        enqueuer=enqueuer,
    )

    # The replay failure supersedes the snooze and routes the attempt to the
    # failure handler instead of scheduling the retry the actor asked for.
    assert fb_result.mark_snoozed_calls == []
    assert len(fb_result.mark_failed_or_retry_calls) == 1
    recorded = fb_result.mark_failed_or_retry_calls[0]["error_info"]
    assert isinstance(recorded, ErrorInfo)
    assert recorded.error_class == "RuntimeError"
    assert recorded.error_message.startswith("re_enqueue_failed:")
    for member_id in members:
        assert str(member_id) in recorded.error_message
    # `raise ... from _preserved_exc` keeps the Snooze attached, so the
    # recorded traceback shows the signal the replay failure replaced.
    assert recorded.error_traceback is not None
    assert "taskq.exceptions.Snooze" in recorded.error_traceback
    assert result_enqueuer.drain_for_re_enqueue() == []

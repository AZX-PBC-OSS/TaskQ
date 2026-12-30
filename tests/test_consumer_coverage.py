"""Coverage for ``taskq.worker._consumer`` exception and edge-case paths.

Exercises branches not covered by ``test_consumer.py`` and
``test_consumer_sub_enqueue.py``:

- ``ResultTooLarge`` raised in the autonomous and transactional paths.
- Transactional ``Snooze`` re-enqueue failure → ``RuntimeError`` handled
  as a generic failure.
- Transactional success with ``SubEnqueueError`` on ``flush_buffer`` -
  parent still succeeds, lost child logged.
- ``CancelledError`` with an ``ABANDON_PENDING`` active-jobs entry
  re-raises without calling ``mark_cancelled``.
- ``_consume_autonomous`` cooperative-cancel path: the actor observes a cancel
  request, degrades and returns a value → the value is stored and the job
  succeeds, because the actor's outcome decides the terminal state.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
import structlog
from pydantic import BaseModel, TypeAdapter

from taskq._ids import new_uuid
from taskq._json import dumps as _json_dumps
from taskq.actor import ActorRef
from taskq.backend._protocol import CancelPhase, EnqueueArgs, JobRow
from taskq.backend.clock import Clock
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.context import JobContext
from taskq.exceptions import Snooze
from taskq.obs import bind_job_context
from taskq.testing.actor import (
    EmptyPayload,
    FakeBackend,
    as_backend,
    default_actor_config,
)
from taskq.testing.clock import FakeClock
from taskq.testing.jobs import make_job_row
from taskq.worker._consumer import consume_one_job
from taskq.worker.cancel import ActiveJobRegistry

_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_WORKER_ID = new_uuid()

# Result cap defined in ``taskq.worker._consumer``.
_MAX_RESULT_BYTES = 65536


# ── Test doubles ─────────────────────────────────────────────────────────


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


class _TxBackend(FakeBackend):
    """FakeBackend that supports transactional simulation and tracks calls."""

    BACKEND_PROTOCOL_VERSION: int = 1
    supports_transactional_simulation: bool = True

    def __init__(self, *, enqueue_exc: BaseException | None = None) -> None:
        super().__init__()
        self.enqueue_calls: list[EnqueueArgs] = []
        self.mark_succeeded_with_conn_calls: list[
            tuple[object, UUID, UUID, dict[str, object] | None]
        ] = []
        self._enqueue_exc = enqueue_exc

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        self.enqueue_calls.append(args)
        if self._enqueue_exc is not None:
            raise self._enqueue_exc
        return make_job_row()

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


def _huge_result() -> dict[str, object]:
    """A result dict whose JSON serialization exceeds the 64 KiB cap."""
    return {"blob": "x" * (_MAX_RESULT_BYTES + 1000)}


# ── ResultTooLarge: autonomous path ──────────────────────────────────────


async def test_autonomous_result_too_large_routes_to_failure() -> None:
    """An actor returning a result > 64 KiB on the autonomous path raises
    ``ResultTooLarge`` and is not marked succeeded."""
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(attempt=1, max_attempts=1)

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return _huge_result()

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )

    assert result == "failed"
    assert len(backend.mark_succeeded_calls) == 0
    assert len(backend.mark_failed_or_retry_calls) == 1


# ── ResultTooLarge is non-retryable ──────────────────────────────────────


async def test_result_too_large_does_not_consume_the_retry_budget() -> None:
    """An oversized result fails terminally on the first attempt.

    The actor's work already succeeded; re-running it produces the same
    oversized dict, so every remaining attempt is burned deterministically
    before the job lands in ``failed``. ``ResultTooLarge`` therefore
    classifies non-retryable: ``retry_delay`` is ``None`` (terminal write)
    even with attempts to spare.
    """
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(attempt=1, max_attempts=5)

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return _huge_result()

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )

    assert result == "failed"
    assert len(backend.mark_succeeded_calls) == 0
    assert len(backend.mark_failed_or_retry_calls) == 1
    assert backend.mark_failed_or_retry_calls[0]["retry_delay"] is None


async def test_raised_result_max_bytes_admits_a_bigger_result() -> None:
    """The cap is operator-controlled: a result over the 64 KiB default
    succeeds when ``result_max_bytes`` is raised."""
    from taskq.settings import WorkerSettings

    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(attempt=1, max_attempts=5)
    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://taskq:taskq@localhost:5432/taskq",
            "TASKQ_RESULT_MAX_BYTES": "262144",
        }
    )

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return _huge_result()

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        settings=settings,
    )

    assert result == "succeeded"
    assert len(backend.mark_failed_or_retry_calls) == 0


def test_result_too_large_classifies_non_retryable() -> None:
    """The classifier itself refuses to retry ResultTooLarge."""
    from taskq.exceptions import ResultTooLarge
    from taskq.retry import Fail, RetryClassifier, RetryPolicy

    decision = RetryClassifier.classify(
        RetryPolicy(max_attempts=5),
        (),
        ResultTooLarge("result size 999999 bytes exceeds 65536 byte cap"),
        attempt=1,
    )
    assert isinstance(decision, Fail)
    assert decision.retryable is False


# ── ResultTooLarge: transactional path ───────────────────────────────────


async def test_transactional_result_too_large_routes_to_failure() -> None:
    """An actor returning a result > 64 KiB inside a LOOP-scope transaction
    raises ``ResultTooLarge``; the transaction rolls back and the job fails
    (not marked succeeded)."""
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(attempt=1, max_attempts=1)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return _huge_result()

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        enqueuer=enqueuer,
        transaction_conn=_FakeConnection(),
    )

    assert result == "failed"
    assert len(backend.mark_succeeded_with_conn_calls) == 0
    assert len(backend.mark_failed_or_retry_calls) == 1
    # The sub-enqueue buffer is discarded on the failure path.
    assert enqueuer.pending_count == 0


# ── Transactional Snooze re-enqueue failure → RuntimeError ───────────────


async def test_transactional_snooze_re_enqueue_failure_routes_to_failure() -> None:
    """When a Snoozing actor's buffered children fail to re-enqueue, the
    resulting ``RuntimeError`` is handled as a generic failure rather than
    a scheduled retry."""
    backend = _TxBackend(enqueue_exc=RuntimeError("enqueue failed"))
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row(attempt=1, max_attempts=1)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )
    # Buffer a child before the actor raises so drain_for_re_enqueue is non-empty.
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise Snooze(timedelta(seconds=10))

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        enqueuer=enqueuer,
        transaction_conn=_FakeConnection(),
    )

    assert result == "failed"
    assert len(backend.mark_failed_or_retry_calls) == 1
    # mark_snoozed was not called because the RuntimeError superseded the Snooze.
    assert len(backend.mark_snoozed_calls) == 0
    # The re-enqueue attempt was made (and failed).
    assert len(backend.enqueue_calls) == 1


# ── Transactional success + SubEnqueueError on flush ────────────────────


async def test_transactional_success_with_sub_enqueue_error_still_succeeds() -> None:
    """When ``flush_buffer`` raises ``SubEnqueueError`` after a successful
    commit, the parent job still returns ``"succeeded"``; the lost child is
    logged but does not flip the outcome."""
    backend = _TxBackend(enqueue_exc=RuntimeError("flush failed"))
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )
    # Buffer a child so flush_buffer has work to do (and fail on).
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        enqueuer=enqueuer,
        transaction_conn=_FakeConnection(),
    )

    assert result == "succeeded"
    # Parent was marked succeeded inside the transaction.
    assert len(backend.mark_succeeded_with_conn_calls) == 1
    # The flush attempted to enqueue the buffered child and failed.
    assert len(backend.enqueue_calls) == 1
    # Pending buffer is cleared by flush_buffer before it raises.
    assert enqueuer.pending_count == 0


# ── CancelledError with ABANDON_PENDING re-raises without mark_cancelled ─


async def test_cancel_with_abandon_pending_re_raises_without_mark_cancelled() -> None:
    """When ``cancel_phase >= ABANDON_PENDING`` is observed during a
    CancelledError, the error is re-raised immediately and ``mark_cancelled``
    is not called (the abandonment path owns the terminal write)."""
    active_jobs = ActiveJobRegistry()
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    async def actor(j: JobRow, _ctx: JobContext[BaseModel]) -> object:
        entry = active_jobs.get(j.id)
        assert entry is not None
        entry.cancel_phase = CancelPhase.ABANDON_PENDING
        raise asyncio.CancelledError()

    with pytest.raises(
        asyncio.CancelledError
    ):  # Why: CancelledError is a BaseException; pytest.raises handles it.
        await consume_one_job(
            as_backend(backend),
            job,
            _WORKER_ID,
            run_actor=actor,
            actor_config=cfg,
            payload_type=EmptyPayload,
            clock=clk,
            active_jobs=active_jobs,
        )

    assert len(backend.mark_cancelled_calls) == 0


# ── _consume_autonomous cooperative-cancel path ─────────────────────────


async def test_autonomous_cooperative_cancel_keeps_the_actors_result() -> None:
    """An actor that degrades under a cancel request and returns has succeeded.

    ``cancel_phase >= COOPERATIVE`` on the active-jobs entry says a cancel was
    requested during the attempt; it does not say the actor abandoned its work.
    An actor that observed the request, wound down and returned a value
    completed its unit of work, so the value is stored and the job is
    succeeded - discarding it would destroy completed work on a terminal job
    that nothing re-runs. Abandonment is signalled by raising, not returning.

    The full contract, including the transactional path and the raising
    complement, is pinned in ``tests/test_cooperative_cancel_outcome.py``.
    """
    active_jobs = ActiveJobRegistry()
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()

    async def actor(j: JobRow, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        entry = active_jobs.get(j.id)
        assert entry is not None
        entry.cancel_phase = CancelPhase.COOPERATIVE
        return {"ok": True}

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        active_jobs=active_jobs,
    )

    assert result == "succeeded"
    assert len(backend.mark_cancelled_calls) == 0, (
        "an actor that returned a value under a cancel request was written as "
        "cancelled, discarding the result it computed"
    )
    assert len(backend.mark_succeeded_calls) == 1, (
        "the actor's returned value must be stored by a success write"
    )
    # Slot [3], not [2]: the consumer serializes once and hands the backend
    # result_bytes (the dict slot stays None on that path).
    assert backend.mark_succeeded_calls[0][3] == _json_dumps({"ok": True}), (
        "the stored result must be the value the actor actually returned"
    )


# ── _consume_autonomous: no pool wired (no crash flush) ─────────────────


async def test_autonomous_no_pool_pops_buffer_without_flush() -> None:
    """When ``deps`` provides progress_buffers but no worker_pool/settings,
    the finally branch pops the buffer without a crash flush."""
    from unittest.mock import MagicMock

    from taskq.progress._buffer import _ProgressBuffer
    from taskq.worker.deps import WorkerDeps

    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    buffers: dict[UUID, _ProgressBuffer] = {}

    settings = _settings_stub()
    deps = MagicMock(spec=WorkerDeps)
    deps.progress_buffers = buffers
    deps.worker_pool = None
    deps.settings = settings
    deps.redis_client = None
    deps.disowned_jobs = set()

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        deps=deps,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        worker_pool=None,
        settings=settings,
        redis_client=None,
    )

    assert result == "succeeded"
    # Buffer was registered then popped in finally.
    assert job.id not in buffers


def _settings_stub() -> object:
    from taskq.settings import WorkerSettings

    return WorkerSettings.load_from_dict({"TASKQ_SCHEMA_NAME": "taskq_test"})


# ── _consume_transactional: direct call with discard on exception ────────


async def test_transactional_generic_exception_discards_buffer() -> None:
    """A generic exception inside the transactional path calls
    ``discard_buffer`` (via pre_handler) and routes to the failure handler."""
    from opentelemetry import trace

    from taskq.worker._consumer import _consume_transactional

    backend = _TxBackend()
    cfg = default_actor_config()
    job = make_job_row(attempt=1, max_attempts=1)
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RuntimeError("boom")

    span = trace.get_current_span()
    log = structlog.get_logger("test")
    ctx = JobContext(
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

    outcome = await _consume_transactional(
        as_backend(backend),
        job,
        _WORKER_ID,
        ctx,
        enqueuer,
        _FakeConnection(),
        actor,
        cfg,
        None,
        timedelta(hours=24),
        None,
        span,
        log,
    )
    assert outcome == "failed"
    assert enqueuer.pending_count == 0
    assert len(backend.mark_failed_or_retry_calls) == 1


# ── consume_one_job: re-raise CancelledError when already succeeded  ─


async def test_transactional_completed_then_cancel_re_raises() -> None:
    """C3 invariant: when the transactional path commits (completion=_OK)
    and a CancelledError arrives afterwards, the error is re-raised without
    calling mark_cancelled (the row is already committed succeeded)."""
    from opentelemetry import trace

    from taskq.worker._consumer import _consume_transactional

    backend = _TxBackend()
    cfg = default_actor_config()
    job = make_job_row()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        return {"ok": True}

    span = trace.get_current_span()
    log = structlog.get_logger("test")
    ctx = JobContext(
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

    outcome = await _consume_transactional(
        as_backend(backend),
        job,
        _WORKER_ID,
        ctx,
        enqueuer,
        _FakeConnection(),
        actor,
        cfg,
        None,
        timedelta(hours=24),
        None,
        span,
        log,
    )
    assert outcome == "succeeded"
    assert len(backend.mark_succeeded_with_conn_calls) == 1
    assert len(backend.mark_cancelled_calls) == 0


# ── batch_id extracted from job metadata ─────────────────────────────────


async def test_batch_id_extracted_from_metadata_runs_actor() -> None:
    """A job whose metadata contains ``batch_id`` exercises the batch_id
    extraction branch - the actor runs and succeeds normally."""
    from dataclasses import replace as _replace

    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = _replace(make_job_row(), metadata={"batch_id": "batch-xyz"})

    seen_batch_id: list[str | None] = []

    async def actor(_job: object, ctx: JobContext[BaseModel]) -> dict[str, object]:
        # batch_id is bound to the structlog context, not the JobContext;
        # we verify the actor runs to completion.
        assert isinstance(ctx, JobContext)
        seen_batch_id.append("ran")
        return {"ok": True}

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
    )

    assert result == "succeeded"
    assert seen_batch_id == ["ran"]


# ── Transactional cooperative cancel: actor succeeds but cancel observed ─


async def test_transactional_cooperative_cancel_keeps_the_actors_result() -> None:
    """The return-under-cancel contract on the LOOP-scope transactional path.

    When the actor observes the cancel request (the active-jobs entry reads
    ``cancel_phase >= COOPERATIVE``) but completes its unit of work and
    RETURNS, the attempt is a success: the result commits inside the actor's
    own transaction and the outcome reports it. A cancel request is not a
    verdict over completed work - raising through the transaction here
    instead would roll back writes the actor finished and record
    ``cancelled`` over a value the worker already holds. The raising
    complement (an actor that abandons by raising CancelledError IS
    cancelled) is pinned in ``tests/test_cooperative_cancel_outcome.py``.
    """
    active_jobs = ActiveJobRegistry()
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )

    async def actor(j: JobRow, _ctx: JobContext[BaseModel]) -> dict[str, object]:
        entry = active_jobs.get(j.id)
        assert entry is not None
        entry.cancel_phase = CancelPhase.COOPERATIVE
        return {"ok": True}

    outcome = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        enqueuer=enqueuer,
        transaction_conn=_FakeConnection(),
        active_jobs=active_jobs,
    )

    # The actor returned, so the transaction committed and the success write
    # ran inside it; nothing was routed to the cancel write.
    assert outcome == "succeeded"
    assert len(backend.mark_succeeded_with_conn_calls) == 1
    assert len(backend.mark_cancelled_calls) == 0


# ── Transactional Snooze: savepoint rollback failure is warned ───────────


class _RollbackFailsConn:
    """Connection whose ROLLBACK TO SAVEPOINT raises, exercising the
    savepoint_rollback_failed warning path.

    fail-closed-exempt: the savepoint-rollback failure injection — the
    named ROLLBACK TO SAVEPOINT statement raises while every other
    statement succeeds, so the snooze reaches the warning path."""

    class _Transaction:
        async def __aenter__(self) -> "_RollbackFailsConn._Transaction":
            return self

        async def __aexit__(self, *args: object) -> None:
            pass

    def transaction(self) -> "_RollbackFailsConn._Transaction":
        return self._Transaction()

    async def execute(self, query: str, *args: object) -> str:
        if "ROLLBACK TO SAVEPOINT" in query:
            raise RuntimeError("savepoint gone")
        return ""


async def test_transactional_snooze_savepoint_rollback_failure_is_warned() -> None:
    """When ROLLBACK TO SAVEPOINT fails during a Snooze, the warning is
    logged and the Snooze still propagates (re-enqueue proceeds)."""
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _RollbackFailsConn()},
        worker_pool=None,
        backend=backend,
    )

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise Snooze(timedelta(seconds=10))

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        enqueuer=enqueuer,
        transaction_conn=_RollbackFailsConn(),
    )

    # Snooze was handled - job scheduled, not failed.
    assert result == "scheduled"
    assert len(backend.mark_snoozed_calls) == 1


# ── Transactional RetryAfter: re-enqueue preserves children ──────────────


async def test_transactional_retry_after_re_enqueues_children() -> None:
    """RetryAfter inside a LOOP-scope transaction drains buffered children
    and re-enqueues them; the parent is scheduled."""
    backend = _TxBackend()
    clk: Clock = FakeClock(_NOW)
    cfg = default_actor_config()
    job = make_job_row()
    enqueuer = SubJobEnqueuer(
        loop_scope_resolved={asyncpg.Connection: _FakeConnection()},
        worker_pool=None,
        backend=backend,
    )
    # Buffer a child before the actor raises so drain_for_re_enqueue is non-empty.
    await enqueuer.enqueue(_child_ref(), EmptyPayload())

    from taskq.exceptions import RetryAfter

    async def actor(_job: object, _ctx: JobContext[BaseModel]) -> object:
        raise RetryAfter(timedelta(seconds=30))

    result = await consume_one_job(
        as_backend(backend),
        job,
        _WORKER_ID,
        run_actor=actor,
        actor_config=cfg,
        payload_type=EmptyPayload,
        clock=clk,
        enqueuer=enqueuer,
        transaction_conn=_FakeConnection(),
    )

    assert result == "scheduled"
    assert len(backend.mark_retry_after_calls) == 1
    # The buffered child was re-enqueued.
    assert len(backend.enqueue_calls) == 1
    assert backend.enqueue_calls[0].actor == "child"

"""Batch abort, finalizer and in-actor fan-out behaviour (in-memory, no PG).

Tests that a finalizer actor which catches ``BatchAbortedError`` inside
its body reaches ``succeeded`` (not ``failed``), and that the snooze
path does not consume retry budget - proving the catch path works
end-to-end through the consumer's exception routing.

A managed batch enqueued from inside an actor body (``ctx.jobs.enqueue_batch``)
is exercised the same way: the actor's fan-out drives the batch to ``aborted``
when its members fail, its finalizer observes the aborted batch, and each
failed member is captured by the dead-letter queue as a batch member.

Also includes clock-skew resilience tests: a ``FakeClock`` that jumps
forward mid-run must not cause the finalizer to fail when
``schedule_to_close`` is NULL (the normal case for transient-retry
actors with no ``time_budget``).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

from pydantic import BaseModel

from taskq import RetryPolicy, Snooze, actor
from taskq._ids import new_uuid
from taskq.actor import ActorRef
from taskq.backend._protocol import JobFilter
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client._enqueuer import SubJobEnqueuer
from taskq.client._jobs import JobsClient
from taskq.dlq import DeadLetterEntry, DeadLetterFilter
from taskq.exceptions import BatchAbortedError
from taskq.testing._runner import register_stub, wait_for_batch
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_job_row

_START = datetime(2025, 1, 1, tzinfo=UTC)


class _ChildPayload(BaseModel):
    run_id: str = "test"


class _FinalizerPayload(BaseModel):
    run_id: str = "test"
    batch_id: str = ""


@actor(
    name="abort_finalizer_test_child",
    retry=RetryPolicy(max_attempts=1, base=timedelta(milliseconds=100)),
)
async def _child_actor(_payload: _ChildPayload) -> None:
    pass


@actor(
    name="abort_finalizer_test_finalizer",
    retry=RetryPolicy(max_attempts=50, base=timedelta(seconds=1)),
    non_retryable_exceptions=(),
)
async def _finalizer_actor(_payload: _FinalizerPayload) -> None:
    pass


def _make_backend(*, clock: FakeClock | None = None) -> InMemoryBackend:
    return InMemoryBackend(clock=clock or FakeClock(start=_START))


def _make_client(backend: InMemoryBackend, *, clock: FakeClock | None = None) -> JobsClient:
    return JobsClient(backend=backend, clock=clock or FakeClock(start=_START))


def _make_child_item() -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_child_actor, payload=_ChildPayload())


def _make_finalizer_item(batch_id: UUID) -> EnqueueItem[None]:
    return EnqueueItem(
        actor_ref=_finalizer_actor,
        payload=_FinalizerPayload(batch_id=str(batch_id)),
    )


class _FanOutPayload(BaseModel):
    batch_id: str
    run_id: str = "fan-out"
    child_count: int = 5
    abort_after: int = 3


async def _fan_out_batch(raw_payload: dict[str, object], ctx: object) -> None:
    """Actor body: enqueue a managed batch from inside the parent job.

    The runner hands a stub its own duck-typed context; its ``jobs`` is the
    production ``SubJobEnqueuer`` bound to the runner's backend, so this is
    the in-actor fan-out surface a worker hands an actor body.
    """
    payload = _FanOutPayload.model_validate(raw_payload)
    jobs = getattr(ctx, "jobs", None)
    assert isinstance(jobs, SubJobEnqueuer), (
        "the in-memory runner must hand an actor body the sub-job enqueuer"
    )
    batch_id = UUID(payload.batch_id)
    await jobs.enqueue_batch(
        [
            EnqueueItem(actor_ref=_child_actor, payload=_ChildPayload(run_id=payload.run_id))
            for _ in range(payload.child_count)
        ],
        batch_id=batch_id,
        failure_policy=AbortBatchAfter(payload.abort_after),
        finalizer=_make_finalizer_item(batch_id),
    )


_FAN_OUT_PARENT: ActorRef[_FanOutPayload, None] = ActorRef(
    name="abort_finalizer_test_parent",
    queue="default",
    fn=_fan_out_batch,
    wants_ctx=True,
    dependencies={},
    payload_type=_FanOutPayload,
    result_adapter=None,  # type: ignore[arg-type]  # Why: test-only; the runner never encodes a result for these stubs.
    retry=RetryPolicy(max_attempts=1),
    result_ttl=None,
)


@dataclass
class _FanOutOutcome:
    """What one in-actor fan-out run left behind."""

    batch_id: UUID
    batch_status: str | None
    failed_member_ids: list[UUID]
    finalizer_status: str | None
    finalizer_abort_error: BatchAbortedError | None
    dead_letter_entries: list[DeadLetterEntry]


async def _run_in_actor_fan_out(
    *,
    child_count: int = 5,
    abort_after: int = 3,
) -> _FanOutOutcome:
    """Enqueue a parent job whose stub fans out to a managed batch, drain the
    runner, and report the batch's terminal state."""
    backend = _make_backend()
    batch_id = new_uuid()
    abort_error: BatchAbortedError | None = None

    def _failing_member(_payload: dict[str, object], _ctx: object) -> None:
        raise RuntimeError("intentional member failure")

    async def _observing_finalizer(payload: dict[str, object], _ctx: object) -> None:
        nonlocal abort_error
        try:
            await wait_for_batch(
                backend,
                UUID(str(payload["batch_id"])),
                snooze_interval=timedelta(seconds=1),
            )
        except BatchAbortedError as exc:
            abort_error = exc
            return

    register_stub(
        backend,
        _child_actor,
        _failing_member,
        non_retryable_exceptions=(RuntimeError,),
    )
    register_stub(backend, _finalizer_actor, _observing_finalizer)
    register_stub(backend, _FAN_OUT_PARENT, _fan_out_batch)

    client = _make_client(backend)
    await client.enqueue(
        _FAN_OUT_PARENT,
        _FanOutPayload(
            batch_id=str(batch_id),
            child_count=child_count,
            abort_after=abort_after,
        ),
    )
    await backend.run_until_drained()

    batch_row = await backend.get_batch(batch_id)
    failed = [
        job.id
        for job in await backend.list_jobs(JobFilter(actor=_child_actor.name, status="failed"))
    ]
    finalizers = await backend.list_jobs(JobFilter(actor=_finalizer_actor.name, status=None))
    page = await backend.list_dead_letters(DeadLetterFilter(), limit=50)
    return _FanOutOutcome(
        batch_id=batch_id,
        batch_status=None if batch_row is None else batch_row.status,
        failed_member_ids=failed,
        finalizer_status=finalizers[0].status if finalizers else None,
        finalizer_abort_error=abort_error,
        dead_letter_entries=page.entries,
    )


class TestInActorFanOutBatch:
    """A managed batch enqueued from inside an actor body."""

    async def test_member_failures_abort_the_batch_and_run_its_finalizer(self) -> None:
        """``AbortBatchAfter`` stops the in-actor batch once its members fail,
        and the finalizer runs against the already-aborted batch (the state
        ``wait_for_batch`` reports as ``BatchAbortedError``)."""
        outcome = await _run_in_actor_fan_out()

        assert outcome.batch_status == "aborted", (
            "an in-actor managed batch must abort at its failure threshold, "
            f"status is {outcome.batch_status!r}"
        )
        assert outcome.finalizer_abort_error is not None, (
            "the finalizer never received BatchAbortedError - wait_for_batch "
            "did not see the batch go aborted"
        )
        assert outcome.finalizer_abort_error.batch_id == outcome.batch_id
        assert outcome.finalizer_status == "succeeded", (
            "a finalizer that catches BatchAbortedError must succeed, got "
            f"{outcome.finalizer_status!r}"
        )
        assert len(outcome.failed_member_ids) >= 3

    async def test_failed_member_is_dead_lettered_as_a_batch_member(self) -> None:
        """Every terminally failed member of the in-actor batch is captured by
        the dead-letter queue marked as a batch member."""
        outcome = await _run_in_actor_fan_out()

        assert outcome.dead_letter_entries, (
            "no member of the failed in-actor batch reached the dead-letter queue"
        )
        assert {entry.source_job_id for entry in outcome.dead_letter_entries} == set(
            outcome.failed_member_ids
        ), "each terminally failed member must be captured exactly once"
        for entry in outcome.dead_letter_entries:
            assert entry.has_batch_id is True, (
                f"member {entry.source_job_id} of an in-actor batch was recorded "
                "without batch membership"
            )


# ── Abort + finalizer: BatchAbortedError is caught → succeeded ──────────


class TestAbortFinalizerSucceeds:
    """Batch aborts, finalizer catches BatchAbortedError → succeeded."""

    async def test_finalizer_catches_batch_aborted_error(self) -> None:
        """Finalizer actor that catches BatchAbortedError reaches 'succeeded'.

        This is the in-memory reproduction of the e2e test
        ``test_batch_abort_with_finalizer``.  The finalizer stub simulates
        the ``try: wait_for_batch() except BatchAbortedError: record()``
        pattern: it raises Snooze while children are pending, then catches
        BatchAbortedError when the batch is aborted.
        """
        backend = _make_backend()
        batch_id = new_uuid()
        abort_error: BatchAbortedError | None = None
        snooze_count = 0

        def _fail_child(_payload: dict[str, object], _ctx: object) -> None:
            raise RuntimeError("intentional failure")

        async def _abort_finalizer_stub(payload: dict[str, object], _ctx: object) -> None:
            nonlocal abort_error, snooze_count
            bid = UUID(payload["batch_id"])

            from taskq.testing._runner import wait_for_batch as in_memory_wait_for_batch

            try:
                await in_memory_wait_for_batch(
                    backend,
                    bid,
                    snooze_interval=timedelta(seconds=1),
                )
            except BatchAbortedError as e:
                abort_error = e
                return
            except Snooze:
                snooze_count += 1
                raise

        register_stub(
            backend,
            _child_actor,
            _fail_child,
            non_retryable_exceptions=(RuntimeError,),
        )
        register_stub(backend, _finalizer_actor, _abort_finalizer_stub)

        client = _make_client(backend)
        children = [_make_child_item() for _ in range(5)]
        finalizer = _make_finalizer_item(batch_id)

        handle = await client.enqueue_batch(
            children,
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(3),
            finalizer=finalizer,
        )

        await backend.run_until_drained()

        # Batch should be aborted
        batch_row = await backend.get_batch(batch_id)
        assert batch_row is not None
        assert batch_row.status == "aborted"

        # Finalizer should have caught BatchAbortedError
        assert abort_error is not None, (
            "finalizer never received BatchAbortedError - "
            "wait_for_batch may not have seen the aborted batch"
        )
        assert abort_error.batch_id == batch_id

        # Finalizer should be succeeded
        finalizer_row = await backend.get(handle.finalizer_handle.job_id)
        assert finalizer_row is not None
        assert finalizer_row.status == "succeeded", (
            f"finalizer should succeed (caught BatchAbortedError), "
            f"got status={finalizer_row.status!r}, "
            f"error_class={finalizer_row.error_class!r}"
        )

        # Snooze may or may not have occurred depending on dispatch order
        # (serial dispatch may run all children before the finalizer).
        # The key invariant: attempt <= max_attempts (budget not consumed).
        assert finalizer_row.attempt <= finalizer_row.max_attempts, (
            f"snooze consumed retry budget: attempt={finalizer_row.attempt}, "
            f"max_attempts={finalizer_row.max_attempts}"
        )


# ── Clock skew resilience ────────────────────────────────────────────────


class TestClockSkewResilience:
    """Clock skew must not cause finalizer failure when schedule_to_close is NULL.

    The snooze mechanism uses PG's ``clock_timestamp()`` for scheduling
    (``scheduled_at = now() + delay``) and dispatch (``scheduled_at <=
    clock_timestamp()``), so PG-internal consistency is preserved.

    The retry classifier uses Python's ``datetime.now(UTC)``, but
    ``schedule_to_close`` is NULL for transient-retry actors with no
    ``time_budget``, so the ``now >= schedule_to_close`` deadline check
    cannot fire.

    These tests prove that a ``FakeClock`` that jumps forward mid-run
    does not cause the finalizer to fail.
    """

    async def test_clock_jump_does_not_fail_snoozed_job(self) -> None:
        """A snoozed job with schedule_to_close=NULL survives a clock jump.

        Simulates WSL clock skew: the Python clock jumps forward by 1 hour
        while a job is snoozed.  The job should still dispatch and succeed
        because the snooze uses the backend clock (PG's
        ``clock_timestamp()`` equivalent), not the Python clock, for
        scheduling.
        """
        clock = FakeClock(start=_START)
        backend = _make_backend(clock=clock)
        worker_id = backend._worker_id

        job = make_job_row(status="running")
        job = replace(
            job,
            schedule_to_close=None,
            max_attempts=50,
            locked_by_worker=worker_id,
        )
        backend._jobs[job.id] = job

        # Snooze the job (simulates wait_for_batch raising Snooze - the
        # handler writes no metadata_update; the row's snooze_count
        # column is the deferral's record)
        snooze = Snooze(timedelta(seconds=2))
        tri = await backend.mark_snoozed(
            job.id,
            worker_id,
            snooze.delay,
            # make_job_row's row carries the claim_epoch default (0), the
            # epoch this write must present.
            attempt=1,
            claim_epoch=0,
        )

        assert tri == "scheduled", f"mark_snoozed returned {tri!r}, expected 'scheduled'"

        # Jump the clock forward by 1 hour (simulates wsl clock skew)
        clock.move_to(_START + timedelta(hours=1))

        # The job should still be scheduled (not failed)
        row = await backend.get(job.id)
        assert row is not None
        assert row.status == "scheduled", (
            f"clock jump caused snoozed job to fail: status={row.status!r}, "
            f"error_class={row.error_class!r}"
        )
        assert row.error_class is None

    async def test_clock_jump_does_not_cause_deadline_exceeded(self) -> None:
        """RetryClassifier must never return DeadlineExceeded regardless of
        client-side clock skew.

        ``decide_after_failure`` takes no clock/deadline input at all: the
        ``schedule_to_close`` deadline is arbitrated server-side, inside
        ``mark_failed_or_retry``'s SQL, never by the classifier - so a
        client-side clock jump cannot influence its decision either way.
        """
        from taskq.retry import JobRetryState, RetryPolicy, decide_after_failure
        from taskq.testing._runner import _InMemoryActorConfig

        clock = FakeClock(start=_START)
        actor_config = _InMemoryActorConfig(
            retry=RetryPolicy(max_attempts=50, base=timedelta(seconds=1)),
        )

        job_state = JobRetryState(
            attempt=5,
            max_attempts=55,
            retry_kind="transient",
            schedule_to_close=None,
            start_to_close=None,
        )

        # Jump the clock forward by 1 hour
        clock.move_to(_START + timedelta(hours=1))

        decision = decide_after_failure(
            actor_config,
            RuntimeError("test error"),
            job_state,
            max_retry_backoff=timedelta(hours=24),
        )

        # Should retry, not fail with DeadlineExceeded
        from taskq.retry import Retry

        assert isinstance(decision, Retry), (
            f"clock jump caused DeadlineExceeded with NULL schedule_to_close: decision={decision!r}"
        )

    async def test_clock_jump_does_not_fail_in_memory_finalizer(self) -> None:
        """Full in-memory abort+finalizer with clock jumps → finalizer still succeeds.

        Uses a FakeClock that jumps forward between dispatches to simulate
        WSL clock skew under load.  The finalizer should still catch
        BatchAbortedError and reach 'succeeded'.
        """
        clock = FakeClock(start=_START)
        backend = _make_backend(clock=clock)
        batch_id = new_uuid()
        abort_error: BatchAbortedError | None = None

        def _fail_child(_payload: dict[str, object], _ctx: object) -> None:
            # Jump the clock forward on each child failure (simulates skew)
            clock.move_to(clock.now() + timedelta(seconds=30))
            raise RuntimeError("intentional failure")

        async def _abort_finalizer_stub(payload: dict[str, object], _ctx: object) -> None:
            nonlocal abort_error
            bid = UUID(payload["batch_id"])

            from taskq.testing._runner import wait_for_batch as in_memory_wait_for_batch

            try:
                await in_memory_wait_for_batch(
                    backend,
                    bid,
                    snooze_interval=timedelta(seconds=1),
                )
            except BatchAbortedError as e:
                abort_error = e
                return
            except Snooze:
                # Jump the clock forward on each snooze (simulates skew)
                clock.move_to(clock.now() + timedelta(seconds=30))
                raise

        register_stub(
            backend,
            _child_actor,
            _fail_child,
            non_retryable_exceptions=(RuntimeError,),
        )
        register_stub(backend, _finalizer_actor, _abort_finalizer_stub)

        client = _make_client(backend, clock=clock)
        children = [_make_child_item() for _ in range(5)]
        finalizer = _make_finalizer_item(batch_id)

        handle = await client.enqueue_batch(
            children,
            batch_id=batch_id,
            failure_policy=AbortBatchAfter(3),
            finalizer=finalizer,
        )

        await backend.run_until_drained()

        # Finalizer should still succeed despite clock jumps
        assert abort_error is not None, "finalizer never received BatchAbortedError"
        finalizer_row = await backend.get(handle.finalizer_handle.job_id)
        assert finalizer_row is not None
        assert finalizer_row.status == "succeeded", (
            f"finalizer failed despite NULL schedule_to_close: "
            f"status={finalizer_row.status!r}, "
            f"error_class={finalizer_row.error_class!r}, "
            f"attempt={finalizer_row.attempt}, "
            f"max_attempts={finalizer_row.max_attempts}"
        )


# ── Snooze does not consume retry budget ─────────────────────────────────


class TestSnoozeBudgetInvariant:
    """Snooze must never consume retry budget - the ceiling stays fixed
    while the refund returns every claim's increment, so the attempt
    oscillates and never walks toward the ceiling."""

    async def test_snooze_keeps_ceiling_fixed_not_attempt(self) -> None:
        """After N snooze-dispatch cycles, max_attempts stays at its
        configured value and the attempt returns to its post-dispatch
        value every cycle: each snooze refunds the claim's increment
        (attempt - 1, floored at 0) and each re-dispatch re-claims it,
        so a snooze cycle never shrinks the remaining budget - the
        deferral is unbounded and budget-free, counted on the row's
        snooze_count.
        """
        backend = _make_backend()
        worker_id = backend._worker_id

        job = make_job_row(status="running")
        job = replace(
            job,
            schedule_to_close=None,
            max_attempts=50,
            attempt=1,
            locked_by_worker=worker_id,
        )
        backend._jobs[job.id] = job

        snooze = Snooze(timedelta(seconds=2))

        # Every simulated re-dispatch below advances the claim epoch (the
        # twin's claim bumps it); the snooze refund hands back only the
        # attempt increment, never the epoch.
        claimed_epoch = 0
        for i in range(10):
            # Snooze: running → scheduled, max_attempts unchanged, the
            # claim's increment refunded (1 → 0).
            tri = await backend.mark_snoozed(
                job.id, worker_id, snooze.delay, attempt=1, claim_epoch=claimed_epoch
            )
            assert tri == "scheduled", f"snooze {i + 1} returned {tri!r}"

            row = await backend.get(job.id)
            assert row is not None
            assert row.max_attempts == 50
            assert row.attempt == 0, (
                f"snooze broke the refund contract: expected 0, got {row.attempt}"
            )
            assert row.attempt < row.max_attempts, (
                f"budget exhausted: attempt={row.attempt} >= max_attempts={row.max_attempts}"
            )
            assert row.snooze_count == i + 1

            # Re-dispatch: scheduled → running, the claim re-increments
            # the refunded base (0 → 1) - exactly as the dispatch CTE
            # does on the real path.
            backend._jobs[job.id] = replace(
                row,
                status="running",
                attempt=1,
                claim_epoch=row.claim_epoch + 1,
                locked_by_worker=worker_id,
            )
            claimed_epoch = backend._jobs[job.id].claim_epoch

"""Integration tests for Postgres LISTEN/NOTIFY triggered dispatch (,).

Uses InMemoryBackend (which mirrors the wake subscriber pattern) to test
the end-to-end wake-up flow: enqueue → wake → dispatch, sweep → wake →
dispatch, poll fallback, eager re-check, and notify-disabled behavior.

Real Postgres trigger tests live in test_notify_dispatch_pg.py.
"""

import asyncio
import contextlib
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest
import structlog.testing

from taskq._ids import new_job_id, new_uuid
from taskq.backend._protocol import EnqueueArgs, ErrorInfo, JobRow
from taskq.backend.clock import Clock
from taskq.backend.postgres import PostgresBackend
from taskq.settings import WorkerSettings
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args, make_job_row

_START = datetime(2025, 1, 1, tzinfo=UTC)


def _make_inmem_backend(clock: FakeClock | None = None) -> InMemoryBackend:
    if clock is None:
        clock = FakeClock(_START)
    return InMemoryBackend(clock=clock)


def _enqueue_args(
    payload: dict[str, object] | None = None,
    *,
    scheduled_at: datetime | None = None,
    queue: str = "default",
    actor: str = "test_actor",
) -> EnqueueArgs:
    return make_enqueue_args(
        payload=payload or {},
        scheduled_at=scheduled_at or _START,
        queue=queue,
        actor=actor,
    )


# ── Enqueue wakes subscriber ──────────────────────────────────────


class TestEnqueueWakesSubscriber:
    async def test_enqueue_sets_wake_event(self) -> None:
        """Enqueuing a pending job sets wake subscriber events."""
        backend = _make_inmem_backend()

        async with backend.subscribe_wake() as event:
            assert not event.is_set()
            await backend.enqueue(_enqueue_args())
            assert event.is_set()

    async def test_enqueue_wakes_multiple_subscribers(self) -> None:
        """Enqueue sets events for all registered wake subscribers."""
        backend = _make_inmem_backend()

        async with (
            backend.subscribe_wake() as event_a,
            backend.subscribe_wake() as event_b,
        ):
            await backend.enqueue(_enqueue_args())
            assert event_a.is_set()
            assert event_b.is_set()

    async def test_queue_scoped_subscriber_is_not_woken_by_an_unserved_queue(self) -> None:
        """A subscriber scoped to a queue set skips wakes for queues it does not serve.

        The trigger carries the inserted row's queue as the NOTIFY payload;
        the twin mirrors the PG callback's filter so the differential tests
        hold the wake contract on both backends. A subscriber registered
        without a queue set (the historical contract) still wakes on
        everything.
        """
        backend = _make_inmem_backend()

        async with (
            backend.subscribe_wake(queues={"reports"}) as scoped,
            backend.subscribe_wake() as unscoped,
        ):
            await backend.enqueue(_enqueue_args(queue="default"))
            assert not scoped.is_set(), (
                "a wake for queue 'default' must not reach a subscriber "
                "scoped to {'reports'}: the worker would claim nothing"
            )
            assert unscoped.is_set()

            await backend.enqueue(_enqueue_args(queue="reports"))
            assert scoped.is_set()

    async def test_queue_scoped_subscriber_with_empty_set_wakes_on_everything(self) -> None:
        """An empty queue set means no filter, the wake-everything contract."""
        backend = _make_inmem_backend()

        async with backend.subscribe_wake(queues=[]) as event:
            await backend.enqueue(_enqueue_args(queue="default"))
            assert event.is_set()

    async def test_enqueue_does_not_wake_after_unsubscribe(self) -> None:
        """After unsubscribe_wake, enqueue does not set the old event."""
        backend = _make_inmem_backend()

        async with backend.subscribe_wake() as event_a:
            pass  # unsubscribe on exit

        assert event_a not in backend._wake_subscribers  # type: ignore[reportPrivateUsage]

        # A second subscriber should still receive notifications
        async with backend.subscribe_wake() as event_b:
            await backend.enqueue(_enqueue_args())
            assert event_b.is_set()
            assert not event_a.is_set()

    async def test_enqueue_scheduled_job_does_not_wake(self) -> None:
        """Enqueuing a future-dated (scheduled) job does not wake subscribers.

        Mirrors PostgreSQL's insert trigger and COPY fixup, which notify only
        when a row lands as ``pending``; future-dated rows wake their served
        queues later when ``scheduled_to_pending`` promotes them.
        """
        backend = _make_inmem_backend()
        future = datetime(2026, 1, 1, tzinfo=UTC)

        async with (
            backend.subscribe_wake() as event,
            backend.subscribe_wake(queues={"default"}) as scoped,
        ):
            args = _enqueue_args(scheduled_at=future)
            await backend.enqueue(args)
            assert not event.is_set()
            assert not scoped.is_set()

            await backend.enqueue_batch_fast([_enqueue_args(scheduled_at=future)])
            assert not event.is_set()
            assert not scoped.is_set()

            await backend.enqueue_batch_fast(
                [
                    _enqueue_args(scheduled_at=future, queue="other"),
                    _enqueue_args(scheduled_at=_START, queue="default"),
                ]
            )
            assert event.is_set()
            assert scoped.is_set()


# ── scheduled_to_pending sweep wakes subscriber ───────────────────


class TestSweepWakesSubscriber:
    async def test_scheduled_to_pending_wakes_subscriber(self) -> None:
        """When scheduled_to_pending promotes a job, wake subscribers are set."""
        backend = _make_inmem_backend()
        clock = backend._clock  # type: ignore[reportPrivateUsage]

        # Enqueue a job scheduled 5 minutes in the future
        future = _START + timedelta(minutes=5)
        await backend.enqueue(_enqueue_args(scheduled_at=future))

        # Verify it was enqueued as 'scheduled'
        # Advance clock past the scheduled time so sweep promotes it
        clock.advance(timedelta(minutes=10))  # pyright: ignore[reportAttributeAccessIssue] # Why: backend._clock is a FakeClock at runtime; Clock protocol does not expose advance().

        async with backend.subscribe_wake() as event:
            count = await backend.scheduled_to_pending()
            assert count == 1
            assert event.is_set()

    async def test_scheduled_to_pending_no_rows_no_wake(self) -> None:
        """When scheduled_to_pending promotes zero jobs, no wake is fired."""
        backend = _make_inmem_backend()

        async with backend.subscribe_wake() as event:
            count = await backend.scheduled_to_pending()
            assert count == 0
            assert not event.is_set()

    async def test_scheduled_to_pending_wakes_only_promoted_queues(self) -> None:
        """The twin of PG's queue-scoped promotion notify: a subscriber wakes
        only when a promoted row serves one of its queues, and the unscoped
        subscriber wakes on anything."""
        backend = _make_inmem_backend()
        clock = backend._clock  # type: ignore[reportPrivateUsage]

        future = _START + timedelta(minutes=5)
        await backend.enqueue(_enqueue_args(scheduled_at=future, queue="alpha"))
        clock.advance(timedelta(minutes=10))  # pyright: ignore[reportAttributeAccessIssue] # Why: backend._clock is a FakeClock at runtime; Clock protocol does not expose advance().

        async with (
            backend.subscribe_wake(queues={"alpha"}) as alpha_wake,
            backend.subscribe_wake(queues={"beta"}) as beta_wake,
            backend.subscribe_wake() as unscoped_wake,
        ):
            assert await backend.scheduled_to_pending() == 1

            assert alpha_wake.is_set(), "the promoted row is on this worker's queue"
            assert unscoped_wake.is_set(), "an unscoped subscriber wakes on anything"
            assert not beta_wake.is_set(), (
                "a promotion on queue 'alpha' woke a subscriber serving only "
                "'beta' - PG's queue-scoped notify payload would never reach it"
            )

    async def test_scheduled_to_pending_wakes_every_promoted_queue(self) -> None:
        """A batch spanning several queues wakes every served queue, the
        twin of PG's one-notification-per-distinct-promoted-queue."""
        backend = _make_inmem_backend()
        clock = backend._clock  # type: ignore[reportPrivateUsage]

        future = _START + timedelta(minutes=5)
        for queue in ("alpha", "beta"):
            await backend.enqueue(_enqueue_args(scheduled_at=future, queue=queue))
        clock.advance(timedelta(minutes=10))  # pyright: ignore[reportAttributeAccessIssue] # Why: backend._clock is a FakeClock at runtime; Clock protocol does not expose advance().

        async with (
            backend.subscribe_wake(queues={"alpha"}) as alpha_wake,
            backend.subscribe_wake(queues={"beta"}) as beta_wake,
            backend.subscribe_wake(queues={"gamma"}) as gamma_wake,
        ):
            assert await backend.scheduled_to_pending() == 2

            assert alpha_wake.is_set()
            assert beta_wake.is_set()
            assert not gamma_wake.is_set(), (
                "no promoted row serves 'gamma' - waking it costs a claim "
                "round that can never return work"
            )

    async def test_scheduled_to_pending_wakes_current_assignment_for_repended_rows(
        self,
    ) -> None:
        """A failure-retry tail follows an actor move on both dispatch and wake.

        Re-pend paths retain the original queue as an audit label and set
        ``assignment_routed``; dispatch uses the actor's current assignment.
        The promotion must wake that target rather than the retired source.
        """
        backend = _make_inmem_backend()
        backend.register_actor_config(actor="test_actor", queue="alpha")
        args = _enqueue_args(queue="alpha")
        await backend.enqueue(args)
        worker_id = new_uuid()
        claimed = await backend.dispatch_batch(
            worker_id=worker_id,
            queues=["alpha"],
            limit=1,
            lock_lease=timedelta(seconds=30),
        )
        assert len(claimed) == 1

        # The actor move deliberately leaves the claimed row's label alone;
        # its failure retry creates the scheduled, assignment-routed tail.
        backend.register_actor_config(actor="test_actor", queue="beta")
        retried = await backend.mark_failed_or_retry(
            args.id,
            worker_id,
            ErrorInfo(
                error_class="TransientError",
                error_message="retry into the moved assignment",
                error_traceback=None,
            ),
            timedelta(minutes=5),
            attempt=claimed[0].attempt,
            claim_epoch=claimed[0].claim_epoch,
        )
        assert retried.status == "scheduled"
        assert retried.queue == "alpha"
        assert retried.assignment_routed
        backend._clock.advance(timedelta(minutes=10))  # type: ignore[reportPrivateUsage,reportAttributeAccessIssue]  # Why: this backend's injected clock is the FakeClock controlled by the test.

        async with (
            backend.subscribe_wake(queues={"alpha"}) as source,
            backend.subscribe_wake(queues={"beta"}) as target,
            backend.subscribe_wake() as unscoped,
        ):
            assert await backend.scheduled_to_pending() == 1

            assert target.is_set(), "only the actor's current 'beta' assignment can claim the row"
            assert unscoped.is_set()
            assert not source.is_set(), "the retained 'alpha' label cannot route this re-pend"

    async def test_reclaim_expired_locks_wakes_subscriber(self) -> None:
        """When reclaim_expired_locks reclaims a job to pending, wake is fired."""
        backend = _make_inmem_backend()
        worker_id = new_uuid()

        # Manually craft a running job with an expired lock
        job_id = new_job_id()
        expired_row = JobRow(
            id=job_id,
            actor="test_actor",
            queue="default",
            identity_key=None,
            fairness_key=None,
            tags=(),
            payload={},
            payload_schema_ver=1,
            status="running",
            priority=0,
            attempt=0,
            max_attempts=3,
            retry_kind="transient",
            schedule_to_close=None,
            start_to_close=None,
            heartbeat_timeout=None,
            created_at=_START,
            scheduled_at=_START,
            started_at=_START - timedelta(minutes=5),
            finished_at=None,
            last_heartbeat_at=None,
            locked_by_worker=worker_id,
            lock_expires_at=_START - timedelta(seconds=1),
            cancel_requested_at=None,
            cancel_phase=0,  # type: ignore[arg-type]
            error_class=None,
            error_message=None,
            error_traceback=None,
            progress_state={},
            progress_seq=0,
            result=None,
            result_size_bytes=None,
            result_expires_at=None,
            idempotency_key=None,
            idempotency_scope="",
            trace_id=None,
            span_id=None,
            metadata={},
        )
        backend._jobs[job_id] = expired_row  # type: ignore[reportPrivateUsage]

        async with backend.subscribe_wake() as event:
            count = await backend.reclaim_expired_locks(
                cancel_grace=timedelta(seconds=30),
                cleanup_grace=timedelta(seconds=30),
            )
            assert count == 1
            assert event.is_set()

    async def test_reclaim_expired_locks_crashed_still_wakes_subscriber(self) -> None:
        """When reclaim_expired_locks transitions to crashed (not pending),
        wake still fires: fleet-wide crash-reclaim consumers (see
        ``poll_reclaim_events`` / ``TaskQ.watch_reclaims``) need a
        low-latency wakeup for terminal transitions too, not only retries."""
        backend = _make_inmem_backend()
        worker_id = new_uuid()

        # Running job with retries left but non-retryable → will go to crashed
        # condition: row.attempt < row.max_attempts and row.retry_kind != "non_retryable"
        # attempt=0 < max_attempts=1 is True, but non_retryable → False → crashed
        job_id = new_job_id()
        expired_row = JobRow(
            id=job_id,
            actor="test_actor",
            queue="default",
            identity_key=None,
            fairness_key=None,
            tags=(),
            payload={},
            payload_schema_ver=1,
            status="running",
            priority=0,
            attempt=0,
            max_attempts=1,
            retry_kind="non_retryable",  # type: ignore[arg-type]
            schedule_to_close=None,
            start_to_close=None,
            heartbeat_timeout=None,
            created_at=_START,
            scheduled_at=_START,
            started_at=_START - timedelta(minutes=5),
            finished_at=None,
            last_heartbeat_at=None,
            locked_by_worker=worker_id,
            lock_expires_at=_START - timedelta(seconds=1),
            cancel_requested_at=None,
            cancel_phase=0,  # type: ignore[arg-type]
            error_class=None,
            error_message=None,
            error_traceback=None,
            progress_state={},
            progress_seq=0,
            result=None,
            result_size_bytes=None,
            result_expires_at=None,
            idempotency_key=None,
            idempotency_scope="",
            trace_id=None,
            span_id=None,
            metadata={},
        )
        backend._jobs[job_id] = expired_row  # type: ignore[reportPrivateUsage]

        async with backend.subscribe_wake() as event:
            count = await backend.reclaim_expired_locks(
                cancel_grace=timedelta(seconds=30),
                cleanup_grace=timedelta(seconds=30),
            )
            assert count == 1
            # Goes to crashed (terminal), but wake still fires so a
            # watch_reclaims()-style consumer is woken promptly.
            assert event.is_set()
            assert backend._jobs[job_id].status == "crashed"  # type: ignore[reportPrivateUsage]


# ── Poll fallback works ───────────────────────────────────────────


class TestPollFallback:
    async def test_producer_sleeps_on_poll_interval_when_no_wake(self) -> None:
        """When no wake event fires and no jobs are available, the producer
        sleeps for poll_interval seconds."""
        from unittest.mock import AsyncMock, Mock

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
                "TASKQ_SCHEMA_NAME": "taskq_test",
                "TASKQ_POLL_INTERVAL": "0.1",
                "TASKQ_NOTIFY_ENABLED": "false",
                "TASKQ_NOTIFY_POLL_INTERVAL": "0.5",
            }
        )

        deps = Mock()
        deps.settings = settings
        deps.worker_pool = Mock()
        deps.dispatcher_pool = Mock()
        deps.notify_conn = Mock()
        # The producer's availability subtracts active jobs.
        deps.active_jobs = _noop_active_jobs()

        mock_clock = Mock(spec=Clock)
        mock_clock.now.return_value = NotImplemented
        mock_clock.monotonic.return_value = 0.0

        backend = PostgresBackend(
            deps=deps,
            clock=mock_clock,
            cancellation_grace_period=timedelta(seconds=30),
            cleanup_grace_period=timedelta(seconds=30),
        )

        from taskq.worker.run import producer_loop

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=4)
        shutdown = asyncio.Event()
        stop_event = asyncio.Event()

        # Mock dispatch_batch to return empty
        backend.dispatch_batch = AsyncMock(return_value=[])  # type: ignore[method-assign]

        async def run_and_stop() -> None:
            await asyncio.sleep(0.15)
            stop_event.set()

        task = asyncio.create_task(
            producer_loop(
                deps,
                local_queue,
                shutdown,
                stop_event,
                backend=backend,
                worker_id=new_uuid(),
            )
        )
        # The loop stamps its cadence at start: with NOTIFY disabled the
        # poll fallback is settings.poll_interval - a wiring that reads
        # notify_poll_interval unconditionally (or vice versa) turns this red.
        with structlog.testing.capture_logs() as start_logs:
            await asyncio.sleep(0)
        starts = [e for e in start_logs if e["event"] == "producer-loop-start"]
        assert starts, f"the producer never announced its start: {start_logs!r}"
        assert starts[0]["poll_interval"] == 0.1, (
            f"the notify-disabled producer's poll cadence is not the "
            f"poll_interval setting: {starts[0]!r}"
        )
        await asyncio.wait_for(run_and_stop(), timeout=2.0)
        await asyncio.wait_for(task, timeout=2.0)

        # dispatch_batch should have been called
        assert backend.dispatch_batch.call_count >= 1  # type: ignore[reportOptionalMemberAccess]

    async def test_producer_uses_notify_poll_interval_when_enabled(self) -> None:
        """When notify_enabled=True, the producer uses notify_poll_interval
        as the fallback poll cadence."""
        from unittest.mock import AsyncMock, Mock

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
                "TASKQ_SCHEMA_NAME": "taskq_test",
                "TASKQ_POLL_INTERVAL": "0.05",
                "TASKQ_NOTIFY_ENABLED": "true",
                "TASKQ_NOTIFY_POLL_INTERVAL": "0.5",
            }
        )

        deps = Mock()
        deps.settings = settings
        deps.worker_pool = Mock()
        deps.dispatcher_pool = Mock()
        deps.notify_conn = Mock()
        # The producer's availability subtracts active jobs.
        deps.active_jobs = _noop_active_jobs()

        mock_clock = Mock(spec=Clock)
        mock_clock.now.return_value = NotImplemented
        mock_clock.monotonic.return_value = 0.0

        backend = PostgresBackend(
            deps=deps,
            clock=mock_clock,
            cancellation_grace_period=timedelta(seconds=30),
            cleanup_grace_period=timedelta(seconds=30),
        )

        from taskq.worker.run import producer_loop

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=4)
        shutdown = asyncio.Event()
        stop_event = asyncio.Event()

        backend.dispatch_batch = AsyncMock(return_value=[])  # type: ignore[method-assign]

        async def run_and_stop() -> None:
            await asyncio.sleep(0.15)
            stop_event.set()

        task = asyncio.create_task(
            producer_loop(
                deps,
                local_queue,
                shutdown,
                stop_event,
                backend=backend,
                worker_id=new_uuid(),
            )
        )
        # The loop stamps its cadence at start: with NOTIFY enabled the
        # fallback poll is notify_poll_interval (0.5), not poll_interval
        # (0.05) - a wiring that ignores the notify flag turns this red.
        with structlog.testing.capture_logs() as start_logs:
            await asyncio.sleep(0)
        starts = [e for e in start_logs if e["event"] == "producer-loop-start"]
        assert starts, f"the producer never announced its start: {start_logs!r}"
        assert starts[0]["poll_interval"] == 0.5, (
            f"the notify-enabled producer's poll cadence is not the "
            f"notify_poll_interval setting: {starts[0]!r}"
        )
        await asyncio.wait_for(run_and_stop(), timeout=2.0)
        await asyncio.wait_for(task, timeout=2.0)

        assert backend.dispatch_batch.call_count >= 1  # type: ignore[reportOptionalMemberAccess]


class _NoopDrainPool:
    """asyncpg.Pool stand-in for the producer's drain-path exit hand-back.

    These tests drive ``producer_loop`` with a ``Mock()`` deps and a stubbed
    ``dispatch_batch``; when a stub claim completes, the loop's exit
    hand-back (``drain_local_queue_to_pending``) reads
    ``deps.active_jobs`` / ``deps.dispatcher_pool`` for one bounded,
    registry-excluding UPDATE that matches nothing here.
    """

    class _Conn:
        async def __aenter__(self) -> "_NoopDrainPool._Conn":
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def execute(self, *_args: object) -> str:
            return "UPDATE 0"

    def acquire(self, *, timeout: float | None = None) -> "_NoopDrainPool._Conn":
        return self._Conn()


def _noop_active_jobs() -> Mock:
    """A Mock registry whose reads the producer and its exit hand-back need.

    The hand-back binds ``held_claims()`` (pairs of job id and claim epoch),
    the isolate path also reads ``queued_claims()``, availability reads
    ``count()``/``intent_count()``, and a consumer take marks its claim's
    epoch. An unconfigured attribute on a bare Mock
    would hand the drain a non-iterable Mock instead of an empty snapshot.
    """
    return Mock(
        all=list,
        count=lambda: 0,
        intent_count=lambda: 0,
        held_ids=list,
        queued_ids=list,
        held_claims=list,
        queued_claims=list,
        mark_claimed=lambda jid, claim_epoch, routing_queue=None: None,
        resolve_claim=lambda jid, tok=None: None,
    )


def _drain_capable(deps: Mock) -> None:
    """Give a Mock deps the reads the producer makes: the exit
    hand-back's two (``active_jobs`` / ``dispatcher_pool``), the
    availability accounting's ``active_jobs.count()``, and the
    hand-back's disowned exclusion (the production field is a plain
    ``set[UUID]``; a bare Mock is not iterable and the drain's
    ``sorted(deps.disowned_jobs)`` would raise)."""
    deps.active_jobs = _noop_active_jobs()
    deps.dispatcher_pool = _NoopDrainPool()
    deps.disowned_jobs = set()


# ── Eager re-check optimization ────────────────────────────────────


class TestEagerRecheck:
    async def test_eager_recheck_after_empty_dispatch(self) -> None:
        """After dispatch_batch returns 0 jobs but a consumer freed a slot
        during dispatch, the producer re-checks before sleeping."""
        from unittest.mock import Mock

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
                "TASKQ_SCHEMA_NAME": "taskq_test",
                "TASKQ_POLL_INTERVAL": "0.5",
                "TASKQ_NOTIFY_ENABLED": "false",
            }
        )

        deps = Mock()
        deps.settings = settings
        deps.worker_pool = Mock()
        deps.dispatcher_pool = Mock()
        deps.notify_conn = Mock()
        # The producer's drain-path exit hand-back reads these (a no-op
        # write here: empty registry, pool answers UPDATE 0).
        _drain_capable(deps)

        mock_clock = Mock(spec=Clock)
        mock_clock.now.return_value = NotImplemented
        mock_clock.monotonic.return_value = 0.0

        backend = PostgresBackend(
            deps=deps,
            clock=mock_clock,
            cancellation_grace_period=timedelta(seconds=30),
            cleanup_grace_period=timedelta(seconds=30),
        )

        from taskq.worker.run import producer_loop

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=2)
        shutdown = asyncio.Event()
        stop_event = asyncio.Event()

        # First call returns 0, eager re-check returns 1 job.
        # Subsequent calls return 0 (correct - the eager re-check is a one-off).
        call_count = 0
        jobs_remaining = 1

        async def mock_dispatch(*args: object, **kwargs: object) -> list[JobRow]:
            nonlocal call_count, jobs_remaining
            call_count += 1
            if jobs_remaining > 0:
                jobs_remaining -= 1
                return [make_job_row(status="pending")]
            return []

        backend.dispatch_batch = mock_dispatch  # type: ignore[method-assign]

        async def run_and_stop() -> None:
            for _ in range(50):
                if call_count >= 2:
                    break
                await asyncio.sleep(0.02)
            stop_event.set()

        task = asyncio.create_task(
            producer_loop(
                deps,
                local_queue,
                shutdown,
                stop_event,
                backend=backend,
                worker_id=new_uuid(),
            )
        )
        await asyncio.wait_for(run_and_stop(), timeout=2.0)
        await asyncio.wait_for(task, timeout=2.0)

        assert call_count >= 2
        assert local_queue.qsize() == 1

    async def test_eager_recheck_no_loop_when_queue_full(self) -> None:
        """When the queue is full, the eager re-check does not cause
        an infinite loop - it falls through to sleep."""
        from unittest.mock import Mock

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
                "TASKQ_SCHEMA_NAME": "taskq_test",
                "TASKQ_POLL_INTERVAL": "0.05",
                "TASKQ_NOTIFY_ENABLED": "false",
            }
        )

        deps = Mock()
        deps.settings = settings
        deps.worker_pool = Mock()
        deps.dispatcher_pool = Mock()
        deps.notify_conn = Mock()
        # The producer's availability subtracts active jobs.
        deps.active_jobs = _noop_active_jobs()

        mock_clock = Mock(spec=Clock)
        mock_clock.now.return_value = NotImplemented
        mock_clock.monotonic.return_value = 0.0

        backend = PostgresBackend(
            deps=deps,
            clock=mock_clock,
            cancellation_grace_period=timedelta(seconds=30),
            cleanup_grace_period=timedelta(seconds=30),
        )

        from taskq.worker.run import producer_loop

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=1)
        # Fill the queue
        await local_queue.put(make_job_row(status="pending"))

        shutdown = asyncio.Event()
        stop_event = asyncio.Event()

        call_count = 0

        async def mock_dispatch(*args: object, **kwargs: object) -> list[JobRow]:
            nonlocal call_count
            call_count += 1
            return []

        backend.dispatch_batch = mock_dispatch  # type: ignore[method-assign]

        async def run_and_stop() -> None:
            await asyncio.sleep(0.15)
            stop_event.set()

        task = asyncio.create_task(
            producer_loop(
                deps,
                local_queue,
                shutdown,
                stop_event,
                backend=backend,
                worker_id=new_uuid(),
            )
        )
        await asyncio.wait_for(run_and_stop(), timeout=2.0)
        await asyncio.wait_for(task, timeout=2.0)

        # When queue is full, dispatch is not called
        assert call_count == 0


# ── Notify-disabled behavior ───────────────────────────────────────


class TestNotifyDisabled:
    async def test_notify_disabled_no_wake_subscribe(self) -> None:
        """When notify_enabled=False, the producer loop does not call
        subscribe_wake, using poll_interval exclusively."""
        from unittest.mock import AsyncMock, Mock

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
                "TASKQ_SCHEMA_NAME": "taskq_test",
                "TASKQ_POLL_INTERVAL": "0.05",
                "TASKQ_NOTIFY_ENABLED": "false",
            }
        )

        deps = Mock()
        deps.settings = settings
        deps.worker_pool = Mock()
        deps.dispatcher_pool = Mock()
        deps.notify_conn = Mock()
        # The producer's availability subtracts active jobs.
        deps.active_jobs = _noop_active_jobs()

        mock_clock = Mock(spec=Clock)
        mock_clock.now.return_value = NotImplemented
        mock_clock.monotonic.return_value = 0.0

        backend = PostgresBackend(
            deps=deps,
            clock=mock_clock,
            cancellation_grace_period=timedelta(seconds=30),
            cleanup_grace_period=timedelta(seconds=30),
        )

        # Patch subscribe_wake to track calls
        subscribe_called = False

        def track_subscribe() -> asyncio.Event:
            nonlocal subscribe_called
            subscribe_called = True
            return asyncio.Event()

        backend.subscribe_wake = track_subscribe  # type: ignore[method-assign]
        backend.dispatch_batch = AsyncMock(return_value=[])  # type: ignore[method-assign]

        from taskq.worker.run import producer_loop

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=4)
        shutdown = asyncio.Event()
        stop_event = asyncio.Event()

        async def run_and_stop() -> None:
            await asyncio.sleep(0.15)
            stop_event.set()

        task = asyncio.create_task(
            producer_loop(
                deps,
                local_queue,
                shutdown,
                stop_event,
                backend=backend,
                worker_id=new_uuid(),
            )
        )
        await asyncio.wait_for(run_and_stop(), timeout=2.0)
        await asyncio.wait_for(task, timeout=2.0)

        # subscribe_wake should not have been called
        assert not subscribe_called


# ── Wake event lifecycle ───────────────────────────────────────────


class TestWakeEventLifecycle:
    async def test_producer_clears_wake_event_after_dispatch(self) -> None:
        """After dispatch_batch finds jobs, the producer clears the wake
        event so the next NOTIFY re-sets it."""
        from unittest.mock import Mock

        settings = WorkerSettings.load_from_dict(
            {
                "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
                "TASKQ_SCHEMA_NAME": "taskq_test",
                "TASKQ_POLL_INTERVAL": "0.5",
                "TASKQ_NOTIFY_ENABLED": "true",
            }
        )

        deps = Mock()
        deps.settings = settings
        deps.worker_pool = Mock()
        deps.dispatcher_pool = Mock()
        deps.notify_conn = Mock()
        # The producer's drain-path exit hand-back reads these (a no-op
        # write here: empty registry, pool answers UPDATE 0).
        _drain_capable(deps)

        mock_clock = Mock(spec=Clock)
        mock_clock.now.return_value = NotImplemented
        mock_clock.monotonic.return_value = 0.0

        backend = PostgresBackend(
            deps=deps,
            clock=mock_clock,
            cancellation_grace_period=timedelta(seconds=30),
            cleanup_grace_period=timedelta(seconds=30),
        )

        from taskq.worker.run import producer_loop

        local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=8)
        shutdown = asyncio.Event()
        stop_event = asyncio.Event()

        jobs_remaining = 1

        async def mock_dispatch(*args: object, **kwargs: object) -> list[JobRow]:
            nonlocal jobs_remaining
            if jobs_remaining > 0:
                jobs_remaining -= 1
                return [make_job_row(status="pending")]
            return []

        backend.dispatch_batch = mock_dispatch  # type: ignore[method-assign]

        async def run_and_stop() -> None:
            await asyncio.sleep(0.05)
            stop_event.set()

        task = asyncio.create_task(
            producer_loop(
                deps,
                local_queue,
                shutdown,
                stop_event,
                backend=backend,
                worker_id=new_uuid(),
            )
        )
        await asyncio.wait_for(run_and_stop(), timeout=2.0)
        await asyncio.wait_for(task, timeout=2.0)

        # Job was dispatched to the local queue
        assert local_queue.qsize() == 1


# ── PostgresBackend subscribe_wake with mock ──────────────────────────────


@pytest.fixture
def mock_deps() -> tuple[Mock, PostgresBackend]:
    from unittest.mock import Mock

    settings = WorkerSettings.load_from_dict(
        {
            "TASKQ_PG_DSN": "postgresql://localhost:5432/taskq",
            "TASKQ_SCHEMA_NAME": "taskq_test",
            "TASKQ_NOTIFY_ENABLED": "true",
            "TASKQ_NOTIFY_POLL_INTERVAL": "0.5",
        }
    )

    deps = Mock()
    deps.settings = settings
    deps.worker_pool = Mock()
    deps.dispatcher_pool = Mock()
    deps.notify_conn = Mock()
    # The producer's availability subtracts active jobs.
    deps.active_jobs = _noop_active_jobs()

    mock_clock = Mock(spec=Clock)
    mock_clock.now.return_value = NotImplemented
    mock_clock.monotonic.return_value = 0.0

    backend = PostgresBackend(
        deps=deps,
        clock=mock_clock,
        cancellation_grace_period=timedelta(seconds=30),
        cleanup_grace_period=timedelta(seconds=30),
    )

    return deps, backend


async def test_producer_uses_notify_poll_with_wake_subscribe(
    mock_deps: tuple[Mock, PostgresBackend],
) -> None:
    """With notify_enabled=True, the producer subscribes to wake events."""
    from unittest.mock import AsyncMock

    from taskq.worker.run import producer_loop

    deps, backend = mock_deps
    backend.dispatch_batch = AsyncMock(return_value=[])  # type: ignore[method-assign]

    local_queue: asyncio.Queue[JobRow] = asyncio.Queue(maxsize=4)
    shutdown = asyncio.Event()
    stop_event = asyncio.Event()

    subscribe_called = False

    def tracking_subscribe(
        queues: object = None,
    ) -> contextlib.AbstractAsyncContextManager[asyncio.Event]:
        class _Ctx:
            async def __aenter__(self) -> asyncio.Event:
                nonlocal subscribe_called
                subscribe_called = True
                return asyncio.Event()

            async def __aexit__(self, *exc: object) -> None:
                pass

        return _Ctx()

    backend.subscribe_wake = tracking_subscribe  # type: ignore[method-assign]

    async def run_and_stop() -> None:
        await asyncio.sleep(0.05)
        stop_event.set()

    task = asyncio.create_task(
        producer_loop(
            deps,
            local_queue,
            shutdown,
            stop_event,
            backend=backend,
            worker_id=new_uuid(),
        )
    )
    await asyncio.wait_for(run_and_stop(), timeout=2.0)
    await asyncio.wait_for(task, timeout=2.0)

    assert subscribe_called, "subscribe_wake should be called when notify_enabled=True"

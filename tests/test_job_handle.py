"""Tests for JobHandle public API.

Covers:
- JobHandle.wait polls until terminal (using in-memory backend,
  enqueue + run_until_drained, then wait).
- JobHandle.wait(timeout=0.1) on a job that never terminates raises
  asyncio.TimeoutError; an unusable timeout raises ValueError before any read.
- JobHandle.poll_result performs one bounded read and reports the outcome:
  NotFinished for non-terminal statuses, the validated R for terminal success,
  and wait()'s errors otherwise.
- JobHandle.attempts returns the attempt rows in order.
- JobHandle.progress_stream raises NotImplementedError referencing Redis pub/sub bridge.
- JobHandle.cancel round-trips through JobsClient.cancel and returns
  a CancelResult.
- Construct with backend only: wait()/poll_result() work, read-back methods
  raise RuntimeError.
- Construct with client only: _backend is filled from client.backend.
- Construct with neither raises ValueError.
- status/refresh/attempts/cancel raise RuntimeError without client.
"""

import asyncio
import contextlib
import math
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel, TypeAdapter, ValidationError

from taskq._ids import new_uuid
from taskq.backend._protocol import Backend, EnqueueArgs, JobId, JobRow, JobStatus
from taskq.client import CancelResult, JobHandle, JobsClient, NotFinished
from taskq.client import _handle as handle_module
from taskq.exceptions import JobFailed, ResultUnavailable
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend, PassthroughPayload
from taskq.testing.jobs import make_enqueue_args, make_job_row
from taskq.testing.pg import create_worker
from tests._ns_patch import patch_ns

# ── Helpers ────────────────────────────────────────────────────────────

_START = datetime(2025, 1, 1, tzinfo=UTC)
_JOB_ID = JobId("0195f0a0-0000-7000-8000-000000000001")
_RA: TypeAdapter[None] = TypeAdapter(type(None))


class _OrderResult(BaseModel):
    order_id: str


def _stub_backend(rows: list[JobRow | None]) -> tuple[Backend, list[JobId]]:
    """A ``Backend`` whose ``get`` serves queued rows and records every read."""
    backend = AsyncMock(spec=Backend)
    pending = list(rows)
    reads: list[JobId] = []

    async def _get(job_id: JobId) -> JobRow | None:
        reads.append(job_id)
        if not pending:
            raise AssertionError("the handle read past the rows this test supplied")
        return pending.pop(0)

    backend.get = _get
    return backend, reads


def _make_handle[R: BaseModel | None](
    backend: Backend,
    *,
    seed: JobRow,
    result_adapter: TypeAdapter[R],
    via_client: bool,
) -> JobHandle[R]:
    """Build a handle through either supported construction path."""
    if via_client:
        return JobHandle(
            client=JobsClient(backend),
            row=seed,
            result_adapter=result_adapter,
            was_existing=False,
        )
    return JobHandle(backend=backend, row=seed, result_adapter=result_adapter, was_existing=False)


def _make_client() -> tuple[InMemoryBackend, JobsClient]:
    backend = InMemoryBackend(clock=FakeClock(_START))
    client = JobsClient(backend)
    return backend, client


async def _enqueue(
    backend: InMemoryBackend, client: JobsClient, args: EnqueueArgs
) -> JobHandle[None]:
    """Enqueue via the backend and return a typed JobHandle."""
    row = await backend.enqueue(args)
    return JobHandle(client=client, row=row, result_adapter=_RA, was_existing=False)


# ── wait polls until terminal ──────────────────────────────────────────


class TestWait:
    """JobHandle.wait polls until the job reaches a terminal status."""

    async def test_wait_returns_when_terminal(self) -> None:
        """Enqueue a job, dispatch via run_until_drained, then call wait
        and assert it returns the final JobRow.
        """
        backend, client = _make_client()

        # Register a stub that succeeds immediately (returns None to match JobHandle[None])
        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        # The job is pending; run_until_drained will dispatch and complete it
        await backend.run_until_drained()

        # wait should return immediately since the job is already terminal
        await handle.wait(timeout=2.0)
        row = await handle.refresh()
        assert row.status in ("succeeded", "failed", "cancelled", "abandoned")

    async def test_wait_timeout_raises(self) -> None:
        """wait(timeout=0.1) on a job that never terminates raises
        asyncio.TimeoutError.
        """
        backend, client = _make_client()

        # Register a stub that sleeps forever
        async def _hang(payload: object, ctx: object) -> None:
            await asyncio.sleep(100)

        backend.register_stub("test_actor", _hang)

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        # Start dispatch in background
        async def _drain() -> None:
            await backend.run_until_drained()

        drain_task = asyncio.create_task(_drain())

        # Give the dispatch a moment to start
        await asyncio.sleep(0.05)

        with pytest.raises(asyncio.TimeoutError):
            await handle.wait(timeout=0.1)

        drain_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await drain_task

    async def test_wait_no_timeout_on_terminal_job(self) -> None:
        """wait with no timeout on an already-terminal job returns
        immediately.
        """
        backend, client = _make_client()

        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        await backend.run_until_drained()

        await handle.wait()
        row = await handle.refresh()
        assert row.status == "succeeded"


class TestWaitTimeoutValidation:
    """``wait(timeout=...)`` refuses values that cannot bound a wait."""

    @pytest.mark.parametrize("value", [True, False, "1.0", float("nan"), math.inf, -math.inf, -0.5])
    async def test_wait_rejects_an_unusable_timeout_before_reading(self, value: object) -> None:
        """A bool, non-number, NaN, infinity, or negative budget raises ValueError
        before the backend is touched: a NaN budget would loop forever."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend, reads = _stub_backend([seed])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=True)

        with pytest.raises(ValueError, match="timeout"):
            await handle.wait(timeout=value)

        assert reads == []

    @pytest.mark.parametrize("value", [0, 0.0])
    async def test_wait_zero_timeout_still_raises_timeout_error(self, value: float) -> None:
        """The validation cleanup keeps the documented zero budget: TimeoutError."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend, _reads = _stub_backend([seed])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        with pytest.raises(TimeoutError):
            await handle.wait(timeout=value)


# ── poll_result ────────────────────────────────────────────────────────


class TestPollResult:
    """``poll_result()`` is one bounded read that reports the outcome."""

    @pytest.mark.parametrize("via_client", [True, False])
    async def test_poll_result_reads_once_and_never_sleeps(
        self, via_client: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Client-backed and backend-only handles both perform exactly one
        ``backend.get`` and no sleep on the way to a non-terminal outcome."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        running = replace(seed, status="running")
        backend, reads = _stub_backend([running])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=via_client)

        async def _forbid_sleep(*_args: object, **_kwargs: object) -> None:
            raise AssertionError("poll_result slept; it must perform one read and no sleeps")

        # Rebind the handle module's own ``asyncio`` name rather than patching the
        # process-global module, so the guard cannot leak into other tests' tasks.
        patch_ns(monkeypatch, handle_module, "asyncio", sleep=_forbid_sleep)

        outcome = await handle.poll_result()

        assert outcome == NotFinished(status="running")
        assert reads == [seed.id]

    @pytest.mark.parametrize("status", ["pending", "scheduled", "running"])
    async def test_poll_result_reports_a_non_terminal_status(self, status: JobStatus) -> None:
        """Every non-terminal status is the caller's to act on, carried on the
        outcome, and the read advances ``handle.row`` like ``wait()`` does."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        fetched = replace(seed, status=status)
        backend, _reads = _stub_backend([fetched])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        outcome = await handle.poll_result()

        assert isinstance(outcome, NotFinished)
        assert outcome.status == status
        assert handle.row == fetched

    async def test_poll_result_returns_the_validated_result(self) -> None:
        """A terminal success returns the actor's validated ``R`` rather than a
        raw row or result dict."""
        seed = make_job_row(status="running", job_id=_JOB_ID)
        terminal = replace(seed, status="succeeded", result={"order_id": "ord_1"})
        backend, _reads = _stub_backend([terminal])
        handle = _make_handle(
            backend, seed=seed, result_adapter=TypeAdapter(_OrderResult), via_client=True
        )

        outcome = await handle.poll_result(read_timeout=1)

        assert isinstance(outcome, _OrderResult)
        assert outcome.order_id == "ord_1"

    @pytest.mark.integration
    async def test_poll_result_has_the_same_outcome_on_each_backend(
        self, backend_pair: Backend
    ) -> None:
        """The public polling contract holds through both real backend
        implementations, including the row transition between reads."""
        row = await backend_pair.enqueue(make_enqueue_args(scheduled_at=_START))
        handle = JobHandle(
            backend=backend_pair,
            row=row,
            result_adapter=TypeAdapter(_OrderResult),
            was_existing=False,
        )

        assert await handle.poll_result() == NotFinished(status="pending")

        worker_id = new_uuid()
        if not isinstance(backend_pair, InMemoryBackend):
            async with backend_pair._worker_pool.acquire() as conn:  # pyright: ignore[reportAttributeAccessIssue]  # Why: the real PG backend's pool is the fixture's worker-registration seam.
                await create_worker(conn, backend_pair._schema_name, worker_id)  # pyright: ignore[reportAttributeAccessIssue]  # Why: the row's schema is fixture-owned.

        claimed = await backend_pair.dispatch_batch(
            worker_id=worker_id,
            queues=[row.queue],
            limit=1,
            lock_lease=timedelta(seconds=60),
        )
        assert len(claimed) == 1
        assert await handle.poll_result() == NotFinished(status="running")

        assert await backend_pair.mark_succeeded(
            row.id,
            worker_id,
            {"order_id": "ord-shared"},
            attempt=claimed[0].attempt,
            claim_epoch=claimed[0].claim_epoch,
        )

        assert await handle.poll_result(read_timeout=2.0) == _OrderResult(order_id="ord-shared")
        assert handle.row.status == "succeeded"

    async def test_poll_result_returns_none_for_a_finished_none_returning_actor(self) -> None:
        """``JobHandle[None]`` terminal success is ``None``, unambiguously
        distinct from ``NotFinished``."""
        seed = make_job_row(status="running", job_id=_JOB_ID)
        terminal = replace(seed, status="succeeded")
        backend, _reads = _stub_backend([terminal])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        outcome = await handle.poll_result()

        assert outcome is None

    @pytest.mark.parametrize("status", ["failed", "cancelled", "crashed", "abandoned"])
    async def test_poll_result_raises_job_failed_for_a_non_success_terminal(
        self, status: JobStatus
    ) -> None:
        """Terminal parity with ``wait()``: a non-success outcome raises with the
        row attached, never a plausible empty result."""
        seed = make_job_row(status="running", job_id=_JOB_ID)
        terminal = replace(seed, status=status)
        backend, _reads = _stub_backend([terminal])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        with pytest.raises(JobFailed) as excinfo:
            await handle.poll_result()

        assert excinfo.value.row == terminal

    @pytest.mark.parametrize(
        ("result_expires_at", "reason"),
        [
            (None, "not_stored"),
            (_START - timedelta(seconds=1), "result_ttl_expired"),
        ],
        ids=["not-stored", "expired"],
    )
    async def test_poll_result_raises_result_unavailable_when_no_result_is_stored(
        self, result_expires_at: datetime | None, reason: str
    ) -> None:
        """Missing and expired results keep ``wait()``'s distinct failure reasons,
        and the terminal row remains available on both the exception and handle."""
        seed = make_job_row(status="running", job_id=_JOB_ID)
        terminal = replace(
            seed, status="succeeded", result=None, result_expires_at=result_expires_at
        )
        backend, _reads = _stub_backend([terminal])
        handle = _make_handle(
            backend, seed=seed, result_adapter=TypeAdapter(_OrderResult), via_client=True
        )

        with pytest.raises(ResultUnavailable) as excinfo:
            await handle.poll_result()

        assert excinfo.value.reason == reason
        assert excinfo.value.row == terminal
        assert handle.row == terminal

    async def test_poll_result_raises_validation_error_for_a_mismatched_result(self) -> None:
        """A stored result that does not match ``R`` surfaces the adapter's
        ``ValidationError`` rather than a half-typed value."""
        seed = make_job_row(status="running", job_id=_JOB_ID)
        terminal = replace(seed, status="succeeded", result={"unexpected": "shape"})
        backend, _reads = _stub_backend([terminal])
        handle = _make_handle(
            backend, seed=seed, result_adapter=TypeAdapter(_OrderResult), via_client=False
        )

        with pytest.raises(ValidationError):
            await handle.poll_result()

    async def test_poll_result_updates_archived_from_the_archive_tier(self) -> None:
        """A row the prune moved to ``jobs_archive`` answers with its result and
        advances ``handle.archived``, mirroring ``wait()``'s archive parity."""
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        backend.register_stub(
            "test_actor",
            lambda payload, ctx: {"order_id": "ord_1"},
            payload_type=PassthroughPayload,
        )
        row = await backend.enqueue(make_enqueue_args(scheduled_at=_START))
        handle = JobHandle(
            client=JobsClient(backend),
            row=row,
            result_adapter=TypeAdapter(_OrderResult),
            was_existing=False,
        )
        await backend.run_until_drained()
        clock.advance(timedelta(seconds=1))
        archived = backend.archive_terminal_jobs(
            retention=timedelta(0), archive_retention=timedelta(days=1)
        )
        assert archived.archived == 1
        assert handle.archived is False

        outcome = await handle.poll_result()

        assert outcome == _OrderResult(order_id="ord_1")
        assert handle.archived is True

    async def test_poll_result_raises_key_error_for_a_missing_row(self) -> None:
        """A missing row raises ``KeyError(job_id)`` and keeps the last observed
        row: the handle reports what it saw, not a fabricated empty state."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend, reads = _stub_backend([None])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=True)

        with pytest.raises(KeyError, match=str(_JOB_ID)):
            await handle.poll_result()

        assert reads == [_JOB_ID]
        assert handle.row is seed

    @pytest.mark.parametrize(
        "read_timeout",
        [True, False, "1.0", float("nan"), math.inf, -math.inf, 0, 0.0, -1.0],
    )
    async def test_poll_result_rejects_an_unusable_read_timeout_before_reading(
        self, read_timeout: object
    ) -> None:
        """An invalid budget fails closed with ``ValueError`` and no I/O: the
        caller learns the mistake instead of parking on an accidental bound."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend, reads = _stub_backend([seed])
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        with pytest.raises(ValueError, match="read_timeout"):
            await handle.poll_result(read_timeout=read_timeout)

        assert reads == []

    async def test_poll_result_read_timeout_bounds_a_hung_read(self) -> None:
        """The budget bounds the in-flight read itself: a wedged backend raises
        ``TimeoutError`` instead of holding the caller forever."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend = AsyncMock(spec=Backend)
        wedged = asyncio.Event()

        async def _hang(_job_id: JobId) -> JobRow | None:
            await wedged.wait()
            raise AssertionError("unreachable: the read budget cancels this wait")

        backend.get = _hang
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        async def _assert_read_times_out() -> None:
            with pytest.raises(TimeoutError):
                await handle.poll_result(read_timeout=0.05)

        # The outer safety bound must sit outside pytest.raises: otherwise its
        # TimeoutError would also satisfy the assertion if the inner bound broke.
        async with asyncio.timeout(5.0):
            await _assert_read_times_out()

    async def test_poll_result_preserves_a_driver_raised_timeout(self) -> None:
        """``read_timeout`` layering stays transparent: a driver timeout arrives
        as itself, not reclassified or swallowed."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend = AsyncMock(spec=Backend)

        async def _driver_timeout(_job_id: JobId) -> JobRow | None:
            raise TimeoutError("driver read timed out")

        backend.get = _driver_timeout
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        with pytest.raises(TimeoutError, match="driver read timed out"):
            await handle.poll_result(read_timeout=5.0)

    async def test_poll_result_propagates_a_backend_error(self) -> None:
        """A driver/pool failure reaches the caller intact, cause and message."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend = AsyncMock(spec=Backend)

        async def _boom(_job_id: JobId) -> JobRow | None:
            raise RuntimeError("pool exhausted")

        backend.get = _boom
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=False)

        with pytest.raises(RuntimeError, match="pool exhausted"):
            await handle.poll_result()

    async def test_poll_result_propagates_cancellation(self) -> None:
        """Cancelling the caller stops the read: cancellation is a control
        signal, never converted into an outcome."""
        seed = make_job_row(status="pending", job_id=_JOB_ID)
        backend = AsyncMock(spec=Backend)
        entered = asyncio.Event()

        async def _hang(_job_id: JobId) -> JobRow | None:
            entered.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable: cancellation ends this wait")

        backend.get = _hang
        handle = _make_handle(backend, seed=seed, result_adapter=_RA, via_client=True)

        task = asyncio.create_task(handle.poll_result(read_timeout=30.0))
        await entered.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task


# ── attempts ───────────────────────────────────────────────────────────


class TestAttempts:
    """JobHandle.attempts returns the attempt rows in order."""

    async def test_attempts_returns_attempt_rows(self) -> None:
        backend, client = _make_client()

        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        await backend.run_until_drained()

        attempts = await handle.attempts()
        assert len(attempts) >= 1
        assert attempts[0].job_id == handle.job_id
        # Attempt rows should be ordered by attempt number
        for i, att in enumerate(attempts):
            assert att.attempt == i + 1


# ── progress_stream ────────────────────────────────────────────────────


class TestProgressStream:
    """JobHandle.progress_stream raises NotImplementedError referencing Redis pub/sub bridge."""

    async def test_progress_stream_raises_not_implemented(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        with pytest.raises(NotImplementedError, match="in-memory backend"):
            async for _ in handle.progress_stream():
                pass


# ── cancel ─────────────────────────────────────────────────────────────


class TestCancel:
    """JobHandle.cancel round-trips through JobsClient.cancel and returns
    a CancelResult.
    """

    async def test_cancel_returns_cancel_result(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        result = await handle.cancel(reason="test cancel")

        assert isinstance(result, CancelResult)
        assert result.job_id == handle.job_id
        assert result.cancellation_initiated is True
        assert result.previous_status == "pending"
        assert result.new_status == "cancelled"

    async def test_cancel_with_no_reason(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        result = await handle.cancel()

        assert isinstance(result, CancelResult)
        assert result.cancellation_initiated is True


# ── status ─────────────────────────────────────────────────────────────


class TestStatus:
    """JobHandle.status returns the current (live) status."""

    async def test_status_is_pending_after_enqueue(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        status = await handle.status()
        assert status == "pending"

    async def test_status_changes_after_run(self) -> None:
        backend, client = _make_client()

        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        await backend.run_until_drained()

        status = await handle.status()
        assert status == "succeeded"


# ── wait raises KeyError when job disappears ───────────────────────────


class TestWaitDeletedJob:
    """wait() raises KeyError when the job row is deleted mid-poll,
    consistent with status() which raises KeyError on a None get.
    """

    async def test_wait_raises_key_error_on_deleted_job(self) -> None:
        """If the job row is deleted (prune / out-of-band tooling),
        wait() should raise KeyError(job_id) rather than silently
        looping until timeout.
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        # Simulate out-of-band deletion (prune path)
        del backend._jobs[handle.job_id]  # type: ignore[reportPrivateUsage] # Why: test-only simulation of a deleted row; InMemoryBackend has no public delete method

        with pytest.raises(KeyError, match=str(handle.job_id)):
            await handle.wait(timeout=2.0)


# ── properties ─────────────────────────────────────────────────────────


class TestProperties:
    """JobHandle properties expose the JobRow fields."""

    async def test_job_id_property(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        assert handle.job_id == args.id

    async def test_actor_name_property(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(actor="my_actor", scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        assert handle.actor_name == "my_actor"

    async def test_queue_property(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(queue="priority", scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        assert handle.queue == "priority"


# ── was_existing ────────────────────────────────────────────────────────


class TestWasExisting:
    """was_existing field on JobHandle."""

    async def test_job_handle_default_was_existing_false(self) -> None:
        """Handle constructed without was_existing has was_existing == False."""
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(client=client, row=row, result_adapter=_RA, was_existing=False)

        assert handle.was_existing is False

    async def test_job_handle_was_existing_true_round_trips(self) -> None:
        """Explicit True is preserved."""
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(client=client, row=row, result_adapter=_RA, was_existing=True)

        assert handle.was_existing is True

    async def test_jobs_client_get_returns_was_existing_false(self) -> None:
        """JobsClient.get always returns a handle with was_existing == False."""
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        await backend.enqueue(args)
        handle = await client.get(args.id, result_adapter=_RA)

        assert handle is not None
        assert handle.was_existing is False


# ── Construct with backend only ──────────────────────────────────────


class TestBackendOnlyConstruction:
    """JobHandle(client=None, backend=...) supports wait() and poll_result()
    but not the read-back methods that require the client's coordination.
    """

    async def test_backend_only_stores_backend(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        assert handle._backend is backend

    async def test_backend_only_wait_resolves(self) -> None:
        backend, _client = _make_client()

        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        await backend.run_until_drained()
        await handle.wait(timeout=2.0)

    async def test_backend_only_status_raises_runtime_error(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        with pytest.raises(RuntimeError, match=r"JobHandle\.status\(\) requires a JobsClient"):
            await handle.status()

    async def test_backend_only_refresh_raises_runtime_error(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        with pytest.raises(RuntimeError, match=r"JobHandle\.refresh\(\) requires a JobsClient"):
            await handle.refresh()

    async def test_backend_only_attempts_raises_runtime_error(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        with pytest.raises(RuntimeError, match=r"JobHandle\.attempts\(\) requires a JobsClient"):
            await handle.attempts()

    async def test_backend_only_cancel_raises_runtime_error(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        with pytest.raises(RuntimeError, match=r"JobHandle\.cancel\(\) requires a JobsClient"):
            await handle.cancel()

    async def test_runtime_error_message_contains_guidance(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, backend=backend)

        with pytest.raises(RuntimeError, match=r"ctx\.jobs\.enqueue"):
            await handle.status()


# ── Construct with client only (back-compat) ──────────────────────────


class TestClientOnlyConstruction:
    """JobHandle(client=..., backend=None) fills _backend from
    client.backend - existing behavior preserved.
    """

    async def test_client_only_fills_backend(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(row=row, result_adapter=_RA, was_existing=False, client=client)

        assert handle._backend is backend

    async def test_client_only_wait_works(self) -> None:
        backend, client = _make_client()

        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        await backend.run_until_drained()

        await handle.wait(timeout=2.0)
        row = await handle.refresh()
        assert row.status == "succeeded"


# ── Construct with neither raises ValueError ──────────────────────────


class TestNeitherClientNorBackend:
    """JobHandle(row=..., result_adapter=..., was_existing=...) with no
    client or backend raises ValueError.
    """

    async def test_raises_value_error(self) -> None:
        backend, _client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        with pytest.raises(ValueError, match="at least one of client= or backend="):
            JobHandle(row=row, result_adapter=_RA, was_existing=False)

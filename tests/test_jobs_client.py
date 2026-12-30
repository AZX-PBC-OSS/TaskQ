"""Tests for JobsClient public API (unit tests).

Covers:
- JobsClient.cancel on a pending job and on a terminal job.
- JobsClient.enqueue returns JobHandle whose job_id matches inserted row.
- JobsClient.enqueue with duplicate idempotency_key returns JobHandle
  whose job_id matches the first call.
- JobsClient.list paginates correctly against the in-memory backend.
- JobsClient.get(<unknown_id>) returns None (not raise).
- JobHandle.row is the last row the handle observed: seeded at
  construction, advanced by every successful row fetch through the
  handle (refresh/status/wait), read-only, and free to read.
- JobsClient.get_row returns the raw JobRow for an existing job and
  None for an unknown id (no handle machinery).
- Singleton actor enqueue injects singleton metadata.
- Non-singleton actor enqueue leaves metadata untouched.
- Singleton actor + custom metadata preserves user keys.
- Singleton actor + caller-supplied singleton=False is overridden.
- Non-mutation regression: caller metadata dict is not mutated.
- Schedule CRUD: create_schedule, list_schedules, update_schedule, delete_schedule,
  including typed ActorRef payloads, callable payload factories, and ref filters.
- Schedule by key: get_schedule_by_name / delete_schedule_by_name, including
  actor-ref keys and boundary validation that never reaches the backend.
- JobsClient.redis_configured: the zero-I/O configuration predicate.
- JobsClient.ping_redis(): the bounded broker probe — happy paths, fail-closed
  unconfigured refusal, invalid timeouts, chained timeout, driver-error and
  cancellation propagation, and non-destructive reuse of the client.

Integration tests live in ``test_jobs_client_integration.py``.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Self, cast
from unittest.mock import AsyncMock
from uuid import UUID

import asyncpg
import pytest
import structlog.testing
from pydantic import BaseModel, TypeAdapter, model_validator

from taskq._ids import new_job_id
from taskq.actor import actor
from taskq.backend._protocol import EnqueueArgs, JobFilter, JobRow, JobSortField, ScheduleRecord
from taskq.batch import EnqueueItem
from taskq.batch_policy import AbortBatchAfter
from taskq.client import CancelResult, JobHandle, JobsClient, SubJobEnqueuer
from taskq.client._args import build_enqueue_args
from taskq.constants import MAX_IDEMPOTENCY_KEY_BYTES
from taskq.cron import ScheduleHandle
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
    PartialBatchError,
    PayloadValidationError,
    QueueRetiringError,
    SchemaNotMigratedError,
    SingletonCollisionError,
)
from taskq.testing.clock import FakeClock
from taskq.testing.in_memory import InMemoryBackend
from taskq.testing.jobs import make_enqueue_args, make_job_row
from tests._redis_probe_double import RedisProbeDouble

# ── Helpers ────────────────────────────────────────────────────────────

_START = datetime(2025, 1, 1, tzinfo=UTC)
_RA: TypeAdapter[None] = TypeAdapter(type(None))


def _make_client() -> tuple[InMemoryBackend, JobsClient]:
    backend = InMemoryBackend(clock=FakeClock(_START))
    client = JobsClient(backend)
    return backend, client


async def _enqueue(
    backend: InMemoryBackend, client: JobsClient, args: EnqueueArgs
) -> JobHandle[None]:
    """Enqueue via the backend and return a JobHandle wrapping the result."""
    row = await backend.enqueue(args)
    return JobHandle(client=client, row=row, result_adapter=_RA, was_existing=False)


# ── cancel ────────────────────────────────────────────────────────────


class TestCancel:
    """JobsClient.cancel on pending and terminal jobs."""

    async def test_cancel_pending_job(self) -> None:
        """Cancel a pending job: CancelResult with
        previous_status='pending', new_status='cancelled',
        cancellation_initiated=True.
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        result = await client.cancel(handle.job_id)

        assert isinstance(result, CancelResult)
        assert result.previous_status == "pending"
        assert result.new_status == "cancelled"
        assert result.cancellation_initiated is True
        assert result.job_id == handle.job_id

    async def test_cancel_succeeded_job(self) -> None:
        """Cancel a succeeded (terminal) job: CancelResult with
        cancellation_initiated=False, previous_status='succeeded',
        new_status='succeeded'.
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        await _enqueue(backend, client, args)

        # Run the job to completion
        backend.register_stub(
            "test_actor",
            lambda payload, ctx: {"ok": True},
        )
        await backend.run_until_drained()

        # Now cancel the succeeded job
        row = await backend.get(args.id)
        assert row is not None
        result = await client.cancel(row.id)

        assert isinstance(result, CancelResult)
        assert result.cancellation_initiated is False
        assert result.previous_status == "succeeded"
        assert result.new_status == "succeeded"

    async def test_cancel_unknown_job_raises_key_error(self) -> None:
        """Cancel a non-existent job raises KeyError with the job_id."""
        _backend, client = _make_client()

        missing_id = new_job_id()
        with pytest.raises(KeyError, match=str(missing_id)):
            await client.cancel(missing_id)


# ── enqueue ────────────────────────────────────────────────────────────


class TestEnqueue:
    """JobsClient.enqueue returns JobHandle whose job_id matches
    the inserted row.
    """

    async def test_enqueue_returns_handle(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        assert isinstance(handle, JobHandle)
        assert handle.job_id == args.id
        assert handle.actor_name == "test_actor"
        assert handle.queue == "default"

    async def test_enqueue_row_matches(self) -> None:
        """The JobHandle.job_id matches the row stored in the backend."""
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.id == handle.job_id

    async def test_enqueue_duplicate_idempotency_key_returns_same_job(self) -> None:
        """Enqueue with duplicate idempotency_key returns a JobHandle
        whose job_id matches the first call.
        """
        backend, client = _make_client()

        args1 = make_enqueue_args(idempotency_key="k1", scheduled_at=_START)
        handle1 = await _enqueue(backend, client, args1)

        args2 = make_enqueue_args(idempotency_key="k1", scheduled_at=_START)
        handle2 = await _enqueue(backend, client, args2)

        assert handle2.job_id == handle1.job_id


# ── get ────────────────────────────────────────────────────────────────


class TestGet:
    """JobsClient.get returns None for unknown job_id.

    The returned handle's ``row`` property is the last row the handle
    observed: seeded at construction by ``get``'s fetch, advanced by
    every successful row fetch through the handle, read-only.
    """

    async def test_get_unknown_returns_none(self) -> None:
        _backend, client = _make_client()

        result = await client.get(new_job_id(), result_adapter=_RA)
        assert result is None

    async def test_get_existing_returns_handle(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        found = await client.get(handle.job_id, result_adapter=_RA)
        assert found is not None
        assert found.job_id == handle.job_id

    async def test_get_handle_row_exposes_the_row_get_fetched(self) -> None:
        """``handle.row`` returns the row ``get`` already fetched: content
        (actor, payload, status) matches a fresh backend read of the same
        job, and repeated accesses return the same object (by reference,
        not a copy per read).
        """
        backend, client = _make_client()

        args = make_enqueue_args(payload={"value": 7}, scheduled_at=_START)
        await backend.enqueue(args)

        handle = await client.get(args.id, result_adapter=_RA)
        assert handle is not None

        row = handle.row
        assert row.id == args.id
        assert row.actor == "test_actor"
        assert row.queue == "default"
        assert row.payload == {"value": 7}
        assert row.status == "pending"
        assert handle.row is row

        fresh = await backend.get(args.id)
        assert fresh is not None
        assert handle.row == fresh

    async def test_handle_row_is_seeded_by_construction_by_identity(self) -> None:
        """``handle.row`` is, by identity, the row object the handle was
        constructed with - the read is free (no backend round trip).
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(client=client, row=row, result_adapter=_RA, was_existing=False)

        assert handle.row is row

    async def test_handle_row_is_read_only(self) -> None:
        """``row`` is a property without a setter: assignment raises
        AttributeError instead of silently shadowing the observed row.
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)

        with pytest.raises(AttributeError):
            handle.row = make_job_row()  # pyright: ignore[reportAttributeAccessIssue] - Why: deliberately assigning to the read-only property to verify AttributeError at runtime

    async def test_refresh_advances_row_to_the_fetched_row(self) -> None:
        """``row`` is the last row the handle observed: each refresh()
        fetch advances it. The fetch pattern is unchanged - refresh still
        re-reads the backend and returns the fresh row - but the handle's
        observation now follows, so a long-lived handle's ``row`` can never
        go stale while its owner keeps refreshing.
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        assert handle.row.status == "pending"

        first = await handle.refresh()
        assert handle.row is first
        assert handle.row.status == "pending"

        backend.register_stub("test_actor", lambda payload, ctx: {"ok": True})
        await backend.run_until_drained()

        second = await handle.refresh()
        assert second.status == "succeeded"
        assert handle.row is second
        assert handle.row is not first
        assert handle.row.status == "succeeded"

    async def test_status_advances_row(self) -> None:
        """status() is a row fetch through the handle: it advances ``row``
        to the row it just read (its return value is the status
        projection of that same row).
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        assert handle.row.status == "pending"

        backend.register_stub("test_actor", lambda payload, ctx: {"ok": True})
        await backend.run_until_drained()

        status = await handle.status()
        assert status == "succeeded"
        assert handle.row.status == "succeeded"

    async def test_wait_advances_row_to_the_terminal_row(self) -> None:
        """wait()'s polling loop is a row fetch through the handle: on
        return, ``row`` is the terminal row wait last observed (and the
        one the result was extracted from).
        """
        backend, client = _make_client()

        args = make_enqueue_args(scheduled_at=_START)
        handle = await _enqueue(backend, client, args)
        assert handle.row.status == "pending"

        backend.register_stub("test_actor", lambda payload, ctx: None)
        await backend.run_until_drained()

        await handle.wait()
        assert handle.row.status == "succeeded"


# ── get_row ────────────────────────────────────────────────────────────


class TestGetRow:
    """JobsClient.get_row returns the raw JobRow without handle machinery."""

    async def test_get_row_existing_returns_row(self) -> None:
        backend, client = _make_client()

        args = make_enqueue_args(payload={"value": 3}, scheduled_at=_START)
        await backend.enqueue(args)

        row = await client.get_row(args.id)
        assert row is not None
        assert row.id == args.id
        assert row.actor == "test_actor"
        assert row.payload == {"value": 3}
        assert row.status == "pending"

        fresh = await backend.get(args.id)
        assert fresh is not None
        assert row == fresh

    async def test_get_row_unknown_returns_none(self) -> None:
        _backend, client = _make_client()

        assert await client.get_row(new_job_id()) is None


# ── list ───────────────────────────────────────────────────────────────


class TestList:
    """JobsClient.list paginates correctly."""

    async def test_list_returns_page(self) -> None:
        backend, client = _make_client()

        # Enqueue 3 jobs
        for _ in range(3):
            args = make_enqueue_args(scheduled_at=_START)
            await backend.enqueue(args)

        page = await client.list(JobFilter())
        assert len(page.jobs) == 3
        assert page.next_cursor is None

    async def test_list_with_limit_produces_cursor(self) -> None:
        backend, client = _make_client()

        # Enqueue 5 jobs
        for _ in range(5):
            args = make_enqueue_args(scheduled_at=_START)
            await backend.enqueue(args)

        page = await client.list(JobFilter(limit=3))
        assert len(page.jobs) == 3
        assert page.next_cursor is not None

    async def test_list_cursor_pagination(self) -> None:
        backend, client = _make_client()

        # Enqueue 5 jobs
        for _ in range(5):
            args = make_enqueue_args(scheduled_at=_START)
            await backend.enqueue(args)

        page1 = await client.list(JobFilter(limit=3))
        assert len(page1.jobs) == 3
        assert page1.next_cursor is not None

        page2 = await client.list(JobFilter(limit=3, cursor=page1.next_cursor))
        assert len(page2.jobs) == 2
        assert page2.next_cursor is None

    async def test_list_exact_multiple_last_page_has_no_cursor(self) -> None:
        """A last page that exactly fills the limit is still the last page:
        the client looks one row past the limit, so next_cursor is None and
        a caller paging until the cursor runs out never fetches an empty
        trailing page."""
        backend, client = _make_client()
        for _ in range(4):
            await backend.enqueue(make_enqueue_args(scheduled_at=_START))

        page1 = await client.list(JobFilter(limit=2))
        assert len(page1.jobs) == 2
        assert page1.next_cursor is not None
        page2 = await client.list(JobFilter(limit=2, cursor=page1.next_cursor))
        assert len(page2.jobs) == 2
        assert page2.next_cursor is None

    async def test_list_at_the_page_ceiling_asks_for_exactly_the_ceiling(self) -> None:
        """At MAX_JOB_LIST_LIMIT there is no room to look one row past the
        limit: the backend is asked for exactly the ceiling, and a full page
        carries a cursor (which may lead to one empty page)."""
        from taskq.backend._protocol import MAX_JOB_LIST_LIMIT

        backend, client = _make_client()
        await backend.enqueue(make_enqueue_args(scheduled_at=_START))
        asked: list[int] = []
        original = backend.list_jobs

        async def _recording(filter: JobFilter) -> list[JobRow]:
            asked.append(filter.limit)
            return await original(filter)

        backend.list_jobs = _recording  # type: ignore[method-assign]  # Why: recording seam on the test's own backend instance.
        page = await client.list(JobFilter(limit=MAX_JOB_LIST_LIMIT))
        assert asked == [MAX_JOB_LIST_LIMIT]
        assert len(page.jobs) == 1 and page.next_cursor is None

    async def test_list_rejects_a_limit_above_the_page_ceiling(self) -> None:
        """A page is one round trip that materialises every row it returns;
        the ceiling keeps one call from asking for the whole table by
        accident. The ceiling itself is accepted; cursor reaches the rest.
        JobFilter itself stays unbounded, since cancel_where ignores limit."""
        from taskq.backend._protocol import MAX_JOB_LIST_LIMIT

        _backend, client = _make_client()
        too_big = JobFilter(limit=MAX_JOB_LIST_LIMIT + 1)
        with pytest.raises(ValueError, match=f"limit must be <= {MAX_JOB_LIST_LIMIT}"):
            await client.list(too_big)

    async def test_list_limit_zero_yields_an_empty_page_with_no_cursor(self) -> None:
        backend, client = _make_client()
        await backend.enqueue(make_enqueue_args(scheduled_at=_START))
        page = await client.list(JobFilter(limit=0))
        assert page.jobs == []
        assert page.next_cursor is None

    async def test_list_filters_by_queue(self) -> None:
        backend, client = _make_client()

        await backend.enqueue(make_enqueue_args(queue="alpha", scheduled_at=_START))
        await backend.enqueue(make_enqueue_args(queue="beta", scheduled_at=_START))
        await backend.enqueue(make_enqueue_args(queue="alpha", scheduled_at=_START))

        page = await client.list(JobFilter(queue="alpha"))
        assert len(page.jobs) == 2
        assert all(j.queue == "alpha" for j in page.jobs)

    @pytest.mark.parametrize(
        "order_by",
        [JobSortField.CREATED_AT_DESC, JobSortField.FINISHED_AT_DESC],
    )
    async def test_list_pages_the_whole_set_under_a_non_default_ordering(
        self, order_by: JobSortField
    ) -> None:
        """Every ordering the backend can page, the client must hand back a
        cursor for.  The backend gained that ability when ``id`` was ordered
        *with* the sort column; this client kept its own older guard, so
        ``list()`` withheld the token and a caller could not walk past page
        one no matter what the backend supported.

        Asserted by completeness: paging with a limit smaller than the set
        must reconstruct the unpaged listing exactly, element for element.
        A gap, a duplicate or a reordering all fail this.
        """
        backend, client = _make_client()

        for _ in range(5):
            await backend.enqueue(make_enqueue_args(scheduled_at=_START))
        backend.register_stub("test_actor", lambda payload, ctx: {"ok": True})
        await backend.run_until_drained()

        expected = [j.id for j in (await client.list(JobFilter(limit=50, order_by=order_by))).jobs]
        assert len(expected) == 5, "all five jobs must be visible unpaged"

        walked: list[UUID] = []
        cursor: str | None = None
        for _ in range(5):  # bounded: a broken seam must fail, not spin
            page = await client.list(JobFilter(limit=2, order_by=order_by, cursor=cursor))
            walked.extend(j.id for j in page.jobs)
            cursor = page.next_cursor
            if cursor is None:
                break

        assert cursor is None, "paging did not terminate within the expected page count"
        assert walked == expected

    async def test_list_order_by_scheduled_at_asc_still_returns_cursor(self) -> None:
        """The cursor-suppression fix must not over-suppress: explicit
        SCHEDULED_AT_ASC is the default ordering, so a full page still
        produces a usable cursor that paginates to the end.
        """
        backend, client = _make_client()

        for _ in range(5):
            args = make_enqueue_args(scheduled_at=_START)
            await backend.enqueue(args)

        page1 = await client.list(JobFilter(limit=3, order_by=JobSortField.SCHEDULED_AT_ASC))
        assert len(page1.jobs) == 3
        assert page1.next_cursor is not None

        page2 = await client.list(
            JobFilter(limit=3, order_by=JobSortField.SCHEDULED_AT_ASC, cursor=page1.next_cursor)
        )
        assert len(page2.jobs) == 2
        assert page2.next_cursor is None

        page1_ids = {j.id for j in page1.jobs}
        page2_ids = {j.id for j in page2.jobs}
        assert page1_ids.isdisjoint(page2_ids)


# ── Singleton metadata injection helpers ─────────────────────────────────


class _SingletonPayload(BaseModel):
    value: int = 1


@actor(name="_singleton_actor", singleton=True)
async def _singleton_actor(payload: _SingletonPayload) -> None:
    pass


@actor(name="_non_singleton_actor", singleton=False)
async def _non_singleton_actor(payload: _SingletonPayload) -> None:
    pass


# ── singleton metadata injection ────────────────────────────────────────


class TestSingletonMetadata:
    """metadata.singleton injection for singleton and non-singleton actors."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_singleton_actor_injects_metadata(self) -> None:
        """@actor(singleton=True) enqueue results in metadata containing {"singleton": True}."""
        backend, client = self._make_client()
        payload = _SingletonPayload(value=42)

        handle = await client.enqueue(_singleton_actor, payload)
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.metadata == {"singleton": True}

    async def test_non_singleton_actor_leaves_metadata_untouched(self) -> None:
        """@actor(singleton=False) enqueue results in metadata with no singleton key."""
        backend, client = self._make_client()
        payload = _SingletonPayload(value=42)

        handle = await client.enqueue(_non_singleton_actor, payload)
        row = await backend.get(handle.job_id)
        assert row is not None
        assert "singleton" not in row.metadata

    async def test_non_singleton_actor_preserves_caller_metadata(self) -> None:
        """@actor(singleton=False) with caller metadata preserves it unmodified."""
        backend, client = self._make_client()
        payload = _SingletonPayload(value=42)
        caller_meta: dict[str, object] = {"custom": "data", "user_id": 123}

        handle = await client.enqueue(_non_singleton_actor, payload, metadata=caller_meta)
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.metadata == {"custom": "data", "user_id": 123}
        assert "singleton" not in row.metadata

    async def test_singleton_actor_preserves_custom_keys(self) -> None:
        """Singleton actor + custom metadata preserves user keys and adds singleton."""
        backend, client = self._make_client()
        payload = _SingletonPayload(value=42)
        caller_meta: dict[str, object] = {"custom_key": "value"}

        handle = await client.enqueue(_singleton_actor, payload, metadata=caller_meta)
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.metadata == {"singleton": True, "custom_key": "value"}

    async def test_singleton_actor_overrides_caller_singleton_false(self) -> None:
        """Singleton actor + metadata={"singleton": False} produces {"singleton": True}."""
        backend, client = self._make_client()
        payload = _SingletonPayload(value=42)
        caller_meta: dict[str, object] = {"singleton": False}

        handle = await client.enqueue(_singleton_actor, payload, metadata=caller_meta)
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.metadata == {"singleton": True}

    async def test_caller_dict_not_mutated_after_enqueue(self) -> None:
        """Non-mutation regression: caller metadata dict is not mutated after enqueue."""
        _, client = self._make_client()
        payload = _SingletonPayload(value=42)
        caller_meta: dict[str, object] = {"correlation_id": "abc-123"}

        await client.enqueue(_singleton_actor, payload, metadata=caller_meta)
        assert caller_meta == {"correlation_id": "abc-123"}
        assert "singleton" not in caller_meta


# ── unique_for / unique_states: EnqueueArgs round-trip ──────────────────


def test_enqueue_args_unique_for_unique_states_round_trip() -> None:
    """EnqueueArgs(unique_for=..., unique_states=(...)) round-trips attribute access."""
    args = EnqueueArgs(
        id=new_job_id(),
        actor="test",
        queue="default",
        payload={"value": 1},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        unique_for=timedelta(minutes=15),
        unique_states=("pending", "scheduled"),
    )
    assert args.unique_for == timedelta(minutes=15)
    assert args.unique_states == ("pending", "scheduled")


def test_enqueue_args_unique_for_none_by_default() -> None:
    """EnqueueArgs() omitting unique_for leaves it as None."""
    args = EnqueueArgs(
        id=new_job_id(),
        actor="test",
        queue="default",
        payload={"value": 1},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    assert args.unique_for is None


def test_enqueue_args_unique_states_default() -> None:
    """EnqueueArgs() omitting unique_states gets the shipped default.

    The default covers ``succeeded`` (the state that says the work
    already happened) and excludes the failure states; the explicit
    three-state set is the opt-out.)
    """
    args = EnqueueArgs(
        id=new_job_id(),
        actor="test",
        queue="default",
        payload={"value": 1},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    assert args.unique_states == ("pending", "scheduled", "running", "succeeded")


# ── unique_for / unique_states: JobsClient.enqueue wiring ───────────────


async def test_enqueue_passes_unique_for_and_unique_states_to_enqueue_args() -> None:
    """JobsClient.enqueue passes ref.unique_for and ref.unique_states to EnqueueArgs."""
    backend, client = _make_client()

    @actor(
        name="_unique_actor",
        unique_for=timedelta(minutes=30),
        unique_states=("pending",),
    )
    async def _unique_actor(payload: _SingletonPayload) -> None:
        pass

    captured: list[EnqueueArgs] = []
    original_enqueue = backend.enqueue

    async def capture_enqueue(args: EnqueueArgs):  # type: ignore[no-untyped-def]  # Why: monkeypatch for test capture; type matches Backend.enqueue.
        captured.append(args)
        return await original_enqueue(args)

    object.__setattr__(backend, "enqueue", capture_enqueue)

    payload = _SingletonPayload(value=1)
    await client.enqueue(_unique_actor, payload)

    assert len(captured) == 1
    assert captured[0].unique_for == timedelta(minutes=30)
    assert captured[0].unique_states == ("pending",)


# ── idempotency_key input validation ────────────────────────────────


class TestIdempotencyKeyValidation:
    """idempotency_key rejects empty, whitespace-only, and over-length values."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_empty_string_raises_value_error(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        with pytest.raises(ValueError, match="idempotency_key must not be empty"):
            await client.enqueue(_singleton_actor, payload, idempotency_key="")

    async def test_whitespace_only_raises_value_error(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        with pytest.raises(ValueError, match="idempotency_key must not be whitespace-only"):
            await client.enqueue(_singleton_actor, payload, idempotency_key="   ")

    async def test_tabs_and_newlines_are_whitespace(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        with pytest.raises(ValueError, match="idempotency_key must not be whitespace-only"):
            await client.enqueue(_singleton_actor, payload, idempotency_key="\t")
        with pytest.raises(ValueError, match="idempotency_key must not be whitespace-only"):
            await client.enqueue(_singleton_actor, payload, idempotency_key="\n")

    async def test_over_length_raises_value_error(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        too_long = "x" * (MAX_IDEMPOTENCY_KEY_BYTES + 1)
        with pytest.raises(
            ValueError,
            match=(
                f"idempotency_key must be at most {MAX_IDEMPOTENCY_KEY_BYTES} UTF-8 bytes "
                r"\(TASKQ_IDEMPOTENCY_KEY_MAX_BYTES\), got "
                f"{MAX_IDEMPOTENCY_KEY_BYTES + 1}"
            ),
        ):
            await client.enqueue(_singleton_actor, payload, idempotency_key=too_long)

    async def test_none_is_accepted(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        handle = await client.enqueue(_singleton_actor, payload, idempotency_key=None)
        assert handle.job_id is not None

    async def test_boundary_length_is_accepted(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        key = "x" * 256
        handle = await client.enqueue(_singleton_actor, payload, idempotency_key=key)
        assert handle.job_id is not None

    async def test_valid_key_is_accepted(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        handle = await client.enqueue(_singleton_actor, payload, idempotency_key="webhook:123")
        assert handle.job_id is not None

    async def test_validation_runs_before_backend_call(self) -> None:
        backend, client = self._make_client()
        reached: list[bool] = [False]

        async def raise_immediately(_args: EnqueueArgs):
            reached[0] = True
            raise RuntimeError("backend should not be reached")

        object.__setattr__(backend, "enqueue", raise_immediately)

        payload = _SingletonPayload(value=1)
        with pytest.raises(ValueError, match="idempotency_key must not be empty"):
            await client.enqueue(_singleton_actor, payload, idempotency_key="")
        assert not reached[0], "backend was reached before validation fired"


# ── idempotency_scope input validation ──────────────────────────────


class TestIdempotencyScopeValidation:
    """idempotency_scope rejects over-length values; unlike idempotency_key,
    empty string is a valid, meaningful value (the default/global scope),
    not rejected."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_over_length_raises_value_error(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        too_long = "x" * (MAX_IDEMPOTENCY_KEY_BYTES + 1)
        with pytest.raises(
            ValueError,
            match=(
                f"idempotency_scope must be at most {MAX_IDEMPOTENCY_KEY_BYTES} UTF-8 bytes "
                r"\(TASKQ_IDEMPOTENCY_KEY_MAX_BYTES\)"
            ),
        ):
            await client.enqueue(
                _singleton_actor,
                payload,
                idempotency_key="k",
                idempotency_scope=too_long,
            )

    async def test_boundary_length_is_accepted(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        scope = "x" * 256
        handle = await client.enqueue(
            _singleton_actor, payload, idempotency_key="k", idempotency_scope=scope
        )
        assert handle.job_id is not None

    async def test_empty_string_is_accepted_as_default_scope(self) -> None:
        """Unlike idempotency_key, an empty idempotency_scope is valid --
        it is equivalent to the default (None) global scope, not an error."""
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        handle = await client.enqueue(
            _singleton_actor, payload, idempotency_key="k", idempotency_scope=""
        )
        assert handle.job_id is not None

    async def test_none_is_accepted(self) -> None:
        _, client = self._make_client()
        payload = _SingletonPayload(value=1)
        handle = await client.enqueue(
            _singleton_actor, payload, idempotency_key="k", idempotency_scope=None
        )
        assert handle.job_id is not None

    async def test_validation_runs_before_backend_call(self) -> None:
        backend, client = self._make_client()
        reached: list[bool] = [False]

        async def raise_immediately(_args: EnqueueArgs):
            reached[0] = True
            raise RuntimeError("backend should not be reached")

        object.__setattr__(backend, "enqueue", raise_immediately)

        payload = _SingletonPayload(value=1)
        with pytest.raises(ValueError, match="idempotency_scope must be at most"):
            await client.enqueue(
                _singleton_actor,
                payload,
                idempotency_key="k",
                idempotency_scope="x" * (MAX_IDEMPOTENCY_KEY_BYTES + 1),
            )
        assert not reached[0], "backend was reached before validation fired"


# ── idempotency scope/key pairing ────────────────────────────────────


class TestIdempotencyScopeRequiresKey:
    """A non-empty ``idempotency_scope`` with ``idempotency_key=None`` is
    refused: the composite partial unique index only fires when a key is
    present, so that pair silently disables idempotency while looking
    armed. ``None`` and ``""`` scopes stay valid as the global/default
    scope, with or without a key."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_scope_without_key_is_refused_before_backend_write(self) -> None:
        backend, client = self._make_client()

        with pytest.raises(ValueError, match=r"idempotency_scope.*idempotency_key"):
            await client.enqueue(
                _singleton_actor,
                _SingletonPayload(value=1),
                idempotency_scope="run-1",
            )

        assert len(backend._jobs) == 0  # pyright: ignore[reportPrivateUsage]  # Why: the refusal is the client boundary's, observable as zero rows.

    @pytest.mark.parametrize("scope", ["   ", "\t", "run-1"])
    async def test_non_empty_scope_is_refused_without_a_key(self, scope: str) -> None:
        """Any non-empty scope string arms the same silent-no-op trap and is
        refused identically, whitespace-only values included."""
        _, client = self._make_client()
        with pytest.raises(ValueError, match=r"idempotency_scope.*idempotency_key"):
            await client.enqueue(
                _singleton_actor, _SingletonPayload(value=1), idempotency_scope=scope
            )

    @pytest.mark.parametrize("scope", [None, ""])
    async def test_default_scope_without_a_key_is_still_accepted(self, scope: str | None) -> None:
        _, client = self._make_client()
        handle = await client.enqueue(
            _singleton_actor, _SingletonPayload(value=1), idempotency_scope=scope
        )
        assert handle.job_id is not None

    async def test_scope_with_a_key_is_still_accepted(self) -> None:
        _, client = self._make_client()
        handle = await client.enqueue(
            _singleton_actor,
            _SingletonPayload(value=1),
            idempotency_key="k",
            idempotency_scope="run-1",
        )
        assert handle.job_id is not None


# ── was_existing in JobsClient.enqueue ─────────────────────────────────


class _DedupPayload(BaseModel):
    value: int = 1


@actor(name="_fresh_actor")
async def _fresh_actor(payload: _DedupPayload) -> None:
    pass


@actor(
    name="_unique_for_dedup_actor",
    unique_for=timedelta(minutes=15),
    unique_states=("pending",),
)
async def _unique_for_dedup_actor(payload: _DedupPayload) -> None:
    pass


class TestEnqueueWasExisting:
    """was_existing detection in JobsClient.enqueue."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        clock = FakeClock(_START)
        backend = InMemoryBackend(clock=clock)
        client = JobsClient(backend)
        return backend, client

    async def test_enqueue_fresh_insert_was_existing_false(self) -> None:
        """Vanilla enqueue (no idempotency_key, no unique_for) returns was_existing == False."""
        backend, client = self._make_client()

        handle = await client.enqueue(_fresh_actor, _DedupPayload(value=42))

        assert handle.was_existing is False
        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.id == handle.job_id

    async def test_enqueue_idempotency_dedup_was_existing_true(self) -> None:
        """Second enqueue with same idempotency_key returns was_existing == True."""
        _backend, client = self._make_client()

        handle1 = await client.enqueue(
            _fresh_actor, _DedupPayload(value=42), idempotency_key="dedup-key-1"
        )
        handle2 = await client.enqueue(
            _fresh_actor, _DedupPayload(value=99), idempotency_key="dedup-key-1"
        )

        assert handle1.was_existing is False
        assert handle2.was_existing is True
        assert handle2.job_id == handle1.job_id

    async def test_enqueue_unique_for_dedup_was_existing_true(self) -> None:
        """Second enqueue within the unique_for window returns was_existing == True."""
        backend, client = self._make_client()
        clock = backend._clock  # type: ignore[reportPrivateUsage]  # Why: test-only access to FakeClock for time control

        identity = "account:42"
        handle1 = await client.enqueue(
            _unique_for_dedup_actor,
            _DedupPayload(value=1),
            identity_key=identity,
        )
        # Same identity, within the unique_for window
        clock.advance(timedelta(minutes=5))  # type: ignore[reportAttributeAccessIssue]  # Why: FakeClock.advance is not on the Clock Protocol; test-only cast through _clock attr
        handle2 = await client.enqueue(
            _unique_for_dedup_actor,
            _DedupPayload(value=2),
            identity_key=identity,
        )

        assert handle1.was_existing is False
        assert handle2.was_existing is True
        assert handle2.job_id == handle1.job_id


# ── durable queue overrides ─────────────────────────────────────────────


class TestEnqueueDurableQueueOverrides:
    """Scalar enqueue stamps queue_override only for durable explicit queues."""

    async def test_explicit_queue_is_pinned_by_default(self) -> None:
        backend, client = _make_client()

        handle = await client.enqueue(_fresh_actor, _DedupPayload(), queue="gpu")

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.queue == "gpu"
        assert row.queue_override == "gpu"
        assert handle.queue == "gpu"

    async def test_explicit_queue_with_durable_false_stays_first_placement_only(self) -> None:
        backend, client = _make_client()

        handle = await client.enqueue(_fresh_actor, _DedupPayload(), queue="gpu", durable=False)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.queue == "gpu"
        assert row.queue_override is None

    @pytest.mark.parametrize("durable", [True, False], ids=["default-durable", "explicit-false"])
    async def test_omitted_queue_never_pins_regardless_of_durable(self, durable: bool) -> None:
        backend, client = _make_client()

        handle = await client.enqueue(_fresh_actor, _DedupPayload(), durable=durable)

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.queue == _fresh_actor.queue
        assert row.queue_override is None

    @pytest.mark.parametrize("durable", [True, False], ids=["durable", "first-placement-only"])
    async def test_retiring_target_refused_via_client(self, durable: bool) -> None:
        backend, client = _make_client()
        await backend.set_queue_retiring("retiring", True)

        with pytest.raises(QueueRetiringError) as exc_info:
            await client.enqueue(_fresh_actor, _DedupPayload(), queue="retiring", durable=durable)

        assert exc_info.value.queue == "retiring"
        assert await backend.list_jobs(JobFilter(actor=_fresh_actor.name)) == []


# ── singleton + unique_for composition ──────────────────────────────────


class _SingletonDedupPayload(BaseModel):
    value: int = 1


@actor(
    name="_singleton_dedup_actor",
    singleton=True,
    unique_for=timedelta(minutes=15),
    unique_states=("pending",),
)
async def _singleton_dedup_actor(payload: _SingletonDedupPayload) -> None:
    pass


@actor(
    name="_nodup_no_identity_actor",
    unique_for=timedelta(minutes=15),
    unique_states=("pending",),
)
async def _nodup_no_identity_actor(payload: _SingletonDedupPayload) -> None:
    pass


async def test_singleton_plus_unique_for_unique_for_fires_first() -> None:
    """Actor with singleton=True and unique_for; second enqueue within
    window returns was_existing=True via unique_for; no SingletonCollisionError."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)

    identity = "account:42"
    handle1 = await client.enqueue(
        _singleton_dedup_actor,
        _SingletonDedupPayload(value=1),
        identity_key=identity,
    )
    assert handle1.was_existing is False

    handle2 = await client.enqueue(
        _singleton_dedup_actor,
        _SingletonDedupPayload(value=2),
        identity_key=identity,
    )

    assert handle2.was_existing is True
    assert handle2.job_id == handle1.job_id


# ── unique_for with no identity → no dedup ──────────────────────────────


async def test_unique_for_no_identity_no_dedup_fresh_jobs() -> None:
    """Actor with unique_for but no identity_key passed at enqueue;
    no dedup occurs; fresh job created on every call."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)

    handle1 = await client.enqueue(
        _nodup_no_identity_actor,
        _SingletonDedupPayload(value=1),
    )
    handle2 = await client.enqueue(
        _nodup_no_identity_actor,
        _SingletonDedupPayload(value=2),
    )

    assert handle1.was_existing is False
    assert handle2.was_existing is False
    assert handle1.job_id != handle2.job_id


# ── constraint-name disambiguation (Layer 2, the jobs_singleton_uniq twin) ──


async def test_singleton_constraint_disambiguation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Constraint-name disambiguation - a singleton actor's preflight
    is monkey-patched to None; the Layer 2 insert-time re-check (the
    jobs_singleton_uniq twin) refuses the second INSERT with
    SingletonCollisionError carrying blocking_job_id=None and
    retry_after=None, the exact outcome shape a PG deployment sees when
    the constraint's UniqueViolationError is converted
    (detection_path="unique_violation_catch") - not a dedup return.
    Two concurrent enqueues race the same singleton key: exactly one
    wins, exactly one row is stored."""
    clock = FakeClock(_START)
    backend = InMemoryBackend(clock=clock)
    client = JobsClient(backend)

    actor_name = "_singleton_layer2_actor"

    @actor(name=actor_name, singleton=True)
    async def _singleton_layer2_actor(payload: _SingletonPayload) -> None:
        pass

    # Neutralize Layer 1 (the preflight) per instance, the mirror of the
    # PG integration test rewriting _sql.singleton_preflight to a
    # WHERE false query: the preflight can no longer see a blocker, so
    # any refusal must come from Layer 2, the insert-time constraint twin.
    monkeypatch.setattr(backend, "_singleton_preflight_row", lambda args: None)

    async def _enqueue() -> str:
        try:
            await client.enqueue(_singleton_layer2_actor, _SingletonPayload(value=1))
            return "enqueued"
        except SingletonCollisionError as exc:
            assert exc.blocking_job_id is None
            assert exc.retry_after is None
            assert exc.actor == actor_name
            return "refused"

    results = await asyncio.gather(_enqueue(), _enqueue())
    assert results.count("enqueued") == 1
    assert results.count("refused") == 1

    live = [
        row
        for row in backend._jobs.values()  # type: ignore[reportPrivateUsage] # Why: the assertion is the stored state itself
        if row.actor == actor_name
    ]
    assert len(live) == 1


# ── max_pending: EnqueueArgs round-trip ─────────────────────────────────


def test_enqueue_args_max_pending_explicit_value() -> None:
    """EnqueueArgs(max_pending=5) round-trips attribute access."""
    args = EnqueueArgs(
        id=new_job_id(),
        actor="test",
        queue="default",
        payload={"value": 1},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
        max_pending=5,
    )
    assert args.max_pending == 5


def test_enqueue_args_max_pending_none_by_default() -> None:
    """EnqueueArgs() omitting max_pending leaves it as None."""
    args = EnqueueArgs(
        id=new_job_id(),
        actor="test",
        queue="default",
        payload={"value": 1},
        max_attempts=3,
        retry_kind="transient",
        scheduled_at=_START,
    )
    assert args.max_pending is None


# ── max_pending: JobsClient.enqueue wiring ──────────────────────────────


async def test_enqueue_passes_max_pending_to_enqueue_args() -> None:
    """JobsClient.enqueue passes ref.max_pending to EnqueueArgs."""
    backend, client = _make_client()

    @actor(
        name="_max_pending_actor_5",
        max_pending=5,
    )
    async def _max_pending_actor_5(payload: _SingletonPayload) -> None:
        pass

    captured: list[EnqueueArgs] = []
    original_enqueue = backend.enqueue

    async def capture_enqueue(args: EnqueueArgs):  # type: ignore[no-untyped-def]  # Why: monkeypatch for test capture; type matches Backend.enqueue.
        captured.append(args)
        return await original_enqueue(args)

    object.__setattr__(backend, "enqueue", capture_enqueue)

    payload = _SingletonPayload(value=1)
    await client.enqueue(_max_pending_actor_5, payload)

    assert len(captured) == 1
    assert captured[0].max_pending == 5


async def test_enqueue_passes_max_pending_none_when_unset() -> None:
    """JobsClient.enqueue with actor having no max_pending defaults EnqueueArgs.max_pending to None."""
    backend, client = _make_client()

    @actor(name="_max_pending_default_actor")
    async def _max_pending_default_actor(payload: _SingletonPayload) -> None:
        pass

    captured: list[EnqueueArgs] = []
    original_enqueue = backend.enqueue

    async def capture_enqueue(args: EnqueueArgs):  # type: ignore[no-untyped-def]  # Why: monkeypatch for test capture; type matches Backend.enqueue.
        captured.append(args)
        return await original_enqueue(args)

    object.__setattr__(backend, "enqueue", capture_enqueue)

    payload = _SingletonPayload(value=1)
    await client.enqueue(_max_pending_default_actor, payload)

    assert len(captured) == 1
    assert captured[0].max_pending is None


# ── regression: JobsClient.enqueue handle wait works ──────────


class TestEnqueueHandleWaitRegression:
    """Regression guard for the JobHandle constructor signature change
    JobsClient.enqueue must still return a handle whose
    wait() works after the client/backend decoupling.
    """

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_enqueue_handle_wait_works(self) -> None:
        """JobsClient.enqueue → handle.wait() returns after the job
        completes (regression guard for constructor signature change).
        """
        backend, client = self._make_client()

        backend.register_stub(
            "test_actor",
            lambda payload, ctx: None,
        )

        args = make_enqueue_args(scheduled_at=_START)
        row = await backend.enqueue(args)
        handle = JobHandle(client=client, row=row, result_adapter=_RA, was_existing=False)

        await backend.run_until_drained()
        await handle.wait(timeout=2.0)

        refreshed = await handle.refresh()
        assert refreshed.status == "succeeded"


# ── build_enqueue_args extraction regression ──────────────────────────


class TestBuildEnqueueArgs:
    """Regression guard: build_enqueue_args produces EnqueueArgs matching
    the structure that JobsClient.enqueue would have built inline.
    """

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend, clock=backend._clock)  # type: ignore[reportPrivateUsage]  # Why: test-only access to FakeClock for deterministic comparison
        return backend, client

    async def test_args_match_enqueue_output(self) -> None:
        """build_enqueue_args produces EnqueueArgs whose fields match what
        JobsClient.enqueue would have produced inline.
        """
        _, client = self._make_client()

        args = build_enqueue_args(
            _fresh_actor,
            _DedupPayload(value=42),
        )

        handle = await client.enqueue(_fresh_actor, _DedupPayload(value=42))

        assert args.actor == handle.actor_name
        assert args.queue == handle.queue
        assert args.max_attempts == _fresh_actor.retry.max_attempts
        assert args.retry_kind == _fresh_actor.retry.kind
        assert args.priority == 0
        assert args.max_pending is None
        assert args.identity_key is None
        assert args.idempotency_key is None
        assert args.unique_for is None
        assert args.unique_states == _fresh_actor.unique_states
        assert args.metadata == {}

    async def test_singleton_actor_args(self) -> None:
        """build_enqueue_args for a singleton actor injects metadata."""

        args = build_enqueue_args(
            _singleton_actor,
            _SingletonPayload(value=1),
        )

        assert args.metadata == {"singleton": True}

    async def test_idempotency_key_validation_in_helper(self) -> None:
        """build_enqueue_args raises ValueError on invalid idempotency_key."""

        with pytest.raises(ValueError, match="idempotency_key must not be empty"):
            build_enqueue_args(
                _fresh_actor,
                _DedupPayload(value=1),
                idempotency_key="",
            )

    async def test_unique_for_from_ref(self) -> None:
        """build_enqueue_args uses ref.unique_for when not overridden."""

        args = build_enqueue_args(
            _unique_for_dedup_actor,
            _DedupPayload(value=1),
        )

        assert args.unique_for == timedelta(minutes=15)
        assert args.unique_states == ("pending",)

    async def test_max_pending_from_ref(self) -> None:
        """build_enqueue_args uses ref.max_pending when not overridden."""

        @actor(name="_bargs_max_pending", max_pending=5)
        async def _bargs_max_pending(payload: _SingletonPayload) -> None:
            pass

        args = build_enqueue_args(
            _bargs_max_pending,
            _SingletonPayload(value=1),
        )

        assert args.max_pending == 5

    async def test_start_to_close_per_call_wins_over_actor_default(self) -> None:
        """build_enqueue_args resolves per-call start_to_close over the
        actor's declared default when both are given."""

        @actor(name="_bargs_stc_both", start_to_close=timedelta(minutes=1))
        async def _bargs_stc_both(payload: _SingletonPayload) -> None:
            pass

        args = build_enqueue_args(
            _bargs_stc_both,
            _SingletonPayload(value=1),
            start_to_close=timedelta(seconds=30),
        )

        assert args.start_to_close == timedelta(seconds=30)

    async def test_start_to_close_falls_back_to_actor_default(self) -> None:
        """build_enqueue_args uses ref.start_to_close when the per-call
        override is None."""

        @actor(name="_bargs_stc_actor_default", start_to_close=timedelta(minutes=2))
        async def _bargs_stc_actor_default(payload: _SingletonPayload) -> None:
            pass

        args = build_enqueue_args(
            _bargs_stc_actor_default,
            _SingletonPayload(value=1),
        )

        assert args.start_to_close == timedelta(minutes=2)

    async def test_start_to_close_none_when_unset_everywhere(self) -> None:
        """build_enqueue_args yields start_to_close=None when neither the
        per-call override nor the actor default is set."""

        args = build_enqueue_args(
            _fresh_actor,
            _DedupPayload(value=1),
        )

        assert args.start_to_close is None


# ── Batch streaming log events ─────────────────────────────────────────


@actor(name="_streaming_log_actor")
async def _streaming_log_actor(payload: _DedupPayload) -> None:
    pass


class TestBatchStreamingEventName:
    """The streaming-completion log event uses the repo-standard
    kebab-case name (``batch-streaming-enqueued``), matching
    ``batch-enqueued`` and ``batch-fast-enqueued`` - the snake_case
    spelling never shipped on main, so no consumer can be depending on
    it.
    """

    async def test_kebab_case_event_emitted_snake_case_absent(self) -> None:
        _backend, client = _make_client()

        items = [
            EnqueueItem(actor_ref=_streaming_log_actor, payload=_DedupPayload()) for _ in range(2)
        ]

        with structlog.testing.capture_logs() as logs:
            handle = await client.enqueue_batch_streaming(items)

        assert handle.size == 2
        events = {entry["event"] for entry in logs}
        assert "batch_streaming_enqueued" not in events, (
            "the snake_case event name must never be emitted"
        )
        entry = next(e for e in logs if e["event"] == "batch-streaming-enqueued")
        assert entry["kind"] == "batch-streaming-enqueued"
        assert entry["size"] == 2
        assert entry["batch_id"] == str(handle.batch_id)


# ── Schedule crud ──────────────────────────────────────────────────────


class _ScheduledAmount(BaseModel):
    amount: Decimal


@actor(name="_schedule_payload_actor")
async def _schedule_payload_actor(payload: _ScheduledAmount) -> None:
    pass


class _OtherScheduledAmount(BaseModel):
    other: str = ""


class _NeverValidatedScheduledPayload(BaseModel):
    value: int = 0

    @model_validator(mode="after")
    def _refuse_validation(self) -> Self:
        raise ValueError("a payload-less schedule must not validate the actor's model")


@actor(name="_never_validated_schedule_actor")
async def _never_validated_schedule_actor(payload: _NeverValidatedScheduledPayload) -> None:
    pass


def _scheduled_amount_factory() -> _ScheduledAmount:
    return _ScheduledAmount(amount=Decimal("9"))


async def _async_scheduled_amount_factory() -> _ScheduledAmount:
    return _ScheduledAmount(amount=Decimal("10"))


class _ScheduledAmountFactoryOwner:
    def build(self) -> _ScheduledAmount:
        return _ScheduledAmount(amount=Decimal("11"))


class TestCreateSchedule:
    """JobsClient.create_schedule validation and creation."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_invalid_cron_expr_raises_value_error(self) -> None:
        """create_schedule with invalid cron_expr raises ValueError
        before any DB call.
        """
        backend, client = self._make_client()
        reached: list[bool] = [False]

        async def fail_create(_args: object) -> None:
            reached[0] = True
            raise RuntimeError("backend should not be reached")

        object.__setattr__(backend, "create_schedule", fail_create)

        with pytest.raises(ValueError, match="Invalid cron expression"):
            await client.create_schedule("my_actor", "not-valid-cron")
        assert not reached[0], "backend was reached before validation fired"

    async def test_both_payload_factory_and_static_payload_raises(self) -> None:
        """create_schedule with both payload_factory and static_payload
        raises ValueError before any DB call.
        """
        backend, client = self._make_client()
        reached: list[bool] = [False]

        async def fail_create(_args: object) -> None:
            reached[0] = True
            raise RuntimeError("backend should not be reached")

        object.__setattr__(backend, "create_schedule", fail_create)

        with pytest.raises(ValueError, match="mutually exclusive"):
            await client.create_schedule(
                "my_actor",
                "0 * * * *",
                payload_factory="mymod.fn",
                static_payload={"key": "val"},
            )
        assert not reached[0], "backend was reached before validation fired"

    async def test_create_returns_schedule_handle(self) -> None:
        """create_schedule returns a ScheduleHandle with correct fields."""
        _backend, client = self._make_client()

        handle = await client.create_schedule(
            "ticker",
            "*/5 * * * *",
            timezone="UTC",
            name="ticker-schedule",
        )

        assert isinstance(handle, ScheduleHandle)
        assert handle.actor == "ticker"
        assert handle.cron_expr == "*/5 * * * *"
        assert handle.timezone == "UTC"
        assert handle.enabled is True
        assert isinstance(handle.schedule_id, UUID)
        assert handle.next_fire_at > _START

    async def test_create_with_actor_ref_extracts_name(self) -> None:
        """create_schedule with an ActorRef extracts the actor name."""
        _backend, client = self._make_client()

        handle = await client.create_schedule(
            _fresh_actor,
            "*/5 * * * *",
        )

        assert handle.actor == "_fresh_actor"

    async def test_create_with_static_payload_stores_in_metadata(self) -> None:
        """create_schedule with static_payload stores it in metadata."""
        _backend, client = self._make_client()

        _handle = await client.create_schedule(
            "my_actor",
            "0 * * * *",
            static_payload={"key": "val"},
        )

        record = await client.list_schedules(actor="my_actor")
        assert len(record) == 1
        assert record[0].metadata.get("static_payload") == {"key": "val"}

    async def test_create_with_name_stores_in_name_column(self) -> None:
        """create_schedule with name stores it in the schedule's name column."""
        _backend, client = self._make_client()

        _handle = await client.create_schedule(
            "my_actor",
            "0 * * * *",
            name="my-schedule",
        )

        record = await client.list_schedules(actor="my_actor")
        assert len(record) == 1
        assert record[0].name == "my-schedule"

    async def test_create_with_identity_key_stores_on_schedule(self) -> None:
        """create_schedule with identity_key stores it on the schedule so
        cron-fired jobs dedup against on-demand jobs for that business key."""
        from taskq.backend._protocol import IdentityKey

        _backend, client = self._make_client()

        handle = await client.create_schedule(
            "entity_sync",
            "0 * * * *",
            name="prop-123",
            identity_key=IdentityKey("sync:entity:123"),
        )

        assert handle.identity_key == IdentityKey("sync:entity:123")
        record = await client.list_schedules(actor="entity_sync")
        assert len(record) == 1
        assert record[0].identity_key == "sync:entity:123"
        assert record[0].name == "prop-123"

    async def test_create_same_actor_different_names_succeeds(self) -> None:
        """Per-property cron: the same actor may have multiple schedules
        distinguished by name under UNIQUE(actor, name)."""
        _backend, client = self._make_client()

        await client.create_schedule("entity_sync", "0 * * * *", name="prop-123")
        await client.create_schedule("entity_sync", "0 * * * *", name="prop-456")

        records = await client.list_schedules(actor="entity_sync")
        names = sorted(r.name for r in records)
        assert names == ["prop-123", "prop-456"]

    async def test_create_same_actor_same_name_raises(self) -> None:
        """Duplicate (actor, name) is rejected by the backend uniqueness gate."""
        _backend, client = self._make_client()

        await client.create_schedule("entity_sync", "0 * * * *", name="prop-123")
        with pytest.raises(ValueError, match="already exists"):
            await client.create_schedule("entity_sync", "0 * * * *", name="prop-123")

    async def test_create_same_actor_empty_name_backward_compat_raises(self) -> None:
        """A second schedule for the same actor with the default empty name
        is rejected - preserves the pre-migration actor-only uniqueness."""
        _backend, client = self._make_client()

        await client.create_schedule("solo_actor", "0 * * * *")
        with pytest.raises(ValueError, match="already exists"):
            await client.create_schedule("solo_actor", "0 * * * *")

    async def test_create_compute_next_fire_at(self) -> None:
        """create_schedule computes next_fire_at from cron_expr and timezone."""
        _backend, client = self._make_client()

        handle = await client.create_schedule(
            "my_actor",
            "0 3 * * *",
            timezone="UTC",
        )

        assert handle.next_fire_at.hour == 3
        assert handle.next_fire_at.minute == 0

    async def test_create_with_actor_ref_stores_model_payload_in_json_mode(self) -> None:
        """A typed actor's payload is stored JSON-safe, as enqueue stores a job payload."""
        _backend, client = self._make_client()

        await client.create_schedule(
            _schedule_payload_actor,
            "0 * * * *",
            static_payload=_ScheduledAmount(amount=Decimal("1.50")),
        )

        records = await client.list_schedules(actor=_schedule_payload_actor)
        assert records[0].actor == "_schedule_payload_actor"
        assert records[0].metadata["static_payload"] == {"amount": "1.50"}

    async def test_create_with_string_actor_stores_model_payload_in_json_mode(self) -> None:
        """The legacy string actor accepts a model payload and gets the same JSON form."""
        _backend, client = self._make_client()

        await client.create_schedule(
            "_schedule_payload_actor",
            "0 * * * *",
            static_payload=_ScheduledAmount(amount=Decimal("1.50")),
        )

        records = await client.list_schedules(actor="_schedule_payload_actor")
        assert records[0].metadata["static_payload"] == {"amount": "1.50"}

    async def test_create_with_actor_ref_rejects_another_actors_payload(self) -> None:
        """A payload model the actor does not declare fails before the backend is touched."""
        backend, client = self._make_client()
        reached: list[bool] = [False]

        async def fail_create(_args: object) -> None:
            reached[0] = True
            raise RuntimeError("backend should not be reached")

        object.__setattr__(backend, "create_schedule", fail_create)

        with pytest.raises(PayloadValidationError, match="_schedule_payload_actor"):
            await client.create_schedule(
                _schedule_payload_actor,
                "0 * * * *",
                static_payload=_OtherScheduledAmount(),  # pyright: ignore[reportCallIssue]  # Why: the test's point is the static mismatch the overload rejects and the runtime validation catches.
            )
        assert not reached[0], "backend was reached before payload validation fired"

    async def test_create_with_actor_ref_name_matches_the_string_door(self) -> None:
        """Passing the ref and passing its name store the same actor name."""
        _backend, client = self._make_client()

        by_ref = await client.create_schedule(_schedule_payload_actor, "0 * * * *", name="by-ref")
        by_name = await client.create_schedule(
            "_schedule_payload_actor", "0 * * * *", name="by-name"
        )

        assert by_ref.actor == by_name.actor == "_schedule_payload_actor"

    async def test_create_with_module_level_factory_stores_the_dotted_path(self) -> None:
        """A callable factory is stored as the importable path the worker resolves."""
        _backend, client = self._make_client()

        await client.create_schedule(
            _schedule_payload_actor,
            "0 * * * *",
            payload_factory=_scheduled_amount_factory,
        )

        records = await client.list_schedules(actor=_schedule_payload_actor)
        assert records[0].payload_factory == f"{__name__}._scheduled_amount_factory"
        assert "static_payload" not in records[0].metadata

    async def test_create_with_async_module_level_factory_stores_the_dotted_path(self) -> None:
        """An async factory keeps its coroutine nature: only the path is stored."""
        _backend, client = self._make_client()

        await client.create_schedule(
            _schedule_payload_actor,
            "0 * * * *",
            payload_factory=_async_scheduled_amount_factory,
        )

        records = await client.list_schedules(actor=_schedule_payload_actor)
        assert records[0].payload_factory == f"{__name__}._async_scheduled_amount_factory"

    async def test_create_rejects_a_factory_the_worker_cannot_import(self) -> None:
        """A lambda would store a path that fails to import at fire time."""
        _backend, client = self._make_client()

        with pytest.raises(ValueError, match="lambda"):
            await client.create_schedule(
                _schedule_payload_actor,
                "0 * * * *",
                payload_factory=lambda: _ScheduledAmount(amount=Decimal("1")),
            )

    async def test_create_keeps_a_legacy_actor_ref_dict_payload(self) -> None:
        """A legacy dict is validated as the model, which drops keys the model ignores."""
        _backend, client = self._make_client()

        await client.create_schedule(
            _schedule_payload_actor,
            "0 * * * *",
            static_payload={"amount": "4.25", "ignored": "not stored"},
        )

        records = await client.list_schedules(actor=_schedule_payload_actor)
        assert records[0].metadata["static_payload"] == {"amount": "4.25"}

    async def test_payload_less_create_and_converge_never_validate_the_model(self) -> None:
        """Omitting both payload sources must not execute the actor's model validators."""
        _backend, client = self._make_client()

        created = await client.create_schedule(
            _never_validated_schedule_actor,
            "0 * * * *",
            name="create",
        )
        converged = await client.converge_schedule(
            _never_validated_schedule_actor,
            "0 * * * *",
            name="converge",
        )

        assert created.actor == "_never_validated_schedule_actor"
        assert converged.schedule.metadata == {}


class TestListSchedules:
    """JobsClient.list_schedules filtering."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_list_returns_all(self) -> None:
        """list_schedules with no filters returns all schedules."""
        _backend, client = self._make_client()

        await client.create_schedule("actor_a", "0 * * * *")
        await client.create_schedule("actor_b", "0 */2 * * *")

        records = await client.list_schedules()
        assert len(records) == 2

    async def test_list_filters_by_actor(self) -> None:
        """list_schedules filters by actor."""
        _backend, client = self._make_client()

        await client.create_schedule("actor_a", "0 * * * *")
        await client.create_schedule("actor_b", "0 */2 * * *")

        records = await client.list_schedules(actor="actor_a")
        assert len(records) == 1
        assert records[0].actor == "actor_a"

    async def test_list_filters_by_enabled(self) -> None:
        """list_schedules filters by enabled status."""
        _backend, client = self._make_client()

        await client.create_schedule("actor_a", "0 * * * *", enabled=True)
        await client.create_schedule("actor_b", "0 */2 * * *", enabled=False)

        records = await client.list_schedules(enabled=True)
        assert len(records) == 1
        assert records[0].actor == "actor_a"

    async def test_list_returns_schedule_records(self) -> None:
        """list_schedules returns ScheduleRecord instances."""
        _backend, client = self._make_client()

        await client.create_schedule("actor_a", "0 * * * *")

        records = await client.list_schedules()
        assert len(records) == 1
        assert isinstance(records[0], ScheduleRecord)
        assert records[0].consecutive_failures == 0
        assert records[0].last_fired_at is None

    async def test_list_filters_by_an_actor_ref_like_its_name(self) -> None:
        """An ActorRef filter selects exactly the schedules its name selects."""
        _backend, client = self._make_client()

        await client.create_schedule(_schedule_payload_actor, "0 * * * *")
        await client.create_schedule("actor_b", "0 */2 * * *")

        by_ref = await client.list_schedules(actor=_schedule_payload_actor)
        by_name = await client.list_schedules(actor=_schedule_payload_actor.name)

        assert [record.id for record in by_ref] == [record.id for record in by_name]
        assert [record.actor for record in by_ref] == ["_schedule_payload_actor"]


class TestUpdateSchedule:
    """JobsClient.update_schedule validation and updates."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_invalid_cron_expr_raises_value_error(self) -> None:
        """update_schedule with invalid cron_expr raises ValueError."""
        backend, client = self._make_client()
        reached: list[bool] = [False]

        async def fail_update(_id: object, _args: object) -> None:
            reached[0] = True
            raise RuntimeError("backend should not be reached")

        object.__setattr__(backend, "update_schedule", fail_update)

        with pytest.raises(ValueError, match="Invalid cron expression"):
            await client.update_schedule(
                UUID("00000000-0000-0000-0000-000000000001"),
                cron_expr="not-valid",
            )
        assert not reached[0], "backend was reached before validation fired"

    async def test_both_payload_factory_and_static_payload_raises(self) -> None:
        """update_schedule with both payload_factory and static_payload
        raises ValueError.
        """
        _backend, client = self._make_client()

        with pytest.raises(ValueError, match="mutually exclusive"):
            await client.update_schedule(
                UUID("00000000-0000-0000-0000-000000000001"),
                payload_factory="mymod.fn",
                static_payload={"key": "val"},
            )

    async def test_enabled_true_resets_consecutive_failures(self) -> None:
        """update_schedule with enabled=True resets consecutive_failures
        and clears last_fire_error.
        """
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")

        # Simulate failures by directly updating the backend store
        schedule_id = handle.schedule_id
        records = await client.list_schedules(actor="my_actor")
        assert len(records) == 1
        record = records[0].model_copy(
            update={"consecutive_failures": 3, "last_fire_error": "boom", "enabled": False}
        )
        _backend._put_schedule(record)

        updated = await client.update_schedule(schedule_id, enabled=True)

        assert updated.consecutive_failures == 0
        assert updated.last_fire_error is None
        assert updated.enabled is True

    async def test_update_cron_expr_recomputes_next_fire_at(self) -> None:
        """update_schedule with cron_expr recomputes next_fire_at."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")
        schedule_id = handle.schedule_id

        updated = await client.update_schedule(schedule_id, cron_expr="0 3 * * *")

        assert updated.cron_expr == "0 3 * * *"
        assert updated.next_fire_at.hour == 3

    async def test_clear_payload_factory_sets_none(self) -> None:
        """update_schedule with clear_payload_factory=True sets payload_factory to None."""
        _backend, client = self._make_client()

        handle = await client.create_schedule(
            "my_actor", "0 * * * *", payload_factory="some.module.fn"
        )

        updated = await client.update_schedule(handle.schedule_id, clear_payload_factory=True)

        assert updated.payload_factory is None

    async def test_update_with_model_payload_stores_json_mode(self) -> None:
        """A model static payload is stored JSON-safe, matching enqueue's projection."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")

        updated = await client.update_schedule(
            handle.schedule_id,
            static_payload=_ScheduledAmount(amount=Decimal("6.75")),
        )

        assert updated.metadata["static_payload"] == {"amount": "6.75"}

    async def test_update_with_module_level_factory_stores_the_dotted_path(self) -> None:
        """A callable factory is stored as the importable path, never invoked."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")

        updated = await client.update_schedule(
            handle.schedule_id,
            payload_factory=_scheduled_amount_factory,
        )

        assert updated.payload_factory == f"{__name__}._scheduled_amount_factory"

    async def test_update_rejects_a_factory_the_worker_cannot_import(self) -> None:
        """A bound method cannot be stored as an importable path."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")

        with pytest.raises(ValueError, match="bound method"):
            await client.update_schedule(
                handle.schedule_id,
                payload_factory=_ScheduledAmountFactoryOwner().build,
            )

    async def test_update_returns_schedule_record(self) -> None:
        """update_schedule returns the updated ScheduleRecord."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")
        updated = await client.update_schedule(handle.schedule_id, enabled=False)

        assert isinstance(updated, ScheduleRecord)
        assert updated.enabled is False


class TestDeleteSchedule:
    """JobsClient.delete_schedule idempotent deletion."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        client = JobsClient(backend)
        return backend, client

    async def test_delete_removes_schedule(self) -> None:
        """delete_schedule removes the schedule from the backend."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")
        await client.delete_schedule(handle.schedule_id)

        records = await client.list_schedules()
        assert len(records) == 0

    async def test_delete_idempotent(self) -> None:
        """delete_schedule does not raise if the schedule does not exist."""
        _backend, client = self._make_client()

        await client.delete_schedule(UUID("00000000-0000-0000-0000-000000000001"))

    async def test_delete_twice_no_error(self) -> None:
        """Deleting the same schedule twice does not raise."""
        _backend, client = self._make_client()

        handle = await client.create_schedule("my_actor", "0 * * * *")
        await client.delete_schedule(handle.schedule_id)
        await client.delete_schedule(handle.schedule_id)


class TestScheduleByName:
    """JobsClient lookups and deletes keyed by (actor, name)."""

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        return backend, JobsClient(backend)

    async def test_get_returns_the_named_schedule(self) -> None:
        """The default name and a named schedule of one actor are distinct keys."""
        _backend, client = self._make_client()
        await client.create_schedule("schedule_actor", "0 * * * *")
        named = await client.create_schedule("schedule_actor", "0 3 * * *", name="nightly")

        fetched = await client.get_schedule_by_name("schedule_actor", "nightly")
        assert fetched is not None
        assert fetched.id == named.schedule_id
        assert fetched.cron_expr == "0 3 * * *"

        default_named = await client.get_schedule_by_name("schedule_actor")
        assert default_named is not None
        assert default_named.id != named.schedule_id

    async def test_get_accepts_an_actor_ref(self) -> None:
        _backend, client = self._make_client()
        await client.create_schedule(_fresh_actor, "0 * * * *")

        fetched = await client.get_schedule_by_name(_fresh_actor)

        assert fetched is not None
        assert fetched.actor == "_fresh_actor"

    async def test_get_returns_none_for_an_absent_key(self) -> None:
        _backend, client = self._make_client()
        await client.create_schedule("schedule_actor", "0 * * * *")

        assert await client.get_schedule_by_name("schedule_actor", "nightly") is None
        assert await client.get_schedule_by_name("other_actor") is None

    async def test_delete_reports_whether_a_row_went_and_frees_the_key(self) -> None:
        _backend, client = self._make_client()
        await client.create_schedule("schedule_actor", "0 3 * * *", name="nightly")
        kept = await client.create_schedule("schedule_actor", "0 * * * *")

        assert await client.delete_schedule_by_name("schedule_actor", "nightly") is True
        assert await client.delete_schedule_by_name("schedule_actor", "nightly") is False
        assert await client.get_schedule_by_name("schedule_actor", "nightly") is None

        survivor = await client.get_schedule_by_name("schedule_actor")
        assert survivor is not None
        assert survivor.id == kept.schedule_id

        recreated = await client.create_schedule("schedule_actor", "0 5 * * *", name="nightly")
        refetched = await client.get_schedule_by_name("schedule_actor", "nightly")
        assert refetched is not None
        assert refetched.id == recreated.schedule_id

    @pytest.mark.parametrize(
        ("actor", "name", "error", "match"),
        [
            pytest.param(7, "", TypeError, "must be str", id="non_str_actor"),
            pytest.param("schedule_actor", 7, TypeError, "must be str", id="non_str_name"),
            pytest.param("   ", "", ValueError, "must be non-blank", id="blank_actor"),
            pytest.param("bad\x00actor", "", ValueError, "actor contains a NUL", id="nul_actor"),
            pytest.param(
                "schedule_actor",
                "  ",
                ValueError,
                "must be '' or a non-blank name",
                id="whitespace_name",
            ),
            pytest.param(
                "schedule_actor",
                "bad\x00name",
                ValueError,
                "schedule name contains a NUL",
                id="nul_name",
            ),
        ],
    )
    async def test_invalid_keys_never_reach_the_backend(
        self, actor: Any, name: Any, error: type[Exception], match: str
    ) -> None:
        """The key is validated at the client boundary, before any read or delete."""
        backend, client = self._make_client()

        async def fail_call(*_args: object, **_kwargs: object) -> object:
            raise AssertionError("backend must not be reached for an invalid schedule key")

        object.__setattr__(backend, "get_schedule_by_name", fail_call)
        object.__setattr__(backend, "delete_schedule_by_name", fail_call)

        with pytest.raises(error, match=match):
            await client.get_schedule_by_name(actor, name)
        with pytest.raises(error, match=match):
            await client.delete_schedule_by_name(actor, name)


# ── Bounded Redis close at client teardown ──────────────────────────────
#
# _open_redis entered the Redis client on the exit stack
# (``Redis.__aexit__`` → unbounded ``aclose()``) - a hung broker could
# wedge ``JobsClient.close()``. These tests pin the bounded-close
# discipline (asyncio.wait_for, log-and-continue - Redis has no
# terminate()); the shrink seam is the same module-global monkeypatch
# convention as tests/test_worker_deps_teardown.py.


class _FakeRedisClient:
    """Fake redis.asyncio.Redis for JobsClient._open_redis tests.

    Supports both lifecycle styles: async-CM (unguarded enter_async_context
    path) and explicit initialize() + pushed bounded-aclose callback
    (the guarded path). aclose() blocks while aclose_wait is cleared (hung
    broker). Mirrors the _FakeRedisClient conventions in
    tests/test_worker_deps_teardown.py.
    """

    def __init__(self) -> None:
        self.initialize_calls = 0
        self.aclose_calls = 0
        self.aclose_wait = asyncio.Event()
        self.aclose_wait.set()  # aclose() completes instantly by default

    async def initialize(self) -> "_FakeRedisClient":
        self.initialize_calls += 1
        return self

    async def aclose(self) -> None:
        self.aclose_calls += 1
        await self.aclose_wait.wait()

    async def __aenter__(self) -> "_FakeRedisClient":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


class _FakeRedisInitializeRaises(_FakeRedisClient):
    """_FakeRedisClient whose initialize() fails (broker down at startup).

    from_url() has already allocated the connection pool by the time
    initialize() runs, so a raising eager setup must still be followed by
    aclose() during unwind. Mirrors _FakeRedisInitializeRaises in
    tests/test_cli_ui.py.
    """

    async def initialize(self) -> "_FakeRedisClient":
        self.initialize_calls += 1
        raise ConnectionError("broker down")


class TestRedisCloseBounded:
    async def test_close_bounds_hung_redis_aclose(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A hung Redis aclose() is bounded: JobsClient.close() logs and
        continues (no terminate on Redis) instead of hanging. The timeout
        event carries ``label=jobs-client`` identifying which client hung."""
        import redis.asyncio as redis_async
        import structlog.testing

        import taskq.client._jobs as jobs_mod
        from taskq.settings import TaskQSettings

        monkeypatch.setattr(jobs_mod, "CLOSE_TIMEOUT_SECS", 0.05)
        _backend, client = _make_client()
        fake = _FakeRedisClient()
        monkeypatch.setattr(redis_async, "from_url", lambda *a, **kw: fake)

        settings = TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "redis://localhost:6379/0"})
        await client._open_redis(settings)
        assert client._redis_client is fake

        fake.aclose_wait.clear()  # aclose() blocks forever from now on
        # Why the outer timeout: unguarded, close() awaited aclose() unbounded
        # (via Redis.__aexit__), so the red state would hang forever instead
        # of failing fast.
        with structlog.testing.capture_logs() as captured:
            async with asyncio.timeout(5):
                await client.close()

        assert fake.aclose_calls == 1
        assert client._redis_client is None
        timeout_events = [e for e in captured if e.get("event") == "redis-teardown-close-timeout"]
        assert len(timeout_events) == 1, f"expected 1 redis timeout event, got {captured!r}"
        assert timeout_events[0].get("label") == "jobs-client", (
            f"expected label=jobs-client on the timeout event, got {timeout_events[0]!r}"
        )

    async def test_close_fast_redis_aclose(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Healthy aclose(): the client is closed exactly once during
        JobsClient.close(). A no-regression pin."""
        import redis.asyncio as redis_async

        from taskq.settings import TaskQSettings

        _backend, client = _make_client()
        fake = _FakeRedisClient()
        monkeypatch.setattr(redis_async, "from_url", lambda *a, **kw: fake)

        settings = TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "redis://localhost:6379/0"})
        await client._open_redis(settings)
        assert client._redis_client is fake

        async with asyncio.timeout(5):
            await client.close()

        assert fake.aclose_calls == 1
        assert client._redis_client is None

    async def test_open_redis_initialize_failure_still_closes_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A redis client whose initialize() fails (broker down at startup) is
        still closed during JobsClient.close(): from_url() has already
        allocated the connection pool, so the failed eager setup must not
        leak it. Pins that the bounded-close callback is pushed before
        initialize() is awaited."""
        import redis.asyncio as redis_async

        from taskq.settings import TaskQSettings

        _backend, client = _make_client()
        fake = _FakeRedisInitializeRaises()
        monkeypatch.setattr(redis_async, "from_url", lambda *a, **kw: fake)

        settings = TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "redis://localhost:6379/0"})
        with pytest.raises(ConnectionError, match="broker down"):
            async with asyncio.timeout(5):
                await client._open_redis(settings)
        # Why the timeout: a bounded-close callback not pushed before initialize() hangs this unwind.
        async with asyncio.timeout(5):
            await client.close()

        assert fake.initialize_calls == 1
        assert fake.aclose_calls == 1


class TestRedisClientAccessor:
    """JobsClient.redis_client: the read-only view of the live Redis handle."""

    def test_redis_client_is_none_when_redis_is_unconfigured(self) -> None:
        _backend, client = _make_client()
        assert client.redis_client is None

    async def test_redis_client_serves_the_url_opened_client_until_close(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """After _open_redis() builds the client from redis_url, the
        property hands back that live client; close() clears it."""
        import redis.asyncio as redis_async

        from taskq.settings import TaskQSettings

        _backend, client = _make_client()
        fake = _FakeRedisClient()
        monkeypatch.setattr(redis_async, "from_url", lambda *a, **kw: fake)

        settings = TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "redis://localhost:6379/0"})
        await client._open_redis(settings)
        assert client.redis_client is fake

        await client.close()
        assert client.redis_client is None

    async def test_lazy_open_redis_retains_settings_for_schema_errors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Skipping eager initialization must not drop the settings the client
        uses to turn a missing-table driver error into an actionable schema error."""
        redis_async = pytest.importorskip("redis.asyncio", reason="the [redis] extra")

        from taskq.settings import TaskQSettings

        backend = AsyncMock(spec=InMemoryBackend)
        backend.get.side_effect = asyncpg.exceptions.UndefinedTableError(
            'relation "lazy_schema.jobs" does not exist'
        )
        client = JobsClient(backend)
        fake = RedisProbeDouble()
        monkeypatch.setattr(redis_async, "from_url", lambda *_args, **_kwargs: fake)
        settings = TaskQSettings.load_from_dict(
            {
                "TASKQ_SCHEMA_NAME": "lazy_schema",
                "TASKQ_REDIS_URL": "redis://localhost:6379/0",
            }
        )
        await client._open_redis(settings, eager_initialize=False)
        try:
            with pytest.raises(SchemaNotMigratedError) as exc_info:
                await client.get(new_job_id())

            assert exc_info.value.schema == "lazy_schema"
            assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)
        finally:
            await client.close()


# ── Redis configuration predicate & bounded connectivity probe ─────────


def _give_caller_owned_client(client: JobsClient, fake: RedisProbeDouble) -> None:
    """Install ``fake`` as the caller-owned Redis handle.

    Mirrors the real producer, TaskQ.open(): it forwards a caller-supplied
    ``redis_client=`` straight onto this field — JobsClient has no public
    constructor param for it.
    """
    client._redis_client = cast(Any, fake)  # pyright: ignore[reportPrivateUsage]  # Why: the field's erasure boundary types the handle as redis.asyncio.Redis; the stand-in satisfies the ping/aclose surface the probe touches.


async def _open_url_managed_client(monkeypatch: pytest.MonkeyPatch) -> tuple[JobsClient, Any]:
    """A JobsClient whose Redis client was built from ``redis_url``.

    Mirrors the production URL-managed path: ``_open_redis`` dials through
    ``redis.asyncio.from_url`` (faked to skip the broker) and hands the
    built handle to both ``_redis_client`` and the exit stack.
    """
    import redis.asyncio as redis_async

    from taskq.settings import TaskQSettings

    fake = RedisProbeDouble()
    monkeypatch.setattr(redis_async, "from_url", lambda *a, **kw: fake)
    client = JobsClient(InMemoryBackend(clock=FakeClock(_START)))
    settings = TaskQSettings.load_from_dict({"TASKQ_REDIS_URL": "redis://localhost:6379/0"})
    await client._open_redis(settings)
    return client, fake


class TestRedisConfigured:
    """JobsClient.redis_configured: the zero-I/O configuration predicate."""

    def test_is_false_when_redis_is_unconfigured(self) -> None:
        _backend, client = _make_client()
        assert client.redis_configured is False

    def test_is_true_for_the_caller_supplied_client(self) -> None:
        """A caller-owned handle counts as configured.

        The real producer is TaskQ.open(): it forwards a caller-supplied
        ``redis_client=`` straight onto the JobsClient it owns, which is
        the assignment mirrored here.
        """
        _backend, client = _make_client()
        _give_caller_owned_client(client, RedisProbeDouble())
        assert client.redis_configured is True

    async def test_tracks_the_url_opened_client_across_close(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client, _fake = await _open_url_managed_client(monkeypatch)
        assert client.redis_configured is True

        await client.close()
        assert client.redis_configured is False


class TestPingRedis:
    """JobsClient.ping_redis: the bounded broker health probe."""

    async def test_returns_true_on_a_healthy_caller_owned_client(self) -> None:
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        _give_caller_owned_client(client, fake)

        result = await client.ping_redis()

        assert result is True
        assert fake.aclose_calls == 0

    async def test_returns_false_when_the_driver_answers_false(self) -> None:
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        fake.ping_result = False
        _give_caller_owned_client(client, fake)

        assert await client.ping_redis() is False

    async def test_returns_true_through_the_url_managed_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client, fake = await _open_url_managed_client(monkeypatch)
        assert await client.ping_redis() is True
        assert fake.aclose_calls == 0

    async def test_unconfigured_redis_raises_runtime_error_never_false(self) -> None:
        _backend, client = _make_client()
        with pytest.raises(RuntimeError, match=r"^Redis is not configured on this client$"):
            await client.ping_redis()

    @pytest.mark.parametrize(
        "bad_timeout",
        [
            pytest.param(True, id="true-is-not-a-budget"),
            pytest.param(False, id="false-is-not-a-budget"),
            pytest.param("2.0", id="non-numeric"),
            pytest.param(0, id="zero"),
            pytest.param(-1.0, id="negative"),
            pytest.param(float("nan"), id="nan"),
            pytest.param(float("inf"), id="inf"),
            pytest.param(float("-inf"), id="negative-inf"),
        ],
    )
    async def test_rejects_timeouts_that_cannot_bound_the_probe(self, bad_timeout: object) -> None:
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        _give_caller_owned_client(client, fake)
        with pytest.raises(ValueError, match="finite, positive"):
            await client.ping_redis(timeout=bad_timeout)  # type: ignore[arg-type]  # Why: the invalid values are the contract under test.
        assert not fake.ping_entered.is_set()

    async def test_times_out_chained_when_the_broker_never_answers(self) -> None:
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        fake.ping_hang = asyncio.Event()  # never set: the broker black-holes the ping
        _give_caller_owned_client(client, fake)

        with pytest.raises(
            TimeoutError, match=r"^JobsClient\.ping_redis\(\) timed out after 0\.05s$"
        ) as excinfo:
            await client.ping_redis(timeout=0.05)

        assert excinfo.value.__cause__ is not None
        # Non-destructive: the probe left the client open and usable.
        assert client.redis_client is fake
        assert fake.aclose_calls == 0

    async def test_a_timed_out_probe_leaves_the_client_serving(self) -> None:
        """After a timed-out probe the same handle answers a healthy ping —
        the probe never closed, replaced, or reinitialized the client."""
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        fake.ping_hang = asyncio.Event()
        _give_caller_owned_client(client, fake)

        with pytest.raises(TimeoutError):
            await client.ping_redis(timeout=0.05)

        fake.ping_hang = None
        assert await client.ping_redis() is True

    async def test_driver_errors_propagate_unchanged(self) -> None:
        from redis.exceptions import ConnectionError as RedisConnectionError

        _backend, client = _make_client()
        fake = RedisProbeDouble()
        broker_outage = RedisConnectionError("broker down")
        fake.ping_error = broker_outage
        _give_caller_owned_client(client, fake)

        with pytest.raises(RedisConnectionError) as excinfo:
            await client.ping_redis()

        assert excinfo.value is broker_outage
        assert fake.aclose_calls == 0

    async def test_driver_timeout_error_propagates_unchanged(self) -> None:
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        socket_timeout = TimeoutError("socket timed out")
        fake.ping_error = socket_timeout
        _give_caller_owned_client(client, fake)

        with pytest.raises(TimeoutError) as excinfo:
            await client.ping_redis(timeout=5.0)

        assert excinfo.value is socket_timeout
        assert fake.aclose_calls == 0

    async def test_cancellation_propagates_unchanged_and_leaves_the_client_open(
        self,
    ) -> None:
        """A caller abandoning the probe (readiness endpoint shutting down)
        gets its CancelledError back; the client stays open and serving."""
        _backend, client = _make_client()
        fake = RedisProbeDouble()
        fake.ping_hang = asyncio.Event()
        _give_caller_owned_client(client, fake)

        probe_task = asyncio.create_task(client.ping_redis(timeout=5.0))
        await fake.ping_entered.wait()  # the probe is now blocked in the broker ping
        probe_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await probe_task

        assert client.redis_client is fake
        assert fake.aclose_calls == 0
        fake.ping_hang = None
        assert await client.ping_redis() is True


# ── Explicit trace context overrides the ambient span ──────────────────
#
# docs/guides/jobs-clients.md: "Automatically extracted from the active
# OTel span when one is valid; pass explicitly to override" / "pass
# trace_id= and span_id= explicitly to override or to propagate an
# external trace context". `JobsClient.enqueue` accepted both and then
# passed the *extracted* values to build_enqueue_args regardless, so an
# external trace context was silently dropped and the worker's consumer
# span was never linked back to it.


class TestExplicitTraceContext:
    """Caller-supplied trace_id/span_id reach the stored job row."""

    _TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
    _SPAN_ID = "00f067aa0ba902b7"

    @staticmethod
    def _make_client() -> tuple[InMemoryBackend, JobsClient]:
        backend = InMemoryBackend(clock=FakeClock(_START))
        return backend, JobsClient(backend)

    async def test_explicit_trace_context_is_stored(self) -> None:
        """Passing trace_id/span_id propagates them onto the job row."""
        backend, client = self._make_client()

        handle = await client.enqueue(
            _fresh_actor,
            _DedupPayload(value=1),
            trace_id=self._TRACE_ID,
            span_id=self._SPAN_ID,
        )

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.trace_id == self._TRACE_ID
        assert row.span_id == self._SPAN_ID

    async def test_omitted_trace_context_is_not_invented(self) -> None:
        """Without an explicit value and without an active OTel span the
        columns stay NULL - the override must not fabricate a context."""
        backend, client = self._make_client()

        handle = await client.enqueue(_fresh_actor, _DedupPayload(value=2))

        row = await backend.get(handle.job_id)
        assert row is not None
        assert row.trace_id is None
        assert row.span_id is None


# ── Streaming payload validation: single pass, annotated, sanitized ───────


class _StreamingValPayload(BaseModel):
    value: int


@actor(name="_streaming_val_actor")
async def _streaming_val_actor(payload: _StreamingValPayload) -> None:
    pass


class _ForeignPayload(BaseModel):
    name: str = "bad"


class TestStreamingPayloadValidation:
    """enqueue_batch_streaming validates each item's payload exactly once
    (the pydantic-core pass inside build_enqueue_args - the client layer
    must not run a second, discarded validation per item) while preserving
    the index-annotated PayloadValidationError and the documented
    error-sanitization contract."""

    @pytest.mark.parametrize("managed", [False, True], ids=["plain-chunked", "managed-atomic"])
    async def test_streaming_validates_each_payload_exactly_once(
        self, monkeypatch: pytest.MonkeyPatch, managed: bool
    ) -> None:
        """Each streaming arm triggers exactly one model_validate call per
        item, never a discarded pre-validation plus the serializer's pass."""
        calls: list[object] = []
        original = _StreamingValPayload.model_validate

        def _counting_validate(cls: type[BaseModel], payload: object) -> object:
            calls.append(payload)
            return original.__func__(cls, payload)  # type: ignore[attr-defined]  # Why: original is the bound classmethod; __func__ rebinds it to the patched class

        monkeypatch.setattr(_StreamingValPayload, "model_validate", classmethod(_counting_validate))
        _backend, client = _make_client()
        items = [
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=i))
            for i in range(3)
        ]

        handle = await client.enqueue_batch_streaming(
            items, **({"failure_policy": AbortBatchAfter(3)} if managed else {})
        )

        assert handle.size == 3
        assert len(calls) == 3, (
            f"expected one validation per item, got {len(calls)} - "
            "the streaming path is double-validating payloads"
        )

    async def test_streaming_invalid_payload_raises_index_annotated_error(self) -> None:
        """An invalid item fails the whole batch with a PayloadValidationError
        that names the item's index and actor; no rows are inserted for the
        chunk that failed."""
        backend, client = _make_client()
        items = [
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_ForeignPayload()),
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=2)),
        ]

        with pytest.raises(PayloadValidationError, match=r"item 1.*_streaming_val_actor"):
            await client.enqueue_batch_streaming(items)

        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only access to verify the failed chunk inserted nothing

    async def test_streaming_atomic_path_annotates_index_too(self) -> None:
        """The autonomous atomic path (failure_policy set, lazy generator)
        raises the same index-annotated error from inside the consumed
        generator."""
        _backend, client = _make_client()
        items = [
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_ForeignPayload()),
        ]

        with pytest.raises(PayloadValidationError, match=r"item 1.*_streaming_val_actor"):
            await client.enqueue_batch_streaming(iter(items), failure_policy=AbortBatchAfter(3))

    async def test_streaming_validation_errors_are_sanitized(self) -> None:
        """validation_errors and the message follow the documented
        sanitization contract (include_url=False, include_input=False): no
        hostile caller-controlled field values and no pydantic doc URLs are
        carried on the exception - it is persisted into job rows / web admin
        via generic handlers."""
        _backend, client = _make_client()
        items = [
            EnqueueItem(
                actor_ref=_streaming_val_actor,
                payload=_ForeignPayload(name="hostile caller-controlled-value"),
            )
        ]

        with pytest.raises(PayloadValidationError) as exc_info:
            await client.enqueue_batch_streaming(items)

        errs = exc_info.value.validation_errors
        assert errs, "a payload validation failure must carry its error details"
        for err in errs:
            assert "input" not in err, f"unsanitized payload input leaked: {err}"
            assert "url" not in err, f"pydantic doc URL leaked: {err}"
            assert "hostile caller-controlled-value" not in str(err)
        # The message too: pydantic's raw ValidationError text embeds the
        # rejected input, so the wrapped message must not carry that text.
        assert "hostile caller-controlled-value" not in str(exc_info.value)
        assert "input_value" not in str(exc_info.value)
        assert "errors.pydantic.dev" not in str(exc_info.value)

    async def test_streaming_payload_dict_is_json_mode_dump(self) -> None:
        """The row payload is the JSON-mode dump of the validated payload -
        the validate-once-then-dump serialization contract is preserved
        end to end."""
        backend, client = _make_client()
        items = [EnqueueItem(actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=7))]

        handle = await client.enqueue_batch_streaming(items)

        row = await backend.get(handle.job_handles[0].job_id)
        assert row is not None
        assert row.payload == {"value": 7}

    async def test_scalar_enqueue_rejects_invalid_payload_with_sanitized_error(self) -> None:
        """Scalar ``JobsClient.enqueue`` raises sanitized ``PayloadValidationError``
        without embedding rejected payload values or pydantic doc URLs."""
        canary = "canary-scalar-client-secret"
        backend, client = _make_client()

        with pytest.raises(
            PayloadValidationError, match=f"actor {_streaming_val_actor.name!r}"
        ) as exc_info:
            await client.enqueue(_streaming_val_actor, _ForeignPayload(name=canary))  # type: ignore[arg-type]  # Why: mismatched payload model exercises the validation boundary

        assert canary not in str(exc_info.value)
        assert "input_value" not in str(exc_info.value)
        assert "errors.pydantic.dev" not in str(exc_info.value)
        assert exc_info.value.validation_errors
        for entry in exc_info.value.validation_errors:
            assert "input" not in entry
            assert "url" not in entry
            assert canary not in str(entry)
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only check that nothing was stored on validation failure

    async def test_enqueue_batch_validates_each_payload_and_finalizer_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``enqueue_batch`` performs one pydantic-core validation pass per item
        and one for the finalizer on the happy path, never double-validating."""
        calls: list[object] = []
        original = _StreamingValPayload.model_validate

        def _counting_validate(cls: type[BaseModel], payload: object) -> object:
            calls.append(payload)
            return original.__func__(cls, payload)  # type: ignore[attr-defined]  # Why: original is the bound classmethod; __func__ rebinds it to the patched class

        monkeypatch.setattr(_StreamingValPayload, "model_validate", classmethod(_counting_validate))
        _backend, client = _make_client()
        items = [
            EnqueueItem(actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=i))
            for i in range(3)
        ]
        finalizer = EnqueueItem(
            actor_ref=_streaming_val_actor, payload=_StreamingValPayload(value=99)
        )

        handle = await client.enqueue_batch(items, finalizer=finalizer)

        assert handle.size == 3
        assert len(calls) == 4, (
            f"expected one validation per item plus one for finalizer (4), got {len(calls)}"
        )


@actor(name="same_name_batch_cap", max_pending=10)
async def _same_name_batch_cap_actor(payload: _StreamingValPayload) -> None:
    pass


class TestSameNameBatchCapResolution:
    """Same-name ``ActorRef.with_options`` variants sharing one batch must
    enforce the strictest effective ``max_pending`` deterministically
    regardless of item order, while preserving stored operator override
    precedence across every batch enqueue arm."""

    @pytest.mark.parametrize(
        ("first_cap", "second_cap"),
        [
            (100, 1),
            (1, 100),
            (None, 1),
            (1, None),
        ],
        ids=["loose-first", "tight-first", "uncapped-first", "capped-first"],
    )
    async def test_enqueue_batch_enforces_strictest_cap_regardless_of_order(
        self,
        first_cap: int | None,
        second_cap: int | None,
    ) -> None:
        backend, client = _make_client()
        first_ref = _same_name_batch_cap_actor.with_options(max_pending=first_cap)
        second_ref = _same_name_batch_cap_actor.with_options(max_pending=second_cap)
        items = [
            EnqueueItem(actor_ref=first_ref, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=1)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=2)),
        ]

        with pytest.raises(BatchMaxPendingExceededError) as exc_info:
            await client.enqueue_batch(items)

        assert exc_info.value.refused_indices == {_same_name_batch_cap_actor.name: [0, 1, 2]}
        assert exc_info.value.refusals[0].max_pending == 1
        page = await client.list(JobFilter(actor=_same_name_batch_cap_actor.name))
        assert page.jobs == []
        assert len(backend._jobs) == 0  # type: ignore[reportPrivateUsage]  # Why: test-only check that refused batch wrote nothing

    @pytest.mark.parametrize(
        ("first_cap", "second_cap"),
        [(100, 1), (1, 100)],
        ids=["loose-first", "tight-first"],
    )
    async def test_enqueue_batch_fast_enforces_strictest_cap_regardless_of_order(
        self,
        first_cap: int,
        second_cap: int,
    ) -> None:
        _backend, client = _make_client()
        first_ref = _same_name_batch_cap_actor.with_options(max_pending=first_cap)
        second_ref = _same_name_batch_cap_actor.with_options(max_pending=second_cap)
        items = [
            EnqueueItem(actor_ref=first_ref, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=1)),
        ]

        with pytest.raises(BatchMaxPendingExceededError) as exc_info:
            await client.enqueue_batch_fast(items)

        assert exc_info.value.refusals[0].max_pending == 1
        page = await client.list(JobFilter(actor=_same_name_batch_cap_actor.name))
        assert page.jobs == []

    @pytest.mark.parametrize(
        ("first_cap", "second_cap"),
        [(100, 1), (1, 100), (None, 1), (1, None)],
        ids=["loose-first", "tight-first", "uncapped-first", "capped-first"],
    )
    async def test_enqueue_batch_streaming_plain_enforces_strictest_cap_regardless_of_order(
        self,
        first_cap: int | None,
        second_cap: int | None,
    ) -> None:
        _backend, client = _make_client()
        first_ref = _same_name_batch_cap_actor.with_options(max_pending=first_cap)
        second_ref = _same_name_batch_cap_actor.with_options(max_pending=second_cap)
        items = [
            EnqueueItem(actor_ref=first_ref, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=1)),
        ]

        with pytest.raises(BatchMaxPendingExceededError) as exc_info:
            await client.enqueue_batch_streaming(iter(items), chunk_size=10)

        assert exc_info.value.refusals[0].max_pending == 1
        page = await client.list(JobFilter(actor=_same_name_batch_cap_actor.name))
        assert page.jobs == []

    @pytest.mark.parametrize(
        ("first_cap", "second_cap"),
        [(100, 1), (1, 100), (None, 1), (1, None)],
        ids=["loose-first", "tight-first", "uncapped-first", "capped-first"],
    )
    async def test_enqueue_batch_streaming_atomic_enforces_strictest_cap_regardless_of_order(
        self,
        first_cap: int | None,
        second_cap: int | None,
    ) -> None:
        _backend, client = _make_client()
        first_ref = _same_name_batch_cap_actor.with_options(max_pending=first_cap)
        second_ref = _same_name_batch_cap_actor.with_options(max_pending=second_cap)
        items = [
            EnqueueItem(actor_ref=first_ref, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=1)),
        ]

        with pytest.raises(MaxPendingExceededError) as exc_info:
            await client.enqueue_batch_streaming(
                iter(items),
                chunk_size=10,
                failure_policy=AbortBatchAfter(2),
            )

        assert exc_info.value.max_pending == 1
        page = await client.list(JobFilter(actor=_same_name_batch_cap_actor.name))
        assert page.jobs == []

    @pytest.mark.parametrize(
        ("first_cap", "second_cap"),
        [(100, 1), (1, 100)],
        ids=["loose-first", "tight-first"],
    )
    async def test_sub_job_enqueuer_batch_enforces_strictest_cap_regardless_of_order(
        self,
        first_cap: int,
        second_cap: int,
    ) -> None:
        backend, client = _make_client()
        enqueuer = SubJobEnqueuer(
            loop_scope_resolved=None,
            worker_pool=cast(
                "Any", object()
            ),  # Why: autonomous in-memory path never touches worker_pool.
            backend=backend,
        )
        first_ref = _same_name_batch_cap_actor.with_options(max_pending=first_cap)
        second_ref = _same_name_batch_cap_actor.with_options(max_pending=second_cap)
        items = [
            EnqueueItem(actor_ref=first_ref, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=1)),
        ]

        with pytest.raises(PartialBatchError) as exc_info:
            await enqueuer.enqueue_batch(items)

        cap_errors = [
            exc
            for _, exc in exc_info.value.failed_items
            if isinstance(exc, MaxPendingExceededError)
        ]
        assert len(cap_errors) == 1
        assert cap_errors[0].max_pending == 1
        page = await client.list(JobFilter(actor=_same_name_batch_cap_actor.name))
        assert len(page.jobs) == 1

    @pytest.mark.parametrize(
        ("first_cap", "second_cap"),
        [(100, 1), (1, 100)],
        ids=["loose-first", "tight-first"],
    )
    async def test_stored_operator_override_precedence_survives_mixed_same_name_variants(
        self,
        first_cap: int,
        second_cap: int,
    ) -> None:
        """An operator-stored ``max_pending`` override governs all same-name
        variants in the batch, both when raising above a tight literal and when
        tightening below a loose literal."""
        backend, client = _make_client()
        backend.register_actor_config(actor=_same_name_batch_cap_actor.name, max_pending=3)
        first_ref = _same_name_batch_cap_actor.with_options(max_pending=first_cap)
        second_ref = _same_name_batch_cap_actor.with_options(max_pending=second_cap)
        items = [
            EnqueueItem(actor_ref=first_ref, payload=_StreamingValPayload(value=0)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=1)),
            EnqueueItem(actor_ref=second_ref, payload=_StreamingValPayload(value=2)),
        ]

        handle = await client.enqueue_batch(items)

        assert handle.size == 3
        page = await client.list(JobFilter(actor=_same_name_batch_cap_actor.name))
        assert len(page.jobs) == 3

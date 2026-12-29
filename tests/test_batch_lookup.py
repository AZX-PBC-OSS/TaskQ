"""Behavioural tests for ``Backend.lookup_batch`` on the in-memory mirror.

The Postgres read, its executed plan, and cross-backend parity live in
``tests/test_batch_lookup_pg.py``. This module owns the fast contract: the
three-way result across managed, plain, archived, pruned, expired, and
unknown batches; strict probe precedence; client and facade wiring over the
full batch lifecycle; missing-schema translation; and eager timeout
validation on both backends through the shared validator.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import (
    BatchFound,
    BatchLookup,
    BatchMembersRetained,
    BatchNotRetained,
    EnqueueItem,
    TaskQ,
    actor,
)
from taskq._ids import new_uuid
from taskq.backend._protocol import validate_batch_lookup_bounds
from taskq.batch_policy import AbortBatchAfter
from taskq.client import JobsClient
from taskq.exceptions import ClientNotOpenError, EmptyBatchError, SchemaNotMigratedError
from taskq.testing import FakeClock, InMemoryBackend, make_enqueue_args
from taskq.testing.in_memory import wait_for_batch as in_memory_wait_for_batch

from ._read_bounds import (
    INVALID_TIMEOUT_BOUND_IDS,
    INVALID_TIMEOUT_BOUNDS,
    AcquireTimeoutPool,
    RefusingPool,
    postgres_backend,
)

_NOW = datetime(2025, 1, 1, tzinfo=UTC)
_LEASE = timedelta(seconds=60)

_INVALID_TIMEOUT_BOUNDS = [*INVALID_TIMEOUT_BOUNDS, {"timeout": "5"}]
_INVALID_TIMEOUT_BOUND_IDS = [*INVALID_TIMEOUT_BOUND_IDS, "timeout_non_number"]


def _memory_backend() -> InMemoryBackend:
    backend = InMemoryBackend(clock=FakeClock(_NOW))
    backend.register_actor_config(actor="test_actor")
    return backend


async def _enqueue_member(backend: InMemoryBackend, batch_id: UUID) -> UUID:
    args = make_enqueue_args(
        actor="test_actor",
        queue="default",
        scheduled_at=_NOW,
        metadata={"batch_id": str(batch_id)},
    )
    await backend.enqueue(args)
    return args.id


async def _finish_member(backend: InMemoryBackend, job_id: UUID) -> None:
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, _LEASE)
    row = next(claimed_row for claimed_row in claimed if claimed_row.id == job_id)
    assert await backend.mark_succeeded(
        job_id,
        worker_id,
        {"ok": True},
        attempt=row.attempt,
        claim_epoch=row.claim_epoch,
    )


def _archive_members(backend: InMemoryBackend) -> int:
    backend.advance_clock_to(_NOW + timedelta(hours=2))
    result = backend.archive_terminal_jobs(
        retention=timedelta(hours=1),
        archive_retention=timedelta(days=7),
    )
    return result.archived


class _Payload(BaseModel):
    marker: str = ""


@actor(name="test_actor", queue="default")
async def _lookup_actor(payload: _Payload) -> None:
    pass


def _item(marker: str) -> EnqueueItem[None]:
    return EnqueueItem(actor_ref=_lookup_actor, payload=_Payload(marker=marker))


def _client_and_facade(backend: InMemoryBackend) -> tuple[JobsClient, TaskQ]:
    client = JobsClient(backend, clock=FakeClock(_NOW))
    taskq = TaskQ(dsn="postgresql://localhost/taskq")
    taskq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: the open-client slot is what _require_open() returns; opening a real DSN belongs to the Postgres suite.
    return client, taskq


async def test_managed_active_batch_returns_found_row() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=1,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor="test_actor",
    )

    result = await backend.lookup_batch(batch_id)

    assert isinstance(result, BatchFound)
    assert result.row == await backend.get_batch(batch_id)


async def test_managed_completed_batch_returns_found_row() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=1,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor="test_actor",
    )
    member_id = await _enqueue_member(backend, batch_id)
    await _finish_member(backend, member_id)
    await backend.complete_batch(batch_id)

    result = await backend.lookup_batch(batch_id)

    assert isinstance(result, BatchFound)
    assert result.row.status == "complete"
    assert result.row.completed_at is not None


async def test_plain_live_batch_returns_live_member_tier() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    await _enqueue_member(backend, batch_id)

    assert await backend.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")


async def test_archived_plain_batch_returns_archive_member_tier() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    member_id = await _enqueue_member(backend, batch_id)
    await _finish_member(backend, member_id)
    assert _archive_members(backend) == 1
    assert await backend.get_batch(batch_id) is None

    assert await backend.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")


async def test_pruned_managed_batch_with_archived_member_returns_archive_tier() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=1,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor="test_actor",
    )
    member_id = await _enqueue_member(backend, batch_id)
    await _finish_member(backend, member_id)
    await backend.complete_batch(batch_id)
    assert _archive_members(backend) == 1
    pruned = await backend.prune_old_batches(cutoff=_NOW + timedelta(hours=3))
    assert pruned == 1
    assert await backend.get_batch(batch_id) is None

    assert await backend.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")


async def test_archive_expired_batch_returns_not_retained() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    member_id = await _enqueue_member(backend, batch_id)
    await _finish_member(backend, member_id)
    assert _archive_members(backend) == 1
    backend.advance_clock_to(_NOW + timedelta(days=10))
    expired = backend.expire_archived_jobs()
    assert expired.total_deleted == 1
    assert await backend.get_archived(member_id) is None

    assert await backend.lookup_batch(batch_id) == BatchNotRetained(batch_id)


async def test_unknown_batch_returns_not_retained() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()

    assert await backend.lookup_batch(batch_id) == BatchNotRetained(batch_id)


async def test_batch_row_wins_over_hot_member_evidence() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    await backend.create_batch(
        batch_id,
        "default",
        expected_size=1,
        failure_threshold=None,
        finalizer_job_id=None,
        originating_actor="test_actor",
    )
    await _enqueue_member(backend, batch_id)

    result = await backend.lookup_batch(batch_id)

    assert isinstance(result, BatchFound)
    assert result.row.id == batch_id


async def test_live_member_wins_over_archived_member_evidence() -> None:
    backend = _memory_backend()
    batch_id = new_uuid()
    archived_member = await _enqueue_member(backend, batch_id)
    await _finish_member(backend, archived_member)
    assert _archive_members(backend) == 1
    await _enqueue_member(backend, batch_id)

    assert await backend.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")


class _RefusingBatchStore(dict[object, object]):
    def get(self, *_: object, **__: object) -> object:
        raise AssertionError("lookup_batch read storage before validating timeout")


@pytest.mark.parametrize("bounds", _INVALID_TIMEOUT_BOUNDS, ids=_INVALID_TIMEOUT_BOUND_IDS)
def test_validate_batch_lookup_bounds_rejects_invalid_timeout(bounds: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        validate_batch_lookup_bounds(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("bounds", _INVALID_TIMEOUT_BOUNDS, ids=_INVALID_TIMEOUT_BOUND_IDS)
async def test_in_memory_rejects_invalid_timeout_before_storage_access(
    bounds: dict[str, object],
) -> None:
    backend = _memory_backend()
    backend._batches = _RefusingBatchStore()  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue]  # Why: deliberately proves validation runs before the first store read.

    with pytest.raises(ValueError):
        await backend.lookup_batch(new_uuid(), **bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("bounds", _INVALID_TIMEOUT_BOUNDS, ids=_INVALID_TIMEOUT_BOUND_IDS)
async def test_postgres_rejects_invalid_timeout_before_pool_checkout(
    bounds: dict[str, object],
) -> None:
    backend = postgres_backend(RefusingPool("lookup_batch"))

    with pytest.raises(ValueError):
        await backend.lookup_batch(new_uuid(), **bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


async def test_postgres_timeout_bounds_pool_acquisition() -> None:
    pool = AcquireTimeoutPool()
    backend = postgres_backend(pool)

    with pytest.raises(TimeoutError):
        await backend.lookup_batch(new_uuid(), timeout=0.25)

    assert pool.seen_timeout == 0.25


async def test_assembled_managed_batch_lifecycle_through_client_and_facade() -> None:
    """A managed batch read through both client faces across its whole life."""
    backend = _memory_backend()
    client, taskq = _client_and_facade(backend)
    batch_id = new_uuid()

    handle = await client.enqueue_batch(
        [_item("managed")],
        batch_id=batch_id,
        failure_policy=AbortBatchAfter(1),
    )
    member_id = handle.item_handles[0].job_id

    live = await client.lookup_batch(batch_id, timeout=2.0)
    assert isinstance(live, BatchFound)
    assert live.row.status == "active"
    assert await taskq.lookup_batch(batch_id, timeout=2.0) == live
    assert await client.get_batch(batch_id) == live.row
    hot_row = await client.get_row(member_id)
    assert hot_row is not None and hot_row.archived is False

    await _finish_member(backend, member_id)
    await backend.complete_batch(batch_id)
    completed = await taskq.lookup_batch(batch_id)
    assert isinstance(completed, BatchFound)
    assert completed.row.status == "complete"
    assert await client.lookup_batch(batch_id) == completed
    assert await client.get_batch(batch_id) == completed.row
    completion = await in_memory_wait_for_batch(backend, batch_id, snooze_via_exception=False)
    assert (completion.total, completion.succeeded, completion.is_complete) == (1, 1, True)

    assert _archive_members(backend) == 1
    archived_row = await client.get_batch(batch_id)
    assert archived_row is not None and archived_row.status == "complete"
    assert await taskq.lookup_batch(batch_id) == BatchFound(archived_row)
    archived_member = await taskq.get_row(member_id)
    assert archived_member is not None and archived_member.archived is True

    assert await backend.prune_old_batches(cutoff=_NOW + timedelta(hours=3)) == 1
    retained = await taskq.lookup_batch(batch_id)
    assert retained == BatchMembersRetained(batch_id, tier="archive")
    assert await client.lookup_batch(batch_id) == retained
    assert await client.get_batch(batch_id) is None

    backend.advance_clock_to(_NOW + timedelta(days=10))
    assert backend.expire_archived_jobs().total_deleted == 1
    assert await client.get_row(member_id) is None
    assert await client.lookup_batch(batch_id) == BatchNotRetained(batch_id)
    assert await taskq.lookup_batch(batch_id) == BatchNotRetained(batch_id)
    assert await client.get_batch(batch_id) is None

    missing = new_uuid()
    assert await taskq.lookup_batch(missing) == BatchNotRetained(missing)
    assert await client.lookup_batch(missing) == BatchNotRetained(missing)
    assert await client.get_batch(missing) is None
    assert await client.get_row(missing) is None


async def test_assembled_plain_batch_lifecycle_through_client_and_facade() -> None:
    """A plain batch never writes a row, so lookup distinguishes its tiers."""
    backend = _memory_backend()
    client, taskq = _client_and_facade(backend)
    batch_id = new_uuid()

    handle = await client.enqueue_batch([_item("plain")], batch_id=batch_id)
    member_id = handle.item_handles[0].job_id

    assert await client.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")
    assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")
    assert await client.get_batch(batch_id) is None
    hot_row = await client.get_row(member_id)
    assert hot_row is not None and hot_row.archived is False

    await _finish_member(backend, member_id)
    completion = await in_memory_wait_for_batch(backend, batch_id, snooze_via_exception=False)
    assert (completion.total, completion.succeeded, completion.is_complete) == (1, 1, True)
    assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="live")
    assert await client.get_batch(batch_id) is None

    assert _archive_members(backend) == 1
    assert await client.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")
    assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")
    assert await client.get_batch(batch_id) is None
    archived_member = await taskq.get_row(member_id)
    assert archived_member is not None and archived_member.archived is True

    assert await backend.prune_old_batches(cutoff=_NOW + timedelta(hours=3)) == 0
    assert await taskq.lookup_batch(batch_id) == BatchMembersRetained(batch_id, tier="archive")

    backend.advance_clock_to(_NOW + timedelta(days=10))
    assert backend.expire_archived_jobs().total_deleted == 1
    assert await client.lookup_batch(batch_id) == BatchNotRetained(batch_id)
    assert await taskq.get_row(member_id) is None

    missing = new_uuid()
    assert await client.lookup_batch(missing) == BatchNotRetained(missing)
    assert await taskq.lookup_batch(missing) == BatchNotRetained(missing)
    with pytest.raises(EmptyBatchError):
        await in_memory_wait_for_batch(backend, missing)


@pytest.mark.parametrize("bounds", _INVALID_TIMEOUT_BOUNDS, ids=_INVALID_TIMEOUT_BOUND_IDS)
async def test_client_and_facade_reject_invalid_timeout_before_checkout(
    bounds: dict[str, object],
) -> None:
    backend = postgres_backend(RefusingPool("lookup_batch"))
    client = JobsClient(backend)
    taskq = TaskQ(dsn="postgresql://localhost/taskq")
    taskq._client = client  # pyright: ignore[reportPrivateUsage]  # Why: the open-client slot is what _require_open() returns.

    with pytest.raises(ValueError):
        await client.lookup_batch(new_uuid(), **bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.
    with pytest.raises(ValueError):
        await taskq.lookup_batch(new_uuid(), **bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


async def test_facade_lookup_batch_requires_an_open_client() -> None:
    taskq = TaskQ(dsn="postgresql://localhost/taskq")

    with pytest.raises(ClientNotOpenError):
        await taskq.lookup_batch(new_uuid())


async def test_jobs_client_lookup_batch_translates_a_missing_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _memory_backend()

    async def missing_schema(*_: object, **__: object) -> BatchLookup:
        raise asyncpg.exceptions.UndefinedTableError('relation "taskq.batches" does not exist')

    monkeypatch.setattr(backend, "lookup_batch", missing_schema)
    client = JobsClient(backend)

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await client.lookup_batch(new_uuid())

    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)

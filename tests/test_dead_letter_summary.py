"""Behavioural tests for ``Backend.dead_letter_summary`` without a database.

The in-memory twin's summary is the parity oracle the Postgres read is
compared against, so its own behaviour is pinned here: exact open depth and
truncation at the cap boundary, the oldest open episode's age against the
injected clock, closed episodes excluded, and an empty queue reporting no age
rather than ``0.0``. The bounds contract, both client faces, and the
schema-error translation are pinned here too; the Postgres implementation, its
plan, and the missing-table regimes live in
``tests/test_dead_letter_summary_pg.py``.
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError, fields
from datetime import timedelta

import asyncpg
import pytest

from taskq.client import JobsClient, TaskQ
from taskq.constants import DEAD_LETTER_DEPTH_SAMPLE_CAP
from taskq.dlq import DeadLetterEntry, DeadLetterFilter, DeadLetterSummary
from taskq.exceptions import ClientNotOpenError, SchemaNotMigratedError
from taskq.testing import FakeBackend, InMemoryBackend

from ._dlq_memory import START as _START
from ._dlq_memory import entry_for as _entry_for
from ._dlq_memory import failed_job as _failed_job
from ._dlq_memory import make_backend as _make_backend
from ._read_bounds import (
    INVALID_TIMEOUT_BOUND_IDS,
    INVALID_TIMEOUT_BOUNDS,
    AcquireTimeoutPool,
    RefusingPool,
    postgres_backend,
)

#: The oldest seeded episode's age, far enough from zero that a fabricated
#: ``0.0`` or a wrong subtraction cannot pass as it.
_OLDEST_AGE = timedelta(hours=3)


async def _open_entries(backend: InMemoryBackend) -> list[DeadLetterEntry]:
    page = await backend.list_dead_letters(DeadLetterFilter(), limit=1000)
    return page.entries


async def test_empty_queue_reports_no_open_age() -> None:
    """No open episode means no age: ``None``, never a fabricated ``0.0`` that
    would read as "one just arrived"."""
    summary = await _make_backend().dead_letter_summary()

    assert summary == DeadLetterSummary(
        installed=True,
        open_count=0,
        truncated=False,
        sample_cap=DEAD_LETTER_DEPTH_SAMPLE_CAP,
        oldest_open_age_seconds=None,
    )


async def test_counts_only_open_episodes_and_reports_the_oldest_age() -> None:
    """The summary describes the queue an operator still owes: a redriven or
    discarded episode is history, and the age is the oldest *open* arrival."""
    backend = _make_backend()
    oldest_source, _ = await _failed_job(backend)
    backend.advance_clock_to(_START + _OLDEST_AGE / 2)
    second_source, _ = await _failed_job(backend)
    backend.advance_clock_to(_START + _OLDEST_AGE)
    await _failed_job(backend)

    oldest = await _entry_for(backend, oldest_source)
    second = await _entry_for(backend, second_source)

    summary = await backend.dead_letter_summary()

    assert (summary.installed, summary.open_count, summary.truncated) == (True, 3, False)
    assert summary.oldest_open_age_seconds == pytest.approx(_OLDEST_AGE.total_seconds())

    # Closing the two older episodes moves the reported age to the remaining
    # open arrival: closed episodes contribute neither depth nor age.
    assert (await backend.redrive_dead_letter(oldest.dead_letter_id)).status == "redriven"
    assert (
        await backend.discard_dead_letters([second.dead_letter_id], reason="handled")
    ).dead_letter_ids == (second.dead_letter_id,)

    # Half an hour later the one remaining open arrival is the newest episode:
    # a stale age (the closed 3-hour-old one) or a fabricated 0.0 both fail.
    backend.advance_clock_to(_START + _OLDEST_AGE + timedelta(minutes=30))
    remaining = await backend.dead_letter_summary()

    assert (remaining.open_count, remaining.truncated) == (1, False)
    assert remaining.oldest_open_age_seconds == pytest.approx(30 * 60)


async def test_truncates_at_the_cap_boundary() -> None:
    """``open_count`` is exact up to the cap; one row past it the true depth is
    only known to be greater, so the report saturates at the cap and says so.
    The age stays exact when the depth is truncated."""
    backend = _make_backend()
    for offset in range(3):
        backend.advance_clock_to(_START + timedelta(minutes=offset))
        await _failed_job(backend)
    oldest = min(await _open_entries(backend), key=lambda entry: entry.entered_at)

    at_cap = await backend.dead_letter_summary(sample_cap=3)
    assert (at_cap.open_count, at_cap.truncated) == (3, False)
    assert at_cap.oldest_open_age_seconds == pytest.approx(
        (_START + timedelta(minutes=2) - oldest.entered_at).total_seconds()
    )

    over_cap = await backend.dead_letter_summary(sample_cap=2)
    assert (over_cap.open_count, over_cap.truncated, over_cap.sample_cap) == (2, True, 2)
    assert over_cap.oldest_open_age_seconds == at_cap.oldest_open_age_seconds


_INVALID_BOUNDS: list[dict[str, object]] = [
    {"sample_cap": 0},
    {"sample_cap": -1},
    {"sample_cap": True},
    {"sample_cap": 1.5},
    *INVALID_TIMEOUT_BOUNDS,
]
_INVALID_BOUND_IDS = [
    "sample_cap_zero",
    "sample_cap_negative",
    "sample_cap_bool",
    "sample_cap_float",
    *INVALID_TIMEOUT_BOUND_IDS,
]


@pytest.mark.parametrize("bounds", _INVALID_BOUNDS, ids=_INVALID_BOUND_IDS)
async def test_in_memory_rejects_invalid_bounds(bounds: dict[str, object]) -> None:
    """Both backends refuse the same bad request with ``ValueError``, so a
    caller sees one boundary contract whichever backend is behind the client."""
    with pytest.raises(ValueError):
        await _make_backend().dead_letter_summary(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


@pytest.mark.parametrize("bounds", _INVALID_BOUNDS, ids=_INVALID_BOUND_IDS)
async def test_postgres_rejects_invalid_bounds_before_pool_checkout(
    bounds: dict[str, object],
) -> None:
    """Postgres validation runs before the pool is touched, so a rejected
    request cannot leak or park a connection."""
    backend = postgres_backend(RefusingPool("dead_letter_summary"))

    with pytest.raises(ValueError):
        await backend.dead_letter_summary(**bounds)  # type: ignore[arg-type]  # Why: the invalid arguments are the point of the case.


async def test_dead_letter_summary_timeout_bounds_pool_acquisition() -> None:
    """A saturated pool must not park the DLQ read before its statement starts."""
    pool = AcquireTimeoutPool()
    backend = postgres_backend(pool)

    with pytest.raises(TimeoutError):
        await backend.dead_letter_summary(timeout=0.25)

    assert pool.seen_timeout == 0.25


def test_summary_is_a_frozen_slots_value_with_scalar_fields() -> None:
    """The snapshot is a value: no field can be mutated after the read and
    every field is an immutable scalar, so it cannot alias stored state."""
    summary = DeadLetterSummary(
        installed=True,
        open_count=3,
        truncated=False,
        sample_cap=10,
        oldest_open_age_seconds=1.5,
    )

    with pytest.raises(FrozenInstanceError):
        summary.open_count = 0  # type: ignore[misc]  # Why: the immutability refusal is the assertion.
    assert {field.name for field in fields(DeadLetterSummary)} == {
        "installed",
        "open_count",
        "truncated",
        "sample_cap",
        "oldest_open_age_seconds",
    }
    assert not hasattr(summary, "__dict__")


async def test_fake_backend_reports_an_installed_empty_queue() -> None:
    """The fake models a migrated backend holding no dead letters: its queue
    is present and empty, and the caller's cap is echoed back."""
    summary = await FakeBackend().dead_letter_summary(sample_cap=25)

    assert summary == DeadLetterSummary(
        installed=True,
        open_count=0,
        truncated=False,
        sample_cap=25,
        oldest_open_age_seconds=None,
    )


async def test_jobs_client_reaches_the_backend_read() -> None:
    """``JobsClient`` forwards the caller's bounds and returns the backend's
    summary, so the client seam is wired rather than re-derived."""
    backend = _make_backend()
    await _failed_job(backend)

    summary = await JobsClient(backend).dead_letter_summary(sample_cap=5, timeout=2.0)

    assert (summary.installed, summary.open_count, summary.truncated) == (True, 1, False)
    assert summary.sample_cap == 5
    assert summary.oldest_open_age_seconds == pytest.approx(0.0)


async def test_jobs_client_translates_a_missing_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unmigrated schema surfaces as the actionable setup error, with the
    driver's error preserved as the cause rather than masked as an empty
    queue."""
    backend = FakeBackend()

    async def missing_schema(**_: object) -> DeadLetterSummary:
        raise asyncpg.exceptions.UndefinedTableError(
            'relation "taskq.dead_letter_entries" does not exist'
        )

    monkeypatch.setattr(backend, "dead_letter_summary", missing_schema)
    client = JobsClient(backend)

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await client.dead_letter_summary()

    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)


async def test_taskq_dead_letter_summary_requires_an_open_client() -> None:
    taskq = TaskQ(dsn="postgresql://localhost/taskq")

    with pytest.raises(ClientNotOpenError):
        await taskq.dead_letter_summary()


async def test_taskq_dead_letter_summary_delegates_through_its_client() -> None:
    """``TaskQ`` delegates through its open client, so the facade carries the
    same summary as the underlying read."""
    backend = _make_backend()
    await _failed_job(backend)
    taskq = TaskQ(dsn="postgresql://localhost/taskq")
    taskq._client = JobsClient(backend)  # pyright: ignore[reportPrivateUsage]  # Why: the open-client slot is exactly what _require_open() returns; opening a real DSN is the PG suite's job.

    summary = await taskq.dead_letter_summary(sample_cap=7)

    assert summary.sample_cap == 7
    assert summary.open_count == 1


async def test_draining_the_queue_leaves_no_open_age() -> None:
    """A handled backlog drains to the same absent-age state it started in, so
    the summary cannot leave a stale age behind."""
    backend = _make_backend()
    await _failed_job(backend)
    entries = await _open_entries(backend)

    assert (await backend.dead_letter_summary()).open_count == 1
    assert (
        await backend.discard_dead_letters(
            [entry.dead_letter_id for entry in entries], reason="done"
        )
    ).dead_letter_ids == tuple(entry.dead_letter_id for entry in entries)

    drained = await backend.dead_letter_summary()

    assert (drained.open_count, drained.truncated) == (0, False)
    assert drained.oldest_open_age_seconds is None

"""InMemoryBackend dead-letter queue behaviour.

The twin's capture hangs off ``_JobStore``'s single write choke point, so
these tests drive the real writers (``mark_failed_or_retry``, ``retry_job``,
dispatch) and observe the queue through the public read/redrive/discard
surface. Workflow-owned rows are not representable here (``JobRow`` carries
no ``step_key``); that path is pinned against the real table in
``test_dlq_trigger_pg.py`` and the parity module.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta

from taskq._ids import new_uuid
from taskq.backend._protocol import ErrorInfo, JobId
from taskq.dlq import DeadLetterFilter
from taskq.testing._runner import archive_terminal_jobs

from ._dlq_memory import (
    START as _START,
)
from ._dlq_memory import (
    args as _args,
)
from ._dlq_memory import (
    entry_for as _entry_for,
)
from ._dlq_memory import (
    failed_job as _failed_job,
)
from ._dlq_memory import (
    make_backend as _make_backend,
)
from ._dlq_memory import (
    single_open_entry as _single_open_entry,
)


async def test_failure_captures_one_open_episode() -> None:
    backend = _make_backend()
    job_id, _ = await _failed_job(backend, metadata={"business": "keep"})

    entry = await _single_open_entry(backend)
    assert entry.source_job_id == job_id
    assert entry.original_status == "failed"
    assert entry.dlq_reason == "failed"
    assert entry.owner_kind == "vanilla"
    assert entry.has_batch_id is False
    assert entry.state == "open"


async def test_poison_and_batch_membership_are_classified() -> None:
    backend = _make_backend()
    await _failed_job(
        backend,
        metadata={"batch_id": str(new_uuid())},
        error_class="PayloadValidationError",
    )

    entry = await _single_open_entry(backend)
    assert entry.dlq_reason == "poison"
    assert entry.has_batch_id is True


async def test_source_retry_closes_the_episode() -> None:
    backend = _make_backend()
    job_id, _ = await _failed_job(backend)
    entry = await _single_open_entry(backend)

    assert await backend.retry_job(job_id) is True

    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None
    assert closed.state == "source_reopened"
    assert (await backend.list_dead_letters(DeadLetterFilter())).entries == []


async def test_second_failure_opens_a_new_episode() -> None:
    backend = _make_backend()
    job_id, _ = await _failed_job(backend)
    first = await _single_open_entry(backend)

    assert await backend.retry_job(job_id) is True
    worker_id = new_uuid()
    claimed = await backend.dispatch_batch(worker_id, ["default"], 10, timedelta(seconds=60))
    assert len(claimed) == 1
    await backend.mark_failed_or_retry(
        job_id,
        worker_id,
        ErrorInfo(error_class="ValueError", error_message="again", error_traceback=None),
        None,
        attempt=2,
        claim_epoch=2,
    )

    page = await backend.list_dead_letters(DeadLetterFilter(), limit=10)
    assert len(page.entries) == 1
    assert page.entries[0].dead_letter_id != first.dead_letter_id
    assert page.entries[0].source_attempt == 2


async def test_read_pages_and_filters() -> None:
    backend = _make_backend()
    ids: list[JobId] = []
    for step in range(3):
        backend.advance_clock_to(_START + timedelta(seconds=step))
        job_id, _ = await _failed_job(backend)
        ids.append(job_id)

    first = await backend.list_dead_letters(DeadLetterFilter(), limit=2)
    assert [entry.source_job_id for entry in first.entries] == [ids[2], ids[1]]
    assert first.next_cursor is not None
    second = await backend.list_dead_letters(DeadLetterFilter(), limit=2, cursor=first.next_cursor)
    assert [entry.source_job_id for entry in second.entries] == [ids[0]]
    assert second.next_cursor is None

    filtered = await backend.list_dead_letters(DeadLetterFilter(source_job_id=ids[1]), limit=10)
    assert [entry.source_job_id for entry in filtered.entries] == [ids[1]]


async def test_redrive_clones_and_replays_idempotently() -> None:
    backend = _make_backend()
    job_id, _ = await _failed_job(backend)
    entry = await _single_open_entry(backend)
    request_id = new_uuid()

    outcome = await backend.redrive_dead_letter(
        entry.dead_letter_id, request_id=request_id, actor_by="ops", max_attempts=4
    )
    replay = await backend.redrive_dead_letter(entry.dead_letter_id, request_id=request_id)

    assert outcome.status == "redriven"
    assert replay.status == "already_redriven"
    assert replay.redriven_job_id == outcome.redriven_job_id
    source = await backend.get(job_id)
    assert source is not None and source.status == "failed"
    assert outcome.redriven_job_id is not None
    clone = await backend.get(outcome.redriven_job_id)
    assert clone is not None
    assert clone.status == "pending"
    assert clone.attempt == 0
    assert clone.max_attempts == 4
    assert clone.assignment_routed is True
    assert clone.metadata["redriven_from_job_id"] == str(job_id)
    assert clone.metadata["dead_letter_id"] == str(entry.dead_letter_id)
    assert clone.idempotency_key is None
    closed = await backend.get_dead_letter(entry.dead_letter_id)
    assert closed is not None and closed.state == "redriven"


async def test_redrive_clones_an_archived_source() -> None:
    backend = _make_backend()
    source_id, _ = await _failed_job(backend)
    entry = await _single_open_entry(backend)
    backend.advance_clock_to(_START + timedelta(seconds=1))
    archived = archive_terminal_jobs(
        backend, retention=timedelta(0), archive_retention=timedelta(days=30)
    )
    assert archived.archived == 1

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "redriven"
    assert outcome.redriven_job_id is not None
    clone = await backend.get(outcome.redriven_job_id)
    assert clone is not None and clone.status == "pending" and clone.attempt == 0
    source = await backend.get(source_id)
    assert source is not None and source.archived is True and source.status == "failed"


async def test_redrive_refusals_and_unavailable_source() -> None:
    backend = _make_backend()
    batch_job, _ = await _failed_job(backend, metadata={"batch_id": str(new_uuid())})
    batch_entry = await _single_open_entry(backend)
    deadline_job, _ = await _failed_job(
        backend,
        retry_kind="indefinite",
        schedule_to_close=_START + timedelta(seconds=10),
    )
    backend.advance_clock_to(_START + timedelta(seconds=20))
    deadline_entry = await _entry_for(backend, deadline_job)
    missing_job, _ = await _failed_job(backend)
    missing_entry = await _entry_for(backend, missing_job)
    backend._jobs.pop(missing_job, None)  # pyright: ignore[reportPrivateUsage]  # Why: simulates the archive expiry that leaves only the entry.
    assert batch_entry.source_job_id == batch_job

    assert (
        await backend.redrive_dead_letter(batch_entry.dead_letter_id)
    ).status == "skipped_batch_member"
    assert (
        await backend.redrive_dead_letter(deadline_entry.dead_letter_id)
    ).status == "skipped_deadline_required"
    assert (
        await backend.redrive_dead_letter(
            deadline_entry.dead_letter_id, time_budget=timedelta(minutes=5)
        )
    ).status == "redriven"
    assert (
        await backend.redrive_dead_letter(missing_entry.dead_letter_id)
    ).status == "source_unavailable"


async def test_recorded_episode_mismatch_fails_closed() -> None:
    backend = _make_backend()
    await _failed_job(backend)
    entry = await _single_open_entry(backend)
    backend._dead_letters[entry.dead_letter_id] = replace(  # pyright: ignore[reportPrivateUsage]
        entry, source_attempt=entry.source_attempt + 1
    )

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "source_unavailable"
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_redrive_clears_only_an_elapsed_deadline() -> None:
    backend = _make_backend()
    expired_job, _ = await _failed_job(backend, schedule_to_close=_START + timedelta(seconds=10))
    future_job, _ = await _failed_job(backend, schedule_to_close=_START + timedelta(seconds=100))
    backend.advance_clock_to(_START + timedelta(seconds=20))

    expired = await backend.redrive_dead_letter(
        (await _entry_for(backend, expired_job)).dead_letter_id
    )
    future = await backend.redrive_dead_letter(
        (await _entry_for(backend, future_job)).dead_letter_id
    )

    expired_clone = await backend.get(expired.redriven_job_id)  # type: ignore[arg-type]
    future_clone = await backend.get(future.redriven_job_id)  # type: ignore[arg-type]
    assert expired_clone is not None and expired_clone.schedule_to_close is None
    assert future_clone is not None
    assert future_clone.schedule_to_close == _START + timedelta(seconds=100)


async def test_active_singleton_reports_skipped() -> None:
    backend = _make_backend()
    await _failed_job(backend, metadata={"singleton": True})
    await backend.enqueue(_args(metadata={"singleton": True}))
    entry = await _single_open_entry(backend)

    outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

    assert outcome.status == "skipped_singleton_active"
    still_open = await backend.get_dead_letter(entry.dead_letter_id)
    assert still_open is not None and still_open.state == "open"


async def test_redrive_wakes_only_subscribers_of_the_clone_queue() -> None:
    backend = _make_backend()
    await _failed_job(backend)
    entry = await _single_open_entry(backend)

    async with (
        backend.subscribe_wake(["default"]) as clone_queue_wake,
        backend.subscribe_wake(["unrelated"]) as unrelated_queue_wake,
    ):
        outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

        assert outcome.status == "redriven"
        assert clone_queue_wake.is_set()
        assert not unrelated_queue_wake.is_set()


async def test_redrive_after_actor_queue_move_wakes_the_current_assignment() -> None:
    backend = _make_backend()
    await _failed_job(backend)
    entry = await _single_open_entry(backend)
    backend.register_actor_config(actor="test_actor", queue="moved")

    async with backend.subscribe_wake(["moved"]) as current_queue_wake:
        outcome = await backend.redrive_dead_letter(entry.dead_letter_id)

        assert outcome.status == "redriven"
        assert current_queue_wake.is_set()

    claimed = await backend.dispatch_batch(new_uuid(), ["moved"], 10, timedelta(seconds=60))
    assert [job.id for job in claimed] == [outcome.redriven_job_id]


async def test_bulk_redrive_and_dry_run() -> None:
    backend = _make_backend()
    for _ in range(3):
        await _failed_job(backend)

    dry = await backend.redrive_dead_letters(
        DeadLetterFilter(), limit=10, batch_size=2, dry_run=True
    )
    assert [outcome.status for outcome in dry.outcomes] == ["would_redrive"] * 3
    assert len((await backend.list_dead_letters(DeadLetterFilter())).entries) == 3

    redriven = await backend.redrive_dead_letters(DeadLetterFilter(), limit=10, batch_size=2)
    assert redriven.redriven == 3
    assert (await backend.list_dead_letters(DeadLetterFilter())).entries == []


async def test_bulk_discard_closes_the_open_episodes() -> None:
    backend = _make_backend()
    for _ in range(2):
        await _failed_job(backend)
    entries = (await backend.list_dead_letters(DeadLetterFilter(), limit=10)).entries

    discard = await backend.discard_dead_letters(
        DeadLetterFilter(), reason="cleanup", actor_by="ops"
    )

    assert discard.discarded == 2
    assert discard.dead_letter_ids and len(entries) == 2
    for entry in entries:
        closed = await backend.get_dead_letter(entry.dead_letter_id)
        assert closed is not None and closed.state == "discarded"
        assert closed.closed_by == "ops"
    assert (await backend.list_dead_letters(DeadLetterFilter())).entries == []


async def test_discard_by_ids_and_prune_only_aged_closed() -> None:
    backend = _make_backend()
    await _failed_job(backend)
    closed_entry = await _single_open_entry(backend)
    await backend.discard_dead_letters(
        [closed_entry.dead_letter_id], reason="explicit", actor_by="ops"
    )

    # A second closed episode, closed inside the retention window: the prune
    # is a window, not "delete everything closed".
    await _failed_job(backend)
    recent_entry = await _single_open_entry(backend)
    backend.advance_clock_to(_START + timedelta(days=10) - timedelta(hours=1))
    await backend.discard_dead_letters(
        [recent_entry.dead_letter_id], reason="recent", actor_by="ops"
    )

    await _failed_job(backend)
    open_entry = await _single_open_entry(backend)
    backend.advance_clock_to(_START + timedelta(days=10))

    assert await backend.prune_closed_dead_letters(timedelta(days=1)) == 1
    assert await backend.prune_closed_dead_letters(timedelta(days=1)) == 0
    survivor = await backend.get_dead_letter(open_entry.dead_letter_id)
    assert survivor is not None and survivor.state == "open"
    recent_survivor = await backend.get_dead_letter(recent_entry.dead_letter_id)
    assert recent_survivor is not None and recent_survivor.state == "discarded"
    assert await backend.get_dead_letter(closed_entry.dead_letter_id) is None

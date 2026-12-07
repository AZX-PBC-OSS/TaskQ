"""JobsClient and TaskQ dead-letter operator surface.

The backends own the DLQ semantics — capture, refusal classification, cursor
logic, bounded batches — pinned in ``test_dlq_*.py``. This module pins the
client seam on top: the typed defaults on ``JobsClient``, the ``TaskQ``
facade's delegation, and end-to-end behaviour through the public client API
against the in-memory twin and real PostgreSQL (pagination traversal, open +
closed get, single and bulk redrive, idempotent ``request_id`` replay, hard
refusals, ``source_unavailable``, ``not_found`` / ``not_open``, discard by
ids and by filter, and ``dry_run`` without mutations).
"""

from __future__ import annotations

from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import asyncpg
import pytest
from pydantic import BaseModel

from taskq import JobFilter, TaskQ, actor
from taskq._ids import new_base62, new_uuid
from taskq.client import JobsClient
from taskq.dlq import DeadLetterEntry, DeadLetterFilter, DeadLetterPage, RedriveOutcome
from taskq.exceptions import SchemaNotMigratedError
from taskq.migrate import apply_pending
from taskq.testing.fixtures import JobsApp, ModulePgSchema
from taskq.testing.in_memory import InMemoryBackend
from taskq.worker._leader_shared import prune_terminal_jobs

from ._dlq_fixtures import (
    elapse_schedule_to_close,
    enqueue_and_claim,
    ensure_worker,
    fail_running_job,
    fresh_worker_id,
    stamp_terminal_status,
)
from ._dlq_fixtures import (
    failed_job as pg_failed_job,
)
from ._dlq_memory import (
    START as _START,
)
from ._dlq_memory import (
    args as _twin_args,
)
from ._dlq_memory import (
    entry_for as _entry_for,
)
from ._dlq_memory import (
    evict_hot_source_job as _evict_hot_source_job,
)
from ._dlq_memory import (
    failed_job as _failed_job,
)
from ._dlq_memory import (
    make_backend as _make_backend,
)

# ── In-memory twin: the client seam over the real in-memory writers ─────


def _client() -> tuple[InMemoryBackend, JobsClient]:
    backend = _make_backend()
    return backend, JobsClient(backend)


async def _seed_failed_entries(backend: InMemoryBackend, count: int) -> list[DeadLetterEntry]:
    """Seed *count* failed jobs through the twin's real writers, one entry each.

    The clock advances between seeds so ``entered_at`` (and therefore the
    newest-first page order) is deterministic.
    """
    entries: list[DeadLetterEntry] = []
    for n in range(count):
        backend.advance_clock_to(_START + timedelta(seconds=n + 1))
        source_id, _ = await _failed_job(backend)
        entries.append(await _entry_for(backend, source_id))
    return entries


class TestJobsClientInMemory:
    async def test_list_defaults_to_all_open_entries_and_traverses_the_cursor(self) -> None:
        backend, client = _client()
        entries = await _seed_failed_entries(backend, 3)

        first = await client.list_dead_letters(limit=2)
        assert [e.dead_letter_id for e in first.entries] == [
            entries[2].dead_letter_id,
            entries[1].dead_letter_id,
        ]
        assert first.next_cursor is not None

        second = await client.list_dead_letters(limit=2, cursor=first.next_cursor)
        assert [e.dead_letter_id for e in second.entries] == [entries[0].dead_letter_id]

    async def test_list_filters_narrow_the_page(self) -> None:
        backend, client = _client()
        poison_id, _ = await _failed_job(backend, error_class="PayloadValidationError")
        other_id, _ = await _failed_job(backend)
        assert other_id != poison_id

        page = await client.list_dead_letters(
            DeadLetterFilter(error_class="PayloadValidationError")
        )
        assert [e.source_job_id for e in page.entries] == [poison_id]

    async def test_get_answers_open_and_closed_episodes(self) -> None:
        backend, client = _client()
        source_id, _ = await _failed_job(backend)
        entry = await _entry_for(backend, source_id)

        open_entry = await client.get_dead_letter(entry.dead_letter_id)
        assert open_entry is not None and open_entry.state == "open"

        outcome = await client.redrive_dead_letter(entry.dead_letter_id, actor_by="ops")
        assert outcome.status == "redriven"

        closed = await client.get_dead_letter(entry.dead_letter_id)
        assert closed is not None
        assert closed.state == "redriven"
        assert closed.redriven_job_id == outcome.redriven_job_id
        assert closed.closed_by == "ops"

    async def test_get_unknown_id_returns_none(self) -> None:
        _backend, client = _client()
        assert await client.get_dead_letter(new_uuid()) is None

    async def test_get_returns_none_after_a_closed_episode_is_pruned(self) -> None:
        backend, client = _client()
        source_id, _ = await _failed_job(backend)
        entry = await _entry_for(backend, source_id)
        await client.discard_dead_letters([entry.dead_letter_id], reason="obsolete")
        assert await client.get_dead_letter(entry.dead_letter_id) is not None

        backend.advance_clock_to(_START + timedelta(days=91))
        assert await backend.prune_closed_dead_letters(timedelta(days=90)) == 1

        assert await client.get_dead_letter(entry.dead_letter_id) is None

    async def test_redrive_clones_the_source_and_replays_the_request_id(self) -> None:
        backend, client = _client()
        source_id, _ = await _failed_job(backend)
        entry = await _entry_for(backend, source_id)
        request_id = new_uuid()

        first = await client.redrive_dead_letter(
            entry.dead_letter_id, request_id=request_id, max_attempts=7
        )
        assert first.status == "redriven"
        assert first.redriven_job_id is not None
        assert first.redriven_job_id != source_id
        clone = await backend.get(first.redriven_job_id)
        assert clone is not None and clone.max_attempts == 7

        replay = await client.redrive_dead_letter(entry.dead_letter_id, request_id=request_id)
        assert replay.status == "already_redriven"
        assert replay.redriven_job_id == first.redriven_job_id

        # A different request id against the closed episode is not_open,
        # never a second clone.
        again = await client.redrive_dead_letter(entry.dead_letter_id, request_id=new_uuid())
        assert again.status == "not_open"

    async def test_redrive_refusals_report_and_leave_the_entry_open(self) -> None:
        backend, client = _client()

        # Batch member: the source carries a batch_id.
        batch_source, _ = await _failed_job(backend, metadata={"batch_id": str(new_uuid())})
        batch_entry = await _entry_for(backend, batch_source)
        assert (
            await client.redrive_dead_letter(batch_entry.dead_letter_id)
        ).status == "skipped_batch_member"

        # Indefinite retry whose deadline elapsed: refused without a budget,
        # redriven with one. The deadline is still future at claim time (the
        # twin refuses to claim an elapsed job) and the clock moves past it
        # before the redrive.
        backend.advance_clock_to(_START + timedelta(seconds=60))
        deadline_source, _ = await _failed_job(
            backend, retry_kind="indefinite", schedule_to_close=_START + timedelta(seconds=70)
        )
        backend.advance_clock_to(_START + timedelta(seconds=80))
        deadline_entry = await _entry_for(backend, deadline_source)
        assert (
            await client.redrive_dead_letter(deadline_entry.dead_letter_id)
        ).status == "skipped_deadline_required"

        # An active singleton for the actor blocks the clone: a live
        # (pending is enough) singleton row occupies the actor's slot.
        singleton_source, _ = await _failed_job(backend, metadata={"singleton": True})
        singleton_entry = await _entry_for(backend, singleton_source)
        await backend.enqueue(_twin_args(metadata={"singleton": True}))
        assert (
            await client.redrive_dead_letter(singleton_entry.dead_letter_id)
        ).status == "skipped_singleton_active"

        # With an explicit budget the same entry redrives (kept last: its
        # clone sits pending in the queue and would join any later dispatch).
        budgeted = await client.redrive_dead_letter(
            deadline_entry.dead_letter_id, time_budget=timedelta(minutes=5)
        )
        assert budgeted.status == "redriven"

        for refused in (batch_entry, singleton_entry):
            entry = await client.get_dead_letter(refused.dead_letter_id)
            assert entry is not None and entry.state == "open"

    async def test_redrive_source_unavailable_fails_closed(self) -> None:
        backend, client = _client()
        source_id, _ = await _failed_job(backend)
        entry = await _entry_for(backend, source_id)
        # Simulate the archive expiry that leaves only the entry (the
        # established private-seam pattern in test_dlq_in_memory.py).
        _evict_hot_source_job(backend, entry.source_job_id)

        outcome = await client.redrive_dead_letter(entry.dead_letter_id)

        assert outcome.status == "source_unavailable"
        assert outcome.redriven_job_id is None
        still_open = await client.get_dead_letter(entry.dead_letter_id)
        assert still_open is not None and still_open.state == "open"

    async def test_redrive_unknown_entry_reports_not_found(self) -> None:
        _backend, client = _client()
        assert (await client.redrive_dead_letter(new_uuid())).status == "not_found"

    async def test_bulk_redrive_and_dry_run(self) -> None:
        backend, client = _client()
        await _seed_failed_entries(backend, 2)
        entries_before = await client.list_dead_letters()
        jobs_before = await client.list(JobFilter(limit=10))

        rehearsal = await client.redrive_dead_letters(dry_run=True)
        assert rehearsal.dry_run is True
        assert {o.status for o in rehearsal.outcomes} == {"would_redrive"}
        assert (await client.list_dead_letters()).entries == entries_before.entries
        jobs_after = await client.list(JobFilter(limit=10))
        assert {row.id: row for row in jobs_after.jobs} == {row.id: row for row in jobs_before.jobs}

        result = await client.redrive_dead_letters()
        assert result.dry_run is False
        assert result.redriven == 2
        page = await client.list_dead_letters()
        assert page.entries == [] and page.next_cursor is None

    async def test_discard_by_ids_by_filter_and_dry_run(self) -> None:
        backend, client = _client()
        await _seed_failed_entries(backend, 2)
        page = await client.list_dead_letters()
        ids = [e.dead_letter_id for e in page.entries]

        before = await client.get_dead_letter(ids[0])
        assert before is not None
        rehearsal = await client.discard_dead_letters(
            [ids[0]], reason="not actionable", dry_run=True
        )
        assert rehearsal.dead_letter_ids == (ids[0],)
        assert rehearsal.dry_run is True
        assert await client.get_dead_letter(ids[0]) == before

        by_id = await client.discard_dead_letters([ids[0]], reason="not actionable", actor_by="ops")
        assert by_id.discarded == 1
        closed = await client.get_dead_letter(ids[0])
        assert closed is not None
        assert closed.state == "discarded"
        assert closed.close_reason == "not actionable"
        assert closed.closed_by == "ops"

        # ids[0] is closed, so the filtered bulk discard reaches only ids[1].
        by_filter = await client.discard_dead_letters(DeadLetterFilter(), reason="not actionable")
        assert by_filter.discarded == 1
        assert (await client.list_dead_letters()).entries == []


@pytest.mark.parametrize(
    "method",
    [
        "list_dead_letters",
        "get_dead_letter",
        "redrive_dead_letter",
        "redrive_dead_letters",
        "discard_dead_letters",
    ],
)
async def test_dlq_methods_translate_missing_schema_errors(method: str) -> None:
    backend = AsyncMock()
    getattr(backend, method).side_effect = asyncpg.exceptions.UndefinedTableError(
        'relation "taskq.dead_letter_entries" does not exist'
    )
    client = JobsClient(backend)
    entry_id = new_uuid()
    args = {
        "list_dead_letters": (),
        "get_dead_letter": (entry_id,),
        "redrive_dead_letter": (entry_id,),
        "redrive_dead_letters": (),
        "discard_dead_letters": ([entry_id],),
    }[method]
    kwargs = {"reason": "not actionable"} if method == "discard_dead_letters" else {}

    with pytest.raises(SchemaNotMigratedError) as exc_info:
        await getattr(client, method)(*args, **kwargs)

    assert isinstance(exc_info.value.__cause__, asyncpg.exceptions.UndefinedTableError)


# ── Real PostgreSQL: the client seam over the real backend ──────────────


async def _entry_for_source(client: JobsClient, source_job_id: UUID) -> DeadLetterEntry:
    """The open entry captured for *source_job_id*, via the client's list."""
    page = await client.list_dead_letters(limit=100)
    return next(e for e in page.entries if e.source_job_id == source_job_id)


@pytest.mark.integration
class TestJobsClientPostgres:
    async def test_list_traverses_the_keyset_cursor(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        sources = {await pg_failed_job(backend, worker_id) for _ in range(3)}

        everything = await client.list_dead_letters()
        ids = [e.dead_letter_id for e in everything.entries]
        assert {e.source_job_id for e in everything.entries} == sources

        first = await client.list_dead_letters(limit=2)
        assert len(first.entries) == 2
        assert first.next_cursor is not None
        second = await client.list_dead_letters(limit=2, cursor=first.next_cursor)
        assert [e.dead_letter_id for e in first.entries] + [
            e.dead_letter_id for e in second.entries
        ] == ids
        assert second.next_cursor is None

    async def test_get_redrive_replay_and_discard_end_to_end(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        source = await pg_failed_job(backend, worker_id)
        entry = await _entry_for_source(client, source)
        assert await client.get_dead_letter(entry.dead_letter_id) == entry

        request_id = new_uuid()
        outcome = await client.redrive_dead_letter(
            entry.dead_letter_id, request_id=request_id, actor_by="ops", max_attempts=7
        )
        assert outcome.status == "redriven"
        assert outcome.redriven_job_id is not None
        clone = await backend.get(outcome.redriven_job_id)
        assert clone is not None and clone.max_attempts == 7

        replay = await client.redrive_dead_letter(entry.dead_letter_id, request_id=request_id)
        assert replay.status == "already_redriven"
        assert replay.redriven_job_id == outcome.redriven_job_id
        different_request = await client.redrive_dead_letter(
            entry.dead_letter_id, request_id=new_uuid()
        )
        assert different_request.status == "not_open"

        closed = await client.get_dead_letter(entry.dead_letter_id)
        assert closed is not None and closed.state == "redriven"
        assert closed.closed_by == "ops"

    async def test_redrive_hard_refusals_never_clone(
        self, clean_jobs_app: JobsApp, module_pg_schema: ModulePgSchema
    ) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)

        # Batch member.
        batch_source = await pg_failed_job(
            backend, worker_id, metadata={"batch_id": str(new_uuid())}
        )
        batch_entry = await _entry_for_source(client, batch_source)
        assert (
            await client.redrive_dead_letter(batch_entry.dead_letter_id)
        ).status == "skipped_batch_member"

        # Workflow node: terminalised the way the engine does, carrying the
        # step_key that identifies it at capture time.
        flow_id = str(new_uuid())
        node_job = await enqueue_and_claim(
            backend, worker_id, metadata={"flow_id": flow_id}, fairness_key=flow_id
        )
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await stamp_terminal_status(
                conn, module_pg_schema.schema_name, node_job, step_key="ship"
            )
        finally:
            await conn.close()
        node_entry = await _entry_for_source(client, node_job)
        node = await client.redrive_dead_letter(node_entry.dead_letter_id)
        assert node.status == "skipped_workflow_owned"
        assert node.flow_id == flow_id
        assert node.step_key == "ship"

        # Indefinite retry with an elapsed deadline.
        deadline_job = await enqueue_and_claim(backend, worker_id, retry_kind="indefinite")
        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await elapse_schedule_to_close(conn, module_pg_schema.schema_name, deadline_job)
        finally:
            await conn.close()
        await fail_running_job(backend, deadline_job, worker_id)
        deadline_entry = await _entry_for_source(client, deadline_job)
        assert (
            await client.redrive_dead_letter(deadline_entry.dead_letter_id)
        ).status == "skipped_deadline_required"

        # Active singleton for the actor.
        singleton_source = await pg_failed_job(backend, worker_id, metadata={"singleton": True})
        singleton_entry = await _entry_for_source(client, singleton_source)
        await enqueue_and_claim(backend, worker_id, metadata={"singleton": True})
        assert (
            await client.redrive_dead_letter(singleton_entry.dead_letter_id)
        ).status == "skipped_singleton_active"

        # With an explicit budget the deadline entry redrives (kept last: the
        # clone sits pending in the queue and would join any later dispatch).
        budgeted = await client.redrive_dead_letter(
            deadline_entry.dead_letter_id, time_budget=timedelta(minutes=5)
        )
        assert budgeted.status == "redriven"

        for refused in (batch_entry, node_entry, singleton_entry):
            entry = await client.get_dead_letter(refused.dead_letter_id)
            assert entry is not None and entry.state == "open"

    async def test_source_unavailable_fails_closed(
        self, clean_jobs_app: JobsApp, module_pg_schema: ModulePgSchema
    ) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        job_id = await pg_failed_job(backend, worker_id)
        entry = await _entry_for_source(client, job_id)

        conn = await asyncpg.connect(module_pg_schema.pg_dsn)
        try:
            await prune_terminal_jobs(
                conn,
                retention_per_status={"failed": timedelta(0)},
                archive_retention=timedelta(days=30),
                schema=module_pg_schema.schema_name,
            )
            await conn.execute(
                f'DELETE FROM "{module_pg_schema.schema_name}".jobs_archive WHERE id = $1',  # noqa: S608
                job_id,
            )
        finally:
            await conn.close()

        outcome = await client.redrive_dead_letter(entry.dead_letter_id)

        assert outcome.status == "source_unavailable"
        still_open = await client.get_dead_letter(entry.dead_letter_id)
        assert still_open is not None and still_open.state == "open"

    async def test_not_found_on_missing_entry(self, clean_jobs_app: JobsApp) -> None:
        client = JobsClient(clean_jobs_app.backend)
        assert await client.get_dead_letter(new_uuid()) is None
        assert (await client.redrive_dead_letter(new_uuid())).status == "not_found"

    async def test_bulk_redrive_reports_each_entry(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        singleton_source = await pg_failed_job(backend, worker_id, metadata={"singleton": True})
        await enqueue_and_claim(backend, worker_id, metadata={"singleton": True})
        ordinary_source = await pg_failed_job(backend, worker_id)

        before = await client.list_dead_letters(limit=10)
        entry_by_source = {e.source_job_id: e.dead_letter_id for e in before.entries}
        assert entry_by_source[singleton_source] != entry_by_source[ordinary_source]

        result = await client.redrive_dead_letters(limit=2, batch_size=2)

        by_id = {o.dead_letter_id: o.status for o in result.outcomes}
        assert by_id[entry_by_source[ordinary_source]] == "redriven"
        assert by_id[entry_by_source[singleton_source]] == "skipped_singleton_active"
        assert result.redriven == 1

    async def test_bulk_redrive_dry_run_preserves_entries_and_jobs(
        self, clean_jobs_app: JobsApp
    ) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        await pg_failed_job(backend, worker_id)
        entries_before = await client.list_dead_letters()
        jobs_before = await client.list(JobFilter(limit=10))

        result = await client.redrive_dead_letters(dry_run=True)

        assert result.dry_run is True
        assert [outcome.status for outcome in result.outcomes] == ["would_redrive"]
        assert (await client.list_dead_letters()).entries == entries_before.entries
        jobs_after = await client.list(JobFilter(limit=10))
        assert {row.id: row for row in jobs_after.jobs} == {row.id: row for row in jobs_before.jobs}

    async def test_discard_by_filter_by_ids_and_dry_run(self, clean_jobs_app: JobsApp) -> None:
        backend = clean_jobs_app.backend
        client = JobsClient(backend)
        worker_id = fresh_worker_id()
        await ensure_worker(backend, worker_id)
        await pg_failed_job(backend, worker_id)
        other_job = await enqueue_and_claim(backend, worker_id)
        await fail_running_job(backend, other_job, worker_id, error_class="TypeError")

        entries_before = await client.list_dead_letters()
        rehearsal = await client.discard_dead_letters(
            DeadLetterFilter(error_class="ValueError"), reason="not actionable", dry_run=True
        )
        assert rehearsal.dry_run is True
        assert len(rehearsal.dead_letter_ids) == 1
        previewed = next(
            entry
            for entry in entries_before.entries
            if entry.dead_letter_id == rehearsal.dead_letter_ids[0]
        )
        assert await client.get_dead_letter(rehearsal.dead_letter_ids[0]) == previewed

        discarded = await client.discard_dead_letters(
            DeadLetterFilter(error_class="ValueError"), reason="not actionable", actor_by="ops"
        )
        assert discarded.discarded == 1
        closed = await client.get_dead_letter(discarded.dead_letter_ids[0])
        assert closed is not None
        assert closed.state == "discarded"
        assert closed.close_reason == "not actionable"
        assert closed.closed_by == "ops"

        remaining = await client.list_dead_letters()
        assert [e.error_class for e in remaining.entries] == ["TypeError"]
        by_id = await client.discard_dead_letters(
            [remaining.entries[0].dead_letter_id], reason="not actionable"
        )
        assert by_id.discarded == 1
        closed_by_id = await client.get_dead_letter(by_id.dead_letter_ids[0])
        assert closed_by_id is not None and closed_by_id.state == "discarded"
        assert (await client.list_dead_letters()).entries == []


# ── TaskQ facade ────────────────────────────────────────────────────────


def _mock_taskq() -> tuple[TaskQ, MagicMock]:
    """A TaskQ whose JobsClient is a mock, capturing forwarded arguments.

    The seam pattern of test_taskq_facade_batch.py: the facade's contract is
    "thread the call through _require_open() to JobsClient verbatim"; the
    JobsClient-side behaviour is covered above against both backends.
    """
    mock_jobs = MagicMock(spec=JobsClient)
    for method in (
        "list_dead_letters",
        "get_dead_letter",
        "redrive_dead_letter",
        "redrive_dead_letters",
        "discard_dead_letters",
    ):
        setattr(mock_jobs, method, AsyncMock())
    tq = object.__new__(TaskQ)
    tq._client = mock_jobs  # pyright: ignore[reportAttributeAccessIssue]
    return tq, mock_jobs


async def test_taskq_forwards_list_dead_letters_verbatim() -> None:
    tq, jobs = _mock_taskq()
    page = DeadLetterPage(entries=[], next_cursor=None)
    jobs.list_dead_letters.return_value = page

    result = await tq.list_dead_letters(limit=5, cursor="token")

    assert result is page
    call = jobs.list_dead_letters.await_args
    # The facade forwards `filters` verbatim; JobsClient owns the default.
    assert call.args[0] is None
    assert call.kwargs == {"limit": 5, "cursor": "token"}


async def test_taskq_forwards_filter_object_unchanged() -> None:
    tq, jobs = _mock_taskq()
    filters = DeadLetterFilter(actor="ops")
    jobs.list_dead_letters.return_value = DeadLetterPage(entries=[], next_cursor=None)

    await tq.list_dead_letters(filters)

    assert jobs.list_dead_letters.await_args.args[0] is filters


async def test_taskq_forwards_get_dead_letter() -> None:
    tq, jobs = _mock_taskq()
    entry_id = new_uuid()
    jobs.get_dead_letter.return_value = None

    assert await tq.get_dead_letter(entry_id) is None
    jobs.get_dead_letter.assert_awaited_once_with(entry_id)


async def test_taskq_forwards_redrive_dead_letter() -> None:
    tq, jobs = _mock_taskq()
    entry_id = new_uuid()
    request_id = new_uuid()
    outcome = RedriveOutcome(dead_letter_id=entry_id, status="redriven")
    jobs.redrive_dead_letter.return_value = outcome

    result = await tq.redrive_dead_letter(
        entry_id,
        request_id=request_id,
        actor_by="ops",
        max_attempts=7,
        time_budget=timedelta(minutes=5),
    )

    assert result is outcome
    jobs.redrive_dead_letter.assert_awaited_once_with(
        entry_id,
        request_id=request_id,
        actor_by="ops",
        max_attempts=7,
        time_budget=timedelta(minutes=5),
    )


async def test_taskq_forwards_bulk_redrive() -> None:
    tq, jobs = _mock_taskq()
    filters = DeadLetterFilter(queue="bulk")
    jobs.redrive_dead_letters.return_value = MagicMock()

    await tq.redrive_dead_letters(filters, limit=3, batch_size=2, dry_run=True)

    call = jobs.redrive_dead_letters.await_args
    assert call.args[0] is filters
    # Only the caller-supplied arguments are pinned; how the facade treats
    # the unsupplied optional kwargs (omitted or None) is its own detail.
    assert call.kwargs.get("limit") == 3
    assert call.kwargs.get("batch_size") == 2
    assert call.kwargs.get("dry_run") is True


async def test_taskq_forwards_discard() -> None:
    tq, jobs = _mock_taskq()
    ids = [new_uuid(), new_uuid()]
    jobs.discard_dead_letters.return_value = MagicMock()

    await tq.discard_dead_letters(ids, reason="not actionable", actor_by="ops")

    call = jobs.discard_dead_letters.await_args
    assert call.args[0] == ids
    assert call.kwargs.get("reason") == "not actionable"
    assert call.kwargs.get("actor_by") == "ops"


async def test_taskq_dlq_methods_before_open_raise_runtime_error() -> None:
    tq = TaskQ(dsn="postgresql://u:p@localhost:5432/db", schema="whatever")
    entry_id = new_uuid()
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.list_dead_letters()
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.get_dead_letter(entry_id)
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.redrive_dead_letter(entry_id)
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.redrive_dead_letters()
    with pytest.raises(RuntimeError, match=r"tq\.open"):
        await tq.discard_dead_letters([entry_id], reason="x")


_SCHEMA_LABEL = f"tcd_{new_base62()}".lower()


class _DlqPayload(BaseModel):
    value: int = 0


@actor(name="tcd_dlq_actor")
async def _dlq_actor(_payload: _DlqPayload) -> None:
    pass


async def _migrate_schema(pg_dsn: str, schema: str) -> None:
    """Drop and re-apply the schema so ``TaskQ(dsn=...)`` opens against it."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await apply_pending(conn, schema=schema)
    finally:
        await conn.close()


@pytest.mark.integration
class TestTaskQAgainstPostgres:
    """The facade's DLQ methods through a real open TaskQ: the full chain
    ``TaskQ → _require_open → JobsClient → PostgresBackend``."""

    async def test_dlq_operations_end_to_end(self, pg_dsn: str) -> None:
        await _migrate_schema(pg_dsn, _SCHEMA_LABEL)
        async with TaskQ(dsn=pg_dsn, schema=_SCHEMA_LABEL) as tq:
            # Enqueue through the facade; terminalise through the jobs table
            # (the seam every writer's final statement shares, so the DLQ
            # capture trigger sees it) — TaskQ is a client surface and owns
            # no dispatcher to claim jobs with.
            sources = [
                (await tq.enqueue(_dlq_actor, _DlqPayload(value=n))).job_id for n in range(3)
            ]
            conn = await asyncpg.connect(pg_dsn)
            try:
                for job_id in sources:
                    await stamp_terminal_status(conn, _SCHEMA_LABEL, job_id)
            finally:
                await conn.close()

            page = await tq.list_dead_letters()
            assert {e.source_job_id for e in page.entries} == set(sources)
            entry = next(e for e in page.entries if e.source_job_id == sources[0])

            request_id = new_uuid()
            outcome = await tq.redrive_dead_letter(
                entry.dead_letter_id, request_id=request_id, actor_by="ops"
            )
            assert outcome.status == "redriven"
            assert outcome.redriven_job_id is not None

            replay = await tq.redrive_dead_letter(entry.dead_letter_id, request_id=request_id)
            assert replay.status == "already_redriven"
            assert replay.redriven_job_id == outcome.redriven_job_id

            closed = await tq.get_dead_letter(entry.dead_letter_id)
            assert closed is not None and closed.state == "redriven"

            third_entry = next(e for e in page.entries if e.source_job_id == sources[2])
            discarded = await tq.discard_dead_letters(
                [third_entry.dead_letter_id], reason="not actionable"
            )
            assert discarded.discarded == 1

            bulk = await tq.redrive_dead_letters()
            assert bulk.redriven == 1
            assert (await tq.list_dead_letters()).entries == []

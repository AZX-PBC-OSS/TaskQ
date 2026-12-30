"""Dead-letter queue implementation for :class:`InMemoryBackend`.

The mirror's capture seam is the store, not the individual writers:
``_JobStore.__setitem__`` is the single choke point every row write shares,
so the twin observes the same "status moved into/out of failed|crashed"
transition the PG trigger observes, no matter which writer (terminal write,
sweep, dispatch retry, admin retry) produced it. That parity is the point of
the twin; hanging capture off each writer would drift the moment a new
writer lands.

The mirror models vanilla jobs only: ``JobRow`` carries no ``step_key``, so
a workflow node is not representable in the in-memory backend. Workflow
owner-kind capture and the ``skipped_workflow_owned`` refusal are therefore
PG-only, exercised against the real table. Every other status, reason,
redrive and refusal path is shared and pinned by the cross-backend parity
tests.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

from taskq._ids import new_job_id, new_uuid
from taskq._json import sanitize_nul_str, sanitize_surrogates
from taskq.backend._protocol import (
    CancelPhase,
    JobId,
    JobRow,
    validate_dead_letter_summary_bounds,
)
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend.statemachine import ACTIVE_STATUSES
from taskq.constants import validate_positive
from taskq.dlq import (
    REDRIVE_METADATA_STRIP_KEYS,
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
    RedriveSourceFacts,
    classify_dead_letter_reason,
    classify_redrive_refusal,
    decode_dead_letter_cursor,
    encode_dead_letter_cursor,
    validate_redrive_arguments,
)
from taskq.exceptions import QueueRetiringError

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "_dead_letter_summary",
    "_discard_dead_letters",
    "_get_dead_letter",
    "_list_dead_letters",
    "_prune_closed_dead_letters",
    "_redrive_dead_letter",
    "_redrive_dead_letters",
    "capture_transition",
]

#: Metadata keys owned by a finished episode are shared with the PG clone
#: renderer through ``REDRIVE_METADATA_STRIP_KEYS`` so the two cannot drift.
_TERMINAL_DEAD_LETTER_STATUSES = frozenset({"failed", "crashed"})


def _is_terminal_dead_letter(status: str) -> bool:
    return status in _TERMINAL_DEAD_LETTER_STATUSES


def _reopen(backend: InMemoryBackend, source_job_id: JobId) -> None:
    dlq_id = backend._dead_letter_open_by_source.pop(source_job_id, None)  # pyright: ignore[reportPrivateUsage]  # Why: co-located module functions own the twin's storage exactly as testing/_terminal.py does.
    if dlq_id is None:
        return
    entry = backend._dead_letters[dlq_id]  # pyright: ignore[reportPrivateUsage]
    backend._dead_letters[dlq_id] = replace(  # pyright: ignore[reportPrivateUsage]
        entry,
        state="source_reopened",
        closed_at=backend._clock.now(),  # pyright: ignore[reportPrivateUsage]
        close_reason="source_reopened",
    )


def _capture(backend: InMemoryBackend, old: JobRow | None, new: JobRow) -> None:
    """Observe one row write and record its dead-letter transition.

    ``old is None`` is an INSERT; the PG trigger is ``AFTER UPDATE`` only,
    so a row born terminal (a fixture, a direct seed) intentionally creates
    no entry on either backend.
    """
    if old is None:
        return
    was_terminal = _is_terminal_dead_letter(old.status)
    is_terminal = _is_terminal_dead_letter(new.status)
    if was_terminal:
        if not is_terminal:
            _reopen(backend, new.id)
        return
    if not is_terminal:
        return
    if new.id in backend._dead_letter_open_by_source:  # pyright: ignore[reportPrivateUsage]
        # One open episode per source, the partial unique index's contract.
        return

    now = backend._clock.now()  # pyright: ignore[reportPrivateUsage]
    flow_value = new.metadata.get("flow_id")
    entry = DeadLetterEntry(
        dead_letter_id=new_uuid(),
        source_job_id=new.id,
        source_attempt=new.attempt,
        source_finished_at=new.finished_at,
        actor=new.actor,
        queue=new.queue,
        error_class=new.error_class,
        original_status=new.status,  # type: ignore[arg-type]  # Why: _is_terminal_dead_letter narrowed it to failed|crashed above.
        dlq_reason=classify_dead_letter_reason(
            error_class=new.error_class,
            status=new.status,  # type: ignore[arg-type]  # Why: narrowed above.
            retry_kind=new.retry_kind,
            attempt=new.attempt,
            max_attempts=new.max_attempts,
        ),
        owner_kind="vanilla",
        flow_id=None if flow_value is None else str(flow_value),
        step_key=None,
        has_batch_id="batch_id" in new.metadata,
        entered_at=now,
        state="open",
    )
    backend._dead_letters[entry.dead_letter_id] = entry  # pyright: ignore[reportPrivateUsage]
    backend._dead_letter_open_by_source[new.id] = entry.dead_letter_id  # pyright: ignore[reportPrivateUsage]


def capture_transition(backend: InMemoryBackend, old: JobRow | None, new: JobRow) -> None:
    """Public-to-the-package name used by ``_JobStore``'s write hook."""
    _capture(backend, old, new)


def _matches(entry: DeadLetterEntry, filters: DeadLetterFilter) -> bool:
    if filters.actor is not None and entry.actor != filters.actor:
        return False
    if filters.queue is not None and entry.queue != filters.queue:
        return False
    if filters.error_class is not None and entry.error_class != filters.error_class:
        return False
    if filters.dlq_reason is not None and entry.dlq_reason != filters.dlq_reason:
        return False
    if filters.owner_kind is not None and entry.owner_kind != filters.owner_kind:
        return False
    return not (filters.source_job_id is not None and entry.source_job_id != filters.source_job_id)


def _open_entries(
    backend: InMemoryBackend,
    filters: DeadLetterFilter,
) -> list[DeadLetterEntry]:
    entries = [
        entry
        for entry in backend._dead_letters.values()  # pyright: ignore[reportPrivateUsage]
        if entry.state == "open" and _matches(entry, filters)
    ]
    entries.sort(key=lambda entry: (entry.entered_at, entry.dead_letter_id), reverse=True)
    return entries


def _page(
    entries: list[DeadLetterEntry],
    *,
    cursor: str | None,
    take: int,
) -> list[DeadLetterEntry]:
    if cursor is not None:
        cursor_ts, cursor_id = decode_dead_letter_cursor(cursor)
        entries = [
            entry
            for entry in entries
            if (entry.entered_at, entry.dead_letter_id) < (cursor_ts, cursor_id)
        ]
    return entries[:take]


async def _list_dead_letters(
    self: InMemoryBackend,
    filters: DeadLetterFilter,
    *,
    limit: int,
    cursor: str | None,
) -> DeadLetterPage:
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")
    entries = _page(_open_entries(self, filters), cursor=cursor, take=limit)
    next_cursor = (
        encode_dead_letter_cursor(entries[-1].entered_at, entries[-1].dead_letter_id)
        if entries and len(entries) == limit
        else None
    )
    return DeadLetterPage(entries=list(entries), next_cursor=next_cursor)


async def _get_dead_letter(self: InMemoryBackend, dead_letter_id: UUID) -> DeadLetterEntry | None:
    return self._dead_letters.get(dead_letter_id)


async def _dead_letter_summary(
    self: InMemoryBackend,
    *,
    sample_cap: int,
    timeout: float,  # noqa: ASYNC109  # Why: mirrors the protocol signature, whose deadline the Postgres read turns into a server-side statement bound; the mirror has no round trip to bound.
) -> DeadLetterSummary:
    """Bounded open-queue snapshot, exact parity with the Postgres read.

    The mirror keeps every episode (open and closed) in one dict, so the
    summary counts the open members exactly and takes the oldest open
    ``entered_at`` from the same population. The age is measured against the
    injected clock, the instant the episodes' ``entered_at`` was stamped
    from; an empty open set answers ``None``, never a fabricated ``0.0``.
    """
    validate_dead_letter_summary_bounds(sample_cap=sample_cap, timeout=timeout)
    depth = 0
    oldest_entered_at: datetime | None = None
    for entry in self._dead_letters.values():  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; this is the backend's own episode store.
        if entry.state != "open":
            continue
        depth += 1
        if oldest_entered_at is None or entry.entered_at < oldest_entered_at:
            oldest_entered_at = entry.entered_at
    truncated = depth > sample_cap
    return DeadLetterSummary(
        installed=True,
        open_count=sample_cap if truncated else depth,
        truncated=truncated,
        sample_cap=sample_cap,
        oldest_open_age_seconds=(
            None
            if oldest_entered_at is None
            else (self._clock.now() - oldest_entered_at).total_seconds()
        ),
    )


def _source_row(self: InMemoryBackend, source_job_id: JobId) -> JobRow | None:
    row = self._jobs.get(source_job_id)
    if row is not None:
        return row
    archived = self._archive.get(source_job_id)
    return None if archived is None else archived.row


def _clone_metadata(source: JobRow, entry: DeadLetterEntry) -> dict[str, object]:
    metadata = {
        key: value
        for key, value in source.metadata.items()
        if key not in REDRIVE_METADATA_STRIP_KEYS
    }
    metadata["redriven_from_job_id"] = str(source.id)
    metadata["dead_letter_id"] = str(entry.dead_letter_id)
    return metadata


def _build_clone(
    self: InMemoryBackend,
    source: JobRow,
    entry: DeadLetterEntry,
    *,
    max_attempts: int | None,
    time_budget: timedelta | None,
    now: datetime,
) -> JobRow:
    resolved_attempts = max_attempts
    if resolved_attempts is None:
        config = self._actor_configs_meta.get(source.actor)  # pyright: ignore[reportPrivateUsage]
        resolved_attempts = config.max_attempts if config is not None else source.max_attempts
    if time_budget is not None:
        deadline = now + time_budget
    elif source.schedule_to_close is not None and source.schedule_to_close <= now:
        deadline = None
    else:
        deadline = source.schedule_to_close
    return replace(
        source,
        id=new_job_id(),
        payload=dict(source.payload),
        status="pending",
        attempt=0,
        max_attempts=resolved_attempts,
        scheduled_at=now,
        created_at=now,
        started_at=None,
        finished_at=None,
        last_heartbeat_at=None,
        locked_by_worker=None,
        lock_expires_at=None,
        cancel_requested_at=None,
        cancel_phase=CancelPhase.NONE,
        error_class=None,
        error_message=None,
        error_traceback=None,
        result=None,
        result_size_bytes=None,
        result_expires_at=None,
        progress_state={},
        progress_seq=0,
        idempotency_key=None,
        idempotency_scope="",
        trace_id=None,
        span_id=None,
        metadata=_clone_metadata(source, entry),
        schedule_to_close=deadline,
        assignment_routed=True,
        claim_epoch=0,
        archived=False,
        parent_id=None,
        snooze_count=0,
        rate_limit_blocked_count=0,
        interrupt_count=0,
    )


def _redrive_entry(
    self: InMemoryBackend,
    entry: DeadLetterEntry,
    *,
    request_id: UUID | None,
    actor_by: str | None,
    max_attempts: int | None,
    time_budget: timedelta | None,
    dry_run: bool,
) -> RedriveOutcome:
    source = _source_row(self, entry.source_job_id)
    if source is None:
        return RedriveOutcome(dead_letter_id=entry.dead_letter_id, status="source_unavailable")
    if source.attempt != entry.source_attempt or source.finished_at != entry.source_finished_at:
        return RedriveOutcome(dead_letter_id=entry.dead_letter_id, status="source_unavailable")

    now = self._clock.now()
    refusal = classify_redrive_refusal(
        entry,
        RedriveSourceFacts(
            step_key=entry.step_key,
            has_batch_id="batch_id" in source.metadata,
            retry_kind=source.retry_kind,
            deadline_elapsed=(
                source.schedule_to_close is not None and source.schedule_to_close <= now
            ),
        ),
        time_budget=time_budget,
    )
    if refusal is not None:
        return refusal
    if dry_run:
        return RedriveOutcome(dead_letter_id=entry.dead_letter_id, status="would_redrive")

    # A clone is assignment-routed on INSERT, so its effective target is the
    # actor's current queue when no durable override pins it. The placement
    # fence must refuse that target, not merely the source placement label.
    config = self._actor_configs_meta.get(source.actor)  # pyright: ignore[reportPrivateUsage]
    target_queue = effective_routing_queue(
        source.queue,
        source.queue_override,
        assignment_routed=True,
        actor_queue=config.queue if config is not None else None,
    )
    if target_queue in self._retiring_queues:  # pyright: ignore[reportPrivateUsage]  # Why: co-located mirror of queues.retiring_at (see _runner.set_queue_retiring).
        raise QueueRetiringError(target_queue)

    clone = _build_clone(
        self,
        source,
        entry,
        max_attempts=max_attempts,
        time_budget=time_budget,
        now=now,
    )
    if clone.metadata.get("singleton") is True and any(
        row.actor == clone.actor
        and row.status in ACTIVE_STATUSES
        and row.metadata.get("singleton") is True
        for row in self._jobs.values()  # pyright: ignore[reportPrivateUsage]
    ):
        return RedriveOutcome(
            dead_letter_id=entry.dead_letter_id,
            status="skipped_singleton_active",
        )

    self._jobs[clone.id] = clone  # pyright: ignore[reportPrivateUsage]
    self._dead_letter_open_by_source.pop(source.id, None)  # pyright: ignore[reportPrivateUsage]
    self._dead_letters[entry.dead_letter_id] = replace(  # pyright: ignore[reportPrivateUsage]
        entry,
        state="redriven",
        redriven_job_id=clone.id,
        request_id=request_id,
        closed_at=now,
        closed_by=actor_by,
        close_reason="redriven",
    )
    # Both the production insert trigger and the moved-clone fallback wake
    # only the effective route (override target, or the actor's current
    # assignment when the override is absent), never the placement label.
    config = self._actor_configs_meta.get(clone.actor)  # pyright: ignore[reportPrivateUsage]
    effective_queue = effective_routing_queue(
        clone.queue,
        clone.queue_override,
        assignment_routed=clone.assignment_routed,
        actor_queue=config.queue if config is not None else None,
    )
    wake_queues = {effective_queue}
    for event, queues in self._wake_queues.items():  # pyright: ignore[reportPrivateUsage]
        matched = wake_queues if queues is None else (queues & wake_queues)
        if matched:
            notify_queue = getattr(event, "notify_queue", None)
            if callable(notify_queue):
                for q in matched:
                    notify_queue(q)
            else:
                event.set()
    return RedriveOutcome(
        dead_letter_id=entry.dead_letter_id,
        status="redriven",
        redriven_job_id=clone.id,
    )


async def _redrive_dead_letter(
    self: InMemoryBackend,
    dead_letter_id: UUID,
    *,
    request_id: UUID | None = None,
    actor_by: str | None = None,
    max_attempts: int | None = None,
    time_budget: timedelta | None = None,
) -> RedriveOutcome:
    validate_redrive_arguments(max_attempts=max_attempts, time_budget=time_budget)
    entry = self._dead_letters.get(dead_letter_id)  # pyright: ignore[reportPrivateUsage]
    if entry is None:
        return RedriveOutcome(dead_letter_id=dead_letter_id, status="not_found")
    if entry.state == "redriven":
        if request_id is not None and entry.request_id == request_id:
            return RedriveOutcome(
                dead_letter_id=dead_letter_id,
                status="already_redriven",
                redriven_job_id=entry.redriven_job_id,
            )
        return RedriveOutcome(dead_letter_id=dead_letter_id, status="not_open")
    if entry.state != "open":
        return RedriveOutcome(dead_letter_id=dead_letter_id, status="not_open")
    return _redrive_entry(
        self,
        entry,
        request_id=request_id,
        actor_by=actor_by,
        max_attempts=max_attempts,
        time_budget=time_budget,
        dry_run=False,
    )


async def _redrive_dead_letters(
    self: InMemoryBackend,
    filters: DeadLetterFilter,
    *,
    limit: int = 100,
    batch_size: int = 100,
    request_id: UUID | None = None,
    actor_by: str | None = None,
    max_attempts: int | None = None,
    time_budget: timedelta | None = None,
    dry_run: bool = False,
) -> RedriveBatchResult:
    validate_positive("limit", limit)
    validate_positive("batch_size", batch_size)
    validate_redrive_arguments(max_attempts=max_attempts, time_budget=time_budget)

    outcome_by_id: dict[UUID, RedriveOutcome] = {}
    remaining = limit
    cursor: str | None = None
    while remaining > 0:
        take = min(batch_size, remaining)
        page = _page(_open_entries(self, filters), cursor=cursor, take=take)
        for entry in page:
            outcome_by_id[entry.dead_letter_id] = _redrive_entry(
                self,
                entry,
                request_id=request_id,
                actor_by=actor_by,
                max_attempts=max_attempts,
                time_budget=time_budget,
                dry_run=dry_run,
            )
        remaining -= len(page)
        if len(page) < take:
            break
        last = page[-1]
        cursor = encode_dead_letter_cursor(last.entered_at, last.dead_letter_id)
    return RedriveBatchResult(outcomes=tuple(outcome_by_id.values()), dry_run=dry_run)


async def _discard_dead_letters(
    self: InMemoryBackend,
    target: DeadLetterFilter | Sequence[UUID],
    *,
    reason: str,
    actor_by: str | None = None,
    limit: int = 100,
    batch_size: int = 100,
    dry_run: bool = False,
) -> DiscardBatchResult:
    validate_positive("limit", limit)
    validate_positive("batch_size", batch_size)
    # Mirror the PG text boundary: a lone surrogate is escaped to its visible
    # form and a NUL is stored as the visible \x00 escape, so both backends
    # persist the same reason for the same caller input.
    safe_reason = sanitize_nul_str(sanitize_surrogates(reason))
    explicit_ids: set[UUID] | None = None
    if isinstance(target, DeadLetterFilter):
        filters = target
    else:
        explicit_ids = set(target)
        filters = DeadLetterFilter()
        if not explicit_ids:
            return DiscardBatchResult(dead_letter_ids=(), dry_run=dry_run)

    now = self._clock.now()
    discarded: list[UUID] = []
    remaining = limit
    cursor: str | None = None
    base_entries = _open_entries(self, filters)
    if explicit_ids is not None:
        base_entries = [entry for entry in base_entries if entry.dead_letter_id in explicit_ids]
    while remaining > 0:
        take = min(batch_size, remaining)
        page = _page(base_entries, cursor=cursor, take=take)
        for entry in page:
            if not dry_run:
                self._dead_letters[entry.dead_letter_id] = replace(  # pyright: ignore[reportPrivateUsage]
                    entry,
                    state="discarded",
                    closed_at=now,
                    closed_by=actor_by,
                    close_reason=safe_reason,
                )
                self._dead_letter_open_by_source.pop(entry.source_job_id, None)  # pyright: ignore[reportPrivateUsage]
            discarded.append(entry.dead_letter_id)
        remaining -= len(page)
        if len(page) < take:
            break
        last = page[-1]
        cursor = encode_dead_letter_cursor(last.entered_at, last.dead_letter_id)
    return DiscardBatchResult(dead_letter_ids=tuple(discarded), dry_run=dry_run)


async def _prune_closed_dead_letters(
    self: InMemoryBackend,
    retention: timedelta,
    *,
    batch_size: int = 1000,
) -> int:
    validate_positive("batch_size", batch_size)
    if retention < timedelta(0):
        raise ValueError(f"retention must not be negative, got {retention!r}")
    cutoff = self._clock.now() - retention
    # Prune readiness mirrors the production backend's: a 'redriven' episode
    # whose source row is still queued stays however old it is, because it is
    # the record retry_job's redriven-source guard reads. Eligibility is
    # filtered before the batch is taken, so retained rows can never fill the
    # window and starve the older rows behind them.
    doomed: list[tuple[datetime, DeadLetterEntry]] = sorted(
        (
            (entry.closed_at, entry)
            for entry in self._dead_letters.values()  # pyright: ignore[reportPrivateUsage]
            if entry.state != "open"
            and entry.closed_at is not None
            and entry.closed_at < cutoff
            and not (entry.state == "redriven" and entry.source_job_id in self._jobs)  # pyright: ignore[reportPrivateUsage]
        ),
        key=lambda pair: pair[0],
    )[:batch_size]
    for _, entry in doomed:
        self._dead_letters.pop(entry.dead_letter_id, None)  # pyright: ignore[reportPrivateUsage]
    return len(doomed)

"""In-memory parity helpers for queue retirement status and override retargeting.

The SQL implementation lives in :mod:`taskq.queue_retirement`; these helpers
mirror its cap semantics, validation, and state transitions over the test
backend's job and actor-config stores without importing the driver-bound
operator module.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from typing import TYPE_CHECKING

import structlog

from taskq.backend._protocol import JobId, JobRow
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.constants import (
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    validate_positive,
)
from taskq.exceptions import QueueRetiringError
from taskq.queue_retirement import (
    QUEUE_RETIREMENT_BLOCKER_CAP,
    OverrideRetargetResult,
    QueueRetirementStatus,
    normalize_status_queue_filter,
    validate_retarget_arguments,
)

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "_queue_retirement_status",
    "_queue_retirement_statuses",
    "_retarget_queue_overrides",
]

logger = structlog.get_logger("taskq.testing.in_memory")

_COUNT_FIELDS: tuple[str, ...] = (
    "actor_assignments",
    "override_pending_scheduled",
    "override_running",
    "override_terminal_retryable",
    "producer_pending_scheduled",
    "assignment_pending_scheduled",
    "assignment_running",
    "active_routed_rows",
)


def _raw_counts(backend: InMemoryBackend, targets: list[str]) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {name: dict.fromkeys(_COUNT_FIELDS, 0) for name in targets}
    if not counts:
        return counts
    for cfg in backend._actor_configs_meta.values():  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; actor_config rows are this backend's own store.
        bucket = counts.get(cfg.queue)
        if bucket is not None:
            bucket["actor_assignments"] += 1
    for row in backend._jobs.values():  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; jobs are this backend's own store.
        if row.queue_override is not None:
            bucket = counts.get(row.queue_override)
            if bucket is None:
                continue
            if row.status in ("pending", "scheduled"):
                bucket["override_pending_scheduled"] += 1
                bucket["active_routed_rows"] += 1
            elif row.status == "running":
                bucket["override_running"] += 1
                bucket["active_routed_rows"] += 1
            elif row.status in TERMINAL_STATUSES:
                bucket["override_terminal_retryable"] += 1
            continue
        cfg = backend._actor_configs_meta.get(row.actor)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; actor_config rows are this backend's own store.
        actor_queue = cfg.queue if cfg is not None else None
        effective = effective_routing_queue(
            row.queue,
            None,
            assignment_routed=row.assignment_routed,
            actor_queue=actor_queue,
        )
        bucket = counts.get(effective)
        if bucket is None:
            continue
        if row.status in ("pending", "scheduled"):
            bucket["active_routed_rows"] += 1
            if row.assignment_routed:
                bucket["assignment_pending_scheduled"] += 1
            else:
                bucket["producer_pending_scheduled"] += 1
        elif row.status == "running":
            bucket["active_routed_rows"] += 1
            if row.assignment_routed:
                bucket["assignment_running"] += 1
    return counts


def _status_for(
    backend: InMemoryBackend, name: str, raw: dict[str, int], *, cap: int
) -> QueueRetirementStatus:
    capped = False
    bounded: dict[str, int] = {}
    for field, value in raw.items():
        if value > cap:
            bounded[field] = cap
            capped = True
        else:
            bounded[field] = value
    return QueueRetirementStatus(
        queue=name,
        retiring_at=backend._retiring_queues.get(name),  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; retirement instants are this backend's own store.
        actor_assignments=bounded["actor_assignments"],
        override_pending_scheduled=bounded["override_pending_scheduled"],
        override_running=bounded["override_running"],
        override_terminal_retryable=bounded["override_terminal_retryable"],
        producer_pending_scheduled=bounded["producer_pending_scheduled"],
        assignment_pending_scheduled=bounded["assignment_pending_scheduled"],
        assignment_running=bounded["assignment_running"],
        active_routed_rows=bounded["active_routed_rows"],
        capped=capped,
    )


async def _queue_retirement_statuses(
    backend: InMemoryBackend,
    queues: Sequence[str] | None = None,
    *,
    cap: int = QUEUE_RETIREMENT_BLOCKER_CAP,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> dict[str, QueueRetirementStatus]:
    validate_positive("cap", cap)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    names = normalize_status_queue_filter(queues)
    if names is None:
        names = sorted(backend._retiring_queues)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; retirement rows are this backend's own store.
    if not names:
        return {}
    raw = _raw_counts(backend, names)
    return {name: _status_for(backend, name, raw[name], cap=cap) for name in names}


async def _queue_retirement_status(
    backend: InMemoryBackend,
    queue: str,
    *,
    cap: int = QUEUE_RETIREMENT_BLOCKER_CAP,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> QueueRetirementStatus:
    statuses = await _queue_retirement_statuses(
        backend, [queue], cap=cap, statement_timeout_ms=statement_timeout_ms
    )
    return statuses[queue]


async def _retarget_queue_overrides(
    backend: InMemoryBackend,
    from_queue: str,
    *,
    to_queue: str | None = None,
    clear: bool = False,
    batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> OverrideRetargetResult:
    validate_retarget_arguments(
        from_queue=from_queue,
        to_queue=to_queue,
        clear=clear,
        batch_size=batch_size,
        statement_timeout_ms=statement_timeout_ms,
    )
    if to_queue is not None and to_queue in backend._retiring_queues:  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; retirement rows are this backend's own store.
        raise QueueRetiringError(to_queue)
    target_override = None if clear else to_queue
    matching: list[JobId] = sorted(
        row.id
        for row in backend._jobs.values()  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; jobs are this backend's own store.
        if row.queue_override == from_queue
    )
    taken = 0
    retargeted = 0
    batches = 0
    try:
        for offset in range(0, len(matching), batch_size):
            batch_ids = matching[offset : offset + batch_size]
            rows_to_update: list[JobRow] = []
            for job_id in batch_ids:
                row = backend._jobs.get(job_id)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; jobs are this backend's own store.
                if row is None or row.queue_override != from_queue:
                    continue
                if clear:
                    cfg = backend._actor_configs_meta.get(row.actor)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; actor_config rows are this backend's own store.
                    ordinary_target = effective_routing_queue(
                        row.queue,
                        None,
                        assignment_routed=row.assignment_routed,
                        actor_queue=cfg.queue if cfg is not None else None,
                    )
                    if ordinary_target in backend._retiring_queues:  # pyright: ignore[reportPrivateUsage]  # Why: the placement fence reads this backend's retirement store.
                        raise QueueRetiringError(
                            ordinary_target,
                            committed_rows=retargeted,
                            committed_batches=batches,
                        )
                rows_to_update.append(row)
            # Preflight the whole window before writing it, mirroring one
            # PostgreSQL batch's all-or-nothing placement-fence behaviour.
            for row in rows_to_update:
                updated = replace(row, queue_override=target_override)
                backend._jobs[row.id] = updated  # pyright: ignore[reportPrivateUsage]  # Why: the store write invokes the transition observer exactly once.
                retargeted += 1
            taken += len(batch_ids)
            batches += 1
        if retargeted > 0:
            if clear:
                for event in list(backend._wake_subscribers):  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; wake subscribers are this backend's own registry.
                    event.set()
            else:
                assert to_queue is not None  # Why: validated above; narrows Optional for pyright.
                for event, queues in list(backend._wake_queues.items()):  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; wake registry is this backend's own state.
                    if queues is None or to_queue in queues:
                        notify_queue = getattr(event, "notify_queue", None)
                        if callable(notify_queue):
                            notify_queue(to_queue)
                        else:
                            event.set()
    except BaseException as exc:
        logger.error(
            "queue-overrides-retarget-aborted",
            from_queue=from_queue,
            to_queue=to_queue,
            cleared=clear,
            taken=taken,
            retargeted=retargeted,
            batches=batches,
            error_class=type(exc).__name__,
        )
        raise
    return OverrideRetargetResult(
        from_queue=from_queue,
        to_queue=to_queue,
        cleared=clear,
        taken=taken,
        retargeted=retargeted,
        remaining=0,
        batches=batches,
    )

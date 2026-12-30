"""Read operations for InMemoryBackend.

``get``, ``list_jobs``, ``count_pending_jobs``, ``get_attempts``,
``get_events``, and the ``has_active_descendants`` existence read live here as
module-level functions taking ``self: InMemoryBackend`` as the first parameter.

Every read seam returns :func:`_read_copy` products: the stored row with
its mutable JSON fields deep-copied, so mutation of a freshly-read row -
top-level or nested, at any depth - can never reach the backend's stored
state. This is the same isolation contract ``PostgresBackend`` gives for
free by materialising a fresh ``JobRow`` (and a fresh jsonb tree per JSON
column) from the SQL record on every read; the in-memory mirror must
match it or a test can pass over code that would corrupt on PG. The
result-TTL view composes on top of that copy.
"""

from bisect import bisect_right
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
from functools import cmp_to_key
from typing import TYPE_CHECKING
from uuid import UUID

from taskq._ids import canonical_job_id
from taskq.backend._cursor import ordering_for
from taskq.backend._protocol import (
    EVENT_KIND_DECISION,
    EVENT_KIND_STATE_CHANGE,
    ActorSnapshot,
    AttemptRow,
    BatchRow,
    EventBatch,
    EventRow,
    JobFilter,
    JobId,
    JobRow,
    QueueDepthSummary,
    QueueSummary,
    ScheduleRecord,
    normalize_event_job_id_filter,
    normalize_event_string_filter,
    validate_event_poll_bounds,
    validate_event_visibility_delay,
    validate_has_active_descendants_bounds,
    validate_queue_summary_bounds,
)
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend.statemachine import ACTIVE_STATUSES, TERMINAL_STATUSES
from taskq.constants import (
    DEFAULT_EVENT_POLL_LIMIT,
    DEFAULT_RECLAIM_POLL_LIMIT,
    QUEUE_CONCURRENCY_PREFIX,
    ROOT_JOB_ID_METADATA_KEY,
)
from taskq.inspection import (
    DecisionCursor,
    JobDecisionRead,
    JobLineageDescendants,
    JobLineageRow,
    _descendant_scan_budget,  # pyright: ignore[reportPrivateUsage]  # Why: shared physical scan cap so Postgres and in-memory walks report the same truncation flag.
    decisions_possibly_pruned,
)

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "_attempt_read_copy",
    "_batch_row_read_copy",
    "_count_pending_jobs",
    "_event_read_copy",
    "_get",
    "_get_actor_max_pending",
    "_get_actor_queues",
    "_get_actor_snapshots",
    "_get_attempts",
    "_get_events",
    "_has_active_descendants",
    "_latest_event_id",
    "_list_jobs",
    "_poll_job_events",
    "_poll_reclaim_events",
    "_post_sweep_result_view",
    "_queue_summary",
    "_read_copy",
    "_read_job_decisions",
    "_read_job_lineage_ancestors",
    "_read_job_lineage_children",
    "_read_job_lineage_descendants",
    "_schedule_read_copy",
]


def _copy_json_value[T](value: T) -> T:
    """One detached copy of a stored JSON value, at any depth.

    PostgreSQL decodes a fresh jsonb tree on every read, so a shallow
    container copy would still alias nested dicts and lists into
    storage; ``deepcopy`` is the matching contract here. JSON scalars
    (``str``/``int``/``float``/``bool``/``None``) are immutable and pass
    through unchanged. The ``result`` field is typed
    ``dict[str, object] | None`` (the actor contract), but a direct
    ``mark_succeeded(result_bytes=...)`` caller can store any single
    JSON value, exactly as PG's jsonb column holds it and reads it back,
    so this copy cannot assume a dict.
    """
    return deepcopy(value)


def _read_copy(row: JobRow) -> JobRow:
    """Return *row* as an isolated copy for a read result.

    Every mutable JSON field goes through :func:`_copy_json_value`, so
    nested mutation of a freshly-read row can never reach stored state,
    at any depth - the same contract PostgreSQL's per-read jsonb
    materialisation gives. ``JobRow`` is frozen, but its mutable fields
    are shared by reference, so each field needs the copy.
    """
    return replace(
        row,
        payload=_copy_json_value(row.payload),
        progress_state=_copy_json_value(row.progress_state),
        result=None if row.result is None else _copy_json_value(row.result),
        metadata=_copy_json_value(row.metadata),
    )


def _event_read_copy(event: EventRow) -> EventRow:
    """Return an event whose JSON detail tree is detached from storage.

    PostgreSQL decodes a fresh JSON tree on every read; sharing any level
    of the stored tree would let nested mutation through a returned event
    corrupt the in-memory log and every later poll.
    """
    return replace(event, detail=_copy_json_value(event.detail))


def _attempt_read_copy(attempt: AttemptRow) -> AttemptRow:
    """The AttemptRow analogue of :func:`_read_copy`, one detached copy of
    the single mutable field, severing the alias a read result would
    otherwise carry into ``_attempts`` storage."""
    return replace(attempt, metadata=_copy_json_value(attempt.metadata))


def _schedule_read_copy(record: ScheduleRecord) -> ScheduleRecord:
    """The ScheduleRecord analogue of :func:`_read_copy`, one detached copy
    of the single mutable field, severing the alias a read result would
    otherwise carry into ``_schedules`` storage. Pydantic frozen model,
    so the copy goes through ``model_copy`` rather than
    :func:`dataclasses.replace`."""
    return record.model_copy(update={"metadata": _copy_json_value(record.metadata)})


def _batch_row_read_copy(row: BatchRow) -> BatchRow:
    """The BatchRow analogue of :func:`_read_copy`, one detached copy of
    the single mutable field, severing the alias a read result would
    otherwise carry into ``_batches`` storage."""
    return replace(row, metadata=_copy_json_value(row.metadata))


def _post_sweep_result_view(row: JobRow, now: datetime) -> JobRow:
    """Return *row* as the PG result-TTL sweep would have left it.

    PostgresBackend nulls an expired result via the leader-only
    ``sweep_expired_results``, but only when that sweep happens to fire,
    so a read landing between expiry and the next sweep still observes the
    result. The in-memory backend has no leader loop to schedule, so
    ``get`` evaluates the same predicate against the injected Clock on
    every read: a row past its result TTL reads back in the exact
    post-sweep shape, deterministically.

    Predicate parity with ``_SWEEP_RESULT_TTL_SQL``, field for field: the
    comparison is strictly ``<`` (a read at exactly ``result_expires_at``
    still sees the result), and a row whose ``result`` is already ``None``
    is untouched. Only ``result`` / ``result_size_bytes`` are nulled, the
    expiry stamp is KEPT on the view (the expiry signal the client's
    ``ResultUnavailable.reason='result_ttl_expired'`` reads, the same
    stamp the PG sweep leaves in place; it proves the TTL elapsed, no
    more, so the client message claims only that), the stored row is
    never mutated, only the returned copy, so status and every other
    column
    (terminal ones included) pass through unchanged, and an expired result
    can neither revive nor alter a terminal state. ``get`` feeds this view
    the already-isolated :func:`_read_copy` product, so the view's own
    ``replace`` composes on that copy instead of duplicating the copy
    semantics on the expired branch alone. Downstream code that
    handles :class:`~taskq.exceptions.ResultUnavailable` from
    ``JobHandle.wait`` therefore sees the same failure mode on both
    backends.
    """
    if row.result is not None and row.result_expires_at is not None and row.result_expires_at < now:
        # result_expires_at is kept on the view, matching
        # _SWEEP_RESULT_TTL_SQL: the past stamp is the expiry signal the
        # client's ResultUnavailable.reason='result_ttl_expired' reads.
        # Nulling it would erase even the TTL-elapsed fact; the stamp
        # alone cannot distinguish a swept result from an actor that
        # returned None, so the client message claims only the elapsed
        # TTL and the absent result.
        return replace(row, result=None, result_size_bytes=None)
    return row


async def _get(self: "InMemoryBackend", job_id: JobId) -> JobRow | None:
    """One job row by id, hot table first, archive tier on a hot miss.

    The twin of ``taskq.backend._reads._get``: a
    row the prune simulation moved to ``_archive`` answers from there
    with ``archived=True`` on the row, the same jobs-then-archive probe
    the PG backend and the CLI apply. The result-TTL view does not
    compose on an archive hit, mirroring production: the result-TTL
    sweep updates only the hot ``jobs`` table, so a ``jobs_archive`` row
    reads the result columns it was archived with, whatever their
    expiry. An id in neither tier keeps the documented missing behavior
    (``None``).
    """
    row = self._jobs.get(job_id)
    if row is None:
        archived = self._archive.get(job_id)
        if archived is None:
            return None
        # _read_copy first, then the marker: dataclasses.replace copies
        # the already-isolated field containers by reference, so the
        # archive's stored row still cannot alias the returned one.
        return replace(_read_copy(archived.row), archived=True)
    # Every read returns a copy (see _read_copy); the sweep view composes
    # on top of it for both branches rather than duplicating its own copy
    # on the expired branch.
    return _post_sweep_result_view(_read_copy(row), self._clock.now())


async def _list_jobs(self: "InMemoryBackend", filters: JobFilter) -> list[JobRow]:
    candidates = list(self._jobs.values())

    if filters.queue is not None:
        candidates = [r for r in candidates if r.queue == filters.queue]
    if filters.status is not None:
        if isinstance(filters.status, str):
            candidates = [r for r in candidates if r.status == filters.status]
        else:
            status_set = frozenset(filters.status)
            candidates = [r for r in candidates if r.status in status_set]
    elif filters.unfinished is not None:
        status_set = ACTIVE_STATUSES if filters.unfinished else TERMINAL_STATUSES
        candidates = [r for r in candidates if r.status in status_set]
    if filters.actor is not None:
        candidates = [r for r in candidates if r.actor == filters.actor]
    if filters.identity_key is not None:
        candidates = [r for r in candidates if r.identity_key == filters.identity_key]
    if filters.batch_id is not None:
        batch_id_str = str(filters.batch_id)
        candidates = [r for r in candidates if r.metadata.get("batch_id") == batch_id_str]

    if filters.tags is not None and len(filters.tags) > 0:
        filter_tags = set(filters.tags)
        candidates = [r for r in candidates if filter_tags & set(r.tags)]

    # Mirror of build_filter_conditions' created_before arm (the PG
    # backend's spelling): strictly before, so both backends read the
    # boundary identically.
    if filters.created_before is not None:
        candidates = [r for r in candidates if r.created_at < filters.created_before]

    # One descriptor drives the sort and the cursor seam on both backends
    # (``taskq.backend._cursor``), so the in-memory mirror cannot order
    # rows one way while comparing the cursor another.
    ordering = ordering_for(filters.order_by)
    candidates.sort(key=cmp_to_key(ordering.compare_rows))

    if filters.cursor is not None:
        cursor_values = ordering.decode(filters.cursor)
        candidates = [
            r for r in candidates if ordering.compare(ordering.values(r), cursor_values) > 0
        ]

    return [_read_copy(r) for r in candidates[: filters.limit]]


async def _count_pending_jobs(self: "InMemoryBackend", actors: list[str]) -> dict[str, int]:
    actor_set = set(actors)
    counts: dict[str, int] = {}
    for row in self._jobs.values():
        if row.actor in actor_set and row.status in ("pending", "scheduled"):
            counts[row.actor] = counts.get(row.actor, 0) + 1
    return counts


async def _has_active_descendants(
    self: "InMemoryBackend",
    root_job_id: JobId,
    *,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
) -> bool:
    """The twin of ``Backend.has_active_descendants``: one scan of the hot job
    store for a live row carrying this root's marker.

    The marker is parsed with the same canonical-UUID-text rule
    ``resolve_job_lineage`` applies (:func:`taskq._ids.canonical_job_id`), so
    the running job's lineage and this read cannot disagree about a row; the
    SQL's equality on the jsonb text is that same rule, because every writer
    stores the canonical rendering. The state machine's non-terminal status
    set is the other data conjunct. The SQL's byte-length guard on the indexed
    text only keeps an oversized legacy value out of the partial index; it is
    redundant for the result, because string equality with a 36-byte job id
    already implies that length. Archived rows live in ``_archive`` and are
    therefore never candidates, exactly as the SQL never reads
    ``jobs_archive``. ``timeout`` is validated and ignored: no network round
    trip exists to bound.
    """
    validate_has_active_descendants_bounds(timeout=timeout)
    return any(
        row.status in ACTIVE_STATUSES
        and canonical_job_id(row.metadata.get(ROOT_JOB_ID_METADATA_KEY)) == root_job_id
        for row in self._jobs.values()  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; _jobs is this backend's own store.
    )


async def _get_actor_max_pending(self: "InMemoryBackend") -> dict[str, int | None]:
    """Mirror of the PG whole-table snapshot: registered actor_config
    meta plays the role of stored rows, including the NULL case."""
    from taskq.actor_config import Unset

    return {
        actor: (None if isinstance(cfg.max_pending, Unset) else cfg.max_pending)
        for actor, cfg in self._actor_configs_meta.items()
    }


async def _get_actor_queues(self: "InMemoryBackend") -> dict[str, str]:
    """Mirror of the PG whole-table assignment snapshot: registered
    actor_config meta plays the role of stored rows, actor name -> its
    queue assignment, so the in-memory enqueue path exercises the same
    unserved-queue note the PG path signals."""
    return {actor: cfg.queue for actor, cfg in self._actor_configs_meta.items()}


async def _get_actor_snapshots(self: "InMemoryBackend") -> dict[str, ActorSnapshot]:
    """Mirror of the PG whole-table folded snapshot: one immutable
    ``ActorSnapshot`` per registered actor_config row, with SQL ``NULL``
    represented as ``None`` and ``actor_tags`` materialised as a tuple so no
    stored state is aliased."""
    from taskq.actor_config import Unset

    return {
        actor: ActorSnapshot(
            queue=cfg.queue,
            max_pending=None if isinstance(cfg.max_pending, Unset) else cfg.max_pending,
            default_priority=cfg.default_priority,
            actor_tags=tuple(cfg.actor_tags) if cfg.actor_tags is not None else None,
        )
        for actor, cfg in self._actor_configs_meta.items()
    }


async def _queue_summary(
    self: "InMemoryBackend",
    *,
    limit: int = 200,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: mirrors the protocol signature; no network round trip exists to bound here.
) -> QueueSummary:
    """The twin of ``Backend.queue_summary`` over the in-memory stores.

    The same live-status set, each attributed to its effective routing
    queue (the shared expression, override first), the same due/expiry
    predicates against this backend's clock, and the same paused-first
    ordering and ``limit`` truncation as the SQL: ``paused DESC, queue
    ASC``. Terminal rows do not contribute to any count or queue row; this
    simple test twin scans its job store linearly rather than maintaining
    PostgreSQL-style indexes. ``timeout`` is validated and ignored: no
    network round trip exists to bound.
    """
    validate_queue_summary_bounds(limit=limit, timeout=timeout)
    now = self._clock.now()
    pending_jobs = 0
    scheduled_jobs = 0
    running_jobs = 0
    expired_lease_jobs = 0
    oldest_due: datetime | None = None
    per_queue: dict[str, list[int]] = {}
    for row in self._jobs.values():  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; _jobs is this backend's own store.
        if row.status in ("pending", "scheduled", "running"):
            # Every live status resolves the shared effective routing
            # expression (the twin of the SQL's three UNION legs), so one
            # queue row's pending, scheduled, and running buckets describe
            # the same routing population.
            config = self._actor_configs_meta.get(row.actor)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; actor_config rows are this backend's own store.
            eff_queue = effective_routing_queue(
                row.queue,
                row.queue_override,
                assignment_routed=row.assignment_routed,
                actor_queue=config.queue if config is not None else None,
            )
            if row.status == "pending":
                pending_jobs += 1
                per_queue.setdefault(eff_queue, [0, 0, 0])[0] += 1
            elif row.status == "scheduled":
                scheduled_jobs += 1
                per_queue.setdefault(eff_queue, [0, 0, 0])[1] += 1
                if row.scheduled_at <= now and (
                    oldest_due is None or row.scheduled_at < oldest_due
                ):
                    oldest_due = row.scheduled_at
            else:
                running_jobs += 1
                per_queue.setdefault(eff_queue, [0, 0, 0])[2] += 1
                if row.lock_expires_at is not None and row.lock_expires_at < now:
                    expired_lease_jobs += 1

    paused_queues = self._paused_queues  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; the pause set is this backend's own state.
    slot_table = self._slot_table  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; queue caps live in _slot_table as a single source of truth.
    queues = set(per_queue) | set(self._configured_queues)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; the configured-queue set mirrors the `queues` table rows.
    ordered = sorted(queues, key=lambda queue: (queue not in paused_queues, queue))
    rows: list[QueueDepthSummary] = []
    for queue in ordered[:limit]:
        pending, scheduled, running = per_queue.get(queue, (0, 0, 0))
        active_cap = (
            slot_table.active_slot_count(f"{QUEUE_CONCURRENCY_PREFIX}{queue}")
            if slot_table is not None
            else 0
        )
        rows.append(
            QueueDepthSummary(
                queue=queue,
                pending=pending,
                scheduled=scheduled,
                running=running,
                paused=queue in paused_queues,
                max_concurrent=(active_cap or None),
            )
        )
    return QueueSummary(
        captured_at=now,
        pending_jobs=pending_jobs,
        scheduled_jobs=scheduled_jobs,
        running_jobs=running_jobs,
        oldest_due_age_seconds=(None if oldest_due is None else (now - oldest_due).total_seconds()),
        expired_lease_jobs=expired_lease_jobs,
        queues=tuple(rows),
        truncated=len(ordered) > limit,
    )


async def _get_attempts(self: "InMemoryBackend", job_id: JobId) -> list[AttemptRow]:
    """One job's attempt history, hot first, archive tier on an empty hot read.

    The twin of ``taskq.backend._reads._get_attempts`` (the parity
    fix): the prune simulation moves the job's attempts to
    ``_archive_attempts`` in the same call that moves the row to
    ``_archive``, so an archived job's history answers from there instead
    of reading as never-happened while the same job's ``get`` answers its
    archived row.
    """
    attempts = self._attempts.get(job_id)
    if not attempts:
        attempts = self._archive_attempts.get(job_id, [])
    return [_attempt_read_copy(a) for a in sorted(attempts, key=lambda a: a.attempt)]


async def _get_events(self: "InMemoryBackend", job_id: JobId) -> list[EventRow]:
    from taskq.testing._runner import get_events as _get_events_impl

    return await _get_events_impl(self, job_id)


async def _poll_reclaim_events(
    self: "InMemoryBackend",
    after_id: int,
    limit: int = DEFAULT_RECLAIM_POLL_LIMIT,
    *,
    visibility_delay: timedelta | None = None,
) -> list[EventRow]:
    """InMemoryBackend is single-threaded and synchronous, so ``event_id``
    order already equals insertion order, there is no concurrent-commit
    race for a *visibility_delay* to guard against here, unlike
    PostgresBackend (see ``taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY``).
    The parameter is accepted and ignored purely so callers can pass it
    uniformly across both backends.
    """
    return [
        _event_read_copy(e)
        for e in sorted(self._events, key=lambda ev: ev.event_id)
        if e.event_id > after_id
        and e.kind == EVENT_KIND_STATE_CHANGE
        and e.detail.get("reason") == "lock_expired"
    ][:limit]


def _event_matches_job_filters(
    backend: "InMemoryBackend",
    event: EventRow,
    actor_set: frozenset[str] | None,
    queue_set: frozenset[str] | None,
) -> bool:
    """The twin of the PG render's ``jobs`` join: an event matches an
    actor/queue filter through its owning job's columns, and an event whose
    job row is absent can match neither (the PG join drops it too).

    No job lookup happens when both filters are ``None``: the PG render
    skips the join on exactly that condition.
    """
    if actor_set is None and queue_set is None:
        return True
    job = backend._jobs.get(event.job_id)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; _jobs is this backend's own store.
    if job is None:
        return False
    return (actor_set is None or job.actor in actor_set) and (
        queue_set is None or job.queue in queue_set
    )


async def _poll_job_events(
    self: "InMemoryBackend",
    after_id: int,
    *,
    kinds: Sequence[str] | None = None,
    actors: Sequence[str] | None = None,
    queues: Sequence[str] | None = None,
    job_ids: Sequence[UUID | str] | UUID | str | None = None,
    limit: int = DEFAULT_EVENT_POLL_LIMIT,
    visibility_delay: timedelta | None = None,
) -> EventBatch:
    """The twin of ``Backend.poll_job_events``: one bounded forward page.

    ``visibility_delay`` is validated and otherwise ignored for the reason
    :func:`_poll_reclaim_events` documents: this backend is single-threaded
    and synchronous, so ``event_id`` order is insertion order and there is no
    concurrent-commit race for a margin to guard. ``job_ids`` is normalized
    through the same shared helper the PG path applies, so a malformed
    filter fails closed here too instead of silently matching nothing.
    """
    validate_event_poll_bounds(after_id, limit, visibility_delay)
    job_id_filter = normalize_event_job_id_filter(job_ids)
    # ``_events`` is append-ordered by the monotonic ``_event_seq`` (the prune
    # rebuilds it preserving that order), so the cursor's first successor is a
    # binary search, not a per-poll sort of the whole log.
    start = bisect_right(self._events, after_id, key=lambda event: event.event_id)
    window = self._events[start : start + limit]

    kind_set = None if kinds is None else frozenset(normalize_event_string_filter(kinds))
    job_id_set = None if job_id_filter is None else frozenset(job_id_filter)
    actor_set = None if actors is None else frozenset(normalize_event_string_filter(actors))
    queue_set = None if queues is None else frozenset(normalize_event_string_filter(queues))

    matched = [
        event
        for event in window
        if (kind_set is None or event.kind in kind_set)
        and (job_id_set is None or event.job_id in job_id_set)
        and _event_matches_job_filters(self, event, actor_set, queue_set)
    ]
    return EventBatch(
        events=tuple(_event_read_copy(event) for event in matched),
        next_cursor=window[-1].event_id if window else after_id,
        has_more=len(window) == limit,
    )


def _lineage_row_from_job_row(row: JobRow) -> JobLineageRow:
    return JobLineageRow(
        job_id=JobId(row.id),
        parent_id=row.parent_id,
        root_job_id=canonical_job_id(row.metadata.get(ROOT_JOB_ID_METADATA_KEY)),
        actor=row.actor,
        queue=row.queue,
        status=row.status,
        step_key=None,
        attempt=row.attempt,
        max_attempts=row.max_attempts,
        created_at=row.created_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
        is_workflow_node=_is_internal_workflow_node(row),
    )


def _is_internal_workflow_node(row: JobRow) -> bool:
    """The in-memory mirror of ``WORKFLOW_NODE_ROW_SQL``.

    ``JobRow`` carries no ``step_key`` today, so an in-memory row can never
    satisfy the workflow-node predicate; reading it defensively keeps the
    predicate aligned if the row gains the field.
    """
    step_key = getattr(row, "step_key", None)
    return "flow_id" in row.metadata and isinstance(step_key, str) and step_key != "__flow__"


async def _read_job_lineage_ancestors(
    self: "InMemoryBackend", job_id: JobId, *, max_edges: int
) -> tuple[JobLineageRow, ...]:
    current = self._jobs.get(job_id)
    if current is None:
        return ()
    rows: list[JobLineageRow] = []
    seen: set[JobId] = set()
    depth = 0
    while True:
        rows.append(_lineage_row_from_job_row(current))
        seen.add(JobId(current.id))
        if current.parent_id is None or current.parent_id in seen or depth >= max_edges:
            break
        parent = self._jobs.get(current.parent_id)
        if parent is None:
            break
        current = parent
        depth += 1
    return tuple(rows)


async def _read_job_lineage_descendants(
    self: "InMemoryBackend",
    root_job_id: JobId,
    *,
    max_depth: int,
    node_budget: int,
    ancestor_job_ids: tuple[JobId, ...] = (),
) -> JobLineageDescendants:
    root = self._jobs.get(root_job_id)
    if root is None:
        return JobLineageDescendants(descendants=())
    children_by_parent: dict[JobId, list[JobRow]] = {}
    for row in self._jobs.values():
        if row.parent_id is not None:
            children_by_parent.setdefault(JobId(row.parent_id), []).append(row)
    budget = max(node_budget, 0)
    scan_budget = _descendant_scan_budget(max_depth=max_depth, node_budget=budget)
    ancestor_ids = frozenset(ancestor_job_ids)
    descendants: list[tuple[int, JobLineageRow]] = []
    physical_rows: list[JobLineageRow] = []
    current_level: list[tuple[JobRow, int, tuple[JobId, ...]]] = [(root, 0, (JobId(root.id),))]
    depth_truncated = False
    node_truncated = False
    scan_truncated = False
    cycle_detected = False
    rows_scanned = 1
    while current_level:
        level_depth = current_level[0][1]
        if level_depth >= max_depth:
            for row, _, path in current_level:
                for child in children_by_parent.get(JobId(row.id), ()):
                    child_id = JobId(child.id)
                    if child_id in path or child_id in ancestor_ids:
                        continue
                    depth_truncated = True
                    break
                if depth_truncated:
                    break
            break
        next_pairs: list[tuple[JobId, JobId, JobRow, int, tuple[JobId, ...]]] = []
        for row, _, path in current_level:
            for child in children_by_parent.get(JobId(row.id), ()):
                child_id = JobId(child.id)
                if child_id in path:
                    cycle_detected = True
                    continue
                next_pairs.append(
                    (JobId(row.id), child_id, child, level_depth + 1, (*path, child_id))
                )
        next_pairs.sort(key=lambda item: (item[0], item[1]))
        next_level: list[tuple[JobRow, int, tuple[JobId, ...]]] = []
        for _, _, child, child_depth, path in next_pairs:
            if rows_scanned >= scan_budget:
                scan_truncated = True
                break
            rows_scanned += 1
            physical_row = _lineage_row_from_job_row(child)
            physical_rows.append(physical_row)
            if not physical_row.is_workflow_node:
                if len(descendants) >= budget:
                    node_truncated = True
                    break
                descendants.append((child_depth, physical_row))
            next_level.append((child, child_depth, path))
        if node_truncated or scan_truncated:
            break
        current_level = next_level
    path_length = len(ancestor_job_ids)
    for position, ancestor_id in enumerate(ancestor_job_ids, start=1):
        if path_length - position < max_depth:
            continue
        if any(
            JobId(child.id) not in ancestor_ids for child in children_by_parent.get(ancestor_id, ())
        ):
            depth_truncated = True
            break
    descendants.sort(key=lambda item: (item[0], item[1].job_id))
    return JobLineageDescendants(
        descendants=tuple(row for _, row in descendants),
        depth_truncated=depth_truncated,
        node_truncated=node_truncated or scan_truncated,
        cycle_detected=cycle_detected,
        physical_rows=tuple(physical_rows),
    )


async def _read_job_lineage_children(
    self: "InMemoryBackend", job_id: JobId, *, after: JobId | None, limit: int
) -> tuple[JobLineageRow, ...]:
    rows = [
        row
        for row in self._jobs.values()
        if row.parent_id == job_id and (after is None or row.id > after)
    ]
    rows.sort(key=lambda row: JobId(row.id))
    return tuple(_lineage_row_from_job_row(row) for row in rows[: max(limit, 0)])


async def _read_job_decisions(
    self: "InMemoryBackend", job_id: JobId, *, after: DecisionCursor | None, limit: int
) -> JobDecisionRead:
    matching = sorted(
        (
            event
            for event in self._events
            if event.job_id == job_id and event.kind == EVENT_KIND_DECISION
        ),
        key=lambda event: (event.occurred_at, event.event_id),
    )
    if after is not None:
        position = (after.occurred_at, after.event_id)
        matching = [event for event in matching if (event.occurred_at, event.event_id) > position]
    events = [_event_read_copy(event) for event in matching[: max(limit, 0)]]
    row = self._jobs.get(job_id)
    if row is None:
        archived = self._archive.get(job_id)
        job_created_at = None if archived is None else archived.row.created_at
    else:
        job_created_at = row.created_at
    watermark = self._events_pruned_through
    return JobDecisionRead(
        events=tuple(events),
        decisions_possibly_pruned=decisions_possibly_pruned(
            watermark=watermark,
            pruned_updated_at=self._events_pruned_through_at,
            job_created_at=job_created_at,
            policy_horizon=None,
            policy_probe_ambiguous=False,
            earliest_retained_chunk_start=None,
            decision_times=tuple(event.occurred_at for event in events),
        ),
    )


async def _latest_event_id(
    self: "InMemoryBackend",
    *,
    visibility_delay: timedelta | None = None,
) -> int:
    """Twin of ``latest_event_id`` in one synchronous snapshot.

    The newest eligible id must also be below the lowest held-back id, so an
    inverted ``(occurred_at, id)`` pair delays the anchor instead of being
    skipped. With a zero margin, ``<= now`` mirrors PostgreSQL admitting a
    previously stamped row even when ``FakeClock`` freezes append time at
    exactly ``now``; a nonzero margin uses the strict ``< cutoff`` predicate.
    The result is raised to the prune watermark.
    """
    effective_delay = validate_event_visibility_delay(visibility_delay)
    now = self._clock.now()
    if effective_delay > timedelta(0):
        cutoff = now - effective_delay
        ceiling = min(
            (event.event_id for event in self._events if event.occurred_at >= cutoff),
            default=None,
        )
        newest = next(
            (
                event.event_id
                for event in reversed(self._events)
                if event.occurred_at < cutoff and (ceiling is None or event.event_id < ceiling)
            ),
            0,
        )
    else:
        # Zero removes the ordinary trailing margin, not the ceiling for a
        # future-stamped lower id. Keep ``now`` itself eligible under the
        # frozen clock, but never anchor above a row still in the future.
        ceiling = min(
            (event.event_id for event in self._events if event.occurred_at > now),
            default=None,
        )
        newest = next(
            (
                event.event_id
                for event in reversed(self._events)
                if event.occurred_at <= now and (ceiling is None or event.event_id < ceiling)
            ),
            0,
        )
    return max(newest, self._events_pruned_through)  # pyright: ignore[reportPrivateUsage]  # Why: co-located twin module; the watermark is this backend's own state.

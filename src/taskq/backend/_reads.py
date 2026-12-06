"""Read-only query operations for PostgresBackend.

``get``, ``list_jobs``, ``count_pending_jobs``, ``get_attempts``, and
``get_events`` live here as module-level functions taking
``(pool, sql: SqlTemplates, ...)`` parameters.
"""

from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING

from taskq.backend._cursor import ordering_for
from taskq.backend._filter_sql import build_filter_conditions
from taskq.backend._protocol import (
    AttemptRow,
    EventRow,
    JobFilter,
    JobId,
    JobRow,
    LongRunningJobEventsWriter,
)
from taskq.backend._records import (
    _job_row_from_record,
    jsonb_to_dict,
)
from taskq.backend._sql_templates import SqlTemplates
from taskq.connections import (
    CheckoutPool,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage] # Why: the one implementation of the bounded pool checkout (release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises); a local copy would drift from the discipline it documents.
)
from taskq.constants import (
    DEFAULT_RECLAIM_POLL_LIMIT,
    RECLAIM_EVENT_VISIBILITY_DELAY,
    require_schema,
)

if TYPE_CHECKING:
    import asyncpg

__all__ = [
    "_check_reclaim_visibility_risk",
    "_count_active_jobs",
    "_count_pending_children_by_queue",
    "_count_pending_jobs",
    "_count_pending_jobs_by_queue",
    "_get",
    "_get_actor_max_pending",
    "_get_actor_queues",
    "_get_attempts",
    "_get_events",
    "_list_jobs",
    "_poll_reclaim_events",
]


async def _get(pool: CheckoutPool, sql: SqlTemplates, job_id: JobId) -> JobRow | None:
    """One job row by id, hot table first, archive tier on a hot miss.

    The same jobs-then-archive fallback ``taskq job show`` applies
    (the archive fallback): a terminal row survives its prune only in
    ``jobs_archive``, so answering the hot table alone reported an
    archived job as if it never existed -- ``None`` to ``JobsClient.get``
    and a bare ``KeyError`` from every ``JobHandle`` read-back, while the
    CLI answered from the same row. The tier a hit came from rides on the
    row: an archive hit is marked ``archived=True``, a hot hit (and every
    never-existed id, ``None`` either way) is not.
    """
    async with _bounded_checkout(pool, "get") as conn:
        rec = await conn.fetchrow(sql.get_job, job_id)
        if rec is not None:
            return _job_row_from_record(rec)
        archived_rec = await conn.fetchrow(sql.get_archived_job, job_id)
    if archived_rec is None:
        return None
    return replace(_job_row_from_record(archived_rec), archived=True)


async def _list_jobs(
    pool: "asyncpg.Pool",
    schema: str,
    filters: JobFilter,
) -> list[JobRow]:
    # Defence-in-depth: re-validate the schema identifier at the call site
    # (docs/architecture.md §Identifier validation), construction-time
    # validation alone is single-point.
    require_schema(schema)

    filter_sql = build_filter_conditions(filters)
    conditions: list[str] = list(filter_sql.conditions)
    params: list[object] = list(filter_sql.params)
    n = len(params)

    ordering = ordering_for(filters.order_by)

    if filters.cursor is not None:
        # The cursor is decoded to the columns' own Python types, never
        # bound as the raw text it travels as: asyncpg types each
        # placeholder from its ``::`` cast and refuses a ``str`` for
        # timestamptz/uuid/int, the DataError that 500'd every admin
        # job-list page turn before 2569da5.
        cursor_sql, cursor_params = ordering.sql_after(ordering.decode(filters.cursor), n + 1)
        conditions.append(cursor_sql)
        params.extend(cursor_params)
        n += len(cursor_params)

    where_clause = ""
    if conditions:
        where_clause = "WHERE " + " AND ".join(conditions)

    n += 1
    limit_idx = n
    params.append(filters.limit)

    order_clause = f"ORDER BY {ordering.order_by_sql()}"

    sql_text = (
        f'SELECT * FROM "{schema}".jobs {where_clause} '  # Why: schema validated against _IDENT_RE immediately above; dynamic WHERE clauses use positional params.
        f"{order_clause} "
        f"LIMIT ${limit_idx}"
    )

    async with _bounded_checkout(pool, "list_jobs") as conn:
        records = await conn.fetch(sql_text, *params)

    return [_job_row_from_record(r) for r in records]


async def _count_pending_jobs(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    actors: list[str],
) -> dict[str, int]:
    if not actors:
        return {}
    async with _bounded_checkout(pool, "count_pending_jobs") as conn:
        records = await conn.fetch(sql.count_pending_jobs, actors)
    return {str(rec["actor"]): int(rec["cnt"]) for rec in records}


async def _count_active_jobs(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    queues: list[str],
) -> int:
    if not queues:
        return 0
    async with _bounded_checkout(pool, "count_active_jobs") as conn:
        return int(await conn.fetchval(sql.count_active_jobs, queues))


async def _count_pending_jobs_by_queue(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    queues: list[str],
) -> dict[str, int]:
    """Grouped pending+scheduled counts per queue (the admission count the
    max_pending cap governs), the backpressure read's DEPTH half.

    One indexed aggregate per call (``jobs_queue_status``-served, the
    count_active_jobs pattern); a queue with no pending/scheduled rows
    is absent from the result and reads 0 client-side. An empty queues
    list is zero round trips.
    """
    if not queues:
        return {}
    async with _bounded_checkout(pool, "count_pending_jobs_by_queue") as conn:
        records = await conn.fetch(sql.count_pending_jobs_by_queue, queues)
    return {str(rec["queue"]): int(rec["cnt"]) for rec in records}


async def _count_pending_children_by_queue(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    parent_id: JobId,
) -> dict[str, int]:
    """The parent's pending children, exact and grouped by queue (the
    backpressure read's FAN-out half), served by the partial index
    ``jobs_parent_pending_idx`` whose predicate the count's quals repeat
    verbatim.

    ``parent_id`` is a plain column, no foreign key (see
    01.00.23_01_pre_jobs_parent_id.sql): a purged or never-existed
    parent is the same defined-empty result, the count never joins to
    the parent row.
    """
    async with _bounded_checkout(pool, "count_pending_children_by_queue") as conn:
        records = await conn.fetch(sql.count_pending_children_by_queue, parent_id)
    return {str(rec["queue"]): int(rec["cnt"]) for rec in records}


async def _get_actor_max_pending(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
) -> dict[str, int | None]:
    """Whole-table ``actor_config.max_pending`` snapshot.

    Rows appear with an ``int`` limit or ``None`` (cleared override);
    actors without a row are absent. Consumed through the
    client-side TTL cache, never per enqueue.
    """
    async with _bounded_checkout(pool, "get_actor_max_pending") as conn:
        records = await conn.fetch(sql.list_actor_max_pending)
    return {str(rec["actor"]): rec["max_pending"] for rec in records}


async def _get_actor_queues(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
) -> dict[str, str]:
    """Whole-table ``actor_config.queue`` assignment snapshot.

    Actor name -> the queue its stored assignment routes to, one row per
    actor. Consumed through the client-side TTL cache beside
    :func:`_get_actor_max_pending` (the same refresh cadence, never per
    enqueue) so an enqueue can tell whether any registered actor routes
    to the queue it is writing: a queue absent from the snapshot is one
    no registration ever served, the enqueue-time half of the stranded-
    jobs detection (the leader sweep's ``unserved_queue`` arm is the
    worker-side half).
    """
    async with _bounded_checkout(pool, "get_actor_queues") as conn:
        records = await conn.fetch(sql.list_actor_queues)
    return {str(rec["actor"]): str(rec["queue"]) for rec in records}


async def _get_attempts(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    job_id: JobId,
) -> list[AttemptRow]:
    """One job's attempt history, hot table first, archive tier on an
    empty hot read.

    The prune moves the job's attempt rows to ``job_attempts_archive``
    in the same statement that moves the job row to ``jobs_archive``
    (the tier pair): answering the hot table alone reported an
    archived job's history as empty while the same job's ``get`` answered
    its archived row -- the row claimed an attempt happened, the history
    claimed nothing did. An empty hot read for a LIVE job (never started,
    no attempts yet) pays one extra archive probe, the same shape ``_get``
    pays on its hot miss; ``get_attempts`` is a read-back path, not a
    dispatch-loop hot path.
    """
    async with _bounded_checkout(pool, "get_attempts") as conn:
        records = await conn.fetch(sql.get_attempts, job_id)
        if not records:
            records = await conn.fetch(sql.get_archived_attempts, job_id)
    return [
        AttemptRow(
            job_id=JobId(rec["job_id"]),
            attempt=rec["attempt"],
            started_at=rec["started_at"],
            finished_at=rec["finished_at"],
            outcome=rec["outcome"],  # type: ignore[arg-type]  # Why: asyncpg returns PG value as str; AttemptOutcome is Literal[str, ...]
            error_class=rec["error_class"],
            error_message=rec["error_message"],
            error_traceback=rec["error_traceback"],
            duration_ms=rec["duration_ms"],
            worker_id=rec["worker_id"],
            metadata=jsonb_to_dict(rec["metadata"]) or {},
            due_at=rec["due_at"],
        )
        for rec in records
    ]


async def _get_events(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    job_id: JobId,
) -> list[EventRow]:
    async with _bounded_checkout(pool, "get_events") as conn:
        records = await conn.fetch(sql.get_events, job_id)
    return [
        EventRow(
            event_id=rec["event_id"],
            job_id=JobId(rec["job_id"]),
            occurred_at=rec["occurred_at"],
            kind=rec["kind"],  # type: ignore[arg-type]  # Why: asyncpg returns PG value as str; EventKind is Literal[str, ...]
            detail=jsonb_to_dict(rec["detail"]) or {},
        )
        for rec in records
    ]


async def _poll_reclaim_events(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    after_id: int,
    limit: int = DEFAULT_RECLAIM_POLL_LIMIT,
    *,
    visibility_delay: timedelta | None = None,
) -> list[EventRow]:
    delay = visibility_delay if visibility_delay is not None else RECLAIM_EVENT_VISIBILITY_DELAY
    async with _bounded_checkout(pool, "poll_reclaim_events") as conn:
        records = await conn.fetch(sql.poll_reclaim_events, after_id, limit, delay)
    return [
        EventRow(
            event_id=rec["event_id"],
            job_id=JobId(rec["job_id"]),
            occurred_at=rec["occurred_at"],
            kind=rec["kind"],  # type: ignore[arg-type]  # Why: asyncpg returns PG value as str; EventKind is Literal[str, ...]
            detail=jsonb_to_dict(rec["detail"]) or {},
        )
        for rec in records
    ]


async def _check_reclaim_visibility_risk(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    *,
    visibility_delay: timedelta | None = None,
) -> list[LongRunningJobEventsWriter]:
    """Diagnostic: transactions holding a lock on ``job_events`` for
    longer than *visibility_delay*, a candidate cause of a silently
    missed ``poll_reclaim_events`` event. See
    :class:`LongRunningJobEventsWriter`. Not part of the ``Backend``
    protocol (diagnostic, not a core operation), ``InMemoryBackend``
    therefore has no equivalent, so a dedicated monitoring loop consuming
    this must branch on backend type (or ``getattr``-probe, as
    ``taskq.client._taskq._probe_visibility_risk`` does). Wired into
    ``TaskQ.watch_reclaims`` on a slow cadence by default (see
    ``taskq.client._taskq._probe_visibility_risk``); also callable
    directly from a dedicated monitoring/alerting loop that wants a
    tighter cadence or its own sink. Deliberately not on the per-poll
    hot path.
    """
    delay = visibility_delay if visibility_delay is not None else RECLAIM_EVENT_VISIBILITY_DELAY
    async with _bounded_checkout(pool, "check_reclaim_visibility_risk") as conn:
        records = await conn.fetch(sql.check_reclaim_visibility_risk, delay)
    return [
        LongRunningJobEventsWriter(
            pid=rec["pid"],
            xact_start=rec["xact_start"],
            xact_age_seconds=rec["xact_age_seconds"],
        )
        for rec in records
    ]

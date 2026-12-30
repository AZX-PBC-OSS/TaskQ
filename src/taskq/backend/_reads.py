"""Read-only query operations for PostgresBackend.

``get``, ``list_jobs``, ``count_pending_jobs``, ``get_attempts``, the
``job_events`` cursor reads (``get_events``, ``poll_reclaim_events``,
``poll_job_events``, ``latest_event_id``), the bounded ``queue_summary`` /
``list_workers`` operational reads, and the bounded ``has_active_descendants``
existence read live here as module-level functions taking
``(pool, sql: SqlTemplates, ...)`` parameters.
"""

from collections.abc import Sequence
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Final, cast
from uuid import UUID

from taskq.backend._cursor import ordering_for
from taskq.backend._filter_sql import build_filter_conditions
from taskq.backend._protocol import (
    ActorSnapshot,
    AttemptRow,
    EventBatch,
    EventRow,
    JobFilter,
    JobId,
    JobRow,
    LongRunningJobEventsWriter,
    QueueDepthSummary,
    QueueSummary,
    WorkerFleetSummary,
    WorkerInfo,
    normalize_event_job_id_filter,
    normalize_event_string_filter,
    validate_event_poll_bounds,
    validate_event_visibility_delay,
    validate_has_active_descendants_bounds,
    validate_list_workers_bounds,
    validate_queue_summary_bounds,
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
    DEFAULT_EVENT_POLL_LIMIT,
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
    "_get_actor_snapshots",
    "_get_attempts",
    "_get_events",
    "_has_active_descendants",
    "_latest_event_id",
    "_list_jobs",
    "_list_workers",
    "_poll_job_events",
    "_poll_reclaim_events",
    "_queue_summary",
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
    """Grouped pending+scheduled counts per effective routing queue (the
    admission count the max_pending cap governs), the backpressure read's
    DEPTH half.

    One grouped aggregate per call, with disjoint provenance arms keeping
    the requested queues as index-level queue/actor conditions rather than
    walking every queue's live backlog. A queue with no pending/scheduled
    rows is absent from the result and reads 0 client-side. An empty queues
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
    """The parent's pending children, exact and grouped by each child's
    effective routing queue (the backpressure read's FAN-out half), served
    by the partial index ``jobs_parent_pending_idx`` whose predicate the
    count's quals repeat verbatim, with the actor_config join a per-row
    primary-key lookup.

    ``parent_id`` is a plain column, no foreign key (see
    01.00.23_01_pre_jobs_parent_id.sql): a purged or never-existed
    parent is the same defined-empty result, the count never joins to
    the parent row.
    """
    async with _bounded_checkout(pool, "count_pending_children_by_queue") as conn:
        records = await conn.fetch(sql.count_pending_children_by_queue, parent_id)
    return {str(rec["queue"]): int(rec["cnt"]) for rec in records}


async def _has_active_descendants(
    pool: CheckoutPool,
    sql: SqlTemplates,
    root_job_id: JobId,
    *,
    timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the statement's server-side bound, which an enclosing asyncio.timeout() cannot provide.
    acquire_timeout: float | None = None,
) -> bool:
    """Bounded existence check over a root job's live descendants
    (see ``Backend.has_active_descendants``).

    One ``READ ONLY`` transaction, so the statement cannot write, with the
    caller's deadline armed as a transaction-local ``statement_timeout``.
    ``PostgresBackend`` applies the same budget to raw-pool acquisition;
    checkout-only adapters own their acquisition budget. A
    custom plan is forced for the same reason the operational reads force it:
    a generic plan formed while the table was small must not outlive that
    shape, and this check's value is that it is served by the root-lineage
    partial index instead of a table walk. Accepts any
    :class:`~taskq.connections.CheckoutPool`, so the FastAPI progress bridge
    runs this exact statement from its bounded pool as well; bounds are
    validated here too, so a direct caller of this helper is refused
    identically to the backend method.
    """
    validate_has_active_descendants_bounds(timeout=timeout)
    statement_timeout_ms = _statement_timeout_ms(timeout)
    checkout = (
        _bounded_checkout(pool, "has_active_descendants")
        if acquire_timeout is None
        else _bounded_checkout(
            cast(
                "asyncpg.Pool", pool
            ),  # Why: only PostgresBackend supplies an acquire budget, and its worker pool is a raw asyncpg pool.
            "has_active_descendants",
            acquire_timeout=acquire_timeout,
        )
    )
    async with checkout as conn:  # noqa: SIM117  # Why: the transaction context needs the connection this checkout binds; the two cannot be flattened.
        async with conn.transaction(readonly=True):
            # set_config binds; SET LOCAL cannot. Both settings are
            # transaction-local, so neither outlives this read.
            await conn.execute(
                "SELECT set_config('statement_timeout', $1, true), "
                "set_config('plan_cache_mode', 'force_custom_plan', true)",
                f"{statement_timeout_ms}ms",
            )
            found = await conn.fetchval(sql.has_active_descendants, str(root_job_id))
    return found is not None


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


async def _get_actor_snapshots(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
) -> dict[str, ActorSnapshot]:
    """Whole-table folded ``actor_config`` snapshot, one row per actor.

    ``queue``, ``max_pending``, ``default_priority`` and ``actor_tags`` are
    read together in one statement so the client-side capacity cache pays one
    control-plane round trip per TTL and every field describes the same row
    version. ``actor_tags`` materialises as an immutable tuple and SQL
    ``NULL`` stays ``None``.
    """
    async with _bounded_checkout(pool, "get_actor_snapshots") as conn:
        records = await conn.fetch(sql.list_actor_snapshots)
    return {
        str(rec["actor"]): ActorSnapshot(
            queue=str(rec["queue"]),
            max_pending=rec["max_pending"],
            default_priority=rec["default_priority"],
            actor_tags=tuple(rec["actor_tags"]) if rec["actor_tags"] is not None else None,
        )
        for rec in records
    }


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


_OPERATIONAL_READ_MAX_STATEMENT_TIMEOUT_MS: Final[int] = 2_147_483_647
"""PostgreSQL's ``statement_timeout`` GUC is int4 milliseconds."""

_POSTGRES_MAX_LIMIT: Final[int] = 2**63 - 1
"""PostgreSQL's ``LIMIT`` count is int8; cap the one-row look-ahead to it."""


def _statement_timeout_ms(timeout: float) -> int:
    """Convert an operational read's seconds to a positive int4 millisecond bound.

    Sub-millisecond requests floor to 1ms rather than disabling the bound,
    and an absurdly large request clamps to the GUC's own ceiling instead of
    failing the bind with a number the server cannot represent.
    """
    if timeout >= _OPERATIONAL_READ_MAX_STATEMENT_TIMEOUT_MS / 1000:
        return _OPERATIONAL_READ_MAX_STATEMENT_TIMEOUT_MS
    return max(1, int(timeout * 1000))


async def _queue_summary(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    *,
    limit: int,
    timeout: float,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes SET LOCAL statement_timeout inside the transaction, the server-side bound an enclosing asyncio.timeout() cannot provide.
) -> QueueSummary:
    """Bounded live-queue snapshot (see ``Backend.queue_summary``).

    One ``REPEATABLE READ READ ONLY`` transaction gives every value the same
    snapshot: the clock/due-age/expired-lease statement runs first to establish
    both the snapshot and ``captured_at``, and a single per-queue aggregation
    then returns both the fleet totals row and the paused-first queue page
    capped at ``limit + 1`` so the caller learns truncation without
    materialising an unbounded queue list or scanning live jobs twice. The
    server-side ``statement_timeout`` bounds each statement, and the same
    budget bounds pool acquisition. No statement reads terminal ``jobs``
    rows or ``job_attempts``.
    """
    validate_queue_summary_bounds(limit=limit, timeout=timeout)
    page_fetch_limit = min(limit + 1, _POSTGRES_MAX_LIMIT)
    statement_timeout_ms = _statement_timeout_ms(timeout)
    async with _bounded_checkout(  # noqa: SIM117  # Why: the transaction context needs the connection this checkout binds; the two cannot be flattened.
        pool, "queue_summary", acquire_timeout=timeout
    ) as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            # set_config binds; SET LOCAL cannot. force_custom_plan replans
            # against the table's CURRENT shape so a generic plan cached while
            # the table was small cannot keep a history scan after terminal
            # history grows. Both settings are transaction-local.
            await conn.execute(
                "SELECT set_config('statement_timeout', $1, true), "
                "set_config('plan_cache_mode', 'force_custom_plan', true)",
                f"{statement_timeout_ms}ms",
            )
            scalars = await conn.fetchrow(sql.queue_summary_scalars)
            assert scalars is not None  # the clock CTE always contributes one row
            queue_records = await conn.fetch(sql.queue_summary_queues, page_fetch_limit)
    assert queue_records and bool(queue_records[0]["is_total"])
    totals = queue_records[0]
    page_records = queue_records[1:]
    oldest_due_age = scalars["oldest_due_age_seconds"]
    return QueueSummary(
        captured_at=scalars["captured_at"],
        pending_jobs=int(totals["pending"]),
        scheduled_jobs=int(totals["scheduled"]),
        running_jobs=int(totals["running"]),
        oldest_due_age_seconds=(None if oldest_due_age is None else float(oldest_due_age)),
        expired_lease_jobs=int(scalars["expired_lease_jobs"]),
        queues=tuple(
            QueueDepthSummary(
                queue=str(rec["queue"]),
                pending=int(rec["pending"]),
                scheduled=int(rec["scheduled"]),
                running=int(rec["running"]),
                paused=bool(rec["paused"]),
                max_concurrent=(
                    None if rec["max_concurrent"] is None else int(rec["max_concurrent"])
                ),
            )
            for rec in page_records[:limit]
        ),
        truncated=len(page_records) > limit,
    )


async def _list_workers(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    *,
    liveness_seconds: int,
    limit: int,
    timeout: float,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes SET LOCAL statement_timeout inside the transaction, the server-side bound an enclosing asyncio.timeout() cannot provide.
) -> WorkerFleetSummary:
    """Bounded worker-fleet snapshot (see ``Backend.list_workers``).

    One ``REPEATABLE READ READ ONLY`` transaction gives the fleet counts and
    the worker page the same snapshot. The fleet statement runs first and its
    ``statement_timestamp()`` is bound into the page, so one server-clock
    instant classifies liveness for both halves and a worker sitting exactly
    on the window boundary cannot be alive in one and stale in the other. The
    page is capped at ``limit + 1`` so the caller learns truncation without
    materialising an unbounded worker list. The server-side
    ``statement_timeout`` bounds each statement, and the same budget bounds
    pool acquisition. No statement reads a terminal ``jobs`` row or a
    ``job_attempts`` row.
    """
    validate_list_workers_bounds(liveness_seconds=liveness_seconds, limit=limit, timeout=timeout)
    page_fetch_limit = min(limit + 1, _POSTGRES_MAX_LIMIT)
    statement_timeout_ms = _statement_timeout_ms(timeout)
    sql_liveness_seconds = Decimal(liveness_seconds)
    async with _bounded_checkout(  # noqa: SIM117  # Why: the transaction context needs the connection this checkout binds; the two cannot be flattened.
        pool, "list_workers", acquire_timeout=timeout
    ) as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            # set_config binds; SET LOCAL cannot. force_custom_plan replans
            # against the tables' CURRENT shape so a generic plan formed while
            # the fleet or running population was smaller cannot outlive that
            # shape. Both settings are transaction-local.
            await conn.execute(
                "SELECT set_config('statement_timeout', $1, true), "
                "set_config('plan_cache_mode', 'force_custom_plan', true)",
                f"{statement_timeout_ms}ms",
            )
            fleet = await conn.fetchrow(sql.list_workers_fleet, sql_liveness_seconds)
            assert fleet is not None  # an aggregate with no GROUP BY always answers one row
            worker_records = await conn.fetch(
                sql.list_workers_page,
                fleet["captured_at"],
                sql_liveness_seconds,
                page_fetch_limit,
            )
    return WorkerFleetSummary(
        captured_at=fleet["captured_at"],
        workers=tuple(
            WorkerInfo(
                worker_id=rec["worker_id"],
                hostname=str(rec["hostname"]),
                pid=int(rec["pid"]),
                queues=tuple(str(queue) for queue in rec["queues"]),
                started_at=rec["started_at"],
                last_seen_at=rec["last_seen_at"],
                last_seen_age_seconds=float(rec["last_seen_age_seconds"]),
                is_alive=bool(rec["is_alive"]),
                is_leader=bool(rec["is_leader"]),
                running_jobs=int(rec["running_jobs"]),
                worker_label=(None if rec["worker_label"] is None else str(rec["worker_label"])),
            )
            for rec in worker_records[:limit]
        ),
        active_count=int(fleet["active_count"]),
        stale_count=int(fleet["stale_count"]),
        has_live_leader=bool(fleet["has_live_leader"]),
        liveness_window_seconds=liveness_seconds,
        truncated=len(worker_records) > limit,
    )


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
    return [_event_row_from_record(rec) for rec in records]


def _event_row_from_record(rec: "asyncpg.Record") -> EventRow:
    return EventRow(
        event_id=rec["event_id"],
        job_id=JobId(rec["job_id"]),
        occurred_at=rec["occurred_at"],
        kind=rec["kind"],
        detail=jsonb_to_dict(rec["detail"]) or {},
    )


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
    return [_event_row_from_record(rec) for rec in records]


async def _poll_job_events(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    after_id: int,
    *,
    kinds: Sequence[str] | None = None,
    actors: Sequence[str] | None = None,
    queues: Sequence[str] | None = None,
    job_ids: Sequence[UUID | str] | UUID | str | None = None,
    limit: int = DEFAULT_EVENT_POLL_LIMIT,
    visibility_delay: timedelta | None = None,
) -> EventBatch:
    """One bounded forward page of ``job_events`` (see
    ``Backend.poll_job_events``).

    Only the ``actors``/``queues`` filters need the owning job's columns,
    so only those select the joined render; everything else reads
    ``job_events`` alone.
    """
    delay = validate_event_poll_bounds(after_id, limit, visibility_delay)
    # Normalized before the checkout: a malformed filter must fail closed
    # at the Python boundary (ValueError naming job_ids) rather than at
    # driver bind time, and a bare UUID/string must be one value rather
    # than a character-split array.
    job_id_filter = normalize_event_job_id_filter(job_ids)
    joins_jobs = actors is not None or queues is not None
    statement = sql.poll_job_events_with_actor_queue_filter if joins_jobs else sql.poll_job_events
    params: list[object] = [
        after_id,
        limit,
        delay,
        None if kinds is None else list(normalize_event_string_filter(kinds)),
        None if job_id_filter is None else list(job_id_filter),
    ]
    if joins_jobs:
        params.append(None if actors is None else list(normalize_event_string_filter(actors)))
        params.append(None if queues is None else list(normalize_event_string_filter(queues)))
    async with _bounded_checkout(pool, "poll_job_events") as conn:
        records = await conn.fetch(statement, *params)
    # The ``scan`` CTE always contributes its one row (the LEFT JOIN root),
    # so the page metadata rides on every record; event columns are NULL on
    # that root alone when the filters matched nothing.
    scan = records[0]
    return EventBatch(
        events=tuple(_event_row_from_record(rec) for rec in records if rec["event_id"] is not None),
        next_cursor=int(scan["next_cursor"]),
        has_more=bool(scan["has_more"]),
    )


async def _latest_event_id(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    *,
    visibility_delay: timedelta | None = None,
) -> int:
    """The visibility-delay-anchored startup watermark (see
    ``Backend.latest_event_id``). Validated and defaulted here so a
    direct caller of the module function is refused identically to the
    protocol entry point."""
    delay = validate_event_visibility_delay(visibility_delay)
    async with _bounded_checkout(pool, "latest_event_id") as conn:
        value = await conn.fetchval(sql.latest_event_id, delay)
    return int(value or 0)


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
    ``taskq.client._event_cursor.probe_visibility_risk`` does). Wired into
    ``TaskQ.watch_reclaims`` and ``TaskQ.watch_events`` on a slow cadence by default (see
    ``taskq.client._event_cursor.maybe_probe_visibility_risk``); also callable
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

"""Cron schedule CRUD, convergence, and bounded bulk lifecycle operations for PostgresBackend.

The schedule create/converge/list/update/delete and bulk disable/recovery
operations live here as module-level functions taking the worker pool and a
pre-rendered :class:`ScheduleSql` bundle so
:class:`~taskq.backend.postgres.PostgresBackend` can delegate without exposing
private SQL templates across module boundaries.
"""

import asyncio
import time
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import Final
from uuid import UUID

import asyncpg
import structlog

from taskq._json import loads
from taskq.backend._protocol import (
    DstStrategy,
    ScheduleConvergenceResult,
    ScheduleCreateArgs,
    ScheduleDisabledBy,
    ScheduleListArgs,
    ScheduleRecord,
    ScheduleUpdateArgs,
    initial_schedule_disabled_by,
    normalize_orphan_schedule_prune_scope,
    normalize_schedule_text_collection,
    validate_schedule_list_args,
)
from taskq.backend._records import jsonb_param
from taskq.backend._txn_gucs import (
    bounded_batch_gucs,
    deadlock_backoff_seconds,
    is_transaction_timeout,
)
from taskq.connections import (
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage] # Why: the one implementation of the bounded pool checkout (release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises); a local copy would drift from the discipline it documents.
    _RetryGuard,  # pyright: ignore[reportPrivateUsage] # Why: the annotation seam for _with_fresh_connection_retry's op parameter.
    _with_fresh_connection_retry,  # pyright: ignore[reportPrivateUsage] # Why: the shared dead-on-acquire retry; a local copy would drift from the discipline it documents.
)
from taskq.constants import (
    DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    validate_positive,
)
from taskq.constants import validate_acquire_timeout as _validate_acquire_timeout
from taskq.cron import compute_next_fire_after
from taskq.obs import ScheduleBulkDrainOperation, get_logger, record_schedule_bulk_drain_timeout

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

__all__ = [
    "DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE",
    "ScheduleSql",
    "converge_schedule",
    "create_schedule",
    "delete_schedule",
    "delete_schedule_by_name",
    "disable_schedules_for_actors",
    "get_schedule_by_name",
    "list_schedules",
    "prune_orphan_schedules",
    "recover_auto_disabled_schedules",
    "schedule_record_from_record",
    "update_schedule",
]

_ZERO_UUID: Final[UUID] = UUID(int=0)
_SCHEDULE_DRAIN_DEADLOCK_ATTEMPTS: Final[int] = 3
_SCHEDULE_DRAIN_LOG_SAMPLE_LIMIT: Final[int] = 5
_INT4_MAX_MS: Final[int] = 2_147_483_647


def _update_timeout_bounds_ms(acquire_timeout: float) -> tuple[int, int]:
    """Derive ``(lock_timeout_ms, statement_timeout_ms)`` for ``update_schedule``.

    ``lock_timeout_ms`` mirrors *acquire_timeout* in milliseconds (5 000 ms on
    ``TaskQ`` clients and at the default worker ``TASKQ_DISPATCHER_COMMAND_TIMEOUT``);
    ``statement_timeout_ms`` is strictly higher (``max(lock_ms + 500, (lock_ms * 3) // 2)``,
    7 500 ms at the 5 s default) so row-lock contention surfaces
    deterministically as SQLSTATE ``55P03`` (``LockNotAvailableError``) rather
    than racing with ``57014``, while remaining strictly below ``TaskQ``'s
    10.0 s client-pool ``command_timeout`` floor so server-side cancellation
    always beats asyncpg's bare client ``TimeoutError``.
    """
    lock_ms = min(max(1, round(acquire_timeout * 1000)), _INT4_MAX_MS)
    stmt_ms = min(max(lock_ms + 500, (lock_ms * 3) // 2), _INT4_MAX_MS)
    return lock_ms, stmt_ms


# Schedule SQL templates.  ``{schema}`` is interpolated via ``.format`` at
# build time (schema is validated against _IDENT_RE by the caller), which
# keeps the surface free of f-string S608 noise.
_SCHEDULE_CREATE_SQL = """\
INSERT INTO "{schema}".cron_schedules
(id, actor, name, cron_expr, timezone, dst_strategy, overlap_policy, payload_factory, enabled,
 next_fire_at, identity_key, metadata, disabled_by)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13)
RETURNING *"""

_SCHEDULE_CONVERGE_SQL = """\
INSERT INTO "{schema}".cron_schedules AS existing (
    id,
    actor,
    name,
    cron_expr,
    timezone,
    dst_strategy,
    overlap_policy,
    payload_factory,
    enabled,
    next_fire_at,
    identity_key,
    metadata,
    disabled_by
)
VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13
)
ON CONFLICT (actor, name) DO UPDATE SET
    cron_expr = EXCLUDED.cron_expr,
    timezone = EXCLUDED.timezone,
    dst_strategy = EXCLUDED.dst_strategy,
    overlap_policy = EXCLUDED.overlap_policy,
    payload_factory = EXCLUDED.payload_factory,
    identity_key = EXCLUDED.identity_key,
    metadata = CASE
        WHEN EXCLUDED.metadata ? 'static_payload'
            THEN existing.metadata
                 || jsonb_build_object(
                        'static_payload',
                        EXCLUDED.metadata -> 'static_payload'
                    )
        ELSE existing.metadata - 'static_payload'
    END,
    next_fire_at = CASE
        WHEN existing.cron_expr IS DISTINCT FROM EXCLUDED.cron_expr
          OR existing.timezone IS DISTINCT FROM EXCLUDED.timezone
          OR existing.dst_strategy IS DISTINCT FROM EXCLUDED.dst_strategy
            THEN EXCLUDED.next_fire_at
        ELSE existing.next_fire_at
    END
RETURNING
    (OLD.id IS NULL) AS created,
    NEW.id,
    NEW.actor,
    NEW.name,
    NEW.cron_expr,
    NEW.timezone,
    NEW.dst_strategy,
    NEW.overlap_policy,
    NEW.payload_factory,
    NEW.identity_key,
    NEW.enabled,
    NEW.disabled_by,
    NEW.last_fired_at,
    NEW.last_fire_error,
    NEW.consecutive_failures,
    NEW.next_fire_at,
    NEW.metadata"""

_SCHEDULE_LIST_SQL = """\
SELECT id, actor, name, cron_expr, timezone, dst_strategy, overlap_policy,
       payload_factory, enabled, last_fired_at, last_fire_error,
       consecutive_failures, next_fire_at, identity_key, metadata, disabled_by
FROM "{schema}".cron_schedules"""

_SCHEDULE_UPDATE_SQL = """\
UPDATE "{schema}".cron_schedules SET"""

_SCHEDULE_DELETE_SQL = """\
DELETE FROM "{schema}".cron_schedules WHERE id = $1"""

# The by-name pair reads and deletes straight off the
# cron_schedules_actor_name_key UNIQUE (actor, name) index
# (01.00.01_01_pre_per_property_cron.sql), so both are single-index-entry
# statements with no per-actor scan to filter in Python.
_SCHEDULE_SELECT_BY_ACTOR_NAME_SQL = """\
SELECT * FROM "{schema}".cron_schedules WHERE actor = $1 AND name = $2"""

_SCHEDULE_DELETE_BY_ACTOR_NAME_SQL = """\
DELETE FROM "{schema}".cron_schedules WHERE actor = $1 AND name = $2 RETURNING id"""

_SCHEDULE_SELECT_BY_ID_SQL = """\
SELECT * FROM "{schema}".cron_schedules WHERE id = $1"""

_SCHEDULE_SELECT_FOR_UPDATE_SQL = """\
SELECT cron_expr, timezone, dst_strategy, clock_timestamp() AS server_now
FROM "{schema}".cron_schedules
WHERE id = $1
FOR UPDATE"""

# Bounded keyset drains use plain FOR UPDATE (not SKIP LOCKED) in canonical id
# order so a row transiently locked by tick_cron waits briefly and is processed
# rather than skipped past the keyset cursor.
_SCHEDULE_DISABLE_BATCH_SQL = """\
WITH batch AS MATERIALIZED (
    SELECT s.id
    FROM "{schema}".cron_schedules AS s
    WHERE s.actor = ANY($1::text[])
      AND s.enabled
      AND s.id > $2::uuid
    ORDER BY s.id
    LIMIT $3
    FOR UPDATE
),
disabled AS (
    UPDATE "{schema}".cron_schedules AS s
    SET enabled = false,
        disabled_by = 'auto',
        consecutive_failures = 0,
        last_fire_error = NULL
    WHERE s.id IN (SELECT id FROM batch)
      AND s.enabled
    RETURNING s.id
)
SELECT
    (SELECT count(*) FROM batch) AS matched_count,
    (SELECT id FROM batch ORDER BY id DESC LIMIT 1) AS last_id,
    (SELECT count(*) FROM disabled) AS affected_count"""

_SCHEDULE_RECOVER_BATCH_SQL = """\
WITH batch AS MATERIALIZED (
    SELECT s.id
    FROM "{schema}".cron_schedules AS s
    WHERE s.actor = ANY($1::text[])
      AND ($4::text[] IS NULL OR s.name = ANY($4::text[]))
      AND NOT s.enabled
      AND s.disabled_by = 'auto'
      AND s.id > $2::uuid
    ORDER BY s.id
    LIMIT $3
    FOR UPDATE
),
recovered AS (
    UPDATE "{schema}".cron_schedules AS s
    SET enabled = true,
        disabled_by = NULL,
        consecutive_failures = 0,
        last_fire_error = NULL
    WHERE s.id IN (SELECT id FROM batch)
      AND NOT s.enabled
      AND s.disabled_by = 'auto'
    RETURNING s.id
)
SELECT
    (SELECT count(*) FROM batch) AS matched_count,
    (SELECT id FROM batch ORDER BY id DESC LIMIT 1) AS last_id,
    (SELECT count(*) FROM recovered) AS affected_count"""

# The keep-set is a plain unnest (not MATERIALIZED) so the planner can turn the
# NOT EXISTS into a hash anti-join instead of re-scanning the declared keys per
# candidate row: a per-tenant registry can carry thousands of pairs.
_SCHEDULE_PRUNE_ORPHANS_BATCH_SQL = """\
WITH keep_keys AS (
    SELECT t.actor, t.name
    FROM unnest($4::text[], $5::text[]) AS t(actor, name)
),
batch AS MATERIALIZED (
    SELECT s.id
    FROM "{schema}".cron_schedules AS s
    WHERE s.actor = ANY($1::text[])
      AND NOT EXISTS (
          SELECT 1 FROM keep_keys AS k WHERE k.actor = s.actor AND k.name = s.name
      )
      AND s.id > $2::uuid
    ORDER BY s.id
    LIMIT $3
    FOR UPDATE
),
deleted AS (
    DELETE FROM "{schema}".cron_schedules AS s
    WHERE s.id IN (SELECT id FROM batch)
    RETURNING s.id
)
SELECT
    (SELECT count(*) FROM batch) AS matched_count,
    (SELECT id FROM batch ORDER BY id DESC LIMIT 1) AS last_id,
    (SELECT count(*) FROM deleted) AS affected_count"""


@dataclass(frozen=True, slots=True)
class ScheduleSql:
    """Pre-rendered SQL strings for the cron_schedules table."""

    create: str
    converge: str
    list_select: str
    update: str
    delete: str
    select_by_actor_name: str
    delete_by_actor_name: str
    select_by_id: str
    select_for_update: str
    disable_for_actors_batch: str
    recover_batch: str
    prune_orphans_batch: str

    @staticmethod
    def build(schema: str) -> "ScheduleSql":
        return ScheduleSql(
            create=_SCHEDULE_CREATE_SQL.format(schema=schema),
            converge=_SCHEDULE_CONVERGE_SQL.format(schema=schema),
            list_select=_SCHEDULE_LIST_SQL.format(schema=schema),
            update=_SCHEDULE_UPDATE_SQL.format(schema=schema),
            delete=_SCHEDULE_DELETE_SQL.format(schema=schema),
            select_by_actor_name=_SCHEDULE_SELECT_BY_ACTOR_NAME_SQL.format(schema=schema),
            delete_by_actor_name=_SCHEDULE_DELETE_BY_ACTOR_NAME_SQL.format(schema=schema),
            select_by_id=_SCHEDULE_SELECT_BY_ID_SQL.format(schema=schema),
            select_for_update=_SCHEDULE_SELECT_FOR_UPDATE_SQL.format(schema=schema),
            disable_for_actors_batch=_SCHEDULE_DISABLE_BATCH_SQL.format(schema=schema),
            recover_batch=_SCHEDULE_RECOVER_BATCH_SQL.format(schema=schema),
            prune_orphans_batch=_SCHEDULE_PRUNE_ORPHANS_BATCH_SQL.format(schema=schema),
        )


def schedule_record_from_record(rec: "asyncpg.Record") -> ScheduleRecord:
    """Convert an asyncpg Record from ``cron_schedules`` into ScheduleRecord."""
    d: dict[str, object] = dict(rec)
    # converge_schedule projects ``(OLD.id IS NULL) AS created`` alongside the
    # table columns; drop it explicitly rather than relying on extra="ignore".
    d.pop("created", None)
    # The stored column is ``overlap_policy`` (the SQL vocabulary); the public
    # record field is ``overlap``.
    d["overlap"] = d.pop("overlap_policy")
    raw_meta: object = d.get("metadata")
    if raw_meta is not None and not isinstance(raw_meta, dict):
        d["metadata"] = loads(str(raw_meta))
    return ScheduleRecord.model_validate(d)


async def create_schedule(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    args: ScheduleCreateArgs,
    *,
    acquire_timeout: float | None = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> ScheduleRecord:
    """Insert a row into ``cron_schedules`` and return it.

    Does not suppress ``UniqueViolationError``, callers handle it
    (the ``(actor, name)`` UNIQUE constraint).  ``next_fire_at`` is provided by the
    caller (computed client-side via ``compute_next_fire_after``).

    A fresh row starts with ``disabled_by = NULL``. An operator-owned
    schedule created disabled (``owner='operator'``, ``enabled=False``)
    carries ``disabled_by='operator'`` from birth: an operator's creation
    intent is provenance, not a stale auto-disable, so no boot reverts it.
    """
    from taskq._ids import new_uuid

    if acquire_timeout is not None:
        _validate_acquire_timeout(acquire_timeout)
    sid = new_uuid()
    metadata_json = jsonb_param(args.metadata) or "{}"
    disabled_by = initial_schedule_disabled_by(args)
    async with _bounded_checkout(pool, "create_schedule", acquire_timeout=acquire_timeout) as conn:
        row = await conn.fetchrow(
            sql.create,
            sid,
            args.actor,
            args.name,
            args.cron_expr,
            args.timezone,
            args.dst_strategy,
            args.overlap,
            args.payload_factory,
            args.enabled,
            args.next_fire_at,
            args.identity_key,
            metadata_json,
            disabled_by,
        )
    assert row is not None
    return schedule_record_from_record(row)


async def converge_schedule(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    args: ScheduleCreateArgs,
    *,
    acquire_timeout: float | None = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> ScheduleConvergenceResult:
    """Atomically insert or converge a ``cron_schedules`` definition by ``(actor, name)``.

    On conflict, updates only the definition columns (``cron_expr``,
    ``timezone``, ``dst_strategy``, ``overlap_policy``, ``payload_factory``,
    ``identity_key``, and ``metadata['static_payload']``) and recomputes
    ``next_fire_at`` only when ``cron_expr``, ``timezone``, or
    ``dst_strategy`` actually changed. Preserves ``enabled``,
    ``disabled_by``, failure counters, and unrelated metadata keys.
    """
    from taskq._ids import new_uuid

    if acquire_timeout is not None:
        _validate_acquire_timeout(acquire_timeout)
    sid = new_uuid()
    metadata_json = jsonb_param(args.metadata) or "{}"
    disabled_by = initial_schedule_disabled_by(args)
    async with _bounded_checkout(
        pool, "converge_schedule", acquire_timeout=acquire_timeout
    ) as conn:
        row = await conn.fetchrow(
            sql.converge,
            sid,
            args.actor,
            args.name,
            args.cron_expr,
            args.timezone,
            args.dst_strategy,
            args.overlap,
            args.payload_factory,
            args.enabled,
            args.next_fire_at,
            args.identity_key,
            metadata_json,
            disabled_by,
        )
    assert row is not None
    return ScheduleConvergenceResult(
        schedule=schedule_record_from_record(row),
        created=bool(row["created"]),
    )


def _build_schedule_list_query(
    sql: ScheduleSql,
    validated: ScheduleListArgs,
) -> tuple[str, list[object]]:
    """Render the parameterized ``list_schedules`` statement and bind params.

    Predicates are appended in fixed order ``actor``, ``enabled``,
    ``disabled_by``, ``id > $n::uuid``, with every value bound through a
    ``$n`` placeholder. ``ORDER BY id ASC`` is unconditional; ``LIMIT $n`` is
    appended last only when the request supplies a limit.
    """
    clauses: list[str] = []
    params: list[object] = []
    if validated.actor is not None:
        params.append(validated.actor)
        clauses.append(f"actor = ${len(params)}")
    if validated.enabled is not None:
        params.append(validated.enabled)
        clauses.append(f"enabled = ${len(params)}")
    if validated.disabled_by is not None:
        params.append(validated.disabled_by)
        clauses.append(f"disabled_by = ${len(params)}")
    if validated.cursor is not None:
        params.append(validated.cursor)
        clauses.append(f"id > ${len(params)}::uuid")
    statement = sql.list_select
    if clauses:
        statement = f"{statement} WHERE {' AND '.join(clauses)}"
    statement = f"{statement} ORDER BY id ASC"
    if validated.limit is not None:
        params.append(validated.limit)
        statement = f"{statement} LIMIT ${len(params)}"
    return statement, params


async def list_schedules(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    *,
    actor: str | None = None,
    enabled: bool | None = None,
    disabled_by: ScheduleDisabledBy | None = None,
    limit: int | None = None,
    cursor: UUID | str | None = None,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> list[ScheduleRecord]:
    """List ``cron_schedules`` in ``id ASC`` keyset order.

    Arguments and *acquire_timeout* are validated before any pool checkout;
    ``disabled_by=None`` is unfiltered, ``cursor`` is an exclusive keyset
    bound, and ``limit=None`` reads the whole suffix.
    """
    validated = validate_schedule_list_args(
        actor=actor,
        enabled=enabled,
        disabled_by=disabled_by,
        limit=limit,
        cursor=cursor,
    )
    _validate_acquire_timeout(acquire_timeout)
    statement, params = _build_schedule_list_query(sql, validated)
    async with _bounded_checkout(pool, "list_schedules", acquire_timeout=acquire_timeout) as conn:
        rows = await conn.fetch(statement, *params)
    return [schedule_record_from_record(r) for r in rows]


async def get_schedule_by_name(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    actor: str,
    name: str = "",
    *,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> ScheduleRecord | None:
    """Read the schedule keyed by ``(actor, name)``, or ``None`` when absent.

    One statement against the ``(actor, name)`` unique index; the caller's
    validated key reaches the index unchanged, so this never degrades into a
    per-actor list the caller must filter.
    """
    _validate_acquire_timeout(acquire_timeout)
    async with _bounded_checkout(
        pool, "get_schedule_by_name", acquire_timeout=acquire_timeout
    ) as conn:
        row = await conn.fetchrow(sql.select_by_actor_name, actor, name)
    return None if row is None else schedule_record_from_record(row)


async def delete_schedule_by_name(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    actor: str,
    name: str = "",
    *,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> bool:
    """Delete the schedule keyed by ``(actor, name)``.

    Returns whether a row was deleted, derived from the DELETE's own
    ``RETURNING id`` rather than a preceding read, so the check and the
    deletion are one atomic statement and a repeat call reports ``False``.
    """
    _validate_acquire_timeout(acquire_timeout)
    async with _bounded_checkout(
        pool, "delete_schedule_by_name", acquire_timeout=acquire_timeout
    ) as conn:
        deleted_id = await conn.fetchval(sql.delete_by_actor_name, actor, name)
    return deleted_id is not None


def _build_update_clause(
    args: ScheduleUpdateArgs,
    *,
    next_fire_at_override: datetime | None,
) -> tuple[list[str], list[object]]:
    """Build parameterized ``SET`` clauses for ``update_schedule``."""
    sets: list[str] = []
    params: list[object] = []
    idx = 1

    if args.cron_expr is not None:
        idx += 1
        sets.append(f"cron_expr = ${idx}")
        params.append(args.cron_expr)
    if args.timezone is not None:
        idx += 1
        sets.append(f"timezone = ${idx}")
        params.append(args.timezone)
    if args.dst_strategy is not None:
        idx += 1
        sets.append(f"dst_strategy = ${idx}")
        params.append(args.dst_strategy)
    if args.overlap is not None:
        idx += 1
        sets.append(f"overlap_policy = ${idx}")
        params.append(args.overlap)
    effective_next_fire_at = (
        args.next_fire_at if args.next_fire_at is not None else next_fire_at_override
    )
    if effective_next_fire_at is not None:
        idx += 1
        sets.append(f"next_fire_at = ${idx}")
        params.append(effective_next_fire_at)
    if args.enabled is not None:
        idx += 1
        sets.append(f"enabled = ${idx}")
        params.append(args.enabled)
        if args.enabled:
            if args.consecutive_failures is None:
                sets.append("consecutive_failures = 0")
            if args.last_fire_error is None:
                sets.append("last_fire_error = NULL")
            sets.append("disabled_by = NULL")
        else:
            sets.append("disabled_by = 'operator'")
    if args.payload_factory is not None:
        idx += 1
        sets.append(f"payload_factory = ${idx}")
        params.append(args.payload_factory)
    elif args.clear_payload_factory:
        sets.append("payload_factory = NULL")
    if args.metadata is not None:
        idx += 1
        sets.append(f"metadata = ${idx}::jsonb")
        params.append(jsonb_param(args.metadata) or "{}")
    if args.consecutive_failures is not None:
        idx += 1
        sets.append(f"consecutive_failures = ${idx}")
        params.append(args.consecutive_failures)
    if args.last_fire_error is not None:
        idx += 1
        sets.append(f"last_fire_error = ${idx}")
        params.append(args.last_fire_error)

    return sets, params


async def update_schedule(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    schedule_id: UUID,
    args: ScheduleUpdateArgs,
    *,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> ScheduleRecord:
    """Update a cron schedule row. Returns the updated row.

    When ``enabled=True``: the UPDATE also clears ``disabled_by = NULL`` and
    resets ``consecutive_failures = 0`` and ``last_fire_error = NULL`` unless
    the caller explicitly supplies ``consecutive_failures`` or
    ``last_fire_error`` (explicitly supplied values win).
    When ``enabled=False``: the UPDATE also sets ``disabled_by = 'operator'``.
    Supplying ``args.metadata`` replaces the stored ``metadata`` map outright,
    whereas :func:`converge_schedule` merges only ``metadata['static_payload']``
    while preserving unrelated metadata keys.

    When ``args.next_fire_at`` is ``None`` and at least one of ``cron_expr``,
    ``timezone``, or ``dst_strategy`` is supplied, locks the target row in a
    single transaction, reads ``clock_timestamp()``, and recomputes
    ``next_fire_at`` only when the effective ``(cron_expr, timezone,
    dst_strategy)`` tuple actually changed. Supplying ``args.overlap`` writes
    ``overlap_policy`` without recomputing ``next_fire_at``. Supplying
    ``args.next_fire_at`` directly writes it in one ``UPDATE``. Every pool
    checkout is bounded by
    *acquire_timeout* and every mutating transaction arms ``SET LOCAL
    lock_timeout`` and ``SET LOCAL statement_timeout`` via
    :func:`bounded_batch_gucs` so an exhausted pool or contended row lock
    surfaces a bounded error instead of parking indefinitely.
    """
    _validate_acquire_timeout(acquire_timeout)
    lock_timeout_ms, statement_timeout_ms = _update_timeout_bounds_ms(acquire_timeout)
    needs_timing_lock = args.next_fire_at is None and (
        args.cron_expr is not None or args.timezone is not None or args.dst_strategy is not None
    )
    if needs_timing_lock:
        async with (
            _bounded_checkout(pool, "update_schedule", acquire_timeout=acquire_timeout) as conn,
            bounded_batch_gucs(
                conn,
                statement_timeout_ms=statement_timeout_ms,
                statement_count=2,
                lock_timeout_ms=lock_timeout_ms,
            ),
        ):
            locked = await conn.fetchrow(sql.select_for_update, schedule_id)
            if locked is None:
                raise KeyError(f"schedule {schedule_id} not found")
            stored_cron: str = locked["cron_expr"]
            stored_tz: str = locked["timezone"]
            stored_dst: DstStrategy = locked["dst_strategy"]
            eff_cron = args.cron_expr if args.cron_expr is not None else stored_cron
            eff_tz = args.timezone if args.timezone is not None else stored_tz
            eff_dst = args.dst_strategy if args.dst_strategy is not None else stored_dst
            computed_next_fire_at: datetime | None = None
            if (eff_cron, eff_tz, eff_dst) != (stored_cron, stored_tz, stored_dst):
                server_now: datetime = locked["server_now"]
                computed_next_fire_at = compute_next_fire_after(
                    eff_cron,
                    eff_tz,
                    server_now,
                    dst_strategy=eff_dst,
                )[0]
            sets, params = _build_update_clause(args, next_fire_at_override=computed_next_fire_at)
            final_sql = f"{sql.update} {', '.join(sets)} WHERE id = $1 RETURNING *"
            row = await conn.fetchrow(final_sql, schedule_id, *params)
        if row is None:
            raise KeyError(f"schedule {schedule_id} not found")
        return schedule_record_from_record(row)

    sets, params = _build_update_clause(args, next_fire_at_override=None)
    if not sets:
        # No fields to update, return current row.
        async with _bounded_checkout(
            pool, "update_schedule", acquire_timeout=acquire_timeout
        ) as conn:
            row = await conn.fetchrow(sql.select_by_id, schedule_id)
        if row is None:
            raise KeyError(f"schedule {schedule_id} not found")
        return schedule_record_from_record(row)

    final_sql = f"{sql.update} {', '.join(sets)} WHERE id = $1 RETURNING *"
    async with (
        _bounded_checkout(pool, "update_schedule", acquire_timeout=acquire_timeout) as conn,
        bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=1,
            lock_timeout_ms=lock_timeout_ms,
        ),
    ):
        row = await conn.fetchrow(final_sql, schedule_id, *params)
    if row is None:
        raise KeyError(f"schedule {schedule_id} not found")
    return schedule_record_from_record(row)


async def delete_schedule(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    schedule_id: UUID,
    *,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> None:
    """Delete a cron schedule.  Idempotent, no error if row missing."""
    _validate_acquire_timeout(acquire_timeout)
    async with _bounded_checkout(pool, "delete_schedule", acquire_timeout=acquire_timeout) as conn:
        await conn.execute(sql.delete, schedule_id)


def _is_drain_timeout(exc: BaseException) -> bool:
    """Return True when *exc* is a client, statement, or transaction deadline timeout.

    Caller task cancellation (``asyncio.CancelledError``) is deliberately
    excluded so client cancellations are not counted as database timeouts.
    """
    return isinstance(exc, (TimeoutError, asyncpg.QueryCanceledError)) or is_transaction_timeout(
        exc
    )


async def _drain_schedule_batch(
    pool: "asyncpg.Pool",
    batch_sql: str,
    operation: ScheduleBulkDrainOperation,
    actors: list[str],
    *,
    names: list[str] | None = None,
    extra_params: tuple[object, ...] = (),
    batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> int:
    """Drain a bounded keyset-ordered schedule mutation across per-batch transactions.

    Why this foreground drain carries its own bounded keyset loop instead of
    reusing the background sweep or bulk-cancel helpers:
    - ``PostgresBackend._run_bounded_sweep`` wraps maintenance-leader sweeps in
      the sweep circuit breaker and meters failures onto
      ``taskq.maintenance_leader.sweep_timeouts`` (which pages
      ``TaskQSweepTimeouts``).
    - ``worker/_leader_sweeps._drain_bounded`` is a leader-only maintenance loop
      that coordinates batch-sizer degradation tiers and leader cancellation.
    - ``_cancel_bulk._drain_cancel_batches`` targets job rows with job-specific
      cursor semantics, retry loops, and ``job_events`` audit writes.

    Instead, each batch here is bounded by its CTE ``LIMIT``, per-batch pool
    checkout *acquire_timeout*, :func:`_with_fresh_connection_retry`, and
    :func:`bounded_batch_gucs` (``SET LOCAL statement_timeout`` with
    ``force_custom_plan=True``), committing independently before the next
    starts. Transient PostgreSQL deadlocks (SQLSTATE ``40P01`` — e.g. against
    ``tick_cron`` locking rows in ``(next_fire_at, id)`` order) are given up to
    3 attempts (2 retries) per batch with jittered exponential backoff while
    preserving ``cursor`` and accumulating ``committed_affected`` only after
    commit. On mid-drain failure, deadlock exhaustion, or cancellation, earlier
    batches remain committed; this helper records timeout telemetry on
    ``taskq.schedule.bulk_drain_timeouts`` when a deadline expires, emits a
    structured ``schedule-bulk-drain-aborted`` warning with committed progress
    and exception detail, and re-raises so callers can re-run idempotently to
    converge.
    """
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    _validate_acquire_timeout(acquire_timeout)

    async def _one_batch(guard: _RetryGuard, batch_cursor: UUID) -> asyncpg.Record | None:
        async with (
            guard.checkout() as conn,
            bounded_batch_gucs(
                conn,
                statement_timeout_ms=statement_timeout_ms,
                statement_count=1,
                force_custom_plan=True,
            ),
        ):
            batch_row = await conn.fetchrow(
                batch_sql,
                actors,
                batch_cursor,
                batch_size,
                *extra_params,
            )
        guard.mark_wrote()
        return batch_row

    target_context: dict[str, object] = {
        "actor_count": len(actors),
        "actors_sample": actors[:_SCHEDULE_DRAIN_LOG_SAMPLE_LIMIT],
    }
    if names is not None:
        target_context["name_count"] = len(names)
        target_context["names_sample"] = names[:_SCHEDULE_DRAIN_LOG_SAMPLE_LIMIT]

    cursor = _ZERO_UUID
    total_started = time.monotonic()
    batch_started = total_started
    batches_completed = 0
    total_affected = 0
    try:
        while True:
            batch_started = time.monotonic()
            row: asyncpg.Record | None = None
            for attempt in range(_SCHEDULE_DRAIN_DEADLOCK_ATTEMPTS):
                try:
                    row = await _with_fresh_connection_retry(
                        pool,
                        partial(_one_batch, batch_cursor=cursor),
                        operation=operation,
                        acquire_timeout=acquire_timeout,
                    )
                    break
                except asyncpg.DeadlockDetectedError:
                    if attempt == _SCHEDULE_DRAIN_DEADLOCK_ATTEMPTS - 1:
                        raise
                    delay = deadlock_backoff_seconds(attempt)
                    logger.warning(
                        "schedule-bulk-drain-deadlock-retry",
                        operation=operation,
                        attempt=attempt + 1,
                        max_attempts=_SCHEDULE_DRAIN_DEADLOCK_ATTEMPTS,
                        backoff_seconds=round(delay, 4),
                        batch_size=batch_size,
                        batches_completed=batches_completed,
                        committed_affected=total_affected,
                        **target_context,
                    )
                    await asyncio.sleep(delay)
            assert row is not None
            matched = int(row["matched_count"])
            total_affected += int(row["affected_count"])
            batches_completed += 1
            last_id: UUID | None = row["last_id"]
            if matched < batch_size or last_id is None:
                break
            cursor = last_id
    except BaseException as exc:
        now = time.monotonic()
        elapsed_ms = int((now - total_started) * 1000)
        batch_elapsed_ms = int((now - batch_started) * 1000)
        is_timeout = _is_drain_timeout(exc)
        if is_timeout:
            record_schedule_bulk_drain_timeout(operation)
        sqlstate = getattr(exc, "sqlstate", None)
        log_fields: dict[str, object] = {
            "operation": operation,
            "batch_size": batch_size,
            "statement_timeout_ms": statement_timeout_ms,
            "batch_elapsed_ms": batch_elapsed_ms,
            "elapsed_ms": elapsed_ms,
            "batches_completed": batches_completed,
            "committed_affected": total_affected,
            "error_type": type(exc).__name__,
            "error": repr(exc),
            "timeout": is_timeout,
            **target_context,
        }
        if isinstance(sqlstate, str):
            log_fields["sqlstate"] = sqlstate
        logger.warning("schedule-bulk-drain-aborted", **log_fields)
        raise
    return total_affected


async def disable_schedules_for_actors(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    actors: Collection[str],
    *,
    batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> int:
    """Disable enabled schedules for *actors* with ``disabled_by = 'auto'``.

    Clears ``consecutive_failures = 0`` and ``last_fire_error = NULL`` on every
    flipped row so bulk lane teardowns stay cleanly distinguishable from
    failure-count auto-disables (which carry non-NULL ``last_fire_error``).
    Preserves rows already disabled (including ``disabled_by = 'operator'``).
    Writing ``'auto'`` is intentional for feature-flagged or disabled
    integration lanes: when the lane is later re-enabled and deployed with a
    code-owned declaration (``owner="code", enabled=True``), worker startup
    (``_register_cron_schedules``) and leader takeover
    (``revert_stale_auto_disables``) automatically recover it;
    dynamic/undeclared schedules recover via
    :func:`recover_auto_disabled_schedules`.

    Important: because worker boot and leader takeover recover
    ``disabled_by = 'auto'`` rows matching a live
    ``owner="code", enabled=True`` declaration, this operation is NOT a
    durable incident pause for a still-declared live lane. For a durable
    operator pause that survives worker restarts and leader takeovers, call
    :func:`update_schedule` with ``enabled=False`` (which stamps
    ``disabled_by = 'operator'``).

    Commits in bounded keyset-ordered batches of at most *batch_size* rows; on
    mid-drain failure or cancellation, earlier batches remain committed,
    ``schedule-bulk-drain-aborted`` logs the committed count, and re-running
    converges idempotently. Returns the exact number of rows flipped from
    enabled to disabled.
    """
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    _validate_acquire_timeout(acquire_timeout)
    actor_list = normalize_schedule_text_collection(actors, what="actors")
    if not actor_list:
        return 0
    return await _drain_schedule_batch(
        pool,
        sql.disable_for_actors_batch,
        "disable_schedules_for_actors",
        actor_list,
        batch_size=batch_size,
        statement_timeout_ms=statement_timeout_ms,
        acquire_timeout=acquire_timeout,
    )


async def recover_auto_disabled_schedules(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    actors: Collection[str],
    *,
    names: Collection[str] | None = None,
    batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> int:
    """Re-enable schedules for *actors* (optionally scoped by *names*) with ``disabled_by = 'auto'``.

    Symmetric recovery counterpart to :func:`disable_schedules_for_actors` for
    dynamic/undeclared schedules (and cron failure-count auto-disables);
    code-declared lanes with ``owner="code", enabled=True`` also recover
    automatically at worker startup (``_register_cron_schedules``) and leader
    takeover (``revert_stale_auto_disables``).

    Resets ``disabled_by = NULL``, ``consecutive_failures = 0``, and
    ``last_fire_error = NULL`` while preserving ``next_fire_at``, definition
    columns, ``disabled_by = 'operator'``, and ``disabled_by IS NULL`` rows.
    Because ``next_fire_at`` is preserved, recovered rows whose stored
    ``next_fire_at`` still falls inside ``cron_catch_up_window`` will fire on
    the next cron tick, while older misses skip forward past the window.
    Commits in bounded keyset-ordered batches of at most *batch_size* rows; on
    mid-drain failure or cancellation, earlier batches remain committed,
    ``schedule-bulk-drain-aborted`` logs the committed count, and re-running
    converges idempotently.
    """
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    _validate_acquire_timeout(acquire_timeout)
    actor_list = normalize_schedule_text_collection(actors, what="actors")
    name_list = (
        normalize_schedule_text_collection(names, what="names") if names is not None else None
    )
    if not actor_list or (name_list is not None and not name_list):
        return 0
    return await _drain_schedule_batch(
        pool,
        sql.recover_batch,
        "recover_auto_disabled_schedules",
        actor_list,
        names=name_list,
        extra_params=(name_list,),
        batch_size=batch_size,
        statement_timeout_ms=statement_timeout_ms,
        acquire_timeout=acquire_timeout,
    )


async def prune_orphan_schedules(
    pool: "asyncpg.Pool",
    sql: ScheduleSql,
    declared: Collection[tuple[str, str]],
    *,
    owned_actors: Collection[str] = (),
    removed_actors: Collection[str] = (),
    batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    statement_timeout_ms: int = DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS,
    acquire_timeout: float = DEFAULT_DISPATCHER_COMMAND_TIMEOUT,
) -> int:
    """Delete stored schedules outside the *declared* keep-set for scoped actors.

    The explicit post-rollout counterpart to schedule registration: a renamed
    or removed code declaration leaves its row behind, and deleting it at boot
    would race a rolling deploy, so the operator calls this once the rollout
    completes. *declared* is the current code registry's ``(actor, name)``
    keep-set; *owned_actors* keep every declared row and lose only their
    undeclared ones; *removed_actors* lose every row. Actors outside both
    collections are never candidates.

    Shares :func:`_drain_schedule_batch`'s bounded keyset contract (``LIMIT``
    inside the windowing CTE, ``FOR UPDATE`` in ``id`` order, per-batch
    ``SET LOCAL statement_timeout``, 3-attempt deadlock retry, per-batch
    commit), so earlier batches survive a mid-drain failure and re-running
    converges idempotently. See :meth:`Backend.prune_orphan_schedules` for the
    full fail-closed input contract.
    """
    scope = normalize_orphan_schedule_prune_scope(
        declared,
        owned_actors=owned_actors,
        removed_actors=removed_actors,
        batch_size=batch_size,
    )
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    _validate_acquire_timeout(acquire_timeout)
    actor_list = list(scope.candidate_actors)
    if not actor_list:
        return 0
    return await _drain_schedule_batch(
        pool,
        sql.prune_orphans_batch,
        "prune_orphan_schedules",
        actor_list,
        extra_params=(
            [actor for actor, _ in scope.declared],
            [name for _, name in scope.declared],
        ),
        batch_size=scope.batch_size,
        statement_timeout_ms=statement_timeout_ms,
        acquire_timeout=acquire_timeout,
    )

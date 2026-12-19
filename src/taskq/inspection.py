"""Actor sub-job lineage and decision inspection in neutral core.

:class:`JobInspector` walks a job's ``parent_id`` lineage tree, paginates its
direct children, and paginates its durable ``job_events(kind='decision')``
records without importing ``taskq.workflows``. The PostgreSQL implementation
runs every read inside one bounded ``REPEATABLE READ READ ONLY`` transaction
with a server-side ``statement_timeout``; the in-memory backend implements the
same raw reads so :class:`~taskq.client._jobs.JobsClient` serves both backends
through one shared tree-building and validation path.
"""

# ruff: noqa: S608  # Why: every statement is module-constant SQL whose only interpolation is the require_schema-validated schema identifier and fixed predicate constants; every caller value is $N-bound.
from __future__ import annotations

import math
from collections import deque
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from typing import TYPE_CHECKING, Final, Literal, Protocol, cast
from uuid import UUID

from taskq._decisions import DecisionPage, DecisionRecord, Page
from taskq._ids import canonical_job_id
from taskq._query import InvalidQueryError
from taskq.backend._protocol import EVENT_KIND_DECISION, EventRow, JobId, JobStatus
from taskq.backend._records import jsonb_to_dict
from taskq.backend._retention_floor import (
    RetentionPolicyProbe,
    probe_decision_retention_state,
)
from taskq.backend._sql_fragments import workflow_node_row_sql
from taskq.connections import (
    CheckoutPool,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the one bounded checkout/release implementation; a local copy would drift from its release discipline.
)
from taskq.constants import ROOT_JOB_ID_METADATA_KEY, require_schema

if TYPE_CHECKING:
    import asyncpg

__all__ = ["JobInspector", "JobTreeView", "LineageNode"]

type LineageIncompleteReason = Literal[
    "missing_parent",
    "archived_parent",
    "depth_limit",
    "node_limit",
    "cycle",
]

DEFAULT_MAX_ANCESTOR_DEPTH: Final[int] = 128
DEFAULT_MAX_DEPTH: Final[int] = 16
DEFAULT_MAX_NODES: Final[int] = 200
DEFAULT_CHILD_LIMIT: Final[int] = 50
DEFAULT_DECISION_LIMIT: Final[int] = 100
DEFAULT_ACQUIRE_TIMEOUT_S: Final[float] = 5.0
DEFAULT_STATEMENT_TIMEOUT_S: Final[float] = 5.0
_INSPECTION_SCHEMA_CACHE_SIZE: Final[int] = 32
_INT64_MAX: Final[int] = 2**63 - 1


@dataclass(frozen=True, slots=True)
class LineageNode:
    """One job row in a lineage tree or direct-children page.

    ``parent_id`` is the immediate fan-out parent (or ``None`` for a root).
    ``root_job_id`` is the canonical ``metadata['root_job_id']`` lineage fact
    written on spawn, or ``None`` when the row carries no canonical marker
    (legacy rows included). It is deliberately not inferred from ``parent_id``.
    ``is_workflow_node`` is true when the row is an internal workflow step row
    (returned by direct-children reads, excluded from actor trees).
    """

    job_id: JobId
    parent_id: JobId | None
    root_job_id: JobId | None
    actor: str
    queue: str
    status: JobStatus
    step_key: str | None = None
    attempt: int = 0
    max_attempts: int = 1
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    is_workflow_node: bool = False


@dataclass(frozen=True, slots=True)
class JobTreeView:
    """The reconstructed lineage tree around one requested job.

    ``root_job_id`` is the topmost discovered physical job. It is normally
    present in ``nodes``; when that root is an internal workflow connector it
    is omitted from ``nodes`` but remains the lineage's stable root identity.
    ``lineage_complete`` is true only when a proven root was reached and no
    configured bound or cycle cut the walk.
    ``truncated`` is true when nodes were omitted by a bound or a cycle;
    ``incomplete_reason`` names the first boundary encountered, or ``None``
    when the lineage is complete. ``connector_links`` carries structural
    ``(connector_job_id, parent_job_id)`` edges for internal workflow rows on
    paths from returned nodes to their included ancestors. Those rows stay out
    of ``nodes`` and out of tree responses; consumers that filter
    ``nodes`` use the links to preserve physical connectivity across omitted
    connectors.
    """

    requested_job_id: JobId
    root_job_id: JobId
    nodes: tuple[LineageNode, ...]
    lineage_complete: bool
    truncated: bool
    incomplete_reason: LineageIncompleteReason | None = None
    connector_links: tuple[tuple[JobId, JobId | None], ...] = ()


@dataclass(frozen=True, slots=True)
class JobLineageRow:
    """Raw, payload-free job fields shared by both lineage readers."""

    job_id: JobId
    parent_id: JobId | None
    root_job_id: JobId | None
    actor: str
    queue: str
    status: JobStatus
    step_key: str | None
    attempt: int
    max_attempts: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    is_workflow_node: bool = False


@dataclass(frozen=True, slots=True)
class JobLineageDescendants:
    """One bounded downward walk result from a lineage root."""

    descendants: tuple[JobLineageRow, ...]
    depth_truncated: bool = False
    node_truncated: bool = False
    cycle_detected: bool = False
    physical_rows: tuple[JobLineageRow, ...] = ()


@dataclass(frozen=True, slots=True)
class DecisionCursor:
    """Keyset position in a job's decision history ordered by (occurred_at, id)."""

    occurred_at: datetime
    event_id: int


@dataclass(frozen=True, slots=True)
class JobDecisionRead:
    """One raw decision-event page plus its conservative retention signal."""

    events: tuple[EventRow, ...]
    decisions_possibly_pruned: bool


class _LineageSession(Protocol):
    """Bounded raw reads shared by the PostgreSQL and in-memory sources."""

    async def ancestor_chain(
        self, job_id: JobId, *, max_edges: int
    ) -> tuple[JobLineageRow, ...]: ...

    async def archived_job_exists(self, job_id: JobId) -> bool: ...

    async def descendant_walk(
        self,
        root_job_id: JobId,
        *,
        max_depth: int,
        node_budget: int,
        ancestor_job_ids: tuple[JobId, ...] = (),
    ) -> JobLineageDescendants: ...

    async def children_page(
        self, job_id: JobId, *, after: JobId | None, limit: int
    ) -> tuple[JobLineageRow, ...]: ...

    async def decisions_page(
        self, job_id: JobId, *, after: DecisionCursor | None, limit: int
    ) -> JobDecisionRead: ...


class _JobLineageSource(Protocol):
    def read_session(self) -> AbstractAsyncContextManager[_LineageSession]: ...


class _InMemoryLineageBackend(Protocol):
    async def get_archived(self, job_id: JobId) -> object | None: ...

    async def read_job_lineage_ancestors(
        self, job_id: JobId, *, max_edges: int
    ) -> tuple[JobLineageRow, ...]: ...

    async def read_job_lineage_descendants(
        self,
        root_job_id: JobId,
        *,
        max_depth: int,
        node_budget: int,
        ancestor_job_ids: tuple[JobId, ...] = (),
    ) -> JobLineageDescendants: ...

    async def read_job_lineage_children(
        self, job_id: JobId, *, after: JobId | None, limit: int
    ) -> tuple[JobLineageRow, ...]: ...

    async def read_job_decisions(
        self, job_id: JobId, *, after: DecisionCursor | None, limit: int
    ) -> JobDecisionRead: ...


@dataclass(frozen=True, slots=True)
class _InspectionSql:
    ancestor_chain: str
    archived_job_exists: str
    descendant_walk: str
    children_page: str
    decisions_page: str
    decisions_page_after: str
    decisions_context: str


def _render_inspection_sql(schema: str) -> _InspectionSql:
    """Render the payload-free lineage statements for one validated schema."""
    require_schema(schema)
    root_key = ROOT_JOB_ID_METADATA_KEY
    workflow_node_j = workflow_node_row_sql("j")
    workflow_node_p = workflow_node_row_sql("p")
    workflow_node_c = workflow_node_row_sql("c")
    lineage_columns = (
        f"id, parent_id, metadata->>'{root_key}' AS root_job_id_text, actor, queue, "
        "status, step_key, attempt, max_attempts, created_at, started_at, finished_at"
    )
    ancestor_chain = f"""\
WITH RECURSIVE ancestors AS (
    SELECT
        {lineage_columns},
        {workflow_node_j} AS is_workflow_node,
        0 AS depth,
        ARRAY[j.id] AS path
    FROM "{schema}".jobs AS j
    WHERE j.id = $1
  UNION ALL
    SELECT
        p.id,
        p.parent_id,
        p.metadata->>'{root_key}' AS root_job_id_text,
        p.actor,
        p.queue,
        p.status,
        p.step_key,
        p.attempt,
        p.max_attempts,
        p.created_at,
        p.started_at,
        p.finished_at,
        {workflow_node_p} AS is_workflow_node,
        a.depth + 1,
        a.path || p.id
    FROM ancestors AS a
    JOIN "{schema}".jobs AS p ON p.id = a.parent_id
    WHERE a.parent_id IS NOT NULL
      AND a.depth < $2
      AND NOT (p.id = ANY(a.path))
)
SELECT
    id, parent_id, root_job_id_text, actor, queue, status, step_key,
    attempt, max_attempts, created_at, started_at, finished_at,
    is_workflow_node, depth
FROM ancestors
ORDER BY depth ASC"""
    archived_job_exists = f"""\
SELECT 1 FROM "{schema}".jobs_archive WHERE id = $1 LIMIT 1"""
    descendant_walk = f"""\
WITH RECURSIVE tree AS (
    SELECT
        j.id,
        j.parent_id,
        j.metadata->>'{root_key}' AS root_job_id_text,
        j.actor,
        j.queue,
        j.status,
        j.step_key AS node_step_key,
        j.attempt,
        j.max_attempts,
        j.created_at,
        j.started_at,
        j.finished_at,
        {workflow_node_j} AS is_workflow_node,
        0 AS depth,
        ARRAY[j.id] AS path
    FROM "{schema}".jobs AS j
    WHERE j.id = $1
  UNION ALL
    SELECT
        c.id,
        c.parent_id,
        c.metadata->>'{root_key}' AS root_job_id_text,
        c.actor,
        c.queue,
        c.status,
        c.step_key AS node_step_key,
        c.attempt,
        c.max_attempts,
        c.created_at,
        c.started_at,
        c.finished_at,
        {workflow_node_c} AS is_workflow_node,
        t.depth + 1,
        t.path || c.id
    FROM tree AS t
    JOIN "{schema}".jobs AS c ON c.parent_id = t.id
    WHERE t.depth < $2
      AND NOT (c.id = ANY(t.path))
)
SELECT
    id,
    parent_id,
    root_job_id_text,
    actor,
    queue,
    status,
    node_step_key AS step_key,
    attempt,
    max_attempts,
    created_at,
    started_at,
    finished_at,
    is_workflow_node,
    depth,
    (
        (
            depth = $2
            AND EXISTS (
                SELECT 1
                FROM "{schema}".jobs AS child
                WHERE child.parent_id = tree.id
                  AND NOT (child.id = ANY(tree.path))
                  AND NOT (child.id = ANY($4::uuid[]))
            )
        )
        OR (
            depth = 0
            AND EXISTS (
                SELECT 1
                FROM unnest($4::uuid[]) WITH ORDINALITY AS path_ancestor(id, position)
                JOIN "{schema}".jobs AS path_child
                  ON path_child.parent_id = path_ancestor.id
                WHERE array_length($4::uuid[], 1) - path_ancestor.position >= $2
                  AND NOT (path_child.id = ANY($4::uuid[]))
            )
        )
    ) AS depth_truncated,
    (
        depth < $2
        AND EXISTS (
            SELECT 1
            FROM "{schema}".jobs AS cycle_child
            WHERE cycle_child.parent_id = tree.id
              AND cycle_child.id = ANY(tree.path)
        )
    ) AS cycle_detected
FROM tree
LIMIT $3"""
    children_page = f"""\
SELECT
    j.id,
    j.parent_id,
    j.metadata->>'{root_key}' AS root_job_id_text,
    j.actor,
    j.queue,
    j.status,
    j.step_key,
    j.attempt,
    j.max_attempts,
    j.created_at,
    j.started_at,
    j.finished_at,
    {workflow_node_j} AS is_workflow_node
FROM "{schema}".jobs AS j
WHERE j.parent_id = $1
  AND ($2::uuid IS NULL OR j.id > $2::uuid)
ORDER BY j.id
LIMIT $3"""
    decisions_page = f"""\
SELECT id AS event_id, job_id, occurred_at, kind, detail
FROM "{schema}".job_events
WHERE job_id = $1
  AND kind = $2
ORDER BY occurred_at, id
LIMIT $3"""
    decisions_page_after = f"""\
SELECT id AS event_id, job_id, occurred_at, kind, detail
FROM "{schema}".job_events
WHERE job_id = $1
  AND kind = $4
  AND occurred_at >= $2::timestamptz
  AND (occurred_at > $2::timestamptz OR id > $3::bigint)
ORDER BY occurred_at, id
LIMIT $5"""
    decisions_context = f"""\
SELECT
    COALESCE((
        SELECT pruned_through_id
        FROM "{schema}".job_events_prune_state
        WHERE singleton = true
    ), 0) AS pruned_through_id,
    (SELECT updated_at FROM "{schema}".job_events_prune_state WHERE singleton = true)
        AS pruned_updated_at,
    COALESCE(
        (SELECT created_at FROM "{schema}".jobs WHERE id = $1),
        (SELECT created_at FROM "{schema}".jobs_archive WHERE id = $1)
    ) AS job_created_at,
    EXISTS (
        SELECT 1 FROM pg_extension WHERE extname = 'timescaledb'
    ) AS timescaledb_present"""
    return _InspectionSql(
        ancestor_chain=ancestor_chain,
        archived_job_exists=archived_job_exists,
        descendant_walk=descendant_walk,
        children_page=children_page,
        decisions_page=decisions_page,
        decisions_page_after=decisions_page_after,
        decisions_context=decisions_context,
    )


@lru_cache(maxsize=_INSPECTION_SCHEMA_CACHE_SIZE)
def _inspection_sql(schema: str) -> _InspectionSql:
    """Bound the per-schema SQL render cache so repeated inspector calls stay cheap."""
    return _render_inspection_sql(schema)


def validate_timeout(timeout: object, *, what: str) -> float:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError(f"{what} must be a positive finite number, got {type(timeout).__name__}")
    value = float(timeout)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{what} must be a positive finite number, got {timeout!r}")
    return value


def statement_timeout_ms(timeout: float) -> int:
    validated = validate_timeout(timeout, what="statement_timeout")
    return min(max(1, int(validated * 1000)), 2_147_483_647)


def coerce_job_id(value: object, *, what: str = "job_id") -> JobId:
    if isinstance(value, UUID):
        return JobId(value)
    if isinstance(value, str):
        canonical = canonical_job_id(value)
        if canonical is None:
            raise ValueError(f"{what} must be a canonical UUID string, got {value!r}")
        return canonical
    raise TypeError(f"{what} must be a UUID or canonical UUID string, got {type(value).__name__}")


def validate_limit(limit: object, *, what: str = "limit") -> int:
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError(f"{what} must be an int, got {type(limit).__name__}")
    if limit <= 0:
        raise ValueError(f"{what} must be positive, got {limit}")
    return limit


def _validate_tree_bounds(
    *, max_ancestor_depth: object, max_depth: object, max_nodes: object
) -> tuple[int, int, int]:
    validated: list[int] = []
    for name, value, minimum in (
        ("max_ancestor_depth", max_ancestor_depth, 0),
        ("max_depth", max_depth, 0),
        ("max_nodes", max_nodes, 1),
    ):
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"{name} must be an int, got {type(value).__name__}")
        if value < minimum:
            raise ValueError(f"{name} must be >= {minimum}, got {value}")
        validated.append(int(value))
    return validated[0], validated[1], validated[2]


def parse_job_cursor(cursor: object) -> JobId | None:
    if cursor is None:
        return None
    if isinstance(cursor, UUID):
        return JobId(cursor)
    if isinstance(cursor, str):
        parsed = canonical_job_id(cursor)
        if parsed is None:
            raise InvalidQueryError(f"cursor must be a canonical job id string, got {cursor!r}")
        return parsed
    raise TypeError(f"cursor must be a UUID, str, or None, got {type(cursor).__name__}")


def parse_decision_cursor(cursor: object) -> DecisionCursor | None:
    if cursor is None:
        return None
    if not isinstance(cursor, str):
        raise TypeError(f"cursor must be a str or None, got {type(cursor).__name__}")
    occurred_text, separator, event_text = cursor.rpartition("|")
    if not separator or not event_text.isascii() or not event_text.isdigit():
        raise InvalidQueryError(f"cursor must be a canonical decision cursor, got {cursor!r}")
    try:
        event_id = int(event_text)
    except ValueError as exc:
        raise InvalidQueryError(
            f"cursor event id must fit in a PostgreSQL bigint, got {cursor!r}"
        ) from exc
    if event_id > _INT64_MAX:
        raise InvalidQueryError(f"cursor event id must fit in a PostgreSQL bigint, got {cursor!r}")
    try:
        occurred_at = datetime.fromisoformat(occurred_text)
    except ValueError as exc:
        raise InvalidQueryError(
            f"cursor must be a canonical decision cursor, got {cursor!r}"
        ) from exc
    if occurred_at.tzinfo is None or occurred_at.utcoffset() is None:
        raise InvalidQueryError(f"cursor timestamp must be timezone-aware, got {cursor!r}")
    return DecisionCursor(occurred_at=occurred_at, event_id=event_id)


def encode_decision_cursor(event: EventRow) -> str:
    return f"{event.occurred_at.isoformat()}|{event.event_id}"


@asynccontextmanager
async def bounded_read_session(
    pool: CheckoutPool,
    label: str,
    *,
    acquire_timeout: float,
    statement_timeout_ms: int,
) -> AsyncGenerator[asyncpg.pool.PoolConnectionProxy]:
    """Open one bounded ``REPEATABLE READ READ ONLY`` inspection transaction."""
    checkout = _bounded_checkout(
        cast("asyncpg.Pool", pool),
        label,
        acquire_timeout=acquire_timeout,
    )
    async with (
        checkout as conn,
        conn.transaction(isolation="repeatable_read", readonly=True),
    ):
        await conn.execute(
            "SELECT set_config('statement_timeout', $1, true), "
            "set_config('plan_cache_mode', 'force_custom_plan', true)",
            f"{statement_timeout_ms}ms",
        )
        yield conn


async def probe_decisions_possibly_pruned(
    conn: asyncpg.pool.PoolConnectionProxy,
    *,
    schema: str,
    context_sql: str,
    target_id: JobId,
    decision_times: tuple[datetime, ...],
) -> bool:
    """Query retention context on *conn* and evaluate ``decisions_possibly_pruned``."""
    context = await conn.fetchrow(context_sql, target_id)
    watermark = int(context["pruned_through_id"]) if context is not None else 0
    pruned_updated_at = None if context is None else context["pruned_updated_at"]
    job_created_at = None if context is None else context["job_created_at"]
    policy = RetentionPolicyProbe()
    if context is not None and bool(context["timescaledb_present"]):
        policy = await probe_decision_retention_state(conn, schema, "job_events", "occurred_at")
    return decisions_possibly_pruned(
        watermark=watermark,
        pruned_updated_at=pruned_updated_at,
        job_created_at=job_created_at,
        policy_horizon=policy.horizon,
        policy_probe_ambiguous=policy.ambiguous,
        earliest_retained_chunk_start=policy.earliest_chunk_start,
        decision_times=decision_times,
    )


def _descendant_scan_budget(*, max_depth: int, node_budget: int) -> int:
    """Physical row cap for descendant walks with transparent workflow nodes.

    Internal workflow rows are traversed but not returned, so a wide workflow
    DAG under a small *node_budget* must still be bounded rather than scanned
    in full. The cap leaves room for the depth frontier plus the returned
    node budget; reaching it reports ``node_limit`` conservatively because an
    omitted actor descendant cannot be ruled out.
    """
    return min(max(node_budget, 0) + max(max_depth, 0) + 2, _INT64_MAX - 1)


def _lineage_row_from_record(rec: asyncpg.Record) -> JobLineageRow:
    parent_raw = rec["parent_id"]
    return JobLineageRow(
        job_id=JobId(rec["id"]),
        parent_id=None if parent_raw is None else JobId(parent_raw),
        root_job_id=canonical_job_id(rec["root_job_id_text"]),
        actor=str(rec["actor"]),
        queue=str(rec["queue"]),
        status=cast("JobStatus", rec["status"]),
        step_key=rec["step_key"],
        attempt=int(rec["attempt"]),
        max_attempts=int(rec["max_attempts"]),
        created_at=rec["created_at"],
        started_at=rec["started_at"],
        finished_at=rec["finished_at"],
        is_workflow_node=bool(rec.get("is_workflow_node", False)),
    )


def _event_row_from_record(rec: asyncpg.Record) -> EventRow:
    return EventRow(
        event_id=int(rec["event_id"]),
        job_id=JobId(rec["job_id"]),
        occurred_at=rec["occurred_at"],
        kind=str(rec["kind"]),
        detail=jsonb_to_dict(rec["detail"]) or {},
    )


def decisions_possibly_pruned(
    *,
    watermark: int,
    pruned_updated_at: datetime | None,
    job_created_at: datetime | None,
    policy_horizon: datetime | None,
    policy_probe_ambiguous: bool,
    earliest_retained_chunk_start: datetime | None,
    decision_times: tuple[datetime, ...],
) -> bool:
    """Conservative retention signal for one job's decision history.

    Two independent retainers can delete earlier decisions: the row-level
    prune sweep advances ``watermark`` (if the job existed when that prune
    committed, its earlier decisions could have been deleted), and a
    TimescaleDB chunk-drop policy owns rows at or before ``policy_horizon``
    (a job existing then, or a decision observed at or before it, may be
    missing older siblings). Chunk drops remove whole chunks without
    advancing the watermark; a policy later widened or removed
    erases its old horizon, so a job created before the oldest surviving
    chunk's start is also conservatively flagged. An ambiguous policy probe
    is treated conservatively rather than as a clean answer.
    """
    if policy_probe_ambiguous:
        return True
    if watermark > 0 and (
        job_created_at is None or pruned_updated_at is None or job_created_at <= pruned_updated_at
    ):
        return True
    if earliest_retained_chunk_start is not None and (
        job_created_at is None or job_created_at < earliest_retained_chunk_start
    ):
        return True
    if policy_horizon is None:
        return False
    return (
        job_created_at is None
        or job_created_at <= policy_horizon
        or any(occurred_at <= policy_horizon for occurred_at in decision_times)
    )


class _PostgresLineageSession:
    __slots__ = ("_conn", "_schema", "_sql")

    def __init__(
        self, conn: asyncpg.pool.PoolConnectionProxy, schema: str, sql: _InspectionSql
    ) -> None:
        self._conn: asyncpg.pool.PoolConnectionProxy = conn
        self._schema = schema
        self._sql = sql

    async def ancestor_chain(self, job_id: JobId, *, max_edges: int) -> tuple[JobLineageRow, ...]:
        records = await self._conn.fetch(self._sql.ancestor_chain, job_id, max_edges)
        return tuple(_lineage_row_from_record(rec) for rec in records)

    async def archived_job_exists(self, job_id: JobId) -> bool:
        found = await self._conn.fetchval(self._sql.archived_job_exists, job_id)
        return found is not None

    async def descendant_walk(
        self,
        root_job_id: JobId,
        *,
        max_depth: int,
        node_budget: int,
        ancestor_job_ids: tuple[JobId, ...] = (),
    ) -> JobLineageDescendants:
        budget = max(node_budget, 0)
        scan_budget = _descendant_scan_budget(max_depth=max_depth, node_budget=budget)
        records = await self._conn.fetch(
            self._sql.descendant_walk,
            root_job_id,
            max_depth,
            min(scan_budget + 1, _INT64_MAX),
            ancestor_job_ids,
        )
        scan_truncated = len(records) > scan_budget
        if scan_truncated:
            records = records[:scan_budget]
        descendants: list[tuple[int, JobLineageRow]] = []
        physical_rows: list[JobLineageRow] = []
        depth_truncated = False
        node_truncated = scan_truncated
        cycle_detected = False
        for rec in records:
            depth = int(rec["depth"])
            depth_truncated = depth_truncated or bool(rec["depth_truncated"])
            cycle_detected = cycle_detected or bool(rec["cycle_detected"])
            if depth > 0:
                row = _lineage_row_from_record(rec)
                physical_rows.append(row)
                if not row.is_workflow_node:
                    descendants.append((depth, row))
        if len(descendants) > budget:
            node_truncated = True
            descendants = descendants[:budget]
        descendants.sort(key=lambda item: (item[0], item[1].job_id))
        return JobLineageDescendants(
            descendants=tuple(row for _, row in descendants),
            depth_truncated=depth_truncated,
            node_truncated=node_truncated,
            cycle_detected=cycle_detected,
            physical_rows=tuple(physical_rows),
        )

    async def children_page(
        self, job_id: JobId, *, after: JobId | None, limit: int
    ) -> tuple[JobLineageRow, ...]:
        records = await self._conn.fetch(self._sql.children_page, job_id, after, limit)
        return tuple(_lineage_row_from_record(rec) for rec in records)

    async def decisions_page(
        self, job_id: JobId, *, after: DecisionCursor | None, limit: int
    ) -> JobDecisionRead:
        if after is None:
            records = await self._conn.fetch(
                self._sql.decisions_page, job_id, EVENT_KIND_DECISION, limit
            )
        else:
            records = await self._conn.fetch(
                self._sql.decisions_page_after,
                job_id,
                after.occurred_at,
                after.event_id,
                EVENT_KIND_DECISION,
                limit,
            )
        events = tuple(_event_row_from_record(rec) for rec in records)
        possibly_pruned = await probe_decisions_possibly_pruned(
            self._conn,
            schema=self._schema,
            context_sql=self._sql.decisions_context,
            target_id=job_id,
            decision_times=tuple(event.occurred_at for event in events),
        )
        return JobDecisionRead(
            events=events,
            decisions_possibly_pruned=possibly_pruned,
        )


class _PostgresJobLineageSource:
    __slots__ = ("_acquire_timeout", "_pool", "_schema", "_sql", "_statement_timeout_ms")

    def __init__(
        self,
        pool: CheckoutPool,
        schema: str,
        *,
        acquire_timeout: float,
        statement_timeout: float,
    ) -> None:
        require_schema(schema)
        self._pool = pool
        self._schema = schema
        self._sql = _inspection_sql(schema)
        self._acquire_timeout = validate_timeout(acquire_timeout, what="acquire_timeout")
        self._statement_timeout_ms = statement_timeout_ms(statement_timeout)

    @asynccontextmanager
    async def read_session(self) -> AsyncGenerator[_LineageSession]:
        async with bounded_read_session(
            self._pool,
            "job_inspector",
            acquire_timeout=self._acquire_timeout,
            statement_timeout_ms=self._statement_timeout_ms,
        ) as conn:
            yield _PostgresLineageSession(conn, self._schema, self._sql)


class _InMemoryLineageSession:
    __slots__ = ("_backend",)

    def __init__(self, backend: _InMemoryLineageBackend) -> None:
        self._backend = backend

    async def ancestor_chain(self, job_id: JobId, *, max_edges: int) -> tuple[JobLineageRow, ...]:
        return await self._backend.read_job_lineage_ancestors(job_id, max_edges=max_edges)

    async def archived_job_exists(self, job_id: JobId) -> bool:
        return bool(await self._backend.get_archived(job_id) is not None)

    async def descendant_walk(
        self,
        root_job_id: JobId,
        *,
        max_depth: int,
        node_budget: int,
        ancestor_job_ids: tuple[JobId, ...] = (),
    ) -> JobLineageDescendants:
        return await self._backend.read_job_lineage_descendants(
            root_job_id,
            max_depth=max_depth,
            node_budget=node_budget,
            ancestor_job_ids=ancestor_job_ids,
        )

    async def children_page(
        self, job_id: JobId, *, after: JobId | None, limit: int
    ) -> tuple[JobLineageRow, ...]:
        return await self._backend.read_job_lineage_children(job_id, after=after, limit=limit)

    async def decisions_page(
        self, job_id: JobId, *, after: DecisionCursor | None, limit: int
    ) -> JobDecisionRead:
        return await self._backend.read_job_decisions(job_id, after=after, limit=limit)


class _InMemoryJobLineageSource:
    __slots__ = ("_backend",)

    def __init__(self, backend: _InMemoryLineageBackend) -> None:
        self._backend = backend

    @asynccontextmanager
    async def read_session(self) -> AsyncGenerator[_LineageSession]:
        yield _InMemoryLineageSession(self._backend)


def _node_from_row(row: JobLineageRow) -> LineageNode:
    return LineageNode(
        job_id=row.job_id,
        parent_id=row.parent_id,
        root_job_id=row.root_job_id,
        actor=row.actor,
        queue=row.queue,
        status=row.status,
        step_key=row.step_key,
        attempt=row.attempt,
        max_attempts=row.max_attempts,
        created_at=row.created_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
        is_workflow_node=row.is_workflow_node,
    )


def _order_tree_rows(
    rows: list[JobLineageRow],
    *,
    root_job_id: JobId,
    physical_rows: tuple[JobLineageRow, ...] = (),
) -> tuple[LineageNode, ...]:
    """Order visible rows root-first by logical actor depth then job id.

    Internal workflow connectors in *physical_rows* link actor branches that
    would otherwise look detached; traversing them without adding depth keeps
    the returned actor order parent-before-child at every nesting level.
    """
    by_id = {row.job_id: row for row in physical_rows}
    by_id.update({row.job_id: row for row in rows})
    children: dict[JobId, list[JobLineageRow]] = {}
    for row in by_id.values():
        if row.parent_id is not None and row.parent_id in by_id:
            children.setdefault(row.parent_id, []).append(row)
    depths: dict[JobId, int] = {}
    queue: deque[tuple[JobId, int]] = deque([(root_job_id, 0)])
    queue.extend(
        (row.job_id, 1)
        for row in by_id.values()
        if row.job_id != root_job_id and (row.parent_id is None or row.parent_id not in by_id)
    )
    while queue:
        parent_id, depth = queue.popleft()
        if parent_id in depths:
            continue
        depths[parent_id] = depth
        for child in sorted(children.get(parent_id, ()), key=lambda row: row.job_id):
            if child.job_id not in depths:
                child_depth = depth if child.is_workflow_node else depth + 1
                queue.append((child.job_id, child_depth))
    for row in rows:
        if row.job_id not in depths:
            depths[row.job_id] = max(depths.values(), default=-1) + 1
    ordered = sorted(rows, key=lambda row: (depths[row.job_id], row.job_id))
    return tuple(_node_from_row(row) for row in ordered)


class JobInspector:
    """Read actor lineage trees, direct children, and recorded decisions.

    Construct directly with a PostgreSQL pool and schema for a production
    deployment, or use :meth:`from_backend` to resolve the live backend from a
    :class:`~taskq.client._jobs.JobsClient`.
    """

    def __init__(
        self,
        pool: CheckoutPool,
        schema: str,
        *,
        acquire_timeout: float | None = None,
        statement_timeout: float | None = None,
    ) -> None:
        self._source: _JobLineageSource = _PostgresJobLineageSource(
            pool,
            schema,
            acquire_timeout=(
                DEFAULT_ACQUIRE_TIMEOUT_S if acquire_timeout is None else acquire_timeout
            ),
            statement_timeout=(
                DEFAULT_STATEMENT_TIMEOUT_S if statement_timeout is None else statement_timeout
            ),
        )

    @classmethod
    def _from_source(cls, source: _JobLineageSource) -> JobInspector:
        inspector = cls.__new__(cls)
        inspector._source = source
        return inspector

    @classmethod
    def from_backend(cls, backend: object) -> JobInspector:
        """Build an inspector over a concrete PostgreSQL or in-memory backend."""
        read_names = (
            "read_job_lineage_ancestors",
            "read_job_lineage_descendants",
            "read_job_lineage_children",
            "read_job_decisions",
        )
        if all(callable(getattr(backend, name, None)) for name in read_names):
            return cls._from_source(
                _InMemoryJobLineageSource(cast("_InMemoryLineageBackend", backend))
            )
        schema = getattr(backend, "schema", None)
        pool = getattr(backend, "worker_pool", None)
        if pool is None:
            # The PostgresBackend keeps its pool on the private dynamic accessor;
            # JobsClient's server-clock helper probes the same two names.
            pool = getattr(backend, "_worker_pool", None)
        if isinstance(schema, str) and pool is not None:
            return cls(cast("CheckoutPool", pool), schema)
        raise NotImplementedError("JobInspector requires a PostgreSQL-backed or in-memory backend")

    async def get_job_tree(
        self,
        job_id: JobId | UUID | str,
        *,
        max_ancestor_depth: int = DEFAULT_MAX_ANCESTOR_DEPTH,
        max_depth: int = DEFAULT_MAX_DEPTH,
        max_nodes: int = DEFAULT_MAX_NODES,
    ) -> JobTreeView | None:
        """Reconstruct the actor lineage tree around *job_id*, or ``None``.

        The ancestor walk follows ``parent_id`` upward at most
        *max_ancestor_depth* edges; the descendant walk runs from the topmost
        discovered node at most *max_depth* edges down, keeping actor children
        and child-flow roots while excluding internal workflow node rows.
        *max_nodes* bounds the returned node set. Internal workflow node rows
        are transparent graph connectors: they are traversed but never
        returned or counted as nodes. ``None`` is returned when the requested
        job is not in the hot ``jobs`` table (unknown or archived) or is
        itself an internal workflow node; every partial lineage reports its
        exact boundary.
        """
        requested_id = coerce_job_id(job_id)
        ancestor_limit, depth_limit, node_limit = _validate_tree_bounds(
            max_ancestor_depth=max_ancestor_depth,
            max_depth=max_depth,
            max_nodes=max_nodes,
        )
        async with self._source.read_session() as session:
            chain = await session.ancestor_chain(requested_id, max_edges=ancestor_limit)
            if not chain or chain[0].is_workflow_node:
                return None

            seen_ids = {row.job_id for row in chain}
            top = chain[-1]
            ancestor_reason: LineageIncompleteReason | None = None
            if top.parent_id is not None:
                if top.parent_id in seen_ids:
                    ancestor_reason = "cycle"
                elif len(chain) - 1 >= ancestor_limit:
                    ancestor_reason = "depth_limit"
                elif await session.archived_job_exists(top.parent_id):
                    ancestor_reason = "archived_parent"
                else:
                    ancestor_reason = "missing_parent"

            included_chain = tuple(row for row in chain if not row.is_workflow_node)
            if len(included_chain) > node_limit:
                included_chain = included_chain[:node_limit]
                descendants = JobLineageDescendants(descendants=())
                node_limit_from_ancestors = True
            else:
                node_limit_from_ancestors = False
                walk_root = chain[-1]
                descendants = await session.descendant_walk(
                    walk_root.job_id,
                    max_depth=depth_limit,
                    node_budget=node_limit,
                    ancestor_job_ids=tuple(row.job_id for row in chain),
                )

        included_ids = {row.job_id for row in included_chain}
        rows = list(included_chain)
        node_limit_from_descendants = False
        for row in descendants.descendants:
            if row.job_id in included_ids:
                continue
            if len(rows) >= node_limit:
                node_limit_from_descendants = True
                break
            rows.append(row)
            included_ids.add(row.job_id)

        descendant_reason: LineageIncompleteReason | None = None
        if descendants.cycle_detected:
            descendant_reason = "cycle"
        elif descendants.node_truncated or node_limit_from_descendants:
            descendant_reason = "node_limit"
        elif descendants.depth_truncated:
            descendant_reason = "depth_limit"

        if ancestor_reason is not None:
            incomplete_reason: LineageIncompleteReason | None = ancestor_reason
        elif node_limit_from_ancestors:
            incomplete_reason = "node_limit"
        else:
            incomplete_reason = descendant_reason

        truncated = (
            ancestor_reason in ("depth_limit", "cycle")
            or node_limit_from_ancestors
            or node_limit_from_descendants
            or descendants.node_truncated
            or descendants.depth_truncated
            or descendants.cycle_detected
        )
        lineage_complete = incomplete_reason is None and not truncated
        physical_rows = (*chain, *descendants.physical_rows)
        physical_by_id: dict[JobId, JobLineageRow] = {}
        for row in physical_rows:
            physical_by_id.setdefault(row.job_id, row)
        connector_parents: dict[JobId, JobId | None] = {}
        for row in rows:
            parent_id = row.parent_id
            seen_ids = {row.job_id}
            while (
                parent_id is not None
                and parent_id not in included_ids
                and parent_id not in seen_ids
            ):
                parent_row = physical_by_id.get(parent_id)
                if parent_row is None or not parent_row.is_workflow_node:
                    break
                connector_parents.setdefault(parent_row.job_id, parent_row.parent_id)
                seen_ids.add(parent_row.job_id)
                parent_id = parent_row.parent_id
        return JobTreeView(
            requested_job_id=requested_id,
            root_job_id=chain[-1].job_id,
            nodes=_order_tree_rows(
                rows,
                root_job_id=chain[-1].job_id,
                physical_rows=physical_rows,
            ),
            lineage_complete=lineage_complete,
            truncated=truncated,
            incomplete_reason=incomplete_reason,
            connector_links=tuple(sorted(connector_parents.items(), key=lambda item: item[0])),
        )

    async def list_children(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | UUID | None = None,
        limit: int = DEFAULT_CHILD_LIMIT,
    ) -> Page[LineageNode]:
        """Return one forward-only keyset page of direct hot-table children.

        A row committed after the traversal has advanced past its order key
        is not revisited by that traversal; a fresh traversal starting at
        ``cursor=None`` observes it in order.
        """
        parent_id = coerce_job_id(job_id)
        after = parse_job_cursor(cursor)
        page_limit = validate_limit(limit)
        fetch_limit = min(page_limit + 1, _INT64_MAX)
        async with self._source.read_session() as session:
            rows = await session.children_page(parent_id, after=after, limit=fetch_limit)
        has_more = len(rows) > page_limit
        page_rows = rows[:page_limit]
        next_cursor = str(page_rows[-1].job_id) if has_more and page_rows else None
        return Page(items=[_node_from_row(row) for row in page_rows], next_cursor=next_cursor)

    async def list_decisions(
        self,
        job_id: JobId | UUID | str,
        *,
        cursor: str | None = None,
        limit: int = DEFAULT_DECISION_LIMIT,
    ) -> DecisionPage:
        """Return one forward-only keyset page of recorded decisions for a job.

        Pages follow ``(occurred_at, id)`` order, matching
        ``job_events_job_id_idx`` with deterministic tie-breaking. A row
        committed behind the cursor is not revisited by this traversal; a
        fresh traversal starting at ``cursor=None`` observes it in order.
        """
        target_id = coerce_job_id(job_id)
        after = parse_decision_cursor(cursor)
        page_limit = validate_limit(limit)
        fetch_limit = min(page_limit + 1, _INT64_MAX)
        async with self._source.read_session() as session:
            raw = await session.decisions_page(target_id, after=after, limit=fetch_limit)
        has_more = len(raw.events) > page_limit
        page_events = raw.events[:page_limit]
        records = [DecisionRecord.from_event(event) for event in page_events]
        next_cursor = encode_decision_cursor(page_events[-1]) if has_more and page_events else None
        return DecisionPage(
            items=records,
            next_cursor=next_cursor,
            decisions_possibly_pruned=raw.decisions_possibly_pruned,
        )

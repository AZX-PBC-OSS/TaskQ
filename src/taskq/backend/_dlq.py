"""Dead-letter queue SQL for :class:`PostgresBackend`.

The capture and reopen trigger lives in migration
``01.00.48_02_pre_dead_letter_trigger.sql``, not here: every terminal
writer in the codebase (and every rolling-deploy binary) goes through the
``jobs`` table, so the table is the only seam that sees all of them. This
module owns the mutating operator surfaces: always-clone redrive, discard,
and the bounded closed-episode prune; the paged read/get and the query
builders live in ``_dlq_read.py``.

**Always clone.** Redrive never re-pends the source row. The source stays
terminal (its history, attempt row, and error stay truthful), and a fresh
row is created with ``attempt = 0`` and a fresh ceiling. The two are linked
through ``dead_letter_entries.redriven_job_id`` and metadata
(``redriven_from_job_id``, ``dead_letter_id``). That is also why the clone
deliberately drops the source's idempotency pair: copying it would collide
with the hot source row on ``jobs_idempotency_scope_key_uniq``.

**Bounded and non-atomic.** A bulk redrive/discard walks open entries as
keyset batches, one committed transaction per batch (``batch_size`` rows),
mirroring ``_cancel_bulk.py``. A failure part-way leaves earlier batches
committed and raises without an aggregate result. A completed call's
``RedriveBatchResult``/``DiscardBatchResult`` reports every entry examined.
Refused redrives stay open and can be selected again newest-first, so a
re-run reaches older entries only after they are resolved or filtered out.

**Fail closed.** An entry whose source is missing from both ``jobs`` and
``jobs_archive`` (or whose current episode no longer matches the recorded
``source_attempt``/``source_finished_at``) resolves to
``source_unavailable``. It is never treated as an empty payload, never
silently discarded, and never cloned.

**Hard refusals.** Workflow-owned rows, batch members, and immortal
indefinite-retry rows whose deadline has already elapsed are reported, not
cloned. Each has a dedicated status so the operator client can name the
correct next action instead of guessing.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import timedelta
from functools import lru_cache, partial
from typing import Final, Literal
from uuid import UUID

import asyncpg
import structlog

from taskq._json import sanitize_nul_str, sanitize_surrogates
from taskq.backend._dlq_read import (
    _entry_from_record,
    _filter_conditions,
    _load_entry_for_update,
    _page_query,
)
from taskq.backend._fence_probes import (
    committed_retiring_queue,
    snapshot_isolated,
    stable_current_assignment,
)
from taskq.backend._protocol import ConnLike, JobId
from taskq.backend._sql import parse_rowcount
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend._txn_gucs import bounded_batch_gucs, deadlock_backoff_seconds
from taskq.connections import (
    CheckoutPool,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage]  # Why: the shared bounded pool checkout; a local copy would drift from the release discipline.
    _RetryGuard,  # pyright: ignore[reportPrivateUsage]  # Why: the annotation seam for the retry wrapper's op parameter.
    _with_fresh_connection_retry,  # pyright: ignore[reportPrivateUsage]  # Why: the shared dead-on-acquire retry; a local copy would drift.
)
from taskq.constants import (
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    require_schema,
    validate_positive,
    wake_channel,
)
from taskq.dlq import (
    REDRIVE_METADATA_STRIP_KEYS,
    DeadLetterEntry,
    DeadLetterFilter,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
    RedriveSourceFacts,
    classify_redrive_refusal,
    validate_redrive_arguments,
)
from taskq.exceptions import QueueRetiringError
from taskq.obs import get_logger, record_dead_letter_classified
from taskq.queue_retirement import (
    ACTOR_ASSIGNMENT_SHARED_LOCKS_SQL,
    QUEUE_RETIREMENT_LOCKS_SQL,
    QUEUE_RETIREMENT_SHARED_LOCK_SQL,
    queue_retirement_lock_key,
    retiring_queue_from_detail,
)

__all__ = [
    "_discard_dead_letters",
    "_prune_closed_dead_letters",
    "_redrive_dead_letter",
    "_redrive_dead_letters",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: Per-batch deadlock retries, the same discipline ``_cancel_bulk`` applies:
#: a deadlocked attempt rolled its whole batch back, so the retry re-reads a
#: clean snapshot and no outcome is counted twice.
_DEADLOCK_RETRIES: Final = 3

#: Transaction-bound statement allowance for one batch (see
#: ``bounded_batch_gucs``). The per-statement ``statement_timeout`` is the
#: real per-item bound; this keeps the whole batch's transaction bound in
#: the same order of magnitude so a batch that cannot make progress aborts
#: instead of pinning a connection for minutes.
_BATCH_STATEMENTS: Final = 8

_BATCH_SOURCE_OVERRIDE_QUEUES_SQL = """\
WITH locked_hot AS MATERIALIZED (
    SELECT id, queue_override FROM "{schema}".jobs
     WHERE id = ANY($1::uuid[]) AND queue_override IS NOT NULL
     FOR UPDATE
)
SELECT queue_override FROM locked_hot
UNION
SELECT queue_override FROM "{schema}".jobs_archive
 WHERE id = ANY($1::uuid[]) AND queue_override IS NOT NULL
""".strip()
# Every durable target, with hot sources locked against mid-batch
# retargeting. The hot-source FOR UPDATE runs before any actor or queue
# advisory lock, the same row-before-advisory order the override clear takes
# on its window rows.

#: The prune's own statement budget (see ``bounded_batch_gucs``): the ready
#: delete, the legacy classify, the legacy delete, plus headroom for the
#: GUC setup statements the context manager issues.
_PRUNE_STATEMENT_COUNT: Final = 4


async def _read_source(
    conn: ConnLike, schema: str, source_job_id: JobId
) -> tuple[asyncpg.Record, Literal["jobs", "jobs_archive"]] | None:
    """Read the source row from the hot table, falling back to the archive.

    The two flags are computed server-side so the redrive's deadline and
    batch predicates use the same clock as the write that follows.
    """
    for table in ("jobs", "jobs_archive"):
        rec = await conn.fetchrow(_source_sql(schema, table), source_job_id)
        if rec is not None:
            return rec, table  # type: ignore[return-value]  # Why: the loop tuple is exactly the Literal pair.
    return None


@lru_cache(maxsize=64)
def _source_sql(schema: str, table: Literal["jobs", "jobs_archive"]) -> str:
    return (
        "SELECT *, "  # Why: only the validated schema identifier and a fixed table name are interpolated; the id is a $1 bind.
        "(schedule_to_close IS NOT NULL AND schedule_to_close <= clock_timestamp()) "
        "AS deadline_elapsed, "
        "(metadata ? 'batch_id') AS source_has_batch_id, "
        "(metadata ->> 'flow_id') AS source_flow_id "
        f'FROM "{schema}".{table} WHERE id = $1'
    )


@lru_cache(maxsize=64)
def _clone_sql(schema: str, table: Literal["jobs", "jobs_archive"]) -> str:
    strip = " ".join(f"- '{key}'" for key in REDRIVE_METADATA_STRIP_KEYS)
    return f"""\
INSERT INTO "{schema}".jobs (
    id, actor, queue, identity_key, fairness_key, payload, payload_schema_ver,
    status, priority, attempt, max_attempts, retry_kind, schedule_to_close, start_to_close,
    heartbeat_timeout, scheduled_at, idempotency_scope, idempotency_key,
    metadata, tags, retry_base_seconds, retry_cap_seconds, retry_backoff,
    retry_jitter, queue_override, assignment_routed
)
SELECT
    pg_catalog.uuidv7(),
    src.actor,
    src.queue,
    src.identity_key,
    src.fairness_key,
    src.payload,
    src.payload_schema_ver,
    'pending'::"{schema}".job_status,
    src.priority,
    0,
    COALESCE(
        $2::int,
        (SELECT ac.max_attempts FROM "{schema}".actor_config AS ac
          WHERE ac.actor = src.actor),
        src.max_attempts
    ),
    src.retry_kind,
    CASE
        WHEN $3::interval IS NOT NULL THEN clock_timestamp() + $3::interval
        WHEN src.schedule_to_close <= clock_timestamp() THEN NULL
        ELSE src.schedule_to_close
    END,
    src.start_to_close,
    src.heartbeat_timeout,
    clock_timestamp(),
    '',
    NULL,
    (src.metadata {strip})
        || pg_catalog.jsonb_build_object(
            'redriven_from_job_id', $1::uuid::text,
            'dead_letter_id', $4::uuid::text
        ),
    src.tags,
    src.retry_base_seconds,
    src.retry_cap_seconds,
    src.retry_backoff,
    src.retry_jitter,
    src.queue_override,
    true
FROM "{schema}".{table} AS src
WHERE src.id = $1
RETURNING id"""


async def _insert_clone(
    conn: ConnLike,
    schema: str,
    *,
    source_job_id: JobId,
    dead_letter_id: UUID,
    max_attempts: int | None,
    time_budget: timedelta | None,
    source_table: Literal["jobs", "jobs_archive"],
) -> UUID | None:
    """Insert the clone, hot tier first, archive on a concurrent prune move."""
    order: tuple[Literal["jobs", "jobs_archive"], ...] = (
        ("jobs", "jobs_archive") if source_table == "jobs" else ("jobs_archive", "jobs")
    )
    for table in order:
        new_id = await conn.fetchval(
            _clone_sql(schema, table),
            source_job_id,
            max_attempts,
            time_budget,
            dead_letter_id,
        )
        if new_id is not None:
            return new_id
    return None


async def _close_redriven(
    conn: ConnLike,
    schema: str,
    *,
    dead_letter_id: UUID,
    redriven_job_id: UUID,
    request_id: UUID | None,
    actor_by: str | None,
) -> bool:
    status = await conn.execute(
        _close_redriven_sql(schema),
        dead_letter_id,
        redriven_job_id,
        request_id,
        actor_by,
    )
    return parse_rowcount(status) == 1


@lru_cache(maxsize=64)
def _close_redriven_sql(schema: str) -> str:
    return (
        f'UPDATE "{schema}".dead_letter_entries '  # Why: only the validated schema identifier is interpolated; values are $N binds.
        "SET state = 'redriven', "
        "redriven_job_id = $2, "
        "request_id = COALESCE($3, request_id), "
        "closed_at = clock_timestamp(), "
        "closed_by = $4, "
        "close_reason = 'redriven' "
        "WHERE dead_letter_id = $1 AND state = 'open'"
    )


async def _wake_moved_clone(
    conn: ConnLike, schema: str, redriven_job_id: UUID, target: str
) -> None:
    """Cover legacy insert triggers that wake only the placement label.

    Current triggers already wake this effective route, so the identical
    notifications coalesce within the redrive transaction.
    """
    await conn.execute(_wake_moved_clone_sql(schema), wake_channel(schema), target, redriven_job_id)


@lru_cache(maxsize=64)
def _wake_moved_clone_sql(schema: str) -> str:
    return f"""\
SELECT pg_catalog.pg_notify($1, $2)
FROM "{schema}".jobs AS clone
WHERE clone.id OPERATOR(pg_catalog.=) $3
  AND clone.queue OPERATOR(pg_catalog.<>) $2"""


async def _redrive_locked(
    conn: ConnLike,
    schema: str,
    entry: DeadLetterEntry,
    *,
    request_id: UUID | None,
    actor_by: str | None,
    max_attempts: int | None,
    time_budget: timedelta | None,
    dry_run: bool,
    resolved_assignments: Mapping[str, str | None] | None = None,
    is_snapshot_isolated: bool | None = None,
) -> RedriveOutcome:
    """Redrive one locked (or, in a dry run, read-only) open entry.

    *resolved_assignments* and *is_snapshot_isolated* are the batch path's
    frozen pre-computations: the caller's batch pre-acquisition already
    holds every batch actor's shared assignment lock and resolved each
    actor's committed queue under it, so an unpinned clone reuses that
    answer instead of re-proving per entry. A direct single-entry caller
    omits both and this resolves as always.
    """
    loaded = await _read_source(conn, schema, entry.source_job_id)
    if loaded is None:
        return RedriveOutcome(dead_letter_id=entry.dead_letter_id, status="source_unavailable")
    source, source_table = loaded
    if (
        int(source["attempt"]) != entry.source_attempt
        or source["finished_at"] != entry.source_finished_at
    ):
        # The recorded episode is not the row's current one. The trigger keeps
        # these in sync; a mismatch means the source was rewritten behind the
        # entry's back, so cloning it would clone an episode nobody recorded.
        return RedriveOutcome(dead_letter_id=entry.dead_letter_id, status="source_unavailable")

    refusal = classify_redrive_refusal(
        entry,
        RedriveSourceFacts(
            step_key=source["step_key"],
            has_batch_id=bool(source["source_has_batch_id"]),
            retry_kind=str(source["retry_kind"]),
            deadline_elapsed=bool(source["deadline_elapsed"]),
            flow_id=source["source_flow_id"],
        ),
        time_budget=time_budget,
    )
    if refusal is not None:
        return refusal
    if dry_run:
        return RedriveOutcome(dead_letter_id=entry.dead_letter_id, status="would_redrive")

    try:
        async with conn.transaction():
            actor_queue: str | None = None
            if source["queue_override"] is None:
                # The effective target of an unpinned clone follows the actor's
                # assignment, so the selection itself needs the committed
                # current-assignment proof, not only the selected queue's
                # retirement: a move committed after this transaction's
                # snapshot began leaves the visible selection naming the
                # wrong queue. The resolver takes the actor-scoped SHARED
                # assignment lock FIRST (the one lock order every writer
                # takes) and resolves once under it — the lock is held
                # through this transaction's commit, so the answer is
                # frozen: no assignment writer for this actor can commit
                # until the clone and its wake land, and no post-insert
                # re-resolution is needed. The batch path passes the
                # window's frozen per-actor answers (resolved under the
                # batch's pre-acquired shared locks), so the per-entry
                # resolution pays nothing here; pre-01.00.61_13 schemas
                # keep the visible read (the shipped proof).
                source_actor = str(source["actor"])
                if resolved_assignments is not None and source_actor in resolved_assignments:
                    actor_queue = resolved_assignments[source_actor]
                else:
                    actor_queue = await stable_current_assignment(
                        conn,
                        source_actor,
                        fallback=source["queue"],
                        schema=schema,
                        is_snapshot_isolated=is_snapshot_isolated,
                    )
            target = effective_routing_queue(
                source["queue"],
                source["queue_override"],
                assignment_routed=True,
                actor_queue=actor_queue,
            )
            # The insert-side fence re-proves an unpinned clone's effective
            # target under its own queue and actor-scoped locks at the write
            # itself, so this preflight is advisory: it selects the initial
            # target and refuses early when that target is retiring. Hold
            # the target's shared lifecycle lock across this preflight and
            # the clone insert so retirement cannot move the selected
            # target between them; the insert's own proof covers an
            # assignment created or moved after this one.
            await conn.execute(
                QUEUE_RETIREMENT_SHARED_LOCK_SQL,
                queue_retirement_lock_key(schema, target),
            )
            try:
                async with conn.transaction():
                    retiring_at = await conn.fetchval(
                        f'SELECT retiring_at FROM "{schema}".queues WHERE name = $1',
                        target,
                    )
            except asyncpg.UndefinedColumnError:
                # A pre-01.00.61_02 schema has no retirement concept. The
                # placement fence itself is absent there, so the clone keeps
                # the rolling-deploy behavior it had before this preflight.
                retiring_at = None
            # The batch path already answered the isolation question for
            # its scope; a direct caller probes as always. The level is a
            # property of the caller's transaction, not of the entry, so
            # one answer serves every entry in the window.
            entry_isolated = (
                is_snapshot_isolated
                if is_snapshot_isolated is not None
                else await snapshot_isolated(conn)
            )
            if entry_isolated:
                # The insert trigger checks the clone's stored labels, not the
                # actor assignment selected above. Prove that target against
                # committed retirement too: the fixed snapshot can hide a
                # retirement or retain one that a committed unretire cleared.
                try:
                    committed_retiring = await committed_retiring_queue(
                        conn, [target], schema=schema
                    )
                except asyncpg.UndefinedTableError:
                    # Pre-01.00.61_03 schema: the visible read is the best
                    # fence that schema offers (and pre-61_02 has no fence).
                    committed_retiring = target if retiring_at is not None else None
                if committed_retiring is not None:
                    raise QueueRetiringError(target)
            elif retiring_at is not None:
                raise QueueRetiringError(target)
            redriven_job_id = await _insert_clone(
                conn,
                schema,
                source_job_id=entry.source_job_id,
                dead_letter_id=entry.dead_letter_id,
                max_attempts=max_attempts,
                time_budget=time_budget,
                source_table=source_table,
            )
            if redriven_job_id is None:
                return RedriveOutcome(
                    dead_letter_id=entry.dead_letter_id,
                    status="source_unavailable",
                )
            # No post-insert re-resolution: the preflight's actor lock is
            # held through this commit, so the target it proved is the
            # target the insert fence accepted and the wake below wakes.
            closed = await _close_redriven(
                conn,
                schema,
                dead_letter_id=entry.dead_letter_id,
                redriven_job_id=redriven_job_id,
                request_id=request_id,
                actor_by=actor_by,
            )
            if not closed:
                # The entry was row-locked open above, so this is a programming
                # error, not a race. Roll the clone back and fail loudly rather
                # than leave a clone with no linkage.
                raise RuntimeError(
                    f"redrive lost its open dead letter {entry.dead_letter_id} "
                    f"while holding its row lock"
                )
            await _wake_moved_clone(conn, schema, redriven_job_id, target)
    except asyncpg.UniqueViolationError as exc:
        if exc.constraint_name == "jobs_singleton_uniq":
            return RedriveOutcome(
                dead_letter_id=entry.dead_letter_id,
                status="skipped_singleton_active",
            )
        raise
    except asyncpg.CheckViolationError as exc:
        if exc.constraint_name == QueueRetiringError.constraint_name:
            # The insert-side fence re-proved this one row's effective
            # target under its locks, so its structured detail names the
            # queue it refused — which an assignment created or moved
            # after the preflight can have moved off the stored label.
            # The label pair is the fallback for fence bodies that raise
            # no detail channel.
            detailed = retiring_queue_from_detail(exc)
            if detailed is not None:
                raise QueueRetiringError(detailed) from exc
            label_target = effective_routing_queue(source["queue"], source["queue_override"])
            raise QueueRetiringError(
                label_target, message=str(getattr(exc, "message", exc))
            ) from exc
        raise

    # The current insert trigger wakes the effective route proved above.
    # _wake_moved_clone covers older trigger bodies that notify only the
    # retained source queue; on the current body its identical notification
    # coalesces inside this transaction, so no duplicate delivery results.
    return RedriveOutcome(
        dead_letter_id=entry.dead_letter_id,
        status="redriven",
        redriven_job_id=redriven_job_id,
    )


async def _redrive_dead_letter(
    pool: CheckoutPool,
    schema: str,
    dead_letter_id: UUID,
    *,
    request_id: UUID | None = None,
    actor_by: str | None = None,
    max_attempts: int | None = None,
    time_budget: timedelta | None = None,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> RedriveOutcome:
    require_schema(schema)
    validate_redrive_arguments(max_attempts=max_attempts, time_budget=time_budget)
    validate_positive("statement_timeout_ms", statement_timeout_ms)

    async with _bounded_checkout(pool, "redrive_dead_letter") as conn:
        async with bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=_BATCH_STATEMENTS,
        ):
            entry = await _load_entry_for_update(conn, schema, dead_letter_id)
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
            return await _redrive_locked(
                conn,
                schema,
                entry,
                request_id=request_id,
                actor_by=actor_by,
                max_attempts=max_attempts,
                time_budget=time_budget,
                dry_run=False,
            )


async def _one_redrive_batch(
    guard: _RetryGuard,
    *,
    pool_schema: str,
    filters: DeadLetterFilter,
    take: int,
    cursor: tuple[object, ...] | None,
    request_id: UUID | None,
    actor_by: str | None,
    max_attempts: int | None,
    time_budget: timedelta | None,
    dry_run: bool,
    statement_timeout_ms: int,
) -> tuple[list[RedriveOutcome], tuple[object, ...] | None, bool]:
    schema = pool_schema
    conditions, params = _filter_conditions(filters)
    conditions = ["state = 'open'", *conditions]
    sql, bound = _page_query(
        schema=schema,
        conditions=conditions,
        params=params,
        limit=take,
        cursor=cursor,
        for_update=not dry_run,
    )
    outcomes: list[RedriveOutcome] = []
    wrote = False
    async with guard.checkout() as conn:
        async with bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=_BATCH_STATEMENTS,
        ):
            records = await conn.fetch(sql, *bound)
            resolved_assignments: dict[str, str | None] = {}
            batch_isolated: bool | None = None
            if not dry_run and records:
                # The batch's fence pre-acquisitions follow the one global
                # order every writer takes: row locks first, then the
                # actor-scoped SHARED assignment locks, then the queue
                # lifecycle SHARED locks. The source jobs rows are locked
                # FOR UPDATE before any advisory lock so this batch shares
                # the override clear's row-before-advisory order; the
                # actor-scoped SHARED assignment locks for every distinct
                # batch actor (sorted, COLLATE "C" order) freeze each
                # actor's assignment through the batch transaction's commit,
                # and the queue lifecycle SHARED locks for every resolved
                # target unioned with every entry label and every source's
                # durable override (one hash-ordered statement) freeze their
                # retirement. Every L_a and L_q request the per-row jobs
                # fence makes inside the loop's writes is then a zero-wait
                # re-entry, and a concurrent move, deregister, boot sync, or
                # retirement serializes instead of closing a cycle.
                batch_actors = sorted({str(rec["actor"]) for rec in records})
                batch_queues = {str(rec["queue"]) for rec in records}
                source_ids = [rec["source_job_id"] for rec in records]
                for row in await conn.fetch(
                    _BATCH_SOURCE_OVERRIDE_QUEUES_SQL.format(schema=schema), source_ids
                ):
                    batch_queues.add(str(row["queue_override"]))
                await conn.execute(ACTOR_ASSIGNMENT_SHARED_LOCKS_SQL, schema, batch_actors)
                batch_isolated = await snapshot_isolated(conn)
                if batch_isolated:
                    batch_labels: dict[str, str] = {}
                    for rec in records:
                        batch_labels.setdefault(str(rec["actor"]), str(rec["queue"]))
                    for batch_actor in batch_actors:
                        # The window's shared actor locks are already held
                        # and the batch's isolation is answered, so each
                        # per-actor probe pays neither elision again; the
                        # answers are what the per-entry loop below reuses.
                        resolved_queue = await stable_current_assignment(
                            conn,
                            batch_actor,
                            fallback=batch_labels[batch_actor],
                            schema=schema,
                            is_snapshot_isolated=True,
                            lock_held=True,
                        )
                        resolved_assignments[batch_actor] = resolved_queue
                        if resolved_queue is not None:
                            batch_queues.add(resolved_queue)
                else:
                    # READ COMMITTED: one fresh bulk read under the held
                    # actor locks is authoritative, including its proof that
                    # a deregistered actor has no row. Seed every absence so
                    # the per-entry loop reuses that answer too.
                    resolved_assignments = dict.fromkeys(batch_actors)
                    for row in await conn.fetch(
                        f'SELECT actor, queue FROM "{schema}".actor_config '  # Why: schema is the validated pool schema; actors are $1-bound.
                        "WHERE actor = ANY($1::text[])",
                        batch_actors,
                    ):
                        resolved_assignments[str(row["actor"])] = str(row["queue"])
                        batch_queues.add(str(row["queue"]))
                await conn.execute(QUEUE_RETIREMENT_LOCKS_SQL, schema, [], sorted(batch_queues))
            for rec in records:
                entry = _entry_from_record(rec)
                outcome = await _redrive_locked(
                    conn,
                    schema,
                    entry,
                    request_id=request_id,
                    actor_by=actor_by,
                    max_attempts=max_attempts,
                    time_budget=time_budget,
                    dry_run=dry_run,
                    resolved_assignments=resolved_assignments,
                    is_snapshot_isolated=batch_isolated,
                )
                outcomes.append(outcome)
                if outcome.status == "redriven":
                    wrote = True
    if wrote:
        guard.mark_wrote()
    last_cursor = (records[-1]["entered_at"], records[-1]["dead_letter_id"]) if records else None
    return outcomes, last_cursor, len(records) == take


async def _redrive_dead_letters(
    pool: CheckoutPool,
    schema: str,
    filters: DeadLetterFilter,
    *,
    limit: int,
    batch_size: int,
    request_id: UUID | None = None,
    actor_by: str | None = None,
    max_attempts: int | None = None,
    time_budget: timedelta | None = None,
    dry_run: bool = False,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> RedriveBatchResult:
    require_schema(schema)
    validate_positive("limit", limit)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    validate_redrive_arguments(max_attempts=max_attempts, time_budget=time_budget)

    outcomes: list[RedriveOutcome] = []
    remaining = limit
    cursor: tuple[object, ...] | None = None
    while remaining > 0:
        take = min(batch_size, remaining)
        batch, last_cursor, full = await _run_batch_with_retry(
            pool,
            operation="redrive_dead_letters",
            op=partial(
                _one_redrive_batch,
                pool_schema=schema,
                filters=filters,
                take=take,
                cursor=cursor,
                request_id=request_id,
                actor_by=actor_by,
                max_attempts=max_attempts,
                time_budget=time_budget,
                dry_run=dry_run,
                statement_timeout_ms=statement_timeout_ms,
            ),
        )
        outcomes.extend(batch)
        remaining -= len(batch)
        if not full or last_cursor is None:
            break
        cursor = last_cursor
    return RedriveBatchResult(outcomes=tuple(outcomes), dry_run=dry_run)


async def _one_discard_batch(
    guard: _RetryGuard,
    *,
    schema: str,
    filters: DeadLetterFilter | None,
    ids: Sequence[UUID] | None,
    take: int,
    cursor: tuple[object, ...] | None,
    reason: str,
    actor_by: str | None,
    dry_run: bool,
    statement_timeout_ms: int,
) -> tuple[list[UUID], tuple[object, ...] | None, bool]:
    conditions: list[str] = ["state = 'open'"]
    params: list[object] = []
    if filters is not None:
        filter_conditions, filter_params = _filter_conditions(filters)
        conditions.extend(filter_conditions)
        params.extend(filter_params)
    else:
        assert ids is not None
        params.append(list(ids))
        conditions.append(f"dead_letter_id = ANY(${len(params)}::uuid[])")
    sql, bound = _page_query(
        schema=schema,
        conditions=conditions,
        params=params,
        limit=take,
        cursor=cursor,
        for_update=not dry_run,
    )
    discarded: list[UUID] = []
    wrote = False
    async with guard.checkout() as conn:
        async with bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=_BATCH_STATEMENTS,
        ):
            records = await conn.fetch(sql, *bound)
            ids_page = [rec["dead_letter_id"] for rec in records]
            if ids_page and not dry_run:
                update_sql = (
                    f'UPDATE "{schema}".dead_letter_entries '  # Why: only the validated schema identifier is interpolated; values are $N binds.
                    "SET state = 'discarded', "
                    "closed_at = clock_timestamp(), "
                    "closed_by = $2, "
                    "close_reason = $3 "
                    "WHERE dead_letter_id = ANY($1::uuid[]) AND state = 'open'"
                )
                await conn.execute(update_sql, ids_page, actor_by, reason)
                wrote = True
            discarded.extend(ids_page)
    if wrote:
        guard.mark_wrote()
    last_cursor = (records[-1]["entered_at"], records[-1]["dead_letter_id"]) if records else None
    return discarded, last_cursor, len(records) == take


async def _discard_dead_letters(
    pool: CheckoutPool,
    schema: str,
    target: DeadLetterFilter | Sequence[UUID],
    *,
    reason: str,
    actor_by: str | None = None,
    limit: int = 100,
    batch_size: int = 100,
    dry_run: bool = False,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> DiscardBatchResult:
    require_schema(schema)
    # The reason is operator text under the same shape law as a cancel
    # reason: a lone surrogate is stored in its visible escaped form, a NUL
    # is rejected by the text column. ``backslashreplace`` is the identity
    # for every encodable string.
    safe_reason = sanitize_nul_str(sanitize_surrogates(reason))
    validate_positive("limit", limit)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)

    filters: DeadLetterFilter | None
    ids: Sequence[UUID] | None
    if isinstance(target, DeadLetterFilter):
        filters = target
        ids = None
    else:
        filters = None
        ids = list(target)
        if not ids:
            return DiscardBatchResult(dead_letter_ids=(), dry_run=dry_run)

    discarded: list[UUID] = []
    remaining = limit
    cursor: tuple[object, ...] | None = None
    while remaining > 0:
        take = min(batch_size, remaining)
        page, last_cursor, full = await _run_batch_with_retry(
            pool,
            operation="discard_dead_letters",
            op=partial(
                _one_discard_batch,
                schema=schema,
                filters=filters,
                ids=ids,
                take=take,
                cursor=cursor,
                reason=safe_reason,
                actor_by=actor_by,
                dry_run=dry_run,
                statement_timeout_ms=statement_timeout_ms,
            ),
        )
        discarded.extend(page)
        remaining -= len(page)
        if not full or last_cursor is None:
            break
        cursor = last_cursor
    return DiscardBatchResult(dead_letter_ids=tuple(discarded), dry_run=dry_run)


async def _run_batch_with_retry[T](
    pool: CheckoutPool,
    *,
    operation: str,
    op: Callable[[_RetryGuard], Awaitable[T]],
) -> T:
    """Run one bounded batch, retrying a deadlock with jittered backoff.

    A deadlock rolled the whole batch transaction back, so the retry sees a
    clean snapshot and the caller's collected outcomes (held outside *op*)
    stay exactly-once.
    """
    for attempt in range(_DEADLOCK_RETRIES):
        try:
            return await _with_fresh_connection_retry(pool, op, operation=operation)
        except asyncpg.DeadlockDetectedError:
            if attempt == _DEADLOCK_RETRIES - 1:
                raise
            await asyncio.sleep(deadlock_backoff_seconds(attempt))
    raise AssertionError(
        "unreachable"
    )  # pragma: no cover  # Why: the loop either returns or re-raises on its last attempt.


async def _prune_closed_dead_letters(
    pool: asyncpg.Pool,
    schema: str,
    retention: timedelta,
    *,
    batch_size: int = 1000,
    statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
) -> int:
    """Delete one bounded batch of prune-ready closed episodes older than *retention*.

    ``'discarded'`` and ``'source_reopened'`` episodes are prune-ready once
    aged, and a ``'redriven'`` episode is once its source row has left the hot
    ``jobs`` table (``source_in_hot_jobs`` FALSE). An ``'open'`` episode is never
    age-deleted, and an aged ``'redriven'`` episode whose source is still hot
    is retained: it is the record ``retry_job``'s redriven-source guard
    reads, so deleting it would let the already-redriven source run twice.

    Two arms, each bounded by ``batch_size`` and each served by its own
    candidate index (``01.00.52_04``):

    * ready rows, up to ``batch_size``, deleted with no ``jobs`` lookup - a
      retained row is not a candidate at all, so it cannot occupy the window
      and starve the rows behind it;
    * only when the first arm deleted less than ``batch_size``, the remaining
      budget resolves that many episodes whose verdict predates the column
      (``source_in_hot_jobs`` NULL): each is checked against ``jobs`` once,
      deleted when absent and parked TRUE when present, which takes it out of
      both candidate indexes until its source leaves hot ``jobs``.

    The maintenance leader's ``dlq_prune`` sweep repeats the call to drain a
    deeper backlog. Classification progress is reported only after the batch's
    transaction commits (counter per verdict, one structured log line), so a
    rolled-back batch never reports work and a batch that resolved nothing
    stays silent.
    """
    require_schema(schema)
    validate_positive("batch_size", batch_size)
    validate_positive("statement_timeout_ms", statement_timeout_ms)
    if retention < timedelta(0):
        raise ValueError(f"retention must not be negative, got {retention!r}")
    classified: list[asyncpg.Record] = []
    async with _bounded_checkout(pool, "prune_closed_dead_letters") as conn:
        async with bounded_batch_gucs(
            conn,
            statement_timeout_ms=statement_timeout_ms,
            statement_count=_PRUNE_STATEMENT_COUNT,
        ):
            deleted = int(await conn.fetchval(_prune_ready_sql(schema), retention, batch_size))
            remaining = batch_size - deleted
            if remaining > 0:
                classified = await conn.fetch(
                    _classify_unverified_redriven_sql(schema), retention, remaining
                )
                absent = [
                    rec["dead_letter_id"]
                    for rec in classified
                    if rec["source_in_hot_jobs"] is False
                ]
                if absent:
                    deleted += len(
                        await conn.fetch(_delete_unverified_redriven_sql(schema), absent)
                    )
    # Post-commit (the recovery_reclaim_deferred placement): the verdicts a
    # legacy batch resolved are maintenance-loop outcome, visible even with
    # OTel exporters off, and zero log noise when a batch classified nothing.
    if classified:
        prune_ready = sum(1 for rec in classified if rec["source_in_hot_jobs"] is False)
        retained = len(classified) - prune_ready
        if prune_ready:
            record_dead_letter_classified("prune_ready", prune_ready)
        if retained:
            record_dead_letter_classified("retained", retained)
        logger.info(
            "dlq-legacy-classified",
            kind="dlq_legacy_classified",
            schema=schema,
            classified=len(classified),
            retained=retained,
            prune_ready=prune_ready,
        )
    return deleted


@lru_cache(maxsize=64)
def _prune_ready_sql(schema: str) -> str:
    # The STABLE cutoff keeps retention in the index condition; a volatile
    # clock makes PostgreSQL filter every closed row it walks instead. The
    # ready predicate is repeated from dead_letter_entries_closed_ready_prune_idx:
    # the planner can only use the partial index when it proves this query's
    # quals imply that predicate, so the two must stay the same expression.
    return f"""\
WITH doomed AS MATERIALIZED (
    SELECT dead_letter_id
    FROM "{schema}".dead_letter_entries
    WHERE (
        state IN ('discarded', 'source_reopened')
        OR (state = 'redriven' AND source_in_hot_jobs IS FALSE)
    )
      AND closed_at IS NOT NULL
      AND closed_at < statement_timestamp() - $1::interval
    ORDER BY closed_at
    LIMIT $2
),
deleted AS (
    DELETE FROM "{schema}".dead_letter_entries AS d
    WHERE d.dead_letter_id = ANY (ARRAY(SELECT dead_letter_id FROM doomed))
    RETURNING d.dead_letter_id
)
SELECT count(*)::int FROM deleted"""


@lru_cache(maxsize=64)
def _classify_unverified_redriven_sql(schema: str) -> str:
    # The candidate window locks its rows FOR UPDATE SKIP LOCKED, so a
    # concurrent prune (another leader mid-handover) never resolves the same
    # legacy row twice, and the READ COMMITTED re-check of
    # ``source_in_hot_jobs IS NULL`` on the UPDATE cannot park a row a
    # concurrent jobs delete has already verified absent.
    return f"""\
WITH unverified AS MATERIALIZED (
    SELECT dead_letter_id
    FROM "{schema}".dead_letter_entries
    WHERE state = 'redriven'
      AND source_in_hot_jobs IS NULL
      AND closed_at IS NOT NULL
      AND closed_at < statement_timestamp() - $1::interval
    ORDER BY closed_at
    LIMIT $2
    FOR UPDATE SKIP LOCKED
),
classified AS (
    UPDATE "{schema}".dead_letter_entries AS d
    SET source_in_hot_jobs = EXISTS (
        SELECT 1
        FROM "{schema}".jobs AS j
        WHERE j.id = d.source_job_id
    )
    WHERE d.dead_letter_id = ANY (ARRAY(SELECT dead_letter_id FROM unverified))
      AND d.source_in_hot_jobs IS NULL
    RETURNING d.dead_letter_id, d.source_in_hot_jobs
)
SELECT dead_letter_id, source_in_hot_jobs FROM classified"""


@lru_cache(maxsize=64)
def _delete_unverified_redriven_sql(schema: str) -> str:
    # Primary-key bound: the ids were locked and stamped FALSE by
    # _classify_unverified_redriven_sql in this same transaction, so the
    # verdict needs no second test here - keeping one would let the planner
    # walk the ready-prune index instead of this batch's key lookups.
    return (
        f'DELETE FROM "{schema}".dead_letter_entries '  # Why: only the validated schema identifier is interpolated; the ids are a $1 bind.
        "WHERE dead_letter_id = ANY($1::uuid[]) "
        "AND state = 'redriven' "
        "RETURNING dead_letter_id"
    )

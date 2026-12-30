"""Enqueue operations for PostgresBackend.

``enqueue``, ``enqueue_with_conn``, ``enqueue_batch``, and
``enqueue_batch_fast`` live here as module-level functions taking
``(pool, sql: SqlTemplates, schema, clock, ...)`` parameters.
:class:`~taskq.backend.postgres.PostgresBackend` methods are thin
wrappers that delegate.
"""

from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, NoReturn
from uuid import UUID

import structlog
from asyncpg.exceptions import (
    CheckViolationError,
    InternalClientError,
    LockNotAvailableError,
    ProtocolViolationError,
    UniqueViolationError,
)

from taskq._advisory import (
    _LOCK_TIMEOUT_READ_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: the one implementation of the lock_timeout GUC statements, shared with the advisory/sweep machinery, a local copy would drift from the discipline it mirrors.
    _LOCK_TIMEOUT_SET_SQL,  # pyright: ignore[reportPrivateUsage]  # Why: same, the shared set_config statement.
    acquire_advisory_xact_lock_bounded,
)
from taskq.backend._protocol import (
    ConnLike,
    EnqueueArgs,
    JobRow,
    batch_cap_groups,
    batch_cap_refusal_kernel,
    cap_keyed_pairs,
    duplicate_pair_actor_mismatch,
    first_duplicate_idempotency_pair,
    first_singleton_collision_actor,
)
from taskq.backend._records import (
    _job_row_from_record,
    item_jsonb_param,
    item_tags_jsonb_param,
    metadata_jsonb_param,
    payload_jsonb_param,
)
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.backend._sql_templates import COPY_ENQUEUE_STATUS, SqlTemplates
from taskq.backend.clock import Clock
from taskq.backend.statemachine import TERMINAL_STATUSES
from taskq.connections import (
    CheckoutPool,
    _RetryGuard,  # pyright: ignore[reportPrivateUsage]  # Why: the per-attempt pool discipline the dead-on-acquire retry hands to this module's ops: the annotation seam for the op signatures below; a local copy would drift from the discipline it documents.
    _with_fresh_connection_retry,  # pyright: ignore[reportPrivateUsage]  # Why: the one implementation of the dead-on-acquire retry, shared with the bulk-cancel drain, a local copy would drift from the discipline it documents.
)
from taskq.constants import (
    require_schema,
    validate_acquire_timeout,
    wake_channel,
)
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    DuplicateIdempotencyKeyError,
    IdempotencyKeyActorMismatchError,
    IdempotencyKeyLockTimeoutError,
    MaxPendingExceededError,
    MaxPendingLockTimeoutError,
    QueueRetiringError,
    ScopedIdempotencyMigrationPendingError,
    SingletonCollisionError,
    UniqueForLockTimeoutError,
)
from taskq.obs import (
    get_logger,
    record_backpressure_error,
    record_enqueue_dedup,
)
from taskq.queue_retirement import retiring_queue_from_detail

if TYPE_CHECKING:
    import asyncpg

__all__ = [
    "_enqueue",
    "_enqueue_batch",
    "_enqueue_batch_fast",
    "_enqueue_on_conn",
    "_enqueue_with_conn",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


def _raise_queue_retiring_error(
    exc: CheckViolationError, args_list: Sequence[EnqueueArgs]
) -> NoReturn:
    """Translate the placement-fence check violation to QueueRetiringError.

    The mapping decision reads only constraint_name, never the server's
    message prose. The queue it attributes comes from the fence's
    structured ``queue: <name>`` DETAIL first - the insert-side fence
    re-proves an assignment-routed row's effective target, which a stale
    selection can have moved off the enqueuer's own label - then from the
    requested label pair when the whole batch agrees, and the bounded
    trigger message otherwise.
    """
    detailed = retiring_queue_from_detail(exc)
    if detailed is not None:
        raise QueueRetiringError(detailed) from exc
    candidates = {effective_routing_queue(args.queue, args.queue_override) for args in args_list}
    if len(candidates) == 1:
        raise QueueRetiringError(candidates.pop()) from exc
    # A multi-queue batch cannot attribute the refused queue from the args
    # alone; forward the trigger's own bounded message naming it.
    raise QueueRetiringError(message=str(getattr(exc, "message", exc))) from exc


class _StaleCopySchemaError(Exception):
    """Unwind one attempt after the COPY itself reports a stale descriptor.

    ``copy_records_to_table`` prepares its ``SELECT <cols> FROM <table>
    LIMIT 1`` introspection (and caches it with the rest of the statement
    cache) to learn the binary codec of every copied column. A migration
    that changes a copied column's binary layout leaves that descriptor
    encoding the old width, and the next COPY raises
    :class:`asyncpg.exceptions.ProtocolViolationError` until the driver's
    cache is dropped.

    This marker exists so the retry boundary catches that failure only at
    the COPY call. Catching ``ProtocolViolationError`` around the whole
    batch would also catch a later fixup failure; on a bare connection the
    COPY has already committed by then, so re-driving it would be wrong.
    """

    def __init__(self, error: ProtocolViolationError) -> None:
        super().__init__(str(error))
        self.error = error


async def _recovering_from_stale_copy_schema[T](
    conn: ConnLike,
    run: Callable[[], Awaitable[T]],
) -> T:
    """Run *run*, reloading asyncpg's schema cache and retrying once when a
    COPY fails against stale cached table introspection.

    *run* performs the whole copy attempt (its own transaction, when it
    owns one) so the retry starts from a clean transaction: a failed COPY
    poisons whatever transaction it ran in, and the caller's retry has to
    begin after that rollback.

    A stale-descriptor COPY that fails inside a transaction this code does
    not own cannot be recovered here: PostgreSQL has already aborted the
    caller's transaction, and only its owner may roll it back (or retry
    through a savepoint it owns). The same goes for a connection the driver
    has already closed (a protocol violation severe enough to kill it): the
    original error propagates unchanged either way, so the caller sees the
    real cause rather than a swallowed retry.
    """
    try:
        return await run()
    except _StaleCopySchemaError as exc:
        error = exc.error
        if conn.is_closed():
            raise error from None
        logger.info(
            "enqueue-batch-fast-stale-copy-schema",
            kind="enqueue_batch_fast_stale_copy_schema",
            in_transaction=conn.is_in_transaction(),
            error=repr(error),
        )
        # Drop cached statement/type descriptors so the next attempt re-prepares
        # against the migrated table (on a pooled asyncpg 0.32 proxy this clears
        # caches pool-wide). Safe to run even when the caller's transaction is
        # aborted; do not retry inside a caller-owned transaction whose rollback
        # belongs to the caller.
        await conn.reload_schema_state()
        if conn.is_in_transaction():
            raise error from None
        try:
            return await run()
        except _StaleCopySchemaError as retry_exc:
            # Keep the driver's public exception contract on a genuine
            # protocol fault or a permanent post-DDL failure.
            raise retry_exc.error from None


_SINGLETON_CONSTRAINT_NAME = "jobs_singleton_uniq"

#: The jobs table's primary key's constraint name (the inline ``id uuid
#: PRIMARY KEY`` of 01.00.00_01_pre_initial.sql). The zombie-enqueue
#: read-back keys on it: a re-run colliding on this index, in an attempt
#: that only runs because the first died unacknowledged, is the proof the
#: first attempt's INSERT landed.
_JOBS_PK_CONSTRAINT_NAME: Final[str] = "jobs_pkey"

#: Bounded wait (milliseconds) for the max_pending advisory lock on the
#: single-enqueue path. The lock is held across a count query + INSERT (a
#: couple of round trips -- low single-digit milliseconds on a healthy
#: pool), so 5 s tolerates a burst of hundreds of queued racers while
#: keeping tail latency capped instead of linear in the racer count. A
#: racer that exhausts the budget gets MaxPendingLockTimeoutError -- the
#: same typed backpressure treatment as a cap rejection -- rather than
#: queueing indefinitely. ``0`` (or less) waits indefinitely, matching the
#: ``lock_timeout`` GUC convention used by migrate.py.
DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS: float = 5000.0

#: Bounded wait (milliseconds) for the unique_for single-flight advisory
#: lock on the single-enqueue path. Why a separate constant rather than
#: reusing DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS: the two budgets bound
#: different semantics (capacity admission vs identity dedup) and are
#: tuned by different operators -- an API path that treats
#: MaxPendingLockTimeoutError as shed-load wants its backpressure wait
#: short, while a unique_for caller whose correct contention outcome is a
#: dedup return may want a longer wait before giving up on the answer.
#: Same 5 s starting point: the holder's critical section is the same
#: scale (one preflight SELECT + one INSERT), so the burst arithmetic
#: carries over. ``0`` (or less) waits indefinitely, matching the
#: ``lock_timeout`` GUC convention shared with the max_pending budget.
DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS: float = 5000.0

#: Bounded wait (milliseconds) for the idempotency token INSERT's
#: speculative-lock conflict, another transaction's uncommitted row with
#: the same ``(idempotency_scope, idempotency_key)`` pair. On a
#: transactional consumer the holder is the actor's own open transaction
#: (``default_start_to_close`` = None means unbounded), so this wait is
#: the one enqueue block that can legitimately last minutes; the budget
#: bounds the victim, not the holder, and exhaustion means "the dedup
#: answer could not be determined in time", the typed
#: :class:`IdempotencyKeyLockTimeoutError` with retry-yields-dedup
#: guidance, the same treatment :data:`DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS`
#: gives its identical situation. Same 5 s starting point as the sibling
#: budgets for one-branch symmetry. ``0`` (or less) waits indefinitely,
#: the ``lock_timeout`` GUC convention shared with the other two.
DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS: Final[float] = 5000.0

# The old single-column idempotency index, still present alongside the new
# composite one during the rolling-deploy window between
# 01.00.03_01_pre_idempotency_scope.sql and
# 01.00.03_01_post_idempotency_scope_drop_old_index.sql. See
# ScopedIdempotencyMigrationPendingError for the full rationale.
_LEGACY_IDEMPOTENCY_KEY_CONSTRAINT_NAME = "jobs_idempotency_key_uniq"

# The composite (idempotency_scope, idempotency_key) arbiter index. The
# non-fast paths' ON CONFLICT targets it and dedupes; the COPY path has
# no arbiter, so a violation reported against it is a same-pair
# duplicate (in-batch or raced against a stored row) and is classified
# to the typed DuplicateIdempotencyKeyError in _enqueue_batch_fast.
_COMPOSITE_IDEMPOTENCY_KEY_CONSTRAINT_NAME = "jobs_idempotency_scope_key_uniq"

# Postgres' unique-violation detail line for the composite index renders
# the colliding (scope, key) values raw and unquoted (verified against
# live PG 18: commas, spaces, quotes, newlines all pass through
# unescaped), so a scope containing ", " makes the detail positionally
# ambiguous -- scope "a, b" key "c" reports
# "Key (idempotency_scope, idempotency_key)=(a, b, c) already exists.",
# which a left-to-right split mis-reads as scope "a" key "b, c", and a
# localized or truncated message renders nothing matchable at all. The
# COPY conflict branch therefore never parses the detail: attribution is
# resolved from the batch's own contents plus a targeted post-abort
# SELECT (see _attribute_copy_duplicate). This template survives only as
# the residual fallback for the narrow case where the conflicting row
# cannot be resolved from the table either (committed and deleted again
# by a concurrent transaction in the gap between the abort and the
# lookup): it renders each of the batch's own candidates into PG's
# detail format and matches, naming the pair when exactly one rendering
# equals the server's detail and degrading to unattributed-but-typed
# otherwise -- never a wrong pair.
_COMPOSITE_IDEMPOTENCY_DETAIL_TEMPLATE = (
    "Key (idempotency_scope, idempotency_key)=({scope}, {key}) already exists."
)

# The singleton index's detail line is single-column ("Key (actor)=(...)
# already exists."), so it has no positional ambiguity, but values still
# render raw and unquoted, and a localized or truncated message renders
# nothing matchable at all. Like the composite template above, this is
# only the residual fallback of _attribute_singleton_collision, never the
# source of truth.
_SINGLETON_DETAIL_TEMPLATE = "Key (actor)=({actor}) already exists."

#: The actor named when a jobs_singleton_uniq violation cannot be
#: attributed to any batch item even after the post-abort lookup and the
#: detail match (the blocking row committed and left the live status set
#: in the gap between the abort and the lookup, and the server's detail
#: text was unusable). The typed refusal still raises, an operator gets
#: the collision class without a made-up actor name (never a wrong actor).
_UNATTRIBUTED_SINGLETON_ACTOR: Final[str] = "<unattributed>"


_MISSING_DRIVER_STATE = object()
_ENQUEUE_SAVEPOINT = "_taskq_enqueue_savepoint"


@asynccontextmanager
async def _optional_savepoint(conn: ConnLike, *, enabled: bool) -> AsyncGenerator[None, None]:
    if not enabled:
        yield
        return
    # Only a raw SQL BEGIN needs the explicit path: autocommit and a raw BEGIN
    # both leave _top_xact None, but only the raw BEGIN has protocol transaction
    # state, where asyncpg refuses Connection.transaction(). Managed transactions
    # and stand-ins without the driver attribute keep using transaction(); on
    # autocommit it opens the transaction that wraps this savepoint scope.
    if conn.is_in_transaction() and getattr(conn, "_top_xact", _MISSING_DRIVER_STATE) is None:
        await conn.execute(f"SAVEPOINT {_ENQUEUE_SAVEPOINT}")
        try:
            yield
        except BaseException:
            await conn.execute(f"ROLLBACK TO SAVEPOINT {_ENQUEUE_SAVEPOINT}")
            await conn.execute(f"RELEASE SAVEPOINT {_ENQUEUE_SAVEPOINT}")
            raise
        else:
            await conn.execute(f"RELEASE SAVEPOINT {_ENQUEUE_SAVEPOINT}")
        return
    async with conn.transaction():
        yield


def _row_existed(rec: Any) -> bool:
    """Whether one get-or-create RETURNING row reports an existing row.

    Only the PG 19 render projects the flag (``RETURNING (OLD.id IS NOT NULL) AS
    existed``): the PG 18 render's ``DO NOTHING`` can only ever return a fresh
    insert's row, so an absent column IS the fresh-insert answer. That keeps one
    decode - and one row shape - for every call site.
    """
    return bool(rec["existed"]) if "existed" in rec else False


@dataclass(frozen=True, slots=True)
class _ResolvedBatchMember:
    """The row serving one admitted batch position.

    ``is_fresh`` is true when that row is the position's own insert, false
    when it is the stored holder of the position's idempotency pair.
    """

    rec: Any
    is_fresh: bool


def _resolve_batch_members(
    admitted_args: list[EnqueueArgs],
    fresh_by_id: dict[UUID, Any],
    existing_by_idem: dict[tuple[str, str], Any],
) -> list[_ResolvedBatchMember | None]:
    """Answer each admitted batch position with the row that serves it.

    A fresh RETURNING row answers the first occurrence of its id, consumed so
    a repeated id with the same idempotency pair reads as the later
    occurrence's conflict rather than a second fresh copy. A stored holder
    answers every position carrying its pair. ``None`` means neither source
    answered that position, which is either the PG 18 read-back pop race or a
    shape neither source can explain; the caller tells the two apart.
    """
    remaining_fresh = dict(fresh_by_id)
    resolved: list[_ResolvedBatchMember | None] = []
    for args in admitted_args:
        rec = remaining_fresh.pop(args.id, None)
        if rec is not None:
            resolved.append(_ResolvedBatchMember(rec=rec, is_fresh=True))
            continue
        if args.idempotency_key is None:
            resolved.append(None)
            continue
        holder = existing_by_idem.get((args.idempotency_scope, str(args.idempotency_key)))
        resolved.append(
            None if holder is None else _ResolvedBatchMember(rec=holder, is_fresh=False)
        )
    return resolved


_DEDUP_WARN_PER_HIT_LIMIT: Final[int] = 3
"""Per-call ceiling on per-hit terminal-target dedup WARNINGs before the
aggregate summary takes over (``_DedupWarnBudget``). The bound the
batch-scale contract demands is small: a re-submitted 1000-item batch
    against 500 terminal targets must not emit 500 WARNINGs from one call.
    Three per-hit lines plus the one summary line stays at four ,
under the pinned bound of five with headroom, and still three full
per-hit samples (actor, key, status) for an operator triaging which
identities are pinned to dead jobs."""


@dataclass
class _DedupWarnBudget:
    """Per-call state bounding the terminal-target WARNING arm of
    :func:`_log_enqueue_dedup` at batch scale.

    Why per-CALL aggregation rather than the dependency-failure
    window-gate's time window (``worker/_consumer.py``, the precedent this
    follows for the flood shape itself): the small-scale per-hit contract
    must survive rapid successive calls, a time window keyed per process
    would silently suppress the second small terminal-target batch logged
    within it, and a window keyed per identity is unbounded in the batch
    dimension the flood lives in. A call-local budget is deterministic,
    needs no clock, and a :class:`contextvars.ContextVar` keeps concurrent
    batch calls isolated per task.
    """

    terminal_hits: int = 0
    warned_hits: int = 0

    def charge_warning(self) -> bool:
        """Count one terminal-target hit; True while a per-hit WARNING slot remains."""
        self.terminal_hits += 1
        if self.warned_hits < _DEDUP_WARN_PER_HIT_LIMIT:
            self.warned_hits += 1
            return True
        return False

    @property
    def suppressed_hits(self) -> int:
        """Terminal-target hits whose per-hit WARNING the budget suppressed."""
        return self.terminal_hits - self.warned_hits


_dedup_warn_budget: ContextVar[_DedupWarnBudget | None] = ContextVar(
    "taskq_enqueue_dedup_warn_budget", default=None
)
"""The dedup WARNING budget of the CURRENT enqueue-batch call, if any.

Set by the batch tiers around their result assembly (both backends); the
single-enqueue paths never set it, a single enqueue is one hit by
construction, no flood is possible, and the per-hit escalation contract
holds there unchanged."""


def _log_enqueue_dedup(row: JobRow, *, dedup_reason: str) -> None:
    """Report one enqueue dedup hit, the log line plus the dedup counter.

    A terminal target never runs the work again, the identity stays
    pinned to a dead job until it ages out of retention (an idempotency
    key until pruned; a unique_for window whose ``unique_states`` fold a
    terminal state in, for the window's remainder), so the hit is
    louder than the live-job case, which is normal single-flight
    operation. Shared by every dedup site, the idempotency arm and the
    unique_for arm of the single-enqueue path, the batch result
    assembly, and the InMemory mirror, so the sites cannot drift apart
    in fields or volume; the per-site truth is ``dedup_reason`` alone.

    The ``taskq.enqueue.dedups`` counter rides the same shared seam for
    the same reason: every hit counts once on both backends, at every
    scale, regardless of the log arm the hit took, and the batch-scale
    WARNING budget below cannot mute the rate signal with the lines.

    At batch scale the terminal-target WARNING arm is bounded per call:
    when the current call carries a ``_DedupWarnBudget`` (the
    batch tiers set one), the first ``_DEDUP_WARN_PER_HIT_LIMIT``
    terminal hits warn per-hit exactly as before and the rest are
    counted for the call's one summary WARNING
    (:func:`_log_enqueue_dedup_warn_summary`), a per-item WARNING flood
    is channel noise an operator mutes, destroying the signal the
    WARNING exists to raise. The INFO arm (every live-target hit,
    carrying status) is untouched at every scale.
    """
    record_enqueue_dedup(dedup_reason)
    fields: dict[str, object] = {
        "kind": "enqueue_deduplicated",
        "job_id": str(row.id),
        "actor": row.actor,
        "queue": row.queue,
        "identity_key": row.identity_key,
        "idempotency_key": row.idempotency_key,
        "idempotency_scope": row.idempotency_scope,
        "status": row.status,
        "existing_job_id": str(row.id),
        "dedup_reason": dedup_reason,
    }
    if row.status in TERMINAL_STATUSES:
        budget = _dedup_warn_budget.get()
        if budget is None or budget.charge_warning():
            logger.warning("enqueue_deduplicated", **fields)
        # Else: the hit is counted for the call's summary warning; its
        # per-hit line is the flood the budget exists to bound.
    else:
        logger.info("enqueue_deduplicated", **fields)


def _log_enqueue_dedup_warn_summary(budget: _DedupWarnBudget, *, dedup_reason: str) -> None:
    """Emit the one aggregate WARNING for the terminal-target dedup hits a
    call suppressed, the flood's total, named once.

    No-op when the budget suppressed nothing (small batches keep pure
    per-hit WARNINGs, indistinguishable from the pre-bound contract).
    Emitted on the failure path too (the caller's ``finally``): the
    suppressed hits already happened, and a summary that only fires on
    success is a failure that looks like a success.
    """
    suppressed = budget.suppressed_hits
    if suppressed <= 0:
        return
    logger.warning(
        "enqueue_deduplicated",
        kind="enqueue_deduplicated",
        dedup_reason=dedup_reason,
        aggregate="terminal_dedup",
        terminal_hits=budget.terminal_hits,
        warned_hits=budget.warned_hits,
        suppressed_hits=suppressed,
    )


def _attribute_duplicate_pair(
    detail: str | None,
    candidates: "set[tuple[str, str]]",
) -> tuple[str | None, str | None]:
    """Residual attribution of a composite-index COPY violation from the
    server's detail text, the fallback for when
    :func:`_attribute_copy_duplicate` cannot resolve the conflicting row
    from the table (a committed-and-instantly-deleted racer).

    Returns the unique candidate pair whose rendered detail equals the
    server's *detail*, or (None, None) when no candidate matches or the
    rendering is ambiguous. Callers pass the batch's own (scope, key)
    candidate set -- the violating pair is always among the batch's items
    (an in-batch duplicate or an item raced against a stored row).
    """
    if not detail:
        return (None, None)
    matches = [
        (scope, key)
        for scope, key in candidates
        if _COMPOSITE_IDEMPOTENCY_DETAIL_TEMPLATE.format(scope=scope, key=key) == detail
    ]
    if len(matches) == 1:
        return matches[0]
    return (None, None)


@dataclass(frozen=True, slots=True)
class _CopyDuplicate:
    """The pair a COPY composite-index violation aborted on and, when a
    committed row holds it, that row's actor and id."""

    scope: str | None
    key: str | None
    stored_actor: str | None = None
    stored_job_id: UUID | None = None

    @property
    def pair(self) -> tuple[str, str] | None:
        if self.scope is None or self.key is None:
            return None
        return (self.scope, self.key)


async def _attribute_copy_duplicate(
    conn: ConnLike,
    sql: SqlTemplates,
    admitted_args: list[EnqueueArgs],
    detail: str | None,
) -> _CopyDuplicate:
    """Resolve the pair a COPY composite-index violation aborted on ,
    exactly, and independent of the driver's error text, together with
    the committed row holding it, if any.

    Runs on the conflict branch only, after the savepoint wrapping the
    COPY has rolled the statement back, so the caller's transaction scope
    answers queries again. COPY writes the batch in order and aborts at
    the first row whose pair the partial unique index already holds; the
    holder is either a COMMITTED table row or an earlier row of this same
    COPY. A unique-violation report means the conflicting transaction
    committed (had it rolled back, the COPY would have proceeded), so a
    fresh SELECT under READ COMMITTED sees every committed holder, and
    the savepoint rollback has removed this COPY's own rows, so the
    in-batch holders are reconstructed from the batch itself by
    :func:`first_duplicate_idempotency_pair`, the same pure rule the
    in-memory mirror applies over its own index. The result names the
    offending pair exactly for every in-batch duplicate and every
    raced-against-storage duplicate, whether or not the server's detail
    text was ambiguous, localized, or truncated.

    The one shape the resolution cannot see is a conflicting row that a
    concurrent transaction committed and deleted again in the gap between
    the abort and the SELECT; there the detail-text match is the last
    word, degrading to unattributed-but-typed rather than guessing.
    """
    keyed = [
        (args.idempotency_scope, str(args.idempotency_key))
        for args in admitted_args
        if args.idempotency_key is not None
    ]
    stored: dict[tuple[str, str], asyncpg.Record] = {}
    if keyed:
        recs = await conn.fetch(
            sql.enqueue_batch_fetch_existing,
            [scope for scope, _ in keyed],
            [key for _, key in keyed],
        )
        stored = {(str(rec["idempotency_scope"]), str(rec["idempotency_key"])): rec for rec in recs}
    pair = first_duplicate_idempotency_pair(admitted_args, stored.keys())
    if pair is None:
        scope, key = _attribute_duplicate_pair(detail, set(keyed))
        return _CopyDuplicate(scope, key)
    holder = stored.get(pair)
    return _CopyDuplicate(
        pair[0],
        pair[1],
        stored_actor=str(holder["actor"]) if holder is not None else None,
        stored_job_id=holder["id"] if holder is not None else None,
    )


async def _attribute_singleton_collision(
    conn: ConnLike,
    sql: SqlTemplates,
    admitted_args: list[EnqueueArgs],
    detail: str | None,
) -> str:
    """Resolve the actor a ``jobs_singleton_uniq`` violation aborted on ,
    exactly, and independent of the driver's error text.

    Same shape as :func:`_attribute_copy_duplicate`: runs on the conflict
    branch only, after the savepoint wrapping the statement has rolled it
    back, so the caller's transaction scope answers queries again. The
    violating actor is always among the batch's singleton items (the
    partial index is keyed on ``(actor)`` and covers no other row), and a
    unique-violation report means the conflicting transaction committed,
    so a fresh SELECT under READ COMMITTED sees every committed holder ,
    the batch's own contents plus that lookup name the actor exactly for
    every in-batch repeat and every raced-against-storage collision, via
    :func:`first_singleton_collision_actor`, the same pure rule the
    in-memory mirror's batch preflight applies over its own store.

    The residual cascade, in order, when the lookup comes back empty (the
    blocking row committed and left the live status set in the gap between
    the abort and the SELECT):

    1. A batch carrying exactly one singleton actor cannot have violated
       on any other actor, the index key makes that certain.
    2. The server's detail rendering is matched against the batch's own
       candidates (single-column key: no positional ambiguity), the same
       last-word technique ``_attribute_duplicate_pair`` applies.
    3. Both unusable (a localized or truncated message): degrade to the
       ``<unattributed>`` sentinel, typed and honest, never a guessed
       actor name.
    """
    singleton_actors = list(
        dict.fromkeys(
            args.actor for args in admitted_args if args.metadata.get("singleton") is True
        )
    )
    stored: set[str] = set()
    if singleton_actors:
        recs = await conn.fetch(sql.enqueue_batch_fetch_singleton_blockers, singleton_actors)
        stored = {str(rec["actor"]) for rec in recs}
    actor = first_singleton_collision_actor(admitted_args, stored)
    if actor is not None:
        return actor
    if len(singleton_actors) == 1:
        return singleton_actors[0]
    matches = [
        candidate
        for candidate in singleton_actors
        if _SINGLETON_DETAIL_TEMPLATE.format(actor=candidate) == detail
    ]
    if len(matches) == 1:
        return matches[0]
    return _UNATTRIBUTED_SINGLETON_ACTOR


async def _batch_cap_refusals(
    conn: ConnLike,
    sql: SqlTemplates,
    args_list: list[EnqueueArgs],
) -> list[MaxPendingExceededError]:
    """Compute the per-actor cap refusals for a batch without raising.

    One grouped count query for the whole batch (the same aggregated shape
    as the client's pre-check): existing pending+scheduled plus this
    batch's items, M1 ``>`` semantics so a batch filling exactly to the
    limit is admitted. Runs on the inserting connection, so sequential
    chunks sharing one transaction observe each other's rows and enforce
    the true aggregate.

    The cap enforced per actor is the *effective* one: the stored
    operator override wins over the carried literal (same resolution as
    the client's pre-check, a whole-table ``actor_config`` snapshot;
    that table holds one row per actor, so the extra fetch is cheap ,
    and only runs when the batch carries caps at all). Items whose
    idempotency (scope, key) pair is already stored are discounted:
    the batch INSERT's ``ON CONFLICT`` arbiter returns the existing row
    instead of writing, so they consume no capacity. The discount is
    the batch's own accounting, not a mirror of the single path: there
    the max_pending count check runs before the idempotency upsert (the
    preflight order is unique_for preflight, singleton preflight,
    max_pending count, INSERT), so an idempotency hit does not bypass
    the cap -- a duplicate key to a capped actor raises
    MaxPendingExceededError at the count check, before the upsert could
    return the existing row. (``unique_for`` items are conservatively
    fully counted: only a preflight HIT bypasses the cap on the single
    path, and the batch cannot know hits without a per-item preflight
    that would defeat bulk throughput; a batch mixing unique_for
    retries near the cap may refuse loudly rather than admit silently.) A capacity-slot
    index is the heavyweight version of this guarantee; the count here is
    exact for the single statement it guards. Concurrent bulk batches on separate connections can still
    race (count-then-insert without a serializing lock, the
    single-enqueue path takes one, bulk paths deliberately do not, for
    throughput); that residual is documented, not silent.

    Returns one :class:`MaxPendingExceededError` per over-cap actor (the
    same typed refusal the single path raises); an empty list admits the
    whole batch. Raising is the CALLER's decision: the bulk tier
    partitions admission per actor (over-cap actors' items refused as a
    group, everyone else's admitted, see ``_enqueue_batch``), while the
    atomic chunk arm refuses the whole call before any INSERT.

    The resolution, discount, and refusal comparison themselves are
    :func:`batch_cap_refusal_kernel`, the shared pure kernel the
    in-memory mirror drives with its own store's answers to the same
    three questions (overrides, stored pairs, live counts); this function
    is the PG tier's I/O for those inputs plus the per-refusal log and
    metric, nothing else.
    """
    groups = batch_cap_groups(args_list)
    if not groups:
        return []
    stored_rows = await conn.fetch(sql.list_actor_max_pending)
    stored: dict[str, int | None] = {str(rec["actor"]): rec["max_pending"] for rec in stored_rows}
    recs = await conn.fetch(sql.count_pending_jobs, list(groups))
    existing = {str(rec["actor"]): int(rec["cnt"]) for rec in recs}
    # Pairs already stored write no new row (ON CONFLICT returns the
    # existing one): discount them so a batch of pure retries is not
    # refused for capacity it will not consume. Scoped to capped actors
    # with idempotency keys; the fetch is skipped entirely otherwise.
    keyed = cap_keyed_pairs(args_list)
    stored_pairs: set[tuple[str, str]] = set()
    if keyed:
        found = await conn.fetch(
            sql.enqueue_batch_fetch_existing,
            [scope for _, scope, _ in keyed],
            [key for _, _, key in keyed],
        )
        stored_pairs = {
            (str(rec["idempotency_scope"]), str(rec["idempotency_key"])) for rec in found
        }
    refusals = batch_cap_refusal_kernel(
        args_list,
        stored_overrides=stored,
        stored_pairs=stored_pairs,
        existing_counts=existing,
    )
    for refusal in refusals:
        # Why log + metric here (parity with the single path, which
        # does both before raising): a partitioned bulk refusal is a
        # producer-pressure event per refused actor, not per item.
        logger.warning(
            "max-pending-exceeded",
            actor=refusal.actor,
            current_count=refusal.current_count,
            max_pending=refusal.max_pending,
        )
        record_backpressure_error(refusal.actor, kind="max_pending")
    return refusals


class _LegacyIdempotencyKeyConflictError(Exception):
    """Internal marker: the INSERT violated the legacy single-column
    idempotency index (non-arbiter for this release's ON CONFLICT target).

    Two distinct causes, indistinguishable at the point of the violation:

    1. Genuine cross-scope reuse during the rolling-deploy window: the
       (scope, key) pair is new but the bare key exists under a DIFFERENT
       scope. Must surface as ScopedIdempotencyMigrationPendingError.
    2. A same-pair race: a concurrent transaction was inserting the same
       (scope, key) pair (e.g. a not-yet-upgraded worker's old-shape
       INSERT, whose own arbiter is the legacy index, or another upgraded
       worker whose speculative insert touched the legacy index first).
       Postgres reports in-flight conflicts against non-arbiter indexes
       unconditionally, so the legacy index can "win" the report even
       though our own composite arbiter would have deduped cleanly.

    Because a unique-violation report means the conflicting transaction
    COMMITTED (had it rolled back, our insert would have proceeded), the
    pool-owning wrappers (_enqueue / _enqueue_batch) retry exactly once on
    a fresh transaction: cause 2 then dedupes via the composite arbiter,
    cause 1 violates the legacy index again and is converted to the public
    typed error. Callers on a borrowed connection (enqueue_with_conn /
    enqueue_batch(connection=...)) cannot retry -- a retry needs a fresh
    transaction and the caller owns this connection's scope -- so they
    convert immediately, preserving this release's documented behavior for
    that path.
    """

    def __init__(
        self,
        *,
        actor: str | None = None,
        idempotency_key: str | None = None,
        idempotency_scope: str | None = None,
        detail: str | None = None,
        original: BaseException | None = None,
    ) -> None:
        self.actor = actor
        self.idempotency_key = idempotency_key
        self.idempotency_scope = idempotency_scope
        self.detail = detail
        self.original = original
        super().__init__(detail or "legacy idempotency_key index conflict")

    def to_public(self) -> ScopedIdempotencyMigrationPendingError:
        return ScopedIdempotencyMigrationPendingError(
            actor=self.actor,
            idempotency_key=self.idempotency_key,
            idempotency_scope=self.idempotency_scope,
            detail=self.detail,
        )


async def _acquire_max_pending_lock(
    conn: ConnLike,
    lock_key: str,
    *,
    timeout_ms: float,
    actor: str,
) -> None:
    """Acquire the capped-actor serialization advisory lock with a bounded wait.

    Two-tier via
    :func:`taskq._advisory.acquire_advisory_xact_lock_bounded`: one
    try-lock statement when uncontended (identical happy-path round-trip
    count to the pre-bounded era), a server-side bounded blocking acquire
    inside a savepoint when contended (Postgres' lock scheduler queues
    the waiters and hands off at holder-release rate, MEASURED ~25x the
    contended throughput of a client-side poll loop at 128 same-key
    racers), and a client-side wait_for backstop for the network black
    hole. ``timeout_ms <= 0`` waits indefinitely (the migrate.py
    ``lock_timeout`` convention).

    Raises :class:`MaxPendingLockTimeoutError` when the budget expires ,
    the same typed backpressure treatment as a cap rejection, recorded
    against the same ``taskq.backpressure.errors`` counter. A raw driver
    error never surfaces from contention.
    """
    if not await acquire_advisory_xact_lock_bounded(conn, lock_key, timeout_ms=timeout_ms):
        logger.warning(
            "max-pending-lock-timeout",
            actor=actor,
            lock_timeout_ms=timeout_ms,
        )
        record_backpressure_error(actor, kind="max_pending_lock_timeout")
        raise MaxPendingLockTimeoutError(actor=actor, timeout_ms=timeout_ms)


async def _acquire_unique_for_lock(
    conn: ConnLike,
    lock_key: str,
    *,
    timeout_ms: float,
    actor: str,
    identity_key: str,
) -> None:
    """Acquire the unique_for single-flight advisory lock with a bounded wait.

    Two-tier via
    :func:`taskq._advisory.acquire_advisory_xact_lock_bounded` (same
    machinery as the max_pending lock above, the shared helper's
    docstring has the measured rationale).

    Why exhaustion raises :class:`UniqueForLockTimeoutError` and not a
    backpressure-flavored error: the contention scope is one logical
    entity's ``(schema, actor, identity_key)``, not an actor's whole
    producer population, and the outcome the wait existed to produce is
    the DEDUP RETURN below (the winner's row handed back to the loser).
    Exhaustion therefore means "the dedup answer could not be determined
    in time", the caller's correct response is to retry the same
    enqueue, which typically dedupes against the now-visible winner ,
    which no BackpressureError handler expresses (those shed load or
    log queue counts). The refusal is still COUNTED on
    ``taskq.backpressure.errors`` under its own bounded kind
    (``unique_for_lock_timeout``), beside the warning log: a typed
    refusal only a log reader can see is invisible at 3am, and the
    ``kind`` label keeps identity contention off the capacity kinds
    (``max_pending`` / ``max_pending_lock_timeout``) so an alert keyed
    on those is not tripped by it. A raw driver error never surfaces
    from contention.
    """
    if not await acquire_advisory_xact_lock_bounded(conn, lock_key, timeout_ms=timeout_ms):
        logger.warning(
            "unique-for-lock-timeout",
            actor=actor,
            identity_key=identity_key,
            lock_timeout_ms=timeout_ms,
        )
        record_backpressure_error(actor, kind="unique_for_lock_timeout")
        raise UniqueForLockTimeoutError(
            actor=actor,
            identity_key=identity_key,
            timeout_ms=timeout_ms,
        )


def _refuse_cross_actor_idempotency_hit(
    args: EnqueueArgs,
    *,
    existing_actor: str,
    existing_job_id: UUID,
) -> None:
    """Raise when an idempotency hit resolved to another actor's job.

    Uniqueness is ``(idempotency_scope, idempotency_key)``, schema-wide,
    so the arbiter cannot tell a same-actor re-submit from a key shared
    across actors; only the former is a dedup. Returning the other
    actor's row would hand the caller a handle whose result is not its
    job's, indistinguishable from a successful dedup, so the hit is
    refused with the typed error naming both actors and the existing job
    (nothing was inserted: the arbiter skipped the row). Shared by the
    single and batch tiers, mirrored by the in-memory twin and classified
    the same way on the batch-fast COPY tier (whose abort is total, so the
    error is raised in place of the duplicate error, not instead of a
    returned handle).

    The holder is identified by ``existing_actor`` and
    ``existing_job_id`` rather than a ``JobRow``: the single and batch
    tiers resolve the holder row, but the twin's batch preflight refuses
    an in-batch collision before any insert, where the holder is the
    earlier item's not-yet-written args (its id is what the PG tier's
    post-abort fetch reports, so the typed error carries the same id on
    both backends).
    """
    if existing_actor != args.actor:
        logger.warning(
            "idempotency-key-actor-mismatch",
            actor=args.actor,
            existing_actor=existing_actor,
            existing_job_id=str(existing_job_id),
            idempotency_key=str(args.idempotency_key),
            idempotency_scope=args.idempotency_scope,
        )
        raise IdempotencyKeyActorMismatchError(
            actor=args.actor,
            existing_actor=existing_actor,
            existing_job_id=existing_job_id,
            idempotency_key=str(args.idempotency_key),
            idempotency_scope=args.idempotency_scope,
        )


def _raise_batch_fast_actor_mismatch(
    mismatch: tuple[str, str],
    *,
    idempotency_scope: str | None,
    idempotency_key: str | None,
    existing_job_id: UUID | None,
    batch_size: int,
    cause: BaseException | None = None,
) -> NoReturn:
    """The batch-fast tier's arm of the cross-actor refusal: the same typed
    error and log line as :func:`_refuse_cross_actor_idempotency_hit`,
    raised in place of the duplicate error because the tier's abort is
    total. ``mismatch`` is :func:`duplicate_pair_actor_mismatch`'s
    ``(incoming_actor, existing_actor)``; ``existing_job_id`` is ``None``
    when the holder was an earlier item of the same batch, whose row never
    persisted. Shared with the in-memory mirror so both backends raise the
    identical refusal for the identical batch.
    """
    incoming_actor, existing_actor = mismatch
    logger.warning(
        "idempotency-key-actor-mismatch",
        actor=incoming_actor,
        existing_actor=existing_actor,
        existing_job_id=str(existing_job_id) if existing_job_id is not None else None,
        idempotency_key=idempotency_key,
        idempotency_scope=idempotency_scope,
        batch_size=batch_size,
        detection_path="batch_fast_unique_violation_catch",
    )
    raise IdempotencyKeyActorMismatchError(
        actor=incoming_actor,
        existing_actor=existing_actor,
        existing_job_id=existing_job_id,
        idempotency_key=idempotency_key or "",
        idempotency_scope=idempotency_scope,
    ) from cause


async def _enqueue_on_conn(
    conn: ConnLike,
    sql: SqlTemplates,
    schema: str,
    clock: Clock,
    args: EnqueueArgs,
    *,
    max_pending_lock_timeout_ms: float = DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS,
    unique_for_lock_timeout_ms: float = DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
    idempotency_lock_timeout_ms: float = DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS,
    owns_transaction: bool = False,
    mark_wrote: Callable[[], None] | None = None,
    _pop_retry: bool = False,
) -> JobRow:
    """Core enqueue logic running on *conn*.

    Includes unique_for preflight, singleton preflight, max_pending
    count, INSERT (savepoint-isolated on every arm a caller-owned
    transaction supplies, plus the bounded idempotency arm's real short
    transaction over a bare connection, see the collision catches
    below), and the idempotency-key SELECT on conflict; the wake is the
    INSERT trigger's,
    not a statement of this function's. Does not acquire
    from ``worker_pool``, the caller supplies the connection. A
    transaction is opened here when the caller-supplied connection
    carries none and the enqueue needs transaction-scoped serialization:
    a capped actor's count-then-insert, and the unique_for
    check-then-insert. A caller who already holds a transaction owns the
    scope, the advisory locks then span that caller's transaction, so
    single-flight and cap exactness hold until its commit/rollback.

    *owns_transaction*: no transaction on *conn* outlives this call, the
    pool path's bare connection, or the transaction this function opened
    itself for the preflight arms. Then a refusal may abort the scope
    outright and a transaction-local GUC needs no restore, so the
    bounded idempotency arm skips the savepoint and the read-then-restore
    of ``lock_timeout`` that only a caller-owned transaction needs. A bare
    connection always qualifies: any scope opened here ends here.

    *mark_wrote*: the retry guard's durability flag, called immediately
    after the INSERT's acknowledgement: the earliest point at which
    this enqueue's write is durable (autocommit plain arm) or at least
    acknowledged (the preflight arms' transaction still has to commit;
    marking there is conservative, never duplicating). ``None`` on every
    caller-owned-connection path: no retry wrapper wraps those, so there
    is no flag to feed. See ``_with_fresh_connection_retry``'s docstring
    for why the mark is after the ack, not before the write.
    """
    owns_transaction = owns_transaction or not conn.is_in_transaction()
    unique_for_single_flight = args.unique_for is not None and args.identity_key is not None
    raw_batch_id = args.metadata.get("batch_id")
    # A reserved-key value that does not parse as a UUID cannot name a
    # batches row (the column is uuid): it rides as opaque metadata, the
    # shape the batch_id read filter accepts as a plain containment key
    # (a direct-backend caller is below the client layer that strips and
    # re-stamps this key as str(UUID)). Any spelling that does parse
    # (braces, urn:) names the parsed row, so the guard below stays
    # airtight for every id that can name one.
    batch_uuid: UUID | None = None
    if raw_batch_id is not None:
        with suppress(ValueError):
            batch_uuid = UUID(str(raw_batch_id))
    if (
        args.max_pending is not None
        or unique_for_single_flight
        # A batch-stamped single joins the same transaction-scoped family:
        # the membership lock below is only a guard against the completion
        # arbiters if it lives until the INSERT's commit, and on a bare
        # connection every statement is its own transaction.
        or batch_uuid is not None
    ) and not conn.is_in_transaction():
        # Why a transaction here and not just the lock: pg_advisory_xact_lock
        # releases at transaction end, so on a bare caller connection (every
        # statement its own transaction) the lock below would release before
        # the statement it exists to guard. For max_pending that is the
        # count-then-insert race, overlapping counts each see room. For
        # unique_for it is the same defect on the identity preflight: two
        # dispatchers both run the preflight before either commits, both see
        # nothing, and both insert (measured: 100 concurrent enqueues
        # produced 6 rows). The standard pattern for a check-then-insert
        # guarantee is to run the unique insert inside a transaction where a
        # lock holds across both the preflight/count and the INSERT. Wrapping
        # makes the lock span the preflight/count and the INSERT; the
        # recursion terminates because the inner call observes the open
        # transaction. Callers that already hold a transaction are
        # untouched: the lock then spans their transaction instead, so the
        # guarantee holds until their commit.
        async with conn.transaction():
            return await _enqueue_on_conn(
                conn,
                sql,
                schema,
                clock,
                args,
                max_pending_lock_timeout_ms=max_pending_lock_timeout_ms,
                unique_for_lock_timeout_ms=unique_for_lock_timeout_ms,
                idempotency_lock_timeout_ms=idempotency_lock_timeout_ms,
                owns_transaction=True,
                mark_wrote=mark_wrote,
            )
    if batch_uuid is not None:
        # The single arm's membership lock, guard parity with the bulk arms:
        # every member INSERT holds the batches-row lock with the status read
        # under FOR UPDATE, in the same transaction as the INSERT. The bulk
        # arms' closures (enqueue_batch's INSERT, enqueue_batch_fast's COPY)
        # do this already; the single arm is the member write the sub-job
        # enqueuer's no-connection fallback and the buffer flush reach, whose
        # client-level get_batch preflights are check-then-act with real
        # await boundaries between the check and each write, so a batch row
        # that goes terminal mid-call (a concurrent threshold abort) is
        # refused here, at the write site, not at the stale preflight. A
        # missing batch row locks nothing (the bulk-import shape writes
        # members before create_batch), an active row just takes the lock,
        # a terminal row raises the bulk arms' typed refusal. Lock order is
        # membership first, then the unique_for / max_pending advisory locks
        # below, the bulk arms' own order, so no cycle can form with them
        # (they take no membership lock; this arm takes no advisory lock
        # before this one).
        await _lock_batch_membership(conn, schema, [batch_uuid])
    if args.unique_for is not None and args.identity_key is not None:
        # Why a lock at all: what follows is a check-then-insert. Under read
        # committed two dispatchers enqueuing the same (actor, identity_key)
        # both run the preflight before either commits, both see nothing, and
        # both insert, two jobs sharing an identity_key running at once,
        # which is precisely what the feature exists to prevent. Measured: a
        # warm pool and 100 concurrent enqueues produced 6 rows.
        #
        # Why not a partial unique index (the jobs_singleton_uniq shape):
        #   1. identity_key is also the serialization/fairness cohort key, and
        #      actors without unique_for legitimately keep many active jobs
        #      under one identity_key, jobs_identity_active_idx covers exactly
        #      these columns and this predicate and is deliberately not unique.
        #      A unique index would reject all of them.
        #   2. unique_for is a window (created_at > clock_timestamp() - $n).
        #      An index predicate must be immutable, so it cannot express the
        #      window and would keep rejecting long after it elapsed.
        #   3. unique_states is per-actor configurable; one index predicate
        #      cannot vary by actor.
        # A lock, unlike an index, serializes exactly the callers that race
        # and leaves the window and state-set semantics to the preflight.
        # An index predicate cannot express a window or adapt per actor, so
        # queues that dedup by permanent index cannot offer windowed dedup;
        # they dedup forever instead.
        #
        # Transaction-scoped, not session-scoped: it releases on COMMIT with
        # no unlock call to leak on an error path, and it is safe under
        # PgBouncer transaction pooling. hashtextextended(name, 0) follows the
        # convention already used for the prune and archive-expiry locks; a
        # collision between two different identity keys costs a little
        # needless serialization and never correctness.
        #
        # Why a bounded wait (the two-tier acquire in
        # _acquire_unique_for_lock, same machinery as max_pending below):
        # an unbounded blocking acquire queues same-key racers with
        # unbounded tail latency: N racers serialized means the last
        # waited ~N holder critical sections, and a black-holed holder (a
        # session the server has not yet reaped) pins every same-key
        # enqueue until TCP keepalives clear it. The correct outcome of
        # waiting is usually the dedup return just below (the winner's
        # row), and a holder's critical section is one preflight SELECT +
        # one INSERT, so a bounded budget still delivers that outcome for
        # any realistic burst, the contended tier queues server-side and
        # drains at holder-release rate, so the bound only bites on a
        # pathological holder; there the caller gets the typed
        # UniqueForLockTimeoutError with retry-yields-dedup guidance
        # instead of an unbounded block (see that error for why it is
        # deliberately not backpressure-flavored). Lock order is fixed
        # (this first, max_pending second) so no lock cycle can form.
        await _acquire_unique_for_lock(
            conn,
            f"taskq:unique_for:{schema}:{args.actor}:{args.identity_key}",
            timeout_ms=unique_for_lock_timeout_ms,
            actor=args.actor,
            identity_key=str(args.identity_key),
        )
        existing_rec = await conn.fetchrow(
            sql.enqueue_unique_for_preflight,
            args.actor,
            args.identity_key,
            list(args.unique_states),
            args.unique_for,
        )
        if existing_rec is not None:
            row = _job_row_from_record(existing_rec)
            # Same shared helper as the idempotency seam. A window that
            # matches a terminal state can hand a weeks-old row back as a
            # successful enqueue, for ``succeeded`` that is the intended
            # outcome (the work already happened), but the set is
            # caller-configurable (@actor(unique_states=...)) and a
            # failure state folded in strands the new work, which is the
            # case the helper warns on. The full field set
            # (idempotency_scope included) and the terminal-status
            # escalation both come with the helper; the per-site truth is
            # the dedup_reason alone.
            _log_enqueue_dedup(row, dedup_reason="unique_for")
            return row

    singleton_enqueue = args.metadata.get("singleton") is True
    if singleton_enqueue:
        preflight_rec = await conn.fetchrow(sql.singleton_preflight, args.actor)
        if preflight_rec is not None:
            blocking_id: UUID = preflight_rec["id"]
            schedule_to_close: datetime | None = preflight_rec["schedule_to_close"]
            retry_after = None
            if schedule_to_close is not None:
                # Why: advisory hint only, this mixes domains by design (a
                # server-read schedule_to_close minus a Python now) to steer
                # the caller's retry timing; it is never a stored predicate.
                now_utc = clock.now()
                remaining = schedule_to_close - now_utc
                if remaining.total_seconds() > 0:
                    retry_after = remaining
            logger.info(
                "singleton-collision",
                actor=args.actor,
                blocking_job_id=str(blocking_id),
                detection_path="preflight_check",
            )
            raise SingletonCollisionError(
                actor=args.actor,
                blocking_job_id=blocking_id,
                retry_after=retry_after,
            )

    if args.max_pending is not None:
        # Serialize the count-then-insert below per actor: under read
        # committed two concurrent enqueues both count before either
        # commits, both see room, and both insert, overshooting a cap the
        # operator set as backpressure. Same transaction-scoped advisory
        # mechanism as unique_for above (safe under PgBouncer transaction
        # pooling; releases on COMMIT with no unlock to leak), taken in a
        # fixed order here (unique_for first, this second) so no lock cycle
        # can form. A hash collision between actors costs needless
        # serialization, never correctness.
        #
        # Why a bounded wait (see _acquire_max_pending_lock for the
        # two-tier choice): every racer on this lock holds it across its
        # own count + INSERT round trips, so an unbounded blocking acquire
        # makes N concurrent producers serialize with the last one
        # waiting ~N transactions, tail latency linear in the burst
        # size, unbounded. Now the wait is capped at
        # *max_pending_lock_timeout_ms* (5 s default) and an exhausted
        # racer gets the same typed backpressure treatment as a cap
        # rejection, while the contended tier still queues server-side
        # (draining at holder-release rate, not at a client poll cadence)
        # so realistic bursts are admitted rather than shed. The cap
        # stays exact either way: once acquired, the lock is held across
        # the count and the INSERT exactly as before.
        await _acquire_max_pending_lock(
            conn,
            f"taskq:max_pending:{schema}:{args.actor}",
            timeout_ms=max_pending_lock_timeout_ms,
            actor=args.actor,
        )
        count_rec = await conn.fetchval(
            sql.enqueue_max_pending_count,
            args.actor,
        )
        current_count: int = int(count_rec)
        if current_count >= args.max_pending:
            logger.warning(
                "max-pending-exceeded",
                actor=args.actor,
                current_count=current_count,
                max_pending=args.max_pending,
            )
            record_backpressure_error(args.actor, kind="max_pending")
            raise MaxPendingExceededError(
                actor=args.actor,
                current_count=current_count,
                max_pending=args.max_pending,
            )

    is_new = False
    # None means immediate, the server stamps scheduled_at (COALESCE) and
    # decides status in the same statement; there is no Python pre-decision.
    scheduled_at_param: datetime | None = args.scheduled_at

    try:
        # Why the savepoint runs for every caller-owned transaction, and
        # why the singleton INSERT and the bounded idempotency arm join it:
        # a savepoint-isolated arm is for INSERTs whose documented failure
        # mode is a typed catch-and-continue refusal. The placement fence's
        # QueueRetiringError (a caller falls back to another queue inside
        # the same transaction, the documented recovery), the singleton's
        # SingletonCollisionError on jobs_singleton_uniq, and (below) the
        # idempotency token's IdempotencyKeyLockTimeoutError on a bounded
        # speculative-lock wait are all that shape: the raw error is a
        # statement error either way (a violation aborts the surrounding
        # transaction) and the typed conversion does not undo that, so the
        # refusal would leave the caller's transaction dead on this
        # detection path but alive on the preflight paths. The savepoint
        # rollback restores the scope before the conversion raises. A
        # scope this call owns needs none: a refusal there aborts the
        # scope outright, which is the same observable outcome.
        idempotency_bounded_wait = (
            args.idempotency_key is not None and idempotency_lock_timeout_ms > 0
        )
        # The savepoint and the read-then-restore exist for a caller-owned
        # transaction, which must survive a refusal and keep its own
        # lock_timeout. On a scope this call owns a refusal aborts the
        # scope outright and the transaction-local bound ends with it, so
        # neither is paid; the one scope an owned path still opens is a
        # real short transaction on a bare connection, so that the bounded
        # arm's SET LOCAL spans its INSERT.
        restore_lock_timeout = idempotency_bounded_wait and not owns_transaction
        if owns_transaction:
            scope_needed = idempotency_bounded_wait and not conn.is_in_transaction()
        else:
            # A caller-owned transaction: always savepoint-scoped, so the
            # retiring-refusal translation (and every other typed
            # catch-and-continue refusal this INSERT can raise, the
            # singleton collision included) leaves the caller's outer
            # transaction usable for its fallback path.
            scope_needed = True
        async with _optional_savepoint(conn, enabled=scope_needed):
            # Bound upfront (not only in the branch) so the restore below
            # is provably bound on every path it runs.
            prior_lock_timeout: str | None = None
            if restore_lock_timeout:
                prior_lock_timeout = await conn.fetchval(_LOCK_TIMEOUT_READ_SQL)
            if idempotency_bounded_wait:
                # Bounded speculative-token wait, the red contract of
                # tests/test_rt_locks_actor_tx_enqueue_serialization.py:
                # the ON CONFLICT (idempotency_scope, idempotency_key) DO
                # NOTHING arbiter blocks on another transaction's
                # uncommitted same-pair row (Postgres must wait for its
                # uniqueness verdict), and on a transactional consumer
                # the holder is the actor's own open transaction ,
                # unbounded by default (default_start_to_close=None) ,
                # so the bare INSERT serialized every other producer of
                # that pair for the actor's whole runtime. The GUC
                # discipline is taskq._advisory's, not the limiter's set
                # local: this transaction's caller (the actor) keeps
                # using it after the INSERT, so the prior lock_timeout is
                # read, set for exactly this savepoint's span, and
                # restored BEFORE the savepoint's RELEASE, SET LOCAL
                # persists through release, so skipping the restore
                # would leak the wait bound onto every later statement
                # of the caller's transaction (and clobber a
                # caller-set bound). On the timeout paths no restore is
                # needed: the savepoint ROLLBACK below undoes the set.
                # No client-side backstop: the pool conns carry
                # command_timeout, which owns the network-black-hole
                # regime; the GUC owns the lock-wait regime.
                await conn.execute(_LOCK_TIMEOUT_SET_SQL, f"{round(idempotency_lock_timeout_ms)}ms")
            insert_params = (
                args.id,
                args.actor,
                args.queue,
                args.identity_key,
                args.fairness_key,
                payload_jsonb_param(args),
                args.payload_schema_ver,
                args.priority,
                args.max_attempts,
                args.retry_kind,
                args.schedule_to_close_interval,
                args.start_to_close,
                args.heartbeat_timeout,
                scheduled_at_param,
                args.idempotency_scope,
                args.idempotency_key,
                args.trace_id,
                args.span_id,
                metadata_jsonb_param(args),
                args.result_ttl,
                list(args.tags),
                args.schedule_to_close,
                args.retry_base.total_seconds(),
                args.retry_cap.total_seconds(),
                args.retry_backoff,
                args.retry_jitter,
                args.queue_override,
                args.parent_id,
            )

            insert_sql = (
                sql.enqueue_do_select if sql.uses_on_conflict_do_select(conn) else sql.enqueue
            )
            rec = await conn.fetchrow(insert_sql, *insert_params)
            if mark_wrote is not None:
                # The INSERT is acknowledged: on the autocommit paths it is
                # committed (a re-run would duplicate the row); on
                # the savepoint/transaction arms it is at least past the
                # point where a retry is provably safe. Marked before the
                # restore / savepoint release / follow-up SELECT below,
                # because any of those can be the statement that hits a
                # parked dead connection and raise InternalClientError.
                mark_wrote()
            if restore_lock_timeout:
                # Restore before the savepoint's release, see above. The
                # None arm is unreachable (the read ran under the same
                # flag); str() tolerates it for the type checker anyway.
                await conn.execute(_LOCK_TIMEOUT_SET_SQL, str(prior_lock_timeout))
    except LockNotAvailableError as exc:
        # The speculative-token wait outlived its budget: the dedup
        # answer could not be determined in time. The savepoint above has
        # already rolled back (restoring the caller's transaction to a
        # usable state and undoing the GUC), nothing was inserted, and
        # the typed refusal carries the retry-yields-dedup guidance ,
        # UniqueForLockTimeoutError's treatment for its identical
        # situation. Counted on ``taskq.backpressure.errors`` under its
        # own bounded kind (``idempotency_lock_timeout``), beside the
        # warning log: same asymmetry fix as the unique_for arm, and the
        # kind label keeps one pair's contention off the capacity kinds.
        logger.warning(
            "idempotency-lock-timeout",
            actor=args.actor,
            idempotency_key=str(args.idempotency_key),
            idempotency_scope=args.idempotency_scope,
            lock_timeout_ms=idempotency_lock_timeout_ms,
        )
        record_backpressure_error(args.actor, kind="idempotency_lock_timeout")
        raise IdempotencyKeyLockTimeoutError(
            actor=args.actor,
            idempotency_key=str(args.idempotency_key),
            timeout_ms=idempotency_lock_timeout_ms,
            idempotency_scope=args.idempotency_scope,
        ) from exc
    except UniqueViolationError as exc:
        if exc.constraint_name == _SINGLETON_CONSTRAINT_NAME:
            logger.info(
                "singleton-collision",
                actor=args.actor,
                blocking_job_id=None,
                detection_path="unique_violation_catch",
            )
            raise SingletonCollisionError(
                actor=args.actor,
                blocking_job_id=None,
                retry_after=None,
            ) from exc
        if exc.constraint_name == _LEGACY_IDEMPOTENCY_KEY_CONSTRAINT_NAME:
            # Rolling-deploy overlap window: the old single-column index
            # still exists alongside the new composite one (see
            # 01.00.03_01_pre_idempotency_scope.sql). Raised either by a
            # genuine cross-scope reuse or by a same-pair race against a
            # concurrent old-shape INSERT -- see
            # _LegacyIdempotencyKeyConflictError for how the pool-owning
            # wrapper distinguishes the two. Surfaced explicitly rather
            # than silently resolved against another scope's row; see
            # ScopedIdempotencyMigrationPendingError's docstring for why.
            logger.info(
                "scoped-idempotency-legacy-index-conflict",
                actor=args.actor,
                idempotency_key=args.idempotency_key,
                idempotency_scope=args.idempotency_scope,
            )
            raise _LegacyIdempotencyKeyConflictError(
                actor=args.actor,
                idempotency_key=str(args.idempotency_key),
                idempotency_scope=args.idempotency_scope,
                original=exc,
            ) from exc
        raise
    except CheckViolationError as exc:
        if exc.constraint_name == QueueRetiringError.constraint_name:
            _raise_queue_retiring_error(exc, [args])
        raise
    if rec is not None:
        # The row the statement returned says which arm served it (see
        # _row_existed), so the version never reaches this decision.
        is_new = not _row_existed(rec)
    else:
        rec = await conn.fetchrow(
            sql.enqueue_select_by_key,
            args.idempotency_scope,
            args.idempotency_key,
        )
        if rec is None:
            # The pop race: the arbiter's DO NOTHING named a holder that
            # was gone by the time this statement took its own snapshot
            # under read committed. The holder was the archive/prune's
            # DELETE committing between the INSERT and this SELECT (the
            # documented dedup horizon ends at the prune: an archived
            # pair is free again). The re-registration must win, and it
            # has not run yet, so the enqueue retries once: the pair is
            # empty now, the retried INSERT writes a new row. One retry
            # is the convergent bound: the freed pair can only be won
            # once more (by this retry or a racer the follow-up SELECT
            # then resolves), and a row the retry writes is pending,
            # never terminal, so it cannot re-enter the prune window
            # inside this call. The guard stops the recursion: a second
            # miss is a shape this argument cannot explain, the same
            # loud RuntimeError as before. (A server with
            # ``ON CONFLICT DO SELECT`` never takes this arm: the statement
            # returns the stored row itself, so the read-back race it
            # describes does not exist there.)
            if args.idempotency_key is not None and not _pop_retry:
                return await _enqueue_on_conn(
                    conn,
                    sql,
                    schema,
                    clock,
                    args,
                    max_pending_lock_timeout_ms=max_pending_lock_timeout_ms,
                    unique_for_lock_timeout_ms=unique_for_lock_timeout_ms,
                    idempotency_lock_timeout_ms=idempotency_lock_timeout_ms,
                    owns_transaction=owns_transaction,
                    mark_wrote=mark_wrote,
                    _pop_retry=True,
                )
            raise RuntimeError(
                "enqueue ON CONFLICT fired but follow-up SELECT "
                f"found no row for idempotency_scope={args.idempotency_scope!r} "
                f"idempotency_key={args.idempotency_key!r}"
            )

    row = _job_row_from_record(rec)
    if not is_new:
        _refuse_cross_actor_idempotency_hit(args, existing_actor=row.actor, existing_job_id=row.id)

    # No app-side pg_notify: the jobs INSERT trigger (tr_notify_job_insert)
    # is the sole wake source for every insert path, gated on the row
    # landing as 'pending', which the INSERT decides server-side, so a
    # future-dated row wakes nobody. An app-side statement was the same
    # (channel, payload) pair the trigger emits: coalesced with it inside
    # a transaction, a second delivery to every listener outside one.
    if is_new:
        # Debug, not info: JobsClient.enqueue already logs the successful
        # enqueue at debug (client/_jobs.py), and this line renders the
        # full structlog chain plus a stream write on the event loop for
        # every single insert. At enqueue rates that is a permanent
        # per-row tax paid on the same loop that runs the producer and
        # consumers, and the client-side line already carries the audit
        # fields an operator needs.
        logger.debug(
            "enqueue",
            kind="enqueue",
            job_id=str(row.id),
            actor=row.actor,
            queue=row.queue,
            idempotency_key=row.idempotency_key,
        )
    else:
        _log_enqueue_dedup(row, dedup_reason="idempotency_key")

    return row


async def _enqueue_with_conn(
    conn: ConnLike,
    sql: SqlTemplates,
    schema: str,
    clock: Clock,
    args: EnqueueArgs,
    *,
    max_pending_lock_timeout_ms: float = DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS,
    unique_for_lock_timeout_ms: float = DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
    idempotency_lock_timeout_ms: float = DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS,
) -> JobRow:
    try:
        return await _enqueue_on_conn(
            conn,
            sql,
            schema,
            clock,
            args,
            max_pending_lock_timeout_ms=max_pending_lock_timeout_ms,
            unique_for_lock_timeout_ms=unique_for_lock_timeout_ms,
            idempotency_lock_timeout_ms=idempotency_lock_timeout_ms,
        )
    except _LegacyIdempotencyKeyConflictError as exc:
        # Caller owns the transaction scope -- a retry needs a fresh one,
        # which this wrapper cannot open on the caller's connection.
        logger.warning(
            "scoped-idempotency-migration-pending",
            actor=exc.actor,
            idempotency_key=exc.idempotency_key,
            idempotency_scope=exc.idempotency_scope,
        )
        raise exc.to_public() from exc.original or exc


async def _read_back_landed_enqueue(
    guard: _RetryGuard,
    sql: SqlTemplates,
    args: EnqueueArgs,
) -> JobRow:
    """Return the row a zombie enqueue already committed, by its own id.

    Runs only from ``_enqueue``'s fresh-connection retry arm, after the
    re-run's INSERT violated ``jobs_pkey``: the retry exists because the
    first attempt died before its acknowledgement, so the collision is
    the first attempt's row, carrying the args' own id. The read-back is
    the same follow-up the (scope, key) arbiter's dedup arm runs, by the
    id instead of the key: with a key the arbiter dedupes the re-run
    before the id can collide (the committed row satisfies both), without
    a key the id is the only identity there is, and the same contract
    applies -- the retry returns the same job id, never an error for work
    that succeeded, never a fresh row.

    A row that resolves to another actor is refused exactly as an
    idempotency hit is (:func:`_refuse_cross_actor_idempotency_hit`): the
    id collision cannot hand back another actor's job as a success.
    A missing row is impossible (the violation is the existence proof),
    a caller bug or a dropped table if real, so it fails loudly.
    """
    async with guard.checkout() as conn:
        rec = await conn.fetchrow(sql.get_job, args.id)
    if rec is None:
        raise RuntimeError(
            "enqueue re-run violated jobs_pkey but no row exists for id="
            f"{args.id} - the collision is not this enqueue's zombie"
        )
    row = _job_row_from_record(rec)
    _refuse_cross_actor_idempotency_hit(args, existing_actor=row.actor, existing_job_id=row.id)
    _log_enqueue_dedup(row, dedup_reason="zombie_ack_lost")
    logger.warning(
        "enqueue-zombie-ack-lost",
        kind="enqueue_zombie_ack_lost",
        job_id=str(row.id),
        actor=row.actor,
        idempotency_key=str(args.idempotency_key) if args.idempotency_key is not None else None,
        idempotency_scope=args.idempotency_scope,
    )
    return row


async def _enqueue(
    pool: CheckoutPool,
    sql: SqlTemplates,
    schema: str,
    clock: Clock,
    args: EnqueueArgs,
    *,
    max_pending_lock_timeout_ms: float = DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS,
    unique_for_lock_timeout_ms: float = DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
    idempotency_lock_timeout_ms: float = DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS,
    acquire_timeout: float | None = None,
) -> JobRow:
    if acquire_timeout is not None:
        validate_acquire_timeout(acquire_timeout)
    # No transaction of its own: the plain arm is one atomic INSERT, and
    # _enqueue_on_conn opens a scope exactly where one is needed, the
    # capped / single-flight preflights, the singleton savepoint, the
    # bounded idempotency wait, so a wrapper here only added begin and
    # COMMIT round trips to every enqueue.
    # The zombie marker: an attempt of this call already died unacknowledged
    # (the wrapper's retry family). Only then can a jobs_pkey collision in a
    # later arm be this call's own zombie (the first INSERT committed, its
    # ack lost); without a prior death the same collision is a caller reusing
    # an id across calls, which keeps its documented raise.
    zombie_possible = {"armed": False}

    async def _attempt(guard: _RetryGuard, bundle: SqlTemplates) -> JobRow:
        # Retry-safety under the wrapper: the guard's flag is marked inside
        # _enqueue_on_conn at the INSERT's acknowledgement, so a retry only
        # runs when no write was acknowledged (the poisoned-connection
        # first-statement case); a parked-connection failure after the
        # INSERT propagates instead of re-running the enqueue.
        async def _arm() -> JobRow:
            async with guard.checkout() as conn:
                return await _enqueue_on_conn(
                    conn,
                    bundle,
                    schema,
                    clock,
                    args,
                    max_pending_lock_timeout_ms=max_pending_lock_timeout_ms,
                    unique_for_lock_timeout_ms=unique_for_lock_timeout_ms,
                    idempotency_lock_timeout_ms=idempotency_lock_timeout_ms,
                    mark_wrote=guard.mark_wrote,
                )

        try:
            return await _arm()
        except _LegacyIdempotencyKeyConflictError as exc:
            public = exc.to_public()
        except UniqueViolationError as exc:
            if exc.constraint_name != _JOBS_PK_CONSTRAINT_NAME or not zombie_possible["armed"]:
                raise
            return await _read_back_landed_enqueue(guard, bundle, args)

        try:
            return await _arm()
        except _LegacyIdempotencyKeyConflictError as exc:
            logger.warning(
                "scoped-idempotency-migration-pending",
                actor=public.actor,
                idempotency_key=public.idempotency_key,
                idempotency_scope=public.idempotency_scope,
            )
            raise public from exc.original or exc
        except UniqueViolationError as exc:
            if exc.constraint_name != _JOBS_PK_CONSTRAINT_NAME or not zombie_possible["armed"]:
                raise
                # a prior attempt of this call died unacknowledged and the re-run
            # now collides on the row that attempt already landed. The id is
            # the enqueue's identity (client-generated, carried in the args),
            # so a re-run colliding on it is the proof the first landed: read
            # the row back by that id and return it -- the same job id, the
            # same contract the (scope, key) arbiter's follow-up SELECT gives a
            # same-pair retry. Letting the violation surface instead hands the
            # caller an error for work that succeeded and invites a fresh-id
            # re-enqueue: the duplicate-job route
            # _with_fresh_connection_retry's docstring names.
            return await _read_back_landed_enqueue(guard, sql, args)

    async def _zombie_watching_attempt(guard: _RetryGuard) -> JobRow:
        try:
            return await _attempt(guard, sql)
        except InternalClientError:
            # The wrapper's retry family: if this call's write is the one
            # that committed unacknowledged, the wrapper's re-run may
            # collide with its own row -- the zombie this module now
            # recovers (see the pk-violation arms above).
            zombie_possible["armed"] = True
            raise

    return await _with_fresh_connection_retry(
        pool,
        _zombie_watching_attempt,
        operation="enqueue",
        acquire_timeout=acquire_timeout,
    )


def _membership_batch_ids(args_list: list[EnqueueArgs]) -> list[UUID]:
    """Distinct batch ids whose membership this enqueue writes.

    ``metadata.batch_id`` is the library-injected membership stamp (the
    client surface's ``build_batch_args`` / streaming stamping, callers
    must not set it themselves); a member INSERT is a batch-membership
    write even though it touches only the jobs table, which is exactly
    why the completion race needs the explicit lock below. A junk value
    raises here, at the enqueue boundary, rather than surviving to
    explode the terminal hook's own ``UUID(str(...))`` parse
    (batch.py's apply_batch_terminal_outcome) after the row is already
    committed.
    """
    ids: dict[str, UUID] = {}
    for args in args_list:
        raw = args.metadata.get("batch_id")
        if raw is None:
            continue
        ids[str(raw)] = UUID(str(raw))
    return list(ids.values())


async def _lock_batch_membership(conn: ConnLike, schema: str, batch_ids: list[UUID]) -> None:
    """Hold the batches-row membership lock for *batch_ids* on *conn*.

    The lock is the append side of the complete-vs-append race: a member
    append transaction holds the batches row FOR UPDATE from before its
    member INSERTs until its commit, and ``complete_batch``'s membership
    CTE takes the same row FOR UPDATE SKIP LOCKED, the conflict is the only
    thing that can make a READ COMMITTED completion guard aware of an
    uncommitted member INSERT it cannot see, so the completer delays (see
    ``_COMPLETE_BATCH_SQL``'s comment in _batch_sql.py). Rows that do not
    exist yet (a streaming atomic batch inserts its members before
    create_batch, and the bulk-import paths never create one) lock
    nothing, a batch that does not exist cannot be completed, so there is
    no race to close.

    The same locked read refuses a TERMINAL batch row: a member append
    against a row whose status is ``'complete'`` or ``'aborted'`` raises
    :class:`~taskq.exceptions.BatchIdExistsError`, the same typed refusal
    the create_batch arms give a batch_id collision. Without it the
    chunked arms (an explicit ``batch_id`` is forwarded verbatim) would
    silently commit pending members under a terminal row, where every
    counter write guards ``status = 'active'`` so the batch's failure
    policy is dead, wait_for_batch readers that saw the terminal status
    have moved on, and the stale-batch sweep (active rows only) can never
    reconcile, the deterministic twin of the uncommitted-append race the
    lock above closes. An ACTIVE row keeps appending (resumption), only
    a terminal one refuses. The status rides the FOR UPDATE the lock
    already takes, so the check adds no lock or round trip.

    Blocking (no SKIP LOCKED) is deliberate on this side: appenders serialize
    per batch, each hold bounded by its own short chunk transaction, and
    the deadlock detector covers the one exotic inversion (an appender
    waiting on a member's idempotency arbiter while that member's hook
    waits on this lock) by cancelling one side. The statement is
    function-local rather than a module-level constant because the
    bounded-writes audit's own scope rule keeps keyed,
    bounded-by-construction SQL at its call site: the predicate names an
    any-array of this chunk's own batch ids, so the row count cannot grow
    with the jobs backlog.
    """
    require_schema(schema)
    lock_sql = f'SELECT id, status FROM "{schema}".batches WHERE id = ANY($1::uuid[]) FOR UPDATE'
    locked = await conn.fetch(lock_sql, batch_ids)
    terminal = [r["id"] for r in locked if r["status"] != "active"]
    if terminal:
        from taskq.exceptions import BatchIdExistsError

        raise BatchIdExistsError(terminal[0], reason="terminal")


async def _enqueue_batch(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    schema: str,
    args_list: list[EnqueueArgs],
    *,
    connection: "ConnLike | None" = None,
    enforce_max_pending: bool = True,
    refuse_whole_batch_on_cap: bool = False,
    index_base: int = 0,
) -> list[JobRow]:
    """Insert a batch, partitioning cap admission per actor.

    ``refuse_whole_batch_on_cap`` keeps the legacy all-or-nothing refusal
    for the :func:`enqueue_batch_atomic` chunk arm (its single shared
    transaction must stay atomic, a partial admission would betray the
    atomic contract); every other caller gets the partition: over-cap
    actors' items are refused as a group, all other actors' items are
    inserted, and :class:`BatchMaxPendingExceededError` raises at the
    transaction boundary, after the admitted items commit when this
    call owns the transaction, immediately after the insert on a
    caller-owned open transaction (that transaction's commit/rollback
    decides their durability).

    ``index_base`` is the position of ``args_list[0]`` in the CALLER's
    coordinate space. The default ``0`` is every existing caller (the
    whole list IS the call); the atomic chunk arm passes the consumed
    prefix so a chunk's per-item annotations (the jsonb NUL guard below)
    name STREAM-GLOBAL indices, a chunk-local index from inside the
    backend is unfixable at the client layer, which cannot know the
    backend's chunk base. The cap partition's ``refused_indices`` stay
    per-call deliberately: the only ``index_base != 0`` caller also sets
    ``refuse_whole_batch_on_cap`` and surfaces the index-free
    :class:`MaxPendingExceededError`, so there is no partition to shift.
    """
    if not args_list:
        raise ValueError("args_list must not be empty")

    ids: list[UUID] = []
    actors: list[str] = []
    queues: list[str] = []
    identity_keys: list[str | None] = []
    fairness_keys: list[str | None] = []
    payloads: list[str] = []
    payload_schema_vers: list[int] = []
    priorities: list[int] = []
    max_attempts_list: list[int] = []
    retry_kinds: list[str] = []
    stc_intervals: list[timedelta | None] = []
    stc_raws: list[datetime | None] = []
    start_to_closes: list[object] = []
    heartbeat_timeouts: list[object] = []
    scheduled_ats: list[datetime | None] = []
    metadatas: list[str] = []
    idempotency_keys: list[str | None] = []
    idempotency_scopes: list[str] = []
    trace_ids: list[str | None] = []
    span_ids: list[str | None] = []
    result_ttls: list[timedelta | None] = []
    tag_jsons: list[str] = []
    retry_bases: list[float] = []
    retry_caps: list[float] = []
    retry_backoffs: list[str] = []
    retry_jitters: list[float] = []
    queue_overrides: list[str | None] = []
    parent_ids: list[UUID | None] = []

    # Why annotate per item during the build: this loop serializes every
    # item before any SQL runs, so the first NUL-bearing item aborts the
    # whole batch with nothing written. item_jsonb_param /
    # item_tags_jsonb_param attach the per-item annotation (index, actor,
    # field) at that raise, the same sanitized, index-annotated contract the
    # shared ``validate_actor_payload(..., item_index=...)`` boundary gives
    # pydantic failures, instead of the bare
    # ValueError(NUL_JSONB_ERROR) that named nothing. Admission semantics
    # ride the partition below: a defective item rejects the whole call
    # (all-or-nothing, caller-space index) before the cap check or INSERT
    # ever runs. The index is index_base + the loop position so a chunk
    # of a larger stream annotates at the stream-global position; the
    # annotation (message and PayloadValidationError.item_index) is the
    # one coordinate the caller can act on, and the caller cannot
    # reconstruct the chunk base from outside the backend.
    for idx, args in enumerate(args_list):
        ids.append(args.id)
        actors.append(args.actor)
        queues.append(args.queue)
        identity_keys.append(str(args.identity_key) if args.identity_key is not None else None)
        fairness_keys.append(args.fairness_key)
        payloads.append(
            item_jsonb_param(args.payload, idx=index_base + idx, field="payload", actor=args.actor)
        )
        payload_schema_vers.append(args.payload_schema_ver)
        priorities.append(args.priority)
        max_attempts_list.append(args.max_attempts)
        retry_kinds.append(args.retry_kind)
        # schedule_to_close and result_expires_at are resolved server-side
        # (COALESCE(clock_timestamp() + stc_interval, stc_raw) and
        # clock_timestamp() + result_ttl in enqueue_batch), never in Python.
        stc_intervals.append(args.schedule_to_close_interval)
        stc_raws.append(args.schedule_to_close)
        start_to_closes.append(args.start_to_close)
        heartbeat_timeouts.append(args.heartbeat_timeout)
        # None means immediate, the server stamps/decides (COALESCE in
        # enqueue_batch); there is no Python pre-decision.
        scheduled_ats.append(args.scheduled_at)
        metadatas.append(
            item_jsonb_param(
                args.metadata, idx=index_base + idx, field="metadata", actor=args.actor
            )
        )
        idempotency_keys.append(
            str(args.idempotency_key) if args.idempotency_key is not None else None
        )
        idempotency_scopes.append(args.idempotency_scope)
        trace_ids.append(args.trace_id)
        span_ids.append(args.span_id)
        # result_expires_at is resolved server-side (clock_timestamp() +
        # result_ttl in enqueue_batch), never in Python.
        result_ttls.append(args.result_ttl)
        # tag_jsons transits the wire as $21::jsonb[] (see enqueue_batch's
        # comment on jagged-array handling), each element is parsed by
        # Postgres' jsonb_in before jsonb_array_elements_text unpacks it
        # into the text[] `tags` column, so a NUL here hits the same
        # jsonb_in rejection as any other jsonb write; the item-annotated
        # dumps_jsonb_str wrapper guards it before the value ever reaches
        # Postgres.
        tag_jsons.append(item_tags_jsonb_param(args.tags, idx=index_base + idx, actor=args.actor))
        retry_bases.append(args.retry_base.total_seconds())
        retry_caps.append(args.retry_cap.total_seconds())
        retry_backoffs.append(args.retry_backoff)
        retry_jitters.append(args.retry_jitter)
        queue_overrides.append(args.queue_override)
        parent_ids.append(args.parent_id)

    async def _insert_on_conn(
        conn: ConnLike,
        *,
        owns_transaction: bool,
        bundle: SqlTemplates,
    ) -> tuple[list[JobRow], list[MaxPendingExceededError], dict[str, list[int]]]:
        # owns_transaction: the transaction on *conn* (if any) is this
        # call's own and ends with it, a refusal may abort it outright.
        # False on a caller-supplied connection, whose transaction (or
        # autocommit state) outlives the call.
        #
        # Never raises the partition refusal itself: the caller raises at
        # the transaction boundary so the admitted items commit first
        # (raising inside would roll them back and re-create the
        # all-or-nothing behavior the partition exists to remove).
        # The membership lock runs first, before the cap preflight and
        # the INSERT, so the whole arbitrate-then-insert span is covered
        # by one hold of the batches-row lock (see
        # _lock_batch_membership). Every caller of this closure runs
        # inside a transaction that also owns the INSERT: the caller's
        # own, the wrapper below, or the pool path's, a bare autocommit
        # connection only reaches here when the chunk carries no batch
        # membership, in which case there is no lock to hold.
        membership_ids = _membership_batch_ids(args_list)
        if membership_ids:
            await _lock_batch_membership(conn, schema, membership_ids)
        refusals: list[MaxPendingExceededError] = []
        refused_indices: dict[str, list[int]] = {}
        refused_names: set[str] = set()
        admitted_args = args_list
        if enforce_max_pending:
            refusals = await _batch_cap_refusals(conn, sql, args_list)
            if refusals:
                if refuse_whole_batch_on_cap:
                    # The atomic chunk arm: one shared transaction owns
                    # every chunk, so partial admission would betray its
                    # all-or-nothing contract. Refuse the whole call at
                    # admission time, nothing is inserted here, and the
                    # atomic wrapper's rollback discards earlier chunks
                    # too. refusals[0] preserves the legacy raise (the
                    # first violating actor in group order).
                    raise refusals[0]
                # Partition: an over-cap actor's items are refused as a
                # whole group, never partially filled up to the cap (the
                # single path refuses a capped enqueue outright; a
                # partial fill would admit an arbitrary prefix of the
                # caller's items that the caller never chose).
                refused_indices = {
                    r.actor: [i for i, a in enumerate(args_list) if a.actor == r.actor]
                    for r in refusals
                }
                refused_names = {r.actor for r in refusals}
                admitted_args = [a for a in args_list if a.actor not in refused_names]
        if not admitted_args:
            # Every item refused: nothing reaches the INSERT. The typed
            # error still raises at the boundary, so caller-visible state
            # is exactly "nothing admitted".
            return [], refusals, refused_indices

        # Why filter the pre-built arrays instead of re-serializing the
        # admitted subset: the annotated build loop above already
        # serialized every item before any SQL (a NUL-bearing item rejects
        # the whole call with nothing written and the pool never touched ,
        # the pinned NUL -> cap -> insert order), so the partition selects
        # positions from those arrays rather than paying a second
        # serialization pass over the admitted subset. Happy path (no
        # refusals): the filter is skipped entirely and the arrays alias
        # through unchanged, the partition costs the common case nothing.
        # Order matches sql.enqueue_batch's binding order exactly (scopes
        # before keys, stc_raws last, the retry-curve scalars appended
        # after it).
        insert_cols: list[list[Any]] = [
            ids,
            actors,
            queues,
            identity_keys,
            fairness_keys,
            payloads,
            payload_schema_vers,
            priorities,
            max_attempts_list,
            retry_kinds,
            stc_intervals,
            start_to_closes,
            heartbeat_timeouts,
            scheduled_ats,
            metadatas,
            idempotency_scopes,
            idempotency_keys,
            trace_ids,
            span_ids,
            result_ttls,
            tag_jsons,
            stc_raws,
            retry_bases,
            retry_caps,
            retry_backoffs,
            retry_jitters,
            # Trailing pair, matching enqueue_batch's $27::text[] (durable
            # override) and $28::uuid[] (the fan-out ledger stamp).
            queue_overrides,
            parent_ids,
        ]
        if refusals:
            keep = [i for i, a in enumerate(args_list) if a.actor not in refused_names]
            insert_cols = [[col[i] for i in keep] for col in insert_cols]

        # The get-or-create statement, resolved once because the assembly's
        # pop-race recovery below re-issues it. The PG 19 DO SELECT render
        # answers a conflict with the stored row inside the same statement, so
        # the read-back below and its one-retry recovery are PG 18 (DO NOTHING)
        # concerns only.
        do_select = bundle.uses_on_conflict_do_select(conn)
        batch_sql = bundle.enqueue_batch_do_select if do_select else bundle.enqueue_batch

        async def _assemble(returning_recs: list[Any]) -> list[JobRow]:
            """Resolve the batch's rows from the INSERT's RETURNING set and the
            existing rows its idempotency hits resolved to. Runs inside the
            savepoint scope so a cross-actor refusal rolls the INSERT back with
            it, nothing from the batch is admitted, as for a singleton
            collision.

            On PostgreSQL 18 (``ON CONFLICT DO NOTHING``), performs at most one
            bounded re-insert of positions left unanswered after the read-back,
            preserving holders resolved in pass 1 across the retry.
            """
            # The INSERT returns the full rows (RETURNING *), so the new
            # rows need no re-read by id. asyncpg's uuid codec already
            # returns stdlib uuid.UUID, so the ids key directly.
            #
            # The partition reads the statement's own ``existed`` verdict (see
            # _row_existed). A PG 19 conflict therefore arrives WITH its stored
            # row and needs no second statement, and an in-batch duplicate is
            # just the second occurrence reporting the row the first wrote. The
            # PG 18 render returns no conflict rows at all, so the read-back
            # below fills that gap. Both dicts persist across the single
            # pop-race retry so holders already resolved in pass 1 are never
            # dropped or re-read.
            fresh_by_id: dict[UUID, Any] = {}
            existing_by_idem: dict[tuple[str, str], Any] = {}
            retried_positions: frozenset[int] = frozenset()
            pending_recs = returning_recs

            while True:
                for rec in pending_recs:
                    if _row_existed(rec):
                        pair = (rec["idempotency_scope"], str(rec["idempotency_key"]))
                        existing_by_idem[pair] = rec
                    else:
                        fresh_by_id[rec["id"]] = rec
                resolved = _resolve_batch_members(admitted_args, fresh_by_id, existing_by_idem)

                # The pairs the RETURNING set left unanswered: every keyed member
                # still without a row, asked of the table in one statement.
                unanswered_pairs = {
                    (args.idempotency_scope, str(args.idempotency_key))
                    for args, member in zip(admitted_args, resolved, strict=True)
                    if member is None and args.idempotency_key is not None
                }
                if unanswered_pairs:
                    readback = list(unanswered_pairs)
                    recs = await conn.fetch(
                        sql.enqueue_batch_fetch_existing,
                        [scope for scope, _ in readback],
                        [key for _, key in readback],
                    )
                    for rec in recs:
                        pair = (rec["idempotency_scope"], str(rec["idempotency_key"]))
                        existing_by_idem[pair] = rec
                    resolved = _resolve_batch_members(admitted_args, fresh_by_id, existing_by_idem)

                # The PG 18 read-back pop race: the holder an idempotency member
                # collided with was deleted (the prune's archive move, or an
                # operator's delete) and committed between our INSERT and the
                # read-back, so the pair is free again and the read-back found
                # nothing for it. The dedup horizon ends at the prune, so the
                # member must win the pair rather than fail: re-insert exactly
                # the unresolved positions from the columns already admitted
                # and fold the new RETURNING rows into the existing resolution
                # maps without re-inserting or re-reading answered members. One
                # retry is the convergent bound: the freed pair can be won once
                # more (by this retry, or by a racer the retry read-back
                # resolves), and the row the retry writes is pending or
                # scheduled, never terminal, so it cannot re-enter the prune
                # window in this call.
                if retried_positions or do_select:
                    break
                retry_positions = [
                    position
                    for position, (args, member) in enumerate(
                        zip(admitted_args, resolved, strict=True)
                    )
                    if member is None and args.idempotency_key is not None
                ]
                if not retry_positions:
                    break
                retried_positions = frozenset(retry_positions)
                pending_recs = await conn.fetch(
                    batch_sql,
                    *[[col[position] for position in retry_positions] for col in insert_cols],
                )

            # The per-call dedup warning budget: the loop below is the
            # only site this closure logs dedup hits, and exactly one of the
            # caller arms' assemblies runs to completion per call (a legacy
            # retry re-raises at the INSERT before reaching here), so a budget
            # scoped to the assembly is the call's budget. Reset in the
            # finally so no leak escapes the closure into the caller's
            # context; the summary rides the same finally so the failure path
            # (a RuntimeError mid-assembly) still reports suppressed hits.
            dedup_budget = _DedupWarnBudget()
            dedup_budget_token = _dedup_warn_budget.set(dedup_budget)
            try:
                result: list[JobRow] = []
                for position, (args, member) in enumerate(
                    zip(admitted_args, resolved, strict=True)
                ):
                    if member is not None:
                        row = _job_row_from_record(member.rec)
                        if not member.is_fresh:
                            _refuse_cross_actor_idempotency_hit(
                                args, existing_actor=row.actor, existing_job_id=row.id
                            )
                            _log_enqueue_dedup(row, dedup_reason="idempotency_key")
                        result.append(row)
                    elif position in retried_positions:
                        raise RuntimeError(
                            "enqueue_batch: the idempotency holder for "
                            f"args.id={args.id!r} "
                            f"(idempotency_scope={args.idempotency_scope!r}, "
                            f"idempotency_key={args.idempotency_key!r}) stayed "
                            "unresolved after one re-insert; the batch is withdrawn"
                        )
                    else:
                        raise RuntimeError(
                            f"enqueue_batch: no row found for args.id={args.id!r} "
                            f"after INSERT; this is a bug"
                        )
            finally:
                _dedup_warn_budget.reset(dedup_budget_token)
                _log_enqueue_dedup_warn_summary(dedup_budget, dedup_reason="idempotency_key")
            return result

        try:
            # Why a savepoint around the INSERT when the batch carries
            # singleton items: a jobs_singleton_uniq violation is a
            # statement error that poisons the surrounding transaction,
            # and the typed conversion below attributes the colliding
            # actor with a post-abort SELECT that must run inside the
            # caller's scope, the savepoint's rollback restores that
            # scope before the lookup (the same discipline the
            # single-enqueue path's savepoint-isolated singleton arm and
            # the COPY path's keyed-batch wrapper follow). The happy path
            # pays one savepoint/release pair per wrapped batch; batches
            # without singleton items cannot violate the partial index
            # (its predicate is metadata @> '{"singleton": true}'), so a
            # batch that also carries no idempotency keys and runs on no
            # caller-owned transaction skips the wrapper (the keyed-batch
            # paragraph below names the other wrapped shapes).
            #
            # A keyed batch on a transaction this call does not own joins
            # the scope for the cross-actor idempotency refusal
            # (_refuse_cross_actor_idempotency_hit, raised from the
            # assembly below): the INSERT has succeeded by then, so only
            # a scope of our own can withdraw the admitted rows, a
            # savepoint inside the caller's transaction, a real
            # transaction on a bare caller connection. In a transaction
            # this call owns the refusal's propagation rolls everything
            # back already, so the pool path pays nothing extra.
            singleton_batch = any(args.metadata.get("singleton") is True for args in admitted_args)
            keyed_batch = any(args.idempotency_key is not None for args in admitted_args)
            async with _optional_savepoint(
                conn,
                enabled=singleton_batch
                or (not owns_transaction and (keyed_batch or conn.is_in_transaction())),
            ):
                returning_recs = await conn.fetch(batch_sql, *insert_cols)
                result = await _assemble(returning_recs)
        except UniqueViolationError as exc:
            if exc.constraint_name == _LEGACY_IDEMPOTENCY_KEY_CONSTRAINT_NAME:
                # Rolling-deploy overlap window (see
                # _enqueue_on_conn's matching except-branch and
                # _LegacyIdempotencyKeyConflictError). Unlike the
                # single-enqueue path, this INSERT is one statement
                # covering the whole admitted batch: a single cross-scope
                # collision against the legacy index aborts the entire
                # batch, not just the offending item -- Postgres gives us
                # no cheaper way to identify which item(s) caused it
                # without re-inserting one row at a time, which isn't
                # warranted for a purely transitional migration-window
                # condition.
                logger.info(
                    "scoped-idempotency-legacy-index-conflict-batch",
                    batch_size=len(admitted_args),
                )
                raise _LegacyIdempotencyKeyConflictError(detail=str(exc), original=exc) from exc
            if exc.constraint_name == _SINGLETON_CONSTRAINT_NAME:
                # Same typed refusal the single-enqueue path's Layer-2
                # catch raises (blocking_job_id/retry_after stay None:
                # this is a violation catch, not a preflight, no
                # blocking row was fetched on the way in). The actor is
                # resolved exactly from the batch's own contents plus the
                # post-abort lookup, never parsed from the driver's
                # detail text. The savepoint above has already rolled the
                # INSERT back, so the whole-call atomicity is unchanged:
                # nothing from the batch is admitted, and a caller-owned
                # transaction survives the refusal usable.
                actor = await _attribute_singleton_collision(conn, sql, admitted_args, exc.detail)
                logger.info(
                    "singleton-collision",
                    actor=actor,
                    blocking_job_id=None,
                    detection_path="unique_violation_catch",
                    batch_size=len(admitted_args),
                )
                raise SingletonCollisionError(
                    actor=actor,
                    blocking_job_id=None,
                    retry_after=None,
                ) from exc
            raise
        except CheckViolationError as exc:
            if exc.constraint_name == QueueRetiringError.constraint_name:
                _raise_queue_retiring_error(exc, admitted_args)
            raise

        return result, refusals, refused_indices

    if (
        connection is not None
        and not connection.is_in_transaction()
        and (
            (enforce_max_pending and batch_cap_groups(args_list))
            # A membership chunk on a bare caller connection needs the
            # wrapper's transaction for the same reason the cap preflight
            # does: the batches-row lock is only a hold against the
            # completion guard if it lives until the INSERT's commit, a
            # lock taken and released in autocommit before the INSERT
            # closes nothing.
            or _membership_batch_ids(args_list)
        )
    ):
        # Same race as capped singles: the admission count and the INSERT
        # must share one transaction or a concurrent writer slips between
        # them. Pool-acquired connections already wrap below; a
        # caller-supplied connection without an open transaction gets the
        # same treatment here (pool-path parity). The inner call returns
        # its refusals instead of raising, the wrapper commits the
        # admitted items, and the typed error raises only after that
        # commit, raising inside would roll the admitted items back and
        # re-create the all-or-nothing refusal the partition removed.
        # Uncapped batches skip the cap half; membership-only chunks wrap
        # for the lock above.
        async with connection.transaction():
            rows, refusals, refused_indices = await _insert_on_conn(
                connection, owns_transaction=True, bundle=sql
            )
        if refusals:
            raise BatchMaxPendingExceededError(
                refusals=refusals,
                refused_indices=refused_indices,
                admitted_count=len(rows),
                admitted_rows=tuple(rows),
            )
        return rows

    if connection is not None:
        try:
            rows, refusals, refused_indices = await _insert_on_conn(
                connection, owns_transaction=False, bundle=sql
            )
        except _LegacyIdempotencyKeyConflictError as exc:
            # Caller owns the transaction scope -- a retry needs a fresh
            # one, which this wrapper cannot open on the caller's connection.
            logger.warning("scoped-idempotency-migration-pending-batch")
            raise exc.to_public() from exc.original or exc
        # Why raise without committing: the caller owns this open
        # transaction; whether the admitted items persist is that
        # transaction's commit/rollback decision (documented on
        # BatchMaxPendingExceededError).
        if refusals:
            raise BatchMaxPendingExceededError(
                refusals=refusals,
                refused_indices=refused_indices,
                admitted_count=len(rows),
                admitted_rows=tuple(rows),
            )
        return rows

    async def _attempt_pool(
        guard: _RetryGuard,
        conn: ConnLike,
    ) -> tuple[list[JobRow], list[MaxPendingExceededError], dict[str, list[int]]]:
        async with conn.transaction():
            rows_out, refusals_out, refused_out = await _insert_on_conn(
                conn, owns_transaction=True, bundle=sql
            )
        guard.mark_wrote()
        return rows_out, refusals_out, refused_out

    async def _attempt_pool_with_legacy_retry(
        guard: _RetryGuard,
    ) -> tuple[list[JobRow], list[MaxPendingExceededError], dict[str, list[int]]]:
        async def _attempt() -> tuple[
            list[JobRow], list[MaxPendingExceededError], dict[str, list[int]]
        ]:
            async with guard.checkout() as conn:
                return await _attempt_pool(guard, conn)

        try:
            return await _attempt()
        except _LegacyIdempotencyKeyConflictError as exc:
            public = exc.to_public()
            try:
                return await _attempt()
            except _LegacyIdempotencyKeyConflictError as exc:
                logger.warning("scoped-idempotency-migration-pending-batch")
                raise public from exc.original or exc

    rows, refusals, refused_indices = await _with_fresh_connection_retry(
        pool, _attempt_pool_with_legacy_retry, operation="enqueue_batch"
    )
    # The pool transaction has committed: raise the partition refusal
    # only after the admitted items are durable. A blind whole-batch
    # retry from here would duplicate them, the typed error carries the
    # refused indices precisely so callers retry only those.
    if refusals:
        raise BatchMaxPendingExceededError(
            refusals=refusals,
            refused_indices=refused_indices,
            admitted_count=len(rows),
            admitted_rows=tuple(rows),
        )
    return rows


async def _enqueue_batch_fast(
    pool: "asyncpg.Pool",
    sql: SqlTemplates,
    schema: str,
    args_list: list[EnqueueArgs],
    *,
    connection: "ConnLike | None" = None,
    enforce_max_pending: bool = True,
    index_base: int = 0,
) -> int:
    """COPY a batch, partitioning cap admission per actor (see
     :func:`_enqueue_batch`). Idempotency violations remain all-or-nothing
    , COPY has no ON CONFLICT arbiter, so a duplicate key aborts the
     entire statement; only cap admission partitions.

     ``index_base`` is the caller-coordinate shift for the per-item NUL
     annotations (see :func:`_enqueue_batch`); every current caller passes
     the whole list, so the default ``0`` is the live behavior, the
     parameter exists so a future chunked COPY caller gets stream-global
     indices by construction instead of re-growing the local-index defect.

     A COPY whose cached table introspection predates a migration (a copied
     column's type changed between batches) is retried once after
     ``Connection.reload_schema_state()``; see
     :func:`_recovering_from_stale_copy_schema`.
    """
    if not args_list:
        raise ValueError("args_list must not be empty")

    ids: list[UUID] = []
    scheduled_ats: list[datetime | None] = []
    stc_intervals: list[timedelta | None] = []
    stc_raws: list[datetime | None] = []
    result_ttls: list[timedelta | None] = []

    # COPY can only write literal values, so it writes the
    # domain-insensitive columns (sql.copy_enqueue_columns) and the fixup
    # UPDATE below stamps status/scheduled_at/schedule_to_close/
    # result_expires_at from the server clock inside the same transaction ,
    # never from this process's Python clock. Every row lands as
    # COPY_ENQUEUE_STATUS so the INSERT trigger stays silent; the fixup
    # wakes each distinct queue that received a runnable row, once, and
    # nobody when it made no row runnable.
    # Same per-item annotation as _enqueue_batch's build loop (including
    # the index_base shift): the COPY record tuples are serialized here,
    # before any statement is issued, so a NUL-bearing item rejects the
    # whole batch (nothing written) with the item index, actor, and field
    # named. Tags bind as text[] (no jsonb hop on this path) and stay
    # guarded by the EnqueueArgs construction chokepoint alone.
    records: list[tuple[object, ...]] = []
    for idx, args in enumerate(args_list):
        ids.append(args.id)
        scheduled_ats.append(args.scheduled_at)
        stc_intervals.append(args.schedule_to_close_interval)
        stc_raws.append(args.schedule_to_close)
        result_ttls.append(args.result_ttl)

        records.append(
            (
                args.id,
                args.actor,
                args.queue,
                str(args.identity_key) if args.identity_key is not None else None,
                args.fairness_key,
                item_jsonb_param(
                    args.payload, idx=index_base + idx, field="payload", actor=args.actor
                ),
                args.payload_schema_ver,
                COPY_ENQUEUE_STATUS,
                args.priority,
                0,
                args.max_attempts,
                args.retry_kind,
                args.start_to_close,
                args.heartbeat_timeout,
                None,
                None,
                None,
                None,
                None,
                None,
                0,
                None,
                None,
                None,
                "{}",
                0,
                None,
                None,
                args.idempotency_scope,
                str(args.idempotency_key) if args.idempotency_key is not None else None,
                args.trace_id,
                args.span_id,
                item_jsonb_param(
                    args.metadata, idx=index_base + idx, field="metadata", actor=args.actor
                ),
                list(args.tags),
                args.retry_base.total_seconds(),
                args.retry_cap.total_seconds(),
                args.retry_backoff,
                args.retry_jitter,
                # Producer placement: an enqueue is the placement the row's
                # own queue label records, so dispatch routes it by that
                # label rather than by the actor's stored assignment (the
                # routing contract in taskq/backend/_dispatch_sql.py).
                False,
                # Vanilla COPY has no run incarnation; the nullable mirror stays NULL.
                None,
                # The durable routing target, immediately before the
                # fan-out ledger in COPY_ENQUEUE_COLUMNS.
                args.queue_override,
                # The fan-out ledger, COPY_ENQUEUE_COLUMNS' trailing
                # member (COPY_FROM_COLUMNS carries parent_id last and the
                # enqueue omit-list does not drop it).
                args.parent_id,
            )
        )

    async def _copy_on_conn(
        conn: ConnLike,
        *,
        owns_transaction: bool,
    ) -> tuple[int, list[MaxPendingExceededError], dict[str, list[int]]]:
        # owns_transaction: the transaction on *conn* (if any) is this
        # call's own and ends with it, a refusal may abort it outright.
        # False on a caller-supplied connection, whose transaction (or
        # autocommit state) outlives the call - the same contract
        # _insert_on_conn carries, so the savepoint below can scope the
        # retiring refusal for exactly the caller-owned transactions.
        # Never raises the partition refusal itself: the caller raises at
        # the transaction boundary so the admitted rows commit first
        # (see _enqueue_batch's _insert_on_conn for the full rationale).
        # Membership lock first, same rationale and same transaction
        # ownership as _insert_on_conn: the COPY + fixup span must sit
        # under one hold of the batches-row lock for the completion guard
        # to see this append as in-flight.
        membership_ids = _membership_batch_ids(args_list)
        if membership_ids:
            await _lock_batch_membership(conn, schema, membership_ids)
        refusals: list[MaxPendingExceededError] = []
        refused_indices: dict[str, list[int]] = {}
        refused_names: set[str] = set()
        admitted_args = args_list
        if enforce_max_pending:
            refusals = await _batch_cap_refusals(conn, sql, args_list)
            if refusals:
                refused_indices = {
                    r.actor: [i for i, a in enumerate(args_list) if a.actor == r.actor]
                    for r in refusals
                }
                refused_names = {r.actor for r in refusals}
                admitted_args = [a for a in args_list if a.actor not in refused_names]
        if not admitted_args:
            # Every item refused: no COPY, no fixup, no notify. The typed
            # error raises at the boundary; nothing was written.
            return 0, refusals, refused_indices

        # Why filter the pre-built records/arrays instead of re-serializing
        # the admitted subset: same rationale as _enqueue_batch's
        # insert_cols, the annotated build above already serialized every
        # item before any SQL (the pinned NUL -> cap -> COPY order), so
        # the partition selects positions from what is already built; the
        # happy path aliases through with zero extra work.
        copy_records = records
        fixup_cols: list[list[Any]] = [
            ids,
            scheduled_ats,
            stc_intervals,
            stc_raws,
            result_ttls,
        ]
        if refusals:
            keep = [i for i, a in enumerate(args_list) if a.actor not in refused_names]
            copy_records = [records[i] for i in keep]
            fixup_cols = [[col[i] for i in keep] for col in fixup_cols]

        try:
            # Why a savepoint around the COPY when the batch carries
            # idempotency keys, singleton items, or a caller-owned open
            # transaction: a unique violation is a statement error that
            # poisons the surrounding transaction, and the exact
            # attribution below resolves the conflicting row with a
            # targeted SELECT that must run inside the caller's scope, the
            # savepoint's rollback restores that scope before the lookup
            # (the same discipline the single-enqueue path's
            # savepoint-isolated arms follow). The placement fence's
            # QueueRetiringError is the same shape: a caller that catches
            # it inside its own transaction must find that transaction
            # usable for its fallback queue, so a caller-owned transaction
            # always opens the scope. The happy path pays one
            # savepoint/release pair per batch, never per row; a batch
            # with no idempotency keys cannot violate the partial
            # composite index (its predicate is idempotency_key is not
            # NULL) and one with no singleton items cannot violate
            # jobs_singleton_uniq (its predicate is metadata @>
            # '{"singleton": true}'). A keyed or singleton batch wraps
            # even on a scope this call owns, so the post-abort
            # attribution always finds a usable scope; a batch carrying
            # neither shape wraps only when the caller owns an open
            # transaction, and aborting that scope is not this call's to
            # do.
            keyed_batch = any(args.idempotency_key is not None for args in admitted_args)
            singleton_batch = any(args.metadata.get("singleton") is True for args in admitted_args)
            async with _optional_savepoint(
                conn,
                enabled=keyed_batch
                or singleton_batch
                or (not owns_transaction and conn.is_in_transaction()),
            ):
                try:
                    result = await conn.copy_records_to_table(
                        "jobs",
                        records=copy_records,
                        columns=sql.copy_enqueue_columns,
                        schema_name=schema,
                    )
                except ProtocolViolationError as exc:
                    # Mark only the COPY failure. The recovery wrapper outside
                    # the transaction can then unwind and re-drive the whole
                    # attempt without mistaking a later fixup error for a
                    # stale descriptor.
                    raise _StaleCopySchemaError(exc) from exc
        except UniqueViolationError as exc:
            if exc.constraint_name == _LEGACY_IDEMPOTENCY_KEY_CONSTRAINT_NAME:
                # Rolling-deploy overlap window (see _enqueue_on_conn's
                # matching except-branch and
                # ScopedIdempotencyMigrationPendingError's docstring): an
                # item's bare idempotency_key already exists under a
                # different scope. Translated here too -- not just in the
                # single/batch paths -- so every enqueue API surfaces the
                # same typed, catchable error during the window instead of
                # a raw driver error. Unlike those paths there is no
                # retry: COPY has no ON CONFLICT arbiter, so a same-pair
                # race cannot dedupe on a second attempt -- the retried
                # COPY would violate again (composite or legacy
                # index, raw). Any unique violation aborts the whole COPY
                # before a single row is written, so nothing persists from
                # this attempt either way.
                logger.info(
                    "scoped-idempotency-legacy-index-conflict-batch-fast",
                    batch_size=len(admitted_args),
                )
                raise ScopedIdempotencyMigrationPendingError(detail=str(exc)) from exc
            if exc.constraint_name == _COMPOSITE_IDEMPOTENCY_KEY_CONSTRAINT_NAME:
                # Why classify while keeping the abort: COPY cannot
                # dedupe, so a same-pair duplicate (in-batch or raced
                # against a stored row) has no recovery on this path --
                # the all-or-nothing abort is the documented bulk-import
                # semantics and stays. But the raw
                # asyncpg.UniqueViolationError forced callers to
                # string-match a driver exception to tell "my batch had
                # a duplicate key" apart from every other unique
                # violation (pkey, singleton). The non-fast paths never
                # raise for this condition -- their ON CONFLICT arbiter
                # dedupes and returns the existing row -- so there was
                # no typed error to reuse; DuplicateIdempotencyKeyError
                # is this path's own, a typed domain error for a
                # dedup-constraint violation. The offending pair is
                # resolved exactly from the batch's own contents plus a
                # post-abort lookup of the stored pairs
                # (_attribute_copy_duplicate), never parsed from the
                # violation's detail text, which renders values raw and
                # unquoted and is ambiguous under positional reading (a
                # comma-bearing scope) or unusable outright (a localized
                # or truncated message). During the 01.00.03 rolling
                # window a same-pair duplicate may instead be reported
                # against the legacy index, which the branch above
                # already converts -- that carve-out is pre-existing
                # documented behavior for this path, unchanged here.
                duplicate = await _attribute_copy_duplicate(conn, sql, admitted_args, exc.detail)
                # A pair the resolution cannot see a holder for (a
                # concurrent commit-and-delete racer) stays unclassified
                # and reports the typed duplicate.
                mismatch = (
                    duplicate_pair_actor_mismatch(
                        admitted_args, duplicate.pair, duplicate.stored_actor
                    )
                    if duplicate.pair is not None
                    else None
                )
                if mismatch is not None:
                    _raise_batch_fast_actor_mismatch(
                        mismatch,
                        idempotency_scope=duplicate.scope,
                        idempotency_key=duplicate.key,
                        existing_job_id=duplicate.stored_job_id,
                        batch_size=len(args_list),
                        cause=exc,
                    )
                logger.info(
                    "batch-fast-duplicate-idempotency-key",
                    batch_size=len(args_list),
                    idempotency_key=duplicate.key,
                    idempotency_scope=duplicate.scope,
                )
                raise DuplicateIdempotencyKeyError(
                    idempotency_key=duplicate.key,
                    idempotency_scope=duplicate.scope,
                    detail=exc.detail,
                ) from exc
            if exc.constraint_name == _SINGLETON_CONSTRAINT_NAME:
                # Same typed refusal the single-enqueue path's Layer-2
                # catch raises (blocking_job_id/retry_after stay None:
                # a violation catch, not a preflight), classified like the
                # composite-key branch above so no caller has to
                # string-match a raw driver error. COPY has no on
                # CONFLICT arbiter, so the all-or-nothing abort is
                # unchanged, the savepoint above rolled the COPY back
                # before this conversion raised.
                actor = await _attribute_singleton_collision(conn, sql, admitted_args, exc.detail)
                logger.info(
                    "singleton-collision",
                    actor=actor,
                    blocking_job_id=None,
                    detection_path="unique_violation_catch",
                    batch_size=len(admitted_args),
                )
                raise SingletonCollisionError(
                    actor=actor,
                    blocking_job_id=None,
                    retry_after=None,
                ) from exc
            raise
        except CheckViolationError as exc:
            if exc.constraint_name == QueueRetiringError.constraint_name:
                _raise_queue_retiring_error(exc, admitted_args)
            raise
        count = int(result.split()[-1])
        await conn.execute(
            sql.enqueue_batch_fast_fixup,
            *fixup_cols,
            wake_channel(schema),
        )
        return count, refusals, refused_indices

    def _raise_refusals(
        refusals: list[MaxPendingExceededError],
        refused_indices: dict[str, list[int]],
        admitted_count: int,
    ) -> None:
        raise BatchMaxPendingExceededError(
            refusals=refusals,
            refused_indices=refused_indices,
            admitted_count=admitted_count,
        )

    async def _copy_in_owned_transaction(
        conn: ConnLike,
    ) -> tuple[int, list[MaxPendingExceededError], dict[str, list[int]]]:
        # One attempt's transaction, owned by this call: a failed COPY rolls
        # it back before the stale-schema recovery can retry.
        async with conn.transaction():
            return await _copy_on_conn(conn, owns_transaction=True)

    if (
        connection is not None
        and not connection.is_in_transaction()
        and (
            (enforce_max_pending and batch_cap_groups(args_list))
            # Same membership rationale as _enqueue_batch's wrapper: the
            # lock must live to the COPY's commit, which on a bare caller
            # connection only a transaction scope can give it.
            or _membership_batch_ids(args_list)
        )
    ):
        # Same race as above: the pre-COPY count and the COPY must share
        # one transaction on a caller-supplied bare connection. The inner
        # call returns its refusals instead of raising, the wrapper
        # commits the admitted rows, and the typed error raises only
        # after that commit (pool-path parity).
        count, refusals, refused_indices = await _recovering_from_stale_copy_schema(
            connection, lambda: _copy_in_owned_transaction(connection)
        )
        if refusals:
            _raise_refusals(refusals, refused_indices, count)
        return count

    if connection is not None:
        count, refusals, refused_indices = await _recovering_from_stale_copy_schema(
            connection, lambda: _copy_on_conn(connection, owns_transaction=False)
        )
        if refusals:
            # Caller owns this open transaction; its commit/rollback
            # decides the admitted rows' durability (see the typed
            # error's docstring).
            _raise_refusals(refusals, refused_indices, count)
        return count

    async def _attempt_pool(
        guard: _RetryGuard,
    ) -> tuple[int, list[MaxPendingExceededError], dict[str, list[int]]]:
        # Retry-safety under the wrapper: marked only after the COPY
        # transaction's COMMIT is acknowledged: a mid-transaction failure
        # rolled the whole COPY back, so the retry re-runs it atomically;
        # past the COMMIT the flag refuses the retry.
        async with guard.checkout() as conn:
            count_out, refusals_out, refused_out = await _recovering_from_stale_copy_schema(
                conn, lambda: _copy_in_owned_transaction(conn)
            )
        guard.mark_wrote()
        return count_out, refusals_out, refused_out

    count, refusals, refused_indices = await _with_fresh_connection_retry(
        pool, _attempt_pool, operation="enqueue_batch_fast"
    )
    # Pool transaction committed: the partition refusal raises only after
    # the admitted rows are durable.
    if refusals:
        _raise_refusals(refusals, refused_indices, count)
    return count

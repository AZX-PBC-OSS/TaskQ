"""PostgresBackend, production backend backed by Postgres.

Schema identifier is baked into pre-rendered SQL strings at backend
construction time.  All user-supplied values use asyncpg ``$N``
positional parameter binding, no f-string interpolation of user data.

Decode helpers (:mod:`taskq.backend._records`), maintenance sweeps
(:mod:`taskq.backend._sweeps`), cron schedule CRUD
(:mod:`taskq.backend._schedules`), terminal writes
(:mod:`taskq.backend._terminal`), enqueue
(:mod:`taskq.backend._enqueue`), reads (:mod:`taskq.backend._reads`),
bulk cancel (:mod:`taskq.backend._cancel_bulk`), filter SQL builder
(:mod:`taskq.backend._filter_sql`), and dispatch
(:mod:`taskq.backend._dispatch`) live in companion submodules; this
module holds the cohesive core: ``__init__``, heartbeat, cancel
signals, NOTIFY, and schedule CRUD wiring.
"""

import asyncio
import time
from collections.abc import Awaitable, Callable, Collection, Iterable, Sequence
from contextlib import AbstractAsyncContextManager as AsyncContextManager
from dataclasses import replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, ClassVar, Literal, cast
from uuid import UUID

import asyncpg
import structlog

if TYPE_CHECKING:
    from taskq.worker.deps import WorkerDeps

from taskq._json import sanitize_nul_str, sanitize_surrogates
from taskq.backend._batch_sql import (
    BatchSql,
    render_batch_sql,
)
from taskq.backend._batch_sql import (
    abort_batch as _abort_batch,
)
from taskq.backend._batch_sql import (
    complete_batch as _complete_batch,
)
from taskq.backend._batch_sql import (
    count_batch_non_terminal as _count_batch_non_terminal,
)
from taskq.backend._batch_sql import (
    create_batch as _create_batch,
)
from taskq.backend._batch_sql import (
    enqueue_batch_atomic as _enqueue_batch_atomic,
)
from taskq.backend._batch_sql import (
    get_batch as _get_batch,
)
from taskq.backend._batch_sql import (
    increment_batch_failures as _increment_batch_failures,
)
from taskq.backend._batch_sql import (
    list_batches as _list_batches,
)
from taskq.backend._batch_sql import (
    lookup_batch as _lookup_batch,
)
from taskq.backend._batch_sql import (
    prune_old_batches as _prune_old_batches,
)
from taskq.backend._batch_sql import (
    reset_batch_failures as _reset_batch_failures,
)
from taskq.backend._cancel_bulk import _cancel_where, _list_cancel_candidates
from taskq.backend._cancel_notify import (
    NOTIFY_STATEMENT as _CANCEL_NOTIFY_STATEMENT,
)
from taskq.backend._cancel_notify import (
    cancel_notify_channels as _cancel_notify_channels,
)
from taskq.backend._cancel_notify import (
    cancel_notify_payload as _cancel_notify_payload,
)
from taskq.backend._cancel_notify import (
    fire_cancel_notify as _fire_cancel_notify,
)
from taskq.backend._cancel_notify import (
    record_cancel_notify_sent as _record_cancel_notify_sent,
)
from taskq.backend._claim_cursor import ClaimCursor
from taskq.backend._dispatch import (
    QueueStateCache,
    _dispatch_budgeted,
    _paused_queues,
    _resolve_queue_modes,
    _retiring_queues,
)
from taskq.backend._dispatch import (
    _dispatch_batch as _dispatch,
)
from taskq.backend._dispatch import (
    set_queue_paused as _set_queue_paused,
)
from taskq.backend._dispatch import (
    set_queue_retiring as _set_queue_retiring,
)
from taskq.backend._dlq import (
    _discard_dead_letters,
    _prune_closed_dead_letters,
    _redrive_dead_letter,
    _redrive_dead_letters,
)
from taskq.backend._dlq_read import (
    _dead_letter_summary,
    _get_dead_letter,
    _list_dead_letters,
)
from taskq.backend._enqueue import (
    DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS,
    DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS,
    DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS,
    _enqueue,
    _enqueue_batch,
    _enqueue_batch_fast,
    _enqueue_with_conn,
)
from taskq.backend._notify import _SubscriberContext
from taskq.backend._pg_capabilities import (
    FLOOR_CAPABILITIES,
    PgCapabilities,
    probe_pg_capabilities,
    require_supported_pg,
)
from taskq.backend._protocol import (
    BACKEND_PROTOCOL_VERSION,
    EVENT_KIND_DECISION,
    OPERATOR_SNOOZE_REFUSAL_VALUES,
    ActorSnapshot,
    AttemptRow,
    BackendDeps,
    BatchCounts,
    BatchFilter,
    BatchLookup,
    BatchRow,
    BulkCancelResult,
    CancelFlag,
    ConnLike,
    DenialReason,
    EnqueueArgs,
    ErrorInfo,
    EventBatch,
    EventRow,
    JobFilter,
    JobId,
    JobRow,
    LongRunningJobEventsWriter,
    OperatorSnoozeResult,
    QueueSummary,
    ScheduleConvergenceResult,
    ScheduleCreateArgs,
    ScheduleDisabledBy,
    ScheduleRecord,
    ScheduleUpdateArgs,
    SnoozeOutcome,
    WorkerFleetSummary,
    parse_cancel_phase,
    validate_batch_lookup_bounds,
    validate_dead_letter_summary_bounds,
    validate_has_active_descendants_bounds,
    validate_list_workers_bounds,
    validate_operator_snooze_delay,
    validate_queue_summary_bounds,
    validate_schedule_key,
)
from taskq.backend._reads import (
    _check_reclaim_visibility_risk,
    _count_active_jobs,
    _count_pending_children_by_queue,
    _count_pending_jobs,
    _count_pending_jobs_by_queue,
    _get,
    _get_actor_max_pending,
    _get_actor_queues,
    _get_actor_snapshots,
    _get_attempts,
    _get_events,
    _has_active_descendants,
    _latest_event_id,
    _list_jobs,
    _list_workers,
    _poll_job_events,
    _poll_reclaim_events,
    _queue_summary,
)
from taskq.backend._records import jsonb_param, parse_rowcount
from taskq.backend._schedules import (
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ScheduleSql,
)
from taskq.backend._schedules import (
    converge_schedule as _converge_schedule,
)
from taskq.backend._schedules import (
    create_schedule as _create_schedule,
)
from taskq.backend._schedules import (
    delete_schedule as _delete_schedule,
)
from taskq.backend._schedules import (
    delete_schedule_by_name as _delete_schedule_by_name,
)
from taskq.backend._schedules import (
    disable_schedules_for_actors as _disable_schedules_for_actors,
)
from taskq.backend._schedules import (
    get_schedule_by_name as _get_schedule_by_name,
)
from taskq.backend._schedules import (
    list_schedules as _list_schedules,
)
from taskq.backend._schedules import (
    prune_orphan_schedules as _prune_orphan_schedules,
)
from taskq.backend._schedules import (
    recover_auto_disabled_schedules as _recover_auto_disabled_schedules,
)
from taskq.backend._schedules import (
    update_schedule as _update_schedule,
)
from taskq.backend._sql import (
    UPDATE_JOBS_LOCK_SQL_TEMPLATE,
    UPDATE_RESERVATION_LEASES_SQL_TEMPLATE,
)
from taskq.backend._sql_templates import SqlTemplates, render
from taskq.backend._sweeps import (
    _SWEEP_1_SQL,
    _SWEEP_2_SQL,
    _SWEEP_3_SQL,
    _SWEEP_4_SQL,
    _SWEEP_EVENT_TTL_SQL,
    _SWEEP_IDLE_KEYED_BUCKETS_SQL,
    _SWEEP_IDLE_KEYED_SLOTS_SQL,
    _SWEEP_RESULT_TTL_SQL,
    SweepBatchSizer,
    _batch_failure_arms,  # pyright: ignore[reportPrivateUsage]  # Why: the sizer-accounting arms are the shared batch machinery's; restating them here is the drift the cure removes.
    sweep_deadline_exceeded,
    sweep_expired_events,
    sweep_expired_locks,
    sweep_expired_results,
    sweep_idle_keyed_rows,
    sweep_leaked_reservation_slots,
    sweep_scheduled_to_pending,
)
from taskq.backend._terminal import (
    _mark_abandoned,
    _mark_cancelled,
    _mark_failed_or_retry,
    _mark_interrupted,
    _mark_retry_after,
    _mark_snoozed,
    _mark_succeeded,
    _mark_succeeded_on_conn,
    _write_attempt,
    _write_cancel_escalation,
)
from taskq.backend.clock import Clock
from taskq.connections import (
    CheckoutPool,
    _bounded_checkout,  # pyright: ignore[reportPrivateUsage] # Why: the one implementation of the bounded pool checkout (release carries _POOL_RELEASE_RESET_TIMEOUT_SECS and never raises); a local copy would drift from the discipline it documents.
)
from taskq.constants import (
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_CLAIM_LEASE,
    DEFAULT_EVENT_POLL_LIMIT,
    DEFAULT_EVENT_RETENTION_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_BATCH_SIZE,
    DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
    DEFAULT_MAX_RETRY_BACKOFF,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    DEFAULT_RECLAIM_POLL_LIMIT,
    RECLAIM_EVENT_VISIBILITY_DELAY,
    require_schema,
    wake_channel,
)
from taskq.dlq import (
    DeadLetterEntry,
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterSummary,
    DiscardBatchResult,
    RedriveBatchResult,
    RedriveOutcome,
)
from taskq.exceptions import WorkflowCancellationRequiredError, WorkflowRetryRequiredError
from taskq.obs import (
    get_logger,
    log_cancel_phase_change,
    log_state_change,
    record_sweep_batch_size,
    record_sweep_batch_size_configured,
    record_sweep_duration,
)
from taskq.queue_capacity import (
    BudgetedDispatchState,
    QueueCapacityBudgets,
    QueueWakeSignal,
)

__all__ = [
    "BACKEND_PROTOCOL_VERSION",
    "_SWEEP_1_SQL",
    "_SWEEP_2_SQL",
    "_SWEEP_3_SQL",
    "_SWEEP_4_SQL",
    "_SWEEP_EVENT_TTL_SQL",
    "_SWEEP_IDLE_KEYED_BUCKETS_SQL",
    "_SWEEP_IDLE_KEYED_SLOTS_SQL",
    "_SWEEP_RESULT_TTL_SQL",
    "PostgresBackend",
    "PostgresMutationView",
    "PostgresReadBackend",
    "SweepBatchSizer",
]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

_EXPECTED_PROTOCOL_VERSION = 5
if BACKEND_PROTOCOL_VERSION != _EXPECTED_PROTOCOL_VERSION:
    raise RuntimeError(
        f"PostgresBackend was built for protocol v{_EXPECTED_PROTOCOL_VERSION}; "
        f"current BACKEND_PROTOCOL_VERSION is {BACKEND_PROTOCOL_VERSION}. "
        "Update the implementation."
    )

# The event-writer and schedule-drain batch knobs (event_writer_batch_size,
# event_writer_statement_timeout_ms, schedule_drain_statement_timeout_ms,
# event_writer_reduced_batch_divisor, sweep_breaker_failure_threshold,
# sweep_breaker_window_secs) are declared fields on the ``BackendSettings``
# protocol, so every settings object that reaches a PostgresBackend carries
# them, read directly at the use sites below, no per-read fallbacks.


class PostgresReadBackend:
    """The read-only slice of the backend the admin pages read through.

    A pool-only admin mount (including read-only ``taskq ui serve``) supplies
    no ``Backend`` and hands its pages its own bounded pool instead. Concrete
    :class:`PostgresBackend` and ``client=`` admin mounts also read through
    this adapter over the live admin pool so every PostgreSQL read checkout
    stays bounded. The pages need three reads, and they must be the *same*
    reads :class:`PostgresBackend` answers -- the keyset DLQ pagination, the
    filter SQL, and the ``jobs`` -> ``jobs_archive`` fallback -- so this
    adapter calls the shared read seams rather than re-implementing them.

    It implements only those three reads on purpose: the full backend also
    sweeps, dispatches, and writes through pools and a dispatcher this mount
    does not configure, so exposing them would turn an honest ``503`` into a
    runtime ``TypeError`` on the first request that reached one.

    *resolve_pool* answers the pool at every checkout: the admin mount swaps
    its pool on a credential rotation, and an adapter that captured the pool
    it was built with would keep reading from a closed one. *schema* is
    validated here, at construction (startup), rather than on the first page
    view.
    """

    __slots__ = ("_resolve_pool", "_schema_name", "_sql")

    def __init__(self, resolve_pool: Callable[[], CheckoutPool], *, schema: str) -> None:
        require_schema(schema)
        self._resolve_pool = resolve_pool
        self._schema_name = schema
        # The floor bundle: these three statements are plain SELECTs, so the
        # capability-keyed variant (PostgresBackend's ``DO SELECT`` conflict
        # arm) never appears in them and no server probe is needed here.
        self._sql = render(schema)

    async def get(self, job_id: JobId) -> JobRow | None:
        return await _get(self._resolve_pool(), self._sql, job_id)

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        return await _list_dead_letters(
            self._resolve_pool(), self._schema_name, filters, limit=limit, cursor=cursor
        )

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        return await _get_dead_letter(self._resolve_pool(), self._schema_name, dead_letter_id)


_DLQ_BULK_LIMIT_DEFAULT = 100
_DLQ_BULK_BATCH_SIZE_DEFAULT = 100


async def _write_cancel_request(
    pool: CheckoutPool,
    sql: SqlTemplates,
    schema_name: str,
    job_id: JobId,
    reason: str | None,
) -> bool:
    # The reason's shape law (the same one the workflow cancel's audit leaf
    # applies): a lone surrogate — a legal ``str`` no UTF-8 encoder accepts,
    # exactly what ``os.fsdecode`` yields for a non-UTF-8 argv byte — is
    # escaped to its visible form. ``backslashreplace`` is the identity for
    # every encodable string, so no ordinary reason's bytes move; the
    # alternative is the text bind refusing the whole cancel, i.e. an
    # operator's safety verb aborted by an unencodable reason. NUL gets
    # the same visible-escape treatment: PostgreSQL rejects it in text.
    reason = sanitize_nul_str(sanitize_surrogates(reason)) if reason is not None else None
    _prev_status: str | None = None
    _cancel_phase: int | None = None
    _locked_by_worker: UUID | None = None

    async with _bounded_checkout(pool, "write_cancel_request") as conn:
        async with conn.transaction():
            # ONE statement decides: the UPDATE's row lock and EPQ
            # re-check choose the arm from the locked row, so a consumer
            # re-queue cannot slip between the pending/scheduled arm and
            # the running arm and escape both (the two-statement form's
            # vanished-request race; see cancel_request's template
            # comment). Both arms' events are written by the same
            # statement, so the report and the state can never disagree.
            rec = await conn.fetchrow(sql.cancel_request, job_id, reason)
            if rec is None:
                return False
            if rec["applied_status"] is None:
                # The statement decided not to write. A non-terminal
                # workflow row is a refusal with an owner, not a no-op:
                # the operator aimed a generic verb at a row the workflow
                # engine settles against its ledger. Raise inside the
                # transaction so it rolls back cleanly (nothing was
                # written either way). Terminal and already-cancelling
                # vanilla rows keep the historical False.
                if rec["is_workflow_excluded"] and rec["prev_status"] in (
                    "pending",
                    "scheduled",
                    "running",
                ):
                    raise WorkflowCancellationRequiredError(
                        job_id=job_id,
                        step_key=rec["step_key"],
                        flow_id=rec["flow_ref"],
                    )
                return False
            prev_status: str = rec["applied_status"]
            if prev_status in ("pending", "scheduled"):
                _prev_status = prev_status
            else:
                _cancel_phase = 1
                _locked_by_worker = rec["locked_by_worker"]

    if _prev_status is not None:
        log_state_change(
            logger,
            from_state=_prev_status,
            to_state="cancelled",
            job_id=str(job_id),
        )
    elif _cancel_phase is not None:
        log_cancel_phase_change(
            logger,
            from_phase=0,
            to_phase=_cancel_phase,
            job_id=str(job_id),
        )
        if _locked_by_worker is not None:
            payload = _cancel_notify_payload(job_id, _locked_by_worker)
            cancel_channels = _cancel_notify_channels(schema_name, _locked_by_worker)
            fleet_ch, worker_ch = cancel_channels
            try:
                async with _bounded_checkout(pool, "write_cancel_request_notify") as notify_conn:
                    await _fire_cancel_notify(
                        notify_conn,
                        "SELECT pg_notify($1, $2), pg_notify($3, $4)",
                        fleet_ch,
                        payload,
                        worker_ch,
                        payload,
                    )
                _record_cancel_notify_sent(schema_name, len(cancel_channels))
            except Exception:
                # The cancel flag is already committed, the transaction
                # block above has exited by the time the NOTIFY fires ,
                # so a NOTIFY failure must not surface to the caller as
                # a failed cancel: the request is recorded. Same
                # swallow-and-warn as cancel_where below; the heartbeat
                # poll remains authoritative for signal delivery.
                logger.warning(
                    "cancel-request-notify-failed",
                    job_id=str(job_id),
                    exc_info=True,
                )
    return True


async def _retry_job(
    pool: CheckoutPool,
    sql: SqlTemplates,
    schema_name: str,
    job_id: JobId,
) -> bool:
    async with _bounded_checkout(pool, "retry_job") as conn:
        async with conn.transaction():
            rec = await conn.fetchrow(sql.retry_job, job_id)
            if rec is None:
                # The guarded UPDATE matched nothing. A row the workflow
                # ownership partition reserves is a refusal with an owner,
                # not the historical indistinguishable ``False``: classify
                # it on the same connection and transaction the empty write
                # used (the happy path stays a single statement).
                refusal = await conn.fetchrow(sql.retry_refusal_diagnostic, job_id)
                if refusal is not None and refusal["is_workflow_excluded"]:
                    raise WorkflowRetryRequiredError(
                        job_id=job_id,
                        step_key=refusal["step_key"],
                        flow_id=refusal["flow_ref"],
                    )
                return False
            await conn.execute(
                sql.wake_notify,
                wake_channel(schema_name),
            )
    # The statement's reopened CTE (see retry_job in
    # _sql_templates.py) reconciles a terminal batch row back to
    # 'active' when the retried job is one of its members -- an
    # operator who watched a batch complete and then saw it go active
    # again needs the admin retry that caused it named in the log,
    # not a mystery status flip.
    if rec["reopened_batch"]:
        logger.info(
            "retry_job_reopened_batch",
            kind="batch",
            job_id=str(job_id),
            batch_id=str(UUID(str(rec["batch_id"]))),
        )
    return True


async def _snooze_job_with_conn(
    conn: ConnLike,
    sql: SqlTemplates,
    job_id: JobId,
    *,
    delay_seconds: int,
    operator_subject: str,
    operator_reason: str | None,
) -> OperatorSnoozeResult:
    """Run the operator-snooze statement on *conn*; the caller owns the transaction.

    One statement answers everything: an empty result means no live row carries
    the id, a ``refusal`` means the row was inspected and was not deferrable,
    and a ``new_scheduled_at`` means the deferral and its ``admin_snooze``
    event were written together. A clear verdict with no written instant is the
    ``stale_state`` catch-all (a statement-level guard refused what the
    Python-side validation had already cleared).
    """
    validate_operator_snooze_delay(delay_seconds)
    # The same shape law the single-job cancel applies to its reason: a lone
    # surrogate (what os.fsdecode yields for a non-UTF-8 argv byte) and a NUL
    # are stored in their visible escaped form. jsonb rejects both, and a
    # free-text operator field must never abort the write that carried it.
    reason = (
        sanitize_nul_str(sanitize_surrogates(operator_reason))
        if operator_reason is not None
        else None
    )
    rec = await conn.fetchrow(sql.snooze_job, job_id, operator_subject, delay_seconds, reason)
    if rec is None:
        return OperatorSnoozeResult(refusal="not_found")
    new_scheduled_at: datetime | None = rec["new_scheduled_at"]
    if new_scheduled_at is not None:
        return OperatorSnoozeResult(scheduled_at=new_scheduled_at)
    current_scheduled_at: datetime | None = rec["current_scheduled_at"]
    refusal: str | None = rec["refusal"]
    if refusal is None:
        return OperatorSnoozeResult(refusal="stale_state")
    if refusal not in OPERATOR_SNOOZE_REFUSAL_VALUES:
        # The statement's CASE is the only producer of this label, so an
        # unknown one is a defect in that CASE, not a caller error: fail
        # loudly instead of building a result no caller can classify.
        raise RuntimeError(
            f"operator snooze statement returned an unknown refusal label {refusal!r}; "
            f"the statement's CASE must produce one of {sorted(OPERATOR_SNOOZE_REFUSAL_VALUES)}"
        )
    return OperatorSnoozeResult(refusal=refusal, scheduled_at=current_scheduled_at)


class _PostgresMutationOps:
    """Pool-parameterized execution of the admin-reachable backend verbs.

    The ten admin-reachable mutation verbs, plus ``list_cancel_candidates``,
    the bounded bulk-cancel review probe that pairs with ``cancel_where`` so
    the review and the write describe one population off one pool.

    Owned by :class:`PostgresBackend` and shared with
    :class:`PostgresMutationView`, so both surfaces run the exact same query
    bodies and live settings/SQL resolution while keeping explicit public
    signatures and zero cross-class private attribute access. Nine of the ten
    take the pool to run on; ``snooze_job_with_conn`` takes the caller's own
    connection, so an admin route can span the job write, its event, and its
    audit row in one caller-owned transaction.
    """

    __slots__ = (
        "_clock",
        "_enqueue_lock_budgets",
        "_event_writer_batch_size",
        "_event_writer_statement_timeout_ms",
        "_resolve_sql",
        "_schema_name",
        "_statement_timeout_ms",
    )

    def __init__(
        self,
        *,
        schema_name: str,
        clock: Clock,
        resolve_sql: Callable[[], SqlTemplates],
        enqueue_lock_budgets: Callable[[], tuple[float, float, float]],
        statement_timeout_ms: Callable[[], int],
        event_writer_batch_size: Callable[[], int],
        event_writer_statement_timeout_ms: Callable[[], float],
    ) -> None:
        self._schema_name = schema_name
        self._clock = clock
        self._resolve_sql = resolve_sql
        self._enqueue_lock_budgets = enqueue_lock_budgets
        self._statement_timeout_ms = statement_timeout_ms
        self._event_writer_batch_size = event_writer_batch_size
        self._event_writer_statement_timeout_ms = event_writer_statement_timeout_ms

    async def get(self, pool: CheckoutPool, job_id: JobId) -> JobRow | None:
        return await _get(pool, self._resolve_sql(), job_id)

    async def enqueue(
        self, pool: CheckoutPool, args: EnqueueArgs, *, acquire_timeout: float | None = None
    ) -> JobRow:
        max_pending_ms, unique_for_ms, idempotency_ms = self._enqueue_lock_budgets()
        return await _enqueue(
            pool,
            self._resolve_sql(),
            self._schema_name,
            self._clock,
            args,
            max_pending_lock_timeout_ms=max_pending_ms,
            unique_for_lock_timeout_ms=unique_for_ms,
            idempotency_lock_timeout_ms=idempotency_ms,
            acquire_timeout=acquire_timeout,
        )

    async def write_cancel_request(
        self,
        pool: CheckoutPool,
        job_id: JobId,
        reason: str | None,
    ) -> bool:
        return await _write_cancel_request(
            pool, self._resolve_sql(), self._schema_name, job_id, reason
        )

    async def retry_job(self, pool: CheckoutPool, job_id: JobId) -> bool:
        return await _retry_job(pool, self._resolve_sql(), self._schema_name, job_id)

    async def cancel_where(
        self,
        pool: CheckoutPool,
        filter: JobFilter,
        reason: str | None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult:
        """Bulk-cancel *filter* over *pool*, then NOTIFY the claimed workers.

        The body lives here rather than on :class:`PostgresBackend` so the
        admin's bounded mutation view runs exactly this code: the drain and its
        post-commit NOTIFY ride the *pool* this call was handed, which for that
        view is one bounded wrapper resolved once per request.
        """
        # batch_size and the timeout are declared BackendSettings fields
        # (see _protocol.BackendSettings): bounded, typed reads, the
        # int() is the numeric conversion for SET LOCAL statement_timeout's
        # integer parameter, not a defensive coercion. No breaker wraps
        # this call (unlike _run_bounded_sweep): cancel_where is an
        # interactive operator call, not loop policy, so a timeout abort
        # propagates to the caller instead of degrading a standing loop.
        result, notify_targets = await _cancel_where(
            pool,
            self._schema_name,
            filter,
            reason,
            batch_size=self._event_writer_batch_size(),
            statement_timeout_ms=int(self._event_writer_statement_timeout_ms()),
            max_affected=max_affected,
        )
        if notify_targets:
            channels: list[str] = []
            payloads: list[str] = []
            for target in notify_targets:
                payload = _cancel_notify_payload(target.job_id, target.worker_id)
                ch = _cancel_notify_channels(self._schema_name, target.worker_id)
                channels.extend(ch)
                payloads.extend([payload, payload])
            try:
                async with _bounded_checkout(pool, "cancel_where_notify") as notify_conn:
                    await _fire_cancel_notify(
                        notify_conn,
                        _CANCEL_NOTIFY_STATEMENT,
                        channels,
                        payloads,
                    )
                _record_cancel_notify_sent(self._schema_name, len(channels))
            except Exception:
                logger.warning(
                    "cancel-where-notify-failed",
                    notify_count=len(notify_targets),
                    exc_info=True,
                )
        return result

    async def list_cancel_candidates(
        self,
        pool: CheckoutPool,
        filter: JobFilter,
        *,
        limit: int,
    ) -> tuple[UUID, ...]:
        """The bounded review twin of ``cancel_where`` over *pool*.

        Lives here (like the write) so the admin's bounded mutation view
        serves the probe from the same pool the write would drain, never
        from an unrelated one: the reviewed set and the written set are one
        population by construction, not by coincidence of configuration.
        """
        return await _list_cancel_candidates(pool, self._schema_name, filter, limit=limit)

    async def snooze_job(
        self,
        pool: CheckoutPool,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None,
    ) -> OperatorSnoozeResult:
        # The autonomous form owns its checkout and transaction; the
        # caller-supplied-connection form below owns neither, so an admin
        # route can span the job write, its event, and its audit row in one
        # caller-owned transaction.
        async with _bounded_checkout(pool, "snooze_job") as conn:
            async with conn.transaction():
                return await self.snooze_job_with_conn(
                    conn,
                    job_id,
                    delay_seconds=delay_seconds,
                    operator_subject=operator_subject,
                    operator_reason=operator_reason,
                )

    async def snooze_job_with_conn(
        self,
        conn: ConnLike,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None,
    ) -> OperatorSnoozeResult:
        return await _snooze_job_with_conn(
            conn,
            self._resolve_sql(),
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    async def redrive_dead_letter(
        self,
        pool: CheckoutPool,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None,
        actor_by: str | None,
        max_attempts: int | None,
        time_budget: timedelta | None,
    ) -> RedriveOutcome:
        return await _redrive_dead_letter(
            pool,
            self._schema_name,
            dead_letter_id,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
            statement_timeout_ms=self._statement_timeout_ms(),
        )

    async def redrive_dead_letters(
        self,
        pool: CheckoutPool,
        filters: DeadLetterFilter,
        *,
        limit: int,
        batch_size: int,
        request_id: UUID | None,
        actor_by: str | None,
        max_attempts: int | None,
        time_budget: timedelta | None,
        dry_run: bool,
    ) -> RedriveBatchResult:
        return await _redrive_dead_letters(
            pool,
            self._schema_name,
            filters,
            limit=limit,
            batch_size=batch_size,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
            dry_run=dry_run,
            statement_timeout_ms=self._statement_timeout_ms(),
        )

    async def discard_dead_letters(
        self,
        pool: CheckoutPool,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None,
        limit: int,
        batch_size: int,
        dry_run: bool,
    ) -> DiscardBatchResult:
        return await _discard_dead_letters(
            pool,
            self._schema_name,
            target,
            reason=reason,
            actor_by=actor_by,
            limit=limit,
            batch_size=batch_size,
            dry_run=dry_run,
            statement_timeout_ms=self._statement_timeout_ms(),
        )


class PostgresMutationView:
    """Narrow mutation view over :class:`PostgresBackend` with wrapped pool checkouts.

    Exposes only the admin-reachable mutation verbs plus the bulk-cancel
    review probe that pairs with ``cancel_where`` (the review and the write
    must describe one population off one pool), delegating to the
    owning backend's shared mutation operations while resolving and wrapping the
    live worker pool on every call. Construct via
    :meth:`PostgresBackend.bounded_mutation_view`.
    """

    __slots__ = ("_ops", "_pool")

    def __init__(
        self,
        *,
        resolve_pool: Callable[[], CheckoutPool],
        ops: _PostgresMutationOps,
    ) -> None:
        self._pool = resolve_pool
        self._ops = ops

    async def get(self, job_id: JobId) -> JobRow | None:
        return await self._ops.get(self._pool(), job_id)

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        return await self._ops.enqueue(self._pool(), args, acquire_timeout=acquire_timeout)

    async def write_cancel_request(
        self,
        job_id: JobId,
        reason: str | None,
    ) -> bool:
        return await self._ops.write_cancel_request(self._pool(), job_id, reason)

    async def retry_job(self, job_id: JobId) -> bool:
        return await self._ops.retry_job(self._pool(), job_id)

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult:
        # One bounded wrapper for the whole call: the drain's batches and the
        # post-commit NOTIFY ride the same wrapper, so an operator's bulk
        # cancel is bounded by TASKQ_ADMIN_ACQUIRE_TIMEOUT end to end.
        return await self._ops.cancel_where(self._pool(), filter, reason, max_affected=max_affected)

    async def list_cancel_candidates(
        self,
        filter: JobFilter,
        *,
        limit: int,
    ) -> tuple[UUID, ...]:
        # Same wrapper as the write it reviews: the probe and the drain check
        # out through one bounded pool, so the reviewed set and the written
        # set cannot come from different stores or different bounds.
        return await self._ops.list_cancel_candidates(self._pool(), filter, limit=limit)

    async def snooze_job(
        self,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        return await self._ops.snooze_job(
            self._pool(),
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    async def snooze_job_with_conn(
        self,
        conn: ConnLike,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        # The caller supplied the connection, so this form checks nothing out
        # of the live pool: the admin route's uniform transaction already owns
        # one (and on a ``pg_pool=`` mount, the admin pool's).
        return await self._ops.snooze_job_with_conn(
            conn,
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome:
        return await self._ops.redrive_dead_letter(
            self._pool(),
            dead_letter_id,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
        )

    async def redrive_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = _DLQ_BULK_LIMIT_DEFAULT,
        batch_size: int = _DLQ_BULK_BATCH_SIZE_DEFAULT,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
        dry_run: bool = False,
    ) -> RedriveBatchResult:
        return await self._ops.redrive_dead_letters(
            self._pool(),
            filters,
            limit=limit,
            batch_size=batch_size,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
            dry_run=dry_run,
        )

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = _DLQ_BULK_LIMIT_DEFAULT,
        batch_size: int = _DLQ_BULK_BATCH_SIZE_DEFAULT,
        dry_run: bool = False,
    ) -> DiscardBatchResult:
        return await self._ops.discard_dead_letters(
            self._pool(),
            target,
            reason=reason,
            actor_by=actor_by,
            limit=limit,
            batch_size=batch_size,
            dry_run=dry_run,
        )


class PostgresBackend:
    """Production backend backed by Postgres.

     Constructor accepts ``deps`` typed as :class:`object` rather than
     :class:`WorkerDeps` to avoid creating a circular dependency between the
     ``taskq.backend`` and ``taskq.worker`` packages.  At runtime the caller
     passes a ``WorkerDeps`` instance; method bodies access its fields by
     name (e.g. ``self._deps.worker_pool``).  Rationale for the
     single-struct pattern over individual pools: ``WorkerDeps`` is already
     the stable named handle passed through the worker main loop (see
     ``taskq.worker.deps``); unpacking its fields at this layer would
     duplicate the wiring and make it fragile to pool additions.

     ``clock`` is used for Python-side timestamp computations in the
     enqueue path (e.g. comparing ``scheduled_at`` against "now" to decide
     whether to send it as a SQL parameter, and computing
     ``retry_after`` on a singleton collision), never as a substitute
     for a database timestamp. It is unused in the terminal-write and
     sweep methods, all of which use server-side ``clock_timestamp()``
     for every timestamp value, both WHERE comparisons and SET clauses
    , including ``scheduled_to_pending``, whose ``now`` parameter is
     accepted only for API-surface consistency and is otherwise ignored.

     ``cancellation_grace_period`` and ``cleanup_grace_period`` are the
     ``timedelta`` values used by :meth:`reclaim_expired_locks`.

     ``reclaim_event_visibility_delay`` is the default trailing-watermark
     margin :meth:`poll_reclaim_events`, :meth:`poll_job_events`, and
     :meth:`latest_event_id` apply when a caller does not pass an explicit
     ``visibility_delay``, see
     ``taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY`` and
     ``WorkerSettings.reclaim_event_visibility_delay`` for the correctness
     assumption this encodes.
    """

    BACKEND_PROTOCOL_VERSION: ClassVar[int] = BACKEND_PROTOCOL_VERSION

    #: The workflow healing arms' admission marker — the ``_SweepSpec``
    #: tick table's hasattr gate probes it (``gated_on``). The arms live
    #: in ``taskq.workflows._sweep`` (the import law keeps them out
    #: of this package's module scope); their admission is this class's
    #: own capability declaration, the same seam every maintenance sweep
    #: uses (each capability its own marker — the arms never borrow
    #: another sweep's method name, so a backend declares exactly the
    #: capabilities it implements, and a double/stand-in that implements
    #: only the legacy maintenance surface keeps the arms off).
    workflow_sweeps_capable: ClassVar[bool] = True

    def __init__(
        self,
        deps: BackendDeps,
        clock: Clock,
        cancellation_grace_period: timedelta,
        cleanup_grace_period: timedelta,
        reclaim_event_visibility_delay: timedelta = RECLAIM_EVENT_VISIBILITY_DELAY,
    ) -> None:
        self._deps = deps
        self._clock = clock
        self._cancellation_grace_period = cancellation_grace_period
        self._cleanup_grace_period = cleanup_grace_period
        self._reclaim_event_visibility_delay = reclaim_event_visibility_delay

        _schema: str = deps.settings.schema_name
        require_schema(_schema)
        self._schema_name: str = _schema

        # Pools are accessed dynamically via self._deps so that
        # reload_credentials() hot-swaps are visible to the backend without
        # needing to re-construct it. The properties below delegate to
        # self._deps at every access.
        self._wake_subscribers: set[asyncio.Event] = set()
        # Queue-scoped wake filtering: each subscriber records the queue set
        # it claims (None = wake on everything), and the notify callback
        # skips wakes for queues the subscriber would never claim. Insert
        # triggers and scheduled promotions carry the routing queue.
        self._wake_queues: dict[asyncio.Event, frozenset[str] | None] = {}
        self._wake_lock: asyncio.Lock = asyncio.Lock()

        self._cancel_subscribers: set[asyncio.Event] = set()
        self._cancel_lock: asyncio.Lock = asyncio.Lock()

        # The leadership wake registry: events set when the leader's resign
        # broadcast arrives on the leadership wake channel (see
        # ``leader_wake_channel`` and ``MaintenanceLeader._follower_park``).
        # Same shape as the cancel registry; own lock for the same
        # cross-coroutine reason.
        self._leader_wake_subscribers: set[asyncio.Event] = set()
        self._leader_wake_lock: asyncio.Lock = asyncio.Lock()

        # The #718 emit-capacity registry: events set when a committed
        # capacity notification arrives on ``wf_emit_capacity_channel`` (see
        # ``MaintenanceLeader._wf_emit_capacity_drain_loop``). Only the
        # current fenced leader holds a subscriber, so the registry itself is
        # the leadership gate; same shape and lock discipline as the
        # leadership wake registry.
        self._wf_emit_capacity_subscribers: set[asyncio.Event] = set()
        self._wf_emit_capacity_lock: asyncio.Lock = asyncio.Lock()

        # The queue-configuration registry: events set when ANY rows change in
        # ``queues`` arrives on ``queue_control_channel`` (see
        # ``taskq.worker.queue_caps.queue_config_refresh_loop``). Deliberately
        # separate from ``_wake_subscribers``: that registry is the dispatch
        # wake, filtered by the payload's routing queue and fired by every
        # enqueue, while a cap refresh only cares about operator writes to
        # ``queues``. Same shape and lock discipline as the two above.
        self._queue_control_subscribers: set[asyncio.Event] = set()
        self._queue_control_lock: asyncio.Lock = asyncio.Lock()

        self._sql_bundles: dict[tuple[str, bool], SqlTemplates] = {}
        self._sql_override: SqlTemplates | None = None
        self._schedule_sql = ScheduleSql.build(self._schema_name)
        self._batch_sql: BatchSql = render_batch_sql(self._schema_name)
        # Rendered once here, not per heartbeat tick: the schema is fixed
        # for the backend's lifetime (validated above), so the per-call
        # ``.format`` in heartbeat_jobs / extend_reservation_leases was a
        # byte-identical re-render on every beat. The two statements are
        # rendered with the same constants those methods read.
        self._heartbeat_jobs_sql = UPDATE_JOBS_LOCK_SQL_TEMPLATE.format(schema=self._schema_name)
        self._extend_reservation_leases_sql = UPDATE_RESERVATION_LEASES_SQL_TEMPLATE.format(
            schema=self._schema_name
        )

        # Per-sweep batch sizers, built lazily on first use (see
        # _sweep_sizer): the breaker's latch state must survive across
        # calls, so the objects are cached for the backend's lifetime.
        self._sweep_sizers: dict[str, SweepBatchSizer] = {}

        # Worker-side queue-state cache, owned by this backend instance:
        # the worker's single dispatch loop hits it every round, and the
        # operator queue-writing seams clear it (see QueueStateCache's
        # docstring for the per-instance and concurrency contract). The TTL
        # clock is the backend's own clock, so tests drive expiry through
        # FakeClock exactly like every other clocked seam.
        self._queue_state_cache = QueueStateCache(clock=self._clock.monotonic)

        # The claim cursor: this backend's per-queue high-water mark of
        # successfully-claimed ids (backend/_claim_cursor.py). One per
        # backend = one per worker's dispatch loop, the per-worker memory
        # the design specifies. The clock is the backend's own so tests
        # drive the jitter reset like every other clocked seam; the knob
        # (claim_cursor_reset_seconds) is re-read from settings on every
        # dispatch round, so a settings change applies without rebuilding.
        self._claim_cursor = ClaimCursor(clock=self._clock.monotonic)

        deps_capabilities = getattr(deps, "pg_capabilities", None)
        self._capabilities: PgCapabilities | None = (
            deps_capabilities if isinstance(deps_capabilities, PgCapabilities) else None
        )
        self._mutation_ops = _PostgresMutationOps(
            schema_name=self._schema_name,
            clock=self._clock,
            resolve_sql=lambda: self._sql,
            enqueue_lock_budgets=self._enqueue_lock_budgets,
            statement_timeout_ms=lambda: int(self._deps.settings.event_writer_statement_timeout_ms),
            # Live reads, not captured values: the mutation ops serve long-lived
            # app processes too, and a settings reload must reach the next
            # drain the same way it reaches the backend's own reads.
            event_writer_batch_size=lambda: self._deps.settings.event_writer_batch_size,
            event_writer_statement_timeout_ms=lambda: (
                self._deps.settings.event_writer_statement_timeout_ms
            ),
        )

    @property
    def _sql(self) -> SqlTemplates:
        """Statement bundle keyed by ``(schema, supports_on_conflict_do_select)``."""
        if self._sql_override is not None:
            return self._sql_override
        use_do_select = (
            not self._pool_is_pooled
            and self.pg_capabilities_snapshot().supports_on_conflict_do_select
        )
        key = (self._schema_name, use_do_select)
        bundle = self._sql_bundles.get(key)
        if bundle is None:
            bundle = replace(
                render(self._schema_name), supports_on_conflict_do_select=use_do_select
            )
            self._sql_bundles[key] = bundle
        return bundle

    @_sql.setter
    def _sql(self, bundle: SqlTemplates) -> None:
        self._sql_override = bundle

    def pg_capabilities_snapshot(self) -> PgCapabilities:
        """Return known server capabilities synchronously, defaulting to PG 18 floor."""
        deps_caps = getattr(self._deps, "pg_capabilities", None)
        if isinstance(deps_caps, PgCapabilities):
            return deps_caps
        return self._capabilities or FLOOR_CAPABILITIES

    async def pg_capabilities(self) -> PgCapabilities:
        """Return server capabilities, probing ``worker_pool`` once if startup did not."""
        deps_caps = getattr(self._deps, "pg_capabilities", None)
        if isinstance(deps_caps, PgCapabilities):
            return require_supported_pg(deps_caps)
        if self._capabilities is None:
            async with _bounded_checkout(self._deps.worker_pool, "pg-capabilities") as conn:
                self._capabilities = require_supported_pg(
                    await probe_pg_capabilities(conn, prefer_sql=self._pool_is_pooled)
                )
        return require_supported_pg(self._capabilities)

    @property
    def _pool_is_pooled(self) -> bool:
        return bool(getattr(self._deps.settings, "pg_is_pooled", False))

    @property
    def schema(self) -> str:
        """The validated PostgreSQL schema name this backend operates on."""
        return self._schema_name

    def bounded_mutation_view(
        self,
        wrap_pool: Callable[[asyncpg.Pool], CheckoutPool],
    ) -> PostgresMutationView:
        """Return a narrow mutation view wrapping every pool checkout via *wrap_pool*."""
        return PostgresMutationView(
            resolve_pool=lambda: wrap_pool(self._worker_pool),
            ops=self._mutation_ops,
        )

    # ── Pool accessors (dynamic via self._deps for hot-reload) ────────

    @property
    def _worker_pool(self) -> "asyncpg.Pool":
        return self._deps.worker_pool

    @property
    def _heartbeat_pool(self) -> "asyncpg.Pool":
        return self._deps.heartbeat_pool

    @property
    def _dispatcher_pool(self) -> "asyncpg.Pool | None":
        return getattr(self._deps, "dispatcher_pool", None)

    @property
    def _notify_pool(self) -> "asyncpg.Pool":
        _dp = self._dispatcher_pool
        return _dp if _dp is not None else self._worker_pool

    # ── Enqueue ────────────────────────────────────────────────────────

    supports_transactional_simulation: ClassVar[bool] = False
    supports_progress_stream: ClassVar[bool] = True
    # Why: sweep_scheduled_to_pending issues pg_notify inside the promotion's
    # own transaction, so the leader must not repeat the NOTIFY (see
    # taskq.worker.leader._emits_scheduled_wake).
    scheduled_to_pending_emits_wake: ClassVar[bool] = True

    def _enqueue_lock_budgets(self) -> tuple[float, float, float]:
        """The three single-enqueue advisory-lock wait budgets, read off the
        deps' settings object at the enqueue use sites (the
        ``dispatch_oversample`` plumbing pattern: WorkerSettings field ->
        BackendSettings protocol -> backend reads ``self._deps.settings``
        where the lock wait runs).

        Why a defensive ``getattr`` with the module-constant fallback rather
        than the direct read every other BackendSettings knob takes: the
        protocol's settings object is satisfied by structural duck-typing,
        so a settings implementation written OUTSIDE this repo's settings
        classes (an embedder's own BackendSettings stand-in) may predate
        these fields, a direct read would AttributeError that object's
        every enqueue. The fallback is the same 5 s constant the module
        functions defaulted to before the knob existed, so an undeclared
        settings object behaves exactly as it did yesterday, and the moment
        it declares the field the operator's value flows through.
        """
        settings = self._deps.settings
        return (
            getattr(settings, "max_pending_lock_timeout_ms", DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS),
            getattr(settings, "unique_for_lock_timeout_ms", DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS),
            getattr(settings, "idempotency_lock_timeout_ms", DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS),
        )

    async def enqueue_with_conn(
        self,
        conn: ConnLike,
        args: EnqueueArgs,
    ) -> JobRow:
        max_pending_ms, unique_for_ms, idempotency_ms = self._enqueue_lock_budgets()
        return await _enqueue_with_conn(
            conn,
            self._sql,
            self._schema_name,
            self._clock,
            args,
            max_pending_lock_timeout_ms=max_pending_ms,
            unique_for_lock_timeout_ms=unique_for_ms,
            idempotency_lock_timeout_ms=idempotency_ms,
        )

    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        return await self._mutation_ops.enqueue(
            self._worker_pool, args, acquire_timeout=acquire_timeout
        )

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: ConnLike | None = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        return await _enqueue_batch(
            self._worker_pool,
            self._sql,
            self._schema_name,
            args_list,
            connection=connection,
            enforce_max_pending=enforce_max_pending,
        )

    async def enqueue_batch_fast(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: ConnLike | None = None,
        enforce_max_pending: bool = True,
    ) -> int:
        return await _enqueue_batch_fast(
            self._worker_pool,
            self._sql,
            self._schema_name,
            args_list,
            connection=connection,
            enforce_max_pending=enforce_max_pending,
        )

    # ── Dispatch ────────────────────────────────────────────────────────

    async def dispatch_batch(
        self,
        worker_id: UUID,
        queues: list[str],
        limit: int,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        assert self._dispatcher_pool is not None, (
            "dispatcher_pool must be set before dispatch_batch"
        )
        # The queue-state cache does this round's pause work inside
        # _dispatch_batch, on the round's own connection: the resolve that
        # already picks the SQL variant also carries each queue's pause flag,
        # so the claim statement receives only the claimable queues (a paused
        # queue's index range is never entered) and an all-paused round
        # returns without issuing a claim. Neither replaces the statement's
        # own paused gate (backend/_dispatch_sql.py), which refuses a queue
        # whose pause this process has not observed yet: an out-of-band
        # ``UPDATE ... SET paused_at`` is honoured on the very next round even
        # with a stale cache, while an out-of-band RESUME is picked up within
        # one queue-state TTL - immediately when the queue-control
        # notification reaches this process.
        #
        # The knob is re-read per round (the oversample plumbing pattern):
        # a settings change applies without rebuilding the backend, and 0
        # (the documented off switch) hands the round no cursor at all -
        # the plain renders run and the cursor neither bounds nor
        # advances.
        claim_cursor: ClaimCursor | None = self._claim_cursor
        claim_cursor.reset_seconds = self._deps.settings.claim_cursor_reset_seconds
        if claim_cursor.reset_seconds <= 0:
            claim_cursor = None
        return await _dispatch(
            self._dispatcher_pool,
            self._sql,
            self._deps.settings.dispatch_oversample,
            self._deps.settings.dispatcher_command_timeout,
            self._schema_name,
            worker_id,
            queues,
            limit,
            lock_lease,
            queue_state_cache=self._queue_state_cache,
            claim_cursor=claim_cursor,
        )

    async def dispatch_budgeted(
        self,
        worker_id: UUID,
        *,
        capacity: int,
        budgets: QueueCapacityBudgets,
        state: BudgetedDispatchState,
        candidate_queues: Sequence[str] | None,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        assert self._dispatcher_pool is not None, (
            "dispatcher_pool must be set before dispatch_budgeted"
        )
        claim_cursor: ClaimCursor | None = self._claim_cursor
        claim_cursor.reset_seconds = self._deps.settings.claim_cursor_reset_seconds
        if claim_cursor.reset_seconds <= 0:
            claim_cursor = None
        return await _dispatch_budgeted(
            self._dispatcher_pool,
            self._sql,
            self._deps.settings.dispatch_oversample,
            self._deps.settings.dispatcher_command_timeout,
            self._schema_name,
            worker_id,
            capacity=capacity,
            budgets=budgets,
            state=state,
            candidate_queues=candidate_queues,
            lock_lease=lock_lease,
            queue_state_cache=self._queue_state_cache,
            claim_cursor=claim_cursor,
        )

    async def paused_queues(self, queues: Sequence[str]) -> set[str]:
        assert self._dispatcher_pool is not None, "dispatcher_pool must be set before paused_queues"
        return await _paused_queues(
            self._dispatcher_pool,
            list(queues),
            self._schema_name,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def set_queue_paused(self, name: str, paused: bool) -> None:
        assert self._dispatcher_pool is not None, (
            "dispatcher_pool must be set before set_queue_paused"
        )
        # The helper validates the name and clears every live queue-state
        # cache in this process (including this backend's own), so the next
        # dispatch round re-reads the row.
        async with _bounded_checkout(self._dispatcher_pool, "set_queue_paused") as conn:
            await _set_queue_paused(conn, name, paused, schema=self._schema_name)

    async def retiring_queues(self, queues: Sequence[str]) -> set[str]:
        assert self._dispatcher_pool is not None, (
            "dispatcher_pool must be set before retiring_queues"
        )
        return await _retiring_queues(
            self._dispatcher_pool,
            list(queues),
            self._schema_name,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def set_queue_retiring(self, name: str, retiring: bool) -> None:
        assert self._dispatcher_pool is not None, (
            "dispatcher_pool must be set before set_queue_retiring"
        )
        async with _bounded_checkout(self._dispatcher_pool, "set_queue_retiring") as conn:
            await _set_queue_retiring(conn, name, retiring, schema=self._schema_name)

    @staticmethod
    async def resolve_queue_modes(
        conn: ConnLike,
        queues: list[str],
        schema: str,
    ) -> set[str]:
        return await _resolve_queue_modes(conn, queues, schema)

    # ── Heartbeat ───────────────────────────────────────────────────────

    async def heartbeat_jobs(
        self,
        worker_id: UUID,
        lock_lease: timedelta,
        *,
        disowned: Collection[UUID] = (),
    ) -> int:
        async with _bounded_checkout(self._heartbeat_pool, "heartbeat_jobs") as conn:
            tag = await conn.execute(
                self._heartbeat_jobs_sql, worker_id, lock_lease, list(disowned)
            )
        return parse_rowcount(tag)

    async def extend_reservation_leases(
        self,
        worker_id: UUID,
        lock_lease: timedelta,
        *,
        disowned: Collection[UUID] = (),
    ) -> int:
        async with _bounded_checkout(self._heartbeat_pool, "extend_reservation_leases") as conn:
            tag = await conn.execute(
                self._extend_reservation_leases_sql, worker_id, lock_lease, list(disowned)
            )
        return parse_rowcount(tag)

    # ── Terminal writes ─────────────────────────────────────────────────

    async def mark_succeeded_with_conn(
        self,
        conn: ConnLike,
        job_id: JobId,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        return await _mark_succeeded_on_conn(
            conn,
            self._sql,
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            fallback_result_ttl,
            self._deps.settings.result_max_bytes,
            result_bytes=result_bytes,
            attempt=attempt,
            claim_epoch=claim_epoch,
        )

    async def mark_succeeded(
        self,
        job_id: JobId,
        worker_id: UUID,
        result: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        fallback_result_ttl: timedelta | None = None,
        *,
        result_bytes: bytes | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        return await _mark_succeeded(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            result,
            progress_seq,
            progress_state,
            fallback_result_ttl,
            self._deps.settings.result_max_bytes,
            result_bytes=result_bytes,
            attempt=attempt,
            claim_epoch=claim_epoch,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def mark_failed_or_retry(
        self,
        job_id: JobId,
        worker_id: UUID,
        error_info: ErrorInfo,
        retry_delay: timedelta | None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow:
        return await _mark_failed_or_retry(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            error_info,
            retry_delay,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def mark_cancelled(
        self,
        job_id: JobId,
        worker_id: UUID,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        *,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> JobRow | None:
        # Why _worker_pool (supersession of the original heartbeat routing,
        # which had no documented rationale, original v0.1.0 wiring): the
        # heartbeat pool is sized heartbeat_pool_size (default 4) for the
        # liveness loop's one-connection-per-tick cadence, and routing a
        # per-job terminal write onto it let a cancel storm of concurrent
        # consumer mark_cancelled calls exhaust the very pool the
        # heartbeat loop's own bounded acquire waits on, starving the
        # loop into isolate_self while the worker was merely cancelling
        # jobs (the spiral pinned by
        # tests/test_rt_locks_terminal_write_pool_starvation.py). The
        # routing's plausible original motive, a shielded cancel-path
        # write outliving the worker pool's lifo close (deps.py opens
        # heartbeat_pool before worker_pool, so teardown closes
        # worker_pool first), is superseded by the bounded acquire
        # threaded above: a closing or closed pool is exactly the
        # wedged-checkout case the bound converts from a hang into the
        # designed infra failure, and the cancel path already treats that
        # outcome as best-effort (worker/_consumer.py: the row stays
        # running and lock-lease expiry reclaims it), the same contract
        # every other shielded terminal write already accepts on the
        # worker pool.
        return await _mark_cancelled(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            progress_seq,
            progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def write_cancel_escalation(
        self,
        job_id: JobId,
        worker_id: UUID,
        phase: Literal[2],
    ) -> bool:
        return await _write_cancel_escalation(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            phase,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def mark_abandoned(
        self,
        job_id: JobId,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
    ) -> bool:
        return await _mark_abandoned(
            self._worker_pool,
            self._sql,
            job_id,
            progress_seq,
            progress_state,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def mark_snoozed(
        self,
        job_id: JobId,
        worker_id: UUID,
        delay: timedelta,
        *,
        metadata_update: dict[str, object] | None = None,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        outcome: SnoozeOutcome = "snoozed",
        attempt: int | None = None,
        claim_epoch: int | None = None,
        denial_reason: DenialReason = "capacity",
    ) -> Literal["scheduled", "failed", "noop"]:
        return await _mark_snoozed(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            delay,
            metadata_update=metadata_update,
            progress_seq=progress_seq,
            progress_state=progress_state,
            outcome=outcome,
            attempt=attempt,
            claim_epoch=claim_epoch,
            denial_reason=denial_reason,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def mark_retry_after(
        self,
        job_id: JobId,
        worker_id: UUID,
        delay: timedelta,
        *,
        consume_budget: bool = True,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        attempt: int | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"]:
        return await _mark_retry_after(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            delay,
            consume_budget=consume_budget,
            progress_seq=progress_seq,
            progress_state=progress_state,
            attempt=attempt,
            claim_epoch=claim_epoch,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def mark_interrupted(
        self,
        job_id: JobId,
        worker_id: UUID,
        *,
        attempt: int,
        hold: timedelta,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
        claim_epoch: int | None = None,
    ) -> Literal["pending", "scheduled", "failed:DeadlineExceeded", "noop"]:
        return await _mark_interrupted(
            self._worker_pool,
            self._sql,
            job_id,
            worker_id,
            attempt=attempt,
            hold=hold,
            progress_seq=progress_seq,
            progress_state=progress_state,
            claim_epoch=claim_epoch,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    # ── Attempt history ─────────────────────────────────────────────────

    async def write_attempt(self, attempt: AttemptRow) -> None:
        await _write_attempt(
            self._worker_pool,
            self._sql,
            attempt,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def get_attempts(self, job_id: JobId) -> list[AttemptRow]:
        return await _get_attempts(self._worker_pool, self._sql, job_id)

    async def get_events(self, job_id: JobId) -> list[EventRow]:
        return await _get_events(self._worker_pool, self._sql, job_id)

    async def append_decision_event(self, job_id: JobId, envelope: dict[str, object]) -> int:
        """Append one ``kind='decision'`` row to ``job_events``; return its id.

        The internal :class:`taskq._decisions.DecisionSink` seam (deliberately
        absent from the public ``Backend`` protocol): one short transaction on
        the worker pool, with bounded checkout and a server-side statement
        deadline so best-effort persistence cannot park the actor.
        """
        timeout_ms = int(self._deps.settings.event_writer_statement_timeout_ms)
        async with _bounded_checkout(
            self._worker_pool,
            "append_decision_event",
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        ) as conn:
            async with conn.transaction():
                await conn.execute(
                    "SELECT set_config('statement_timeout', $1, true)", str(timeout_ms)
                )
                event_id = await conn.fetchval(
                    self._sql.insert_event_returning_id,
                    job_id,
                    EVENT_KIND_DECISION,
                    jsonb_param(envelope),
                )
        return int(event_id)

    async def poll_reclaim_events(
        self,
        after_id: int,
        limit: int = DEFAULT_RECLAIM_POLL_LIMIT,
        *,
        visibility_delay: timedelta | None = None,
    ) -> list[EventRow]:
        delay = (
            visibility_delay
            if visibility_delay is not None
            else self._reclaim_event_visibility_delay
        )
        return await _poll_reclaim_events(
            self._worker_pool, self._sql, after_id, limit, visibility_delay=delay
        )

    async def poll_job_events(
        self,
        after_id: int,
        *,
        kinds: Sequence[str] | None = None,
        actors: Sequence[str] | None = None,
        queues: Sequence[str] | None = None,
        job_ids: Sequence[UUID | str] | UUID | str | None = None,
        limit: int = DEFAULT_EVENT_POLL_LIMIT,
        visibility_delay: timedelta | None = None,
    ) -> EventBatch:
        # One writer-margin knob serves both event feeds: the delay bounds how
        # long a job_events writer may hold its INSERT-to-COMMIT window, which
        # is a property of the writers, not of the reader's filter.
        return await _poll_job_events(
            self._worker_pool,
            self._sql,
            after_id,
            kinds=kinds,
            actors=actors,
            queues=queues,
            job_ids=job_ids,
            limit=limit,
            visibility_delay=(
                visibility_delay
                if visibility_delay is not None
                else self._reclaim_event_visibility_delay
            ),
        )

    async def latest_event_id(self, *, visibility_delay: timedelta | None = None) -> int:
        # The startup anchor sits behind the same writer margin the poll
        # applies (the class docstring's reclaim_event_visibility_delay), so
        # a lower-id writer that commits after the snapshot is delivered
        # rather than permanently skipped.
        return await _latest_event_id(
            self._worker_pool,
            self._sql,
            visibility_delay=(
                visibility_delay
                if visibility_delay is not None
                else self._reclaim_event_visibility_delay
            ),
        )

    async def event_prune_watermark(self) -> int:
        """The event-prune watermark: the highest ``job_events`` id any
        retention deleter has committed a delete below-or-at.

        Backed by ``job_events_prune_state`` (migration 01.00.20_02), advanced
        in the same transaction as the deletes by both deleters (the
        event-retention sweep's ``watermark`` CTE, the terminal prune's
        ``event_watermark`` CTE for the events its ``DELETE FROM jobs``
        cascades away). Both event streams' transports read this on every
        poll and fail visible (:class:`~taskq.exceptions.EventRetentionGapError`)
        when the consumer's persisted cursor sits strictly behind it.

        Deliberately not on the ``Backend`` protocol, exactly like
        :meth:`check_reclaim_visibility_delay_risk`: it is the
        trailing-watermark consumer's capability, not a core job operation,
        so a monitoring loop or transport consuming it getattr-probes (as
        ``taskq.client._taskq`` does) and backends without the table simply
        arm no signal.
        """
        async with _bounded_checkout(self._worker_pool, "event_prune_watermark") as conn:
            value = await conn.fetchval(self._sql.event_prune_watermark)
        return int(value or 0)

    async def check_reclaim_visibility_delay_risk(
        self,
        *,
        visibility_delay: timedelta | None = None,
    ) -> list[LongRunningJobEventsWriter]:
        """Diagnostic (not part of ``Backend``): report transactions that
        have held a lock on ``job_events`` for longer than the configured
        visibility-delay margin, a candidate cause of a silently missed
        ``poll_reclaim_events`` event (see
        ``taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY``).

        Postgres-only: it is deliberately not on the ``Backend`` protocol,
        so ``InMemoryBackend`` has no equivalent and a monitoring loop
        consuming this must branch on backend type (or ``getattr``-probe,
        as ``taskq.client._event_cursor.probe_visibility_risk`` does).

        Run automatically by every ``TaskQ.watch_reclaims`` and
        ``TaskQ.watch_events`` consumer on a slow cadence
        (``taskq.client._event_cursor.VISIBILITY_RISK_CHECK_INTERVAL``,
        default 60s) so a violated margin assumption is loud by default;
        also callable directly from a dedicated monitoring/alerting loop
        that wants a tighter cadence or its own sink.  Either way this is
        not for the per-poll hot path, it issues its own query against
        ``pg_locks`` / ``pg_stat_activity`` and is not free.  A non-empty
        result is a proxy warning, not proof of an actual missed event.
        """
        delay = (
            visibility_delay
            if visibility_delay is not None
            else self._reclaim_event_visibility_delay
        )
        return await _check_reclaim_visibility_risk(
            self._worker_pool, self._sql, visibility_delay=delay
        )

    # ── Cancel signals ──────────────────────────────────────────────────

    async def write_cancel_request(
        self,
        job_id: JobId,
        reason: str | None,
    ) -> bool:
        return await self._mutation_ops.write_cancel_request(self._worker_pool, job_id, reason)

    async def poll_cancel_flags(
        self,
        worker_id: UUID,
    ) -> list[CancelFlag]:
        async with _bounded_checkout(self._worker_pool, "poll_cancel_flags") as conn:
            recs = await conn.fetch(
                self._sql.poll_cancel_flags,
                worker_id,
            )
        return [
            CancelFlag(
                job_id=JobId(rec["id"]), cancel_phase=parse_cancel_phase(rec["cancel_phase"])
            )
            for rec in recs
        ]

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult:
        return await self._mutation_ops.cancel_where(
            self._worker_pool, filter, reason, max_affected=max_affected
        )

    async def list_cancel_candidates(
        self,
        filter: JobFilter,
        *,
        limit: int,
    ) -> tuple[UUID, ...]:
        return await self._mutation_ops.list_cancel_candidates(
            self._worker_pool, filter, limit=limit
        )

    # ── Admin operations ──────────────────────────────────────────────

    async def retry_job(self, job_id: JobId) -> bool:
        return await self._mutation_ops.retry_job(self._worker_pool, job_id)

    async def snooze_job(
        self,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        return await self._mutation_ops.snooze_job(
            self._worker_pool,
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    async def snooze_job_with_conn(
        self,
        conn: ConnLike,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        return await self._mutation_ops.snooze_job_with_conn(
            conn,
            job_id,
            delay_seconds=delay_seconds,
            operator_subject=operator_subject,
            operator_reason=operator_reason,
        )

    # ── Scheduling / sweeps ─────────────────────────────────────────────
    # No `now` parameter: every predicate is evaluated server-side
    # (clock_timestamp()), the server clock is the arbiter.  One call
    # transitions at most one bounded batch of rows; repeated calls
    # drain.  The bound and its degradation tier come from settings via
    # the per-sweep SweepBatchSizer; an explicit batch_size overrides the
    # tier for that call only.

    def _sweep_sizer(self, sweep_name: str) -> SweepBatchSizer:
        """The per-sweep batch sizer, built lazily from current settings.

        Lazy (not in ``__init__``) for two reasons: a backend only needs a
        sizer for the sweeps it actually runs, and reading the knobs at
        first use (not construction) picks up settings mutated after the
        backend was built, the seam tests use to shrink sweep intervals
        on an already-constructed deps. The knobs themselves are declared
        fields on ``BackendSettings``, read directly below.  Built once per
        sweep name, then cached for the backend's lifetime, the breaker's
        latch state is exactly the state that must survive across calls.
        """
        sizer = self._sweep_sizers.get(sweep_name)
        if sizer is None:
            settings = self._deps.settings
            sizer = SweepBatchSizer(
                default_size=settings.event_writer_batch_size,
                divisor=settings.event_writer_reduced_batch_divisor,
                failure_threshold=settings.sweep_breaker_failure_threshold,
                window_secs=settings.sweep_breaker_window_secs,
            )
            self._sweep_sizers[sweep_name] = sizer
        return sizer

    def _leader_sweep_gauge_demotion_count(self) -> int | None:
        """Capture the leader generation before a sweep's pool checkout.

        Backend-only test and embedder deps without a leader flag keep the
        historical direct-call gauge behavior. A plain event has no generation
        ledger and uses a stable zero; LeaderFlag supplies the real ledger.
        """
        flag = getattr(self._deps, "is_leader", None)
        if flag is None:
            return None
        # Duck-typed embedder deps may drive a plain asyncio.Event rather
        # than LeaderFlag; that shape has no generation ledger, so zero is
        # its stable generation for this publication fence.
        return int(getattr(flag, "demotion_count", 0))

    def _can_publish_leader_sweep_gauges(self, demotion_count: int | None) -> bool:
        """Whether a sweep still owns gauge publication after its checkout."""
        if demotion_count is None:
            return True
        deps = cast("WorkerDeps", self._deps)
        return (
            deps.leading()
            and not deps.shutdown_start_event.is_set()
            and not deps.producer_stop_event.is_set()
            and int(getattr(deps.is_leader, "demotion_count", 0)) == demotion_count
        )

    async def _run_bounded_sweep(
        self,
        sweep_name: str,
        batch_size: int | None,
        run: Callable[[int, int], Awaitable[int]],
        *,
        leader_demotion_count: int | None = None,
    ) -> int:
        """Run one sweep call at a bounded batch size, breaker-wrapped.

        The size the sweep actually uses (the sizer's effective tier, or
        an explicit ``batch_size`` override) is recorded before the call
        so the gauge reports reality rather than configuration.  An
        aborted batch -- server-side ``statement_timeout`` arriving as
        ``asyncpg.QueryCanceledError`` (SQLSTATE 57014), a client
        ``command_timeout`` arriving as ``TimeoutError``, or cumulative
        ``transaction_timeout`` arriving as a FATAL 25P04 socket death --
        counts against the breaker and re-raises for the caller's
        transient-error handling.
        """
        sizer = self._sweep_sizer(sweep_name)
        size = batch_size if batch_size is not None else sizer.effective_size()
        # The checkout can outlive the leadership term that started the sweep.
        # Demotion clears these caches synchronously, so publish only when the
        # captured generation still owns them, with no await before the writes.
        if self._can_publish_leader_sweep_gauges(leader_demotion_count):
            record_sweep_batch_size(sweep_name, size)
            # Emitted at the same call site so the used and configured gauges
            # stay label-matched for the gauge-to-gauge sweep-degraded alert.
            record_sweep_batch_size_configured(
                sweep_name, self._deps.settings.event_writer_batch_size
            )
        # Declared BackendSettings field (float ms); int() is the numeric
        # conversion for SET LOCAL statement_timeout's integer parameter,
        # not a defensive coercion.
        timeout_ms = int(self._deps.settings.event_writer_statement_timeout_ms)
        # The sizer-accounting half of the shared batch machinery, with
        # the backend sweeps' own failure policy: a non-deadline error
        # propagates uncounted (the breaker's control signal is a
        # cancelled batch, not any failure - the deliberate divergence
        # from the prune family, see _batch_failure_arms).
        with _batch_failure_arms(sweep_name, sizer, count_unexpected=False):
            count = await run(size, timeout_ms)
        sizer.on_success()
        return count

    async def scheduled_to_pending(self, *, batch_size: int | None = None) -> int:
        leader_demotion_count = self._leader_sweep_gauge_demotion_count()
        # Bounded acquire (the sweep twin's contract,
        # tests/test_rt_locks_sweep_notify_pool_unbounded.py): _notify_pool
        # delegates to the dispatcher pool, which a prune drain holds for
        # its whole multi-batch drain, an unbounded checkout queues the
        # sweep indefinitely behind it. The dispatcher command timeout is
        # the prune loop's own acquire convention, and the resulting
        # TimeoutError is transient-classified by the leader loops that
        # call these entrypoints (worker/_transient.py).
        async with _bounded_checkout(
            self._notify_pool,
            "scheduled_to_pending",
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        ) as conn:
            return await self._run_bounded_sweep(
                "scheduled_to_pending",
                batch_size,
                lambda size, timeout_ms: sweep_scheduled_to_pending(
                    conn,
                    schema=self._schema_name,
                    batch_size=size,
                    statement_timeout_ms=timeout_ms,
                ),
                leader_demotion_count=leader_demotion_count,
            )

    async def deadline_sweep(self, *, batch_size: int | None = None) -> int:
        leader_demotion_count = self._leader_sweep_gauge_demotion_count()
        # Bounded acquire, same contract and rationale as
        # scheduled_to_pending above.
        async with _bounded_checkout(
            self._notify_pool,
            "deadline_sweep",
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        ) as conn:
            return await self._run_bounded_sweep(
                "deadline_exceeded",
                batch_size,
                lambda size, timeout_ms: sweep_deadline_exceeded(
                    conn,
                    schema=self._schema_name,
                    batch_size=size,
                    statement_timeout_ms=timeout_ms,
                ),
                leader_demotion_count=leader_demotion_count,
            )

    async def reclaim_expired_locks(
        self,
        cancel_grace: timedelta,
        cleanup_grace: timedelta,
        *,
        batch_size: int | None = None,
    ) -> int:
        leader_demotion_count = self._leader_sweep_gauge_demotion_count()
        # Bounded acquire, same contract and rationale as
        # scheduled_to_pending above.
        async with _bounded_checkout(
            self._notify_pool,
            "reclaim_expired_locks",
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        ) as conn:
            return await self._run_bounded_sweep(
                "expired_locks",
                batch_size,
                lambda size, timeout_ms: sweep_expired_locks(
                    conn,
                    cancel_grace,
                    cleanup_grace,
                    schema=self._schema_name,
                    batch_size=size,
                    statement_timeout_ms=timeout_ms,
                    # The operator's global backoff ceiling reaches the
                    # reclaim path here, the same value the consumer's
                    # failure path hands compute_backoff.
                    max_retry_backoff=self._deps.settings.max_retry_backoff,
                    # The fleet's own claim lease: the length of the one
                    # deferred lease a caller-held page is granted instead
                    # of being re-pended (see sweep_expired_locks), read
                    # from the same settings object as the ceiling above.
                    # ``lock_lease`` postdates several embedders' structural
                    # BackendSettings stand-ins, so the read falls back to the
                    # module default exactly as ``_enqueue_lock_budgets``
                    # does: an undeclared settings object behaves as it did
                    # before the knob existed.
                    claim_lease=timedelta(
                        seconds=getattr(
                            self._deps.settings,
                            "lock_lease",
                            DEFAULT_CLAIM_LEASE.total_seconds(),
                        )
                    ),
                ),
                leader_demotion_count=leader_demotion_count,
            )

    @staticmethod
    async def sweep_expired_locks(
        conn: ConnLike,
        cancel_grace: timedelta,
        cleanup_grace: timedelta,
        *,
        schema: str,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
        max_retry_backoff: timedelta = DEFAULT_MAX_RETRY_BACKOFF,
        claim_lease: timedelta = DEFAULT_CLAIM_LEASE,
    ) -> int:
        return await sweep_expired_locks(
            conn,
            cancel_grace,
            cleanup_grace,
            schema=schema,
            batch_size=batch_size,
            statement_timeout_ms=statement_timeout_ms,
            max_retry_backoff=max_retry_backoff,
            claim_lease=claim_lease,
        )

    @staticmethod
    async def sweep_deadline_exceeded(
        conn: ConnLike,
        *,
        schema: str,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ) -> int:
        return await sweep_deadline_exceeded(
            conn,
            schema=schema,
            batch_size=batch_size,
            statement_timeout_ms=statement_timeout_ms,
        )

    @staticmethod
    async def sweep_scheduled_to_pending(
        conn: ConnLike,
        *,
        schema: str,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
        statement_timeout_ms: int = DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS,
    ) -> int:
        return await sweep_scheduled_to_pending(
            conn,
            schema=schema,
            batch_size=batch_size,
            statement_timeout_ms=statement_timeout_ms,
        )

    @staticmethod
    async def sweep_leaked_reservation_slots(
        conn: ConnLike,
        *,
        schema: str,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
    ) -> int:
        return await sweep_leaked_reservation_slots(conn, schema=schema, batch_size=batch_size)

    @staticmethod
    async def sweep_expired_results(
        conn: ConnLike,
        *,
        schema: str,
        batch_size: int = DEFAULT_EVENT_WRITER_BATCH_SIZE,
        workflows_enabled: bool = True,
    ) -> int:
        return await sweep_expired_results(
            conn, schema=schema, batch_size=batch_size, workflows_enabled=workflows_enabled
        )

    @staticmethod
    async def sweep_expired_events(
        conn: ConnLike,
        *,
        schema: str,
        retention: timedelta,
        batch_size: int = DEFAULT_EVENT_RETENTION_BATCH_SIZE,
        statement_timeout_ms: int = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    ) -> int:
        return await sweep_expired_events(
            conn,
            schema=schema,
            retention=retention,
            batch_size=batch_size,
            statement_timeout_ms=statement_timeout_ms,
        )

    @staticmethod
    async def sweep_idle_keyed_rows(
        conn: ConnLike,
        *,
        schema: str,
        horizon: timedelta,
        batch_size: int = DEFAULT_KEYED_ROW_RECLAIM_BATCH_SIZE,
    ) -> int:
        return await sweep_idle_keyed_rows(
            conn,
            schema=schema,
            horizon=horizon,
            batch_size=batch_size,
        )

    # ── Read ────────────────────────────────────────────────────────────

    async def get(self, job_id: JobId) -> JobRow | None:
        return await self._mutation_ops.get(self._worker_pool, job_id)

    async def list_jobs(self, filters: JobFilter) -> list[JobRow]:
        return await _list_jobs(self._worker_pool, self._schema_name, filters)

    # ── Dead-letter queue ───────────────────────────────────────────────

    async def list_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        return await _list_dead_letters(
            self._worker_pool, self._schema_name, filters, limit=limit, cursor=cursor
        )

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        return await _get_dead_letter(self._worker_pool, self._schema_name, dead_letter_id)

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> DeadLetterSummary:
        """Read a bounded summary of the open dead-letter queue (see
        ``Backend.dead_letter_summary``).

        Bounds are validated before the pool is touched, so a bad
        ``sample_cap`` or ``timeout`` raises :class:`ValueError` without
        acquiring a connection.
        """
        validate_dead_letter_summary_bounds(sample_cap=sample_cap, timeout=timeout)
        return await _dead_letter_summary(
            self._worker_pool,
            self._schema_name,
            sample_cap=sample_cap,
            timeout=timeout,
        )

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome:
        return await self._mutation_ops.redrive_dead_letter(
            self._worker_pool,
            dead_letter_id,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
        )

    async def redrive_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = _DLQ_BULK_LIMIT_DEFAULT,
        batch_size: int = _DLQ_BULK_BATCH_SIZE_DEFAULT,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
        dry_run: bool = False,
    ) -> RedriveBatchResult:
        return await self._mutation_ops.redrive_dead_letters(
            self._worker_pool,
            filters,
            limit=limit,
            batch_size=batch_size,
            request_id=request_id,
            actor_by=actor_by,
            max_attempts=max_attempts,
            time_budget=time_budget,
            dry_run=dry_run,
        )

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = _DLQ_BULK_LIMIT_DEFAULT,
        batch_size: int = _DLQ_BULK_BATCH_SIZE_DEFAULT,
        dry_run: bool = False,
    ) -> DiscardBatchResult:
        return await self._mutation_ops.discard_dead_letters(
            self._worker_pool,
            target,
            reason=reason,
            actor_by=actor_by,
            limit=limit,
            batch_size=batch_size,
            dry_run=dry_run,
        )

    async def prune_closed_dead_letters(
        self,
        retention: timedelta,
        *,
        batch_size: int = 1000,
    ) -> int:
        return await _prune_closed_dead_letters(
            self._worker_pool,
            self._schema_name,
            retention,
            batch_size=batch_size,
            statement_timeout_ms=int(self._deps.settings.event_writer_statement_timeout_ms),
        )

    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        return await _count_pending_jobs(self._worker_pool, self._sql, actors)

    async def count_active_jobs(self, queues: list[str]) -> int:
        return await _count_active_jobs(self._worker_pool, self._sql, queues)

    async def count_pending_jobs_by_queue(self, queues: list[str]) -> dict[str, int]:
        return await _count_pending_jobs_by_queue(self._worker_pool, self._sql, queues)

    async def count_pending_children_by_queue(self, parent_id: JobId) -> dict[str, int]:
        return await _count_pending_children_by_queue(self._worker_pool, self._sql, parent_id)

    async def get_actor_max_pending(self) -> dict[str, int | None]:
        return await _get_actor_max_pending(self._worker_pool, self._sql)

    async def get_actor_queues(self) -> dict[str, str]:
        return await _get_actor_queues(self._worker_pool, self._sql)

    async def get_actor_snapshots(self) -> dict[str, ActorSnapshot]:
        return await _get_actor_snapshots(self._worker_pool, self._sql)

    async def has_active_descendants(
        self,
        root_job_id: JobId,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> bool:
        """Report whether any descendant of ``root_job_id`` is still live (see
        ``Backend.has_active_descendants``).

        The deadline is validated before the pool is touched, so a bad
        ``timeout`` raises :class:`ValueError` without acquiring a connection.
        """
        validate_has_active_descendants_bounds(timeout=timeout)
        return await _has_active_descendants(
            self._worker_pool,
            self._sql,
            root_job_id,
            timeout=timeout,
            acquire_timeout=timeout,
        )

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> QueueSummary:
        """Read a bounded snapshot of the live queue backlog (see
        ``Backend.queue_summary``).

        Bounds are validated before the pool is touched, so a bad ``limit``
        or ``timeout`` raises :class:`ValueError` without acquiring a
        connection.
        """
        validate_queue_summary_bounds(limit=limit, timeout=timeout)
        return await _queue_summary(self._worker_pool, self._sql, limit=limit, timeout=timeout)

    async def list_workers(
        self,
        *,
        liveness_seconds: int = 30,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> WorkerFleetSummary:
        """Read a bounded snapshot of the registered worker fleet (see
        ``Backend.list_workers``).

        Bounds are validated before the pool is touched, so a bad
        ``liveness_seconds``, ``limit`` or ``timeout`` raises
        :class:`ValueError` without acquiring a connection.
        """
        validate_list_workers_bounds(
            liveness_seconds=liveness_seconds, limit=limit, timeout=timeout
        )
        return await _list_workers(
            self._worker_pool,
            self._sql,
            liveness_seconds=liveness_seconds,
            limit=limit,
            timeout=timeout,
        )

    # ── NOTIFY hook ─────────────────────────────────────────────────────

    def subscribe_wake(
        self, queues: Iterable[str] | None = None
    ) -> AsyncContextManager[asyncio.Event]:
        """Subscribe to dispatchable-work wakes, optionally scoped by queue.

        ``queues=None`` (or an empty set) wakes on every notification, the
        historical contract. A queue set wakes when the payload's routing
        queue (from an insert trigger, a scheduled promotion, or the COPY
        batch fixup) is served by this subscriber, or when the payload is
        empty (lock-expiry reclaim and admin retry, where re-pended rows
        follow the actor's current assignment rather than a retained queue
        label, an older producer or trigger in a rolling deploy, a manual
        wake, or a reconnect backfill's simulated wake).

        Returns a :class:`~taskq.queue_capacity.QueueWakeSignal` (an
        ``asyncio.Event`` subclass) so budgeted dispatchers can distinguish
        targeted queue wakes from broadcast wakes while plain ``asyncio.Event``
        callers stay unchanged.
        """
        event = QueueWakeSignal()
        # A bare str satisfies Iterable[str] and would char-split into a
        # nonsense set ('reports' -> {'r','e',...}), silently falling the
        # subscriber back to poll cadence: single strings are the whole set.
        queue_set = (
            frozenset({queues})
            if isinstance(queues, str)
            else (frozenset(queues) if queues else None)
        )
        return _SubscriberContext(
            event,
            self._wake_subscribers,
            self._wake_lock,
            queue_registry=self._wake_queues,
            queues=queue_set,
        )

    def subscribe_cancel_wake(self) -> AsyncContextManager[asyncio.Event]:
        event = asyncio.Event()
        return _SubscriberContext(event, self._cancel_subscribers, self._cancel_lock)

    def subscribe_leader_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Subscribe to the leader's resign broadcast (see ``leader_wake_channel``).

        The election loop uses this to re-run the fenced elect immediately
        when a peer resigns, rather than waiting for the next heartbeat
        tick. The wake is a hint: nothing here promises delivery, the
        tick cadence is the guarantee.
        """
        event = asyncio.Event()
        return _SubscriberContext(event, self._leader_wake_subscribers, self._leader_wake_lock)

    def subscribe_wf_emit_capacity(self) -> AsyncContextManager[asyncio.Event]:
        """Subscribe to the #718 emit-capacity notifications (see
        ``wf_emit_capacity_channel``).

        The maintenance leader's drain loop uses this to run the global
        pending-intent drain immediately when a terminal/park event crossed
        the threshold, rather than waiting for the sweep interval. The
        notification is a hint: durable intents are the authority, and the
        sweep table's periodic selection is the loss bound. Only the leader
        subscribes — the registry's membership is the leadership gate.
        """
        event = asyncio.Event()
        return _SubscriberContext(
            event, self._wf_emit_capacity_subscribers, self._wf_emit_capacity_lock
        )

    def subscribe_queue_control_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Subscribe to queue-configuration changes (see ``queue_control_channel``).

        The worker's queue-cap refresh loop uses this to re-read
        ``queues.max_concurrent`` the moment an operator (or a raw SQL edit)
        changes it, instead of waiting out its fallback poll. The wake is a
        hint: the refresh re-reads the table, and the leader's
        ``leader.queue_caps`` backstop reconciles drift no notification
        announced.
        """
        event = asyncio.Event()
        return _SubscriberContext(event, self._queue_control_subscribers, self._queue_control_lock)

    # ── Schedule crud ────────────────────────────────────────────────────

    async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord:
        return await _create_schedule(
            self._worker_pool,
            self._schedule_sql,
            args,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def converge_schedule(self, args: ScheduleCreateArgs) -> ScheduleConvergenceResult:
        return await _converge_schedule(
            self._worker_pool,
            self._schedule_sql,
            args,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> list[ScheduleRecord]:
        return await _list_schedules(
            self._worker_pool,
            self._schedule_sql,
            actor=actor,
            enabled=enabled,
            disabled_by=disabled_by,
            limit=limit,
            cursor=cursor,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def get_schedule_by_name(self, actor: str, name: str = "") -> ScheduleRecord | None:
        actor, name = validate_schedule_key(actor, name)
        return await _get_schedule_by_name(
            self._worker_pool,
            self._schedule_sql,
            actor,
            name,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def update_schedule(
        self,
        schedule_id: UUID,
        args: ScheduleUpdateArgs,
    ) -> ScheduleRecord:
        return await _update_schedule(
            self._worker_pool,
            self._schedule_sql,
            schedule_id,
            args,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def delete_schedule(self, schedule_id: UUID) -> None:
        await _delete_schedule(
            self._worker_pool,
            self._schedule_sql,
            schedule_id,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def delete_schedule_by_name(self, actor: str, name: str = "") -> bool:
        actor, name = validate_schedule_key(actor, name)
        return await _delete_schedule_by_name(
            self._worker_pool,
            self._schedule_sql,
            actor,
            name,
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    def _schedule_drain_statement_timeout_ms(self) -> int:
        return int(self._deps.settings.schedule_drain_statement_timeout_ms)

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        return await _disable_schedules_for_actors(
            self._worker_pool,
            self._schedule_sql,
            actors,
            batch_size=batch_size,
            statement_timeout_ms=self._schedule_drain_statement_timeout_ms(),
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        return await _recover_auto_disabled_schedules(
            self._worker_pool,
            self._schedule_sql,
            actors,
            names=names,
            batch_size=batch_size,
            statement_timeout_ms=self._schedule_drain_statement_timeout_ms(),
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    async def prune_orphan_schedules(
        self,
        declared: Collection[tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        return await _prune_orphan_schedules(
            self._worker_pool,
            self._schedule_sql,
            declared,
            owned_actors=owned_actors,
            removed_actors=removed_actors,
            batch_size=batch_size,
            statement_timeout_ms=self._schedule_drain_statement_timeout_ms(),
            acquire_timeout=self._deps.settings.dispatcher_command_timeout,
        )

    # ── Batch operations ──────────────────────────────────────────────

    async def enqueue_batch_atomic(
        self,
        items: Iterable[EnqueueArgs],
        *,
        batch_id: UUID,
        batch_row: BatchRow | None,
        finalizer_args: EnqueueArgs | None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        connection: ConnLike | None = None,
    ) -> list[JobRow]:
        return await _enqueue_batch_atomic(
            self._worker_pool,
            self._schema_name,
            self._sql,
            self._batch_sql,
            items,
            batch_id=batch_id,
            batch_row=batch_row,
            finalizer_args=finalizer_args,
            chunk_size=chunk_size,
            connection=connection,
        )

    async def create_batch(
        self,
        batch_id: UUID,
        queue: str,
        expected_size: int,
        failure_threshold: int | None,
        finalizer_job_id: UUID | None,
        originating_actor: str | None,
        *,
        connection: ConnLike | None = None,
    ) -> None:
        if connection is not None:
            await _create_batch(
                connection,
                self._batch_sql,
                batch_id,
                queue,
                expected_size,
                failure_threshold,
                finalizer_job_id,
                originating_actor,
            )
        else:
            async with _bounded_checkout(self._worker_pool, "create_batch") as conn:
                await _create_batch(
                    conn,
                    self._batch_sql,
                    batch_id,
                    queue,
                    expected_size,
                    failure_threshold,
                    finalizer_job_id,
                    originating_actor,
                )

    async def increment_batch_failures(
        self,
        batch_id: UUID,
        *,
        connection: ConnLike | None = None,
    ) -> tuple[int, int | None, int]:
        if connection is not None:
            return await _increment_batch_failures(connection, self._batch_sql, batch_id)
        async with _bounded_checkout(self._worker_pool, "increment_batch_failures") as conn:
            return await _increment_batch_failures(conn, self._batch_sql, batch_id)

    async def reset_batch_failures(
        self,
        batch_id: UUID,
        *,
        connection: ConnLike | None = None,
    ) -> int:
        if connection is not None:
            return await _reset_batch_failures(connection, self._batch_sql, batch_id)
        async with _bounded_checkout(self._worker_pool, "reset_batch_failures") as conn:
            return await _reset_batch_failures(conn, self._batch_sql, batch_id)

    async def abort_batch(
        self,
        batch_id: UUID,
        *,
        connection: ConnLike | None = None,
    ) -> int:
        if connection is not None:
            return await _abort_batch(connection, self._batch_sql, batch_id)
        # No outer transaction here: _abort_batch drains the member set
        # as bounded, self-committed pages (each with its own
        # statement_timeout and deadlock retry), and wrapping the drain
        # in one transaction would re-create the whole-member write set
        # the drain exists to bound.
        async with _bounded_checkout(self._worker_pool, "abort_batch") as conn:
            return await _abort_batch(conn, self._batch_sql, batch_id)

    async def complete_batch(
        self,
        batch_id: UUID,
        *,
        connection: ConnLike | None = None,
    ) -> bool:
        """Arbitrate the batch's completion; return whether the caller owes
        the batch one post-commit completion re-arbitration.

        The reissue is owed only on the transactional-caller shape: the
        attempt gated out at the tail-shape probe while riding
        *connection*'s still-open transaction, so the caller's own
        terminal write is uncommitted and no attempt inside that
        transaction can ever be ordered after its commit. Without the
        reissue a burst-shaped drain (every member's gate probe sees more
        open members than the tail bound -- a 17+-member batch whose
        terminal writes overlap) or a writer whose commit outlives every
        peer's completion statement leaves the all-terminal batch
        'active' with no attempt left to land -- the lost-wakeup hole the
        counter reset's old unconditional row write papered over. The
        caller honors it by calling ``complete_batch(batch_id)`` again
        (no ``connection=``) after its transaction has ended: that
        attempt's snapshot postdates every commit, its probe sees zero
        open members, and it lands. Autonomous callers (no open
        transaction -- the consumer's hook runs after
        ``consume_one_job``'s transaction has committed) are never
        ordered behind their own commit, so they are never owed one.
        """
        if connection is not None:
            arbitrated = await _complete_batch(connection, self._batch_sql, batch_id)
            return not arbitrated and connection.is_in_transaction()
        async with _bounded_checkout(self._worker_pool, "complete_batch") as conn:
            await _complete_batch(conn, self._batch_sql, batch_id)
            return False

    async def get_batch(self, batch_id: UUID) -> BatchRow | None:
        async with _bounded_checkout(self._worker_pool, "get_batch") as conn:
            return await _get_batch(conn, self._batch_sql, batch_id)

    async def lookup_batch(
        self,
        batch_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> BatchLookup:
        """Report what retained evidence exists for ``batch_id`` (see
        ``Backend.lookup_batch``).

        Bounds are validated before the pool is touched, so a bad ``timeout``
        raises :class:`ValueError` without acquiring a connection.
        """
        validate_batch_lookup_bounds(timeout=timeout)
        return await _lookup_batch(self._worker_pool, self._batch_sql, batch_id, timeout=timeout)

    async def list_batches(
        self,
        filter: BatchFilter,
    ) -> list[tuple[BatchRow, BatchCounts]]:
        async with _bounded_checkout(self._worker_pool, "list_batches") as conn:
            return await _list_batches(conn, self._batch_sql, filter)

    async def count_batch_non_terminal(
        self,
        batch_id: UUID,
        *,
        connection: ConnLike | None = None,
    ) -> int:
        if connection is not None:
            return await _count_batch_non_terminal(connection, self._batch_sql, batch_id)
        async with _bounded_checkout(self._worker_pool, "count_batch_non_terminal") as conn:
            return await _count_batch_non_terminal(conn, self._batch_sql, batch_id)

    async def prune_old_batches(
        self,
        cutoff: datetime,
        *,
        drain_gate: Callable[[], bool] | None = None,
        acquire_timeout: float | None = None,
        statement_timeout_ms: int | None = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
        batch_size: int = DEFAULT_CHUNK_SIZE,
    ) -> int:
        started = time.monotonic()
        try:
            async with _bounded_checkout(
                self._worker_pool,
                "prune_old_batches",
                acquire_timeout=acquire_timeout,
            ) as conn:
                return await _prune_old_batches(
                    conn,
                    self._batch_sql,
                    cutoff,
                    drain_gate=drain_gate,
                    statement_timeout_ms=statement_timeout_ms,
                    batch_size=batch_size,
                )
        finally:
            # Checkout failures never reach the batch helper, so the public
            # boundary owns the duration sample for every outcome.
            record_sweep_duration("batch_prune", (time.monotonic() - started) * 1000.0)

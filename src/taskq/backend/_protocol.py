"""Backend protocol, data carriers, and protocol version constant.

Defines the :class:`Backend` protocol that both :class:`PostgresBackend`
(production) and :class:`InMemoryBackend` (tests) must satisfy, along with
the frozen dataclass carriers that cross the protocol boundary.

This submodule exists so that concrete backend implementations (e.g.
``taskq.backend.postgres``) can import the protocol and carriers without
creating a circular dependency through the re-export boundary in
``taskq.backend.__init__``.
"""

import asyncio
import math
import re
import warnings
from collections.abc import Callable, Collection, Container, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager as AsyncContextManager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, IntEnum
from typing import (
    TYPE_CHECKING,
    Annotated,
    ClassVar,
    Final,
    Literal,
    NewType,
    Protocol,
    cast,
    get_args,
    runtime_checkable,
)
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

if TYPE_CHECKING:
    import asyncpg
    from asyncpg.pool import PoolConnectionProxy

    from taskq.backend._pg_capabilities import PgCapabilities

    type ConnLike = asyncpg.Connection | PoolConnectionProxy  # pyright: ignore[reportUnusedImport]  # Why: PoolConnectionProxy is only used in the type alias; pyright may not see it

else:
    type ConnLike = object  # pyright: ignore[reportInvalidTypeForm]  # Why: runtime fallback, asyncpg is TYPE_CHECKING-only to avoid transitive import

from pydantic import AfterValidator, BaseModel, ConfigDict

from taskq._json import check_no_nul_str
from taskq._query import InvalidQueryError
from taskq.constants import (
    ADMIN_SNOOZE_MAX_SECONDS,
    DEAD_LETTER_DEPTH_SAMPLE_CAP,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_EVENT_POLL_LIMIT,
    DEFAULT_EVENT_VISIBILITY_DELAY,
    DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
    DEFAULT_RECLAIM_POLL_LIMIT,
    DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    MIN_DEFERRAL_INTERVAL,
    check_max_attempts_domain,
    check_priority_domain,
    validate_positive,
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
from taskq.exceptions import MaxPendingExceededError
from taskq.queue_capacity import BudgetedDispatchState, QueueCapacityBudgets

__all__ = [
    "BACKEND_PROTOCOL_VERSION",
    "CRON_OVERLAPS",
    "CRON_SCHEDULE_OWNERS",
    "DEFAULT_QUEUE_MODE",
    "DEFAULT_UNIQUE_STATES",
    "DST_STRATEGIES",
    "EVENT_KIND_CANCEL_REQUEST",
    "EVENT_KIND_DECISION",
    "EVENT_KIND_HEARTBEAT_MISS",
    "EVENT_KIND_PROGRESS",
    "EVENT_KIND_STATE_CHANGE",
    "JOB_STATUS_VALUES",
    "OPERATOR_SNOOZE_REFUSAL_VALUES",
    "QUEUE_MODES",
    "SNOOZE_OUTCOME_VALUES",
    "ActorSnapshot",
    "AttemptOutcome",
    "AttemptRow",
    "Backend",
    "BackendDeps",
    "BatchCounts",
    "BatchFilter",
    "BatchFound",
    "BatchLookup",
    "BatchMembersRetained",
    "BatchNotRetained",
    "BatchRow",
    "BatchStatus",
    "BulkCancelResult",
    "CancelFlag",
    "CancelPhase",
    "CronOverlap",
    "CronScheduleOwner",
    "DenialReason",
    "DstStrategy",
    "EnqueueArgs",
    "ErrorInfo",
    "EventBatch",
    "EventKind",
    "EventRow",
    "IdempotencyKey",
    "IdentityKey",
    "JobFilter",
    "JobId",
    "JobPage",
    "JobRow",
    "JobSortField",
    "JobStatus",
    "LongRunningJobEventsWriter",
    "OperatorSnoozeRefusal",
    "OperatorSnoozeResult",
    "OrphanSchedulePruneScope",
    "QueueDepthSummary",
    "QueueMode",
    "QueueName",
    "QueueSummary",
    "RateLimitBackend",
    "RetryKind",
    "ScheduleConvergenceResult",
    "ScheduleCreateArgs",
    "ScheduleDisabledBy",
    "ScheduleListArgs",
    "ScheduleRecord",
    "ScheduleUpdateArgs",
    "SnoozeOutcome",
    "SqlOutcomeBranch",
    "WorkerFleetSummary",
    "WorkerInfo",
    "initial_schedule_disabled_by",
    "normalize_event_job_id_filter",
    "normalize_event_string_filter",
    "normalize_orphan_schedule_prune_scope",
    "normalize_schedule_text_collection",
    "parse_batch_status",
    "parse_cancel_phase",
    "parse_outcome_branch",
    "parse_retry_kind",
    "validate_batch_lookup_bounds",
    "validate_cron_expr",
    "validate_cron_overlap",
    "validate_cron_owner",
    "validate_dead_letter_summary_bounds",
    "validate_denial_reason",
    "validate_dst_strategy",
    "validate_event_poll_bounds",
    "validate_event_visibility_delay",
    "validate_has_active_descendants_bounds",
    "validate_idempotency_pairing",
    "validate_list_workers_bounds",
    "validate_operator_snooze_delay",
    "validate_queue_summary_bounds",
    "validate_schedule_definition_fields",
    "validate_schedule_key",
    "validate_schedule_list_args",
    "validate_snooze_outcome",
    "validate_timezone",
    "validate_unique_for",
    "validate_unique_states",
]

# ── Protocol version ───────────────────────────────────────────────────
# Bump rule: increment when a change alters an existing protocol member's
# observable contract such that an implementation written against the
# previous version would *silently* misbehave (wrong results, ignored
# inputs) instead of failing loudly.  Purely additive changes an old
# implementation can ignore without producing incorrect behaviour do not
# require a bump.  See docs/architecture.md §Backend protocol.
# v5: mark_succeeded, mark_succeeded_with_conn, and
#     mark_cancelled return the JobRow their write produced, or None when
#     fenced out. A v4 implementation's True would otherwise reach a
#     lifecycle hook as though it were the terminal row - silent drift.
#     EnqueueArgs gained trailing defaulted `queue_override`, and the storage
#     layers (single/batch/COPY insert, archive mirror, DLQ clone) persist it.
#     A v4 implementation accepts the same args object but ignores
#     `queue_override`, silently routing a durable override by the actor's
#     assignment instead of the pinned target. The jobs placement fence also
#     refuses placements into a retiring queue with QueueRetiringError; a v4
#     backend has no retirement concept and would accept them.
#     set_queue_retiring and retiring_queues added (required), the per-queue
#     retirement seam mirroring set_queue_paused/paused_queues: a pre-v5
#     implementation lacks both methods, and a caller gating placements on a
#     queue's retirement raises AttributeError (loud) rather than silently
#     placing work into a deliberately closed queue.
#     list_schedules gained keyword-only `disabled_by`, `limit`, and `cursor`
#     and a deterministic `ORDER BY id ASC` keyset contract (exclusive
#     `id > cursor`, `LIMIT`, filters composed with AND). The client forwards
#     the three new keywords unconditionally, so a pre-v5 custom backend fails
#     loudly with TypeError on its first listing instead of silently returning
#     unordered or unfiltered rows (the same no-bump precedent as v3's
#     `enqueue_batch_atomic`).
# v4: ScheduleCreateArgs, ScheduleUpdateArgs, and
#     ScheduleRecord gained `overlap`; create_schedule, converge_schedule,
#     and update_schedule persist and return it, with update's `overlap`
#     nullable to leave it unchanged. A v3 implementation accepts the same
#     args object without error but never reads `overlap`, so a caller
#     opting into "skip" reports success while every fire keeps enqueuing
#     - silent misbehaviour, so the version bumps to 4.
#     lookup_batch added (required), the bounded three-way batch read. An
#     implementation predating it lacks the method, so a caller raises
#     AttributeError (loud, not silent) instead of reading a missing batch
#     as not retained; the additive fold stays in the same v4 contract.
# v3 (shipped; "unreleased" below refers to its pre-release assembly): list_jobs,
#     JobFilter.status widened to accept a sequence
#     and the `active` meta-filter was added; a v2 implementation returns
#     wrong rows for both shapes without erroring. get_actor_max_pending
#     added (required), a v2 implementation lacks the method, and the
#     client capacity cache's fail-open would otherwise swallow the
#     AttributeError and silently enforce code literals forever.
#     mark_succeeded / mark_succeeded_with_conn gained the
#     `fallback_result_ttl` keyword, without it a v2 implementation
#     keeps the enqueue-pinned result_expires_at when the stored
#     result_ttl is cleared, silently expiring results at completion.
#     mark_succeeded / mark_succeeded_with_conn also gained the
#     `result_bytes` keyword, the result's orjson encoding, produced
#     once by the worker consumer. An implementation that ignores it
#     stores a NULL result (and NULL result_size_bytes) for every
#     consumer-completed job, silently; it must bind
#     result_bytes.decode("utf-8") and store
#     result_size_bytes = len(result_bytes) when it is given, reject a
#     call passing both result and result_bytes, and NUL-guard the
#     bytes exactly as the dict form is guarded.
#     EnqueueArgs.scheduled_at is now optional, None means immediate
#     and the backend's server stamps/decides it. A v2-era implementation
#     fails loudly on None ('>' not supported between NoneType and
#     datetime at its scheduled_at > now checks) rather than silently
#     misbehaving, so per the bump rule above this is a documented
#     no-bump incompatibility.
#     mark_failed_or_retry's next_scheduled_at (datetime | None) is
#     replaced by retry_delay (timedelta | None), the backend derives
#     scheduled_at, the scheduled/pending status, and the
#     schedule_to_close deadline outcome from its own clock (single
#     arbiter); a v2-era implementation binding a datetime into the
#     interval slot fails loudly at the driver instead of silently
#     misbehaving.
#     list_jobs, every JobFilter.order_by now tie-breaks on `id` in the
#     same direction as its primary column (`created_at DESC, id DESC`,
#     not `id ASC`) and accepts a cursor, whose shape is the ordering's
#     own columns. A v2-era implementation still ordering `id ASC` pages
#     silently wrongly against the new cursor, so this belongs in the
#     same unreleased bump rather than being additive.
#     The vestigial `now` parameters are removed from
#     scheduled_to_pending / deadline_sweep / reclaim_expired_locks and
#     the PostgresBackend.sweep_* statics, PG ignored them (the server
#     clock is the arbiter); an implementation still declaring them fails
#     loudly with TypeError on the call.
#     mark_snoozed's `outcome` parameter is narrowed from AttemptOutcome
#     to SnoozeOutcome ('snoozed' | 'reservation_denied' |
#     'rate_limit_denied' | 'released') and validated at the Python boundary: the
#     five execution outcomes key no arm in the statement, so a caller
#     passing one left PG firing no arm (job stranded 'running', the
#     call returning 'noop') while the in-memory twin silently
#     rescheduled it uncounted.  Both backends now raise ValueError
#     naming the legal set, loud, not silent, so it folds into the
#     unreleased v3 rather than bumping.
#     The non-consuming deferral arms (mark_snoozed's snoozed arm and
#     mark_retry_after's consume_budget=False arm) floor the effective
#     delay at MIN_DEFERRAL_INTERVAL (taskq.constants): a zero-delay
#     deferral reschedules at least that far out instead of parking the
#     job 'pending' at clock_timestamp() at the head of the dispatch
#     order, a claim/refund hot loop monopolising a worker slot.
#     consume_budget=True keeps the raw delay (an immediate consuming
#     retry is a real execution, bounded by the budget it spends).
#     mark_interrupted added (required), the shutdown release primitive:
#     a pre-v3 implementation lacks the method, and the consumer's
#     shutdown routing would otherwise raise AttributeError mid-cancel
#     (loud, not silent), so it folds into the unreleased v3.
#     retry_job now refuses workflow graph nodes and __flow__ roots with
#     WorkflowRetryRequiredError. An older implementation silently re-pends
#     those rows without the workflow root lock, closure reopen, or run-epoch
#     advance, so this existing-member contract change folds into v3 too.
#     set_queue_paused and paused_queues added (required), the per-queue
#     pause seam: a pre-v3 implementation lacks both methods, and a caller
#     gating admission on a pause would raise AttributeError (loud) rather
#     than silently admitting into a deliberately stopped queue.
#     dispatch_batch gained the pause-refusal obligation: it must not claim a
#     row whose queue row has paused_at set. A pre-v3 implementation has no
#     pause concept and keeps claiming, so a queue an operator paused
#     silently drains instead of holding - exactly the silent misbehaviour
#     the bump rule covers.
#     dispatch_batch also gained the claimed_routing_queue projection
#     obligation: each claimed row's claim-time routing queue (the actor's
#     stored assignment for a re-pended assignment_routed row, the row's own
#     queue label otherwise) must be projected into JobRow.claimed_routing_queue.
#     The field defaults to None, so an implementation that skips the
#     projection silently falls worker admission back to the historical
#     label - the moved-actor queue-cap bypass, the same silent-misbehaviour
#     class the bump rule covers.
#     enqueue_batch_atomic gained the optional `connection` keyword and
#     dropped the unused `queue` parameter (the batch row's queue comes
#     from `batch_row.queue`): both are documented no-bump incompatibilities
#     in the unreleased v3 contract. Because JobsClient passes
#     `connection=connection` unconditionally (even when `None`), an older
#     third-party backend passes the version-3 assertion and fails loudly
#     with TypeError on its first managed client batch of any kind;
#     TypeError is the only runtime signal.
#     poll_job_events and latest_event_id added (required), the general
#     job_events cursor. A pre-v3 implementation lacks both, so a consumer
#     call raises AttributeError (loud, not silent). latest_event_id gained
#     the ``visibility_delay`` keyword (defaulting to the backend's own
#     margin) in the same unreleased batch: the startup anchor sits behind
#     the same visibility margin the poll applies, so a late-committing
#     lower id is delivered rather than permanently skipped. EventRow.kind
#     widened from a two-value Literal to the column's own ``text``
#     (EventKind = str) in the same change: a reader written against the old
#     annotation is not misled, it simply knows less about the column than
#     the column allows.
#     queue_summary added (required), the bounded live-queue operational
#     read. A pre-v3 implementation lacks the method, so a caller raises
#     AttributeError (loud, not silent) instead of receiving a fabricated
#     empty snapshot, so it folds into the unreleased v3.
#     list_workers added (required), the bounded worker-fleet operational
#     read. A pre-v3 implementation lacks the method, so a caller raises
#     AttributeError (loud, not silent) instead of receiving a fabricated
#     empty fleet (which would read as "no workers registered" for a
#     healthy fleet), so it folds into the unreleased v3.
#     dead_letter_summary added (required), the bounded open-dead-letter
#     operational read. A pre-v3 implementation lacks the method, so a
#     caller raises AttributeError (loud, not silent) instead of receiving
#     a fabricated empty queue (which would read as "nothing to triage"
#     while a backlog waits), so it folds into the unreleased v3.
#     dispatch_budgeted added (required), the per-queue reserved-slot and
#     elastic-weight dispatch seam. It carries two obligations alongside the
#     shared scheduler contract: every claimed row must project
#     ``JobRow.claimed_routing_queue`` (the actor's stored assignment for a
#     re-pended ``assignment_routed`` row, the row's own ``queue`` label
#     otherwise) so worker occupancy accounting charges the dispatching
#     queue; and a mid-round failure after earlier per-queue claims already
#     committed must raise ``BudgetedDispatchError`` carrying those committed
#     rows so the producer can register or hand them back instead of
#     orphaning claimed jobs. A pre-v3 implementation lacks the method and
#     raises AttributeError when budgets are enabled, while an implementation
#     that omits either obligation silently misaccounts occupancy or strands
#     committed claims, so it folds into the unreleased v3 contract.
#     converge_schedule, disable_schedules_for_actors, and
#     recover_auto_disabled_schedules added (required), the atomic schedule
#     definition convergence and bounded bulk lane-lifecycle seams: a pre-v3
#     implementation lacks them and raises AttributeError when called (loud,
#     not silent). update_schedule gained the atomic timing-recompute and
#     same-value-phase contract: when ScheduleUpdateArgs.next_fire_at is None
#     and at least one of cron_expr, timezone, or dst_strategy is provided,
#     the backend must lock the target row, compare the effective
#     (cron_expr, timezone, dst_strategy) tuple against the stored row, and
#     recompute next_fire_at from its authoritative clock only when that
#     effective tuple actually changed (preserving next_fire_at on same-value
#     updates). An older implementation that ignores timezone/dst_strategy or
#     unconditionally re-phases on same-value updates silently misbehaves, so
#     this existing-member contract change folds into the unreleased v3
#     contract as well.
#     has_active_descendants added (required), the authoritative root-tree
#     liveness read. A pre-v3 implementation lacks the method, so a caller
#     raises AttributeError (loud, not silent) instead of reading a fabricated
#     "tree at rest" and closing a stream while descendants are still live.
#     prune_orphan_schedules added (required), the explicit actor-scoped
#     orphan-schedule prune. A pre-v3 implementation lacks the method and
#     raises AttributeError when called (loud, not silent), so this is an
#     additive fold into the unreleased v3 contract.
#     get_schedule_by_name and delete_schedule_by_name added (required), the
#     O(1) by-key read and delete. A pre-v3 implementation lacks both and
#     raises AttributeError when called (loud, not silent), so they fold into
#     the same unreleased v3 contract.
#     prune_old_batches gained the keyword-only ``drain_gate``,
#     ``acquire_timeout``, ``statement_timeout_ms``, and ``batch_size``
#     arguments, the bounded-drain contract the prune loop now relies on.
#     A v2-era implementation rejects the keywords with a TypeError (loud,
#     not silent), so this additive expansion folds into the unreleased v3
#     contract.
#     BatchMaxPendingExceededError gained the additive ``admitted_rows``
#     field, the rows the admitted items resolved to in admitted-item order.
#     ``enqueue_batch`` must populate it. The COPY path (which returns a row
#     count) and the chunked streaming remap leave it empty because neither
#     returns per-item handles to reconcile. A v2-era implementation leaves
#     it empty too, which a deferred replay reads as a backend contract
#     violation and fails loudly rather than reconciling handles against
#     stale synthetic ids.
BACKEND_PROTOCOL_VERSION: Final[int] = 5

# ── Type aliases (PEP 695) ─────────────────────────────────────────────

type JobStatus = Literal[
    "pending",
    "scheduled",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "crashed",
    "abandoned",
]

# PEP-695 ``type`` aliases are ``TypeAliasType`` objects; ``get_args``
# returns ``()`` on the alias itself, unwrap via ``__value__`` to reach
# the ``Literal[...]`` and enumerate its members at runtime.
JOB_STATUS_VALUES: Final[frozenset[str]] = frozenset(get_args(JobStatus.__value__))
"""Runtime membership set of every :data:`JobStatus` literal value.

Derived from the ``JobStatus`` Literal itself (the canonical declaration)
so validation can never drift from the type.  Used by
:meth:`JobFilter.__post_init__` to reject unknown statuses before they
reach a backend.
"""

DEFAULT_UNIQUE_STATES: Final[tuple[JobStatus, ...]] = (
    "pending",
    "scheduled",
    "running",
    "succeeded",
)
"""Job statuses a ``unique_for`` window matches unless the caller narrows it.

``unique_for`` reads as "at most one job for this identity in this
period", and the reason a caller reaches for it is that the work is not
safe to repeat. ``succeeded`` is therefore in the set: it is the state
that says the work already happened, which is the precise condition the
window exists to detect. Leaving it out would free the identity the
instant the first job completed, so the faster the work succeeds, the
wider the unguarded remainder of the window, and the failure would be
likeliest exactly when the system is healthy.

The other terminal states stay out, and for the mirror-image reason:
``failed``, ``cancelled``, ``crashed`` and ``abandoned`` all mean the
work did NOT happen, so matching them would let one transient failure
suppress every later attempt for the rest of the window.

Callers who want the narrower "block only concurrent execution" rule
spell the three unfinished states explicitly.
"""


def validate_unique_for(value: object, *, what: str) -> timedelta:
    """Validate a dedupe window: a positive ``timedelta``.

    A non-timedelta is refused rather than coerced: ``unique_for`` is compared
    against a server-side interval, so a bare number would silently mean
    something other than what the caller wrote. A zero or negative window can
    never match a row (``created_at`` is in the past), so it is a declaration
    bug, not an "always dedupe" request. Shared by actor declarations, the
    client argument builder, ``EnqueueArgs``, and workflow declarations.
    """
    if not isinstance(value, timedelta):
        raise ValueError(f"{what} must be a datetime.timedelta; got {type(value).__name__}")
    if value <= timedelta(0):
        raise ValueError(
            f"{what} must be a positive window (a job is matched when it was created "
            f"less than this ago); got {value!r}"
        )
    return value


def validate_unique_states(value: object, *, what: str) -> tuple[JobStatus, ...]:
    """Validate a match-state set: a non-empty tuple of known job statuses.

    Every member is checked against the canonical ``JobStatus`` members, so a
    typo'd state is refused at the boundary instead of quietly matching
    nothing (an empty match set would turn the window into a no-op while
    looking armed).
    """
    if not isinstance(value, tuple) or not value:
        raise ValueError(f"{what} must be a non-empty tuple of job statuses; got {value!r}")
    members = cast("tuple[object, ...]", value)
    invalid = [
        state for state in members if not isinstance(state, str) or state not in JOB_STATUS_VALUES
    ]
    if invalid:
        raise ValueError(
            f"{what} names unknown job statuses {invalid!r}; the vocabulary is "
            f"{sorted(JOB_STATUS_VALUES)!r}"
        )
    return cast("tuple[JobStatus, ...]", value)


def validate_idempotency_pairing(
    idempotency_key: str | None,
    idempotency_scope: str | None,
    *,
    where: str = "",
) -> None:
    """Reject a non-empty ``idempotency_scope`` without ``idempotency_key``.

    The composite partial unique index (``jobs_idempotency_scope_key_uniq``,
    ``WHERE idempotency_key IS NOT NULL``) only fires when a key is present,
    so a scope without a key silently disables idempotency while looking
    armed. ``None`` and ``""`` scopes stay valid as the documented
    global/default scope, with or without a key.

    Shared by the client validator (:func:`taskq.client._args.validate_idempotency`,
    which appends the batch ``where`` item-index suffix) and by
    :class:`EnqueueArgs` construction, so the scalar, batch, sub-job, and
    direct-backend paths cannot drift on the rule.
    """
    if not idempotency_scope or idempotency_key is not None:
        return
    raise ValueError(
        f"idempotency_scope{where} requires idempotency_key{where}: "
        "the idempotency unique index only fires when idempotency_key is not null, "
        "so a non-empty idempotency_scope without idempotency_key silently "
        "disables idempotency; pass idempotency_key, or drop idempotency_scope"
    )


type AttemptOutcome = Literal[
    "succeeded",
    "failed",
    "snoozed",
    "cancelled",
    "crashed",
    "scheduled",
    "reservation_denied",
    "rate_limit_denied",
]

type SnoozeOutcome = Literal["snoozed", "reservation_denied", "rate_limit_denied", "released"]
"""The outcomes :meth:`Backend.mark_snoozed`'s statement arms key on.

Why narrower than :data:`AttemptOutcome`: the snooze statement's arms
branch on exactly these four values: ``"snoozed"`` increments
``snooze_count`` (actor-requested deferral), ``"reservation_denied"`` and
``"rate_limit_denied"`` increment ``rate_limit_blocked_count`` (admission
backpressure), and ``"released"`` refunds the claim's attempt increment and
reschedules without touching either counter (unstarted infrastructure or
process-pool capacity releases). The five execution outcomes key no arm:
a caller passing one on a running job left PG firing no arm at all (the row
stranded ``running`` until the lease sweep, the call returning ``"noop"``)
while the in-memory twin silently rescheduled the job with no counter
increment, so the two backends disagreed on the same input. The parameter
carries this alias at every layer (protocol, both terminals, the wrappers,
``FakeBackend``) and :func:`validate_snooze_outcome` rejects anything else at
the Python boundary; PG cannot express a bind-value rejection inside the
statement, so the boundary owns it.
"""

SNOOZE_OUTCOME_VALUES: Final[frozenset[SnoozeOutcome]] = frozenset(
    get_args(SnoozeOutcome.__value__)
)
"""Runtime membership set of every :data:`SnoozeOutcome` literal value.

Derived from the ``SnoozeOutcome`` Literal itself (the canonical
declaration) so the guard's legal set can never drift from the type ,
the same single-source pattern as :data:`JOB_STATUS_VALUES` and
:data:`DST_STRATEGIES`.
"""


def validate_snooze_outcome(outcome: str) -> None:
    """Reject an outcome :meth:`Backend.mark_snoozed` has no arm for.

    Raises :class:`ValueError` naming the legal set and the rejected
    value.  Called by both backends' ``mark_snoozed`` before any state
    is touched, so they fail identically on an illegal outcome whatever
    the job's state, never degrading to the ``"noop"`` a fenced-out
    write would return.
    """
    if outcome not in SNOOZE_OUTCOME_VALUES:
        raise ValueError(
            f"mark_snoozed outcome must be one of {sorted(SNOOZE_OUTCOME_VALUES)}; "
            f"got {outcome!r}, the snooze arms key on exactly these deferral "
            "outcomes; an execution outcome has no arm here"
        )


type DenialReason = Literal["capacity", "unavailable"]
"""Why a denial-class snooze write (:meth:`Backend.mark_snoozed` with a
denial *outcome*) was denied.

``capacity`` is a real saturation denial, the limiter's store answered
and the answer was "full".  The denial is legitimate backpressure about
a job the system chose not to run yet; an operator scaling a bucket on
denial counts is the intended response.

``unavailable`` is the limiter's store failing to answer at all (Redis
unreachable, the PG fallback dead or unwired), infrastructure
backpressure about a job whose actor never executed.

Both reasons take the identical non-consuming path: every denial
carries HTTP-429 semantics, so the claim's attempt increment is
refunded exactly the way an actor-requested ``snoozed`` deferral
refunds it, no terminal arm may fire on budget grounds, and the job
reschedules until capacity frees or its own ``schedule_to_close``
expires.  The reason's only effect is observability: a store-outage
denial stays distinguishable from a saturation denial, so an operator
never answers an outage with more capacity.

Only the consumer's store-failure synthesis site passes ``unavailable``
(explicitly, never inferred from a bucket name); every other caller
rides the ``capacity`` default.
"""

DENIAL_REASON_VALUES: Final[frozenset[DenialReason]] = frozenset(get_args(DenialReason.__value__))
"""Runtime membership set of every :data:`DenialReason` literal value.

Derived from the :data:`DenialReason` Literal itself so the guard's
legal set can never drift from the type, the same single-source
pattern as :data:`SNOOZE_OUTCOME_VALUES`.
"""


def validate_denial_reason(reason: str) -> None:
    """Reject a denial reason :meth:`Backend.mark_snoozed` has no arm for.

    Raises :class:`ValueError` naming the legal set and the rejected
    value.  Called by both backends' ``mark_snoozed`` beside
    :func:`validate_snooze_outcome`, before any state is touched: PG
    cannot reject an unknown bind value inside the statement, so the
    Python boundary owns the check, and an illegal reason must not
    silently degrade to one arm's semantics.
    """
    if reason not in DENIAL_REASON_VALUES:
        raise ValueError(
            f"mark_snoozed denial_reason must be one of {sorted(DENIAL_REASON_VALUES)}; "
            f"got {reason!r}, 'capacity' is a saturation denial (the store "
            "answered 'full'), 'unavailable' is the store failing to answer; "
            "both are non-consuming and non-terminal, the reason only keeps "
            "the two causes distinguishable on the row"
        )


type OperatorSnoozeRefusal = Literal[
    "not_found",
    "terminal",
    "running",
    "workflow",
    "deps_pending",
    "cancelling",
    "deadline",
    "already_deferred_later",
    "stale_state",
]
"""Why an operator snooze (:meth:`Backend.snooze_job`) wrote nothing.

A refusal is an answer, not an error: the row was inspected under its own
lock and one of the eligibility conditions did not hold, so the operator
learns which door closed instead of reading a silent no-op. The order below
is the precedence both backends apply, so a row failing several conditions
always reports the same one:

``not_found``
    No live ``jobs`` row carries the id. An archived job has finished and is
    not a schedulable unit, so it reports this refusal rather than a
    terminal-state one.
``terminal``
    The job already finished; a finished job is not a schedulable unit.
``running``
    An attempt is live. Deferring it would race the executing attempt's own
    terminal write, so a running job defers through the actor's ``Snooze``
    or the cooperative cancel, never here.
``deps_pending``
    A join-wait row: upstream results the row is waiting on are still
    outstanding, and the workflow engine wakes it, not a timer. Reported ahead
    of ``workflow`` because it names the more specific reason a row that is
    also workflow-owned cannot be deferred on a clock.
``workflow``
    A workflow graph node or a ``__flow__`` root. Those rows are scheduled by
    the workflow engine against its step ledger, so a generic re-schedule
    would strand the run (the same ownership partition a generic cancel and
    retry honour).
``cancelling``
    A cancel request is in flight (``cancel_phase`` non-zero or
    ``cancel_requested_at`` set). Operator intent to cancel outranks
    operator intent to defer; the deferral would launder the request.
``deadline``
    The deferral target lands beyond the row's ``schedule_to_close``. A
    deferral past the deadline would be failed by the next deadline sweep,
    so it is refused up front instead of reporting a success the sweep
    undoes.
``already_deferred_later``
    The row is already ``scheduled`` at or after the requested instant. The
    deferral is monotonic: it only ever moves a job later, never earlier, so
    this refusal writes nothing and reports the row's current instant.
``stale_state``
    The guarded write matched no row even though the classification found
    none of the conditions above. Only the statement's own deferral-window
    guard can produce that, and the Python boundary has already rejected
    every value it could refuse, so nothing in normal operation reaches it.
    It exists so a caller that bypassed the boundary is reported, never
    dressed as a success.
"""


OPERATOR_SNOOZE_REFUSAL_VALUES: Final[frozenset[OperatorSnoozeRefusal]] = frozenset(
    get_args(OperatorSnoozeRefusal.__value__)
)
"""Runtime membership set of every :data:`OperatorSnoozeRefusal` literal value.

Derived from the Literal itself (the canonical declaration), the same
single-source pattern as :data:`SNOOZE_OUTCOME_VALUES`: the PostgreSQL
statement returns its verdict as a text label, and the backend narrows that
label through this set so a typo in the CASE raises loudly instead of
labelling a refusal with a value no caller handles.
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class ActorSnapshot:
    """One actor's folded ``actor_config`` row, read as a single snapshot.

    ``None`` means the stored column is SQL ``NULL`` (unsynced, cleared, or a
    legacy bare-name seed), distinct from authoritative ``max_pending = 0``,
    ``default_priority = 0`` and ``actor_tags = ()``.
    """

    queue: str
    max_pending: int | None = None
    default_priority: int | None = None
    actor_tags: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class OperatorSnoozeResult:
    """Outcome of an operator snooze (``snooze_job`` / ``snooze_job_with_conn``).

    ``refusal`` is the single source of truth: ``None`` means the deferral
    landed (see :attr:`applied`), anything else names why nothing was
    written, from the closed :data:`OperatorSnoozeRefusal` set.

    ``scheduled_at`` is the deferral target after the write when it landed,
    and the row's current ``scheduled_at`` for the
    ``already_deferred_later`` refusal (the operator needs to know where the
    job is already set to run). Every other refusal carries ``None``: a
    finished or workflow-owned row has no deferral target to report.

    Deliberately distinct from :data:`SnoozeOutcome`, which is the actor
    surface's verdict on a running attempt: this is an operator action on a
    queued job, and collapsing the two would let an operator verb silently
    gain the actor's attempt-counter semantics.
    """

    refusal: OperatorSnoozeRefusal | None = None
    scheduled_at: datetime | None = None

    @property
    def applied(self) -> bool:
        """Whether the deferral was written.

        Derived from :attr:`refusal` rather than stored beside it, so the two
        can never disagree about whether a job was rescheduled.
        """
        return self.refusal is None


def validate_operator_snooze_delay(delay_seconds: int) -> None:
    """Reject an operator snooze delay outside the supported window.

    The window is one second (the non-consuming deferral floor every
    deferral obeys, :data:`taskq.constants.MIN_DEFERRAL_INTERVAL`) to
    :data:`taskq.constants.ADMIN_SNOOZE_MAX_SECONDS`. Raises
    :class:`ValueError` naming both bounds and the rejected value; no
    clamping, because a caller asking for zero or for a decade of deferral
    has a bug, and silently landing something else hides it. Called by both
    backends' snooze seams before any state is touched, so a direct backend
    caller gets the same loud refusal the HTTP boundary gives.
    """
    if isinstance(delay_seconds, bool) or not isinstance(delay_seconds, int):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a bool or non-int; the annotation cannot enforce the Python boundary this guard exists for.
        raise ValueError(f"operator snooze delay must be an int, got {delay_seconds!r}")
    minimum = int(MIN_DEFERRAL_INTERVAL.total_seconds())
    if not minimum <= delay_seconds <= ADMIN_SNOOZE_MAX_SECONDS:
        raise ValueError(
            f"operator snooze delay must be between {minimum} and "
            f"{ADMIN_SNOOZE_MAX_SECONDS} seconds; got {delay_seconds!r}"
        )


type RetryKind = Literal["transient", "indefinite", "non_retryable"]
"""Closed set of retry tiers.

Why ``Literal`` and not an ``Enum``: serialization round-trips through
``model_dump(mode="json")`` produce plain strings without
``use_enum_values`` configuration; pyright exhaustive matching works
identically for either; no ``.value`` access required at call sites.
"""

type QueueMode = Literal["strict_fifo", "round_robin"]

QUEUE_MODES: Final[tuple[QueueMode, ...]] = get_args(QueueMode.__value__)
"""Every :data:`QueueMode` value, in the order operators read them.

The tuple (not a set) is the single source of truth the queue-mode write
validation and the CLI's ``--mode`` help both consult, so a mode added to the
Literal cannot be silently rejected by one and accepted by another, and the
documented order stays stable.
"""

DEFAULT_QUEUE_MODE: Final[QueueMode] = "strict_fifo"
"""The mode a queue has when it has no ``queues`` row at all.

Must match the column default in 01.00.00_01_pre_initial.sql and the
fallback in ``taskq.backend._dispatch._resolve_queue_states_by_queue``; a
queue with no row runs strict FIFO and carries no cap.
"""

type RateLimitBackend = Literal["redis", "postgres", "memory"]

type DstStrategy = Literal["skip", "firstof", "allof"]

#: Runtime membership set of every :data:`DstStrategy` literal value, the
#: single source of truth the schedule-write validation
#: (:meth:`ScheduleCreateArgs.__post_init__`) and the row-value coercions
#: (worker cron loop, admin ops) all consult, so none can drift from the
#: Literal or from each other. Re-exported via :mod:`taskq.cron` (the cron
#: public surface those callers already import from).
#:
#: Why: annotated as ``frozenset[DstStrategy]`` (not ``frozenset[str]``) ,
#: pyright narrows ``raw in DST_STRATEGIES`` to the Literal union only with
#: the parameterised element type, which is what lets the coercion sites
#: assign the checked value without a cast.
DST_STRATEGIES: Final[frozenset[DstStrategy]] = frozenset(get_args(DstStrategy.__value__))

type CronOverlap = Literal["allow", "skip"]
"""How a cron fire behaves while a job from the same schedule is still active.

``"allow"`` (default) enqueues every due fire. ``"skip"`` suppresses a due
fire while at least one job stamped with the same ``cron_schedule_id`` is in
``pending``, ``scheduled``, or ``running``; the fire still advances
``next_fire_at`` without recording a strike or touching failure accounting.
"""

#: Runtime membership set of every :data:`CronOverlap` literal value, the
#: single source of truth the schedule-write validation and storage-row
#: coercions all consult so none can drift from the Literal.
CRON_OVERLAPS: Final[frozenset[CronOverlap]] = frozenset(get_args(CronOverlap.__value__))

type BatchStatus = Literal["active", "complete", "aborted"]
"""Lifecycle status of a batch row in the ``batches`` table."""


type SqlOutcomeBranch = Literal[
    "retried",
    "deadline_failed",
    "snoozed",
    "cancelled",
    "failed",
    "max_attempts_failed",
    "released",
]
"""Closed set of ``outcome_branch`` values the fused terminal statements'
RETURNING arms emit (``backend/_sql_templates.py``).

Why a closed ``Literal`` and not a bare ``str``: the value decides which
observability and return contract a terminal
write reports, and the multi-arm statements emit only a SUBSET of the set
(``mark_retry`` never emits ``"snoozed"``; ``mark_interrupted`` never emits
``"max_attempts_failed"``), so a typo'd arm literal or a renamed branch would
degrade silently into a fall-through arm's semantics. Parsing at the
read site plus pyright's exhaustiveness checking over the union in the
consumers makes a future or renamed arm a compile error instead.
"""


class JobSortField(Enum):
    """Sort ordering for :meth:`Backend.list_jobs` via :attr:`JobFilter.order_by`.

    ``SCHEDULED_AT_ASC`` (and the default ``None``) preserve the canonical
    dispatch-friendly ordering, ``priority DESC, scheduled_at ASC, id ASC`` ,
    so existing ``list_jobs`` callers see no behaviour change.

    ``CREATED_AT_DESC`` and ``FINISHED_AT_DESC`` serve "latest run by business
    key" queries: newest-created first and most-recently-finished first
    (``NULLS last``) respectively.

    Every ordering pages with a cursor.  Each one orders ``id`` *with* its
    primary column rather than against it -- ``created_at DESC, id DESC``,
    not ``created_at DESC, id ASC`` -- which is what makes the page seam a
    single row-wise comparison.  ``id`` is UUIDv7 and therefore
    time-ordered, so running it with a timestamp column reorders nothing
    in practice.  The ordering and the cursor shape it pages with are one
    object, :class:`~taskq.backend._cursor.JobOrdering`; a cursor encodes
    the columns of the ordering it was produced under, so cursors are not
    interchangeable between orderings.
    """

    SCHEDULED_AT_ASC = "scheduled_at_asc"
    CREATED_AT_DESC = "created_at_desc"
    FINISHED_AT_DESC = "finished_at_desc"


class CancelPhase(IntEnum):
    """Phases of cooperative-then-forced cancellation.

    Why ``IntEnum`` and not ``Literal[0, 1, 2]``: the cancel-poll loop
    performs arithmetic comparisons (``db_phase >= 1``,
    ``active.cancel_phase < 2``) that ``Literal[int]`` does not narrow
    correctly under pyright strict. ``IntEnum`` subclasses ``int``, so
    every existing comparison continues to work, while the typed enum
    carries the OTel attribute semantics (``cancel_phase`` attribute on
    transition counters) and prevents bare-int values like ``99`` from
    slipping past the type checker.

    Values ``NONE``, ``COOPERATIVE``, and ``FORCED`` are persistable ,
    they map directly to the PG ``cancel_phase`` column whose check
    constraint is ``BETWEEN 0 and 2``. ``ABANDON_PENDING`` is an
    in-process sentinel only: the cancel-poll loop sets it on
    ``_ActiveJob`` to mark a job as queued for post-transaction
    abandonment. It is never written to PG. Keeping it on the same
    enum lets ``cancel_phase`` stay strongly typed end-to-end.
    """

    NONE = 0
    COOPERATIVE = 1
    FORCED = 2
    ABANDON_PENDING = 3  # in-process sentinel; never persisted to PG


# ── Opaque identifier types ────────────────────────────────────────────

JobId = NewType("JobId", UUID)
"""Opaque job identifier, prevents ``UUID`` mixups across the API."""

IdempotencyKey = NewType("IdempotencyKey", str)
"""Distinguishes idempotency keys from identity keys at call sites."""

IdentityKey = NewType("IdentityKey", str)
"""Distinguishes identity keys from idempotency keys at call sites."""


#: The two halves of the queue-name rule, kept as separate character classes
#: so the pattern and the "which character lost?" diagnostic below are the
#: same rule rather than two copies that can drift apart.
_QUEUE_NAME_FIRST: Final = "[A-Za-z0-9_]"
_QUEUE_NAME_REST: Final = "[A-Za-z0-9_.-]"

#: Character bound for a queue name. ``jobs.queue`` is carried in btree
#: indexes (``(queue, priority desc, scheduled_at)`` and the two composite
#: dispatch probes), and a btree index item caps at
#: :data:`~taskq.constants.BTREE_MAX_ITEM_BYTES` (2704 bytes): an
#: incompressible name past ~2700 bytes fails the jobs INSERT with an
#: opaque ``ProgramLimitExceededError`` ("index row size ... exceeds btree
#: version 4 maximum"), a storage-engine verdict surfaced to
#: ``jobs.enqueue`` with no validation story. 255 characters (the tag
#: bound's precedent, ``MAX_TAG_LENGTH``) bounds the worst case at 4
#: bytes/char to 1020 bytes, so even the composite index's (actor, queue,
#: priority, scheduled_at, id) item fits the limit with room for the actor
#: name's own bound (255) and the fixed-width tail columns.
_QUEUE_NAME_MAX_CHARS: Final = 255

_QUEUE_NAME_RE: Final[re.Pattern[str]] = re.compile(rf"\A{_QUEUE_NAME_FIRST}{_QUEUE_NAME_REST}*\Z")
# \A/\Z, not ^/$: Python's `$` also matches immediately before a trailing
# newline, so "default\n" satisfied ^...$ (see _IDENT_RE's docstring in
# taskq.constants for the full rationale, same trap, same fix).
#
# Why ":" is excluded, this is the essential restriction, not the
# charset's general tidiness. A queue's fleet-wide concurrency cap is
# registered under the flat name
# `f"{QUEUE_CONCURRENCY_PREFIX}{queue}"` (ratelimit/registry.py's
# `queue_concurrency_reservation_name`), where the prefix is the
# `taskq:global:queue:` namespace and ":" is that namespace's segment
# separator. A queue named "foo:eu" would therefore register as
# `taskq:global:queue:foo:eu`, indistinguishable, in a namespace that is
# one flat dict keyed by concrete name, from queue "foo" in an "eu"
# sub-namespace. Two queues could then share (or steal) one cap's slots.
# The same separator ambiguity is why `taskq.ratelimit.refs` rejects a
# keyed `base_name` that derives into this prefix. Keep ":" out.
#
# Why the first character allows a digit, the leading-letter rule was
# copied from `_IDENT_RE` (taskq.constants), where it is essential
# because a Postgres identifier genuinely cannot start with a digit and
# `_IDENT_RE` guards names that are interpolated into SQL as identifiers.
# A queue name is not an identifier: it is always bound as a `$n`
# parameter (jobs.queue, workers.queues, queues.name), and it reaches
# OTel only as a metric *dimension value* (`{"queue": queue}` in
# obs/_otel.py), which carries no such restriction. So "2024-backfill"
# costs nothing and the ban only surprised users.


#: Human-readable form of :data:`_QUEUE_NAME_RE`, quoted in every rejection.
#: "invalid" on its own leaves the operator guessing which character lost --
#: and the ":" ban in particular is surprising enough to need saying, since
#: it is the one exclusion that is about a namespace and not about tidiness.
_QUEUE_NAME_RULE: Final = (
    "a queue name must start with a letter, digit or underscore "
    "and may then contain letters, digits, underscore, dot or hyphen "
    f"({_QUEUE_NAME_FIRST}{_QUEUE_NAME_REST}*); ':' is reserved as the separator "
    "of the 'taskq:global:queue:' reservation namespace"
)

_QUEUE_NAME_FIRST_RE: Final[re.Pattern[str]] = re.compile(_QUEUE_NAME_FIRST)
_QUEUE_NAME_REST_RE: Final[re.Pattern[str]] = re.compile(_QUEUE_NAME_REST)


def _queue_name_offender(v: str) -> str:
    """Name what disqualified *v*, for the tail of the rejection message."""
    if not v:
        return "it is empty"
    if len(v) > _QUEUE_NAME_MAX_CHARS:
        return (
            f"it exceeds {_QUEUE_NAME_MAX_CHARS} characters (got {len(v)}); the name "
            "must fit a btree index item (see _QUEUE_NAME_MAX_CHARS)"
        )
    if not _QUEUE_NAME_FIRST_RE.match(v[0]):
        return f"the first character {v[0]!r} is not allowed there"
    for i, ch in enumerate(v[1:], start=1):
        if not _QUEUE_NAME_REST_RE.match(ch):
            return f"character {ch!r} at position {i} is not allowed"
    # Only reachable if _QUEUE_NAME_RE grows a constraint that is not one of
    # the two character classes it is built from (a length bound, say).
    return "it does not match the allowed pattern"


def _validate_queue_name(v: str) -> str:
    if len(v) > _QUEUE_NAME_MAX_CHARS or not _QUEUE_NAME_RE.match(v):
        # The echoed name is bounded: a rejection for a megabyte name must
        # not itself carry a megabyte of it.
        shown = v if len(v) <= 64 else f"{v[:64]}..."
        raise ValueError(
            f"invalid queue name: {shown!r} -- {_queue_name_offender(v)}. {_QUEUE_NAME_RULE}"
        )
    return v


_RETRY_KINDS: Final[frozenset[str]] = frozenset({"transient", "indefinite", "non_retryable"})


def parse_retry_kind(value: str) -> RetryKind:
    """Convert an untrusted ``str`` (from a PG row) into :data:`RetryKind`.

    Pyright cannot narrow ``str`` to a ``Literal`` union by membership
    test alone; this helper performs the runtime check and returns a
    statically-typed ``RetryKind``. Raises :class:`ValueError` if the
    value is not one of the three allowed kinds, that signals schema
    drift between PG and Python.
    """
    if value not in _RETRY_KINDS:
        raise ValueError(f"unknown retry_kind from backend row: {value!r}")
    # The membership check above is the runtime guarantee; cast expresses
    # the narrowing to pyright without a bare ignore.
    return cast(RetryKind, value)


_OUTCOME_BRANCHES: Final[frozenset[str]] = frozenset(get_args(SqlOutcomeBranch.__value__))


def parse_outcome_branch(value: str) -> SqlOutcomeBranch:
    """Convert an untrusted ``str`` (a fused terminal statement's
    ``outcome_branch`` RETURNING column) into :data:`SqlOutcomeBranch`.

    The :func:`parse_retry_kind` pattern; why the union is closed at all
    is the :data:`SqlOutcomeBranch` type docstring's story, not restated
    here. Raises :class:`ValueError` if the value is not one of the seven
    allowed branches; that signals schema drift between the SQL
    templates and Python.
    """
    if value not in _OUTCOME_BRANCHES:
        raise ValueError(f"unknown outcome_branch from backend row: {value!r}")
    # The membership check above is the runtime guarantee; cast expresses
    # the narrowing to pyright without a bare ignore.
    return cast(SqlOutcomeBranch, value)


def parse_cancel_phase(value: int) -> CancelPhase:
    """Convert an untrusted ``int`` (from a PG row) into :class:`CancelPhase`.

    The PG check constraint ``cancel_phase BETWEEN 0 and 2`` ensures
    only persistable values reach Python; we reject
    :attr:`CancelPhase.ABANDON_PENDING` (3) explicitly because that
    value is an in-process sentinel and must never appear in a row.
    """
    phase = CancelPhase(value)
    if phase is CancelPhase.ABANDON_PENDING:
        raise ValueError(
            f"cancel_phase {value} is an in-process sentinel; PG must never store it",
        )
    return phase


_BATCH_STATUSES: Final[frozenset[str]] = frozenset({"active", "complete", "aborted"})


def parse_batch_status(value: str) -> BatchStatus:
    """Convert an untrusted ``str`` (from a PG row) into :data:`BatchStatus`.

    Pyright cannot narrow ``str`` to a ``Literal`` union by membership
    test alone; this helper performs the runtime check and returns a
    statically-typed ``BatchStatus``. Raises :class:`ValueError` if the
    value is not one of the three allowed statuses, that signals schema
    drift between PG and Python.
    """
    if value not in _BATCH_STATUSES:
        raise ValueError(f"unknown batch status from backend row: {value!r}")
    return cast(BatchStatus, value)


QueueName = Annotated[str, AfterValidator(_validate_queue_name)]
"""Validator alias for queue names, accepts plain ``str`` literals.

Why ``Annotated`` and not ``NewType``: queue names are plain strings
requiring validation, no nominal type because no other ``str`` field
at any call site could be confused with ``queue``. ``Annotated`` gives
runtime validation in Pydantic models without forcing every caller to
wrap literals in ``QueueName("default")``.
"""

# ── Data carriers ──────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class EnqueueArgs:
    """Input struct for :meth:`Backend.enqueue`.  Carries every column the
    caller specifies at enqueue time.  ``scheduled_at=None`` means
    immediate, the backend's server stamps ``now()`` and decides
    ``status``; a non-None value is the caller's explicit absolute intent
    (deprecated cross-domain residue, kept only for explicit scheduling ,
    prefer delay/interval forms where available).

    ``unique_for`` (when set) must be a positive ``timedelta`` and
    ``unique_states`` a non-empty tuple of known ``JobStatus`` values;
    construction refuses invalid dedup terms before any backend write.
    A non-empty ``idempotency_scope`` with ``idempotency_key=None`` is
    refused for the same reason: the composite partial unique index only
    fires when a key is present, so that pair silently disables
    idempotency.
    """

    id: JobId
    actor: str
    queue: str
    payload: dict[str, object]
    max_attempts: int
    retry_kind: RetryKind
    scheduled_at: datetime | None
    payload_schema_ver: int = 1
    priority: int = 0
    max_pending: int | None = None
    schedule_to_close: datetime | None = None
    schedule_to_close_interval: timedelta | None = None
    start_to_close: timedelta | None = None
    heartbeat_timeout: timedelta | None = None
    identity_key: IdentityKey | None = None
    fairness_key: str | None = None
    idempotency_key: IdempotencyKey | None = None
    idempotency_scope: str = ""
    trace_id: str | None = None
    span_id: str | None = None
    result_ttl: timedelta | None = None
    unique_for: timedelta | None = None
    unique_states: tuple[JobStatus, ...] = DEFAULT_UNIQUE_STATES
    metadata: dict[str, object] = field(default_factory=dict[str, object])
    tags: tuple[str, ...] = ()
    # The fan-out ledger: the enqueuing parent's job id, stamped
    # by the client layer from the ambient parent context (the sibling
    # contextvar to the tag-inheritance one, set at worker entry). A
    # plain column in the schema, deliberately no foreign key: an FK
    # would key-share-lock the parent row per child insert and block a
    # retention purge of a parent while children pend. Dangling ids are
    # a defined, harmless state — the pending-children count never joins
    # to the parent row. Default None: a row enqueued outside any parent
    # context (plain enqueue, cron fires) is nobody's child.
    parent_id: JobId | None = None
    # RetryPolicy's backoff-curve scalars, stamped from the actor's live
    # registration at enqueue time (taskq.client._args builds this from
    # ``ref.retry``). Crash/heartbeat reclaim reads these columns to
    # reschedule on the job's own curve instead of a hardcoded flat
    # interval, the reclaim sweep runs on a leader that need not have
    # the actor registered at all, so the row is the only source it can
    # reach. Defaults reproduce RetryPolicy's own field defaults.
    retry_base: timedelta = timedelta(seconds=5)
    retry_cap: timedelta = timedelta(hours=1)
    retry_backoff: Literal["exponential", "linear", "fixed"] = "exponential"
    retry_jitter: float = 0.2
    # Lazy jsonb-encoding memos (backend/_records.payload_jsonb_param and
    # metadata_jsonb_param), never constructor input. compare/repr excluded:
    # a cache must not take part in value identity. __post_init__ resets
    # them, see there for why that is not optional.
    payload_jsonb_memo: str | None = field(default=None, compare=False, repr=False)
    metadata_jsonb_memo: str | None = field(default=None, compare=False, repr=False)
    # Durable routing target: non-NULL pins the row to this queue for the
    # job's life (precedence over both the producer label and a re-pend's
    # actor assignment); NULL keeps today's two-way routing. Trailing
    # default so existing keyword and positional constructions keep
    # compiling and pre-upgrade rows read NULL.
    queue_override: str | None = None

    def __post_init__(self) -> None:
        # Why the memos reset here: ``dataclasses.replace`` feeds every
        # current field value back through __init__, so a memo computed for
        # the previous payload or metadata would ride along onto the
        # replaced struct and re-bind a stale encoding. The memos are
        # call-time caches, so a replace drops them and the next jsonb
        # binding re-encodes from the live fields.
        object.__setattr__(self, "payload_jsonb_memo", None)
        object.__setattr__(self, "metadata_jsonb_memo", None)
        if self.schedule_to_close is not None and self.schedule_to_close_interval is not None:
            raise ValueError(
                "schedule_to_close and schedule_to_close_interval are mutually exclusive; "
                "if both are desired, pass only schedule_to_close (datetime), "
                "the interval form is the actor-declaration default."
            )
        self._check_no_nul_text()
        self._check_column_domains()
        validate_idempotency_pairing(self.idempotency_key, self.idempotency_scope)

    def _check_column_domains(self) -> None:
        """Reject a value outside the domain of the column it lands in.

        Enforced here, at the struct every enqueue path funnels through
        (single, batch, the ``COPY``-based fast batch, the atomic batch,
        and the InMemory mirror), for the same reason the NUL guard below
        is: a producer building the struct directly, a batch helper and
        the clients all inherit one refusal, so no later path can
        reintroduce the gap.

        Without it the two backends disagree at runtime. Postgres refuses
        an out-of-domain smallint with a raw driver error naming a
        constraint or a column, a bare exception no caller has a handler
        for, while the in-memory twin stores the value, so a suite
        validated in memory certifies an enqueue production rejects. The
        negative durations are worse than either: both backends store
        them, and every dispatch of that job is instantly past its own
        deadline. The dedup terms use the shared validators, so a zero or
        negative window and an empty or unknown status set are refused here
        too.
        """
        check_max_attempts_domain(self.max_attempts)
        check_priority_domain(self.priority)
        if self.queue_override is not None:
            _validate_queue_name(self.queue_override)
        if self.unique_for is not None:
            validate_unique_for(self.unique_for, what="unique_for")
        validate_unique_states(self.unique_states, what="unique_states")
        for value, what in (
            (self.start_to_close, "start_to_close"),
            (self.heartbeat_timeout, "heartbeat_timeout"),
            (self.result_ttl, "result_ttl"),
            (self.schedule_to_close_interval, "schedule_to_close_interval"),
            # The stamped backoff curve joins the deadline columns: a
            # negative base or cap feeds the reclaim sweep's delay
            # computation a curve anchored in the past, the same
            # instantly-past-deadline shape the checks above refuse. Zero
            # is accepted here and floored at the reclaim writes (a row
            # stamped by an earlier release carries it), while the
            # RetryPolicy boundary refuses non-positive bases before one
            # can be stamped.
            (self.retry_base, "retry_base"),
            (self.retry_cap, "retry_cap"),
        ):
            if value is not None and value < timedelta(0):
                raise ValueError(f"{what} must not be negative, got {value}")

    def _check_no_nul_text(self) -> None:
        """Reject a NUL (U+0000) in any caller-supplied value bound as text.

        Enforced here, at construction, rather than per enqueue path: every
        path (single, batch, the ``COPY``-based fast batch, the atomic batch,
        and the InMemory mirror) funnels through this struct, so a new path
        cannot reintroduce the gap — each earlier occurrence of this class
        of bug was a path this check had not
        reached.  ``payload`` and ``metadata`` need no check here: they
        transit jsonb via :func:`~taskq.backend._records.jsonb_param`, whose
        :func:`~taskq._json.dumps_jsonb_str` rejects a NUL anywhere in the
        structure.

        Postgres rejects a NUL in ``text`` with
        ``CharacterNotInRepertoireError`` (SQLSTATE 22021), a
        ``PostgresError`` subclass that
        ``worker._handlers._TERMINAL_WRITE_INFRA_EXCEPTIONS`` reads as
        transient infrastructure failure, so an unguarded NUL retries
        forever instead of failing.  ``ValueError`` here keeps that
        classification honest.
        """
        check_no_nul_str(self.actor, what="actor")
        check_no_nul_str(self.queue, what="queue")
        if self.queue_override is not None:
            check_no_nul_str(self.queue_override, what="queue_override")
        check_no_nul_str(self.idempotency_scope, what="idempotency_scope")
        for value, what in (
            (self.identity_key, "identity_key"),
            (self.fairness_key, "fairness_key"),
            (self.idempotency_key, "idempotency_key"),
            (self.trace_id, "trace_id"),
            (self.span_id, "span_id"),
        ):
            if value is not None:
                check_no_nul_str(value, what=what)
        for tag in self.tags:
            check_no_nul_str(tag, what="tag")


def batch_cap_groups(args_list: list[EnqueueArgs]) -> dict[str, tuple[int, int]]:
    """Group carried ``max_pending`` caps per actor: actor -> (item count, cap).

    Items without a cap are invisible to backpressure. When one batch
    carries different caps for one actor (mixed direct-backend use, the
    clients resolve a single effective cap per actor), the strictest wins:
    admitting up to a looser cap would violate the tighter one. Pure
    function over the args; lives here (not in the PG bulk path) so the
    in-memory mirror, which must not import driver-bound modules ,
    enforces the identical grouping.
    """
    counts: dict[str, int] = {}
    caps: dict[str, int] = {}
    for args in args_list:
        if args.max_pending is None:
            continue
        counts[args.actor] = counts.get(args.actor, 0) + 1
        cap = args.max_pending
        if args.actor not in caps or cap < caps[args.actor]:
            caps[args.actor] = cap
    return {actor: (counts[actor], caps[actor]) for actor in counts}


def cap_keyed_pairs(args_list: list[EnqueueArgs]) -> list[tuple[str, str, str]]:
    """The ``(actor, idempotency_scope, idempotency_key)`` triples the cap
    discount may need to look up in storage.

    Only items that are both capped and idempotency-keyed can have their
    capacity discounted: an uncapped item is invisible to backpressure,
    and an item without a key always writes a fresh row (nothing to
    dedupe against). The pair is the ``(scope, str(key))`` shape the
    storage indexes use on both backends, so one traversal feeds both
    consumers: the PG tier's batched ``fetch_existing`` probe (which
    needs the raw scope/key lists to query with) and
    :func:`batch_cap_refusal_kernel`'s discount arithmetic. Pure function
    over the args; lives here (not in the PG bulk path) so the in-memory
    mirror, which must not import driver-bound modules, drives the
    identical discount from the identical triples.
    """
    return [
        (args.actor, args.idempotency_scope, str(args.idempotency_key))
        for args in args_list
        if args.max_pending is not None and args.idempotency_key is not None
    ]


def batch_cap_refusal_kernel(
    args_list: list[EnqueueArgs],
    *,
    stored_overrides: Mapping[str, int | None],
    stored_pairs: Container[tuple[str, str]],
    existing_counts: Mapping[str, int],
) -> list[MaxPendingExceededError]:
    """The one cap-refusal rule both backends enforce, as a pure function.

    Resolves each capped actor's effective cap (a stored operator
    override wins over the carried literal; an absent or cleared override
    falls back to it), discounts the batch's idempotency pairs (a pair
    already in *stored_pairs*, or repeated within the batch, dedupes
    instead of writing and consumes no capacity -- counted per item, not
    per distinct pair, so a set of repeats discounts each of them), and
    applies the refusal comparison: M1 ``>`` semantics, existing
    pending+scheduled plus net admissions, a batch filling exactly to the
    limit admitted.

    The backend-specific inputs are the three mappings the caller alone
    can see: its stored operator overrides (*stored_overrides*), the
    idempotency pairs its storage already holds (*stored_pairs*), and the
    per-actor live pending+scheduled counts (*existing_counts*). The PG
    tier fetches them as aggregated rows, the in-memory mirror scans its
    own index and job table, but the arithmetic over them is THIS
    function's alone -- one copy here, not one hand-maintained copy per
    backend held together only by test pins. Refusal ORDER
    is batch order (``batch_cap_groups`` insertion order), and each
    refusal carries the resolved effective cap as ``max_pending``, the
    number the caller must relax to admit more.

    Returns one :class:`MaxPendingExceededError` per over-cap actor; an
    empty list admits the whole batch. Raising, logging, and the
    backpressure metric stay with the CALLER: they are per-tier
    observations (each backend's own logger, its own call site), while
    the decision of what to refuse is made exactly once, here.
    """
    groups = batch_cap_groups(args_list)
    if not groups:
        return []
    keyed = cap_keyed_pairs(args_list)
    # Counted per item, not per distinct pair (a set would collapse
    # repeats and under-discount): the first occurrence of a new pair
    # writes one row, every stored-or-repeated occurrence after it
    # dedupes to one that exists.
    deduped_counts: dict[str, int] = {}
    seen_in_batch: set[tuple[str, str]] = set()
    for actor, scope, key in keyed:
        pair = (scope, key)
        if pair in stored_pairs or pair in seen_in_batch:
            deduped_counts[actor] = deduped_counts.get(actor, 0) + 1
        seen_in_batch.add(pair)
    refusals: list[MaxPendingExceededError] = []
    for actor, (batch_count, carried) in groups.items():
        override = stored_overrides.get(actor)
        cap = override if override is not None else carried
        have = existing_counts.get(actor, 0)
        admitted = batch_count - deduped_counts.get(actor, 0)
        if have + admitted > cap:
            refusals.append(
                MaxPendingExceededError(
                    actor=actor,
                    current_count=have,
                    max_pending=cap,
                )
            )
    return refusals


def first_duplicate_idempotency_pair(
    args_list: Iterable[EnqueueArgs],
    stored_pairs: Container[tuple[str, str]],
) -> tuple[str, str] | None:
    """The ``(idempotency_scope, idempotency_key)`` pair a batch write
    aborts on, derived from the batch itself, never from driver text.

    A bulk insert with no ``ON CONFLICT`` arbiter (the COPY fast path)
    aborts at the first item whose pair the unique index already holds,
    and items are written in batch order, so the offending pair is the
    first one that repeats an earlier item or appears among
    *stored_pairs*. Postgres renders the violation's detail with raw,
    unquoted values (a scope containing ``", "`` makes it positionally
    ambiguous, and long values can be truncated), so an attribution that
    parses the server's text mis-names exactly the pairs an operator most
    needs named; the batch's own contents carry the answer losslessly.
    Two different pairs repeated in one batch resolve to the one the
    statement hits first, deterministically.

    Pure function over the args; lives here (not in the PG bulk path) so
    the in-memory mirror, which must not import driver-bound modules ,
    attributes the identical pair (its ``stored_pairs`` is its own
    idempotency index; the PG path's is a targeted post-abort SELECT).
    """
    seen: set[tuple[str, str]] = set()
    for args in args_list:
        if args.idempotency_key is None:
            continue
        pair = (args.idempotency_scope, str(args.idempotency_key))
        if pair in seen or pair in stored_pairs:
            return pair
        seen.add(pair)
    return None


def duplicate_pair_actor_mismatch(
    args_list: Iterable[EnqueueArgs],
    pair: tuple[str, str],
    stored_actor: str | None,
) -> tuple[str, str] | None:
    """``(incoming_actor, existing_actor)`` when the batch write's abort on
    *pair* spans two actors, else ``None`` (a same-actor duplicate).

    The write aborts at the first item holding *pair* when a committed row
    (*stored_actor*) already holds it, and otherwise at the second item
    holding it, whose predecessor in batch order is the holder. The same
    pure rule serves the COPY tier and the in-memory mirror, so the two
    backends name the same actors for the same batch, a cross-actor hit
    is the misuse the single and batch tiers refuse with the typed
    mismatch error, not a same-actor duplicate.
    """
    holders = [
        args.actor
        for args in args_list
        if args.idempotency_key is not None
        and (args.idempotency_scope, str(args.idempotency_key)) == pair
    ]
    if not holders:
        return None
    if stored_actor is not None:
        return (holders[0], stored_actor) if holders[0] != stored_actor else None
    if len(holders) > 1 and holders[1] != holders[0]:
        return (holders[1], holders[0])
    return None


def first_singleton_collision_actor(
    args_list: Iterable[EnqueueArgs],
    stored_actors: Container[str],
) -> str | None:
    """The singleton actor a batch write aborts on, derived from the batch
    itself, never from driver text.

    ``jobs_singleton_uniq`` is keyed on ``(actor)`` over live
    singleton-flagged rows, and a bulk insert writes items in batch order,
    so the violating actor is the first singleton item whose actor repeats
    an earlier singleton item or appears among *stored_actors* (the live
    singleton rows already committed). Same rule, same reasoning as
    :func:`first_duplicate_idempotency_pair`: the batch's own contents
    carry the answer losslessly, where the server's detail text renders
    values raw and unquoted. The ``is True`` predicate matches the partial
    index's ``metadata @> '{"singleton": true}'`` exactly, a
    truthy-but-not-true value never armed the index on either backend.
    Pure function over the args; lives here (not in the PG bulk path) so
    the in-memory mirror, which must not import driver-bound modules ,
    attributes the identical actor.
    """
    seen: set[str] = set()
    for args in args_list:
        if args.metadata.get("singleton") is not True:
            continue
        if args.actor in seen or args.actor in stored_actors:
            return args.actor
        seen.add(args.actor)
    return None


@dataclass(frozen=True, slots=True)
class JobRow:
    """Read-model of a ``taskq.jobs`` row.  Every column the dispatch loop,
    heartbeat, and terminal writes need appears as a typed field.
    ``status`` uses a ``Literal`` union (8 values) matching the
    ``job_status`` enum in ``01.00.00_01_pre_initial.sql``.
    """

    id: JobId
    actor: str
    queue: str
    payload: dict[str, object]
    payload_schema_ver: int
    status: JobStatus
    priority: int
    attempt: int
    max_attempts: int
    retry_kind: RetryKind
    created_at: datetime
    scheduled_at: datetime
    # Every field below reads a column that is nullable, defaulted, or
    # empty-valued in the schema, so its default here is the value the
    # row actually carries when nothing has set it. Keeping them
    # defaulted lets a caller name the columns its case is about (a
    # terminal row for a hook, a claimed row for a fence) without
    # restating three dozen NULLs that carry no meaning.
    identity_key: IdentityKey | None = None
    fairness_key: str | None = None
    schedule_to_close: datetime | None = None
    start_to_close: timedelta | None = None
    heartbeat_timeout: timedelta | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    last_heartbeat_at: datetime | None = None
    locked_by_worker: UUID | None = None
    lock_expires_at: datetime | None = None
    cancel_requested_at: datetime | None = None
    cancel_phase: CancelPhase = CancelPhase.NONE
    error_class: str | None = None
    error_message: str | None = None
    error_traceback: str | None = None
    progress_state: dict[str, object] = field(default_factory=dict[str, object])
    progress_seq: int = 0
    result: dict[str, object] | None = None
    result_size_bytes: int | None = None
    result_expires_at: datetime | None = None
    idempotency_key: IdempotencyKey | None = None
    idempotency_scope: str = ""
    trace_id: str | None = None
    span_id: str | None = None
    metadata: dict[str, object] = field(default_factory=dict[str, object])
    tags: tuple[str, ...] = ()
    snooze_count: int = 0
    """Coalesced count of non-consuming deferrals (``Snooze`` and
    ``RetryAfter(consume_budget=False)``) since enqueue, the job-row
    record of reschedules that consumed no retry budget.  Trailing
    default: rows materialised before the counters existed read 0.
    """
    rate_limit_blocked_count: int = 0
    """Coalesced count of admission denials (reservation / rate-limit)
    since enqueue.  Trailing default: rows materialised before the
    counters existed read 0.
    """
    interrupt_count: int = 0
    """Coalesced count of infrastructure interruptions (a running attempt
    released back to the queue by a worker shutdown) since enqueue, the
    interruptions write no ``job_attempts`` rows and are not execution
    outcomes, so ``attempt`` alone cannot count them.  Trailing default:
    rows materialised before the counter existed read 0.
    """
    retry_base: timedelta = timedelta(seconds=5)
    """``RetryPolicy.base`` stamped at enqueue time, the source crash
    and heartbeat reclaim read to reschedule on this job's own curve.
    Trailing default: rows materialised before the column existed read
    ``RetryPolicy``'s own default.
    """
    retry_cap: timedelta = timedelta(hours=1)
    """``RetryPolicy.cap`` stamped at enqueue time."""
    retry_backoff: Literal["exponential", "linear", "fixed"] = "exponential"
    """``RetryPolicy.backoff`` stamped at enqueue time."""
    retry_jitter: float = 0.2
    """``RetryPolicy.jitter`` stamped at enqueue time."""
    assignment_routed: bool = False
    """Whether an unpinned row routes by its actor's stored assignment
    rather than by its own ``queue`` label.  Producer-placed rows are
    ``False`` (the label governs, so a first-placement-only
    ``enqueue(queue=..., durable=False)`` and a stale producer's post-move
    enqueue stay where they were put); every re-pend path sets it
    ``True``, so a row handed back to the fleet follows the actor's
    current queue instead of stranding on one the operator has retired.
    A non-NULL ``queue_override`` takes precedence over both the label and
    this marker.  See the routing contract in
    ``taskq/backend/_dispatch_sql.py``.  Trailing default: rows
    materialised before the marker existed read producer-placed.
    """
    claim_epoch: int = 0
    """The row's non-saturating claim-epoch fence: bumped by exactly 1 on
    every successful dispatch claim, left untouched by the reclaim sweeps
    that clear locks, and fenced on by equality (against the writer's own
    claim view) by every terminal/ownership write that fences on
    ``attempt``. Trailing default: rows materialised before the column
    existed read 0, the one epoch no claim can ever stamp (the first
    claim of any row stamps 1). The invariant lives in
    01.00.18_02_pre_claim_epoch.sql.
    """
    archived: bool = False
    """The row was read from the archive tier, not the hot ``jobs`` table.

    Set only by a read that fell back to the archive tier:
    the hot table's rows always read ``False``, and so does every row
    from a read that did not probe the archive. Both backends' ``get``
    applies the fallback (PG probes ``jobs_archive``, the twin probes
    its prune simulation's archive), so an archived id answers with the
    marker on both instead of reading as missing. A terminal job's row
    outlives its prune only here, so without the marker a caller cannot
    tell "this job finished and was archived" from a fabricated row.
    Trailing default: rows materialised before the marker existed read
    hot.
    """
    parent_id: JobId | None = None
    """The fan-out ledger: the enqueuing parent's job id when this
    row is a child enqueue made under a parent's context (the sibling
    stamp to tag inheritance, set at worker entry). Plain column, no
    foreign key — a purged parent's pending children are a defined,
    harmless state (see 01.00.23_01_pre_jobs_parent_id.sql). Trailing
    default: rows materialised before the column existed read None, as
    does every row enqueued outside a parent context.
    """
    claimed_routing_queue: str | None = None
    """The queue a claimed row was ROUTED through: a durable
    ``queue_override`` when set, otherwise the actor's stored assignment for
    an unpinned re-pended (``assignment_routed``) row, otherwise the row's
    own ``queue`` label.  Claim-scoped, not a column: only a
    ``dispatch_batch`` round projects it, and every other read (``get``,
    ``list``, the archive fallback, ``enqueue``) leaves it None.
    Consumers resolve their admission queue as
    ``claimed_routing_queue or queue``; ``queue`` remains the recorded
    placement label everywhere else (job context, logs, and terminal
    analytics). Trailing default: a row read outside a claim
    carries no routing projection and falls back to its label.
    """
    queue_override: str | None = None
    """Durable routing target for this job, or None when the row routes by
    the two-way label/assignment rule. ``queue`` remains the placement and
    historical label when this is set. Trailing default: rows materialised
    before the column existed read None, as do all pre-upgrade rows.
    """


@dataclass(frozen=True, slots=True)
class AttemptRow:
    """Read-model of a ``taskq.job_attempts`` row.  ``outcome`` uses
    a ``Literal`` union so pyright catches invalid strings at the protocol
    boundary.
    """

    job_id: JobId
    attempt: int
    started_at: datetime
    finished_at: datetime | None
    outcome: AttemptOutcome
    error_class: str | None
    error_message: str | None
    error_traceback: str | None
    duration_ms: int | None
    worker_id: UUID | None
    metadata: dict[str, object]
    # The claim-time due time this attempt was dispatched against (the
    # jobs.scheduled_at standing at the claim), migration
    # 01.00.20_04_pre_attempt_due_at.sql. None = a pre-migration attempt:
    # historical due times are unrecoverable (scheduled_at was overwritten
    # by every subsequent reschedule), so there is no backfill. A retry
    # chain reconstructs as due_at(k) -> started_at(k) -> due_at(k+1).
    due_at: datetime | None = None


type EventKind = str
"""The ``taskq.job_events.kind`` column's type: an unconstrained ``text``.

Not a ``Literal`` of today's writers: the column accepts any value, so a
narrowed read model would lie about every row a future or third-party
writer commits (and force a ``type: ignore`` at each asyncpg read). The
constants below name the column's documented kinds, including kinds no
current writer emits.
"""

# The documented ``job_events.kind`` values (source of truth: the column
# comment in 01.00.00_01_pre_initial.sql). Consumers filter on these;
# a new writer adds its constant here rather than minting another bare string
# literal at its call site.
EVENT_KIND_STATE_CHANGE: Final[EventKind] = "state_change"
EVENT_KIND_CANCEL_REQUEST: Final[EventKind] = "cancel_request"
EVENT_KIND_DECISION: Final[EventKind] = "decision"
EVENT_KIND_HEARTBEAT_MISS: Final[EventKind] = "heartbeat_miss"
EVENT_KIND_PROGRESS: Final[EventKind] = "progress"


@dataclass(frozen=True, slots=True)
class EventRow:
    """Read-model of a ``taskq.job_events`` row.

    Mirrors the ``job_events`` table shape: monotonic ``event_id``,
    the owning job, timestamp, event kind, and a detail payload.
    """

    event_id: int
    job_id: JobId
    occurred_at: datetime
    kind: EventKind
    detail: dict[str, object]


@dataclass(frozen=True, slots=True)
class EventBatch:
    """One bounded page of a forward ``job_events`` cursor scan.

    ``next_cursor`` is the highest raw ``job_events.id`` admitted by the
    visibility gate, independent of the caller's filters: a window whose rows
    all fail the ``kinds``/``actors``/``queues``/``job_ids`` predicate still
    advances the cursor past itself, so a sparse filter drains instead of
    re-reading the same window forever. A held-back row and its higher-id tail
    do not advance it. It falls back to the requested ``after_id`` when the
    gate admitted no rows.

    ``has_more`` reports whether the visible raw page filled the caller's
    ``limit`` and therefore whether an immediate next poll is warranted. A
    page capped by a still-held-back row reports false, so the caller sleeps
    rather than busy-polling an immovable cursor. An exact final page also
    reports true; that next poll establishes the caught-up state. A caller
    that drains on ``has_more`` never paces a backlog at one batch per poll
    interval.

    Both values describe the scan, not the delivered events: ``events``
    may be empty while ``next_cursor`` moved and ``has_more`` is true.
    """

    events: tuple[EventRow, ...]
    next_cursor: int
    has_more: bool


def normalize_event_string_filter(values: Sequence[str]) -> Sequence[str]:
    """Treat a bare string as one filter value, not a sequence of characters."""
    return (values,) if isinstance(values, str) else values


def normalize_event_job_id_filter(
    job_ids: Sequence[UUID | str] | UUID | str | None,
) -> tuple[JobId, ...] | None:
    """Normalize a ``job_ids`` event filter to ``JobId`` values, or ``None``.

    Shared by ``watch_events`` and both backends' ``poll_job_events`` so the
    same caller input reaches storage as the same typed filter everywhere:
    a bare ``UUID`` (including ``JobId``) or a bare UUID ``str`` is one
    filter value — never character-split, and a bare ``JobId`` is exactly
    as legal as its string form — and a sequence or iterable of them is
    the filter set. An empty collection stays empty (matches nothing).
    Everything else — ``bytes``/``bytearray``, a non-UUID/non-string
    element, an unparseable UUID string, or a non-iterable such as ``int``
    — raises ``ValueError`` naming ``job_ids`` before either backend
    touches storage, instead of failing at driver bind time on PostgreSQL
    while the in-memory mirror silently matches nothing.
    """
    if job_ids is None:
        return None
    if isinstance(job_ids, (bytes, bytearray)):
        raise ValueError(
            f"job_ids must be a UUID, a UUID string, or a sequence of them; "
            f"bytes are not accepted, got {job_ids!r}"
        )
    if isinstance(job_ids, UUID):
        return (JobId(job_ids),)
    if isinstance(job_ids, str):
        return (JobId(_parse_job_id_value(job_ids)),)
    try:
        values = tuple(job_ids)
    except TypeError as exc:
        raise ValueError(
            f"job_ids must be a UUID, a UUID string, or a sequence of them; "
            f"a single value must not be passed as {type(job_ids).__name__!r}"
        ) from exc
    return tuple(JobId(_parse_job_id_value(value)) for value in values)


def _parse_job_id_value(value: object) -> UUID:
    """One ``job_ids`` element as a ``UUID``, or the ValueError that names it."""
    if isinstance(value, UUID):
        return value
    if not isinstance(value, str):
        raise ValueError(f"job_ids must contain UUID or UUID-string values, got {value!r}")
    try:
        return UUID(value)
    except ValueError as exc:
        raise ValueError(f"job_ids contains a malformed UUID string: {value!r}") from exc


def validate_event_visibility_delay(visibility_delay: timedelta | None) -> timedelta:
    """Reject a negative *visibility_delay*; return the effective delay.

    Shared by :func:`validate_event_poll_bounds` and both backends'
    ``latest_event_id`` so an unusable margin is refused identically,
    with the same :data:`DEFAULT_EVENT_VISIBILITY_DELAY` defaulting when
    ``None``, before either backend touches storage.
    """
    if visibility_delay is not None and visibility_delay < timedelta(0):
        raise ValueError(f"visibility_delay must be >= 0, got {visibility_delay}")
    return DEFAULT_EVENT_VISIBILITY_DELAY if visibility_delay is None else visibility_delay


def validate_event_poll_bounds(
    after_id: int,
    limit: int,
    visibility_delay: timedelta | None,
) -> timedelta:
    """Validate one ``poll_job_events`` request; return the effective delay.

    Shared by both backends so a bad request is refused identically before
    either touches storage (the boundary-validation parity the in-memory
    mirror owes Postgres). ``after_id`` is a cursor into a positive
    bigserial space, ``limit`` is a page size, and a negative
    *visibility_delay* would select rows from the future.
    """
    if after_id < 0:
        raise ValueError(f"after_id must be >= 0, got {after_id}")
    if limit <= 0:
        raise ValueError(f"limit must be > 0, got {limit}")
    return validate_event_visibility_delay(visibility_delay)


def _validate_positive_int_bound(value: int, *, name: str) -> None:
    """Reject a non-positive, non-int bound; shared by every bounded read.

    ``bool`` is rejected explicitly: ``True`` is an ``int`` in Python, and a
    caller who passed a flag by mistake must not silently receive ``1``. One
    copy here so the reads cannot drift into accepting different bounds.
    """
    if isinstance(value, bool) or not isinstance(value, int):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a bool or non-int; the annotation cannot enforce the Python boundary this guard exists for.
        raise ValueError(f"{name} must be an int, got {value!r}")
    if value < 1:
        raise ValueError(f"{name} must be >= 1, got {value}")


def _validate_statement_timeout(timeout: float) -> None:
    """Reject a deadline that would disable the server-side statement bound.

    A non-finite, zero, or negative timeout would leave the statement
    unbounded; ``bool`` is rejected because ``True`` is a 1-second deadline.
    """
    if isinstance(timeout, bool) or not isinstance(timeout, int | float):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a bool or non-number; the annotation cannot enforce the Python boundary this guard exists for.
        raise ValueError(f"timeout must be a number of seconds, got {timeout!r}")
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"timeout must be a finite positive number of seconds, got {timeout!r}")


def _validate_page_bounds(*, limit: int, timeout: float) -> None:
    """Reject a page size or statement deadline; shared by every bounded read."""
    _validate_positive_int_bound(limit, name="limit")
    _validate_statement_timeout(timeout)


def validate_queue_summary_bounds(*, limit: int, timeout: float) -> None:
    """Validate one ``queue_summary`` request before either backend reads.

    Shared by both backends so a bad request is refused identically before
    Postgres checks out a connection.
    """
    _validate_page_bounds(limit=limit, timeout=timeout)


def validate_list_workers_bounds(*, liveness_seconds: int, limit: int, timeout: float) -> None:
    """Validate one ``list_workers`` request before either backend reads.

    Shared by both backends so a bad request is refused identically before
    Postgres checks out a connection. ``liveness_seconds`` is the window that
    classifies a worker as alive, so a zero or negative window would report a
    whole healthy fleet as stale; it is rejected with the page bounds.
    """
    _validate_positive_int_bound(liveness_seconds, name="liveness_seconds")
    _validate_page_bounds(limit=limit, timeout=timeout)


def validate_has_active_descendants_bounds(*, timeout: float) -> None:
    """Validate one ``has_active_descendants`` request before either backend reads.

    Shared by both backends so a deadline that would disable the server-side
    statement bound is refused identically, with no connection acquired.
    """
    _validate_statement_timeout(timeout)


def validate_batch_lookup_bounds(*, timeout: float) -> None:
    """Validate one ``lookup_batch`` request before either backend reads.

    Shared by both backends so a deadline that would disable the server-side
    statement bound is refused identically, before any pool checkout or
    storage access.
    """
    _validate_statement_timeout(timeout)


def validate_dead_letter_summary_bounds(*, sample_cap: int, timeout: float) -> None:
    """Validate one ``dead_letter_summary`` request before either backend reads.

    Shared by both backends so a bad request is refused identically before
    Postgres checks out a connection. ``sample_cap`` is the row budget the
    depth read stops at, so a zero or negative cap could not answer whether
    the queue is empty; it is rejected with the statement deadline.
    """
    _validate_positive_int_bound(sample_cap, name="sample_cap")
    _validate_statement_timeout(timeout)


@dataclass(frozen=True, slots=True)
class LongRunningJobEventsWriter:
    """A transaction holding a lock on ``job_events`` for longer than an
    event stream's visibility-delay margin, a candidate cause of a silently
    missed event (see ``taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY``).
    Diagnostic only:
    reported by ``PostgresBackend.check_reclaim_visibility_delay_risk``,
    not a guarantee that this specific transaction will write to
    ``job_events`` again or actually cause a miss, a proxy signal for an
    operator to investigate, not proof of an incident.

    Not directly ``json.dumps``-safe: ``xact_start`` is a
    :class:`~datetime.datetime`. Serialise with a datetime-aware encoder
    (or ``str()``/``.isoformat()``) in the monitoring loop consuming this.
    """

    pid: int
    xact_start: datetime
    xact_age_seconds: float


@dataclass(frozen=True, slots=True)
class CancelFlag:
    """Carries exactly the two fields returned by the heartbeat cancel-poll
    query: ``job_id`` and ``cancel_phase``.  ``cancel_requested_at``
    is tracked locally by the heartbeat, not read from PG on every poll.
    """

    job_id: JobId
    cancel_phase: CancelPhase


MAX_JOB_LIST_LIMIT: Final[int] = 10_000
"""Largest page ``JobsClient.list`` will ask a backend for.

A page is one round trip that materialises every row it returns, on the
server and in the client; ``cursor`` is what reaches the rows past it. An
unbounded limit let one call ask for the whole table, which is a query
plan and a memory spike no caller can want by accident; ten thousand is
the ceiling peer job queues put on a listed page. Enforced by the
client's list entry, not by :class:`JobFilter`
itself: the same filter drives ``cancel_where``, which ignores ``limit``
and whose in-process implementation lists with no page at all."""

MAX_SCHEDULE_LIST_LIMIT: Final[int] = 10_000
"""Largest page ``list_schedules`` will accept.

A supplied ``limit`` is bounded by the same ceiling as
:data:`MAX_JOB_LIST_LIMIT`; ``None`` preserves the unbounded read. The
constant stays internal to the backend protocol, matching
:data:`MAX_JOB_LIST_LIMIT`."""


@dataclass(frozen=True, slots=True)
class JobFilter:
    """Filter parameters for :meth:`Backend.list_jobs` and
    :meth:`Backend.cancel_where`.

    For ``cancel_where``, the ``limit``, ``cursor``, and ``order_by``
    fields are ignored, a bulk cancel is not paginated. It is still not
    paginated in outcome: the write targets every eligible matching row,
    but executes as internally bounded committed batches, so a
    mid-operation failure leaves partial progress rather than rolling
    back everything (re-running continues; already-cancelled rows are
    skipped). Convergence across those batches is a bounded fixpoint:
    the drain re-scans the match set for a bounded number of rounds
    (currently at most three) to catch rows a concurrent re-pend moved
    behind the scan cursor. Under sustained re-pends a residual may
    remain after a normal return; re-probe or re-run when no eligible
    matching row may remain (see :meth:`Backend.cancel_where`). Use
    :meth:`has_predicates` to check whether the filter has
    at least one predicate before passing it to ``cancel_where``.

    Heads-up: ``unfinished=True`` means 'not yet finished', a superset of
    non-terminal statuses (``pending`` + ``scheduled`` + ``running``),
    not just 'currently executing'. Read the ``unfinished`` section below
    before relying on the name.

    ``cursor`` is an opaque keyset-pagination token encoding the sort
    columns of ``order_by``'s ordering from the last row of the previous
    page -- ``(priority, scheduled_at, id)`` for the default,
    ``(created_at, id)`` and ``(finished_at, id)`` for the others.  Encode
    it with :func:`~taskq.backend._cursor.encode_job_cursor`, passing the
    same ``order_by``: a cursor is only meaningful under the ordering that
    produced it.  Both backends must agree on cursor encoding and
    comparison semantics.

    ``batch_id`` is a :class:`UUID`. The PG backend converts it to its
    canonical string form at the SQL boundary; the in-memory backend
    compares the UUID directly. Keeping the typed shape here means
    ``JobsClient.list(batch_id=UUID(...))`` flows without an implicit
    ``str(uuid)`` coercion.

    ``status`` accepts either a single :data:`JobStatus` (backwards
    compatible, e.g. ``JobFilter(status="pending")``) or a sequence of
    statuses (e.g. ``JobFilter(status=["pending", "running"])``).
    An empty sequence (``status=[]``) matches no jobs, it is not
    treated as 'no filter'.  Unknown status values raise
    :class:`ValueError` in :meth:`__post_init__`, so untrusted input
    fails identically on both backends instead of surfacing as a PG
    enum-cast error or a silent empty result.
    The PG backend renders a single status as ``status = $n`` and a
    sequence as ``status = any($n)``; the in-memory backend performs a
    membership check in both cases.

    ``unfinished`` is a meta-filter that selects statuses by terminality,
    use it to filter by whether a job is still running or has reached
    a terminal state. The name states the predicate it applies:
    'not yet finished' includes both work currently executing and work
    not yet started:

    - ``unfinished=True`` → non-terminal statuses (pending, scheduled,
      running)
    - ``unfinished=False`` → terminal statuses (succeeded, failed,
      cancelled, crashed, abandoned)
    - ``unfinished=None`` (default) → no status-terminality filter

    The non-terminal set is derived from
    :data:`~taskq.backend.statemachine.ACTIVE_STATUSES`, which is itself
    derived from the state machine, adding a new non-terminal state
    updates this filter automatically.

    ``status`` and ``unfinished`` are mutually exclusive; specifying both
    raises :class:`ValueError` in :meth:`__post_init__`.

    Deprecated alias: ``unfinished`` was named ``active``, and that name
    stays accepted as a constructor kwarg (positional or keyword), it
    raises :class:`DeprecationWarning` and feeds the same predicate.
    The rename exists because 'active' read as 'currently executing' to
    every new reader, while the predicate is 'not yet finished'.

    Usage examples::

        JobsClient.list(JobFilter(status="pending"))
        JobsClient.list(JobFilter(status=["pending", "running"]))
        JobsClient.list(JobFilter(unfinished=True))
    """

    queue: str | None = None
    status: JobStatus | Sequence[JobStatus] | None = None
    actor: str | None = None
    identity_key: IdentityKey | None = None
    batch_id: UUID | None = None
    # One list page (JobsClient.list caps it at MAX_JOB_LIST_LIMIT; cursor
    # reaches the rest). Ignored by cancel_where.
    limit: int = 100
    cursor: str | None = None
    tags: tuple[str, ...] | None = None
    order_by: JobSortField | None = None
    # Deprecated constructor alias for `unfinished`, kept as a field
    # (not a property) because a frozen dataclass cannot alias an
    # __init__ parameter. It holds the pre-rename positional slot (10,
    # before created_before) so a positional call written before the
    # rename still binds its 10th argument to the terminality filter
    # and its 11th to created_before. Excluded from eq and repr: the
    # two spellings must compare equal, and the alias must not surface
    # in repr. __post_init__ promotes it onto `unfinished` and then
    # clears it (constructor input only): the dataclasses.replace
    # copies the client's list probe and the bulk-cancel sanitizer
    # make carry the canonical `unfinished` value, so a filter warns
    # exactly once, at construction.
    active: bool | None = field(default=None, compare=False, repr=False)
    # Matches jobs enqueued strictly before this instant (``created_at <
    # created_before``). An aware datetime: the column is timestamptz, so
    # a naive value would silently change meaning with the server's zone.
    # A predicate, not a paging field: it counts for has_predicates() and
    # both backends apply it (build_filter_conditions / _list_jobs), so
    # the bulk-cancel CLI's --older-than previews exactly what it writes.
    created_before: datetime | None = None
    # True selects every non-terminal status (still running or pending);
    # False selects only terminal statuses. See the class docstring.
    # Deliberately the last field, after created_before, rather than
    # slotted into `active`'s old position: inserting it mid-list would
    # shift every later positional argument one slot left, so a
    # pre-rename positional call would hand a datetime to the alias and
    # fail on the alias/unfinished disagreement check. Appended, the
    # old positional layout survives untouched.
    unfinished: bool | None = None

    def __post_init__(self) -> None:
        # Deprecated-alias promotion, before every other check so the
        # alias participates in them identically. One-directional
        # (active → unfinished, never back): after promotion the alias
        # is cleared, so a filter built with `unfinished` keeps active
        # None and one built with `active` ends up indistinguishable
        # from one built with `unfinished`. Either way the
        # dataclasses.replace copies the client and the bulk-cancel
        # path make re-enter __post_init__ with active None and stay
        # warning-free: one DeprecationWarning per filter, at
        # construction, no matter how many internal copies follow.
        if self.active is not None:
            if self.unfinished is not None and self.active != self.unfinished:
                raise ValueError(
                    "unfinished and active disagree; pass only unfinished "
                    "(active is a deprecated alias for it)"
                )
            warnings.warn(
                "JobFilter.active is a deprecated alias for JobFilter.unfinished; "
                "pass unfinished=True for non-terminal statuses, unfinished=False "
                "for terminal ones",
                DeprecationWarning,
                stacklevel=3,  # Why: three frames to the caller, warn → __post_init__ → the dataclass-generated __init__ → user code
            )
            object.__setattr__(self, "unfinished", self.active)
            object.__setattr__(self, "active", None)
        # A negative limit diverges across backends: PG raises
        # "LIMIT must not be negative" while the in-memory slice would
        # silently drop rows.  Reject it here so both fail identically.
        if self.limit < 0:
            raise ValueError(f"limit must be >= 0, got {self.limit}")
        if self.status is not None:
            values = (self.status,) if isinstance(self.status, str) else tuple(self.status)
            unknown = [v for v in values if v not in JOB_STATUS_VALUES]
            if unknown:
                raise ValueError(
                    f"unknown job status value(s): {list(dict.fromkeys(unknown))!r}; "
                    f"valid statuses are {sorted(JOB_STATUS_VALUES)}"
                )
        if self.status is not None and self.unfinished is not None:
            raise ValueError(
                "status and unfinished are mutually exclusive; "
                "use status for specific status(es) or unfinished for the "
                "terminal/non-terminal meta-filter"
            )
        # A NUL in a text predicate binds as text on PG (queue/actor/
        # identity_key) or text[] (tags) and surfaces as a raw asyncpg
        # CharacterNotInRepertoireError (SQLSTATE 22021), the same trap
        # EnqueueArgs._check_no_nul_text guards on the write path.
        # Rejecting here makes both backends' list_jobs/cancel_where
        # paths fail identically with a clean ValueError; cancel_where
        # in particular is a write path (the bulk-cancel feature).
        if self.queue is not None:
            check_no_nul_str(self.queue, what="queue")
        if self.actor is not None:
            check_no_nul_str(self.actor, what="actor")
        if self.identity_key is not None:
            check_no_nul_str(self.identity_key, what="identity_key")
        if self.tags is not None:
            for tag in self.tags:
                check_no_nul_str(tag, what="tag")

    def has_predicates(self) -> bool:
        """Return True if at least one filter predicate is set.

        Used by ``JobsClient.cancel_where`` to reject empty filters that
        would match the entire table. New predicate fields added to
        ``JobFilter`` MUST be added here and in
        ``build_filter_conditions``, the two are kept in sync manually.
        Non-predicate fields (``limit``, ``cursor``, ``order_by``) are
        excluded by design.
        """
        return (
            self.queue is not None
            or self.status is not None
            or self.actor is not None
            or self.identity_key is not None
            or self.batch_id is not None
            or (self.tags is not None and len(self.tags) > 0)
            or self.unfinished is not None
            or self.created_before is not None
        )


#: Who owns a cron schedule's enable/disable lifecycle. ``code`` schedules are
#: declared by a ``@cron`` decorator: the registration pass reverts a stale
#: auto-disable when the code re-declares the schedule at startup. ``operator``
#: schedules are managed by an operator (client ``create_schedule``): the
#: registration pass never touches their enable state.
type CronScheduleOwner = Literal["code", "operator"]

#: Runtime membership set of every :data:`CronScheduleOwner` literal value,
#: derived from the canonical Literal declaration so validation cannot drift.
CRON_SCHEDULE_OWNERS: Final[frozenset[CronScheduleOwner]] = frozenset(
    get_args(CronScheduleOwner.__value__)
)

#: Who disabled a cron schedule: ``auto`` is the cron loop's failure-count
#: auto-disable or bulk lane teardown (recoverable at registration or via
#: ``recover_auto_disabled_schedules``), ``operator`` is a deliberate
#: disable that no boot reverts. NULL on an enabled row, a code-owned
#: disabled-at-birth row, or a pre-ownership legacy row.
type ScheduleDisabledBy = Literal["auto", "operator"]

_SCHEDULE_DISABLED_BY_VALUES: Final[frozenset[ScheduleDisabledBy]] = frozenset(
    get_args(ScheduleDisabledBy.__value__)
)


def validate_cron_expr(cron_expr: str) -> None:
    """Validate a cron expression string (valid croniter syntax and NUL-free)."""
    from croniter import croniter

    if not croniter.is_valid(cron_expr):
        raise ValueError(f"Invalid cron expression: {cron_expr!r}")
    check_no_nul_str(cron_expr, what="cron_expr")


def validate_dst_strategy(dst_strategy: str) -> None:
    """Validate that *dst_strategy* is a member of :data:`DST_STRATEGIES`."""
    if dst_strategy not in DST_STRATEGIES:
        raise ValueError(
            f"Invalid dst_strategy: {dst_strategy!r}; valid strategies are {sorted(DST_STRATEGIES)}"
        )


def validate_cron_overlap(overlap: str) -> None:
    """Validate that *overlap* is a member of :data:`CRON_OVERLAPS`."""
    if overlap not in CRON_OVERLAPS:
        raise ValueError(
            f"Invalid overlap: {overlap!r}; valid overlap modes are {sorted(CRON_OVERLAPS)}"
        )


def validate_cron_owner(owner: str) -> None:
    """Validate that *owner* is a member of :data:`CRON_SCHEDULE_OWNERS`."""
    if owner not in CRON_SCHEDULE_OWNERS:
        raise ValueError(
            f"Invalid owner: {owner!r}; valid owners are {sorted(CRON_SCHEDULE_OWNERS)}"
        )


def validate_timezone(timezone: str) -> ZoneInfo:
    """Validate an IANA timezone name and return its :class:`ZoneInfo`.

    Checks for embedded NUL bytes first, rejects an empty string, and wraps
    :class:`~zoneinfo.ZoneInfoNotFoundError` (which subclasses ``KeyError``)
    into :class:`ValueError` so unknown timezone names never collide with a
    missing-schedule ``KeyError`` on schedule updates.
    """
    check_no_nul_str(timezone, what="timezone")
    if not timezone:
        raise ValueError(f"Invalid timezone: {timezone!r}")
    try:
        return ZoneInfo(timezone)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Invalid timezone: {timezone!r}") from exc


def validate_schedule_definition_fields(
    *,
    cron_expr: str,
    timezone: str,
    dst_strategy: str,
    overlap: str,
    owner: str,
) -> None:
    """Validate the five shared cron schedule definition fields at the boundary."""
    validate_cron_expr(cron_expr)
    validate_timezone(timezone)
    validate_dst_strategy(dst_strategy)
    validate_cron_overlap(overlap)
    validate_cron_owner(owner)


def validate_schedule_key(actor: str, name: str) -> tuple[str, str]:
    """Validate the ``(actor, name)`` key a by-name schedule operation targets.

    Returns the validated key so callers bind exactly what was checked. The
    two halves are the :meth:`Backend.prune_orphan_schedules` key rules: a
    non-blank, NUL-free actor name and a NUL-free schedule name where ``""``
    (the canonical default name) is legal and a whitespace-only name is not.

    Shared by every layer that accepts the key (both backends and both client
    classes) so an invalid key fails identically wherever it enters, with
    :class:`TypeError` for a non-string and :class:`ValueError` for an invalid
    string, before any storage is touched.
    """
    return (
        _require_actor_name(actor, what="actor"),
        _require_schedule_name(name, what="schedule name"),
    )


def initial_schedule_disabled_by(args: "ScheduleCreateArgs") -> ScheduleDisabledBy | None:
    """Create-time ``disabled_by`` provenance shared across create and converge.

    An operator-owned schedule created disabled (``enabled=False,
    owner="operator"``) carries ``disabled_by='operator'`` from birth so no
    worker boot reverts it; a code-owned schedule created disabled starts with
    ``disabled_by=None``.
    """
    if not args.enabled and args.owner == "operator":
        return "operator"
    return None


@dataclass(frozen=True, slots=True, kw_only=True)
class ScheduleListArgs:
    """Validated, normalized arguments for one ``list_schedules`` read.

    Returned by :func:`validate_schedule_list_args`: ``cursor`` is already a
    parsed :class:`~uuid.UUID` and ``disabled_by`` is narrowed to the closed
    :data:`ScheduleDisabledBy` set; ``None`` on the other fields keeps its
    unfiltered/unbounded meaning.
    """

    actor: str | None = None
    enabled: bool | None = None
    disabled_by: ScheduleDisabledBy | None = None
    limit: int | None = None
    cursor: UUID | None = None


def _parse_canonical_schedule_cursor(value: str) -> UUID | None:
    """Return *value* as a UUID only when it is canonical UUID text.

    Canonical is the lowercase, hyphenated 36-character RFC 4122 rendering
    ``str(uuid)`` produces, matching the job-cursor parser's acceptance rule:
    uppercase, hyphenless, braced, padded, or otherwise non-canonical text is
    rejected rather than silently normalized.
    """
    if len(value) != 36:
        return None
    try:
        parsed = UUID(value)
    except ValueError:
        return None
    return parsed if str(parsed) == value else None


def validate_schedule_list_args(
    *,
    actor: str | None = None,
    enabled: bool | None = None,
    disabled_by: ScheduleDisabledBy | None = None,
    limit: int | None = None,
    cursor: UUID | str | None = None,
) -> ScheduleListArgs:
    """Validate one ``list_schedules`` request before storage is touched.

    The single validator for the ``list_schedules`` contract, so every face
    that calls it refuses the same inputs identically. Returns
    validated/normalized values (including a parsed :class:`~uuid.UUID`
    cursor). Raises
    :class:`TypeError` for wrong-typed ``actor``, ``enabled``, ``disabled_by``,
    or ``cursor``; raises :class:`ValueError` for NUL in ``actor`` (``""``
    remains legal), unknown ``disabled_by``, an invalid ``limit``
    (``bool``/non-``int``/below 1/above :data:`MAX_SCHEDULE_LIST_LIMIT`), and
    malformed or non-canonical cursor text
    (:class:`~taskq._query.InvalidQueryError`).
    """
    if actor is not None:
        if not isinstance(actor, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a non-str; the annotation cannot enforce the Python boundary this guard exists for.
            raise TypeError(f"actor must be str or None, got {type(actor).__name__}")
        check_no_nul_str(actor, what="actor")
    if enabled is not None and not isinstance(enabled, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a non-bool; the annotation cannot enforce the Python boundary this guard exists for.
        raise TypeError(f"enabled must be bool or None, got {type(enabled).__name__}")
    if disabled_by is not None:
        if not isinstance(disabled_by, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a non-str; the annotation cannot enforce the Python boundary this guard exists for.
            raise TypeError(f"disabled_by must be str or None, got {type(disabled_by).__name__}")
        if disabled_by not in _SCHEDULE_DISABLED_BY_VALUES:
            raise ValueError(
                f"disabled_by must be one of {sorted(_SCHEDULE_DISABLED_BY_VALUES)} or None, "
                f"got {disabled_by!r}"
            )
    if limit is not None:
        _validate_positive_int_bound(limit, name="limit")
        if limit > MAX_SCHEDULE_LIST_LIMIT:
            raise ValueError(
                f"limit must be <= {MAX_SCHEDULE_LIST_LIMIT}, got {limit}; "
                "page with cursor for larger result sets"
            )
    parsed_cursor: UUID | None = None
    if cursor is not None:
        if isinstance(cursor, UUID):
            parsed_cursor = cursor
        elif isinstance(cursor, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # Why: a dynamic caller can pass a non-str; the annotation cannot enforce the Python boundary this guard exists for.
            parsed_cursor = _parse_canonical_schedule_cursor(cursor)
            if parsed_cursor is None:
                raise InvalidQueryError(
                    f"cursor must be a canonical lowercase hyphenated UUID string, got {cursor!r}"
                )
        else:
            raise TypeError(f"cursor must be a UUID, str, or None, got {type(cursor).__name__}")
    return ScheduleListArgs(
        actor=actor,
        enabled=enabled,
        disabled_by=disabled_by,
        limit=limit,
        cursor=parsed_cursor,
    )


def _require_schedule_text(value: object, *, what: str) -> str:
    """Validate one schedule identifier element as a NUL-free ``str``."""
    if not isinstance(value, str):
        raise TypeError(f"{what} elements must be str, got {type(value).__name__}")
    check_no_nul_str(value, what=what)
    return value


def normalize_schedule_text_collection(
    values: Collection[str],
    *,
    what: str,
) -> list[str]:
    """Validate and deduplicate a collection of schedule text identifiers.

    Rejects bare ``str``, ``bytes``, or ``bytearray`` (which are runtime
    ``Collection`` instances that would iterate over single characters or
    bytes) with :class:`TypeError`, non-``str`` elements with
    :class:`TypeError`, and embedded NUL bytes with :class:`ValueError`.
    Preserves first-seen order.
    """
    if isinstance(values, (str, bytes, bytearray)):
        raise TypeError(
            f"{what} must be a collection of strings, not a bare {type(values).__name__}"
        )
    deduped: list[str] = []
    seen: set[str] = set()
    for item in values:
        text = _require_schedule_text(item, what=what)
        if text not in seen:
            seen.add(text)
            deduped.append(text)
    return deduped


def _require_actor_name(value: object, *, what: str) -> str:
    """Validate one prune-scope actor name: a non-blank, NUL-free ``str``."""
    if not isinstance(value, str):
        raise TypeError(f"{what} must be str, got {type(value).__name__}")
    check_no_nul_str(value, what=what)
    if not value.strip():
        raise ValueError(f"{what} must be non-blank, got {value!r}")
    return value


def _require_schedule_name(value: object, *, what: str) -> str:
    """Validate one schedule name: a NUL-free ``str`` where ``""`` is legal.

    ``""`` is the canonical default schedule key (matching
    ``CronScheduleSpec.name`` / ``ScheduleCreateArgs.name``), so an empty name
    is a name and must survive validation; a *whitespace-only* name is a typo'd
    name and selects nothing a caller meant.
    """
    if not isinstance(value, str):
        raise TypeError(f"{what} must be str, got {type(value).__name__}")
    check_no_nul_str(value, what=what)
    if value and not value.strip():
        raise ValueError(f"{what} must be '' or a non-blank name, got {value!r}")
    return value


def _normalize_prune_actors(values: Collection[str], *, what: str) -> list[str]:
    """Validate and deduplicate the actors an orphan-schedule prune targets.

    Blank actor names are rejected: no actor is ever named ``""``, so a blank
    entry would select nothing while the call reported a successful scope.
    """
    actors = normalize_schedule_text_collection(values, what=what)
    for actor in actors:
        if not actor.strip():
            raise ValueError(f"{what} elements must be non-blank, got {actor!r}")
    return actors


def _unpack_declared_schedule_pair(entry: object) -> tuple[str, str]:
    """Validate one declared ``(actor, name)`` pair into its ``str`` key.

    ``isinstance`` only narrows to an untyped tuple, so the length and element
    gates below are the real contract check (the cast just names that shape).
    """
    if not isinstance(entry, tuple):
        raise TypeError(
            f"declared elements must be (actor, name) 2-tuples, got {type(entry).__name__}"
        )
    items = cast("tuple[object, ...]", entry)
    if len(items) != 2:
        raise TypeError(
            f"declared elements must be (actor, name) 2-tuples, got a {len(items)}-element tuple"
        )
    actor = _require_actor_name(items[0], what="declared actor names")
    return actor, _require_schedule_name(items[1], what="declared schedule names")


def _normalize_declared_schedule_pairs(
    declared: Collection[tuple[str, str]],
) -> list[tuple[str, str]]:
    """Validate and deduplicate the ``(actor, name)`` keep-set of a prune."""
    if isinstance(declared, (str, bytes, bytearray)):
        raise TypeError(
            "declared must be a collection of (actor, name) pairs, "
            f"not a bare {type(declared).__name__}"
        )
    pairs: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for entry in declared:
        pair = _unpack_declared_schedule_pair(entry)
        if pair not in seen:
            seen.add(pair)
            pairs.append(pair)
    return pairs


@dataclass(frozen=True, slots=True)
class OrphanSchedulePruneScope:
    """A validated actor-scoped orphan-schedule prune request.

    ``declared`` is the keep-set of ``(actor, name)`` keys; ``owned_actors``
    are actors that still carry code declarations, so only their *undeclared*
    rows are orphans; ``removed_actors`` are retired actors whose every stored
    row is an orphan.
    """

    declared: tuple[tuple[str, str], ...]
    owned_actors: tuple[str, ...]
    removed_actors: tuple[str, ...]
    batch_size: int

    @property
    def candidate_actors(self) -> tuple[str, ...]:
        """The actors whose stored rows the prune may delete."""
        return self.owned_actors + self.removed_actors


def normalize_orphan_schedule_prune_scope(
    declared: Collection[tuple[str, str]],
    *,
    owned_actors: Collection[str],
    removed_actors: Collection[str],
    batch_size: int,
) -> OrphanSchedulePruneScope:
    """Validate an actor-scoped orphan-schedule prune, fail-closed and pre-SQL.

    An orphan prune deletes rows, so every input that would widen it beyond
    what the caller declared is refused rather than interpreted:

    - ``batch_size`` must be a positive non-``bool`` int (a zero or negative
      ``LIMIT`` is a drain that silently never converges).
    - ``declared``/``owned_actors``/``removed_actors`` must be collections
      (not bare ``str``/``bytes``), with non-blank, NUL-free actor names and
      NUL-free schedule names (``""`` is the default name and stays legal,
      whitespace-only names do not).
    - ``owned_actors`` and ``removed_actors`` must not overlap: an actor is
      either still declared or retired, and a contradictory scope could only
      be resolved by guessing which instruction won.
    - Every owned actor must declare at least one pair (the anti-empty-registry
      guard: a forgotten or empty registry would otherwise wipe every row for
      the actor), and every removed actor must declare none (retiring an actor
      still declared in code would silently delete a live schedule).
    """
    validate_positive("batch_size", batch_size)
    pairs = _normalize_declared_schedule_pairs(declared)
    owned = _normalize_prune_actors(owned_actors, what="owned_actors")
    removed = _normalize_prune_actors(removed_actors, what="removed_actors")
    overlap = sorted(set(owned) & set(removed))
    if overlap:
        raise ValueError(
            "owned_actors and removed_actors must not overlap: an actor is "
            f"either still declared or retired, not both: {overlap}"
        )
    declared_actors = {actor for actor, _ in pairs}
    owned_without_declarations = [actor for actor in owned if actor not in declared_actors]
    if owned_without_declarations:
        raise ValueError(
            "every owned actor must declare at least one (actor, name) pair; "
            "pass an actor with no declarations in removed_actors to delete all "
            f"of its schedules: {owned_without_declarations}"
        )
    removed_still_declared = [actor for actor in removed if actor in declared_actors]
    if removed_still_declared:
        raise ValueError(
            "removed actors must have no declared (actor, name) pairs; retire "
            f"the declaration first: {removed_still_declared}"
        )
    return OrphanSchedulePruneScope(
        declared=tuple(pairs),
        owned_actors=tuple(owned),
        removed_actors=tuple(removed),
        batch_size=batch_size,
    )


@dataclass(frozen=True, slots=True)
class ScheduleCreateArgs:
    """Input struct for :meth:`Backend.create_schedule` and :meth:`Backend.converge_schedule`.

    Carries every column the caller specifies at schedule creation or
    convergence time. ``next_fire_at`` is computed client-side via
    :func:`~taskq.cron.compute_next_fire_after`, seeded from the backend's
    authoritative clock: a PG-backed client anchors on the PG server clock
    (one-row ``SELECT clock_timestamp()`` via
    ``JobsClient._schedule_seed_now``, the same clock domain as the
    server-side due-check), and a pool-less client anchors on the backend's
    injected ``Clock`` (falling back to the client's ``Clock`` only if the
    backend exposes none).
    The seed is exact, not approximate: the cron loop's normal path
    recomputes every subsequent fire from the STORED fire time (only a
    miss beyond ``cron_catch_up_window`` re-anchors on the server clock),
    so the seed fixes the fire chain's phase for the schedule's life.
    """

    actor: str
    cron_expr: str
    timezone: str
    next_fire_at: datetime
    dst_strategy: DstStrategy = "skip"
    payload_factory: str | None = None
    enabled: bool = True
    owner: CronScheduleOwner = "code"
    name: str = ""
    identity_key: IdentityKey | None = None
    metadata: dict[str, object] = field(default_factory=dict[str, object])
    # Appended to preserve the positional constructor layout of existing callers.
    overlap: CronOverlap = "allow"
    """Active-job suppression mode: ``"allow"`` or ``"skip"``."""

    def __post_init__(self) -> None:
        validate_schedule_definition_fields(
            cron_expr=self.cron_expr,
            timezone=self.timezone,
            dst_strategy=self.dst_strategy,
            overlap=self.overlap,
            owner=self.owner,
        )
        self._check_no_nul_text()

    def _check_no_nul_text(self) -> None:
        """Reject a NUL (U+0000) in caller-supplied text bound as text.

        Mirrors :meth:`EnqueueArgs._check_no_nul_text`: every text column
        in the ``create_schedule`` INSERT is caller text, and an unguarded
        NUL surfaces as asyncpg ``CharacterNotInRepertoireError``
        (SQLSTATE 22021) instead of a clean ``ValueError``.
        ``cron_expr`` needs no check here, ``croniter.is_valid`` above
        already rejects it. ``metadata`` transits jsonb via
        ``jsonb_param``, which guards it at bind time.
        """
        check_no_nul_str(self.actor, what="actor")
        check_no_nul_str(self.name, what="name")
        check_no_nul_str(self.timezone, what="timezone")
        if self.payload_factory is not None:
            check_no_nul_str(self.payload_factory, what="payload_factory")
        if self.identity_key is not None:
            check_no_nul_str(self.identity_key, what="identity_key")


@dataclass(frozen=True, slots=True)
class ScheduleUpdateArgs:
    """Input struct for :meth:`Backend.update_schedule`.

    Only non-None fields are applied in the UPDATE SET clause.
    When ``enabled`` is True, the UPDATE also clears ``disabled_by = NULL``
    and resets ``consecutive_failures = 0`` and ``last_fire_error = NULL``
    unless the caller explicitly supplies ``consecutive_failures`` or
    ``last_fire_error`` (explicitly supplied fields take precedence).
    When ``enabled`` is False, the UPDATE stamps ``disabled_by = 'operator'``.

    When ``next_fire_at`` is ``None`` and at least one of ``cron_expr``,
    ``timezone``, or ``dst_strategy`` is provided, the backend locks the
    row, computes the effective ``(cron_expr, timezone, dst_strategy)``
    tuple, and recomputes ``next_fire_at`` from the backend's clock only
    when that effective tuple actually changed. Supplying ``next_fire_at``
    explicitly writes that timestamp directly without recomputing.

    Supplying ``overlap`` changes the schedule's active-job suppression mode;
    ``None`` leaves it unchanged. An ``overlap``-only change never recomputes
    ``next_fire_at``.

    To explicitly clear ``payload_factory`` (set the column to NULL),
    set ``clear_payload_factory=True``; ``None`` for ``payload_factory``
    means "don't change this field."
    """

    cron_expr: str | None = None
    timezone: str | None = None
    dst_strategy: DstStrategy | None = None
    next_fire_at: datetime | None = None
    enabled: bool | None = None
    payload_factory: str | None = None
    clear_payload_factory: bool = False
    metadata: dict[str, object] | None = None
    consecutive_failures: int | None = None
    last_fire_error: str | None = None
    # Appended to preserve the positional constructor layout of existing callers.
    overlap: CronOverlap | None = None

    def __post_init__(self) -> None:
        self._check_no_nul_text()
        if self.cron_expr is not None:
            validate_cron_expr(self.cron_expr)
        if self.timezone is not None:
            validate_timezone(self.timezone)
        if self.dst_strategy is not None:
            validate_dst_strategy(self.dst_strategy)
        if self.overlap is not None:
            validate_cron_overlap(self.overlap)
        if self.clear_payload_factory and self.payload_factory is not None:
            raise ValueError(
                "clear_payload_factory and payload_factory are mutually exclusive; "
                "use clear_payload_factory=True to set the column to NULL, "
                "or payload_factory to assign a new value"
            )

    def _check_no_nul_text(self) -> None:
        """Reject a NUL (U+0000) in caller-supplied text bound as text.

        Mirrors :meth:`ScheduleCreateArgs._check_no_nul_text`: every text
        field this struct can set is bound directly as a text parameter by
        ``backend/_schedules.update_schedule``, so an unguarded NUL
        surfaces as asyncpg ``CharacterNotInRepertoireError`` (SQLSTATE
        22021) from inside the UPDATE instead of a clean ``ValueError``
        at the boundary. Runs before ``croniter.is_valid`` and
        ``validate_timezone`` so embedded NUL bytes always report the NUL
        violation cleanly. ``metadata`` transits jsonb via
        ``jsonb_param``, which guards it at bind time.
        """
        if self.cron_expr is not None:
            check_no_nul_str(self.cron_expr, what="cron_expr")
        if self.timezone is not None:
            check_no_nul_str(self.timezone, what="timezone")
        if self.payload_factory is not None:
            check_no_nul_str(self.payload_factory, what="payload_factory")
        if self.last_fire_error is not None:
            check_no_nul_str(self.last_fire_error, what="last_fire_error")


class ScheduleRecord(BaseModel):
    """Read-only snapshot of a cron schedule row from the database.

    ``overlap`` is the stored active-job suppression mode (``"allow"`` or
    ``"skip"``): ``"skip"`` suppresses a due fire while a job stamped with
    this schedule's id is ``pending``, ``scheduled``, or ``running``.
    ``model_config = ConfigDict(frozen=True)`` enforces immutability per
    public API discipline.
    """

    model_config = ConfigDict(frozen=True)

    id: UUID
    actor: str
    name: str = ""
    cron_expr: str
    timezone: str
    dst_strategy: DstStrategy = "skip"
    overlap: CronOverlap = "allow"
    """Active-job suppression mode: ``"allow"`` or ``"skip"``."""
    payload_factory: str | None
    identity_key: IdentityKey | None = None
    enabled: bool
    disabled_by: ScheduleDisabledBy | None = None
    last_fired_at: datetime | None
    last_fire_error: str | None
    consecutive_failures: int
    next_fire_at: datetime
    metadata: dict[str, object]


@dataclass(frozen=True, slots=True)
class ScheduleConvergenceResult:
    """Result of :meth:`Backend.converge_schedule`.

    ``schedule`` is the authoritative persisted schedule row after the
    atomic insert-or-update; ``created`` is ``True`` when the call inserted
    a new row and ``False`` when it converged an existing ``(actor, name)``
    row.
    """

    schedule: ScheduleRecord
    created: bool


class BulkCancelResult(BaseModel):
    """Structured outcome of a bulk cancellation request.

    Returned by ``JobsClient.cancel_where()`` so callers can inspect
    how many jobs were cancelled directly (pending/scheduled → terminal
    'cancelled') vs how many had cooperative cancel requested (running →
    cancel_phase=1).
    """

    model_config = ConfigDict(frozen=True)

    cancelled_directly: int
    """Count of pending/scheduled jobs moved straight to terminal 'cancelled'."""

    cancel_requested: int
    """Count of running jobs with cancel_phase=1 set (cooperative cancel)."""

    cancelled_ids: tuple[UUID, ...]
    """IDs of jobs cancelled directly (pending/scheduled → cancelled)."""

    cancel_requested_ids: tuple[UUID, ...]
    """IDs of running jobs with cancel requested."""

    cap_reached: bool = False
    """True when a ``max_affected``-capped call stopped at its cap.

    It means this call wrote exactly ``max_affected`` rows, so more matching
    jobs may remain: re-run to continue, or narrow the filter first. An
    uncapped call (the default) reports ``False`` however many rows it wrote.
    """

    @property
    def total_affected(self) -> int:
        """Total jobs affected by the bulk cancel."""
        return self.cancelled_directly + self.cancel_requested


@dataclass(frozen=True, slots=True)
class ErrorInfo:
    """Structured error information for terminal writes."""

    error_class: str
    error_message: str
    error_traceback: str | None

    #: Bounds applied at construction (see ``__post_init__``).
    ERROR_CLASS_MAX_CHARS: ClassVar[int] = 500
    ERROR_MESSAGE_MAX_CHARS: ClassVar[int] = 10_000
    ERROR_TRACEBACK_MAX_CHARS: ClassVar[int] = 100_000

    def __post_init__(self) -> None:
        """Reject a NUL (U+0000) in any caller-supplied value bound as text.

        Enforced here, at construction, rather than at each write path:
        the three fields feed the terminal-write UPDATE's ``error_*`` text
        columns, and every construction site funnels through this struct,
        so a new site cannot reintroduce the gap. Text DERIVED from an
        uncontrolled exception is sanitized before construction by
        ``worker._handlers``, this guard is what makes an unsanitized
        value fail loudly instead of silently.

        Postgres rejects a NUL in ``text`` with
        ``CharacterNotInRepertoireError`` (SQLSTATE 22021), a
        ``PostgresError`` subclass that the terminal-write infra error
        classification misreads as transient, so an unguarded value
        retries forever instead of failing.  ``ValueError`` here keeps
        that classification honest.

        Oversized values are truncated (not rejected): a failure must
        still record, just bounded.  The bounds here live at this same
        construction boundary (Python, not SQL CHECK constraints), so
        every construction site, present and future, inherits them,
        and the columns stay schemaless for existing rows a CHECK would
        reject on sight.  A plain slice (no marker): length is the
        contract the suite pins.
        """
        check_no_nul_str(self.error_class, what="error_class")
        check_no_nul_str(self.error_message, what="error_message")
        if self.error_traceback is not None:
            check_no_nul_str(self.error_traceback, what="error_traceback")
        object.__setattr__(self, "error_class", self.error_class[: ErrorInfo.ERROR_CLASS_MAX_CHARS])
        object.__setattr__(
            self, "error_message", self.error_message[: ErrorInfo.ERROR_MESSAGE_MAX_CHARS]
        )
        if self.error_traceback is not None:
            object.__setattr__(
                self,
                "error_traceback",
                self.error_traceback[: ErrorInfo.ERROR_TRACEBACK_MAX_CHARS],
            )


@dataclass(frozen=True, slots=True)
class JobPage:
    """Paged result from :meth:`JobsClient.list`.  Defined at the
    protocol layer because cursor encoding is a cross-backend contract.
    ``next_cursor`` is ``None`` when no more rows exist.
    """

    jobs: list[JobRow]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class QueueDepthSummary:
    """Live depth of one queue in a :class:`QueueSummary`.

    ``pending``/``scheduled``/``running`` count only the three live
    statuses; terminal history is excluded. ``paused`` and
    ``max_concurrent`` are the queue's stored configuration, with
    ``max_concurrent`` ``None`` when the queue is uncapped or has no
    ``queues`` row.
    """

    queue: str
    pending: int
    scheduled: int
    running: int
    paused: bool
    max_concurrent: int | None


@dataclass(frozen=True, slots=True)
class QueueSummary:
    """Bounded operational snapshot of every live queue.

    ``pending_jobs``/``scheduled_jobs``/``running_jobs`` are fleet totals;
    ``queues`` carries at most the requested ``limit`` per-queue rows,
    paused queues first and then by queue name, with ``truncated`` true
    when more queues exist than were returned. ``oldest_due_age_seconds``
    is the age of the oldest scheduled job that is already due, ``None``
    when no scheduled job is due. ``expired_lease_jobs`` counts every
    ``running`` row past ``lock_expires_at``, including cancel-in-flight
    rows — distinct from the ``taskq.jobs.running.lease_expired``
    actionable-zombie gauge, which excludes in-flight cancellations within
    the cancel grace ladder. All values are captured from one consistent
    snapshot stamped at ``captured_at``.
    """

    captured_at: datetime
    pending_jobs: int
    scheduled_jobs: int
    running_jobs: int
    oldest_due_age_seconds: float | None
    expired_lease_jobs: int
    queues: tuple[QueueDepthSummary, ...]
    truncated: bool


@dataclass(frozen=True, slots=True)
class WorkerInfo:
    """One registered worker in a :class:`WorkerFleetSummary`.

    ``last_seen_age_seconds`` and ``is_alive`` are measured against the fleet
    snapshot's ``captured_at`` on the database's clock, the same instant the
    fleet counts were taken. ``running_jobs`` counts the jobs this worker
    holds in the ``running`` status now, never its attempt history.
    ``is_leader`` reports that this worker holds the ``maintenance_leader``
    row; whether that leadership is live is
    :attr:`WorkerFleetSummary.has_live_leader`, so a stale row is visible as
    such instead of being hidden. ``worker_label`` is the operator-assigned
    label, ``None`` for a worker started without one.
    """

    worker_id: UUID
    hostname: str
    pid: int
    queues: tuple[str, ...]
    started_at: datetime
    last_seen_at: datetime
    last_seen_age_seconds: float
    is_alive: bool
    is_leader: bool
    running_jobs: int
    worker_label: str | None


@dataclass(frozen=True, slots=True)
class WorkerFleetSummary:
    """Bounded operational snapshot of the registered worker fleet.

    ``workers`` carries at most the requested ``limit`` rows, freshest first,
    with ``truncated`` true when more workers are registered than were
    returned. ``active_count``/``stale_count`` and ``has_live_leader``
    describe the whole fleet at ``captured_at``, not just the returned page,
    and ``liveness_window_seconds`` is the window that classified them.
    """

    captured_at: datetime
    workers: tuple[WorkerInfo, ...]
    active_count: int
    stale_count: int
    has_live_leader: bool
    liveness_window_seconds: int
    truncated: bool


@dataclass(frozen=True, slots=True)
class BatchRow:
    """Read-model of a ``taskq.batches`` row.

    ``expected_size`` is the batch's member count. A positive value is
    authoritative: a sized batch states the count up front, which is what
    lets :meth:`Backend.enqueue_batch_atomic` write the batch row (and its
    finalizer) before the members. ``0`` is the STREAMING SENTINEL on the
    input to that method: the member count is unknown until the iterable
    drains, so the backend consumes the members first and writes the row with
    the real count. A stored row normally carries the final count; an
    intentionally-empty batch may legitimately store ``0``.
    """

    id: UUID
    queue: str
    status: BatchStatus
    expected_size: int
    consecutive_failures: int
    failure_threshold: int | None
    finalizer_job_id: UUID | None
    originating_actor: str | None
    created_at: datetime
    completed_at: datetime | None
    metadata: dict[str, object]


@dataclass(frozen=True, slots=True)
class BatchFound:
    """A managed batch whose ``batches`` row is present in the snapshot."""

    row: BatchRow


@dataclass(frozen=True, slots=True)
class BatchMembersRetained:
    """No batch row, but member evidence remains in ``live`` or ``archive``."""

    batch_id: UUID
    tier: Literal["live", "archive"]


@dataclass(frozen=True, slots=True)
class BatchNotRetained:
    """No batch row or member evidence in the retained tiers at one snapshot."""

    batch_id: UUID


type BatchLookup = BatchFound | BatchMembersRetained | BatchNotRetained
"""Honest three-way answer from :meth:`Backend.lookup_batch`."""


@dataclass(frozen=True, slots=True)
class BatchCounts:
    """Live job-count aggregate for one batch.

    Mirrors BatchCompletionStatus fields; defined at the protocol layer
    so backends do not import the client-side batch module.
    """

    total: int
    pending: int
    succeeded: int
    failed: int
    cancelled: int
    crashed: int
    abandoned: int


@dataclass(frozen=True, slots=True)
class BatchFilter:
    """Filter parameters for Backend.list_batches.

    Unlike JobFilter, this only carries fields relevant to batch queries:
    queue, active (status terminality), batch_id, limit, and cursor.
    Job-oriented fields (status, actor, tags, order_by, identity_key) are
    intentionally absent, using JobFilter for batch queries would
    silently ignore those fields, which is a type trap.

    ``cursor`` is the same mechanism as :attr:`JobFilter.cursor`: an
    opaque keyset token encoding the last row of the previous page, which
    both backends must decode identically
    (:func:`~taskq.backend._cursor.encode_batch_cursor`). It encodes
    ``(created_at, id)`` where the job cursor encodes ``(priority,
    scheduled_at, id)``, one field fewer, same ``|``-delimited shape.
    ``created_at`` alone is not a total order (the column defaults to
    ``now()``, the *transaction* timestamp, so one
    ``enqueue_batch_atomic`` stamps every row it writes identically), so
    ``id`` is the tiebreaker; it is UUIDv7 and therefore time-ordered,
    which lets both columns sort DESC together and makes the seam a
    single row-wise comparison.

    There is no ``order_by``: ``list_batches`` has exactly one ordering,
    so the cursor cannot disagree with it. ``list_jobs`` has three, and
    binds each to its own cursor shape through
    :class:`~taskq.backend._cursor.JobOrdering` for the same reason.
    """

    queue: str | None = None
    active: bool | None = None
    batch_id: UUID | None = None
    limit: int = 100
    cursor: str | None = None

    def __post_init__(self) -> None:
        # Why: no upper bound. The limit bounds one page, not the reachable
        # set -- ``cursor`` is what reaches batch 501 -- but an operator
        # asking for a large single page is paying for it themselves, and a
        # cap here would only re-break the callers that predate the cursor.
        if self.limit < 0:
            raise ValueError(f"limit must be >= 0, got {self.limit}")


# ── Backend deps protocol ───────────────────────────────────────────────
# Worker-layer dependencies consumed by PostgresBackend at construction time.
# Typed as a Protocol (not object) so pyright can verify attribute access
# without union-attr suppresssions, WorkerDeps satisfies this at runtime.


@runtime_checkable
class BackendSettings(Protocol):
    """Narrow settings protocol for PostgresBackend constructor consumption.

    WorkerSettings and _ClientSettings both satisfy this interface. The
    event-writer knobs below are declared (not getattr-probed) because the
    backend's bounded sweep paths read them directly: every settings object
    that reaches a PostgresBackend must carry them, so the contract is
    checkable rather than hoped for.
    """

    schema_name: str
    dispatch_oversample: int
    # The claim cursor's jitter reset interval, seconds; 0 disables the
    # cursor (the opt-in default). Read per dispatch round (the
    # oversample plumbing pattern), so a settings change applies without
    # rebuilding the backend.
    claim_cursor_reset_seconds: float
    dispatcher_command_timeout: float
    result_max_bytes: int
    # Rows per committed batch for every job_events writer the backend
    # drives (cancel_where, the bounded sweeps); default
    # DEFAULT_EVENT_WRITER_BATCH_SIZE.
    event_writer_batch_size: int
    # Server-side statement_timeout (ms) for one event-writer batch
    # transaction; default DEFAULT_EVENT_WRITER_STATEMENT_TIMEOUT_MS.
    event_writer_statement_timeout_ms: float
    # Server-side statement_timeout (ms) for one foreground schedule bulk-drain
    # batch (disable_schedules_for_actors, recover_auto_disabled_schedules,
    # prune_orphan_schedules); default
    # DEFAULT_SCHEDULE_DRAIN_STATEMENT_TIMEOUT_MS.
    schedule_drain_statement_timeout_ms: float
    # Degradation-tier divisor for the sweep batch breaker; default 4.
    event_writer_reduced_batch_divisor: int
    # Consecutive sweep-batch cancellations before the breaker latches; default 3.
    sweep_breaker_failure_threshold: int
    # Rolling window (seconds) the breaker counts failures within; default 600.0.
    sweep_breaker_window_secs: float
    # Bounded wait (milliseconds) for the max_pending advisory lock on the
    # single-enqueue path; default DEFAULT_MAX_PENDING_LOCK_TIMEOUT_MS (5 s).
    # Read by the PostgresBackend enqueue wrappers at the lock use sites.
    max_pending_lock_timeout_ms: float
    # Bounded wait (milliseconds) for the unique_for single-flight advisory
    # lock on the single-enqueue path; default
    # DEFAULT_UNIQUE_FOR_LOCK_TIMEOUT_MS (5 s).
    unique_for_lock_timeout_ms: float
    # Bounded wait (milliseconds) for the idempotency token INSERT's
    # speculative-lock conflict on the single-enqueue path; default
    # DEFAULT_IDEMPOTENCY_LOCK_TIMEOUT_MS (5 s).
    idempotency_lock_timeout_ms: float
    # Global ceiling on one attempt's backoff, applied by the reclaim
    # sweep's reschedule (min of the row's stamped cap and this value);
    # default DEFAULT_MAX_RETRY_BACKOFF (24 h). Read where the sweep's
    # $4 ceiling parameter is bound.
    max_retry_backoff: timedelta
    # The fleet's claim lease (seconds), the setting a worker stamps on every
    # claim it holds; default DEFAULT_CLAIM_LEASE (60 s). Read where the
    # reclaim sweep binds the one deferred lease it grants a row a
    # caller-owned emit marked instead of re-pending it on a lapse its own
    # caller transaction caused.
    lock_lease: float
    # Whether the worker DSN routes through a transaction-mode pooler
    # (TASKQ_PG_IS_POOLED). Read where the backend probes the server's
    # capabilities, so a pooler's own startup version answer is not
    # mistaken for the server's; the read carries a ``False`` fallback for
    # the same reason the enqueue lock budgets do.
    pg_is_pooled: bool


@runtime_checkable
class BackendDeps(Protocol):
    """Protocol satisfied by WorkerDeps, consumed by PostgresBackend.__init__."""

    @property
    def settings(self) -> BackendSettings:
        """Settings carrying the backend-visible knobs (see BackendSettings)."""
        ...

    @property
    def worker_pool(self) -> "asyncpg.Pool":
        """Pool for terminal writes (pg_dsn_pooled)."""
        ...

    @property
    def heartbeat_pool(self) -> "asyncpg.Pool":
        """Pool for heartbeat writes (pg_dsn_direct, heartbeat_command_timeout)."""
        ...

    @property
    def dispatcher_pool(self) -> "asyncpg.Pool | None":
        """Dispatcher pool for session-sensitive operations.

        WorkerDeps provides a non-optional Pool.  Client-side usage
        (``_ClientDeps``) may provide ``None`` when no dispatcher pool
        is needed, the constructor handles this via ``getattr``.
        """
        ...

    @property
    def pg_capabilities(self) -> "PgCapabilities | None":
        """Capabilities of the connected server, probed at startup.

        ``WorkerDeps`` and ``_ClientDeps`` set it from their own
        connection before the backend is constructed. A duck-typed deps
        without it (settings plus pools, the test and embedder shape) is
        accepted: the backend probes on first use.
        """
        ...


# ── Backend protocol ───────────────────────────────────────────────────


@runtime_checkable
class Backend(Protocol):
    """Contract that both PostgresBackend and InMemoryBackend satisfy.

    73 async methods plus five sync methods (``subscribe_wake``,
    ``subscribe_cancel_wake``, ``subscribe_leader_wake``,
    ``subscribe_wf_emit_capacity``, and ``subscribe_queue_control_wake``) and
    two class-level capability flags (80 public members) covering enqueue,
    dispatch, budgeted dispatch, queue pause/resume, heartbeat, terminal writes,
    attempt history, cancel signals, scheduling / sweeps, read, NOTIFY hooks,
    schedule CRUD, batch operations, the event cursor, the dead-letter queue,
    root-tree descendant liveness, the operator re-run and operator snooze
    admin verbs, and the three bounded operational reads
    (live-queue backlog, worker fleet, dead-letter depth).
    Method order grouped for review-grep ergonomics.

    Why monomorphic (no ``Generic[P, R]``): the backend is the DB
    adapter boundary. Payloads are stored as ``dict[str, object]`` (the
    JSONB ``payload`` column) regardless of the actor's typed payload
    model. Generic parameters here would propagate ``P`` and ``R`` into
    every method (``dispatch_batch``, ``mark_succeeded``, etc.) with no
    safety benefit at the storage layer. The worker consumer
    reconstructs the typed ``JobContext[P]`` at dispatch time using
    ``ActorRef.payload_type.model_validate(row.payload)``.
    """

    BACKEND_PROTOCOL_VERSION: ClassVar[int]

    supports_transactional_simulation: ClassVar[bool] = False
    """Whether this backend simulates transactional sub-enqueue via a
    buffer (True) or relies on real database transactions (False).

    ``PostgresBackend`` returns False, its real PG transaction provides
    the atomicity guarantee directly: sub-job INSERTs run on the open
    LOOP-scope connection and are rolled back along with the parent's
    writes if the actor raises.

    ``InMemoryBackend`` returns True, it has no real transaction
    concept, so ``SubJobEnqueuer`` buffers scalar and batch operations,
    flushing on actor success / discarding on failure. A
    third-party ``Backend`` implementation that wants transactional
    simulation in tests can opt in by overriding this to True.
    """

    supports_progress_stream: ClassVar[bool] = True
    """Whether ``JobHandle.progress_stream`` may run against this backend
    (True), or must refuse up front with :class:`NotImplementedError`
    (False).

    ``PostgresBackend`` returns True, the PG poll fallback (and the Redis
    pub/sub arm on top of it) is always available.

    ``InMemoryBackend`` returns False, it has no pub/sub channel and no
    event table to poll, so ``JobHandle.progress_stream`` raises
    ``NotImplementedError`` ("progress_stream requires Redis; in-memory
    backend does not support SSE.") before touching the transport. This
    capability flag is the production-side replacement for a
    ``client → testing`` import: the client layer asks the backend
    instead of naming the test double. A third-party ``Backend`` that
    cannot back a progress stream overrides this to False.
    """

    # ── Enqueue ────────────────────────────────────────────────────────
    async def enqueue(self, args: EnqueueArgs, *, acquire_timeout: float | None = None) -> JobRow:
        """Insert one job, optionally bounding the pool checkout by *acquire_timeout*."""
        ...

    async def enqueue_batch(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: "ConnLike | None" = None,
        enforce_max_pending: bool = True,
    ) -> list[JobRow]:
        """Insert multiple jobs in a single batched operation.

        All items in *args_list* must be validated before calling this
        method, the backend does not re-validate payloads.  The list
        must be non-empty and contain at most 1000 items (enforced by the
        client layer).

        When *enforce_max_pending* is true (the default), items carrying a
        resolved ``max_pending`` cap are admission-checked as one
        aggregate, existing pending+scheduled per actor plus this batch ,
        and admission PARTITIONS per actor: an over-cap actor's items are
        refused as a whole group, every other actor's items are inserted,
        and :class:`~taskq.exceptions.BatchMaxPendingExceededError` raises
        at the transaction boundary, after the admitted items commit when
        this call owns the transaction, immediately after the insert on a
        caller-supplied connection with an open transaction (that
        transaction's commit/rollback decides their durability). Pass
        ``enforce_max_pending=False`` only when the caller pre-admitted
        every item against current capacity (the cron tick's suppression
        preflight), where a re-check could abort an unrelated batch on a
        race.

        Returns one :class:`JobRow` per item in *args_list*, in the same
        order.  For idempotency-key collisions the existing row is
        returned; its ``id`` will differ from the requested ``args.id``.
        On a cap refusal no rows are returned, the typed error carries
        the refused item indices, the admitted count and the
        ``admitted_rows`` those admitted items resolved to (in
        admitted-item order) instead.
        """
        ...

    async def enqueue_batch_fast(
        self,
        args_list: list[EnqueueArgs],
        *,
        connection: "ConnLike | None" = None,
        enforce_max_pending: bool = True,
    ) -> int:
        """Insert multiple jobs via the COPY FROM protocol for maximum throughput.

        COPY cannot evaluate expressions or handle conflicts, so the write
        is two statements inside one transaction: a bare COPY of the
        domain-insensitive columns, then a corrective UPDATE
        (``enqueue_batch_fast_fixup``) that stamps/decides the
        clock-sensitive ones, ``status``, ``scheduled_at``,
        ``schedule_to_close``, ``result_expires_at``, from the database
        clock (``clock_timestamp()``); ``created_at`` takes its DDL
        default (``now()``).  Nothing is observable half-fixed: both
        statements commit or abort together.

        Consequences of the COPY-no-conflicts shape:

        - ``scheduled_at=None`` means immediate, the fixup's server-side
          CASE stamps it and decides ``pending``/``scheduled`` (the same
          single-arbiter contract as :meth:`enqueue`/:meth:`enqueue_batch`).
        - ``schedule_to_close_interval``/``result_ttl`` are anchored to the
          server clock at ENQUEUE time by the fixup, a future-scheduled
          item with a short interval can therefore fail DeadlineExceeded
          before it is ever dispatched.
        - A duplicate ``idempotency_key``, within the batch or already
          stored, violates the unique index and aborts the ENTIRE batch
          (all-or-nothing atomicity; nothing is written), surfacing as
          :class:`~taskq.exceptions.DuplicateIdempotencyKeyError`.
        - Items carrying a resolved ``max_pending`` cap are
          admission-checked as one aggregate before the COPY, with the
          same per-actor partition as :meth:`enqueue_batch`, within-cap
          actors' rows are COPY'd, an over-cap actor's items are refused
          and raise
          :class:`~taskq.exceptions.BatchMaxPendingExceededError` after
          the COPY commits; disable with ``enforce_max_pending=False``
          only for pre-admitted internal callers.

        Returns the count of rows written.  On success this is exactly
        ``len(args_list)``, this path never deduplicates, so the count
        never includes pre-existing rows.  The in-memory mirror implements
        the same contract: duplicates raise
        :class:`~taskq.exceptions.DuplicateIdempotencyKeyError` before
        any row is written, and the count is the number of items.

        This is a performance-focused variant of :meth:`enqueue_batch`
        (which DOES deduplicate idempotency-key collisions via ``ON
        CONFLICT``).  Use for bulk import / backfill with 10K+ rows where
        collision handling is not needed.  Max batch size is 50 000
        (client-enforced).
        """
        ...

    async def enqueue_with_conn(
        self,
        conn: "ConnLike",
        args: EnqueueArgs,
    ) -> JobRow:
        """Enqueue a job using the supplied connection.

        The connection MUST already be in an open transaction managed by
        the caller, this method does not issue BEGIN/COMMIT. The
        autonomous variant ``enqueue(args)`` acquires its own connection
        and opens a transaction internally.
        """
        ...

    # ── Dispatch ────────────────────────────────────────────────────────
    async def dispatch_batch(
        self,
        worker_id: UUID,
        queues: list[str],
        limit: int,
        lock_lease: timedelta,
    ) -> list[JobRow]:
        """Claim up to *limit* pending jobs from the unpaused queues in *queues*.

        A paused queue (``queues.paused_at`` non-NULL) is never claimed
        from; it stops new claims and never touches running jobs. Every
        implementation must honour the pause state as stored, so an
        operator's out-of-band ``UPDATE queues SET paused_at = now()`` is
        respected by the next round in every process.

        Every claimed row must project its claim-time routing queue into
        :attr:`JobRow.claimed_routing_queue`: a durable ``queue_override``
        when set, otherwise the actor's stored queue assignment for an
        unpinned re-pended (``assignment_routed``) row, otherwise the row's
        own ``queue`` label. The field defaults to ``None``, so an
        implementation that skips the projection silently falls worker
        admission back to the placement label (the moved-actor queue-cap
        bypass) instead of failing. Every non-claim read leaves the field
        ``None``; ``queue`` stays the recorded placement label.
        """
        ...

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
        """Claim pending jobs using per-queue reserved slots and weighted DRR.

        Executes independent autocommit per-queue claims on a **single**
        dispatcher-pool connection checkout (up to two passes: upfront
        reserved + DRR elastic allocation in Pass 1, and at most one bounded
        shortfall redistribution pass in Pass 2). Idle reserved slots are
        strictly non-borrowable.

        If a later queue claim fails after earlier queues already committed
        rows, raises :class:`~taskq.exceptions.BudgetedDispatchError` carrying
        the committed rows so the producer can register and enqueue them
        before handling the failure.
        """
        ...

    async def paused_queues(self, queues: Sequence[str]) -> set[str]:
        """Return the subset of *queues* currently paused.

        The read half of the pause contract ``dispatch_batch`` honours: an
        implementation answers from its own store (the ``queues`` table on
        PostgreSQL, the mirror's pause set in memory), so a caller never has
        to know which store backs a backend. The answer is read
        authoritatively on every call rather than served from a cache: a
        caller asking whether a queue is paused now must not be told what the
        process last observed up to a TTL ago.
        """
        ...

    async def set_queue_paused(self, name: str, paused: bool) -> None:
        """Pause or resume a queue, creating its ``queues`` row if absent.

        Repeated pauses preserve the original pause instant, so the age of a
        forgotten pause never resets under a controller that re-asserts the
        state. Raises :class:`ValueError` on a name the rest of TaskQ would
        reject.
        """
        ...

    async def retiring_queues(self, queues: Sequence[str]) -> set[str]:
        """Return the subset of *queues* currently retiring.

        The read half of the retirement contract: an implementation answers
        from its own store (the ``queues`` table on PostgreSQL, the mirror's
        retirement set in memory) authoritatively on every call rather than
        from a cache.
        """
        ...

    async def set_queue_retiring(self, name: str, retiring: bool) -> None:
        """Mark a queue retiring (or clear its retirement), creating its
        ``queues`` row if absent.

        Repeated retirement preserves the original retiring instant. Raises
        :class:`ValueError` on a name the rest of TaskQ would reject.
        """
        ...

    # ── Heartbeat ───────────────────────────────────────────────────────
    async def heartbeat_jobs(
        self,
        worker_id: UUID,
        lock_lease: timedelta,
        *,
        disowned: Collection[UUID] = (),
    ) -> int:
        """Renew the lock lease of every running job *worker_id* can lock,
        except the *disowned* ids, rows the worker could not record an
        outcome for, whose leases must lapse for the reclaim sweep. Returns
        the number of rows actually renewed.

        The renewal is lock-first and ``SKIP LOCKED``: a held row another
        transaction currently holds (a caller-owned emit's open transaction,
        say) is stepped over instead of waited for, so one contended row
        cannot stall the whole beat. A lower return count under contention
        therefore means "these rows were locked elsewhere this beat", not
        "ownership was lost" — the next beat or the committed caller page
        renews them."""
        ...

    async def extend_reservation_leases(
        self,
        worker_id: UUID,
        lock_lease: timedelta,
        *,
        disowned: Collection[UUID] = (),
    ) -> int:
        """Renew the reservation-slot leases of every running job
        *worker_id* holds, with the same *disowned* exclusion as
        :meth:`heartbeat_jobs`. Returns the number of slots renewed."""
        ...

    # ── Terminal writes ─────────────────────────────────────────────────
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
        """Mark a job succeeded, computing ``result_expires_at`` at completion.

        Returns the row the write itself produced, or ``None`` when the
        fence matched no row (wrong worker, missing job, already moved).
        The row is captured by the terminal statement's own result, not a
        separate read-back: an operator :meth:`retry_job` replay can
        re-pend a terminal row between the write and any later read, so
        the only replay-proof source for "this attempt's terminal row"
        (what a lifecycle hook receives) is the write's return, the same
        doctrine :meth:`mark_failed_or_retry` already carries.

        *attempt* is the attempt-identity epoch: the handler's
        dispatch-time job-row ``attempt`` snapshot. The terminal fence is
        one epoch deeper than the worker fence, the write lands only on
        a row whose current ``attempt`` matches, so a stale handler's
        write after a same-worker reclaim/redispatch (the row re-dispatched
        at ``attempt + 1`` on the same worker) no-ops exactly like a
        different worker's late write. ``None``, a caller that cannot
        present the epoch, also no-ops: a terminal write that cannot
        prove which attempt it terminates must not terminate any attempt.

        *claim_epoch* is the non-saturating claim-identity fence, the
        ``claim_epoch`` value of the handler's own claim view. The
        displayed attempt counter saturates at the smallint ceiling,
        where a reclaim plus a redispatch would hand the stale handler
        and the live one the same (worker, attempt) pair; the claim
        epoch keeps advancing, so the stale write can only no-op.
        ``None`` never satisfies the equality, the same
        cannot-prove-it doctrine *attempt* applies.

        The result reaches the backend in exactly one of two forms:
        ``result``, the actor's result dict, which the backend serializes
        exactly once (orjson via :func:`taskq._json.dumps_jsonb_str`,
        NUL-guarded), or ``result_bytes``, the result already serialized
        to orjson bytes (the exact output of :func:`taskq._json.dumps`),
        which the backend reuses as-is: bound as
        ``result_bytes.decode("utf-8")`` with ``result_size_bytes =
        len(result_bytes)`` and no second serialization.  The worker
        consumer always passes ``result_bytes`` (it serialized the result
        once already); direct callers normally pass ``result``.  Passing
        both non-None raises ``ValueError``; both ``None`` stores a NULL
        result.  The ``result_bytes`` form is NUL-guarded at the same
        boundary, raising the same ``ValueError`` the dict form raises.

        Expiry resolution, first match wins: a non-NULL stored
        ``actor_config.result_ttl`` (operator-owned) applies; otherwise
        *fallback_result_ttl*, the worker-side ``@actor(result_ttl=...)``
        literal, which the terminal-write SQL cannot see, applies;
        otherwise the row's existing ``result_expires_at`` is kept. The
        computed arms use ``clock_timestamp()``, the wall-clock time the
        write executes, not the transaction start, so neither a long
        queue wait nor a long actor runtime can make a job complete
        already expired and have its result reaped immediately.
        """
        ...

    async def mark_succeeded_with_conn(
        self,
        conn: "ConnLike",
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
        """Mark a job succeeded using the supplied connection.

        Used by the consumer when a LOOP-scope ``asyncpg.Connection`` is
        available so the success status update commits atomically with
        the actor's writes and sub-job INSERTs in the same transaction.
        The connection MUST already be in an open transaction; this
        method does not open or close one. The autonomous variant
        ``mark_succeeded(...)`` acquires its own connection.

        Returns the row the write produced as of its own statement
        (captured inside the transaction, so no later reader can race an
        operator replay), or ``None`` when the fence matched no row; see
        :meth:`mark_succeeded`.

        ``result`` / ``result_bytes`` follow the same two-form contract as
        :meth:`mark_succeeded`, pass exactly one, or neither for a NULL
        result.  ``fallback_result_ttl`` follows the same resolution rule
        as :meth:`mark_succeeded`.  ``attempt`` and ``claim_epoch`` follow
        the same fencing as :meth:`mark_succeeded`.
        """
        ...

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
        """Mark a running job failed, or schedule a retry *retry_delay* later.

        ``retry_delay=None`` is the terminal-fail arm (``status='failed'``,
        the original ``error_info`` persisted).  A non-None delay is applied
        by the backend's own clock, never the caller's: ``scheduled_at =
        now() + delay``, floored at
        :data:`taskq.constants.MIN_DEFERRAL_INTERVAL`, the same bound the
        deferral arms apply, so a failure-retry decision can never requeue
        below the deferral floor, and the ``scheduled``/``pending`` status
        derives from the effective delay alone (a sub-floor delay still
        lands ``scheduled`` at least the floor out).  The same statement
        arbitrates the ``schedule_to_close`` deadline server-side, when
        ``clock_timestamp() + effective delay`` would land past the
        deadline, the row is failed with ``error_class='DeadlineExceeded'``
        instead of retried, so app↔DB clock skew can neither void the
        retry backoff nor kill a job whose deadline has not actually
        passed.

        *attempt* is the attempt-identity epoch, see
        :meth:`mark_succeeded`. A fenced-out write (stale epoch, wrong
        worker, or a row that moved) raises
        :class:`~taskq.exceptions.WorkerOwnershipMismatch`, which
        :func:`taskq.retry.safe_mark_failed_or_retry` converts to the
        ``None`` the handlers treat as a no-op.
        """
        ...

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
        """Mark a running job cancelled by its holding worker.

        Returns the row the write itself produced (status ``cancelled``,
        the cancel-origin marker, the released lock), or ``None`` when
        the fence matched no row. The row comes off the write's own
        statement result for the same reason :meth:`mark_succeeded`
        gives: a read-back can observe a row an operator :meth:`retry_job`
        replay already re-pended, and the ``on_cancel`` hook must receive
        this attempt's terminal row.
        """
        ...

    async def write_cancel_escalation(
        self,
        job_id: JobId,
        worker_id: UUID,
        phase: Literal[2],
    ) -> bool: ...

    async def mark_abandoned(
        self,
        job_id: JobId,
        progress_seq: int = 0,
        progress_state: dict[str, object] | None = None,
    ) -> bool: ...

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
        """Release a running job back to the queue without consuming retry
        budget.

        *attempt* is the attempt-identity epoch, see
        :meth:`mark_succeeded`; a fenced-out write returns ``"noop"``.
        *claim_epoch* is the claim-identity fence, see
        :meth:`mark_succeeded`; it applies to all three arms, the two
        terminal deadline exits included.

        A non-terminal snooze/denial writes no ``job_attempts`` /
        ``job_events`` rows, it is admission control or a voluntary
        deferral, not an execution, and is counted on the job row
        (``snooze_count``, or ``rate_limit_blocked_count`` when *outcome*
        is a denial) plus OTEL.  ``max_attempts`` is never raised: the
        ceiling is a bound, not a counter.

        *outcome* admits only the four deferral/release outcomes
        (:data:`SnoozeOutcome`): ``"snoozed"`` increments ``snooze_count``,
        ``"reservation_denied"`` / ``"rate_limit_denied"`` increment
        ``rate_limit_blocked_count``, and ``"released"`` leaves both counters
        unchanged (for unstarted infrastructure or pool-capacity releases).
        An execution outcome has no arm (PG would leave the job
        stranded ``running``) and raises ``ValueError`` at the boundary
        on both backends instead.  *delay* is floored at
        :data:`taskq.constants.MIN_DEFERRAL_INTERVAL`: a non-consuming
        deferral reschedules at least that far out, so a zero delay
        cannot park the job at the head of the dispatch order.

        Every deferral shape refunds the claim's attempt increment
        (floored at 0), so no deferral, actor-requested or admission
        denial, spends retry budget.  An admission denial carries HTTP
        429 semantics: it reports that the fleet had no slot, which says
        nothing about the work, so it can neither charge the budget nor
        decide the outcome.  A denied job reschedules until capacity
        frees; its only terminal exit is its own ``schedule_to_close``
        (``"failed"``, ``DeadlineExceeded``), and the counters on the row
        are how sustained contention stays visible.

        *denial_reason* names the cause of a denial-class outcome
        (:data:`DenialReason`), ``"capacity"`` (the default) is a
        saturation denial, the store answering "full"; ``"unavailable"`` is
        the store failing to answer.  Both take the identical non-consuming
        path; the value is validated at the boundary so an undefined reason
        is refused rather than silently accepted.  It is persisted on
        exactly one surface: the ``state_change`` event detail of the
        mark_snoozed deadline arm, and only when that TERMINAL arm fires
        on a denial-keyed outcome (``reservation_denied`` /
        ``rate_limit_denied`` whose ``schedule_to_close`` has lapsed),
        where it names which starvation (saturation vs store outage)
        killed the job.  The discriminator is terminality, not
        denial-ness: every non-terminal deferral, denial or not, writes
        no event row, so grepping events for ``denial_reason`` finds
        nothing on a live denial; the row's outcome counters are the
        live-denial signal.
        """
        ...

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
    ) -> Literal["scheduled", "failed:DeadlineExceeded", "failed:MaxAttemptsExceeded", "noop"]: ...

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
        """Release a running attempt this worker cannot finish because the
               process is going away.

               The interruption releases a *started* attempt, so it does not
               refund the claim's increment: the attempt did start executing, and
               refunding it would re-create the exact attempt epoch the
               interrupted handler still holds; that handler's later terminal
               write would then pass the attempt fence and land on the
               re-dispatched attempt, and the live execution's own terminal write
        would no-op. No ``job_attempts`` row is written (an
               interruption is not an execution outcome), one ``job_events``
               state_change with ``detail.reason = 'interrupted'`` records the
               transition, and the row's ``interrupt_count`` is bumped. The
               interrupted attempt counts against the retry budget; the
               re-dispatch claims a fresh epoch at ``attempt + 1``.

               *hold* > 0 parks the row ``scheduled`` until the releasing process
               is provably gone (a job released while its coroutine may still be
               alive in this process must not be claimable elsewhere until then);
               *hold* = 0 lands the row ``pending`` at the head of the order, the
               row is genuinely free and the actor is gone, so no deferral floor
               applies. A hold that would push the row past its
               ``schedule_to_close`` fails the job on the deadline instead
               (``"failed:DeadlineExceeded"``), the same terminal exit every
               deferral arm honours.

               Fenced on ownership, the attempt epoch, and ``cancel_phase = 0``:
               an operator cancel in flight wins and the call returns ``"noop"``
               so the caller routes to the cancel ladder (the row carries the
               operator's request; the deploy must not launder it into a release:
               a row whose ``cancel_attempted_at`` is set terminalises as
               cancelled, never as available).

               *attempt* is the attempt-identity epoch, see
               :meth:`mark_succeeded`. Here it is required, not optional: a
               release that cannot prove which attempt it is handing back must
               not touch the row (``"noop"``). *claim_epoch* is the
               claim-identity fence, see :meth:`mark_succeeded`, applied to
               both arms, the deadline exit included.
        """
        ...

    # ── Attempt history ─────────────────────────────────────────────────
    async def write_attempt(self, attempt: AttemptRow) -> None: ...

    async def get_attempts(self, job_id: JobId) -> list[AttemptRow]: ...

    async def get_events(self, job_id: JobId) -> list[EventRow]: ...

    async def poll_reclaim_events(
        self,
        after_id: int,
        limit: int = DEFAULT_RECLAIM_POLL_LIMIT,
        *,
        visibility_delay: timedelta | None = None,
    ) -> list[EventRow]:
        """Return up to *limit* crash-reclaim events with ``event_id >
        after_id``, ascending, the durable cursor behind
        ``TaskQ.watch_reclaims``.

        The wall-stamp visibility margin is delay-only, never a skip: the
        poll caps returned ids strictly below the lowest still-held-back
        matching row above the cursor, so a clock step-back that inverts a
        commit's ``(occurred_at, id)`` pair (the earlier-id row stamped
        later than its sibling) delays the sibling instead of leaving it
        below an advanced cursor. Rows the ceiling withholds are returned
        in a later poll, id order preserved. The ceiling bounds delays
        only by the held row's own stamp lie: a far-future-stamped row
        blocks its higher-id tail for the size of that lie, a wait the
        margin does not measure.

        **An event can still be silently missed if a ``job_events``
        writer transaction stays open longer than the visibility-delay
        margin between its INSERT and its COMMIT**, ids are allocated at
        INSERT time but transactions commit out of order, so a
        late-committing lower-id row can land behind an already-advanced
        cursor.  Rows
        are therefore held back by a trailing-watermark filter
        (*visibility_delay*; backend-configured default when ``None`` ,
        see :data:`taskq.constants.RECLAIM_EVENT_VISIBILITY_DELAY` for
        the exact assumption and its violation modes, and
        ``PostgresBackend.check_reclaim_visibility_delay_risk`` for the
        diagnostic that makes a violation operator-visible).
        """
        ...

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
        """Scan ``job_events`` forward from *after_id*, one bounded page.

        The general lifecycle-event cursor behind ``TaskQ.watch_events``;
        :meth:`poll_reclaim_events` remains the crash-reclaim outbox's own
        partial-index query. This scan walks the ``job_events`` primary
        key (``id > after_id ORDER BY id LIMIT limit``) and applies the
        same trailing watermark and held-back ceiling described on
        :meth:`poll_reclaim_events`, so a late-committing lower-id row is
        delayed rather than skipped.

        Filters are ``None`` (unfiltered on that dimension) or a
        collection of accepted values; a bare value — a string for
        *kinds*/*actors*/*queues*, a ``UUID``/``JobId`` or UUID string
        for *job_ids* — is one value rather than a sequence of
        characters, and an EMPTY collection matches nothing on both
        backends, matching the rule the dispatch seams already follow.
        *actors* and *queues* are attributes of the owning job, so a
        filtered read resolves them through the ``jobs`` row; the join is
        confined to the bounded page, and calls that do not filter on
        either (including ``kinds``/``job_ids``-only calls) never touch
        ``jobs``.

        Returns an :class:`EventBatch` whose ``next_cursor`` advances by
        the visible raw scan (not by the delivered rows) and whose
        ``has_more`` reports whether that page filled *limit*. A filtered
        window that matches nothing therefore still advances and still
        drains, while a held-back row instead leaves ``has_more`` false.

        Raises ``ValueError`` for ``after_id < 0``, ``limit <= 0``, a
        negative *visibility_delay*, or malformed *job_ids* (a
        non-``UUID``/non-string element or an unparseable UUID string).
        Retention gaps are not detected here: a backend cannot know what
        a caller's cursor means, so the durability cursor layer in
        ``taskq.client._event_cursor`` gates every delivered stream (see
        ``EventRetentionGapError``).
        """
        ...

    async def latest_event_id(
        self,
        *,
        visibility_delay: timedelta | None = None,
    ) -> int:
        """The startup watermark a live-tail subscriber snapshots from
        (``after_id="latest"``): ``GREATEST(newest eligible id, pruned)``.

        The newest ``job_events.id`` whose ``occurred_at`` is older than
        *visibility_delay* — the backend-configured default when ``None``
        — and strictly below the lowest still-held-back row (the same
        ceiling :meth:`poll_job_events` caps its pages by, so a clock
        step-back that inverts a commit's ``(occurred_at, id)`` pair
        delays the anchor instead of skipping that row forever) — or the
        event-prune watermark when retention has emptied the table or the
        margin covers every stored row, so a fresh tail on an emptied
        schema starts at the horizon instead of at 0 (which would mean
        "replay everything retained"). Ids are allocated at INSERT time
        but commit out of order, so anchoring at the raw newest id would
        permanently skip a lower-id writer that commits after the
        snapshot; anchoring behind the same visibility margin
        :meth:`poll_job_events` holds back keeps the startup cursor below
        that writer's row, at the cost of replaying up to one margin of
        recent history under the at-least-once contract. Reads the events
        table and the prune-state singleton in one statement, i.e. one
        snapshot, so a concurrent sweep cannot land between the two
        halves.

        Raises ``ValueError`` for a negative *visibility_delay*.
        """
        ...

    # ── Cancel signals ──────────────────────────────────────────────────
    async def write_cancel_request(
        self,
        job_id: JobId,
        reason: str | None,
    ) -> bool:
        """Request cancellation of one job, recording *reason* on its
        ``cancel_request`` event.

        *reason* is free-form operator text and may be any ``str`` the caller
        holds: a lone surrogate (what ``os.fsdecode`` yields for a non-UTF-8
        argv byte) or a NUL is stored in its visible backslash-escaped form,
        which is the identity for every other string. No reason shape may abort
        the request before it is written.

        Workflow rows are not the generic verb's to cancel. A non-terminal
        workflow graph node or ``__flow__`` root raises
        :class:`~taskq.exceptions.WorkflowCancellationRequiredError`, whose
        message names the run and the verb that owns it
        (:func:`taskq.workflows.cancel_workflow_run` / ``taskq flows
        cancel``). The refusal is raised before anything is written, so the
        row keeps its status, its cancel phase, and its ledger claim. A
        missing row, an already-terminal row, and an already-cancelling
        vanilla row all return ``False``; a cancellable vanilla row — including one
        carrying a coincidental ``metadata.flow_id`` — returns ``True``.
        """
        ...

    async def cancel_where(
        self,
        filter: JobFilter,
        reason: str | None,
        *,
        max_affected: int | None = None,
    ) -> BulkCancelResult:
        """Cancel eligible jobs matching *filter* in bounded committed batches.

        Pending/scheduled jobs → terminal 'cancelled'.
        Running jobs → cancel_phase=1 (cooperative cancel + NOTIFY).

        *reason* is free-form operator text under the same shape law as
        :meth:`write_cancel_request`: any ``str`` is accepted, with lone
        surrogates stored in their visible escaped form.

        The filter's ``limit``, ``cursor``, and ``order_by`` fields are
        ignored, this is a bulk write, not a paginated read. The write is
        still not paginated in outcome: it targets every cancellable matching
        row, but executes as internally bounded committed batches,
        so a mid-operation failure leaves partial progress rather than
        rolling back everything (re-running continues; already-cancelled
        rows are skipped).

        Convergence across those batches is a bounded fixpoint, not
        absolute. The drain re-walks the match set for a bounded number
        of rounds (currently at most three) so a matching row re-pended
        mid-drain behind the scan cursor, by a snooze denial, a shutdown
        interrupt, or a reclaim, is still picked up by a later round's
        fresh scan. Under sustained concurrent re-pends the rounds can
        end with a residual still matching the filter after a normal
        return: the result counts what this call wrote, not what still
        matches. To confirm that no eligible matching row remains,
        re-probe it (for example with :meth:`list_cancel_candidates`).
        To drain a residual, re-run this call until it reports nothing
        affected; each re-run skips rows earlier calls already cancelled
        or requested, so repeated calls converge once concurrent churn
        subsides. A zero-affected result does not prove that the original
        filter is empty: terminal rows, running rows with a cancel already
        requested, and workflow-owned rows are outside the write set.

        *max_affected* caps the WRITE: at most that many rows are written by
        this call, and :attr:`BulkCancelResult.cap_reached` says whether the
        cap stopped it with matching rows possibly left. ``None`` (the
        default) is uncapped. It must be positive when set.

        **Workflow rows are skipped, not cancelled.** Workflow graph nodes
        and ``__flow__`` roots belong to the workflow cancel door and never
        appear in the result; cancel a run with
        :func:`taskq.workflows.cancel_workflow_run` (``taskq flows cancel``)
        instead. ``wf_after_terminal_effect`` leaf jobs and vanilla jobs
        carrying a coincidental ``metadata.flow_id`` are ordinary matches and
        are cancelled here.

        **Guardrail:** the client layer (:meth:`JobsClient.cancel_where`)
        rejects empty filters (no predicates) with
        :class:`EmptyFilterError`. Backend implementations receive a
        filter that has already been validated. A direct backend call
        with ``JobFilter()`` renders ``WHERE TRUE`` and cancels the
        entire table, callers using the backend directly are
        responsible for validating the filter.

        Returns a :class:`BulkCancelResult` with counts and affected IDs.
        """
        ...

    async def list_cancel_candidates(
        self,
        filter: JobFilter,
        *,
        limit: int,
    ) -> tuple[UUID, ...]:
        """The ids of the jobs a bulk cancel for *filter* would write, capped at *limit*.

        The bounded read twin of :meth:`cancel_where`: the same eligibility
        predicate (pending/scheduled, or running with no cancel in flight)
        and the same ownership partition (workflow graph nodes and
        ``__flow__`` roots are never candidates), so a review-and-confirm
        caller binds the exact eligible set it showed an operator and
        re-verifies that set before writing. A count alone cannot: queue
        churn can swap one reviewed job for another matching one between
        review and confirmation while the count stays identical.

        *limit* caps how many ids are materialised (never a whole-table
        ``COUNT(*)``), so a caller probing at ``cap + 1`` can tell "at the
        cap" from "over it"; the count is the length of the return. The
        filter's ``limit``, ``cursor``, and ``order_by`` fields are ignored,
        mirroring :meth:`cancel_where`. *limit* must be positive. The
        returned order is unspecified; callers binding the set sort it.
        """
        ...

    async def poll_cancel_flags(
        self,
        worker_id: UUID,
    ) -> list[CancelFlag]: ...

    # ── Admin operations ──────────────────────────────────────────────
    async def retry_job(self, job_id: JobId) -> bool:
        """Re-run a job that has come to rest, by re-pending it.

        An operator re-run is "run this again", so every terminal status
        is a valid source: ``failed``/``crashed``/``cancelled``, and also
        ``succeeded`` (the replay path after a bad deploy, the status
        records that the actor returned, never that its side effects were
        right) and ``abandoned`` (an infrastructure interruption, not a
        failure). ``running`` is excluded on correctness grounds:
        re-pending a row while an attempt is live races that attempt's
        terminal write and the job can execute twice concurrently.
        ``pending``/``scheduled`` are excluded because the job is already
        queued, there is nothing to put back, and re-pending would
        discard its place in the dispatch order.

        The attempt counter is not reset: an idempotent admin operation
        must not restart the counter, so a re-run job climbs to fresh
        attempt numbers and
        no ``job_attempts`` write can collide on a spent epoch's primary
        key.  ``max_attempts`` rises to ``GREATEST(max_attempts,
        attempt + 1)`` (capped at the smallint bound), which opens the
        budget gates for at least one fresh execution while a
        mid-budget re-run keeps its remaining budget.

        Workflow rows are not the generic verb's to re-arm. A workflow graph
        node or ``__flow__`` root raises
        :class:`~taskq.exceptions.WorkflowRetryRequiredError`, whose message
        names the run and the verb that owns it
        (:func:`taskq.workflows.retry_workflow_node` / ``taskq flows retry``),
        and a ``__flow__`` root additionally says the root is not a retryable
        node and a new run is the route. The workflow door re-arms only a
        ``failed`` node in a non-cancelled run; other terminal node states and
        cancelled runs require a new run too. The refusal is raised before any
        write, so the root and node keep their status, and the node keeps its
        ledger row and its dependents' stamps. A
        ``wf_after_terminal_effect`` leaf, a ``loop.escalation`` row, and a
        vanilla job carrying a coincidental ``metadata.flow_id`` are ordinary
        matches and are retried here.

        Returns ``True`` if the job was retried, ``False`` if it was not
        in a retryable state, the smallint-bound ceiling cannot rise
        past the spent attempt, the source already has a ``redriven``
        dead-letter episode (the redrive clone is the re-run; re-pending
        the source as well would execute the work twice), or the job id
        does not exist, in which case the row stays terminal rather than
        re-pending a job whose next claim would overflow.
        """
        ...

    async def snooze_job(
        self,
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        """Defer a queued job by *delay_seconds*, monotonically.

        The operator's "come back to this later": an eligible ``pending`` or
        ``scheduled`` row is re-scheduled to ``clock_timestamp() +
        delay_seconds`` in one guarded write that also appends the job's
        ``state_change`` event (``detail.reason == "admin_snooze"``).

        Monotonic by construction. A ``scheduled`` row is only ever moved
        LATER: when its current ``scheduled_at`` is already at or after the
        requested instant the write is refused as ``already_deferred_later``
        (nothing is written) instead of pulling the job forward, so repeated
        snoozes converge on the latest requested time and no operator verb
        can undo a longer deferral someone else asked for.

        *delay_seconds* is validated against the supported window
        (:func:`validate_operator_snooze_delay`) before any state is read; an
        out-of-window value raises :class:`ValueError`.

        *operator_subject* is the already-normalized operator identity
        (:func:`taskq.audit.principal_subject`) and is recorded on the event
        detail so the row's own log names who deferred it. The backend never
        re-derives it from a credentials object: a raw principal must not
        cross this boundary.

        Refusals are values, not exceptions, and are reported from the closed
        :data:`OperatorSnoozeRefusal` set in its documented precedence: an
        ineligible row, a workflow-owned row, a live attempt, a cancel in
        flight, a deferral that would outlive ``schedule_to_close``, and an
        already-later schedule all write nothing and explain themselves.
        ``snooze_count`` is deliberately untouched: that counter is the
        actor-visible business record of an actor's own ``Snooze``, and an
        operator deferral must not inflate it.
        """
        ...

    async def snooze_job_with_conn(
        self,
        conn: "ConnLike",
        job_id: JobId,
        *,
        delay_seconds: int,
        operator_subject: str,
        operator_reason: str | None = None,
    ) -> OperatorSnoozeResult:
        """Defer a queued job using the supplied connection.

        Same contract as :meth:`snooze_job`, including the refusal set and
        the delay validation, but the caller owns the transaction: the
        connection MUST already be in an open transaction it commits or
        rolls back. That is what lets an admin route span the job-row write,
        the ``job_events`` row and its ``admin_audit`` row in ONE transaction,
        so an operator sees either the whole deferral or none of it.

        The autonomous variant :meth:`snooze_job` acquires its own connection
        and opens its own transaction; an implementation that has no
        transaction concept (``InMemoryBackend``) acks the connection and
        delegates to its in-memory write.
        """
        ...

    # ── Scheduling / sweeps ─────────────────────────────────────────────
    # The sweep methods take no ``now`` parameter: the arbiter is the
    # backend's own clock (PG: ``clock_timestamp()`` in the statement;
    # InMemory: the injected Clock), a caller-supplied timestamp would be
    # a second, skewable domain mixed into the predicate.
    async def scheduled_to_pending(self) -> int:
        """Promote ``scheduled`` jobs whose ``scheduled_at`` has passed.

        The backend's own clock is the arbiter (PG evaluates
        ``scheduled_at <= statement_timestamp()`` server-side; InMemory
        compares against its injected Clock).  Returns the count of
        promoted rows.

        The promotion wakes the wake subscribers serving a promoted
        row's dispatch-routing queue (plus every unscoped subscriber);
        both backends filter on the promoted queues identically, so a
        worker serving an untouched queue is not woken. A promoted row's
        dispatch route is its durable ``queue_override`` first, then the
        actor's current assignment for an unpinned re-pended row, then its
        retained placement label.
        """
        ...

    async def deadline_sweep(self) -> int:
        """Fail pending/scheduled jobs whose ``schedule_to_close`` has passed.

        Transitions to ``failed`` with ``error_class='DeadlineExceeded'``,
        arbitrated by the backend's own clock.  Returns the count of swept
        rows.
        """
        ...

    async def reclaim_expired_locks(
        self,
        cancel_grace: timedelta,
        cleanup_grace: timedelta,
    ) -> int:
        """Reclaim ``running`` jobs whose lock has expired.

        The expiry check is arbitrated by the backend's own clock; the
        grace parameters only widen the carve-out for jobs with an
        in-flight cancel request.  Returns the count of reclaimed rows.

        A row a CALLER-owned emit marked is not reclaimed on the strength
        of a lease that lapsed while the caller's own transaction held its
        row lock: it is granted ``settings.lock_lease`` instead (see
        :func:`taskq.backend._sweeps.sweep_expired_locks`).
        """
        ...

    # ── Read ────────────────────────────────────────────────────────────
    async def get(self, job_id: JobId) -> JobRow | None:
        """One job row by id, ``None`` when it exists in neither tier.

        Both backends read the hot ``jobs`` table first and fall back to
        the archive tier (an archive hit is marked ``archived=True``),
        the same jobs-then-archive probe the CLI applies, so an id whose
        row a prune archived still answers instead of reading as missing
        (the archive fallback): PG probes ``jobs_archive``, the twin probes its
        prune simulation's ``_archive`` via ``get_archived``'s storage.
        The result-TTL sweep touches only the hot tier on both backends,
        so an archive hit reads the result columns it was archived with.
        """
        ...

    async def list_jobs(self, filters: JobFilter) -> list[JobRow]:
        """List jobs matching *filters*, returning at most ``filters.limit``
        rows in keyset-pagination order.

        ``filters.status`` accepts a single :data:`JobStatus` or a
        sequence of statuses; ``filters.unfinished`` is a meta-filter for
        non-terminal (``True``) or terminal (``False``) statuses ,
        'unfinished' here means 'not yet finished' (pending, scheduled, or
        running).  See :class:`JobFilter` for details.
        """
        ...

    # ── Dead-letter queue ───────────────────────────────────────────────
    async def list_dead_letters(
        self,
        filters: DeadLetterFilter,
        *,
        limit: int = 50,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        """Page open dead letters, newest first.

        Every returned entry is an immutable reference to a terminal job;
        read the job itself through :meth:`get` (which falls back to the
        archive tier) when the operator UI needs the payload or error text.
        ``cursor`` is the opaque keyset token from the previous page's
        :attr:`DeadLetterPage.next_cursor`; it encodes
        ``(entered_at, dead_letter_id)``. The list is always scoped to
        ``state = 'open'``: closed episodes are history and are read through
        the audit trail, not this queue.
        """
        ...

    async def get_dead_letter(self, dead_letter_id: UUID) -> DeadLetterEntry | None:
        """One dead-letter episode by id, ``None`` when no retained episode has that id.

        The id may be unknown, or its closed episode may have been pruned after
        its retention window. Unlike :meth:`list_dead_letters`, this answers
        closed episodes too, so an operator can inspect what happened after they redrove or
        discarded an entry.
        """
        ...

    async def redrive_dead_letter(
        self,
        dead_letter_id: UUID,
        *,
        request_id: UUID | None = None,
        actor_by: str | None = None,
        max_attempts: int | None = None,
        time_budget: timedelta | None = None,
    ) -> RedriveOutcome:
        """Redrive one open entry by cloning its source job.

        The source row is never mutated: a fresh ``pending`` row is created
        with a fresh attempt counter, a fresh ceiling (explicit
        *max_attempts*, else the actor's stored ``max_attempts``, else the
        source's), and metadata linking it back to this episode. The entry
        transitions to ``redriven`` in the same transaction as the clone.

        *request_id* is the caller's idempotency token: replaying it against
        an entry already redriven by that request returns
        ``already_redriven`` with the recorded clone id instead of creating
        a second clone. *time_budget* sets the clone's
        ``schedule_to_close``; without it, an already-elapsed deadline is
        cleared (a still-future one survives) so the clone is claimable.

        Hard refusals are reported, never attempted: a workflow-owned node, a
        batch member, or an indefinite-retry row whose deadline elapsed
        without an explicit *time_budget*. A source missing from both tiers
        (or whose current episode no longer matches the entry) fails closed as
        ``source_unavailable``; a still-active singleton for the actor reports
        ``skipped_singleton_active`` without aborting the caller's batch.
        """
        ...

    async def redrive_dead_letters(
        self,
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
        """Redrive up to *limit* open entries matching *filters*.

        The work is executed as bounded committed batches of *batch_size*
        entries, so a mid-operation failure leaves earlier batches committed
        and raises without an aggregate result. A completed call reports every
        examined entry as a :class:`RedriveOutcome`; refusals and unavailable
        sources stay open rather than being silently skipped. Because pages
        are newest-first, resolve or exclude persistent refusals before a
        re-run to reach older entries.

        *request_id* is recorded as audit provenance on every entry this call
        redrives. It is not a bulk replay token: a single request id cannot
        identify which entries a previous filtered run already covered, so
        only :meth:`redrive_dead_letter` uses it for idempotent replay.
        ``dry_run`` evaluates the same refusals and returns ``would_redrive``
        outcomes without writing.
        """
        ...

    async def discard_dead_letters(
        self,
        target: DeadLetterFilter | Sequence[UUID],
        *,
        reason: str,
        actor_by: str | None = None,
        limit: int = 100,
        batch_size: int = 100,
        dry_run: bool = False,
    ) -> DiscardBatchResult:
        """Close open entries as discarded, without redriving them.

        *target* is either a filter (bulk discard) or an explicit id list.
        *reason* is operator text recorded on every closed entry. The work is
        bounded and committed in batches exactly like
        :meth:`redrive_dead_letters`; ``dry_run`` returns the ids that would
        be discarded without writing.
        """
        ...

    async def prune_closed_dead_letters(
        self,
        retention: timedelta,
        *,
        batch_size: int = 1000,
    ) -> int:
        """Delete one bounded batch of prune-ready closed episodes older than *retention*.

        ``closed_at`` is the age anchor. An open episode is never age-deleted,
        however old it is, and a ``'redriven'`` episode is retained while its
        source job is still in the hot ``jobs`` table: that episode is the record
        ``retry_job``'s redriven-source guard reads. ``'discarded'`` and
        ``'source_reopened'`` episodes, and ``'redriven'`` ones whose source has
        left the hot table, are prune-eligible once aged. Two arms share the
        ``batch_size`` budget: ready rows delete first, then any remaining
        budget resolves legacy unverified ``'redriven'`` rows with at most one
        hot-``jobs`` probe each. Returns the number of rows deleted; the caller
        repeats the call to drain a deeper backlog. The maintenance leader's
        ``dlq_prune`` sweep drives that drain when closed-episode retention is
        enabled.
        """
        ...

    async def count_pending_jobs(self, actors: list[str]) -> dict[str, int]:
        """Return pending+scheduled job counts per actor.

        Returns a dict mapping actor name to count.  Only actors with
        at least one pending or scheduled job appear in the result.
        Actors not in the result have a count of zero.  The ``actors``
        list is used as an ``IN``/``any`` filter, pass all distinct actor
        names from a batch to fetch all counts in one round-trip.
        """
        ...

    async def count_active_jobs(self, queues: list[str]) -> int:
        """Count non-terminal jobs (pending, scheduled, running) whose
        effective routing queue is one of the given queues.

        The effective routing queue is the durable override first, then the
        assignment-routed actor's stored queue, then the placement label,
        so a row counts under the queue that will dispatch it, never under
        its historical label. Returns the total count across all specified
        queues. Used by the drain monitor to detect when queues are empty.
        An empty queues list returns 0.
        """
        ...

    async def has_active_descendants(
        self,
        root_job_id: JobId,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> bool:
        """Report whether any non-terminal job belongs to *root_job_id*'s tree.

        A descendant is a hot ``jobs`` row whose ``metadata["root_job_id"]``
        names *root_job_id* and whose status is still non-terminal (pending,
        scheduled, or running). The root row does not carry the marker itself,
        and terminal descendants and archived rows never count, so ``False``
        means the tree has come to rest.

        One existence read, stopped at its first match and index-served on
        Postgres by the root-lineage partial index (``jobs_active_root_descendants_idx``),
        so its cost is bounded by the live tree rather than by terminal
        history, never reading ``jobs_archive``. The index-and-query predicate
        also bounds the marker's byte length to a rendered job id, so an
        oversized legacy string under the reserved key can neither block the
        online index build nor match this read. *timeout* seconds bounds both checkout and the
        server-side statement on ``PostgresBackend``; pool adapters own their
        own checkout budget.
        :class:`ValueError` is raised eagerly for a non-positive or non-finite
        *timeout* before a connection is acquired.

        Root-tree progress streaming reads this to decide whether a stream
        whose root has already terminated may close.
        """
        ...

    async def get_actor_max_pending(self) -> dict[str, int | None]:
        """Return the stored ``actor_config.max_pending`` for every actor
        with a row.

        Key present with an ``int`` value: the stored (operator-owned)
        limit. Key present with ``None``: a row exists but the column is
        NULL (a cleared override). Key absent: no stored row. Client-side
        capacity resolution
        (:class:`taskq.client._capacity.ActorCapacityCache`) treats
        "absent" and "NULL" identically, both fall back to the
        ``@actor(...)`` literal; the distinction is preserved here only
        so observability callers can tell them apart.

        This is the enqueue-path analog of the dispatch CTE's per-cycle
        ``actor_config`` join: one small whole-table read, consumed
        through a TTL-bounded cache so the hot path pays no per-enqueue
        query.
        """
        ...

    async def queue_summary(
        self,
        *,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> QueueSummary:
        """Read a bounded snapshot of the live queue backlog.

        One consistent read (a ``REPEATABLE READ READ ONLY`` transaction
        on Postgres) answers: per-status fleet totals, the age of the
        oldest due scheduled job, expired running leases, and up to
        *limit* per-queue depth rows ordered paused-first then by queue
        name, with *truncated* set when more queues exist than were
        returned.

        Cost is bounded by the live backlog and never by terminal history:
        every count and predicate is index-served over the live statuses, and
        no terminal ``jobs`` row or ``job_attempts`` row is read. *timeout*
        seconds bounds each server-side statement. :class:`ValueError` is
        raised eagerly for a non-positive or non-finite *timeout* and a
        non-positive *limit* before a connection is acquired.
        """
        ...

    async def list_workers(
        self,
        *,
        liveness_seconds: int = 30,
        limit: int = 200,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> WorkerFleetSummary:
        """Read a bounded snapshot of the registered worker fleet.

        One consistent read answers the workers' registration facts, their
        liveness classification and age against the snapshot instant, whether
        each holds the ``maintenance_leader`` row, and how many jobs each is
        running now; plus the fleet-wide live/stale counts and whether a live
        leader holds the lease. Up to *limit* workers are returned freshest
        first, with *truncated* set when more are registered.

        The fleet counts and leader verdict describe the whole fleet, not
        only the returned page. Cost is bounded by the registered fleet and
        the live running work, never by terminal job history or attempt
        history: no terminal ``jobs`` row and no ``job_attempts`` row is
        read. *liveness_seconds* is the window that separates a live worker
        from a stale registration; *timeout* seconds bounds each server-side
        statement. :class:`ValueError` is raised eagerly for a non-positive
        ``liveness_seconds`` or *limit*, and a non-positive or non-finite
        *timeout*, before a connection is acquired.

        A backend with no worker registry (the in-memory test backend) raises
        :class:`NotImplementedError` rather than fabricating an empty fleet.
        """
        ...

    async def dead_letter_summary(
        self,
        *,
        sample_cap: int = DEAD_LETTER_DEPTH_SAMPLE_CAP,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> DeadLetterSummary:
        """Read a bounded summary of the open dead-letter queue.

        One statement answers the queue's depth and the age of its oldest
        open episode, so both describe the same moment. ``open_count`` is
        exact while it is at or below *sample_cap*; past the cap the true
        depth is only known to be greater, so ``open_count`` reports the
        sampled floor (``sample_cap``) with ``truncated`` true. Only open
        episodes count: redriven, discarded, and source-reopened ones are
        history. ``oldest_open_age_seconds`` is the oldest open episode's age
        in seconds (the database's clock), exact even when the depth is
        truncated, and ``None`` when nothing is open, never a fabricated
        ``0.0``.

        Cost is bounded by *sample_cap*: the depth read stops at ``cap + 1``
        rows through the open-episode partial index and the age read is one
        index tuple, so a deep backlog never costs a table scan. *timeout*
        seconds bounds the server-side statement. :class:`ValueError` is
        raised eagerly for a non-positive ``sample_cap`` and a non-positive or
        non-finite *timeout*, before a connection is acquired.

        A schema that predates the ``dead_letter_entries`` table answers
        ``installed=False`` with an empty summary; any other reason the table
        cannot be read raises, so an unmigrated schema or post-migration
        drift is never reported as a healthy empty queue.
        """
        ...

    # ── NOTIFY hook ─────────────────────────────────────────────────────
    def subscribe_wake(
        self, queues: Iterable[str] | None = None
    ) -> AsyncContextManager[asyncio.Event]: ...

    def subscribe_cancel_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Return an async context manager yielding a fresh ``asyncio.Event``
        that is set whenever a cancel NOTIFY arrives for any job.

        The heartbeat loop uses this to interrupt its sleep immediately on
        cancel, rather than waiting for the next scheduled tick.
        """
        ...

    def subscribe_leader_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Return an async context manager yielding a fresh ``asyncio.Event``
        that is set whenever a leader resign broadcast arrives on the
        leadership wake channel (``leader_wake_channel``).

        The election loop uses this to re-run the fenced elect immediately
        when a peer hands the lease back, rather than waiting out the
        heartbeat tick. The broadcast is a HINT: a backend with no LISTEN
        wire simply never sets the event, and the loop keeps today's tick
        cadence, which is the guarantee the crash bound rests on.
        """
        ...

    def subscribe_wf_emit_capacity(self) -> AsyncContextManager[asyncio.Event]:
        """Yield the event accelerated by emit-capacity NOTIFYs.

        Delivery is a hint only: durable pending intents and the bounded
        maintenance selection remain the correctness authority.
        """
        ...

    def subscribe_queue_control_wake(self) -> AsyncContextManager[asyncio.Event]:
        """Yield the event set when a queue-configuration change is announced.

        Fired by every write to the ``queues`` table (the change broadcast on
        ``queue_control_channel``). The worker's queue-cap refresh loop uses
        it to re-read ``queues.max_concurrent`` immediately; delivery is a
        hint only, since the table read is the authority and the loop's own
        fallback poll bounds a missed notification.
        """
        ...

    # ── Schedule crud ────────────────────────────────────────────────────
    async def create_schedule(self, args: ScheduleCreateArgs) -> ScheduleRecord: ...

    async def converge_schedule(
        self,
        args: ScheduleCreateArgs,
    ) -> ScheduleConvergenceResult:
        """Atomically insert or converge a cron schedule definition by ``(actor, name)``.

        When no row exists for ``(args.actor, args.name)``, inserts a fresh row
        with ``disabled_by = initial_schedule_disabled_by(args)`` and returns
        ``ScheduleConvergenceResult(schedule=..., created=True)``.

        On conflict with an existing ``(actor, name)`` row, updates only the
        definition columns (``cron_expr``, ``timezone``, ``dst_strategy``,
        ``overlap``, ``payload_factory``, ``identity_key``, and
        ``metadata['static_payload']``), preserves lifecycle and failure state
        (``enabled``, ``disabled_by``, ``last_fired_at``, ``last_fire_error``,
        ``consecutive_failures``) and unrelated ``metadata`` keys, updates
        ``next_fire_at`` to ``args.next_fire_at`` only when the effective
        ``(cron_expr, timezone, dst_strategy)`` tuple changed, and returns
        ``ScheduleConvergenceResult(schedule=..., created=False)``.
        """
        ...

    async def list_schedules(
        self,
        *,
        actor: str | None = None,
        enabled: bool | None = None,
        disabled_by: ScheduleDisabledBy | None = None,
        limit: int | None = None,
        cursor: UUID | str | None = None,
    ) -> list[ScheduleRecord]:
        """List cron schedules in deterministic ``id ASC`` keyset order.

        Filters compose with literal ``AND``: *actor* matches the actor name
        exactly (``""`` is a legal actor), *enabled* matches the stored flag,
        and *disabled_by* matches provenance. ``disabled_by=None`` leaves the
        provenance unfiltered rather than selecting ``IS NULL`` rows.

        *limit* caps the page; ``None`` preserves the unbounded read and a
        supplied value must be ``1..MAX_SCHEDULE_LIST_LIMIT``. *cursor* is an
        exclusive ``id > cursor`` keyset bound given as a :class:`UUID` or a
        canonical lowercase hyphenated UUID string. Callers advance with
        ``cursor=page[-1].id`` and stop on a short page
        (``len(page) < limit``); an exact multiple produces one trailing empty
        page, and a cursor-only call returns the unbounded suffix.

        Arguments are validated eagerly before storage is touched: wrong-typed
        *actor*, *enabled*, *disabled_by*, or *cursor* raise
        :class:`TypeError`; a NUL in *actor*, an unknown *disabled_by*, an
        invalid *limit* (``bool``, non-``int``, below ``1``, or above
        ``MAX_SCHEDULE_LIST_LIMIT``), or a malformed/non-canonical *cursor*
        (``InvalidQueryError``) raise :class:`ValueError`.
        """
        ...

    async def get_schedule_by_name(self, actor: str, name: str = "") -> ScheduleRecord | None:
        """Read the schedule keyed by ``(actor, name)``, ``None`` when absent.

        One indexed statement against the ``(actor, name)`` unique index;
        the caller who knows the key never pays a per-actor list scan and
        filter. ``name=""`` is the canonical default schedule name, not a
        wildcard.
        """
        ...

    async def update_schedule(
        self,
        schedule_id: UUID,
        args: ScheduleUpdateArgs,
    ) -> ScheduleRecord:
        """Update a cron schedule row; supplying ``args.metadata`` replaces the
        metadata map, whereas :meth:`converge_schedule` merges only
        ``metadata['static_payload']``."""
        ...

    async def delete_schedule(self, schedule_id: UUID) -> None: ...

    async def delete_schedule_by_name(self, actor: str, name: str = "") -> bool:
        """Delete the schedule keyed by ``(actor, name)`` in one statement.

        Returns ``True`` when a row was deleted and ``False`` when none
        existed, so a repeated call reports the second call as a no-op rather
        than an error. ``name=""`` is the canonical default schedule name,
        not a wildcard.
        """
        ...

    async def disable_schedules_for_actors(
        self,
        actors: Collection[str],
        *,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Disable currently-enabled schedules for *actors* with ``disabled_by='auto'``.

        Clears ``consecutive_failures=0`` and ``last_fire_error=None`` on every
        flipped row so bulk lane teardowns stay cleanly distinguishable from
        failure-count auto-disables. Preserves rows that are already disabled
        (including ``disabled_by='operator'``). Writing ``'auto'`` is intentional for
        feature-flagged or disabled integration lanes: when the lane is later
        re-enabled and deployed with a code-owned declaration
        (``owner="code", enabled=True``), worker startup
        (``_register_cron_schedules``) and leader takeover
        (``revert_stale_auto_disables``) automatically recover it, while
        dynamic/undeclared schedules recover via
        :meth:`recover_auto_disabled_schedules`.

        Important: because worker boot and leader takeover recover
        ``disabled_by='auto'`` rows matching a live
        ``owner="code", enabled=True`` declaration, this method is NOT a
        durable incident pause for a still-declared live lane. For a durable
        operator pause that survives worker restarts and leader takeovers, call
        :meth:`update_schedule` with ``enabled=False`` (stamping
        ``disabled_by='operator'``).

        Commits in bounded batches of at most *batch_size* rows in one
        forward-only keyset pass over ``id`` (rows inserted or re-enabled
        concurrently behind the cursor are handled by a rerun). Returns the
        exact count of rows changed from enabled to disabled (not merely
        matched). On mid-drain failure, timeout, or cancellation, earlier
        batches remain committed and re-running converges idempotently. Raises
        :class:`ValueError` if *batch_size* is not a positive integer (``>= 1``,
        rejecting ``bool``) or if any actor name contains a NUL byte, and
        :class:`TypeError` if *actors* is a bare ``str``/``bytes`` or contains
        non-string entries.
        """
        ...

    async def recover_auto_disabled_schedules(
        self,
        actors: Collection[str],
        *,
        names: Collection[str] | None = None,
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Re-enable schedules for *actors* (optionally scoped by *names*) with ``disabled_by='auto'``.

        Symmetric recovery counterpart to :meth:`disable_schedules_for_actors`
        for dynamic/undeclared schedules and failure-count auto-disables;
        code-declared lanes with ``owner="code", enabled=True`` also recover
        automatically at worker startup (``_register_cron_schedules``) and
        leader takeover (``revert_stale_auto_disables``). Resets
        ``disabled_by=NULL``, ``consecutive_failures=0``, and
        ``last_fire_error=NULL`` while preserving ``next_fire_at``,
        ``disabled_by='operator'``, and ``disabled_by IS NULL`` rows. Because
        ``next_fire_at`` is preserved, recovered rows whose stored
        ``next_fire_at`` still falls inside ``cron_catch_up_window`` will fire
        on the next cron tick, while older misses skip forward past the window.

        Commits in bounded batches of at most *batch_size* rows in one
        forward-only keyset pass over ``id`` (rows concurrently newly eligible
        behind the cursor are handled by a rerun). Returns the
        exact count of rows changed from auto-disabled to enabled (not merely
        matched). On mid-drain failure, timeout, or cancellation, earlier
        batches remain committed and re-running converges idempotently. Raises
        :class:`ValueError` if *batch_size* is not a positive integer (``>= 1``,
        rejecting ``bool``) or if any actor/name contains a NUL byte, and
        :class:`TypeError` if *actors* or *names* is a bare ``str``/``bytes``
        or contains non-string entries.
        """
        ...

    async def prune_orphan_schedules(
        self,
        declared: Collection[tuple[str, str]],
        *,
        owned_actors: Collection[str] = (),
        removed_actors: Collection[str] = (),
        batch_size: int = DEFAULT_SCHEDULE_DRAIN_BATCH_SIZE,
    ) -> int:
        """Delete stored schedules outside the *declared* keep-set, scoped by actor.

        An explicit post-rollout operation for deployments whose code declares
        its cron schedules: a renamed or removed ``(actor, name)`` declaration
        leaves its row behind, and deleting it at worker boot would race a
        rolling deploy (an old pod restarting would delete a schedule the new
        release just added). Call this after the rollout completes.

        *declared* is the caller's complete keep-set of ``(actor, name)`` keys
        for the in-scope actors: the current registry, not a delta. Keep-set
        membership ``(actor, name)`` is authoritative for *owned_actors*: any
        stored schedule on an actor in *owned_actors* whose ``(actor, name)``
        is not in *declared* (including ad-hoc operator-created rows on that
        actor) is deleted, and every stored schedule on *removed_actors* is
        deleted. Scoping by actor is the safety boundary: rows of any actor
        outside both collections are never candidates. To protect ad-hoc
        operator-created rows on an actor, either omit that actor from
        *owned_actors* or include their ``(actor, name)`` pairs in *declared*.

        Returns the exact count of deleted rows. Drained in bounded per-batch
        transactions of at most *batch_size* rows in one forward-only keyset
        pass over ``id``, so a mid-drain failure or timeout leaves earlier
        batches durably committed and re-running converges idempotently.

        Raises :class:`ValueError` when ``owned_actors`` and ``removed_actors``
        overlap, when an actor name is blank, when a schedule name is
        whitespace-only, when *batch_size* is not a positive integer (``>= 1``,
        rejecting ``bool``), when an owned actor declares no pair (the
        anti-empty-registry guard against wiping an actor from a forgotten
        registry), or when a removed actor still declares one; and
        :class:`TypeError` when a name is not a ``str`` or a collection is a
        bare ``str``/``bytes``/``bytearray``. An empty scope returns ``0``
        without issuing SQL.
        """
        ...

    # ── Batch operations ────────────────────────────────────────────
    async def enqueue_batch_atomic(
        self,
        items: Iterable[EnqueueArgs],
        *,
        batch_id: UUID,
        batch_row: BatchRow | None,
        finalizer_args: EnqueueArgs | None,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        connection: "ConnLike | None" = None,
    ) -> list[JobRow]:
        """Enqueue every item plus the optional batch row and finalizer in
        one atomic scope, returning ``[*members, finalizer]``.

        With *connection* the writes join the caller's transaction: a
        backend that supports nested transactions (PostgreSQL savepoints)
        must leave the caller's transaction usable after a refusal, and
        must open a top-level transaction when the caller's connection is
        bare. Without *connection* the backend owns the scope.

        Each member's queue comes from its ``EnqueueArgs.queue`` and the
        batch row's queue comes from ``batch_row.queue``.
        ``batch_row.expected_size`` selects the write order. A positive
        value is a sized batch: the finalizer, then the batch row, then the
        members. ``0`` is the streaming sentinel (or there is no batch row):
        the members are drained first and the row is written with the real
        count. ``batch_row.finalizer_job_id`` records the finalizer row that
        actually landed (an idempotency collision can return a different id
        than the requested one). The finalizer is never stamped with
        ``batch_id`` metadata.
        """
        ...

    async def create_batch(
        self,
        batch_id: UUID,
        queue: str,
        expected_size: int,
        failure_threshold: int | None,
        finalizer_job_id: UUID | None,
        originating_actor: str | None,
        *,
        connection: "ConnLike | None" = None,
    ) -> None: ...

    async def increment_batch_failures(
        self,
        batch_id: UUID,
        *,
        connection: "ConnLike | None" = None,
    ) -> tuple[int, int | None, int]: ...

    async def reset_batch_failures(
        self,
        batch_id: UUID,
        *,
        connection: "ConnLike | None" = None,
    ) -> int: ...

    async def abort_batch(
        self,
        batch_id: UUID,
        *,
        connection: "ConnLike | None" = None,
    ) -> int: ...

    async def complete_batch(
        self,
        batch_id: UUID,
        *,
        connection: "ConnLike | None" = None,
    ) -> bool:
        """Arbitrate the batch's completion.

        Returns whether the caller owes the batch one post-commit
        completion re-arbitration: ``True`` only on the
        transactional-caller shape whose attempt gated out at the
        tail-shape probe while *connection* was still inside its open
        transaction (a gated attempt is not ordered against the caller's
        own commit, so an all-terminal batch would otherwise be left
        'active' with no attempt left to land). The caller honors it by
        calling this method again with no ``connection=`` once its
        transaction has ended; autonomous callers are never owed one.
        """
        ...

    async def get_batch(
        self,
        batch_id: UUID,
    ) -> BatchRow | None: ...

    async def lookup_batch(
        self,
        batch_id: UUID,
        *,
        timeout: float = 5.0,  # noqa: ASYNC109  # Why: the deadline is the parameter; it becomes the server-side statement timeout.
    ) -> BatchLookup:
        """Report what retained evidence exists for *batch_id*.

        Probes strictly in order and stops on the first hit, all against one
        snapshot on Postgres: the ``batches`` row (``BatchFound``), live
        member evidence on hot ``jobs`` (``BatchMembersRetained`` with
        ``tier="live"``), then archived member evidence on ``jobs_archive``
        (``tier="archive"``); otherwise ``BatchNotRetained``. Absence of
        evidence is never a claim that the batch never existed.

        *timeout* seconds bounds pool checkout and each server-side statement
        on ``PostgresBackend``. :class:`ValueError` is raised eagerly for a
        non-number, boolean, non-finite, zero, or negative *timeout* before a
        connection or storage is touched.
        """
        ...

    async def list_batches(
        self,
        filter: BatchFilter,
    ) -> list[tuple[BatchRow, BatchCounts]]: ...

    async def count_batch_non_terminal(
        self,
        batch_id: UUID,
        *,
        connection: "ConnLike | None" = None,
    ) -> int: ...

    async def prune_old_batches(
        self,
        cutoff: datetime,
        *,
        drain_gate: Callable[[], bool] | None = None,
        acquire_timeout: float | None = None,
        statement_timeout_ms: int | None = DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS,
        batch_size: int = DEFAULT_CHUNK_SIZE,
    ) -> int:
        """Delete completed batches older than *cutoff* whose members are
        gone, one bounded batch at a time, and return the total deleted.

        *drain_gate* is called before every batch; a ``False`` return stops
        the drain, leaves the committed batches committed, and returns the
        partial total. *acquire_timeout* bounds the pool checkout that
        carries the drain. *statement_timeout_ms* defaults to
        :data:`~taskq.constants.DEFAULT_PRUNE_STATEMENT_TIMEOUT_MS` and arms
        the server-side statement bound on each self-committing batch; pass
        ``None`` explicitly to opt out. *batch_size* is the largest number of
        rows one committed batch may delete. An in-memory implementation,
        which has no pool and no server-side statement bound, validates the
        bound arguments, honours the gate, and executes in memory for parity.
        """
        ...

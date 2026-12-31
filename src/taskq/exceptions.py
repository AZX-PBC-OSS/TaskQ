"""Exception hierarchy for TaskQ.

Mirrors: control-flow exceptions like Snooze and
RetryAfter are not errors, they are signals the consumer translates into
state transitions.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from taskq._scope import Scope

if TYPE_CHECKING:
    from taskq._validation import validate_actor_payload as validate_actor_payload
    from taskq.backend._protocol import EnqueueArgs, JobId, JobRow, JobStatus
    from taskq.retry import RetryOverride

__all__ = [
    "ActorConfigDriftError",
    "ActorConfigDriftList",
    "ActorDeregistrationError",
    "ActorHasActiveJobsError",
    "ActorHasEnabledSchedulesError",
    "ActorMoveLockTimeoutError",
    "ActorNotFoundError",
    "ActorQueueAssignmentDriftError",
    "ActorQueueCoverageError",
    "ActorQueueResolutionUnavailableError",
    "BackpressureError",
    "BatchAbortedError",
    "BatchIdExistsError",
    "BatchMaxPendingExceededError",
    "ClientNotOpenError",
    "ConcurrentConnectionError",
    "CorruptJobDataError",
    "DIError",
    "DependencyCycle",
    "DuplicateIdempotencyKeyError",
    "EmptyBatchError",
    "EmptyFilterError",
    "EventRetentionGapError",
    "IdempotencyKeyActorMismatchError",
    "IdempotencyKeyLockTimeoutError",
    "IllegalStateTransition",
    "IsolatedActorError",
    "IsolatedPayloadTooLargeError",
    "IsolatedProcessCrashedError",
    "IsolatedResultValidationError",
    "JobFailed",
    "MaxActiveRunsExceededError",
    "MaxActiveRunsLockTimeoutError",
    "MaxPendingExceededError",
    "MaxPendingLockTimeoutError",
    "MissingProvider",
    "PartialBatchError",
    "PayloadValidationError",
    "PgCapabilityProbeError",
    "ProgressTooLarge",
    "ProgressTreeTooLargeError",
    "QueueRetirementBlockedError",
    "QueueRetirementSchemaError",
    "QueueRetiringError",
    "RateLimitBucketKindConflictError",
    "RateLimitCostError",
    "RateLimitCostExceededError",
    "RateLimitDependencyUnavailable",
    "RateLimitStoreCorrupt",
    "RateLimitSynchronizationError",
    "ReservationSlotShapeError",
    "ReservationSlotShapeViolation",
    "ReservationUnavailable",
    "ReservedTimerNamespaceError",
    "ResultTooLarge",
    "ResultUnavailable",
    "RetryAfter",
    "SchemaNotMigratedError",
    "ScopeViolation",
    "ScopedIdempotencyMigrationPendingError",
    "SignalAbandonedError",
    "SignalPayloadAmbiguousError",
    "SignalPayloadError",
    "SignalTimeoutError",
    "SingletonCollisionError",
    "Snooze",
    "StreamUnavailable",
    "SubEnqueueError",
    "SystemExitCarrierError",
    "TaskQError",
    "UnencodableValue",
    "UniqueForLockTimeoutError",
    "UnknownQueueError",
    "UnsupportedPostgresVersionError",
    "WorkerBootError",
    "WorkerOwnershipMismatch",
    "WorkflowCancellationRequiredError",
    "WorkflowRetryRequiredError",
    "settlement_stage_of",
    "tag_settlement_stage",
    "unwrap_system_exit",
]


class TaskQError(Exception):
    """Base for all library-raised exceptions."""


class ClientNotOpenError(RuntimeError):
    """A client operation ran before ``open()`` or after ``close()``.

    Deliberately a :class:`RuntimeError` subclass — the type every
    existing caller and test already catches on an unopened or closed
    client — so hosts can additionally catch *only* the client's
    not-open lifecycle state (the embedded admin state resolver does)
    without swallowing unrelated ``RuntimeError``s raised around it.
    Lives on this shared leaf so consumers can import it from
    :mod:`taskq.exceptions` without a runtime import of the client module.
    """


class JobFailed(TaskQError):
    """:meth:`JobHandle.wait` or :meth:`JobHandle.poll_result` saw a
    non-success terminal state.

    Carries the row so callers can inspect ``status``, ``error_class``,
    ``error_message``, and ``error_traceback``. Distinct from
    :class:`ResultUnavailable` (which means terminal but no result
    stored) and from the original actor exception (which is recorded on
    the row, not raised).
    """

    def __init__(self, row: "JobRow") -> None:
        self.row = row
        super().__init__(
            f"job {row.id} ended in {row.status!r}"
            + (f": {row.error_class}: {row.error_message}" if row.error_class else ""),
        )


class ResultUnavailable(TaskQError):
    """:meth:`JobHandle.wait` or :meth:`JobHandle.poll_result` saw a
    terminal state but no usable result.

    Causes:
    - result TTL expired before the call;
    - actor returned ``None`` while ``R`` is non-``None``
      (treated as schema mismatch, not a value);
    - row stored ``result=NULL`` for a non-success status.

    ``reason`` distinguishes the two live-result causes at the instance:
    ``"result_ttl_expired"`` when the row itself carries the expiry
    evidence (``result_expires_at`` in the past, which the retention
    sweep leaves in place on the rows it nulls). The stamp proves the
    TTL elapsed, no more: the completion write stamps
    ``result_expires_at`` even when the result itself is ``NULL`` (an
    actor that returned ``None``) and the sweep only nulls rows whose
    result was still stored, so a past stamp cannot distinguish a swept
    result from a row that never stored one. The message asserts only
    what the row proves. ``"not_stored"`` covers every other case.
    Carries the row for inspection.
    """

    def __init__(self, row: "JobRow") -> None:
        self.row = row
        expires_at = row.result_expires_at
        expired = expires_at is not None and expires_at <= datetime.now(UTC)
        self.reason: str = "result_ttl_expired" if expired else "not_stored"
        if expires_at is not None and expired:
            super().__init__(
                f"job {row.id} succeeded but the result's TTL elapsed at "
                f"{expires_at.isoformat()} before this read; no result is "
                f"stored (swept after expiry, or the actor stored none)"
            )
        else:
            super().__init__(f"job {row.id} has no stored result")


class EventRetentionGapError(TaskQError):
    """A durable event stream resumed a cursor the retention horizon passed.

    The event-prune watermark (``job_events_prune_state.pruned_through_id``,
    migration 01.00.20_02) records the highest ``job_events`` id any retention
    deleter has committed a delete below-or-at. A resumed cursor strictly
    below that bound means at least one event id the consumer never received
    was deleted: the hole can never be refilled, so the stream ends here
    instead of silently skipping to live and letting the consumer believe it
    saw everything.

    The watermark is a maximum deleted id, not a contiguous deletion
    boundary: the crash-reclaim outbox carve-out
    (``RECLAIM_OUTBOX_RETENTION_MULTIPLIER``) and terminal-job cascade
    pruning can both leave surviving rows below it. Repositioning the
    consumer to ``pruned_through_id`` skips those survivors too, while
    replaying from ``after_id=0`` re-reads every surviving row - which of
    the two losses to accept is the operator's call, and the error's
    fields carry both bounds.

    This makes a loss loud that silent polling would hide:
    no error is raised on either side, the poll simply returns the
    surviving rows and the consumer's ``async for`` read like a quiet fleet.

    The signal is conservative by design: the watermark is a union bound
    across event kinds, so it proves the feed is incomplete without proving
    which slice a consumer filters for lost a row. A cursor AT or above the
    watermark never raises: every deleted id was at or below a position the
    consumer had already passed.

    Attributes:
        cursor: the resumed cursor the poll rejected.
        pruned_through_id: the watermark it sits behind.
        stream_name: the stream the cursor belongs to, for the message; the
            default names the signal generically for a direct caller.

    Remediation: reposition the consumer past the watermark (accepting the
    recorded loss, and skipping its surviving rows too) or replay from
    ``after_id=0`` (every surviving row); or size ``event_retention_period``
    against the slowest consumer's worst outage so the horizon cannot pass
    a live cursor.
    """

    def __init__(
        self, cursor: int, pruned_through_id: int, stream_name: str = "event stream"
    ) -> None:
        self.cursor = cursor
        self.pruned_through_id = pruned_through_id
        self.stream_name = stream_name
        super().__init__(
            f"{stream_name} cursor {cursor} sits behind the event-prune "
            f"watermark {pruned_through_id}: event retention deleted events "
            f"between the cursor and the watermark before they were delivered. "
            f"The watermark is the highest deleted id, not a contiguous "
            f"boundary - the reclaim-outbox carve-out and terminal-job "
            f"cascades can leave surviving events below it - so repositioning "
            f"past it skips those survivors too, while replaying from 0 "
            f"re-reads every surviving row. The stream cannot refill the gap "
            f"and will not silently skip to live; raise "
            f"event_retention_period to keep the horizon from passing your "
            f"slowest consumer"
        )


class StreamUnavailable(TaskQError):
    """A job stream could not re-read its job row for at least its failure budget.

    Raised by either transport behind :meth:`TaskQ.stream` and
    :meth:`JobHandle.progress_stream` — the Postgres poll transport's
    fetches, and on the Redis path, the safety-net re-reads behind the
    subscription — when every fetch has failed with a pool or connection
    error for ``elapsed`` seconds (the transport's failure budget). A
    blip shorter than the budget is retried silently beyond a warning
    per failed poll; this is the end of the stream, so the caller's
    ``async for`` cannot wait forever on a database that is not coming
    back. The last failure is chained as ``__cause__``.
    """

    def __init__(
        self,
        job_id: "JobId",
        *,
        consecutive_failures: int,
        elapsed: float,
        last_error: BaseException,
    ) -> None:
        self.job_id = job_id
        self.consecutive_failures = consecutive_failures
        self.elapsed = elapsed
        self.last_error = last_error
        super().__init__(
            f"stream for job {job_id} could not re-read the job row for {elapsed:.1f}s "
            f"({consecutive_failures} consecutive poll failures); last failure: "
            f"{type(last_error).__name__}"
        )


class BackpressureError(TaskQError):
    """Base class for synchronous enqueue-time backpressure signals.

    Subclassed by SingletonCollisionError (singleton collision) and used
    directly by max_pending enforcement. The caller decides whether to
    retry, fail, or wait; the library does not block on capacity.
    """

    def __init__(self, actor: str, pending: int = 0, max_pending: int | None = None) -> None:
        self.actor = actor
        self.pending = pending
        self.max_pending = max_pending
        super().__init__(
            f"BackpressureError: actor={actor}, pending={pending}, max_pending={max_pending}"
        )


class SingletonCollisionError(BackpressureError):
    """Raised when a singleton actor already has a job in pending/scheduled/running.

    ``blocking_job_id`` is the UUID of the existing job from the Layer 1
    pre-flight query; it is ``None`` when raised from the Layer 2
    UniqueViolationError catch (the race path) because no pre-flight row
    was fetched.

    ``retry_after`` is computed from the blocking job's ``schedule_to_close``
    when available. It is ``None`` when the blocking job has no
    ``schedule_to_close`` set, or when raised from the Layer 2 catch path.

    The ``heartbeat_interval * 4`` fallback is intentionally not
    implemented, ``retry_after`` is computed from ``schedule_to_close`` only.
    Callers who need a poll cadence when ``retry_after is None`` should poll on
    their own schedule (research.md Gap 1, resolution path (a)). Reason:
    ``heartbeat_interval`` is not available at the backend enqueue boundary;
    propagating it would require enlarging the backend constructor surface and
    is out of scope.
    """

    def __init__(
        self,
        actor: str,
        blocking_job_id: UUID | None = None,
        retry_after: timedelta | None = None,
    ) -> None:
        self.blocking_job_id = blocking_job_id
        self.retry_after = retry_after
        super().__init__(actor)


class MaxPendingExceededError(BackpressureError):
    """Raised when an actor's max_pending queue-depth limit is reached.

    ``current_count`` is the count of pending+scheduled jobs at the time
    of the pre-flight check. ``max_pending`` is the configured limit.
    The caller decides whether to retry, fail, or wait; the library does
    not block on capacity.
    """

    hint = (
        "Inside an actor body, prefer `raise Snooze(delay)` over letting this "
        "reach the retry classifier: a full queue is backpressure, not a "
        "failure, and a Snooze defers without spending the job's retry budget."
    )

    def __init__(self, actor: str, current_count: int, max_pending: int) -> None:
        self.current_count = current_count
        super().__init__(actor, pending=current_count, max_pending=max_pending)


class MaxPendingLockTimeoutError(BackpressureError):
    """Raised when the advisory-lock wait bounding a capped actor's exact
    count-then-insert exceeded its budget.

    Distinct from :class:`MaxPendingExceededError`: the cap was never
    observed -- this enqueue lost the race to even run the check, waiting
    behind other producers on the same ``(schema, actor)`` lock until the
    budget expired. The caller's correct response is the same as for a cap
    rejection (retry later, or shed load), so this is raised from the same
    :class:`BackpressureError` family and recorded against the same
    ``taskq.backpressure.errors`` counter (``kind="max_pending_lock_timeout"``).

    ``timeout_ms`` is the budget that expired. ``pending`` is 0 and
    ``max_pending`` is ``None`` -- no count was taken.

    Deliberately not a subclass of :class:`MaxPendingExceededError`: that
    class means "the cap is full" and carries the observed count; a lock
    timeout means "too contended to check" and conflating the two would
    mislead handlers that react to a full queue (e.g. by logging the
    count). Catch :class:`BackpressureError` to treat both the same way.
    """

    def __init__(self, actor: str, timeout_ms: float) -> None:
        self.timeout_ms = timeout_ms
        # BackpressureError.__init__ stamps actor/pending/max_pending and a
        # generic message; args is re-set afterwards so the message names
        # the actual condition (a bounded-wait loss, not a cap rejection).
        super().__init__(actor, pending=0, max_pending=None)
        self.args = (
            f"backpressure: enqueue for actor {actor!r} could not acquire the "
            f"max_pending advisory lock within {timeout_ms:g} ms of contention "
            "(the exact cap check was not reached). Retry later or shed load, "
            "exactly as for MaxPendingExceededError.",
        )


class MaxActiveRunsExceededError(BackpressureError):
    """Raised when a workflow's declared ``max_active_runs`` cap is full.

    A workflow root cap bounds every non-terminal run of that workflow
    (``pending``, ``scheduled``, ``running``), including HITL-held and
    backpressure-parked runs. This is why the cap cannot reuse the
    vanilla ``max_pending`` semantics, since that count excludes ``running``.
    The refusal is backpressure, not failure: the caller decides to retry
    later or shed load, and a parent step adopting a child flow turns it
    into a ``Snooze`` instead of spending retry budget.

    ``workflow`` names the workflow whose cap was reached (the registered
    name, bounded cardinality), ``active_runs`` is the count observed
    under the admission lock, and ``max_active_runs`` is the effective
    cap (the declared value, or the caller's tighter per-call override).
    """

    hint = (
        "Inside a workflow body, prefer `raise Snooze(delay)` over letting this "
        "reach the retry classifier: a full active-run window is backpressure, "
        "not a failure, and a Snooze defers without spending the job's retry budget."
    )

    def __init__(self, workflow: str, active_runs: int, max_active_runs: int) -> None:
        self.workflow = workflow
        self.active_runs = active_runs
        self.max_active_runs = max_active_runs
        super().__init__(workflow, pending=active_runs, max_pending=max_active_runs)
        self.args = (
            f"backpressure: workflow {workflow!r} already has {active_runs} active "
            f"runs (max_active_runs={max_active_runs}); no fresh run was created. "
            "Retry later or shed load.",
        )


class MaxActiveRunsLockTimeoutError(BackpressureError):
    """Raised when the advisory-lock wait bounding a workflow's
    active-run admission exceeded its budget.

    Distinct from :class:`MaxActiveRunsExceededError`: the cap was never
    observed because this create lost the race to even run the count, waiting
    behind other producers of the same workflow on its
    ``taskq:wf:max_active_runs:<schema>:<workflow>`` lock until the budget
    expired. The caller's correct response is the same as for a cap
    rejection (retry later, or shed load), so this is raised from the
    same :class:`BackpressureError` family and recorded against the same
    ``taskq.backpressure.errors`` counter
    (``kind="max_active_runs_lock_timeout"``).

    ``workflow`` names the contended workflow. ``timeout_ms`` is the
    budget that expired.
    """

    def __init__(self, workflow: str, timeout_ms: float) -> None:
        self.workflow = workflow
        self.timeout_ms = timeout_ms
        super().__init__(workflow, pending=0, max_pending=None)
        self.args = (
            f"backpressure: a fresh run of workflow {workflow!r} could not acquire "
            f"the active-run admission lock within {timeout_ms:g} ms of contention "
            "(the cap check was not reached). Retry later or shed load, exactly "
            "as for MaxActiveRunsExceededError.",
        )


class ActorMoveLockTimeoutError(TaskQError):
    """Raised when a bounded advisory lock an actor queue move needs was not acquired.

    A move serializes on two advisory locks: the per-actor move lock, so two
    moves of one actor cannot interleave their carry, backlog drain, and
    assignment flip, and the target queue's move slot, so a concurrent queue
    purge cannot delete the configuration the move's committed drain batches
    rely on before the assignment flip protects it. When the wait for either
    expires because another operator action holds it or the holder is wedged,
    the move raises this error before writing anything. ``actor`` names the
    actor whose move was refused, ``timeout_ms`` is the budget that expired,
    and ``lock`` names which of the two locks was contended. Retry once the
    holder releases the lock.
    """

    def __init__(self, actor: str, timeout_ms: float, *, lock: str = "per-actor move") -> None:
        self.actor = actor
        self.timeout_ms = timeout_ms
        self.lock = lock
        super().__init__(
            f"actor queue move for {actor!r} could not acquire the {lock} "
            f"advisory lock within {timeout_ms:g} ms: another operator action "
            "holds it or the holder is wedged. Nothing was written; retry once "
            "the holder releases the lock."
        )


class UniqueForLockTimeoutError(TaskQError):
    """Raised when the advisory-lock wait bounding a ``unique_for``
    single-flight check exceeded its budget.

    Two surfaces share it because the situation is one situation: a vanilla
    ``unique_for`` enqueue's preflight-then-insert, and a workflow run create
    carrying ``identity_key`` + ``unique_for``. In both, the contention scope
    is a single logical entity's identity, the dedup answer could not be
    determined in time, and nothing was written.

    Distinct from :class:`MaxPendingLockTimeoutError` on purpose. That
    error is a :class:`BackpressureError`: the caller's own load filled
    the contention scope (every producer of a capped actor), the cap
    check never ran, and the correct response is the same as for a cap
    rejection, retry later or shed load. This error means the DEDUP
    ANSWER for one ``(schema, actor, identity_key)`` could not be
    determined in time: the contention scope is a single logical
    entity's identity (a same-key stampede, or a black-holed holder the
    server has not yet reaped), nothing about capacity is wrong, and the
    correct response is to RETRY the same operation, by then the winner's
    row is typically committed and the preflight returns it as a dedup
    hit, which is the very outcome the wait existed to produce.
    Deliberately not a :class:`BackpressureError` so handlers that react
    to backpressure by shedding load or logging queue counts cannot
    misreact. The vanilla enqueue records ``kind=unique_for_lock_timeout``
    separately from its capacity kinds; the workflow create emits its own
    ``workflow_unique_for_lock_timeout`` warning without recording
    backpressure.

    ``identity_key`` names the contended entity. ``timeout_ms`` is the
    budget that expired. The dedupe attempt inserted nothing. On a
    pool-owned transaction the loser's transaction rolled back before any
    write; on a caller-owned vanilla transaction (``enqueue_with_conn`` /
    ``TaskQ.with_conn``) the savepoint the bounded acquire used rolled
    back, the transaction remains usable, and durability of anything the
    CALLER wrote alongside is the caller's decision, not this error's
    claim to make. A workflow create owns its create transaction.
    """

    def __init__(self, actor: str, identity_key: str, timeout_ms: float) -> None:
        self.actor = actor
        self.identity_key = identity_key
        self.timeout_ms = timeout_ms
        super().__init__(
            f"unique_for deduplication for actor or workflow {actor!r} "
            f"identity_key {identity_key!r} could not acquire the single-flight "
            f"advisory lock within {timeout_ms:g} ms of contention, so the dedup "
            "check did not run and nothing was inserted. Retry the same enqueue or "
            "workflow create: once the holder's row is visible, the retry typically "
            "dedupes against it."
        )


class IdempotencyKeyLockTimeoutError(TaskQError):
    """Raised when the bounded wait for an idempotency token insert
    exceeded its budget.

    The third member of the enqueue serialization family, after
    :class:`MaxPendingLockTimeoutError` (capacity) and
    :class:`UniqueForLockTimeoutError` (single-flight identity): the
    speculative ``ON CONFLICT (idempotency_scope, idempotency_key) DO
    NOTHING`` token INSERT blocks on another transaction's UNCOMMITTED
    same-pair row, Postgres must wait for that transaction's uniqueness
    verdict, and on a transactional consumer the holder IS the actor's
    own open transaction, whose runtime is unbounded by default
    (``default_start_to_close`` = None). The wait is bounded by a
    ``lock_timeout`` scoped to the INSERT's savepoint; on expiry the
    DEDUP ANSWER for that one ``(idempotency_scope, idempotency_key)``
    pair could not be determined in time, which is
    :class:`UniqueForLockTimeoutError`'s exact situation and therefore
    takes its treatment: retry the same enqueue, once the holder's
    transaction resolves, the retry either dedupes against the committed
    token or inserts fresh. Deliberately not a
    :class:`BackpressureError` (nothing about capacity is wrong) and
    deliberately not recorded against ``taskq.backpressure.errors``;
    the ``idempotency-lock-timeout`` log event carries the
    observability instead.

    This enqueue wrote nothing: the savepoint that carried the GUC and
    the INSERT rolled back first, so the caller's transaction remains
    usable, the same caller-owned-transaction discipline the singleton
    collision's savepoint established.
    """

    def __init__(
        self,
        actor: str | None,
        idempotency_key: str,
        timeout_ms: float,
        *,
        idempotency_scope: str | None = None,
    ) -> None:
        self.actor = actor
        self.idempotency_key = idempotency_key
        self.idempotency_scope = idempotency_scope
        self.timeout_ms = timeout_ms
        super().__init__(
            f"enqueue for actor {actor!r} idempotency_key {idempotency_key!r} "
            f"(scope {idempotency_scope!r}) could not resolve the speculative token "
            f"insert within {timeout_ms:g} ms, another transaction holds an "
            "uncommitted same-pair token (on a transactional consumer, the actor's "
            "own open transaction). Nothing was inserted; retry the same enqueue, "
            "once the holder's transaction resolves, the retry dedupes or inserts."
        )


class IdempotencyKeyActorMismatchError(TaskQError):
    """An idempotency hit resolved to a job of a DIFFERENT actor.

    Uniqueness is ``(idempotency_scope, idempotency_key)``, schema-wide, so
    two actors sharing a key collide. A same-actor hit is a dedup and returns
    the existing row; a cross-actor hit cannot be one, the caller asked for
    THIS actor's job and would receive a handle whose result is another
    actor's, indistinguishable from a successful dedup, so it is refused.
    The composite index here cannot include the actor without a migration,
    so the hit is checked after the fact and refused instead of silently
    resolved.

    Nothing was inserted (single enqueue: the arbiter skipped the row; batch:
    the whole batch is rolled back, all-or-nothing like a singleton
    collision; batch fast: the COPY aborts the whole batch the same way).
    Namespace keys per actor (``"send_receipt:order_123"``) or
    give the two actors different ``idempotency_scope`` values.

    ``existing_job_id`` names the stored job the key matched; it is ``None``
    when the collision is between two items of the same fast-path batch,
    where no row was stored for either.
    """

    def __init__(
        self,
        *,
        actor: str,
        existing_actor: str,
        existing_job_id: UUID | None,
        idempotency_key: str,
        idempotency_scope: str | None,
    ) -> None:
        self.actor = actor
        self.existing_actor = existing_actor
        self.existing_job_id = existing_job_id
        self.idempotency_key = idempotency_key
        self.idempotency_scope = idempotency_scope
        matched = (
            f"matched job {existing_job_id} of actor {existing_actor!r}"
            if existing_job_id is not None
            else f"collided with an item of the same batch for actor {existing_actor!r}"
        )
        super().__init__(
            f"enqueue for actor {actor!r} with idempotency_key {idempotency_key!r} "
            f"(scope {idempotency_scope!r}) {matched}: keys are unique per scope "
            "across actors, and a hit on another actor's job is not a dedup of this "
            "one. Nothing was enqueued. Namespace the key per actor or use a "
            "different idempotency_scope."
        )


class BatchMaxPendingExceededError(BackpressureError):
    """A bulk enqueue partitioned its admission per actor and refused some.

    Raised by :meth:`~taskq.backend._protocol.Backend.enqueue_batch` /
    :meth:`~taskq.backend._protocol.Backend.enqueue_batch_fast` (and every
    client path riding them) when one or more actors' items exceed their
    effective ``max_pending``: the within-cap actors' items are inserted
    first, then this error raises naming the refusals, the bulk-tier
    sibling of :class:`PartialBatchError`, which is the house shape for
    partial batch admission (succeeded count + failed indices + typed
    per-failure exceptions).

    An over-cap actor's items are refused as a whole group, never
    partially filled up to the cap: the single-enqueue path refuses a
    capped enqueue outright, and a partial fill would admit an arbitrary
    prefix of the caller's items that the caller never chose.

    Fields:

    - ``refusals``, one :class:`MaxPendingExceededError` per over-cap
      actor (``actor``, ``current_count`` at the admission check, the
      effective ``max_pending``).
    - ``refused_indices``, actor name -> indices into the caller's items
      list of that actor's refused items. For
      :meth:`~taskq.client.JobsClient.enqueue_batch_streaming`'s chunked
      path the indices are stream-global and the stream stops at the
      refusing chunk: items after it were never attempted.
    - ``admitted_count``, how many items were admitted and inserted by
      the raising call.
    - ``admitted_rows``, the rows those admitted items resolved to, in
      admitted-item order (a deduplicated item resolves to its stored
      holder). This is what lets a caller reconcile the handles it
      already holds for a partially admitted batch instead of leaving
      them pointing at ids no row carries. Empty on the paths that return
      no handles at all, the COPY fast path and the chunked streaming
      remap, where there is nothing to reconcile.

    Durability of the admitted items depends on the path: committed when
    the call owned its transaction (no caller-supplied connection, one
    pool transaction per call/chunk); inserted-but-uncommitted on a
    caller-supplied connection with an open transaction, where that
    transaction's commit/rollback decides. ``enqueue_batch`` /
    ``enqueue_batch_streaming`` with ``failure_policy`` or ``finalizer``
    and no connection (the atomic path) never raises this error, its
    single transaction keeps the legacy all-or-nothing contract and
    raises plain :class:`MaxPendingExceededError` with nothing committed.

    Deliberately not a :class:`MaxPendingExceededError` subclass: handlers
    written for the pre-partition contract assume that a raised
    ``MaxPendingExceededError`` left nothing enqueued. Under this error
    part of the batch IS stored, a blind whole-batch retry would
    duplicate the admitted items. Catch this type explicitly and retry
    only the refused indices, or give items ``idempotency_key``s so a
    whole-batch retry deduplicates against the admitted rows.

    The same hazard reaches handlers written against the shared base:
    ``except BackpressureError`` catches this error too, and the
    base's contract ("the caller decides whether to retry, fail, or
    wait") predates partial admission. A generic backpressure handler
    that retries the whole batch MUST first consult
    ``admitted_count`` / ``refused_indices``, retry only the refused
    items, or rely on ``idempotency_key``s, otherwise it duplicates
    the admitted items on every retry.
    """

    def __init__(
        self,
        *,
        refusals: list[MaxPendingExceededError],
        refused_indices: dict[str, list[int]],
        admitted_count: int,
        admitted_rows: "tuple[JobRow, ...]" = (),
    ) -> None:
        self.refusals = refusals
        self.refused_indices = refused_indices
        self.admitted_count = admitted_count
        self.admitted_rows = admitted_rows
        # Why attribute mirrors of the first refusal: BackpressureError
        # consumers (metrics, generic handlers) read .actor/.pending/
        # .max_pending; multi-actor callers should read .refusals.
        self.actor = refusals[0].actor if refusals else ""
        self.pending = refusals[0].current_count if refusals else 0
        self.max_pending = refusals[0].max_pending if refusals else None
        detail = "; ".join(
            f"{r.actor} (pending={r.current_count}, max_pending={r.max_pending}) "
            f"refused at item indices {refused_indices.get(r.actor, [])}"
            for r in refusals
        )
        # Why the skipped super().__init__: BackpressureError builds a
        # single-actor message; this error's facts are multi-actor, so the
        # message is composed here and set through the grandparent.
        super(BackpressureError, self).__init__(
            f"BatchMaxPendingExceededError: {admitted_count} items admitted; {detail}"
        )


class PayloadValidationError(TaskQError):
    """Pydantic validation failed at enqueue or dispatch.

    At enqueue: raised before the row is inserted ('fail at the door').
    At dispatch: causes the job to transition to 'failed' with
    error_class='PayloadValidationError'. Non-retryable in both cases
    regardless of the actor's retry policy.

    ``item_index`` is the failing item's position in the CALLER's
    coordinate space (the batch list / the streaming caller's stream)
    whenever the raise site knows one, batch per-item guards and their
    remapping boundaries populate it, so a handler or retry tool reads
    the position as a field instead of parsing the message. ``None``
    is the no-coordinate case: single-item enqueue, dispatch-time
    validation, non-itemized configuration errors. The message embeds
    the same index for humans; the field is the machine-readable copy.
    """

    def __init__(
        self,
        detail: str,
        *,
        actor: str | None = None,
        payload_schema_ver: str | None = None,
        validation_errors: list[dict[str, object]] | None = None,
        item_index: int | None = None,
    ) -> None:
        self.actor = actor
        self.payload_schema_ver = payload_schema_ver
        self.validation_errors: list[dict[str, object]] = validation_errors or []
        self.item_index = item_index
        super().__init__(detail)


def __getattr__(name: str) -> object:
    """Lazy runtime re-export of ``validate_actor_payload``.

    The implementation lives in :mod:`taskq._validation` (the sanitized
    variant: ``include_url=False, include_input=False`` and no raw-payload
    embedding). It cannot be re-exported at module level here because
    ``taskq._validation`` imports ``PayloadValidationError`` from this
    module, a module-level ``from taskq._validation import ...`` would be
    circular and blow up whenever ``taskq._validation`` is imported first.
    PEP 562 module ``__getattr__`` resolves the name only when requested,
    by which time both modules are fully initialized.
    """
    if name == "validate_actor_payload":
        from taskq._validation import validate_actor_payload

        return validate_actor_payload
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


class CorruptJobDataError(TaskQError):
    """A stored jsonb column decoded to something its boundary refuses.

    Two shapes trigger it, both classified at the decode boundary:

    - Text that is not valid JSON at all (a hand-corrupted row, schema
      drift to ``text``, an interop writer), through
      :func:`taskq.backend._records.jsonb_to_dict` or its user-content
      sibling :func:`taskq.backend._records.jsonb_to_value`.
    - Valid JSON whose body is not the object the row contract declares
      (a list or scalar in a dict-typed field, e.g. a row written by a
      different version's codec), through :func:`jsonb_to_dict` only.
      That shape gate covers the ROW-CONTRACT dict fields TaskQ itself
      owns and indexes into (``metadata``, ``progress_state``, the
      rate-limit ``state``, ``detail``). The USER-CONTENT columns
      (``result``, ``payload``) hold the actor's data and declare no
      shape, so they decode through :func:`jsonb_to_value` with only the
      malformed-text guard: a valid list or scalar round-trips.

    The raw driver/JSON errors (``meteorjson.JSONDecodeError``, a
    ``ValueError``) are re-raised as this class so every consumer sees
    one named ``error_class`` instead of a driver vocabulary word.

    Non-retryable by construction: the bytes on disk cannot change by
    re-reading them. The dispatch claim boundary
    (:mod:`taskq.backend._dispatch`) catches this class per claimed row,
    writes the row's terminal failure with
    ``error_class='CorruptJobDataError'`` through the same fused
    ``mark_failed`` statement every other failure uses, and dispatches
    the round's remaining healthy rows, so one poisoned row can neither
    crash the worker through the producer loop's unexpected-failure
    backstop nor loop forever through claim and lease-sweep reclaim.
    """

    def __init__(self, detail: str, *, column: str | None = None) -> None:
        self.column = column
        super().__init__(detail)


class ResultTooLarge(TaskQError):
    """Terminal result exceeded ``WorkerSettings.result_max_bytes``.

    Non-retryable: the actor already ran to completion and a re-run returns
    the same oversized value, so retrying only burns the remaining attempts
    (re-running the actor's side effects each time) before the job fails
    anyway. Classified alongside ``PayloadValidationError`` in
    :meth:`taskq.retry.RetryClassifier.classify`.
    """


class UnencodableValue(TypeError):
    """A value no UTF-8 JSON encoding accepts, so no PG ``text``/``jsonb``
    form of it exists.

    The canonical case is a lone surrogate (``"\\udcff"``, exactly what
    ``os.fsdecode`` of a non-UTF-8 filename byte yields): a legal Python
    ``str`` that meteorjson refuses to encode. Non-``str`` dict keys and
    objects the fallback cannot convert raise the same class. Raised by
    :func:`taskq._json.dumps`, the single serialization boundary, so
    every producer sees one class; subclassing :class:`TypeError` keeps
    the historical orjson contract every ``except TypeError`` caller and
    wording pin already relies on.

    Non-retryable wherever the producer already ran (an actor result): a
    re-run reproduces the same unencodable value, so retrying only burns
    the remaining attempts, the exact burn :class:`ResultTooLarge`
    exists to prevent. Classified alongside it in
    :meth:`taskq.retry.RetryClassifier.classify`. The durable-write
    boundary (:func:`taskq._json.dumps_jsonb_str`) instead escapes the
    unencodable codepoints, mirroring :func:`taskq._json.sanitize_nul_str`:
    rejecting there would strand the very work the value describes.
    """


class ProgressTooLarge(TaskQError):
    """Raised when progress data payload exceeds the configured size limit.

    ``limit`` is the configured cap in bytes (``WorkerSettings.progress_data_max_bytes``).
    ``actual`` is the serialised byte length of the ``data`` dict that was rejected.
    Non-retryable: the caller must reduce the payload before retrying.
    """

    def __init__(self, limit: int, actual: int) -> None:
        self.limit = limit
        self.actual = actual
        super().__init__(f"Progress data payload {actual}B exceeds limit {limit}B")


class ProgressTreeTooLargeError(TaskQError):
    """A root-tree progress stream tracked more distinct jobs than its bound.

    A tree stream keeps one ``(last_seq, last_status)`` entry per distinct job
    it delivers, because that entry is what suppresses a job's duplicate
    events; the 4096-job bound is what keeps that state finite. Past the bound
    the stream fails closed and raises this error rather than evicting an
    earlier job id: evicting forgets that job's last event, so its next event
    would be delivered as new and the dedup bound would be defeated. Split the
    work across narrower trees instead.

    ``root_job_id`` names the tree, ``limit`` the bound that was reached, and
    ``tracked`` how many distinct jobs the stream was already tracking. The
    stream's Redis subscription and PostgreSQL reads are released on the way
    out, so the caller can open another stream immediately.
    """

    def __init__(self, root_job_id: UUID, *, limit: int, tracked: int) -> None:
        self.root_job_id = root_job_id
        self.limit = limit
        self.tracked = tracked
        super().__init__(
            f"progress stream for root job {root_job_id} is tracking {tracked} distinct "
            f"jobs, at the {limit}-job tree bound. The stream fails closed rather than "
            f"silently dropping earlier job ids; stream narrower roots, or read "
            f"descendant rows directly."
        )


class ScopeViolation(TaskQError):
    """A provider depends on a shorter-lived scope than its own."""

    def __init__(
        self,
        *,
        from_scope: Scope,
        to_scope: Scope,
        type_name: str,
        dependent: str,
    ) -> None:
        self.from_scope = from_scope
        self.to_scope = to_scope
        self.type_name = type_name
        self.dependent = dependent
        super().__init__(
            f"{from_scope.name}-scoped {dependent} depends on {to_scope.name}-scoped {type_name}"
        )


class DependencyCycle(TaskQError):
    """A cycle was detected in the provider graph."""

    def __init__(self, cycle_path: list[str]) -> None:
        if len(cycle_path) < 2:
            raise ValueError(
                f"cycle_path must contain at least 2 entries (got {len(cycle_path)!r})"
            )
        self.cycle_path = list(cycle_path)
        super().__init__(f"dependency cycle: {' -> '.join(cycle_path)}")


class MissingProvider(TaskQError):
    """A type was injected but no provider is registered."""

    def __init__(self, *, type_name: str, required_by: str) -> None:
        self.type_name = type_name
        self.required_by = required_by
        super().__init__(f"no provider registered for {type_name} (required by {required_by})")


class DIError(TaskQError):
    """Base for DI engine errors not covered by startup-validation.

    Raised by the solver at resolution time for malformed annotations (e.g.
    multiple Scope markers in one Annotated parameter) or unresolvable
    forward references in actor signatures. Distinct from MissingProvider /
    ScopeViolation / DependencyCycle, which are raised at startup
    validation.
    """


class Snooze(TaskQError):
    """Job returns control with new scheduled_at; does not consume retry budget."""

    def __init__(self, delay: timedelta) -> None:
        if delay < timedelta(0):
            raise ValueError(f"delay must be non-negative, got {delay!r}")
        super().__init__(f"snooze for {delay}")
        self.delay = delay


class RetryAfter(TaskQError):
    """Schedule retry at specific delay. Consumes retry budget by default."""

    def __init__(self, delay: timedelta, *, consume_budget: bool = True) -> None:
        if delay < timedelta(0):
            raise ValueError(f"delay must be non-negative, got {delay!r}")
        super().__init__(f"retry after {delay}")
        self.delay = delay
        self.consume_budget = consume_budget


class ReservationUnavailable(TaskQError):
    """A ConcurrencyReservation slot could not be acquired.

    When the upstream ``RateLimitDecision.retry_after`` is ``None``, callers
    MUST substitute ``DEFAULT_RESERVATION_BACKOFF``. When it is
    ``timedelta(0)`` (allowed decisions) callers MUST pass it through
    unchanged, do not use a truthiness coalesce
    (``x or DEFAULT_RESERVATION_BACKOFF``) because ``timedelta(0)`` is falsy
    and would be wrongly replaced.

    ``reason`` distinguishes slot contention from a registry guardrail.
    ``concurrency`` is the ordinary shape: the bucket exists and every slot is
    held, so the denial clears when a holder releases. ``key_capacity`` is the
    registry's own guardrail on tracked keyed or partition entries
    (``max_keyed_reservations``, ``max_keyed_rate_limits``,
    ``max_partition_reservations``): no idle entry is currently reclaimable,
    so an immediate local retry cannot admit a NEW key. A later retry may
    succeed after entries age out or the operator raises the budget.
    """

    def __init__(
        self,
        bucket_name: str,
        retry_after: timedelta,
        *,
        source: Literal["reservation", "rate_limit"] = "reservation",
        reason: Literal["concurrency", "key_capacity"] = "concurrency",
    ) -> None:
        if retry_after < timedelta(0):
            raise ValueError(f"retry_after must be non-negative, got {retry_after!r}")
        super().__init__(f"no reservation slot in {bucket_name!r}")
        self.bucket_name = bucket_name
        self.retry_after = retry_after
        self.source = source
        self.reason = reason


@dataclass(frozen=True, slots=True)
class ReservationSlotShapeViolation:
    """One reservation bucket whose stored slot rows cannot serve its cap.

    ``usable_slots`` counts the desired indices (``0..desired_slots - 1``) that
    exist and are not ``draining``; ``conflicting_slots`` counts rows that must
    not exist at all (a negative index, or an excess index that is not
    ``draining``). The draining excess rows an active rolling shrink leaves
    behind are in neither count, which is why they do not fail verification.
    """

    bucket_name: str
    desired_slots: int
    usable_slots: int
    conflicting_slots: int


class ReservationSlotShapeError(TaskQError):
    """One or more reservation buckets have an unusable stored slot shape.

    Raised by :func:`taskq.ratelimit.verify_reservation_slots`. Every violating
    bucket is named in :attr:`violations` with its desired, usable, and
    conflicting counts, so a caller or an operator can tell a missing desired
    row from a stale non-draining excess one without reading the slot table.
    """

    hint = (
        "Each bucket needs every slot index 0..desired-1 present and not draining, "
        "and no negative or non-draining excess rows. Re-run the bucket's slot "
        "reconciliation (sync_slots), which restores the desired rows and clears "
        "stale marks, and delete any negative-index row."
    )

    def __init__(self, violations: Sequence[ReservationSlotShapeViolation]) -> None:
        self.violations = tuple(violations)
        lines = [f"{len(self.violations)} reservation bucket(s) have an unusable slot shape:"]
        lines.extend(
            f"  {violation.bucket_name}: desired={violation.desired_slots} "
            f"usable={violation.usable_slots} "
            f"conflicting={violation.conflicting_slots}"
            for violation in self.violations
        )
        lines.append(self.hint)
        super().__init__("\n".join(lines))


class WorkerBootError(TaskQError):
    """Base for opt-in worker bootstrap guards that refuse the boot.

    Raised when a :data:`~taskq.settings.WorkerBootPolicy` setting is
    ``"error"`` and boot cannot satisfy the guarantee it names. When a guard
    wraps an underlying failure (a sync error, a :class:`TimeoutError`, or a
    :class:`ReservationSlotShapeError`), that failure rides ``__cause__``.
    A supervisor therefore catches one type for every opt-in refusal and can
    still log the real cause. Bootstrap raises cleanly: the layer that refuses
    does not also log the same failure.
    """


class RateLimitSynchronizationError(WorkerBootError):
    """Rate-limit buckets or reservation slot rows are unusable at boot.

    Raised by worker bootstrap under ``rate_limit_sync_failure_policy="error"``
    when publishing rate-limit buckets, reconciling or materialising this
    worker's reservation slot rows, or verifying their shape fails or times out within
    ``dispatcher_command_timeout``. The failing operation and bucket (where one
    is named) are in the message and the underlying exception in ``__cause__``.
    """


class ActorQueueCoverageError(WorkerBootError):
    """Registered actors route to queues this worker never dispatches.

    Raised by worker bootstrap under ``actor_queue_coverage_policy="error"``
    when ``TASKQ_QUEUES`` is empty, when a registered actor's effective queue
    (its stored ``actor_config`` assignment, or the declared
    ``@actor(queue=...)`` literal on a first boot) is outside this worker's
    consumed set, or when the stored assignments cannot be read. The message
    aggregates every offending ``actor -> queue`` route beside the consumed
    set, so one boot reports every strand; an unreadable snapshot carries the
    underlying exception in ``__cause__``.
    """


class ActorQueueAssignmentDriftError(WorkerBootError):
    """A declared actor queue disagrees with its stored assignment.

    Raised by worker bootstrap under ``actor_queue_drift_policy="error"``
    before ``sync_actor_config`` writes, when one or more registered actors'
    declared ``@actor(queue=...)`` (or a projected workflow cohort's queue)
    differs from the operator-owned stored ``actor_config.queue``, or when the
    stored assignments cannot be read. A missing stored row is allowed: the
    first declaration seeds it, though a later same-named declaration must
    agree with that seed. The message aggregates every drift and names the
    remediation; an unreadable snapshot carries the underlying exception in
    ``__cause__``.
    """


class RateLimitCostError(TaskQError):
    """Base for a keyed rate limit's per-job variable-cost admission failure.

    Raised by :meth:`~taskq.ratelimit.refs.KeyedRateLimitRef.cost_for` (called
    at the admission boundary) when the user-supplied ``cost_fn`` returns a
    non-numeric, non-finite, or negative value. The registry also raises it
    when a cost-bearing ref collides with a static ``SlidingWindow``, which
    cannot charge a variable count. These failures are registered as built-in
    non-retryable in :meth:`taskq.retry.RetryClassifier.classify`, so they
    cannot wedge in a claim→deny→snooze or retry loop.

    Base of :class:`RateLimitCostExceededError`, so a handler that must catch
    every variable-cost admission refusal can catch this class once.

    Invalid-return messages from ``cost_for`` name the ref type and
    ``base_name`` only, never a payload value or derived number: the string is
    persisted as the job's ``error_message`` and payloads are caller-controlled.
    """


class RateLimitCostExceededError(RateLimitCostError):
    """A job's computed cost exceeds the bucket's capacity, so it can never run.

    A token bucket admits a request only when its balance can cover the whole
    ``count``; a cost greater than ``capacity`` is unsatisfiable no matter how
    long the job waits. Raised by
    :meth:`~taskq.ratelimit.registry.RateLimitRegistry.acquire_for_actor`
    after the cost is evaluated and the bucket resolved, before any state is
    mutated, so the job fails loudly instead of snoozing forever. Any buckets
    and reservations acquired earlier in the composition roll back.

    Registered as a built-in non-retryable in
    :meth:`taskq.retry.RetryClassifier.classify`, so a user ``retry_classifier``
    hook cannot turn it back into a retry.
    """

    def __init__(self, bucket_name: str, requested: float, capacity: float) -> None:
        super().__init__(f"cost {requested} exceeds capacity {capacity} of bucket {bucket_name!r}")
        self.bucket_name = bucket_name
        self.requested = requested
        self.capacity = capacity


class RateLimitBucketKindConflictError(RuntimeError):
    """A PostgreSQL rate-limit bucket name collided with a row of another kind.

    ``TokenBucket`` and GCRA ``SlidingWindow`` share the ``rate_limit_buckets``
    table keyed by ``bucket_name`` and discriminated by ``kind``. Acquiring a
    name already owned by the other primitive refuses without touching that row
    so existing admission state is never overwritten or relabelled.

    Subclasses :class:`RuntimeError` deliberately so existing ``except
    RuntimeError`` handlers continue to catch it, while remaining outside
    :class:`RateLimitDependencyUnavailable` because a bucket-kind collision is
    a permanent configuration mismatch rather than a transient store outage.
    Registered in :data:`~taskq.retry.BUILTIN_NON_RETRYABLE_EXCEPTIONS` so
    affected jobs reach terminal failure immediately under both transient and
    indefinite retry policies.
    """

    def __init__(
        self,
        bucket_name: str,
        *,
        expected_kind: str,
        actual_kind: str,
    ) -> None:
        self.bucket_name = bucket_name
        self.expected_kind = expected_kind
        self.actual_kind = actual_kind
        super().__init__(
            f"bucket_name {bucket_name!r} is already registered with "
            f"kind={actual_kind!r}; refusing to corrupt prior state. "
            "Rename one of the colliding registrations."
        )


class RateLimitDependencyUnavailable(RuntimeError):
    """A rate limiter's PG store was never wired, no pool was injected.

    Raised by every ratelimit PG delegate's no-pool branch (the token
    bucket's acquire/peek/reset/refund and both sliding-window styles)
    when the delegate is reached with ``pg_pool=None``: most often the
    Redis→PG fallback funnelling into a fallback pool the caller never
    injected, but a directly PG-backed limiter with no pool is the same
    condition. The store dependency cannot answer, so the acquire
    boundary's correct response is the limiter's fail-closed denial ,
    :data:`taskq.worker._consumer._RATE_LIMIT_DEPENDENCY_EXCEPTIONS`
    includes this class for exactly that; an escapee would instead be
    misattributed to the job as a failure (a retry attempt burnt and a
    wiring gap persisted as the job's ``error_class``).

    Deliberately not a :class:`TaskQError`: subclassing
    :class:`RuntimeError` keeps the historical contract every existing
    caller and wording pin relies on, the ``except RuntimeError`` /
    ``pytest.raises(RuntimeError, match="pg_pool not injected...")`` pins
    and the chaos tier's fail-loud ``pytest.raises(RuntimeError)`` all
    hold unchanged (the same builtin-base precedent as
    :class:`UnencodableValue`).
    """


class RateLimitStoreCorrupt(RateLimitDependencyUnavailable):
    """A limiter store answered, but the reply violates the reply contract.

    The trust-boundary verdict for a store that LIES: a semantically
    wrong reply (a value outside the reply's type or range domain, a
    truncated or wrongly-shaped payload) is indistinguishable from a
    store that cannot serve, so it is failed closed as exactly that.
    Raised by the Redis reply validators (the token-bucket and
    sliding-window Lua decoders, the peek-path parsers, the store-clock
    read) when a reply carries a value no honest script could produce:
    a token count outside ``[0, capacity]``, a negative token count, a
    non-finite or negative retry hint, a window count outside
    ``[0, limit]``, a retry hint past the key's own TTL, a malformed
    ``TIME`` tuple.

    Subclassing :class:`RateLimitDependencyUnavailable` is the routing
    mechanism, not a convenience: the acquire boundary's
    ``_RATE_LIMIT_DEPENDENCY_EXCEPTIONS`` family already includes the
    parent, so a lie synthesizes the same non-consuming fail-closed
    denial an outage gets (never a burnt attempt, never the lie's value
    persisted as the job's error), and :func:`taskq.ratelimit
    ._redis_utils.with_pg_fallback` names this class explicitly beside
    the outage exceptions so a suspected lie re-runs admission against
    the durable PG row, the same fallback path an outage takes.
    """


class IllegalStateTransition(TaskQError):
    """Attempted to transition a job to a status not reachable from its current status.

    Best-effort fast-path check only; the SQL WHERE clause is the
    authoritative serialization gate for concurrent writes.
    """

    def __init__(
        self,
        job_id: "JobId",
        from_status: "JobStatus",
        to_status: "JobStatus",
    ) -> None:
        self.job_id = job_id
        self.from_status = from_status
        self.to_status = to_status
        super().__init__(
            f"job {self.job_id} cannot transition from {self.from_status} to {self.to_status}"
        )


class WorkerOwnershipMismatch(TaskQError):
    """Terminal write predicate failed: job exists but is owned by a different worker."""

    def __init__(
        self,
        job_id: UUID,
        expected: UUID,
        actual: UUID | None,
    ) -> None:
        self.job_id = job_id
        self.expected = expected
        self.actual = actual
        super().__init__(f"job {self.job_id} owned by {actual}, expected {expected}")


_ACTOR_CONFIG_DRIFT_HINT = (
    "Re-run with --force-update-actor-config or set "
    "TASKQ_FORCE_UPDATE_ACTOR_CONFIG=true to overwrite the stored config."
)


class ActorConfigDriftError(TaskQError):
    """One actor whose registered *structural* config differs from the stored row.

    Only ``metadata`` is structural, no operator surface can move it, so a
    mismatch there is always a correctness bug and refuses boot. The queue
    assignment is operator-owned once a row exists (moved by
    ``taskq actor-config move-queue``): a differing literal never raises,
    it logs ``actor-config-queue-override`` at boot and the stored
    assignment wins. Capacity fields (``max_concurrent``,
    ``max_pending``, ``result_ttl``) never raise this error either: their
    boot-time convergence follows each actor's ``capacity_owner``; see
    :func:`taskq.worker.startup.sync_actor_config`.
    """

    hint = _ACTOR_CONFIG_DRIFT_HINT

    def __init__(
        self,
        actor: str,
        field: Literal["metadata"],
        registered: dict[str, object] | None,
        stored: dict[str, object] | None,
    ) -> None:
        self.actor = actor
        self.field = field
        self.registered = registered
        self.stored = stored
        super().__init__(
            f"ActorConfigDrift: actor={actor}, field={field}, "
            f"registered={registered!r}, stored={stored!r}"
        )


class ActorConfigDriftList(TaskQError):
    """Collected wrapper raised at worker startup when one or more actors have drift."""

    hint = _ACTOR_CONFIG_DRIFT_HINT

    def __init__(self, drifts: tuple[ActorConfigDriftError, ...]) -> None:
        self.drifts = drifts
        lines = [f"{len(drifts)} actor(s) have config drift:"]
        for d in drifts:
            lines.append(f"  {d}")
        lines.append(self.hint)
        super().__init__("\n".join(lines))


class ActorDeregistrationError(TaskQError):
    """Base for actor deregistration refusals."""

    def __init__(self, actor: str, detail: str) -> None:
        self.actor = actor
        super().__init__(f"Cannot deregister actor {actor!r}: {detail}")


class ActorHasActiveJobsError(ActorDeregistrationError):
    """Non-terminal jobs reference the actor.

    Carries the count and per-status breakdown of the blocking jobs so the
    caller can decide whether to cancel them first or use ``force=True``.

    When *workflow_jobs* is ``True``, the blocking rows belong to active
    workflow runs (``__flow__`` roots or graph nodes) which cannot be
    cancelled by ``force=True`` — the caller must cancel the owning
    workflow runs via ``cancel_workflow_run`` or ``taskq flows cancel``
    first.

    When *force* is ``True`` and *workflow_jobs* is ``False``, the message
    reflects that running jobs cannot be cancelled by ``force=True`` — the
    caller must wait for them to finish or cancel them individually first.
    """

    def __init__(
        self,
        actor: str,
        active_count: int,
        status_counts: dict[str, int],
        *,
        force: bool = False,
        workflow_jobs: bool = False,
    ) -> None:
        self.active_count = active_count
        self.status_counts = status_counts
        self.workflow_jobs = workflow_jobs
        if workflow_jobs:
            detail = (
                f"{active_count} active workflow job(s) still reference this actor"
                f" (breakdown: {status_counts}). Workflow runs cannot be"
                f" cancelled by force=True \u2014 cancel the owning workflow runs"
                f" via cancel_workflow_run or `taskq flows cancel` first."
            )
        elif force:
            detail = (
                f"{active_count} running job(s) still reference this actor"
                f" (breakdown: {status_counts}). Running jobs cannot be"
                f" cancelled by force=True \u2014 wait for them to finish or"
                f" cancel them individually first."
            )
        else:
            detail = (
                f"{active_count} non-terminal job(s) still reference this actor"
                f" (breakdown: {status_counts}). Cancel them first or pass"
                f" force=True to cancel pending/scheduled jobs automatically."
            )
        super().__init__(actor, detail)


class ActorHasEnabledSchedulesError(ActorDeregistrationError):
    """Enabled cron schedules reference the actor.

    Carries the schedule IDs so the caller can disable or delete them first.
    """

    def __init__(
        self,
        actor: str,
        schedule_ids: list[str],
    ) -> None:
        self.schedule_ids = schedule_ids
        detail = (
            f"{len(schedule_ids)} enabled cron schedule(s) reference this actor"
            f" (ids: {schedule_ids}). Disable or delete them first or pass"
            f" force=True to disable them automatically."
        )
        super().__init__(actor, detail)


class ActorNotFoundError(ActorDeregistrationError):
    """The actor_config row does not exist, nothing to deregister.

    Currently raised only by :func:`deregister_actor`. Other ops
    (``get``, ``set_capacity``) return ``None`` for missing rows.
    """

    def __init__(self, actor: str) -> None:
        super().__init__(actor, "no stored actor_config row for this actor")


class PartialBatchError(TaskQError):
    """Raised when a no-extras ``SubJobEnqueuer.enqueue_batch`` partially fails.

    The autonomous arm attempts every item independently; every successful
    item is committed, including items after a failure. The caller-connection
    arm converts a per-actor ``max_pending`` partition refusal to this error
    after inserting the within-cap actors' items. ``succeeded_count`` is the
    number of items successfully enqueued, ``failed_items`` contains
    ``(index, exception)`` pairs, and ``total`` is the original batch size.
    """

    def __init__(
        self,
        *,
        succeeded_count: int,
        failed_items: list[tuple[int, Exception]],
        total: int,
    ) -> None:
        self.succeeded_count = succeeded_count
        self.failed_items = failed_items
        self.total = total
        super().__init__(
            f"PartialBatchError: {succeeded_count}/{total} succeeded, "
            f"{len(failed_items)} failed at indices: {[i for i, _ in failed_items]}"
        )


class SchemaNotMigratedError(TaskQError):
    """Backend raised ``UndefinedTableError``, the TaskQ schema is missing.

    Translated by the client layer (:mod:`taskq.client._jobs`) from an
    ``asyncpg.exceptions.UndefinedTableError`` on the enqueue/get/list/cancel
    paths, so operators see an actionable message instead of a raw asyncpg
    traceback. The original exception is chained via ``__cause__``.
    """

    def __init__(self, schema: str) -> None:
        self.schema = schema
        super().__init__(
            f"TaskQ schema {schema!r} is missing or not migrated. "
            "Run `taskq migrate up` from a pre-deploy job or init container to "
            "create/update it. Workers never self-migrate: "
            "TASKQ_MIGRATE_ON_START is read only by `taskq ui serve`."
        )


class EmptyFilterError(TaskQError):
    """Raised when cancel_where is called with a filter that has no predicates.

    A filter with no queue, status, actor, identity_key, batch_id, tags, or
    active predicate would match every job in the table, almost certainly
    a bug. The guardrail is intentionally loud: the caller must add at least
    one predicate or explicitly bypass with ``allow_empty_filter=True``.
    """

    def __init__(self) -> None:
        super().__init__(
            "cancel_where requires at least one filter predicate "
            "(queue, status, actor, identity_key, batch_id, tags, or active); "
            "an empty filter would cancel the entire table. "
            "Pass allow_empty_filter=True to override this guardrail."
        )


class WorkflowCancellationRequiredError(TaskQError):
    """A generic cancel was aimed at a workflow graph row or a flow root.

    ``flow_id`` is the run to cancel — the root row's own id for a
    ``__flow__`` root, the owning run otherwise. A root's ``step_key`` is
    ``"__flow__"``.
    """

    def __init__(
        self,
        job_id: UUID,
        step_key: str | None,
        flow_id: str,
    ) -> None:
        self.job_id = job_id
        self.step_key = step_key
        self.flow_id = flow_id
        role = "the flow root" if step_key == "__flow__" else f"step {step_key!r}"
        super().__init__(
            f"job {job_id} is {role} of workflow run {flow_id}; workflow rows are "
            "cancelled by the workflow cancel door, not by a generic job cancel: "
            f"call cancel_workflow_run(flow_id={flow_id!r}) or run "
            f"`taskq flows cancel {flow_id}`"
        )


class WorkflowRetryRequiredError(TaskQError):
    """A generic retry was aimed at a workflow graph row or a flow root.

    ``flow_id`` is the run that owns the row — the root row's own id for a
    ``__flow__`` root, the owning run otherwise. A root's ``step_key`` is
    ``"__flow__"``: the root is not a retryable node, and a generic re-pend
    would leave an unclaimable pending root behind, so the message names the
    node retry and the new-run route instead.
    """

    def __init__(
        self,
        job_id: UUID,
        step_key: str | None,
        flow_id: str,
    ) -> None:
        self.job_id = job_id
        self.step_key = step_key
        self.flow_id = flow_id
        if step_key == "__flow__":
            super().__init__(
                f"job {job_id} is the flow root of workflow run {flow_id}; the run "
                "root is not a retryable node, and a generic job retry would leave "
                "it pending and unclaimable. For a failed node in a non-cancelled "
                f"run, use retry_workflow_node(flow_id={flow_id!r}, node_key=...) or "
                f"`taskq flows retry {flow_id} <node_key>` (or retry it from the "
                "run page in the admin UI), or start a new run. Other terminal node "
                "states and cancelled runs also require a new run"
            )
            return
        super().__init__(
            f"job {job_id} is step {step_key!r} of workflow run {flow_id}; workflow "
            "rows are not re-armed by a generic job retry. For a failed node in a "
            f"non-cancelled run, call retry_workflow_node(flow_id={flow_id!r}, "
            f"node_key={step_key!r}) or run "
            f"`taskq flows retry {flow_id} {step_key}`, or retry the node from the "
            "run page in the admin UI. Other terminal node states and cancelled runs "
            "require a new run"
        )


class PgCapabilityProbeError(TaskQError):
    """The server answered the capability probe with a non-integer server_version_num."""

    def __init__(self, *, query: str, answer: object) -> None:
        self.query = query
        self.answer = answer
        super().__init__(
            f"The PostgreSQL capability probe could not read a server version: "
            f"{query!r} returned {answer!r} ({type(answer).__name__}), expected an "
            "integer server_version_num. Check that your Postgres DSN "
            "(TASKQ_PG_DSN / TASKQ_PG_DSN_DIRECT / TASKQ_PG_DSN_POOLED) reaches a "
            "PostgreSQL server (or a pooler in front of one) and retry."
        )


class UnsupportedPostgresVersionError(TaskQError):
    """The connected server is older than TaskQ's PostgreSQL floor."""

    def __init__(
        self,
        *,
        detected_version: int,
        minimum_version: int,
        detected_text: str,
        context: str | None = None,
    ) -> None:
        self.detected_version = detected_version
        self.minimum_version = minimum_version
        self.detected_text = detected_text
        self.context = context
        floor_major, floor_minor = divmod(minimum_version, 10000)
        floor = f"{floor_major}.{floor_minor}"
        if detected_version // 10000 == floor_major:
            remedy = (
                f"Upgrade the database to PostgreSQL {floor} or newer: a minor release "
                f"within major {floor_major} is a drop-in binary replacement (no "
                "dump/restore and no pg_upgrade), and managed clouds ship it as "
                "routine maintenance. Then retry."
            )
        else:
            remedy = (
                f"Upgrade the database to PostgreSQL {floor} or newer, by pg_upgrade, "
                "your cloud provider's major-version upgrade, or a new major-version "
                "cluster, then retry."
            )
        where = f" ({context})" if context else ""
        super().__init__(
            f"TaskQ requires PostgreSQL {floor} or newer, but the server{where} reports "
            f"{detected_text} (server_version_num {detected_version}). {remedy}"
        )


class ScopedIdempotencyMigrationPendingError(TaskQError):
    """``idempotency_scope`` was used, but the schema has not yet had
    ``01.00.03_01_post_idempotency_scope_drop_old_index.sql`` applied.

    Between applying ``01.00.03_01_pre_idempotency_scope.sql`` and its
    ``post`` counterpart (the rolling-deploy window every worker's schema
    passes through), both the old global ``jobs_idempotency_key_uniq``
    index (on ``idempotency_key`` alone) and the new composite
    ``jobs_idempotency_scope_key_uniq`` index (on ``(idempotency_scope,
    idempotency_key)``) exist simultaneously, this is deliberate, see the
    "PHASE OBLIGATIONS" comment in the pre migration file, and is what
    keeps pre-this-release code's unscoped ``ON CONFLICT (idempotency_key)``
    working unmodified during the window.

    The cost of that safety: enqueuing the same ``idempotency_key`` under
    two *different* ``idempotency_scope`` values satisfies the new
    composite index's ``ON CONFLICT`` target (no conflict there, the
    ``(scope, key)`` pair is new) but still violates the still-present old
    global index, which is not covered by that ``ON CONFLICT`` target.
    PostgreSQL raises ``UniqueViolationError`` for a conflict against a
    non-arbiter unique index unconditionally, the library deliberately
    does not catch that and silently fall back to a different scope's row,
    because doing so would return the *wrong* job for the scope the caller
    actually asked for, silently, which is a worse failure mode than a
    loud, explicit error for a purely transitional migration-window
    condition. Raised instead of letting the raw
    ``asyncpg.UniqueViolationError`` propagate.

    Any call, scoped or unscoped, is affected whenever its
    ``idempotency_key`` already exists under a *different* scope: an
    unscoped call that reuses a key first written under a non-default
    scope raises this error just as a scoped call reusing an unscoped
    key does (verified against live PostgreSQL). Only brand-new keys and
    same-scope repeats are unaffected, a repeated key under the *same*
    scope (including two unscoped calls, which share the default ``''``
    scope) conflicts identically against both indexes for the exact same
    row, which ``ON CONFLICT DO NOTHING`` on the composite index resolves
    cleanly.

    Resolution: confirm every worker is running the release that shipped
    ``idempotency_scope``, then apply
    ``taskq migrate up --phase post`` (or a plain ``taskq migrate up``) to
    drop the old index and activate scoped dedupe, or avoid passing
    ``idempotency_scope`` until that migration has run.
    """

    def __init__(
        self,
        *,
        actor: str | None = None,
        idempotency_key: str | None = None,
        idempotency_scope: str | None = None,
        detail: str | None = None,
    ) -> None:
        self.actor = actor
        self.idempotency_key = idempotency_key
        self.idempotency_scope = idempotency_scope
        self.detail = detail
        if idempotency_key is not None:
            what = (
                f"idempotency_key={idempotency_key!r} is already enqueued under a "
                "different idempotency_scope (this call: "
            )
            if actor is not None:
                what += f"actor={actor!r}, "
            what += f"idempotency_scope={idempotency_scope!r})"
        else:
            what = (
                "one or more items in the batch reuse an idempotency_key that "
                "already exists under a different idempotency_scope"
            )
        message = (
            f"enqueue rejected: {what}. This schema has not yet had "
            "01.00.03_01_post_idempotency_scope_drop_old_index.sql applied, so the "
            "legacy global jobs_idempotency_key_uniq index still enforces "
            "idempotency_key uniqueness across ALL scopes, and cross-scope key reuse "
            "is rejected rather than silently deduped against the wrong scope's job. "
            "No row was inserted or modified. To resolve: confirm every worker is on "
            "this release, then run `taskq migrate up --phase post` to activate "
            "scoped dedupe. Until then, do not reuse an idempotency_key under more "
            "than one scope (including the default '' scope) -- this fires in either "
            "direction, scoped-then-unscoped included."
        )
        if detail is not None:
            message = f"{message} (postgres detail: {detail})"
        super().__init__(message)


class DuplicateIdempotencyKeyError(TaskQError):
    """``enqueue_batch_fast`` aborted: an item's
    ``(idempotency_scope, idempotency_key)`` pair is already enqueued by the
    same actor. A pair spanning two actors raises
    :class:`IdempotencyKeyActorMismatchError` instead, the same refusal the
    single and batch tiers apply.

    COPY has no ``ON CONFLICT`` arbiter, so a same-pair duplicate ,
    repeated within the batch or raced against a row the composite
    ``jobs_idempotency_scope_key_uniq`` index already covers, aborts the
    ENTIRE batch before a single row is written (all-or-nothing; the
    abort is deliberate bulk-import semantics, unchanged by the
    classification this error introduced). The non-fast paths never
    raise for this condition: their ``ON CONFLICT`` arbiter dedupes and
    RETURNS the existing row, so a typed domain error for a
    deduplication-constraint violation on the enqueue path does not exist
    there, hence this class, expressing the same idempotency constraint
    at the bulk-import boundary in both the SQL and in-memory backends.
    Distinct from :class:`ScopedIdempotencyMigrationPendingError`, which is
    the rolling-deploy window's cross-scope reuse signal.

    ``idempotency_key`` / ``idempotency_scope`` carry the offending pair,
    resolved exactly on both backends by one shared rule
    (``first_duplicate_idempotency_pair``): the first item in batch order
    whose pair repeats an earlier item or is already stored. The PG path
    resolves the stored half with a targeted post-abort lookup inside the
    caller's transaction scope, never by parsing the violation's detail
    text, which renders values raw and unquoted (ambiguous under
    positional reading for comma-bearing scopes, unusable when localized
    or truncated). Both fields are ``None`` only when the conflicting
    row could not be resolved at all, a committed-and-instantly-deleted
    racer, where the detail-text match is the last word and still never
    guesses. ``detail`` carries the postgres detail verbatim when
    present.

    Resolution: pre-deduplicate the items, or use
    :meth:`~taskq.client.JobsClient.enqueue_batch`, which dedupes and
    returns the existing rows.
    """

    def __init__(
        self,
        *,
        idempotency_key: str | None = None,
        idempotency_scope: str | None = None,
        detail: str | None = None,
    ) -> None:
        self.idempotency_key = idempotency_key
        self.idempotency_scope = idempotency_scope
        self.detail = detail
        message = (
            "enqueue_batch_fast rejected: an item's (idempotency_scope, "
            "idempotency_key) pair is already enqueued (duplicate within "
            "the batch or already stored). COPY has no ON CONFLICT arbiter, "
            "so the entire batch aborted with nothing written. "
            "Pre-deduplicate the items or use enqueue_batch, which dedupes "
            "and returns the existing rows."
        )
        if idempotency_key is not None:
            message += (
                f" Offending pair: idempotency_scope={idempotency_scope!r}, "
                f"idempotency_key={idempotency_key!r}."
            )
        if detail is not None:
            message += f" (postgres detail: {detail})"
        super().__init__(message)


class ConcurrentConnectionError(TaskQError):
    """An enqueue on a caller-supplied connection overlapped another
    in-flight TaskQ write on the same connection.

    asyncpg allows one operation per connection at a time: two overlapping
    writes surface as a raw ``InterfaceError`` and can strand the caller's
    open transaction. The guard refuses the second write up front instead.
    A connection that carries transaction state is one unit of work -
    give each concurrent unit its own connection (acquire one per task
    from the pool), and await writes on a shared connection sequentially.
    """


class SubEnqueueError(TaskQError):
    """Raised by flush_buffer() when one or more buffered sub-jobs fail to enqueue after parent commit.

    ``failed_items`` carries each failed ``EnqueueArgs`` and the exception
    that caused the enqueue to fail. A failed managed batch reports each of
    its members and its finalizer; a partially admitted plain sub-batch
    reports only the members the backend refused, because the admitted ones
    landed. The parent job has already been marked succeeded; this exception
    signals that child jobs were lost.
    """

    def __init__(
        self,
        failed_items: "list[tuple[EnqueueArgs, Exception]]",
    ) -> None:
        self.failed_items = failed_items
        super().__init__(
            f"SubEnqueueError: {len(failed_items)} sub-job(s) failed to enqueue after parent commit"
        )


class BatchAbortedError(TaskQError):
    """A batch was aborted because consecutive failures exceeded the threshold.

    Running jobs are not cancelled by the abort, only pending and
    scheduled jobs are cancelled.  Running jobs continue to completion.
    This matches the post-terminal-write hook design: the hook runs after
    the terminal write, so a job that was dispatched before the abort
    triggered will run to completion.
    """

    def __init__(self, batch_id: UUID, consecutive_failures: int, threshold: int | None) -> None:
        self.batch_id = batch_id
        self.consecutive_failures = consecutive_failures
        self.threshold = threshold
        displayed_threshold = threshold if threshold is not None else 0
        super().__init__(
            f"batch {batch_id} aborted after {consecutive_failures} consecutive failures "
            f"(threshold={displayed_threshold})"
        )


class EmptyBatchError(TaskQError):
    """A batch has fewer jobs than the expected minimum, or is unknown.

    This can happen when jobs were pruned before ``wait_for_batch`` ran,
    when ``expected_size`` was set but jobs were never created, or when
    ``wait_for_batch`` is given a ``batch_id`` this client never
    enqueued (no jobs and no batches row: the ``expected=None`` arm,
    whose message names the truth instead of a fabricated minimum).
    Pass ``on_empty="ok"`` to ``wait_for_batch`` to suppress the
    no-batch-row variant of this error.
    """

    def __init__(self, batch_id: UUID, expected: int | None, actual: int) -> None:
        self.batch_id = batch_id
        self.expected = expected
        self.actual = actual
        if expected is None:
            # The no-batch-row arm (wait_for_batch on a batch_id this client
            # never enqueued, or whose every member was pruned): there is no
            # expectation to quote. The old message fabricated
            # "expected at least 1" from nothing, an operator reading it
            # went hunting for a size they never set. State the truth: the
            # batch is empty or unknown to this client.
            super().__init__(
                f"batch {batch_id} is empty or unknown to this client: no jobs "
                "found and no batches row (the batch_id was never enqueued, or "
                'its members were already pruned); pass on_empty="ok" to '
                "suppress this error"
            )
            return
        super().__init__(
            f"batch {batch_id} has {actual} jobs, expected at least {expected}"
            + (
                ', jobs may have been pruned; pass on_empty="ok" to suppress'
                " the no-batch-row variant"
                if actual == 0
                else ""
            )
        )


class BatchIdExistsError(TaskQError):
    """A caller-supplied ``batch_id`` already exists in the ``batches`` table.

    Raised when :meth:`~taskq.client.JobsClient.enqueue_batch` or
    :meth:`~taskq.client.JobsClient.enqueue_batch_streaming` is called with
    an explicit ``batch_id`` that collides with an existing batch row, and
    when a member append (the chunked arms, the sub-job enqueuer's
    fallback) targets a batch row that already reached a terminal status:
    a terminal batch must not gain a member, every counter write guards
    ``status = 'active'`` so its failure policy would be dead and the
    stale-batch sweep (active rows only) could never reconcile. Plain appends
    to an ACTIVE row keep succeeding (resumption), while managed batch
    creation (``failure_policy`` / ``finalizer``) refuses any existing row,
    active or terminal. Terminal-batch append refusal is a backend-level
    rule, so both backends enforce it identically.

    The original ``asyncpg.UniqueViolationError`` (PG) is chained via
    ``__cause__`` when available.

    The two raising situations are distinguishable on the instance:
    ``reason`` is ``"exists"`` for a create-collision (the batch_id names a
    row this call did not mean to append to) and ``"terminal"`` for a
    member append against a row that already finished. The remedy is the
    same shape (use a batch_id that names the batch you mean), but a caller
    driving resumption-by-append reads ``reason`` to tell "stop appending,
    this batch is finished" from "you picked an id that is taken".
    """

    def __init__(
        self,
        batch_id: UUID,
        *,
        reason: Literal["exists", "terminal"] = "exists",
    ) -> None:
        self.batch_id = batch_id
        self.reason = reason
        if reason == "terminal":
            super().__init__(
                f"batch_id {batch_id} is terminal ('complete' or 'aborted') and "
                f"cannot gain a member; use a fresh batch_id for new work"
            )
        else:
            super().__init__(
                f"batch_id {batch_id} already exists; use a different batch_id "
                f"or omit it to auto-generate one"
            )


class ActorQueueResolutionUnavailableError(TaskQError):
    """Strict stored-queue resolution could not confirm an actor's queue.

    Raised by :meth:`~taskq.client.JobsClient.resolve_actor_queue` and
    :meth:`~taskq.client.TaskQ.resolve_actor_queue` when the latest
    ``actor_config`` queue snapshot refresh failed, no successful snapshot
    exists, or the backend provides neither ``get_actor_snapshots`` nor
    ``get_actor_queues``. Callers must not fall back to the actor's declared
    queue on this error: during a database outage a stale snapshot could route
    work to a queue the actor was moved off. The refresh failure, when one
    occurred, rides ``__cause__``.
    """

    def __init__(self, *, actor: str, reason: str) -> None:
        self.actor = actor
        self.reason = reason
        super().__init__(f"cannot resolve stored queue for actor {actor!r}: {reason}")


class QueueRetirementBlockedError(TaskQError):
    """Raised when retiring a queue while actors are still assigned to it.

    ``retire_queue`` refuses until every ``actor_config.queue`` row naming
    the queue is moved away, so an operator cannot close placement on a queue
    whose actors would then fail on their next enqueue. ``actor_assignments``
    is the count still assigned to ``queue``.
    """

    def __init__(self, queue: str, actor_assignments: int = 0) -> None:
        self.queue = queue
        self.actor_assignments = actor_assignments
        super().__init__(
            f"queue {queue!r} still has {actor_assignments} actor assignment(s); "
            "move every actor off the queue with 'taskq actor-config move-queue ACTOR NEW_QUEUE' "
            "before retiring it"
        )


class QueueRetirementSchemaError(TaskQError):
    """Raised when retiring a queue on a schema without the assignment fence.

    ``retire_queue``'s proof that no actor is still assigned serializes with
    assignment writers through the ``01.00.61_12`` assignment fence (its
    trigger takes the queue lifecycle lock for every ``actor_config`` write).
    On a schema that predates it (the rolling-deploy pre window) the
    previous release's boot sync takes no lifecycle lock, so its uncommitted
    assignment insert is invisible to any count the schema can offer and
    neither writer waits for the other. The guard refuses instead of
    committing a retirement whose proof the schema cannot make; the
    low-level ``set_queue_retiring`` marker write stays available for an
    operator who accepts fencing placements without the assignment proof.
    """

    def __init__(self, queue: str, *, schema: str) -> None:
        self.queue = queue
        self.schema = schema
        super().__init__(
            f"retiring queue {queue!r} needs the 01.00.61 assignment fence, "
            f"which schema {schema!r} does not have yet: on this schema an "
            "in-flight assignment writer is invisible to the no-assignment "
            "proof. Run 'taskq migrate up --phase pre' if the 01.00.61 pre "
            "phase has not applied, then 'taskq migrate up --phase post' "
            "once the previous release's workers are gone, and retry; or "
            "write the low-level marker with set_queue_retiring if fencing "
            "placements without the assignment proof is acceptable"
        )


class QueueRetiringError(TaskQError):
    """Raised when a job placement targets a queue that is retiring.

    The database placement fence refuses the insert or queue/queue_override
    update with SQLSTATE 23514 constraint ``jobs_queue_not_retiring``; every
    backend enqueue path and the in-memory mirror translate that refusal into
    this typed error. Operator verbs (``move_actor_queue``,
    ``retarget_queue_overrides``) raise it directly when their target queue is
    retiring. ``queue`` is the effective target queue when the caller
    can attribute it; a mixed-queue batch leaves it ``None`` and carries the
    trigger's bounded message instead.

    Bounded operator verbs commit per batch, so a refusal that arrives
    mid-run can land after earlier batches already committed. Such a
    refusal carries its committed progress: ``committed_rows``,
    ``committed_batches``, and ``queues_row_carried`` (the move's target
    queue configuration row its first step wrote). ``has_committed_progress``
    derives the verdict, and the message then says the writes that remain
    committed, so a caller that only prints ``str(exc)`` still tells the
    operator the run is resumable rather than a zero-write refusal. The
    server's DETAIL text is never echoed: it can quote row values.
    """

    constraint_name = "jobs_queue_not_retiring"

    def __init__(
        self,
        queue: str | None = None,
        *,
        message: str | None = None,
        committed_rows: int = 0,
        committed_batches: int = 0,
        queues_row_carried: bool = False,
    ) -> None:
        self.queue = queue
        self.committed_rows = committed_rows
        self.committed_batches = committed_batches
        self.queues_row_carried = queues_row_carried
        if message is None:
            if queue is not None:
                message = (
                    f"queue {queue!r} is retiring and refuses new job placements; "
                    "unretire the queue or choose another queue"
                )
            else:
                message = (
                    "queue is retiring and refuses new job placements; "
                    "unretire the queue or choose another queue"
                )
        if self.has_committed_progress:
            carried = (
                " and the target queue's configuration row was carried"
                if queues_row_carried
                else ""
            )
            batches_note = (
                f" across {committed_batches} committed batch(es)" if committed_batches else ""
            )
            message += (
                f"; {committed_rows} row(s){batches_note}{carried} already "
                "committed and remain in place - the run is incomplete and "
                "safe to re-run once the target is unretired or changed"
            )
        super().__init__(message)

    @property
    def has_committed_progress(self) -> bool:
        """Whether any durable write preceded this refusal."""
        return self.committed_rows > 0 or self.queues_row_carried


class UnknownQueueError(TaskQError):
    """Raised when strict queue-name validation refuses a queue name.

    With ``TASKQ_QUEUES_STRICT=true`` the enqueue-time unserved-queue
    check (``ActorCapacityCache.maybe_warn_unserved_queue`` — the same
    zero-I/O TTL-snapshot verdict every enqueue arm already consults)
    becomes HARD: a queue no registered actor's assignment routes to
    raises here, before any backend write, instead of storing an
    orphaned row on a queue no worker claims. Silent data non-delivery
    is the worst failure class a queueing library has, and a
    one-character typo is enough to cause it.

    Two raising sites, one class, both naming the offending queue and
    the set it was judged against (the unserved-queue note's quality
    bar: the fix is obvious from the message alone):

    * **At submit** (``source="submit"``): the judged sets are TWO —
      the registered queue assignments (``actor_config`` rows,
      fleet-wide DB truth the client can read without actor
      registration — the split-deployment constraint) and, when the
      process's settings carry one, its own declared set
      (``TASKQ_QUEUES``). A refusal requires the queue to miss both:
      an env-declared but snapshot-absent queue is a new queue
      mid-deploy and is allowed through the registration lag; an EMPTY
      snapshot (no worker ever started, the first deploy) carries zero
      evidence of stranding and never refuses; an UNAVAILABLE snapshot
      (read failure, capability-less backend) never refuses — a
      database blip or migration window must not become a submit
      outage, and the check re-arms on the next refresh. Every
      ambiguous state resolves to ALLOW + the advisory note;
      over-rejection is strictly worse than over-permission. The
      snapshot is TTL-bounded, so a queue registered seconds ago may
      not be in it yet; when the process declares no queue set the
      snapshot is the only source and the message says so — deploy
      workers before clients for new queues, that deploy order is the
      operator's protection for the first submits. Nothing was stored
      when this raises — the refusal is at the door.
    * **At worker boot** (``source="worker_boot"``): the judged set is
      the worker's own configured consume set (``TASKQ_QUEUES``), and
      the coverage is the fleet's stored assignments read back after
      ``sync_actor_config``. A configured queue nothing routes to is
      config drift between deploy and code; the worker refuses to boot.
      Deliberately worker-only: actors register only in the worker
      process, so a client-side boot check of this shape would brick
      split deployments (web submits, worker consumes).
    """

    def __init__(
        self,
        queues: Sequence[str],
        known_queues: Sequence[str],
        *,
        actor: str | None = None,
        source: Literal["submit", "worker_boot"] = "submit",
        snapshot_is_ttl_bounded: bool = False,
        env_queues: Sequence[str] | None = None,
    ) -> None:
        self.queues = tuple(queues)
        self.known_queues = tuple(known_queues)
        self.env_queues = tuple(env_queues) if env_queues is not None else None
        self.actor = actor
        self.source = source
        self.snapshot_is_ttl_bounded = snapshot_is_ttl_bounded
        offending = ", ".join(repr(q) for q in self.queues)
        known_list = ", ".join(repr(q) for q in self.known_queues)
        where = f" (actor {actor!r})" if actor is not None else ""
        noun = "queue name" if len(self.queues) == 1 else "queue names"
        verb = "is" if len(self.queues) == 1 else "are"
        if source == "submit":
            ttl_note = (
                " (the snapshot is TTL-bounded: a queue registered seconds "
                "ago may not be in it yet)"
                if snapshot_is_ttl_bounded
                else ""
            )
            # The asymmetry doctrine's two-source statement, in the
            # message itself: the verdict refused only because both
            # sources missed, and the message says which two, including
            # the web-without-env corner (no declared set -> the snapshot
            # was the only source -> the deploy order is the operator's
            # protection for new queues).
            if self.env_queues is not None:
                env_list = ", ".join(repr(q) for q in self.env_queues)
                two_source = (
                    f"it {verb} not in this process's declared queue set "
                    f"(TASKQ_QUEUES: [{env_list}]) either"
                )
            else:
                two_source = (
                    "this process declares no TASKQ_QUEUES set, so the "
                    "registered snapshot was the only source — for new "
                    "queues, deploy workers before clients (the registration "
                    "snapshot is TTL-bounded: a queue registered seconds ago "
                    "may not be in it yet)"
                )
            super().__init__(
                f"{noun} {offending} {verb} not served: no registered actor's "
                f"queue assignment routes to it (registered routes: "
                f"[{known_list}]{ttl_note}) and {two_source} — and "
                f"TASKQ_QUEUES_STRICT is enabled{where}: nothing was stored. "
                f"Fix the queue name, register an actor whose queue is "
                f"{offending}, pass allow_unregistered=True for a genuinely "
                f"dynamic queue, or disable TASKQ_QUEUES_STRICT."
            )
        else:
            # The worker-boot branch pluralizes with the same noun/verb the
            # submit branch computes: the boot gate refuses every unrouted
            # queue in one raise, so the message must read right at both
            # lengths.
            has_verb = "has" if len(self.queues) == 1 else "have"
            them_it = "it" if len(self.queues) == 1 else "them"
            boot_noun = "configured queue" if len(self.queues) == 1 else "configured queues"
            super().__init__(
                f"{boot_noun} {offending} {has_verb} no registered actor routing "
                f"to {them_it} (configured: [{known_list}]) and "
                f"TASKQ_QUEUES_STRICT is enabled: the worker refuses to boot, "
                f"jobs on {them_it} would never be dispatched. Remove "
                f"{offending} from TASKQ_QUEUES, or deploy/register an actor "
                f"whose queue is {offending}."
            )


class SignalTimeoutError(TaskQError):
    """A held signal's deadline passed under ``on_timeout="fail"`` — the
    dedicated typed failure (the glossary shape: the
    ``Signal`` prefix, the :class:`TaskQError` base; not
    ``TaskQSignalTimeout``, which would break the exceptions glossary's
    one-prefix rule). The named state's ledger record: the hold row's
    ``abandoned`` + the node's typed failure — never a silent orphan.

    The workflow machinery never raises this exception automatically: expiry
    is returned as an ``Expired`` value in the wait union, and bodies that
    want a failure raise ``SignalTimeoutError`` explicitly when matching
    ``Expired``.

    See also :class:`SignalAbandonedError` (the operator-abandon shape —
    the same defined state, a different door)."""


class SignalAbandonedError(TaskQError):
    """A held signal was abandoned by the operator's door (the same
    defined state as :class:`SignalTimeoutError` — a named ledger
    record, never a silent orphan): the operator abandon
    (``HitlClient.abandon`` / ``taskq flows abandon <hold_id>`` / the
    admin run page's Abandon) wrote ``abandoned_by='operator'`` on the
    row's payload and resumed the node. The distinction is the door
    (the timeout sweep vs the operator's action), not the state.

    the machinery never raises this (the same value-not-machinery law
    as :class:`SignalTimeoutError`): the wait site returns the closed
    union's ``Expired`` member with ``abandoned_by='operator'`` and the
    body matches the fail-close arm; a body that wants the failure
    raises this exception itself off the member (the escalation
    ladder's own use — the raised error is a body exception exactly
    like any other). A timer hold never reaches this door: the
    ``__timer__`` prefix's abandon is refused — the clock is its only
    resolver."""


class SignalPayloadError(TaskQError):
    """A delivered payload validated against NONE of the wait's declared
    models (the typed door's runtime boundary — the unknown-field refusal):
    the refusal happens before the deliver CAS consumes the hold, so the
    hold SURVIVES and the operator sees WHY. Never a silent drop into the
    body's re-validation (that shape consumes the payload, then
    the body's laddering ``ValidationError`` kills the flow).

    See also :class:`SignalPayloadAmbiguousError` — the same refusal when
    the payload fits MORE than one declared model and the gate declared
    no discriminator."""


class SignalPayloadAmbiguousError(SignalPayloadError):
    """A delivered payload fit MORE than one of the wait's declared
    models and the gate declared no discriminator: which member the body
    receives would be decided by DECLARATION ORDER (the rejected
    first-fit mis-narrowing — the union's own narrow rule), so the delivery is refused
    instead. The gate's escape is the explicit ``discriminator=`` on the
    wait site; the operator's escape is a payload whose shape names one
    model unambiguously."""


class ReservedTimerNamespaceError(TaskQError):
    """E27 — the RESERVED TIMER NAMESPACE (the timer hardening's fix
    1): a HAND-facing mint named its hold inside the durable timer's
    reserved ``__timer__`` signal prefix — a payload model named
    ``__timer__Approval``, or a ``wait_until`` key beginning with the
    prefix. The minted row is one every reader mis-identifies as the
    CLOCK's: invisible to ``HitlClient.list()``, unanswerable (the
    boundary refuses every hand delivery as a timer forgery), never
    fail-closing (the expiry arm never abandons the prefix), and fired
    at the deadline into a ``SignalPayloadError`` death (the wake cannot
    fit a human payload model). The refusal is at the MINT — no row is
    written; the fix is named in the message (rename the payload model /
    choose a key outside the reserved namespace)."""


#: The attribute a bounded settlement step tags its failure with, so the
#: logger that sees only the escaping exception can name WHICH step of a
#: multi-statement write failed. The class is never altered (the typed
#: ``TimeoutError``/Postgres error stays exactly what it was); the stage is
#: carried beside it, the way a traceback is.
_SETTLEMENT_STAGE_ATTR: str = "settlement_stage"


def tag_settlement_stage(exc: BaseException, stage: str) -> None:
    """Name the settlement step *exc* escaped from (see the attribute above)."""
    setattr(exc, _SETTLEMENT_STAGE_ATTR, stage)


def settlement_stage_of(exc: BaseException) -> str | None:
    """The settlement step *exc* was tagged with, or ``None`` when untagged.

    Lets a caller that only holds the exception (a shutdown arm logging a
    failed operator-cancel write) report the stage without importing the
    engine module that performed it.
    """
    stage = getattr(exc, _SETTLEMENT_STAGE_ATTR, None)
    return stage if isinstance(stage, str) else None


class SystemExitCarrierError(Exception):
    """Typed carrier for a ``SystemExit`` crossing an asyncio task boundary.

    CPython's ``Task.__step`` re-raises ``(KeyboardInterrupt, SystemExit)``
    bare past the loop's exception handler, crashing the event loop before
    awaiting handlers can observe the failure. Wrapping ``SystemExit`` in an
    ordinary ``Exception`` lets it cross task/executor boundaries cleanly;
    the owning handler unwraps it via :func:`unwrap_system_exit` so logs and
    persisted failure records name the original ``SystemExit``.
    """

    def __init__(self, original: SystemExit, *, source: str = "callable") -> None:
        self.original = original
        super().__init__(f"{source} raised SystemExit: {original.code!r}")


def unwrap_system_exit(exc: BaseException) -> BaseException:
    """Return the wrapped ``SystemExit`` for a :class:`SystemExitCarrierError`,
    or *exc* unchanged otherwise."""
    if isinstance(exc, SystemExitCarrierError):
        return exc.original
    return exc


class BudgetedDispatchError(TaskQError):
    """Raised when a budgeted dispatch round fails after committing claims for earlier queues.

    Because budgeted dispatch executes independent autocommit claims per queue
    on a single connection checkout, a failure on queue B leaves queue A's rows
    already committed as ``running`` and locked to this worker. Carrying
    ``claimed_rows`` on the exception lets ``producer_loop`` register and
    enqueue those committed rows before classifying and handling ``cause``.
    """

    def __init__(
        self,
        claimed_rows: "list[JobRow]",
        failing_queue: str,
        cause: BaseException,
    ) -> None:
        self.claimed_rows = claimed_rows
        self.failing_queue = failing_queue
        self.cause = cause
        super().__init__(
            f"budgeted dispatch failed on queue {failing_queue!r} after claiming "
            f"{len(claimed_rows)} row(s): {type(cause).__name__}: {cause}"
        )


class IsolatedProcessCrashedError(TaskQError):
    """An isolated sync worker process died or violated the IPC protocol mid-flight.

    Raised when a child process serving an ``@actor(isolate=True)`` execution
    terminates unexpectedly (e.g., ``SIGKILL``/OOM, ``SIGSEGV``, unexpected EOF)
    or breaks the framed JSON wire contract (oversized frame, malformed JSON,
    mismatched ``(slot_id, generation, request_id)`` fence).

    Bypasses the actor's custom ``retry_classifier`` hook and is classified
    directly by the actor's static :class:`~taskq.retry.RetryPolicy` (retried
    under ``transient``/``indefinite`` policies, terminal under
    ``non_retryable``).
    """

    def __init__(
        self,
        *,
        slot_id: int,
        pid: int | None = None,
        returncode: int | None = None,
        signal_name: str | None = None,
        stderr_tail: str = "",
        reason: str = "crashed",
        detail: str | None = None,
    ) -> None:
        self.slot_id = slot_id
        self.pid = pid
        self.returncode = returncode
        self.signal_name = signal_name
        self.stderr_tail = stderr_tail
        self.reason = reason
        parts = [f"isolated worker slot {slot_id}"]
        if pid is not None:
            parts.append(f"pid={pid}")
        if signal_name is not None:
            parts.append(f"signal={signal_name}")
        if returncode is not None:
            parts.append(f"returncode={returncode}")
        summary = " ".join(parts)
        message = f"{summary}: {detail}" if detail else f"{summary} terminated ({reason})"
        super().__init__(message)


class IsolatedActorError(TaskQError):
    """Structured failure raised by an ``@actor(isolate=True)`` handler in its child process.

    Carries the exception's truthful class name, scrubbed message, scrubbed
    traceback, and child-evaluated retry metadata across the JSON IPC boundary
    without pickle. Consumer handlers persist and report
    :attr:`remote_error_class` (never ``"IsolatedActorError"``) on job rows,
    spans, logs, and metrics.
    """

    def __init__(
        self,
        *,
        remote_error_class: str,
        remote_error_message: str,
        remote_error_traceback: str,
        is_non_retryable: bool = False,
        fail_error_class: str | None = None,
        retry_override: "RetryOverride | None" = None,
        is_system_exit: bool = False,
        exit_code: int | str | None = None,
    ) -> None:
        self.remote_error_class = remote_error_class
        self.remote_error_message = remote_error_message
        self.remote_error_traceback = remote_error_traceback
        self.is_non_retryable = is_non_retryable
        self.fail_error_class = fail_error_class or remote_error_class
        self.retry_override = retry_override
        self.is_system_exit = is_system_exit
        self.exit_code = exit_code
        super().__init__(remote_error_message)


class IsolatedPayloadTooLargeError(TaskQError):
    """Encoded IPC request frame for an ``@actor(isolate=True)`` job exceeded the frame cap.

    Raised by the parent worker before writing any bytes to the child pipe so
    the healthy child slot stays untouched (no crash, kill, or respawn).
    Non-retryable: the stored job payload cannot shrink across attempts, so
    retrying would only burn budget or loop indefinitely.
    """

    def __init__(
        self,
        detail: str,
        *,
        actor: str | None = None,
        actual_bytes: int,
        limit_bytes: int,
    ) -> None:
        self.actor = actor
        self.actual_bytes = actual_bytes
        self.limit_bytes = limit_bytes
        super().__init__(detail)


class IsolatedResultValidationError(TaskQError):
    """Parent-side reconstruction of an isolated actor's JSON result failed.

    Raised when ``ActorRef.result_adapter.validate_json`` rejects the JSON
    returned by a healthy ``@actor(isolate=True)`` child process (for example,
    when ``on_success`` is registered and the actor returned a shape that does
    not round-trip through its declared return annotation).

    Non-retryable: the actor body already ran to completion in the child
    process and its side effects may have landed, so retrying would repeat
    completed work and reproduce the same mismatch. Distinct from
    :class:`PayloadValidationError` (the input payload was valid) and
    :class:`IsolatedProcessCrashedError` (the child process stayed healthy).
    """

    def __init__(
        self,
        detail: str,
        *,
        actor: str | None = None,
        validation_errors: list[dict[str, object]] | None = None,
    ) -> None:
        self.actor = actor
        self.validation_errors: list[dict[str, object]] = validation_errors or []
        super().__init__(detail)

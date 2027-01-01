"""Sub-job enqueuer, enqueues child jobs from within an actor body.

Connection resolution, in priority order:

1. An explicit ``connection=`` argument to ``enqueue()`` /
   ``enqueue_batch()``: when it is the worker's own slot or LOOP-scope
   transaction connection (including proxy/raw views of the same physical
   connection), the write joins the transactional lifecycle so ``Snooze``
   / ``RetryAfter`` replays it after savepoint rollback; a genuinely
   separate caller connection writes immediately outside the worker's
   transaction lifecycle.
2. A constructor-bound ``transaction_conn``, the per-job enqueuer the
   dispatch path constructs around the job's slot transaction
   connection. Writes join that transaction, and the transactional
   buffering lifecycle (``flush_buffer`` / ``discard_buffer`` /
   ``drain_for_re_enqueue``) is active **by construction**, the
   binding is what activates it, not where the connection came from.
3. A LOOP-scope ``asyncpg.Connection`` from ``loop_scope_resolved`` ,
   the provenance-based inference the loop-level shared enqueuer uses
   for the single-slot / autonomous path.
4. The worker pool, autonomous commit, no transactional semantics.

Parent-tag propagation: the worker entry installs the parent job's tags
and lineage around the actor invocation and unwinds them after (``parent_tags()``
in ``worker/run.py``, a direct set/reset of the three contextvars in
``worker/_consumer.py``); ``set_parent_tags()`` / ``set_parent_job_id()`` are
the token-returning setters for callers that manage the reset themselves. The
``contextvars.ContextVar`` ensures concurrent consumers in the same event loop
each see their own parent tags, asyncio Tasks copy the context at creation time.
"""

from __future__ import annotations

import contextlib
import contextvars
from collections.abc import Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

import structlog
from pydantic import BaseModel, TypeAdapter

from taskq._ids import canonical_job_id, new_job_id
from taskq._tags import merge_tags
from taskq.backend._protocol import (
    Backend,
    BatchRow,
    CancelPhase,
    ConnLike,
    EnqueueArgs,
    IdempotencyKey,
    IdentityKey,
    JobId,
    JobRow,
    JobStatus,
)
from taskq.backend.clock import Clock, SystemClock
from taskq.batch import MAX_BATCH_SIZE, BatchHandle, EnqueueItem
from taskq.batch_policy import BatchFailurePolicy
from taskq.client._args import (
    UniqueForNoIdentityWarner,
    apply_actor_snapshot_overrides,
    build_batch_args,
    build_enqueue_args,
    build_extras_batch_row,
    build_finalizer_args,
    current_trace_context,
    enqueue_span,
)
from taskq.client._backpressure import read_backpressure
from taskq.client._capacity import (
    DEFAULT_CAPACITY_READ_TIMEOUT,
    ActorCapacityCache,
)
from taskq.client._handle import JobHandle
from taskq.connections import (
    _guard_caller_conn,  # pyright: ignore[reportPrivateUsage]  # Why: the one in-flight caller-connection registry, shared with the workflow emit surfaces so cross-surface overlap is refused too.
    unwrap_physical_conn,
)
from taskq.constants import MAX_IDEMPOTENCY_KEY_BYTES, ROOT_JOB_ID_METADATA_KEY
from taskq.exceptions import (
    BatchIdExistsError,
    BatchMaxPendingExceededError,
    ConcurrentConnectionError,
    PartialBatchError,
    SchemaNotMigratedError,
    SubEnqueueError,
)
from taskq.settings import ActorDefaultsMode, validate_actor_defaults_mode
from taskq.types import BackpressureSnapshot

if TYPE_CHECKING:
    import asyncpg

    from taskq.actor import ActorRef

__all__ = [
    "JobLineage",
    "SubJobEnqueuer",
    "current_parent_id",
    "current_root_job_id",
    "parent_tags",
    "replay_pending_operations",
    "resolve_job_lineage",
    "set_parent_job_id",
    "set_parent_tags",
]

_log: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)

_parent_tags_var: contextvars.ContextVar[tuple[str, ...]] = contextvars.ContextVar(
    "taskq_parent_tags",
    default=(),
)

# The fan-out ledger's contextvar: the enqueuing parent's job id,
# the sibling of the tag-inheritance var above. Set together at worker
# entry (worker/run.py and worker/_consumer.py set both — the ledger
# stamp and the tag inheritance are one parent context), read by every
# child-creating enqueue arm. The ledger is exact accounting: children
# carry parent_id regardless of whether they inherit tags
# (inherit_tags=False suppresses decoration, not linkage), and the
# backpressure read counts pending children by it exactly.
_parent_job_id_var: contextvars.ContextVar[JobId | None] = contextvars.ContextVar(
    "taskq_parent_job_id",
    default=None,
)

# The root-lineage sibling of the two vars above: the root id the enqueuing
# job's children must carry, set at worker entry with the other two and read
# by every child-creating enqueue arm. For a root job it is the job's own id
# (its children are descendants of it); for a descendant it is the row's
# stamped root; for a legacy child whose root cannot be proven it is None, so
# the enqueue stamps no root rather than guessing one.
_root_job_id_var: contextvars.ContextVar[JobId | None] = contextvars.ContextVar(
    "taskq_root_job_id",
    default=None,
)


@dataclass(frozen=True, slots=True)
class JobLineage:
    """One running job's place in a fan-out tree.

    ``root_job_id`` is the job's root ancestor as recorded on its own row,
    ``None`` for a root job (it has no ancestor) and for a row that carries
    no canonical marker. ``children_root_job_id`` is what the job's own children
    must carry so descendants stay reachable at any depth; it is ``None``
    exactly when the job's root is unknown.
    """

    root_job_id: JobId | None
    children_root_job_id: JobId | None


def resolve_job_lineage(job: JobRow) -> JobLineage:
    """Derive a running job's root lineage from its own row, never guessing.

    The row's ``metadata[ROOT_JOB_ID_METADATA_KEY]`` is the only trusted
    root marker: the enqueue boundary strips caller-supplied values and
    stamps only its own rendering, so a present canonical UUID is library
    truth.

    Only the canonical lowercase text form counts
    (:func:`taskq._ids.canonical_job_id`). A pre-lineage row can hold any
    other JSON value under the reserved key, including a UUID-parseable one
    such as an uppercase or hyphenless rendering; those do not match the
    text equality of the root-lineage liveness read
    (``Backend.has_active_descendants``), so counting them as lineage here
    would let a tree report a live descendant on one side and close as at
    rest on the other.

    A row with a ``parent_id`` but no canonical marker predates the stamp, and
    its root is unknowable: ``parent_id`` is only the immediate parent, and
    every legacy ancestor up the chain carries the same ambiguity, so the
    lineage is reported unknown. Reporting it as unknown is what keeps a
    legacy child's sub-jobs from being stamped with a root they do not have
    (and, in turn, what keeps a descendant progress stream from publishing
    into a stranger's tree).
    """
    root_job_id = canonical_job_id(job.metadata.get(ROOT_JOB_ID_METADATA_KEY))
    if root_job_id is not None:
        return JobLineage(root_job_id=root_job_id, children_root_job_id=root_job_id)
    if job.parent_id is None:
        return JobLineage(root_job_id=None, children_root_job_id=job.id)
    return JobLineage(root_job_id=None, children_root_job_id=None)


def _missing_schema_errors() -> tuple[type[BaseException], ...]:
    """Return the exception types caught for missing-schema translation.

    Imports ``asyncpg`` lazily so this module stays usable when the
    postgres extra is absent: an empty tuple's ``except`` never matches,
    and when asyncpg is installed an unmigrated schema surfaces as
    :class:`SchemaNotMigratedError` instead of a raw driver traceback.
    """
    try:
        import asyncpg
    except ImportError:  # pragma: no cover - the postgres extra absent
        return ()
    return (asyncpg.exceptions.UndefinedTableError,)


def set_parent_tags(tags: tuple[str, ...]) -> contextvars.Token[tuple[str, ...]]:
    """Set the parent job's tags for sub-job tag inheritance.

    The token-returning counterpart of :func:`parent_tags`' *tags* argument,
    for callers that manage the reset themselves. The returned token must be
    used to reset the context after the actor completes, use
    ``_parent_tags_var.reset(token)``.
    """
    return _parent_tags_var.set(tags)


def set_parent_job_id(job_id: JobId) -> contextvars.Token[JobId | None]:
    """Set the enqueuing parent's job id for child fan-out accounting.

    The token-returning counterpart of :func:`parent_tags`' *job_id*
    parameter, for callers that manage the reset themselves. The returned
    token must be used to reset the context after the actor completes,
    use ``_parent_job_id_var.reset(token)``.
    """
    return _parent_job_id_var.set(job_id)


def current_parent_id() -> JobId | None:
    """The ambient parent's job id, ``None`` outside any parent context.

    What every child-creating enqueue arm stamps into
    ``EnqueueArgs.parent_id``. Scoped to the async task the worker entry
    set it in; the entry's reset is what unwinds it (a stale id must
    never leak into a later enqueue on the same loop).
    """
    return _parent_job_id_var.get()


def current_root_job_id() -> JobId | None:
    """The root id the ambient parent's children carry, ``None`` when unknown.

    What every child-creating enqueue arm passes as
    ``build_enqueue_args(stamp_root_job_id=...)``: the root job's own id inside a root
    attempt, the inherited root inside a descendant attempt, and ``None``
    inside a legacy attempt whose root cannot be proven. Scoped and reset
    with the parent context (see :func:`parent_tags`).
    """
    return _root_job_id_var.get()


@contextlib.contextmanager
def parent_tags(
    tags: tuple[str, ...],
    job_id: JobId | UUID | None = None,
    *,
    root_job_id: JobId | UUID | None = None,
) -> Generator[None, None, None]:
    """Context manager that sets the parent context for the duration of the block.

    The one context the worker entry installs: the parent's tags for
    sub-job tag inheritance, the parent's job id for the fan-out ledger
    (``parent_id`` stamped on every child enqueue, the exact
    pending-children accounting the backpressure read serves), and the
    root id those children carry (:func:`resolve_job_lineage` derives it).

    *job_id* and *root_job_id* accept either a :class:`~taskq.JobId` or a
    plain :class:`~uuid.UUID` (such as :attr:`JobContext.job_id`).

    Omitting *job_id* (and *root_job_id*) leaves the ambient parent id and
    root lineage in place so a nested tags-only block can re-scope tags
    without disturbing parentage. When *job_id* is provided, the root var is
    always SET even when *root_job_id* is ``None`` so a legacy child's block
    clears any enclosing root context rather than inheriting a stranger's
    tree.

    All installed ContextVars (tags, parent id, and root lineage) are reset
    on exit within the current task (success, exception, or cancellation).
    Use this at worker entry points instead of manual set/reset::

        lineage = resolve_job_lineage(job)
        with parent_tags(tuple(job.tags), job_id=job.id, root_job_id=lineage.children_root_job_id):
            # actor invocation, sub-job enqueues, etc.
            ...
    """
    normalized_job_id = JobId(job_id) if job_id is not None else None
    normalized_root_job_id = JobId(root_job_id) if root_job_id is not None else None
    token = _parent_tags_var.set(tags)
    id_token = _parent_job_id_var.set(normalized_job_id) if normalized_job_id is not None else None
    root_token = (
        _root_job_id_var.set(normalized_root_job_id)
        if (normalized_job_id is not None or normalized_root_job_id is not None)
        else None
    )
    try:
        yield
    finally:
        _parent_tags_var.reset(token)
        if root_token is not None:
            _root_job_id_var.reset(root_token)
        if id_token is not None:
            _parent_job_id_var.reset(id_token)


@dataclass(frozen=True, slots=True)
class _PendingEnqueue:
    """One scalar write and the handle already returned for it.

    Keeping the handle with the replay recipe lets a deferred write reconcile
    an idempotency hit instead of leaving the caller with a synthetic or
    rolled-back row id.
    """

    args: EnqueueArgs
    handle: JobHandle[Any]


@dataclass(frozen=True, slots=True)
class _PendingBatch:
    """One managed batch (``failure_policy`` / ``finalizer``) in the
    per-job ordered operation log.

    Carries everything the write needs, so both transactional lifecycles
    replay it identically: the in-memory simulation defers it until
    ``flush_buffer()``, and a real transaction writes it immediately and
    replays it only after a ``Snooze`` / ``RetryAfter`` savepoint
    rollback discarded the writes. The batch's own ``batch_row`` carries
    the id, the queue and the failure threshold, so nothing is restated
    here. ``returned_handles`` lets either deferred lifecycle reconcile an
    idempotency hit on the handles the actor already holds: a simulated write
    can dedup at flush, and a real transaction's replay can dedup onto a row
    committed after its original writes rolled back.
    """

    members: tuple[EnqueueArgs, ...]
    batch_row: BatchRow
    finalizer_args: EnqueueArgs | None
    returned_handles: tuple[JobHandle[Any], ...] = ()


@dataclass(frozen=True, slots=True)
class _PendingPlainBatch:
    """One plain sub-batch (no ``failure_policy``, no ``finalizer``) in the
    per-job ordered operation log.

    The whole sub-batch replays through one ``backend.enqueue_batch`` call,
    exactly as the actor's original call executed on a real connection, so
    the replay cannot diverge from it: a bulk write never applies the
    per-identity ``unique_for`` preflight, and the bulk path re-inserts the
    members in their original order. Recording it as one operation is what
    keeps that parity; recording the members individually replayed them
    through scalar ``enqueue``, which does evaluate ``unique_for``.

    ``returned_handles`` are the handles the actor already holds, one per
    member in member order, so a flush or replay can reconcile an
    idempotency hit onto the stored holder instead of leaving a synthetic
    id behind. They stay empty for the real-connection cap refusal, where
    the call raised ``PartialBatchError`` and returned no handles at all.
    """

    members: tuple[EnqueueArgs, ...]
    returned_handles: tuple[JobHandle[Any], ...] = ()


# One entry in a per-job ordered operation log: a single sub-job write, a plain
# sub-batch that writes as one bulk call, or a managed batch that writes as one
# atomic unit. Raw EnqueueArgs remain valid for internal callers that append
# directly; public enqueue paths retain the handle.
type _EnqueueOperation = EnqueueArgs | _PendingEnqueue | _PendingBatch | _PendingPlainBatch


async def replay_pending_operations(
    backend: Backend, operations: Iterable[_EnqueueOperation]
) -> list[tuple[EnqueueArgs, Exception]]:
    """Write deferred sub-jobs in the order the actor made them, returning
    the args that were lost.

    A single job replays through ``backend.enqueue``; a plain sub-batch
    replays through one ``backend.enqueue_batch`` call, so its members are
    re-inserted in their original order by the same bulk path the actor's
    call used (a bulk write does not evaluate ``unique_for``); a managed
    batch replays through one ``backend.enqueue_batch_atomic`` call, so its
    members, batch row and finalizer land all-or-nothing exactly as they
    would have at call time. Replay order is the actor's own call order:
    a rolled-back attempt's sub-jobs must not overtake one another.

    Every failure is reported per lost job — a failed batch contributes
    each of its members and its finalizer, all paired with the batch's
    exception — so callers keep one error shape and one log event line
    per lost job whether or not the job was part of a batch. A cap refusal
    on a plain sub-batch is the narrow case where only the refused members
    are lost: the admitted members' handles are reconciled onto the rows
    the backend reported in ``admitted_rows``.
    """
    failures: list[tuple[EnqueueArgs, Exception]] = []
    for operation in operations:
        if isinstance(operation, _PendingBatch):
            try:
                rows = await backend.enqueue_batch_atomic(
                    operation.members,
                    batch_id=operation.batch_row.id,
                    batch_row=operation.batch_row,
                    finalizer_args=operation.finalizer_args,
                )
            except Exception as exc:
                failures.extend((lost, exc) for lost in _lost_batch_args(operation))
            else:
                if operation.returned_handles:
                    # An idempotency hit resolves to the stored holder, not a
                    # synthetic row or one discarded by the actor's rollback.
                    for handle, args, row in zip(
                        operation.returned_handles,
                        _lost_batch_args(operation),
                        rows,
                        strict=True,
                    ):
                        _observe_deferred_write(handle, args, row)
        elif isinstance(operation, _PendingPlainBatch):
            failures.extend(await _replay_plain_batch(backend, operation))
        else:
            args = operation.args if isinstance(operation, _PendingEnqueue) else operation
            try:
                row = await backend.enqueue(args)
            except Exception as exc:
                failures.append((args, exc))
            else:
                if isinstance(operation, _PendingEnqueue):
                    _observe_deferred_write(operation.handle, args, row)
    return failures


def _observe_deferred_write(handle: JobHandle[Any], args: EnqueueArgs, row: JobRow) -> None:
    """Reconcile one deferred handle with the row its flush or replay landed.

    An idempotency hit can replace both the row identity and the dedup verdict
    after the caller already holds the handle.
    """
    handle._observe_deferred_write(  # pyright: ignore[reportPrivateUsage]  # Why: the deferred-write owner reconciles the handle's row and dedup state through its owning internal method.
        row, was_existing=row.id != args.id
    )


async def _replay_plain_batch(
    backend: Backend, operation: _PendingPlainBatch
) -> list[tuple[EnqueueArgs, Exception]]:
    """Replay one plain sub-batch as the single bulk write the actor made.

    Returns the members that were lost. A cap refusal loses only the refused
    members; the admitted members' handles are reconciled onto the rows
    ``admitted_rows`` reported, so the handles the actor holds keep naming
    rows that exist.
    """
    if not operation.members:
        # A real-transaction cap refusal can admit none of the batch. Its empty
        # admitted subset is a no-op, not a call to the backend's non-empty API.
        return []
    try:
        rows = await backend.enqueue_batch(list(operation.members))
    except BatchMaxPendingExceededError as exc:
        return _reconcile_partially_admitted_plain_batch(operation, exc)
    except Exception as exc:
        return [(args, exc) for args in operation.members]
    if operation.returned_handles:
        _reconcile_plain_batch_handles(operation, range(len(operation.members)), rows)
    return []


def _reconcile_partially_admitted_plain_batch(
    operation: _PendingPlainBatch, exc: BatchMaxPendingExceededError
) -> list[tuple[EnqueueArgs, Exception]]:
    """Report only the refused members and reconcile the admitted handles."""
    refusal_by_actor = {refusal.actor: refusal for refusal in exc.refusals}
    refused_positions = {
        position for indices in exc.refused_indices.values() for position in indices
    }
    admitted_positions = [
        position for position in range(len(operation.members)) if position not in refused_positions
    ]
    if operation.returned_handles and exc.admitted_count > 0:
        if len(exc.admitted_rows) != len(admitted_positions):
            # Why fail loudly: the backend admitted rows but reported none (or
            # a mismatched count), so the handles the actor holds cannot be
            # pointed at the rows that exist. Reconciling against a guess would
            # leave them naming ids that were never written.
            raise RuntimeError(
                f"enqueue_batch admitted {exc.admitted_count} items of a replayed "
                f"sub-batch but reported {len(exc.admitted_rows)} admitted_rows for "
                f"{len(admitted_positions)} admitted members; the backend must "
                "populate BatchMaxPendingExceededError.admitted_rows so deferred "
                "handles reconcile to the rows that were written"
            )
        _reconcile_plain_batch_handles(operation, admitted_positions, exc.admitted_rows)
    return [
        (operation.members[position], refusal_by_actor[operation.members[position].actor])
        for position in sorted(refused_positions)
    ]


def _reconcile_plain_batch_handles(
    operation: _PendingPlainBatch,
    admitted_positions: Sequence[int],
    rows: Sequence[JobRow],
) -> None:
    """Point the handles of admitted members at the rows their write landed."""
    for position, row in zip(admitted_positions, rows, strict=True):
        args = operation.members[position]
        _observe_deferred_write(operation.returned_handles[position], args, row)


def _lost_batch_args(operation: _PendingBatch) -> tuple[EnqueueArgs, ...]:
    """The jobs a failed batch replay did not write: every member, then the
    finalizer when there is one."""
    if operation.finalizer_args is None:
        return operation.members
    return (*operation.members, operation.finalizer_args)


class SubJobEnqueuer:
    """Enqueue sub-jobs from within an actor body.

    Two construction shapes, deliberately distinct:

    * **Loop-level shared**, ``loop_scope_resolved`` set, no
      ``transaction_conn``. Serves the single-slot path and the
      autonomous fallback; transactional buffering is inferred from
      connection provenance (a LOOP-scope connection means "inside the
      consumer's transaction"). One instance per loop, so the
      per-100-enqueue re-warning fires on the loop-level counter, not
      per-job. Never shared across concurrent jobs that each own a
      transaction, its buffer state is unkeyed.
    * **Per-job bound**, ``transaction_conn`` set to the job's slot
      transaction connection (the shape ``dispatch_one_job``
      constructs whenever the worker runs a dedicated slot pool).
      Every write joins that one transaction and the buffers are this
      job's alone, so a sibling slot's flush/discard/drain can never
      reach them.

    ``worker_pool=None`` is the fail-closed default: an enqueuer with
    neither a bound connection nor a pool raises on every autonomous
    write, because outside an actor body ``ctx.jobs`` does not exist.
    ``allow_autonomous=True`` opts into the autonomous arm without a
    pool, for backends that write without a driver (the in-memory test
    twin). Nothing in production passes it. ``warn_on_autonomous_fallback``
    controls only the recurring WARNING for autonomous writes; the count
    and fail-closed autonomy checks are unaffected.
    """

    def __init__(
        self,
        loop_scope_resolved: Mapping[type, object] | None,
        worker_pool: asyncpg.Pool | None,
        backend: Backend,
        *,
        clock: Clock | None = None,
        capacity_cache: ActorCapacityCache | None = None,
        queues_strict: bool = False,
        env_queues: Sequence[str] | None = None,
        actor_defaults: ActorDefaultsMode | None = None,
        transaction_conn: ConnLike | None = None,
        idempotency_max_bytes: int = MAX_IDEMPOTENCY_KEY_BYTES,
        allow_autonomous: bool = False,
        warn_on_autonomous_fallback: bool = True,
    ) -> None:
        # An omitted mode inherits the injected cache's mode (or "literal"
        # when constructing it here). An explicit mode must agree with that
        # cache rather than being silently ignored.
        resolved_actor_defaults = (
            capacity_cache.actor_defaults
            if capacity_cache is not None and actor_defaults is None
            else validate_actor_defaults_mode(
                "literal" if actor_defaults is None else actor_defaults
            )
        )
        if capacity_cache is not None and resolved_actor_defaults != capacity_cache.actor_defaults:
            raise ValueError(
                f"actor_defaults={resolved_actor_defaults!r} conflicts with "
                f"capacity_cache.actor_defaults={capacity_cache.actor_defaults!r}"
            )
        self._loop_scope_resolved = loop_scope_resolved
        self._allow_autonomous = allow_autonomous or (worker_pool is not None)
        self._warn_on_autonomous_fallback = warn_on_autonomous_fallback
        self._backend = backend
        self._clock = clock if clock is not None else SystemClock()
        self._capacity_cache = (
            capacity_cache
            if capacity_cache is not None
            else ActorCapacityCache(
                backend,
                queues_strict=queues_strict,
                env_queues=env_queues,
                actor_defaults=resolved_actor_defaults,
            )
        )
        self._transaction_conn = transaction_conn
        self._idempotency_max_bytes = idempotency_max_bytes
        # Two ordered logs, one per transactional lifecycle. A backend
        # either simulates transactions (deferred writes land in
        # ``_pending_buffer``) or not (writes happen immediately inside
        # the caller's transaction and land in ``_loop_enqueue_args`` as
        # the recipe a ``Snooze`` / ``RetryAfter`` rollback replays), so
        # only one of them is ever populated on a given enqueuer.
        self._pending_buffer: list[_EnqueueOperation] = []
        self._loop_enqueue_args: list[_EnqueueOperation] = []
        self._autonomous_enqueue_count: int = 0
        self._unique_for_warner = UniqueForNoIdentityWarner()

    @property
    def capacity_cache(self) -> ActorCapacityCache:
        """The TTL-bounded capacity snapshot this enqueuer reads.

        Exposed read-only so a derived enqueuer (the per-job binding the
        dispatch path constructs) can share the loop-level cache instead
        of paying its own per-job snapshot refresh.
        """
        return self._capacity_cache

    @property
    def actor_defaults(self) -> ActorDefaultsMode:
        """The actor-defaults source mode this enqueuer resolves against.

        Read from the capacity cache, which owns the mode: a derived
        per-job enqueuer built with the loop-level enqueuer's shared cache
        inherits it rather than declaring a second copy.
        """
        return self._capacity_cache.actor_defaults

    @property
    def idempotency_max_bytes(self) -> int:
        """The configured UTF-8 byte limit on idempotency keys and scopes.

        Exposed read-only so a derived per-job enqueuer inherits the
        loop-level enqueuer's bound without re-reading settings.
        """
        return self._idempotency_max_bytes

    @property
    def warn_on_autonomous_fallback(self) -> bool:
        """Whether autonomous writes emit the recurring fallback WARNING.

        Exposed read-only so a derived per-job enqueuer inherits the
        loop-level enqueuer's setting without re-reading settings.
        """
        return self._warn_on_autonomous_fallback

    async def backpressure(
        self,
        queues: Sequence[str],
        *,
        parent_id: JobId | None = None,
    ) -> BackpressureSnapshot:
        """Read the submit path's backpressure state for *queues*.

        The actor body's slice of the read (the fan-out decision
        happens here, in the parent's execution): same contract as
        :meth:`JobsClient.backpressure` — the actor-scoped verdict, the
        fail-open ``unknown`` state, advisory semantics — reading this
        enqueuer's own backend and capacity cache. ``parent_id`` defaults
        to the ambient parent context: inside an actor body that is THIS
        job, so the snapshot's fan-out ledger includes this parent's
        pending children with no arguments. See
        :class:`~taskq.types.BackpressureSnapshot`.
        """
        await self._capacity_cache.refresh()
        try:
            return await read_backpressure(
                self._backend,
                self._capacity_cache,
                list(dict.fromkeys(queues)),
                parent_id=parent_id if parent_id is not None else current_parent_id(),
                read_timeout=DEFAULT_CAPACITY_READ_TIMEOUT,
            )
        except _missing_schema_errors() as exc:  # type: ignore[misc]  # Why: the helper returns () when asyncpg is absent, and an empty tuple's except never matches.
            # The JobsClient arm's SchemaNotMigratedError translation: a
            # setup defect is not degraded data — the actor body sees the
            # actionable error, not a raw asyncpg traceback. The schema
            # name rides the asyncpg error when it carries one; the
            # shipped default is the honest fallback (a custom-schema
            # deployment reaching an unmigrated database through a worker
            # is already a boot failure).
            raise SchemaNotMigratedError(getattr(exc, "schema", None) or "taskq") from exc

    async def enqueue[P: BaseModel, R: BaseModel | None](
        self,
        actor_ref: ActorRef[P, R],
        payload: P,
        *,
        connection: ConnLike | None = None,
        allow_unregistered: bool = False,
        scheduled_at: datetime | None = None,
        priority: int | None = None,
        fairness_key: str | None = None,
        metadata: dict[str, object] | None = None,
        identity_key: IdentityKey | None = None,
        idempotency_key: IdempotencyKey | str | None = None,
        idempotency_scope: str | None = None,
        unique_for: timedelta | None = None,
        unique_states: tuple[JobStatus, ...] | None = None,
        max_pending: int | None = None,
        tags: list[str] | None = None,
        inherit_tags: bool = True,
        schedule_to_close: datetime | None = None,
        start_to_close: timedelta | None = None,
        heartbeat_timeout: timedelta | None = None,
    ) -> JobHandle[R]:
        """Enqueue a sub-job. ``max_pending`` is a per-call limit resolved
        against the operator-owned stored cap and the ``@actor(...)``
        literal: against a non-NULL *stored* ``max_pending`` the tighter of
        the two wins (``min(stored, per_call)``, an
        explicit caller shedding load is never widened by an operator
        override, and no code path can raise an operator's fleet cap);
        with no stored value this parameter wins outright over the
        literal (historical behavior, actor code may loosen its own
        declaration).

        ``allow_unregistered`` is the per-submit escape from
        ``TASKQ_QUEUES_STRICT`` (whose hard branch this arm shares
        through the capacity cache): a child queue no registered
        assignment routes to normally raises
        :class:`~taskq.exceptions.UnknownQueueError` before any write;
        the flag skips that verdict for THIS call, for genuinely dynamic
        child queue names. The unserved-queue NOTE still fires on an
        escaped call. With strict off the flag changes nothing.

        The child's priority and tags follow the shared rule: an explicit
        ``priority`` wins, then a non-NULL stored ``default_priority`` under
        ``TASKQ_ACTOR_DEFAULTS=stored``, then the declaration; the row's tags
        are the union of the actor's default tags, the inherited parent tags
        (``inherit_tags=False`` suppresses only those), and ``tags``, in
        first-occurrence order.

        Per-call ``unique_for`` and ``unique_states`` overrides are resolved
        against the actor declaration and then validated: ``unique_for`` must
        be a positive ``timedelta`` and ``unique_states`` a non-empty tuple of
        known job statuses. An invalid value raises ``ValueError`` naming the
        field before any job is written. A valid window with no
        ``identity_key`` stays a warn-once no-op.

        Two more coherence refusals fire before any write: a non-empty
        ``idempotency_scope`` without ``idempotency_key`` raises
        ``ValueError`` (the idempotency unique index only fires when a key is
        present, so the pair would silently disable idempotency), and when
        both ``scheduled_at`` and ``schedule_to_close`` are supplied the
        window must end strictly after the schedule time (dispatch requires
        ``scheduled_at <= now < schedule_to_close``).
        """
        resolved_queue = actor_ref.queue
        identity_key_str = str(identity_key) if identity_key is not None else ""

        with enqueue_span(actor_ref.name, resolved_queue, identity_key=identity_key_str) as (
            span,
            extracted_trace_id,
            extracted_span_id,
        ):
            effective_max_pending = await self._capacity_cache.effective_max_pending(
                actor_ref.name,
                actor_ref.max_pending,
                per_call=max_pending,
            )
            # The sub-job arm's slice of the enqueue-time unserved-queue
            # check, the same snapshot verdict (zero I/O, warn-once per
            # queue per TTL) JobsClient.enqueue applies — and under
            # TASKQ_QUEUES_STRICT the same hard branch (the fan-out arm
            # carries no parallel validation path). allow_unregistered is
            # the per-submit escape for a genuinely dynamic child queue;
            # the note still fires on an escaped call.
            self._capacity_cache.maybe_warn_unserved_queue(
                resolved_queue, actor=actor_ref.name, allow_unregistered=allow_unregistered
            )
            # The actor's effective priority and tag defaults from the same
            # snapshot the cap resolution just warmed (zero extra I/O): the
            # stored columns under TASKQ_ACTOR_DEFAULTS=stored, else the
            # @actor declaration.
            default_priority, actor_tags = self._capacity_cache.peek_actor_defaults(
                actor_ref.name,
                literal_priority=actor_ref.priority,
                literal_tags=actor_ref.tags,
            )
            args = build_enqueue_args(
                actor_ref,
                payload,
                scheduled_at=scheduled_at,
                priority=priority,
                default_priority=default_priority,
                fairness_key=fairness_key,
                metadata=metadata,
                identity_key=identity_key,
                idempotency_key=idempotency_key,
                idempotency_scope=idempotency_scope,
                trace_id=extracted_trace_id,
                span_id=extracted_span_id,
                tags=tags,
                default_tags=self._default_tags(actor_tags, inherit_tags),
                schedule_to_close=schedule_to_close,
                start_to_close=start_to_close,
                heartbeat_timeout=heartbeat_timeout,
                unique_for=unique_for,
                unique_states=unique_states,
                max_pending=effective_max_pending,
                idempotency_max_bytes=self._idempotency_max_bytes,
                # the fan-out ledger stamp and its root-lineage sibling —
                # the ambient context when this runs under a parent, None
                # otherwise (the builder stays pure, the arm reads the
                # contextvars once).
                parent_id=current_parent_id(),
                stamp_root_job_id=current_root_job_id(),
            )
            if span.is_recording():
                # Why the guard: on a non-recording span (no SDK, sampling)
                # set_attribute discards the value, so the str() of the job
                # id is paid per enqueue for nothing. Skipped, the exported
                # spans are unchanged: a recording span still gets exactly
                # this attribute.
                span.set_attribute("messaging.message.id", str(args.id))
            # The per-call seam's coherence check, the same warn-once
            # contract JobsClient.enqueue applies to the actor-declared
            # form; this is the only caller-facing surface that accepts a
            # per-call unique_for, and it was fully silent.
            if args.unique_for is not None and args.identity_key is None:
                self._unique_for_warner.maybe_warn(
                    actor=actor_ref.name, queue=actor_ref.queue, unique_for=args.unique_for
                )
            return await self._do_enqueue(args, connection, result_adapter=actor_ref.result_adapter)

    def _default_tags(
        self,
        actor_tags: tuple[str, ...],
        inherit_tags: bool,
    ) -> tuple[str, ...]:
        """The child's default tags: the actor's effective tags plus the
        parent's inherited ones.

        ``build_enqueue_args`` unions these with the per-call ``tags``, so the
        resulting job carries the actor tags, then the parent tags, then the
        per-call tags, in first-occurrence order. ``inherit_tags=False``
        suppresses the parent group only; the actor's own tags still apply, and
        an empty per-call list stays the union identity element (``None`` and
        ``[]`` both) — suppression has one spelling, ``inherit_tags=False``.
        """
        parent = _parent_tags_var.get() if inherit_tags else ()
        return merge_tags(actor_tags, parent)

    def _worker_transaction_conn(self) -> ConnLike | None:
        """Return the worker's own bound or LOOP-scope transaction connection, if any."""
        if self._transaction_conn is not None:
            return self._transaction_conn
        if self._loop_scope_resolved is not None:
            import asyncpg as _asyncpg

            loop_conn = self._loop_scope_resolved.get(_asyncpg.Connection)
            if loop_conn is not None:
                # Why: cast, loop_conn comes from Mapping[type, object]; the di resolver guarantees it is asyncpg.Connection at runtime
                return cast(_asyncpg.Connection, loop_conn)
        return None

    def _resolve_connection(
        self,
        connection: ConnLike | None,
    ) -> tuple[ConnLike | None, bool]:
        """Resolve the connection for one write.

        Returns ``(conn, in_transaction)``. ``in_transaction`` is the
        gate on the transactional buffering lifecycle: True means the
        write joins a transaction the consumer owns, so the in-memory
        backend buffers it for flush/discard and the enqueuer tracks it
        for re-enqueue on snooze/retry. Resolution order: an explicit
        per-call connection — transactional when it is the worker's own
        bound or LOOP-scope transaction connection (matching direct
        identity or the unwrapped physical connection), non-transactional
        when it is a separate caller-owned connection — then the
        constructor-bound ``transaction_conn`` (transactional by
        construction), then LOOP-scope provenance (transactional by
        inference), then no connection at all.
        """
        worker_conn = self._worker_transaction_conn()
        if connection is not None:
            is_worker_tx = worker_conn is not None and (
                connection is worker_conn
                or unwrap_physical_conn(connection) is unwrap_physical_conn(worker_conn)
            )
            return connection, is_worker_tx
        if worker_conn is not None:
            return worker_conn, True
        return None, False

    def _record_autonomous_enqueues(self, count: int) -> None:
        """Account for autonomous writes and warn on 100-job boundaries when enabled."""
        previous_count = self._autonomous_enqueue_count
        self._autonomous_enqueue_count += count
        if (
            self._warn_on_autonomous_fallback
            and self._autonomous_enqueue_count // 100 > previous_count // 100
        ):
            _log.warning(
                "sub_enqueue_autonomous_fallback",
                autonomous_enqueue_count=self._autonomous_enqueue_count,
            )

    async def _do_enqueue[R: BaseModel | None](
        self,
        args: EnqueueArgs,
        connection: ConnLike | None,
        *,
        result_adapter: TypeAdapter[R],
    ) -> JobHandle[R]:
        conn, in_transaction = self._resolve_connection(connection)

        def _handle(row: JobRow) -> JobHandle[R]:
            return JobHandle(
                row=row,
                result_adapter=result_adapter,
                was_existing=(row.id != args.id),
                backend=self._backend,
                client=None,
            )

        if conn is not None:
            if in_transaction and self._backend.supports_transactional_simulation:
                handle = _handle(self._synthesize_row(args))
                self._pending_buffer.append(_PendingEnqueue(args, handle))
                return handle
            # One in-flight write per connection: the slot/transaction
            # connection is shared with the consumer's own writes, and an
            # overlap surfaces as a raw asyncpg InterfaceError that can
            # strand the transaction. The buffered in-memory arm above
            # never touches the connection and skips the guard.
            async with _guard_caller_conn(conn, refuse=ConcurrentConnectionError):
                row = await self._backend.enqueue_with_conn(conn, args)
            handle = _handle(row)
            if in_transaction:
                self._loop_enqueue_args.append(_PendingEnqueue(args, handle))
            return handle

        if not self._allow_autonomous:
            raise RuntimeError("ctx.jobs is only available inside an actor body")

        row = await self._backend.enqueue(args)
        self._record_autonomous_enqueues(1)
        return _handle(row)

    async def enqueue_batch[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        *,
        batch_id: UUID | None = None,
        connection: ConnLike | None = None,
        failure_policy: BatchFailurePolicy | None = None,
        finalizer: EnqueueItem[Any] | None = None,
    ) -> BatchHandle[R]:
        """Enqueue a batch of sub-jobs sharing a single ``batch_id``.

        Returns a :class:`~taskq.batch.BatchHandle` typed by the items'
        result model ``R`` (the union of result models when the batch
        mixes actors), holding one handle per item in ``item_handles``.
        This is the same signature and return type as
        :meth:`~taskq.client.JobsClient.enqueue_batch`, one call site
        down: the actor body's fan-out and the client's are one
        operation.

        All ``items`` share a single ``batch_id`` UUID written into each
        job's ``metadata.batch_id`` field (as a string). When ``batch_id``
        is not supplied it is auto-generated as a UUIDv7 via
        :func:`~taskq._ids.new_job_id`. Pass an explicit ``batch_id`` to
        correlate this batch with a caller-constructed identifier (e.g. a
        finalizer job enqueued separately that needs to reference the
        same batch).

        **Batch lifecycle (``failure_policy`` / ``finalizer``):**

        With either given, a ``batches`` row is written and the row, its
        members and the finalizer are inserted as one atomic unit through
        :meth:`Backend.enqueue_batch_atomic` — all-or-nothing on every
        arm, a cap refusal included. ``failure_policy`` drives the
        consecutive-failure abort; the ``finalizer`` job is appended last
        in ``job_handles`` and exposed as ``finalizer_handle``, is not
        stamped with ``batch_id`` metadata (a stamped finalizer would be
        counted as its own batch's member, deadlocking ``wait_for_batch``),
        and is linked from the batch row's ``finalizer_job_id`` instead.

        **Transactional enqueue:**

        On a connection owned by the worker's transaction the batch joins
        that transaction. A backend with transactional simulation buffers
        it and writes on the parent's commit; a real database writes it
        immediately inside the parent's transaction and records how to
        write it again, so a ``Snooze`` / ``RetryAfter`` savepoint
        rollback is replayed as the same atomic unit in the same call
        order as the other sub-jobs the actor enqueued.

        **``batch_id`` reuse:** the no-extras arms keep the historical
        behavior — an existing ACTIVE batch row keeps accepting appends
        (resumption) and an existing TERMINAL row raises
        :class:`~taskq.exceptions.BatchIdExistsError`, except on a backend
        with ``supports_transactional_simulation=True``, where the plain
        batch is buffered and terminal refusal is deferred to
        ``flush_buffer()`` and surfaced in
        :class:`~taskq.exceptions.SubEnqueueError`. The arms that carry a
        ``batches`` row (``failure_policy`` / ``finalizer``) create it, so
        there any existing batch row raises
        :class:`~taskq.exceptions.BatchIdExistsError` (likewise deferred
        to ``flush_buffer()`` as :class:`~taskq.exceptions.SubEnqueueError`
        under transactional simulation), matching
        :meth:`~taskq.client.JobsClient.enqueue_batch`.

        Raises ``ValueError`` when ``items`` is empty or exceeds
        ``MAX_BATCH_SIZE`` — before any connection is resolved, so the
        refusal costs nothing. It also raises ``ValueError`` when any member
        or the finalizer sets ``EnqueueItem.queue``: sub-jobs stay routed by
        the actor's queue and cannot pin a durable queue override, so the
        refusal fires before any backend I/O or transactional buffer
        mutation. The backend binds every item as 28
        parallel array parameters to a bulk ``unnest`` INSERT in one
        transaction, so an uncapped batch enqueued from inside a job body
        is unbounded fan-out that bypasses the client-side guardrail. This
        cap stays and there is no ``ctx.jobs`` streaming mirror: split larger
        fan-outs across successor jobs or enqueue from a client with
        :meth:`~taskq.client.JobsClient.enqueue_batch_streaming`.

        **max_pending:** the no-extras connection arm gets the backend's
        per-actor partition admission, over-cap actors' items are refused
        after the within-cap actors' items are inserted, and converts the
        refusal to :class:`~taskq.exceptions.PartialBatchError` so this
        method speaks one error contract across all connection modes
        (the no-connection fallback already raises it per item). The
        extras arms are all-or-nothing instead and surface the backend's
        plain :class:`~taskq.exceptions.MaxPendingExceededError` with
        nothing written, matching
        :meth:`~taskq.client.JobsClient.enqueue_batch` — on every arm
        except a backend with
        ``supports_transactional_simulation=True``, where the managed
        batch is deferred with the rest of the buffer: the call returns
        a synthetic handle and the refusal surfaces when
        ``flush_buffer()`` replays the batch after the parent commits,
        reported as :class:`~taskq.exceptions.SubEnqueueError` with the
        batch's members and finalizer in ``failed_items``. On a LOOP-scope
        connection the inserted items ride the parent's transaction:
        catching the error inside the actor body and returning normally
        commits them; letting it propagate rolls everything back.
        """
        if len(items) == 0:
            raise ValueError("items must not be empty")
        if len(items) > MAX_BATCH_SIZE:
            raise ValueError(
                f"items must contain at most {MAX_BATCH_SIZE} entries, got {len(items)}; "
                f"this in-actor guardrail stays capped at {MAX_BATCH_SIZE}: split larger "
                "fan-outs across successor jobs or enqueue from a client with "
                "TaskQ.enqueue_batch_streaming()"
            )
        for position, item in enumerate(items):
            if item.queue is not None:
                raise ValueError(
                    f"EnqueueItem.queue is not supported for sub-job batch item {position}: "
                    "sub-jobs stay routed by the actor's queue"
                )
        if finalizer is not None and finalizer.queue is not None:
            raise ValueError(
                "EnqueueItem.queue is not supported for a sub-job batch finalizer: "
                "sub-jobs stay routed by the actor's queue"
            )

        resolved_batch_id = batch_id if batch_id is not None else UUID(bytes=new_job_id().bytes)

        # Payload and idempotency validation run inside the args build
        # (build_batch_args / build_finalizer_args -> build_enqueue_args,
        # which raises the sanitized PayloadValidationError). Each arm builds
        # BEFORE any capacity or batch-membership read, so invalid input is
        # refused with zero backend I/O and each payload validates once.
        if failure_policy is not None or finalizer is not None:
            return await self._enqueue_extras_batch(
                items,
                resolved_batch_id,
                connection=connection,
                failure_policy=failure_policy,
                finalizer=finalizer,
            )
        return await self._enqueue_plain_batch(items, resolved_batch_id, connection=connection)

    async def _enqueue_extras_batch[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        resolved_batch_id: UUID,
        *,
        connection: ConnLike | None,
        failure_policy: BatchFailurePolicy | None,
        finalizer: EnqueueItem[Any] | None,
    ) -> BatchHandle[R]:
        """Enqueue a batch that also writes a ``batches`` row, i.e. one
        carrying ``failure_policy`` and/or a ``finalizer``.

        The row, the members and the finalizer are one atomic unit on
        every arm, so all four resolve through
        :meth:`Backend.enqueue_batch_atomic`; which transactional
        lifecycle the unit joins is ``_resolve_connection``'s decision,
        exactly as a single sub-job's write is.
        """
        conn, in_transaction = self._resolve_connection(connection)
        if conn is None and not self._allow_autonomous:
            raise RuntimeError("ctx.jobs is only available inside an actor body")

        parent_id = current_parent_id()
        root_job_id = current_root_job_id()
        trace_id, span_id = current_trace_context()
        # Build every pure args value first: item and finalizer validation run
        # inside the builders, so a malformed payload refuses before any
        # capacity read or write — and each payload validates once.
        args_list = build_batch_args(
            items,
            resolved_batch_id,
            parent_id=parent_id,
            stamp_root_job_id=root_job_id,
            trace_id=trace_id,
            span_id=span_id,
            idempotency_max_bytes=self._idempotency_max_bytes,
            item_index_base=0,
        )
        finalizer_args = (
            build_finalizer_args(
                finalizer,
                parent_id=parent_id,
                stamp_root_job_id=root_job_id,
                trace_id=trace_id,
                span_id=span_id,
                idempotency_max_bytes=self._idempotency_max_bytes,
                item_index=len(items),
            )
            if finalizer is not None
            else None
        )
        batch_row = build_extras_batch_row(
            batch_id=resolved_batch_id,
            queue=items[0].actor_ref.queue,
            expected_size=len(items),
            failure_policy=failure_policy,
            finalizer_args=finalizer_args,
            created_at=self._clock.now(),
        )
        # Resolve the per-actor effective caps (including the finalizer's) and
        # unserved-queue verdicts before the write, then stamp the caps on the
        # built args.
        args_list, finalizer_args = await self._resolve_batch_caps(
            args_list, items, finalizer=finalizer, finalizer_args=finalizer_args
        )
        pending_batch = _PendingBatch(
            members=tuple(args_list),
            batch_row=batch_row,
            finalizer_args=finalizer_args,
        )

        if conn is None:
            rows = await self._backend.enqueue_batch_atomic(
                args_list,
                batch_id=resolved_batch_id,
                batch_row=batch_row,
                finalizer_args=finalizer_args,
            )
            self._record_autonomous_enqueues(len(rows))
        elif in_transaction and self._backend.supports_transactional_simulation:
            # Deferred: the batch joins the parent's transaction without
            # touching storage, and lands on the parent's commit. Keep the
            # handles with the recipe: a keyed replay can resolve to existing
            # rows instead of the synthetic ids returned before the flush.
            rows = [self._synthesize_row(args) for args in args_list]
            if finalizer_args is not None:
                rows.append(self._synthesize_row(finalizer_args))
            batch_handle = self._batch_handle_from_rows(
                items,
                args_list,
                rows,
                resolved_batch_id,
                finalizer=finalizer,
                finalizer_args=finalizer_args,
            )
            self._pending_buffer.append(
                replace(
                    pending_batch,
                    returned_handles=tuple(batch_handle.job_handles),
                )
            )
            return batch_handle
        else:
            # One in-flight write per connection — see _do_enqueue. The
            # batch is written inside the caller's transaction here; on a
            # real database the log entry is the recipe a rolled-back
            # savepoint replays, never a second write on commit.
            async with _guard_caller_conn(conn, refuse=ConcurrentConnectionError):
                rows = await self._backend.enqueue_batch_atomic(
                    args_list,
                    batch_id=resolved_batch_id,
                    batch_row=batch_row,
                    finalizer_args=finalizer_args,
                    connection=conn,
                )

        batch_handle = self._batch_handle_from_rows(
            items,
            args_list,
            rows,
            resolved_batch_id,
            finalizer=finalizer,
            finalizer_args=finalizer_args,
        )
        if in_transaction:
            self._loop_enqueue_args.append(
                replace(
                    pending_batch,
                    returned_handles=tuple(batch_handle.job_handles),
                )
            )
        return batch_handle

    async def _enqueue_plain_batch[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        resolved_batch_id: UUID,
        *,
        connection: ConnLike | None,
    ) -> BatchHandle[R]:
        """Enqueue a batch with no ``failure_policy`` and no ``finalizer``.

        Keeps the historical behavior of the three arms: the autonomous
        arm writes each item on its own and raises
        :class:`~taskq.exceptions.PartialBatchError` naming the items that
        failed, the connection arm inserts the partitioned bulk batch and
        converts a cap refusal to the same error, and the transactional
        arms record one :class:`_PendingPlainBatch` so the flush or replay
        re-issues the same bulk write.

        The arms deliberately differ on ``unique_for``. The autonomous arm
        writes member by member through ``backend.enqueue``, which evaluates
        the per-identity ``unique_for`` window, so two items sharing an
        ``(actor, identity_key)`` inside the window collapse onto the stored
        holder. Every other arm uses a bulk write, which does not run that
        preflight, so those items both
        insert. Preserving that split is the point: the transactional arms
        must replay what the actor's real call did, not re-decide admission
        through a scalar path the real call never used.
        """
        conn, in_transaction = self._resolve_connection(connection)
        trace_id, span_id = current_trace_context()

        if conn is not None:
            args_list = build_batch_args(
                items,
                resolved_batch_id,
                parent_id=current_parent_id(),
                stamp_root_job_id=current_root_job_id(),
                trace_id=trace_id,
                span_id=span_id,
                idempotency_max_bytes=self._idempotency_max_bytes,
                item_index_base=0,
            )
            args_list, _ = await self._resolve_batch_caps(args_list, items)

            if in_transaction and self._backend.supports_transactional_simulation:
                batch_handle = self._batch_handle_from_rows(
                    items,
                    args_list,
                    [self._synthesize_row(args) for args in args_list],
                    resolved_batch_id,
                )
                self._pending_buffer.append(
                    _PendingPlainBatch(
                        members=tuple(args_list),
                        returned_handles=tuple(batch_handle.job_handles),
                    )
                )
                return batch_handle

            # One in-flight write per connection — see _do_enqueue. The
            # buffered in-memory arm above never touches the connection
            # and skips the guard.
            async with _guard_caller_conn(conn, refuse=ConcurrentConnectionError):
                try:
                    rows = await self._backend.enqueue_batch(args_list, connection=conn)
                except BatchMaxPendingExceededError as exc:
                    # Why convert here: the backend's per-actor partition
                    # admission refuses the over-cap actors' items after the
                    # within-cap actors' items are inserted, and this method's
                    # no-connection fallback already surfaces per-item
                    # failures as PartialBatchError (succeeded count + failed
                    # indices + per-failure exceptions). The connection arm
                    # must speak the same error contract or actor code would
                    # need connection-mode-dependent handling for the same
                    # operation.
                    refusal_by_actor = {r.actor: r for r in exc.refusals}
                    failed_items: list[tuple[int, Exception]] = [
                        (i, refusal_by_actor[item.actor_ref.name])
                        for i, item in enumerate(items)
                        if item.actor_ref.name in refusal_by_actor
                    ]
                    if in_transaction:
                        # Track only the admitted items: the refused ones were
                        # never inserted on this connection, so a rollback
                        # re-enqueue (drain_for_re_enqueue) must not carry them
                        # as if they had been. No handles are kept with the
                        # operation because this call raises instead of
                        # returning them.
                        admitted_args = tuple(
                            a for a in args_list if a.actor not in refusal_by_actor
                        )
                        self._loop_enqueue_args.append(_PendingPlainBatch(members=admitted_args))
                    raise PartialBatchError(
                        succeeded_count=exc.admitted_count,
                        failed_items=failed_items,
                        total=len(items),
                    ) from exc
            batch_handle = self._batch_handle_from_rows(items, args_list, rows, resolved_batch_id)
            if in_transaction:
                self._loop_enqueue_args.append(
                    _PendingPlainBatch(
                        members=tuple(args_list),
                        returned_handles=tuple(batch_handle.job_handles),
                    )
                )
            return batch_handle

        if not self._allow_autonomous:
            raise RuntimeError("ctx.jobs is only available inside an actor body")

        # Build every pure args value before any backend read: a malformed
        # payload refuses here, before the capacity snapshot's read, and each
        # payload validates once (the single-pass contract the connection
        # arms also keep).
        args_list = build_batch_args(
            items,
            resolved_batch_id,
            parent_id=current_parent_id(),
            stamp_root_job_id=current_root_job_id(),
            trace_id=trace_id,
            span_id=span_id,
            idempotency_max_bytes=self._idempotency_max_bytes,
            item_index_base=0,
        )

        # Resolve the caps and judge every member's queue before the first
        # write: the per-item writer below otherwise discovers an unknown
        # queue only after earlier siblings have committed. This awaited
        # resolution warms the shared snapshot once, matching the other batch
        # arms' preflight, and stamps the effective caps onto the args.
        args_list, _ = await self._resolve_batch_caps(args_list, items)

        # The fallback's member writes are single enqueues: no membership
        # lock wraps them, so the bulk arms' terminal-batch refusal never
        # runs on this path. Check the row once here: a terminal batch
        # must not gain a member through this arm either, the same typed
        # refusal the create_batch and bulk arms give a batch_id reuse.
        existing_batch = await self._backend.get_batch(resolved_batch_id)
        if existing_batch is not None and existing_batch.status != "active":
            raise BatchIdExistsError(resolved_batch_id, reason="terminal")

        autonomous_handles: list[JobHandle[R]] = []
        failed_items: list[tuple[int, Exception]] = []
        for i, (item, args) in enumerate(zip(items, args_list, strict=True)):
            try:
                handle = await self._enqueue_built_args(
                    args, result_adapter=item.actor_ref.result_adapter
                )
                autonomous_handles.append(handle)
            except Exception as exc:
                failed_items.append((i, exc))

        if failed_items:
            raise PartialBatchError(
                succeeded_count=len(autonomous_handles),
                failed_items=failed_items,
                total=len(items),
            )

        return BatchHandle(
            batch_id=resolved_batch_id,
            job_handles=list(autonomous_handles),
            size=len(items),
            finalizer_handle=None,
        )

    async def _resolve_batch_caps(
        self,
        args_list: list[EnqueueArgs],
        items: Sequence[EnqueueItem[Any]],
        *,
        finalizer: EnqueueItem[Any] | None = None,
        finalizer_args: EnqueueArgs | None = None,
    ) -> tuple[list[EnqueueArgs], EnqueueArgs | None]:
        """Resolve the actor-config snapshot for a batch and stamp it on the args.

        Both batch arms build their args first (so invalid items refuse
        before any backend read) and call this next: one awaited resolution
        per actor warms the shared capacity snapshot, the unserved-queue
        verdict runs per actor, and
        :func:`~taskq.client._args.apply_actor_snapshot_overrides` stamps the
        effective caps plus any stored actor defaults onto the already-built
        member and finalizer args.
        """
        cap_refs = [item.actor_ref for item in items]
        if finalizer is not None:
            cap_refs.append(finalizer.actor_ref)
        effective_mp = await self._capacity_cache.resolve_batch_max_pending(cap_refs)
        resolved_args = apply_actor_snapshot_overrides(
            args_list, items, capacity=self._capacity_cache, max_pending_by_actor=effective_mp
        )
        resolved_finalizer = (
            apply_actor_snapshot_overrides(
                [finalizer_args],
                [finalizer],
                capacity=self._capacity_cache,
                max_pending_by_actor=effective_mp,
            )[0]
            if finalizer_args is not None and finalizer is not None
            else None
        )
        return resolved_args, resolved_finalizer

    async def _enqueue_built_args[R: BaseModel | None](
        self,
        args: EnqueueArgs,
        *,
        result_adapter: TypeAdapter[R],
    ) -> JobHandle[R]:
        """Write one already-built member of an autonomous plain batch.

        The plain-batch fallback builds every member's args once (the single
        validation pass) and then writes each here. Preserve a batch-captured
        or item-explicit trace context; only use this member's producer span
        when neither trace field was supplied. The remaining per-member work
        (the producer span, the warn-once ``unique_for`` note, and autonomous
        write accounting) stays here without a second payload validation.
        """
        with enqueue_span(
            args.actor,
            args.queue,
            identity_key=args.identity_key if args.identity_key is not None else "",
        ) as (span, extracted_trace_id, extracted_span_id):
            if args.trace_id is None and args.span_id is None:
                args = replace(args, trace_id=extracted_trace_id, span_id=extracted_span_id)
            if span.is_recording():
                # Why the guard: on a non-recording span (no SDK, sampling)
                # set_attribute discards the value, so the str() of the job
                # id is paid per enqueue for nothing. Skipped, the exported
                # spans are unchanged: a recording span still gets exactly
                # this attribute.
                span.set_attribute("messaging.message.id", str(args.id))
            if args.unique_for is not None and args.identity_key is None:
                self._unique_for_warner.maybe_warn(
                    actor=args.actor, queue=args.queue, unique_for=args.unique_for
                )
            row = await self._backend.enqueue(args)
            self._record_autonomous_enqueues(1)
        return JobHandle(
            row=row,
            result_adapter=result_adapter,
            was_existing=(row.id != args.id),
            backend=self._backend,
            client=None,
        )

    def _batch_handle_from_rows[R: BaseModel | None](
        self,
        items: Sequence[EnqueueItem[R]],
        args_list: Sequence[EnqueueArgs],
        rows: Sequence[JobRow],
        batch_id: UUID,
        *,
        finalizer: EnqueueItem[Any] | None = None,
        finalizer_args: EnqueueArgs | None = None,
    ) -> BatchHandle[R]:
        """Pair the written rows with the items that produced them.

        *rows* is the backend's ``[*members, finalizer]`` positional
        contract, or the same shape synthesized for a buffered batch.
        The finalizer handle is appended last in ``job_handles`` and also
        set as ``finalizer_handle``, the shape
        :class:`~taskq.batch.BatchHandle` documents.
        """
        handles: list[JobHandle[R]] = [
            JobHandle(
                row=row,
                result_adapter=item.actor_ref.result_adapter,
                was_existing=(row.id != args.id),
                backend=self._backend,
                client=None,
            )
            for item, args, row in zip(items, args_list, rows[: len(items)], strict=True)
        ]
        finalizer_handle: JobHandle[Any] | None = None
        if finalizer is not None:
            finalizer_row = rows[len(items)]
            finalizer_handle = JobHandle(
                row=finalizer_row,
                result_adapter=finalizer.actor_ref.result_adapter,
                was_existing=(finalizer_args is not None and finalizer_row.id != finalizer_args.id),
                backend=self._backend,
                client=None,
            )
            handles.append(finalizer_handle)
        return BatchHandle(
            batch_id=batch_id,
            job_handles=handles,
            size=len(items),
            finalizer_handle=finalizer_handle,
        )

    async def flush_buffer(self) -> None:
        """Write the buffered sub-jobs, for a backend that simulates
        transactions.

        Called by the consumer on actor success, after the LOOP-scope
        transaction has committed. Operations keep the order the actor
        made them in, scalars, plain sub-batches and managed batches
        alike; per-job flush failures are collected and re-raised as
        :class:`~taskq.exceptions.SubEnqueueError` after the whole buffer
        has been attempted, so callers can detect lost sub-jobs. A failed
        managed batch reports every member and its finalizer; a
        partially admitted plain sub-batch reports only its refused
        members.

        On a real database this is only the log clear: those writes
        already happened inside the parent's transaction, and replaying
        them on commit would double-write them.

        A batch row that went terminal while the parent's transaction was
        in flight refuses its members at the backend's write site (the
        terminal-batch guard, the twin of the PG single path's membership
        lock), so a terminal batch's buffered members surface here as that
        same SubEnqueueError collection - not as a wholesale preflight
        raise, which would speak no documented error contract, discard the
        buffered args with no handle to them, and block the flush of
        unrelated batches' buffered members. The refusal itself is not
        negotiable: nothing from a terminal batch lands, the bulk arms
        refuse it the same way.
        """
        snapshot = self._pending_buffer
        self._pending_buffer = []
        self._loop_enqueue_args.clear()
        failed_items = await replay_pending_operations(self._backend, snapshot)
        for args, exc in failed_items:
            _log.warning(
                "sub_enqueue_flush_error",
                kind="sub_enqueue_flush_error",
                job_id=str(args.id),
                error_class=type(exc).__name__,
                error_message=str(exc),
            )
        if failed_items:
            raise SubEnqueueError(failed_items=failed_items)

    def discard_buffer(self) -> None:
        """Clear both operation logs without writing anything."""
        self._pending_buffer.clear()
        self._loop_enqueue_args.clear()

    def drain_for_re_enqueue(self) -> list[_EnqueueOperation]:
        """Return and clear both operation logs, for replay after a rollback.

        Entries keep the actor's call order. Only one log is ever
        populated — the backend either simulates transactions or writes
        immediately inside the caller's — so concatenating them cannot
        interleave two lifecycles.
        """
        operations = [*self._loop_enqueue_args, *self._pending_buffer]
        self._loop_enqueue_args = []
        self._pending_buffer = []
        return operations

    @property
    def pending_count(self) -> int:
        """How many sub-jobs are buffered for a deferred write."""
        return len(self.pending_items)

    @property
    def pending_items(self) -> Sequence[EnqueueArgs]:
        """The buffered sub-jobs, flattened in call order.

        A buffered managed batch contributes its members followed by its
        finalizer, matching the returned handle's order, and a buffered plain
        batch contributes its members in call order, so introspection sees
        every job the flush will write.
        """
        flattened: list[EnqueueArgs] = []
        for operation in self._pending_buffer:
            if isinstance(operation, _PendingBatch):
                flattened.extend(operation.members)
                if operation.finalizer_args is not None:
                    flattened.append(operation.finalizer_args)
            elif isinstance(operation, _PendingPlainBatch):
                flattened.extend(operation.members)
            elif isinstance(operation, _PendingEnqueue):
                flattened.append(operation.args)
            else:
                flattened.append(operation)
        return tuple(flattened)

    def _synthesize_row(self, args: EnqueueArgs) -> JobRow:
        """Build a synthetic JobRow from EnqueueArgs for the in-memory buffer path.

        Display-only guess in the Python domain: ``status``/``scheduled_at``
        are predicted from this process's clock so callers get a plausible
        row before the transaction commits, the stored row is decided
        server-side and may differ (this row is never written back).
        """
        now = self._clock.now()
        return JobRow(
            id=args.id,
            actor=args.actor,
            queue=args.queue,
            identity_key=args.identity_key,
            fairness_key=args.fairness_key,
            payload=args.payload,
            payload_schema_ver=args.payload_schema_ver,
            status=(
                "pending" if args.scheduled_at is None or args.scheduled_at <= now else "scheduled"
            ),
            priority=args.priority,
            attempt=0,
            max_attempts=args.max_attempts,
            retry_kind=args.retry_kind,
            schedule_to_close=args.schedule_to_close,
            start_to_close=args.start_to_close,
            heartbeat_timeout=args.heartbeat_timeout,
            created_at=now,
            scheduled_at=args.scheduled_at or now,
            started_at=None,
            finished_at=None,
            last_heartbeat_at=None,
            locked_by_worker=None,
            lock_expires_at=None,
            cancel_requested_at=None,
            cancel_phase=CancelPhase.NONE,
            error_class=None,
            error_message=None,
            error_traceback=None,
            progress_state={},
            progress_seq=0,
            result=None,
            result_size_bytes=None,
            result_expires_at=None,
            idempotency_key=args.idempotency_key,
            idempotency_scope=args.idempotency_scope,
            trace_id=args.trace_id,
            span_id=args.span_id,
            metadata=args.metadata,
            tags=args.tags,
            # The fan-out ledger rides the display guess too:
            # the synthetic row is what the caller sees before the
            # transaction commits, a parent_id it omits would make the
            # ledger lie on the transactional sub-enqueue path.
            parent_id=args.parent_id,
            queue_override=args.queue_override,
        )

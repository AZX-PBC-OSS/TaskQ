"""Pure helpers for turning caller-facing parameters into enqueue rows.

Extracted from :meth:`JobsClient.enqueue` and
:meth:`JobsClient.enqueue_batch` so that ``JobsClient`` and
``SubJobEnqueuer`` share the same validation and argument-assembly
logic. Everything here is pure: no I/O, no global state, no awaits.
Nothing reads a clock: "immediate" is expressed as
``scheduled_at=None`` and the backend's server stamps it and decides the
status, so there is no app-clock value to inject (single clock arbiter).
The one builder that needs a timestamp — the ``batches`` row a batch with
extras carries — takes ``created_at`` from its caller.
"""

import contextlib
import inspect
import warnings
from collections.abc import Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from types import FrameType
from typing import TYPE_CHECKING, Any
from uuid import UUID

import structlog
from opentelemetry import trace
from opentelemetry.trace import Span, SpanKind, StatusCode
from pydantic import BaseModel

from taskq._ids import new_job_id
from taskq._tags import merge_tags, validate_and_dedup_tags
from taskq._validation import validate_actor_payload
from taskq.actor import ActorRef
from taskq.backend._protocol import (
    BatchRow,
    EnqueueArgs,
    IdempotencyKey,
    IdentityKey,
    JobId,
    QueueName,
    _validate_queue_name,  # pyright: ignore[reportPrivateUsage]  # Why: the canonical queue-name validator; redefining it here would let the enqueue and actor chokepoints drift.
    validate_idempotency_pairing,
    validate_unique_for,
    validate_unique_states,
)
from taskq.constants import (
    MAX_IDEMPOTENCY_KEY_BYTES,
    ROOT_JOB_ID_METADATA_KEY,
    check_priority_domain,
)
from taskq.obs import otel_enabled, record_published_message, safe_start_span
from taskq.retry import time_budget_as_interval

if TYPE_CHECKING:
    from taskq.batch import EnqueueItem
    from taskq.batch_policy import BatchFailurePolicy
    from taskq.client._capacity import ActorCapacityCache

__all__ = [
    "BatchCapRef",
    "UniqueForNoIdentityWarner",
    "apply_actor_snapshot_overrides",
    "batch_cap_refs",
    "build_batch_args",
    "build_enqueue_args",
    "build_extras_batch_row",
    "build_finalizer_args",
    "current_trace_context",
    "enqueue_span",
    "validate_idempotency",
]

logger: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


def current_trace_context() -> tuple[str | None, str | None]:
    """Capture the active trace and span IDs once for a batch call."""
    if not otel_enabled():
        return None, None
    context = trace.get_current_span().get_span_context()
    if not context.is_valid:
        return None, None
    return format(context.trace_id, "032x"), format(context.span_id, "016x")


@dataclass(frozen=True, slots=True)
class BatchCapRef:
    """One batch item's effective actor-cap resolution key.

    ``queue`` is the item's effective placement queue (an explicit
    ``EnqueueItem.queue`` override, otherwise the actor declaration), so the
    unserved-queue verdict checks the queue the job will actually occupy
    rather than the actor's declared one.
    """

    name: str
    queue: str
    max_pending: int | None


def batch_cap_refs(items: Iterable["EnqueueItem[Any]"]) -> list[BatchCapRef]:
    """Build the per-item cap/queue resolution keys for a batch."""
    return [
        BatchCapRef(
            name=item.actor_ref.name,
            queue=item.queue if item.queue is not None else item.actor_ref.queue,
            max_pending=item.actor_ref.max_pending,
        )
        for item in items
    ]


class UniqueForNoIdentityWarner:
    """Warn-once tracker for ``unique_for`` enqueues that omit ``identity_key``.

    The adjudicated contract for the pairing hole: ``unique_for`` without
    ``identity_key`` is a documented no-op (the backend's single-flight
    gate requires both) that WARNs and enqueues a fresh job, never
    raises, a contract codified in docs/guides/actors.md and
    docs/guides/ops.md's footgun table and pinned by
    tests/test_actor_warnings.py. What the contract forbids is SILENCE: a
    caller asking for single-flight must be told the knob enforced
    nothing.

    One instance per enqueue surface (per JobsClient, per
    SubJobEnqueuer): the warning fires once per actor per surface, the
    shape the JobsClient actor-declared path has always had. The state
    is per-instance, never module-global: a process-wide set would
    couple test isolation to execution order and cross-client state.

    Why this module: both caller-facing single-enqueue seams
    (JobsClient.enqueue and SubJobEnqueuer.enqueue, the only surface
    that takes a per-call ``unique_for``) already import this, the
    argument-assembly choke point they share; the tracker is the warning
    half of that same boundary. When ``@actor`` gains an identity
    callable parameter, the actor-declared warning can move to
    ``_build_ref`` alongside the actor-config-* family, the log event
    name stays the same.
    """

    def __init__(self) -> None:
        self._warned_actors: set[str] = set()

    def maybe_warn(self, *, actor: str, queue: str, unique_for: timedelta) -> None:
        """Emit the warn-once event for this actor, or stay quiet when it
        already fired. ``unique_for`` must be non-None, the call site's
        condition guarantees it."""
        if actor in self._warned_actors:
            return
        self._warned_actors.add(actor)
        logger.warning(
            "actor_config_unique_for_ignored",
            kind="actor_config_unique_for_ignored",
            actor=actor,
            queue=queue,
            unique_for_seconds=unique_for.total_seconds(),
            reason="unique_for is set but identity_key was not provided at enqueue; "
            "unique_for is a no-op without an identity_key",
        )


def validate_idempotency(
    idempotency_key: str | None,
    idempotency_scope: str | None,
    max_bytes: int = MAX_IDEMPOTENCY_KEY_BYTES,
    *,
    where: str = "",
) -> None:
    """Validate an idempotency key/scope pair, raising ValueError on abuse.

    The single definition of the bound: ``build_enqueue_args`` calls this for
    every scalar and batch enqueue, rather than the callers carrying their own
    copy of the limit (they did, and it was a 256 in two files with no comment
    in either).

    *max_bytes* is measured on the UTF-8 encoding, not on ``len(str)``: the
    pair is covered by the composite unique index
    ``jobs_idempotency_scope_key_uniq``, and a btree v4 entry is bounded in
    *bytes* (:data:`~taskq.constants.BTREE_MAX_ITEM_BYTES`). Rejecting here
    keeps that failure a clean ValueError naming the setting instead of a
    raw ``index row size ... exceeds btree version 4 maximum`` from an
    INSERT.

    *where* is an optional " for item 3"-style suffix for batch callers.

    A non-empty ``idempotency_scope`` with ``idempotency_key=None`` is
    refused (via :func:`~taskq.backend._protocol.validate_idempotency_pairing`):
    the composite partial unique index only fires when a key is present, so
    that pair would silently disable idempotency while looking armed.
    """
    validate_idempotency_pairing(idempotency_key, idempotency_scope, where=where)
    if idempotency_key is not None:
        if idempotency_key == "":
            raise ValueError(f"idempotency_key{where} must not be empty")
        if idempotency_key.strip() == "":
            raise ValueError(f"idempotency_key{where} must not be whitespace-only")
        key_bytes = len(idempotency_key.encode())
        if key_bytes > max_bytes:
            raise ValueError(
                f"idempotency_key{where} must be at most {max_bytes} UTF-8 bytes "
                f"(TASKQ_IDEMPOTENCY_KEY_MAX_BYTES), got {key_bytes}"
            )
    if idempotency_scope is not None:
        scope_bytes = len(idempotency_scope.encode())
        if scope_bytes > max_bytes:
            raise ValueError(
                f"idempotency_scope{where} must be at most {max_bytes} UTF-8 bytes "
                f"(TASKQ_IDEMPOTENCY_KEY_MAX_BYTES), got {scope_bytes}"
            )


def _user_stacklevel() -> int:
    """stacklevel that blames the first frame outside the taskq package.

    Why not a static level: the user's call line sits at a different depth
    per public entry, 3 frames above ``build_enqueue_args`` via
    ``JobsClient.enqueue``, 4 via the ``TaskQ.enqueue`` facade, and a
    different depth again via ``SubJobEnqueuer``, and the shared helper
    cannot know which one fired.  Walking to the first frame whose module
    is not ``taskq``/``taskq.*`` attributes the user's call line on every
    path (blaming a third-party wrapper is also correct: it is the
    caller's code).  Degenerate fully-internal stacks fall back to 3, the
    nearest public-wrapper depth.
    """
    current = inspect.currentframe()
    # currentframe() lands in this helper; one f_back step reaches
    # build_enqueue_args's frame (stacklevel 1 blames it).
    frame: FrameType | None = current.f_back if current is not None else None
    level = 1  # stacklevel 1 blames build_enqueue_args itself
    while frame is not None:
        module: object = frame.f_globals.get("__name__", "")
        if isinstance(module, str) and module != "taskq" and not module.startswith("taskq."):
            return level
        level += 1
        frame = frame.f_back
    return 3


def resolve_priority(
    call_priority: int | None, effective_default: int | None, declared: int
) -> int:
    """Resolve one enqueue's priority: per-call, then effective default, then literal.

    The single expression of the precedence this client's producer enqueue
    paths share. An explicit per-call ``priority`` always wins (``0`` included);
    otherwise the actor's *effective* default applies (the stored
    ``default_priority`` under ``TASKQ_ACTOR_DEFAULTS=stored``, else the
    ``@actor(priority=...)`` declaration, which the capacity snapshot already
    folds together); a ``None`` effective default falls back to the declaration.
    """
    if call_priority is not None:
        return call_priority
    return declared if effective_default is None else effective_default


def build_enqueue_args[P: BaseModel, R: BaseModel | None](
    ref: ActorRef[P, R],
    payload: P,
    *,
    queue: QueueName | None = None,
    scheduled_at: datetime | None = None,
    priority: int | None = None,
    fairness_key: str | None = None,
    metadata: dict[str, object] | None = None,
    identity_key: IdentityKey | None = None,
    idempotency_key: IdempotencyKey | str | None = None,
    idempotency_scope: str | None = None,
    trace_id: str | None = None,
    span_id: str | None = None,
    schedule_to_close: datetime | None = None,
    start_to_close: timedelta | None = None,
    heartbeat_timeout: timedelta | None = None,
    max_pending: int | None = None,
    unique_for: timedelta | None = None,
    unique_states: tuple[str, ...] | None = None,
    tags: Sequence[str] | None = None,
    default_priority: int | None = None,
    default_tags: Sequence[str] | None = None,
    idempotency_max_bytes: int = MAX_IDEMPOTENCY_KEY_BYTES,
    stamp_batch_id: str | None = None,
    parent_id: JobId | None = None,
    stamp_root_job_id: JobId | None = None,
    item_index: int | None = None,
    queue_override: QueueName | None = None,
) -> EnqueueArgs:
    """Validate inputs and construct :class:`EnqueueArgs`.

    Pure function, no I/O, no global state and no clock (see the module
    docstring): ``scheduled_at`` passes through as ``None`` when the caller
    wants "immediate", and the backend's server stamps and decides it.

    When both ``scheduled_at`` and ``schedule_to_close`` are supplied,
    ``schedule_to_close`` must be strictly later than ``scheduled_at``
    (dispatch requires ``scheduled_at <= now < schedule_to_close``); the two
    are compared as instants via offset arithmetic, so same-``tzinfo`` DST
    gaps and folds order correctly. An inverted or equal window is refused
    with a ``ValueError`` naming both fields, before the deprecation warning
    and before any backend write. The refusal lives here only: direct
    ``EnqueueArgs`` construction stays permissive so backend and sweep tests
    can build expired deadlines.

    ``parent_id`` and ``stamp_root_job_id`` are the fan-out lineage stamps:
    the caller reads the ambient parent context once per call and passes
    both in, so the root stamp lands in the same strip-then-stamp boundary
    as the batch and cron stamps.

    Payload validation runs **first**, through
    :func:`~taskq._validation.validate_actor_payload` (the one sanitized
    boundary), and the validated model is what gets serialized. That keeps
    the scalar and batch surfaces on the same fail-at-the-door contract
    (``PayloadValidationError``, never pydantic's raw ``ValidationError``
    with its embedded ``input_value``) and removes the redundant
    pre-validation passes batch callers used to run around this builder.
    ``item_index`` threads a batch item's caller-global coordinate into the
    raised error; ``None`` keeps the scalar wording.

    ``unique_for`` and ``unique_states`` default to ``None`` so the
    caller can pass actor-declared values (``ref.unique_for``,
    ``ref.unique_states``) or per-call overrides. When ``None``,
    the actor-declared values from ``ref`` are used. The resolved values are
    validated here before any ``EnqueueArgs`` is built: ``unique_for`` must be
    a positive ``timedelta`` and ``unique_states`` a non-empty tuple of known
    job statuses, and an invalid value raises ``ValueError`` naming the field
    so no enqueue path can write a job with disarmed dedup terms. A valid
    window with no ``identity_key`` stays a warn-once no-op.

    ``default_priority`` and ``default_tags`` are the actor's *effective*
    defaults resolved from the capacity snapshot
    (:meth:`taskq.client._capacity.ActorCapacityCache.peek_actor_defaults`):
    the stored ``actor_config`` value when it is non-NULL under
    ``TASKQ_ACTOR_DEFAULTS=stored``, else the actor's own declaration. They
    compose with the per-call arguments by the one precedence rule this
    client's producer enqueue paths share: an explicit per-call ``priority``
    wins, then the default, then ``ref.priority``; tags are unioned
    (``default_tags`` or ``ref.tags`` first, then the per-call ``tags``),
    keeping first-occurrence order. Omitting both keeps the declaration
    semantics (``ref.priority`` / ``ref.tags``), which is what the batch arms
    build with before the snapshot is resolved.
    """
    validated_payload = validate_actor_payload(
        ref.payload_type, payload, actor=ref.name, item_index=item_index
    )

    validate_idempotency(
        idempotency_key,
        idempotency_scope,
        idempotency_max_bytes,
        where=f" for item {item_index}" if item_index is not None else "",
    )

    if start_to_close is not None and start_to_close <= timedelta(0):
        raise ValueError(f"start_to_close must be > 0, got {start_to_close!r}")

    # heartbeat_timeout is enforced by the leader's reclaim sweep (the
    # stale-holder classification in taskq.backend._sweeps's _SWEEP_1_SQL):
    # a running job whose holder has been silent past this timeout is
    # reclaimed even while its lock lease is still valid. The boundary
    # rule mirrors start_to_close's, a zero-or-negative timeout anchors
    # the staleness deadline in the past, so the first sweep tick after
    # dispatch would reclaim a healthy job's lease out from under its
    # holder. Sizing guidance lives in docs/guides/ops.md: keep it >= 2x
    # the fleet's TASKQ_HEARTBEAT_INTERVAL (the per-job analogue of the
    # lock_lease failed-beat-cascade invariant,.
    if heartbeat_timeout is not None and heartbeat_timeout <= timedelta(0):
        raise ValueError(f"heartbeat_timeout must be > 0, got {heartbeat_timeout!r}")

    if scheduled_at is not None and scheduled_at.tzinfo is None:
        raise ValueError(
            f"scheduled_at must be timezone-aware (e.g. datetime.now(UTC)); "
            f"got a naive datetime {scheduled_at.isoformat()!r}"
        )

    # result_ttl and schedule_to_close_interval feed server-side
    # clock-anchored computations; a negative value would silently anchor
    # the deadline/expiry in the past.  Mirrors start_to_close's boundary
    # check (and actor-config ops' non-negative result_ttl rule).
    if ref.result_ttl is not None and ref.result_ttl < timedelta(0):
        raise ValueError(f"result_ttl must be non-negative, got {ref.result_ttl!r}")
    budget_interval = time_budget_as_interval(ref.retry)
    if budget_interval is not None and budget_interval < timedelta(0):
        raise ValueError(
            f"schedule_to_close_interval (from retry.time_budget) must be "
            f"non-negative, got {budget_interval!r}"
        )

    payload_dict = validated_payload.model_dump(mode="json")
    metadata_dict: dict[str, object] = dict(metadata) if metadata is not None else {}
    # Security boundary: "batch_id" is a reserved key injected by the library
    # during batch enqueue. Strip any caller-supplied value to prevent a
    # single-job enqueue from self-asserting membership in a victim batch,
    # which would drive increment/abort hooks on that batch.
    metadata_dict.pop("batch_id", None)
    # Security boundary, same class: "cron_schedule_id" is the provenance
    # stamp the cron tick writes on its own fires and pre-scheduled twins ,
    # the dst twin-coverage walk counts a row bearing the planning
    # schedule's id as that schedule's delivery. A caller-supplied value
    # would let any on-demand enqueue self-assert membership in a victim
    # schedule's delivery set and silently skip its owed occurrences, so it
    # is stripped here exactly like batch_id. The tick mints the stamp
    # itself, on args it builds directly, it never crosses this boundary.
    metadata_dict.pop("cron_schedule_id", None)
    # Security boundary, same class: "root_job_id" is the library's
    # forgery-proof root-lineage stamp, and descendant progress publishing and
    # root-tree streaming both trust it as the tree's identity. A
    # caller-supplied value would let any enqueue plant its job in a victim's
    # tree, so it is stripped here exactly like batch_id and cron_schedule_id.
    metadata_dict.pop(ROOT_JOB_ID_METADATA_KEY, None)
    # Library-side batch stamping, inside the boundary: the strip above runs
    # first regardless, so a caller-supplied batch_id can never survive, and
    # the only value that lands here is the library's own. Accepting the stamp
    # as a parameter (instead of the caller re-constructing args via
    # ``replace`` afterwards) saves a full frozen-dataclass re-construction
    # plus a metadata dict merge per batch item.
    if stamp_batch_id is not None:
        metadata_dict["batch_id"] = stamp_batch_id
    # The root stamp follows the same rule, and is written as text because
    # that is what the value's jsonb round trip yields (the in-memory
    # backend's synthetic display rows then carry the same shape PG does).
    if stamp_root_job_id is not None:
        metadata_dict[ROOT_JOB_ID_METADATA_KEY] = str(stamp_root_job_id)
    if ref.singleton:
        metadata_dict["singleton"] = True

    resolved_interval: timedelta | None = None
    resolved_datetime: datetime | None = None

    if schedule_to_close is not None:
        if schedule_to_close.tzinfo is None:
            raise ValueError(
                f"schedule_to_close must be timezone-aware "
                f"(e.g. datetime.now(UTC) + timedelta(...)); "
                f"got a naive datetime {schedule_to_close.isoformat()!r}"
            )
        # Client-only ordering rule; EnqueueArgs stays permissive for backend
        # and sweep fixtures. Refuse before warning about the deprecated form.
        if scheduled_at is not None:
            # Compare instants via offset arithmetic rather than relying on
            # aware-datetime comparison: Python compares aware datetimes by
            # wall time whenever they share a tzinfo (ignoring fold), which
            # misorders same-zone windows across a DST gap or fold. This also
            # avoids converting to UTC, which can overflow at datetime bounds.
            scheduled_offset = scheduled_at.utcoffset()
            close_offset = schedule_to_close.utcoffset()
            if scheduled_offset is None or close_offset is None:
                raise ValueError(
                    "scheduled_at and schedule_to_close must resolve a UTC offset "
                    "when timezone-aware"
                )
            wall_delta = schedule_to_close.replace(tzinfo=None) - scheduled_at.replace(tzinfo=None)
            if wall_delta <= close_offset - scheduled_offset:
                raise ValueError(
                    f"schedule_to_close must be later than scheduled_at: dispatch "
                    f"requires scheduled_at <= now < schedule_to_close, but got "
                    f"schedule_to_close={schedule_to_close.isoformat()} <= "
                    f"scheduled_at={scheduled_at.isoformat()}; the job could never execute"
                )
        warnings.warn(
            "schedule_to_close (absolute datetime) is deprecated; declare "
            "retry.time_budget on the actor (interval form) instead, absolute "
            "datetimes cross clock domains (the app clock that produced them "
            "vs the database clock that evaluates them) and can misbehave "
            "under skew; see docs/architecture.md",
            DeprecationWarning,
            stacklevel=_user_stacklevel(),
        )
        resolved_datetime = schedule_to_close
        if budget_interval is not None:
            logger.info(
                "enqueue_schedule_to_close_override",
                actor=ref.name,
                time_budget=str(budget_interval),
                schedule_to_close_override=schedule_to_close.isoformat(),
            )
    elif budget_interval is not None:
        resolved_interval = budget_interval

    resolved_priority = resolve_priority(priority, default_priority, ref.priority)
    check_priority_domain(resolved_priority)

    resolved_unique_for = unique_for if unique_for is not None else ref.unique_for
    resolved_unique_states = unique_states if unique_states is not None else ref.unique_states
    if resolved_unique_for is not None:
        resolved_unique_for = validate_unique_for(resolved_unique_for, what="unique_for")
    validated_unique_states = validate_unique_states(resolved_unique_states, what="unique_states")
    resolved_max_pending = max_pending if max_pending is not None else ref.max_pending
    resolved_start_to_close = start_to_close if start_to_close is not None else ref.start_to_close
    resolved_queue = queue if queue is not None else ref.queue
    # The ``QueueName`` annotation above is inert at runtime (an
    # AfterValidator only fires inside pydantic model validation), so the
    # charset check must run here explicitly, for the per-call override
    # and the actor-declared default alike. Without it a typo'd queue name
    # strands jobs on a queue no worker's ``queue = any($1)`` ever matches.
    _validate_queue_name(resolved_queue)

    return EnqueueArgs(
        id=new_job_id(),
        actor=ref.name,
        queue=resolved_queue,
        queue_override=queue_override,
        payload=payload_dict,
        max_attempts=ref.retry.max_attempts,
        retry_kind=ref.retry.kind,
        retry_base=ref.retry.base,
        retry_cap=ref.retry.cap,
        retry_backoff=ref.retry.backoff,
        retry_jitter=ref.retry.jitter,
        scheduled_at=scheduled_at,
        priority=resolved_priority,
        max_pending=resolved_max_pending,
        schedule_to_close=resolved_datetime,
        schedule_to_close_interval=resolved_interval,
        start_to_close=resolved_start_to_close,
        heartbeat_timeout=heartbeat_timeout,
        identity_key=identity_key,
        fairness_key=fairness_key,
        idempotency_key=idempotency_key,  # type: ignore[arg-type]  # Why: IdempotencyKey is NewType(str); str values accepted at runtime but pyright cannot narrow str to the NewType
        idempotency_scope=idempotency_scope if idempotency_scope is not None else "",
        trace_id=trace_id,
        span_id=span_id,
        result_ttl=ref.result_ttl,
        unique_for=resolved_unique_for,
        unique_states=validated_unique_states,
        metadata=metadata_dict,
        tags=merge_tags(
            ref.tags if default_tags is None else default_tags,
            # ``what`` threads the batch item's coordinate into the refusal
            # the way the payload validator already does, so an invalid tag
            # names the item to fix instead of only the field.
            validate_and_dedup_tags(
                tags, what="tags" if item_index is None else f"item {item_index} tags"
            ),
        ),
        # the fan-out ledger stamp — the caller (the enqueue arm)
        # read the ambient parent context and passed it here, the
        # builder stays pure (no contextvar read inside).
        parent_id=parent_id,
    )


def build_batch_args(
    items: Sequence["EnqueueItem[Any]"],
    batch_id: UUID,
    *,
    parent_id: "JobId | None" = None,
    stamp_root_job_id: "JobId | None" = None,
    trace_id: str | None = None,
    span_id: str | None = None,
    idempotency_max_bytes: int = MAX_IDEMPOTENCY_KEY_BYTES,
    item_index_base: int | None = 0,
    allow_queue_override: bool = False,
) -> list[EnqueueArgs]:
    """Build EnqueueArgs for every item in a batch, merging ``batch_id`` into metadata.

    Shared by :class:`~taskq.client.JobsClient` and
    :class:`~taskq.client.SubJobEnqueuer` to avoid duplicating the
    metadata-merge + ``build_enqueue_args`` loop. Each item's payload is
    validated exactly once, by ``build_enqueue_args``.

    Builds with each actor's *declaration* (``ref.priority``, ``ref.tags``
    unioned with the item's tags), so every item is validated before any
    backend read. The caller stamps the resolved cap and any stored actor
    defaults afterwards with :func:`apply_actor_snapshot_overrides`.

    ``idempotency_max_bytes`` forwards the configured key bound
    (``TASKQ_IDEMPOTENCY_KEY_MAX_BYTES``) into every item's validation, so
    the batch arms enforce the same limit the scalar arm does.

    ``item_index_base`` is the caller-global coordinate of ``items[0]``
    (``0`` for materialized batches, the committed prefix for streaming
    chunks), so a payload failure names the failing item's position in
    the caller's batch or stream. Pass ``None`` only when no item
    coordinate applies.

    ``parent_id`` is the fan-out ledger stamp and ``stamp_root_job_id`` the
    root-lineage stamp: the caller read the ambient parent context once per
    call and passed both here, every item carries them. Pure like the rest
    of the module — no contextvar read inside.

    ``trace_id`` and ``span_id`` are the call-level defaults captured by the
    caller. An item-level value overrides only its matching default.

    ``allow_queue_override`` gates forwarding ``EnqueueItem.queue`` into
    ``EnqueueArgs.queue_override``: only producer-facing clients may pass
    ``True``; sub-job fan-out keeps the shared builder unpinned and refuses a
    queued item rather than silently ignoring or pinning it.
    """
    args_list: list[EnqueueArgs] = []
    batch_id_str = str(batch_id)
    for i, item in enumerate(items):
        item_index = item_index_base + i if item_index_base is not None else None
        if item.queue is not None and not allow_queue_override:
            where = f" for item {item_index}" if item_index is not None else ""
            raise ValueError(
                f"EnqueueItem.queue is not supported{where}: this enqueue path keeps "
                "jobs routed by the actor's queue"
            )
        args = build_enqueue_args(
            item.actor_ref,
            item.payload,
            queue=item.queue,
            queue_override=item.queue,
            scheduled_at=item.scheduled_at,
            priority=item.priority,
            fairness_key=item.fairness_key,
            identity_key=item.identity_key,
            idempotency_key=item.idempotency_key,
            idempotency_scope=item.idempotency_scope,
            metadata=item.metadata,
            start_to_close=item.start_to_close,
            trace_id=item.trace_id if item.trace_id is not None else trace_id,
            span_id=item.span_id if item.span_id is not None else span_id,
            tags=item.tags,
            idempotency_max_bytes=idempotency_max_bytes,
            item_index=item_index,
            # The strip-then-stamp boundary runs inside
            # build_enqueue_args: any batch_id on item.metadata is stripped
            # before the library's own batch_id is stamped.
            stamp_batch_id=batch_id_str,
            parent_id=parent_id,
            stamp_root_job_id=stamp_root_job_id,
        )
        args_list.append(args)
    return args_list


def apply_actor_snapshot_overrides(
    args_list: Sequence[EnqueueArgs],
    items: Sequence["EnqueueItem[Any]"],
    *,
    capacity: "ActorCapacityCache",
    max_pending_by_actor: Mapping[str, int | None],
) -> list[EnqueueArgs]:
    """Stamp the resolved ``actor_config`` snapshot onto already-built args.

    The batch arms build every item's args *before* resolving capacity, so
    invalid payloads, tags, and keys refuse before any backend read. Once
    the snapshot is warm, this applies the per-actor *effective* cap and,
    under ``TASKQ_ACTOR_DEFAULTS=stored``, the stored ``default_priority``
    and ``actor_tags`` in one pass.

    *items* must be the items *args_list* was built from, zipped by
    position: an item's ``priority`` is the only record of whether the
    caller passed one explicitly (an explicit ``0`` must not be overwritten
    by a stored default), and its ``tags`` are the per-call tags already
    validated by the build (so a stored non-NULL ``actor_tags`` replacement
    cleanly drops the stale declaration tags that the build stamped in).

    Under ``literal`` mode the build is already final, so only the cap pass
    runs. Per-item ``replace`` allocations are skipped when nothing changes.
    """
    stored_defaults = capacity.actor_defaults == "stored"
    resolved: list[EnqueueArgs] = []
    for args, item in zip(args_list, items, strict=True):
        ref = item.actor_ref
        effective_max_pending = max_pending_by_actor.get(ref.name)
        max_pending = args.max_pending
        if effective_max_pending is not None:
            max_pending = effective_max_pending
        priority = args.priority
        tags = args.tags
        if stored_defaults:
            default_priority, default_tags = capacity.peek_actor_defaults(
                ref.name, literal_priority=ref.priority, literal_tags=ref.tags
            )
            priority = resolve_priority(item.priority, default_priority, ref.priority)
            tags = merge_tags(default_tags, item.tags)
        if max_pending != args.max_pending or priority != args.priority or tags != args.tags:
            args = replace(args, max_pending=max_pending, priority=priority, tags=tags)
        resolved.append(args)
    return resolved


def build_finalizer_args(
    finalizer: "EnqueueItem[Any]",
    *,
    max_pending: int | None = None,
    parent_id: "JobId | None" = None,
    stamp_root_job_id: "JobId | None" = None,
    trace_id: str | None = None,
    span_id: str | None = None,
    idempotency_max_bytes: int = MAX_IDEMPOTENCY_KEY_BYTES,
    item_index: int | None = None,
    allow_queue_override: bool = False,
) -> EnqueueArgs:
    """Build the args for the finalizer job of a batch that has extras.

    Shared by every batch arm that accepts a ``finalizer``
    (:class:`~taskq.client.JobsClient`'s materialized and streaming
    forms, and :class:`~taskq.client.SubJobEnqueuer`) so the one rule
    they must agree on lives in a single place: the finalizer is
    deliberately left **unstamped** with ``batch_id``. Stamped, the
    finalizer would count as a member of its own batch, ``wait_for_batch``
    would include it in the completion counts, and an in-actor
    ``wait_for_batch`` would wait on the job that waits for it.

    The finalizer's payload crosses the same fail-at-the-door boundary as
    the items': :func:`~taskq._validation.validate_actor_payload` runs
    inside the shared ``build_enqueue_args``, so an invalid finalizer
    raises the sanitized
    :class:`~taskq.exceptions.PayloadValidationError` on every arm —
    pydantic's raw ``ValidationError`` embeds the payload value in its
    message. Pass ``item_index=len(items)`` on sized batches so the
    finalizer's coordinate matches the backend's ``[*members, finalizer]``
    layout; streaming batches leave it ``None`` until the stream length is
    known. ``max_pending`` optionally supplies the resolved effective cap
    for the finalizer's actor when already known before building.
    ``parent_id`` and ``stamp_root_job_id`` ride every member *and* the
    finalizer: the finalizer is no batch member, but it is still the
    parent's child in the fan-out tree.

    ``trace_id`` and ``span_id`` are call-level defaults, overridden by
    the finalizer's explicit values when supplied.

    ``allow_queue_override`` has the same gate as :func:`build_batch_args`:
    producer-facing clients forward the finalizer's ``queue`` override, while
    sub-job fan-out refuses one instead of silently pinning or dropping it.
    """
    if finalizer.queue is not None and not allow_queue_override:
        raise ValueError(
            "EnqueueItem.queue is not supported for a batch finalizer: this enqueue "
            "path keeps jobs routed by the actor's queue"
        )
    return build_enqueue_args(
        finalizer.actor_ref,
        finalizer.payload,
        queue=finalizer.queue,
        queue_override=finalizer.queue,
        scheduled_at=finalizer.scheduled_at,
        priority=finalizer.priority,
        fairness_key=finalizer.fairness_key,
        identity_key=finalizer.identity_key,
        idempotency_key=finalizer.idempotency_key,
        idempotency_scope=finalizer.idempotency_scope,
        metadata=dict(finalizer.metadata),
        start_to_close=finalizer.start_to_close,
        trace_id=finalizer.trace_id if finalizer.trace_id is not None else trace_id,
        span_id=finalizer.span_id if finalizer.span_id is not None else span_id,
        max_pending=max_pending,
        tags=finalizer.tags,
        idempotency_max_bytes=idempotency_max_bytes,
        parent_id=parent_id,
        stamp_root_job_id=stamp_root_job_id,
        item_index=item_index,
    )


def build_extras_batch_row(
    *,
    batch_id: UUID,
    queue: str,
    expected_size: int,
    failure_policy: "BatchFailurePolicy | None",
    finalizer_args: EnqueueArgs | None,
    created_at: datetime,
) -> BatchRow:
    """Build the ``batches`` row for a batch that carries extras.

    A batch with a ``finalizer`` needs the row even when no
    ``failure_policy`` is set: the row is what makes the batch
    discoverable through ``list_batches`` and is where
    ``finalizer_job_id`` records the finalizer, which
    ``wait_for_batch`` excludes from the member counts. Shared by every
    arm that writes such a row (:class:`~taskq.client.JobsClient`'s
    materialized and streaming forms and
    :class:`~taskq.client.SubJobEnqueuer`) so they cannot drift on the
    fields ``wait_for_batch`` depends on.

    ``expected_size`` is the member count the caller already knows; the
    streaming arm passes the ``0`` sentinel because the backend computes
    the real size as it drains the iterable.
    """
    return BatchRow(
        id=batch_id,
        queue=queue,
        status="active",
        expected_size=expected_size,
        consecutive_failures=0,
        failure_threshold=(
            failure_policy.failure_threshold if failure_policy is not None else None
        ),
        finalizer_job_id=finalizer_args.id if finalizer_args is not None else None,
        originating_actor=None,
        created_at=created_at,
        completed_at=None,
        metadata={},
    )


@contextlib.contextmanager
def enqueue_span(
    actor_name: str,
    queue_name: str,
    *,
    identity_key: str = "",
) -> Generator[tuple[Span, str | None, str | None], None, None]:
    if not otel_enabled():
        # Why this arm exists: the f-string span name and the five-entry
        # attribute dict below are per-enqueue allocations whose only reader
        # is the tracer. With telemetry off, safe_start_span would discard
        # them unread (its own _otel_enabled gate is the one this mirrors),
        # so build nothing and hand back the same non-recording span it
        # would. Everything the disabled path below did is preserved by
        # cheaper equivalents: a non-recording span's set_status is a
        # no-op, the invalid span context yields None ids exactly as the
        # is_valid branch does, and record_published_message re-checks the
        # flag itself, so skipping it here drops no metric.
        yield trace.NonRecordingSpan(trace.INVALID_SPAN_CONTEXT), None, None
        return
    with safe_start_span(
        f"enqueue {actor_name}",
        kind=SpanKind.PRODUCER,
        attributes={
            "messaging.system": "taskq",
            "messaging.destination.name": queue_name,
            "messaging.operation.type": "publish",
            "taskq.actor": actor_name,
            "taskq.identity_key": identity_key,
        },
    ) as span:
        ctx = span.get_span_context()
        if ctx.is_valid:
            extracted_trace_id: str | None = format(ctx.trace_id, "032x")
            extracted_span_id: str | None = format(ctx.span_id, "016x")
        else:
            extracted_trace_id = None
            extracted_span_id = None
        try:
            yield span, extracted_trace_id, extracted_span_id
            span.set_status(StatusCode.OK)
        except Exception:
            span.set_status(StatusCode.ERROR)
            raise
    record_published_message(actor_name, queue_name)

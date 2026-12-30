"""Enqueue operations for InMemoryBackend.

``enqueue``, ``enqueue_with_conn``, ``enqueue_batch``, and
``enqueue_batch_fast`` live here as module-level functions taking
``self: InMemoryBackend`` as the first parameter.
"""

from contextlib import suppress
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import UUID

import structlog

from taskq._json import dumps_jsonb_str, loads
from taskq.backend._protocol import (
    CancelPhase,
    EnqueueArgs,
    JobId,
    JobRow,
    batch_cap_groups,
    batch_cap_refusal_kernel,
    duplicate_pair_actor_mismatch,
    first_duplicate_idempotency_pair,
    first_singleton_collision_actor,
)
from taskq.backend._records import item_jsonb_param, item_tags_jsonb_param
from taskq.backend._sql_fragments import effective_routing_queue
from taskq.exceptions import (
    BatchMaxPendingExceededError,
    MaxPendingExceededError,
    QueueRetiringError,
    SingletonCollisionError,
)
from taskq.obs import record_backpressure_error
from taskq.testing._reads import _read_copy

if TYPE_CHECKING:
    from taskq.testing.in_memory import InMemoryBackend

__all__ = [
    "_InsertedRow",
    "_enqueue",
    "_enqueue_batch",
    "_enqueue_batch_fast",
    "_enqueue_with_conn",
    "_scan_singleton_preflight",
]

logger = structlog.get_logger("taskq.testing.in_memory")

type _InsertedRow = tuple[JobId, tuple[str, str] | None]
"""One compensating-rollback record: the job id this call inserted and its
``(idempotency_scope, idempotency_key)`` pair when it carried one, exactly as
the insert discriminator documented on :func:`_enqueue_with_conn` produces."""


def _refuse_terminal_batch_members(self: "InMemoryBackend", args_list: list[EnqueueArgs]) -> None:
    """Refuse a member write whose batch row is terminal.

    Mirror of the PG membership lock's status check
    (``_lock_batch_membership`` in ``taskq.backend._enqueue``): a member
    INSERT against a batches row whose status is ``'complete'`` or
    ``'aborted'`` raises :class:`~taskq.exceptions.BatchIdExistsError`,
    the same typed refusal the create_batch arms give a batch_id
    collision. Without it a chunked arm (an explicit ``batch_id`` is
    forwarded verbatim) silently commits pending members under a
    terminal row, where every counter write guards ``status = 'active'``
    so the batch's failure policy is dead and the sweep (active rows
    only) can never reconcile. An ACTIVE row keeps appending
    (resumption), only a terminal one refuses. Rows that do not exist
    (a streaming atomic batch inserts its members before create_batch,
    the bulk-import paths never create one) refuse nothing.
    """
    from taskq.exceptions import BatchIdExistsError

    seen: dict[str, UUID] = {}
    for args in args_list:
        raw = args.metadata.get("batch_id")
        if raw is None:
            continue
        # A reserved-key value that does not parse as a UUID cannot name a
        # batches row (the store's keys are UUID), so there is no row to
        # read and no terminal refusal can apply: it rides as opaque
        # metadata, the shape the batch_id read filter accepts as a plain
        # containment key. Any spelling that does parse (braces, urn:)
        # reads the parsed row, so the guard stays airtight for every id
        # that can name one.
        with suppress(ValueError):
            seen[str(raw)] = UUID(str(raw))
    for batch_id in seen.values():
        row = self._batches.get(batch_id)
        if row is not None and row.status != "active":
            raise BatchIdExistsError(batch_id, reason="terminal")


def _scan_singleton_preflight(self: "InMemoryBackend", args: EnqueueArgs) -> JobRow | None:
    """The Layer 1 singleton preflight: the live blocking row, or None.

    The predicate scan mirrors the PG ``singleton_preflight`` query and the
    ``jobs_singleton_uniq`` index predicate exactly (``actor`` over live
    statuses with ``metadata @> '{"singleton": true}'``). It lives on the
    backend as a METHOD so a test can neutralize Layer 1 per instance the
    way the PG integration test rewrites ``_sql.singleton_preflight`` --
    the Layer 2 check below deliberately does not route through this seam
    (a DB constraint is not patchable from the client), so neutralizing
    the preflight leaves the insert-time enforcement armed.
    """
    for row in self._jobs.values():
        if (
            row.actor == args.actor
            and row.status in ("pending", "scheduled", "running")
            and row.metadata.get("singleton") is True
        ):
            return row
    return None


def _refuse_retiring_placement(self: "InMemoryBackend", args_list: list[EnqueueArgs]) -> None:
    """Refuse any placement targeting a retiring queue, before storing.

    Mirrors the PostgreSQL placement fence eagerly: one batch is one
    statement there, so a single retiring target aborts the whole write with
    nothing stored, and this preflight runs before the first row mutates the
    in-memory store.
    """
    for args in args_list:
        target = effective_routing_queue(args.queue, args.queue_override)
        if target in self._retiring_queues:
            raise QueueRetiringError(target)


async def _enqueue(self: "InMemoryBackend", args: EnqueueArgs) -> JobRow:
    # Why a function-level import: the shared dedup-log helper lives with
    # the PG enqueue path (taskq.backend._enqueue), whose module scope
    # imports the asyncpg driver; the testing package's import surface
    # stays driver-free at import time (the taskq._advisory convention),
    # and this call path only ever runs where the driver is installed.
    from taskq.backend._enqueue import (
        _log_enqueue_dedup,
        _refuse_cross_actor_idempotency_hit,
    )

    # The single arm's terminal-batch guard, guard parity with the PG
    # single path's membership lock (which covers this write site for the
    # sub-job enqueuer's fallback arm and the buffer flush, whose
    # client-level get_batch preflights are check-then-act with awaits
    # between the check and each write). There is no await between this
    # read and the store below, so on the twin the check-then-write is
    # atomic per event-loop step, the mirror of PG's lock-held-to-commit.
    # A missing batch row (the bulk-import shape) refuses nothing, an
    # active row appends (resumption), and a terminal row raises before
    # dedup or any later preflight can return, exactly as PG's lock does.
    raw_batch_id = args.metadata.get("batch_id")
    if raw_batch_id is not None:
        try:
            batch_id = UUID(str(raw_batch_id))
        except ValueError:
            # A reserved-key value that does not parse as a UUID cannot
            # name a batches row (the store's keys are UUID), so there is
            # no row to read and no terminal refusal can apply: it rides
            # as opaque metadata, the shape the batch_id read filter
            # accepts as a plain containment key. Any spelling that does
            # parse (braces, urn:) reads the parsed row, so the guard
            # stays airtight for every id that can name one.
            batch_id = None
        if batch_id is not None:
            batch_row = self._batches.get(batch_id)
            if batch_row is not None and batch_row.status != "active":
                from taskq.exceptions import BatchIdExistsError

                raise BatchIdExistsError(batch_id, reason="terminal")

    if args.unique_for is not None and args.identity_key is not None:
        now = self._clock.now()
        cutoff = now - args.unique_for
        candidates = [
            row
            for row in self._jobs.values()
            if row.actor == args.actor
            and row.identity_key == args.identity_key
            and row.status in args.unique_states
            and row.created_at > cutoff
        ]
        if candidates:
            existing_row = max(candidates, key=lambda r: r.created_at)
            # Same shared helper as the idempotency seam below and as the
            # PG path: one field set, one terminal-target escalation, and
            # per-site truth in dedup_reason alone. A dead target must be
            # as loud here as it is on the sibling arm.
            _log_enqueue_dedup(existing_row, dedup_reason="unique_for")
            return _read_copy(existing_row)

    if args.metadata.get("singleton") is True:
        from datetime import timedelta

        blocking_row = self._singleton_preflight_row(args)
        if blocking_row is not None:
            now = self._clock.now()
            retry_after: timedelta | None = None
            if blocking_row.schedule_to_close is not None and blocking_row.schedule_to_close > now:
                retry_after = blocking_row.schedule_to_close - now
            logger.info(
                "singleton-collision",
                actor=args.actor,
                blocking_job_id=str(blocking_row.id),
                detection_path="preflight_check",
            )
            raise SingletonCollisionError(
                actor=args.actor,
                blocking_job_id=blocking_row.id,
                retry_after=retry_after,
            )

    if args.max_pending is not None:
        current_count = sum(
            1
            for row in self._jobs.values()
            if row.actor == args.actor and row.status in ("pending", "scheduled")
        )
        if current_count >= args.max_pending:
            logger.warning(
                "max-pending-exceeded",
                actor=args.actor,
                current_count=current_count,
                max_pending=args.max_pending,
            )
            raise MaxPendingExceededError(
                actor=args.actor,
                current_count=current_count,
                max_pending=args.max_pending,
            )

    # A unique_for hit above returned without an INSERT on PostgreSQL too.
    # Singleton and cap preflights likewise run before PostgreSQL's INSERT
    # trigger, so the mirror fences only once those refusals have had their say.
    _refuse_retiring_placement(self, [args])

    # PG binds payload/metadata through jsonb_param → dumps_jsonb_str at
    # INSERT time, after the preflights above, before any idempotency
    # conflict resolution, and rejects a NUL there. Mirror that exact
    # guard (same function, so the same error) here: without it a payload
    # InMemory accepted raised ValueError on the first real PG enqueue, so
    # an app validated against InMemory broke in production.  The guard
    # lives in this mirror, not in EnqueueArgs._check_no_nul_text, because
    # a struct-level check would double-scan the PG hot path, which
    # already guards at bind time.  The guard's serialization is also
    # what PG stores: the jsonb column holds the orjson text and reads it
    # back through loads, so the stored values are its round-trip ,
    # values whose encoding differs from the Python object (NaN/Infinity
    # → null, UUID → string, tuple → array) read back exactly as PG
    # reads them.
    stored_payload = loads(dumps_jsonb_str(args.payload))
    stored_metadata = loads(dumps_jsonb_str(args.metadata))

    if args.idempotency_key is not None:
        # NOTE: InMemoryBackend always simulates the fully-migrated
        # (post-01.00.03_01_post_idempotency_scope_drop_old_index) state --
        # true (idempotency_scope, idempotency_key) isolation, always. It
        # does not model the rolling-deploy overlap window where Postgres
        # still has the old global idempotency_key-only index alongside
        # the new composite one (see ScopedIdempotencyMigrationPendingError
        # and _enqueue.py's matching handling). Tests that need to exercise
        # that transitional window must do so against real Postgres
        # (tests/test_idempotency_scope_migrations.py); InMemoryBackend
        # cannot reproduce the cross-scope collision that window raises.
        existing_id = self._idempotency_index.get((args.idempotency_scope, args.idempotency_key))
        if existing_id is not None:
            existing_row = self._jobs.get(existing_id)
            if existing_row is not None:
                _refuse_cross_actor_idempotency_hit(
                    args, existing_actor=existing_row.actor, existing_job_id=existing_row.id
                )
                _log_enqueue_dedup(existing_row, dedup_reason="idempotency_key")
                return _read_copy(existing_row)

    now = self._clock.now()
    # None means immediate: stamp from this backend's own (single-domain)
    # clock, the InMemory mirror of the server's COALESCE stamp.
    stamped_scheduled_at = args.scheduled_at if args.scheduled_at is not None else now
    status: object = "pending" if stamped_scheduled_at <= now else "scheduled"

    resolved_schedule_to_close = (
        now + args.schedule_to_close_interval
        if args.schedule_to_close_interval is not None
        else args.schedule_to_close
    )

    result_expires_at = now + args.result_ttl if args.result_ttl is not None else None

    row = JobRow(
        id=args.id,
        actor=args.actor,
        queue=args.queue,
        identity_key=args.identity_key,
        fairness_key=args.fairness_key,
        payload=stored_payload,
        payload_schema_ver=args.payload_schema_ver,
        status=status,  # type: ignore[arg-type]  # Why: ternary "pending" if ... else "scheduled" is not narrowed to JobStatus by pyright
        priority=args.priority,
        attempt=0,
        max_attempts=args.max_attempts,
        retry_kind=args.retry_kind,
        schedule_to_close=resolved_schedule_to_close,
        start_to_close=args.start_to_close,
        heartbeat_timeout=args.heartbeat_timeout,
        created_at=now,
        scheduled_at=stamped_scheduled_at,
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
        result_expires_at=result_expires_at,
        idempotency_key=args.idempotency_key,
        idempotency_scope=args.idempotency_scope,
        trace_id=args.trace_id,
        span_id=args.span_id,
        metadata=stored_metadata,
        tags=args.tags,
        retry_base=args.retry_base,
        retry_cap=args.retry_cap,
        retry_backoff=args.retry_backoff,
        retry_jitter=args.retry_jitter,
        # the fan-out ledger stamp, the in-memory mirror of the
        # parent_id column (a plain column on both; the twin counts
        # pending children by it exactly like PG's partial-index walk).
        parent_id=args.parent_id,
        queue_override=args.queue_override,
    )

    # Layer 2, the jobs_singleton_uniq twin: the INSERT-time re-check of
    # the same predicate the preflight scanned. PG's partial unique index
    # fires when the preflight missed a live singleton row (the race
    # window between the preflight SELECT and the INSERT, or a preflight
    # absent on a path) - the statement raises UniqueViolationError on
    # jobs_singleton_uniq, caught and converted to a typed refusal with
    # blocking_job_id=None and retry_after=None (backend/_enqueue.py's
    # unique_violation_catch arm; the savepoint keeps the caller's
    # transaction alive). This mirror is the twin of that conversion: an
    # insert-time scan that does not pass through the patchable preflight
    # method, so bypassing Layer 1 cannot bypass Layer 2. Without it the
    # twin admits every insert the preflight failed to see, a divergence
    # a PG deployment refuses at the constraint. The Layer 2 outcome
    # shape matches PG's conversion exactly (no blocking id, no retry
    # hint): the constraint names the violation, never the blocker.
    if args.metadata.get("singleton") is True:
        for live_row in self._jobs.values():
            if (
                live_row.actor == args.actor
                and live_row.status in ("pending", "scheduled", "running")
                and live_row.metadata.get("singleton") is True
            ):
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
                )

    if args.id in self._jobs:
        # Why a function-level import: the driver-free import-surface
        # convention (see the _log_enqueue_dedup import above); this path
        # only ever runs where the driver is installed.
        from asyncpg.exceptions import UniqueViolationError

        # PG's enqueue INSERT has no ON CONFLICT arbiter for the primary
        # key (only the singleton and legacy-idempotency constraints are
        # typed conversions, backend/_enqueue.py), so an INSERT carrying
        # an existing job id propagates the raw UniqueViolationError from
        # jobs_pkey. The twin refuses identically, never silently
        # overwriting a live row, which certified code that would corrupt
        # on PG.
        raise UniqueViolationError(
            f'duplicate key value violates unique constraint "jobs_pkey" '
            f"(job id {args.id} already stored)"
        )

    self._jobs[args.id] = row

    if args.idempotency_key is not None:
        self._idempotency_index[(args.idempotency_scope, args.idempotency_key)] = args.id

    # Queue-scoped wake, mirroring PostgreSQL's insert trigger and COPY
    # fixup: only newly pending rows wake subscribers (future-dated rows
    # stay silent until scheduled_to_pending promotes them), and a
    # subscriber registered with a queue set wakes only for queues it serves
    # (None = wake on everything). The durable override wins over the
    # placement label; an assignment-routed row follows its actor's current
    # assignment, exactly as dispatch does.
    if row.status == "pending":
        actor_config = self._actor_configs_meta.get(row.actor)
        wake_queue = effective_routing_queue(
            row.queue,
            row.queue_override,
            assignment_routed=row.assignment_routed,
            actor_queue=actor_config.queue if actor_config is not None else None,
        )
        for event, queues in self._wake_queues.items():
            if queues is None or wake_queue in queues:
                notify_queue = getattr(event, "notify_queue", None)
                if callable(notify_queue):
                    notify_queue(wake_queue)
                else:
                    event.set()

    logger.debug(
        "state-change",
        kind="state_change",
        from_state=None,
        to_state=status,
        job_id=str(args.id),
        actor=args.actor,
    )

    return _read_copy(row)


async def _enqueue_with_conn(
    self: "InMemoryBackend",
    conn: object,
    args: EnqueueArgs,
) -> JobRow:
    """The per-item enqueue seam both batch arms drive (``_enqueue_batch``
    per admitted item, ``_enqueue_batch_atomic`` per chunk item), the
    contract their compensating rollbacks lean on:

    An item stored a row **iff** its id was absent from ``_jobs`` before
    the call and present after it. An insert is the only success that
    stores ``args.id``; a dedup hit stores NOTHING and returns the holder
    row (whose id may differ from ``args.id``); ids are never rewritten
    and a returned holder id is never aliased onto another row. A rollback
    that pops exactly the (id, pair) entries recorded under this contract
    therefore withdraws exactly the rows its call inserted - a holder
    row a dedup hit returned is never popped, an in-batch holder row
    always is.
    """
    return await _enqueue(self, args)


async def _enqueue_batch(
    self: "InMemoryBackend",
    args_list: list[EnqueueArgs],
    *,
    connection: object = None,
    enforce_max_pending: bool = True,
    refuse_whole_batch_on_cap: bool = False,
    index_base: int = 0,
    rollback_journal: list[_InsertedRow] | None = None,
) -> list[JobRow]:
    """The bulk tier's mirror, atomic for every whole-call refusal.

    Postgres' ``enqueue_batch`` is one ``unnest`` INSERT in one
    transaction, so its observable failure contract is all-or-nothing,
    and this mirror refuses every whole-call defect before its first
    insert: the jsonb NUL guard, the job-id collision
    (``_check_batch_job_ids``), the singleton collision
    (``_check_batch_singletons``), and the cross-actor idempotency
    mismatch (``_check_batch_idempotency_actors``, stored holders and
    in-batch ones alike) each abort the call with nothing stored, where
    PG's statement abort or transaction rollback admits nothing either.
    A defect the preflight cannot see - a concurrent task storing a
    conflicting pair, singleton, or job id between the preflight and an
    item's insert - re-raises the same typed refusal from the insert
    loop, and the compensating rollback (``_rollback_inserted_rows``)
    withdraws the prefix, so the refusal stays whole-call either way.

    The idempotency contract pinned here, matching PG's observable
    behavior item for item (the canonical statement; the tier helpers
    below reference it):

    - Uniqueness is the ``(idempotency_scope, idempotency_key)`` pair,
      schema-wide. A pair already stored, or held by an EARLIER item of
      the same call, is a dedup hit for the later item.
    - A same-actor dedup hit returns the holder row in the item's
      position: one row per item, order preserved, repeats alias the
      holder's id (PG's ``ON CONFLICT DO NOTHING`` plus post-abort
      fetch). The holder for an in-batch pair is the first earlier item
      holding it, never the stored row's id when the pair was new.
    - A cross-actor dedup hit raises
      :class:`~taskq.exceptions.IdempotencyKeyActorMismatchError` naming
      incoming and holder actors, and the refusal is ATOMIC: no item
      from the call is stored, including the clean items before the
      offending one. ``existing_job_id`` names the holder row's id (for
      an in-batch holder, the earlier item's id, which PG's post-abort
      fetch also reports even though its row is withdrawn with the
      refusal).
    - Attribution order is call order: the first item in *args_list*
      whose holder is another actor's job is the mismatch raised.

    Cap admission partitions per actor (see ``_batch_cap_refusals``):
    over-cap actors' items are refused as a group, the rest are stored,
    and :class:`~taskq.exceptions.BatchMaxPendingExceededError` raises
    after the admitted rows are stored.

    ``refuse_whole_batch_on_cap`` swaps that partition for the atomic
    arm's all-or-nothing contract: the first over-cap actor's plain
    :class:`~taskq.exceptions.MaxPendingExceededError` raises before any
    INSERT, matching the PG bulk tier's flag of the same name.

    ``index_base`` is the position of ``args_list[0]`` in the caller's
    coordinate space (the PG bulk tier's parameter of the same name), so
    the atomic arm's chunk preflights annotate stream-global indices.

    ``rollback_journal`` is the atomic arm's call-wide record: when
    given, the rows this call inserted are appended to it and the caller
    owns the compensating rollback (it must withdraw the whole journal,
    this call's rows included), because only the caller knows the rows
    its earlier chunks inserted. ``None`` keeps the per-call rollback.
    """
    if not args_list:
        raise ValueError("args_list must not be empty")
    # PG-tier parity for jsonb serialization failures: the PG build loop
    # serializes every item before any SQL runs, so a NUL-bearing item
    # rejects the whole batch with a per-item-annotated
    # PayloadValidationError and nothing written. Without this preflight
    # the per-item loop below admitted items 0..k-1 before item k raised
    # a bare, unattributed ValueError -- diverging from PG on both
    # attribution and admission. Runs before the cap preflight to match
    # the PG statement order (build loop precedes the cap count).
    _check_batch_jsonb(args_list, index_base=index_base)
    # Membership check before the cap preflight, the PG chunk wrapper's
    # statement order (the membership lock runs first).
    _refuse_terminal_batch_members(self, args_list)
    refusals: list[MaxPendingExceededError] = []
    refused_indices: dict[str, list[int]] = {}
    admitted_args = args_list
    if enforce_max_pending:
        # Per-actor partition parity with the PG bulk tier: over-cap
        # actors' items are refused as a group, every other actor's items
        # are admitted, and the typed refusal raises after the admitted
        # rows are stored, matching what PostgresBackend.enqueue_batch
        # enforces (there: after the admitting transaction commits).
        refusals = await _batch_cap_refusals(self, args_list)
        if refusals and refuse_whole_batch_on_cap:
            # The atomic arm: its chunks share one transaction equivalent,
            # so a partial admission would betray the all-or-nothing
            # contract. ``refusals[0]`` preserves the PG arm's plain
            # MaxPendingExceededError (the first violating actor in group
            # order) raised before any INSERT.
            raise refusals[0]
        if refusals:
            refused_indices = {
                r.actor: [i for i, a in enumerate(args_list) if a.actor == r.actor]
                for r in refusals
            }
            refused_names = {r.actor for r in refusals}
            admitted_args = [a for a in args_list if a.actor not in refused_names]
    # PG-tier atomicity for job-id collisions: the PG bulk tier is
    # one unnest INSERT in one transaction with no ON CONFLICT arbiter
    # for the primary key, so a duplicate id, against a stored row or
    # another item in this batch, aborts the entire call with nothing
    # admitted. Pre-validate the whole admitted subset (refused actors'
    # items never reach the PG INSERT either) before the loop below
    # stores its first row, so the same batch raises the same
    # UniqueViolationError with the same empty stored-row state on both
    # backends. A per-item loop discovers the collision at
    # the poisoned item's index and leaves the good prefix stored ,
    # certifying code that leaves phantom rows behind on PG.
    #
    # Which family's error a multi-defect batch raises is decided by row
    # order on PG (the statement aborts at the first row that violates
    # anything it enforces), not by the order these preflights would
    # check families in - so the scan picks the family and the helper
    # raises it (see _first_row_violation). With no row-order violation
    # the cross-actor mismatch check still runs: the mismatch is not a
    # statement abort on PG (the arbiter skips the row; the assembly
    # raises), so it is exactly the error a clean-statement batch raises.
    violation = _first_row_violation(self, admitted_args, pairs_raise=False)
    if violation == "retiring":
        _refuse_retiring_placement(self, admitted_args)
    if violation == "pkey":
        _check_batch_job_ids(self, admitted_args)
    if violation == "singleton":
        _check_batch_singletons(self, admitted_args)
    _check_batch_idempotency_actors(self, admitted_args)
    # Why a function-level import: the dedup warning budget lives with
    # the PG enqueue path (taskq.backend._enqueue), whose module scope
    # imports the asyncpg driver; the testing package's import surface
    # stays driver-free at import time (the same convention as
    # _log_enqueue_dedup above), and this call path only ever runs where
    # the driver is installed.
    from taskq.backend._enqueue import (
        _dedup_warn_budget,
        _DedupWarnBudget,
        _log_enqueue_dedup_warn_summary,
    )

    rows: list[JobRow] = []
    # Rows this call inserted, (job id, (scope, key) or None) per item,
    # recorded by the insert discriminator documented on
    # _enqueue_with_conn. The compensating rollback below withdraws
    # exactly these.
    inserted: list[_InsertedRow] = []
    # The per-call dedup warning budget, mirroring the PG bulk
    # tier's result-assembly scope: this loop is where the mirror logs
    # its batch dedup hits (inside _enqueue, via the shared helper), so a
    # budget scoped here is the call's budget. Reset in the finally so no
    # leak escapes into the caller's context; the summary rides the same
    # finally so the failure path still reports suppressed hits.
    dedup_budget = _DedupWarnBudget()
    dedup_budget_token = _dedup_warn_budget.set(dedup_budget)
    try:
        for args in admitted_args:
            # Why strip the carried cap and unique_for here: the aggregate
            # check above is the batch tier's only admission decision (the PG
            # tier's single unnest INSERT has no per-item cap logic either).
            # Leaving the cap on would re-check per item without the
            # aggregate's idempotency discount, refusing pure-retry batches
            # the aggregate just admitted. unique_for is stripped for the
            # same parity reason: the PG batch tiers (the unnest INSERT and
            # the COPY) never run the unique_for preflight, a bulk statement
            # cannot take a per-identity advisory lock without per-item round
            # trips that defeat bulk throughput, so every batch item writes
            # and unique_for items are conservatively fully counted toward
            # the cap instead. A mirror that deduped here would certify dedup
            # production never performs. Whether the batch tier should honor
            # unique_for is a pending owner decision; bulk operations commonly
            # use partial unique indices with ON CONFLICT to enforce
            # uniqueness at write time rather than preflight checks. This
            # restores parity with current production behavior, it does
            # not adjudicate it.
            pair = (
                (args.idempotency_scope, args.idempotency_key)
                if args.idempotency_key is not None
                else None
            )
            pre_existing = args.id in self._jobs
            row = await self.enqueue_with_conn(
                None, replace(args, max_pending=None, unique_for=None)
            )
            rows.append(row)
            if not pre_existing and args.id in self._jobs:
                inserted.append((row.id, pair))
    except BaseException:
        # The preflight above cannot see writers that land after it: a
        # concurrent task storing a conflicting pair (or singleton, or job
        # id) between the preflight and this item's insert re-raises the
        # same typed refusal from _enqueue here, at the offending index.
        # PG's single transaction withdraws its own inserts with the
        # failure, so the refusal stays whole-call: roll the prefix back
        # the same way the preflight refusal admits nothing.
        _rollback_inserted_rows(self, inserted)
        raise
    finally:
        _dedup_warn_budget.reset(dedup_budget_token)
        _log_enqueue_dedup_warn_summary(dedup_budget, dedup_reason="idempotency_key")
    if rollback_journal is not None:
        # The atomic arm's call-wide record: its rows are withdrawn with
        # the rows its earlier chunks inserted, so the whole call is
        # all-or-nothing the way one transaction would make it.
        rollback_journal.extend(inserted)
    if refusals:
        raise BatchMaxPendingExceededError(
            refusals=refusals,
            refused_indices=refused_indices,
            admitted_count=len(rows),
            admitted_rows=tuple(rows),
        )
    return rows


def _rollback_inserted_rows(
    self: "InMemoryBackend",
    inserted: list[_InsertedRow],
) -> None:
    """Withdraw exactly the rows a failed batch call inserted - the
    compensating rollback both batch arms share.

    Takes the (job id, (scope, key) or None) records the insert
    discriminator documented on ``_enqueue_with_conn`` produced: the job
    row is popped, and the idempotency index entry with it. The index pop
    is guarded on the entry still pointing at the withdrawn row - a
    concurrent enqueue re-writing the pair points the index at ITS row,
    a committed insert PG's rollback never touches, so the entry stays.

    Without the index pop a rolled-back keyed insert leaves pair→id
    dangling, and the next batch's cap preflight (``_batch_cap_refusals``)
    discounts an item against a row that does not exist, over-admitting
    past the cap.
    """
    for job_id, pair in inserted:
        self._jobs.pop(job_id, None)
        if pair is not None and self._idempotency_index.get(pair) == job_id:
            self._idempotency_index.pop(pair, None)


def _first_row_violation(
    self: "InMemoryBackend",
    admitted_args: list[EnqueueArgs],
    *,
    pairs_raise: bool,
) -> str | None:
    """The first row-order violation the PG bulk statement would abort on,
    as one of ``"retiring"``, ``"pkey"``, ``"singleton"``, ``"duplicate"``,
    or ``None``.

    A bulk write (the unnest INSERT, the COPY) visits items in batch order
    and aborts at the first row that violates an index it enforces; no
    later row's defect can preempt it. The mirror's whole-call family
    preflights (``_check_batch_*``) run in a fixed family order instead of
    row order, so a batch carrying SEVERAL defects would raise a typed
    error chosen by check order, not by position - diverging from
    production exactly when a caller has two bugs in one batch. This scan
    finds which violation the statement reaches first so the tier can
    raise that family's error (the ``_check_batch_*`` helpers still raise
    it, keeping the error shapes single-sourced).

    Per-row precedence, verified against live PG (18.6):

    - The placement fence is a BEFORE INSERT trigger, so a retiring target
      on a row precedes both the pair arbiter and every index violation on
      that row. A later row's retirement never hides an earlier row's error.
    - On the unnest tier the pair arbiter's ``DO NOTHING`` suppresses the
      ROW entirely: a row whose pair is already stored dedupes even when
      its id collides (the exact-same-args re-run dedupes cleanly), so
      the pair check precedes the pkey check there, and a deduped row
      registers nothing (its id and singleton flag enter no index).
    - On the COPY tier there is no arbiter, and ``jobs_pkey`` wins a
      row's report over the composite idempotency index: a fast-tier
      re-run of the exact same args raises the raw pkey violation, not
      the typed duplicate. So the pair check runs last on a row there.
    - A singleton collision on an earlier row beats anything on a later
      row - the statement never reaches the later row (the batch-order
      pins in ``test_batch_singleton_first_collision_attribution.py``).

    *pairs_raise*: True on the COPY tier, whose arbiter-less rows violate
    the composite index (error family ``"duplicate"``); False on the
    unnest tier, whose arbiter dedupes those rows (no violation).
    """
    seen_ids: set[UUID] = set()
    seen_pairs: set[tuple[str, str]] = set()
    seen_singleton_actors: set[str] = set()
    live_singleton_actors = {
        row.actor
        for row in self._jobs.values()
        if row.status in ("pending", "scheduled", "running")
        and row.metadata.get("singleton") is True
    }
    for args in admitted_args:
        target = effective_routing_queue(args.queue, args.queue_override)
        if target in self._retiring_queues:
            return "retiring"
        pair = (
            (args.idempotency_scope, args.idempotency_key)
            if args.idempotency_key is not None
            else None
        )
        pair_conflict = pair is not None and (pair in self._idempotency_index or pair in seen_pairs)
        if pair_conflict and not pairs_raise:
            # The unnest arbiter dedupes the row: it writes nothing, so
            # its id and singleton flag never reach the indexes a later
            # row could collide with.
            continue
        id_conflict = args.id in self._jobs or args.id in seen_ids
        singleton = args.metadata.get("singleton") is True
        singleton_conflict = singleton and (
            args.actor in live_singleton_actors or args.actor in seen_singleton_actors
        )
        if pair_conflict:
            # The COPY's arbiter-less row violates every index it touches;
            # the pkey wins the row's report over the composite index.
            if id_conflict:
                return "pkey"
            if singleton_conflict:
                return "singleton"
            return "duplicate"
        if id_conflict:
            return "pkey"
        if singleton_conflict:
            return "singleton"
        seen_ids.add(args.id)
        if pair is not None:
            seen_pairs.add(pair)
        if singleton:
            seen_singleton_actors.add(args.actor)
    return None


def _check_batch_job_ids(self: "InMemoryBackend", admitted_args: list[EnqueueArgs]) -> None:
    """Reject the whole batch before any insert when an admitted item's
    job id collides, with a stored row or another item in this batch.

    Same typed error as the single-enqueue path's stored-id collision
    (the raw ``UniqueViolationError`` PG's jobs_pkey raises, no arbiter
    conversion), raised with NOTHING from the batch admitted, the PG
    bulk tier's whole-call atomicity, mirrored. In-batch duplicates
    violate the same constraint in the same single statement on PG.
    """
    from asyncpg.exceptions import UniqueViolationError

    seen: set[UUID] = set()
    for args in admitted_args:
        if args.id in self._jobs:
            raise UniqueViolationError(
                f'duplicate key value violates unique constraint "jobs_pkey" '
                f"(job id {args.id} already stored)"
            )
        if args.id in seen:
            raise UniqueViolationError(
                f'duplicate key value violates unique constraint "jobs_pkey" '
                f"(job id {args.id} appears twice in this batch)"
            )
        seen.add(args.id)


def _check_batch_idempotency_actors(
    self: "InMemoryBackend", admitted_args: list[EnqueueArgs]
) -> None:
    """Reject the whole batch before any insert when an admitted item's
    idempotency (scope, key) pair resolves to another actor's job,
    whether that job is already stored or is an earlier item of this
    same batch.

    The idempotency contract itself (dedup hits, whole-call refusal,
    holder attribution) is stated once on ``_enqueue_batch``; this
    preflight is its before-the-first-insert arm. The walk is one pass
    over the batch in call order, the order PG's result assembly
    attributes mismatches in: each keyed item resolves to its holder
    (the stored row for its pair, else the first earlier item holding
    the pair) and a holder of another actor raises the shared typed
    mismatch. Same-actor repeats pass and dedupe in the insert loop,
    returning the earlier row, exactly PG's ``ON CONFLICT`` dedup.
    """
    from taskq.backend._enqueue import _refuse_cross_actor_idempotency_hit

    in_batch_holders: dict[tuple[str, str], tuple[str, UUID]] = {}
    for args in admitted_args:
        if args.idempotency_key is None:
            continue
        pair = (args.idempotency_scope, args.idempotency_key)
        existing_id = self._idempotency_index.get(pair)
        existing_row = self._jobs.get(existing_id) if existing_id is not None else None
        if existing_row is not None:
            # Stored holder: the pair was written before this call, so
            # every repeat of the pair in the batch resolves to this row.
            _refuse_cross_actor_idempotency_hit(
                args, existing_actor=existing_row.actor, existing_job_id=existing_row.id
            )
        elif pair in in_batch_holders:
            holder_actor, holder_job_id = in_batch_holders[pair]
            _refuse_cross_actor_idempotency_hit(
                args, existing_actor=holder_actor, existing_job_id=holder_job_id
            )
        else:
            in_batch_holders[pair] = (args.actor, args.id)


def _check_batch_singletons(self: "InMemoryBackend", admitted_args: list[EnqueueArgs]) -> None:
    """Reject the whole batch before any insert when an admitted singleton
    item collides, with a live singleton job or another singleton item for
    the same actor in this batch.

    The PG bulk tier is one ``unnest`` INSERT in one transaction, so the
    partial unique index covering live singleton rows aborts the entire
    statement and admits nothing, including the items that precede the
    colliding one. The per-item loop below discovers the collision at the
    offending item's index and would leave the good prefix stored, which
    certifies application code that on Postgres leaves no such rows behind.

    The refusal carries the typed backpressure error the single-enqueue
    preflight raises, not the driver's constraint violation: a singleton
    collision is a retryable admission denial, and a caller must be able
    to branch on it without reading a driver traceback. The colliding
    actor comes from the shared ``first_singleton_collision_actor`` rule ,
    the same rule the PG bulk tier's post-abort attribution applies, so
    the two backends cannot drift on which actor gets named.

    The live-row scan matches on ``is True``, the same predicate the
    single-enqueue preflight and Postgres' partial unique index
    (``metadata @> '{"singleton": true}'``) apply: a truthy-but-not-true
    metadata value (``1``, ``"yes"``) never armed singleton enforcement
    at insert time on either backend, so it must not block a batch here
    either.
    """
    from datetime import timedelta

    now = self._clock.now()
    live: dict[str, JobRow] = {}
    for row in self._jobs.values():
        if (
            row.status in ("pending", "scheduled", "running")
            and row.metadata.get("singleton") is True
        ):
            live.setdefault(row.actor, row)
    actor = first_singleton_collision_actor(admitted_args, live)
    if actor is None:
        return
    blocking = live.get(actor)
    retry_after: timedelta | None = None
    blocking_id: UUID | None = None
    if blocking is not None:
        blocking_id = blocking.id
        if blocking.schedule_to_close is not None and blocking.schedule_to_close > now:
            retry_after = blocking.schedule_to_close - now
    logger.info(
        "singleton-collision",
        actor=actor,
        blocking_job_id=str(blocking_id) if blocking_id is not None else None,
        detection_path="preflight_check",
    )
    raise SingletonCollisionError(
        actor=actor,
        blocking_job_id=blocking_id,
        retry_after=retry_after,
    )


def _check_batch_jsonb(args_list: list[EnqueueArgs], *, index_base: int = 0) -> None:
    """Serialize every batch item's jsonb-bound values with per-item
    attribution, mirroring the PG tier's build loop.

    Same helpers, so the same annotated PayloadValidationError (item
    index, actor, field) and the same NUL_JSONB_ERROR wording; tags
    included because the PG batch path binds them through jsonb[]
    (see item_tags_jsonb_param). ``index_base`` is the position of
    ``args_list[0]`` in the caller's coordinate space, the PG build
    loop adds the same shift via its ``index_base`` parameter, and the
    mirror's atomic chunk loop passes the consumed prefix so both
    backends annotate at identical STREAM-GLOBAL indices.
    """
    for idx, args in enumerate(args_list):
        item_jsonb_param(args.payload, idx=index_base + idx, field="payload", actor=args.actor)
        item_jsonb_param(args.metadata, idx=index_base + idx, field="metadata", actor=args.actor)
        item_tags_jsonb_param(args.tags, idx=index_base + idx, actor=args.actor)


async def _batch_cap_refusals(
    self: "InMemoryBackend",
    args_list: list[EnqueueArgs],
) -> list[MaxPendingExceededError]:
    """Compute the per-actor cap refusals for a batch without raising.

    Same effective-cap rule as the PG tier: a registered operator
    override (``_actor_configs_meta``) wins over the carried literal,
    cleared/unknown falls back to it. Idempotency pairs already stored
    (or repeated in-batch) are discounted, they dedupe instead of
    writing, mirroring the PG tier's ``ON CONFLICT`` discount. Returns
    one :class:`MaxPendingExceededError` per over-cap actor; the caller
    decides partition-vs-abort (see ``_enqueue_batch``).

    All three rules (override resolution, pair discount, the refusal
    comparison) are :func:`batch_cap_refusal_kernel`, the same shared
    pure kernel the PG tier's ``_batch_cap_refusals`` drives; this
    function is the mirror's I/O for the kernel's three inputs (its own
    actor-config metadata, its own idempotency index, its own job-table
    scan) plus the per-refusal log and metric, nothing else.
    """
    counts = batch_cap_groups(args_list)
    from taskq.actor_config import Unset

    stored_overrides: dict[str, int | None] = {
        actor: (None if isinstance(cfg.max_pending, Unset) else cfg.max_pending)
        for actor, cfg in self._actor_configs_meta.items()
    }
    existing = {
        actor: sum(
            1
            for row in self._jobs.values()
            if row.actor == actor and row.status in ("pending", "scheduled")
        )
        for actor in counts
    }
    refusals = batch_cap_refusal_kernel(
        args_list,
        stored_overrides=stored_overrides,
        stored_pairs=self._idempotency_index.keys(),
        existing_counts=existing,
    )
    for refusal in refusals:
        # Why log + metric here (parity with the PG tier's
        # _batch_cap_refusals, which does both before appending, and
        # through it with the single path): a partitioned bulk
        # refusal is a producer-pressure event per refused actor, not
        # per item. A mirror that refused silently would ship an app
        # with blank backpressure dashboards in production: an
        # operator's dashboards read this warning and this counter.
        logger.warning(
            "max-pending-exceeded",
            actor=refusal.actor,
            current_count=refusal.current_count,
            max_pending=refusal.max_pending,
        )
        record_backpressure_error(refusal.actor, kind="max_pending")
    return refusals


async def _enqueue_batch_fast(
    self: "InMemoryBackend",
    args_list: list[EnqueueArgs],
    *,
    connection: object = None,
    enforce_max_pending: bool = True,
) -> int:
    if not args_list:
        raise ValueError("args_list must not be empty")
    # COPY has no ON CONFLICT arbiter: any duplicate idempotency key ,
    # within the batch or already stored, aborts the entire batch on PG
    # (a violation of jobs_idempotency_scope_key_uniq; nothing is
    # written).  Mirror that here instead of silently deduplicating
    # item-by-item, which reported a count that included rows PG would
    # never have written (protocol parity; see
    # Backend.enqueue_batch_fast's docstring). The mirror raises the
    # same typed classification the PG COPY path gives
    # (DuplicateIdempotencyKeyError, not a raw asyncpg violation), and
    # names the offending pair through the same shared rule
    # (first_duplicate_idempotency_pair: first item in batch order whose
    # pair repeats an earlier item or is already stored), so the two
    # backends cannot drift on which pair gets named.
    from taskq.exceptions import DuplicateIdempotencyKeyError

    # Why this check ORDER: PG's fast path surfaces defects build-loop
    # NUL guard → pre-COPY cap count → COPY violation, so a multi-defect
    # batch raises PayloadValidationError (or the cap refusal) there, the
    # row-order violations below are never reached. The mirror checks in
    # the same order so the same batch raises the same typed error on
    # both backends; checking duplicates first made a NUL+duplicate
    # batch raise DuplicateIdempotencyKeyError in memory while PG raised
    # PayloadValidationError.
    _check_batch_jsonb(args_list)
    _refuse_terminal_batch_members(self, args_list)
    refusals: list[MaxPendingExceededError] = []
    refused_indices: dict[str, list[int]] = {}
    admitted_args = args_list
    if enforce_max_pending:
        # Per-actor partition parity with the PG fast tier (see
        # _enqueue_batch above and PostgresBackend.enqueue_batch_fast):
        # over-cap actors' items are refused as a whole group, the rest
        # COPY through, and the typed refusal raises after the admitted
        # rows are stored.
        refusals = await _batch_cap_refusals(self, args_list)
        if refusals:
            refused_indices = {
                r.actor: [i for i, a in enumerate(args_list) if a.actor == r.actor]
                for r in refusals
            }
            refused_names = {r.actor for r in refusals}
            admitted_args = [a for a in args_list if a.actor not in refused_names]
    # Only the admitted items' pairs can violate: the PG COPY contains
    # only admitted records, so an in-batch or stored duplicate among
    # refused items never aborts it. which defect a multi-defect batch
    # raises is decided by row order on PG (the COPY aborts at the first
    # row that violates any index it enforces, and jobs_pkey wins a
    # row's report over the composite index), so the scan picks the
    # family and the helpers raise it - the duplicate-pair block below
    # only runs when the duplicate row is the one the COPY reaches
    # first (see _first_row_violation).
    violation = _first_row_violation(self, admitted_args, pairs_raise=True)
    if violation == "retiring":
        _refuse_retiring_placement(self, admitted_args)
    if violation == "pkey":
        _check_batch_job_ids(self, admitted_args)
    if violation == "singleton":
        _check_batch_singletons(self, admitted_args)
    if violation == "duplicate":
        duplicate_pair = first_duplicate_idempotency_pair(
            admitted_args, self._idempotency_index.keys()
        )
        # The scan just found a duplicate family violation; the shared rule
        # resolves the pair (pyright cannot carry that implication, hence
        # the assert).
        assert duplicate_pair is not None
        # A pair held by another actor is the cross-actor misuse the single
        # and batch tiers refuse, classified by the same shared rule the
        # COPY tier applies (duplicate_pair_actor_mismatch) so both
        # backends name the same actors for the same batch.
        from taskq.backend._enqueue import _raise_batch_fast_actor_mismatch

        stored_id = self._idempotency_index.get(duplicate_pair)
        stored_row = self._jobs.get(stored_id) if stored_id is not None else None
        mismatch = duplicate_pair_actor_mismatch(
            admitted_args,
            duplicate_pair,
            stored_row.actor if stored_row is not None else None,
        )
        if mismatch is not None:
            _raise_batch_fast_actor_mismatch(
                mismatch,
                idempotency_scope=duplicate_pair[0],
                idempotency_key=duplicate_pair[1],
                existing_job_id=stored_row.id if stored_row is not None else None,
                batch_size=len(args_list),
            )
        logger.info(
            "batch-fast-duplicate-idempotency-key",
            batch_size=len(args_list),
            idempotency_key=duplicate_pair[1],
            idempotency_scope=duplicate_pair[0],
        )
        raise DuplicateIdempotencyKeyError(
            idempotency_key=duplicate_pair[1],
            idempotency_scope=duplicate_pair[0],
        )
    # Insert the admitted subset with cap enforcement off: the partition
    # above is this tier's only admission decision, and re-running the
    # aggregate inside _enqueue_batch would refuse again (it is not the
    # no-op it was pre-partition). An empty admitted list skips storage
    # entirely, the boundary raise below is the whole outcome, matching
    # the PG fast tier's "no COPY, no fixup, no notify" arm.
    rows: list[JobRow] = []
    if admitted_args:
        rows = await _enqueue_batch(self, admitted_args, enforce_max_pending=False)
    if refusals:
        raise BatchMaxPendingExceededError(
            refusals=refusals,
            refused_indices=refused_indices,
            admitted_count=len(rows),
        )
    return len(rows)

"""Active-job tracking, cancel-poll hook factory.

This module implements ``ActiveJobRegistry``, the loop-scoped in-process map
of running jobs, the ``_ActiveJob`` dataclass, and the ``CancelController``
class that drives the five-phase cancel-poll loop.

``CancelController`` exposes two methods driven by ``heartbeat_loop``:

- ``run_in_tx(conn)``, runs inside the heartbeat transaction.  Phases 1, 2,
  and the phase-3 eligibility check happen here.  Phase-3 jobs are queued into
  ``_pending_abandons`` rather than calling ``mark_abandoned`` directly, because
  ``mark_abandoned`` uses a separate pool connection that would deadlock on the
  row lock that the heartbeat transaction still holds.

- ``run_post_tx()``, called by ``heartbeat_loop`` after the transaction block
  exits (and therefore after the transaction has committed and released its row
  locks).  Drains ``_pending_abandons``, calling ``mark_abandoned`` + deregister
  for each entry.

Key correctness invariants ():
- ``_by_id`` mutations (register/deregister) are protected by ``asyncio.Lock``.
- ``all()`` is synchronous: in asyncio's single-threaded model no other
  coroutine can mutate ``_by_id`` between the list-copy and return *unless*
  there is an intervening ``await``.  ``all()`` has no ``await``, so the
  copy is atomic from the event-loop perspective.  The lock is not acquired
  in ``all()``, acquiring an asyncio.Lock requires ``await`` and would force
  a coroutine boundary that breaks the atomicity guarantee.
- ``cancel_observed_at`` uses ``asyncio.get_running_loop().time()`` (monotonic
  event-loop clock), never ``time.time()`` or ``datetime.now()``.
- Phase-2 PG write (``conn.execute``) happens before the cancel delivery
  (``deliver_first_cancel(active.task)``) in
  code order with no intervening ``await`` (PG-first invariant).
- Phase-1 stamps the operator's origin and cancel metadata on the live
  context BEFORE it sets ``cancel_event``/``_abort_requested``: a body
  woken by the event always reads a coherent cancel state.
- No ``try/except`` inside the phase-2 block, PG-write failures propagate
  to ``heartbeat_loop``'s outer handler.
- ``run_post_tx`` is always called after ``run_in_tx`` on the same tick, even
  when ``run_in_tx`` raises; ``heartbeat_loop`` must call it in a ``finally``
  block (or equivalent) to drain any entries queued before the error.
"""

import asyncio
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol, assert_never, runtime_checkable
from uuid import UUID

import asyncpg
import structlog
from pydantic import BaseModel

from taskq._json import dumps_str
from taskq._shield import shield_with_retrieval
from taskq.backend._protocol import Backend, CancelPhase, JobId
from taskq.backend._sql import (
    CANCEL_ESCALATION_SQL,
    INSERT_EVENT_SQL,
    POLL_CANCEL_FLAGS_SQL,
    READ_CANCEL_RECORD_SQL,
    parse_rowcount,
)
from taskq.constants import (
    require_schema,
)
from taskq.context import CancelOrigin, JobContext
from taskq.obs import (
    get_logger,
    get_meter,
    log_cancel_phase_change,
    record_cancel_actored,
    safe_str,
)
from taskq.worker._cancel_delivery import deliver_first_cancel
from taskq.worker._wf_seam import (
    WorkflowCancelVerdict,
    is_concurrent_ledger_fence_error,
    terminalize_workflow_operator_cancel,
)
from taskq.worker.shutdown import ShutdownPhase

if TYPE_CHECKING:
    from taskq.worker.deps import WorkerDeps

__all__ = [
    "ActiveJobRegistry",
    "CancelController",
    "_ActiveJob",
    "hydrate_operator_record",
    "make_cancel_controller",
]

_log: structlog.stdlib.BoundLogger = get_logger(__name__)

_phase_transitions = get_meter().create_counter(
    "taskq.cancellation.phase_transitions",
)


def _record_phase_transition(from_phase: CancelPhase, to_phase: CancelPhase) -> None:
    """Bump the phase-transitions counter with the given attribute pair.

    The four valid pairs:
    (NONE, COOPERATIVE), phase-1 cooperative observation;
    (COOPERATIVE, FORCED), phase-2 forced escalation;
    (FORCED, ABANDON_PENDING), phase-3 abandonment;
    (NONE, FORCED), PG-observation fast-advance (heartbeat hook
    observes ``db_phase=FORCED`` while local is still ``NONE``).

    PG's ``cancel_phase`` column has ``CHECK (cancel_phase BETWEEN 0 and 2)``
    so :attr:`CancelPhase.ABANDON_PENDING` is in-process only, never
    persisted. Using the typed enum here keeps the metric attributes
    consistent with the rest of the cancel pipeline; the int conversion
    happens at the OTel attribute boundary. Total cardinality is bounded
    at 4 timeseries.
    """
    _phase_transitions.add(
        1,
        {"from_phase": int(from_phase), "to_phase": int(to_phase)},
    )


@runtime_checkable
class CancelController(Protocol):
    """Structural interface for cancel-poll controllers.

    ``heartbeat_loop`` calls ``run_in_tx`` inside the open heartbeat
    transaction and ``run_post_tx`` immediately after the transaction commits.
    Implementations must satisfy this two-phase contract.

    The concrete production implementation is ``_CancelController``, constructed
    via ``make_cancel_controller``.  Test stubs need only implement these two
    methods to satisfy the type.
    """

    async def run_in_tx(self, conn: asyncpg.Connection) -> None:
        """Execute cancel-poll phases 1-3 inside the heartbeat transaction.

        An implementation that still owns cancellations the poll is the only
        writer for keeps ``WorkerDeps.job_dml_window`` armed, so a tick whose
        in-memory holds are all gone still runs the poll (see
        :class:`JobDmlWindow`).
        """
        ...

    async def run_post_tx(self) -> None:
        """Drain phase-3 abandonment queue after the transaction commits."""
        ...


class _CancelController:
    """Drives the five-phase cancel-poll loop for one worker.

    The ladder is the OPERATOR-cancel ladder: its phases track a row whose
    first-class request or legacy workflow metadata mark an operator set, and its PG-observation arms
    stamp the entry's ``cancel_origin`` OPERATOR accordingly. A shutdown
    (SIGTERM / drain monitor) is not an operator cancel and never walks
    this ladder, the shutdown orchestrator's own phases release
    infrastructure-interrupted work instead (see
    :mod:`taskq.worker.shutdown`).

    Constructed once per worker via ``make_cancel_controller``.  Holds the
    SQL strings, grace-period settings, and ``_pending_abandons`` queue as
    instance state rather than closure variables, making them inspectable in
    tests and debuggers.

    Usage by ``heartbeat_loop`` on each tick that owes job statements::

        async with conn.transaction():
            await controller.run_in_tx(conn)
        await controller.run_post_tx()

    ``run_post_tx`` MUST be called after each tick even if ``run_in_tx``
    raises, because phase-3 jobs may have been queued before the error.
    ``heartbeat_loop`` calls it in a finally-equivalent position.

    Five-phase walkthrough:

    Phases 1-3 run inside ``run_in_tx``:

    1. SELECT outstanding cancel flags for this worker.
    2. Phase 1, stamp the operator origin + cancel metadata (reason,
       principal) on the live context, then set ``cancel_event``, record
       ``cancel_observed_at``, set local ``cancel_phase=1`` (no PG write).
    3. PG-observation fast-advance, if PG is already at phase 2, skip
       ahead locally (no PG write, no cancel delivery).
    4. Phase 2, after cancel grace, write ``cancel_phase=2`` to PG,
       then ``deliver_first_cancel(active.task)`` (PG-first, no intervening
       ``await``).
    5. Phase 3, after cleanup grace, queue job into ``_pending_abandons``
       (``cancel_phase`` sentinel set to 3).  Actual ``mark_abandoned`` +
       deregister runs in ``run_post_tx`` after the transaction commits.
    """

    def __init__(
        self,
        deps: "WorkerDeps",
        worker_id: UUID,
        backend: Backend,
    ) -> None:
        schema = deps.settings.schema_name
        require_schema(schema)

        self._deps = deps
        self._worker_id = worker_id
        self._backend = backend
        self._poll_sql = POLL_CANCEL_FLAGS_SQL.format(schema=schema)
        self._escalation_sql = CANCEL_ESCALATION_SQL.format(schema=schema)
        self._event_sql = INSERT_EVENT_SQL.format(schema=schema)
        self._cancel_grace = deps.settings.cancellation_grace_period
        self._cleanup_grace = deps.settings.cleanup_grace_period

        # Jobs queued for abandonment.
        # Populated by run_in_tx, drained by run_post_tx.  Never cleared
        # wholesale: an entry whose abandon write raised is re-appended by
        # run_post_tx and must survive into the next tick's drain, because
        # its registry entry holds the in-process ABANDON_PENDING sentinel
        # that no phase arm in run_in_tx matches, wiping the queue here
        # would strand the job permanently between phases while its
        # heartbeat keeps renewing the lease.
        #
        # The queue carries the entry object alongside the job id (issue
        # 461): between the queueing tick and the post-commit drain, the
        # same worker can re-claim the lapsed lease and re-register the
        # key with the new attempt's entry. The drain's cancellation
        # delivery and deregister belong to the attempt it queued, never
        # to whatever the key holds by then. The entry is None for the
        # unheld class (see run_in_tx's unheld walk): the row carries no
        # registry entry, so the drain's mark_abandoned is the whole
        # job - there is no task to cancel and nothing to deregister;
        # the drain still delivers to a late-registering entry (the
        # claim->register handoff completed between the queueing tick
        # and the drain).
        self._pending_abandons: deque[tuple[JobId, _ActiveJob | None]] = deque()

        # First-sight stamps for the unheld class: polled rows carrying a
        # cancel flag that no registry entry holds and that none of this
        # worker's other holding maps covers (queued, claim intents - the
        # walk's ownership test excludes them, see run_in_tx's unheld
        # walk). The graces measure this worker's observation of the flag
        # exactly as ``_ActiveJob.cancel_observed_at`` does for held rows;
        # a row the walk stops treating as unheld (taken by a consumer,
        # parked, terminalised, reclaimed) drops its stamp, so a
        # reappearance re-observes with fresh graces.
        self._unheld_observed_at: dict[JobId, float] = {}

    def _tick_liveness(self) -> None:
        """Renew the heartbeat loop's detector-2 stamp between round trips.

        A bulk cancel makes every active job's escalation due inside one
        heartbeat tick, each costing an escalation UPDATE plus an event
        INSERT round trip; without renewing between them, a healthy drain
        that merely outlasts one staleness budget
        (``max(interval * grace_factor, stale_floor)``) reads as a dead
        loop and detector 2 force-exits the worker mid-drain, after the
        tick's lease renewals already committed, so the sweep cannot yet
        reclaim the work either.  Name and period match heartbeat_loop's
        own registration (the cancel hook runs inside that loop's tick),
        the same discipline as ``_drain_bounded`` in
        ``taskq.worker._leader_sweeps``.
        """
        self._deps.liveness.tick(
            "heartbeat",
            period=self._deps.settings.heartbeat_interval,
        )

    async def run_in_tx(self, conn: asyncpg.Connection) -> None:
        """Execute cancel-poll phases 1-3 inside the heartbeat transaction.

        Phase-3 eligible jobs are queued into ``_pending_abandons``; the actual
        ``mark_abandoned`` call happens in ``run_post_tx`` after the transaction
        commits, avoiding a self-deadlock on the row lock held by this
        transaction.
        """
        loop = asyncio.get_running_loop()
        worker_id = self._worker_id

        rows = await conn.fetch(self._poll_sql, worker_id)
        # The PG check constraint guarantees rows carry phase 0/1/2; we
        # construct CancelPhase here so downstream comparisons stay typed.
        db_phases: dict[UUID, CancelPhase] = {}
        # The operator's workflow-run cancel record (the poll's metadata
        # columns): present when the row carries that record. Only registered
        # workflow claims consume it; vanilla metadata is free-form and may
        # coincidentally use the same key without changing vanilla behavior.
        operator_records: dict[UUID, tuple[str | None, str | None]] = {}
        for row in rows:
            db_phases[row["id"]] = CancelPhase(row["cancel_phase"])
            operator_records[row["id"]] = (row["cancel_reason"], row["cancel_principal"])

        for active in self._deps.active_jobs.all():
            db_phase = db_phases.get(active.job_id, CancelPhase.NONE)

            # The row's operator record is refreshed independently of the
            # local phase/origin gates. Shutdown's forcing probe can stamp
            # OPERATOR before this poll has read the record; restricting this
            # write to the first-observation arm would then leave the live
            # context permanently without its reason/principal. This block
            # precedes every signal below, so a first wake still observes the
            # origin and metadata as one coherent state.
            if db_phase >= CancelPhase.COOPERATIVE:
                reason, principal = operator_records[active.job_id]
                _stamp_operator_record(active, reason, principal)

            # ── Phase 1: cooperative observation ─────────────────────
            # The origin override is not the phase transition: a row already
            # carrying a cancel request makes the operator the arbiter even
            # when the local entry is already cooperative, which is exactly
            # the shutdown-first ordering - SIGTERM's CANCELLING stamps
            # COOPERATIVE + SHUTDOWN, then the operator's request lands on
            # the row. Gating the override on the phase (the shape this arm
            # had) meant the controller never took the entry over during the
            # whole CANCELLING grace: its terminal routing stayed on the
            # shutdown's mark_interrupted arm, and the consumer's eventual
            # write competed with the operator's verdict.
            if db_phase >= CancelPhase.COOPERATIVE and (
                active.cancel_phase < CancelPhase.COOPERATIVE
                or active.cancel_origin is not CancelOrigin.OPERATOR
            ):
                # The origin and the operator's metadata are stamped BEFORE
                # the event is set: a body woken by cancel_event reads a
                # coherent state, never a half-stamped one (an earlier
                # SHUTDOWN origin or earlier metadata beside a set event).
                first_operator_observation = active.cancel_origin is not CancelOrigin.OPERATOR
                if first_operator_observation:
                    # The poll returns only a first-class request or a genuine
                    # workflow node's legacy metadata cancel, so this observation
                    # is proof the operator asked; it
                    # overrides a shutdown stamp from a deploy that signalled
                    # the job first (the row is the final arbiter of origin).
                    # The executing side's cancel count
                    # (taskq.jobs.cancels_actored_total) rides the same
                    # transition: it is the durable surface a scrape can see,
                    # and this is the first tick to see the operator's
                    # request, so one cancel is one increment.
                    record_cancel_actored(active.ctx.actor)
                    active.cancel_origin = CancelOrigin.OPERATOR
                    active.ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: the controller is the designated writer of the context's origin stamp (set alongside cancel_event.set(), per the field's contract).
                active.ctx.cancel_event.set()
                active.ctx._abort_requested.set()  # pyright: ignore[reportPrivateUsage]  # Why: cancel controller intentionally accesses the private _abort_requested Event to signal sync actors.
                # A grace clock the orchestrator already started keeps its
                # stamp: the CANCELLING pass primes the ladder's clock from
                # the signal it received, and re-stamping here would restart
                # that clock on every tick the operator's request is
                # re-observed.
                if active.cancel_observed_at is None:
                    active.cancel_observed_at = loop.time()
                if active.cancel_phase < CancelPhase.COOPERATIVE:
                    active.cancel_phase = CancelPhase.COOPERATIVE
                    log_cancel_phase_change(
                        _log,
                        from_phase=int(CancelPhase.NONE),
                        to_phase=int(CancelPhase.COOPERATIVE),
                        job_id=str(active.job_id),
                        worker_id=worker_id,
                    )
                    _record_phase_transition(CancelPhase.NONE, CancelPhase.COOPERATIVE)
                if first_operator_observation:
                    _log.info(
                        "cancel-origin-observed-operator-cancel",
                        kind="cancel_origin",
                        job_id=str(active.job_id),
                        worker_id=worker_id,
                        cancel_phase=int(active.cancel_phase),
                    )

            # ── PG-observation fast-advance ────────────────────────────
            if db_phase == CancelPhase.FORCED and active.cancel_phase < CancelPhase.FORCED:
                # First observation of this request (local was none, the
                # PG row already escalated past the poll's cooperative
                # arm): count it here so the ladder's fast path is not
                # the one cancel shape the executing-side counter misses.
                if active.cancel_phase == CancelPhase.NONE:
                    record_cancel_actored(active.ctx.actor)
                log_cancel_phase_change(
                    _log,
                    from_phase=int(active.cancel_phase),
                    to_phase=int(CancelPhase.FORCED),
                    job_id=str(active.job_id),
                    worker_id=worker_id,
                )
                _record_phase_transition(active.cancel_phase, CancelPhase.FORCED)
                active.cancel_phase = CancelPhase.FORCED
                # A row at forced is only reachable through an operator's
                # cancel request, stamp the origin so the terminal routing
                # never reads the operator's escalation as a deploy.
                active.cancel_origin = CancelOrigin.OPERATOR
                active.ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: the controller is the designated writer of the context's origin stamp (set alongside the phase change, per the field's contract).
                continue

            elapsed: float | None = None
            if active.cancel_observed_at is not None:
                elapsed = loop.time() - active.cancel_observed_at

            # ── Phase 2: forced escalation ───────────────────────────
            # Why the second arm: a local phase of forced (or beyond) while PG
            # still reads cooperative is the signature of a phase-2 write that
            # was applied in memory but rolled back with its heartbeat
            # transaction, another job's statement failed inside the same
            # tick, or the COMMIT itself did.  Without re-issuing it, PG would
            # stay at phase 1 (or on the legacy metadata carrier) forever: the
            # escalation only ever fires from a local cooperative phase, so mark_abandoned's `cancel_phase = 2`
            # guard could never match and the job would never again be
            # cancellable.  Re-issuing is safe: the escalation UPDATE is itself
            # guarded by the live request on either carrier. The cancellation is not re-delivered
            # in that arm - a task already cancelled (this arm's own earlier
            # tick) is unwinding through its terminal write, and a second
            # cancel interrupts it (see deliver_first_cancel).
            phase_2_due = active.cancel_phase == CancelPhase.COOPERATIVE or (
                active.cancel_phase >= CancelPhase.FORCED and db_phase == CancelPhase.COOPERATIVE
            )
            if phase_2_due and elapsed is not None and elapsed >= self._cancel_grace:
                self._tick_liveness()
                tag = await conn.execute(
                    self._escalation_sql,
                    active.job_id,
                    worker_id,
                )
                rowcount = parse_rowcount(tag)
                if rowcount != 1:
                    continue

                # PG held a live request for the escalation, and only an
                # operator's request writes either carrier: the origin is the
                # operator's whatever the entry was stamped with before. The
                # phase-1 arm normally got here first; this covers the row
                # that appeared between the poll and the escalation.
                if active.cancel_origin is not CancelOrigin.OPERATOR:
                    active.cancel_origin = CancelOrigin.OPERATOR
                    active.ctx._set_cancel_origin(CancelOrigin.OPERATOR)  # pyright: ignore[reportPrivateUsage]  # Why: the controller is the designated writer of the context's origin stamp (set alongside the phase change, per the field's contract).
                    record_cancel_actored(active.ctx.actor)

                detail = dumps_str(
                    {
                        "from_state": "running",
                        "to_state": "running",
                        "cancel_phase_from": int(CancelPhase.COOPERATIVE),
                        "cancel_phase_to": int(CancelPhase.FORCED),
                        "worker_id": str(worker_id),
                    }
                )
                # worker_id included in detail to preserve observability parity
                # with the shutdown path's write_cancel_escalation event shape.
                await conn.execute(
                    self._event_sql,
                    active.job_id,
                    "state_change",
                    detail,
                )
                # If both deadlines are already satisfied on this same
                # tick, set the in-process phase-3 sentinel and queue the
                # abandon without delivering the cancellation here. The
                # abandon's write is not durable until the post-commit
                # drain lands it, and a cancellation delivered inside this
                # transaction lets the consumer unwind and deregister
                # (its finally is unconditional) while the escalation is
                # still uncommitted: a rollback then leaves the row
                # running at cancel_phase 1 with the entry gone from the
                # registry, unreachable by the re-issue arm above (it
                # iterates active_jobs.all()) and by every later tick's
                # ladder, stuck for as long as this worker lives. The
                # drain delivers the cancellation after mark_abandoned
                # applies (see run_post_tx); a rollback leaves the entry
                # registered, the handler still running, and the False
                # arm re-arms the entry at forced for a later tick's
                # re-issue, exactly the recovery the comment above
                # describes. The consumer's ABANDON_PENDING guard still
                # skips mark_cancelled: by the time the drain cancels the
                # task, the abandon write owns the terminal state.
                queue_for_abandon = elapsed >= self._cancel_grace + self._cleanup_grace
                if queue_for_abandon:
                    active.cancel_phase = CancelPhase.ABANDON_PENDING
                    self._pending_abandons.append((active.job_id, active))
                else:
                    active.cancel_phase = CancelPhase.FORCED
                    deliver_first_cancel(active.task)
                log_cancel_phase_change(
                    _log,
                    from_phase=int(CancelPhase.COOPERATIVE),
                    to_phase=int(CancelPhase.FORCED),
                    job_id=str(active.job_id),
                    worker_id=worker_id,
                )
                _record_phase_transition(CancelPhase.COOPERATIVE, CancelPhase.FORCED)

            # ── Phase 3: queue for post-transaction abandonment ──────
            # mark_abandoned must run outside the heartbeat transaction:
            # the heartbeat transaction holds an UPDATE lock on this jobs
            # row, and mark_abandoned (on a separate _worker_pool connection)
            # would block waiting for that lock to release, a self-deadlock.
            # We queue the job here and drain in run_post_tx after the
            # transaction commits.
            #
            # Why db_phase == forced: the poll's predicate
            # (locked_by_worker = this worker, a first-class request or a
            # workflow node's legacy metadata cancel, status = 'running') is
            # exactly the set of rows this worker's
            # abandon may touch, mark_abandoned itself is worker-unfenced,
            # so an abandon queued from stale local state alone can
            # terminate another worker's re-dispatched attempt once a
            # reclaim has moved the row.  A row still owned by this worker
            # is always returned by this worker's own poll, so a silent
            # poll with a local forced entry means the entry is stale ,
            # the abandon must not be issued (the PG-level proof is
            # tests/test_rt_cancelwatch_cross_worker_abandon.py).
            if (
                active.cancel_phase == CancelPhase.FORCED
                and db_phase == CancelPhase.FORCED
                and elapsed is not None
                and elapsed >= self._cancel_grace + self._cleanup_grace
            ):
                # ABANDON_PENDING is in-process only; never persisted.
                active.cancel_phase = CancelPhase.ABANDON_PENDING
                self._pending_abandons.append((active.job_id, active))

        # ── Unheld rows: the poll's orphan class ─────────────────────
        # A polled row whose registry entry is gone: the body exited and
        # its outcome write was cancel-fenced (mark_retry's header: a
        # phase-carrying row matches no arm, the write no-ops, the
        # consumer's unconditional finally deregisters, and "the row
        # stays 'running' carrying its phase for the cancel ladder to
        # terminalise"). Until this walk existed the ladder iterated
        # active_jobs.all() only, so such a row matched no writer: the
        # heartbeat kept renewing its lease, and once its claim-stamped
        # started_at aged past the lock lease the claim-loss reconcile
        # read it as "a claim that never reached an actor" and refunded
        # the attempt whose body had already run - the executed attempt
        # lost its ledger row and the row terminalised at the refunded
        # attempt number with no attempt row anywhere (the system tier's
        # effects ledger surfaced it: a body run with no claim row behind
        # it). The poll's own predicate is the ownership contract
        # mark_retry's header already grants this ladder; the walk gives
        # every polled row the ladder, entry or not, on the same grace
        # schedule the held walk uses, keyed by this controller's
        # observation map.
        #
        # Terminal-state arithmetic (why the reconcile can never win the
        # race this walk closes): the row strands at the fenced outcome
        # write, the walk first observes it within one heartbeat
        # interval, and the abandon lands by interval +
        # cancellation_grace + cleanup_grace + 2 intervals of tick
        # cadence (each stage fires within one tick after its deadline).
        # At the fleet's pinned settings that is 0.5 + 1.0 + 1.0 + 1.0 =
        # 3.5s, inside the lock lease of 8.0s that bounds the reconcile's
        # started_at age test - the same lease the e2e conftest cascade
        # pins, so the ordering holds wherever that cascade's premises
        # hold.
        #
        # The ownership test excludes every map this worker holds rows in,
        # not just the registry. A bare ``get(id) is None`` reads two other
        # classes as "unheld": a row parked in the local queue (the
        # producer's mark_enqueued mark, no consumer take yet) and a row in
        # its take-to-register window (a standing claim intent). Neither
        # has an entry, and neither is orphaned - both are rows this
        # process is about to execute, exactly the rows every hand-back
        # pass excludes through held_ids() + queued_ids(). Abandoning one
        # hands a terminal row to a consumer that has not taken it yet:
        # the abandon applies (the guard reads running x phase 2, both
        # true of the parked row), the drain's delivery resolves no entry,
        # and the consumer's later take then runs the body on a terminal
        # row with no cancellation ever delivered - the ladder's poll
        # filters status = 'running', so no arm ever sees the row again,
        # and the body's effects postdate the job's terminal write (the
        # run-after-terminal shape the system tier's effects ledger
        # surfaced; tests/test_attack_double_run_seams.py pins both
        # classes). The held walk owns the taken row the moment it
        # registers: the same graces run from its observation, and the
        # abandon delivers the cancellation to the live entry.
        owned_ids = set(self._deps.active_jobs.held_ids()) | set(
            self._deps.active_jobs.queued_ids()
        )
        unheld_ids = [row["id"] for row in rows if row["id"] not in owned_ids]
        if unheld_ids or self._unheld_observed_at:
            now = loop.time()
            polled = set(unheld_ids)
            # A row the poll stopped returning left this class: drop its
            # stamp so a reappearance re-observes with fresh graces (a
            # reclaimed-then-re-dispatched row must not inherit stale
            # elapsed).
            for stale_id in set(self._unheld_observed_at) - polled:
                del self._unheld_observed_at[stale_id]
            for unheld_id in unheld_ids:
                observed = self._unheld_observed_at.setdefault(unheld_id, now)
                unheld_elapsed = now - observed
                unheld_db_phase = db_phases[unheld_id]
                if (
                    unheld_db_phase == CancelPhase.FORCED
                    and unheld_elapsed >= self._cancel_grace + self._cleanup_grace
                ):
                    # The escalation is already durable in PG (this
                    # walk's own earlier tick): queue the abandon with no
                    # entry. The stamp goes with it: an abandon whose
                    # write raises is re-queued by the drain; a row still
                    # polled re-observes here with fresh graces, and
                    # mark_abandoned's phase-2 guard absorbs any
                    # duplicate write.
                    del self._unheld_observed_at[unheld_id]
                    self._pending_abandons.append((unheld_id, None))
                    log_cancel_phase_change(
                        _log,
                        from_phase=int(CancelPhase.FORCED),
                        to_phase=int(CancelPhase.ABANDON_PENDING),
                        job_id=str(unheld_id),
                        worker_id=worker_id,
                    )
                    _record_phase_transition(CancelPhase.FORCED, CancelPhase.ABANDON_PENDING)
                    continue
                if (
                    unheld_db_phase == CancelPhase.COOPERATIVE
                    and unheld_elapsed >= self._cancel_grace
                ):
                    self._tick_liveness()
                    tag = await conn.execute(self._escalation_sql, unheld_id, worker_id)
                    if parse_rowcount(tag) != 1:
                        # The row moved under the fence (reclaimed,
                        # terminalised): the poll's next tick drops the
                        # stamp if it is really gone.
                        continue
                    detail = dumps_str(
                        {
                            "from_state": "running",
                            "to_state": "running",
                            "cancel_phase_from": int(CancelPhase.COOPERATIVE),
                            "cancel_phase_to": int(CancelPhase.FORCED),
                            "worker_id": str(worker_id),
                        }
                    )
                    await conn.execute(
                        self._event_sql,
                        unheld_id,
                        "state_change",
                        detail,
                    )
                    log_cancel_phase_change(
                        _log,
                        from_phase=int(CancelPhase.NONE),
                        to_phase=int(CancelPhase.FORCED),
                        job_id=str(unheld_id),
                        worker_id=worker_id,
                    )
                    _record_phase_transition(CancelPhase.NONE, CancelPhase.FORCED)

        # While this controller still owns cancellations the poll is the only
        # writer for - an unheld row walking the ladder, an abandon queued
        # for the post-commit drain - the heartbeat must keep running the
        # poll: a tick that skips it would never observe the row again, and
        # the ladder would stall with the row left running (see
        # JobDmlWindow).
        if self._unheld_observed_at or self._pending_abandons:
            self._deps.job_dml_window.note()

    async def _terminal_verdict(
        self,
        job_id: JobId,
        queued_entry: "_ActiveJob | None",
        *,
        shutdown_owns: bool,
    ) -> bool:
        """One queued row's terminal write: the workflow engine's verdict for
        a workflow node, the generic writers for everything else.

        A workflow node's cancel is the ENGINE's own fenced finalize — the
        step ledger's terminal, the reservation release, the cleared lock
        columns and the dependent/completion wake-ups. The generic
        ``mark_abandoned`` / ``mark_cancelled`` settle the job row around all
        of them: the node would read ``abandoned`` (or ``cancelled`` with its
        claim still running) and the run's ledger would never learn the claim
        ended. The seam answers ``NOT_WORKFLOW`` for a vanilla row, and the
        generic writers below then own exactly what they always did.

        Returns the write's applied bit (the drain's False arm re-reads the
        row and either completes the delivery or re-arms the entry): a
        workflow verdict that owns the row answers True only when its terminal
        landed, so a fenced workflow verdict takes the same row-re-reading
        path a fenced generic write does.

        The entry's own ``workflow_claim`` decides the route with no I/O. Only
        the UNHELD class (no entry: the walk's orphan) has to ask the row,
        and that read is already inside this drain's shielded, re-queued
        window.
        """
        if queued_entry is not None and not queued_entry.workflow_claim:
            return await self._generic_terminal(job_id, queued_entry, shutdown_owns=shutdown_owns)
        verdict = await terminalize_workflow_operator_cancel(
            self._deps,
            self._worker_id,
            job_id=job_id,
            attempt=queued_entry.ctx.attempt if queued_entry is not None else None,
            claim_epoch=queued_entry.ctx.claim_epoch if queued_entry is not None else None,
        )
        if verdict is WorkflowCancelVerdict.NOT_WORKFLOW:
            # The seam read the row and it is not a workflow node (the entry
            # outlived the row it was registered for, or this deployment
            # carries no workflows): the generic writer owns it. Never re-arm
            # on this answer — the entry would loop.
            return await self._generic_terminal(job_id, queued_entry, shutdown_owns=shutdown_owns)
        match verdict:
            case WorkflowCancelVerdict.APPLIED:
                return True
            case WorkflowCancelVerdict.FENCED:
                return False
            case _ as unreachable:
                # A member added to the closed enum without a routing decision
                # is a compile-time error here, never a silent no-op write.
                assert_never(unreachable)

    async def _generic_terminal(
        self,
        job_id: JobId,
        entry: "_ActiveJob | None",
        *,
        shutdown_owns: bool,
    ) -> bool:
        """The vanilla terminal write (the ladder's own, unchanged): an
        abandoned attempt, or the operator's cancelled verdict while the
        shutdown orchestration owns the held exit."""
        if shutdown_owns and entry is not None:
            # The cancel write answers with the row it produced or None
            # when fenced; the verdict's applied bit is all the ladder
            # reads here.
            row = await self._backend.mark_cancelled(
                job_id,
                self._worker_id,
                attempt=entry.ctx.attempt,
                claim_epoch=entry.ctx.claim_epoch,
            )
            return row is not None
        return await self._backend.mark_abandoned(job_id)

    async def run_post_tx(self) -> None:
        """Drain phase-3 abandonment queue after the heartbeat transaction commits.

        Called by ``heartbeat_loop`` after each tick's ``async with
        conn.transaction()`` block exits.  At that point the row locks held by
        the transaction are released, so the terminal write (which opens a
        separate pool connection) can proceed without deadlocking.

        Each entry is processed unconditionally, and a failure propagates to the
        caller (heartbeat_loop), which counts it toward heartbeat_failures. The
        one exception is the workflow ledger's ordinary claim race: see below.

        The verdict per entry: an UNHELD class entry (no registry entry -
        the unheld walk's orphan) writes ``mark_abandoned``, the ladder's
        own terminal. A HELD entry writes ``mark_abandoned`` while the
        worker runs normally (the holder-ignored-the-cancel expiry), but
        ``mark_cancelled`` while the shutdown orchestration is active -
        the orchestrator owns the held exit then, and its RELEASING phase
        plus the unwinding consumer both race the drain with the
        operator's own verdict (see the comment in the body). A WORKFLOW
        node row takes neither generic writer: its terminal is the workflow
        engine's own cancelled finalize (see :meth:`_terminal_verdict`), so
        its step ledger, reservation and completion wake-ups are settled
        together instead of being written around.

        An abandon that did not apply (the write returns ``False``,
        because its guard did not match) leaves the job registered and its
        phase back at FORCED, so a later tick can re-issue the escalation
        and re-queue the abandon.  Deregistering there would strand a
        still-running job with no route back to cancellation.

        A False is also the shape of a budget cut whose detached write
        landed: the shield hands the cut to the caller while the inner
        write detaches and commits, the except arm re-queues the entry,
        and the next tick's re-issued abandon cannot match (the row is no
        longer ``running``, and the cancel-poll filters ``status =
        'running'``, so no ladder arm can ever fire again). The False arm
        therefore re-reads the row before re-arming: an ``abandoned`` or
        ``cancelled`` row means the verdict IS durable (this drain's
        earlier write, or the consumer's own) and the delivery completes
        there, with the same first-delivery-only shape as the applied arm
        - a write this drain landed is never left with its cancellation
        silently undelivered.

        An abandon whose write RAISES is re-queued at the head of the deque
        and the exception still propagates: the write did not land, and the
        entry's ABANDON_PENDING sentinel matches no phase arm in run_in_tx,
        so dropping it here would strand the job between phases forever ,
        the re-queue hands it to the next tick's drain exactly as the
        not-applied path hands a False back for re-issue.

        One raise is not a failure of this tick: the workflow engine's
        ``ConcurrentLedgerFenceError``, the ordinary claim race it documents
        as recoverable (the transaction rolled back, a peer owns the row, the
        sweep is the durable owner). It is deferred to the same deque for the
        next tick's drain — never re-raised, because a raise here lands in
        "heartbeat-tick-unexpected-error", burns ``heartbeat_failures`` and
        counts toward the threshold that calls ``isolate_self`` on every
        running job. Deferring it (rather than re-appending and looping on
        the same entry) lets the rest of this tick's queue drain, and the
        entries are re-queued in a ``finally`` so a later entry's failure
        cannot lose them.

        The drain also OWNS the cancellation for an abandon queued by
        run_in_tx's same-tick fast path: that arm sets the ABANDON_PENDING
        sentinel and queues the job without delivering the cancel, so a
        heartbeat-transaction rollback after the arm cannot strand a
        deregistered entry against a row still at cancel_phase 1 (the
        consumer's unconditional finally would have removed the entry the
        re-issue arm needs). The cancellation is delivered here, after
        the write has made the verdict durable - first delivery only
        (a task already cancelling or done takes no second cancel).
        """
        # The shutdown handover: while the shutdown orchestration is
        # active, the orchestrator owns every held entry's exit (its
        # releasing phase writes the operator's own verdict). A held
        # abandon draining here would write `abandoned` over a consumer
        # that is unwinding toward `mark_cancelled` - two writers racing
        # different verdicts on one row, and whichever committed first
        # owned the terminal state: a row the operator cancelled showed
        # `abandoned` (the system tier's cancel-racing-SIGTERM scenario).
        # The drain therefore writes the operator's verdict too
        # (mark_cancelled, the same worker+attempt fence the consumer's
        # write uses): whichever of the two commits, the row reads
        # `cancelled`. The unheld class keeps mark_abandoned: no entry,
        # no consumer, no other writer - the ladder is the row's only
        # terminal writer.
        shutdown_owns = self._deps.shutdown_phase is not ShutdownPhase.NONE
        # Entries whose write lost a concurrent step-ledger fence: the race is
        # ordinary, so they wait for the next tick rather than this one.
        deferred: list[tuple[JobId, _ActiveJob | None]] = []
        try:
            await self._drain_pending_abandons(shutdown_owns=shutdown_owns, deferred=deferred)
        finally:
            self._pending_abandons.extend(deferred)

    async def _drain_pending_abandons(
        self,
        *,
        shutdown_owns: bool,
        deferred: "list[tuple[JobId, _ActiveJob | None]]",
    ) -> None:
        """Drain ``_pending_abandons`` for one tick; *deferred* collects the
        entries a concurrent ledger fence left for the next tick."""
        worker_id = self._worker_id
        while self._pending_abandons:
            job_id, queued_entry = self._pending_abandons.popleft()
            self._tick_liveness()
            # shield_with_retrieval, not plain asyncio.shield: a second
            # CancelledError landing while this abandon write is detached
            # (shutdown racing a force-cancel escalation) must not orphan
            # the inner outcome, the retrieval callback logs its failure
            # instead of asyncio reporting "Task exception was never retrieved".
            try:
                applied = await shield_with_retrieval(
                    self._terminal_verdict(job_id, queued_entry, shutdown_owns=shutdown_owns)
                )
                if not applied:
                    # A False is ambiguous: the guard no-ops for a job
                    # that finished naturally, for an escalation another
                    # writer moved, and for an abandon that is already
                    # durable. Only the row tells them apart, and the
                    # durable case still owes its delivery (see the
                    # False arm below). The read joins the try: a cut
                    # read re-queues the entry exactly as a cut write
                    # does, the next tick retries, nothing is half-
                    # handled.
                    row = await self._backend.get(job_id)
                else:
                    row = None
            except BaseException as exc:
                if is_concurrent_ledger_fence_error(exc):
                    # The workflow ledger's cancelled terminal lost its exact
                    # claim to a racing pass: the transaction rolled back and
                    # wrote nothing, the sweep is the durable owner, and the
                    # entry stays armed for the next tick's drain. Logged as
                    # the ordinary race it is, never as a tick failure (a
                    # raise here becomes heartbeat-tick-unexpected-error,
                    # bumps heartbeat_failures and counts toward the budget
                    # that calls isolate_self on every running job).
                    _log.info(
                        "cancel-abandon-ledger-fence-race",
                        kind="state_change",
                        cause="concurrent_ledger_fence",
                        job_id=str(job_id),
                        worker_id=worker_id,
                        error_type=type(exc).__name__,
                    )
                    deferred.append((job_id, queued_entry))
                    continue
                # Why the broad catch: whatever failed, a pool-acquire
                # TimeoutError, a PostgresError, a socket death, or the
                # heartbeat tick's command-budget cut, delivered as a
                # CancelledError through the shield), the write's fate
                # is not observable here: a cut write detaches under the
                # shield and can still commit after this re-queue, a
                # failed write did not land. Re-queueing is correct
                # either way: a write that did not land is re-issued by
                # the next tick's drain, and one that did lands on the
                # not-applied guard, which re-reads the row and
                # completes the delivery the durable abandon still
                # owes. CancelledError is caught for the
                # same re-queue reason and re-raised unchanged: at real
                # task teardown the queue dies with the controller
                # (nothing drains later - the pop-and-lose behavior),
                # while at a budget cut the next tick drains
                # the re-queued entry, which the pop-and-lose would
                # have stranded between phases forever. The detached
                # inner write's outcome is retrieved by the shield's
                # callback, and a late-landing duplicate write is
                # absorbed by the not-applied guard below.
                self._pending_abandons.appendleft((job_id, queued_entry))
                raise
            if not applied:
                if row is not None and row.status in ("abandoned", "cancelled"):
                    # The False was the durability of an earlier drain's
                    # write (detached by a budget cut and committed
                    # afterwards) or of the consumer's own verdict, not a
                    # guard miss on a live escalation: the terminal state
                    # owns the row (the shutdown swap's `cancelled` or the
                    # ladder's `abandoned`), the guard absorbed the
                    # duplicate write, and the delivery the cut dropped
                    # completes here. Same first-delivery-only shape as
                    # the applied arm below, and no second write: the
                    # attempt row is the first one's. The delivery and
                    # the deregister are scoped to the queued entry,
                    # the same fence the applied arm
                    # applies: a bare-id get() here could hand back a
                    # live attempt's re-registered entry and cancel it
                    # for an abandon this attempt never queued.
                    await _deliver_abandon(self._deps, job_id, queued_entry, worker_id)
                    continue
                entry = self._deps.active_jobs.get(job_id)
                if entry is not None:
                    entry.cancel_phase = CancelPhase.FORCED
                _log.warning(
                    "cancel-abandon-not-applied",
                    kind="state_change",
                    cause="abandon_guard_unmatched",
                    job_id=str(job_id),
                    worker_id=worker_id,
                )
                continue
            # The same-tick fast path defers the cancellation to here (see
            # run_in_tx's queue_for_abandon comment): the abandon write is
            # durable, so the unwinding consumer's ABANDON_PENDING guard
            # skips mark_cancelled, and a rollback has already been
            # survived with the entry registered and re-armed. Deliver the
            # cancellation now, but only as the first delivery: a task
            # already cancelling (the staggered path's phase-2 arm
            # cancelled it a tick earlier) or already done must not take a
            # second cancellation from the drain.
            #
            # Both the delivery and the deregister are scoped to the
            # entry the tick queued, not to a fresh bare-id
            # get(): between the queueing tick and this drain, the same
            # worker can re-claim the lapsed lease and re-register the
            # key with the live attempt's entry. The bare-id shape would
            # cancel the live attempt's task and evict its registration,
            # leaving the reconcile, the shutdown hand-back, and the
            # isolate re-pend blind to a row a live handler owns. The
            # queued entry is the abandoned attempt's; if it already
            # exited, the delivery is a no-op and the deregister is
            # idempotent.
            await _deliver_abandon(self._deps, job_id, queued_entry, worker_id)


async def _deliver_abandon(
    deps: "WorkerDeps",
    job_id: JobId,
    queued_entry: "_ActiveJob | None",
    worker_id: UUID,
) -> None:
    """Deliver an applied abandon's cancellation and drop the entry.

    First delivery only: a task already cancelling (the staggered path's
    phase-2 arm cancelled it a tick earlier) or already done takes no
    second cancellation. The delivery and the deregister are scoped to
    the queued entry, not to a fresh bare-id get(): between
    the queueing tick and this drain, the same worker can re-claim the
    lapsed lease and re-register the key with the live attempt's entry.
    The bare-id shape would cancel the live attempt's task and evict its
    registration, leaving the reconcile, the shutdown hand-back, and the
    isolate re-pend blind to a row a live handler owns. The queued entry
    is the abandoned attempt's; if it already exited, the delivery is a
    no-op and the deregister is idempotent.

    A None queued entry is the UNHELD class (run_in_tx's unheld walk):
    the row carried no registry entry when it was queued. The delivery
    then resolves the REGISTRY's current entry, so a claim->register
    handoff that completed between the queueing tick and the drain still
    takes its cancellation (identity-scoped: the entry the registry holds
    IS the live attempt's, exactly what this identity-scoped fence wants). Still
    None, there is nothing to deliver and nothing registered to drop -
    mark_abandoned was the whole job.
    """
    entry = queued_entry if queued_entry is not None else deps.active_jobs.get(job_id)
    if entry is not None:
        deliver_first_cancel(entry.task)
        await deps.active_jobs.deregister(job_id, entry)
    log_cancel_phase_change(
        _log,
        from_phase=int(CancelPhase.FORCED),
        to_phase=int(CancelPhase.ABANDON_PENDING),
        job_id=str(job_id),
        worker_id=worker_id,
    )
    _record_phase_transition(CancelPhase.FORCED, CancelPhase.ABANDON_PENDING)


def make_cancel_controller(
    deps: "WorkerDeps",
    worker_id: UUID,
    backend: Backend,
) -> CancelController:
    """Construct a ``CancelController`` for the given worker.

    Validates ``schema_name`` eagerly (before any ticks run) so misconfiguration
    is surfaced at startup rather than on the first heartbeat.
    """
    return _CancelController(deps, worker_id, backend)


@dataclass
class _ActiveJob:
    """In-flight job entry in the ActiveJobRegistry.

    ``ctx`` holds the job's :class:`JobContext` instance. The registry
    is heterogeneous (one process holds many actor types in flight), so
    the payload parameter is bounded at ``BaseModel``, the tightest
    type that still admits any actor's payload model. ``BaseModel``
    keeps every payload-agnostic access typed
    (``cancel_event``, ``cancellation_requested``) without widening to
    ``Any``; per-actor payload access happens inside the handler where
    the concrete ``JobContext[P]`` is in scope.

    ``cancel_observed_at`` records the event-loop time (``loop.time()``) when
    the job first transitioned to ``cancel_phase >= 1``.  It is ``None`` until
    phase 1 is entered.  Using ``loop.time()`` (monotonic) prevents NTP
    corrections on the host from triggering premature phase-2 escalation.

    ``cancel_origin`` records WHO asked for the cancellation
    (:class:`~taskq.context.CancelOrigin`): the cancel-poll loop stamps
    OPERATOR when the row's cancel request is observed, the shutdown
    orchestrator stamps SHUTDOWN when it signals the job. The consumer's
    ``CancelledError`` routing reads it to tell an operator's terminal
    cancel apart from an infrastructure interruption, the two surface
    identically as ``CancelledError``, so the distinction has to come from
    the recorded origin, not from the raised error's type.

    ``workflow_claim`` records that this attempt executes a WORKFLOW node row.
    The dispatch's workflow intercept is the producer for workflow rows;
    ``run.consumer_loop_stub`` also registers vanilla entries (with
    ``workflow_claim=False``), which is why the field is a registration-time
    fact rather than an inference. It is the zero-I/O fact the cancel ladder's
    terminal write and the shutdown's RELEASING arm route on: a workflow
    node's terminal is the workflow engine's own fenced finalize, a vanilla
    row's is the generic writer, and deciding that from the row would put a
    database round trip inside every cancellation-handling window.

    ``operator_record_claim`` is the narrower metadata gate. The dispatch
    starts it False until the execution door's row read proves a genuine node,
    because its intercept also sees vanilla jobs carrying a user ``flow_id``.
    Such a row must never consume a same-named ``wf_cancel`` document from its
    free-form metadata. Direct registrations of workflow entries default True
    for compatibility with the registry's existing private callers.
    """

    job_id: JobId
    task: asyncio.Task[object]
    ctx: JobContext[BaseModel]
    cancel_phase: CancelPhase = CancelPhase.NONE
    cancel_observed_at: float | None = field(default=None)  # loop.time(), not wall clock
    cancel_origin: CancelOrigin = CancelOrigin.NONE
    workflow_claim: bool = False
    operator_record_claim: bool = True
    pending_operator_record: tuple[str | None, str | None] | None = None
    routing_queue: str | None = None


def _stamp_operator_record(active: _ActiveJob, reason: str | None, principal: str | None) -> None:
    """Write a workflow row's operator record onto its attempt's live context.

    This is the one writer for both observers of an operator request (the
    poll's phase-1 arm and the shutdown's forcing probe). Vanilla attempts
    never consume the workflow record: their free-form metadata may use the
    same key, and their cancel reason/principal remain ``None`` by contract.
    ``operator_record_claim`` keeps the dispatch's unclassified ``flow_id``
    candidates on that same side of the gate until the execution door proves
    a real node — buffering any pre-classification observation so genuine
    nodes still flush a coherent reason/principal once classified, while
    vanilla rows discard the buffer untouched.

    The comparison only keeps a repeat observation of the SAME request from
    rewriting it; the row is the record's authority (it is written once, with
    the request: the cancel's root flip and the nodes' stamps ride one
    transaction)."""
    if not active.workflow_claim:
        return
    if not active.operator_record_claim:
        active.pending_operator_record = (reason, principal)
        return
    active.pending_operator_record = None
    if (reason, principal) != (active.ctx.cancel_reason, active.ctx.cancel_principal):
        active.ctx._set_cancel_metadata(reason=reason, principal=principal)  # pyright: ignore[reportPrivateUsage]  # Why: the controller is the designated writer of the context's operator metadata, stamped beside the origin (per the field's contract).


def apply_node_classification(active: _ActiveJob, *, is_workflow_node: bool) -> None:
    """Apply the execution door's node-classification verdict to a live attempt.

    Genuine workflow nodes open ``operator_record_claim`` and immediately flush
    any operator record observed by a heartbeat poll while classification was
    in flight, preserving coherent ``(cancel_origin, cancel_reason,
    cancel_principal)`` state before the step body executes. Non-node rows
    close the gate and discard any buffered record so caller-supplied vanilla
    metadata never leaks onto ``JobContext``.
    """
    active.operator_record_claim = is_workflow_node
    pending = active.pending_operator_record
    active.pending_operator_record = None
    if is_workflow_node and pending is not None:
        _stamp_operator_record(active, pending[0], pending[1])


async def hydrate_operator_record(deps: "WorkerDeps", worker_id: UUID, active: _ActiveJob) -> None:
    """Stamp ONE registered attempt with its row's operator record.

    The shutdown's forcing probe is the second observer of an operator
    request: its escalation can reach the row before the heartbeat poll's
    phase-1 arm ever read it, and the attempt it then cancels must read the
    operator's reason/principal — an OPERATOR origin beside a NULL record is
    state no later tick repairs, because the attempt is gone. The read is the
    poll's own record shape (:data:`taskq.backend._sql.READ_CANCEL_RECORD_SQL`)
    over the shutdown's own row pool (the dispatcher pool, the one the drain's
    hand-back statement runs on), and BOTH its awaits — the checkout and the
    statement — carry ``dispatcher_command_timeout``: a saturated pool must
    not park the forcing phase inside the cancellation window.

    Never raises and never blocks the cancel it precedes: the request is
    already proven by the row's phase column (the escalation matched), so a
    failed or unusable read is logged with its cause and the caller proceeds —
    the record is metadata, never the signal. Vanilla attempts skip the read
    entirely; their reason/principal stay ``None`` whatever free-form metadata
    their row carries."""
    if not active.workflow_claim or not active.operator_record_claim:
        return
    schema = require_schema(deps.settings.schema_name)
    timeout = deps.settings.dispatcher_command_timeout
    record: tuple[str | None, str | None] | None = None
    for attempt in range(2):
        try:
            async with deps.dispatcher_pool.acquire(timeout=timeout) as conn:
                row = await conn.fetchrow(
                    READ_CANCEL_RECORD_SQL.format(schema=schema),
                    active.job_id,
                    worker_id,
                    timeout=timeout,
                )
            record = None if row is None else (row["cancel_reason"], row["cancel_principal"])
        except asyncio.CancelledError as exc:
            if attempt == 0:
                # The orchestrator itself can be cancelled while this read is
                # in flight. Its escalation already proved the operator request,
                # so unwinding here would suppress the origin stamp and forced
                # delivery altogether. Retry the bounded read once: a single
                # external cancel then still delivers the coherent record. A
                # second cancel degrades to the same logged, signal-preserving
                # path as any other failed metadata read. The absorbed cancel is
                # still an operational fact: log it, so a successful retry does
                # not hide that the shutdown was torn down mid-read.
                _log.warning(
                    "operator-record-read-cancelled",
                    job_id=str(active.job_id),
                    worker_id=str(worker_id),
                    error_type=type(exc).__name__,
                    note="absorbed to retry the bounded operator-record read",
                )
                continue
            _log.warning(
                "operator-record-read-failed",
                job_id=str(active.job_id),
                worker_id=str(worker_id),
                error_type=type(exc).__name__,
                error=safe_str(exc),
            )
            return
        except Exception as exc:  # Why: the shutdown delivers the cancel it has already proven durable; a lost record read must never turn into a lost or failed cancellation.
            _log.warning(
                "operator-record-read-failed",
                job_id=str(active.job_id),
                worker_id=str(worker_id),
                error_type=type(exc).__name__,
                error=safe_str(exc),
            )
            return
        break
    if record is None:
        # The row moved between the probe's escalation and this read (a peer's
        # terminal, a reclaimed lease): there is no record left to stamp.
        _log.info(
            "operator-record-unavailable",
            job_id=str(active.job_id),
            worker_id=str(worker_id),
        )
        return
    _stamp_operator_record(active, *record)


@dataclass(frozen=True, slots=True)
class _QueuedEntry:
    """One producer-claimed row parked in ``local_queue`` awaiting a consumer take."""

    claim_epoch: int
    routing_queue: str | None


@dataclass(frozen=True, slots=True)
class ClaimIntent:
    """The token a claim take hands back to the taker.

    Identity: one instance per ``mark_claimed`` call, held by the loop
    iteration that took the row and returned to ``resolve_claim`` at exit,
    so the resolver drops only ITS own claim (the same
    key can be re-marked by a later generation's take before the stale
    generation unwinds). Object identity alone is what ``resolve_claim``
    scopes to; ``claim_epoch`` is what every hand-back pass scopes its SQL
    exclusion to, so a stale attempt's standing intent cannot shield a
    sibling claim of the same ``job_id`` (the same class the registered
    entries' ``ctx.claim_epoch`` covers). ``routing_queue`` carries the
    claim-time routing queue (never ``JobContext.queue``) for occupancy
    accounting during the take-to-register window.
    """

    claim_epoch: int
    routing_queue: str | None = None


def _validate_routing_queue(routing_queue: str | None) -> str | None:
    """Reject explicit empty strings while allowing ``None`` for non-budgeted callers."""
    if routing_queue is not None and not routing_queue:
        raise ValueError("routing_queue must be a non-empty queue name when provided")
    return routing_queue


class ActiveJobRegistry:
    """Loop-scoped in-process map of running jobs on this worker.

    One instance per worker process, constructed in ``_main()`` / ``WorkerDeps``
    before the TaskGroup is entered.  Multiple workers in the same process (test
    scenarios) each carry their own independent registry.

    Thread-safety: not applicable, asyncio workers are single-threaded.  The
    ``asyncio.Lock`` on ``_by_id`` prevents interleaving between coroutines that
    ``await register`` / ``await deregister`` while the heartbeat or consumer is
    also running.

    Public surface:
      - ``mark_enqueued(job_id, claim_epoch) -> None`` (sync): the producer's
        claim handed to ``local_queue``.
      - ``queued_ids() -> list[JobId]`` (sync snapshot): the bare-id
        projection of ``queued_claims()``.
      - ``queued_claims() -> list[tuple[JobId, int]]`` (sync snapshot): the
        parked rows with the claim epoch they were parked at.
      - ``mark_claimed(job_id, claim_epoch) -> ClaimIntent`` (sync): a queue
        take's identity; the coverage moves queued to intent.
      - ``resolve_claim(job_id, token) -> None`` (sync, identity-scoped): drop
        only the caller's own take.
      - ``held_ids() -> list[JobId]`` (sync snapshot): the bare-id projection
        of ``held_claims()``.
      - ``held_claims() -> list[tuple[JobId, int]]`` (sync snapshot): every
        registered entry and standing intent with its claim epoch; the
        exclusion identity the hand-back passes bind.
      - ``register(job_id, task, ctx) -> _ActiveJob`` (async): install an
        in-flight entry, absorbing only an intent at the same claim epoch.
      - ``deregister(job_id, entry) -> None`` (async, identity-scoped):
        remove only the caller's own registration.
      - ``get(job_id) -> _ActiveJob | None`` (sync).
      - ``all() -> list[_ActiveJob]`` (sync snapshot copy).
      - ``count() -> int`` (sync): registered entries only.
      - ``intent_count() -> int`` (sync): standing claim intents only.
      - ``holds_released() -> int`` (sync): monotonic count of registrations
        and claim intents that have ended, so a beat can see a hold that came
        and went between two beats.
    """

    def __init__(self) -> None:
        self._by_id: dict[JobId, _ActiveJob] = {}
        self._lock: asyncio.Lock = asyncio.Lock()
        # Claimed-but-not-yet-registered ids: the window between the
        # consumer's queue take (a bare job.id read, no await) and the
        # register() call is invisible to ``all()`` because the DB row
        # carries no "a consumer took it" mark. Any hand-back pass that
        # ran inside the window would re-pend a row this process is about
        # to execute, and the fleet would run it concurrently. The intent
        # map closes that window: the mark lands before actor admission,
        # and every hand-back pass excludes both maps. The post-get waiter
        # cleanup can yield first, so ``mark_claimed`` also refuses to let a
        # delayed stale take replace a newer claim's intent. Keyed by id
        # to a claim token, not a bare set: the token is what makes
        # ``resolve_claim`` identity-scoped. A
        # stale attempt's loop iteration can unwind after a same-worker
        # re-claim took the row again (the re-claim's own
        # ``mark_claimed`` overwrote the key); a bare-id discard would
        # erase the live claim's intent and the hand-back passes would
        # re-pend a row this process is about to execute. The resolver
        # drops only the claim it holds.
        self._claim_intents: dict[JobId, ClaimIntent] = {}
        # Claimed-but-not-yet-taken ids: the window between the
        # producer's claim commit and the consumer's queue take. A row
        # parked in local_queue (all consumers busy on long jobs) is
        # running, locked to this worker, and invisible to ``all()`` and
        # the intent map alike; a hand-back pass that excludes only
        # those two maps would re-pend a row this process is about to
        # execute locally. ``mark_claimed`` moves the coverage from this
        # map to the intent map before actor admission and registration, so
        # every window of the claim-to-register chain is fenced by exactly
        # one map. The map is keyed to the claim's epoch for the same reason
        # the intent map carries one: a parked row's claim identity is what
        # the exclusions name.
        self._queued: dict[JobId, _QueuedEntry] = {}
        self._released = 0
        # Event-loop-owned per-routing-queue counts and their atomically
        # replaced immutable view (paired with unattributed slot count) for
        # lock-free cross-thread OTel scrapes.
        self._occupancy_counts: dict[str, int] = {}
        self._unattributed_count: int = 0
        self._occupancy_state: tuple[MappingProxyType[str, int], int] = (
            MappingProxyType({}),
            0,
        )

    def _apply_occupancy_deltas(
        self,
        *,
        removed: tuple[str | None, ...] = (),
        added: tuple[str | None, ...] = (),
    ) -> None:
        """Apply routing-queue occupancy deltas and publish an immutable snapshot."""
        net: dict[str, int] = {}
        unattributed_delta = 0
        for queue in removed:
            if queue is None:
                unattributed_delta -= 1
            else:
                net[queue] = net.get(queue, 0) - 1
        for queue in added:
            if queue is None:
                unattributed_delta += 1
            else:
                net[queue] = net.get(queue, 0) + 1
        changed = False
        for queue, delta in net.items():
            if delta == 0:
                continue
            changed = True
            updated = self._occupancy_counts.get(queue, 0) + delta
            if updated > 0:
                self._occupancy_counts[queue] = updated
            else:
                self._occupancy_counts.pop(queue, None)
        if unattributed_delta != 0:
            changed = True
            self._unattributed_count = max(0, self._unattributed_count + unattributed_delta)
        if changed:
            self._occupancy_state = (
                MappingProxyType(dict(self._occupancy_counts)),
                self._unattributed_count,
            )

    def mark_enqueued(
        self,
        job_id: JobId,
        claim_epoch: int,
        routing_queue: str | None = None,
    ) -> None:
        """Record a claim the producer handed to the local queue.

        Called by the producer before the queue put (the put is the
        first await after the claim's return, and the mark must precede
        any await a hand-back pass could interleave at).
        """
        validated_queue = _validate_routing_queue(routing_queue)
        prev = self._queued.get(job_id)
        self._queued[job_id] = _QueuedEntry(claim_epoch=claim_epoch, routing_queue=validated_queue)
        self._apply_occupancy_deltas(
            removed=(prev.routing_queue,) if prev is not None else (),
            added=(validated_queue,),
        )

    def queued_ids(self) -> list[JobId]:
        """Snapshot of the rows parked in local_queue, not yet taken."""
        return list(self._queued)

    def queued_claims(self) -> list[tuple[JobId, int]]:
        """Snapshot of the rows parked in local_queue with their claim epochs."""
        return [(job_id, entry.claim_epoch) for job_id, entry in self._queued.items()]

    def mark_claimed(
        self,
        job_id: JobId,
        claim_epoch: int,
        routing_queue: str | None = None,
    ) -> ClaimIntent:
        """Record a queue take's claim identity for the hand-back passes.

        Called after the take's waiter cleanup and before actor admission or
        registration. That cleanup can yield, so stale and newer local copies
        can record their takes out of order; the epoch guard below keeps the
        newer claim covered. The take moves the row's coverage from the queued
        map to the intent map, so the claim-to-register chain has no unfenced
        window once the mark lands.

        Returns the claim token the caller must hand back to
        ``resolve_claim`` at exit: the same key can be re-marked by a
        later generation's take (a same-worker re-claim) before this
        caller unwinds, and the token is the only identity that scopes
        the resolve to this caller's own claim. A delayed stale take neither
        replaces a newer claim's intent nor removes its queued coverage; the
        stale token simply resolves no intent entry.
        """
        validated_queue = _validate_routing_queue(routing_queue)
        queued = self._queued.get(job_id)
        effective_queue = validated_queue
        if effective_queue is None and queued is not None and queued.claim_epoch <= claim_epoch:
            effective_queue = queued.routing_queue
        token = ClaimIntent(claim_epoch=claim_epoch, routing_queue=effective_queue)
        current = self._claim_intents.get(job_id)
        removed: list[str | None] = []
        added: list[str | None] = []
        # The post-get waiter cleanup can yield, so a consumer holding a
        # stale local copy can record its take after the newer re-claim's
        # consumer. Replacing a newer intent or removing a newer queued entry
        # would leave the current DB claim outside the hand-back exclusions.
        if current is None or current.claim_epoch <= claim_epoch:
            if current is not None:
                removed.append(current.routing_queue)
            self._claim_intents[job_id] = token
            added.append(token.routing_queue)
        if queued is not None and queued.claim_epoch <= claim_epoch:
            removed.append(queued.routing_queue)
            del self._queued[job_id]
        self._apply_occupancy_deltas(removed=tuple(removed), added=tuple(added))
        return token

    def resolve_claim(self, job_id: JobId, token: ClaimIntent) -> None:
        """Drop the claim intent once ``register`` covers it or the row is released.

        Identity-scoped: the entry is removed only when the map's current
        token IS the caller's. A stale generation's resolve (its take
        superseded by a same-worker re-claim's new ``mark_claimed``)
        removes nothing, and the live claim's intent survives to fence
        the hand-back passes for the window it exists to cover.
        """
        if self._claim_intents.get(job_id) is token:
            del self._claim_intents[job_id]
            self._released += 1
            self._apply_occupancy_deltas(removed=(token.routing_queue,))

    def held_ids(self) -> list[JobId]:
        """Snapshot of every held row's bare id: the projection of ``held_claims()``.

        Deliberately not the queued ids (``queued_ids()``): a row parked
        in local_queue at a DRAINING exit must be re-pended by the exit
        hand-back, which excludes this snapshot only, while the isolate
        pass excludes both maps.

        The hand-back passes bind ``held_claims()`` instead, so their
        exclusion names the claim identity rather than the row; this
        bare-id reader stays for the callers that only need to know
        whether a row is held at all (the cancel controller's unheld
        walk, the heartbeat's lost-claim probe). It derives from
        ``held_claims()`` so the two readers cannot disagree about
        coverage or order: one source of truth for the exclusion set.
        """
        return [job_id for job_id, _epoch in self.held_claims()]

    def held_claims(self) -> list[tuple[JobId, int]]:
        """Snapshot of every held row with the claim epoch this process holds it at.

        The exclusion identity a hand-back pass needs: Postgres stamps a
        strictly monotonic ``claim_epoch`` on every claim, so
        ``(job_id, claim_epoch)`` names one attempt and nothing else. A
        bare ``job_id`` exclusion lets a stale attempt still registered
        here shield a newer, unstarted claim of the same row from the
        hand-back, and the worker then exits leaving that claim running
        and locked to it.

        This reader is the source of truth: ``held_ids()`` is its bare-id
        projection. Registered entries come first (each at its context's
        epoch), then standing claim intents. Both maps can hold the same
        ``job_id`` at different epochs while a stale attempt unwinds, and
        both pairs are returned so neither masks the other.
        """
        return [(job_id, entry.ctx.claim_epoch) for job_id, entry in self._by_id.items()] + [
            (job_id, intent.claim_epoch) for job_id, intent in self._claim_intents.items()
        ]

    async def register(
        self,
        job_id: JobId,
        task: asyncio.Task[object],
        ctx: JobContext[BaseModel],
        *,
        workflow_claim: bool = False,
        operator_record_claim: bool = True,
        routing_queue: str | None = None,
    ) -> _ActiveJob:
        """Register a job as in-flight.

        The lock ensures no concurrent ``deregister`` sees an inconsistent state.
        A claim intent at this context's epoch is absorbed: the registration
        now covers that claim. An intent at a newer epoch belongs to a later
        take and remains standing. Likewise, a delayed stale registration
        never overwrites a newer registered claim.

        Returns the caller's entry, which it must hand back to ``deregister``
        at exit whether or not a newer claim kept the key. The same key can be
        re-registered by a later attempt of the same job (a lapsed lease
        re-claimed on this worker), and the return value is the only identity
        that tells the caller's own registration from the live attempt's.

        ``workflow_claim`` marks an attempt that executes a workflow node row
        (see :class:`_ActiveJob`): its terminal belongs to the workflow engine.
        ``operator_record_claim`` is the narrower gate for consuming the row's
        operator metadata; the dispatch clears it until the execution door
        classifies the row. ``routing_queue`` records the claim-time routing
        queue (``job.claimed_routing_queue or job.queue``) for occupancy
        accounting; never inferred from ``ctx.queue``.
        """
        validated_queue = _validate_routing_queue(routing_queue)
        async with self._lock:
            # Absorb only the intent for the claim being registered. A stale
            # registration can arrive after a later take has replaced the
            # key's intent; popping that newer intent would unfence its row
            # while its consumer is still pre-registration.
            intent = self._claim_intents.get(job_id)
            inherited_queue: str | None = None
            removed: list[str | None] = []
            if intent is not None and intent.claim_epoch == ctx.claim_epoch:
                inherited_queue = intent.routing_queue
                removed.append(intent.routing_queue)
                del self._claim_intents[job_id]
            effective_queue = validated_queue if validated_queue is not None else inherited_queue
            entry = _ActiveJob(
                job_id=job_id,
                task=task,
                ctx=ctx,
                workflow_claim=workflow_claim,
                operator_record_claim=operator_record_claim,
                routing_queue=effective_queue,
            )
            current = self._by_id.get(job_id)
            added: list[str | None] = []
            if current is None or current.ctx.claim_epoch <= ctx.claim_epoch:
                if current is not None:
                    removed.append(current.routing_queue)
                self._by_id[job_id] = entry
                added.append(entry.routing_queue)
            self._apply_occupancy_deltas(removed=tuple(removed), added=tuple(added))
        return entry

    async def deregister(self, job_id: JobId, entry: _ActiveJob) -> None:
        """Remove a job from the registry (idempotent, ignores missing keys).

        Identity-scoped: the pop happens only when the map's current entry
        IS the ``entry`` this caller registered (or holds from ``get()``).
        A same-worker re-claim re-registers the same key with a NEW entry
        (the later attempt's), so a stale attempt's exit removes only its
        own registration and the live attempt's survives. The bare-id pop
        this replaces evicted the live attempt's registration behind every
        defence that reads ``held_ids()``. This is the same
        fence ``taskq.progress._flush._drop_fenced_out_buffer`` applies to
        the progress buffers, the one other same-keyed map whose entries
        are per-attempt.
        """
        async with self._lock:
            if self._by_id.get(job_id) is not entry:
                return
            del self._by_id[job_id]
            self._released += 1
            self._apply_occupancy_deltas(removed=(entry.routing_queue,))

    def get(self, job_id: JobId) -> _ActiveJob | None:
        """Return the registry entry for ``job_id``, or ``None`` if absent.

        Synchronous and lock-free: safe to call from the heartbeat hook or any
        non-mutating code path between awaits.
        """
        return self._by_id.get(job_id)

    def all(self) -> list[_ActiveJob]:
        """Return a snapshot copy of all in-flight entries.

        Synchronous: in asyncio's cooperative multitasking, no other coroutine
        can mutate ``_by_id`` while this method runs (there is no ``await``
        between ``list(...)`` and ``return``).  The copy ensures the caller's
        ``for`` loop cannot raise ``RuntimeError: dictionary changed size during
        iteration`` even if ``register``/``deregister`` are called in later
        coroutine steps.

        Callers that need a fresh count after iterating must call ``count()``
        separately.
        """
        return list(self._by_id.values())

    def count(self) -> int:
        """Return the number of currently registered in-flight jobs."""
        return len(self._by_id)

    def holds_released(self) -> int:
        """How many registrations and claim intents this registry has ended.

        Monotonic, so a reader that compares its previous value with the
        current one learns that a hold ended even when it ended and left no
        trace in ``count()``/``intent_count()``/``queued_ids()``: a job
        claimed and released entirely between two heartbeat beats is
        invisible to every map the beat reads, and a terminal write fenced
        by a concurrent cancel can leave its row running in Postgres for
        the cancel ladder with nothing in memory pointing at it.
        """
        return self._released

    def intent_count(self) -> int:
        """Return the number of takes not yet absorbed by a registration.

        The claim-to-register window (the consumer's DI resolution, payload
        validation, and admission acquire all run before ``register``) is
        invisible to ``count()``, and that window is where a denied
        admission's bounded local retry now waits, so a producer sizing a
        claim by registered jobs alone can double-claim every slot its
        consumers are already holding.

        ``count() + intent_count()`` is a CONSERVATIVE UPPER BOUND on the
        in-process hold, not an exact sum. Both memberships are
        conditional under the epoch guards: ``mark_claimed`` removes a
        queued entry only when its epoch is not newer than the take's, so
        a delayed stale take can coexist with a newer queued entry
        (double-counting one row across the producer's three-term slot
        expression ``local_queue.qsize() + count() + intent_count()``);
        and ``register`` absorbs only an intent at its own claim epoch, so
        a delayed stale registration can coexist with a newer standing
        intent while the stale attempt unwinds (double-counting one row
        in ``count() + intent_count()`` directly). The direction is safe:
        the one production reader (``producer_loop``'s available-slot
        arithmetic) subtracts the sum, so an over-count only shrinks the
        next claim round, and it self-clears when the stale attempt's
        ``deregister`` / ``resolve_claim`` runs.
        """
        return len(self._claim_intents)

    def occupancy_by_queue(self) -> Mapping[str, int]:
        """Conservative per-routing-queue slot occupancy across all three stages.

        Returns an immutable snapshot maintained across queued claims
        (``_queued``), standing claim intents (``_claim_intents``), and
        registered active jobs (``_by_id``) keyed by each entry's claim-time
        ``routing_queue`` (never ``JobContext.queue``). Because the snapshot
        is replaced atomically on every state change, it is safe to read
        lock-free from both the event-loop thread and the OTel collection
        thread.

        Raises :class:`RuntimeError` if any held slot was recorded without a
        ``routing_queue``, ensuring budgeted dispatch can never silently
        under-count occupancy and over-claim past ``max_concurrency``.
        """
        snapshot, unattributed = self._occupancy_state
        if unattributed > 0:
            raise RuntimeError(
                f"ActiveJobRegistry has {unattributed} slot(s) recorded without a "
                "routing_queue; budgeted occupancy requires every mark_enqueued, "
                "mark_claimed, and register call to pass a non-empty routing_queue"
            )
        return snapshot

    def __len__(self) -> int:
        return len(self._by_id)

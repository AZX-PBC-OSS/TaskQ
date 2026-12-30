"""Per-job execution context for TaskQ actors.

This module defines :class:`JobContext`, the per-job execution state
handed to worker actors. :class:`SubJobEnqueuer` is defined in
:mod:`taskq.client._enqueuer` and imported here for the ``jobs`` field.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import math
import threading
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import IntEnum
from typing import TYPE_CHECKING, Literal, cast
from uuid import UUID

import structlog
from opentelemetry.trace import Span
from pydantic import BaseModel

from taskq._decisions import (
    DecisionAttemptState,
    DecisionCoordinates,
    DecisionReceipt,
    DecisionSink,
)
from taskq._decisions import record_decision as _record_decision
from taskq._json import (
    NUL_JSONB_ERROR,
    _encoded_has_nul,  # pyright: ignore[reportPrivateUsage]  # Why: the byte-level NUL scan runs on the bytes the size check already encoded - a second encode of the same dict to reach a public wrapper would pay the walk the embed exists to avoid.
    check_no_nul_str,
    dumps,
)
from taskq.backend._protocol import JobId
from taskq.exceptions import ProgressTooLarge, ReservationUnavailable, RetryAfter, Snooze
from taskq.progress._buffer import _EncodedProgressData, _PendingPublish
from taskq.progress._publish import _publish_progress_event, _publish_progress_event_coalesced

if TYPE_CHECKING:
    import redis.asyncio as redis_async

    from taskq.client._enqueuer import SubJobEnqueuer
    from taskq.progress._buffer import _ProgressBuffer
    from taskq.settings import WorkerSettings

__all__ = ["CancelOrigin", "ItemOutcomes", "JobContext"]


class CancelOrigin(IntEnum):
    """Who asked for the running attempt's cancellation.

    The terminal routing for a cancelled attempt keys on the ORIGIN, not on
    the exception type (a deploy and an operator cancel both surface as
    ``CancelledError``), so the distinction must come from the row's
    cancel bookkeeping rather than from the raised error's type.

    NONE    , no cancel has been signalled.
    OPERATOR, the row's ``cancel_requested_at`` was observed (the heartbeat
               cancel poll), or the orchestrator's escalation check found
               the row already under an operator cancel.
    SHUTDOWN, the shutdown orchestration (SIGTERM / drain monitor) asked.
    """

    NONE = 0
    OPERATOR = 1
    SHUTDOWN = 2


@dataclass(frozen=True, slots=True)
class ItemOutcomes[T]:
    """The tally of one :meth:`JobContext.for_each` pass over an iterable.

    ``total`` counts the items the pass reached and ``failed`` holds each
    failed item beside the ordinary exception it raised, in item order, so
    a returned tally always satisfies ``total == succeeded + failed_count``
    (a pass that stopped early raised, and raised passes return nothing).
    ``for_each`` logs nothing: reporting and redaction are the caller's.
    """

    total: int
    succeeded: int
    failed: list[tuple[T, Exception]]

    @property
    def failed_count(self) -> int:
        """How many items raised an ordinary exception."""
        return len(self.failed)


# The worker's control-flow signals: the consumer turns them into state
# transitions (``worker/_handlers.py:_dispatch_exception``), so they are the
# job's outcome rather than an item's failure. ``for_each`` re-raises them
# even under ``on_error="collect"``. ``BatchAbortedError`` is deliberately
# absent: it is the domain outcome ``wait_for_batch`` reports, collectable
# like any other item exception.
_CONTROL_FLOW_SIGNALS: tuple[type[BaseException], ...] = (
    Snooze,
    RetryAfter,
    ReservationUnavailable,
)


class _NonAwaitableResultError(TypeError):
    """The per-item callable returned something that cannot be awaited.

    Its own type so the loop can tell a contract violation (which must end
    the pass immediately) from an item's own ``TypeError`` (which is just
    another item failure).
    """


def _normalize_abort_on(abort_on: object) -> tuple[type[BaseException], ...]:
    """Validate and normalise ``abort_on`` into a tuple of exception classes.

    Accepts any :class:`BaseException` subclass so the accepted exception-class
    domain is uniform; non-:class:`Exception` subclasses already bypass the
    ``except Exception`` handler in :func:`_for_each` and propagate natively.
    """
    if isinstance(abort_on, type):
        if not issubclass(abort_on, BaseException):
            raise TypeError(
                "abort_on must be an exception class or tuple of exception classes, "
                f"got non-exception class {abort_on.__name__!r}"
            )
        return (abort_on,)
    if isinstance(abort_on, tuple):
        validated: list[type[BaseException]] = []
        for entry in cast(tuple[object, ...], abort_on):
            if not isinstance(entry, type):
                raise TypeError(
                    "abort_on tuple entries must be exception classes, "
                    f"got {entry!r} ({type(entry).__name__})"
                )
            if not issubclass(entry, BaseException):
                raise TypeError(
                    "abort_on tuple entries must be exception classes, "
                    f"got non-exception class {entry.__name__!r}"
                )
            validated.append(entry)
        return tuple(validated)
    raise TypeError(
        "abort_on must be an exception class or tuple of exception classes, "
        f"got {type(abort_on).__name__}"
    )


async def _for_each[T](
    items: Iterable[T],
    # Callback result is awaited and discarded; T is preserved in ItemOutcomes[T].
    fn: Callable[[T], Awaitable[object]],
    *,
    check_cancelled: Callable[[], None],
    on_error: Literal["collect", "raise"],
    max_failures: int | None,
    abort_on: type[BaseException] | tuple[type[BaseException], ...] = (),
) -> ItemOutcomes[T]:
    """The ``for_each`` loop itself, shared with the testing context mirrors.

    ``check_cancelled`` is the owner's cancellation check, called before
    every item so a cancelled attempt never starts the next one. See
    :meth:`JobContext.for_each` for the public contract.
    """
    # Validated before the first item so a typo'd call fails the same way on
    # an empty iterable as on a full one.
    if on_error not in ("collect", "raise"):
        raise ValueError(f"on_error must be 'collect' or 'raise', got {on_error!r}")
    if max_failures is not None and max_failures < 0:
        raise ValueError(f"max_failures must be non-negative or None, got {max_failures}")
    extra_abort = _normalize_abort_on(abort_on)
    abort_signals = _CONTROL_FLOW_SIGNALS + extra_abort if extra_abort else _CONTROL_FLOW_SIGNALS

    total = 0
    succeeded = 0
    failed: list[tuple[T, Exception]] = []
    for item in items:
        check_cancelled()
        total += 1
        try:
            # The annotation promises an awaitable; the runtime check is what
            # keeps a sync callable from blocking the loop or being silently
            # offloaded, and it is deliberately on the RESULT rather than on
            # the callable, so lambdas, partials and callable objects that
            # return coroutines are accepted.
            call_result = fn(item)
            if not inspect.isawaitable(call_result):
                raise _NonAwaitableResultError(
                    "ctx.for_each requires an async callable returning an awaitable: "
                    f"{fn!r} returned {type(call_result).__name__}. Wrap the synchronous "
                    "work in an async function; for_each never runs it in a thread."
                )
            await call_result
        except _NonAwaitableResultError:
            raise
        except Exception as exc:
            if isinstance(exc, abort_signals):
                raise
            if on_error == "raise":
                raise
            failed.append((item, exc))
            if max_failures is not None and len(failed) > max_failures:
                raise
        else:
            succeeded += 1
    return ItemOutcomes(total=total, succeeded=succeeded, failed=failed)


def _validate_progress_args(
    *,
    step: int | None,
    percent: float | None,
    detail: str | None,
) -> None:
    """Validate scalar ``progress()`` arguments before any buffer or sink mutation.

    Shared between :meth:`JobContext.progress` and the testing subclass so
    the harness rejects the exact same malformed inputs as production.
    """
    # Numeric type-and-finiteness gates first, before any serialization
    # or buffer mutation (the established no-mutation-on-raise contract
    # this call's other guards hold): the buffer's retire protocol keys
    # on ``==`` equality between the pending state and the flushed
    # snapshot, and ``nan != nan`` is True in Python, so a single
    # ``percent=float("nan")`` call would never retire its pending
    # entry - the buffer stays dirty forever and the flush loop
    # re-writes the row every tick for the job's remaining lifetime
    # (unbounded work a one-line actor bug produces). The same gate
    # keeps the wire honest: meteorjson and pydantic both silently
    # serialize a non-finite float as ``null``, so an inf percent would
    # be stored as a null it never declared, and a str percent ("half")
    # coerces onto the Redis event but stores as a string in the row -
    # the two progress surfaces diverging. Rejected at the trust
    # boundary instead, the settings.py ``_finite_float`` hook's rule
    # (finiteness only; no range: a percent of 150.0 stays legal, range
    # is the actor's semantics) applied at the runtime gate.
    if percent is not None:
        # The isinstance checks look unnecessary to a type checker
        # because the annotations say float | None - actor code is
        # under no such discipline at runtime, and the confused types
        # are exactly what this gate exists for (see the tests that
        # feed a str percent through the real path).
        if isinstance(percent, bool) or not isinstance(  # pyright: ignore[reportUnnecessaryIsInstance]
            percent, (int, float)
        ):
            raise TypeError(f"percent must be a number, got {type(percent).__name__}")
        if not math.isfinite(percent):
            raise ValueError(f"percent must be a finite number, got {percent!r}")
    if step is not None and (isinstance(step, bool) or not isinstance(step, int)):  # pyright: ignore[reportUnnecessaryIsInstance]
        # An int on the wire (``ProgressEvent.step: int | None``); a
        # non-int step would pass the buffer and then fail the
        # publish's pydantic validation downstream (the event silently
        # dropped, a progress-publish-failure logged per call) while
        # the flush still stores the junk - refused here instead.
        raise TypeError(f"step must be an int, got {type(step).__name__}")
    if detail is not None and not isinstance(detail, str):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise TypeError(f"detail must be a str, got {type(detail).__name__}")


_log: structlog.stdlib.BoundLogger = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class JobContext[P: BaseModel]:
    """Per-job execution context handed to worker actors.

    The ``cancel_event`` field is a plain :class:`asyncio.Event`, never
    wrapped in a cancel scope or :class:`asyncio.TaskGroup` (
    PEP 789 mitigation). The consumer constructs a fresh event per
    attempt; the cancel-poll hook sets it on phase 1; user actor code
    polls :attr:`cancellation_requested` or awaits ``cancel_event.wait()``.

    ``payload`` is typed as the actor's payload model ``P``. The worker
    consumer validates the raw ``dict[str, object]`` payload from the
    JobRow against ``actor_ref.payload_type`` before constructing the
    context, so handlers see a fully-validated Pydantic instance.

    ``jobs`` provides :class:`SubJobEnqueuer` for enqueuing sub-jobs
    from within the actor body. The enqueuer resolves the database
    connection via LOOP-scope DI → worker-pool fallback.

    ``snooze_count`` is the job row's count of completed non-consuming
    deferrals (:class:`~taskq.exceptions.Snooze` /
    :meth:`RetryAfter<taskq.exceptions.RetryAfter>` with
    ``consume_budget=False``) at dispatch time. Such a deferral refunds
    the claim's attempt increment, so ``attempt`` alone cannot count
    snooze cycles, an actor that wants to snooze N times and then
    succeed keys off ``snooze_count``, not off ``attempt``.

    ``parent_id`` and ``root_job_id`` are the job's fan-out lineage: its
    immediate parent's row id, and the root ancestor of the tree it belongs
    to. Both are ``None`` for a standalone job, ``root_job_id`` is also
    ``None`` for a root job (it has no ancestor) and for a legacy child whose
    root predates the stamp. The values come from the row itself — the
    worker's :func:`~taskq.client._enqueuer.resolve_job_lineage` refuses to
    infer a root from ``parent_id`` alone.

    ``queue`` is the job's recorded placement label (``jobs.queue``), not the
    live effective route when a durable ``queue_override`` or a moved actor
    routes the job elsewhere.
    """

    job_id: UUID
    actor: str
    queue: str
    attempt: int
    # The non-saturating claim-identity fence, the row's claim_epoch at
    # dispatch: the displayed attempt counter saturates at the smallint
    # ceiling, so a reclaim plus a redispatch there would hand a stale
    # handler and the live one the same (worker, attempt) pair. The
    # backend's terminal writes fence on this epoch beside attempt; the
    # shutdown release threads it from here.
    claim_epoch: int
    """Non-saturating claim identity for this attempt, fenced beside ``attempt``."""
    worker_id: UUID
    payload: P
    jobs: SubJobEnqueuer
    log: structlog.stdlib.BoundLogger
    snooze_count: int = 0
    span: Span | None = None
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    # After the established public constructor fields and before private worker
    # wiring: positional span/cancel_event callers keep their meaning.
    parent_id: JobId | None = None
    root_job_id: JobId | None = None
    _abort_requested: threading.Event = field(default_factory=threading.Event)
    _cancel_origin: CancelOrigin = CancelOrigin.NONE
    _cancel_reason: str | None = None
    _cancel_principal: str | None = None
    _progress_buffers: dict[UUID, _ProgressBuffer] | None = None
    _redis_client: redis_async.Redis | None = None  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; type arg cannot be supplied without a stubs update.
    _worker_settings: WorkerSettings | None = None
    _pending_publish_tasks: set[asyncio.Task[None]] | None = None
    _progress_dropped_notice: threading.Event = field(default_factory=threading.Event)
    _sync_actor_task: asyncio.Task[object] | None = None
    _tx_unwind_task: asyncio.Task[object] | None = None
    _actor_body_task: asyncio.Task[object] | None = None
    _actor_body_finished_at: float | None = None
    _actor_body_outcome: tuple[object, BaseException | None] | None = None
    _tx_rollback_collision_window: bool = False
    _progress_dirty_event: asyncio.Event | None = None
    _progress_event_loop: asyncio.AbstractEventLoop | None = None
    #: The live lookup for the client progress publishes through, when the
    #: worker owns one (the credential reload swaps and closes
    #: ``WorkerDeps.redis_client`` while the body runs, so a client captured at
    #: dispatch time can be a closing one). ``None`` means the context has no
    #: such owner: ``_redis_client`` is then the whole answer. Later private
    #: fields append after it, keeping every earlier field's positional slot.
    _redis_client_getter: Callable[[], redis_async.Redis | None] | None = field(
        default=None, repr=False, compare=False
    )
    #: The durable decision sink wired by the worker (or in-memory backend);
    #: ``None`` on an unwired test context, where valid decisions return a
    #: ``DecisionReceipt(persisted=False, dropped_reason="no_sink")``.
    _decision_sink: DecisionSink | None = None
    #: Per-attempt actor decision counter and once-per-attempt notice latches.
    #: Constructed per context (per attempt), never shared across worker slots.
    _decision_state: DecisionAttemptState = field(default_factory=DecisionAttemptState)

    @property
    def cancellation_requested(self) -> bool:
        """Whether cancellation has been requested for this attempt."""
        return self.cancel_event.is_set()

    def _live_redis_client(self) -> redis_async.Redis | None:  # type: ignore[type-arg]  # Why: redis-py stubs expose Redis as an unparameterised generic; type arg cannot be supplied without a stubs update.
        """The Redis client progress publishes through right now.

        Resolved per publish, never cached: the worker's credential reload
        swaps ``WorkerDeps.redis_client`` and closes the client it replaced,
        so a context that captured the dispatch-time client would publish to
        a closed one for the rest of the body.
        """
        if self._redis_client_getter is not None:
            return self._redis_client_getter()
        return self._redis_client

    @property
    def cancel_origin(self) -> CancelOrigin:
        """Who asked for this attempt's cancellation.

        Read it alongside :attr:`cancellation_requested` when the two
        answers differ in what the actor should do: on a shutdown
        (:attr:`CancelOrigin.SHUTDOWN`) the attempt is released back to the
        fleet without a failed outcome (the spent claim increment stands), so an actor that can checkpoint
        should prefer to stash progress and raise rather than return a
        partial result; on an operator cancel
        (:attr:`CancelOrigin.OPERATOR`) the job terminalises, so returning
        the partial result is the only way to keep it.
        """
        return self._cancel_origin

    @property
    def cancel_reason(self) -> str | None:
        """The operator's stated reason for an operator cancel, ``None``
        otherwise (a shutdown and an un-cancelled attempt both carry no
        reason). Operator metadata only: it is stamped on the operator
        cancel path, never by a shutdown or by actor code."""
        return self._cancel_reason

    @property
    def cancel_principal(self) -> str | None:
        """Who asked for an operator cancel, ``None`` otherwise — the
        companion of :attr:`cancel_reason`."""
        return self._cancel_principal

    def _set_cancel_metadata(self, *, reason: str | None, principal: str | None) -> None:
        """Stamp the operator cancel metadata (the reason and the
        principal), called by the cancel controller alongside the origin
        stamp and ``cancel_event.set()``, never by actor code. Latest write
        wins, so metadata arriving after the origin is still observed.

        ``object.__setattr__`` because the dataclass is frozen: the metadata
        is process state that arrives after construction, exactly as the
        origin stamp does."""
        object.__setattr__(self, "_cancel_reason", reason)
        object.__setattr__(self, "_cancel_principal", principal)

    def _set_cancel_origin(self, origin: CancelOrigin) -> None:
        """Stamp the cancel origin. Called by the cancel controller and the
        shutdown orchestrator alongside ``cancel_event.set()``, never by
        actor code.

        ``object.__setattr__`` because the dataclass is frozen: the origin
        is process state that arrives after construction (the registry
        entry's), exactly as the ``cancel_event``/``_abort_requested``
        fields mutate through their own methods rather than assignment.
        """
        object.__setattr__(self, "_cancel_origin", origin)

    def _set_sync_actor_task(self, task: asyncio.Task[object]) -> None:
        """Record the sync actor's exit-tracking handle (executor-thread task or
        isolated kill-and-reap task). Called by the dispatch layer when a sync
        actor's body starts or enters isolated kill-and-reap, never by actor code.

        For an in-process sync actor, a shutdown's ``task.cancel()`` cancels the
        *await* on the thread, never the thread itself; for an ``@actor(isolate=True)``
        sync actor, cancellation starts a bounded kill-and-reap task for the
        offending child process group. The consumer's shutdown arm parks on this
        handle, bounded by the remaining termination budget, before releasing the
        row so the row is not re-claimed while the underlying thread or child
        process is still running, and holds the release back when it has not
        exited in time. ``object.__setattr__`` because the dataclass is frozen;
        the handle is dispatch state that arrives after construction, exactly as
        the origin stamp does.
        """
        object.__setattr__(self, "_sync_actor_task", task)

    def _set_tx_unwind_task(self, task: asyncio.Task[object]) -> None:
        """Record the transactional path's tx task while it unwinds a
        cancellation. Called by the transactional consumer on the cancel
        path, never by actor code.

        The tx task unwinds asynchronously after ``tx_task.cancel()``:
        savepoint rollback, the enclosing transaction's rollback, and the
        release write must not land while that unwind is still in flight
        : the consumer's shutdown arm parks on this handle, bounded,
        before releasing the row. ``object.__setattr__`` because the
        dataclass is frozen; the handle is consumer state that arrives
        after construction.
        """
        object.__setattr__(self, "_tx_unwind_task", task)

    def _set_actor_body_task(self, task: asyncio.Task[object]) -> None:
        """Record the deadline-enforced actor body task. Called by the
        start_to_close enforcement (the consumer's deadline helper) when
        the body runs in its own task, never by actor code.

        The start_to_close machinery runs the body in a task so the
        deadline can win over whatever the body does after expiry (a
        cancellation-absorbing return, a hostile ``finally``). The task
        then unwinds ASYNCHRONOUSLY, exactly like a sync actor's executor
        thread: the consumer's cancel arm and the timeout handler's
        re-pend park on this handle, bounded, before releasing the row,
        and a body still unwinding at the window's expiry holds the
        release behind the exit window. ``object.__setattr__`` because the
        dataclass is frozen; the handle is consumer state that arrives
        after construction, exactly as the other two handles do.
        """
        object.__setattr__(self, "_actor_body_task", task)

    def _record_actor_body_finished_at(self, when: float) -> None:
        """Record the actor body's real finish time on the event loop's
        monotonic clock, keeping the earliest stamp. The start_to_close
        enforcement and the sync dispatch's executor thread are the
        writers, never actor code. The rescue must judge the body by when
        it finished, not by when the enforcement's continuation resumed:
        a loop stall between the two is the runner's latency. The
        enforcement resets the stamp before arming.
        ``object.__setattr__`` because the dataclass is frozen.
        """
        if self._actor_body_finished_at is None or when < self._actor_body_finished_at:
            object.__setattr__(self, "_actor_body_finished_at", when)

    def _record_actor_body_outcome(self, value: object, exc: BaseException | None) -> None:
        """Record the actor body's own outcome: the returned value, or the
        exception it raised, with the sync thread's ``SystemExit`` already
        carried. The sync dispatch's thread body and the enforcement's
        body frame are the writers; both record before their finish
        stamp, never actor code. The rescue reads this record when the
        deadline's cancel landed on a body task that had already
        finished, where the task's own ``result()`` is a CancelledError.
        Earliest-wins (only when unset), so the thread's in-time record
        survives the deadline's later cancellation of the async frame.
        The context is per attempt and the enforcement resets the record
        with the stamp before arming. ``object.__setattr__`` because the
        dataclass is frozen.
        """
        if self._actor_body_outcome is None:
            object.__setattr__(self, "_actor_body_outcome", (value, exc))

    def _reset_actor_body_attempt_record(self) -> None:
        """Clear the body's finish stamp and outcome record. Called by
        the start_to_close enforcement before arming a fresh deadline,
        never by actor code. The context is per attempt; the reset makes
        that guarantee explicit. ``object.__setattr__`` because the
        dataclass is frozen.
        """
        object.__setattr__(self, "_actor_body_finished_at", None)
        object.__setattr__(self, "_actor_body_outcome", None)

    def _set_tx_rollback_collision_window(self) -> None:
        """Stamp the tx path's rollback-collision window as OPEN. Called by
        the start_to_close enforcement on the transactional path at the
        moment the deadline's marker starts propagating toward the
        transaction ``__aexit__``, never by actor code.

        While the marker is the exception in flight through the
        transaction ``__aexit__``, the ``__aexit__``'s own ROLLBACK is the
        only statement the tx path issues on the SHARED connection: any
        ``InterfaceError`` that reaches the transactional consumer's
        capture boundary in this window is necessarily that ROLLBACK
        colliding with a body-owned statement still in flight on the
        connection (a hostile unwind holding it past the exit-wait
        budget), never the body's own -- the body's exceptions are
        confined to its detached task and cannot cross the boundary once
        the deadline has fired. The boundary re-labels exactly that
        collision to the truthful ``TimeoutError`` and clears the stamp,
        so a genuine body-caused ``InterfaceError`` (the body finishing
        before the deadline, its own exception surfacing through
        ``body_task.result()``) never reaches a stamped window and is
        never laundered. ``object.__setattr__`` because the dataclass is
        frozen; the stamp is consumer state that arrives after
        construction, exactly as the task handles do.
        """
        object.__setattr__(self, "_tx_rollback_collision_window", True)

    def _take_tx_rollback_collision_window(self) -> bool:
        """Return whether the rollback-collision window was open, closing
        it as a side effect. Called by the transactional consumer's capture
        boundary (see :meth:`_set_tx_rollback_collision_window`), never by
        actor code.

        Closing on read keeps the translation one-shot: a window stamp can
        justify exactly one re-label, the one collision the stamping
        enforcement could attest to, so nothing downstream of the boundary
        can ever lean on a stale stamp.
        """
        was_open = self._tx_rollback_collision_window
        if was_open:
            object.__setattr__(self, "_tx_rollback_collision_window", False)
        return was_open

    async def record_decision(
        self,
        name: str,
        outcome: str,
        *,
        reason: str | None = None,
        alternatives: Sequence[str] | None = None,
        # jsonb/BaseModel boundary: redacted detail normalized to bounded jsonb.
        data: Mapping[str, object] | BaseModel | None = None,
        correlation_key: str | None = None,
    ) -> DecisionReceipt:
        """Record one structured, redacted decision for this attempt.

        Persists a version-1 envelope to ``job_events`` (``kind='decision'``)
        when a decision sink is wired. Arguments are validated and bounded
        before any persistence attempt, so malformed input raises
        :class:`ValueError` / :class:`TypeError` immediately even on an
        unwired context. At most 64 actor-emitted decisions are persisted per
        attempt; later calls return
        ``DecisionReceipt(persisted=False, dropped_reason="attempt_limit_exceeded")``.
        Sink failures never fail the actor: they log a classified warning,
        bump ``taskq.decision.persist_failures``, and return
        ``DecisionReceipt(persisted=False, error_class=...)``.
        """
        return await _record_decision(
            sink=self._decision_sink,
            state=self._decision_state,
            log=self.log,
            coordinates=DecisionCoordinates(
                job_id=JobId(self.job_id),
                attempt=self.attempt,
                claim_epoch=self.claim_epoch,
            ),
            name=name,
            outcome=outcome,
            reason=reason,
            alternatives=alternatives,
            data=data,
            correlation_key=correlation_key,
        )

    def check_cancelled(self) -> None:
        """Raise :class:`asyncio.CancelledError` when cancellation was requested.

        A cooperative check for async actor code between cancellable steps;
        sync actors poll :meth:`should_abort` instead.
        """
        if self.cancel_event.is_set():
            raise asyncio.CancelledError

    def should_abort(self) -> bool:
        """Synchronous cancellation check for sync actors (thread-safe).

        Sync actors cannot ``await`` the async :attr:`cancel_event`, so
        they poll this method cooperatively. The cancel controller sets
        the underlying :class:`threading.Event` during phase 1.

        Returns:
            ``True`` when cancellation has been requested, the sync
            actor should return or raise immediately.
        """
        return self._abort_requested.is_set()

    async def for_each[T](
        self,
        items: Iterable[T],
        # Callback result is awaited and discarded; T is preserved in ItemOutcomes[T].
        fn: Callable[[T], Awaitable[object]],
        *,
        on_error: Literal["collect", "raise"] = "collect",
        max_failures: int | None = None,
        abort_on: type[BaseException] | tuple[type[BaseException], ...] = (),
    ) -> ItemOutcomes[T]:
        """Run *fn* over *items* one at a time, isolating each item's failure.

        The per-item fault doctrine of a fan-out actor: one unreadable item
        must never fail the whole run. An ordinary exception raised by *fn*
        is recorded on the returned :class:`ItemOutcomes` and the next item
        still runs. Items are awaited sequentially in iteration order on the
        caller's task: no concurrency, no thread offload.

        Control-flow signals are never collected. ``asyncio.CancelledError``
        (and every other :class:`BaseException`) propagates untouched, as do
        the worker's scheduling signals :class:`~taskq.exceptions.Snooze`,
        :class:`~taskq.exceptions.RetryAfter` and
        :class:`~taskq.exceptions.ReservationUnavailable`: raising one ends
        the pass so the consumer applies the state transition instead of the
        actor reporting a run of item failures. Exceptions matching
        *abort_on* follow the same immediate-propagation path, letting a
        run-level fault (such as an auth failure or upstream outage) fail or
        retry the whole job instead of being collected per item. Cancellation
        is checked before every item, so a cancelled attempt stops without
        starting the next.

        Args:
            items: Items to process, consumed once, lazily.
            fn: Async callable run per item; its awaited result is
                discarded. A non-awaitable result raises
                :class:`TypeError` naming this call: synchronous work is never
                offloaded to a thread (that would block the loop or silently
                thread a job the actor did not ask for).
            on_error: ``"collect"`` records a failure and continues;
                ``"raise"`` re-raises the first failure immediately.
            max_failures: Stop and re-raise once the number of failed items
                exceeds this bound, counting ordinary item exceptions only.
                ``None``, the default, never stops early.
            abort_on: Exception class or tuple of exception classes that
                always end the pass and re-raise immediately (matching
                subclasses via ``isinstance``), without recording the item in
                :attr:`ItemOutcomes.failed` or starting later items. This
                filters raised exceptions and is separate from cancellation
                polling (:attr:`cancellation_requested` /
                :meth:`should_abort`). Built-in control-flow signals and
                :class:`BaseException` subclasses always propagate regardless
                of this setting. Defaults to ``()``.

        Returns:
            The pass's tally. A pass that stops early raised instead of
            returning: the exception carries the outcome.

        Raises:
            ValueError: *on_error* is neither ``"collect"`` nor ``"raise"``,
                or *max_failures* is negative. Raised before any item runs.
            TypeError: *abort_on* is not an exception class or tuple of
                exception classes (raised before any item runs), or *fn*
                returned a non-awaitable.
        """
        return await _for_each(
            items,
            fn,
            check_cancelled=self.check_cancelled,
            on_error=on_error,
            max_failures=max_failures,
            abort_on=abort_on,
        )

    async def progress(
        self,
        *,
        step: int | None = None,
        percent: float | None = None,
        detail: str | None = None,
        # jsonb boundary: arbitrary optional JSON data; the runtime requires a dict with str keys.
        data: dict[str, object] | None = None,
    ) -> None:
        """Report incremental progress for this job.

        Updates the in-memory coalesce buffer synchronously, then schedules a
        best-effort ``kind="progress"`` Redis publish as a background task
        when a client is connected, this call never blocks on the network.
        Raises :class:`~taskq.exceptions.ProgressTooLarge` if the serialised
        ``data`` payload exceeds ``WorkerSettings.progress_data_max_bytes``.

        All arguments are optional and merged last-writer-wins into the
        accumulated ``pending_state``. Intermediate calls between flush
        ticks are coalesced: only the latest value for each field
        reaches Postgres. ``seq`` is strictly monotone across calls.

        ``data`` must have ``str`` dict keys (nested too): the size check
        and the PG flush serialize it directly, and a non-``str`` key
        raises ``TypeError`` (JSON and ``jsonb`` cannot carry non-string
        keys; silent coercion would corrupt the round-trip).

        When no progress buffers are wired into this context (direct
        actor testing, a miswired context), the call, the Redis publish
        included, is a deliberate no-op; the first such dropped call
        emits one debug-level notice so the no-op is discoverable, and
        later calls stay silent.

        The Redis publish is genuinely fire-and-forget: it may complete out
        of order relative to other in-flight publishes for the same job.
        Consumers reading the SSE/pub-sub stream discard a ``progress``
        event whose ``seq`` is not greater than the last one seen, while a
        terminal state change at that cursor remains deliverable (see
        :mod:`taskq.web.progress`), so out-of-order or dropped publishes
        never corrupt displayed state, the buffer mutation above (and the
        eventual Postgres flush) is the durable source of truth. Failures
        publishing to Redis are logged and recorded as a metric, never
        raised here.

        The publish is also COALESCED when a shared publish-task set is
        wired: at most one publish per job is in flight at a time, and a
        call landing while one is running only latches its event for the
        in-flight task to re-publish when its round trip lands. A trailing
        call is never lost (it publishes directly or through the latch);
        intermediate calls while the gate is busy reach subscribers only as
        the latched latest event. See
        :func:`taskq.progress._publish._publish_progress_event_coalesced`
        for the full residual.

        The Redis client is resolved through :meth:`_live_redis_client` on
        every call, including the in-flight task's latched drain: a
        credential reload that swaps ``WorkerDeps.redis_client`` mid-body
        redirects the next publish instead of writing to the closed client.
        """
        _validate_progress_args(step=step, percent=percent, detail=detail)

        data_json: bytes | None = None
        if (data is not None or detail is not None) and self._worker_settings is not None:
            # Essential serialization, not redundant with the publish
            # path's ``model_dump_json``: this is the only
            # ``progress_data_max_bytes`` enforcement in the codebase, and it
            # must raise ``ProgressTooLarge`` synchronously to the actor
            # before the oversized dict enters the coalesce buffer (and from
            # there the durable PG jsonb). ``_publish_progress_event`` is
            # fire-and-forget, a failure there is logged, never raised, so
            # the cap cannot move below this call; and pydantic cannot reuse
            # pre-serialized bytes for the event's ``data`` field (a
            # ``Json[dict]``-typed field rejects dict construction outright
            # and would change the wire format; verified against pydantic
            # 2.13). The double serialization of ``data`` (here + the event
            # dump) is therefore the price of the synchronous-raise contract.
            # The flush is not a third: the bytes measured here travel with
            # the dict on the buffer and are bound to the jsonb parameter
            # as-is.
            if data is not None:
                data_json = dumps(data)
                limit = self._worker_settings.progress_data_max_bytes
                if len(data_json) > limit:
                    raise ProgressTooLarge(limit=limit, actual=len(data_json))
                # The jsonb NUL guard at the caller-supplied door, on the
                # bytes already encoded above (no second walk): a NUL
                # anywhere in ``data`` is refused here exactly as the
                # enqueue door refuses it in a payload, because downstream
                # it is the same permanent jsonb defect - the flush's own
                # guard would only skip the row (and re-log the error every
                # tick forever, the actor none the wiser), the durable
                # progress never landing. Refusal at the call is the
                # actor-visible failure; the flush guard stays as the
                # defense-in-depth for direct buffer writers.
                if _encoded_has_nul(data_json):
                    raise ValueError(NUL_JSONB_ERROR)
            if detail is not None:
                # The detail string passes through the same publish-time
                # serialization ``data`` does: an unencodable detail (a lone
                # surrogate) raises to the actor here, before it enters the
                # coalesce buffer and detonates at the durable write as a
                # failure no terminal-write classification answers for. The
                # settings-wiring condition is the data guard's own: an
                # unwired context (direct actor testing) falls through to
                # the write boundary, which escapes the unencodable form
                # instead of stranding the job.
                detail_json = dumps(detail)
                # The same bound ``data`` obeys, measured the same way
                # (serialized bytes): a detail is unbounded today, and the
                # coalesce buffer holds the latest value only, so a
                # multi-megabyte detail would ride every flush and toast the
                # jobs row's progress_state jsonb at actor call rate.
                detail_limit = self._worker_settings.progress_data_max_bytes
                if len(detail_json) > detail_limit:
                    raise ProgressTooLarge(limit=detail_limit, actual=len(detail_json))
                # Caller-supplied text: refused at the door (the enqueue
                # door's contract), never escaped - the derived-text escape
                # (sanitize_nul_str) is for text the worker produced, and a
                # NUL in a detail the actor chose is a data defect the
                # actor must see.
                check_no_nul_str(detail, what="detail")

        if self._progress_buffers is None:
            # No coalesce buffer wired, so this call, publish included ,
            # is a deliberate no-op. The first dropped call reports itself
            # at debug level so a silent no-op is discoverable; the
            # once-latch keeps a tight progress loop from emitting one
            # log line per dropped call.
            if not self._progress_dropped_notice.is_set():
                self._progress_dropped_notice.set()
                self.log.debug("progress-dropped-no-buffer", kind="progress_dropped")
            return

        buffer = self._progress_buffers.get(self.job_id)
        if buffer is None or buffer.attempt != self.attempt:
            # Epoch-fenced read: the buffer at the
            # key is per-attempt, and a same-worker re-claim of the job
            # seeds a new buffer at the same key while this stale
            # attempt's context still exists. A stale ctx must neither
            # mix its progress state into the live attempt's buffer nor
            # consume the live attempt's seq: the epoch conjunct no-ops
            # the call instead, the same fail-closed shape the flush
            # gate's per-row attempt fence applies. An unseeded buffer
            # (attempt 0) matches only an attempt-0 context, the direct
            # test-construction pair.
            return

        buffer.pending_seq_delta += 1
        if step is not None:
            buffer.pending_state["step"] = step
        if percent is not None:
            buffer.pending_state["percent"] = percent
        if detail is not None:
            buffer.pending_state["detail"] = detail
        if data is not None:
            buffer.pending_state["data"] = data
            buffer.encoded_data = (
                _EncodedProgressData(source=data, json=data_json) if data_json is not None else None
            )
        buffer.dirty = True
        if self._progress_dirty_event is not None:
            # Sync actors run this coroutine on a temporary loop in their
            # executor thread; setting the event there would schedule its
            # waiter's Future on the worker loop non-thread-safely.
            worker_loop = self._progress_event_loop
            if worker_loop is not None and asyncio.get_running_loop() is not worker_loop:
                with contextlib.suppress(RuntimeError):
                    worker_loop.call_soon_threadsafe(self._progress_dirty_event.set)
            else:
                self._progress_dirty_event.set()

        seq = buffer.base_seq + buffer.pending_seq_delta

        redis_client = self._live_redis_client()
        if redis_client is not None and self._worker_settings is not None:
            if self._pending_publish_tasks is not None:
                # The in-flight gate: at most one publish task per job at a
                # time. An uncoalesced publish per call is one Redis round
                # trip per progress call, call rate; a second concurrent
                # publish could not land before the in-flight one anyway
                # (consumers discard a stale seq), so a call racing a
                # running publish only latches its event on the buffer and
                # the running task re-publishes the latch when its round
                # trip lands. The latch is what keeps the final publish of
                # a job from being lost: a trailing call either publishes
                # directly (gate free) or is drained by the in-flight task
                # before it releases the gate. Residual, mirrored in
                # _publish_progress_event_coalesced: intermediate events
                # are skipped while the gate is busy, and a task cancelled
                # at shutdown abandons its latch; the terminal
                # state-change publish and the Postgres flush carry the
                # final state regardless.
                if buffer.publish_in_flight:
                    buffer.pending_publish = _PendingPublish(
                        step=step,
                        percent=percent,
                        detail=detail,
                        data=data,
                        seq=seq,
                    )
                    return
                buffer.publish_in_flight = True
                task = asyncio.create_task(
                    _publish_progress_event_coalesced(
                        redis_client,
                        self._worker_settings,
                        self.actor,
                        self.job_id,
                        buffer,
                        parent_id=self.parent_id,
                        root_job_id=self.root_job_id,
                        step=step,
                        percent=percent,
                        detail=detail,
                        data=data,
                        seq=seq,
                        redis_client_getter=self._redis_client_getter,
                    ),
                    name=f"taskq-progress-publish-{self.job_id}",
                )
                self._pending_publish_tasks.add(task)
                task.add_done_callback(self._pending_publish_tasks.discard)
            else:
                # No shared task set to hold a reference (e.g. a caller
                # constructing JobContext directly without a WorkerDeps) ,
                # fall back to awaiting inline rather than risking the
                # scheduled task being garbage-collected mid-publish. The
                # gate does not apply here: the inline await runs each
                # publish to completion before the next progress call can
                # start, so no second publish can ever race one.
                coro = _publish_progress_event(
                    redis_client,
                    self._worker_settings,
                    self.actor,
                    self.job_id,
                    parent_id=self.parent_id,
                    root_job_id=self.root_job_id,
                    step=step,
                    percent=percent,
                    detail=detail,
                    data=data,
                    seq=seq,
                )
                await coro

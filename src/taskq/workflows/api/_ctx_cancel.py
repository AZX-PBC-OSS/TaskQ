"""Workflow step cancellation state observed through
:class:`~taskq.workflows.api._ctx.StepContext`, backed by a single shared
carrier across fleet workers and direct runner invocations.

ONE CARRIER, TWO PRODUCERS. The body never learns who holds the pen:

* **fleet** — the worker's own
  :class:`~taskq.context.JobContext` is the carrier. The dispatch
  registers it in ``deps.active_jobs``, so the shutdown orchestrator,
  the isolate path and the cancel controller mutate ITS
  ``cancel_event``/origin/metadata; threading that same object into the
  context is what makes a mid-body transition visible without the
  context being rebuilt;
* **direct door** — ``FlowRunner``/``run(...)`` have no worker behind
  them, so they default to an unset event and
  :attr:`~taskq.context.CancelOrigin.NONE`, and an embedder (or a test)
  that needs to drive cancellation supplies a :class:`CancelState` of
  its own.

The reads are LIVE, never snapshotted: :class:`~taskq.workflows.api._ctx.
StepContext` is ``frozen=True, slots=True`` yet every cancellation
member reads through to the carrier, so ``NONE → SHUTDOWN → OPERATOR``
and late-arriving operator metadata are observed the instant the
carrier is stamped.
"""

from __future__ import annotations

import asyncio
from typing import Protocol, runtime_checkable

from taskq.context import CancelOrigin

__all__ = ["BodyTaskCarrier", "CancelCarrier", "CancelOps", "CancelState"]


class CancelCarrier(Protocol):
    """The live cancel state a context observes.

    Implemented by the worker's ``JobContext`` on the fleet path and by
    :class:`CancelState` on the direct door. Read-only by contract: the
    WRITERS are the designated owner (the worker's cancel controller and
    shutdown orchestration; the embedder's own carrier), never body code.
    """

    @property
    def cancel_event(self) -> asyncio.Event: ...

    @property
    def cancel_origin(self) -> CancelOrigin: ...

    @property
    def cancel_reason(self) -> str | None: ...

    @property
    def cancel_principal(self) -> str | None: ...


@runtime_checkable
class BodyTaskCarrier(Protocol):
    """The enforcement's optional detached-body write seam.

    The worker's JobContext exposes it for the dispatch's shutdown hold.
    Direct-door carriers need only the cancellation reads above.
    """

    def _set_actor_body_task(self, task: asyncio.Task[object]) -> None: ...


class CancelState:
    """A mutable cancel carrier for the direct door and embedders.

    The fleet's carrier is the worker's ``JobContext``; a
    ``FlowRunner``/``run(...)`` caller has no worker, so it either takes
    the context's default (an unset event, ``CancelOrigin.NONE``) or
    passes one of these to :class:`~taskq.workflows.api._runner.
    FlowRunner` and calls :meth:`request_cancel` to signal the bodies it
    is driving.

    ``request_cancel`` stamps the origin and the operator metadata
    BEFORE it sets the event: a body woken by
    :meth:`~taskq.workflows.api._ctx_cancel.CancelOps.wait_cancelled`
    therefore always reads a coherent state (the origin it wakes with is
    the one that signalled it). ``request_cancel`` is repeatable, refuses
    ``CancelOrigin.NONE``, and never downgrades an operator origin to a later
    shutdown signal.

    Direct injection is an observation interface, not the durable operator
    verb: it does not flip the run root, write a cancel request, or invoke
    the worker's shutdown release. An embedder that needs the operator's
    terminal verdict must call ``cancel_workflow_run`` for the durable request
    and signal the context to wake the direct body.
    """

    __slots__ = ("_event", "_origin", "_principal", "_reason")

    def __init__(self) -> None:
        self._event = asyncio.Event()
        self._origin = CancelOrigin.NONE
        self._reason: str | None = None
        self._principal: str | None = None

    @property
    def cancel_event(self) -> asyncio.Event:
        return self._event

    @property
    def cancel_origin(self) -> CancelOrigin:
        return self._origin

    @property
    def cancel_reason(self) -> str | None:
        return self._reason

    @property
    def cancel_principal(self) -> str | None:
        return self._principal

    def request_cancel(
        self,
        origin: CancelOrigin,
        *,
        reason: str | None = None,
        principal: str | None = None,
    ) -> None:
        """Signal cancellation with *origin* (``SHUTDOWN`` for a drain,
        ``OPERATOR`` for an operator cancel), optionally carrying the
        operator's *reason* and *principal*. Repeatable: a shutdown can
        escalate to an operator cancel, and later operator metadata can
        replace earlier metadata. An operator cancel is never downgraded
        by a later shutdown signal; its origin and metadata survive.

        ``CancelOrigin.NONE`` is refused: a set event with no origin
        would tell a body "cancelled, by nobody", a state no real cancel
        path produces.
        """
        if origin is CancelOrigin.NONE:
            raise ValueError(
                "request_cancel needs the origin that asked for the cancellation "
                "(SHUTDOWN or OPERATOR); NONE means no cancel was signalled"
            )
        if self._origin is CancelOrigin.OPERATOR and origin is CancelOrigin.SHUTDOWN:
            # Match the worker's writers: the operator's terminal verdict
            # outranks a deploy's resumable interruption, whichever arrives
            # later. Keep the operator metadata coherent with that verdict.
            self._event.set()
            return
        self._origin = origin
        # Reason and principal describe the operator's request only. A
        # shutdown carries no such record on the fleet carrier; accepting
        # metadata here must not invent one on the direct door.
        self._reason = reason if origin is CancelOrigin.OPERATOR else None
        self._principal = principal if origin is CancelOrigin.OPERATOR else None
        self._event.set()


class CancelHost(Protocol):
    """The context surface the cancellation machinery reads (the fields
    live on the context, the machinery here)."""

    _cancel: CancelCarrier


def _require_origin(carrier: CancelCarrier) -> CancelOrigin:
    """The carrier's origin, refusing the impossible "cancelled, by nobody".

    ``cancel_event`` is public and mutable so step bodies can compose on it, so
    a raw ``set()`` can bypass every designated writer. A set event beside
    ``CancelOrigin.NONE`` is a state no cancel path produces; reporting it as
    an origin would let a body unwind on a signal nobody owns. Fail loudly.
    """
    origin = carrier.cancel_origin
    if origin is CancelOrigin.NONE and carrier.cancel_event.is_set():
        raise RuntimeError(
            "cancel_event was set without an origin: only the designated writers "
            "(CancelState.request_cancel, the worker's cancel controller, the shutdown "
            "orchestration) may signal cancellation"
        )
    return origin


class CancelOps(CancelHost):
    """The context's cancellation mixin — the live cancel state a body
    observes."""

    __slots__ = ()

    # The carrier's declaration (the mixin's typed face — the field lives
    # on StepContext; every read below goes through it live).
    _cancel: CancelCarrier

    @property
    def cancel_event(self) -> asyncio.Event:
        """The live cancellation event, set the moment a shutdown, an
        isolate or an operator cancel reaches this attempt.

        Read-only by contract: await it (``await ctx.cancel_event.wait()``,
        or hand it to ``asyncio.wait``/``TaskGroup``) but never set it. The
        writers are the designated owners: the worker's cancel controller and
        shutdown orchestration on the fleet path, and
        ``CancelState.request_cancel`` on the direct door. They stamp the origin
        before the event. A
        body-set event bypasses them and leaves the attempt cancelled by
        nobody, which :attr:`cancel_origin` and :meth:`wait_cancelled` refuse
        with ``RuntimeError`` rather than reporting as a real cancel.
        """
        return self._cancel.cancel_event

    @property
    def cancellation_requested(self) -> bool:
        """Whether cancellation has been signalled for this attempt (the
        live read of :attr:`cancel_event`)."""
        return self._cancel.cancel_event.is_set()

    @property
    def cancel_origin(self) -> CancelOrigin:
        """Who asked for the cancellation: the live origin, so a body
        re-reading it after a transition (``NONE → SHUTDOWN → OPERATOR``)
        sees the current asker, not the one from construction time.

        Raises ``RuntimeError`` when the event is set while the origin is
        still ``CancelOrigin.NONE``: a signalled attempt always has an owner.
        """
        return _require_origin(self._cancel)

    @property
    def cancel_reason(self) -> str | None:
        """The operator's stated reason, ``None`` when no operator cancel
        metadata is present.

        UNTRUSTED INPUT: operator-supplied free text from outside this
        system. The fleet's durable record is shape-bounded only (control
        characters escaped, length capped; see
        :func:`taskq.audit.bound_reason`).
        A direct-door ``CancelState`` carries its embedder's values as supplied,
        so that caller owns the equivalent bounds. Neither path output-encodes:
        a consumer rendering into a terminal, a log line or HTML owns escaping.
        """
        return self._cancel.cancel_reason

    @property
    def cancel_principal(self) -> str | None:
        """Who asked for the operator cancel, ``None`` when no operator
        cancel metadata is present.

        UNTRUSTED INPUT like :attr:`cancel_reason`: shape-bounded on the
        fleet, embedder-bounded on the direct door, and never output-encoded,
        so escape it for the sink that displays it.
        """
        return self._cancel.cancel_principal

    async def wait_cancelled(self) -> CancelOrigin:
        """Suspend until this attempt is cancelled, then return the origin
        that cancelled it (read at WAKE time, so a later operator cancel
        replacing an earlier shutdown signal reports ``OPERATOR``).

        The wakes are synchronous with the signal: every writer stamps the
        origin and then sets the event in the same step, so a body parked here
        is woken by the transition itself, never by a later escalation while it
        is still sleeping. Raises ``RuntimeError`` for the impossible
        ``cancel_event`` set with ``CancelOrigin.NONE`` (see
        :attr:`cancel_origin`).
        """
        await self._cancel.cancel_event.wait()
        return _require_origin(self._cancel)

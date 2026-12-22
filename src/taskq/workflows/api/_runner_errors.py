"""The flow RUNNER's error types (the split of ``api/_runner``): the loud
refusals a caller can catch — the graph is not registered, or the flow
row is missing, or the machinery's own bound was exhausted, or a node's
key vanished from the registry (the structural redeploy). Caller bugs,
refused loudly; never a silent wedge."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final, Literal, get_args
from uuid import UUID

__all__ = [
    "ChainBarrierConservationError",
    "ClaimEpochMissingError",
    "DuplicateSubstepError",
    "EmitOutsideChainSourceError",
    "EmitTransactionError",
    "RootMissingSeat",
    "RunReservationAncestorConflictError",
    "SkippedFanOutSourceError",
    "VanishedNodeError",
    "WorkflowResultDetailUnavailableError",
    "WorkflowRootMissingError",
    "WorkflowRunCancelledError",
    "WorkflowRunError",
]

#: Every seat that raises :class:`WorkflowRootMissingError`. The set is
#: closed: a caller cannot invent a fourth disposition at runtime, because
#: the class validates the value against this literal and refuses anything
#: else rather than silently asserting a transactional rollback it cannot
#: know happened.
RootMissingSeat = Literal["failed-parent", "park", "execution-door"]

_ROOT_MISSING_SEATS: Final[frozenset[str]] = frozenset(get_args(RootMissingSeat))

#: The per-seat disposition sentence. ``failed-parent`` and ``park`` raise at
#: their transaction's entry and roll it back whole; ``execution-door`` runs
#: after dispatch already claimed the row (``attempt``/``claim_epoch`` spent),
#: so it must describe the worker's bounded release rather than a rollback.
_SEAT_DISPOSITION: Final[dict[str, str]] = {
    "failed-parent": "the transaction rolled back without any write",
    "park": "the transaction rolled back without any write",
    "execution-door": (
        "the row's claim was already spent and no body ran, so the worker's bounded release owns it"
    ),
}


class WorkflowRunError(RuntimeError):
    """The run cannot proceed: the graph is not registered, or the flow row
    is missing (a caller bug, refused loudly).

    ``claim_verdict`` rides the packaged ``run()``'s replay face. When a
    terminal run's key is replayed, the prior run's re-raised error carries
    the claim's verdict (``"existing-terminal"``), so the handler reads the
    refusal as the replay, not a fresh failure. It is ``None`` (the default)
    on every raise that is not the replay face."""

    claim_verdict: str | None = None


class RunReservationAncestorConflictError(WorkflowRunError):
    """A child flow would wait forever on a bucket its own live ancestors hold.

    Two seats raise it, one deadlock:

    * ``ctx.spawn_flow`` refuses deterministically BEFORE the child root is
      inserted, walking the spawn call's ancestor chain and comparing every
      bucket the child can acquire from spawn-time information (its own
      run-level reservations, every static reservation its nodes, arms, chains
      and effects declare, and the keyed and finite buckets its create-time
      rows resolve from the spawn input).
    * the fleet admission gate raises it for a bucket the spawn could not see,
      a keyed reservation a child resolves from its own input at execution
      time, once a live snapshot proves the ancestor chain waiting on that
      child holds every slot of it (``ancestors`` names them).

    This is deterministic by construction: re-running cannot give the child a
    disjoint bucket on the same ancestor chain, so the retry ladder never
    burns its budget and an endless snooze loop would be the alternative. The
    remedy is to give the child a disjoint bucket or spawn it outside the
    guarded run. It has two paths but one class.

    In the runtime case the child's node fails on its first attempt with
    ``snooze_count`` still 0 and no retry budget spent, and the child run
    terminalizes failed, which wakes the waiting parent's join with
    ``ChildFailed``. The walk is full-depth and cycle-safe. A fire-and-forget
    spawn, a bounded or expired wait, a terminal ancestor, or a non-ancestor
    slot holder are ordinary contention."""

    def __init__(
        self,
        *,
        flow_id: object,
        child_workflow: str,
        buckets: tuple[str, ...],
        ancestors: Sequence[UUID] = (),
    ) -> None:
        self.flow_id = flow_id
        self.child_workflow = child_workflow
        self.buckets = buckets
        self.ancestors = tuple(ancestors)
        held = ", ".join(repr(bucket) for bucket in buckets)
        if self.ancestors:
            waiting = ", ".join(str(ancestor) for ancestor in self.ancestors)
            super().__init__(
                f"flow {flow_id} ({child_workflow!r}) was denied the run-scoped "
                f"reservation bucket(s) {held} at admission: every slot is held by "
                f"an ancestor that is itself waiting on this flow's child join "
                f"(ancestors: {waiting}). Those ancestors can only terminalise "
                "after this child does, and this child can only run after they "
                "release — a structural self-deadlock no retry, sweep or operator "
                "action can break, so the node fails instead of snoozing forever. "
                "Give the child a disjoint reservation bucket, or spawn it outside "
                "the guarded run."
            )
        else:
            super().__init__(
                f"ctx.spawn_flow({child_workflow!r}) from flow {flow_id} would "
                f"self-deadlock: a live ancestor holds the run-scoped reservation "
                f"bucket(s) {held} and this child can acquire the same bucket(s). The "
                "ancestor holds them until it terminalises, and it cannot terminalise "
                "while it waits for this child's join — no retry, sweep or operator "
                "action can break a structural self-deadlock, so the spawn refuses "
                "before any child row exists. Give the child a disjoint reservation "
                "bucket, or spawn it outside the guarded run."
            )


class WorkflowRunCancelledError(WorkflowRunError):
    """A cancelled run's read raises this in the same family as the failed
    run's read (existing ``except WorkflowRunError`` clauses catch it). It
    carries the terminal ``status`` ("cancelled") and the cancel ``reason``
    the cancel verb recorded on the root row. The cancelled run's first
    question, whether it was cancelled and why, is answered at the read face,
    never by the empty read that made cancelled and not-yet-terminal
    indistinguishable."""

    def __init__(self, flow_id: object, reason: str | None) -> None:
        self.status = "cancelled"
        self.reason = reason
        super().__init__(f"run {flow_id} was cancelled" + (f": {reason}" if reason else ""))


class ClaimEpochMissingError(WorkflowRunError):
    """A wait site was handed ``claim_epoch`` 0 — the executing claim's
    identity was never supplied. Both claim doors grant at least 1, so 0
    names a wiring defect, not a transient condition: a re-run cannot
    supply the epoch the door never granted, and every stored marker would
    compare unequal to it, so the re-executed site would treat its
    already-delivered answer as spent.

    DETERMINISTIC BY CONSTRUCTION (the ladder's deterministic route — the
    retry budget is never spent on it)."""


class VanishedNodeError(WorkflowRunError):
    """
    a deploy renamed or removed a node while
    a run was in flight, and the run's pending row's step key now
    resolves NOWHERE in the new process — not in the compiled graph, not
    in the registered definition.

    Neither the registered definition nor the compiled graph carries a
    body for the key. No re-run, retry, or later tick can resolve it: the
    failure is DETERMINISTIC BY CONSTRUCTION (the ladder's deterministic route
    — the retry budget is never spent on it).

    Cancel this run
    (``taskq flows cancel <run_id>``) and restart the work on the new
    deploy under a fresh run key. The run terminal-FAILS LOUDLY with
    this class on the record — the run's own rows tell the operator the
    truth — never an eternal zombie (a ``running`` root over a
    forever-pending node, parked budget-free, surfaced only in a
    detector's log)."""


class DuplicateSubstepError(WorkflowRunError):
    """One node execution issued ``ctx.substep(name, ...)`` while a call with
    the same name was still running in it. Both calls would claim one ledger
    row, and the second claim's re-stamp drops the first call's record. Every
    retry re-runs the same body, so the refusal is deterministic: uncaught,
    the node fails on its first attempt with this class on the record (a loop
    body exhausts the loop as a body failure, the class named in its message).
    Concurrent substeps need distinct names. Fix the collision rather than
    retrying the node: the running call is not cancelled, so a retry can run
    its effect again while the first call is still inside ``fn``."""


class EmitOutsideChainSourceError(WorkflowRunError):
    """A body that is not a compiled ``chain_source`` reached the emit face:
    ``ctx.emit_batch`` ran in it, or an ``EmitBackpressure`` reached the
    runner's park door from it (directly, or as a leaf of an
    ``ExceptionGroup`` or ``__cause__`` chain).

    This is deterministic by construction: only a ``chain_source`` node
    enters the durable logical-attempt carrier domain
    (``metadata.wf_source_logical_attempt``) and the emit-capacity
    accounting. The backpressure park refunds the row to ``attempt = 0``, and
    a ``chain_source`` restores its logical ordinal on the next claim, so the
    replay keeps its ``call:1..attempt`` wait-answer window. Any other node
    kind re-claims at ``attempt = 1`` with no such carrier, so answers
    already delivered at attempt >= 2 fall outside that window. The park
    would silently drop them and mint duplicate holds, and under open capacity
    it would promote the row straight back into an unbounded claim-park loop
    instead. No retry, re-run, or later tick can change what the node was
    compiled as, so the ladder's retry budget is never spent on it: the node
    terminal-fails on its first attempt with this class on the record. The
    remedy is in the message: move the emit into a ``chain_source(...)``
    body, or stop raising ``EmitBackpressure`` here.

    No emit child, edge, or cursor is written and nothing parks. Another
    deterministic authoring failure in the same exception tree can take
    precedence on the terminal record. A ``loop`` body carries no claim view,
    so ``ctx.emit_batch`` there raises ``WorkflowRunError`` before reaching the
    emit surface, and a raised ``EmitBackpressure`` exhausts the loop as a body
    failure whose record names ``EmitOutsideChainSourceError``."""

    def __init__(self, step_key: str, *, cause: BaseException | None = None) -> None:
        self.step_key = step_key
        super().__init__(
            "ctx.emit_batch and EmitBackpressure parking are valid only inside a "
            "chain_source node, which owns the durable logical attempt the emit's "
            "cursor checkpoint and its capacity park fence on; anywhere else the "
            "park would reset the row's attempt window. Move the emit into a "
            "chain_source(...) body, or do not raise EmitBackpressure from a body "
            f"that is not one. Offending node: {step_key!r}"
        )
        if cause is not None:
            self.__cause__ = cause


class EmitTransactionError(WorkflowRunError):
    """The connection passed to ``ctx.emit_batch(conn=...)`` or
    ``ctx.cursor(conn=...)`` cannot carry the emit's checkpoint, so nothing
    was attempted.

    The caller-owned emit joins the CALLER's transaction: its preflight must
    prove, before any lock or write, that the connection is an ``asyncpg``
    connection (or pool proxy) that is open, inside a transaction, at
    ``read committed``, writable, and connected to this workflow's own
    database. A wrapper (a SQLAlchemy ``AsyncConnection``, an ORM session
    connection), an autocommit connection, a snapshot-isolation or read-only
    transaction, a closed connection and a wrong-database connection are all
    refused here: writing the page into another database, or making capacity
    and claim-fence decisions from a stale snapshot, would be silent data
    loss, not an error.

    This is deterministic by construction: no retry, re-run, or later tick can
    turn a wrapper into an ``asyncpg`` connection, widen an isolation level,
    or move a connection to another database, so the ladder's retry budget is
    never spent and it is never a capacity park. The node terminal-fails on
    the attempt with this class on the record and the remedy in the message.
    A connection that merely cannot ANSWER the preflight (a transport fault, an
    already-aborted caller transaction) is deliberately not dressed as this
    class: it propagates as itself so the ordinary retry/reclaim machinery owns
    it."""


class SkippedFanOutSourceError(WorkflowRunError):
    """A ``skip=``-carrying node that owns a FORK reached execution: the
    dispatch-time skip would finalize the source ``succeeded`` with
    ``{"skipped": true}`` and never spawn the derived ``<source>.join``
    the fork owns, so a downstream consumer reserved on that join waits
    forever while a terminal map reads ``succeeded`` over a ``result()``
    of ``None``.

    DETERMINISTIC BY CONSTRUCTION (registered in
    :func:`_deterministic_classes`): the combination is refused at the
    wiring and re-proved by the validator, so reaching this seat means a
    compiled graph mutated after construction — no retry, re-run, or
    later tick can change the graph the node was claimed from. The
    runner's guard terminal-FAILS the source on its first attempt with
    this class on the record rather than entering the skip path, so the
    run reaches a terminal state (the consumer resolves ``flow_dead``,
    never ``orphan_parent``) and the operator gets the authoring error
    instead of an eternal ``running`` root. The remedy is in the message:
    return ``[]`` from the source body, or move ``skip=`` off the
    fan-out source."""

    def __init__(self, step_key: str) -> None:
        self.step_key = step_key
        super().__init__(
            f"node {step_key!r} declares skip= and is a fan-out source "
            "(map_source / route) — the dispatch-time skip never spawns the "
            "fork, so the derived '<source>.join' row would never exist: a "
            "downstream consumer would wait on it forever, while a terminal "
            "map would succeed without its join or result. Return [] from "
            "the source body when there is nothing "
            "to fan out, or move skip= onto a step that does not fork"
        )


class WorkflowResultDetailUnavailableError(WorkflowRunError):
    """A row's value cannot be READ from the durable state the bounded
    collect's ``detail_home`` contract names: the row is a bounded summary
    whose parent rows (the only home of the full collect) are missing,
    purged, or do not reconcile with the recorded count; or the row's own
    ``result`` is NULL because the result-TTL sweep claimed it or an
    operator retry re-pended it.

    THE FAIL-CLOSED FACE OF THE DETAIL RE-READ. The seats that enforce it
    are the four workflow row readers: :meth:`FlowRunner.result`,
    :meth:`FlowRunner._flow_state` (and ``_parent_results``, the body-arg
    read they share) and :meth:`ChildHandle._ok_result`. Each either
    rebuilds the whole declared value or raises THIS class — never a
    truncated prefix, never ``[]``, never a bare ``None`` where a stored
    value stood. A silent prefix is the defect family this class closes:
    the caller's declared ``list[...]`` decoded fine over 64 KiB of a
    106 KiB collect, and nobody could tell. A swept or re-pended row has
    the same shape — its result is SQL NULL, which is never a collected
    ``None`` (a body returning ``None`` is stored as the empty document).

    DETERMINISTIC BY CONSTRUCTION (registered in
    :func:`_deterministic_classes`): the detail rows are the record, and
    no re-run, retry, or later tick can restore rows a purge removed or a
    TTL claimed — the ladder's retry budget is never spent on it.

    ``expected``/``rebuilt`` are the item counts when the failure is a
    count mismatch (``None`` when the row itself is gone); ``reason``
    names the concrete missing face. ``node_id``/``step_key`` locate the
    row the operator must inspect. The reason and the counts lead the
    message and the row id trails it: the CLI's failed-node line clamps
    to ~100 characters, and the operator needs the diagnosis there more
    than the uuid."""

    def __init__(
        self,
        *,
        node_id: object,
        step_key: str,
        reason: str,
        expected: int | None = None,
        rebuilt: int | None = None,
    ) -> None:
        self.node_id = node_id
        self.step_key = step_key
        self.reason = reason
        self.expected = expected
        self.rebuilt = rebuilt
        counts = ""
        if expected is not None:
            counts = f" (expected {expected} items"
            if rebuilt is not None:
                counts += f", rebuilt {rebuilt}"
            counts += ")"
        super().__init__(
            f"node {step_key!r} cannot be read{counts}: {reason}. (row {node_id}) "
            "A bounded collect's row carries only the summary — the full "
            "value lives on the parent rows — and the read fails closed rather than "
            "handing back a truncated prefix"
        )


class _RouteForkMissingError(RuntimeError):  # pyright: ignore[reportUnusedClass]  # Why: consumed by the runner's finalize guard and the ladder's deterministic tuple in sibling modules; the underscore keeps it out of the caller-catchable surface.
    """The fail-closed success-finalize guard (engine-private).

    A typed-route source reached the success finalize without its
    prebuilt fork. The wiring refuses the two authoring shapes that could
    produce it (a route source declaring ``cache=True`` or ``skip=``), so
    this is unreachable on valid paths — it exists so that if one of those
    fences is ever wrong, the refusal lands on the deterministic terminal
    (the named class on the row, the retry ladder unburned) instead of
    escaping the machinery boundary as an unnamed ``running`` row."""


class ChainBarrierConservationError(WorkflowRunError):
    """A ``chain_barrier`` body found its drained chain's records do not
    reconcile: a record's chain row is still live, an emitted record has no
    chain rows (or a chain row exists for a record the source never emitted),
    or the per-record verdicts do not partition the emitted total.

    The barrier is fail-closed: its whole contract is that the summary handed
    downstream accounts for every emitted record exactly once, so a chain that
    does not reconcile fails the barrier instead of reporting an accounting
    that does not add up. This is deterministic by construction: the rows are
    the record, and re-running the body reads the same rows, so the ladder's
    retry budget is never spent on it. The message names the violated
    conservation fact and the source key."""


class WorkflowRootMissingError(WorkflowRunError):
    """Durable run-root corruption: the flow's own ``__flow__`` root row
    is gone while one of its nodes needs it. Raised at the root-ordered
    seats' ENTRY — the failed-parent propagation's seat (before any
    cascade, fan-in, decrement, fire, or outbox write), the capacity
    park's seat (before any intent adoption or park write), so the
    transaction rolls back whole and the already-committed state stands
    untouched — and at the worker EXECUTION DOOR's seat
    (``seat='execution-door'``), where the claimed row's root-ordered read
    finds no ``__flow__`` row at all. The execution-door seat is
    pre-execution rather than transactional: no workflow transaction has
    run, and the row was already claimed by dispatch (its
    ``attempt``/``claim_epoch`` are spent), so the message says what the
    worker's bounded release does.

    This is control-plane data corruption, never an author/body-resolution
    error and never a capacity fault: it is not converted into a
    body-unresolvable snooze, it is not fed to the infra-fault classifier,
    and the direct lane propagates the exact class to the caller. The
    fleet-claimed executor passes it through unwrapped (its own bounded
    release arm owns it there). The remedy is the runbook's
    restore-or-quarantine recovery, not a worker knob."""

    def __init__(
        self,
        flow_id: object,
        parent_id: object,
        seat: RootMissingSeat = "failed-parent",
    ) -> None:
        if seat not in _ROOT_MISSING_SEATS:
            raise ValueError(
                f"unknown WorkflowRootMissingError seat: {seat!r}; "
                f"expected one of {sorted(_ROOT_MISSING_SEATS)!r}"
            )
        self.flow_id = flow_id
        self.parent_id = parent_id
        self.seat = seat
        super().__init__(
            f"run {flow_id}'s __flow__ root row is missing while its node "
            f"{parent_id} reached the {seat} seat (durable run-root corruption; "
            f"{_SEAT_DISPOSITION[seat]})"
        )

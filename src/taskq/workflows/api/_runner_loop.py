"""Workflow loop driver: fresh jobs per iteration, immutable carry frozen at
spawn and advanced atomically once, control-union handling, exhaustion arms
(cap and body failure), and reclaim recovery.

Module homes: the loop's declaration verbs (``loop``/``Done``/``Refine``)
live in ``api/_loop``; the loop's named statements in ``api/_sql_loop``;
the ladder/failure-class classifier in ``_runner_ladder``; the runner's
driver here.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

import asyncpg
import structlog

from taskq._decisions import DecisionAttemptState
from taskq._ids import new_uuid
from taskq._json import dumps_jsonb_str
from taskq.backend._protocol import JobId
from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE, ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED
from taskq.context import CancelOrigin
from taskq.exceptions import RetryAfter, Snooze
from taskq.obs import get_logger, safe_str
from taskq.workflows._capture import redact_capture
from taskq.workflows._decision_events import (
    emit_loop_completed,
    loop_outcome_metadata,
)
from taskq.workflows._emit import EmitBackpressure
from taskq.workflows._machinery import MachineryTimeoutError, recorded_fault
from taskq.workflows._progress import MESSAGE_TERMINAL_MAX, ProgressEmitter
from taskq.workflows._types import FinalizeResult
from taskq.workflows.api._attempt import AttemptClaim, repend_attempt
from taskq.workflows.api._childflow import (
    SpawnClaimCancelMarkedError,
    spawn_claim_fence_leaf,
)
from taskq.workflows.api._ctx import build_step_context
from taskq.workflows.api._ctx_cancel import CancelCarrier
from taskq.workflows.api._ctx_wait import HoldMintFencedError, NodeHeldError
from taskq.workflows.api._runner_codec import FLOW_INPUT_UNREAD, encode_result, jsonable
from taskq.workflows.api._runner_errors import EmitOutsideChainSourceError, WorkflowRunError
from taskq.workflows.api._runner_ladder import (
    deterministic_failure_leaf,
    find_embedded_exception,
    is_deterministic_authoring_failure,
    is_infra_fault,
)
from taskq.workflows.ledger import LedgerClaim

if TYPE_CHECKING:
    from taskq.workflows._sql import WorkflowSql
    from taskq.workflows._types import ForkSpec

__all__ = ["LoopOps"]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)

#: The loop deferral's disposition echo (the ROW is the truth; this is the
#: record's echo): ``"deferred"`` resumes the iteration in place, while the
#: other three are terminal dispositions the claim tail reports as such.
LoopDeferVerdict = Literal["deferred", "fenced", "cancelled", "laddered"]

#: The labels the loop driver reports to the claim tail: the deferral's
#: non-``"deferred"`` verdicts. A ``"deferred"`` keeps the tail's own
#: ``"loop"`` echo (the row re-claims and resumes this iteration).
LoopEchoOutcome = Literal["fenced", "cancelled", "laddered"]

#: The cancellation recovery's exact physical-claim population. Iteration
#: keys are driver-owned beneath the outer node key; attempt + epoch prevent
#: this attempt's unwind from touching a successor's resumed iterations. The
#: returned id + instant feed the same re-mint-guarded fence as the local
#: claim path, including when cancellation prevented claim_step_ledger from
#: returning its LedgerClaim after the INSERT had already committed.
LOOP_LIVE_ITERATION_CLAIMS_SQL = """\
SELECT id, updated_at
FROM {schema}.wf_step_ledger
WHERE flow_id = $1
  AND job_id = $2
  AND attempt = $3
  AND claim_epoch = $4
  AND starts_with(step_key, $5)
  AND status IN ('running', 'awaited', 'crashed')
"""


class _LoopHost(Protocol):
    """The runner surface the loop driver reads (the split's typed seam
    — the fields live on the runner, the machinery here)."""

    pool: asyncpg.Pool
    wsql: WorkflowSql
    schema: str
    compiled: Any
    #: the id the node claim stamped on the row — the loop's advance/exhaust
    #: bind it (a zombie driver's write is refused by its own legs).
    _worker_id: JobId
    #: the pool-checkout bound the runner's out-of-band settlement writes use
    #: (the worker's dispatcher command timeout, or the shared finite default).
    _acquire_timeout: float

    def _deps_scope(
        self, body: Callable[..., object], wired_count: int
    ) -> AbstractAsyncContextManager[tuple[object, ...]]:
        """The body's deps injection (the runner's one seam): the instance
        the runner bound or lazily resolved, empty when the body does not
        declare the deps shape. A loop body declares it as one param beyond
        ``(ctx, carry)``. The instance is leased for the body's lifetime, so a
        reload's generation rotation drains a running body before releasing
        its instance."""
        ...

    #: Host-side gate for bounded-run emit-capacity probes: True only when
    #: the run declares ``max_in_flight`` and carries chain sources.
    _emit_capacity: bool

    async def _drain_created_intent(self, flow_id: JobId, intent_created: bool) -> None: ...

    async def _flow_input(self, flow_id: JobId) -> object: ...

    def _redact_hook(self) -> Callable[[str], str] | None: ...

    async def _project_auto(
        self, flow_id: JobId, node_id: JobId, kind: str, payload: dict[str, Any]
    ) -> None: ...

    async def _finalize_success(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        result: dict[str, object] | None,
        *,
        claim_epoch: int = 0,
        prebuilt_route_fork: ForkSpec | None = None,
        ledger_id: JobId | None = None,
        ledger_claimed_at: datetime | None = None,
        collected: list[object] | None = None,
        loop_outcome: Literal["refine", "done"] | None = None,
        loop_iteration: int | None = None,
        # Required here (no default) so the loop driver cannot finalize a
        # loop-sourced fork without the run's per-call override — and the
        # concrete ``FlowRunner._finalize_success`` now declares the same
        # required parameter, so an omission is a static error at BOTH
        # receivers. Inside ``LoopOps`` ``self`` types against this
        # signature; a call on a ``FlowRunner``-typed ``self`` types
        # against the concrete signature, which refuses the omission the
        # same way (the priority pins hold the call sites themselves).
        run_priority: int | None,
    ) -> FinalizeResult: ...


class LoopOps(_LoopHost):
    """The runner's loop-driver mixin (the machinery's home; the runner
    composes it)."""

    __slots__ = ()

    async def _defer_loop_step(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        ledger_id: JobId | None,
        exc: Snooze | RetryAfter,
        *,
        claim_epoch: int,
        ledger_claimed_at: Any = None,
        iteration_rest: tuple[JobId, Any] | None = None,
    ) -> LoopDeferVerdict:
        """the LOOP'S DEFERRAL DISPOSITION (the loop body's signals route
        through the same disposition the step bodies share — the
        decision: the loop's iteration machinery already resumes a
        mid-iteration hold; the deferral is the same resume, later by the
        delay).

        the ROW LAW + the LEDGER'S TRUTH are the deferral module's own
        shared phase (:func:`~taskq.workflows.api._runner_defer.defer_row_law`
        — the same ``NODE_DEFER_SQL`` arm: the claim CAS, EITHER cancel
        mark, the budget gate; the deferred rest 'awaited'; the
        re-mint-guarded fence) — the DIFFERENCE from the step's route is
        the TERMINAL verdicts' routes, because the LOOP's own doors own
        the loop's deaths:

        * ``"deferred"`` — the loop node row re-scheduled at the delay;
          the loop's counters (the metadata's ``iteration``/``carry``) are
          UNTOUCHED — the ADVANCE statement is their only writer and it
          never ran — so the re-claim re-enters the driver at THIS
          iteration (the resume-not-retry shape; the ladder unburned);
        * ``"exhausted"`` — the LOOP'S own BODY-FAILURE FACE
          (:meth:`_exhaust_loop` — the named state, the flow terminalized
          in the same tx — STRANDED-FLOW — the escalation policy) under
          the vanilla's own ``MaxAttemptsExceeded`` class + message: the
          consuming burn is bounded by the budget, the ladder still bounds
          loops. The claim's ledger row records the ATTEMPT's failed
          record (the exhaustion's own audit shape);
        * ``"cancel_fenced"`` — the cancel wins: the loop's node
          terminalises 'cancelled' through the wf terminal door (the
          step's own face);
        * ``"fenced"`` — the zombie's deferral (the claim fence matched
          nothing; the re-mint guard kept the fence off a live winner's
          row).

        Returns the attempt's outcome label (the caller's log line —
        the ROW is the truth, this is the record's echo).
        """
        from taskq.workflows.api._runner_defer import (
            BUDGET_EXHAUSTED_MESSAGE,
            WORKFLOW_CANCELLED_CLASS,
            defer_row_law,
            deferral_disposition,
            route_defer_terminal,
        )

        disposition = deferral_disposition(exc)
        outcome = await defer_row_law(
            self.pool,
            self.wsql,
            job_id=JobId(row["id"]),
            worker_id=self._worker_id,
            delay=exc.delay,
            attempt=attempt,
            claim_epoch=claim_epoch,
            disposition=disposition,
            signal_name=type(exc).__name__,
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            iteration_rest=iteration_rest,
            flow_id=flow_id,
            acquire_timeout=self._acquire_timeout,
        )
        verdict_text = outcome.verdict

        if verdict_text == "deferred":
            # the loop's counters are the advance statement's own —
            # untouched here — the resume re-runs this iteration.
            logger.info(
                "loop.deferred",
                run_id=str(flow_id),
                node=row["step_key"],
                signal=type(exc).__name__,
                disposition=disposition,
                delay_seconds=exc.delay.total_seconds(),
            )
            return "deferred"
        if verdict_text == "fenced":
            logger.info(
                "loop.defer-fenced",
                run_id=str(flow_id),
                node=row["step_key"],
                signal=type(exc).__name__,
            )
            return "fenced"

        # the terminal verdicts — the loop's own doors (the row law wrote
        # nothing; the doors own every death).
        if verdict_text == "cancel_fenced":
            # the loop's node terminalises 'cancelled' through the wf terminal
            # door — the step's own face (the cancel's vocabulary, never a body
            # failure class). The door's mechanics are the shared route's (the
            # ledger's terminal + finalize_node + the projection); the
            # verdict's vocabulary is the cancel's.
            committed = await route_defer_terminal(
                self.pool,
                self.wsql,
                flow_id=flow_id,
                row=row,
                worker_id=self._worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
                ledger_id=ledger_id,
                ledger_claimed_at=ledger_claimed_at,
                capture_policy=self.compiled.capture,  # pyright: ignore[reportAttributeAccessIssue]  # Why: the ladder's own call shape (the declared capture policy rides the compile).
                redact=self._redact_hook(),
                project_auto=self._project_auto,
                outcome="cancelled",
                error_class=WORKFLOW_CANCELLED_CLASS,
                error_message="cancelled while deferring (the operator's cancel outranks the deferral)",
                acquire_timeout=self._acquire_timeout,
            )
            outcome = committed or "fenced"
            logger.info(
                "loop.defer-terminal",
                run_id=str(flow_id),
                node=row["step_key"],
                signal=type(exc).__name__,
                outcome=outcome,
                error_class=WORKFLOW_CANCELLED_CLASS,
            )
            return "cancelled" if committed == "cancelled" else "fenced"

        # The loop's own body-failure face — the named state + the flow
        # terminalized in the same tx (stranded-flow) + the escalation policy
        # ride the loop's own door. Its exhaust statement also writes this
        # exact claim's failed ledger atomically; a standalone pre-write would
        # make a later cancelled-run conversion look like an idempotent no-op.
        from taskq.constants import ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED

        committed = await self._exhaust_loop(
            flow_id,
            row,
            ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED,
            BUDGET_EXHAUSTED_MESSAGE,
            worker_id=self._worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            redact=self._redact_hook(),
        )
        logger.info(
            "loop.defer-terminal",
            run_id=str(flow_id),
            node=row["step_key"],
            signal=type(exc).__name__,
            outcome=committed or "failed",
            error_class=ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED,
        )
        if committed is not None:
            return committed
        return "laddered"

    async def _run_loop_node(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        ledger_id: JobId | None = None,
        emitter: ProgressEmitter | None = None,
        *,
        claim_epoch: int,
        ledger_claimed_at: Any = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        # Required (no default): the driver's success finalizes fork the
        # loop-sourced map's children and join, and those rows resolve the
        # run's per-call override — an omission here re-opens the dropped-
        # priority defect silently, so the seam refuses it statically.
        run_priority: int | None,
        # Required for the same reason: every iteration's context must read
        # the claim attempt's LIVE cancel carrier — a fresh event per
        # iteration would be invisible to the writers that cancel it.
        cancel_state: CancelCarrier | None,
    ) -> LoopEchoOutcome | None:
        """Fresh jobs per iteration
        (``<loop>.iter<i>`` — the ledger's per-iteration identity); the
        carry FROZEN AT SPAWN (read once per iteration from the row) and
        advanced EXACTLY once per iteration IN the ADVANCE STATEMENT
        (atomic with the cap guard — a refused advance IS the
        exhaustion); the control union consumed (``Done`` stops,
        ``Refine`` threads); ``until=`` AWAITED per iteration. The
        budget deadline initializes FROM PG'S CLOCK at the first claim
        (the DB-clock doctrine); ``budget_remaining_ms`` is the on-wake
        read of the wall (holds are free).

        ``ledger_claimed_at`` is the ledger claim's own RETURNING instant
        (the re-mint guard's discriminator) — threaded to the loop's
        deferral route (``_defer_loop_step``) so the loop's zombie fence
        can never mark a re-minted live winner's row, the same threading
        the step route carries.

        The driver's
        drive runs under the machinery boundary — an INFRA fault raised
        by the driver's own statements reclaims (the ledger says
        'crashed', the ladder untouched); anything else re-raises. The
        BODY's exceptions never reach this wrapper — the body boundary
        routes them first (a body cannot forge an infra fault by raising
        ConnectionError).

        The return label is the driver's ECHO, not the row's truth: a fenced
        body control-flow outcome (a fresh hold mint or a deferral whose claim
        fence closed) is reported to the caller as ``"fenced"``, and a
        deferral that terminalised as ``"cancelled"`` / ``"laddered"`` is
        reported as that label, so the claim tail echoes the row's own
        disposition rather than the loop's success face. The exhaustion door's
        committed-cancel/fence echo propagates the same way; a drive with no
        such echo returns ``None``."""

        # The attachment is typed on the NodeDecl field (the lazy-Any
        # correction): the driver reads the field's own type, no cast.
        spec = node.loop_spec
        assert spec is not None  # the loop driver runs only on loop nodes

        try:
            return await self._drive_loop(
                flow_id,
                row,
                attempt,
                node,
                spec,
                ledger_id,
                emitter,
                claim_epoch=claim_epoch,
                ledger_claimed_at=ledger_claimed_at,
                flow_input=flow_input,
                run_priority=run_priority,
                cancel_state=cancel_state,
            )
        except asyncio.CancelledError as cancelled:
            # The local body/terminal arms fence the claim they hold. This
            # operator recovery covers the other real cancellation points
            # after an iteration INSERT: an unfolded flow-input read before
            # the body, and the post-commit claim return whose LedgerClaim
            # never reached a local variable. It is scoped to THIS attempt + epoch.
            # A shutdown cancel does not sweep here: its deferred/awaited
            # iteration is resumable state, not an operator-terminal phantom.
            if cancel_state is not None and cancel_state.cancel_origin is CancelOrigin.OPERATOR:
                await self._fence_live_iteration_claims(
                    flow_id=flow_id,
                    row=row,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    cancelled=cancelled,
                )
            raise
        except Exception as exc:  # Why: the machinery boundary — the classifier reads WHERE the error escaped, never its type (the escape-point contract). BLE001 is the boundary's shape: any machinery exception is classified, then re-raised or reclaimed.
            if is_infra_fault(exc):
                return await self._reclaim_loop(
                    flow_id,
                    row,
                    attempt,
                    exc,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                )
            raise

    async def _drive_loop(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        spec: Any,
        ledger_id: JobId | None,
        emitter: ProgressEmitter | None = None,
        *,
        claim_epoch: int,
        ledger_claimed_at: Any = None,
        flow_input: object = FLOW_INPUT_UNREAD,
        run_priority: int | None,
        cancel_state: CancelCarrier | None,
    ) -> LoopEchoOutcome | None:
        """The loop driver's own drive (the machinery side of the
        escape-point contract — the escape-point contract): every exception
        raised by THIS method's own statements (the state reads, the
        ledger claims, the advance, the exhaust) is a TRANSPORT/INFRA
        fault of the machinery — the caller's reclaim owns it, the
        ladder untouched. The BODY's exceptions never reach here: the
        body boundary routes them (the failure-class rules) before
        returning — a body CANNOT forge an infra fault by raising
        ConnectionError (its exceptions exhaust the loop as the body
        failure they are)."""
        from taskq._json import loads as _loads
        from taskq.workflows.api._loop import Done, Refine
        from taskq.workflows.api._runner_codec import LoopCarryContractError, rehydrate_carry
        from taskq.workflows.api._sql_loop import (
            LOOP_ADVANCE_SQL,
            LOOP_ERROR_BODY,
            LOOP_ERROR_SHAPE,
            LOOP_INIT_SQL,
            LOOP_NODE_STATE_SQL,
            LOOP_REMAINING_SQL,
            render_loop_sql,
        )
        from taskq.workflows.ledger import claim_step_ledger, memoized_step_result

        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            state = await conn.fetchrow(
                render_loop_sql(LOOP_NODE_STATE_SQL, self.schema), row["id"]
            )
            assert state is not None
        meta_raw = state["metadata"]
        meta = _loads(meta_raw) if isinstance(meta_raw, str) else meta_raw
        assert isinstance(meta, dict)  # the Any-contract walk (the seed wrote the shape)
        meta_doc = cast(dict[str, object], meta)  # the walk's boundary
        # first claim. the budget wall starts here (PG's clock); the iteration
        # counter + the initial carry are set. the carry's typed split: the
        # initial value rides the spec's own field (the declared split — no
        # isinstance re-derivation here; the type check is the validator's
        # subject). It is serialized through the codec (a model dumps to its
        # dict) and the declared type is re-applied at the read below (the
        # carry's typed contract — the body receives the declared type once a
        # carry is committed; the seeded ``None`` IS the pre-first-carry
        # value and passes through as ``None`` until the first Refine commits
        # one, while a COMMITTED ``None`` — a ``Refine(None)`` — is the loud
        # refusal at the next boundary: the seed is the only None the
        # contract passes).
        initial_carry: object = (
            jsonable(cast(object, spec.initial_carry)) if spec.initial_carry is not None else None
        )
        if "iteration" not in meta_doc:
            init_meta: dict[str, object] = {
                **meta_doc,
                "kind": "loop",
                "iteration": 0,
                "carry": initial_carry,
                "max_iterations": spec.max_iterations,
            }
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                await conn.execute(
                    render_loop_sql(LOOP_INIT_SQL, self.schema),
                    row["id"],
                    spec.budget_s,  # NULL = the no-wall shape (the sweep reads NULL as no deadline)
                    dumps_jsonb_str(init_meta),
                )
            meta_doc = init_meta
        # holds are free — a PG-clock read. the number the loop ctx carries
        # (the context contract's budget_remaining_ms). The first claim's init
        # (above) just set the deadline — the remaining is the budget's own
        # value (the clock hasn't spent anything).
        remaining: int | None = None
        if "iteration" not in meta and spec.budget_s is not None:
            remaining = int(spec.budget_s * 1000)
        elif state["budget_deadline"] is not None:
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                remaining = await conn.fetchval(
                    render_loop_sql(LOOP_REMAINING_SQL, self.schema), row["id"]
                )
            logger.debug("loop.wake", loop=row["step_key"], remaining_ms=remaining)

        iteration = int(str(meta_doc.get("iteration", 0)))
        carry: object = meta_doc.get("carry")
        # the carry's PROVENANCE (rehydrate_carry's ``committed`` flag —
        # the seed's gate): the row's carry and iteration are written by
        # the SAME atomic statement (the init or the advance) — and by
        # nothing else, the driver's own init/advance under the claim
        # fence — so iteration == 0 means no advance has committed a
        # carry TO THE ROW (the carry is the init's seed); iteration >= 1
        # means the carry is the last advance's committed value. A
        # recorded iteration terminal the advance never reached (the
        # crash window's memo) is still a commit — the memo replay below
        # supplies ``True`` itself. A body owns neither write.
        carry_committed = iteration > 0

        max_wall = 10_000  # the driver's own bound (a hang is a defect with no stack)
        # Iteration contexts are fresh, but actor decisions within this drive
        # share one 64-record budget.
        decision_state = DecisionAttemptState()
        for _ in range(max_wall):
            # Author-supplied predicate code has its own boundary: every
            # Exception, including ConnectionError, exhausts the loop instead
            # of reclaiming. CancelledError propagates to operator recovery.
            if node.loop_until is not None:
                try:
                    until_met = await node.loop_until()
                except Exception as exc:
                    recorded = deterministic_failure_leaf(exc)
                    message = (
                        "the loop until predicate failed: "
                        f"{type(recorded).__name__}: {safe_str(recorded)}"
                    )
                    return await self._exhaust_loop(
                        flow_id,
                        row,
                        LOOP_ERROR_BODY,
                        message,
                        worker_id=self._worker_id,
                        attempt=attempt,
                        claim_epoch=claim_epoch,
                        redact=self._redact_hook(),
                    )
                if until_met:
                    success_final = await self._finalize_success(
                        flow_id,
                        row,
                        attempt,
                        node,
                        encode_result(carry),
                        claim_epoch=claim_epoch,
                        ledger_id=ledger_id,
                        ledger_claimed_at=ledger_claimed_at,
                        run_priority=run_priority,
                        loop_outcome="done",
                        loop_iteration=iteration,
                    )
                    if success_final.applied and success_final.outcome == "cancelled":
                        return "cancelled"
                    return

            # the cap check . The named state + the flow terminalized in the
            # same tx: stranded-flow.
            if spec.max_iterations is not None and iteration >= spec.max_iterations:
                return await self._exhaust_loop(
                    flow_id,
                    row,
                    None,
                    None,
                    worker_id=self._worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    redact=self._redact_hook(),
                )

            iter_key = f"{row['step_key']}.iter{iteration}"
            # fresh jobs: the iteration-scoped ledger claim (the
            # idempotency ledger per-iteration — the ledger's contract
            # unchanged); the memo: a terminal iteration replays (the
            # crash recovery reads the row — never a re-run body).
            async with self.pool.acquire(timeout=self._acquire_timeout) as memo_conn:
                memo = await memoized_step_result(
                    memo_conn,
                    self.wsql,
                    flow_id=flow_id,
                    step_key=iter_key,
                    map_index=None,
                )
            if memo is not None and memo.status == "succeeded":
                # the memo replay's decoded face (the ledger's jsonb)
                memo_doc = cast(dict[str, object], memo.result)
                if memo_doc.get("done"):
                    payload: object = memo_doc.get("payload")
                    success_final = await self._finalize_success(
                        flow_id,
                        row,
                        attempt,
                        node,
                        encode_result(payload),
                        claim_epoch=claim_epoch,
                        ledger_id=ledger_id,
                        ledger_claimed_at=ledger_claimed_at,
                        run_priority=run_priority,
                        loop_outcome="done",
                        loop_iteration=iteration,
                    )
                    if success_final.applied and success_final.outcome == "cancelled":
                        return "cancelled"
                    return
                carry = cast(object, memo_doc.get("feedback"))  # the walk's boundary
                # the recorded feedback is the iteration's committed
                # terminal (the ledger's truth) — never a seed: the
                # re-hydrate at the next body invocation validates it.
                carry_committed = True
            elif memo is not None and memo.status == "failed":
                # The replay honors the recorded truth (the shape error's
                # ledger rule): a failed iteration's terminal is the named
                # typed error the recording made — the loop exhausts with
                # that class and message (the diagnosis names it), the
                # body is never re-run (one invocation per iteration),
                # and the raw return is never re-threaded as A refine —
                # that would launder a wrong-shape return into a
                # succeeded row.
                # ``memo.error_message`` was already redacted through the hook
                # when persisted to the iteration ledger; passing ``redact=None``
                # keeps the built-in chain running without double-invoking a
                # non-idempotent hook.
                return await self._exhaust_loop(
                    flow_id,
                    row,
                    memo.error_class or LOOP_ERROR_BODY,
                    memo.error_message,
                    worker_id=self._worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    redact=None,
                )
            else:
                async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                    iteration_claim = await claim_step_ledger(
                        conn,
                        self.wsql,
                        flow_id=flow_id,
                        job_id=JobId(row["id"]),
                        step_key=iter_key,
                        map_index=None,
                        attempt=attempt,
                        claim_epoch=claim_epoch,
                    )
                loop_ctx = build_step_context(
                    flow_id=flow_id,
                    job_id=JobId(row["id"]),
                    node_key=row["step_key"],
                    attempt=attempt,
                    pool=self.pool,
                    wsql=self.wsql,
                    input=(
                        await self._flow_input(flow_id)
                        if flow_input is FLOW_INPUT_UNREAD
                        # The old per-iteration read decoded a fresh value; do
                        # not let one body mutate the folded value's successors.
                        else copy.deepcopy(flow_input)
                    ),
                    is_loop=True,
                    ledger_id=ledger_id,
                    workflow_name=self.compiled.name,
                    redact=self._redact_hook(),
                    progress=emitter,
                    # the loop ctx carries the wall's remaining read (the
                    # budget pauses while held — the number is the on-wake
                    # read).
                    flow_name=self.compiled.name,
                    queue=node.queue,
                    claimed_at=datetime.now(UTC),
                    budget_remaining_ms=remaining,
                    claim_epoch=claim_epoch,
                    loop_iteration=iteration,
                    cancel_state=cancel_state,
                    acquire_timeout=self._acquire_timeout,
                    decision_state=decision_state,
                )
                # the carry's typed contract, at the one point a carry reaches
                # a body: re-hydrated through the declared type's validator —
                # at iteration 0 (the init's dump), after every resume (the row
                # read), on the memo replay (the recorded feedback), and on the
                # in-memory Refine (idempotent). A dict is never the body's
                # carry when a type is declared. The ``committed`` flag is the
                # seed's gate, tracked per face above: the PRE-FIRST-CARRY seed
                # passes through as ``None`` (nothing committed to the row
                # yet), while a COMMITTED ``None`` — a ``Refine(None)`` —
                # refuses loudly here against a declared model/dict, exactly
                # as any other wrong-typed carry. (before the body boundary: a
                # contract refusal is the declaration's bug — the machinery's
                # own loud error, never a body failure to absorb.)
                try:
                    carry = rehydrate_carry(spec.carry_type, carry, committed=carry_committed)
                except TimeoutError as exc:
                    # Rehydration invokes the declared model's author validator,
                    # not a database statement. Keep that deterministic failure
                    # out of the driver's machinery timeout classifier.
                    raise LoopCarryContractError(
                        "the loop's declared carry could not be re-hydrated: "
                        "the author's validator raised TimeoutError"
                    ) from exc
                try:
                    # a loop body declaring one param beyond (ctx, carry)
                    # receives the runner's deps instance — the same instance
                    # every other body invocation sees (the shape's validator
                    # face is E12's; this read is the signature's positional
                    # truth).
                    async with self._deps_scope(node.loop_body, 1) as deps_tail:
                        outcome = await node.loop_body(loop_ctx, carry, *deps_tail)
                except NodeHeldError:
                    # the loop node rests in the held representation (the
                    # budget paused — register_hold's loop case); the resume
                    # re-runs the iteration (the ledger's 'awaited' row — the
                    # ladder unburned). The driver's walls stay blind while
                    # paused (the arm's heart) — holds are free.
                    return
                except HoldMintFencedError as fenced:
                    # the fresh mint's park matched nothing — the loop row a
                    # successor claims, or one already resting held. Nothing
                    # was written (the mint rolled back). Fence BOTH of this
                    # claim's ledger rows (the attempt's and the iteration's)
                    # with their own claim instants and report the driver's
                    # one non-None label, so the claim tail unwinds the stale
                    # attempt as "fenced" instead of the "loop" echo.
                    logger.info(
                        "loop.hold-mint-fenced",
                        run_id=str(flow_id),
                        node=row["step_key"],
                        claim_epoch=fenced.claim_epoch,
                        iteration=iteration,
                    )
                    async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                        if ledger_id is not None:
                            await conn.execute(
                                self.wsql.ledger_fence_by_id,
                                ledger_id,
                                type(fenced).__name__,
                                ledger_claimed_at,
                            )
                        if (
                            iteration_claim.ledger_id is not None
                            and iteration_claim.claimed_at is not None
                        ):
                            await conn.execute(
                                self.wsql.ledger_fence_by_id,
                                iteration_claim.ledger_id,
                                type(fenced).__name__,
                                iteration_claim.claimed_at,
                            )
                    return "fenced"
                except asyncio.CancelledError as cancelled:
                    # A cancellation is a BaseException, so the failure arms
                    # below never see it. The iteration's claim is the driver's
                    # own: left 'running' it would outlive a node the door
                    # terminalises as `cancelled` with no later writer to settle
                    # it (the ladder's poll stops at a terminal row; only the
                    # phantom reaper would, a sweep interval later).
                    await self._fence_cancelled_iteration(
                        flow_id=flow_id,
                        row=row,
                        iteration=iteration,
                        iteration_claim=iteration_claim,
                        cancelled=cancelled,
                    )
                    raise
                except (Snooze, RetryAfter) as exc:
                    # the iteration's control-flow signals route through the
                    # same deferral disposition the step bodies share
                    # (``api/_runner_defer``'s row law — the NODE_DEFER_SQL
                    # arm: the reschedule, the refund, the fences) — the loop
                    # resumes at this iteration after the delay (the counters
                    # untouched: the advance never ran), the ladder unburned,
                    # the run alive. Placement: the hold's own catch arm's
                    # sibling — before the body-failure boundary, because the
                    # signals are the body's control flow, never a failure the
                    # loop's exhaustion may classify. The budget-exhausting
                    # consuming face takes the loop's own body-failure face
                    # inside the route (the named state + stranded-flow — the
                    # ladder still bounds loops). The buffer's close is the
                    # caller's own finally (the loop's entry seam — the
                    # driver's internal finalizes never wait on it).
                    verdict = await self._defer_loop_step(
                        flow_id,
                        row,
                        attempt,
                        ledger_id,
                        exc,
                        claim_epoch=claim_epoch,
                        ledger_claimed_at=ledger_claimed_at,
                        iteration_rest=(
                            (iteration_claim.ledger_id, iteration_claim.claimed_at)
                            if iteration_claim.ledger_id is not None
                            and iteration_claim.claimed_at is not None
                            else None
                        ),
                    )
                    return verdict if verdict != "deferred" else None
                except MachineryTimeoutError:
                    # The iteration's body awaited a machinery checkout or
                    # statement that expired (a substep claim, a wait, a spawn,
                    # an emit page). The loop's exhaustion face is for the
                    # AUTHOR's failures; a saturated pool or a stalled database
                    # must reclaim instead of terminalizing the run as if the
                    # body had broken. It escapes to the driver's machinery
                    # boundary, which reclaims with the ladder unburned.
                    raise
                except Exception as exc:
                    # Preserve TaskGroup leaves (BaseExceptionGroup) without
                    # walking author-controlled __cause__ chains so an author
                    # exception wrapping a machinery expiry stays a body failure.
                    machinery_timeout = find_embedded_exception(
                        exc, (MachineryTimeoutError,), follow_cause=False
                    )
                    if machinery_timeout is not None:
                        raise machinery_timeout from machinery_timeout.__cause__
                    # A direct spawn fence, or a group made only of spawn
                    # fences, mirrors the hold-mint fence: fence BOTH of this
                    # claim's ledger rows without touching the live claim. A
                    # cancel-marked live claim instead settles cancelled through
                    # the shared terminal door. A mixed group keeps its ordinary
                    # failure routing; an explicit __cause__ or deterministic
                    # refusal keeps precedence.
                    fenced = spawn_claim_fence_leaf(exc)
                    if fenced is not None and not is_deterministic_authoring_failure(exc):
                        if isinstance(fenced, SpawnClaimCancelMarkedError):
                            from taskq.workflows.api._runner_defer import (
                                WORKFLOW_CANCELLED_CLASS,
                                route_defer_terminal,
                            )

                            logger.info(
                                "loop.spawn-claim-cancelled",
                                run_id=str(flow_id),
                                node=row["step_key"],
                                claim_epoch=fenced.claim_epoch,
                                iteration=iteration,
                                reason=fenced.reason,
                            )
                            committed = await route_defer_terminal(
                                self.pool,
                                self.wsql,
                                flow_id=flow_id,
                                row=row,
                                worker_id=self._worker_id,
                                attempt=attempt,
                                claim_epoch=claim_epoch,
                                ledger_id=ledger_id,
                                ledger_claimed_at=ledger_claimed_at,
                                capture_policy=self.compiled.capture,  # pyright: ignore[reportAttributeAccessIssue]  # Why: the declared capture policy rides the compile; the host protocol's compiled is Any-typed.
                                redact=self._redact_hook(),
                                project_auto=self._project_auto,
                                outcome="cancelled",
                                error_class=WORKFLOW_CANCELLED_CLASS,
                                error_message="the node was cancelled before its spawn committed",
                                acquire_timeout=self._acquire_timeout,
                            )
                            return "cancelled" if committed == "cancelled" else "fenced"
                        logger.info(
                            "loop.spawn-claim-fenced",
                            run_id=str(flow_id),
                            node=row["step_key"],
                            claim_epoch=fenced.claim_epoch,
                            iteration=iteration,
                            reason=fenced.reason,
                        )
                        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                            if ledger_id is not None:
                                await conn.execute(
                                    self.wsql.ledger_fence_by_id,
                                    ledger_id,
                                    type(fenced).__name__,
                                    ledger_claimed_at,
                                )
                            if (
                                iteration_claim.ledger_id is not None
                                and iteration_claim.claimed_at is not None
                            ):
                                await conn.execute(
                                    self.wsql.ledger_fence_by_id,
                                    iteration_claim.ledger_id,
                                    type(fenced).__name__,
                                    iteration_claim.claimed_at,
                                )
                        return "fenced"
                    # every exception crossing it is a body failure — the
                    # loop's typed failure (the named class, the flow
                    # terminalized in the same tx). The escape-point contract:
                    # the classifier never reads the type of an exception the
                    # body raised, so a body cannot forge an infra fault by
                    # raising ConnectionError — the stranded-flow shape is
                    # unconstructible from body code. (SignalTimeoutError — the
                    # timed-out hold — is a body exception exactly like this.)
                    # A deterministic refusal wrapped in an ExceptionGroup is
                    # recorded from its own leaf, so the message names the
                    # class and the colliding name the remedy needs.
                    # Otherwise an ``EmitBackpressure`` leaf — raised directly or
                    # carried by a group / ``__cause__`` — is the emit face's
                    # authoring refusal: a loop body owns no emit claim view and
                    # no durable logical attempt, so the park would reset this
                    # row's attempt window instead of resuming anything.
                    recorded = deterministic_failure_leaf(exc)
                    if (
                        recorded is exc
                        and not is_deterministic_authoring_failure(exc)
                        and find_embedded_exception(exc, (EmitBackpressure,)) is not None
                    ):
                        recorded = EmitOutsideChainSourceError(row["step_key"], cause=exc)
                    message = (
                        f"the loop body failed: {type(recorded).__name__}: {safe_str(recorded)}"
                    )
                    return await self._exhaust_loop(
                        flow_id,
                        row,
                        LOOP_ERROR_BODY,
                        message,
                        worker_id=self._worker_id,
                        attempt=attempt,
                        claim_epoch=claim_epoch,
                        redact=self._redact_hook(),
                    )
                try:
                    iteration_error = await self._record_iteration_terminal(
                        flow_id,
                        iter_key,
                        attempt,
                        outcome,
                        iteration_claim,
                    )
                except asyncio.CancelledError as cancelled:
                    # The forced cancel may arrive after the body returned,
                    # while its iteration terminal is still being written. It
                    # is the same live claim and needs the same fenced unwind;
                    # catching only around the body leaves this window running.
                    await self._fence_cancelled_iteration(
                        flow_id=flow_id,
                        row=row,
                        iteration=iteration,
                        iteration_claim=iteration_claim,
                        cancelled=cancelled,
                    )
                    raise

                # consumed with the residual machinery.
                if isinstance(outcome, Done):
                    done_payload = cast(object, outcome.payload)  # the union's boundary
                    success_final = await self._finalize_success(
                        flow_id,
                        row,
                        attempt,
                        node,
                        encode_result(done_payload),
                        claim_epoch=claim_epoch,
                        ledger_id=ledger_id,
                        ledger_claimed_at=ledger_claimed_at,
                        run_priority=run_priority,
                        loop_outcome="done",
                        loop_iteration=iteration,
                    )
                    if success_final.applied and success_final.outcome == "cancelled":
                        return "cancelled"
                    return
                if not isinstance(outcome, Refine):
                    # The shape error, named (the ledger's truth rule): a
                    # body returning neither Done nor Refine is the typed
                    # shape error — the iteration's terminal already
                    # recorded it (above), and the loop exhausts with the
                    # named class so the diagnosis names it; a bare assert
                    # would launder the wrong-shape return into a
                    # succeeded iteration whose memo replays as A refine.
                    # ``iteration_error`` was already redacted when persisted to
                    # the iteration ledger; pass ``redact=None`` so the built-in
                    # chain runs without invoking a non-idempotent hook twice.
                    return await self._exhaust_loop(
                        flow_id,
                        row,
                        LOOP_ERROR_SHAPE,
                        iteration_error,
                        worker_id=self._worker_id,
                        attempt=attempt,
                        claim_epoch=claim_epoch,
                        redact=None,
                    )
                carry = cast(object, outcome.feedback)  # the walk's boundary
                # the body's ``Refine`` is the committed carry the
                # advance below writes — never a seed: the body cannot
                # mark its own feedback as the pre-first-carry value.
                carry_committed = True

            # the advance statement — the carry + the cap guard, one atomic
            # write . the claim identity's fence rides the statement: a zombie
            # driver's advance — its claim lapsed, the loop reclaimed — is
            # refused, its stale payload never moves the counter backward.
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                advanced = await conn.fetchval(
                    render_loop_sql(LOOP_ADVANCE_SQL, self.schema),
                    row["id"],
                    dumps_jsonb_str(
                        {
                            "carry": jsonable(carry),
                            "iteration": iteration + 1,
                            "wf_loop_outcome": loop_outcome_metadata("refine", iteration),
                        }
                    ),
                    spec.max_iterations if spec.max_iterations is not None else 2**31 - 1,
                    self._worker_id,
                    attempt,
                    claim_epoch,
                )
            if advanced is None:
                return await self._exhaust_loop(
                    flow_id,
                    row,
                    None,
                    None,
                    worker_id=self._worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    redact=self._redact_hook(),
                )
            await emit_loop_completed(
                self.pool,
                self.wsql,
                job_id=JobId(row["id"]),
                step_key=row["step_key"],
                map_index=row["map_index"],
                attempt=attempt,
                claim_epoch=claim_epoch,
                iteration=iteration,
                outcome="refine",
                acquire_timeout=self._acquire_timeout,
            )
            iteration += 1

        # the driver's own bound exhausted — the loud refusal (never a
        # silent wedge)
        raise WorkflowRunError(
            f"loop {row['step_key']!r} exceeded the driver's iteration bound "
            f"({max_wall}) — the walls never fired; a bug, refused loudly"
        )

    async def _fence_live_iteration_claims(
        self,
        *,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        claim_epoch: int,
        cancelled: asyncio.CancelledError,
    ) -> None:
        """Best-effort recovery for every live iteration of one cancelled claim.

        Unlike the local fence, this does not assume the cancelled claim call
        returned its identity. Each row still takes the exact id + instant
        fence, so a concurrent terminal or re-mint wins and is never rewritten.
        Failure is logged and the original cancellation continues to the door.
        """
        from taskq.workflows.api._sql_loop import render_loop_sql

        try:
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                claims = await conn.fetch(
                    render_loop_sql(LOOP_LIVE_ITERATION_CLAIMS_SQL, self.schema),
                    flow_id,
                    JobId(row["id"]),
                    attempt,
                    claim_epoch,
                    f"{row['step_key']}.iter",
                )
                for claim in claims:
                    await conn.execute(
                        self.wsql.ledger_fence_by_id,
                        claim["id"],
                        type(cancelled).__name__,
                        claim["updated_at"],
                    )
        except Exception as exc:  # Why: cleanup is best-effort; the outer node's cancelled terminal still depends on receiving the original cancellation.
            logger.warning(
                "loop.iteration-claim-recovery-failed",
                run_id=str(flow_id),
                node=row["step_key"],
                error_type=type(exc).__name__,
                error=safe_str(exc),
            )

    async def _fence_cancelled_iteration(
        self,
        *,
        flow_id: JobId,
        row: dict[str, Any],
        iteration: int,
        iteration_claim: LedgerClaim,
        cancelled: asyncio.CancelledError,
    ) -> None:
        """Fence one live iteration on its cancellation unwind.

        The exact claim id + instant keeps a stale attempt off a resumed
        iteration's re-minted row. A failed fence never replaces the real
        cancellation signal: the door still writes the outer node's terminal,
        and the phantom reaper owns any residue the failed fence could not take.
        """
        try:
            async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
                if iteration_claim.ledger_id is not None and iteration_claim.claimed_at is not None:
                    await conn.execute(
                        self.wsql.ledger_fence_by_id,
                        iteration_claim.ledger_id,
                        type(cancelled).__name__,
                        iteration_claim.claimed_at,
                    )
        except Exception as exc:  # Why: the cancellation is the real signal — the door writes the node's cancelled terminal on it and must still receive it; a failed fence is logged with its cause and the phantom reaper owns the residue.
            logger.warning(
                "loop.iteration-claim-fence-failed",
                run_id=str(flow_id),
                node=row["step_key"],
                iteration=iteration,
                error_type=type(exc).__name__,
                error=safe_str(exc),
            )

    async def _record_iteration_terminal(
        self,
        flow_id: JobId,
        iter_key: str,
        attempt: int,
        outcome: object,
        iteration_claim: LedgerClaim | None = None,
    ) -> str | None:
        """Record an iteration's ledger terminal (iteration index plus
        Done/Refine kind per iteration).

        The ledger records the truth (the shape error's rule): a body
        returning neither Done nor Refine records a FAILED terminal with
        the TYPED ``LoopBodyShapeError`` class — never a SUCCEEDED row
        whose feedback-shaped payload the memo replay would re-thread as
        a Refine (the 'other' kind must not be laundered into
        ``{"done": false, "feedback":
        …}`` with its computed kind deleted). The write keys the
        iteration claim's EXACT identity (its own row id + instant) —
        the epoch arbiter's rows are never keyed by the four-expression
        fallback. A shape failure returns its redacted message so the outer
        loop terminal persists it without invoking the hook again."""
        from taskq.workflows.api._loop import Done, Refine
        from taskq.workflows.api._sql_loop import LOOP_ERROR_SHAPE

        payload: dict[str, object]
        status = "succeeded"
        error_class: str | None = None
        error_message: str | None = None
        if isinstance(outcome, Done):
            payload = {"done": True, "payload": jsonable(cast(object, outcome.payload))}
        elif isinstance(outcome, Refine):
            payload = {"done": False, "feedback": jsonable(cast(object, outcome.feedback))}
        else:
            status = "failed"
            error_class = LOOP_ERROR_SHAPE
            error_message = (
                f"the loop body returned {type(outcome).__name__!r} — the "
                "body must return Done(...) or Refine(...); the iteration "
                "is the shape error it is, never a replayable refine"
            )
            error_message = redact_capture(
                error_message,
                redact=self._redact_hook(),
                fail_closed=True,
                flow_id=str(flow_id),
                step_key=iter_key,
            )[:MESSAGE_TERMINAL_MAX]
            payload = {"shape": jsonable(outcome)}
        if iteration_claim is None or iteration_claim.ledger_id is None:
            # No actual claim in hand — this is a replay/legacy face with no
            # ledger row of its own; there is no identity to write and no
            # identity may be manufactured.
            raise WorkflowRunError(
                f"loop iteration {iter_key!r} has no ledger claim identity — the "
                "iteration terminal requires the exact claim (id + instant) the "
                "driver's own claim returned"
            )
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn:
            await conn.execute(
                self.wsql.ledger_terminal_by_id,
                iteration_claim.ledger_id,
                status,
                dumps_jsonb_str(payload),
                error_class,
                error_message,
                None,
                iteration_claim.claimed_at,
            )
        return error_message

    async def _reclaim_loop(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        exc: Exception,
        *,
        claim_epoch: int,
        ledger_id: JobId | None = None,
        ledger_claimed_at: Any = None,
    ) -> None:
        """The MACHINERY reclaim (the smuggle contract's other half): an infra
        fault raised by the DRIVER'S own statements records 'crashed' and
        re-pends without burning the ladder (the vanilla lease machinery
        re-claims from the ledger). The escape-point contract's beneficiary: a
        body that raises ConnectionError still exhausts the loop as the body
        failure it is, so reclaim stays unbounded by the body: a poison body
        cannot wedge the flow through the classifier. The one body-adjacent
        arrival is an unwrapped or ``BaseExceptionGroup``-embedded
        :class:`MachineryTimeoutError`, raised by the machinery's own checkout
        or statement while the iteration body awaits a context helper: that
        escapes the body boundary to reclaim, whereas a body's own
        ``TimeoutError`` or an author exception wrapping a machinery expiry via
        ``__cause__`` exhausts as a body failure."""
        error_class, raw_message = recorded_fault(exc)
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn, conn.transaction():
            await repend_attempt(
                conn,
                self.wsql,
                claim=AttemptClaim(
                    job_id=JobId(row["id"]),
                    flow_id=flow_id,
                    step_key=row["step_key"],
                    worker_id=self._worker_id,
                    attempt=attempt,
                    claim_epoch=claim_epoch,
                    ledger_id=ledger_id,
                    ledger_claimed_at=ledger_claimed_at,
                    map_index=row["map_index"],
                ),
                error_class=error_class,
                error_message=redact_capture(
                    raw_message,
                    redact=self._redact_hook(),
                    fail_closed=True,
                    flow_id=str(flow_id),
                    step_key=str(row["step_key"]),
                )[:MESSAGE_TERMINAL_MAX],
                failures_before=0,
                max_attempts=1,
                retry_kind="transient",
                backoff_s=0.05,
                machinery_crashed=True,
            )

    async def _exhaust_loop(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        error_class: str | None,
        message: str | None,
        *,
        worker_id: JobId,
        attempt: int,
        claim_epoch: int,
        redact: Callable[[str], str] | None,
    ) -> LoopEchoOutcome | None:
        """The NAMED exhaustion (the driver's own arms — the cap check
        and the body failure; the SWEEP's arm runs the same statement):
        the named state + the FLOW TERMINALIZED in the same tx
        (STRANDED-FLOW) — and, when the REGISTERED policy says
        ``escalate`` (the escalation fix: the policy is READ by the
        driver and the sweep), the ESCALATION ENQUEUES through the same
        outbox in the same tx, addressed to the workflow's REGISTERED
        escalation step (the body resolves from the definition registry
        at claim — never a dead letter). ``fail`` enqueues NOTHING: the
        flow terminal-fails and the record is the named state.

        When the run's operator cancel already committed, the statement
        writes NOTHING: the node's terminal is the engine's own cancelled
        finalize (:meth:`_terminalize_cancelled_run`) and no escalation
        enqueues — a cancelled run must not spawn fresh work. The return
        echoes the verdict that committed — ``"cancelled"`` when the operator
        terminal lands, ``"fenced"`` when its recovery loses the claim or the
        exhaust CAS refused (another writer got there first, so this driver
        wrote nothing), and ``None`` only for the ordinary committed failure —
        so the claim tail never reports the loop's generic face over a
        cancelled row nor a committed verdict this attempt never wrote.

        The exhaust statement carries the
        same legs every other terminal write carries (worker + attempt +
        claim_epoch) — a zombie driver's exhaust (its claim lapsed, the
        loop reclaimed and healthy under a new driver) updates nothing:
        no killed loop, no forged named state, no escalation row."""
        from taskq.workflows.api._loop import (
            ESCALATION_STEP_KEY,
            escalation_bindings,
        )
        from taskq.workflows.api._runner_exit import (
            _notify_cancel_targets,  # pyright: ignore[reportPrivateUsage]  # Why: one transport owner and one decoder for every cancel seat — they stay in the module their transport pins cover.
            _notify_targets_from,  # pyright: ignore[reportPrivateUsage]  # Why: same seat, same owner.
        )
        from taskq.workflows.api._sql_loop import (
            ITERATION_STATE_CAP_EXHAUSTED,
            LOOP_ERROR_BODY,
            LOOP_ERROR_CAP,
            LOOP_ERROR_SHAPE,
            LOOP_ESCALATION_OUTBOX_SQL,
            LOOP_EXHAUST_SQL,
            render_loop_sql,
        )

        error_class = error_class or LOOP_ERROR_CAP
        if error_class in (LOOP_ERROR_BODY, ERROR_CLASS_MAX_ATTEMPTS_EXCEEDED):
            # the deferral disposition's budget exhaustion — the body's own
            # signal (RetryAfter(consume_budget=True)) past max_attempts — is
            # the loop's body failure arriving through the ladder's bound: the
            # same named state, the vanilla's own exhaustion class on the
            # record.
            state_name = "loop_body_failed"
        elif error_class == LOOP_ERROR_SHAPE:
            state_name = "loop_body_shape_error"
        else:
            state_name = ITERATION_STATE_CAP_EXHAUSTED
        terminal_intent_created = False
        policy = "escalate"
        if node_spec := self.compiled.nodes.get(row["step_key"]):
            loop_spec = node_spec.loop_spec
            if loop_spec is not None:
                policy = loop_spec.on_exhausted
        raw_message = (
            message
            if message is not None
            else f"the loop's wall fired (the named state: {state_name})"
        )
        persisted_message = redact_capture(
            raw_message,
            redact=redact,
            fail_closed=True,
            flow_id=str(flow_id),
            step_key=str(row["step_key"]),
        )[:MESSAGE_TERMINAL_MAX]
        async with self.pool.acquire(timeout=self._acquire_timeout) as conn, conn.transaction():
            # THE ROOT-FIRST SNAPSHOT: take the run root's arbitration lock
            # before the exhaust statement, so any child a concurrent fork
            # committed while this transaction waited is visible to the
            # statement's own snapshot (and the ordering stays root -> node,
            # the order every other seat uses).
            await conn.fetchval(self.wsql.emit_root_lock, flow_id)
            notify_targets: list[dict[str, Any]] = []
            result = await conn.fetchrow(
                render_loop_sql(LOOP_EXHAUST_SQL, self.schema),
                row["id"],
                error_class,
                f'{{"iteration_state": "{state_name}", "kind": "loop"}}',
                persisted_message,
                worker_id,
                attempt,
                claim_epoch,
                # The LEDGER ARBITER's own legs: the exhaust's ledger terminal
                # keys the loop's OWN claim (flow, step, map, attempt, epoch) —
                # never a job-wide identity that would rewrite a sibling
                # ctx.substep claim's row.
                row["step_key"],
                row["map_index"],
            )
            if result is not None and not result["loop_exhausted"] and result["cancelled"]:
                # The run's operator cancel committed before the wall fired,
                # so this exhaustion wrote NOTHING: the node's terminal is the
                # engine's own cancelled finalize (applied below, once this
                # transaction has committed — the door takes its own
                # connections).
                cancelled_run = True
                intent_created = False
            elif result is None or not result["loop_exhausted"]:
                # another writer got there first — the CAS held and this driver
                # wrote nothing, so the tail echoes the fence, never a failure.
                return "fenced"
            else:
                cancelled_run = False
                intent_created = False
                # The settled siblings' claims: the statement fenced the ones
                # its snapshot could see, this pass covers a claim that
                # committed while it waited on a sibling's row lock.
                cancelled_siblings = list(result["cancelled_sibling_ids"] or ())
                if cancelled_siblings:
                    await conn.execute(
                        self.wsql.fence_cancelled_claims,
                        cancelled_siblings,
                        CANCEL_ORIGIN_PEER_FAILURE,
                    )
                notify_targets = _notify_targets_from(result["notify_targets"])
                if self._emit_capacity:
                    from taskq.workflows._emit import emit_capacity_event

                    # Run the emit-capacity terminal event rule inside the
                    # exhaust transaction for this winning loop terminal.
                    intent_created = await emit_capacity_event(
                        conn, self.wsql, flow_id=flow_id, probe=True
                    )
                if policy == "escalate":
                    bindings = escalation_bindings(
                        self.compiled.name,
                        row["step_key"],
                        flow_id=flow_id,
                        error_class=error_class,
                        message=persisted_message if message is not None else None,
                    )
                    if bindings is None:
                        logger.warning(
                            "loop.escalation-unregistered",
                            loop=row["step_key"],
                            run_id=str(flow_id),
                            why="the escalation policy declared but the workflow's "
                            "escalation step is not registered in this process — "
                            "the named state stands, no outbox row is written",
                        )
                    else:
                        await conn.execute(
                            render_loop_sql(LOOP_ESCALATION_OUTBOX_SQL, self.schema),
                            new_uuid(),
                            row["id"],
                            flow_id,
                            ESCALATION_STEP_KEY,
                            dumps_jsonb_str(bindings),
                        )
                # The exhaustion terminalized the run, so settle its run-level
                # hook in the same transaction (the door's own drained-graph
                # proof is the sibling scan's: the root's terminal is withheld
                # while any sibling was still running).
                from taskq.workflows._effects import settle_terminal_hook_for_flow

                terminal_intent_created = await settle_terminal_hook_for_flow(
                    conn, self.wsql, flow_id
                )
        # The exhaust transaction committed. Drain any intent created here
        # strictly after COMMIT, never inside the open transaction: the drain
        # acquires a second pool connection and waits on the root/intent row
        # locks this transaction holds, which would self-wait indefinitely
        # because PostgreSQL's deadlock detector cannot see client-side waits.
        # CAS-loss exits return without draining because the winning writer
        # owns the post-COMMIT pass.
        await self._drain_created_intent(flow_id, intent_created)
        if terminal_intent_created:
            from taskq.workflows._effects import deliver_settled_terminal_intents

            await deliver_settled_terminal_intents(
                self.pool, self.wsql, timeout=self._acquire_timeout
            )
        if not cancelled_run and notify_targets:
            # STRICTLY POST-COMMIT: the siblings this exhaustion marked
            # cooperatively are still running; the knock tells their workers the
            # mark landed (the heartbeat cancel poll is the durable backstop).
            await _notify_cancel_targets(
                schema=self.schema,
                pool=self.pool,
                targets=notify_targets,
                acquire_timeout=self._acquire_timeout,
            )
        if cancelled_run:
            # The cancelled run's terminal, through the engine's own door: the
            # step ledger, the attempt record, the state_change event, the
            # reservation release, the nested iteration claims and the
            # wake-ups, under the cancel's vocabulary. No escalation rides it:
            # a cancelled run never spawns fresh work.
            return await self._terminalize_cancelled_run(
                flow_id,
                row,
                worker_id=worker_id,
                attempt=attempt,
                claim_epoch=claim_epoch,
            )
        return None

    async def _terminalize_cancelled_run(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        *,
        worker_id: JobId,
        attempt: int,
        claim_epoch: int,
    ) -> LoopEchoOutcome:
        """A loop wall firing on an already-cancelled run: the engine's
        operator-cancel terminal, applied to this claim.

        Runs AFTER the exhaust statement's transaction has committed (the
        statement wrote nothing for this row), so the door's own connections
        never queue behind this driver's locks. A door that answers ``fenced``
        (a peer owns the row now, or a terminal already landed) wrote nothing:
        the row's own state is the record and the claim tail reports the
        fence, never a verdict this attempt does not hold."""
        from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim

        verdict = await terminalize_operator_cancelled_claim(
            self.pool,
            schema=self.schema,
            worker_id=worker_id,
            job_id=JobId(row["id"]),
            attempt=attempt,
            claim_epoch=claim_epoch,
            acquire_timeout=self._acquire_timeout,
            prefer_sql=self.wsql.prefer_sql,
        )
        logger.info(
            "loop.cancelled-terminal",
            run_id=str(flow_id),
            node=row["step_key"],
            verdict=verdict,
        )
        return "cancelled" if verdict == "applied" else "fenced"

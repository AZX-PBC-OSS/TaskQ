"""Workflow step runtime context (:class:`StepContext`).

Bodies read ``ctx.input``, run side effects through ``ctx.substep``
(ledger replay), report progress through ``ctx.progress``, and stream
pages through ``ctx.emit_batch`` (``chain_source`` bodies only — see
:func:`build_step_context`).

The wait/deliver face (``wait_signal``/``signal`` — the HITL machinery)
lives in ``_ctx_wait`` and composes in; the DURABLE TIMER
(``wait_until`` — the hold whose resolver is the clock) lives in
``_ctx_timer`` beside it; the CANCELLATION face (``cancel_event``,
``cancellation_requested``, ``cancel_origin``, ``wait_cancelled()``, the
operator metadata) lives in ``_ctx_cancel``; the runner builds the
context at the claim seam (``_runner``).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, cast

import asyncpg
import structlog
from pydantic import BaseModel

from taskq._decisions import (
    DecisionAttemptState,
    DecisionCoordinates,
    DecisionReceipt,
)
from taskq._decisions import record_decision as _record_decision
from taskq._json import loads as _json_loads
from taskq.backend._protocol import ConnLike, JobId
from taskq.obs import get_logger
from taskq.workflows._decision_events import PoolDecisionSink
from taskq.workflows._machinery import machinery_region, machinery_statement
from taskq.workflows._progress import ProgressEmitter, validate_emission
from taskq.workflows._sql import WorkflowSql
from taskq.workflows._types import EmitChild
from taskq.workflows.api._childflow import CtxSpawnOps
from taskq.workflows.api._ctx_cancel import (
    BodyTaskCarrier,
    CancelCarrier,
    CancelOps,
    CancelState,
)
from taskq.workflows.api._ctx_timer import CtxTimerOps
from taskq.workflows.api._ctx_wait import CtxWaitOps
from taskq.workflows.api._runner_errors import (
    DuplicateSubstepError,
    EmitOutsideChainSourceError,
    WorkflowRunError,
)
from taskq.workflows.api._sql_runner import SOURCE_CURSOR_SQL_TEMPLATE, render_sql
from taskq.workflows.context import WorkflowSteps

__all__ = ["StepContext", "build_step_context"]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


def build_step_context(
    *,
    flow_id: JobId,
    job_id: JobId,
    node_key: str,
    attempt: int,
    claim_epoch: int,
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    input: object,
    map_index: int | None = None,
    is_loop: bool = False,
    ledger_id: JobId | None = None,
    workflow_name: str = "",
    redact: Callable[[str], str] | None = None,
    worker_id: JobId | None = None,
    is_chain_source: bool = False,
    progress: ProgressEmitter | None = None,
    max_in_flight: int | None = None,
    flow_name: str | None = None,
    queue: str | None = None,
    claimed_at: datetime | None = None,
    budget_remaining_ms: int | None = None,
    physical_attempt: int | None = None,
    run_priority: int | None = None,
    loop_iteration: int | None = None,
    cancel_state: CancelCarrier | None = None,
    lock_lease: timedelta | None = None,
    acquire_timeout: float | None = None,
    decision_state: DecisionAttemptState | None = None,
) -> StepContext:
    """The one context construction (the claim seam's factory). Both the
    runner's step path and the loop driver's iteration path build through
    here, but they supply DIFFERENT field sets — deliberately:

    * the STEP path (:meth:`FlowRunner._execute_claimed_tail`) supplies
      the full claim view — ``worker_id``, ``physical_attempt``,
      ``map_index``, ``max_in_flight`` and the run's resolved
      ``run_priority`` — and declares whether the claimed node is a
      compiled ``chain_source`` (``is_chain_source``). ``ctx.emit_batch``
      needs BOTH: its cursor checkpoint fences on the claim, and the
      node must be the ``chain_source`` that owns the durable logical
      attempt and the capacity park the emit resumes from. Every other
      step body is refused with :class:`EmitOutsideChainSourceError`
      before a single child row is written;
    * the LOOP path (:meth:`LoopOps._drive_loop`) supplies the loop's own
      state, the queue and the budget read, but carries NO claim view:
      ``worker_id``, ``physical_attempt`` (the context falls back to
      ``attempt``), ``map_index``, ``max_in_flight`` and ``run_priority``
      stay unset. A loop body therefore cannot page through
      ``ctx.emit_batch`` — the guard refuses loudly ("without this node's
      claim view") before a single child row is written. A loop-sourced
      map's children are forked by the driver's success finalizes, which
      resolve the run's stamp there, not here.

    ``cancel_state`` is the LIVE cancel carrier the body observes
    (:mod:`taskq.workflows.api._ctx_cancel`): the worker's own
    ``JobContext`` when the fleet dispatched this attempt (so a shutdown
    or an operator cancel mid-body is visible through the frozen
    context), an embedder's ``CancelState`` on the direct door when one
    was injected, and ``None`` (a fresh unset event at
    ``CancelOrigin.NONE``) for a direct/unit run that injected none.

    ``acquire_timeout`` is the claim's pool-checkout bound: every machinery
    read the context's own statements make (a substep's ledger claim and
    terminal, a wait's markers, a cursor read, an emitted page, a spawn's
    slot and depth reads) carries it, so a saturated pool expires instead of
    parking a held claim. ``None`` is unbounded on a raw ``asyncpg.Pool`` and
    inherits a default bound only from a pool adapter such as
    :class:`~taskq.web._pool.BoundedPool`."""
    return StepContext(
        flow_id=flow_id,
        job_id=job_id,
        node_key=node_key,
        attempt=attempt,
        input=input,
        _pool=pool,
        _wsql=wsql,
        _map_index=map_index,
        _is_loop=is_loop,
        _loop_iteration=loop_iteration,
        _ledger_id=ledger_id,
        _workflow_name=workflow_name,
        _redact=redact,
        _worker_id=worker_id,
        _is_chain_source=is_chain_source,
        _progress=progress,
        _max_in_flight=max_in_flight,
        claim_epoch=claim_epoch,
        flow_name=flow_name,
        queue=queue,
        claimed_at=claimed_at,
        budget_remaining_ms=budget_remaining_ms,
        _claim_attempt=attempt if physical_attempt is None else physical_attempt,
        _run_priority=run_priority,
        _claim_lease=lock_lease,
        _acquire_timeout=acquire_timeout,
        _cancel=cancel_state if cancel_state is not None else CancelState(),
        _decision_state=(decision_state if decision_state is not None else DecisionAttemptState()),
    )


@dataclass(frozen=True, slots=True)
class StepContext(CtxSpawnOps, CtxWaitOps, CtxTimerOps, CancelOps):
    """The body's runtime context: the run's identity, the input, and the
    memoized step runner. Bodies read ``ctx.input`` and run side effects through
    ``ctx.substep`` (the ledger's replay contract), and spawn and join sub-flows
    through ``ctx.spawn_flow`` (the child flows' face, using the join the HITL
    hold uses).

    The two wait faces compose in: the human hold (``ctx.wait_signal``, the HITL
    machinery) and the durable timer (``ctx.wait_until``, the hold whose
    resolver is the clock). The cancellation face composes in beside them
    (``ctx.cancellation_requested``, ``ctx.cancel_origin``, and
    ``await ctx.wait_cancelled()``), with live reads through to the attempt's
    cancel carrier, never a snapshot.

    A workflow body declares its context as ``ctx: StepContext``, so the
    checker verifies the body's ``ctx.*`` reads against the real surface."""

    flow_id: JobId
    job_id: JobId
    node_key: str
    attempt: int
    # Runtime-decoded input JSON; no declared input model. Narrow with
    # Model.model_validate(ctx.input).
    input: object
    _pool: asyncpg.Pool
    _wsql: WorkflowSql
    #: This attempt's claim epoch (the emit's cursor-fence's value, the
    #: hold fence's value, the spawn slot's reset key, and the wait/timer/
    #: child-join replay markers' scope — the claim CAS granted it).
    #: REQUIRED: both claim doors grant at least 1
    #: (``_sql_runner.NODE_CLAIM_SQL_TEMPLATE`` and the terminal claim
    #: UPDATE both write ``claim_epoch + 1``), and an unsupplied epoch used
    #: to default to 0, where the hold fence matches nothing, the spawn
    #: cursor never resets, and a wait marker can never reset — the silent
    #: failures. The consumers refuse a
    #: non-positive epoch loudly instead (``reassert_hold``,
    #: ``spawn_flow``'s slot claim, the wait sites' ``require_claim_epoch``).
    #: The direct driver's own claim grants the NEXT epoch atomically with
    #: its attempt; a fleet-claimed row carries its dispatch claim's granted
    #: epoch — the emit's cursor checkpoint fences on the epoch beside the
    #: worker and the attempt (the fence must match the row, or the
    #: checkpoint updates nothing and the emit refuses).
    claim_epoch: int
    _map_index: int | None = None
    _is_loop: bool = False
    #: The loop body's iteration (``None`` outside a loop body): substep
    #: records and unkeyed spawn slot cursors/run keys are scoped to it.
    _loop_iteration: int | None = None
    _ledger_id: JobId | None = None
    #: The registered workflow's name (the signal-model catalog's
    #: key; the hold-context redact hook's resolution).
    _workflow_name: str = ""
    #: The workflow's redact hook (chain → hook — the hold context's
    #: persist-time redact; the crash-window fix).
    _redact: Callable[[str], str] | None = None
    #: This node's claim view's worker (the emit's cursor checkpoint
    #: fences on it ). ``None`` = the context was built without a
    #: claim (a unit-test direct call) — the emit refuses loudly.
    _worker_id: JobId | None = None
    #: the workflow's declared admission control, handed to every
    #: ``ctx.emit_batch`` (``None`` = the explicit unbounded).
    _max_in_flight: int | None = None
    #: whether the claimed node is a compiled ``chain_source`` — the emitter
    #: half of the contract (see :class:`EmitOutsideChainSourceError`).
    #: Fail-closed by default: only the node kind the compiler declares as the
    #: durable logical-source carrier may write a page.
    _is_chain_source: bool = False
    # the emission op's buffer: the attempt's own ProgressEmitter — the runner
    # wires it at the claim seam. None when unwired (direct testing):
    # ctx.progress then validates the shape (the typed door is the authoring
    # contract) and drops the emission (the deliberate no-op — the jobs ctx's
    # unwired pattern), never a crash.
    _progress: ProgressEmitter | None = None
    #: The physical jobs.attempt this context's claim granted (the fence's
    #: ordinal), kept beside the public logical ``attempt``: a source's
    #: public ordinal is the durable carrier's value, the physical claim's
    #: is the row's own counter (the park's refund/remint keeps them
    #: distinct).
    _claim_attempt: int = 0
    #: Durable run-priority override for chain starts emitted by this attempt.
    _run_priority: int | None = None
    #: The claim lease this attempt's row was claimed with (the worker's
    #: ``lock_lease``), threaded by the runner that claimed it. A caller-owned
    #: emit re-stamps ``lock_expires_at`` with it when the caller's own
    #: transaction commits a page, so the source survives its lease lapsing
    #: while the caller's transaction was open. ``None`` = no lease was wired,
    #: and a ``conn=`` emit then refuses loudly rather than guessing one.
    _claim_lease: timedelta | None = None
    #: The claim's pool-checkout bound, threaded by the runner that built this
    #: context and carried into every machinery read the context makes (a
    #: substep's ledger claim and terminal, a wait's markers, a spawn's slot
    #: read, a caller-conn-free cursor read). ``None`` leaves checkouts
    #: unbounded on a raw ``asyncpg.Pool`` and inherits a default bound only
    #: from a pool adapter such as :class:`~taskq.web._pool.BoundedPool`.
    _acquire_timeout: float | None = None
    # ── the runtime info (the context contract — the observability
    # primitive for body authors) ────────────────────────────────────
    flow_name: str | None = None
    queue: str | None = None
    claimed_at: datetime | None = None
    budget_remaining_ms: int | None = None
    _runtime: dict[str, int] = field(default_factory=lambda: dict[str, int]())  # pyright: ignore[reportUnknownVariableType]  # Why: pyright's inference for the slots+frozen dataclass's mutable default degrades; the annotation is the truth.
    #: The scoped substep keys running in this execution (one context per
    #: claim, per loop iteration): the same-name duplicate's guard.
    _substeps_in_flight: set[str] = field(default_factory=lambda: set[str]())
    #: The per-execution wait-call counter (the wait site's deterministic call
    #: identity — ``_ctx_wait.wait_signal`` mints ``call:{attempt}:{seq}``
    #: from it): the body replays the same call order within one execution, so
    #: the Nth wait call's id is stable across the resume's re-execution.
    #: The frozen dataclass's counter: ``object.__setattr__`` at the wait
    #: site, the same escape ``_set_actor_body_task`` keeps.
    _wait_call_seq: int = 0
    # the detached body task's handle, written when the deadline enforcement
    # runs the body in its own task. The enforcement's other designated write —
    # the tx rollback-collision window stamp — is the tx carrier's alone: the
    # wf body runs in no transaction (each statement takes its own
    # acquisition), so there is no ``__aexit__`` ROLLBACK the marker could
    # collide with, no capture boundary, no reader here — the enforcement's
    # protocol split keeps that write off this face.
    _actor_body_task: asyncio.Task[object] | None = None
    # the body's real finish time on the loop's monotonic clock, the
    # rescue's per-attempt stamp. The wf body has no executor thread, so
    # only the enforcement's body frame writes it here.
    _actor_body_finished_at: float | None = None
    # the body's own outcome, (value, exc). The sync dispatch's thread
    # body writes it on the vanilla face only; the enforcement's body
    # frame writes it on both faces, before its finish stamp.
    # Earliest-wins, and the rescue's cancelled arm reads it on either
    # face.
    _actor_body_outcome: tuple[object, BaseException | None] | None = None
    #: This attempt's LIVE cancel carrier (see
    #: :mod:`taskq.workflows.api._ctx_cancel`): the worker's ``JobContext``
    #: when the fleet dispatched this attempt, an injected ``CancelState``
    #: on the direct door, a fresh unset one otherwise. The cancellation
    #: properties read THROUGH it, so mid-body transitions are observed
    #: without this frozen context being rebuilt.
    _cancel: CancelCarrier = field(default_factory=CancelState)
    #: Per-attempt decision bookkeeping (the 64-per-attempt actor cap and its
    #: once-per-attempt notices). Constructed with the context, never shared
    #: across worker slots.
    _decision_state: DecisionAttemptState = field(default_factory=DecisionAttemptState)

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
        """Record one structured, redacted decision for this step execution.

        The same validation, bounds, 64-per-attempt actor cap, and receipt
        semantics as :meth:`taskq.context.JobContext.record_decision`, stamped
        with this execution's workflow coordinates (``step_key``, ``map_index``,
        ``attempt``, ``claim_epoch``, and ``iteration`` inside a loop body). The
        workflow's declared ``redact=`` hook post-composes onto the built-in
        redaction chain. Sink failures never fail the step: they log a
        classified warning and return ``DecisionReceipt(persisted=False,
        error_class=...)``.
        """
        return await _record_decision(
            sink=PoolDecisionSink(self._pool, self._wsql, acquire_timeout=self._acquire_timeout),
            state=self._decision_state,
            log=logger.bind(
                job_id=str(self.job_id),
                step_key=self.node_key,
                map_index=self._map_index,
                attempt=self.attempt,
                claim_epoch=self.claim_epoch,
                iteration=self._loop_iteration,
            ),
            coordinates=DecisionCoordinates(
                job_id=self.job_id,
                origin="actor",
                step_key=self.node_key,
                map_index=self._map_index,
                attempt=self.attempt,
                claim_epoch=self.claim_epoch,
                iteration=self._loop_iteration,
            ),
            redact=self._redact,
            name=name,
            outcome=outcome,
            reason=reason,
            alternatives=alternatives,
            data=data,
            correlation_key=correlation_key,
        )

    def _set_actor_body_task(self, task: asyncio.Task[object]) -> None:
        """Record the deadline-enforced body task. Called by the
        start_to_close enforcement (the consumer's deadline helper, the
        same designated writer the vanilla ``JobContext`` documents) when
        the body runs in its own task, never by body code.

        The start_to_close machinery runs the body in a task so the
        deadline can win over whatever the body does after expiry (a
        cancellation-absorbing return, a hostile ``finally``); the task
        then unwinds ASYNCHRONOUSLY — the handle is the wf face's own
        record of that detached unwind. A carrier supporting the dispatch
        hold receives the same handle: on a fleet claim that is the worker
        JobContext whose shutdown release must wait before re-pending the row.
        ``object.__setattr__`` because the dataclass is frozen; the handle
        is enforcement state that arrives after construction, exactly as
        the vanilla ctx's handles do.
        """
        object.__setattr__(self, "_actor_body_task", task)
        if isinstance(self._cancel, BodyTaskCarrier):
            self._cancel._set_actor_body_task(task)  # pyright: ignore[reportPrivateUsage]  # Why: StepContext is the enforcement's designated mirror onto the fleet carrier's shutdown-hold handle.

    def _record_actor_body_finished_at(self, when: float) -> None:
        """Record the body's real finish time on the loop's monotonic
        clock, keeping the earliest stamp. The enforcement's body frame
        is the only writer here (the sync dispatch's thread-side stamp
        has no wf carrier), never body code. The rescue judges the body
        by when it finished, not by when the enforcement's continuation
        resumed. The enforcement resets it before arming.
        ``object.__setattr__`` because the dataclass is frozen.
        """
        if self._actor_body_finished_at is None or when < self._actor_body_finished_at:
            object.__setattr__(self, "_actor_body_finished_at", when)

    def _record_actor_body_outcome(self, value: object, exc: BaseException | None) -> None:
        """Record the body's own outcome, (value, exc). The enforcement's
        body frame is the only writer here (the sync thread's write is
        vanilla-only), never body code. Per attempt, reset with the stamp
        before arming, earliest-wins. ``object.__setattr__`` because the
        dataclass is frozen.
        """
        if self._actor_body_outcome is None:
            object.__setattr__(self, "_actor_body_outcome", (value, exc))

    def _reset_actor_body_attempt_record(self) -> None:
        """Clear the body's finish stamp and outcome record. Called by
        the start_to_close enforcement before arming a fresh deadline,
        never by body code. ``object.__setattr__`` because the dataclass
        is frozen.
        """
        object.__setattr__(self, "_actor_body_finished_at", None)
        object.__setattr__(self, "_actor_body_outcome", None)

    @property
    def map_index(self) -> int | None:
        """The map item's index (the contract's public name; the private
        field is the runner's wiring)."""
        return self._map_index

    @property
    def hold_epoch(self) -> int | None:
        """The last CONSUMED hold's epoch (a resumed body's answer
        identity; None until a wait consumed an answer). The FROZEN
        ctx's mutable escape: the answer queue's consumption records it
        in the runtime dict (the identity never changes; the answer
        ledger does)."""
        return self._runtime.get("hold_epoch")

    async def cursor(self, *, conn: ConnLike | None = None) -> dict[str, object]:
        """Read this source row's own metadata: the emit transaction's
        checkpoint under the ``emit_cursor`` key. It is ``{}`` before the first
        emit, and the resume's body re-reads it to continue from the last
        committed page (never N-1, never N+1).

        ``conn`` reads through a connection the caller owns inside its own open
        transaction, so a paged body resumes from the pages it has already
        emitted in that transaction rather than from a separate snapshot that
        cannot see them. The connection is preflighted exactly as
        ``emit_batch(conn=...)``'s is, with the same refusals and the same
        :class:`EmitTransactionError`, because a wrong-database read would
        answer ``{}`` ("no page committed") and re-emit page one."""
        from taskq.workflows._emit import (
            EMIT_CURSOR_KEY,
            caller_conn_guard,
            verify_caller_transaction,
        )

        statement = render_sql(SOURCE_CURSOR_SQL_TEMPLATE, self._wsql.schema)
        if conn is not None:
            async with caller_conn_guard(conn):
                await machinery_statement(
                    verify_caller_transaction(conn, self._pool),
                    operation="caller transaction preflight",
                )
                raw = await machinery_statement(
                    conn.fetchval(statement, self.job_id, EMIT_CURSOR_KEY),
                    operation="caller-owned cursor read",
                )
        else:
            async with machinery_region(
                self._pool, timeout=self._acquire_timeout, operation="emit cursor read"
            ) as pooled:
                raw = await pooled.fetchval(statement, self.job_id, EMIT_CURSOR_KEY)
        if raw is None:
            return {}
        decoded: Any = _json_loads(raw) if isinstance(raw, str) else raw
        assert isinstance(decoded, dict), "the cursor checkpoint is a jsonb object"
        return cast("dict[str, object]", decoded)

    async def emit_batch(
        self,
        children: Sequence[EmitChild],
        *,
        cursor: dict[str, object],
        backpressure_timeout_s: float = 30.0,
        conn: ConnLike | None = None,
    ) -> tuple[JobId, ...]:
        """This page's chain starts, the edges, and this node's cursor
        checkpoint are written in one transaction while the source stays
        ``running`` (see ``taskq.workflows._emit`` for the fork-atomicity
        rule at page granularity; a kill at any statement window rolls the
        whole page back). Each yield of the paged generator body is one
        ``ctx.emit_batch`` call.

        ``conn`` joins the caller's open transaction: the body's own
        application writes and this page then commit or roll back together
        (``_emit.emit_batch``'s contract: preflight, savepoint, canonical
        lock order, and whole-page poison refusal). A connection this context
        cannot verify is refused with :class:`taskq.workflows.EmitTransactionError`.

        The caller-owned transaction contract:

        * ``conn`` must be an ``asyncpg.Connection`` or
          ``asyncpg.pool.PoolConnectionProxy``. Other wrappers, such as
          SQLAlchemy's ``AsyncConnection``, are refused with
          ``EmitTransactionError``; unwrap to ``.driver_connection`` or open
          the transaction on an asyncpg connection or pool.
        * Before taking any lock or writing, ``emit_batch`` and
          ``ctx.cursor(conn=...)`` inspect ``conn`` with ``pg_catalog``-qualified
          reads that a caller-modified ``search_path`` cannot spoof:
          ``transaction_isolation``, ``transaction_read_only``,
          ``current_database()``, and ``(pg_control_system()).system_identifier``,
          together with asyncpg's ``is_closed()`` and ``is_in_transaction()``.
          Anything other than an asyncpg-owned, open, ``READ COMMITTED``,
          read-write transaction on the pool's own database and cluster raises
          ``EmitTransactionError``, a deterministic ``WorkflowRunError``
          subclass that is never retried and never parked. A raw-SQL ``BEGIN``,
          meaning a transaction asyncpg did not open, is refused by the managed
          savepoint, which converts asyncpg's ``InterfaceError``. Roles without
          ``pg_control_system`` access are refused fail-closed too. Transport
          and aborted-transaction errors propagate unchanged.
        * Cluster identity is ``(current_database(), system_identifier)``,
          resolved once per pool and cached. It is primed before a
          ``chain_source`` body runs, so the page's own ``conn=`` call resolves
          it from the cache and performs no pool acquire. If the pool cannot be
          read, the prime is a logged best-effort miss and never fails the
          body. A restricted ``pg_control_system`` role is an authoring or
          configuration error and is refused deterministically with
          ``EmitTransactionError``, while a saturated pool is transient and
          raises a ``TimeoutError`` after the one-second bounded checkout; the
          runner reclaims the attempt without spending its retry budget, so
          the next claim completes the source once the pool frees a connection.
          A writable physical clone from ``pg_basebackup`` or PITR keeps the
          same ``system_identifier``, so this check cannot tell it apart from
          the primary cluster; point ``conn`` at the pool's own cluster
          yourself.
        * Single-task connection ownership: asyncpg keeps one top-level
          transaction per connection, and a concurrent
          ``async with conn.transaction()`` silently becomes a nested savepoint
          whose commit only runs ``RELEASE SAVEPOINT``. TaskQ refuses an
          overlapping in-flight ``conn=`` call on the same connection, keyed on
          the connection object, so one connection serves one unit of work at a
          time. Parallel pages need one connection each.
        * Savepoint isolation: each ``conn=`` page runs inside
          ``async with conn.transaction()``, a savepoint within your open
          transaction. If ``EmitFencedError``, ``PageDivergedError``, or
          ``MapIndexExhaustedError`` is raised and caught, the savepoint rolls
          back and committing your outer transaction leaves no leaked children,
          edges, or cursor changes.
        * No TaskQ pool acquires after identity priming: every emit and cursor
          statement runs on ``conn``. The only thing read from the pool is its
          ``(database, cluster)`` identity, which is cached per pool and primed
          before a ``chain_source`` body runs. A cold cache can require one
          bounded identity checkout, as described above.
        * Whole-page poison refusal: under ``conn=``, any ``map_index`` past
          the schema's ceiling raises ``MapIndexExhaustedError`` before any
          write, so a partial page is never committed.
        * Admission lock ordering: after confirming the page fits, a ``conn=``
          page takes
          ``pg_catalog.pg_advisory_xact_lock(hashtext(<flow_id>))`` before
          touching the source row, on both the reserved-replay and unreserved
          paths, which prevents lock-order inversion across multi-page
          transactions. If a locked recheck rejects the page inside its
          savepoint, rolling back the savepoint releases the lock immediately.
          An admitted page's ``RELEASE SAVEPOINT`` holds the lock until your
          outer commit or rollback, serializing sibling emitters and the
          promotion drain for that run.
        * Codecs and ``search_path`` safety: JSONB parameters are bound
          text-first (``::text::jsonb``, ``::text[]::jsonb[]``), so custom
          ``jsonb`` codecs on your pool cannot corrupt payloads or cursors, and
          every emit statement is ``pg_catalog``-qualified. The
          ``INSERT INTO jobs`` also fires the invoker-rights
          ``notify_job_insert`` trigger under your session's ``search_path``,
          so keep ``pg_catalog`` reachable and unshadowed; a schema that
          defines its own ``text`` or ``convert_to`` ahead of ``pg_catalog``
          breaks the trigger. That misconfiguration is refused deterministically
          as ``EmitTransactionError`` and rolls the page savepoint back whole.
        * Lease refresh without session settings: the cursor checkpoint
          refreshes ``last_heartbeat_at`` and ``lock_expires_at`` from the
          claim's lease and leaves a one-lease reclaim deferral on commit, so a
          caller that commits slightly past its emit-time lease is not
          reclaimed mid-page. TaskQ never issues ``SET LOCAL`` on ``conn``,
          because such a setting would leak past ``RELEASE SAVEPOINT`` into
          your outer transaction.
        * Capacity control still applies: if the page does not fit,
          ``EmitBackpressure`` is raised with nothing written and your
          transaction remains usable. Let it escape the caller body: the park,
          and the resume from the last committed checkpoint, happen only
          because that control signal reaches the runner. Catching and
          swallowing it returns your body normally, the source then finalizes
          ``succeeded`` with its previous cursor, and the refused page is
          silently omitted from the run.
        * Keep transactions short: heartbeats renew other jobs with
          ``SKIP LOCKED``, so holding the source row does not stall sibling
          renewals on the worker. The source row's own lease cannot be renewed
          until your transaction commits. Long caller transactions also hold
          the run's admission lock and, past ``lock_lease``, trigger the
          ``TaskQRunningLeaseExpired`` alert.
        * Fleet only: re-stamping the claim lease requires a real lease.
          ``workflows.run()`` constructs ``FlowRunner`` without
          ``lock_lease=``, so ``conn=`` emits under it raise
          ``EmitTransactionError``. Run under a fleet worker or an explicit
          ``FlowRunner(..., lock_lease=...)``.

        ``backpressure_timeout_s`` is accepted for compatibility and is
        diagnostic input only: no value turns healthy saturation into a
        failure. A page whose width alone can never fit under the declared
        bound raises ``ValueError`` immediately, so shrink the page or raise
        the bound.
        """
        from taskq.workflows._emit import emit_batch as _emit_batch

        if self._worker_id is None:
            raise WorkflowRunError(
                "ctx.emit_batch ran without this node's claim view — the "
                "emit's cursor checkpoint fences on the claim (worker, "
                "attempt, epoch), which this context does not carry"
            )
        if not self._is_chain_source:
            raise EmitOutsideChainSourceError(self.node_key)
        return await _emit_batch(
            self._pool,
            self._wsql,
            flow_id=self.flow_id,
            source_id=self.job_id,
            worker_id=self._worker_id,
            attempt=self._claim_attempt,
            claim_epoch=self.claim_epoch,  # the claim view's fence epoch
            children=children,
            cursor=cursor,
            max_in_flight=self._max_in_flight,
            backpressure_timeout_s=backpressure_timeout_s,
            run_priority=self._run_priority,
            conn=conn,
            claim_lease=self._claim_lease,
            acquire_timeout=self._acquire_timeout,
        )

    async def progress(
        self,
        pct: int | None = None,
        message: str | None = None,
        # jsonb boundary: arbitrary optional JSON validated by progress_schema=; the runtime requires a dict.
        data: dict[str, object] | None = None,
    ) -> None:
        """Report the node's progress:
        ``await ctx.progress(75, "page 3/4", {"page": 3})``.

        The emission is typed and bounded: ``pct`` is an int from 0 to 100 or
        ``None``; ``message`` is character-capped; ``data`` is jsonb, capped
        with the ``__truncated__`` marker (the truncation shape) and validated
        against the node's declared payload schema when one is given
        (``step(body, ..., progress_schema=Model)``, the gate-declaration
        pattern). A wrong shape is refused with a ``TypeError``, raised by the
        internal ``ProgressRefusedError`` subclass.

        Progress is best-effort by construction: observability degrades first,
        never correctness. The call updates an in-memory buffer latest-wins and
        arms the cadence flush (~20 deltas/s at the 50 ms cadence). It never
        awaits the network and never touches the finalize path; the attempt's
        final flush runs bounded before the node's finalize transactions. A
        flush that fails is counted on the record (the emitter's
        ``write_errors``, with the first loss warned), and a node whose every
        flush fails still terminalizes normally. A lost emission costs
        freshness; a blocked node costs correctness.
        """
        emitter = self._progress
        if emitter is None:
            # Unwired (direct testing): the deliberate no-op — but the
            # typed door is still the authoring contract (a wrong shape is
            # refused here too, never silently swallowed: the author's
            # test then sees the refusal their production run will get).
            validate_emission(pct, message, data, None)
            return
        # the emitter's own validating door — the buffer's private write is
        # never reached around the gate.
        await emitter.emit(pct, message, data)

    async def substep(
        self,
        name: str,
        fn: Callable[..., Awaitable[object]],
        *args: object,
        idempotent: bool = True,
    ) -> object:
        """Run *fn* once per calling node execution, loop iteration, and name;
        replay returns the recorded result. Pre-wait side effects are
        substep-ledgered and replay cheaply.

        The first run returns *fn*'s result; a replay returns the decoded
        ledger JSON, so the return type is ``object``. Validate with
        ``Model.model_validate(...)`` when a model is needed.

        The same name in two nodes, two map children, two maps, or two loop
        iterations is a different record. The same name twice in one execution
        replays a ``succeeded`` record. A re-call after a failed one in the
        same attempt runs *fn* again and records that run's outcome (the claim
        re-opens the failed row), so a later call, a retry, or a hold resume
        replays a new ``succeeded`` result. If the re-call fails, its newest
        error replaces the old one and the next invocation runs *fn* again. A
        call made while one with the same name is still running raises
        :class:`DuplicateSubstepError` before any SQL; the guard does not
        cancel the running call. Uncaught, it fails the node on its first
        attempt, and in a loop body the loop exhausts as a body failure whose
        message names the class. ``idempotent=False`` calls write no row and
        are exempt.

        The connection is never yours, body: the claim and the terminal write
        each take their own acquisition, and between them the body runs with no
        pool connection held. A hot map fan-out's concurrent substeps are
        bounded by the workers, never by the execution pool's connection count;
        holding one connection across *fn* would throttle a 300-child fan-out
        to the execution pool's finite size.

        The name is ``substep``, not ``step``: the wiring verb ``step()``
        already owns that name with different semantics (a graph node's
        declaration versus a node's inner ledgered effect). The substep is the
        step ledger's own vocabulary, and ``wf_step_ledger`` rows make committed
        results replayable. External effects still need their own idempotency:
        a crash after *fn* performs an effect but before its terminal write can
        repeat that effect on the next attempt."""
        scope = (
            str(self.job_id)
            if self._loop_iteration is None
            else f"{self.job_id}.iter{self._loop_iteration}"
        )
        key = f"{scope}/{name}"
        # Legacy pre-scoping rows carried the bare name (remove this leg once
        # no pre-upgrade live run can exist); the node's own claim rows and a loop's
        # <key>.iter<n> rows (every n: a lapsed driver can see a later one) share
        # that spelling, so they are never a legacy record; n is the driver's
        # canonical ASCII integer, so a look-alike name keeps its legacy leg
        iter_prefix = f"{self.node_key}.iter"
        n = name[len(iter_prefix) :]
        self_named = name == self.node_key or (
            self._loop_iteration is not None
            and name.startswith(iter_prefix)
            and n.isascii()
            and n.isdigit()
            and (n == "0" or n[0] != "0")
        )
        steps = WorkflowSteps(
            self._pool,
            self._wsql,
            flow_id=self.flow_id,
            job_id=self.job_id,
            map_index=self._map_index,
            attempt=self._claim_attempt,
            claim_epoch=self.claim_epoch,
            redact=self._redact,
            legacy_step_key=None if self_named else name,
            legacy_iteration_key=(
                None if self._loop_iteration is None else f"{iter_prefix}{self._loop_iteration}"
            ),
            acquire_timeout=self._acquire_timeout,
        )
        if not idempotent:
            return await steps.step(key, fn, *args, idempotent=False)
        if key in self._substeps_in_flight:  # before any SQL: the first claim is never re-stamped
            raise DuplicateSubstepError(
                f"ctx.substep({name!r}) is already running in this node execution; "
                "concurrent substeps need distinct names"
            )
        self._substeps_in_flight.add(key)
        try:
            return await steps.step(key, fn, *args)
        finally:
            self._substeps_in_flight.discard(key)

"""Typed early-exit and manual retry support: early exit completes the flow
and marks downstream nodes skipped, while manual resume performs an audited,
CAS-guarded re-arm of a terminal-failed node's retry ladder.

Module homes: the ``Exit`` sentinel's declaration lives in
``api/_graph``; the engine's ``finalize_node``/``fan_in_skip`` own the
row mechanics; the runner's exit face here.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import TYPE_CHECKING, Any, Protocol
from uuid import UUID

import asyncpg
import structlog

from taskq._json import loads as _json_loads
from taskq.backend._cancel_notify import (
    CANCEL_NOTIFY_TRANSPORT_TIMEOUT_S,
    NOTIFY_STATEMENT,
    cancel_notify_channels,
    cancel_notify_payload,
    fire_cancel_notify,
    record_cancel_notify_sent,
)
from taskq.backend._protocol import JobId
from taskq.constants import (
    WF_CANCEL_METADATA_KEY,
    WF_CANCEL_PRINCIPAL_KEY,
    WF_CANCEL_REASON_KEY,
)
from taskq.obs import get_logger
from taskq.workflows._decision_events import (
    emit_exit_selected,
    emit_step_skipped,
    exit_metadata,
)
from taskq.workflows._sql import BLOCKING_REASON_CHAIN_BARRIER
from taskq.workflows._sql_run_reservation import RELEASE_DEAD_RUN_SLOTS_FOR_FLOW_SQL
from taskq.workflows._types import FinalizeResult, _jsonb
from taskq.workflows.api._runner_errors import WorkflowRunError
from taskq.workflows.api._sql_runner import (
    CANCEL_ROOT_SQL_TEMPLATE,
    RETRY_DESCENDANTS_SQL,
    RETRY_FLOW_REOPEN_SQL_TEMPLATE,
    RETRY_NODE_CAS_SQL_TEMPLATE,
    RETRY_REOPEN_CLOSURE_SQL_TEMPLATE,
    RETRY_SKIP_REARM_SQL_TEMPLATE,
    cancel_run_nodes,
    render_sql,
)
from taskq.workflows.engine import finalize_node, render_workflow_sql

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from taskq.connections import CheckoutPool
    from taskq.workflows._sql import WorkflowSql

__all__ = ["ExitOps"]

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


class _ExitHost(Protocol):
    """The runner surface the exit machinery reads (the split's typed
    seam — the fields live on the runner, the machinery here)."""

    pool: asyncpg.Pool
    wsql: WorkflowSql
    schema: str
    compiled: Any
    _worker_id: JobId
    # Host-side gate for bounded-run emit-capacity probes and post-COMMIT
    # drain triggering.
    _emit_capacity: bool
    #: The runner's pool-checkout bound (its own settlement deadline).
    _acquire_timeout: float

    def _redact_hook(self) -> Callable[[str], str] | None: ...

    async def _drain_created_intent(self, flow_id: JobId, intent_created: bool) -> None: ...

    async def _project_auto(
        self, flow_id: JobId, node_id: JobId, kind: str, payload: dict[str, Any]
    ) -> None: ...


class ExitOps(_ExitHost):
    """The runner's exit/resume mixin (the machinery's home; the runner
    composes it)."""

    __slots__ = ()

    async def _finalize_exit(
        self,
        flow_id: JobId,
        row: dict[str, Any],
        attempt: int,
        node: Any,
        exit_result: dict[str, object],
        *,
        exit_tag: str,
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: datetime | None = None,
    ) -> FinalizeResult:
        """Typed early-exit: the body returned ``Exit(payload)`` — the node
        terminal-succeeds with the typed payload (the envelope records the
        exit), and every non-terminal downstream node is marked skipped
        (``{"skipped": true, "exit_from": <node>}``, with zero ledger rows
        and without running join firing). Once all rows are terminal, the
        derivation reports the workflow complete. The ledger records the exit
        on the exited node's own terminal row keyed on exact claim identity
        (row id + claimed_at).

        *exit_result* is the envelope the body boundary already encoded and
        validated (an unencodable payload is an authoring failure the body
        ladder names, never a machinery escape): one producer of the envelope,
        so this tail cannot encode a second, divergent shape.
        """
        step_key: str = row["step_key"]
        # The exited node and this compiled closure commit together in tx1.
        # A cancelled or fenced exit's converted outcome writes no skips.
        descendants = tuple(sorted(self._descendants_of(step_key)))
        exited_metadata = exit_metadata(
            step_key,
            exit_result.get("value"),
            exit_tag,
            redact=self._redact_hook(),
        )
        exit_final = await finalize_node(
            self.pool,
            self.wsql,
            flow_id=flow_id,
            job_id=JobId(row["id"]),
            step_key=step_key,
            worker_id=self._worker_id,
            attempt=attempt,
            claim_epoch=claim_epoch,
            outcome="succeeded",
            result=exit_result,
            metadata={"wf_exit": exited_metadata},
            map_index=row["map_index"],
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            emit_capacity=self._emit_capacity,
            exit_descendants=descendants,
            acquire_timeout=self._acquire_timeout,
        )
        await self._drain_created_intent(flow_id, exit_final.intent_created)
        if exit_final.applied and exit_final.outcome == "succeeded":
            # STRICTLY POST-COMMIT: the transition is durable and the events are
            # best-effort (the shared record_decision swallow owns failures).
            await emit_exit_selected(
                self.pool,
                self.wsql,
                job_id=JobId(row["id"]),
                step_key=step_key,
                map_index=row["map_index"],
                attempt=attempt,
                claim_epoch=claim_epoch,
                exit=exited_metadata,
                skipped_keys=[node.step_key for node in exit_final.skipped],
                acquire_timeout=self._acquire_timeout,
            )
            for skipped_node in exit_final.skipped:
                await emit_step_skipped(
                    self.pool,
                    self.wsql,
                    job_id=skipped_node.job_id,
                    step_key=skipped_node.step_key,
                    map_index=skipped_node.map_index,
                    cause="exit",
                    source=step_key,
                    acquire_timeout=self._acquire_timeout,
                )
        return exit_final

    def _descendants_of(self, node_key: str) -> set[str]:
        """The compiled graph's transitive downstream of one node (the
        wiring's children adjacency — the exit's marked set)."""
        children: dict[str, list[str]] = {}
        for key, node in self.compiled.nodes.items():
            # A chain barrier's reserved wait is downstream of its source even
            # though it deliberately has no wf_edge; an early exit must skip
            # that barrier and its ordinary consumers with the rest of the graph.
            for parent in node.waits_on:
                children.setdefault(parent, []).append(key)
        seen: set[str] = set()
        frontier = [node_key]
        while frontier:
            current = frontier.pop()
            for child in children.get(current, ()):
                if child not in seen:
                    seen.add(child)
                    frontier.append(child)
        return seen

    async def retry_node(
        self,
        flow_id: JobId,
        node_key: str,
        *,
        principal: Any = None,
        reason: str | None = None,
    ) -> bool:
        """The
        id-addressed verb ``retry_workflow_node`` is the one manual-resume
        implementation — this module's own parallel re-derivation (a
        second CAS + closure + audit walk) was dead in production and
        STALE (it lacked the FOR-UPDATE serialization, the exit-skip
        re-arm, and the cancelled-run refusal the verb carries —
        the exact drift a copy invites). The runner's historical call
        shape stays (the phase-3 pins compose it), riding the verb's
        law. The import is the LAZY PUBLIC-SEAM form (the routes' own
        shape) so every caller patches one name. Returns ``True`` when
        the CAS granted the re-arm (the verb's row count > 0)."""
        from taskq.workflows import retry_workflow_node

        granted = await retry_workflow_node(
            self.pool,
            schema=self.schema,
            flow_id=flow_id,
            node_key=node_key,
            reason=reason,
            principal=principal,
            acquire_timeout=self._acquire_timeout,
        )
        return granted > 0


# ── the run-operator verbs (the id-addressed forms ) ───────────────
#
# The runner's methods own the rows work for a compiled flow; the CLI's
# ``flows cancel`` / ``flows retry`` address a run by ID (no compiled
# definition to import) — these forms carry the same statements for the
# id-addressed caller. One engine, two surfaces: the rows work lives
# once per shape.


async def _cancel_one_run(
    pool: CheckoutPool,
    *,
    schema: str,
    flow_id: JobId,
    reason: str | None,
    principal: Any,
    acquire_timeout: float | None = None,
) -> int:
    """one run's cancel (the tx the two verbs share): the root flip is
    the linearization point; every non-terminal node + held signal
    resolves in the same snapshot; terminal rows untouched; IDEMPOTENT.
    Returns the held signals cancelled (0 when the run was already
    terminal — the idempotent no-op).

    The operator's record rides the flip: ``metadata.wf_cancel`` carries
    the bounded, redacted reason and principal onto the root and every
    targeted node (the running body's ``cancel_reason`` /
    ``cancel_principal`` read it through the worker's cancel poll), and the
    rows still running after the statement get a post-COMMIT cancel
    NOTIFY aimed at the worker holding each one — the sub-second wake-up;
    their own ``cancel_phase`` / ``cancel_requested_at`` columns stay the
    durable request when the knock is lost.

    *acquire_timeout* bounds this run's own pool checkout.
    """
    from taskq.audit import bound_reason, principal_subject
    from taskq.workflows.api._hitl import cancel_run_signals

    bounded_reason = bound_reason(reason or "cancel_workflow", 500)
    cancel_record = {
        WF_CANCEL_METADATA_KEY: {
            # The operator's own reason, ``None`` when none was given: the
            # record must agree with ``admin_audit.reason`` and with the
            # documented ``ctx.cancel_reason`` contract (no reason = no
            # reason), while ``error_message`` keeps its non-null default.
            WF_CANCEL_REASON_KEY: bound_reason(reason, 500),
            WF_CANCEL_PRINCIPAL_KEY: principal_subject(principal),
        }
    }
    cancel_record_param = _jsonb(cancel_record)

    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        # the cancel's flip is a mutation — the event names it.
        flipped = await conn.fetchrow(
            render_sql(CANCEL_ROOT_SQL_TEMPLATE, schema),
            flow_id,
            bounded_reason,
            cancel_record_param,
        )
        if flipped is None:
            return 0  # already terminal — idempotent
        # Flip non-terminal nodes and fence current claims for terminalised
        # rows in this same transaction; rows left running (cooperative
        # phase-1) are returned as the post-commit cancel NOTIFY wake-up set.
        notify_targets = await cancel_run_nodes(
            conn,
            schema=schema,
            flow_id=flow_id,
            cancel_record_param=cancel_record_param,
        )
        if flipped["run_reserved"]:
            # This must follow the node cascade's fresh snapshot: dispatch does
            # not lock the root, so a claim committed after the root statement's
            # snapshot is invisible to a release CTE embedded there. This later
            # statement sees that running body and honors the cooperative drain.
            await conn.execute(
                render_sql(RELEASE_DEAD_RUN_SLOTS_FOR_FLOW_SQL, schema),
                [flow_id],
            )
        held = await cancel_run_signals(conn, schema=schema, workflow_id=flow_id)
        # The cancelled run's run-level terminal hook: settled in the cancel's own
        # transaction when the graph has already drained, withheld (and left to
        # the final cooperative unwind or the backstop) while a peer still runs.
        from taskq.workflows._effects import settle_terminal_hook_for_flow

        wsql = render_workflow_sql(schema)
        intent_created = await settle_terminal_hook_for_flow(
            conn, wsql, flow_id
        )  # the audit row (the caller owns the tx — the same-tx
        # guarantee; the lazy import keeps the layering).
        from taskq.audit import record_admin_action

        await record_admin_action(
            conn,
            schema=schema,
            principal=principal,
            action="workflow.cancel",
            target_type="workflow_run",
            target_id=str(flow_id),
            reason=reason,
            detail={"held_signals_cancelled": held},
        )
    if intent_created:
        # STRICTLY POST-COMMIT and best-effort: the cancel committed, and the
        # leader's outbox drain is the durable backstop for the delivery.
        from taskq.workflows._effects import deliver_settled_terminal_intents

        await deliver_settled_terminal_intents(pool, wsql, timeout=acquire_timeout)
    # POST-COMMIT, strictly: the knock only ever names a committed request,
    # and a transport failure or timeout degrades to the warning below —
    # the cancel call itself already succeeded.
    await _notify_cancel_targets(
        schema=schema,
        pool=pool,
        targets=_notify_targets_from(notify_targets),
        acquire_timeout=acquire_timeout,
    )
    return int(held) + 1


async def _notify_cancel_targets(
    *,
    schema: str,
    pool: CheckoutPool,
    targets: Sequence[Any],
    acquire_timeout: float | None = None,
) -> None:
    """Wake the workers holding rows a cancel just left running.

    Best-effort by design (the shared cancel NOTIFY transport): the row's
    ``cancel_requested_at`` is the request and the worker's heartbeat poll
    is the durable backstop, so a NOTIFY that fails, or one that never
    answers its transport bound, is logged with the targets it lost and
    swallowed — never surfaced as a failed cancellation."""
    if not targets:
        return
    channels: list[str] = []
    payloads: list[str] = []
    for target in targets:
        worker_id = target["locked_by_worker"]
        payload = cancel_notify_payload(JobId(target["id"]), worker_id)
        channels.extend(cancel_notify_channels(schema, worker_id))
        payloads.extend([payload, payload])
    try:
        # Checkout is transport too: an exhausted or black-holed pool must
        # not hold an already-committed cancel forever before the execute's
        # own bound gets a chance to run. One outer bound covers both.
        async with asyncio.timeout(CANCEL_NOTIFY_TRANSPORT_TIMEOUT_S):
            async with pool.acquire(timeout=acquire_timeout) as notify_conn:
                await fire_cancel_notify(notify_conn, NOTIFY_STATEMENT, channels, payloads)
        record_cancel_notify_sent(schema, len(channels))
    except Exception:  # Why: the cancel is already committed; a NOTIFY is transport, and the heartbeat poll is the durable backstop (the shared cancel-notify contract).
        logger.warning(
            "cancel-run-notify-failed",
            job_ids=[str(target["id"]) for target in targets],
            target_count=len(targets),
            exc_info=True,
        )


def _notify_targets_from(raw: Any) -> list[dict[str, Any]]:
    """Decode a statement's ``jsonb_agg`` of ``{id, locked_by_worker}`` into
    the target rows :func:`_notify_cancel_targets` consumes — the shape a
    sibling/peer settle returns for the workers it left running under a
    cooperative cancel. Empty for a null or absent aggregate."""
    decoded = _json_loads(raw) if isinstance(raw, str) else raw
    if not decoded:
        return []
    return [
        {
            "id": UUID(str(target["id"])),
            "locked_by_worker": UUID(str(target["locked_by_worker"])),
        }
        for target in decoded
        if target.get("locked_by_worker") is not None
    ]


async def cancel_cascade(
    pool: CheckoutPool,
    *,
    schema: str,
    flow_id: JobId,
    reason: str | None,
    principal: Any,
    acquire_timeout: float | None = None,
) -> int:
    """The WORKLIST WALK, never
    Python recursion (the pre-fix shape recursed per child — a
    1200-deep cascade raised ``RecursionError`` at the operator and
    left hundreds of runs running), and the children are read from the
    ROWS' crash-safe ``parent_flow_id`` direction first — the receipts
    are the accelerator, the rows the law (the pre-fix shape walked
    the receipts alone: a child created but never receipted — the crash
    between create and receipt-write — ESCAPED the cascade forever, the
    orphan window). Each run's cancel is atomic in its own tx
    (eventually-consistent per child, idempotent by the terminal
    refusal); the walk is bounded by the run tree's own size."""
    from taskq.workflows._childflow import CHILD_FLOWS_OF_RUN_SQL_TEMPLATE

    frontier: list[JobId] = [flow_id]
    seen: set[str] = set()
    held = 0
    while frontier:
        current = frontier.pop()
        current_key = str(current)
        if current_key in seen:
            continue
        seen.add(current_key)
        cascaded = current_key != str(flow_id)
        held += await _cancel_one_run(
            pool,
            schema=schema,
            flow_id=current,
            reason=(
                f"cascaded from {flow_id}: {reason or 'cancel_workflow'}" if cascaded else reason
            ),
            principal=principal,
            acquire_timeout=acquire_timeout,
        )
        # both directions — the rows' law + the receipts' accelerator. ,
        # collected after the run's own cancel committed: the parent's cancel
        # is the linearization point, the children's cancels follow it.
        async with pool.acquire(timeout=acquire_timeout) as conn:
            child_rows = await conn.fetch(
                render_sql(CHILD_FLOWS_OF_RUN_SQL_TEMPLATE, schema), current
            )
        frontier.extend(JobId(row["cid"]) for row in child_rows)
    return held


async def cancel_workflow_run(
    pool: CheckoutPool,
    *,
    schema: str,
    flow_id: JobId,
    reason: str | None = None,
    principal: Any = None,
    acquire_timeout: float | None = None,
) -> int:
    """The cancel: the flow flip is the linearization
    point; every non-terminal node + held signal resolves in the same
    snapshot; the CASCADE walks the children ITERATIVELY (the worklist
    — depth 1200 cancels clean, no RecursionError) from the
    ROWS' parent links first (the orphan window is closed —
    the crash-safe direction is the law, the receipts the accelerator).
    Running children take the existing two-phase cooperative cancel;
    terminal rows untouched; IDEMPOTENT (cancel twice = one cancel — a
    terminal root updates nothing). Auditability: "who cancelled
    this" is a ROW, not a log line.

    ``acquire_timeout`` bounds each pool checkout the cancel and its cascade
    make. ``None`` is unbounded on a raw ``asyncpg.Pool`` and inherits a
    default bound only from a pool adapter such as
    :class:`~taskq.web._pool.BoundedPool`."""
    return await cancel_cascade(
        pool,
        schema=schema,
        flow_id=flow_id,
        reason=reason,
        principal=principal,
        acquire_timeout=acquire_timeout,
    )


async def retry_workflow_node(
    pool: CheckoutPool,
    *,
    schema: str,
    flow_id: JobId,
    node_key: str,
    reason: str | None = None,
    principal: Any = None,
    acquire_timeout: float | None = None,
) -> int:
    """MANUAL RESUME, id-addressed: the ExitOps' own CAS
    statements for the caller that addresses the run BY ID (no compiled
    definition to import). A cancelled run REFUSES (the cancel was
    deliberate — re-opening it is a second decision, not a resume).
    The row.

    * Root key protection: ``node_key='__flow__'`` matches nothing (guarded
      in SQL) and returns 0 so the root row is never re-armed by per-node
      retry; re-running an entire flow requires a new run.
    * the CANCEL/RETRY SERIALIZATION: the root's status read
      takes ``FOR UPDATE`` — a cancel committing between the read and
      the CAS can no longer strand a PENDING node under a CANCELLED
      root: the refusal is race-free (the read sees the cancel's flip),
      and a retry that wins the lock serializes the cancel BEHIND its
      own commit (the cancel's cascade then flips the re-armed node —
      never a pending row under a cancelled root, the wedged-forever
      shape).
    * the EXIT-SKIPPED BRANCHES RE-ARM: the grant re-opens the
      run's skip-envelope rows (``result @> '{"skipped": true}'`` — the
      engine's own SKIPPED_RESULT contract, the typed early-exit's
      downstream mark) — pending, the envelope CLEARED — so the resumed
      run re-runs the cut-short work the resume promised (the count
      rides the audit row).

    Returns the number of NODE ROWS the CAS re-armed (0 when nothing
    was resumable — the node is live, unknown, not terminal-failed, or
    the run's own root key). the ROW COUNT, not A GRANT BIT: a MAP's failed children share one step key —
    one key's grant re-arms every failed row of the key at once, and
    the caller's applied-count counts ROWS (the audit row carries the
    count beside the key's).

    ``acquire_timeout`` bounds each pool checkout the retry makes. ``None`` is
    unbounded on a raw ``asyncpg.Pool`` and inherits a default bound only from
    a pool adapter such as :class:`~taskq.web._pool.BoundedPool`."""
    from taskq.audit import record_admin_action

    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        # the lock is the serialization point. A cancel's root flip now either
        # landed before this read (the refusal below sees it) or waits behind
        # this transaction's commit (the cancel's cascade then flips the
        # re-armed node). The bare read's gap was the wedge: a pending node
        # under a cancelled root, forever.
        root = await conn.fetchval(
            render_sql("SELECT status FROM {schema}.jobs WHERE id = $1 FOR UPDATE", schema),
            flow_id,
        )
        root_status = "" if root is None else str(root)
        if root_status == "cancelled":
            raise WorkflowRunError(
                f"run {flow_id} is cancelled — re-opening it is a second decision, "
                "not a resume (create a new run, or un-cancel deliberately)"
            )
        wsql = render_workflow_sql(schema)
        # PRIOR-EPOCH SETTLEMENT, strictly before the reopen advances the run's
        # incarnation: a still-terminal epoch carrying an unsettled run-level
        # hook earns its intent under this root lock, before the CAS makes its
        # graph live again. After this point the epoch can never settle, so a
        # withheld settlement fails the reopen instead of radiating silently.
        from taskq.workflows._effects import settle_terminal_hook_for_flow

        prior_epoch_settled = await settle_terminal_hook_for_flow(conn, wsql, flow_id)
        rows = await conn.fetch(render_sql(RETRY_NODE_CAS_SQL_TEMPLATE, schema), flow_id, node_key)
        # Even a no-op CAS may have settled the prior epoch above. Leave through
        # the common post-commit delivery rather than returning that intent into
        # an undelivered wait for the leader.
        # THE ORDINARY-MEMBER GATE: re-opening the run's closure, re-arming its
        # exit-skipped branches and reopening the terminal root are the
        # ORDINARY graph's resume. A post-terminal obligation leaf (a durable
        # terminal effect, a loop escalation) belongs to a run that has
        # already finished: re-arming it must not flip the root back to
        # 'running', clear its finished stamp, bump its run_epoch or re-run the
        # branches an exit skipped — it is that leaf's own work. The statement
        # reports the verdict per re-armed row.
        ordinary_rearmed = any(bool(row["is_ordinary"]) for row in rows)
        if ordinary_rearmed:
            from taskq.backend.statemachine import TERMINAL_STATUSES

            if root_status in TERMINAL_STATUSES and not prior_epoch_settled:
                # A TERMINAL root's epoch is the one a reopen strands: its live
                # graph is gone, so nothing will ever drain it into a settleable
                # state again. Read the marker rather than inferring it — a run
                # that never declared a hook has nothing to lose here.
                hook_pending = await conn.fetchval(
                    render_sql(
                        "SELECT metadata ? '{pending_key}' FROM {schema}.jobs WHERE id = $1",
                        schema,
                    ),
                    flow_id,
                )
                if hook_pending:
                    # The transaction rolls back with the CAS.
                    raise WorkflowRunError(
                        f"run {flow_id}'s current run epoch still owes its "
                        "on_terminal hook: the run-level terminal hook could not settle "
                        "(another ordinary node can still do work), and reopening the "
                        "run would abandon an epoch that can never settle. Wait for "
                        "the run's last body to unwind, then retry"
                    )
            closure = await conn.fetchrow(
                render_sql(RETRY_DESCENDANTS_SQL, schema), flow_id, [node_key]
            )
            # The retried node itself rides the reopen set with its transitive
            # descendants. The closure's links include the barrier's key-based
            # wait relation, so a chain retry reaches the barrier and every
            # downstream consumer even though no source-to-barrier wf_edge exists.
            # The dead-flowed barriers and their own closures ride the second
            # set: an unrelated branch's failure fenced them, so only this
            # retry's flow-scoped re-arm can settle them again. The last bind is
            # the barrier's armed reason: a reopened barrier returns to its
            # reserved-dependency wait, not to join-wait.
            assert closure is not None  # the statement always returns its summary row
            keys = [node_key, *(closure["closure_keys"] or ())]
            await conn.execute(
                render_sql(RETRY_REOPEN_CLOSURE_SQL_TEMPLATE, schema),
                flow_id,
                keys,
                list(closure["barrier_closure_keys"] or ()),
                BLOCKING_REASON_CHAIN_BARRIER,
            )
            # the run's exit-skipped rows (the typed early-exit's downstream mark —
            # the engine's own SKIPPED_RESULT contract, ``{"skipped": true}``
            # containment) return to pending with the envelope cleared — the
            # resumed run re-runs the cut-short work (a skip is not an attempt; the
            # envelope must never outlive the resume it would lie about). Same
            # transaction as the grant: the run cannot re-open without its skipped
            # branches re-arming.
            skip_rows = await conn.fetch(render_sql(RETRY_SKIP_REARM_SQL_TEMPLATE, schema), flow_id)
            skips_rearmed = len(skip_rows)
            await conn.execute(render_sql(RETRY_FLOW_REOPEN_SQL_TEMPLATE, schema), flow_id)
        else:
            skips_rearmed = 0
        if rows:
            # the audit row (the caller owns the tx — the same-tx guarantee);
            # the rows count rides the detail (the map-key retry's census).
            await record_admin_action(
                conn,
                schema=schema,
                principal=principal,
                action="workflow.retry_node",
                target_type="workflow_node",
                target_id=f"{flow_id}:{node_key}",
                reason=reason,
                detail={
                    "run_id": str(flow_id),
                    "node_key": node_key,
                    "rows_reopened": len(rows),
                    "skips_rearmed": skips_rearmed,
                },
            )
    if prior_epoch_settled:
        # STRICTLY POST-COMMIT and best-effort: the retry committed, and the
        # leader's outbox drain is the durable backstop for the delivery.
        from taskq.workflows._effects import deliver_settled_terminal_intents

        await deliver_settled_terminal_intents(pool, wsql, timeout=acquire_timeout)
    return len(rows)

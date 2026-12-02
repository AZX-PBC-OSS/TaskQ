"""The typed EARLY-EXIT + the manual retry (the split of ``api/_runner``
— §7b's concerns-separate law): §17.1's exit (the sentinel ends the
flow, the downstream marked skipped-with-the-record) and §17.2's manual
resume (the operator's audited, CAS-guarded re-arm of a terminal-failed
node's ladder).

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
from taskq.constants import WF_CANCEL_METADATA_KEY, WF_CANCEL_PRINCIPAL_KEY, WF_CANCEL_REASON_KEY
from taskq.obs import get_logger
from taskq.workflows._sql_run_reservation import RELEASE_DEAD_RUN_SLOTS_FOR_FLOW_SQL
from taskq.workflows._types import FinalizeResult, _jsonb
from taskq.workflows.api._runner_errors import WorkflowRunError
from taskq.workflows.api._sql_runner import (
    CANCEL_ROOT_SQL_TEMPLATE,
    EXIT_SKIP_SQL_TEMPLATE,
    RETRY_FLOW_REOPEN_SQL_TEMPLATE,
    RETRY_NODE_CAS_SQL_TEMPLATE,
    RETRY_REOPEN_CLOSURE_SQL_TEMPLATE,
    RETRY_SKIP_REARM_SQL_TEMPLATE,
    cancel_run_nodes,
    render_sql,
)
from taskq.workflows.engine import finalize_node

if TYPE_CHECKING:
    from collections.abc import Sequence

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
    # The bounded-run gate (the §4.1 event rule's host-side fact) and the
    # terminal route's own post-COMMIT drain trigger.
    _emit_capacity: bool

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
        claim_epoch: int = 0,
        ledger_id: JobId | None = None,
        ledger_claimed_at: datetime | None = None,
    ) -> FinalizeResult:
        """TYPED EARLY-EXIT (§17.1, attack-audit's Missing #1): the
        body returned ``Exit(payload)`` — the node TERMINAL-SUCCEEDS
        with the typed payload (the envelope records the exit — it never
        lies about what ran), and every non-terminal DOWNSTREAM node is
        marked SKIPPED-WITH-the-RECORD (``{"skipped": true,
        "exit_from": <node>}`` — zero ledger rows, a skip is not an
        attempt; the join-firing machinery never runs for rows the exit
        resolved). All rows terminal → the derivation reports the
        workflow COMPLETE. The LEDGER records the exit on the exited
        node's own terminal row (the result carries the marker) — keyed
        on the EXACT claim identity (the claim's own row id + instant),
        never a four-expression fallback.

        *exit_result* is the envelope the body boundary already encoded and
        validated (an unencodable payload is an authoring failure the body
        ladder names, never a machinery escape): one producer of the envelope,
        so this tail cannot encode a second, divergent shape.
        """
        step_key: str = row["step_key"]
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
            map_index=row["map_index"],
            ledger_id=ledger_id,
            ledger_claimed_at=ledger_claimed_at,
            emit_capacity=self._emit_capacity,
        )
        await self._drain_created_intent(flow_id, exit_final.intent_created)
        # the compiled graph's descendants (the wiring's own edges — never a
        # runtime guess), skipped with the record. Bounded by the graph's size;
        # a downstream row that is already terminal (or does not exist — an
        # unspawned map join) is untouched.
        # A late Exit on a run that already committed a terminal (a cancelled
        # run's `cancelled`, a fenced claim whose row had already moved) cannot
        # resolve descendants as skipped-succeeded: only a finalize that
        # actually committed `succeeded` owns them.
        descendants: set[str] = (
            self._descendants_of(step_key) if exit_final.outcome == "succeeded" else set()
        )
        if descendants:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    render_sql(EXIT_SKIP_SQL_TEMPLATE, self.schema),
                    flow_id,
                    _jsonb({"skipped": True, "exit_from": step_key}),
                    sorted(descendants),
                )
        return exit_final

    def _descendants_of(self, node_key: str) -> set[str]:
        """The compiled graph's transitive downstream of one node (the
        wiring's children adjacency — the exit's marked set)."""
        children: dict[str, list[str]] = {}
        for key, node in self.compiled.nodes.items():
            for parent in node.parents:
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
    pool: asyncpg.Pool,
    *,
    schema: str,
    flow_id: JobId,
    reason: str | None,
    principal: Any,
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
    durable request when the knock is lost."""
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

    async with pool.acquire() as conn, conn.transaction():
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
        # the audit row (the caller owns the tx — the same-tx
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
    # POST-COMMIT, strictly: the knock only ever names a committed request,
    # and a transport failure or timeout degrades to the warning below —
    # the cancel call itself already succeeded.
    await _notify_cancel_targets(
        schema=schema, pool=pool, targets=_notify_targets_from(notify_targets)
    )
    return int(held) + 1


async def _notify_cancel_targets(
    *, schema: str, pool: asyncpg.Pool, targets: Sequence[Any]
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
            async with pool.acquire() as notify_conn:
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
    pool: asyncpg.Pool,
    *,
    schema: str,
    flow_id: JobId,
    reason: str | None,
    principal: Any,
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
        )
        # both directions — the rows' law + the receipts' accelerator. ,
        # collected after the run's own cancel committed: the parent's cancel
        # is the linearization point, the children's cancels follow it.
        async with pool.acquire() as conn:
            child_rows = await conn.fetch(
                render_sql(CHILD_FLOWS_OF_RUN_SQL_TEMPLATE, schema), current
            )
        frontier.extend(JobId(row["cid"]) for row in child_rows)
    return held


async def cancel_workflow_run(
    pool: asyncpg.Pool,
    *,
    schema: str,
    flow_id: JobId,
    reason: str | None = None,
    principal: Any = None,
) -> int:
    """P3 rule 4's cancel: the flow flip is the linearization
    point; every non-terminal node + held signal resolves in the same
    snapshot; the CASCADE walks the children ITERATIVELY (the worklist
    — depth 1200 cancels clean, no RecursionError) from the
    ROWS' parent links first (the orphan window is closed —
    the crash-safe direction is the law, the receipts the accelerator).
    Running children take the existing two-phase cooperative cancel;
    terminal rows untouched; IDEMPOTENT (cancel twice = one cancel — a
    terminal root updates nothing). the AUDIT (G4): "who cancelled
    this" is a ROW, not a log line."""
    return await cancel_cascade(
        pool, schema=schema, flow_id=flow_id, reason=reason, principal=principal
    )


async def retry_workflow_node(
    pool: asyncpg.Pool,
    *,
    schema: str,
    flow_id: JobId,
    node_key: str,
    reason: str | None = None,
    principal: Any = None,
) -> int:
    """MANUAL RESUME, id-addressed: the ExitOps' own CAS
    statements for the caller that addresses the run BY ID (no compiled
    definition to import). A cancelled run REFUSES (the cancel was
    deliberate — re-opening it is a second decision, not a resume).
    The row.

    * the ROOT KEY IS not A NODE (H-C1): ``node_key='__flow__'`` matches
      nothing (the CAS's own guard) — returns 0, the root's bytes stay
      put; the run's own re-run is the RUN-rerun's concern (a fresh run,
      or the run-rerun composition — never the per-node CAS).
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
    count beside the key's)."""
    from taskq.audit import record_admin_action

    async with pool.acquire() as conn, conn.transaction():
        # the lock is the serialization point. A cancel's root flip now either
        # landed before this read (the refusal below sees it) or waits behind
        # this transaction's commit (the cancel's cascade then flips the
        # re-armed node). The bare read's gap was the wedge: a pending node
        # under a cancelled root, forever.
        root = await conn.fetchval(
            render_sql("SELECT status FROM {schema}.jobs WHERE id = $1 FOR UPDATE", schema),
            flow_id,
        )
        if root == "cancelled":
            raise WorkflowRunError(
                f"run {flow_id} is cancelled — re-opening it is a second decision, "
                "not a resume (create a new run, or un-cancel deliberately)"
            )
        rows = await conn.fetch(render_sql(RETRY_NODE_CAS_SQL_TEMPLATE, schema), flow_id, node_key)
        if not rows:
            return 0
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
            descendants = await conn.fetch(
                render_sql(_DESCENDANTS_SQL, schema), flow_id, [node_key]
            )
            keys = [r["step_key"] for r in descendants]
            if keys:
                await conn.execute(
                    render_sql(RETRY_REOPEN_CLOSURE_SQL_TEMPLATE, schema), flow_id, keys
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
    return len(rows)


_DESCENDANTS_SQL = """
SELECT DISTINCT c.step_key
FROM {schema}.wf_edge e
JOIN {schema}.jobs c ON c.id = e.child_id
JOIN {schema}.jobs p ON p.id = e.parent_id
WHERE (p.metadata->>'flow_id')::uuid = $1 AND p.step_key = ANY($2)
"""

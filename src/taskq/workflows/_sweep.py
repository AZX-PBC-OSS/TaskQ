"""The workflow sweep arms: the lock-first re-derive + its fire arm,
the outbox drain, the phantom-ledger reaper, the chain barrier's healer.

Each arm is its own function on its own statement constants (concerns
separate: the finalize owns tx1/tx2 in ``engine.py``, the arms own the
re-derivation and delivery). The arms share the exclusivity law —
they never touch reclaim-owned rows — and the P3 rule 1 held-row
inertness invariant: a row whose ``scheduled_at`` is in the future (the
signal deadline, the only live timer on it) is invisible to every arm.

The sweep is a lock-first re-derive: ``FOR UPDATE SKIP LOCKED`` the
join-wait children first, then count the unresolved parent-edges from the
edge ledger inside the same transaction (an edge resolves only on a
succeeded parent or a failure terminal its policy absorbs — a cancelled
parent resolves nothing). In-flight decrements are skipped this pass (the
healthy worker wins); committed decrements are visible to the count.
Stale writes impossible by construction — there is no
snapshot-derived counter write. One batched statement, never one round
trip per join: the per-join variant measures 14.9 ms @ 200 joins vs the
unscoped seq-scan 83.7 ms @ 75k
(``.measurements/runs/sweep-cost-scale-curve-*.json``).

The re-derive reconciles the cache (``jobs.deps_pending``) from the edge
ledger's truth, never from child-row presence (nested joins' children do
not exist yet at count time).

Missing parents (a misnamed-child edge) never fire silently: the blocked
arm stamps ``metadata.blocking_reason='orphan_parent'`` and the firable
arm excludes them.

Every arm takes ``acquire_timeout`` and passes it to its pool checkout:
the leader wires the dispatcher's command timeout, so a saturated pool
expires the arm cleanly on ``TimeoutError`` instead of parking the tick.
``None`` keeps a direct caller's previous wait (unbounded, except the arm
that already resolves its own default).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from time import monotonic
from typing import TYPE_CHECKING, Any, Final, cast

import asyncpg
import structlog

from taskq._ids import new_uuid
from taskq._json import loads as _json_loads
from taskq.backend._protocol import JobId
from taskq.constants import WORKFLOW_NOT_DRAINING_CLASS
from taskq.obs import get_logger
from taskq.workflows._policy import declared_retry_kind, row_retry_curve
from taskq.workflows._progress import PROGRESS_RING_BOUND
from taskq.workflows._reducers import forget_flow_reducers, resolve_flow_reducer
from taskq.workflows._sql import (
    BLOCKING_REASON_BODY_UNAVAILABLE,
    BLOCKING_REASON_FAILED_PARENT,
    BLOCKING_REASON_FLOW_DEAD,
    BLOCKING_REASON_ORPHAN_PARENT,
    WorkflowSql,
)
from taskq.workflows._sql_sweep import (
    EDGE_ROOTLESS_RETENTION_SQL,
    JOIN_FIRE_ROOTLESS_RETENTION_SQL,
    NODE_PROGRESS_ROOTLESS_RETENTION_SQL,
    SIGNALS_ROOTLESS_RETENTION_SQL,
    STEP_LEDGER_ROOTLESS_RETENTION_SQL,
    render_rootless_retention_sql,
)
from taskq.workflows._types import (
    ConsumerBinding,
    FiredJoin,
    _consumer_binding,
    _consumer_bindings,
    _jsonb,
    _outbox_binding_doc,
    _row_metadata,
)

if TYPE_CHECKING:
    from taskq.connections import CheckoutPool

__all__ = [
    "NODELESS_ROOT_REAP_GRACE_S",
    "SweepResult",
    "drain_outbox",
    "prune_delivered_outbox",
    "prune_expired_step_cache",
    "prune_wf_edge",
    "prune_wf_edge_rootless",
    "prune_wf_join_fire",
    "prune_wf_join_fire_rootless",
    "prune_wf_node_progress",
    "prune_wf_node_progress_rootless",
    "prune_wf_signals",
    "prune_wf_signals_rootless",
    "prune_wf_step_ledger",
    "prune_wf_step_ledger_rootless",
    "reap_nodeless_roots",
    "reap_phantom_ledger",
    "reclaim_cancelled_claims",
    "sweep_hold_stamps",
    "sweep_join_rederive",
    "sweep_progress_ring_prune",
]

#: The reap belt's grace (seconds): a nodeless root younger than this is
#: an in-flight create of a buggy shape, not debris — the belt never reaps
#: mid-flight. The clock comparison is PG's own.
NODELESS_ROOT_REAP_GRACE_S: Final[float] = 300.0

#: The NULL-stamp observe-warning's re-warn cadence (seconds): a live
#: stamping bug is a persistent condition, so re-warning every pass
#: would flood the log while never re-warning makes the busy shape's
#: silence permanent. The leader's warn cadence: the stranded-actor
#: precedent's hourly re-warn. Module-level (not settings) so tests
#: shrink it without threading a knob, the same contract
#: ``_PRUNE_RETRY_BACKOFF_INITIAL_SECS`` carries.
_NULL_STAMP_REWARN_SECS: Final[float] = 3600.0

#: The rootless undelivered-intent warning's re-warn cadence (seconds): a
#: missing run root is a persistent corruption, so re-warning every drain
#: pass would flood the log; the leader's hourly cadence is the precedent
#: (``_NULL_STAMP_REWARN_SECS``).
_OUTBOX_ROOT_MISSING_REWARN_SECS: Final[float] = 3600.0

#: The cadence state: the monotonic time of the last rootless-intent warn.
_outbox_root_missing_last_warned: float | None = None

#: The sweep arms' default batch: one call locks, re-derives, and
#: writes at most this many rows per statement.
DEFAULT_BATCH_SIZE: Final[int] = 200

#: The cadence state: table → the monotonic time of the last warn.
_null_stamp_last_warned: dict[str, float] = {}

logger: structlog.stdlib.BoundLogger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class SweepResult:
    """One re-derive pass's outcome (counts are the statement's own)."""

    blocked: int
    reconciled: int
    firable: int
    #: The heal: joins whose parent terminal-failed on a non-absorbing edge
    #: while their own tx2 never ran — blocked-with-reason by this pass. Covers
    #: the whole failure class (``failed`` / ``crashed`` / ``abandoned``), not
    #: only a ``fail_closed`` parent's ``failed`` terminal.
    blocked_required: int = 0
    #: The unreachable join: pending join-wait rows a ``cancelled`` parent left
    #: with no resolution (a cancel resolves nothing on any policy) —
    #: terminalized cancelled by this pass with
    #: ``CancelledByCancelledParent`` and the parent named on the record.
    cancelled_parent: int = 0
    #: The flow-fenced fix: never-fired join rows whose resolution the flow's own
    #: death fenced (the fire's flow-status leg refuses a terminal flow) —
    #: stamped blocked-with-reason by this pass, never a hanging claimable
    #: join on a dead flow. The count spans TWO statements: the rederive's
    #: ``flow_fenced`` arm (flows already terminal when the pass began) and
    #: the root-maintenance ``fenced_waiters`` CTE (the roots this pass
    #: terminalizes, covering both ``join`` rows and rows an earlier pass
    #: stamped ``orphan_parent``).
    flow_fenced: int = 0
    fired: tuple[FiredJoin, ...] = ()
    #: The roots this pass's maintenance leg terminalized. It is returned so the
    #: leader's drain sees a root-only pass as work: a quiescence burst that
    #: only needs root terminalization otherwise reports zero rows, and the
    #: ``drain=True`` arm never runs the next batch — the roots wait for the
    #: next sweep interval. Defaulted so existing constructions keep their
    #: meaning.
    roots_updated: int = 0
    #: The armed chain barriers this pass released (the crash-window heal: a
    #: chain branch terminalized, the releasing transaction never ran). Reported
    #: for the same reason ``roots_updated`` is — a pass that only released a
    #: barrier moved real work.
    barriers_released: int = 0
    #: The armed chain barriers this pass fenced because the chain failed or the
    #: run died under them — the barrier-level half of ``flow_fenced``.
    barriers_fenced: int = 0
    #: The armed chain barriers this pass terminalized because their chain
    #: source was cancelled and no chain row can settle them. Real work for the
    #: leader's drain: the cancelled-parent cascade over their consumers runs on
    #: the following pass, so reporting zero here would leave the run resting
    #: until the next sweep interval.
    barriers_cancelled_source: int = 0


async def sweep_join_rederive(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    orphan_blocking_reason: str = BLOCKING_REASON_ORPHAN_PARENT,
    failed_parent_blocking_reason: str = BLOCKING_REASON_FAILED_PARENT,
    flow_dead_blocking_reason: str = BLOCKING_REASON_FLOW_DEAD,
    acquire_timeout: float | None = None,
) -> SweepResult:
    """The lock-first re-derive arm: one batched statement (lock the
    join-wait children SKIP LOCKED → count the unresolved parent-edges
    from the edge ledger → reconcile the cache → block the orphan-parent
    rows → block the joins whose parent terminal-failed on a non-absorbing
    edge (the heal) → stamp the flow-fenced joins (the flow-fenced join
    fix: a never-fired join row on a TERMINAL flow can never fire again —
    the fence is not absorption, the arm resolves it blocked-with-reason)
    → cancel the joins a ``cancelled`` parent left unreachable (no policy
    resolves a cancelled edge, so the row would otherwise hold its run live
    and its batch slot forever)
    → report counts), then the set-based fire arm for the firable set
    (the flow-status leg rides inside the fire statement, so a post-cancel
    re-derive cannot fire a join whose run has ended),
    then the chain barrier's bounded healer arm (an armed barrier whose chain
    drained — or whose run died — while its releasing transaction never ran).

    The whole pass runs in one transaction: the rederive statement's row
    locks are held until the fire arm + outbox rows commit, so the fire's
    re-derivation of the firable set is deterministic.

    Lock-order note: join rows and nested root-maintenance roots use
    ``FOR UPDATE SKIP LOCKED``, and chain-barrier settlement probes the root
    with ``FOR SHARE SKIP LOCKED``. The only blocking lock is the settle's
    failed-chain-row ``FOR SHARE`` probe, which serializes with a manual retry's
    ``FOR NO KEY UPDATE`` without forming a cycle because the root probe never
    queues behind root-first writers. Contended rows defer to a later pass.

    The fired join's reducer body resolves durably — from the registered
    definition of the workflow stamped on the flow root's
    metadata (every process carries the same definitions; the healer is
    never the finalizer's process — the fire statement returns the stamped
    name), falling through to the process-local reducer cache (the
    finalize warmed it — workflows/_reducers.py) only for a flow the
    registry cannot resolve. The body runs inside this transaction — the
    same exactly-once boundary the finalize's tx2 states: a raising body
    rolls this tx back (the fire row and the outbox rows with it), the
    next pass re-fires, the body re-runs — at-least-once body execution
    survives the window between the engine's own two transactions. A fired
    join with no resolvable body delivers its declared consumers — and is
    stamped ``metadata.blocking_reason='body_unavailable'`` + warned (the
    delivery continues, the record is loud).
    """
    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        summary = await conn.fetchrow(
            wsql.rederive_sweep,
            batch_size,
            orphan_blocking_reason,
            failed_parent_blocking_reason,
            flow_dead_blocking_reason,
        )
        assert summary is not None  # the statement always returns its summary row
        flow_fenced = int(summary["flow_fenced"] or 0)
        firable = summary["firable"]
        roots_updated = 0
        fired: tuple[FiredJoin, ...] = ()
        if firable:
            # The fire statement re-derives the firable set under the row
            # locks this transaction still holds — deterministic — and the
            # fire row's id is minted server-side by wf_join_fire's column
            # default, so nothing but the batch bound crosses the wire.
            winners = await conn.fetch(wsql.sweep_fire, batch_size)
            fired_joins: list[FiredJoin] = []
            for w in winners:
                # The winner's reducer runs inside this tx (the
                # exactly-once boundary is the fire's, never the body's —
                # a raising body rolls the whole pass back and the
                # re-derive re-fires; at-least-once body execution). The
                # resolution is durable: the flow root's stamped workflow
                # name resolves the body from the registered definition —
                # a flow finalized in another process heals with its real
                # body (the memo is a cache, never the source).
                body = resolve_flow_reducer(
                    JobId(w["flow_id"]),
                    w["step_key"],
                    workflow_name=w["workflow_name"],
                )
                if body.body is not None:
                    await body.body()
                elif body.loud:
                    # A fired join whose
                    # resolution went loud (the stamped name resolves to no
                    # compiled graph here — the deployment-defect class)
                    # still delivers its declared consumers (the delivery
                    # contract — never a crash), but the record must not
                    # look healthy while the work was wrong: the join row is
                    # stamped ``blocking_reason='body_unavailable'`` and a
                    # warning names it. An unresolvable name that fails the
                    # registry resolution is the deployment defect class
                    # (the definitions not imported in this process — the
                    # fleet's every worker carries them); an anonymous root
                    # or a cold memo is the same silence by another door.
                    # Both are loud here; neither wedges the delivery.
                    await conn.execute(
                        wsql.join_body_unavailable,
                        w["join_job_id"],
                        BLOCKING_REASON_BODY_UNAVAILABLE,
                    )
                    logger.warning(
                        "sweep-join-body-unavailable",
                        kind="sweep-join-body-unavailable",
                        join_job_id=str(w["join_job_id"]),
                        step_key=w["step_key"],
                        flow_id=str(w["flow_id"]),
                        workflow_name=w["workflow_name"],
                    )
                fired_joins.append(
                    FiredJoin(
                        join_job_id=JobId(w["join_job_id"]),
                        step_key=w["step_key"],
                        consumers=_consumer_bindings(w["consumers"]),
                    )
                )
            fired = tuple(fired_joins)
            # Each winner pairs 1:1 with its FiredJoin: the already-decoded
            # consumers ride the fire's record, never a second decode of the
            # same stamp. The bindings are the canonical serialized consumer
            # (every declared policy field); the trace is the join's own when
            # present, else the fire's id so consumers share a trace chain.
            outbox_rows = [
                (
                    new_uuid(),
                    w["join_job_id"],
                    w["flow_id"],
                    c.step_key,
                    c.map_index,
                    _jsonb(_outbox_binding_doc(c, trace_id=w["trace_id"] or str(w["fire_id"]))),
                )
                for w, fired_join in zip(winners, fired_joins, strict=True)
                for c in fired_join.consumers
            ]
            if outbox_rows:
                await conn.executemany(wsql.outbox_insert, outbox_rows)
        # The derivation's maintenance leg: the reported status is
        # the derivation's output — the sweep maintains each flow
        # root's status from the rows (the crash-window heals: a
        # non-absorbed failure → failed; all-terminal → succeeded). Bounded
        # by the root batch; the per-root node scan rides the flow-nodes
        # expression index (01.00.26_02 — the uuid-cast expression, the
        # workflow-rows-only partial) — never a seq scan.
        #
        # The same statement carries the terminal waiters' fence: the roots
        # it terminalizes THIS pass can still hold a pending join-wait row,
        # either a never-fired ``join`` row or one an earlier pass stamped
        # ``orphan_parent`` while its root was still running (the bounded
        # roots batch, or a root held by a concurrent transaction, deferred
        # that root past the stamp pass). ``fenced_waiters`` replaces that
        # live-flow record with the dead-flow resolution in the same
        # statement, so a cross-pass deferral can no longer leave the
        # wiring-fault stamp on a dead run. Its count is the only report of
        # that half; the rederive's own ``flow_fenced`` arm covers flows
        # that were already terminal when the pass began.
        maintain = await conn.fetchrow(wsql.workflow_root_maintain, batch_size)
        if maintain is not None and "flow_fenced" in maintain:
            flow_fenced += int(maintain["flow_fenced"] or 0)
            roots_updated = int(maintain["roots_updated"] or 0)
            # The run-level terminal hooks of the roots this pass ended, settled
            # in the transaction that ended them (one read and one write for
            # the whole batch).
            from taskq.workflows._effects import settle_terminal_hooks_of

            await settle_terminal_hooks_of(
                conn,
                wsql,
                [JobId(flow_id) for flow_id in (maintain["maintained_flow_ids"] or ())],
            )
        # After root maintenance (so barriers see newly terminalized roots),
        # settle one bounded batch of armed chain barriers via SKIP LOCKED.
        from taskq.workflows._barrier import sweep_chain_barriers

        barrier_settle = await sweep_chain_barriers(conn, wsql, batch_size=batch_size)
        barriers_released = barrier_settle.released
        barriers_fenced = barrier_settle.fenced
        barriers_cancelled_source = barrier_settle.cancelled_source
        # Log and count durable non-drainage refusals fenced by the
        # maintenance statement's not_draining CTE above.
        if maintain is not None and int(maintain["not_draining_fenced"] or 0):
            from taskq.workflows._emit import NOT_DRAINING_COUNTER

            # Reuse the shared counter instrument with identical attributes so
            # alerts filtering on error_class see refusals from every seat.
            NOT_DRAINING_COUNTER.add(
                int(maintain["not_draining_fenced"]),
                {"error_class": WORKFLOW_NOT_DRAINING_CLASS},
            )
            logger.warning(
                "wf.not_draining_refusal",
                reason="terminal_root_after_child_failure_exhaustion",
                error_class=WORKFLOW_NOT_DRAINING_CLASS,
                fenced=int(maintain["not_draining_fenced"]),
            )
    # STRICTLY POST-COMMIT: the healer's settle wrote inside the pass's
    # transaction, and that pass can still roll back (a raising reducer body
    # rolls the whole re-derive back), so its counters and log lines are
    # published only now that the commit has returned.
    from taskq.workflows._barrier import record_chain_barrier_settlements

    record_chain_barrier_settlements(barrier_settle, schema=wsql.schema)
    return SweepResult(
        blocked=summary["blocked"],
        blocked_required=summary["blocked_required"],
        cancelled_parent=summary["cancelled_parent"],
        flow_fenced=flow_fenced,
        reconciled=summary["reconciled"],
        firable=firable,
        fired=fired,
        roots_updated=roots_updated,
        barriers_released=barriers_released,
        barriers_fenced=barriers_fenced,
        barriers_cancelled_source=barriers_cancelled_source,
    )


def _outbox_priority(row: asyncpg.Record, binding: ConsumerBinding) -> int:
    """Run override > binding declaration > previously resolved default."""
    from taskq.constants import resolve_priority_stamp

    resolved = resolve_priority_stamp(row.get("run_priority"))
    if resolved is not None:
        return resolved
    return binding.priority if binding.priority is not None else int(row["priority"])


def _warn_outbox_root_missing(rows: list[asyncpg.Record], *, fresh: bool = False) -> None:
    """Report undelivered intents whose run root is gone.

    Such an intent can never materialize its consumer: the drain's insert
    inner-joins the root and its flip refuses to acknowledge the delivery.
    One warning names a bounded sample (intent ids plus the missing flow
    ids) and the caller leaves the rows undelivered. The condition persists
    until an operator restores the roots, so the observation re-warns on
    the leader cadence; *fresh* bypasses the cadence for a root that
    vanished inside the drain's own transaction (a one-off event).
    """
    if not rows:
        return
    global _outbox_root_missing_last_warned
    now = monotonic()
    last = _outbox_root_missing_last_warned
    if not fresh and last is not None and (now - last) < _OUTBOX_ROOT_MISSING_REWARN_SECS:
        return
    _outbox_root_missing_last_warned = now
    logger.warning(
        "sweep-wf-outbox-root-missing",
        kind="sweep_wf_outbox_root_missing",
        count=len(rows),
        intents=[
            {"intent_id": str(row["id"]), "flow_id": str(row["flow_id"])} for row in rows[:10]
        ],
    )


async def _drain_outbox_once(
    pool: CheckoutPool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    default_max_attempts: int = 3,
    default_retry_kind: str = "transient",
    acquire_timeout: float | None = None,
) -> int:
    """The delivery half of the exactly-once fire.

    Read undelivered outbox rows (lock-first), insert the consumer rows
    IDEMPOTENTLY on the consumer step key (the composite
    ``(idempotency_scope, idempotency_key)`` arbiter — ``ON CONFLICT DO
    NOTHING``), flip the undelivered flag IN the INSERT'S TRANSACTION. A
    crash between fire-commit and consumer-insert re-drains: the drain
    completes the dispatch EXACTLY once (pin 20). The consumer's placement
    (actor/queue/payload) rides the outbox row's ``bindings`` — declared
    on the JoinSpec, stamped at fork, resolved at fire. The consumer's
    PRIORITY is the flow root's stamped per-call override (the wf-priority
    fix — the fetch's SQL resolves the stamp with the fleet door's own
    arithmetic, degrade-on-malformed, COALESCE to the column default): the
    loop escalation's consumer materializes at the RUN's priority.

    An undelivered intent whose root is gone cannot deliver, so it is
    reported (``sweep-wf-outbox-root-missing``) and left undelivered rather
    than acknowledged; the fetch excludes it so it cannot starve healthy
    intents at the head of the batch. The flip re-checks the root, so a
    root that vanishes inside this transaction also stays undelivered and is
    reported. The return value counts the deliveries the flip actually
    acknowledged.
    """
    default_retry_kind = declared_retry_kind(default_retry_kind, what="outbox default_retry_kind")
    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        # The rootless class first: it must be reported even when the
        # deliverable set is empty (a pass holding only rootless intents is
        # exactly the loss this observation exists for).
        rootless = await conn.fetch(wsql.outbox_fetch_rootless, batch_size)
        _warn_outbox_root_missing(rootless)
        rows = await conn.fetch(wsql.outbox_fetch_undelivered, batch_size)
        if not rows:
            return 0
        ids = [new_uuid() for _ in rows]
        # asyncpg returns the jsonb bindings as str on un-coded connections
        # (the estate's _json seam parses; the stdlib import is banned).
        bindings: list[ConsumerBinding] = []
        traces: list[str | None] = []
        for row in rows:
            decoded: object = _json_loads(row["bindings"] or "{}")
            if not isinstance(decoded, dict):
                raise ValueError("workflow outbox bindings must be a JSON object")
            document = cast("dict[str, object]", decoded)
            bindings.append(
                _consumer_binding(
                    document
                    | {
                        "step_key": row["consumer_step_key"],
                        "map_index": row["map_index"],
                    }
                )
            )
            trace = document.get("trace_id")
            if trace is not None and not isinstance(trace, str):
                raise ValueError("workflow outbox trace_id must be a string or null")
            traces.append(trace)
        await conn.execute(
            wsql.outbox_drain_consumers,
            ids,
            [binding.actor for binding in bindings],
            [binding.queue for binding in bindings],
            # The payload is the unwrapped one: the consumer body receives
            # the declared payload, never the transport envelope it rode
            # in on (the envelope's actor/queue are the placement columns
            # above; the payload key is the body's own contract).
            [_jsonb(binding.payload) for binding in bindings],
            [
                binding.retry.policy.max_attempts
                if binding.retry is not None
                else default_max_attempts
                for binding in bindings
            ],
            [
                binding.retry.policy.kind if binding.retry is not None else default_retry_kind
                for binding in bindings
            ],
            [r["join_job_id"] for r in rows],
            [r["map_index"] for r in rows],
            [r["consumer_step_key"] for r in rows],
            # The trace (stamped at enqueue): the fire wrote the
            # join's trace — or the fire's own id — into the bindings;
            # the consumer row carries it, never a NULL.
            traces,
            # The typed consumer's full admission/deferral policy rides the row.
            [
                _jsonb(
                    _row_metadata(
                        JobId(row["flow_id"]),
                        rate_limits=binding.rate_limits,
                        reservations=binding.reservations,
                        retry=binding.retry,
                    )
                    | (
                        {
                            "wf_after_terminal_effect": True,
                            "wf_effect_key": binding.effect_key,
                        }
                        if binding.effect_key is not None
                        else {}
                    )
                )
                for row, binding in zip(rows, bindings, strict=True)
            ],
            [f"workflow:{r['flow_id']}" for r in rows],
            [
                # The arbiter's key — the static row's own convention
                # (``step_idempotency_key``): the map-join's downstream is
                # a static row since create, so the
                # drain's consumer insert for it hits the arbiter's conflict
                # (the belt, never a second dispatch). The fired-join
                # consumer rows that do insert fresh (a fork's own
                # item-shape consumer) keep the map-index leg.
                (
                    f"wf_effect:{binding.effect_key}"
                    if binding.effect_key is not None
                    else f"wf:{r['consumer_step_key']}"
                    + (f":{r['map_index']}" if r["map_index"] is not None else "")
                )
                for r, binding in zip(rows, bindings, strict=True)
            ],
            # The run-priority stamp's resolution (the priority surface's
            # drain leg): the fetch's SQL resolved the flow root's stamped
            # override with the fleet door's own arithmetic (parse +
            # degrade-on-malformed/out-of-domain) and COALESCEd it to the
            # column default — the consumer row materializes at the run's
            # priority (the loop escalation's interactive follow-up), the
            # unset case at the column default's own value (0).
            [_outbox_priority(row, binding) for row, binding in zip(rows, bindings, strict=True)],
            # The consumer's declared deadline (the drain leg of the
            # start_to_close stamp): the fire's bindings carry the downstream
            # node's own resolution (the join row's metadata `consumers`
            # array, serialized as seconds — the jsonb wire form); the
            # unset/malformed case binds NULL (the pre-fix row). A
            # deadline is a correctness input, but the binding's author
            # is the fork's own build (a typed timedelta's serialization)
            # — a malformed value degrades to NULL, never a sweep death.
            # The parse is the binding decode's own helper
            # (``_seconds_or_none``) — one guard, both faces.
            [binding.start_to_close for binding in bindings],
            # The consumer row's dispatch cohort (the fairness stamp):
            # the run's flow_id — the same birth stamp every claimable wf
            # row of the run carries.
            [str(r["flow_id"]) for r in rows],
            *[
                [row_retry_curve(binding.retry_policy)[column] for binding in bindings]
                for column in range(4)
            ],
        )
        flipped = await conn.fetch(wsql.outbox_drain_flip, [r["id"] for r in rows])
        if len(flipped) != len(rows):
            # A root vanished after the fetch's root join and before the
            # flip's re-check. The intents stay undelivered; report the
            # fresh occurrence now rather than acknowledging a delivery the
            # insert could not make.
            flipped_ids = {row["id"] for row in flipped}
            _warn_outbox_root_missing([r for r in rows if r["id"] not in flipped_ids], fresh=True)
    return len(flipped)


async def drain_outbox(
    pool: CheckoutPool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    default_max_attempts: int = 3,
    default_retry_kind: str = "transient",
    acquire_timeout: float | None = None,
) -> int:
    """Drain with one local retry for a real warm-cache 0A000 only.

    A ``map_index`` widening can invalidate the already-prepared SELECT inside
    the drain's transaction. Its rollback has no writes; repeating the complete
    bounded transaction once on the same pool lets asyncpg re-prepare against
    the new row shape. No other exception is retried and no new pool/cap is
    introduced. The delivery contract the pass executes (exactly-once fire,
    idempotent consumer insert, pin 20) lives in :func:`_drain_outbox_once`.
    *acquire_timeout* bounds that pass's pool checkout.
    """
    for final_attempt in (False, True):
        try:
            return await _drain_outbox_once(
                pool,
                wsql,
                batch_size=batch_size,
                default_max_attempts=default_max_attempts,
                default_retry_kind=default_retry_kind,
                acquire_timeout=acquire_timeout,
            )
        except asyncpg.InvalidCachedStatementError:
            if final_attempt:
                raise
    raise AssertionError("the bounded outbox cache retry always returns or raises")


async def sweep_progress_ring_prune(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    ring_bound: int = PROGRESS_RING_BOUND,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The progress ring's prune arm — the stream channel's
    backstop: every node whose retained ring grew past the ring bound is
    trimmed back to it, rank-based per node (the append statement's own
    trim is the first fence — this arm prunes the leaked rings: nodes
    whose emissions stopped before the trim could hold, and any future
    writer bug's unpruned shape; the PoC's measured 801-row leak
    pruned to the bound in one pass).

    Set-based and bounded twice: the over-bound owner set is LIMITed by
    the batch, and each owner's trim uses rank ordering so leaks drain
    across passes rather than unboundedly in one. Never touches
    reclaim-owned rows (the ring is not a jobs table). Returns the pruned
    row count."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        pruned: int | None = await conn.fetchval(wsql.progress_ring_prune, ring_bound, batch_size)
    return int(pruned or 0)


async def reap_nodeless_roots(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    grace_s: float = NODELESS_ROOT_REAP_GRACE_S,
    batch_size: int = 100,
    acquire_timeout: float | None = None,
) -> int:
    """The nodeless-root reap (the create seam's belt, the second fence):
    every root row (``step_key = '__flow__'``) with ZERO node rows, in
    ``pending`` or ``running``, past the grace — reaped ``failed`` with
    the LOUD ``NodelessRunReaped`` class, in one set-based bounded
    statement (the event leg rides it).

    The create's atomicity is the first fence: root + nodes + edges +
    ROOT_START are one transaction, so the orphan root is unrepresentable
    on the shipped create. This arm is what protects against any future
    statement-order regression re-opening the window: the pre-fix
    debris shape (the root insert committed ALONE, the node pass killed)
    was a root the maintenance derivation can never develop (the rollup
    INNER-JOINS the node rows — a nodeless root never derives, never
    terminalizes, never prunes: unbounded retention and a run key
    squatted forever). The belt reaps it; the typed claim surface then
    answers the squatted key's replay ``existing-terminal`` LOUDLY (the
    caller's re-run is a new key — never a silent no-op).

    Returns the reaped count.

    The statement answers two scalars in one round trip: the true count (a
    ``RETURNING f.id`` read through ``int()`` was a 128-bit uuid converted into
    a hash fragment riding the sweep-rows metric, and a multi-row reap's
    magnitude was lost with it) and the reaped ids. The ids are what lets the
    arm settle each reaped run's run-level terminal hook in this same
    transaction, one read and one write for the whole batch.

    """
    settled_hooks = 0
    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        reaped = await conn.fetchrow(
            wsql.nodeless_root_reap, timedelta(seconds=grace_s), batch_size
        )
        assert reaped is not None  # the statement always returns its summary row
        reaped_ids = [JobId(flow_id) for flow_id in (reaped["reaped_ids"] or ())]
        if reaped_ids:
            # A reaped root ended the run, so its run-level terminal hook owes
            # its intent in the same transaction (one read and one write for the
            # whole batch).
            from taskq.workflows._effects import settle_terminal_hooks_of

            settled_hooks = await settle_terminal_hooks_of(conn, wsql, reaped_ids)
    if settled_hooks:
        from taskq.workflows._effects import deliver_settled_terminal_intents

        await deliver_settled_terminal_intents(pool, wsql, timeout=acquire_timeout)
    return int(reaped["reaped"])


async def reap_phantom_ledger(
    pool: asyncpg.Pool, wsql: WorkflowSql, *, acquire_timeout: float | None = None
) -> int:
    """The fenced-attempt sweep arm: fence every
    'running' ledger row whose FLOW is terminal — the rows-alone
    reconstruction reconciles (pin 15). Returns the reaped count.

    The reducer memo's bound rides the same pass: a terminal flow's joins can
    never fire again (the fire's own flow-status leg refuses them), so its
    reducer-cache entry is dead weight — the reaper drops it
    (:func:`taskq.workflows._reducers.forget_flow_reducers`), bounding the
    per-process cache by the live flow runs instead of every flow run
    ever finalized here."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(wsql.phantom_reap)
    for flow_id in {r["flow_id"] for r in rows}:
        forget_flow_reducers(JobId(flow_id))
    return len(rows)


async def reclaim_cancelled_claims(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    cancellation_grace: timedelta,
    cleanup_grace: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The operator-cancelled claims' crash recovery: a held workflow node
    whose cancel request outlived the whole grace ladder terminalises
    THROUGH THE ENGINE (the fenced ``cancelled`` finalize that settles the
    jobs row, the step ledger, the reservation and the lease together — the
    same door the worker's cancel ladder and shutdown orchestration use),
    never through a generic job-row write.

    This arm is the owning half of a two-part contract: the generic reclaim
    sweep (``taskq/backend/_sweeps.py``) excludes workflow node rows from its
    cancel leg precisely because a workflow node's terminal is not a plain
    job write. Both deadlines that leg covers are covered here — a lapsed
    lease, and a silent holder past its per-job heartbeat while the lease
    still holds — so no cancelled workflow claim falls between the two
    owners.

    Bounded: one pass reads at most *batch_size* candidates and the leader's
    drain loop pulls the remainder (each settled node leaves the predicate).
    A candidate that a peer settles first, or whose claim moved on, answers
    ``fenced``/``not_workflow`` from the door; the row's own state is the
    record and nothing else is written. Returns the count this pass settled.

    *acquire_timeout* bounds every pool checkout — the candidate read and the
    door's own settlement writes. ``None`` resolves to
    :data:`taskq.constants.DEFAULT_DISPATCHER_COMMAND_TIMEOUT` rather than an
    unbounded wait: an exhausted pool must not park the leader's sole
    recovery owner of a cancelled workflow claim forever.
    """
    # The door pulls the workflow execution graph (the runner, the engine);
    # the sweep module stays free of it until this arm actually runs.
    from taskq.constants import DEFAULT_DISPATCHER_COMMAND_TIMEOUT
    from taskq.workflows._worker_execution import terminalize_operator_cancelled_claim
    from taskq.workflows.engine import ConcurrentLedgerFenceError

    bound = DEFAULT_DISPATCHER_COMMAND_TIMEOUT if acquire_timeout is None else acquire_timeout
    async with pool.acquire(timeout=bound) as conn:
        claims = await conn.fetch(
            wsql.cancelled_claim_candidates,
            cancellation_grace,
            cleanup_grace,
            batch_size,
        )
    settled = 0
    for claim in claims:
        job_id = JobId(claim["id"])
        try:
            verdict = await terminalize_operator_cancelled_claim(
                pool,
                schema=wsql.schema,
                worker_id=JobId(claim["locked_by_worker"]),
                job_id=job_id,
                attempt=claim["attempt"],
                claim_epoch=claim["claim_epoch"],
                acquire_timeout=bound,
                prefer_sql=wsql.prefer_sql,
            )
        except ConcurrentLedgerFenceError:
            # A peer fence landed inside this door's read-to-terminal window:
            # the candidate's transaction rolled back so its jobs terminal
            # never commits without the matching ledger terminal, and the
            # next pass adopts the fenced row and settles it. Per candidate,
            # not per batch: the other candidates in this batch are unrelated
            # and must keep settling, and an uncaught rollback here would
            # surface as an unexpected loop error that skips the rest of the
            # tick's sweep arms.
            logger.info(
                "wf.cancelled-claim-fence-race",
                kind="wf_cancelled_claim_fence_race",
                node=str(job_id),
                note="a concurrent fence took the ledger claim; the transaction "
                "rolled back and the next recovery pass will adopt the row",
            )
            continue
        if verdict != "applied":
            # Another writer owns the row now (a peer's ladder, a shutdown
            # release, an already-terminal row): the door wrote nothing and
            # this arm must not add a verdict of its own.
            logger.info(
                "wf.cancelled-claim-fenced",
                kind="wf_cancelled_claim_fenced",
                node=str(job_id),
                verdict=verdict,
            )
            continue
        settled += 1
    if settled:
        logger.warning(
            "wf.cancelled-claims-settled",
            kind="wf_cancelled_claims_settled",
            count=settled,
        )
    return settled


async def sweep_hold_stamps(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The hold-stamp reconcile arm — the SIGKILL-during-a-held-loop
    wedge's fleet-level fix (measured in the soak).

    The held representation is a THREE-ROW contract: the node
    (``pending`` + the ``metadata.hold`` stamp — the claimable fence
    ``not metadata ? 'hold'`` excludes it), the ``wf_signals`` row (the
    hold's truth), and the resume (the deliver CAS's clear). A process
    death between the stamp and a resolution leaves the node pending +
    STAMPED with a hold that is no longer 'held' — the soak measured
    TWENTY such runs at close: unclaimable forever, undetected, unnamed
    (the deliver/expiry arms only act when a signal TRANSITIONS; the
    transition had already happened).

    The hold's state decides (:data:`~taskq.workflows._sql_sweep.`
    ``HOLD_STAMP_RECONCILE_SQL``'s contract, restated): a hold still
    ``'held'`` leaves the row standing as the legitimate held
    representation — the resume re-dispatches it; a hold
    delivered/abandoned/cancelled or ABSENT has the stamp CLEARED and the
    row re-claimed (the body's re-execution lands the next NAMED state:
    the answer replay, the typed timeout face, or a fresh hold). Nothing
    wedges; every path lands in a named state.

    Bounded once (LIMIT $1 on the rows cleared) and self-consuming (a cleared
    row loses the stamp — the predicate empties behind the arm; a live hold
    never takes a batch slot), so one pass never unbounds and a deeper backlog
    drains over passes. The read is one pass over the stamped ``jobs`` rows
    plus one pass over ``wf_signals`` (the anti-join's hash side, filtered
    ``status = 'held'``), so its cost tracks the signal table's population,
    not just the open holds. Returns the CLEARED count (a held-standing row is
    no work — it is the contract holding).

    ***Rate — the production ceiling.*** One pass clears at most
    ``batch_size`` rows, and the leader's ``wf_hold_stamp_reconcile`` spec is
    ``drain=True``: the sweep loop re-invokes this arm up to
    ``sweep_drain_batches`` times per tick, and it passes
    ``batch_size = settings.event_writer_batch_size``. At the defaults that is
    **100 x 8 = 800 rows cleared per 30 s tick**; a wider backlog drains over
    further ticks. The batch knob is the event-writer family's (this arm
    writes no ``job_events`` rows but borrows the same committed-batch bound),
    so an operator who lowers ``TASKQ_EVENT_WRITER_BATCH_SIZE`` for its own
    documented reason also lowers this repair's throughput by the same factor.
    Every pin that calls this function directly uses its own default (200);
    the leader's 100 is pinned at the wiring in
    ``tests/test_leader_sweep_tick_table.py``."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(wsql.hold_stamp_reconcile, batch_size)
    cleared_count = len(rows)
    if cleared_count:
        # a wedge the arm healed is a named event, not a silent fix — the
        # operator can correlate it with the process death that stamped it.
        # The identifiers ride capped (the `_stranded_jobs_loop` idiom): the
        # clear strips `metadata.hold`, so the row cannot be found afterwards
        # by the stamp either.
        job_ids = [str(row["id"]) for row in rows][:50]
        flow_ids = list(
            dict.fromkeys(str(row["flow_id"]) for row in rows if row["flow_id"] is not None)
        )[:50]
        logger.warning(
            "wf-hold-stamp-reclaimed",
            kind="wf_hold_stamp_reconcile",
            cleared=cleared_count,
            job_ids=job_ids,
            flow_ids=flow_ids,
        )
    return cleared_count


async def prune_delivered_outbox(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The delivered outbox's TTL arm (measured in the soak): a delivered
    outbox row is narration — the consumer rows exist (the drain's
    arbiter), ``wf_join_fire`` is the exactly-once ledger — and the soak
    measured the delivered population growing monotonically forever (no
    pruner touched it). This arm deletes delivered rows past *retention*,
    one bounded batch per pass (the tick's drain loop pulls the
    remainder); UNDELIVERED rows are never touched (the drain owns them —
    a deleted undelivered row is a lost delivery). ``retention`` is the
    deletion-sweep family's zero-means-off sentinel: the caller's
    settings gate skips the arm entirely at ``timedelta(0)``."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(wsql.outbox_retention, batch_size, retention)
    return len(rows)


async def prune_expired_step_cache(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The step cache's retention arm: an EXPIRED cache row is
    dead weight — the lookup's freshness leg already refuses it (a
    miss; the body re-runs and the store's CAS re-fills the corpse on
    success), and without this arm the expired population grows
    monotone-forever (the delivered-outbox arm's own finding class).
    This arm deletes ``expires_at <= clock_timestamp()`` rows (the DB
    clock's comparison), one bounded batch per pass. The TTL's
    freshness decision is the LOOKUP's — this arm never touches a
    fresh row (a deleted fresh row is a re-execution the next run
    would have skipped)."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        rows = await conn.fetch(wsql.step_cache_retention, batch_size)
    return len(rows)


def _warn_null_stamp(table: str, observed: int) -> None:
    """The stamping-bug tripwire: the
    pass OBSERVED NULL-stamped terminal roots — terminal roots whose
    ``finished_at`` stamp never landed. The rule: the DELETE is
    never eager (the roots are SKIPPED — no history is removed that has
    no age of its own; a seconds-old flow's history must not vanish under a
    30-day period because its stamp never landed) and the TRIPWIRE is
    always live — the named warning fires on the OBSERVATION, never
    keyed on a deletion (a deletion-keyed tripwire would starve: the busy
    estate's ``NULLS last`` tail puts the class past the batch LIMIT,
    never selected, never warned).

    Rate-limited to the leader's warn cadence (``_NULL_STAMP_REWARN_SECS``
    per table): a live stamping bug is a persistent condition — the
    operator alerts on the event and fixes the stamp or backfills it;
    until then the rows stay and the warning returns on the hour, not
    on every pass."""
    if observed <= 0:
        return
    now = monotonic()
    last = _null_stamp_last_warned.get(table)
    if last is not None and (now - last) < _NULL_STAMP_REWARN_SECS:
        return
    _null_stamp_last_warned[table] = now
    logger.warning(
        "wf-retention-null-finished-at",
        kind="wf-retention-null-finished-at",
        table=table,
        null_stamped_flows=observed,
        note="the roots' finished_at was never stamped; the arm SKIPS them "
        "(never doomed) — fix the stamp or backfill it, the history is kept",
    )


async def prune_wf_edge(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The edge ledger's retention arm — the
    flows-side pass: the terminal-aged roots are selected
    first from the tiny jobs side (``step_key='__flow__'`` — the root
    identity — + a terminal status + ``finished_at`` past the
    period, ``jobs_finished_at_idx``-served), and each selected flow's
    edge rows delete through the table's flow_id index
    (``wf_edge_flow_idx``, 01.00.35_01), row-LIMITed to the batch. The
    zero-doomed steady state is O(terminal flows), never a
    full-table walk with two jobs-probes per row (that walk hit
    TimeoutError at 3M
    rows — permanent stall at exactly the scale the arms exist for).
    wf_edge has no timestamp column of its own (checked:
    01.00.24_02 + 01.00.25_01), so the root's ``finished_at`` is the
    flow's terminalization clock; a NULL-stamped terminal root is
    SKIPPED — never doomed (the conservative shape: no history is
    removed that has no age of its own) — and the pass OBSERVES the class,
    firing the rate-limited ``wf-retention-null-finished-at`` warning
    (the stamping-bug tripwire, keyed on the observation, never on a
    deletion). ``retention``
    is the deletion-sweep family's zero-means-off sentinel: the caller's
    settings gate skips the arm entirely at ``timedelta(0)`` (these arms
    default off — they prune FLOW HISTORY, not derived data). The
    ROOTLESS class (a row whose pointee is not a flow root at all) is
    :func:`prune_wf_edge_rootless`'s own pass."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(wsql.edge_retention, batch_size, retention)
    assert summary is not None  # the statement always returns its summary row
    deleted = int(summary["deleted"])
    _warn_null_stamp("wf_edge", int(summary["null_observed"]))
    return deleted


async def prune_wf_edge_rootless(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The edge ledger's rootless pass (the orphan identity): an edge
    whose pointee is not a flow root AT ALL — the
    root absent (archived or hard-pruned by the jobs retention), or a
    live NON-root job the link was corrupted into — can never match the
    flows-side pass's root selection, so it rides this SEPARATE bounded
    statement on a coarser cadence (the leader wiring runs it every Nth
    call): a PK-ordered walk visiting AT MOST the batch (the LIMIT
    bounds the SCAN, not the result), one jobs PK probe per visited row.
    wf_edge has no timestamp column: the pointee's absence (or
    non-rootness) IS the age proof — a committed edge's flow column can
    only name a deleted or corrupted link.

    The statement seeks
    strictly past the arm's persisted cursor (``wf_rootless_sweep_state``,
    01.00.36_01 — the job_events_prune_state watermark's precedent), the
    cursor riding the last VISITED row — visited, not deleted, so a live
    PK front's rows are probed once and the walk moves PAST them instead
    of re-reading the same first batch forever — and it rewinds on the
    exhausted pass (the wraparound). The cursor survives restarts (a
    table row) and advances in the delete's own transaction.

    Returns the deleted count."""
    sql = render_rootless_retention_sql(EDGE_ROOTLESS_RETENTION_SQL, wsql.schema)
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(sql, batch_size)
    assert summary is not None  # the statement always returns its summary row
    return int(summary["deleted"])


async def prune_wf_join_fire(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The fire ledger's retention arm — the flows-side pass (the
    law, :func:`prune_wf_edge`'s shape): the terminal-aged ROOTS
    selected first, the fires deleted through ``wf_join_fire_flow_idx``
    (01.00.35_01), row-LIMITed to the batch. The exactly-once ledger is
    dead weight on a terminal flow (a terminal flow never re-fires); the
    row's creation clock is ``fired_at`` — but the flows-side pass ages
    by the ROOT's ``finished_at`` (the latest clock any of the flow's
    rows can carry: the root's age subsumes the row clocks); the
    NULL-stamped terminal root is SKIPPED (never doomed) and the
    observation fires the rate-limited ``wf-retention-null-finished-at``
    tripwire (the conservative shape, R2). ``retention`` is
    the zero-means-off sentinel (default off — flow history prunes only
    when the operator opts in). The rootless class is
    :func:`prune_wf_join_fire_rootless`'s own pass."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(wsql.join_fire_retention, batch_size, retention)
    assert summary is not None
    deleted = int(summary["deleted"])
    _warn_null_stamp("wf_join_fire", int(summary["null_observed"]))
    return deleted


async def prune_wf_join_fire_rootless(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The fire ledger's rootless pass (the orphan identity):
    identity): a fire row whose pointee is not a flow root at all,
    batch-bounded PK-ordered walk (one PK probe per visited row), the
    row's own ``fired_at`` clock aging it (a rootless row cannot ride a
    root's stamp). See :func:`prune_wf_edge_rootless` for the cadence
    and the walk's advance law (the persisted cursor — a live PK front
    never strands the orphans behind it). Returns the deleted count."""
    sql = render_rootless_retention_sql(JOIN_FIRE_ROOTLESS_RETENTION_SQL, wsql.schema)
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(sql, batch_size, retention)
    assert summary is not None
    return int(summary["deleted"])


async def prune_wf_step_ledger(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The step ledger's retention arm (the family's fastest grower —
    one row per attempt) — the FLOWS-SIDE pass (the law,
    :func:`prune_wf_edge`'s shape): the terminal-aged ROOTS selected
    first, the ledger rows deleted through the CLAIM ARBITER's leading
    flow_id column (``flow_id, step_key, COALESCE(map_index,-1),
    attempt`` — the narrowest flow probe the table ships;
    ``wf_step_ledger_flow_idx`` is not built — redundant
    write amplification on the hottest table), row-LIMITed to the
    batch. The per-row statuses need no guard: a terminal flow's
    'running' row is the phantom class the reap arm fences first —
    deleting it outright reconstructs the same (the row is gone, not
    lying; the flow stays reconstructible from rows alone).
    ``retention`` is the zero-means-off sentinel (default off). The
    rootless class is :func:`prune_wf_step_ledger_rootless`'s own
    pass."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(wsql.step_ledger_retention, batch_size, retention)
    assert summary is not None
    deleted = int(summary["deleted"])
    _warn_null_stamp("wf_step_ledger", int(summary["null_observed"]))
    return deleted


async def prune_wf_step_ledger_rootless(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The step ledger's rootless pass (the orphan identity):
    identity): a ledger row whose pointee is not a flow root at all,
    batch-bounded PK-ordered walk, the row's own ``created_at`` aging
    it. See :func:`prune_wf_edge_rootless` (the cadence, the persisted
    cursor's advance law). Returns the deleted count."""
    sql = render_rootless_retention_sql(STEP_LEDGER_ROOTLESS_RETENTION_SQL, wsql.schema)
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(sql, batch_size, retention)
    assert summary is not None
    return int(summary["deleted"])


async def prune_wf_signals(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The signal ledger's retention arm — the flows-side pass (the
    law, :func:`prune_wf_edge`'s shape): the terminal-aged ROOTS
    selected first (the signal row's flow column is ``workflow_id``),
    the rows deleted through ``wf_signals_run_status_idx``'s leading
    flow key (the table ships no separate flow index for exactly this
    reason), row-LIMITed to the batch. A terminal flow's HELD signals
    are exactly the abandoned-hold class — nothing will ever deliver
    them (the wait site is terminal) — they delete with the flow; a
    LIVE flow's holds are never touched (the deliver/resolve/expire
    arms own those). ``retention`` is the zero-means-off sentinel
    (default off). The rootless class is
    :func:`prune_wf_signals_rootless`'s own pass."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(wsql.signals_retention, batch_size, retention)
    assert summary is not None
    deleted = int(summary["deleted"])
    _warn_null_stamp("wf_signals", int(summary["null_observed"]))
    return deleted


async def prune_wf_signals_rootless(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The signal ledger's rootless pass (the orphan identity):
    identity): a signal row whose pointee is not a flow root at all,
    batch-bounded PK-ordered walk, the row's own ``created_at`` aging
    it. See :func:`prune_wf_edge_rootless` (the cadence, the persisted
    cursor's advance law). Returns the deleted count."""
    sql = render_rootless_retention_sql(SIGNALS_ROOTLESS_RETENTION_SQL, wsql.schema)
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(sql, batch_size, retention)
    assert summary is not None
    return int(summary["deleted"])


async def prune_wf_node_progress(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The progress state's retention arm — the flows-side pass through
    the node rows: the terminal-aged roots selected first
    (the same jobs-side selection every arm shares), the flows' NODE ids
    taken from the flow-nodes expression index (01.00.26_02 — the
    uuid-cast expression the join spells letter for letter, the
    workflow-rows-only partial its quals imply), and each node's
    progress rows deleted by the PK probe (node_id, channel),
    row-LIMITed to the batch. wf_node_progress has no flow column — the
    node's ``metadata.flow_id`` is the link.

    the SIXTH TABLE'S RIDE-ALONG (the FOLD — the
    documented call): the same statement deletes the doomed flows'
    ``wf_node_stream`` rows too (the STREAM channel — a dead node's
    ring, nodes x 64 rows unbounded, had no pruner at all). The stream
    rows carry the flow_id column directly, so the leg is one
    ``wf_node_stream_flow_seq_idx``-served join off the same doomed-flow
    selection, its own ``LIMIT $1`` — one pass, two batch-bounded
    deletes, the family's one-batch-per-pass law's documented allowance
    (the pass's cost stays O(terminal flows + 2x batch)). A LIVE node's
    ring is never touched (its flow is not terminal-aged): the ring
    trim owns the live side. The NULL-stamp tripwire rides the shared
    root selection (the conservative shape — the roots are SKIPPED,
    the observation warns). ``retention`` is the zero-means-off
    sentinel (default off). The orphan classes — the node GONE, the
    node without the flow_id stamp, the pointee not a root at all, and
    the stream's own (the node gone, or the carried flow link not a
    root) — are :func:`prune_wf_node_progress_rootless`'s own pass.

    Returns the pass's TOTAL deleted count (the progress rows + the
    stream rows — both deletes happened)."""
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(wsql.node_progress_retention, batch_size, retention)
    assert summary is not None
    deleted = int(summary["deleted"]) + int(summary["stream_deleted"])
    _warn_null_stamp("wf_node_progress", int(summary["null_observed"]))
    return deleted


async def prune_wf_node_progress_rootless(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    retention: timedelta,
    batch_size: int = DEFAULT_BATCH_SIZE,
    acquire_timeout: float | None = None,
) -> int:
    """The progress state's rootless pass: a progress row whose NODE does
    not ground a live flow
    root — the node row GONE (pruned/archived: orphaned by the prune's
    own hand), the node without the flow_id stamp (a vanilla node — the
    unprunable class), or the node's pointee not a flow root
    at all — batch-bounded PK-ordered walk, the row's own ``updated_at``
    (the upsert's latest-wins stamp) aging it. A node whose pointee IS a
    live root survives; a node whose pointee is a TERMINAL root's rows
    are the flows-side pass's own.

    The same statement
    runs the stream's orphan walk — a ``wf_node_stream`` row whose NODE
    is GONE (a dead node's ring: nothing will ever trim or read it) or
    whose CARRIED flow link names a NON-root, aged by its own
    ``emitted_at``, its own batch bound and its own arm cursor. See
    :func:`prune_wf_edge_rootless` for the cadence and the persisted
    cursor's advance law. Returns the TOTAL deleted count (the progress
    rows + the stream rows)."""
    sql = render_rootless_retention_sql(NODE_PROGRESS_ROOTLESS_RETENTION_SQL, wsql.schema)
    async with pool.acquire(timeout=acquire_timeout) as conn:
        summary = await conn.fetchrow(sql, batch_size, retention)
    assert summary is not None
    return int(summary["deleted"]) + int(summary["stream_deleted"])


async def sweep_loop_budget(
    pool: asyncpg.Pool,
    wsql: WorkflowSql,
    *,
    batch_size: int = 100,
    acquire_timeout: float | None = None,
) -> int:
    """The budget sweep arm — the loop walls' enforcer: the BUDGET
    wall (a running loop whose ``budget_deadline`` is past PG's
    ``clock_timestamp()``) and the ITERATION CAP wall (a running loop at/
    over ``max_iterations`` — the crash-dead-worker path; a live worker's
    loop is terminated by the ADVANCE statement's own guard, atomically
    with the carry). the ARM'S HEART: ``and not budget_paused`` — a loop
    holding on a human is INVISIBLE to the wall even when its deadline is
    FORCED into the past (the CONSUME-BUDGET guard; the arm
    missing the leg is the mutation the pin exercises, kept red forever).

    Exhaustion = the NAMED state (``iteration_cap_exhausted`` /
    ``budget_exhausted`` in the loop's metadata + the typed failure
    class) and the FLOW TERMINALIZES IN the same TRANSACTION
    (a wedged ``running`` flow that ticks forever is the shape this
    refuses). The escalation outbox row
    (``on_exhausted="escalate"``) rides the same tx — no second delivery
    mechanism. Never touches a reclaim-owned row; clock comparisons use
    PostgreSQL's clock.

    The pass is SET-BASED (the sweep_join_rederive fire arm's shape): the
    driving statement selects the batch WITH its wall columns and the flow
    root's workflow name (one round trip), without taking a node lock ahead
    of the cancel's root lock. The exhaust locks each root and runs once over
    the batch's parallel arrays (the claim identity's fence bound per row),
    the outbox rows are one ``executemany`` — three
    statements per pass, never four per loop row.

    Returns the number of loops exhausted."""
    from taskq._ids import new_uuid
    from taskq.constants import CANCEL_ORIGIN_PEER_FAILURE
    from taskq.workflows.api._loop import (
        ESCALATION_STEP_KEY,
        escalation_bindings,
        registered_loop_policy,
    )
    from taskq.workflows.api._runner_exit import (
        _notify_cancel_targets,  # pyright: ignore[reportPrivateUsage]  # Why: one transport owner and one decoder for every cancel seat — they stay in the module their transport pins cover.
        _notify_targets_from,  # pyright: ignore[reportPrivateUsage]  # Why: same seat, same owner.
    )
    from taskq.workflows.api._sql_loop import (
        ITERATION_STATE_BUDGET_EXHAUSTED,
        ITERATION_STATE_CAP_EXHAUSTED,
        LOOP_BUDGET_SWEEP_SQL,
        LOOP_ERROR_BUDGET,
        LOOP_ERROR_CAP,
        LOOP_ESCALATION_OUTBOX_SQL,
        LOOP_EXHAUST_BATCH_SQL,
        LOOP_KIND_MARKER,
        render_loop_sql,
    )

    notify_targets_by_pair: dict[tuple[object, object], dict[str, Any]] = {}
    settled_hooks = 0
    async with pool.acquire(timeout=acquire_timeout) as conn, conn.transaction():
        loops = await conn.fetch(render_loop_sql(LOOP_BUDGET_SWEEP_SQL, wsql.schema), batch_size)
        if not loops:
            return 0
        # THE ROOT-FIRST SNAPSHOT: take each candidate run's root lock in
        # ascending id order before the exhaust statement, so a child a
        # concurrent fork committed while this transaction waited is visible to
        # the statement's own snapshot. The order is the canonical one every
        # other root-locking transaction uses.
        await conn.fetch(
            wsql.emit_root_locks,
            sorted({loop_row["flow_id"] for loop_row in loops if loop_row["flow_id"] is not None}),
        )
        # The batch's exhaust rows, in the driving query's order (the
        # DISTINCT ON's ordinal keys the flow's first-writer-wins off
        # this order). which wall (the named state's truth): the
        # metadata's iteration counter vs max_iterations — the cap names
        # ``iteration_cap_exhausted``, the budget its own state.
        ids: list[object] = []
        error_classes: list[str] = []
        exhaust_metas: list[str] = []
        messages: list[str] = []
        workers: list[object] = []
        attempts: list[int] = []
        epochs: list[int] = []
        step_keys: list[str] = []
        map_indexes: list[int | None] = []
        error_class_of: dict[object, str] = {}
        for loop_row in loops:
            cap_hit = (
                loop_row["max_iterations"] is not None
                and (loop_row["iteration"] or 0) >= loop_row["max_iterations"]
            )
            error_class = LOOP_ERROR_CAP if cap_hit else LOOP_ERROR_BUDGET
            iteration_state = (
                ITERATION_STATE_CAP_EXHAUSTED if cap_hit else ITERATION_STATE_BUDGET_EXHAUSTED
            )
            ids.append(loop_row["id"])
            error_classes.append(error_class)
            error_class_of[loop_row["id"]] = error_class
            exhaust_metas.append(
                f'{{"iteration_state": "{iteration_state}", "kind": "{LOOP_KIND_MARKER}"}}'
            )
            messages.append(
                f"the loop's {'iteration cap' if cap_hit else 'budget'} wall fired "
                f"(the sweep's arm; the named state: {iteration_state})"
            )
            workers.append(loop_row["locked_by_worker"])
            attempts.append(loop_row["attempt"])
            epochs.append(loop_row["claim_epoch"])
            # The LEDGER ARBITER's own legs (the exhaust's ledger terminal
            # keys the loop's OWN claim — never a job-wide identity that
            # would rewrite a sibling ctx.substep claim's row).
            step_keys.append(loop_row["step_key"])
            map_indexes.append(loop_row["map_index"])
            # The candidate read takes no node lock: the batch statement locks
            # each run root before its node writes, then these worker/attempt/epoch
            # legs fence the exact claim. A candidate that moved on loses the CAS;
            # a racing operator cancel serializes on the root rather than forming
            # a root-vs-node deadlock. Refusals fall out of the RETURNING.
        winners = await conn.fetch(
            render_loop_sql(LOOP_EXHAUST_BATCH_SQL, wsql.schema),
            ids,
            error_classes,
            exhaust_metas,
            messages,
            workers,
            attempts,
            epochs,
            step_keys,
            map_indexes,
        )
        won_ids = {row["id"] for row in winners}
        exhausted = len(won_ids)
        # THE SETTLED SIBLINGS' CLAIMS: the statement fenced the ones its
        # snapshot could see; this statement covers a claim that committed
        # while it waited on a sibling's row lock (one fence per snapshot, the
        # association's own law).
        cancelled_siblings: set[object] = set()
        for winner in winners:
            cancelled_siblings.update(winner["cancelled_sibling_ids"] or ())
            for target in _notify_targets_from(winner["notify_targets"]):
                # Several expired loops can belong to one flow. Each winner
                # reports that flow's settlement set, so deduplicate before
                # the one fence and one post-commit wake-up per sibling.
                notify_targets_by_pair[(target["id"], target["locked_by_worker"])] = target
        if cancelled_siblings:
            await conn.execute(
                wsql.fence_cancelled_claims,
                sorted(cancelled_siblings, key=str),
                CANCEL_ORIGIN_PEER_FAILURE,
            )
        outbox_rows: list[tuple[object, ...]] = []
        for loop_row in loops:
            if loop_row["id"] not in won_ids:
                continue  # the CAS held — another writer got there first
                # the named state + the flow's terminalization completed at the
            # exhaust statement — every CAS-held exhaustion is one exhaustion,
            # whatever the policy does next (the escalate arm's enqueue is
            # additional work; a fail-policy loop is exhausted and the return
            # must say so).
            error_class = error_class_of[loop_row["id"]]
            # ``fail`` = the named state is the record, no enqueue;
            # ``escalate`` = the escalation enqueues through the same outbox in
            # the same tx, addressed to the workflow's registered escalation
            # step (the body resolves from the definition registry at claim —
            # never the ``loop_escalation``-actor ghost). The workflow name
            # rode the driving query (the flow root's own metadata).
            workflow_name = loop_row["workflow_name"]
            if registered_loop_policy(workflow_name, loop_row["step_key"]) != "escalate":
                continue
            bindings = escalation_bindings(
                workflow_name,
                loop_row["step_key"],
                flow_id=loop_row["flow_id"],
                error_class=error_class,
                message=None,
            )
            if bindings is None:
                continue  # no registered escalation body — never a ghost row
            outbox_rows.append(
                (
                    new_uuid(),
                    loop_row["id"],
                    loop_row["flow_id"],
                    ESCALATION_STEP_KEY,
                    _jsonb(bindings),
                )
            )
        if outbox_rows:
            await conn.executemany(
                render_loop_sql(LOOP_ESCALATION_OUTBOX_SQL, wsql.schema), outbox_rows
            )
        # Emit-capacity terminal event rule in this same transaction, per
        # affected bounded flow: check whether these exhausted loop terminals
        # free enough capacity to create a durable drain intent. Promotions
        # stay with the drain path (NOTIFY is only an accelerator).
        if exhausted:
            from taskq.workflows._emit import emit_capacity_event

            terminal_flows = sorted(
                {JobId(row["flow_id"]) for row in winners if row["flow_id"] is not None}
            )
            for terminal_flow in terminal_flows:
                # The sweep serves every flow and holds no declaration: a
                # missing capacity record is an UNBOUNDED run (no feature
                # tax, nothing to notify), not corruption.
                await emit_capacity_event(
                    conn, wsql, flow_id=terminal_flow, probe=True, missing_ok=True
                )
            # The runs this batch terminalized, each one's run-level terminal
            # hook settled in the same transaction (one read and one write for
            # the whole batch).
            from taskq.workflows._effects import settle_terminal_hooks_of

            settled_hooks = await settle_terminal_hooks_of(conn, wsql, terminal_flows)
    if settled_hooks:
        from taskq.workflows._effects import deliver_settled_terminal_intents

        await deliver_settled_terminal_intents(pool, wsql, timeout=acquire_timeout)
    if notify_targets_by_pair:
        # STRICTLY POST-COMMIT: the siblings this exhaustion marked
        # cooperatively are still running; the knock tells their workers the
        # mark landed (the heartbeat cancel poll is the durable backstop).
        await _notify_cancel_targets(
            schema=wsql.schema,
            pool=pool,
            targets=list(notify_targets_by_pair.values()),
            acquire_timeout=acquire_timeout,
        )
    return exhausted

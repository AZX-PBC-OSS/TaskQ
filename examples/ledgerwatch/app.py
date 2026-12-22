"""LedgerWatch's workflows — the wiring IS the product.

Three graphs:

``ledger_watch``
    ingest -> enrich (the fan-out, per-item ladder) -> branch (identity
    pass-through, the typed sum's seat) -> TYPED ROUTE (high-risk -> the
    review run opens; clearable -> auto-clear) -> report.

``txn_review``
    one transaction's human approval: the HITL hold (``wait_signal``
    with a timeout); the resolved arm returns the typed verdict; the
    Expired arm escalates to the compliance queue (durable, idempotent).

``reconciliation``
    the durable timer (a hold whose DB-clock expiry IS the tick — the
    body ENFORCES the schedule, never trusts the wake) -> the pass ->
    the typed report.

WHY THE REVIEW IS ITS OWN RUN: a hold's unique identity includes the map
index — ``(workflow_id, node_key, signal_name, COALESCE(map_index, -1),
hold_epoch)`` — so concurrent holds from map siblings are distinct rows
and individually addressable. LedgerWatch still opens a dedicated
``txn_review`` run per high-risk transaction as a domain design choice:
each review has its own workflow lifecycle, run-key idempotency, and
operator console address (the review run id) independent of the ingest
batch.

One ``LedgerWatchDeps`` instance bound at the app's
door; bodies opt in by declaring the parameter. No module globals, no
reaching through ``ctx``.
"""

from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

import asyncpg
from pydantic import BaseModel

from examples.ledgerwatch.config import (
    QUEUE_CPU,
    QUEUE_ENRICH,
    QUEUE_RECON,
    DynamicsProfile,
    LedgerWatchSettings,
    load_profile,
    load_settings,
)
from examples.ledgerwatch.enrichment import MockEnrichmentAPI, TransientEnrichmentError
from examples.ledgerwatch.models import (
    ApprovalDecision,
    ApprovedTxn,
    Batch,
    ClearableTxn,
    ClearedTxn,
    CompletionReport,
    EscalatedTxn,
    HighRiskTxn,
    PendingReviewTxn,
    ReconReport,
    ReconTick,
    RejectedTxn,
    ReviewRequest,
    ReviewVerdict,
    RoutingVerdict,
    TransactionRecord,
)
from examples.ledgerwatch.pooling import LazyPool
from examples.ledgerwatch.store import LedgerWatchStore
from taskq.workflows import (
    Expired,
    FlowRunner,
    Promise,
    RouteArm,
    StepContext,
    WorkflowApp,
    build,
    map_source,
    route,
    step,
)

# ── the app registry (the wiring's cross-references) ────────────────────

#: The compiled faces by role (build_app records them; a body that
#: triggers another workflow's run resolves the compiled face here —
#: the same app, the same definitions' registry).
_APPS: dict[str, WorkflowApp] = {}


@dataclass(frozen=True, slots=True)
class LedgerWatchDeps:
    """The one deps instance the app binds (the DI capability's door).

    The pool is handed out LAZILY (:class:`LazyPool`): the deps
    instance is constructed at import time (the worker's boot
    projection reads the binding from the compiled app), while the pool
    belongs to whichever loop first needs it — the worker's boot loop
    is not the worker's run loop.
    """

    dsn: str
    schema: str
    settings: LedgerWatchSettings
    profile: DynamicsProfile
    pools: LazyPool

    async def pool(self) -> asyncpg.Pool:
        return await self.pools.get()

    @property
    def store(self) -> LedgerWatchStore:
        return LedgerWatchStore(self.pools, self.schema, self.settings)

    @property
    def enrichment(self) -> MockEnrichmentAPI:
        return MockEnrichmentAPI(self.pools, self.schema, self.profile)


def build_app(
    dsn: str,
    schema: str,
    settings: LedgerWatchSettings | None = None,
    profile: DynamicsProfile | None = None,
    pools: LazyPool | None = None,
) -> WorkflowApp:
    """The app factory: the deps bound once at the door, all three
    graphs wired."""
    app = WorkflowApp(
        deps=LedgerWatchDeps(
            dsn=dsn,
            schema=schema,
            settings=settings or load_settings(),
            profile=profile or load_profile(),
            pools=pools or LazyPool(dsn),
        )
    )
    # The compiled faces, bound before any body can reach them.
    _APPS["review"] = app
    _wire_ledger_watch(app)
    _wire_txn_review(app)
    _wire_reconciliation(app)
    return app


# ── the ledger_watch bodies ──────────────────────────────────────────────


class IngestProgress(BaseModel):
    """The ingest node's declared progress shape (the declared-schema
    law: the declaration is what makes a separate UI render it)."""

    txn_count: int


async def ingest_body(
    ctx: StepContext, params: Batch, deps: LedgerWatchDeps
) -> list[TransactionRecord]:
    """The run's own input is the truth (the caller's input is never
    accepted-and-ignored): the wiring's declared batch is the default
    the trigger's ``create_flow(input=…)`` overrides. The delivery is
    recorded at the app's own table (the at-least-once feed's dedup
    face)."""
    raw = ctx.input if ctx.input is not None else params
    batch = Batch.model_validate(raw)
    await deps.store.record_batch(batch)
    await ctx.progress(
        10,
        f"ingested {len(batch.transactions)} transactions",
        {"txn_count": len(batch.transactions)},
    )
    return batch.transactions


async def enrich_item(
    ctx: StepContext, txn: TransactionRecord, deps: LedgerWatchDeps
) -> HighRiskTxn | ClearableTxn:
    """Per-transaction enrichment — the map's item child. The EXTERNAL
    call rides the mock API (the adverse world lives there).

    CLIENT RETRY POLICY: the framework's map-item ladder honours the
    wired ``max_attempts`` budget (inherited from ``map_source``). The
    short retry loop here is an in-body performance choice for transient
    enrichment errors — a flake costs a cheap re-call rather than a full
    body re-run — while the engine's ladder handles crashes and reclaims.

    NOT SUBSTEP-LEDGERED: ``ctx.substep`` takes separate pool
    acquisitions for its claim and terminal write, holding no pool
    connection while the body runs (so concurrent map children do not
    serialize on the pool). Here enrichment deliberately skips
    ``ctx.substep`` because the call tolerates at-least-once re-execution
    (the verdict is a pure function of the transaction, so a re-run after
    a crash re-calls the API and lands the same verdict), reserving
    ``ctx.substep`` for side effects that cannot tolerate a re-run."""
    await ctx.progress(None, f"enriching {txn.txn_id}", None)
    last = deps.settings.enrich_client_retries - 1
    for try_index in range(deps.settings.enrich_client_retries):
        try:
            return await deps.enrichment.enrich(txn)
        except TransientEnrichmentError:
            if try_index == last:
                raise  # the engine's ladder takes it from here
            await asyncio.sleep(0.02 + 0.06 * try_index)  # the client's backoff
    raise AssertionError("unreachable: the last retry either returns or raises")


async def branch_body(
    ctx: StepContext, enriched: list[HighRiskTxn | ClearableTxn]
) -> list[HighRiskTxn | ClearableTxn]:
    """The branch's seat: the identity pass-through over the collect.

    WHY THIS NODE EXISTS (a framework shape, recorded): the typed route
    attaches to a wired SOURCE node — a map's derived join declares no
    body, so the route cannot hang off ``enrich.join`` directly. The
    pass-through is the honest spelling of "the route's source is the
    enriched collect".
    """
    _ = ctx
    return enriched


async def queue_for_review(
    ctx: StepContext, txn: HighRiskTxn, deps: LedgerWatchDeps
) -> PendingReviewTxn:
    """Open one review run for the transaction
    (idempotent by the run key — the feed's re-delivery and this body's
    own re-execution land on the same run). The hold lives THERE; this
    pipeline continues."""
    batch = Batch.model_validate(ctx.input) if ctx.input is not None else None
    runner = FlowRunner(_APPS["review"].get("txn_review"), await deps.pool(), deps.schema)
    claim = await runner.create_flow(
        input=ReviewRequest(
            txn_id=txn.txn_id,
            batch_id=batch.batch_id if batch else "",
            amount_cents=txn.amount_cents,
            score=txn.score,
            reasons=txn.reasons,
        ),
        run_key=f"txn_review:{txn.txn_id}",
    )
    return PendingReviewTxn(
        kind="pending_review", txn_id=txn.txn_id, review_run_id=str(claim.flow_id)
    )


async def auto_clear(ctx: StepContext, txn: ClearableTxn) -> ClearedTxn:
    """Below the threshold, the machine's word is final."""
    _ = ctx
    return ClearedTxn(kind="cleared", txn_id=txn.txn_id)


async def report_body(
    ctx: StepContext, verdicts: list[RoutingVerdict], deps: LedgerWatchDeps
) -> CompletionReport:
    """The typed terminal receipt, DERIVED from the run's own collect:
    the failed set is the batch's residual (a transaction that produced
    no verdict) — a report that could not name it would be a report
    that lies."""
    batch = Batch.model_validate(ctx.input)
    seen = {v.txn_id for v in verdicts}
    report = CompletionReport(
        batch_id=batch.batch_id,
        total=len(batch.transactions),
        cleared=sorted(v.txn_id for v in verdicts if isinstance(v, ClearedTxn)),
        pending_review=sorted(v.txn_id for v in verdicts if isinstance(v, PendingReviewTxn)),
        failed=sorted(t.txn_id for t in batch.transactions if t.txn_id not in seen),
    )
    await deps.store.record_report(report)
    await ctx.progress(100, "report written", {"batch_id": batch.batch_id})
    return report


# ── the txn_review bodies ────────────────────────────────────────────────


async def review_body(ctx: StepContext, req: ReviewRequest, deps: LedgerWatchDeps) -> ReviewVerdict:
    """The typed wait with a timeout. The resolved arm
    returns the verdict; the Expired arm escalates to the compliance
    queue (the fail-close the typed union forces) — one durable row,
    ever (ON CONFLICT no-op under any re-execution). The run's own
    input is the truth (the wiring's declared request is the default)."""
    raw = ctx.input if ctx.input is not None else req
    req = ReviewRequest.model_validate(raw)
    outcome = await ctx.wait_signal(
        (ApprovalDecision,),
        timeout_s=deps.settings.approval_window_s,
        reason=(
            f"transaction {req.txn_id} is HIGH risk "
            f"(score {req.score}); approve to release, ignore to escalate"
        ),
        tool="compliance-console",
        args={"txn_id": req.txn_id, "amount_cents": req.amount_cents},
    )
    match outcome:
        case ApprovalDecision() as decision:
            if decision.approved:
                return ApprovedTxn(kind="approved", txn_id=req.txn_id, reviewer=decision.reviewer)
            return RejectedTxn(kind="rejected", txn_id=req.txn_id, note=decision.note)
        case Expired():
            await deps.store.escalate_to_compliance(req.txn_id, req.batch_id, str(ctx.flow_id))
            return EscalatedTxn(kind="escalated", txn_id=req.txn_id)


# ── the reconciliation bodies ────────────────────────────────────────────


async def _arm_timer(ctx: StepContext, deps: LedgerWatchDeps) -> str:
    """The schedule, memoized once by the step ledger: the timer's
    deadline is the ARM time + the delay — a resume replays this value
    (never re-arms), so the schedule cannot drift under retries."""
    now = await deps.store.db_now()
    return (now + timedelta(seconds=deps.settings.recon_delay_s)).isoformat()


async def _run_recon_pass(deps: LedgerWatchDeps) -> tuple[str, ReconReport, object]:
    """The pass itself: the estate's health, derived from the rows."""
    pool = await deps.pool()
    runs = await pool.fetch(
        f'SELECT status, count(*) AS n FROM "{deps.schema}".jobs'  # noqa: S608  # Why: the schema identifier only; every caller value is bound.
        " WHERE step_key = '__flow__' GROUP BY status"
    )
    statuses = {r["status"]: r["n"] for r in runs}
    pending_holds = await pool.fetchval(
        f'SELECT count(*) FROM "{deps.schema}".wf_signals WHERE status = $1',  # noqa: S608  # Why: as above.
        "held",
    )
    escalated_total = await pool.fetchval(
        f'SELECT count(*) FROM "{deps.schema}".lw_compliance_queue'  # noqa: S608  # Why: as above.
    )
    report = ReconReport(
        pass_id=f"{time.time_ns():x}-{os.urandom(6).hex()}",
        runs_total=sum(statuses.values()),
        runs_succeeded=statuses.get("succeeded", 0),
        runs_failed=statuses.get("failed", 0),
        runs_running=statuses.get("running", 0),
        pending_holds=pending_holds or 0,
        escalated_total=escalated_total or 0,
    )
    fired_at = await deps.store.db_now()
    await deps.store.record_recon_pass(report, fired_at)
    return report.pass_id, report, fired_at


async def recon_body(ctx: StepContext, deps: LedgerWatchDeps) -> ReconReport:
    """The hold's DB-clock deadline IS the tick.

    The wake's face is the typed union: ``Expired`` = the timer fired
    (the normal face — nobody delivers this hold), a delivered
    ``ReconTick`` = an operator's early nudge. EITHER WAY the body
    ENFORCES the schedule against the DB clock: before the deadline the
    pass does not run — the body waits again on a new hold with the
    remaining time. A worker death mid-hold costs nothing: the hold row
    is in Postgres, the sweep's expiry arm is the only live timer, and
    the resume re-executes this body from the top (the armed schedule
    replays from the step ledger — cheap, exactly-once)."""
    _ = ctx
    raw_deadline = await ctx.substep("arm-recon-timer", _arm_timer, ctx, deps)
    if not isinstance(raw_deadline, str):
        raise TypeError(
            "the recon timer substep must return an ISO-format deadline string, "
            f"got {type(raw_deadline).__name__}"
        )
    scheduled_at = datetime.fromisoformat(raw_deadline)
    _ = await ctx.wait_signal(
        (ReconTick,),
        timeout_s=deps.settings.recon_delay_s,
        reason="the scheduled reconciliation pass",
    )
    now = await deps.store.db_now()
    while now < scheduled_at:
        # An early wake (the operator's nudge) — the schedule holds.
        remaining = (scheduled_at - now).total_seconds()
        await ctx.wait_signal(
            (ReconTick,),
            timeout_s=max(remaining, 0.1),
            reason="the scheduled reconciliation pass (an early nudge was enforced away)",
        )
        now = await deps.store.db_now()
    _pass_id, report, _fired = await _run_recon_pass(deps)
    return report


# ── the wiring ───────────────────────────────────────────────────────────


def _wire_ledger_watch(app: WorkflowApp) -> None:
    @app.workflow("ledger_watch")
    def ledger_watch() -> Promise[CompletionReport]:
        # one actor, one queue. the ingest step carries the enrich cohort (the
        # map's children inherit the source's actor); the branch, the arms and
        # the report ride the cpu cohort.
        ingested = step(
            ingest_body,
            Batch(batch_id="unwired", transactions=[]),
            key="ingest",
            actor="lw-enrich",
            queue=QUEUE_ENRICH,
            progress_schema=IngestProgress,
        )
        enriched = map_source(ingested, enrich_item, queue=QUEUE_ENRICH, max_attempts=6)
        branch = step(branch_body, enriched, key="branch", actor="lw-cpu", queue=QUEUE_CPU)
        routed = route(
            branch,
            {
                HighRiskTxn: RouteArm(body=queue_for_review, actor="lw-cpu", queue=QUEUE_CPU),
                ClearableTxn: RouteArm(body=auto_clear, actor="lw-cpu", queue=QUEUE_CPU),
            },
            queue=QUEUE_CPU,  # the route's own placement: the derived join's cohort
        )
        return build(step(report_body, routed, key="report", actor="lw-cpu", queue=QUEUE_CPU))


def _wire_txn_review(app: WorkflowApp) -> None:
    @app.workflow("txn_review")
    def txn_review() -> Promise[ReviewVerdict]:
        return build(
            step(
                review_body,
                ReviewRequest(txn_id="unwired", batch_id="", amount_cents=0, score=0.0),
                key="review",
                queue=QUEUE_CPU,
                gates=(_approval_gate(),),
            )
        )


def _wire_reconciliation(app: WorkflowApp) -> None:
    @app.workflow("reconciliation")
    def reconciliation() -> Promise[ReconReport]:
        return build(
            step(
                recon_body,
                key="recon_timer",
                actor="lw-recon",
                queue=QUEUE_RECON,
                gates=(_recon_gate(),),
            )
        )


def _approval_gate():
    from taskq.workflows import GateDecl

    return GateDecl(
        name="ApprovalDecision",
        payload_models=(ApprovalDecision,),
        timeout_s=load_settings().approval_window_s,
    )


def _recon_gate():
    from taskq.workflows import GateDecl

    return GateDecl(
        name="ReconTick",
        payload_models=(ReconTick,),
        timeout_s=load_settings().recon_delay_s,
    )


#: the app (the worker entry and the triggers import this): the env's
#: settings + the env's dynamics profile, recorded at the door.
app = build_app(
    dsn=os.environ.get("TASKQ_PG_DSN", "postgresql://taskq:taskq@localhost:5432/taskq"),
    schema=os.environ.get("TASKQ_SCHEMA_NAME", "taskq"),
)

"""Static DAG workflow for the flows demo.

The graph exercises the static workflow surface on real TaskQ workers:

* a map fan-out over a batch with one doomed item collected as a typed
  failure envelope while the flow completes;
* a typed route that sends each enriched item to a text or media arm;
* a bounded review loop that holds on a typed ``Approval`` signal;
* a shared summarization child flow spawned with ``ctx.spawn_flow``;
* a durable timer hold with ``ctx.wait_until``;
* a run-level reservation, a windowed ``unique_for`` identity, a run-level
  ``on_terminal`` hook, and durable ``ctx.record_decision`` entries.

The static graph is deliberately separate from the streaming chain in
``streaming.py`` because streaming workflows are not fork targets. The graph
is also the demonstration of run review, fork, and diff through
``RunReviewer`` and ``JobInspector`` (see ``review_run.py``).
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from taskq.ratelimit.reservation import ConcurrencyReservation
from taskq.workflows import (
    ChildCancelled,
    ChildFailed,
    ChildOk,
    Done,
    ExecutionPolicy,
    Expired,
    GateDecl,
    Promise,
    Refine,
    RouteArm,
    RunTerminalEvent,
    StepContext,
    TerminalEffect,
    WorkflowApp,
    build,
    loop,
    map_source,
    route,
    step,
)

WORKFLOW_NAME = "flows_demo"
SUMMARY_WORKFLOW_NAME = "flows_demo_summary"

STATIC_QUEUES: tuple[str, ...] = (
    "flows-src",
    "flows-router",
    "flows-text",
    "flows-media",
    "flows-pub",
    "flows-timer",
    "flows-wf",
    "flows-terminal",
)

DEMO_ITEMS: list[str] = ["item-alpha", "item-beta", "item-gamma", "item-delta"]
DOOMED_ITEM = "item-999-doomed"
ITEMS: list[str] = sorted([*DEMO_ITEMS, DOOMED_ITEM])

RUN_LOCK = ConcurrencyReservation(
    name="flows_demo_pipeline",
    slots=1,
    lease=timedelta(minutes=10),
)

COOLDOWN_SECONDS = 0.2
APPROVAL_TIMEOUT_S = 300.0
UNIQUE_FOR_WINDOW = timedelta(minutes=5)


class BatchSpec(BaseModel):
    """The source step's batch input."""

    items: list[str]


class ItemOut(BaseModel):
    """One enriched item."""

    item: str
    words: int


class TextDraft(BaseModel):
    """An enriched item routed to the text arm."""

    item: str
    words: int


class MediaAsset(BaseModel):
    """An enriched item routed to the media arm."""

    item: str
    words: int


class RoutedItem(BaseModel):
    """The typed result shared by both route arms."""

    item: str
    channel: str


class Approval(BaseModel):
    """The human review gate's typed payload."""

    verdict: str
    note: str = ""


class SummaryInput(BaseModel):
    """The child summary flow's typed input."""

    items: list[str]
    channels: list[str]
    review_note: str


class SummaryResult(BaseModel):
    """The child summary flow's typed result."""

    summary: str
    item_count: int


class Digest(BaseModel):
    """The static graph's typed terminal report."""

    published: list[str]
    routed_channels: list[str]
    review_note: str
    cooldown: str
    child_summary: str


APPROVAL_GATE = GateDecl(
    name="Approval",
    payload_models=(Approval,),
    timeout_s=APPROVAL_TIMEOUT_S,
)


async def fanout_source(ctx: StepContext, params: BatchSpec | None = None) -> list[str]:
    """Return the sorted batch from the run input or the wired default."""
    raw = ctx.input if ctx.input is not None else (params.model_dump() if params else None)
    items = sorted(BatchSpec.model_validate(raw).items) if raw is not None else []
    await ctx.record_decision(
        "batch.received",
        "accepted",
        reason="source batch loaded for enrichment",
        data={"items": items},
    )
    return items


async def enrich_item(ctx: StepContext, item: str) -> ItemOut:
    """Enrich one item; the armed doomed item fails permanently."""
    _ = ctx
    if item == DOOMED_ITEM:
        raise RuntimeError(f"the demo's armed failure ({item})")
    return ItemOut(item=item, words=len(item.split("-")))


async def classify_items(ctx: StepContext, ready: list[ItemOut]) -> list[TextDraft | MediaAsset]:
    """Split the enriched items into the route's typed union."""
    _ = ctx
    classified: list[TextDraft | MediaAsset] = []
    for item in sorted(ready, key=lambda enriched: enriched.item):
        if len(item.item) % 2 == 0:
            classified.append(TextDraft(item=item.item, words=item.words))
        else:
            classified.append(MediaAsset(item=item.item, words=item.words))
    return classified


async def route_text(ctx: StepContext, draft: TextDraft) -> RoutedItem:
    """Route one text draft to the text channel."""
    await ctx.record_decision(
        "route.text",
        "routed",
        reason=f"text draft {draft.item}",
        data={"item": draft.item},
    )
    return RoutedItem(item=draft.item, channel="text")


async def route_media(ctx: StepContext, asset: MediaAsset) -> RoutedItem:
    """Route one media asset to the media channel."""
    await ctx.record_decision(
        "route.media",
        "routed",
        reason=f"media asset {asset.item}",
        data={"item": asset.item},
    )
    return RoutedItem(item=asset.item, channel="media")


async def review_iteration(ctx: StepContext, carry: int) -> Done[str] | Refine[int]:
    """Wait for editorial approval; a rejection advances the bounded loop."""
    outcome = await ctx.wait_signal(
        (Approval,),
        timeout_s=APPROVAL_TIMEOUT_S,
        reason="editorial review before publish",
    )
    match outcome:
        case Approval() as decision:
            if decision.verdict == "approve":
                note = f"{decision.verdict}: {decision.note}".strip(": ")
                return Done(note)
            return Refine(carry + 1)
        case Expired():
            return Done("review expired; shipping with what we have")


async def summarize_child(ctx: StepContext) -> SummaryResult:
    """Build the child flow's typed summary from the run input."""
    params = SummaryInput.model_validate(ctx.input)
    await ctx.record_decision(
        "summary.produced",
        "ready",
        reason="child summary flow produced its report",
        data={"items": params.items, "channels": params.channels},
    )
    channels = ", ".join(params.channels)
    return SummaryResult(
        summary=f"{len(params.items)} items across {channels} ({params.review_note})",
        item_count=len(params.items),
    )


async def summarize_run(
    ctx: StepContext, routed: list[RoutedItem], review_note: str
) -> SummaryResult:
    """Spawn the summary child flow and join on its typed result."""
    items = sorted(item.item for item in routed)
    channels = sorted({item.channel for item in routed})
    await ctx.record_decision(
        "summary.requested",
        "spawned",
        reason="spawning the summary child flow",
        data={"items": items, "channels": channels},
    )
    handle = await ctx.spawn_flow(
        SUMMARY_WORKFLOW_NAME,
        input=SummaryInput(items=items, channels=channels, review_note=review_note),
        result=SummaryResult,
        key="summary",
    )
    outcome = await handle.wait(timeout_s=120.0)
    match outcome:
        case ChildOk(result=result):
            return result
        case ChildFailed(error_class=error_class, error_message=error_message):
            raise RuntimeError(f"summary child failed ({error_class}): {error_message}")
        case ChildCancelled():
            raise RuntimeError("summary child was cancelled")
        case Expired():
            raise RuntimeError("summary child did not finish before the join deadline")


async def cooldown_body(ctx: StepContext, summary: SummaryResult) -> str:
    """Hold on the durable timer, then report the clock's wake."""
    wake = await ctx.wait_until(COOLDOWN_SECONDS, key="cooldown")
    return f"{summary.summary} (cooldown fired_by={wake.fired_by})"


async def build_report(
    ctx: StepContext,
    cooled: str,
    summary: SummaryResult,
    routed: list[RoutedItem],
    review_note: str,
) -> Digest:
    """Derive the terminal report from the routed, reviewed, and spawned results."""
    published = sorted(item.item for item in routed)
    channels = sorted({item.channel for item in routed})
    await ctx.record_decision(
        "report.built",
        "ready",
        reason="terminal digest derived from the run's collected results",
        data={"published": published, "channels": channels},
    )
    return Digest(
        published=published,
        routed_channels=channels,
        review_note=review_note,
        cooldown=cooled,
        child_summary=summary.summary,
    )


async def record_terminal(ctx: StepContext, event: RunTerminalEvent) -> dict[str, object]:
    """Record one durable decision when the run reaches its terminal verdict."""
    await ctx.record_decision(
        "run.terminal",
        event.outcome,
        reason=f"workflow {event.flow_name} reached {event.outcome}",
        data={
            "flow_id": str(event.flow_id),
            "run_epoch": event.run_epoch,
            "failed_node_key": event.failed_node_key,
        },
    )
    return {"flow_id": str(event.flow_id), "outcome": event.outcome}


flows_app = WorkflowApp()


@flows_app.workflow(SUMMARY_WORKFLOW_NAME, actor="flows-pub", queue="flows-pub")
def flows_demo_summary() -> Promise[SummaryResult]:
    """The child flow spawned by the static graph."""
    return build(step(summarize_child, key="summarize", actor="flows-pub", queue="flows-pub"))


@flows_app.workflow(
    WORKFLOW_NAME,
    actor="flows-wf",
    queue="flows-wf",
    run_reservations=(RUN_LOCK,),
    unique_for=UNIQUE_FOR_WINDOW,
    on_terminal=TerminalEffect(
        body=record_terminal,
        policy=ExecutionPolicy(actor="flows-terminal", queue="flows-terminal"),
    ),
)
def flows_demo() -> Promise[Digest]:
    """Wire the static DAG."""
    source = step(
        fanout_source,
        BatchSpec(items=ITEMS),
        key="source",
        actor="flows-source",
        queue="flows-src",
    )
    ready = map_source(
        source,
        enrich_item,
        queue="flows-src",
        on_failure="collect",
        max_attempts=1,
    )
    classified = step(
        classify_items,
        ready,
        key="classify",
        actor="flows-router",
        queue="flows-router",
    )
    routed = route(
        classified,
        {
            TextDraft: RouteArm(body=route_text, actor="flows-text", queue="flows-text"),
            MediaAsset: RouteArm(body=route_media, actor="flows-media", queue="flows-media"),
        },
        queue="flows-router",
    )
    review = loop(
        "review",
        review_iteration,
        initial=0,
        max_iterations=3,
        budget_s=600.0,
        on_exhausted="escalate",
        gates=(APPROVAL_GATE,),
    )
    summary = step(
        summarize_run,
        routed,
        review,
        key="summary",
        actor="flows-pub",
        queue="flows-pub",
    )
    cooled = step(
        cooldown_body,
        summary,
        key="cooldown",
        actor="flows-timer",
        queue="flows-timer",
    )
    report = step(
        build_report,
        cooled,
        summary,
        routed,
        review,
        key="report",
        actor="flows-pub",
        queue="flows-pub",
    )
    return build(report)

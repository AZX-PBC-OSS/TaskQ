"""Workflow definitions hosted by the FastAPI example app.

The workflow app gives the mounted ``taskq.web.runs`` router real workflow
definitions to review, diff, and fork. The graph mirrors the demo's item
processing actor: a draft step normalizes the run input and a finish step
produces the typed result.
"""

from __future__ import annotations

from examples.fastapi_app.actors import ItemPayload, ProcessResult
from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

WORKFLOW_NAME = "process_item_flow"
WORKFLOW_ACTOR_NAME = "wf-fastapi-process-item"

workflow_app = WorkflowApp()


async def draft_item(ctx: StepContext) -> ItemPayload:
    """Normalize the run input into the item payload."""
    raw: object = ctx.input
    return ItemPayload.model_validate({} if raw is None else raw)


async def finish_item(ctx: StepContext, item: ItemPayload) -> ProcessResult:
    """Turn the drafted item into its terminal result."""
    _ = ctx
    return ProcessResult(name=item.name, steps_completed=item.steps)


@workflow_app.workflow(WORKFLOW_NAME)
def process_item_workflow() -> Promise[ProcessResult]:
    """Wire the two-step item processing workflow."""
    draft = step(draft_item, key="draft", actor=WORKFLOW_ACTOR_NAME, queue="examples")
    return build(
        step(finish_item, draft, key="finish", actor=WORKFLOW_ACTOR_NAME, queue="examples")
    )

"""Static-DAG workflow definitions for the run review system scenarios.

The workflow has a three-step chain (intake, transform, finish) whose bodies
record durable decisions and return values carrying both a credential-shaped
canary and a workflow-specific token. The module is imported by both the test
process and the worker subprocess, so the compiled graph, payload models, and
redaction hook cannot drift between producer and executor.

The static graph stays separate from streaming workflows: streaming recovery
proofs live in their own system module, and this workflow is never forked from
a streaming graph.
"""

from __future__ import annotations

from pydantic import BaseModel

from taskq.workflows import Promise, StepContext, WorkflowApp, build, step

REVIEW_WORKFLOW = "run_review_static_dag"
REVIEW_QUEUE = "default"
REVIEW_CANARY = "sk-reviewcanary1234567890"
REVIEW_CUSTOM_TOKEN = "REVIEW_CUSTOM_TOKEN"


def redact_review_token(text: str) -> str:
    """The workflow's declared redaction hook for the custom review token."""
    return text.replace(REVIEW_CUSTOM_TOKEN, "[custom]")


class ReviewInput(BaseModel):
    doc_id: str
    secret: str
    seed_score: int = 10
    note_padding: str = ""


class IntakeRecord(BaseModel):
    note: str
    padding: str
    doc_id: str
    score: int


class AdjustedRecord(BaseModel):
    note: str
    padding: str
    doc_id: str
    score: int


class FinalReport(BaseModel):
    note: str
    padding: str
    doc_id: str
    score: int


async def _intake(ctx: StepContext) -> IntakeRecord:
    params = ReviewInput.model_validate(ctx.input)
    note = f"{REVIEW_CUSTOM_TOKEN} intake {params.doc_id} {params.secret}"
    await ctx.record_decision(
        "intake.accepted",
        "accepted",
        reason=note,
        alternatives=["accepted", "rejected"],
        data={"password": params.secret, "marker": REVIEW_CUSTOM_TOKEN, "doc_id": params.doc_id},
        correlation_key=f"intake-{params.doc_id}",
    )
    return IntakeRecord(
        note=note,
        padding=params.note_padding,
        doc_id=params.doc_id,
        score=params.seed_score,
    )


async def _transform(ctx: StepContext, intake: IntakeRecord) -> AdjustedRecord:
    note = f"{REVIEW_CUSTOM_TOKEN} transform {intake.doc_id} {REVIEW_CANARY}"
    await ctx.record_decision(
        "transform.applied",
        "applied",
        reason=note,
        data={"password": REVIEW_CANARY, "marker": REVIEW_CUSTOM_TOKEN, "doc_id": intake.doc_id},
    )
    return AdjustedRecord(
        note=note,
        padding=intake.padding,
        doc_id=intake.doc_id,
        score=intake.score + 5,
    )


async def _finish(ctx: StepContext, adjusted: AdjustedRecord) -> FinalReport:
    note = f"{REVIEW_CUSTOM_TOKEN} finish {adjusted.doc_id} {REVIEW_CANARY}"
    await ctx.record_decision(
        "finish.completed",
        "completed",
        reason=note,
        data={"score": adjusted.score + 1, "secret": REVIEW_CANARY, "marker": REVIEW_CUSTOM_TOKEN},
    )
    return FinalReport(
        note=note,
        padding=adjusted.padding,
        doc_id=adjusted.doc_id,
        score=adjusted.score + 1,
    )


app = WorkflowApp()


@app.workflow(REVIEW_WORKFLOW, redact=redact_review_token)
def _review_flow() -> Promise[object]:
    intake = step(_intake, key="intake")
    adjusted = step(_transform, intake, key="transform")
    final = step(_finish, adjusted, key="finish")
    return build(final)


COMPILED = {REVIEW_WORKFLOW: app.get(REVIEW_WORKFLOW)}

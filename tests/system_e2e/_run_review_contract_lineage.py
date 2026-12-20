"""Actor parent/child workload for JobInspector lineage proofs.

The parent body enqueues a small fan-out of child actor jobs through the real
``JobContext.jobs`` surface, giving the system scenario live worker lineage
rows for ``JobInspector.get_job_tree`` without any test-only job seeding.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from taskq import ActorRef, JobContext, actor

LINEAGE_QUEUE = "default"
LINEAGE_PARENT_ACTOR = "run_review_lineage_parent"
LINEAGE_CHILD_ACTOR = "run_review_lineage_child"


class LineageParentPayload(BaseModel):
    child_count: int = 2


class LineageChildPayload(BaseModel):
    index: int


@actor(name=LINEAGE_CHILD_ACTOR, queue=LINEAGE_QUEUE)
async def lineage_child(
    payload: LineageChildPayload, ctx: JobContext[LineageChildPayload]
) -> dict[str, object]:
    return {"index": payload.index, "attempt": ctx.attempt}


@actor(name=LINEAGE_PARENT_ACTOR, queue=LINEAGE_QUEUE)
async def lineage_parent(
    payload: LineageParentPayload, ctx: JobContext[LineageParentPayload]
) -> dict[str, object]:
    for index in range(payload.child_count):
        await ctx.jobs.enqueue(lineage_child, LineageChildPayload(index=index))
    return {"child_count": payload.child_count}


ACTORS: dict[str, ActorRef[Any, Any]] = {
    LINEAGE_PARENT_ACTOR: lineage_parent,
    LINEAGE_CHILD_ACTOR: lineage_child,
}

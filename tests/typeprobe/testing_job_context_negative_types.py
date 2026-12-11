"""Static type checks for the testing ``JobContext``'s production assignability.

Run:  uv run --isolated --locked --group typeprobe python tests/typeprobe/_gate.py

``taskq.testing.JobContext[P]`` subclasses ``taskq.context.JobContext[P]``,
so a consumer typed against the production class accepts it unchanged: a
parameter annotated ``JobContext[P]`` and a direct ``ActorRef[P, R]``
invocation both take a testing context. The generic stays invariant, so a
testing context carrying another payload model still reds on both checkers.
"""

from __future__ import annotations

from pydantic import BaseModel

from taskq import actor
from taskq.context import JobContext
from taskq.testing.job_context import JobContext as TestingJobContext


class Payload(BaseModel):
    value: int = 0


class OtherPayload(BaseModel):
    value: int = 0


@actor(name="testing_job_context_consumer")
async def echo(payload: Payload, ctx: JobContext[Payload]) -> None:
    _ = payload, ctx


def accepts_production_context(ctx: JobContext[Payload]) -> None:
    """Consumer pinning the production parameter slot (never executed)."""
    _ = ctx


async def testing_context_fills_a_production_parameter(
    mirror_ctx: TestingJobContext[Payload],
) -> None:
    """Green face: a testing context is accepted where the production class is required."""
    accepts_production_context(mirror_ctx)


async def actor_ref_accepts_a_testing_context(
    mirror_ctx: TestingJobContext[Payload],
    payload: Payload,
) -> None:
    """Green face: a direct actor invocation typed ``JobContext[P]`` accepts the testing context."""
    await echo(payload, mirror_ctx)


async def another_payload_model_is_rejected(
    mirror_ctx: TestingJobContext[OtherPayload],
) -> None:
    """Red face: ``JobContext[P]`` is invariant, so a testing context for another payload model reds."""
    accepts_production_context(
        mirror_ctx
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): TestingJobContext[OtherPayload] is not JobContext[Payload]

"""Static type checks for the testing ``JobContext`` and its public factory.

Run:  uv run --isolated --locked --group typeprobe python tests/typeprobe/_gate.py

``taskq.testing.JobContext[P]`` subclasses ``taskq.context.JobContext[P]``,
so a consumer typed against the production class accepts it unchanged: a
parameter annotated ``JobContext[P]`` and a direct ``ActorRef[P, R]``
invocation both take a testing context. The generic stays invariant, so a
testing context carrying another payload model still reds on both checkers.

``taskq.testing.make_job_context(payload)`` carries the same specialization
through inference: the payload alone determines ``JobContext[P]``, a
production parameter and a direct actor invocation accept it, and a payload
outside the ``BaseModel`` bound, a second model, or a wrongly typed keyword
argument reds on both checkers.
"""

from __future__ import annotations

from pydantic import BaseModel

from taskq import actor
from taskq.context import JobContext
from taskq.testing import make_job_context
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


async def factory_context_fills_a_production_parameter(payload: Payload) -> None:
    """Green face: the factory infers ``JobContext[Payload]`` from the payload alone."""
    accepts_production_context(make_job_context(payload))


async def factory_context_is_accepted_by_a_direct_actor_invocation(payload: Payload) -> None:
    """Green face: the inferred context lands in an ``ActorRef`` call's ctx slot."""
    await echo(payload, make_job_context(payload))


async def factory_kwargs_keep_the_payload_specialization(payload: Payload) -> None:
    """Green face: the documented keyword arguments keep ``JobContext[Payload]``."""
    ctx: JobContext[Payload] = make_job_context(
        payload,
        actor="charge_order",
        queue="billing",
        attempt=2,
        claim_epoch=3,
        snooze_count=1,
    )
    _ = ctx


def a_non_model_payload_is_rejected() -> None:
    """Red face: ``P`` is bound to ``BaseModel``, so a bare object reds."""
    make_job_context(
        object()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): P is bound to BaseModel


def a_factory_context_for_another_model_is_rejected() -> None:
    """Red face: the factory's inferred specialization is invariant here too."""
    accepts_production_context(
        make_job_context(OtherPayload())
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): JobContext[OtherPayload] is not JobContext[Payload]


def a_wrongly_typed_keyword_argument_is_rejected() -> None:
    """Red face: ``attempt`` is an int, never a string."""
    make_job_context(
        Payload(), attempt="two"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): attempt is int


def a_wrongly_typed_backend_is_rejected() -> None:
    """Red face: ``backend`` is an ``InMemoryBackend`` (or None), never an arbitrary object."""
    make_job_context(
        Payload(), backend=object()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): backend is InMemoryBackend | None

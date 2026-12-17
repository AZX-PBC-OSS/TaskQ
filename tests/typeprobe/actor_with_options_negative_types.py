"""Static type checks for ``ActorRef.with_options`` (pyright + ty).

Run:  uv run --no-sync python tests/typeprobe/_gate.py

``with_options`` is a clone of the same actor, so the checker must carry the
payload and result parameters through unchanged: a clone of
``ActorRef[Payload, Result]`` is still ``ActorRef[Payload, Result]``, and
``JobsClient.enqueue`` on it returns ``JobHandle[Result]``. The green face
below asserts exactly that, plus keyword-only option passing and the
``RetryPolicy`` option's declared type.

The red face pins what the clone must never do: lose its specialization,
accept another actor's payload, erase the enqueued handle's result, accept a
wrongly typed option, or accept a positional option.
"""

from __future__ import annotations

from typing import assert_type

from pydantic import BaseModel

from taskq import JobHandle, JobsClient, actor
from taskq.actor import KEEP, ActorRef, KeepOption
from taskq.actor_config import UNSET, Unset
from taskq.retry import RetryPolicy


class Payload(BaseModel):
    value: int = 0


class OtherPayload(BaseModel):
    other: int = 0


class Result(BaseModel):
    total: int = 0


class OtherResult(BaseModel):
    other: int = 0


@actor(name="actor_with_options_example")
async def produce(payload: Payload) -> Result:
    return Result(total=payload.value)


def expects_other_result(value: OtherResult) -> None:
    _ = value


def expects_other_payload_actor(ref: ActorRef[OtherPayload, Result]) -> None:
    _ = ref


def expects_other_result_actor(ref: ActorRef[Payload, OtherResult]) -> None:
    _ = ref


# ── Valid usage ──────────────────────────────────────────────────────────


def clone_preserves_payload_and_result_parameters() -> ActorRef[Payload, Result]:
    """Green face: overrides do not erase ``[P, R]``."""
    clone = produce.with_options(queue="other", priority=3)
    assert_type(clone, ActorRef[Payload, Result])
    return clone


def clone_accepts_typed_options_and_clearing_values() -> ActorRef[Payload, Result]:
    """Green face: every option takes its declared type, ``None`` included."""
    return produce.with_options(
        name="renamed",
        queue="other",
        retry=RetryPolicy(max_attempts=5),
        result_ttl=None,
        singleton=True,
        max_concurrent=2,
        max_pending=None,
        metadata={"owner": "team"},
        capacity_owner="code",
        unique_for=None,
        unique_states=("pending",),
        start_to_close=None,
        rate_limits=["api"],
        reservations=["gpu"],
        non_retryable_exceptions=(ValueError,),
        retry_classifier=None,
        on_retry_exhausted=None,
        on_retry_exhausted_timeout=1.0,
        on_success=None,
        on_success_timeout=1.0,
        on_cancel=None,
        on_cancel_timeout=1.0,
        priority=1,
        tags=["alpha", "tenant:acme"],
    )


def forward_with_keep_sentinel(
    ref: ActorRef[Payload, Result],
    *,
    queue: str | KeepOption = KEEP,
    max_pending: int | Unset | KeepOption | None = KEEP,
) -> ActorRef[Payload, Result]:
    """Green face: public ``KEEP`` / ``KeepOption`` allow typed forwarding wrappers."""
    clone = ref.with_options(queue=queue, max_pending=max_pending)
    assert_type(clone, ActorRef[Payload, Result])
    _ = ref.with_options(max_pending=UNSET)
    return clone


async def clone_enqueues_a_handle_of_the_result_model(client: JobsClient) -> Result:
    """Green face: ``enqueue(clone, payload)`` returns ``JobHandle[Result]``."""
    clone: ActorRef[Payload, Result] = produce.with_options(queue="other")
    handle: JobHandle[Result] = await client.enqueue(clone, Payload(value=2))
    assert_type(handle, JobHandle[Result])
    return await handle.wait()


# ── Invalid usage ────────────────────────────────────────────────────────


def declaration_rejects_non_string_tags() -> None:
    """Red face: the parameterised decorator accepts tag strings, not arbitrary elements."""

    @actor(
        tags=[1, 2]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): tags is Sequence[str] | None, not Sequence[int]
    async def invalid_tags(payload: Payload) -> Result:
        return Result(total=payload.value)


def clone_rejects_a_positional_option() -> None:
    """Red face: every override is keyword-only."""
    produce.with_options(
        "renamed"
    )  # MUST_ERROR(reportCallIssue, too-many-positional-arguments): with_options takes keyword arguments only


def clone_rejects_a_wrongly_typed_option() -> None:
    """Red face: an option's declared type is a real door."""
    produce.with_options(
        max_concurrent="many"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): max_concurrent is int | Unset | KeepOption | None, not str


def clone_rejects_non_string_tags() -> None:
    """Red face: ``tags`` accepts tag strings, not arbitrary elements."""
    produce.with_options(
        tags=[1, 2]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): tags is Sequence[str] | KeepOption | None, not Sequence[int]


def clone_rejects_wrong_payload_specialization() -> None:
    """Red face: a clone stays specialized on its own payload model."""
    expects_other_payload_actor(
        produce.with_options()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): ActorRef[Payload, Result] is not ActorRef[OtherPayload, Result]


def clone_rejects_wrong_result_specialization() -> None:
    """Red face: a clone stays specialized on its own result model."""
    expects_other_result_actor(
        produce.with_options()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): ActorRef[Payload, Result] is not ActorRef[Payload, OtherResult]


async def clone_rejects_a_wrong_payload(client: JobsClient) -> None:
    """Red face: the clone's payload type is the handler's, not ``Any``."""
    clone = produce.with_options()
    await client.enqueue(
        clone, OtherPayload()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the clone accepts Payload, not OtherPayload


async def clone_does_not_erase_the_handle_result(client: JobsClient) -> None:
    """Red face: the enqueued handle's result is ``Result``, not ``Any``."""
    clone = produce.with_options()
    expects_other_result(
        await (await client.enqueue(clone, Payload())).wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the clone's handle waits for Result, not OtherResult

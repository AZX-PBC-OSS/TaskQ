"""negative type probes: the batch result typing (checkers pinned in
``[dependency-groups].typeprobe``).

Run:  uv run --no-sync python tests/typeprobe/_gate.py

``EnqueueItem[R_co]`` is covariant over its actor's result type and
``BatchHandle[ResultT]`` is invariant over the batch's. The green face is
the inference the API promises — a uniform batch's handle is typed by its
actor's result model, a mixed batch's by the union of them, and both
``BatchHandle.item_handles`` and ``SubJobEnqueuer.enqueue_batch`` carry that
model through ``wait()``. The ``expects_*`` consumers, ``assert_type`` checks,
and declared return types are the assertions: a wider or erased result type
reds the clean line and the gate fails on it.

The red face pins the boundaries this typing exists to draw: a result
model outside the ``BaseModel | None`` bound, a handle typed for one
result model used where another is expected — including the wider one,
which is a checker error only while ``ResultT`` stays invariant — and the
sub-job batch's ``failure_policy`` / ``finalizer`` doors, which take a
``BatchFailurePolicy`` and an ``EnqueueItem`` rather than any value that
looks close enough.

The mixed-union inference is pyright's evidence: ty resolves the mixed
literal to ``Unknown`` (assignable either way), so it cannot tell a
covariant ``EnqueueItem`` from an invariant one. Negative probes annotate
their item lists explicitly so constructor-inference ``Unknown`` cannot
hide an enqueue result regressed to ``Any``.
"""

from __future__ import annotations

from typing import assert_type

from pydantic import BaseModel

from taskq import EnqueueItem, JobContext, TaskQ, actor
from taskq.batch import BatchHandle
from taskq.client import JobsClient, SubJobEnqueuer
from taskq.testing.job_context import JobContext as TestingJobContext


class Payload(BaseModel):
    value: int = 0


class ResultA(BaseModel):
    a: int = 0


class ResultB(BaseModel):
    b: int = 0


@actor(name="batch_probe_produce_a")
async def produce_a(payload: Payload) -> ResultA:
    return ResultA(a=payload.value)


@actor(name="batch_probe_produce_b")
async def produce_b(payload: Payload) -> ResultB:
    return ResultB(b=payload.value)


@actor(name="batch_probe_produce_none")
async def produce_none(payload: Payload) -> None:
    _ = payload


def expects_result_b(value: ResultB) -> None:
    """The wrong-result-model consumer's slot (its body never runs)."""
    _ = value


def expects_any_batch(handle: BatchHandle[BaseModel | None]) -> None:
    """The widened-result-model consumer's slot."""
    _ = handle


def expects_result_b_batch(handle: BatchHandle[ResultB]) -> None:
    """The different-result-model consumer's slot."""
    _ = handle


def expects_result_b_item(item: EnqueueItem[ResultB]) -> None:
    """The different-result-model item consumer's slot."""
    _ = item


async def uniform_batch_is_typed_by_its_actor(client: JobsClient) -> BatchHandle[ResultA]:
    """Green face: one actor's items make a ``BatchHandle[ResultA]``."""
    return await client.enqueue_batch([EnqueueItem(actor_ref=produce_a, payload=Payload())])


async def mixed_batch_infers_the_union_of_its_actors(
    client: JobsClient,
) -> BatchHandle[ResultA | ResultB]:
    """Green face: covariance widens each item to the union in the annotation."""
    items: list[EnqueueItem[ResultA | ResultB]] = [
        EnqueueItem(actor_ref=produce_a, payload=Payload()),
        EnqueueItem(actor_ref=produce_b, payload=Payload()),
    ]
    return await client.enqueue_batch(items)


async def mixed_batch_literal_infers_the_union(
    client: JobsClient,
) -> BatchHandle[ResultA | ResultB]:
    """Green face: the same union inferred from an inline mixed literal."""
    return await client.enqueue_batch(
        [
            EnqueueItem(actor_ref=produce_a, payload=Payload()),
            EnqueueItem(actor_ref=produce_b, payload=Payload()),
        ]
    )


async def mixed_streaming_batch_infers_the_union(
    client: JobsClient,
) -> BatchHandle[ResultA | ResultB]:
    """Green face: streaming carries the same mixed-actor result inference."""
    return await client.enqueue_batch_streaming(
        [
            EnqueueItem(actor_ref=produce_a, payload=Payload()),
            EnqueueItem(actor_ref=produce_b, payload=Payload()),
        ]
    )


async def facade_batch_preserves_the_actor_result(client: TaskQ) -> BatchHandle[ResultA]:
    """Green face: the TaskQ facade does not erase the item result."""
    return await client.enqueue_batch([EnqueueItem(actor_ref=produce_a, payload=Payload())])


async def facade_streaming_batch_preserves_the_mixed_result(
    client: TaskQ,
) -> BatchHandle[ResultA | ResultB]:
    """Green face: the streaming facade mirrors JobsClient's inference."""
    return await client.enqueue_batch_streaming(
        [
            EnqueueItem(actor_ref=produce_a, payload=Payload()),
            EnqueueItem(actor_ref=produce_b, payload=Payload()),
        ]
    )


async def finalizer_result_does_not_widen_the_item_result(
    client: JobsClient,
) -> BatchHandle[ResultA]:
    """Green face: a different finalizer result stays off the item union."""
    return await client.enqueue_batch(
        [EnqueueItem(actor_ref=produce_a, payload=Payload())],
        finalizer=EnqueueItem(actor_ref=produce_b, payload=Payload()),
    )


async def fast_batches_accept_typed_items(
    client: JobsClient,
    facade: TaskQ,
) -> None:
    """Green face: concrete item lists cross the Any-based fast batch APIs."""
    items = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    await client.enqueue_batch_fast(items)
    await facade.enqueue_batch_fast(items)


async def subjob_uniform_batch_infers_result_model(
    subjobs: SubJobEnqueuer,
) -> BatchHandle[ResultA]:
    """Green face: a single-actor sub-job batch infers ``BatchHandle[ResultA]``."""
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    batch = await subjobs.enqueue_batch(items)
    assert_type(batch, BatchHandle[ResultA])
    result = await batch.item_handles[0].wait()
    assert_type(result, ResultA)
    return batch


async def subjob_uniform_batch_literal_infers_result_model(
    subjobs: SubJobEnqueuer,
) -> BatchHandle[ResultA]:
    """Green face: an inline single-actor sub-job batch literal infers ``BatchHandle[ResultA]``."""
    return await subjobs.enqueue_batch([EnqueueItem(actor_ref=produce_a, payload=Payload())])


async def subjob_tuple_sequence_infers_result_model(
    subjobs: SubJobEnqueuer,
) -> BatchHandle[ResultA]:
    """Green face: non-list ``Sequence`` inputs preserve ``R``."""
    items: tuple[EnqueueItem[ResultA], ...] = (EnqueueItem(actor_ref=produce_a, payload=Payload()),)
    batch = await subjobs.enqueue_batch(items)
    assert_type(batch, BatchHandle[ResultA])
    return batch


async def subjob_mixed_batch_infers_result_union(
    subjobs: SubJobEnqueuer,
) -> BatchHandle[ResultA | ResultB]:
    """Green face: a mixed-actor sub-job batch infers ``BatchHandle[ResultA | ResultB]``."""
    items: list[EnqueueItem[ResultA | ResultB]] = [
        EnqueueItem(actor_ref=produce_a, payload=Payload()),
        EnqueueItem(actor_ref=produce_b, payload=Payload()),
    ]
    batch = await subjobs.enqueue_batch(items)
    assert_type(batch, BatchHandle[ResultA | ResultB])
    result = await batch.item_handles[0].wait()
    assert_type(result, ResultA | ResultB)
    return batch


async def subjob_mixed_batch_literal_infers_result_union(
    subjobs: SubJobEnqueuer,
) -> BatchHandle[ResultA | ResultB]:
    """Green face: an inline mixed-actor sub-job batch literal infers the union."""
    return await subjobs.enqueue_batch(
        [
            EnqueueItem(actor_ref=produce_a, payload=Payload()),
            EnqueueItem(actor_ref=produce_b, payload=Payload()),
        ]
    )


async def subjob_none_and_mixed_none_batches_infer_cleanly(
    subjobs: SubJobEnqueuer,
) -> None:
    """Green face: ``None``-returning actors infer ``None`` and union cleanly."""
    none_items: list[EnqueueItem[None]] = [EnqueueItem(actor_ref=produce_none, payload=Payload())]
    none_batch = await subjobs.enqueue_batch(none_items)
    assert_type(none_batch, BatchHandle[None])
    none_result = await none_batch.item_handles[0].wait()
    assert_type(none_result, None)

    mixed_none_items: list[EnqueueItem[ResultA | None]] = [
        EnqueueItem(actor_ref=produce_a, payload=Payload()),
        EnqueueItem(actor_ref=produce_none, payload=Payload()),
    ]
    mixed_none_batch = await subjobs.enqueue_batch(mixed_none_items)
    assert_type(mixed_none_batch, BatchHandle[ResultA | None])
    mixed_none_result = await mixed_none_batch.item_handles[0].wait()
    assert_type(mixed_none_result, ResultA | None)


async def job_context_and_testing_mirror_preserve_subjob_batch_typing(
    ctx: JobContext[Payload],
    testing_ctx: TestingJobContext[Payload],
) -> None:
    """Green face: both production and testing ``ctx.jobs.enqueue_batch`` preserve ``R``."""
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    prod_batch = await ctx.jobs.enqueue_batch(items)
    assert_type(prod_batch, BatchHandle[ResultA])
    test_batch = await testing_ctx.jobs.enqueue_batch(items)
    assert_type(test_batch, BatchHandle[ResultA])


async def the_item_handle_carries_the_result_model(client: JobsClient) -> ResultA:
    """Green face: the item path keeps the result model through ``wait()``."""
    handle: BatchHandle[ResultA] = await client.enqueue_batch(
        [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    )
    return await handle.item_handles[0].wait()


async def probe_item_handle_is_not_any(client: JobsClient) -> None:
    """Red face: the inferred item handle's result is ``ResultA``, not ``Any`` —
    an erased enqueue result would satisfy any consumer and silence this marker."""
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    handle = await client.enqueue_batch(items)
    expects_result_b(
        await handle.item_handles[0].wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the inferred item handle waits for ResultA, not ResultB


async def probe_handle_returning_batch_entry_points_preserve_the_result(
    client: JobsClient,
    facade: TaskQ,
) -> None:
    """Red face: no generic batch-handle entry point may erase its result to ``Any``."""
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    streaming = await client.enqueue_batch_streaming(items)
    facade_batch = await facade.enqueue_batch(items)
    facade_streaming = await facade.enqueue_batch_streaming(items)

    expects_result_b_batch(
        streaming
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): streaming infers BatchHandle[ResultA], not Any
    expects_result_b_batch(
        facade_batch
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the facade infers BatchHandle[ResultA], not Any
    expects_result_b_batch(
        facade_streaming
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): the streaming facade infers BatchHandle[ResultA], not Any


async def probe_subjob_batch_preserves_the_result(subjobs: SubJobEnqueuer) -> None:
    """Red face: ``SubJobEnqueuer.enqueue_batch`` returns ``BatchHandle[R]``,
    not ``BatchHandle[Any]`` — uniform, mixed, and ``None`` batches all preserve ``R``."""
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    batch = await subjobs.enqueue_batch(items)
    expects_result_b_batch(
        batch
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): sub-job batch infers BatchHandle[ResultA], not Any
    expects_result_b(
        await batch.item_handles[0].wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): sub-job handle waits for ResultA, not ResultB

    mixed_items: list[EnqueueItem[ResultA | ResultB]] = [
        EnqueueItem(actor_ref=produce_a, payload=Payload()),
        EnqueueItem(actor_ref=produce_b, payload=Payload()),
    ]
    mixed_batch = await subjobs.enqueue_batch(mixed_items)
    expects_result_b(
        await mixed_batch.item_handles[0].wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): mixed sub-job handle waits for ResultA | ResultB, not ResultB

    none_items: list[EnqueueItem[None]] = [EnqueueItem(actor_ref=produce_none, payload=Payload())]
    none_batch = await subjobs.enqueue_batch(none_items)
    expects_result_b(
        await none_batch.item_handles[0].wait()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): None-returning sub-job handle waits for None, not ResultB


async def subjob_batch_rejects_untyped_extras(subjobs: SubJobEnqueuer) -> None:
    """Negative case: ``failure_policy`` and ``finalizer`` are typed doors on
    the sub-job batch, so the workflow policy literal and a bare payload cannot
    reach the enqueue path."""
    items: list[EnqueueItem[ResultA]] = [EnqueueItem(actor_ref=produce_a, payload=Payload())]
    _ = subjobs.enqueue_batch(
        items, failure_policy="abort"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): failure_policy takes a taskq.batch_policy.BatchFailurePolicy, not the workflow FailurePolicy literal
    _ = subjobs.enqueue_batch(
        items, finalizer=Payload()
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): finalizer takes an EnqueueItem, not a bare payload model


def probe_batch_handle_bound(
    handle: BatchHandle[int],
) -> None:  # MUST_ERROR(reportInvalidTypeArguments, invalid-type-arguments): ResultT is bound to BaseModel | None
    """Red face: a result model outside ``BatchHandle``'s bound."""
    _ = handle


def probe_enqueue_item_bound(
    item: EnqueueItem[int],
) -> None:  # MUST_ERROR(reportInvalidTypeArguments, invalid-type-arguments): R_co is bound to BaseModel | None
    """Red face: a result model outside ``EnqueueItem``'s bound."""
    _ = item


def probe_batch_handle_is_invariant(handle: BatchHandle[ResultA]) -> None:
    """Red face: ``BatchHandle`` is invariant over its result model, so a
    batch of one result model is not a batch of the widened union."""
    expects_any_batch(
        handle
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): BatchHandle is invariant over ResultT, so BatchHandle[ResultA] is not BatchHandle[BaseModel | None]


def probe_batch_handle_rejects_a_different_result_model(
    handle: BatchHandle[ResultA],
) -> None:
    """Red face: a handle cannot be relabelled with another result model."""
    expects_result_b_batch(
        handle
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): BatchHandle[ResultA] is not BatchHandle[ResultB]


def probe_enqueue_item_rejects_a_different_result_model(
    item: EnqueueItem[ResultA],
) -> None:
    """Red face: covariance does not make unrelated result models interchangeable."""
    expects_result_b_item(
        item
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): EnqueueItem[ResultA] is not EnqueueItem[ResultB]

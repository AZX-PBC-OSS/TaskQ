"""Static type checks for ``JobContext.for_each`` and ``ItemOutcomes[T]`` (checkers pinned in
``[dependency-groups].typeprobe``).

Run:  uv run --isolated --locked --group typeprobe python tests/typeprobe/_gate.py

``JobContext.for_each`` awaits and discards the callback's return value, so
``fn: Callable[[T], Awaitable[object]]`` accepts both ``None``-returning and
value-returning async callables (including ``ctx.jobs.enqueue``) on both the
production context and the testing mirror, while preserving generic ``T``
inference on the returned ``ItemOutcomes[T]`` and its ``.failed`` entries.

The red face pins the boundaries this typing exists to hold: synchronous
callables (whether returning ``None`` or a value), invalid ``on_error``
literals, invalid ``abort_on`` shapes (instances, non-exception classes,
non-tuple sequences, and malformed tuples), callback/item element mismatches,
and generic mismatches on the inferred ``ItemOutcomes[T]`` and its
``.failed`` element types.
"""

from __future__ import annotations

from typing import assert_type

from pydantic import BaseModel

from taskq import ItemOutcomes, JobContext, JobHandle, actor
from taskq.testing.job_context import JobContext as TestingJobContext


class Payload(BaseModel):
    value: int = 0


class ChildPayload(BaseModel):
    item_id: str


@actor(name="context_for_each_child")
async def child_actor(payload: ChildPayload) -> None:
    _ = payload


def expects_str(value: str) -> None:
    """Consumer pinning a ``str`` item slot (never executed)."""
    _ = value


def expects_int(value: int) -> None:
    """Consumer pinning an ``int`` item slot (never executed)."""
    _ = value


def expects_exception(value: Exception) -> None:
    """Consumer pinning an ``Exception`` failure slot (never executed)."""
    _ = value


def expects_int_outcomes(outcomes: ItemOutcomes[int]) -> None:
    """Consumer pinning an ``ItemOutcomes[int]`` result slot (never executed)."""
    _ = outcomes


async def process_str_none(item: str) -> None:
    _ = item


async def process_int_value(item: int) -> int:
    return item + 1


def sync_process_none(item: int) -> None:
    _ = item


def sync_process_int(item: int) -> int:
    return item + 1


async def none_returning_async_callable_is_accepted(
    ctx: JobContext[Payload],
) -> ItemOutcomes[str]:
    """Green face: effect-only async callables satisfy ``for_each``."""
    return await ctx.for_each(["a", "b"], process_str_none, on_error="collect", max_failures=1)


async def value_returning_async_callable_is_accepted(
    ctx: JobContext[Payload],
) -> ItemOutcomes[int]:
    """Green face: value-returning async callables are accepted and discarded."""
    return await ctx.for_each([1, 2], process_int_value, on_error="raise")


async def testing_mirror_accepts_value_returning_async_callable(
    ctx: TestingJobContext[Payload],
) -> ItemOutcomes[int]:
    """Green face: the testing ``JobContext`` mirror accepts value-returning callables too."""
    return await ctx.for_each([1, 2], process_int_value)


async def for_each_infers_item_outcomes_and_failed_tuple(
    ctx: JobContext[Payload],
    mirror_ctx: TestingJobContext[Payload],
) -> None:
    """Green face: ``assert_type`` pins the inferred ``ItemOutcomes[int]``
    and its ``tuple[int, Exception]`` failed entries on both contexts."""
    outcomes = await ctx.for_each([1, 2], process_int_value)
    assert_type(outcomes, ItemOutcomes[int])
    assert_type(outcomes.failed[0], tuple[int, Exception])
    mirror_outcomes = await mirror_ctx.for_each([1, 2], process_int_value)
    assert_type(mirror_outcomes, ItemOutcomes[int])
    assert_type(mirror_outcomes.failed[0], tuple[int, Exception])


async def abort_on_accepts_single_class_and_tuple_of_classes(
    ctx: JobContext[Payload],
    mirror_ctx: TestingJobContext[Payload],
) -> ItemOutcomes[str]:
    """Green face: ``abort_on`` accepts a single exception class (including
    ``BaseException`` subclasses), a tuple of classes, or ``()``."""
    await ctx.for_each(["a"], process_str_none, abort_on=ConnectionError)
    await ctx.for_each(["a"], process_str_none, abort_on=KeyboardInterrupt)
    await ctx.for_each(["a"], process_str_none, abort_on=(ConnectionError, TimeoutError))
    await ctx.for_each(["a"], process_str_none, abort_on=())
    await mirror_ctx.for_each(["a"], process_str_none, abort_on=ConnectionError)
    return await mirror_ctx.for_each(
        ["a"], process_str_none, abort_on=(ConnectionError, TimeoutError)
    )


async def subjob_enqueue_callable_is_accepted(
    ctx: JobContext[Payload],
    items: list[ChildPayload],
) -> ItemOutcomes[ChildPayload]:
    """Green face: a value-returning fan-out callback like ``ctx.jobs.enqueue`` checks cleanly."""

    async def enqueue_one(item: ChildPayload) -> JobHandle[None]:
        return await ctx.jobs.enqueue(child_actor, item)

    return await ctx.for_each(items, enqueue_one)


async def item_outcomes_failed_infers_item_and_exception_types(
    ctx: JobContext[Payload],
) -> None:
    """Green face: ``ItemOutcomes[T].failed`` preserves ``tuple[T, Exception]``."""
    outcomes = await ctx.for_each(["a", "b"], process_str_none)
    failed_item, failed_error = outcomes.failed[0]
    expects_str(failed_item)
    expects_exception(failed_error)


async def sync_callable_is_rejected(ctx: JobContext[Payload]) -> None:
    """Red face: synchronous callables are rejected whether returning ``None`` or a value."""
    await ctx.for_each(
        [1, 2], sync_process_none
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): sync callable returning None is not awaitable
    await ctx.for_each(
        [1, 2], sync_process_int
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): widening to Awaitable[object] must not admit sync callables returning a value


async def invalid_on_error_literal_is_rejected(ctx: JobContext[Payload]) -> None:
    """Red face: ``on_error`` is a closed ``Literal['collect', 'raise']``, not ``str``."""
    await ctx.for_each(
        ["a"], process_str_none, on_error="ignore"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): on_error accepts only 'collect' or 'raise'


async def invalid_abort_on_values_are_rejected(
    ctx: JobContext[Payload],
    mirror_ctx: TestingJobContext[Payload],
) -> None:
    """Red face: ``abort_on`` rejects non-exception classes, instances, lists, and mixed tuples."""
    await ctx.for_each(
        ["a"], process_str_none, abort_on=int
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): int is not a BaseException subclass
    await ctx.for_each(
        ["a"], process_str_none, abort_on=ValueError("boom")
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): exception instance is not a class
    await ctx.for_each(
        ["a"], process_str_none, abort_on=[ConnectionError]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): list is not a tuple of exception classes
    await ctx.for_each(
        ["a"], process_str_none, abort_on=(ConnectionError, int)
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): tuple containing a non-exception class is rejected
    await mirror_ctx.for_each(
        ["a"], process_str_none, abort_on=int
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): testing mirror enforces the same abort_on type


async def item_and_result_generic_mismatch_is_rejected(
    ctx: JobContext[Payload],
) -> None:
    """Red face: ``T`` binds items, callback input, and ``ItemOutcomes[T]`` without ``Any`` erasure."""
    await ctx.for_each(
        [1, 2], process_str_none
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): Iterable[int] cannot pair with Callable[[str], ...]
    outcomes = await ctx.for_each(["a", "b"], process_str_none)
    expects_int_outcomes(
        outcomes
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): inferred ItemOutcomes[str] is not ItemOutcomes[int]
    expects_int(
        outcomes.failed[0][0]
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): inferred failed item is str, not int

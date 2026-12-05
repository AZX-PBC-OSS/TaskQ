"""negative type probes — ``JobContext.for_each`` and ``ItemOutcomes[T]`` (pyright 1.1.414 + ty 0.0.112).

Run:  uv run --isolated --locked --group typeprobe python tests/typeprobe/_gate.py

``JobContext.for_each`` awaits and discards the callback's return value, so
``fn: Callable[[T], Awaitable[object]]`` accepts both ``None``-returning and
value-returning async callables (including ``ctx.jobs.enqueue``) on both the
production context and the testing mirror, while preserving generic ``T``
inference on the returned ``ItemOutcomes[T]`` and its ``.failed`` entries.

The red face pins the boundaries this typing exists to hold: synchronous
callables (whether returning ``None`` or a value), invalid ``on_error``
literals, callback/item element mismatches, and generic mismatches on the
inferred ``ItemOutcomes[T]`` and its ``.failed`` element types.
"""

from __future__ import annotations

from pydantic import BaseModel

from taskq import ItemOutcomes, JobContext, JobHandle, actor
from taskq.testing.job_context import JobContext as TestingJobContext


class Payload(BaseModel):
    value: int = 0


class ChildPayload(BaseModel):
    item_id: str


@actor(name="context_for_each_probe_child")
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


async def probe_sync_callable_is_rejected(ctx: JobContext[Payload]) -> None:
    """Red face: synchronous callables are rejected whether returning ``None`` or a value."""
    await ctx.for_each(
        [1, 2], sync_process_none
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): sync callable returning None is not awaitable
    await ctx.for_each(
        [1, 2], sync_process_int
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): widening to Awaitable[object] must not admit sync callables returning a value


async def probe_invalid_on_error_literal_is_rejected(ctx: JobContext[Payload]) -> None:
    """Red face: ``on_error`` is a closed ``Literal['collect', 'raise']``, not ``str``."""
    await ctx.for_each(
        ["a"], process_str_none, on_error="ignore"
    )  # MUST_ERROR(reportArgumentType, invalid-argument-type): on_error accepts only 'collect' or 'raise'


async def probe_item_and_result_generic_mismatch_is_rejected(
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
